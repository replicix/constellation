//! Q-STALE-ROOT-ANSWER (ADR-87 amendment A): a root that is also the holder
//! of its own sticky stream (ADR-55) answered a retry routed by that
//! stream's generation from the rid's outcome row in its own journal. When
//! that row is a root row (`gen` 0: the root, or its takeover gate, settled
//! or ran the rid as the root) that has not shipped, the delegate path's
//! dedup (`deleg_dedup_wait`) took it for a row the log carries and answered
//! at once, to another node and to this node's own client alike. Sim
//! `sticky-claim+s3ack` seed 1618 (lr): node 2, deposed 98 ms earlier,
//! answered `Abandoned` so.
//!
//! A child of `tests` (its `Harness` and the `root_own_sticky` fixtures).
//! Where a step stands for another path the test says so: the first settle
//! is the call the root's settle path makes (`Core::settle_refusal`, as the
//! gate's `GateSettle::Answer` reaches it); a run as the root is
//! `Core::holder_execute` (the root path's execution); a deposition is the
//! flag the claimant's seal sets (`seal_tail.rs`); a restart is a new `Core`
//! over the same store.

use super::root_own_sticky::{
    archive_and_step, create_in, forward_into, outcome_to, own_grant_of, root_dominates,
    root_with_peer,
};
use super::*;
use crate::core::Asker;
use crate::replica::Replica;
use constellation_fs_core::Ino;
use constellation_meta::Position;

/// The root (node 1) holding its own sticky stream on `/w1` (`ack_s3`: the
/// acknowledgement policy). Returns the harness, the directory and the
/// generation.
fn root_with_own_stream(ack_s3: bool) -> (Harness, Ino, u64) {
    let (mut h, dirs) = root_with_peer(Some(500));
    h.core.cfg.ack_s3 = ack_s3;
    root_dominates(&mut h, dirs[0]);
    let d = own_grant_of(&h, dirs[0]).expect("the root holds a sticky grant on /w1");
    archive_and_step(&mut h);
    assert!(h.core.dl.mine.contains_key(&d.gen), "not installed");
    (h, dirs[0], d.gen)
}

/// `rid`'s outcome is a root row of the unshipped journal.
fn assert_unshipped_root_row(h: &Harness, rid: Rid) -> u64 {
    let row = Replica::outcome_row(&h.meta, rid).expect("the outcome is journaled");
    assert_eq!(row.gen, 0, "the outcome is a root row");
    let shipped = Replica::journal_acked_seq(&h.meta).unwrap_or(0);
    assert!(row.jseq > shipped, "the row has shipped already");
    row.jseq
}

/// Node 2's rid `(2, 1, seq)`.
fn peer_rid(seq: u64) -> Rid {
    Rid {
        node: 2,
        incarnation: 1,
        seq,
    }
}

/// The root with node 2's rid `(2, 1, 1)` settled as the root's refusal: a
/// `gen` 0 row in the root's unshipped journal.
fn root_with_unshipped_root_refusal(ack_s3: bool) -> (Harness, Ino, u64, Rid) {
    let (mut h, dir, gen) = root_with_own_stream(ack_s3);
    let rid = peer_rid(1);
    let op = create_in(&h, dir, "fw1");
    let outcome = h
        .core
        .settle_refusal(rid, Some(&op), Asker::Remote, &h.meta);
    assert_eq!(outcome, MutateOutcome::Abandoned);
    assert_unshipped_root_row(&h, rid);
    (h, dir, gen, rid)
}

/// The root with `rid`'s create run as the root (`holder_execute`, the root
/// path), for `asker`: a `gen` 0 row in the root's unshipped journal.
fn run_as_root(h: &mut Harness, dir: Ino, rid: Rid, name: &str, asker: Asker) {
    let op = create_in(h, dir, name);
    let mut out = Vec::new();
    let epoch = h.core.lease.held_epoch().unwrap_or(1);
    let (outcome, _) = h.core.holder_execute(
        h.clk(),
        epoch,
        rid,
        &op,
        &Default::default(),
        (asker, false),
        &h.meta,
        &mut out,
    );
    assert!(
        matches!(outcome, MutateOutcome::Accepted { .. }),
        "{outcome:?}"
    );
    assert_unshipped_root_row(h, rid);
}

/// The fix's counters: (the delegate dedup's holding, no tenure; the
/// emission gate's holding, no tenure).
fn counters(h: &Harness) -> (u64, u64, u64, u64) {
    let st = &h.core.stats;
    (
        st.deleg_dedup_root_row_holding,
        st.deleg_dedup_root_row_no_tenure,
        st.answers_held_root_row_holding,
        st.answers_held_root_row_no_tenure,
    )
}

/// The delegate path decided it (holding: `holding`), and the emission gate
/// never had to at a node with a tenure.
fn decided_by_f1(h: &Harness, holding: bool) {
    let (dh, dn, gh, _) = counters(h);
    if holding {
        assert!(
            dh >= 1,
            "the delegate path's dedup did not decide it: {:?}",
            counters(h)
        );
    } else {
        assert!(
            dn >= 1,
            "the delegate path's dedup did not decide it: {:?}",
            counters(h)
        );
    }
    assert_eq!(gh, 0, "the emission gate held it at a node with a tenure");
}

/// The outcome and generation of node 2's reply in `out`.
fn reply_to_2(out: &[Action]) -> Option<(MutateOutcome, u64)> {
    sends(out).into_iter().find_map(|(t, m)| match m {
        PeerMsg::MutateReply {
            outcome, gen: g, ..
        } if t == 2 => Some((outcome.clone(), *g)),
        _ => None,
    })
}

fn is_final(o: &Option<MutateOutcome>) -> bool {
    matches!(
        o,
        Some(
            MutateOutcome::Abandoned
                | MutateOutcome::Errno(_)
                | MutateOutcome::Accepted { .. }
                | MutateOutcome::Exists { .. }
        )
    )
}

/// Deposed (the claimant's seal, `seal_tail.rs`): lost, no lease held.
fn depose(h: &mut Harness) {
    h.core.lease.lost = true;
    h.core.lease.held = None;
}

/// This node's own client `rid`'s create in `dir` (its name), submitted.
fn submit_own(h: &mut Harness, rid: Rid, dir: Ino, name: &str) -> Vec<Action> {
    let op = create_in(h, dir, name);
    h.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op,
        tag: Default::default(),
    })
}

fn own_final(out: &[Action], rid: Rid) -> bool {
    replies(out).iter().any(|(r, reply)| {
        *r == rid
            && matches!(
                reply,
                ClientReply::Outcome(
                    MutateOutcome::Accepted { .. }
                        | MutateOutcome::Abandoned
                        | MutateOutcome::Errno(_)
                        | MutateOutcome::Exists { .. }
                )
            )
    })
}

// ---- another node's retry (seed 1618's shape) ----

/// A deposed root must not tell node 2 the refusal is final: a takeover
/// that did not collect this journal (ADR-51's R2 completes without it)
/// never ships the row, and the deposition rolls it back.
fn deposed_case(ack_s3: bool) {
    let (mut h, dir, gen, rid) = root_with_unshipped_root_refusal(ack_s3);
    depose(&mut h);
    let out = forward_into(&mut h, dir, rid.seq, gen, true);
    let o = outcome_to(&out, 2);
    assert!(
        !is_final(&o),
        "a deposed root answered {o:?} from an unshipped root row: {out:?}"
    );
    decided_by_f1(&h, false);
}

/// SR1 (`ack=s3`, seed 1618).
#[test]
fn sr1_a_deposed_root_does_not_answer_a_settle_from_its_unshipped_refusal() {
    deposed_case(true);
}

/// SR1l: the same under `ack=local`.
#[test]
fn sr1l_a_deposed_root_does_not_answer_a_settle_from_its_unshipped_refusal_ack_local() {
    deposed_case(false);
}

/// A root that still holds its lease, with no answer of the rid parked (an
/// aborted park): the answer waits for the row's commit like the first
/// settle's did, and is given once the row ships (released, or to the next
/// retry).
fn holding_case(ack_s3: bool) {
    let (mut h, dir, gen, rid) = root_with_unshipped_root_refusal(ack_s3);
    let out = forward_into(&mut h, dir, rid.seq, gen, true);
    let o = outcome_to(&out, 2);
    assert!(
        !is_final(&o),
        "answered {o:?} from an unshipped root row: {out:?}"
    );
    decided_by_f1(&h, true);
    let released = h.archive_lands();
    if !is_final(&outcome_to(&released, 2)) {
        let out = forward_into(&mut h, dir, rid.seq, gen, true);
        assert_eq!(
            outcome_to(&out, 2),
            Some(MutateOutcome::Abandoned),
            "not answered once the row shipped: {out:?}"
        );
    }
}

/// SR2 (`ack=s3`): a holding root.
#[test]
fn sr2_a_holding_root_answers_a_settle_from_its_root_refusal_only_once_it_shipped() {
    holding_case(true);
}

/// SR2l: the same under `ack=local` (a lone root: the remote rule, not the
/// lone shortcut).
#[test]
fn sr2l_a_holding_root_answers_a_settle_from_its_root_refusal_only_once_it_shipped_ack_local() {
    holding_case(false);
}

/// SR3 (the integrity consequence without the successor's re-ship): an
/// answer, if one leaves, must rest on a row that survives the deposition.
/// The strand (`strand_below_epoch`) is all that happens to the row here; it
/// removes the tombstone and queues nothing for it.
#[test]
fn sr3_an_answered_refusal_survives_the_deposition() {
    let (mut h, dir, gen, rid) = root_with_unshipped_root_refusal(true);
    depose(&mut h);
    let out = forward_into(&mut h, dir, rid.seq, gen, true);
    let answered = is_final(&outcome_to(&out, 2));
    h.meta.strand_below_epoch(2).expect("strand");
    let survives = h.meta.completed_outcome(rid).ok().flatten().is_some();
    let queued = h
        .meta
        .pending_replays()
        .expect("replays")
        .iter()
        .any(|q| q.rid == rid);
    assert!(
        !queued,
        "the strand queued the refusal: nothing else would re-protect it"
    );
    assert!(
        !answered || survives,
        "node 2 was told the rid is settled, and the deposition rolled the refusal back: {out:?}"
    );
}

/// SR6: what a node with no tenure says instead: `Stale` (expired) naming
/// the stream. Not a `Held` of any kind: a requester hears a `Held` as a live
/// sequencer that has not decided, and holds its settle for it with no cap
/// (ADR-77's `undecided_at`, ADR-87's `archive_wait`); this node can decide
/// nothing until its recovery, so its answer moves no deadline. Not a
/// `Busy` either (an attempt, no stream named).
#[test]
fn sr6_a_deposed_root_answers_the_retry_stale_naming_the_stream() {
    let (mut h, dir, gen, rid) = root_with_unshipped_root_refusal(true);
    depose(&mut h);
    let out = forward_into(&mut h, dir, rid.seq, gen, true);
    match reply_to_2(&out) {
        Some((
            MutateOutcome::Stale {
                gen: stale,
                why: constellation_meta::StaleWhy::NoTenure,
            },
            g,
        )) => {
            assert_eq!(stale, gen, "the Stale does not name the stream");
            assert_eq!(g, gen, "the reply does not carry the stream's generation");
        }
        other => panic!("not an expired Stale of the stream: {other:?} ({out:?})"),
    }
    decided_by_f1(&h, false);
}

/// SR23: the requester of a held settle (`ack=s3`, a send of it reached
/// the root, whose answer was lost) is told `Stale { NoTenure }` by the
/// deposed root. It asks no more that node: the backoff reads the lease and
/// the settle reaches the successor, not the same refusal again until its
/// deadline (a held settle spends no attempt, so only the route out ends the
/// loop). The answers are counted apart from the expiries.
#[test]
fn sr23_a_held_settle_told_no_tenure_reaches_the_successor() {
    let mut h = Harness::new(3);
    h.core.cfg.p2p = true;
    h.core.cfg.forwarding = true;
    h.core.cfg.ack_s3 = true;
    h.core.lease.cached_holder = Some(2);
    let rid = h.rid(1);
    let op = h.create("f");
    let out = h.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op,
        tag: Default::default(),
    });
    let Some((2, PeerMsg::MutateRequest { req, .. })) = sends(&out).first().copied() else {
        panic!("no forward to the root: {out:?}");
    };
    let req = *req;
    {
        // A settle with an earlier send of it that reached the root and was
        // not answered (ADR-77's hold).
        let c = h.core.clients.get_mut(&rid).expect("client");
        c.settle = true;
        c.ns_open_sends = 2;
    }
    assert!(h.core.hold_applies(rid, &h.meta), "the settle is not held");
    let out = h.step(Event::Peer {
        from: 2,
        msg: PeerMsg::MutateReply {
            req,
            outcome: MutateOutcome::Stale {
                gen: 5,
                why: constellation_meta::StaleWhy::NoTenure,
            },
            base: None,
            position: Position::ZERO,
            gen: 5,
            own_chunks: OwnChunks::None,
            own_rows: None,
            committed: false,
            non_stealable: false,
            stamp: None,
        },
    });
    assert_eq!(h.core.stats.echo_stale_no_tenure, 1);
    assert_eq!(h.core.stats.echo_stale_expired, 0, "counted as an expiry");
    let backoff = timers(&out, TimerKind::ForwardBackoff);
    assert_eq!(backoff.len(), 1, "{out:?}");
    h.advance(100);
    let out = h.step(Event::Timer { id: backoff[0] });
    assert!(
        !sends(&out)
            .iter()
            .any(|(to, m)| *to == 2 && matches!(m, PeerMsg::MutateRequest { .. })),
        "the settle asked the root with no tenure again: {out:?}"
    );
    let reads = lease_gets(&out);
    assert_eq!(reads.len(), 1, "the lease was not read: {out:?}");
    let out = lease_read_answer(&mut h, reads[0], 4, 2);
    assert!(
        sends(&out)
            .iter()
            .any(|(to, m)| *to == 4 && matches!(m, PeerMsg::MutateRequest { settle: true, .. })),
        "the settle did not reach the successor: {out:?}"
    );
}

/// SR7: the same for an op the root ran as the root (`Accepted` from the
/// dedup), and the parked answer is the root path's: the root's reply
/// generation (0) and journal position (the own-chunk blockers are worked
/// out from them), the rid's `completed` snapshot (a row rolled back while
/// it waits is not answered), the row's own seq.
#[test]
fn sr7_an_accepted_dedup_from_an_unshipped_root_row_waits_as_the_root_path() {
    let (mut h, dir, gen) = root_with_own_stream(true);
    let rid = peer_rid(1);
    run_as_root(&mut h, dir, rid, "fw1", Asker::Remote);
    let jseq = assert_unshipped_root_row(&h, rid);
    let out = forward_into(&mut h, dir, rid.seq, gen, false);
    let o = outcome_to(&out, 2);
    assert!(!is_final(&o), "answered {o:?} unshipped: {out:?}");
    let (pgen, pending, kept, durable) = h
        .core
        .parked_reply_of(rid)
        .expect("the answer is parked as the root path parks it");
    assert_eq!(pgen, 0, "parked under the stream's generation");
    assert!(pending.is_some(), "no journal position for the blockers");
    assert!(kept, "the completed snapshot was not kept");
    assert_eq!(durable, Some(jseq), "not parked on the row's own seq");
    decided_by_f1(&h, true);
    let released = h.archive_lands();
    assert!(
        matches!(
            outcome_to(&released, 2),
            Some(MutateOutcome::Accepted { .. })
        ),
        "not released once the row shipped: {released:?}"
    );
}

/// SR11: a second retry re-attaches to the parked answer (no second
/// answer, no second park), and one answer leaves when the row ships.
#[test]
fn sr11_a_second_retry_reattaches_to_the_parked_answer() {
    let (mut h, dir, gen, rid) = root_with_unshipped_root_refusal(true);
    let out = forward_into(&mut h, dir, rid.seq, gen, true);
    assert!(!is_final(&outcome_to(&out, 2)), "{out:?}");
    let out = forward_into(&mut h, dir, rid.seq, gen, true);
    assert!(!is_final(&outcome_to(&out, 2)), "{out:?}");
    let released = h.archive_lands();
    let finals = sends(&released)
        .into_iter()
        .filter(|(t, m)| {
            *t == 2
                && matches!(
                    m,
                    PeerMsg::MutateReply {
                        outcome: MutateOutcome::Abandoned,
                        ..
                    }
                )
        })
        .count();
    assert_eq!(finals, 1, "{released:?}");
    decided_by_f1(&h, true);
}

/// SR8: a node whose lease is no longer held but that was never told it
/// lost it (a release, an ended hold, a restart's first moments: `held` is
/// `None`, `lost` is not set) holds no tenure either: nothing final leaves on
/// its own root row.
#[test]
fn sr8_a_node_with_no_lease_and_not_lost_does_not_answer_from_its_root_row() {
    let (mut h, dir, gen, rid) = root_with_unshipped_root_refusal(true);
    h.core.lease.held = None;
    assert!(!h.core.lease.lost);
    let out = forward_into(&mut h, dir, rid.seq, gen, true);
    let o = outcome_to(&out, 2);
    assert!(
        !is_final(&o),
        "a node with no lease answered {o:?} from its unshipped root row: {out:?}"
    );
    decided_by_f1(&h, false);
}

/// SR4 (the third case after a deposition): the recovery strands the row
/// (the steps of `depose_to_node_2`: the core's `deposed`, the strand below
/// the new epoch, the lease's clear), a retry finds no outcome and journals a
/// fresh refusal in the stream (not answered before the log carries it), and
/// then the successor's re-ship of the collected tail, carrying the root
/// refusal, is applied: the rid has one outcome kind, the refusal (both rows
/// say `Abandoned`; no `Completed`).
#[test]
fn sr4_a_strand_then_the_successors_reship_leave_one_outcome() {
    let (mut h, dir, gen, rid) = root_with_unshipped_root_refusal(true);
    let mut out = Vec::new();
    h.core.deposed(h.clk(), 2, 2, 1, &h.meta, &mut out);
    h.meta.strand_below_epoch(2).expect("strand");
    h.meta.set_holder_epoch(0);
    h.core.lease.clear_lost();
    h.core.lease.held = None;
    h.core.lease.cached_holder = Some(2);
    h.core.delegation_sync(h.clk(), &h.meta, &mut out);
    assert!(h.meta.completed_outcome(rid).ok().flatten().is_none());
    // The retry reaches the node as a stream's, and the node (whose stream
    // the new root owns the keys of) does not answer it from anything.
    let out = forward_into(&mut h, dir, rid.seq, gen, true);
    assert!(
        !is_final(&outcome_to(&out, 2)),
        "a fresh refusal answered before the log carries it: {out:?}"
    );
    // The stream's own journaling of the refusal, as the stream does it for
    // a settle it decides (the unit harness leaves the stream no renewal to
    // do it with: the new root's keys answer `NotHolder`): a delegation row
    // of the stream, not a root row. The check below is then not vacuous.
    Replica::delegate_refusal(
        &h.meta,
        rid,
        crate::core::client::ABANDONED_CODE,
        gen,
        Position::ZERO,
    )
    .expect("the stream journals the fresh refusal");
    let row = Replica::outcome_row(&h.meta, rid).expect("the fresh refusal is the rid's row");
    assert_eq!(row.gen, gen, "a fresh refusal is not the stream's");
    // The successor's re-ship (epoch 3) of the collected tail.
    let seq = Replica::applied_seq(&h.meta).unwrap_or(0) + 1;
    Replica::apply_segment(
        &h.meta,
        seq,
        3,
        0,
        &[],
        &[],
        &[LogRecord::Refused {
            rid,
            code: crate::core::client::ABANDONED_CODE,
        }],
    )
    .expect("the re-ship applies");
    assert_eq!(
        h.meta.completed_outcome(rid).ok().flatten(),
        Some(constellation_meta::CompletedOutcome::Refused {
            code: crate::core::client::ABANDONED_CODE
        }),
        "not one refusal"
    );
}

// ---- this node's own client (MUST-1) ----

/// SR9: the root's own client's op ran as the root (an `Archive` row, as
/// before its own grant or in its takeover gate); the client's retry goes to
/// the own stream (the delegate path, `from` 0) and must not be answered
/// before the row ships; it is once it has.
#[test]
fn sr9_the_own_client_is_not_answered_from_an_unshipped_root_row() {
    let (mut h, dir, _gen) = root_with_own_stream(true);
    let rid = h.rid(7);
    run_as_root(&mut h, dir, rid, "own7", Asker::Remote);
    let out = submit_own(&mut h, rid, dir, "own7");
    assert!(
        !own_final(&out, rid),
        "the own client was answered from an unshipped root row: {out:?}"
    );
    decided_by_f1(&h, true);
    let mut out = h.archive_lands();
    if !own_final(&out, rid) {
        out = poke(&mut h);
    }
    assert!(
        own_final(&out, rid) || h.core.clients.contains_key(&rid),
        "the own client neither answered nor still waiting: {out:?}"
    );
}

/// SR10: the same at a deposed root: never answered from the row.
#[test]
fn sr10_a_deposed_roots_own_client_is_not_answered_from_its_unshipped_root_row() {
    let (mut h, dir, _gen) = root_with_own_stream(true);
    let rid = h.rid(7);
    run_as_root(&mut h, dir, rid, "own7", Asker::Remote);
    depose(&mut h);
    let out = submit_own(&mut h, rid, dir, "own7");
    assert!(
        !own_final(&out, rid),
        "a deposed root answered its own client from an unshipped root row: {out:?}"
    );
    decided_by_f1(&h, false);
}

// ---- the emission gate (the backstop, every path) ----

/// A final reply to node 2 resting on `rid`'s unshipped root row, built by
/// hand and sent through the emission gate on `path` (the path that made it
/// is not asked: the gate decides by the row's own state).
fn emit(
    h: &mut Harness,
    rid: Rid,
    path: crate::core::backup::EmissionPath,
    gen: u64,
) -> Vec<Action> {
    let mut out = Vec::new();
    h.core.send_answer(
        h.clk(),
        rid,
        path,
        2,
        PeerMsg::MutateReply {
            req: OpId(900),
            outcome: MutateOutcome::Abandoned,
            base: None,
            position: Position::ZERO,
            gen,
            own_chunks: OwnChunks::None,
            own_rows: None,
            committed: false,
            non_stealable: false,
            stamp: None,
        },
        RowCommit::ARCHIVE,
        &h.meta,
        &mut out,
    );
    out
}

/// SR5: at a holding root the gate parks the answer on the row and the
/// archive releases it; at a node with no tenure nothing final leaves on
/// any path: `Busy` for a root reply, an expired `Stale` naming the stream
/// for a stream's.
#[test]
fn sr5_the_emission_gate_holds_an_answer_on_an_uncommitted_root_row() {
    use crate::core::backup::EmissionPath;
    let (mut h, _dir, gen, rid) = root_with_unshipped_root_refusal(true);
    for path in [EmissionPath::HolderReply, EmissionPath::Release] {
        let out = emit(&mut h, rid, path, 0);
        assert!(
            !is_final(&outcome_to(&out, 2)),
            "{path:?}: left at a holding root before the row shipped: {out:?}"
        );
    }
    let (mut h2, _dir, gen2, rid2) = root_with_unshipped_root_refusal(true);
    depose(&mut h2);
    for (path, g) in [
        (EmissionPath::HolderReply, 0),
        (EmissionPath::Release, 0),
        (EmissionPath::DelegExec, gen2),
    ] {
        let out = emit(&mut h2, rid2, path, g);
        assert!(
            !is_final(&outcome_to(&out, 2)),
            "{path:?}: left at a node with no tenure: {out:?}"
        );
        // A root reply (generation 0) is `Busy`, as `abort_durable_parks`
        // answers; a stream's is an expired `Stale` naming it (never a
        // `Held`, `Archive` or any reply that holds the requester's settle).
        let expected = if g == 0 {
            MutateOutcome::Busy
        } else {
            MutateOutcome::Stale {
                gen: g,
                why: constellation_meta::StaleWhy::NoTenure,
            }
        };
        assert_eq!(
            reply_to_2(&out),
            Some((expected, g)),
            "{path:?}: not the reply a node with no tenure gives: {out:?}"
        );
    }
    let released = h.archive_lands();
    assert_eq!(
        outcome_to(&released, 2),
        Some(MutateOutcome::Abandoned),
        "not released once the row shipped: {released:?}"
    );
    let _ = gen;
    // Counted where it held: twice at the holding root, three times with no
    // tenure.
    assert_eq!(counters(&h).2, 2, "{:?}", counters(&h));
    assert_eq!(counters(&h2).3, 3, "{:?}", counters(&h2));
}

/// SR12 (the replay drain's use of an own root row, SHOULD-6): this node's
/// own rid settled as the root (a refusal, a root row of its unshipped
/// journal) is what lets the replay drain forget the rid's entry and tell its
/// client `Abandoned`. A deposition before the row ships strands the refusal
/// and does not queue the rid again, so the entry is kept until the row
/// commits by the root's rule (here: the archive), and forgotten then.
#[test]
fn sr12_the_replay_drain_keeps_an_own_entry_until_its_root_refusal_commits() {
    let (mut h, dir, _gen) = root_with_own_stream(true);
    let rid = h.rid(9);
    let op = create_in(&h, dir, "own9");
    let outcome = h
        .core
        .settle_refusal(rid, Some(&op), Asker::Remote, &h.meta);
    assert_eq!(outcome, MutateOutcome::Abandoned);
    assert_unshipped_root_row(&h, rid);
    h.meta
        .queue_replay(rid, &op, &Default::default())
        .expect("queued");
    let queued = |h: &Harness| {
        h.meta
            .pending_replays()
            .expect("replays")
            .iter()
            .any(|q| q.rid == rid)
    };
    let mut out = Vec::new();
    h.core
        .replay_queue_locally(h.clk(), &h.meta, &mut out)
        .expect("drain");
    assert!(
        queued(&h),
        "the entry was forgotten on an unshipped root refusal: {out:?}"
    );
    h.archive_lands();
    let mut out = Vec::new();
    h.core
        .replay_queue_locally(h.clk(), &h.meta, &mut out)
        .expect("drain");
    assert!(!queued(&h), "kept after the refusal shipped: {out:?}");
}

/// SR13 (M22, the drain tick's site): as SR12, driven by the replay drain's
/// tick (`on_drain_tick`) instead of the local replay: the own entry is not
/// forgotten on an unshipped root refusal, and is once the refusal shipped.
#[test]
fn sr13_the_drain_tick_keeps_an_own_entry_until_its_root_refusal_commits() {
    let (mut h, dir, _gen) = root_with_own_stream(true);
    let rid = h.rid(9);
    let op = create_in(&h, dir, "own9");
    let outcome = h
        .core
        .settle_refusal(rid, Some(&op), Asker::Remote, &h.meta);
    assert_eq!(outcome, MutateOutcome::Abandoned);
    assert_unshipped_root_row(&h, rid);
    h.meta
        .queue_replay(rid, &op, &Default::default())
        .expect("queued");
    let queued = |h: &Harness| {
        h.meta
            .pending_replays()
            .expect("replays")
            .iter()
            .any(|q| q.rid == rid)
    };
    let mut out = Vec::new();
    h.core.on_drain_tick(h.clk(), &h.meta, &mut out);
    assert!(
        queued(&h),
        "the drain tick forgot the entry on an unshipped root refusal: {out:?}"
    );
    h.archive_lands();
    let mut out = Vec::new();
    h.core.on_drain_tick(h.clk(), &h.meta, &mut out);
    assert!(!queued(&h), "kept after the refusal shipped: {out:?}");
}

// ---- the backstops alone (F1 off: `deleg_dedup_root_rows_f1_off`) ----

/// SR14 (M19): with F1 off the own client's dedup reaches `finish` as the
/// old path made it; at a deposed root the finish gate holds it (in doubt),
/// and counts it.
#[test]
fn sr14_the_finish_gate_holds_an_own_answer_at_a_node_with_no_tenure() {
    let (mut h, dir, _gen) = root_with_own_stream(true);
    h.core.cfg.deleg_dedup_root_rows_f1_off = true;
    let rid = h.rid(7);
    run_as_root(&mut h, dir, rid, "own7", Asker::Remote);
    depose(&mut h);
    let out = submit_own(&mut h, rid, dir, "own7");
    assert!(
        !own_final(&out, rid),
        "the finish gate let an own answer leave from a root row with no tenure: {out:?}"
    );
    assert!(
        h.core.stats.answers_held_root_row_no_tenure >= 1,
        "the finish gate did not hold it: {:?}",
        counters(&h)
    );
    assert_eq!(counters(&h).1, 0, "F1 decided it (it is off)");
}

/// SR15 (M20b): the same at a holding root: the finish gate parks the own
/// answer on the row, and it leaves once the row ships.
#[test]
fn sr15_the_finish_gate_parks_an_own_answer_at_a_holding_root() {
    let (mut h, dir, _gen) = root_with_own_stream(true);
    h.core.cfg.deleg_dedup_root_rows_f1_off = true;
    let rid = h.rid(7);
    run_as_root(&mut h, dir, rid, "own7", Asker::Remote);
    let out = submit_own(&mut h, rid, dir, "own7");
    assert!(
        !own_final(&out, rid),
        "the finish gate let an own answer leave before its root row shipped: {out:?}"
    );
    assert!(
        h.core.stats.answers_held_root_row_finish_holding >= 1,
        "the finish gate did not park it: {:?}",
        counters(&h)
    );
    // (Counted apart from the send gate's, which the directed label's
    // ceiling is on.)
    assert_eq!(
        counters(&h).2,
        0,
        "the finish path's hold was counted as the send gate's"
    );
    let released = h.archive_lands();
    assert!(
        own_final(&released, rid),
        "not released once the row shipped: {released:?}"
    );
}

/// SR16 (M18, the root path's own dedup rule, which the delegate path now
/// shares): a lone `ack=local` root (its own client would be answered alone)
/// answers another node's retry of a rid it settled as the root only once
/// the archive carries the refusal: the remote rule, never the lone
/// shortcut. The emission gate is off here (`deleg_dedup_root_rows_unawaited`):
/// the rule itself must hold it.
#[test]
fn sr16_a_lone_roots_dedup_answers_another_node_by_the_remote_rule() {
    let mut h = Harness::new(1);
    h.core.cfg.delegation = true;
    h.core.cfg.p2p = true;
    h.hold(1, None);
    h.core.cfg.deleg_dedup_root_rows_unawaited = true;
    let rid = peer_rid(1);
    let ino = h.meta.allocate_ino(ROOT_INO).unwrap();
    let op = MutateOp::Create {
        parent: ROOT_INO,
        name: "lone".into(),
        ino,
        mode: 0o644,
        uid: 0,
        gid: 0,
    };
    let outcome = h
        .core
        .settle_refusal(rid, Some(&op), Asker::Remote, &h.meta);
    assert_eq!(outcome, MutateOutcome::Abandoned);
    assert_unshipped_root_row(&h, rid);
    let shipped = Replica::journal_acked_seq(&h.meta).unwrap_or(0);
    let jseq = Replica::outcome_row(&h.meta, rid).expect("row").jseq;
    assert!(
        h.core.park_durable(jseq, false, shipped),
        "not a lone root: the lone shortcut would not answer either"
    );
    let out = h.step(Event::Peer {
        from: 2,
        msg: PeerMsg::MutateRequest {
            req: OpId(501),
            rid,
            op: op.clone(),
            acked_through: 0,
            deps: Position::ZERO,
            applied: 0,
            tag: Default::default(),
            settle: true,
            routed_gen: 0,
            touched_gen: 0,
            inbox_ever: false,
            echo: None,
            df: Default::default(),
        },
    });
    let o = outcome_to(&out, 2);
    assert!(
        !is_final(&o),
        "a lone root answered {o:?} to another node from its unshipped root row: {out:?}"
    );
    let released = h.archive_lands();
    assert_eq!(
        outcome_to(&released, 2),
        Some(MutateOutcome::Abandoned),
        "not released once the row shipped: {released:?}"
    );
}

/// The fixture of SR17: an earlier tenure's root row at the own stream. The
/// lone `ack=local` root ran its client's op as the root under the remote
/// (`Archive`) rule, let its lease go and took it again lone at a higher
/// configuration (`archive_row_then_a_tenure_gap`'s steps).
fn earlier_tenure_row() -> (Harness, Ino, u64, Rid) {
    let (mut h, dir, gen) = root_with_own_stream(false);
    let rid = h.rid(7);
    run_as_root(&mut h, dir, rid, "own7", Asker::Remote);
    let held = h.core.lease.held.as_ref().expect("held").0.clone();
    h.core.lease.held = None;
    h.advance(100);
    activity(&mut h);
    let lease = replicix_objcas::Lease {
        config_version: held.config_version + 2,
        backups: Vec::new(),
        singleton: true,
        ..held
    };
    h.core.roster.make_singleton_for_test(1);
    h.core.lease.adopt(h.clk(), lease, tag(), None);
    let mut out = Vec::new();
    h.core.delegation_sync(h.clk(), &h.meta, &mut out);
    activity(&mut h);
    assert!(
        h.core.dl.mine.contains_key(&gen),
        "the own stream is not installed"
    );
    assert!(
        h.core.unsettled_root_row(rid, &h.meta).is_some(),
        "not an earlier tenure's unsettled root row"
    );
    (h, dir, gen, rid)
}

/// The own client's retry of `rid`, routed to the own stream (its renewals
/// answered).
fn retry_own_at_stream(h: &mut Harness, dir: Ino, gen: u64, rid: Rid) -> Vec<Action> {
    let mut out = submit_own(h, rid, dir, "own7");
    for _ in 0..3 {
        if let Some((req, _)) = h.core.dl.mine.get(&gen).and_then(|d| d.renew) {
            let ttl = h.core.cfg.delegation_ttl_ms;
            out.extend(h.step(renewed(h, req, gen, ttl)));
        }
        out.extend(poke(h));
    }
    out
}

/// SR17 (MUST-3a): an earlier tenure's root row at the own stream. Its own
/// client's retry, routed to its own stream, is not answered on the lone
/// shortcut: the row's rule (the archive) holds it (`unsettled_root_row`),
/// through the shared `own_completed_answer`, and `answer_need_of`'s early
/// check decides it: the emission gate is never reached. (Two gates back the
/// early check up: ADR-53's `Unsettled`, whose assert panics in a debug build
/// without `emission_hold_expected`, and this amendment's `RootRow`, which
/// holds the answer in any build. The gates' counters are asserted, so the
/// test fails the same way in both builds when the early check is missing,
/// M23.)
#[test]
fn sr17_an_earlier_tenures_root_row_waits_for_the_archive_at_the_own_stream() {
    let (mut h, dir, gen, rid) = earlier_tenure_row();
    let out = retry_own_at_stream(&mut h, dir, gen, rid);
    assert!(
        !own_final(&out, rid),
        "an earlier tenure's root row was answered before the archive: {out:?}"
    );
    assert!(
        counters(&h).0 >= 1,
        "F1 did not decide it: {:?}",
        counters(&h)
    );
    assert!(
        h.core.stats.deleg_dedup_root_row_earlier_tenure >= 1,
        "not decided as an earlier tenure's row"
    );
    assert_eq!(
        (
            h.core.stats.answers_held_at_emission,
            h.core.stats.answers_held_root_row_finish_holding
        ),
        (0, 0),
        "the answer was left to the emission gate: the early check did not decide it"
    );
}

/// SR17b: the ADR-53 backstop, pinned on its own: with the paths that decide
/// an earlier tenure's row early blind to it (`root_row_emission_only`) and
/// this amendment's own rule off (`deleg_dedup_root_rows_unawaited`: the old
/// delegate dedup answers through `finish`), the emission gate's `Unsettled`
/// hold alone holds the own client's answer for the archive, and it leaves
/// once the row ships.
#[test]
fn sr17b_the_emission_gate_alone_holds_an_earlier_tenures_root_row() {
    let (mut h, dir, gen, rid) = earlier_tenure_row();
    h.core.cfg.root_row_emission_only = true;
    h.core.cfg.deleg_dedup_root_rows_unawaited = true;
    h.core.emission_hold_expected = true;
    let out = retry_own_at_stream(&mut h, dir, gen, rid);
    assert!(
        !own_final(&out, rid),
        "the gate let an earlier tenure's root row leave before the archive: {out:?}"
    );
    assert!(
        h.core.stats.held_at_emission_root_row >= 1,
        "the emission gate did not hold it: counters {:?} at_emission {} phase {:?} out {out:?}",
        counters(&h),
        h.core.stats.answers_held_at_emission,
        h.core.clients.get(&rid).map(|c| format!("{:?}", c.phase))
    );
    let released = h.archive_lands();
    assert!(
        own_final(&released, rid),
        "not released once the row shipped: {released:?}"
    );
}

/// SR21 (M17): a continuation epoch's hold is a tenure: the root row of a
/// node that holds one is answered by the tenure's rule (here an epoch of one:
/// another node's answer waits for the archive), not as by a node with no
/// tenure.
#[test]
fn sr21_an_epoch_hold_is_a_tenure_for_the_root_row() {
    // (An epoch hold is never under `ack=s3`.)
    let (mut h, dir, gen, rid) = root_with_unshipped_root_refusal(false);
    h.core.lease.held = None;
    h.adopt_hold_at(h.clk(), 1);
    assert!(h.core.lease.epoch_held() && !h.core.lease.lost);
    let out = forward_into(&mut h, dir, rid.seq, gen, true);
    assert!(
        !is_final(&outcome_to(&out, 2)),
        "answered from an unshipped root row in an epoch of one: {out:?}"
    );
    assert!(
        h.core.stats.deleg_dedup_root_row_holding >= 1,
        "the epoch hold was not a tenure: {:?}",
        counters(&h)
    );
    assert_eq!(
        counters(&h).1,
        0,
        "the epoch hold was counted as no tenure: {:?}",
        counters(&h)
    );
}

/// SR22 (S5): a deposed root's own client, left in doubt on its unshipped
/// root row, does not loop on its own delegation: the retry takes the lease
/// path, so the dedup that finds the same row runs once, not at every
/// backoff.
#[test]
fn sr22_a_no_tenure_own_retry_does_not_loop_on_the_own_stream() {
    let (mut h, dir, _gen) = root_with_own_stream(true);
    let rid = h.rid(7);
    run_as_root(&mut h, dir, rid, "own7", Asker::Remote);
    depose(&mut h);
    let out = submit_own(&mut h, rid, dir, "own7");
    assert!(!own_final(&out, rid), "{out:?}");
    assert!(
        counters(&h).1 >= 1,
        "F1 did not decide it: {:?}",
        counters(&h)
    );
    // The route out is the lease path, entered at once (the acquisition that
    // ends the in-doubt row): not a backoff to the own delegation, whatever
    // the op's later flags make of the next retry.
    // (The acquisition may have ended at once in this harness: the acquire
    // backoff then, never the forward backoff.)
    assert!(
        matches!(
            h.core.clients[&rid].phase,
            crate::core::client::Phase::WaitingLease | crate::core::client::Phase::AcquireRetry
        ),
        "the own retry did not take the lease path: {:?}",
        h.core.clients[&rid].phase
    );
    // Fire what the core armed, in order, for ten seconds.
    let start = h.clk().wait;
    let mut due: Vec<(WaitMs, TimerId)> = Vec::new();
    let note = |h: &Harness, out: Vec<Action>, due: &mut Vec<(WaitMs, TimerId)>| {
        for a in out {
            match a {
                Action::SetTimer { id, after_ms, .. } => {
                    due.push((h.clk().wait.plus(after_ms), id))
                }
                Action::CancelTimer { id } => due.retain(|(_, t)| *t != id),
                _ => {}
            }
        }
    };
    note(&h, out, &mut due);
    // A settle the hold of ADR-77 keeps asking for (`ack=s3`, a holder may
    // have run it): its backoff spends no attempt, so only the route out
    // ends the loop.
    {
        let c = h.core.clients.get_mut(&rid).expect("client");
        c.settle = true;
        c.ns_open_sends = 1;
    }
    for _ in 0..200 {
        due.sort();
        let Some(&(at, id)) = due.first() else { break };
        if at.since(start) > 10_000 {
            break;
        }
        due.remove(0);
        h.advance(at.since(h.clk().wait).max(0) as u64);
        let out = h.step(Event::Timer { id });
        note(&h, out, &mut due);
    }
    assert!(
        counters(&h).1 <= 2,
        "the own retry looped on its own delegation: {:?}",
        counters(&h)
    );
}

// ---- the asker rule is the row's, not the outcome's (S3, S4) ----

/// A lone `ack=local` root: its own client's answer would leave on its disk
/// alone (the lone shortcut), another node's waits for the archive.
fn lone_root() -> Harness {
    let mut h = Harness::new(1);
    h.core.cfg.delegation = true;
    h.core.cfg.p2p = true;
    h.hold(1, None);
    h
}

fn create_at_root(h: &Harness, name: &str) -> MutateOp {
    let ino = h.meta.allocate_ino(ROOT_INO).unwrap();
    MutateOp::Create {
        parent: ROOT_INO,
        name: name.into(),
        ino,
        mode: 0o644,
        uid: 0,
        gid: 0,
    }
}

/// How a lone root's own rid came to be a root row of its unshipped journal.
#[derive(Debug, Clone, Copy)]
enum LoneRow {
    /// A settle's refusal (`Abandoned`): committed by the remote rule.
    SettleAbandoned,
    /// A settle's refusal of an op an operator dropped (`DROPPED_CODE`): told
    /// as an errno, committed by the remote rule all the same.
    SettleDropped,
    /// An own op's errno refusal journaled for the designation
    /// (`journal_inbox_ever_refusal`, class `Archive`): the row's class is
    /// the remote rule's, whatever code it carries.
    OwnRefusal,
    /// An own op run as the root for its own client: the lone shortcut.
    OwnExecuted,
}

impl LoneRow {
    const ALL: [LoneRow; 4] = [
        LoneRow::SettleAbandoned,
        LoneRow::SettleDropped,
        LoneRow::OwnRefusal,
        LoneRow::OwnExecuted,
    ];

    /// Whether the row waits for the archive before its own client is told.
    fn waits(self) -> bool {
        !matches!(self, LoneRow::OwnExecuted)
    }
}

/// Journal `rid`'s outcome as `kind` at the lone root, returning the op.
fn journal_lone_row(h: &mut Harness, kind: LoneRow, rid: Rid, name: &str) -> MutateOp {
    let op = create_at_root(h, name);
    match kind {
        LoneRow::SettleAbandoned => {
            let o = h
                .core
                .settle_refusal(rid, Some(&op), Asker::Remote, &h.meta);
            assert_eq!(o, MutateOutcome::Abandoned);
        }
        LoneRow::SettleDropped => {
            let dropped = crate::core::client::dropped_settle_op(rid);
            let o = h
                .core
                .settle_refusal(rid, Some(&dropped), Asker::Remote, &h.meta);
            assert!(matches!(o, MutateOutcome::Errno(_)), "{o:?}");
        }
        LoneRow::OwnRefusal => {
            let mut out = Vec::new();
            assert!(h.core.journal_inbox_ever_refusal(
                h.clk(),
                rid,
                Code::ReadOnly,
                &h.meta,
                &mut out
            ));
        }
        LoneRow::OwnExecuted => {
            let mut out = Vec::new();
            let epoch = h.core.lease.held_epoch().unwrap_or(1);
            let (o, _) = h.core.holder_execute(
                h.clk(),
                epoch,
                rid,
                &op,
                &Default::default(),
                (Asker::Own, false),
                &h.meta,
                &mut out,
            );
            assert!(matches!(o, MutateOutcome::Accepted { .. }), "{o:?}");
        }
    }
    assert_unshipped_root_row(h, rid);
    op
}

/// The own client's answer from such a row, through `finish`'s gate: held for
/// the archive when the row's rule says so (whatever outcome it is told as),
/// and given at once from a lone root's own row. The steps are the root
/// path's in-doubt resolution of an op that was forwarded and then won the
/// lease (`resolve_in_doubt_then_execute`, then `finish`), which the delegate
/// path's own-client dedup of such a row shares: the client entry is made
/// while the node holds no lease and has sent the op once.
#[test]
fn sr18_a_lone_roots_own_answer_follows_the_rows_rule_not_the_outcomes() {
    for kind in LoneRow::ALL {
        let mut h = Harness::new(1);
        h.core.cfg.delegation = true;
        h.core.cfg.p2p = true;
        let rid = h.rid(7);
        let op = create_at_root(&h, "own7");
        h.step(Event::Submit {
            policy: Policy::Client,
            rid,
            op,
            tag: Default::default(),
        });
        h.core
            .clients
            .get_mut(&rid)
            .unwrap_or_else(|| panic!("{kind:?}: no client"))
            .attempts = 1;
        h.hold(1, None);
        journal_lone_row(&mut h, kind, rid, "own7b");
        let mut out = Vec::new();
        let outcome = h
            .core
            .resolve_in_doubt_then_execute(h.clk(), rid, 1, &h.meta, &mut out);
        h.core.finish(h.clk(), rid, outcome, &h.meta, &mut out);
        if kind.waits() {
            assert!(
                !own_final(&out, rid),
                "{kind:?}: the own client was answered from the unshipped row on the lone shortcut: {out:?}"
            );
            // Nor released by the next round before the row ships.
            let parked_by_finish = h.core.stats.answers_held_root_row_finish_holding;
            let mut early = Vec::new();
            h.core.complete_ready(h.clk(), &h.meta, &mut early);
            assert!(
                !own_final(&early, rid),
                "{kind:?}: a parked answer was released before the row shipped: {early:?}"
            );
            // (And not released to be parked again: `park_released` derives
            // the row's rule too, so the park stays and `finish`'s gate does
            // not decide it a second time.)
            assert_eq!(
                h.core.stats.answers_held_root_row_finish_holding, parked_by_finish,
                "{kind:?}: the park was released and parked again by the finish gate"
            );
            let released = h.archive_lands();
            assert!(
                own_final(&released, rid),
                "{kind:?}: not answered once the row shipped: {released:?}"
            );
        } else {
            assert!(
                own_final(&out, rid),
                "{kind:?}: a lone root's own answer from its own row waited: {out:?}"
            );
        }
    }
}

/// The replay drain's forget follows the row's rule too (both of its sites:
/// the drain tick and the local replay): an entry whose rid is a lone root's
/// settle refusal (told as `Abandoned` or as the dropped errno) is kept until
/// the archive carries the row, and one whose row is the own client's
/// executed op is forgotten at once.
fn drain_case(tick: bool) {
    for kind in LoneRow::ALL {
        // (The designation's refusal of an own rid is settled by the drain's
        // other arms whatever its row says: the asker rule is not what judges
        // it here; `sr18` pins its answer.)
        if matches!(kind, LoneRow::OwnRefusal) {
            continue;
        }
        let mut h = lone_root();
        let rid = h.rid(9);
        let op = journal_lone_row(&mut h, kind, rid, "own9");
        h.meta
            .queue_replay(rid, &op, &Default::default())
            .expect("queued");
        let queued = |h: &Harness| {
            h.meta
                .pending_replays()
                .expect("replays")
                .iter()
                .any(|q| q.rid == rid)
        };
        assert!(queued(&h), "{kind:?}: not queued");
        let drain = |h: &mut Harness| {
            let mut out = Vec::new();
            if tick {
                h.core.on_drain_tick(h.clk(), &h.meta, &mut out);
            } else {
                h.core
                    .replay_queue_locally(h.clk(), &h.meta, &mut out)
                    .expect("drain");
            }
        };
        drain(&mut h);
        if kind.waits() {
            assert!(
                queued(&h),
                "{kind:?} (tick: {tick}): the entry was forgotten on an unshipped settle refusal"
            );
            h.archive_lands();
            drain(&mut h);
            // (A dropped op's entry is
            // settled by the drain's other arms, not forgotten here: only the
            // hold is judged for it.)
            if matches!(kind, LoneRow::SettleAbandoned) {
                assert!(
                    !queued(&h),
                    "{kind:?} (tick: {tick}): kept after the row shipped"
                );
            }
        } else {
            assert!(
                !queued(&h),
                "{kind:?} (tick: {tick}): a lone root's own row held its entry"
            );
        }
    }
}

#[test]
fn sr19_the_drain_tick_follows_the_rows_rule_at_a_lone_root() {
    drain_case(true);
}

#[test]
fn sr19l_the_local_replay_follows_the_rows_rule_at_a_lone_root() {
    drain_case(false);
}

// ---- the replay entry's unacked mark (NIT) ----

/// An own client left in doubt on a root row of its unshipped journal is
/// marked unacked for the recovery's replay; the mark goes when the client is
/// told, so that a recovery that never comes leaves nothing behind.
#[test]
fn sr20_the_unacked_mark_goes_when_the_client_is_told() {
    let mut h = Harness::new(1);
    h.core.cfg.delegation = true;
    h.core.cfg.p2p = true;
    let rid = h.rid(7);
    let op = create_at_root(&h, "own7");
    h.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op,
        tag: Default::default(),
    });
    assert!(h.core.clients.contains_key(&rid), "no client");
    let mut out = Vec::new();
    h.core
        .own_answer_in_doubt(h.clk(), rid, RowCommit::LONE, false, &h.meta, &mut out);
    assert!(
        h.core.replay.unacked.contains(&rid),
        "an own answer left in doubt on its root row was not marked unacked"
    );
    h.core.clients.get_mut(&rid).expect("client").answered_by =
        Some(crate::AnswerSource::Sequenced(RowCommit::LONE));
    let mut out = Vec::new();
    h.core.finish(
        h.clk(),
        rid,
        MutateOutcome::Accepted {
            epoch: 1,
            records: Vec::new(),
        },
        &h.meta,
        &mut out,
    );
    assert!(own_final(&out, rid), "{out:?}");
    assert!(
        !h.core.replay.unacked.contains(&rid),
        "the mark outlived the client's answer"
    );
}
