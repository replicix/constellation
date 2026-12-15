//! ADR-87 (ackfix), the holder side: under `ack=local` another node's write
//! is answered only once it is in the bucket (or, in a continuation epoch of
//! two or more members, on the epoch's group). A child of `tests` (it uses
//! its `Harness` and fixtures). Every test drives events through the core;
//! where a step stands for a driver or a peer (a segment applied, a member's
//! ack) the test says so.

use super::root_own_sticky::{
    archive_and_step, forward_into, own_grant_of, root_dominates, root_with_peer, submit_in,
};
use super::route_fence_executor::{
    advance_to, designee, forward as designee_forward, outcome_to as designee_outcome_to,
    park_a_forward, ran, reach_deps, root_renews,
};
use super::step4_sticky::{
    abandon_node, answer_of, control_delegate, root_with_two_dirs, sticky_gen_of, void_reqs,
};
use super::*;
use crate::core::{Asker, CommitRule};
use crate::replica::Replica;
use constellation_fs_core::Ino;
use constellation_meta::{GroupOn, Position, SubtreeKind};

/// What an archive-class answer looks like in `Stats::ack_classes`.
const ARCHIVE: usize = 3;

/// Node 3 holds generation 7 of `/d` as `kind` (the root is node 1), installed
/// from the log, its first renewal answered.
pub(super) fn holder(kind: SubtreeKind) -> (Harness, Ino) {
    let mut h = Harness::new(3);
    h.core.cfg.delegation = true;
    h.core.cfg.p2p = true;
    h.core.lease.cached_holder = Some(1);
    let dir = h.meta.allocate_ino(ROOT_INO).unwrap();
    Replica::apply_segment(
        &h.meta,
        1,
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
            LogRecord::delegate_one(3, 7, dir, kind),
        ],
    )
    .unwrap();
    let mut out = Vec::new();
    h.core.delegation_sync(h.clk(), &h.meta, &mut out);
    assert_eq!(
        h.core.dl.mine[&7].non_stealable,
        kind != SubtreeKind::Placed
    );
    root_renews(&mut h);
    (h, dir)
}

/// Node `from`'s create of `name` in `dir`, rid sequence `seq`, request
/// `req`, forwarded to node 3 and routed by generation 7; the inode it
/// names.
pub(super) fn forward(
    h: &mut Harness,
    dir: Ino,
    from: NodeId,
    (seq, req): (u64, u64),
    name: &str,
) -> (Vec<Action>, Ino) {
    let ino = h.meta.allocate_ino(dir).unwrap();
    let out = h.step(Event::Peer {
        from,
        msg: PeerMsg::MutateRequest {
            req: OpId(req),
            rid: Rid {
                node: from,
                incarnation: 1,
                seq,
            },
            op: MutateOp::Create {
                parent: dir,
                name: name.into(),
                ino,
                mode: 0o644,
                uid: 0,
                gid: 0,
            },
            acked_through: 0,
            deps: Position::ZERO,
            applied: 0,
            tag: Default::default(),
            settle: false,
            routed_gen: 7,
            touched_gen: 7,
            inbox_ever: false,
            echo: None,
            df: Default::default(),
        },
    });
    (out, ino)
}

/// The reply to request `req` sent to node `to` in `out`: its outcome and
/// position.
pub(super) fn reply(out: &[Action], to: NodeId, req: u64) -> Option<(MutateOutcome, Position)> {
    sends(out).into_iter().find_map(|(t, m)| match m {
        PeerMsg::MutateReply {
            req: r,
            outcome,
            position,
            ..
        } if t == to && *r == OpId(req) => Some((outcome.clone(), *position)),
        _ => None,
    })
}

pub(super) fn accepted_to(out: &[Action], to: NodeId, req: u64) -> bool {
    matches!(
        reply(out, to, req),
        Some((MutateOutcome::Accepted { .. }, _))
    )
}

/// A segment carrying the create of `ino` as row `(7, idx)` of the
/// generation is applied here, and the core looks at its parks, as the tail
/// apply path does.
pub(super) fn log_carries(
    h: &mut Harness,
    seq: u64,
    (dir, name, ino): (Ino, &str, Ino),
    idx: u64,
) -> Vec<Action> {
    Replica::apply_segment(
        &h.meta,
        seq,
        1,
        0,
        &[],
        &[(7, idx)],
        &[LogRecord::Create {
            parent: dir,
            name: name.into(),
            ino,
            mode: 0o644,
            uid: 0,
            gid: 0,
            time_ns: 9,
        }],
    )
    .unwrap();
    let mut out = Vec::new();
    h.core.delegation_sync(h.clk(), &h.meta, &mut out);
    h.core.complete_ready(h.clk(), &h.meta, &mut out);
    out
}

/// The row batch of generation 7 the holder sent to the root, after the
/// driver's sync of the store: `(req, round, last index)`.
fn batch_after_sync(h: &mut Harness, out: &[Action], through: u64) -> (OpId, u64, u64) {
    assert!(
        out.iter().any(|a| matches!(
            a,
            Action::SyncDelegStream { gen: 7, through: t } if *t == through
        )),
        "no sync asked: {out:?}"
    );
    h.meta.sync().unwrap();
    let out = h.step(Event::DelegStreamSynced {
        gen: 7,
        through,
        ok: true,
    });
    stream_batch(&out, 1)
        .map(|(req, round, _, last)| (req, round, last))
        .unwrap_or_else(|| panic!("no batch to the root: {out:?}"))
}

/// The root's acknowledgement of a batch: it appended through `through`; its
/// journal counts `committed`; its epoch group holds `on_group`.
fn root_ack(req: OpId, round: u64, through: u64, committed: u64, on_group: u64) -> Event {
    Event::Peer {
        from: 1,
        msg: PeerMsg::DelegateStreamAck {
            req,
            gen: 7,
            round,
            through,
            committed,
            refused: false,
            archive_bound: false,
            committed_on_group: on_group,
        },
    }
}

fn archive_rule() -> CommitRule {
    CommitRule::Group {
        version: 0,
        members: 0,
        on: GroupOn::Archive,
    }
}

/// U1: the commit rule of a non-stealable generation by asker: a remote
/// asker waits for the archive, the holder's own client does not.
#[test]
fn u1_a_non_stealable_generation_waits_for_the_archive_for_a_remote_asker() {
    let (h, _dir) = holder(SubtreeKind::Sticky);
    assert!(!h.core.cfg.ack_s3);
    assert_eq!(h.core.deleg_rule(7, Asker::Remote), archive_rule());
    assert_eq!(h.core.deleg_rule(7, Asker::Own), CommitRule::Final);
    assert!(h.core.ns_rows_wait_for_root(Asker::Remote));
    assert!(!h.core.ns_rows_wait_for_root(Asker::Own));
    // The designation is the same class.
    let (h, _dir) = holder(SubtreeKind::Designated);
    assert_eq!(h.core.deleg_rule(7, Asker::Remote), archive_rule());
    assert_eq!(h.core.deleg_rule(7, Asker::Own), CommitRule::Final);
}

/// G1 (guard for M20): a placed generation's rule is unchanged under
/// `ack=local`: its group, for either asker.
#[test]
fn g1_a_placed_generations_rule_is_unchanged() {
    let (h, _dir) = holder(SubtreeKind::Placed);
    let d = &h.core.dl.mine[&7];
    let group = CommitRule::Group {
        version: d.group_version,
        members: d.group_backups.len(),
        on: GroupOn::Delegate,
    };
    assert_eq!(h.core.deleg_rule(7, Asker::Remote), group);
    assert_eq!(h.core.deleg_rule(7, Asker::Own), group);
}

/// U2: a peer's forward at a sticky holder that is not the root runs, and
/// its answer waits: neither the root's journal (`root_committed`) nor a
/// backup group's ack releases it; the segment carrying the row does, with
/// the archive's class. The root's word and the backup's ack are set on the
/// holder's state directly (what their acknowledgements raise).
#[test]
fn u2_a_peers_forward_at_a_sticky_holder_waits_for_the_log() {
    let (mut h, dir) = holder(SubtreeKind::Sticky);
    let (out, ino) = forward(&mut h, dir, 2, (1, 500), "f");
    assert_eq!(
        h.core.dl.mine[&7].executed, 1,
        "the forward did not run: {out:?}"
    );
    assert!(
        reply(&out, 2, 500).is_none(),
        "answered before the log carries the row: {out:?}"
    );
    assert!(h.core.has_stream_parks(), "the answer is not parked");
    let d = h.core.dl.mine.get_mut(&7).unwrap();
    d.streamed_through = 1;
    d.root_committed = 1;
    d.group_backups = vec![4];
    d.backup = Some(4);
    d.backup_acked = 1;
    let mut out = Vec::new();
    h.core.complete_ready(h.clk(), &h.meta, &mut out);
    assert!(
        reply(&out, 2, 500).is_none(),
        "released by the root's journal or a backup: {out:?}"
    );
    assert!(h.core.has_stream_parks());
    let out = log_carries(&mut h, 2, (dir, "f", ino), 1);
    assert!(accepted_to(&out, 2, 500), "{out:?}");
    assert!(!h.core.has_stream_parks());
    assert_eq!(h.core.stats.ack_classes[ARCHIVE], 1);
}

/// A settle's refusal at a sticky holder, another node's: the holder has no
/// outcome for the rid, refuses it for good as a row of its stream, and the
/// answer waits for the log like any peer's. Its requester must hear `Held`
/// after the hold interval, as a retry's parked answer does: silent, a holder
/// cut from its root looks dead to a settle that reached it once, so no
/// ADR-77 hold begins (`sticky-holder-root-cut-requester-too` seed 160).
#[test]
fn u2h_a_settle_refused_for_the_log_tells_its_requester_held() {
    let (mut h, dir) = holder(SubtreeKind::Sticky);
    let ino = h.meta.allocate_ino(dir).unwrap();
    let out = h.step(Event::Peer {
        from: 2,
        msg: PeerMsg::MutateRequest {
            req: OpId(500),
            rid: Rid {
                node: 2,
                incarnation: 1,
                seq: 1,
            },
            op: MutateOp::Create {
                parent: dir,
                name: "f".into(),
                ino,
                mode: 0o644,
                uid: 0,
                gid: 0,
            },
            acked_through: 0,
            deps: Position::ZERO,
            applied: 0,
            tag: Default::default(),
            settle: true,
            routed_gen: 7,
            touched_gen: 7,
            inbox_ever: false,
            echo: None,
            df: Default::default(),
        },
    });
    assert_eq!(
        h.core.stats.settles_refused, 1,
        "the settle was not refused for good here: {out:?}"
    );
    assert!(
        reply(&out, 2, 500).is_none(),
        "answered before the log carries the refusal: {out:?}"
    );
    assert!(h.core.has_stream_parks(), "the refusal is not parked");
    let [timer] = timers(&out, TimerKind::HeldReply)[..] else {
        panic!("no single held-reply timer for the parked refusal: {out:?}");
    };
    h.advance(h.core.cfg.recall_hold_ms);
    let out = h.step(Event::Timer { id: timer });
    assert!(
        matches!(reply(&out, 2, 500), Some((MutateOutcome::Held { .. }, _))),
        "the requester was not told the refusal is held: {out:?}"
    );
    assert!(h.core.has_stream_parks(), "the hold released the refusal");
}

/// U2g, the holder's half: the root's word that its epoch group holds the
/// row (`committed_on_group`) releases the answer; the root's `committed`
/// alone (an epoch of one sends 0 there) does not. The acknowledgements are
/// the real events of a root answering the holder's batch.
#[test]
fn u2g_the_roots_epoch_group_word_releases_a_peers_answer() {
    let (mut h, dir) = holder(SubtreeKind::Sticky);
    let (out, _ino) = forward(&mut h, dir, 2, (1, 500), "f");
    assert!(reply(&out, 2, 500).is_none(), "{out:?}");
    let (req, round, last) = batch_after_sync(&mut h, &out, 1);
    assert_eq!(last, 1);
    let out = h.step(root_ack(req, round, 1, 1, 0));
    assert_eq!(
        h.core.dl.mine[&7].root_committed, 1,
        "the ack did not count"
    );
    assert!(
        reply(&out, 2, 500).is_none(),
        "released by the root's journal alone: {out:?}"
    );
    assert!(h.core.has_stream_parks());
    assert_eq!(h.core.dl.mine[&7].root_group_committed, 0);
    let out = h.step(root_ack(req, round, 1, 1, 1));
    assert_eq!(h.core.dl.mine[&7].root_group_committed, 1);
    assert!(
        accepted_to(&out, 2, 500),
        "not released by the group: {out:?}"
    );
    assert_eq!(h.core.stats.ack_classes[ARCHIVE], 1);
}

/// U3 (guard for M16): the holder's own client is answered `Final` at once,
/// from its own disk.
#[test]
fn u3_the_holders_own_client_is_answered_at_once() {
    let (mut h, dir) = holder(SubtreeKind::Sticky);
    let rid = h.rid(1);
    let op = MutateOp::Create {
        parent: dir,
        name: "own".into(),
        ino: h.meta.allocate_ino(dir).unwrap(),
        mode: 0o644,
        uid: 0,
        gid: 0,
    };
    let out = h.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op,
        tag: Default::default(),
    });
    assert_eq!(
        h.core.dl.mine[&7].executed, 1,
        "the op did not run here: {out:?}"
    );
    assert!(
        replies(&out).iter().any(|(r, reply)| {
            *r == rid && matches!(reply, ClientReply::Outcome(MutateOutcome::Accepted { .. }))
        }),
        "the holder's own client was made to wait: {out:?}"
    );
}

/// U3b (guard for M17): the holder's own client's settle, refused for good
/// under its own non-stealable generation, is journaled and answered
/// `Final`, not for the archive. Approximates the client's settle by the
/// call the client path makes (`delegate_try_execute` with `from` 0).
#[test]
fn u3b_the_holders_own_settle_refusal_stays_final() {
    let (mut h, dir) = holder(SubtreeKind::Sticky);
    let rid = h.rid(1);
    let op = MutateOp::Create {
        parent: dir,
        name: "own".into(),
        ino: h.meta.allocate_ino(dir).unwrap(),
        mode: 0o644,
        uid: 0,
        gid: 0,
    };
    let mut out = Vec::new();
    let taken = h.core.delegate_try_execute(
        h.clk(),
        0,
        None,
        rid,
        &op,
        Position::ZERO,
        0,
        &Default::default(),
        true,
        Default::default(),
        &h.meta,
        &mut out,
    );
    assert!(taken, "the settle was not taken here: {out:?}");
    assert_eq!(h.core.stats.settles_refused, 1, "no refusal was journaled");
    assert_eq!(
        h.meta.journal_classes_of_rid(rid).unwrap(),
        vec![RowCommit::FINAL]
    );
}

/// U4: a remote retry (dedup) of a non-stealable row is answered under the
/// archive's label, not the group's, and while the original answer is still
/// parked the retry is held, not answered.
#[test]
fn u4_a_remote_retry_of_a_sticky_row_is_answered_under_the_archives_label() {
    let (mut h, dir) = holder(SubtreeKind::Sticky);
    let (out, ino) = forward(&mut h, dir, 2, (1, 500), "f");
    assert!(reply(&out, 2, 500).is_none(), "{out:?}");
    // The same rid again while the answer waits: held, not answered.
    let (out, _) = forward(&mut h, dir, 2, (1, 501), "f");
    assert!(
        reply(&out, 2, 501).is_none(),
        "the retry was answered before the log carries the row: {out:?}"
    );
    // (The requester's retry replaced its first request: its resend is the
    // one answered.)
    let released = log_carries(&mut h, 2, (dir, "f", ino), 1);
    assert!(accepted_to(&released, 2, 501), "{released:?}");
    let before = h.core.stats.ack_classes[ARCHIVE];
    assert!(before >= 1);
    // A retry after the answer left: the dedup path, labelled as the
    // archive's.
    let (out, _) = forward(&mut h, dir, 2, (1, 502), "f");
    assert_eq!(h.core.stats.forward_dedup_hits, 1, "not a dedup: {out:?}");
    assert!(accepted_to(&out, 2, 502), "{out:?}");
    let classes = h.core.stats.ack_classes;
    assert_eq!(classes[ARCHIVE], before + 1, "{classes:?}");
    assert_eq!(
        (classes[0], classes[1], classes[2]),
        (0, 0, 0),
        "{classes:?}"
    );
}

/// U7r: under `ack=s3` a node adopts no epoch hold: it holds none, counts
/// the refusal, and its writes wait for the bucket.
#[test]
fn u7r_an_epoch_hold_is_not_adopted_under_ack_s3() {
    let mut h = Harness::new(1);
    h.core.cfg.ack_s3 = true;
    h.core.pr.carried = Some(crate::event::Carrier {
        node: 1,
        epoch: 1,
        expires_unix_ms: h.now.plus(10_000).0,
    });
    let adopted = h
        .core
        .adopt_epoch_hold(h.clk(), 1, crate::core::hold::Adopt::Fresh, &h.meta);
    assert!(!adopted, "adopted under ack=s3");
    assert!(!h.core.lease.epoch_held());
    assert_eq!(h.core.stats.epoch_hold_refused_under_s3, 1);
    assert_eq!(h.core.stats.epoch_hold_adopted_under_s3, 0);
    assert_eq!(
        h.meta.epoch_hold_record().unwrap(),
        None,
        "a record of a hold this node never took"
    );
    // Without `ack=s3` the same carrier adopts (the test's premise).
    let mut h = Harness::new(1);
    h.core.pr.carried = Some(crate::event::Carrier {
        node: 1,
        epoch: 1,
        expires_unix_ms: h.now.plus(10_000).0,
    });
    let adopted = h
        .core
        .adopt_epoch_hold(h.clk(), 1, crate::core::hold::Adopt::Fresh, &h.meta);
    assert!(adopted, "the carrier did not adopt without ack=s3");
    assert_eq!(h.core.stats.epoch_hold_refused_under_s3, 0);
}

/// U7d: the rule of a root asks for no epoch hold under `ack=s3`.
#[cfg(debug_assertions)]
#[test]
#[should_panic(expected = "epoch_held")]
fn u7d_root_rule_asserts_no_epoch_hold_under_ack_s3() {
    let mut h = Harness::new(1);
    h.core.cfg.ack_s3 = true;
    h.core.lease.adopt_epoch_hold(h.clk(), 1);
    assert!(h.core.lease.epoch_held());
    let _ = h.core.root_rule(Asker::Remote);
}

/// U7s (ADR-87): the sink of every adoption refuses under `ack=s3` itself:
/// a caller that skipped its own check still adds no hold.
#[test]
fn u7s_the_adoption_sink_refuses_under_ack_s3() {
    let mut h = Harness::new(1);
    h.core.cfg.ack_s3 = true;
    let adopted = h.core.adopt_epoch_hold_in_memory(h.clk(), 1, &h.meta);
    assert!(!adopted, "the sink adopted under ack=s3");
    assert!(!h.core.lease.epoch_held());
    assert_eq!(h.core.stats.epoch_hold_refused_under_s3, 1);
    assert_eq!(h.core.stats.epoch_hold_adopted_under_s3, 0);
    // Without ack=s3 the same call adopts (the test's premise).
    let mut h = Harness::new(1);
    assert!(h.core.adopt_epoch_hold_in_memory(h.clk(), 1, &h.meta));
    assert!(h.core.lease.epoch_held());
}

/// U10r (S-1): a root whose lease expired and that holds no epoch hold has
/// nothing that answers: a peer's forward under its own stream is answered
/// `AwaitingArchive`, and nothing is journaled. (Only an epoch hold's owner
/// is exempt from the renewal window of its own stream.)
#[test]
fn u10r_a_root_without_a_lease_or_hold_does_not_run_a_peers_forward() {
    let (mut h, dirs) = root_with_peer(Some(500));
    root_dominates(&mut h, dirs[0]);
    let d = own_grant_of(&h, dirs[0]).expect("the root holds a sticky grant on /w1");
    archive_and_step(&mut h);
    h.advance(60_000);
    assert!(!h.core.lease.epoch_held());
    assert!(!h.core.lease.holds_unexpired(h.clk(), &h.core.cfg));
    let tip = h.meta.journal_tip().unwrap();
    let out = forward_into(&mut h, dirs[0], 1, d.gen, false);
    assert_eq!(
        super::root_own_sticky::outcome_to(&out, 2),
        Some(MutateOutcome::AwaitingArchive {
            gen: d.gen,
            retry_ms: h.core.cfg.delegation_stream_tick_ms.max(10)
        }),
        "{out:?}"
    );
    assert_eq!(h.core.stats.ns_stale_forwards_fenced, 1);
    assert_eq!(h.core.dl.mine[&d.gen].executed, 0, "the forward ran");
    assert_eq!(
        h.meta.journal_tip().unwrap(),
        tip,
        "something was journaled"
    );
}

/// U9: `repair abandon` of a non-stealable stream is refused without
/// `--force`, by `--node` and by `--gen`, whatever the root has heard, with
/// the operator text; with `--force` it starts.
#[test]
fn u9_an_abandon_of_a_sticky_stream_is_refused_without_force() {
    let (mut h, gen) = super::step4_sticky::root_with_a_silent_sticky_holder();
    let refused = |out: &[Action], op: u64| match answer_of(out, op) {
        Some(Err(e)) => e,
        other => panic!("not refused: {other:?} {out:?}"),
    };
    let out = abandon_node(&mut h, 910, 3, None, false);
    let text = refused(&out, 910);
    for part in [
        "node 3's sticky or designated stream",
        "may be alive and cut off",
        "past the root's cursor",
        "are in the bucket or on the epoch's group, and are kept",
        "--force",
    ] {
        assert!(text.contains(part), "{part:?} missing from {text}");
    }
    let out = h.step(Event::Control {
        op: OpId(911),
        req: Control::Abandon {
            target: crate::AbandonTarget::Gen(gen),
            force: false,
        },
    });
    assert!(refused(&out, 911).contains("--force"));
    assert!(!h.core.dl.gens[&gen].ended);
    assert!(h.core.dl.abandons.is_empty(), "an abandon started");
    // Forced, it starts (and waits for the readers).
    let out = abandon_node(&mut h, 912, 3, None, true);
    assert!(answer_of(&out, 912).is_none(), "{out:?}");
    assert_eq!(void_reqs(&out).len(), 1, "{out:?}");
    assert_eq!(h.core.dl.abandons.len(), 1);
}

/// U9b (S-8): a forced abandon of a sticky stream reinstates no lock grant
/// the root handed it: its holder's lock state is unknown (it may have
/// rotated or released after its last archived row).
#[test]
fn u9b_a_forced_abandon_reinstates_no_handed_lock() {
    let (mut h, d1, _d2) = root_with_two_dirs();
    h.step(roster_ev(vec![1, 2, 3], WaitMs(i64::MAX)));
    h.core.roster.rebuild_audience_for_test();
    // A lock of node 4 on a file of `/d1`, live well past the abandon.
    let f = h.meta.allocate_ino(d1).unwrap();
    Replica::apply_segment(
        &h.meta,
        3,
        1,
        0,
        &[],
        &[],
        &[LogRecord::Create {
            parent: d1,
            name: "f".into(),
            ino: f,
            mode: 0o644,
            uid: 0,
            gid: 0,
            time_ns: 3,
        }],
    )
    .unwrap();
    let id = constellation_meta::locks::GrantId { node: 1, seq: 77 };
    h.meta.locks().install(constellation_meta::locks::Grant {
        id,
        node: 4,
        ino: f,
        mode: constellation_meta::locks::LockMode::Exclusive,
        until: WaitMs(h.now.0 + 600_000),
        recalled: false,
        gen: 0,
        confirmed: constellation_meta::locks::Grant::UNCONFIRMED,
        settled: false,
    });
    let (ok, out) = control_delegate(&mut h, 900, d1, 3, true);
    assert!(ok, "{out:?}");
    let gen = sticky_gen_of(&h, d1);
    h.core.lock_on_delegated(gen, &h.meta);
    assert!(
        h.meta.locks().get(id).is_none(),
        "the lock stayed in the root's table"
    );
    h.advance(h.core.cfg.delegation_ttl_ms + 1);
    h.advance_to_abandon_floor(gen);
    let out = abandon_node(&mut h, 910, 3, None, true);
    let voids = void_reqs(&out);
    assert!(
        !voids.is_empty() || answer_of(&out, 910).is_some(),
        "{out:?}"
    );
    let mut out = out;
    for (from, req, _) in voids {
        out = h.step(Event::Peer {
            from,
            msg: PeerMsg::DelegationRecalled { req },
        });
    }
    assert!(
        h.core.dl.gens[&gen].ended,
        "the abandon did not end: {out:?}"
    );
    assert_eq!(h.core.stats.lock_reinstated, 0, "a handed copy came back");
    assert!(
        h.meta.locks().get(id).is_none(),
        "the old record is back in the root's table"
    );
}

/// U10: under `ack=local` a non-stealable holder with no renewal answered
/// inside `ns_forward_fresh` answers a peer's forward `AwaitingArchive` and
/// journals nothing.
#[test]
fn u10_an_unrenewed_sticky_holder_answers_awaiting_archive_under_ack_local() {
    let (mut h, d1) = designee();
    assert!(!h.core.cfg.ack_s3);
    let fresh = h.core.dl_t().ns_forward_fresh;
    root_renews(&mut h);
    let sent = h.core.dl.mine[&7].answered_sent;
    advance_to(&mut h, sent.plus(fresh - 1));
    let out = designee_forward(&mut h, d1, 2, 1, (1, false), (7, 7), Position::ZERO);
    assert!(
        ran(&h, 2, 1),
        "a renewed holder did not run the forward: {out:?}"
    );
    let tip = h.meta.journal_tip().unwrap();
    advance_to(&mut h, sent.plus(fresh));
    let out = designee_forward(&mut h, d1, 2, 2, (2, false), (7, 7), Position::ZERO);
    assert_eq!(
        designee_outcome_to(&out, 2),
        Some(MutateOutcome::AwaitingArchive {
            gen: 7,
            retry_ms: h.core.cfg.delegation_stream_tick_ms.max(10)
        }),
        "{out:?}"
    );
    assert_eq!(h.core.stats.ns_stale_forwards_fenced, 1);
    assert!(!ran(&h, 2, 2), "the forward past the window was journaled");
    assert_eq!(h.meta.journal_tip().unwrap(), tip);
    assert_eq!(h.core.dl.mine[&7].executed, 1);
}

/// U10b: a peer's park released at a holder with no renewal inside the
/// window is answered `AwaitingArchive`, not `Stale`.
#[test]
fn u10b_a_park_released_unrenewed_is_answered_awaiting_archive() {
    let (mut h, d1) = designee();
    let fresh = h.core.dl_t().ns_forward_fresh;
    root_renews(&mut h);
    let sent = h.core.dl.mine[&7].answered_sent;
    advance_to(&mut h, sent.plus(fresh - 100));
    park_a_forward(&mut h, d1);
    advance_to(&mut h, sent.plus(fresh + 1));
    reach_deps(&mut h);
    let out = poke(&mut h);
    assert!(
        !ran(&h, 2, 1),
        "the parked forward ran without a fresh renewal"
    );
    assert_eq!(h.core.stats.ns_stale_parks_unrenewed, 1);
    assert_eq!(
        designee_outcome_to(&out, 2),
        Some(MutateOutcome::AwaitingArchive {
            gen: 7,
            retry_ms: h.core.cfg.delegation_stream_tick_ms.max(10)
        }),
        "{out:?}"
    );
}

/// U13: the answer to a remote's retry names the position of the rid's own
/// row, not `stream_applied`, which another thread's row can have raised.
/// (The raise is set through the replica: the fast path journals rows on
/// threads the core does not see.)
#[test]
fn u13_a_dedup_answer_to_a_remote_names_its_own_row() {
    let (mut h, dir) = holder(SubtreeKind::Sticky);
    let (_, ino) = forward(&mut h, dir, 2, (1, 500), "f");
    log_carries(&mut h, 2, (dir, "f", ino), 1);
    Replica::note_stream(&h.meta, 7, 5);
    assert_eq!(Replica::stream_applied(&h.meta, 7), 5);
    let (out, _) = forward(&mut h, dir, 2, (1, 501), "f");
    assert_eq!(h.core.stats.forward_dedup_hits, 1, "not a dedup: {out:?}");
    let (outcome, position) = reply(&out, 2, 501).unwrap_or_else(|| panic!("{out:?}"));
    assert!(
        matches!(outcome, MutateOutcome::Accepted { .. }),
        "{outcome:?}"
    );
    assert_eq!(
        position.streams.get(7),
        Some(1),
        "the retry's position is not its row's: {position:?}"
    );
}

/// U13b: the answer to a fresh execution names the row's own index, though
/// the replica's applied index of the stream is higher (an own client's row
/// the fast path journaled in between, set through the replica).
#[test]
fn u13b_a_fresh_answer_to_a_remote_names_its_own_row() {
    let (mut h, dir) = holder(SubtreeKind::Sticky);
    Replica::note_stream(&h.meta, 7, 5);
    let (out, ino) = forward(&mut h, dir, 2, (1, 500), "f");
    assert_eq!(h.core.dl.mine[&7].executed, 1, "{out:?}");
    // (Answered when the log carries the row; on a tree that answers at
    // once, now.)
    let released = log_carries(&mut h, 2, (dir, "f", ino), 1);
    let (outcome, position) = reply(&out, 2, 500)
        .or_else(|| reply(&released, 2, 500))
        .unwrap_or_else(|| panic!("{out:?} {released:?}"));
    assert!(
        matches!(outcome, MutateOutcome::Accepted { .. }),
        "{outcome:?}"
    );
    assert_eq!(
        position.streams.get(7),
        Some(1),
        "the answer names an index past its own row: {position:?}"
    );
}

/// U2s, the holder's half: `root_group_committed` is only raised by the
/// root's words (a later word of 0 leaves it), and a new root resets it.
#[test]
fn u2s_the_holders_group_word_is_only_raised_and_reset_with_a_new_root() {
    let (mut h, dir) = holder(SubtreeKind::Sticky);
    let (out, _) = forward(&mut h, dir, 2, (1, 500), "f");
    let (req, round, _) = batch_after_sync(&mut h, &out, 1);
    h.step(root_ack(req, round, 1, 1, 1));
    assert_eq!(h.core.dl.mine[&7].root_group_committed, 1);
    h.step(root_ack(req, round, 1, 1, 0));
    assert_eq!(
        h.core.dl.mine[&7].root_group_committed, 1,
        "a word of 0 lowered what the group held"
    );
    // The lease moves to another node: the new root's word starts afresh.
    h.core.lease.cached_holder = Some(2);
    poke(&mut h);
    assert_eq!(
        h.core.stats.deleg_restreams, 1,
        "no re-stream to the new root"
    );
    assert_eq!(h.core.dl.mine[&7].root_group_committed, 0);
}

/// U2r (ADR-55): the root's own sticky stream parks a peer's answer until
/// the root's own segment is applied: neither the shipped journal (which
/// raises `root_committed`) nor the archive landing releases it. The applied
/// segment is approximated by raising the log's index of the stream.
#[test]
fn u2r_a_peers_forward_at_the_roots_own_stream_waits_for_the_segment() {
    let (mut h, dirs) = root_with_peer(Some(500));
    root_dominates(&mut h, dirs[0]);
    let d = own_grant_of(&h, dirs[0]).expect("the root holds a sticky grant on /w1");
    archive_and_step(&mut h);
    let out = forward_into(&mut h, dirs[0], 1, d.gen, false);
    assert_eq!(
        h.core.dl.mine[&d.gen].executed, 1,
        "the forward did not run: {out:?}"
    );
    assert!(
        super::root_own_sticky::outcome_to(&out, 2).is_none(),
        "answered before the root's segment carries the row: {out:?}"
    );
    assert!(h.core.has_stream_parks());
    // The root's journal ships (the archive lands): its own copy counts for
    // nothing to a peer until the log carries the row.
    let tip = h.meta.journal_tip().unwrap();
    h.core.note_shipped(&[], tip);
    let mut out = Vec::new();
    h.core.complete_ready(h.clk(), &h.meta, &mut out);
    out.extend(poke(&mut h));
    assert!(
        super::root_own_sticky::outcome_to(&out, 2).is_none(),
        "released by the shipped journal: {out:?}"
    );
    let idx = h.meta.delegate_idx(d.gen).unwrap();
    assert_eq!(idx, 1);
    h.meta.note_log_idx(d.gen, idx).unwrap();
    let mut out = Vec::new();
    h.core.complete_ready(h.clk(), &h.meta, &mut out);
    assert!(
        matches!(
            super::root_own_sticky::outcome_to(&out, 2),
            Some(MutateOutcome::Accepted { .. })
        ),
        "not released by the log: {out:?}"
    );
    // The root's own client in the stream is `Final`, at once.
    let (rid, out) = submit_in(&mut h, 2, dirs[0], "mine");
    assert!(
        replies(&out).iter().any(|(r, reply)| {
            *r == rid && matches!(reply, ClientReply::Outcome(MutateOutcome::Accepted { .. }))
        }),
        "{out:?}"
    );
}

/// The acknowledgements to node 3 in `out`: `(req, through, committed,
/// committed_on_group)`.
fn acks_to_3(out: &[Action]) -> Vec<(OpId, u64, u64, u64)> {
    sends(out)
        .into_iter()
        .filter_map(|(to, m)| match m {
            PeerMsg::DelegateStreamAck {
                req,
                through,
                committed,
                committed_on_group,
                ..
            } if to == 3 => Some((*req, *through, *committed, *committed_on_group)),
            _ => None,
        })
        .collect()
}

/// The hold owner (node 1) of epoch 1 with `members`, and a placed
/// generation 7 of `/d` delegated to node 3 (the root's side of its stream).
fn epoch_root(members: Vec<NodeId>) -> Harness {
    let mut h = Harness::with(1, true);
    h.core.cfg.delegation = true;
    h.core.cfg.p2p = true;
    h.core.cfg.delegation_ttl_ms = 1_000;
    h.hold(1, None);
    h.adopt_hold_at(h.clk(), 1);
    h.core.pr.epoch_members = members;
    h.core.epoch = EpochState {
        open: true,
        active: true,
        ..Default::default()
    };
    h
}

/// A member's acknowledgement of the hold owner's journal through `through`.
fn member_acks(h: &mut Harness, member: NodeId, through: u64) -> Vec<Action> {
    h.step(Event::Peer {
        from: member,
        msg: PeerMsg::StreamAheadAck { epoch: 1, through },
    })
}

/// U2s, the root's half: `committed_on_group` is the stream index its epoch
/// group of two or more holds, at both sends (the push when a member acks,
/// the acknowledgement of a batch), and 0 outside such a group.
#[test]
fn u2s_the_root_sends_the_group_word_at_both_sends_and_only_in_a_group() {
    let mut h = epoch_root(vec![1, 4]);
    assert!(h.core.hold_group());
    let out = super::deleg_group::root_takes_a_delegates_batch(&mut h);
    assert_eq!(
        h.core.dl.gens[&7].cursor, 1,
        "the root did not append: {out:?}"
    );
    assert_eq!(
        acks_to_3(&out),
        vec![(OpId(10), 1, 0, 0)],
        "appended, held by no member: {out:?}"
    );
    // A member holds the journal: the push says so, in stream indexes.
    let tip = h.meta.journal_tip().unwrap();
    let mut out = member_acks(&mut h, 4, tip);
    out.extend(poke(&mut h));
    assert_eq!(
        acks_to_3(&out),
        vec![(OpId(10), 1, 1, 1)],
        "the push does not carry the group's word: {out:?}"
    );
    // A second batch: its acknowledgement carries the word too.
    let out = super::deleg_group::root_takes_batch_at(&mut h, 2);
    assert_eq!(
        h.core.dl.gens[&7].cursor, 2,
        "the root did not append: {out:?}"
    );
    assert_eq!(
        acks_to_3(&out),
        vec![(OpId(12), 2, 1, 1)],
        "the batch's acknowledgement does not carry the group's word: {out:?}"
    );
    // A node outside an epoch group sends 0 whatever it committed (a lone
    // root: the log carries the row).
    let mut h = Harness::new(1);
    h.core.cfg.delegation = true;
    h.core.cfg.p2p = true;
    h.core.cfg.delegation_ttl_ms = 1_000;
    h.hold(1, None);
    h.core.roster.make_singleton_for_test(h.core.cfg.node_id);
    h.core.lease.held.as_mut().unwrap().0.singleton = true;
    h.core.lease.held.as_mut().unwrap().0.ack_policy = replicix_objcas::AckPolicy::Local;
    h.core.ack.cfg_seen = None;
    h.core.ack.spans.clear();
    h.core.sync_cfg_spans(&h.meta);
    assert!(!h.core.hold_group());
    let out = super::deleg_group::root_takes_a_delegates_batch(&mut h);
    assert_eq!(acks_to_3(&out), vec![(OpId(10), 1, 0, 0)], "{out:?}");
    let tip = h.meta.journal_tip().unwrap();
    h.core.note_shipped(&[], tip);
    let out = poke(&mut h);
    assert_eq!(
        acks_to_3(&out),
        vec![(OpId(10), 1, 1, 0)],
        "a root outside an epoch group sent its word: {out:?}"
    );
}

/// U2gr (MUST-3): the root's own sticky stream in an epoch of two members.
/// Peer 2's two creates are stream indexes 1 and 2, at journal seqs far
/// above their indexes (the root journaled other rows first). A member that
/// acked through the first row's journal seq releases the first answer only:
/// the group's word is in stream indexes, never the member's journal seq.
#[test]
fn u2gr_the_roots_own_stream_releases_by_stream_index_in_an_epoch_of_two() {
    let (mut h, dirs) = root_with_peer(Some(500));
    root_dominates(&mut h, dirs[0]);
    let d = own_grant_of(&h, dirs[0]).expect("the root holds a sticky grant on /w1");
    archive_and_step(&mut h);
    // The epoch hold of node 1 with member 4 (the root's own journal is the
    // hold's, and the stream keeps its generation).
    h.adopt_hold_at(h.clk(), 1);
    h.core.pr.epoch_members = vec![1, 4];
    h.core.epoch = EpochState {
        open: true,
        active: true,
        ..Default::default()
    };
    assert!(h.core.hold_group());
    // Rows of the root's own, so that journal seqs and stream indexes part.
    for i in 0..5 {
        submit_in(&mut h, 10 + i, ROOT_INO, &format!("r{i}"));
    }
    let out = forward_into(&mut h, dirs[0], 1, d.gen, false);
    assert_eq!(
        h.core.dl.mine[&d.gen].executed, 1,
        "the forward did not run: {out:?}"
    );
    let first = h.meta.journal_tip().unwrap();
    let out2 = forward_into(&mut h, dirs[0], 2, d.gen, false);
    assert_eq!(h.core.dl.mine[&d.gen].executed, 2, "{out2:?}");
    let second = h.meta.journal_tip().unwrap();
    assert!(first > 2 && second > first, "seqs {first} {second}");
    let answered = |o: &[Action], seq: u64| {
        sends(o).into_iter().any(|(t, m)| {
            matches!(
                m,
                PeerMsg::MutateReply { req, outcome: MutateOutcome::Accepted { .. }, .. }
                    if t == 2 && *req == OpId(500 + seq)
            )
        })
    };
    assert!(
        !answered(&out, 1) && !answered(&out2, 2),
        "answered before a member held the rows: {out:?} {out2:?}"
    );
    // A member holds the journal through the first row only.
    let mut out = member_acks(&mut h, 4, first);
    out.extend(poke(&mut h));
    assert_eq!(
        h.core.dl.mine[&d.gen].root_group_committed, 1,
        "the group's word is not the first row's index: {out:?}"
    );
    assert!(
        answered(&out, 1),
        "the first row's answer was not released: {out:?}"
    );
    assert!(
        !answered(&out, 2),
        "the second row's answer was released: {out:?}"
    );
    let mut out = member_acks(&mut h, 4, second);
    out.extend(poke(&mut h));
    assert_eq!(h.core.dl.mine[&d.gen].root_group_committed, 2);
    assert!(answered(&out, 2), "{out:?}");
}

/// U2r, the group arm of `holder_append_uncommitted`: a backup's copy of a
/// lease holder's journal commits no append of a non-stealable stream's row
/// to another node (a takeover gate's re-append of this node's own rows),
/// where it does commit a placed generation's. Approximates the re-append by
/// journaling the row as an adopted transaction of origin `(7, 1)`, and the
/// backup's ack by the count its acknowledgement raises.
#[test]
fn u2r_b_a_backups_copy_commits_no_non_stealable_append() {
    let (mut h, dir) = holder(SubtreeKind::Sticky);
    // This node holds the lease, with node 2 as its listed backup.
    h.hold(5, None);
    let lease = replicix_objcas::Lease {
        ack_policy: replicix_objcas::AckPolicy::Backup,
        backups: vec![2],
        config_version: 2,
        ..super::lease_of(3, 5, h.now.plus(10_000).0)
    };
    h.core.lease.adopt(h.clk(), lease, super::tag(), None);
    h.core.roster.set_write_eligible_for_test(vec![2, 3]);
    let now = WaitMs(h.now.0);
    h.core.ack.peers.insert(
        2,
        crate::core::backup::BackupPeer {
            candidacy: 0,
            alive_at: now,
            short_since_progress: false,
            short_since: now,
            unreachable: false,
            answered: true,
            acked: 0,
            listed_at: Some(0),
            counted: 0,
            sent_through: 0,
            inflight: Default::default(),
            last_sent: WaitMs(0),
            last_progress: now,
            committed: true,
        },
    );
    let rid = Rid {
        node: 2,
        incarnation: 1,
        seq: 1,
    };
    let ino = h.meta.allocate_ino(dir).unwrap();
    h.meta
        .apply_adopted_records_from(
            &[
                LogRecord::Create {
                    parent: dir,
                    name: "f".into(),
                    ino,
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                    time_ns: 1,
                },
                LogRecord::Completed { rid },
            ],
            Some(rid),
            (7, 1),
        )
        .unwrap();
    assert!(h.meta.holder_append_tip() > 0, "the row is not an append");
    // The backup holds the journal.
    let tip = h.meta.journal_tip().unwrap();
    let peer = h.core.ack.peers.get_mut(&2).unwrap();
    (peer.acked, peer.counted) = (tip, tip);
    assert!(
        h.core.durable_jseq() >= tip,
        "the backup's ack did not count ({})",
        h.core.durable_jseq()
    );
    assert!(h.core.dl.mine.get(&7).is_some_and(|d| d.non_stealable));
    assert!(
        h.core.holder_append_uncommitted(7, 1, &h.meta),
        "a backup's copy committed a non-stealable stream's append"
    );
    // A placed generation's append is committed by it.
    h.core.dl.mine.get_mut(&7).unwrap().non_stealable = false;
    assert!(
        !h.core.holder_append_uncommitted(7, 1, &h.meta),
        "the control: the backup's copy commits a placed generation's append"
    );
}
