//! Q-ACKFIX-NOTHOLDER-HOLD (`sticky-s4-root-restart+s3ack` seeds 166, 215,
//! 1128 at the lease-reads arm): a sticky delegate that took the lease, was
//! deposed before its takeover gate opened, and left its own stream stopped.
//! The next root inherits the generation live (it is non-stealable, only its
//! holder ends it) and holds every op of another node under it for ever. The
//! holder releases the whole stream to the root, rowless at the cut its rows
//! reach, and offers the note again until the root has it.
//! A child of `tests`.

use super::ackfix::holder;
use super::delegate::StickyReleaseCmd;
use super::*;
use constellation_fs_core::Ino;
use constellation_meta::SubtreeKind;

/// The node-3 holder of sticky stream 7 (root node 1) that took the lease, had
/// its takeover gate stop the stream (`strand_for_takeover` marks it ended at
/// the gate, the gate stops it), and is deposed: the steps of the deposition.
/// `rows`: a batch of the stream still unanswered by the root.
fn deposed_holder(rows: bool, gate_mark: bool) -> (Harness, Vec<Action>) {
    let (mut h, _dir) = holder(SubtreeKind::Sticky);
    if gate_mark {
        h.meta.strand_for_takeover(2, &[7], None).unwrap();
    }
    if rows {
        // A batch the root has not answered: the stream is not drained.
        h.core.dl.mine.get_mut(&7).expect("the stream").inflight = Some((OpId(900), 1));
    }
    h.core.dl.mine.get_mut(&7).expect("the stream").stopped = true;
    let mut out = Vec::new();
    h.core.deleg_on_lease_gone(h.clk(), &h.meta, &mut out);
    out.extend(poke(&mut h));
    (h, out)
}

/// Seed 166's shape: deposed before the gate opened, the holder releases the
/// whole stream at the cut its rows reach.
#[test]
fn a_holder_deposed_before_its_gate_opened_releases_its_stream() {
    let (h, out) = deposed_holder(false, true);
    let idx = h.meta.delegate_idx(7).unwrap();
    assert_eq!(
        release_cut_to(&out, 1),
        Some(idx),
        "no whole release at the stream's index {idx}: {out:?}"
    );
    assert!(
        h.core.dl.mine[&7].dirs.is_empty(),
        "the subtree is still held"
    );
}

/// The note went to a node that was not the lease holder yet (refused, or
/// lost): it is offered again, to the root the holder names by then, until the
/// root has ended the generation.
#[test]
fn the_release_note_is_offered_again_to_the_root_the_holder_names() {
    let (mut h, _) = deposed_holder(false, true);
    assert_eq!(h.core.stats.deleg_release_note_resent, 0);
    h.core.lease.cached_holder = Some(2);
    let mut out = Vec::new();
    for _ in 0..8 {
        h.advance(1_000);
        out.extend(poke(&mut h));
    }
    let idx = h.meta.delegate_idx(7).unwrap();
    assert_eq!(
        release_cut_to(&out, 2),
        Some(idx),
        "the note never reached the new root: {out:?}"
    );
    assert!(h.core.stats.deleg_release_note_resent >= 1);
    assert!(
        h.core.dl.mine[&7].release.is_some(),
        "the release is pending until the root ends the generation"
    );
}

/// A batch the root has not answered: the stream is not drained, so no release
/// goes (what is in flight reaches the root first).
#[test]
fn a_stopped_stream_with_an_unanswered_batch_is_not_released() {
    let (h, out) = deposed_holder(true, true);
    let d = &h.core.dl.mine[&7];
    assert!(
        release_note_to(&out, 1).is_none(),
        "released behind an unanswered batch: {out:?}"
    );
    assert!(d.release.is_none() && !d.dirs.is_empty());
}

/// A stream the gate did not end (no mark) is not the holder's to release on
/// a deposition: the claim or the root's own end covers it.
#[test]
fn a_stopped_stream_the_gate_did_not_end_is_not_released_on_a_deposition() {
    let (h, out) = deposed_holder(false, false);
    assert!(release_note_to(&out, 1).is_none(), "released: {out:?}");
    assert!(h.core.dl.mine[&7].release.is_none());
}

/// A sticky holder of stream 7 (root node 1) with two rows it executed, none
/// of them acknowledged by a root (`streamed_through` 0), whose takeover gate
/// ran: the strand takes the rows out of the journal (they replay by rid as
/// root rows) and sets the stream's counter to the log's index. Returns the
/// harness after the gate completed.
fn gate_ran_over_two_rows() -> (Harness, Ino) {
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
            LogRecord::delegate_one(3, 7, dir, SubtreeKind::Sticky),
        ],
    )
    .unwrap();
    let mut out = Vec::new();
    h.core.delegation_sync(h.clk(), &h.meta, &mut out);
    for n in 1..=2 {
        let op = MutateOp::Create {
            parent: dir,
            name: format!("r{n}"),
            ino: h.meta.allocate_ino(dir).unwrap(),
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        let rid = Rid {
            node: 3,
            incarnation: 1,
            seq: n,
        };
        let tag = constellation_meta::locks::LockTag::NONE;
        let (_, idx) = h
            .meta
            .delegate_execute(&op, Some(rid), 7, Default::default(), &tag, Now::same(0))
            .unwrap();
        assert_eq!(idx, n);
    }
    assert_eq!(h.meta.delegate_idx(7).unwrap(), 2);
    assert_eq!(h.core.dl.mine[&7].streamed_through, 0);
    h.hold(
        2,
        Some(PendingGate {
            epoch: 2,
            takeover: true,
            marker_shipped: true,
            drained: false,
            fast_prev: false,
            backup_tail_epoch: Some(1),
            shippable: true,
            fence_only: false,
        }),
    );
    h.core.complete_gate(h.clk(), &h.meta, &mut out);
    assert!(
        h.meta.deleg_ended_at_gate(7).unwrap(),
        "the gate marked nothing"
    );
    assert!(h.core.dl.mine[&7].stopped, "the gate left it running");
    (h, dir)
}

/// V1 (review): rows executed under the stream and not yet acknowledged when
/// the gate strands. The strand sets the stream's counter to the log's index
/// (`settle_deleg_idx_at_log_tx`; the rows the gate re-appended count, the
/// others leave the journal and replay by rid as root rows). Rows the gate
/// re-appended and its tenure never committed are above the holder's append
/// cap (`holder_append_cap`): the release does not end the generation past
/// them, whatever the root acknowledged (it would be a capped, unsealed end).
/// That shape stays held (availability): nothing is lost to the release.
#[test]
fn a_gate_stranded_stream_with_uncommitted_rows_is_not_released() {
    let (mut h, _dir) = gate_ran_over_two_rows();
    let at = h.meta.log_stream_idx(7).unwrap();
    assert_eq!(
        h.meta.delegate_idx(7).unwrap(),
        at,
        "the counter is not the log's index"
    );
    let rows = h.meta.delegate_rows_for_audit(7).unwrap();
    assert!(
        rows.iter().all(|(idx, ..)| *idx <= at),
        "a stranded row stayed in the stream: {rows:?} (log index {at})"
    );
    let mut out = Vec::new();
    h.core.deposed(h.clk(), 1, 3, 2, &h.meta, &mut out);
    out.extend(poke(&mut h));
    // The root has them all.
    {
        let d = h.core.dl.mine.get_mut(&7).unwrap();
        d.streamed_through = at;
        d.inflight = None;
    }
    out.extend(poke(&mut h));
    assert!(
        h.core.holder_append_cap(7, &h.meta) < at,
        "the rows are committed: the case is not the capped one"
    );
    assert!(
        release_note_to(&out, 1).is_none() && h.core.dl.mine[&7].release.is_none(),
        "released past rows its tenure never committed: {out:?}"
    );
}

/// The lease is held (this node's own tenure, the gate pending or regained):
/// the gate stays the only end. No release is queued, and a whole release that
/// is queued anyway does not go.
#[test]
fn a_stopped_stream_is_not_released_while_this_node_holds_the_lease() {
    let (mut h, dir) = holder(SubtreeKind::Sticky);
    h.meta.strand_for_takeover(2, &[7], None).unwrap();
    h.core.dl.mine.get_mut(&7).expect("the stream").stopped = true;
    h.hold(2, None);
    // (Called directly: the next event would be the claim's own release of
    // the stream, a different path.)
    h.core.deleg_release_gate_stopped(h.clk(), &h.meta);
    assert!(
        h.core.dl.sticky_cmds.is_empty(),
        "a release was queued under this node's own lease"
    );
    h.core.dl.sticky_cmds.push(StickyReleaseCmd {
        op: None,
        started: h.clk().wait,
        deadline: h.clk().wait.plus(60_000),
        parts: BTreeMap::from([(7, BTreeSet::from([dir]))]),
        handover: false,
        root: 0,
        made_at: h.core.dl.step,
        idle: 0,
        why: StickyEnd::Command,
    });
    let mut out = Vec::new();
    h.core.sticky_release_progress(h.clk(), &h.meta, &mut out);
    assert!(release_note_to(&out, 1).is_none(), "released: {out:?}");
    let d = &h.core.dl.mine[&7];
    assert!(d.release.is_none() && !d.dirs.is_empty());
}

/// The note is never offered to this node itself: its own tenure's gate is the
/// end (the holder the stream names is this node).
#[test]
fn the_release_note_is_not_offered_to_this_node() {
    let (mut h, _) = deposed_holder(false, true);
    h.core.lease.cached_holder = Some(3);
    let before = h.core.stats.deleg_release_note_resent;
    let mut out = Vec::new();
    for _ in 0..8 {
        h.advance(1_000);
        out.extend(poke(&mut h));
    }
    assert_eq!(h.core.stats.deleg_release_note_resent, before);
    assert!(
        release_note_to(&out, 3).is_none(),
        "sent to itself: {out:?}"
    );
}

/// A queued command that asks for part of the stream does not make the whole
/// release, and one that asks for no mark's stream releases nothing.
#[test]
fn a_queued_command_on_an_unmarked_stopped_stream_releases_nothing() {
    let (mut h, dir) = holder(SubtreeKind::Sticky);
    h.core.dl.mine.get_mut(&7).expect("the stream").stopped = true;
    h.core.dl.sticky_cmds.push(StickyReleaseCmd {
        op: None,
        started: h.clk().wait,
        deadline: h.clk().wait.plus(60_000),
        parts: BTreeMap::from([(7, BTreeSet::from([dir]))]),
        handover: false,
        root: 0,
        made_at: h.core.dl.step,
        idle: 0,
        why: StickyEnd::Command,
    });
    let mut out = poke(&mut h);
    out.extend(poke(&mut h));
    assert!(release_note_to(&out, 1).is_none(), "released: {out:?}");
    assert!(h.core.dl.mine[&7].release.is_none());
}

/// A deposition of an unmarked stopped stream queues nothing.
#[test]
fn a_deposition_of_an_unmarked_stopped_stream_queues_no_release() {
    let (h, _out) = deposed_holder(false, false);
    assert!(h.core.dl.sticky_cmds.is_empty());
}

/// A partial command (an operator's) on a marked stopped stream: the whole
/// release is queued beside it, and only that ends the stream.
#[test]
fn a_partial_command_does_not_stand_for_the_whole_release() {
    let (mut h, dir) = holder(SubtreeKind::Sticky);
    h.meta.strand_for_takeover(2, &[7], None).unwrap();
    h.core.dl.mine.get_mut(&7).expect("the stream").stopped = true;
    // A second subtree the stream holds: a command for the first alone.
    let extra = h.meta.allocate_ino(dir).unwrap();
    h.core.dl.mine.get_mut(&7).unwrap().dirs.insert(extra);
    h.core.dl.sticky_cmds.push(StickyReleaseCmd {
        op: None,
        started: h.clk().wait,
        deadline: h.clk().wait.plus(60_000),
        parts: BTreeMap::from([(7, BTreeSet::from([dir]))]),
        handover: false,
        root: 0,
        made_at: h.core.dl.step,
        idle: 0,
        why: StickyEnd::Command,
    });
    h.core.deleg_release_gate_stopped(h.clk(), &h.meta);
    assert_eq!(
        h.core.dl.sticky_cmds.len(),
        2,
        "the partial command stood for the whole release"
    );
}
