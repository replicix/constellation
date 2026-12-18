//! Q-ACKFIX-NOTHOLDER-HOLD (`sticky-s4-root-restart+s3ack` seeds 166, 215,
//! 1128 at the lease-reads arm): a sticky delegate that took the lease, was
//! deposed before its takeover gate opened, and left its own stream stopped.
//! The next root inherits the generation live (it is non-stealable, only its
//! holder ends it) and holds every op of another node under it for ever. The
//! holder releases the whole stream to the root, rowless at the cut its rows
//! reach, and offers the note again until the root has it.
//! A child of `tests`.

use super::ackfix::holder;
use super::*;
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
    assert!(h.core.dl.mine[&7].dirs.is_empty(), "the subtree is still held");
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
