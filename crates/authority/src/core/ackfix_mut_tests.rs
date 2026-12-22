//! Extra tests for guards the mutation suite found unguarded (ADR-87).
//! A child of `tests`.

use super::route_fence_executor::root_renews;
use super::*;
use crate::replica::Replica;
use constellation_fs_core::Ino;
use constellation_meta::{Position, SubtreeKind};

const ARCHIVE: usize = 3;

/// Node 3 holds generation 7 of `/d` as `kind` (the root is node 1), installed
/// from the log, its first renewal answered.
fn holder(kind: SubtreeKind) -> (Harness, Ino) {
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
fn forward(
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
fn reply(out: &[Action], to: NodeId, req: u64) -> Option<(MutateOutcome, Position)> {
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

fn accepted_to(out: &[Action], to: NodeId, req: u64) -> bool {
    matches!(
        reply(out, to, req),
        Some((MutateOutcome::Accepted { .. }, _))
    )
}

/// A segment carrying the create of `ino` as row `(7, idx)` of the
/// generation is applied here, and the core looks at its parks, as the tail
/// apply path does.
fn log_carries(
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

/// M2: another node's retry of a non-stealable row that is still in the
/// delegate's journal (no park holds the first answer) waits for the archive
/// and is answered under the archive's label, not the group's.
#[test]
fn m2_a_retry_of_an_unshipped_sticky_row_is_labelled_archive() {
    let (mut h, dir) = holder(SubtreeKind::Sticky);
    let (out, ino) = forward(&mut h, dir, 2, (1, 500), "f");
    assert!(reply(&out, 2, 500).is_none(), "{out:?}");
    // The first answer's park is gone (the node restarted on its disk); the row is still in the journal.
    let mut h = Harness {
        core: Core::new(h.core.cfg.clone()),
        meta: h.meta,
        now: h.now.plus(1_000),
        honour_off: 0,
        wait_off: 0,
        manual_horizon: false,
        manual_release_record: false,
        unconfirmed_launder: false,
        cold_horizon: false,
        auto_echo: true,
        arrived: Stamp::Now,
    };
    let mut out = Vec::new();
    h.core.start(h.clk(), &h.meta, &mut out);
    h.core.lease.cached_holder = Some(1);
    h.core.delegation_sync(h.clk(), &h.meta, &mut out);
    assert!(
        h.core.dl.mine.contains_key(&7),
        "generation 7 not held again"
    );
    if h.core.dl.mine[&7].renew.is_some() {
        root_renews(&mut h);
    }
    let (out, _) = forward(&mut h, dir, 2, (1, 501), "f");
    assert_eq!(h.core.stats.forward_dedup_hits, 1, "not a dedup: {out:?}");
    assert!(
        reply(&out, 2, 501).is_none(),
        "the retry was answered before the log carries the row: {out:?}"
    );
    let released = log_carries(&mut h, 2, (dir, "f", ino), 1);
    assert!(accepted_to(&released, 2, 501), "{released:?}");
    let classes = h.core.stats.ack_classes;
    assert_eq!(classes[ARCHIVE], 1, "{classes:?}");
    assert_eq!(
        (classes[0], classes[1], classes[2]),
        (0, 0, 0),
        "{classes:?}"
    );
}
