//! `repair drop-held` in an epoch without S3: the record of the drop reaches the members as
//! committed, but never the log. Then the drop never happened (ADR-59 part B, D2), and what it
//! named must still be there for the next root.

use super::*;
use crate::core::kept::{KeptAnswer, KeptUnion, Target};
use crate::core::seal_tail::KeptSeal;
use constellation_fs_core::{ChunkInfo, Ino, Manifest};
use constellation_meta::BackupTx;
use replicix_chunkfmt::{ChunkHash, ChunkLayout};

const MEMBERS: [NodeId; 3] = [1, 2, 3];

fn root() -> Harness {
    let mut h = Harness::with(1, true);
    h.hold(1, None);
    h.adopt_hold_at(h.clk(), 1);
    h.core.pr.epoch_members = MEMBERS.to_vec();
    (h.core.epoch.open, h.core.epoch.active) = (true, true);
    h
}

fn member(node: NodeId) -> Harness {
    let mut h = Harness::with(node, true);
    h.core.cfg.kept_fetch_skipped = false;
    h.core.lease.cached_holder = Some(1);
    h.core.ship.max_epoch = 1;
    h.meta
        .persist_epoch(
            "1-1",
            &MEMBERS,
            &Default::default(),
            0,
            "active",
            Some((1, 1)),
        )
        .unwrap();
    h.core.pr.epoch_id = Some("1-1".into());
    (h.core.epoch.open, h.core.epoch.active) = (true, true);
    h
}

fn frames(out: &[Action]) -> Vec<(NodeId, PeerMsg)> {
    sends(out)
        .into_iter()
        .filter(|(_, m)| matches!(m, PeerMsg::StreamAhead { .. }))
        .map(|(to, m)| (to, m.clone()))
        .collect()
}

fn names_a_drop(t: &BackupTx) -> bool {
    (t.records.iter()).any(|r| matches!(r, LogRecord::DropHeld { .. }))
}

fn is_drop(msg: &PeerMsg) -> bool {
    matches!(msg, PeerMsg::StreamAhead { txs, .. } if txs.iter().any(names_a_drop))
}

/// Brings the frames of `out` to their members, and the members' words back.
fn deliver(root: &mut Harness, members: &mut [&mut Harness], out: &[Action]) {
    let mut todo: std::collections::VecDeque<_> = frames(out).into();
    while let Some((to, msg)) = todo.pop_front() {
        let Some(m) = (members.iter_mut()).find(|m| m.core.cfg.node_id == to) else {
            continue;
        };
        let said = m.step(Event::Peer { from: 1, msg });
        for (_, msg) in sends(&said) {
            if matches!(msg, PeerMsg::StreamAheadAck { .. }) {
                let msg = msg.clone();
                let next = root.step(Event::Peer { from: to, msg });
                todo.extend(frames(&next));
            }
        }
    }
}

fn submit(root: &mut Harness, seq: u64, name: &str) -> Vec<Action> {
    let (rid, op) = (root.rid(seq), root.create(name));
    root.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op,
        tag: Default::default(),
    })
}

/// Which of `rows` are in `txs`: (first number, has it its change).
fn shape(rows: &[BackupTx], txs: &[BackupTx]) -> Vec<(u64, bool)> {
    let last = rows.last().map_or(0, |t| t.last);
    let early = txs.iter().filter(|t| t.first <= last);
    early.map(|t| (t.first, !t.records.is_empty())).collect()
}

struct Dropped {
    /// The root's three rows, before the drop.
    rows: Vec<BackupTx>,
    /// Both confirmed all three. Node 2 heard of the drop, node 3 did not.
    two: Harness,
    three: Harness,
}

/// The first row creates a file, the second is its content (a chunk that is lost then), the third
/// creates another file.
/// Then the operator drops what needs the chunk. Set by hand: that the chunk is lost, and the
/// epoch (S3 is away in it, so nothing is uploaded). By the code: the drop, what is streamed and
/// as what, what the members store and say.
fn dropped_in_an_epoch() -> Dropped {
    let (mut one, mut two, mut three) = (root(), member(2), member(3));
    let out = submit(&mut one, 1, "broken");
    deliver(&mut one, &mut [&mut two, &mut three], &out);
    let ino: Ino = one.meta.lookup(1, "broken").unwrap().unwrap().ino;
    let content = b"bytes that are gone";
    let (lost, len) = (ChunkHash::of(content), content.len() as u64);
    let manifest = Manifest {
        layout: ChunkLayout::new(4096),
        file_len: len,
        chunks: ChunkInfo::Inline([(0u64, lost)].into_iter().collect()),
    }
    .encode();
    one.meta
        .set_manifest_dirty(ino, None, &manifest, len, None, None, &[lost])
        .unwrap();
    let out = submit(&mut one, 2, "other");
    deliver(&mut one, &mut [&mut two, &mut three], &out);
    let rows = one.meta.journal_txs_from(1, 100).unwrap();
    assert_eq!(rows.len(), 3, "setup: {rows:?}");
    let last = rows.last().unwrap().last;
    for n in [2, 3] {
        let said = one.core.ack.hold_acked.get(&n);
        assert_eq!(said, Some(&last), "setup: node {n} confirmed all");
    }

    one.meta
        .note_unrecoverable_chunks(&[(lost, ino)], true)
        .unwrap();
    let mut out = one.step(Event::Control {
        op: OpId(900),
        req: Control::DropHeld {
            ino,
            remote: false,
            at_unix: 1,
            seen: one.meta.drop_held_preview(ino, false).unwrap(),
            sessions: Default::default(),
        },
    });
    if !frames(&out).iter().any(|(_, m)| is_drop(m)) {
        out.extend(submit(&mut one, 3, "later"));
    }
    let journal = one.meta.journal_txs_from(1, 100).unwrap();
    assert!(journal.iter().any(names_a_drop), "setup: {journal:?}");
    let committed = frames(&out).into_iter().find_map(|(to, m)| match &m {
        PeerMsg::StreamAhead { committed, .. } if to == 2 && is_drop(&m) => Some(committed.all()),
        _ => None,
    });
    assert_eq!(
        committed,
        Some(true),
        "UNREACHABLE: how the record is streamed: {out:?}"
    );
    deliver(&mut one, &mut [&mut two], &out);
    Dropped { rows, two, three }
}

fn lease(h: &Harness) -> Lease {
    let mut l = lease_of(1, 1, h.now.0 - 1);
    l.config_version = 1;
    l
}

fn answer(h: &mut Harness) -> KeptAnswer {
    // (The state on disk is all that it has.)
    h.meta.reload_tail_for_tests();
    h.core = Core::new(h.core.cfg.clone());
    h.core.start(h.clk(), &h.meta, &mut Vec::new());
    let theirs = lease(h);
    let of = (theirs.config_version, &theirs.renewal_key());
    match h.core.seal_kept_hold((1, 1), 1, of, true, &h.meta) {
        KeptSeal::Held { txs, through, .. } => KeptAnswer {
            txs,
            through,
            done: true,
            ..KeptAnswer::default()
        },
        _ => panic!("setup: no answer"),
    }
}

/// The claim of `h` with `answers`: whether it goes on, how often it waits for a gap, and the
/// rows it carries.
fn claim(
    h: &mut Harness,
    rows: &[BackupTx],
    answers: Vec<(NodeId, KeptAnswer)>,
) -> (bool, u64, Vec<(u64, bool)>) {
    h.core.bk.kept_union = Some(KeptUnion {
        prev: lease(h),
        targets: vec![Target {
            tenure: (1, 1),
            union: None,
            own: false,
        }],
        answers: answers.into_iter().map(|(n, a)| ((0, n, 1), a)).collect(),
        partial: false,
        force: false,
    });
    let now = h.clk();
    let on = h.core.kept_install(now, &h.meta, &mut Vec::new());
    let tail = h.meta.backup_tail(1).unwrap();
    (on, h.core.stats.kept_gap_waits, shape(rows, &tail))
}

/// The way there: the record leaves for a member as committed, before any segment.
#[test]
fn a_drop_in_an_epoch_reaches_the_members_before_the_log() {
    dropped_in_an_epoch();
}

/// Cell 1: node 2 alone answers. The log lacks the drop, so the second row still stands.
#[test]
fn a_member_that_heard_of_a_drop_has_the_row_until_the_log_says_so() {
    let mut d = dropped_in_an_epoch();
    let own = answer(&mut d.two);
    let said = shape(&d.rows, &own.txs);
    let got = claim(&mut d.two, &d.rows, vec![(2, own)]);
    let all = shape(&d.rows, &d.rows);
    assert_eq!(got, (true, 0, all), "node 2 answered {said:?}");
}

/// Cell 2: another node has the second row. Who claims makes no difference to what is carried.
fn both_answer(claimant: NodeId, backup: bool) {
    let mut d = dropped_in_an_epoch();
    let two = answer(&mut d.two);
    let mut three = answer(&mut d.three);
    if backup {
        // What a backup answers from its stored tail (an append takes no row out of it).
        three.txs = d.rows.clone();
    }
    let said = (shape(&d.rows, &two.txs), shape(&d.rows, &three.txs));
    let h = if claimant == 2 {
        &mut d.two
    } else {
        &mut d.three
    };
    let got = claim(h, &d.rows, vec![(2, two), (3, three)]);
    let all = shape(&d.rows, &d.rows);
    assert_eq!(got, (true, 0, all), "2 and 3 answered {said:?}");
}

#[test]
fn a_claimant_that_heard_of_a_drop_carries_the_row_of_a_member() {
    both_answer(2, false);
}

#[test]
fn a_claimant_that_heard_of_a_drop_carries_the_row_of_a_backup() {
    both_answer(2, true);
}

#[test]
fn a_claimant_that_did_not_hear_of_a_drop_carries_the_row_of_a_member() {
    both_answer(3, false);
}

#[test]
fn a_claimant_that_did_not_hear_of_a_drop_carries_the_row_of_a_backup() {
    both_answer(3, true);
}

/// Cell 3, as a record: node 2 confirmed one request under two numbers, and the root dies. The
/// claim ends, and one of them is in the new journal: the older one, also if the second run had
/// another result. (Set by hand: no way was found in which one epoch gets there.)
#[test]
fn a_request_that_was_confirmed_twice_is_carried_once() {
    for other_result in [false, true] {
        let mut two = member(2);
        let rid = Rid {
            node: 1,
            incarnation: 1,
            seq: 1,
        };
        let run = |number: u64, ino: Ino| BackupTx {
            first: 2 * number - 1,
            last: 2 * number,
            records: vec![
                LogRecord::Create {
                    parent: 1,
                    name: "f".into(),
                    ino,
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                    time_ns: 1,
                },
                LogRecord::Completed { rid },
            ],
            origin: (0, 0),
        };
        let rows = vec![run(1, 1001), run(2, 1001 + u64::from(other_result))];
        let out = two.step(Event::Peer {
            from: 1,
            msg: PeerMsg::StreamAhead {
                epoch: 1,
                base: 0,
                txs: rows.clone(),
                committed: true.into(),
            },
        });
        let said = sends(&out).into_iter().find_map(|(_, m)| match m {
            PeerMsg::StreamAheadAck { through, .. } => Some(*through),
            _ => None,
        });
        assert_eq!(said, Some(4), "setup: both are confirmed");

        let own = answer(&mut two);
        let has = shape(&rows, &own.txs);
        let (on, waits, tail) = claim(&mut two, &rows, vec![(2, own)]);
        assert_eq!((on, waits), (true, 0), "{other_result}: {has:?} {tail:?}");
        let through = two
            .meta
            .backup_tail(1)
            .unwrap()
            .last()
            .expect("a tail")
            .last;
        two.meta.set_holder_epoch(2);
        let report = two.meta.reship_at_takeover(
            Some(constellation_meta::StrandArgs {
                epoch: 2,
                own_gens: &[],
                abandoned: None,
                carried: &Default::default(),
                proof: &Default::default(),
                marker: &[],
                own_lost_from: &Default::default(),
                reappend_version: 0,
            }),
            Some(constellation_meta::TailArgs {
                epoch: 1,
                through,
                config_version: 1,
                class: None,
            }),
        );
        assert!(report.is_ok(), "{other_result}: {report:?}");
        let journal = two.meta.journal_txs_from(1, 100).unwrap();
        let runs = (journal.iter()).filter(|t| t.records.contains(&LogRecord::Completed { rid }));
        assert_eq!(runs.count(), 1, "{other_result}: {has:?} {journal:?}");
        let f = two.meta.lookup(1, "f").unwrap().map(|e| e.ino);
        assert_eq!(f, Some(1001), "{other_result}: the first one's result");
        assert!(two.meta.pending_replays().unwrap().is_empty());
    }
}
