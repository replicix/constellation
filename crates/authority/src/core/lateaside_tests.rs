//! A change its program was told of, which its node runs late: another node may have had
//! the lease since, and may have made something newer under the same name. A child of
//! `tests` (its `Harness`).

use super::*;
use constellation_fs_core::Ino;
use constellation_meta::{MetaStore, SetXattrMode, SnapshotRow};

fn del(name: &str) -> MutateOp {
    MutateOp::Unlink {
        parent: ROOT_INO,
        name: name.into(),
    }
}

fn mv(from: &str, to: &str) -> MutateOp {
    MutateOp::Rename {
        parent: ROOT_INO,
        name: from.into(),
        new_parent: ROOT_INO,
        new_name: to.into(),
        noreplace: false,
    }
}

fn swap(one: &str, other: &str) -> MutateOp {
    MutateOp::Exchange {
        parent: ROOT_INO,
        name: one.into(),
        new_parent: ROOT_INO,
        new_name: other.into(),
    }
}

fn cut(ino: Ino) -> MutateOp {
    MutateOp::Setattr {
        ino,
        mode: None,
        uid: None,
        gid: None,
        size: Some(0),
        atime_ns: None,
        mtime_ns: None,
    }
}

fn at(h: &Harness, name: &str) -> Option<Ino> {
    h.meta.lookup(ROOT_INO, name).unwrap().map(|e| e.ino)
}

/// A program of this node does `op`, and is told that it is done.
fn does(h: &mut Harness, seq: u64, op: MutateOp) {
    let rid = h.rid(seq);
    let out = h.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op,
        tag: Default::default(),
    });
    let told = |(r, reply): &(Rid, &ClientReply)| {
        *r == rid && matches!(reply, ClientReply::Outcome(MutateOutcome::Accepted { .. }))
    };
    assert!(replies(&out).iter().any(told), "setup: answered: {out:?}");
}

fn connected(h: &mut Harness, node: NodeId) {
    h.step(Event::Peers {
        registry_complete: true,
        links: vec![crate::event::PeerLink {
            node,
            connected: true,
            last_seen: None,
            rtt_ms: None,
            since: None,
        }],
        lapses: 0,
    });
}

fn ship(h: &mut Harness, seq: Seq) -> Vec<LogRecord> {
    let payload = holder_ship(h, seq, 1_000).0;
    crate::segment::decode(&payload).unwrap().records
}

fn read(h: &Harness, seq: Seq, records: &[LogRecord]) {
    Replica::apply_segment(&h.meta, seq, seq, 0, &[], &[], records).unwrap();
}

/// The node dies with what is in its journal, and starts again.
fn dies(h: &mut Harness, next_epoch: Epoch) {
    h.core = Core::new(h.core.cfg.clone());
    Replica::strand_deposed(&h.meta, next_epoch, false).unwrap();
}

fn aside(h: &Harness) -> Vec<(Rid, String)> {
    let kept = h.meta.replays_set_aside().unwrap();
    kept.into_iter()
        .map(|(r, _, why)| (r, why.reason))
        .collect()
}

/// The timers of `h` that are due fire.
fn due(h: &mut Harness) -> Vec<Action> {
    let clk = h.clk();
    let due: Vec<TimerId> = (h.core.timers.iter())
        .filter(|(_, (_, at))| match at {
            TimerAt::Wait(at) => at.since(clk.wait) <= 0,
            TimerAt::Honour(at) => at.since(clk.honour) <= 0,
        })
        .map(|(id, _)| *id)
        .collect();
    let mut out = Vec::new();
    for id in due {
        out.extend(h.step(Event::Timer { id }));
    }
    out
}

/// What node 1 still has queued runs its course while node 2 holds the lease at `epoch`:
/// messages arrive, and node 2's log is read from `seq` on.
fn plays_out(one: &mut Harness, two: &mut Harness, epoch: Epoch, seq: Seq) {
    plays_out_told(one, two, epoch, seq, true);
}

/// Without `told`, node 1 learns only from the lease object that node 2 has the lease.
fn plays_out_told(one: &mut Harness, two: &mut Harness, epoch: Epoch, mut seq: Seq, told: bool) {
    for turn in 0..400 {
        a_turn(one, two, epoch, &mut seq, told, turn);
        if one.meta.pending_replays().unwrap().is_empty() {
            return;
        }
    }
    panic!("still queued: {:?}", one.meta.pending_replays());
}

/// 250 ms of `plays_out_told`.
fn a_turn(
    one: &mut Harness,
    two: &mut Harness,
    epoch: Epoch,
    seq: &mut Seq,
    told: bool,
    turn: usize,
) {
    for h in [&mut *one, &mut *two] {
        h.advance(250);
    }
    two.hold(epoch, None);
    if told {
        one.core.lease.cached_holder = Some(2);
    }
    connected(one, 2);
    let mut out = Vec::new();
    one.core.on_drain_tick(one.clk(), &one.meta, &mut out);
    out.extend(due(one));
    let mut i = 0;
    while i < out.len() {
        let more = match &out[i] {
            Action::Send { to: 2, msg } => {
                let msg = msg.clone();
                let said = two.step_archived(Event::Peer { from: 1, msg });
                let back = sends(&said).into_iter().filter(|(to, _)| *to == 1);
                let back: Vec<PeerMsg> = back.map(|(_, m)| m.clone()).collect();
                back.into_iter()
                    .flat_map(|msg| one.step(Event::Peer { from: 2, msg }))
                    .collect()
            }
            Action::S3 {
                op,
                req: S3Op::LeaseGet,
                ..
            } => {
                let lease = lease_of(2, epoch, one.now.plus(60_000).0);
                let result = S3Result::LeaseGet(Ok(Some((lease, tag()))));
                let op = *op;
                one.step(Event::S3 { op, result })
            }
            Action::ConflictCopy { queue_seq, .. } => {
                let queue_seq = *queue_seq;
                one.step(Event::ConflictCopyDone {
                    queue_seq,
                    ok: true,
                })
            }
            _ => Vec::new(),
        };
        out.extend(more);
        i += 1;
    }
    if turn % 10 == 9 && MetaStore::journal_len(&two.meta).unwrap() > 0 {
        let records = ship(two, *seq);
        read(one, *seq, &records);
        *seq += 1;
    }
}

/// Node 1 is alone and has `f`, `s` and the directory `d`; the log has them. It does what
/// `late` says and dies. Node 2 takes over at epoch 2.
fn left_behind(late: impl Fn(&Harness) -> Vec<MutateOp>) -> (Harness, Harness) {
    let mut one = Harness::with(1, true);
    one.hold(1, None);
    submit_create(&mut one, 1, "f");
    submit_create(&mut one, 2, "s");
    let dir = MutateOp::Mkdir {
        parent: ROOT_INO,
        name: "d".into(),
        ino: one.meta.allocate_ino(ROOT_INO).unwrap(),
        mode: 0o755,
        uid: 0,
        gid: 0,
    };
    does(&mut one, 3, dir);
    let first = ship(&mut one, 1);
    for (op, seq) in late(&one).into_iter().zip(4..) {
        does(&mut one, seq, op);
    }
    let mut two = Harness::with(2, true);
    read(&two, 1, &first);
    two.hold(2, None);
    dies(&mut one, 2);
    (one, two)
}

/// Every name in the root with its inode.
fn names(h: &Harness) -> Vec<(String, Ino)> {
    let mut all: Vec<_> = ["d", "f", "g", "s", "t", "e"]
        .iter()
        .filter_map(|n| at(h, n).map(|ino| (n.to_string(), ino)))
        .collect();
    all.sort();
    all
}

/// Fails before: node 2's new file is deleted, replaced, renamed or cut off, and nobody is
/// told.
#[test]
fn a_late_change_leaves_what_another_node_made_and_is_kept_aside() {
    type Late = fn(&Harness) -> MutateOp;
    let cases: [(&str, Late, &str); 5] = [
        ("delete", |_| del("f"), "deleted /f"),
        ("rename over", |_| mv("s", "f"), "renamed /s to /f"),
        ("rename away", |_| mv("f", "t"), "renamed /f to /t"),
        ("exchange", |_| swap("s", "f"), "swapped /s and /f"),
        ("truncate", |h| cut(at(h, "f").unwrap()), "to 0 bytes"),
    ];
    for (what, late, says) in cases {
        let (mut one, mut two) = left_behind(|h| vec![late(h)]);
        does(&mut two, 1, mv("f", "g"));
        submit_create(&mut two, 2, "f");
        let there = names(&two);
        let records = ship(&mut two, 2);
        read(&one, 2, &records);
        plays_out(&mut one, &mut two, 2, 3);
        assert_eq!(names(&two), there, "{what}");
        let kept = aside(&one);
        assert_eq!(kept.len(), 1, "{what}: {kept:?}");
        assert_eq!(kept[0].0, one.rid(4), "{what}");
        assert!(kept[0].1.contains(says), "{what}: {}", kept[0].1);
        let why = "not carried out: another node took over";
        assert!(kept[0].1.starts_with(why), "{what}: {}", kept[0].1);
        assert!(!kept[0].1.contains("inode "), "{what}: {}", kept[0].1);
        assert_eq!(one.core.stats.late_replays_set_aside, 1, "{what}");
    }
}

/// The node that comes back does not know yet that another one has the lease: its delete is
/// on its way to run when it learns that, and does not go there.
#[test]
fn a_change_does_not_follow_the_lease_to_another_node() {
    let (mut one, mut two) = left_behind(|_| vec![del("f")]);
    does(&mut two, 1, mv("f", "g"));
    submit_create(&mut two, 2, "f");
    let there = names(&two);
    one.core.lease.cached_holder = None;
    plays_out_told(&mut one, &mut two, 2, 2, false);
    assert_eq!(names(&two), there);
    assert_eq!(aside(&one).len(), 1);
}

/// Late content: a write that named no older content, and a file published over a name.
/// Neither replaces what node 2 has there; what they wrote becomes a conflict copy.
#[test]
fn late_content_becomes_a_conflict_copy() {
    type Late = fn(&Harness) -> MutateOp;
    let cases: [(&str, Late); 2] = [
        ("write", |h| commit_of(at(h, "f").unwrap(), None, b"late")),
        ("publish", |h| MutateOp::Publish {
            ino: h.meta.allocate_ino(ROOT_INO).unwrap(),
            parent: ROOT_INO,
            name: "f".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            mtime_ns: 1,
            manifest: manifest_of(b"late"),
            size: 4,
            xattrs: Vec::new(),
            noreplace: false,
        }),
    ];
    for (what, late) in cases {
        let (mut one, mut two) = left_behind(|h| vec![late(h)]);
        let f = at(&two, "f").unwrap();
        does(&mut two, 1, commit_of(f, None, b"newer content"));
        let there = names(&two);
        let records = ship(&mut two, 2);
        read(&one, 2, &records);
        plays_out(&mut one, &mut two, 2, 3);
        assert_eq!(names(&two), there, "{what}");
        let has = MetaStore::manifest(&two.meta, f).unwrap();
        assert_eq!(has, Some(manifest_of(b"newer content")), "{what}");
        assert_eq!(one.core.stats.replay_conflicts, 1, "{what}");
        assert_eq!(aside(&one), [], "{what}");
    }
}

/// A directory made anew under the name of one that was removed.
#[test]
fn a_late_rmdir_leaves_the_new_directory() {
    let gone = |_: &Harness| {
        vec![MutateOp::Rmdir {
            parent: ROOT_INO,
            name: "d".into(),
        }]
    };
    let (mut one, mut two) = left_behind(gone);
    does(&mut two, 1, mv("d", "e"));
    let new = MutateOp::Mkdir {
        parent: ROOT_INO,
        name: "d".into(),
        ino: two.meta.allocate_ino(ROOT_INO).unwrap(),
        mode: 0o755,
        uid: 0,
        gid: 0,
    };
    does(&mut two, 2, new);
    let there = names(&two);
    plays_out(&mut one, &mut two, 2, 2);
    assert_eq!(names(&two), there);
    assert_eq!(aside(&one).len(), 1);
}

/// A snapshot is known by its path and name alone: a late delete, hold or release of one
/// leaves the later one of that name as it is.
#[test]
fn a_late_change_of_a_snapshot_leaves_the_later_one_of_that_name() {
    for what in ["delete", "hold", "release"] {
        let mut one = Harness::with(1, true);
        one.hold(1, None);
        submit_create(&mut one, 1, "f");
        let made = |h: &Harness, ms: i64| {
            let row = SnapshotRow::new("id-of-s", "/", "s", "00", ms);
            h.meta.record_snapshot(&row).unwrap();
        };
        made(&one, 1);
        if what == "release" {
            let held = one.meta.set_snapshot_hold("id-of-s", true, None, false);
            assert!(held.unwrap().is_some_and(|row| row.held));
        }
        let first = ship(&mut one, 1);
        match what {
            "delete" => assert!(one.meta.delete_snapshot_by_id("id-of-s").unwrap()),
            _ => {
                let set = one
                    .meta
                    .set_snapshot_hold("id-of-s", what == "hold", None, false);
                assert!(set.unwrap().is_some());
            }
        }
        let mut two = Harness::with(2, true);
        read(&two, 1, &first);
        two.hold(2, None);
        dies(&mut one, 2);
        assert_eq!(
            one.meta.pending_replays().unwrap().len(),
            1,
            "setup: {what}"
        );
        assert!(two.meta.delete_snapshot_by_id("id-of-s").unwrap());
        made(&two, 2);
        if what == "release" {
            two.meta
                .set_snapshot_hold("id-of-s", true, None, false)
                .unwrap();
        }
        let later = two.meta.snapshot_by_id("id-of-s").unwrap();
        plays_out(&mut one, &mut two, 2, 2);
        assert!(later.is_some());
        assert_eq!(two.meta.snapshot_by_id("id-of-s").unwrap(), later, "{what}");
        let kept = aside(&one);
        assert_eq!(kept.len(), 1, "{what}: {kept:?}");
        assert!(
            kept[0].1.contains("the snapshot /@s was"),
            "{what}: {}",
            kept[0].1
        );
    }
}

/// What cannot hit anything newer is run as before, and the file a program saved through a
/// temporary name keeps that name: the entry names both.
#[test]
fn a_late_save_through_a_temporary_file_keeps_the_new_content() {
    let save = |h: &Harness| vec![h.create("t"), mv("t", "f")];
    let (mut one, mut two) = left_behind(save);
    does(&mut two, 1, mv("f", "g"));
    submit_create(&mut two, 2, "f");
    let newer = at(&two, "f");
    plays_out(&mut one, &mut two, 2, 2);
    assert_eq!(at(&two, "f"), newer);
    assert!(at(&two, "t").is_some(), "the saved file is there");
    let kept = aside(&one);
    assert_eq!(kept.len(), 1, "{kept:?}");
    assert!(kept[0].1.contains("renamed /t to /f"), "{}", kept[0].1);
    assert!(kept[0].1.contains("rename /t to /f"), "{}", kept[0].1);
}

/// The node starts again and again, and no other one has had the lease: everything runs.
#[test]
fn a_node_that_was_alone_all_the_time_runs_its_changes() {
    for restarts in 1..4 {
        for by_the_gate in [true, false] {
            let mut one = Harness::with(1, true);
            one.hold(1, None);
            submit_create(&mut one, 1, "f");
            submit_create(&mut one, 2, "s");
            does(&mut one, 3, mv("s", "f"));
            let saved = at(&one, "f");
            let mut shipped = 0;
            for epoch in 2..2 + restarts {
                dies(&mut one, epoch);
                one.hold(epoch, None);
                // (A gate's rows come back by the claim's tail, not by the queue.)
                if by_the_gate && epoch == 1 + restarts {
                    one.core
                        .replay_queue_locally(one.clk(), &one.meta, &mut Vec::new())
                        .unwrap();
                }
            }
            for _ in 0..200 {
                one.advance(250);
                one.hold(1 + restarts, None);
                one.core
                    .on_drain_tick(one.clk(), &one.meta, &mut Vec::new());
                due(&mut one);
                if MetaStore::journal_len(&one.meta).unwrap() > 0 {
                    shipped += 1;
                    ship(&mut one, shipped);
                }
            }
            let left = one.meta.pending_replays().unwrap();
            assert!(left.is_empty(), "{restarts} {by_the_gate}: {left:?}");
            assert_eq!(at(&one, "f"), saved, "{restarts} {by_the_gate}");
            assert_eq!(at(&one, "s"), None, "{restarts} {by_the_gate}");
            assert_eq!(aside(&one), [], "{restarts} {by_the_gate}");
        }
    }
}

/// Node 1 takes the lease again after node 2 had it: its own gate does not run the delete
/// either, and its drain keeps it aside once the refusal is in the log.
#[test]
fn a_node_that_takes_the_lease_back_does_not_run_its_late_change() {
    let (mut one, mut two) = left_behind(|_| vec![del("f")]);
    does(&mut two, 1, mv("f", "g"));
    submit_create(&mut two, 2, "f");
    let new = at(&two, "f");
    let records = ship(&mut two, 2);
    read(&one, 2, &records);
    one.hold(3, None);
    one.core
        .replay_queue_locally(one.clk(), &one.meta, &mut Vec::new())
        .unwrap();
    assert_eq!(at(&one, "f"), new);
    assert_eq!(one.core.stats.late_replays_held, 1);
    let mut before_the_log = 0;
    for turn in 0..80 {
        one.advance(250);
        one.hold(3, None);
        one.core
            .on_drain_tick(one.clk(), &one.meta, &mut Vec::new());
        due(&mut one);
        if turn == 40 {
            before_the_log = aside(&one).len();
            assert!(!ship(&mut one, 3).is_empty(), "the refusal");
        }
    }
    assert_eq!(before_the_log, 0, "a refusal the log does not have can go");
    assert_eq!(aside(&one).len(), 1);
    assert_eq!(at(&one, "f"), new);
}

/// The hold of a continuation epoch goes to another node and comes back, all under the
/// numbers of one epoch.
#[test]
fn a_change_from_before_a_given_hold_is_late() {
    let mut one = Harness::with(1, true);
    one.hold(2, None);
    submit_create(&mut one, 1, "f");
    does(&mut one, 2, del("f"));
    dies(&mut one, 3);
    let queued = one.meta.pending_replays().unwrap();
    let last = queued.last().unwrap();
    assert!(one.meta.replay_may_run_here(last, Some(2)).unwrap());
    assert!(
        !one.meta.replay_may_run_here(last, Some(3)).unwrap(),
        "not noted"
    );
    one.meta.note_hold_moves(2).unwrap();
    assert!(!one.meta.replay_may_run_here(last, Some(2)).unwrap());
    one.meta.note_hold_moves(2).unwrap();
    assert!(!one.meta.replay_may_run_here(last, Some(2)).unwrap());
}

/// Which claims leave a change of epoch 1 one that this node may still run.
#[test]
fn a_claim_in_place_of_another_nodes_lease_makes_older_changes_late() {
    type Claims<'a> = &'a [(Epoch, Option<(Epoch, bool)>)];
    let cases: [(&str, Claims, bool); 9] = [
        ("its own lease again", &[(1, Some((1, true)))], true),
        ("the next epoch of its own", &[(2, Some((1, true)))], true),
        ("twice", &[(2, Some((1, true))), (3, Some((2, true)))], true),
        (
            "one landed and was not noted",
            &[(2, Some((2, true)))],
            true,
        ),
        ("another node's", &[(3, Some((2, false)))], false),
        (
            "another node's, then its own",
            &[(3, Some((2, false))), (4, Some((3, true)))],
            false,
        ),
        ("a jump of its own", &[(4, Some((1, true)))], false),
        (
            "another node under the same number",
            &[(2, Some((1, false)))],
            false,
        ),
        ("nobody knows", &[(2, None)], false),
    ];
    for (what, claims, runs) in cases {
        let mut one = Harness::with(1, true);
        one.hold(1, None);
        submit_create(&mut one, 1, "f");
        does(&mut one, 2, del("f"));
        dies(&mut one, 2);
        let queued = one.meta.pending_replays().unwrap();
        let last = queued.last().unwrap();
        for (epoch, replaced) in claims {
            one.meta.note_own_claim(*epoch, *replaced).unwrap();
        }
        let at = claims.last().map(|(epoch, _)| *epoch);
        let may = one.meta.replay_may_run_here(last, at).unwrap();
        assert_eq!(may, runs, "{what}");
    }
}

/// A program waits for its delete when the lease changes hands: it is run once by the new
/// holder and answered, as before, and nothing is kept aside. The same for a program that
/// asks for the outcome of a change this node has begun to run again (`again`).
#[test]
fn a_change_its_program_still_waits_for_runs_at_the_next_holder() {
    for (own, again) in [(true, false), (false, false), (true, true), (false, true)] {
        let mut asks = Harness::with(3, true);
        let mut old = Harness::with(1, true);
        old.hold(1, None);
        submit_create(&mut old, 1, "f");
        let first = ship(&mut old, 1);
        read(&asks, 1, &first);
        let rid = asks.rid(1);
        let mut begun = Vec::new();
        if again {
            asks.meta.note_own_claim(1, Some((0, false))).unwrap();
            let tag = Default::default();
            asks.meta.queue_replay(rid, &del("f"), &tag).unwrap();
            asks.core.on_drain_tick(asks.clk(), &asks.meta, &mut begun);
            begun.extend(submit_in_doubt(&mut asks, rid, &del("f")));
            let c = &asks.core.clients[&rid];
            assert!(c.also_client && !c.settle, "setup: {:?}", c.phase);
        } else {
            asks.core.lease.cached_holder = Some(1);
            connected(&mut asks, 1);
            let out = asks.step(Event::Submit {
                policy: Policy::Client,
                rid,
                op: del("f"),
                tag: Default::default(),
            });
            let sent = sends(&out);
            assert!(sent.iter().any(|(to, _)| *to == 1), "setup: {out:?}");
        }
        let mut next = Harness::with(2, true);
        read(&next, 1, &first);
        if own {
            asks.hold(2, None);
        } else {
            next.hold(2, None);
        }
        let mut told = Vec::new();
        for _ in 0..200 {
            asks.advance(250);
            next.advance(250);
            if own {
                asks.hold(2, None);
            } else {
                next.hold(2, None);
                asks.core.lease.cached_holder = Some(2);
                connected(&mut asks, 2);
            }
            let mut out = std::mem::take(&mut begun);
            out.extend(due(&mut asks));
            let whose: Vec<OpId> = (out.iter())
                .filter_map(|a| match a {
                    Action::S3 { op, req, .. } if *req == S3Op::LeaseGet && !own => Some(*op),
                    _ => None,
                })
                .collect();
            for op in whose {
                let lease = lease_of(2, 2, asks.now.plus(60_000).0);
                let result = S3Result::LeaseGet(Ok(Some((lease, tag()))));
                out.extend(asks.step(Event::S3 { op, result }));
            }
            let to_next: Vec<PeerMsg> = (sends(&out).into_iter())
                .filter(|(to, _)| *to == 2)
                .map(|(_, m)| m.clone())
                .collect();
            for msg in to_next {
                let said = next.step_archived(Event::Peer { from: 3, msg });
                let back: Vec<PeerMsg> = (sends(&said).into_iter())
                    .filter(|(to, _)| *to == 3)
                    .map(|(_, m)| m.clone())
                    .collect();
                for msg in back {
                    out.extend(asks.step(Event::Peer { from: 2, msg }));
                }
            }
            told.extend(
                (replies(&out).into_iter())
                    .filter(|(r, _)| *r == rid)
                    .map(|(_, reply)| format!("{reply:?}")),
            );
            if own && MetaStore::journal_len(&asks.meta).unwrap() > 0 {
                let seq = asks.meta.applied_seq().unwrap() + 1;
                ship(&mut asks, seq);
            }
        }
        assert_eq!(told.len(), 1, "own {own} again {again}: {told:?}");
        assert!(
            told[0].contains("Accepted"),
            "own {own} again {again}: {told:?}"
        );
        assert_eq!(at(if own { &asks } else { &next }, "f"), None);
        assert_eq!(aside(&asks), []);
    }
}

/// Rows of a copy: node 1's delete was held by a group that an operator gives up, so node 1
/// runs it again by its rid. Fails before: node 2's new file is deleted.
#[test]
fn a_change_of_a_given_up_group_is_kept_aside() {
    let mut one = Harness::with(1, true);
    one.hold(1, None);
    submit_create(&mut one, 1, "f");
    let first = ship(&mut one, 1);
    let rid = one.rid(2);
    {
        let _class = constellation_meta::PendingClass::set(RowCommit::ROOT_GROUP);
        constellation_meta::execute_mutate(&one.meta, &del("f"), Some(rid)).unwrap();
    }
    dies(&mut one, 2);
    let queued = one.meta.pending_replays().unwrap();
    assert!(queued.is_empty(), "setup: a copy: {queued:?}");
    let mut two = Harness::with(2, true);
    read(&two, 1, &first);
    two.hold(2, None);
    does(&mut two, 1, mv("f", "g"));
    submit_create(&mut two, 2, "f");
    let there = names(&two);
    let mut records = vec![LogRecord::GroupAbandoned {
        epoch: 1,
        gen: 0,
        through_known: 0,
    }];
    records.extend(ship(&mut two, 2));
    read(&one, 2, &records);
    let queued = one.meta.pending_replays().unwrap();
    assert_eq!(queued.len(), 1, "setup: queued again: {queued:?}");
    let may = |at| one.meta.replay_may_run_here(&queued[0], at).unwrap();
    assert_eq!((may(None), may(Some(1))), (false, false), "whose tenure?");
    plays_out(&mut one, &mut two, 2, 3);
    assert_eq!(names(&two), there);
    let kept = aside(&one);
    assert_eq!(kept.len(), 1, "{kept:?}");
    assert_eq!(kept[0].0, rid);
}

/// Rows of a copy that a claim ships again: once a holder in between has said in the log
/// that it carried nothing, a claim of the node with the copy (which reads the log to its
/// end first) has nothing to carry.
#[test]
fn a_later_claim_does_not_carry_a_copy_from_before_another_holder() {
    let mut one = Harness::with(1, true);
    one.hold(1, None);
    submit_create(&mut one, 1, "f");
    let first = ship(&mut one, 1);
    does(&mut one, 2, del("f"));
    let row = one.meta.journal_txs_from(1, usize::MAX).unwrap().pop();
    let mut three = Harness::with(3, true);
    read(&three, 1, &first);
    three
        .meta
        .backup_append(1, &[row.expect("the delete")])
        .unwrap();
    let role = constellation_meta::BackupRole {
        holder: 1,
        epoch: 1,
        config_version: 1,
    };
    three.meta.set_backup_role(role).unwrap();
    three.core.bk.role = Some(role);
    let owed = three.core.stored_tail(3, &three.meta).unwrap();
    assert_eq!(owed.len(), 1, "setup: it would carry the copy");

    let mut two = Harness::with(2, true);
    read(&two, 1, &first);
    two.hold(2, None);
    does(&mut two, 1, mv("f", "g"));
    submit_create(&mut two, 2, "f");
    let mut records = vec![LogRecord::TailFollowsThrough {
        prev_epoch: 1,
        through: 0,
    }];
    records.extend(ship(&mut two, 2));
    read(&three, 2, &records);
    assert_eq!(three.core.stored_tail(3, &three.meta), Some(Vec::new()));
    assert_eq!(names(&three), names(&two));
}

/// A stream: a delegate answered node 1's delete, and its generation ended without the
/// row, so node 1 runs it again by its rid. Fails before: node 2's new file is deleted.
#[test]
fn a_change_a_former_delegate_answered_is_kept_aside() {
    let (mut one, mut two) = left_behind(|_| Vec::new());
    does(&mut two, 1, mv("f", "g"));
    submit_create(&mut two, 2, "f");
    let there = names(&two);
    let records = ship(&mut two, 2);
    read(&one, 2, &records);
    let rid = one.rid(4);
    one.meta.set_holder_epoch(2);
    let none = Default::default();
    let _ = one
        .meta
        .install_shadow_from(rid, 1, 7, &del("f"), &none, &[])
        .unwrap();
    one.meta.set_holder_epoch(0);
    let queued = one.meta.pending_replays().unwrap();
    assert_eq!(queued.last().map(|q| (q.rid, q.gen)), Some((rid, 7)));
    plays_out(&mut one, &mut two, 2, 3);
    assert_eq!(names(&two), there);
    let kept = aside(&one);
    assert_eq!(kept.len(), 1, "{kept:?}");
    assert_eq!(kept[0].0, rid);
}

/// The root's own stream: what was made in it runs again while the stream has its names,
/// also without the lease. A change of an older stream does not.
#[test]
fn a_change_of_a_live_own_stream_may_run_in_it() {
    for (made_in, runs) in [(7, true), (6, false)] {
        let one = Harness::with(1, true);
        let dir = delegated_to_me(&one.meta, 1);
        let f = one.meta.allocate_ino(dir).unwrap();
        let make = MutateOp::Create {
            parent: dir,
            name: "f".into(),
            ino: f,
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        let gone = MutateOp::Unlink {
            parent: dir,
            name: "f".into(),
        };
        let none = Default::default();
        for (seq, op) in [(1, make), (2, gone)] {
            let at = constellation_meta::Position::ZERO;
            let _class = constellation_meta::PendingClass::set(constellation_meta::RowCommit::LONE);
            let (rid, clk) = (one.rid(seq), one.clk());
            Replica::delegate_execute(&one.meta, &op, Some(rid), made_in, at, &none, clk).unwrap();
        }
        one.meta.strand_for_takeover(2, &[made_in], None).unwrap();
        let queued = one.meta.pending_replays().unwrap();
        assert_eq!(queued.len(), 2, "{queued:?}");
        let last = queued.last().unwrap();
        assert_eq!(one.meta.replay_stream(last).unwrap(), made_in);
        assert_eq!(
            !one.core.replay_is_barred(last, &one.meta).unwrap(),
            runs,
            "{made_in}"
        );
    }
}

/// A former delegate takes the lease, and the log has no delegation for what it did: who
/// had the names is not known. What cannot hit anything newer runs in the gate, the rename
/// after it is kept aside.
#[test]
fn a_change_of_a_stream_the_log_does_not_have_is_kept_aside() {
    let mut two = Harness::with(2, true);
    let f = two.meta.allocate_ino(ROOT_INO).unwrap();
    let make = MutateOp::Create {
        parent: ROOT_INO,
        name: "f".into(),
        ino: f,
        mode: 0o644,
        uid: 0,
        gid: 0,
    };
    for (seq, op) in [(1, make), (2, mv("f", "g"))] {
        let (rid, clk) = (two.rid(seq), two.clk());
        let (at, none) = (constellation_meta::Position::ZERO, Default::default());
        Replica::delegate_execute(&two.meta, &op, Some(rid), 1, at, &none, clk).unwrap();
    }
    two.meta.note_own_claim(2, Some((1, false))).unwrap();
    two.meta.strand_for_takeover(2, &[1], None).unwrap();
    two.hold(2, None);
    two.core
        .replay_queue_locally(two.clk(), &two.meta, &mut Vec::new())
        .unwrap();
    assert_eq!(names(&two), [("f".to_string(), f)]);
    let mut shipped = 0;
    for _ in 0..200 {
        two.advance(250);
        two.hold(2, None);
        two.core
            .on_drain_tick(two.clk(), &two.meta, &mut Vec::new());
        due(&mut two);
        if MetaStore::journal_len(&two.meta).unwrap() > 0 {
            shipped += 1;
            ship(&mut two, shipped);
        }
    }
    assert_eq!(names(&two), [("f".to_string(), f)]);
    let kept = aside(&two);
    assert_eq!(kept.len(), 1, "{kept:?}");
    assert!(kept[0].1.contains("renamed /f to /g"), "{}", kept[0].1);
}

/// Rows of a copy that has no request any more run as records, and a record that makes a
/// name puts out what has it. Fails before: node 2's `f` is gone, with its content.
#[test]
fn a_late_new_name_of_a_given_up_group_leaves_the_newer_one() {
    let mut one = Harness::with(1, true);
    one.hold(1, None);
    submit_create(&mut one, 1, "s");
    let first = ship(&mut one, 1);
    {
        let _class = constellation_meta::PendingClass::set(RowCommit::ROOT_GROUP);
        one.meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap();
        one.meta.mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap();
    }
    dies(&mut one, 2);
    let mut two = Harness::with(2, true);
    read(&two, 1, &first);
    two.hold(2, None);
    submit_create(&mut two, 1, "f");
    submit_create(&mut two, 2, "d");
    for name in ["f", "d"] {
        let ino = at(&two, name).unwrap();
        let newer = two
            .meta
            .set_xattr(ino, "user.v", name.as_bytes(), SetXattrMode::Set);
        newer.unwrap();
    }
    let there = names(&two);
    let mut records = vec![LogRecord::GroupAbandoned {
        epoch: 1,
        gen: 0,
        through_known: 0,
    }];
    records.extend(ship(&mut two, 2));
    read(&one, 2, &records);
    let queued = one.meta.pending_replays().unwrap();
    assert_eq!(queued.len(), 2, "setup: {queued:?}");
    for q in &queued {
        assert!(matches!(q.op, MutateOp::Records { .. }), "setup: {q:?}");
    }
    plays_out(&mut one, &mut two, 2, 3);
    for h in [&one, &two] {
        assert_eq!(names(h), there);
        for (name, ino) in &there {
            let value = h.meta.get_xattr(*ino, "user.v").unwrap();
            let newer = (name != "s").then(|| name.as_bytes().to_vec());
            assert_eq!(value, newer, "{name}");
        }
    }
    let kept = aside(&one);
    assert_eq!(kept.len(), 2, "{kept:?}");
    assert!(kept[0].1.contains("a program made /f."), "{}", kept[0].1);
    assert!(kept[1].1.contains("a program made /d."), "{}", kept[1].1);
}

/// A row of an earlier tenure is still in the journal when the node takes a hold from
/// another one: taken back later, it is from before that one.
#[test]
fn a_row_from_before_a_taken_hold_is_late() {
    let mut one = Harness::with(1, true);
    one.hold(1, None);
    submit_create(&mut one, 1, "f");
    does(&mut one, 2, del("f"));
    one.meta.note_hold_moves(3).unwrap();
    dies(&mut one, 4);
    let queued = one.meta.pending_replays().unwrap();
    let last = queued.last().unwrap();
    assert!(last.op.can_hit_newer(), "setup: {last:?}");
    assert!(!one.meta.replay_may_run_here(last, Some(3)).unwrap());
}

/// Whether a change is late can't be read for a while: it waits, and runs then. Nothing
/// of it is refused or kept aside.
#[test]
fn a_change_waits_while_its_origin_cannot_be_read() {
    use constellation_meta::fail_reads_on_this_thread_for_tests as fail_reads;
    for gate in [false, true] {
        let mut one = Harness::with(1, true);
        one.hold(1, None);
        submit_create(&mut one, 1, "f");
        ship(&mut one, 1);
        does(&mut one, 2, del("f"));
        dies(&mut one, 2);
        assert!(at(&one, "f").is_some(), "setup: taken back");
        one.hold(2, None);
        fail_reads("own tenures", 0, u32::MAX);
        if gate {
            one.core
                .replay_queue_locally(one.clk(), &one.meta, &mut Vec::new())
                .unwrap();
        }
        for _ in 0..20 {
            one.advance(250);
            one.core
                .on_drain_tick(one.clk(), &one.meta, &mut Vec::new());
            due(&mut one);
            assert!(at(&one, "f").is_some(), "gate {gate}: it ran");
            assert!(one.core.clients.values().all(|c| !c.settle), "gate {gate}");
        }
        assert!(one.core.stats.unreadable_held > 0, "gate {gate}: vacuous");
        fail_reads("own tenures", 0, 0);
        for _ in 0..200 {
            one.advance(250);
            one.hold(2, None);
            one.core
                .on_drain_tick(one.clk(), &one.meta, &mut Vec::new());
            due(&mut one);
            if MetaStore::journal_len(&one.meta).unwrap() > 0 {
                let seq = one.meta.applied_seq().unwrap() + 1;
                ship(&mut one, seq);
            }
        }
        assert_eq!(at(&one, "f"), None, "gate {gate}");
        assert_eq!(one.meta.pending_replays().unwrap(), []);
        assert_eq!(aside(&one), []);
    }
}

/// A late change of node 3, which may still ask for it, waits long until it is refused. A
/// change of another file behind it does not wait for that. And node 1 does not say that
/// node 3's program was told it is done.
#[test]
fn a_late_change_does_not_hold_up_other_files() {
    let (mut one, mut two) = left_behind(|_| Vec::new());
    let late = Rid {
        node: 3,
        incarnation: 1,
        seq: 1,
    };
    let (own, dir) = (one.rid(50), at(&one, "d").unwrap());
    let value = MutateOp::SetXattr {
        ino: dir,
        name: "user.v".into(),
        value: "v".into(),
        mode: 0,
    };
    let tag = Default::default();
    one.meta.queue_replay(late, &del("f"), &tag).unwrap();
    one.meta.queue_replay(own, &value, &tag).unwrap();
    let (mut seq, mut done, mut refused) = (2, None, None);
    for turn in 0..1_000 {
        a_turn(&mut one, &mut two, 2, &mut seq, true, turn);
        let there = two.meta.get_xattr(dir, "user.v").unwrap().is_some();
        done = done.or(there.then_some(turn));
        refused = refused.or((!aside(&one).is_empty()).then_some(turn));
        if done.is_some() && refused.is_some() {
            break;
        }
    }
    let (done, refused) = (done.expect("runs"), refused.expect("is kept aside"));
    println!(
        "another file after {} ms, the late change after {} ms",
        done * 250,
        refused * 250
    );
    assert!(done <= 8, "another file waited {} ms", done * 250);
    assert!(refused > 40, "vacuous: refused after {} ms", refused * 250);
    assert_eq!(one.core.stats.late_replays_of_others, 1);
    let kept = aside(&one);
    assert!(
        kept[0].1.contains("node 3 and may have got an error"),
        "{kept:?}"
    );
}
