//! A refusal of this node's own op that was sent before: another copy of it, at
//! the earlier holder or in an inbox, runs at the next holder if this node loses
//! the lease before the log has the refusal. So the client hears it only once the
//! log has it, also from a node that is alone and answers its other ops from its
//! own disk. A child of `tests`.

use super::*;
use crate::core::{Asker, ClientPhase};
use crate::replica::Replica;
use constellation_meta::locks::{GrantId, LockTag, LockToken};

fn alone(h: &mut Harness, epoch: Epoch) {
    h.hold(epoch, None);
    h.core.ack.peers.clear();
    h.core.ack.candidate = None;
    h.core.roster.make_singleton_for_test(h.core.cfg.node_id);
    assert!(h.core.root_lone());
}

fn submit(h: &mut Harness, rid: Rid, op: MutateOp) -> Vec<Action> {
    h.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op,
        tag: Default::default(),
    })
}

fn manifest(content: &[u8]) -> Vec<u8> {
    let of = replicix_chunkfmt::ChunkHash::of;
    let chunks = [(0u64, of(content))].into_iter().collect();
    let len = content.len() as u64;
    let manifest = constellation_fs_core::Manifest::from_sparse_chunks(4096, len, chunks, 64, of);
    manifest.0.encode()
}

fn publish(h: &Harness, name: &str, noreplace: bool) -> MutateOp {
    MutateOp::Publish {
        ino: h.meta.allocate_ino(ROOT_INO).unwrap(),
        parent: ROOT_INO,
        name: name.into(),
        mode: 0o644,
        uid: 0,
        gid: 0,
        mtime_ns: 1,
        manifest: manifest(b"mine"),
        size: 4,
        xattrs: Vec::new(),
        noreplace,
    }
}

/// Node 1 sent `op` to node 2 and heard nothing.
fn sent(op: impl Fn(&Harness) -> MutateOp) -> (Harness, Rid, MutateOp) {
    let mut h = Harness::new(1);
    h.core.lease.cached_holder = Some(2);
    let (rid, op) = (h.rid(1), op(&h));
    let out = submit(&mut h, rid, op.clone());
    assert!(sends(&out).iter().any(|(to, _)| *to == 2), "{out:?}");
    (h, rid, op)
}

/// The timers of `rid` fire until its op is answered, or waits for a row.
fn drive(h: &mut Harness, rid: Rid) -> Vec<Action> {
    drive_with(h, rid, |h, id| h.step(Event::Timer { id }))
}

fn drive_with(
    h: &mut Harness,
    rid: Rid,
    mut fire: impl FnMut(&mut Harness, TimerId) -> Vec<Action>,
) -> Vec<Action> {
    let mut all = Vec::new();
    for _ in 0..20 {
        let Some(c) = h.core.clients.get(&rid) else {
            break;
        };
        if c.phase_kind() == ClientPhase::Recalling {
            break;
        }
        let Some(id) = c.timer else { break };
        h.advance(100);
        all.extend(fire(h, id));
    }
    all
}

/// The timer `id` fires, and another thread writes `later` between the row of the
/// refusal it leads to and what the core does next.
fn fire_with_a_write_behind_the_refusal(h: &mut Harness, id: TimerId) -> Vec<Action> {
    let (now, later, rid) = (h.clk(), h.create("later"), h.rid(3));
    let (ask, asked) = std::sync::mpsc::channel();
    let (done, is_done) = std::sync::mpsc::channel();
    let (core, meta) = (&mut h.core, &h.meta);
    std::thread::scope(|threads| {
        threads.spawn(move || {
            if asked.recv().is_ok() {
                let own = RowCommit::Singleton { config_version: 1 };
                let _class = constellation_meta::PendingClass::set(own);
                constellation_meta::execute_mutate(meta, &later, Some(rid)).unwrap();
                done.send(()).unwrap();
            }
        });
        let mut ask = Some(ask);
        constellation_meta::set_after_write_hook_for_tests(Some(Box::new(move || {
            if let Some(ask) = ask.take() {
                ask.send(()).unwrap();
                is_done.recv().unwrap();
            }
        })));
        let out = core.handle(now, Event::Timer { id }, meta);
        constellation_meta::set_after_write_hook_for_tests(None);
        out
    })
}

/// [`sent`], and node 1 is the only holder now and has the name `taken` in a row
/// of its own that the log does not have.
fn sent_then_alone(op: impl Fn(&Harness) -> MutateOp) -> (Harness, Rid, MutateOp) {
    let (mut h, rid, op) = sent(op);
    alone(&mut h, 2);
    let taken = h.create("taken");
    let first = h.rid(2);
    let out = submit(&mut h, first, taken);
    assert_eq!(
        replies(&out).len(),
        1,
        "never sent, answered at once: {out:?}"
    );
    (h, rid, op)
}

fn classes(h: &Harness, rid: Rid) -> Vec<RowCommit> {
    let classes = h.meta.journal_classes_of_rid(rid).unwrap();
    classes.into_iter().map(RowCommit::versionless).collect()
}

fn errno_told(out: &[Action], rid: Rid) -> Option<Code> {
    replies(out).into_iter().find_map(|(r, reply)| match reply {
        ClientReply::Outcome(MutateOutcome::Errno(code)) if r == rid => Some(*code),
        _ => None,
    })
}

/// Node 3 holds the lease after node 1, does not have node 1's rows, and drains
/// `op` from node 1's old inbox batch. What it journaled.
fn next_holder_runs(op: &MutateOp) -> Vec<LogRecord> {
    let mut next = Harness::new(3);
    alone(&mut next, 3);
    let from = next.meta.journal_tip().unwrap() + 1;
    let (batch, mut out) = (inbox_batch(1, 0, 1, op), Vec::new());
    let now = next.clk();
    next.core
        .inbox_drain(now, vec![batch], now.wait, &next.meta, &mut out)
        .unwrap();
    assert!(next.meta.lookup(ROOT_INO, "taken").unwrap().is_some());
    let txs = next.meta.journal_txs_from(from, usize::MAX).unwrap();
    txs.into_iter().flat_map(|tx| tx.records).collect()
}

type MakeOp = fn(&Harness) -> MutateOp;

/// Ops that a name in the way refuses.
fn refused_ops() -> [(&'static str, MakeOp); 2] {
    [
        ("create", |h| h.create("taken")),
        ("publish", |h| publish(h, "taken", true)),
    ]
}

/// The client heard no refusal of an op that the next holder then ran: it hears
/// what the log says. Before: `EEXIST` at once.
#[test]
fn a_refusal_the_next_holder_does_not_know_is_not_told() {
    for (what, op) in refused_ops() {
        let (mut h, rid, op) = sent_then_alone(op);
        let out = drive(&mut h, rid);
        let told = errno_told(&out, rid);
        // Node 1 is cut off with the row on its disk alone.
        let ran = next_holder_runs(&op);
        assert_eq!(told, None, "{what}: refused to its client, and it ran");

        let mut out = Vec::new();
        h.core.deposed(h.clk(), 3, 3, 2, &h.meta, &mut out);
        assert_eq!(errno_told(&out, rid), None, "{what}: {out:?}");
        assert!(h.core.clients.contains_key(&rid), "{what}: {out:?}");
        h.meta.strand_below_epoch(3).unwrap();
        assert_eq!(h.meta.completed_outcome(rid).unwrap(), None, "{what}");
        let seq = Replica::applied_seq(&h.meta).unwrap_or(0) + 1;
        Replica::apply_segment(&h.meta, seq, 3, 0, &[], &[], &ran).unwrap();
        assert!(
            matches!(
                h.meta.completed_outcome(rid).unwrap(),
                Some(constellation_meta::CompletedOutcome::Executed { .. })
            ),
            "{what}: the log has what the next holder did"
        );
    }
}

/// The refusal is journaled as one for another node and told once the log has it.
#[test]
fn a_refusal_of_a_sent_op_is_told_once_the_log_has_it() {
    for (what, op) in refused_ops() {
        let (mut h, rid, _) = sent_then_alone(op);
        h.core.idle_rounds = 5;
        let out = drive(&mut h, rid);
        assert!(replies(&out).is_empty(), "{what}: {out:?}");
        assert_eq!(
            h.core.idle_rounds, 0,
            "{what}: waits for the next idle round"
        );
        assert_eq!(classes(&h, rid), [RowCommit::ARCHIVE], "{what}");
        assert_eq!(h.core.stats.sent_refusals_awaiting_log, 1, "{what}");
        let out = h.archive_lands();
        assert_eq!(errno_told(&out, rid), Some(Code::Exists), "{what}");
        assert_eq!(h.core.stats.sent_refusals_awaiting_log, 1, "{what}");
        let left_to_the_gate = h.core.stats.answers_held_root_row_finish_holding;
        assert_eq!(left_to_the_gate, 0, "{what}");
    }
}

/// Another write gets into the journal right behind the refusal, and into the log
/// before it (the refusal waits behind the name it met, whose content is not
/// uploaded). The refusal waits for its own row, and keeps the rule of it.
/// Before: told with the other row, its own changed to one of this disk.
#[test]
fn a_later_row_in_the_log_does_not_release_the_refusal() {
    for settle in [false, true] {
        let (mut h, rid, _) = sent_then_alone(|h| h.create("taken"));
        let out = if settle {
            let deadline = h.core.clients[&rid].deadline;
            fire_with_a_write_behind_the_refusal(&mut h, deadline)
        } else {
            drive_with(&mut h, rid, fire_with_a_write_behind_the_refusal)
        };
        assert!(replies(&out).is_empty(), "settle: {settle}: {out:?}");
        let refusal = h.meta.outcome_row(rid).unwrap().unwrap().jseq;
        let tip = h.meta.journal_tip().unwrap();
        assert!(refusal < tip, "setup: no later row");

        let later: Vec<u64> = (refusal + 1..=tip).collect();
        h.core.note_shipped(&later, 0);
        let mut out = Vec::new();
        h.core.complete_ready(h.clk(), &h.meta, &mut out);
        assert!(replies(&out).is_empty(), "settle: {settle}: {out:?}");
        assert_eq!(classes(&h, rid), [RowCommit::ARCHIVE], "settle: {settle}");
        assert_eq!(h.core.stats.answers_held_root_row_finish_holding, 0);

        let out = h.archive_lands();
        assert_eq!(replies(&out).len(), 1, "settle: {settle}: {out:?}");
        if !settle {
            assert_eq!(errno_told(&out, rid), Some(Code::Exists));
        }
    }
}

/// The same refusal, parked on a later row by another path: it is not told and
/// its row is not changed when that row is in the log.
#[test]
fn a_refusal_parked_on_a_later_row_keeps_its_class() {
    let (mut h, rid, _) = sent_then_alone(|h| h.create("taken"));
    let out = drive_with(&mut h, rid, fire_with_a_write_behind_the_refusal);
    assert!(replies(&out).is_empty(), "{out:?}");
    let refusal = h.meta.outcome_row(rid).unwrap().unwrap().jseq;
    let tip = h.meta.journal_tip().unwrap();
    let park = h.core.first_park_for_tests().expect("a park");
    h.core.park_waits_for_row_for_tests(park, tip);
    let later: Vec<u64> = (refusal + 1..=tip).collect();
    h.core.note_shipped(&later, 0);
    let mut out = Vec::new();
    h.core.complete_ready(h.clk(), &h.meta, &mut out);
    assert!(replies(&out).is_empty(), "{out:?}");
    assert_eq!(classes(&h, rid), [RowCommit::ARCHIVE]);
    assert_eq!(errno_told(&h.archive_lands(), rid), Some(Code::Exists));
}

/// An op that was never sent has no other copy.
#[test]
fn a_refusal_of_an_op_never_sent_is_told_at_once() {
    let mut h = Harness::new(1);
    alone(&mut h, 2);
    for seq in [2, 1] {
        let (rid, op) = (h.rid(seq), h.create("taken"));
        let out = submit(&mut h, rid, op);
        assert_eq!(replies(&out).len(), 1, "{out:?}");
        assert_eq!(errno_told(&out, rid), (seq == 1).then_some(Code::Exists));
    }
    assert_eq!(h.core.stats.sent_refusals_awaiting_log, 0);
}

/// The refusals that are no plain errors, of a commit whose base is not the
/// file's and of an op whose lock grant ended: they wait as well.
#[test]
fn a_conflict_and_a_lapsed_lock_are_told_once_the_log_has_them() {
    for lapsed in [false, true] {
        let mut h = Harness::new(1);
        let ino = h.meta.allocate_ino(ROOT_INO).unwrap();
        let create = LogRecord::Create {
            parent: ROOT_INO,
            name: "f".into(),
            ino,
            mode: 0o644,
            uid: 0,
            gid: 0,
            time_ns: 1,
        };
        let content = LogRecord::WriteManifest {
            ino,
            base_manifest: None,
            manifest: manifest(b"old"),
            size: 3,
            time_ns: 1,
            mtime_ns: 1,
        };
        Replica::apply_segment(&h.meta, 1, 1, 0, &[], &[], &[create, content]).unwrap();
        h.core.lease.cached_holder = Some(2);
        let rid = h.rid(1);
        let (op, tag) = if lapsed {
            let op = MutateOp::Setattr {
                ino,
                mode: Some(0o600),
                uid: None,
                gid: None,
                size: None,
                atime_ns: None,
                mtime_ns: None,
            };
            let grant = GrantId { node: 9, seq: 4 };
            let ends = h.now.0 + 50;
            (op, LockTag(vec![LockToken::window(grant, ends)]))
        } else {
            let op = MutateOp::SetManifest {
                ino,
                base_manifest: Some(manifest(b"another")),
                manifest: manifest(b"new"),
                size: 3,
                mtime_ns: Some(1),
                ctime_ns: None,
            };
            (op, LockTag::default())
        };
        let out = h.step(Event::Submit {
            policy: Policy::Client,
            rid,
            op,
            tag,
        });
        assert!(sends(&out).iter().any(|(to, _)| *to == 2), "{out:?}");
        alone(&mut h, 2);
        let out = drive(&mut h, rid);
        assert!(replies(&out).is_empty(), "lapsed: {lapsed}: {out:?}");
        assert_eq!(classes(&h, rid), [RowCommit::ARCHIVE], "lapsed: {lapsed}");
        assert_eq!(h.core.stats.lock_lapsed_refusals, u64::from(lapsed));
        let out = h.archive_lands();
        let told = replies(&out);
        assert!(
            matches!(
                (lapsed, told.as_slice()),
                (true, [(r, ClientReply::Outcome(MutateOutcome::LockLapsed))])
                    | (false, [(r, ClientReply::Outcome(MutateOutcome::Conflict { .. }))])
                    if *r == rid
            ),
            "lapsed: {lapsed}: {out:?}"
        );
    }
}

/// No bucket: the op ends in doubt, never with the refusal.
#[test]
fn a_refusal_the_log_never_gets_ends_in_doubt() {
    let (mut h, rid, _) = sent_then_alone(|h| publish(h, "taken", true));
    let mut out = drive(&mut h, rid);
    for _ in 0..10 {
        let Some(c) = h.core.clients.get(&rid) else {
            break;
        };
        let (id, window) = (c.deadline, h.core.dl_t().settle_window);
        h.advance(window);
        out.extend(h.step(Event::Timer { id }));
    }
    assert_eq!(replies(&out), [(rid, &ClientReply::InDoubt)], "{out:?}");
}

/// The refusal's row could not be written: the op is not refused, and asks again.
#[test]
fn a_refusal_that_is_not_journaled_is_not_told() {
    for ever_sent in [true, false] {
        let mut h = if ever_sent {
            sent_then_alone(|h| h.create("taken")).0
        } else {
            let mut h = Harness::new(1);
            alone(&mut h, 2);
            let (first, op) = (h.rid(2), h.create("taken"));
            submit(&mut h, first, op);
            h
        };
        let rid = h.rid(1);
        constellation_meta::fail_journal_writes_on_this_thread_for_tests(1);
        let mut out = Vec::new();
        if !ever_sent {
            let op = h.create("taken");
            out = submit(&mut h, rid, op);
            assert!(classes(&h, rid).is_empty());
        }
        out.extend(drive(&mut h, rid));
        constellation_meta::fail_journal_writes_on_this_thread_for_tests(0);
        assert!(replies(&out).is_empty(), "sent: {ever_sent}: {out:?}");
        assert_eq!(classes(&h, rid), [RowCommit::ARCHIVE], "asked again");
        assert_eq!(errno_told(&h.archive_lands(), rid), Some(Code::Exists));
    }
}

/// The takeover gate drains this node's own old batch and refuses its op.
#[test]
fn an_own_batch_refused_in_the_gate_is_told_once_the_log_has_it() {
    let (mut h, rid, op) = sent_then_alone(|h| publish(h, "taken", true));
    let mut out = Vec::new();
    let batch = inbox_batch(1, 0, 1, &op);
    h.core
        .inbox_drain(h.clk(), vec![batch], h.clk().wait, &h.meta, &mut out)
        .unwrap();
    assert_eq!(classes(&h, rid), [RowCommit::ARCHIVE]);
    out.extend(drive(&mut h, rid));
    assert!(replies(&out).is_empty(), "{out:?}");
    assert_eq!(errno_told(&h.archive_lands(), rid), Some(Code::Exists));
}

/// A continuation epoch of one node: its own rule is the disk too.
#[test]
fn a_sole_member_of_an_epoch_waits_with_the_refusal_too() {
    let (mut h, rid, _) = sent_then_alone(|h| h.create("taken"));
    h.adopt_hold_at(h.clk(), 2);
    assert!(h.core.epoch_of_one());
    assert!(h.core.root_commit(Asker::Own).is_final(), "setup");
    let out = drive(&mut h, rid);
    assert!(replies(&out).is_empty(), "{out:?}");
    assert_eq!(classes(&h, rid), [RowCommit::ARCHIVE]);
}
