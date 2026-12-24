//! Reads of the local store that fail (an injected I/O error) where the answer
//! "nothing there" would run an op twice, let an answer leave early, invert
//! two ops or forget a promise. Each test arms one failure of one named read
//! and states what the core does instead; the retry then succeeds.

use super::await_retry::{
    chmod, create_in, drop_held_decide_via_core, exec_as, holder_with_a_seed, rid_of,
};
use super::*;
use constellation_fs_core::Ino;
use constellation_meta::locks::{GrantId, LockTag, LockToken};
use constellation_meta::InboxAck;
use constellation_meta::{armed_read_faults_for_tests, fail_reads_on_this_thread_for_tests};

/// Run `call` with the next read named `what` failing.
fn with_fault<T>(what: &'static str, call: impl FnOnce() -> T) -> T {
    fail_reads_on_this_thread_for_tests(what, 0, 1);
    let got = call();
    assert_eq!(
        armed_read_faults_for_tests(what),
        0,
        "the read under test ({what}) was not met"
    );
    got
}

/// Fail each `completed_outcome` read `call` makes, one per run; how many of
/// the runs answered `Busy`.
fn busy_reads(mut call: impl FnMut() -> Option<MutateOutcome>) -> u32 {
    let mut busy = 0;
    for skip in 0.. {
        fail_reads_on_this_thread_for_tests("completed_outcome", skip, 1);
        let got = call();
        let met = armed_read_faults_for_tests("completed_outcome") == 0;
        fail_reads_on_this_thread_for_tests("completed_outcome", 0, 0);
        if !met {
            assert!(skip > 0, "no read of the outcome");
            break;
        }
        busy += u32::from(got == Some(MutateOutcome::Busy));
    }
    busy
}

fn executed(h: &Harness, name: &str) -> bool {
    h.meta.lookup(ROOT_INO, name).unwrap().is_some()
}

fn accepted(out: &[Action], req: u64) -> bool {
    matches!(
        forward_outcome(out, req),
        Some(MutateOutcome::Accepted { .. })
    )
}

/// A copy of an op its requester settled (answered `Abandoned` for good)
/// meets an unreadable `completed` row: `Busy`, not run. Fails before: the op
/// ran after its caller was told it never would.
#[test]
fn a_forward_whose_outcome_cannot_be_read_is_not_run() {
    let settled = || {
        let mut h = Harness::new(1);
        h.hold(1, None);
        h.meta
            .journal_refusal(rid_of(2, 1), crate::ABANDONED_CODE, None)
            .unwrap();
        h
    };
    let busy = busy_reads(|| {
        let mut h = settled();
        let out = forward_from_2(&mut h, 1, "f");
        assert!(!executed(&h, "f"), "a settled op ran");
        forward_outcome(&out, 1)
    });
    assert!(busy > 0);
    let mut h = settled();
    let mut out = forward_from_2(&mut h, 1, "f");
    out.extend(h.archive_lands());
    assert_eq!(forward_outcome(&out, 1), Some(MutateOutcome::Abandoned));
    assert!(!executed(&h, "f"));
}

/// The probes before an execution (a lost dependency, the recall of read
/// delegations) refuse on an unreadable outcome, whichever read it is: the op
/// is not run without the check that the probe stands for.
#[test]
fn a_probe_that_cannot_read_the_outcome_refuses_the_op() {
    // (The probe's read, and the execution's where the probe lets it through.)
    for (deps_lost, recall, reads) in [(true, false, 1), (false, true, 2)] {
        let busy = busy_reads(|| {
            let mut h = Harness::new(1);
            h.core.cfg.delegation = deps_lost;
            h.core.cfg.recall_before_ack = recall;
            h.hold(1, None);
            let mut event = forward_event(&mut h, 1, "f");
            if deps_lost {
                h.meta.session().void_stream(5, 2);
                let Event::Peer {
                    msg: PeerMsg::MutateRequest { deps, .. },
                    ..
                } = &mut event
                else {
                    unreachable!()
                };
                deps.streams.raise(5, 3);
                assert!(Replica::deps_lost(&h.meta, deps));
            }
            let got = forward_outcome(&h.step(event), 1);
            assert!(!deps_lost || !executed(&h, "f"));
            // (A `Busy` after the execution is the answer's, not the probe's.)
            got.filter(|_| !executed(&h, "f"))
        });
        assert_eq!(busy, reads, "{deps_lost} {recall}");
    }
}

/// A settled op whose keys another node's sticky generation covers now is
/// answered from its outcome; with that unreadable, `Busy`: not redirected to
/// that node (which would run it), nor refused anew for the designation.
#[test]
fn a_settled_op_is_not_answered_for_the_designation_on_an_unreadable_outcome() {
    for reached in [None, Some(true)] {
        let busy = busy_reads(|| {
            let (mut h, d1, _) = route_fence_root::sticky_root();
            if reached.is_some() {
                route_fence_root::peers(&mut h, reached);
            }
            let rid = rid_of(2, 1);
            h.meta
                .journal_refusal(rid, crate::ABANDONED_CODE, None)
                .unwrap();
            let rows = h.meta.journal_rows_of_rid(rid).unwrap();
            let op = create_in(d1, "f", h.meta.allocate_ino(d1).unwrap());
            let mut out = route_fence_root::forward(&mut h, 2, 1, 1, op, false, (0, 0));
            out.extend(h.archive_lands());
            let got = route_fence_root::outcome_to(&out, 2);
            assert!(
                matches!(
                    got,
                    Some(
                        MutateOutcome::Busy | MutateOutcome::Abandoned | MutateOutcome::Held { .. }
                    ) | None
                ),
                "{reached:?}: {got:?}"
            );
            let now = h.meta.journal_rows_of_rid(rid).unwrap();
            assert!(now.is_empty() || now == rows, "refused anew: {now:?}");
            got
        });
        assert!(busy > 0, "{reached:?}");
    }
}

/// A rid whose outcome cannot be read counts as one that took effect: its
/// settle is held, never answered `Abandoned`.
#[test]
fn an_unreadable_rid_is_not_settled_as_never_run() {
    let h = Harness::new(1);
    let ask = || crate::core::holder::took_effect_here(&h.meta, rid_of(2, 1));
    assert!(!ask());
    assert!(with_fault("completed_outcome", ask));
}

/// An op of an inbox batch that an earlier tenure answered is not run when
/// the watermark that says so cannot be read. Fails before: it ran again.
#[test]
fn an_inbox_op_is_not_run_over_an_unreadable_watermark() {
    let mut h = Harness::new(1);
    h.hold(1, None);
    let op = h.create("f");
    let batch = inbox_batch(2, 4, 9, &op);
    h.meta
        .journal_inbox_ack(
            InboxAck {
                epoch: batch.epoch,
                node: 2,
                n: 4,
                i: 0,
            },
            None,
        )
        .unwrap();
    let rows = h.meta.peek_journal_after(0).unwrap();
    let seqs: Vec<u64> = rows.iter().map(|(seq, _)| *seq).collect();
    h.meta.ack_journal_rows_at(&seqs, 1).unwrap();
    let now = h.clk();
    let run = |h: &mut Harness| {
        h.core
            .execute_inbox_batch(now, &batch, now.wait, true, &h.meta, &mut Vec::new())
            .is_ok()
    };
    assert!(!with_fault("inbox_ack", || run(&mut h)), "it went on");
    assert!(!executed(&h, "f"));
    assert!(run(&mut h));
    assert!(!executed(&h, "f"), "covered by the watermark");
}

/// An unreadable replay queue holds an op, as an entry ahead of it does. Fails
/// before: the op overtook an acknowledged one queued on its keys.
#[test]
fn an_unreadable_replay_queue_blocks_an_op() {
    let mut h = Harness::new(1);
    h.hold(1, None);
    let op = h.create("f");
    let ask = || h.core.queue_gate_blocks(rid_of(2, 1), &op, &h.meta);
    assert!(!ask(), "an empty queue holds nothing");
    assert!(with_fault("replay queue", ask));
}

/// A lock's release waits while this node's queued replays cannot be read, and
/// one of them that is unresolved stays so. Fails before: the pins were
/// cleared and the lock went to the next owner with this node's tagged write
/// still to land.
#[test]
fn an_unreadable_replay_queue_keeps_a_lock_held() {
    let mut h = Harness::new(1);
    let now = h.clk();
    let grant = GrantId { node: 2, seq: 1 };
    let until = HonourMs(now.honour.0 + 5_000);
    let tag = LockTag(vec![LockToken::minted(
        grant,
        until,
        now,
        h.core.cfg.clock_id,
    )]);
    let op = h.create("f");
    h.meta.queue_replay(rid_of(1, 1), &op, &tag).unwrap();
    h.core.lock_note_replay_pins(now, &h.meta);
    let pins = h.core.lk.replay_pins.len();
    assert_eq!(pins, 1);
    with_fault("replay queue", || {
        h.core.lock_note_replay_pins(now, &h.meta)
    });
    assert_eq!(h.core.lk.replay_pins.len(), pins, "a pin was forgotten");
    // (A process that has not read the queue yet has no pin to go by.)
    h.core.lk.replay_pins.clear();
    assert!(with_fault("replay queue", || {
        h.core.replay_blocks_release(grant, now, &h.meta)
    })
    .is_some());
    h.core.forget_replay_cache_for_test();
    assert!(with_fault("replay queue", || {
        h.core.replay_unresolved(&[grant], &h.meta)
    }));
}

/// The outcome row a refused replay's copy rests on cannot be read: it is not
/// committed, and the copy waits. Fails before: taken as in the log.
#[test]
fn an_unreadable_outcome_row_is_not_committed() {
    let h = Harness::new(1);
    let rid = rid_of(1, 1);
    assert!(h.core.copy_row_committed(rid, &h.meta), "no row: the log's");
    assert!(!with_fault("outcome_row", || {
        h.core.copy_row_committed(rid, &h.meta)
    }));
    assert!(with_fault("outcome_row", || {
        h.core.outcome_uncommitted(rid, &h.meta)
    }));
}

/// The emission gate holds an answer whose own row it cannot read (the
/// second of its two reads), and an outcome whose kind it cannot read is
/// judged by the remote rule.
#[test]
fn the_emission_gate_holds_what_it_cannot_read() {
    let mut h = Harness::new(1);
    h.hold(1, None);
    let op = h.create("f");
    exec_as(&h, RowCommit::ARCHIVE, rid_of(1, 1), &op);
    let hold = with_fault("outcome_row", || {
        h.core.root_row_hold(rid_of(1, 1), true, &h.meta)
    });
    assert!(hold.is_some_and(|hold| hold.unreadable), "{hold:?}");
    // A refusal's row, this node's own: another node's rule.
    h.meta
        .journal_refusal(rid_of(1, 2), crate::ABANDONED_CODE, None)
        .unwrap();
    let first = h.meta.journal_rows_of_rid(rid_of(1, 2)).unwrap()[0].0;
    h.meta
        .reclass_journal_tx(first, RowCommit::ARCHIVE)
        .unwrap();
    let ask = || h.core.row_answers_remote(rid_of(1, 2), &h.meta);
    assert!(ask());
    assert!(with_fault("completed_outcome", ask));
    assert!(with_fault("journal_rows_of_rid", ask));
}

/// The class an answer leaves under is not guessed from a row that cannot be
/// read: the caller answers in doubt.
#[test]
fn an_answers_class_is_not_guessed() {
    let mut h = Harness::new(1);
    h.hold(1, None);
    let op = h.create("f");
    let rid = rid_of(1, 1);
    exec_as(&h, RowCommit::LONE, rid, &op);
    assert!(h.core.completed_source(&h.meta, rid).is_ok());
    for read in [
        "completed_outcome",
        "outcome_from_log",
        "journal_rows_of_rid",
    ] {
        let source = with_fault(read, || h.core.completed_source(&h.meta, rid));
        assert!(source.is_err(), "{read}");
    }
}

/// A forward executed and its answer parked for the archive.
fn parked_answer() -> Harness {
    let mut h = Harness::new(1);
    h.hold(1, None);
    let out = forward_from_2(&mut h, 1, "f");
    assert!(!accepted(&out, 1), "answered before the archive: vacuous");
    assert_eq!(h.core.rd.parked_len(), 1);
    h
}

/// A parked answer whose rid cannot be read at the moment it would leave stays
/// parked. Fails before: its row counted as gone and the answer was aborted.
#[test]
fn a_parked_answer_that_cannot_be_checked_stays_parked() {
    let mut h = parked_answer();
    let tip = h.meta.journal_tip().unwrap();
    h.core.note_shipped(&[], tip);
    let mut out = Vec::new();
    with_fault("completed_outcome", || {
        h.core.complete_ready(h.clk(), &h.meta, &mut out)
    });
    assert_eq!(h.core.rd.parked_len(), 1, "{out:?}");
    assert!(forward_outcome(&out, 1).is_none(), "{out:?}");
    h.core.complete_ready(h.clk(), &h.meta, &mut out);
    assert!(accepted(&out, 1), "{out:?}");
}

/// The outcome a parked answer is checked against cannot be read when it
/// parks: the requester is answered `Busy` and asks again, the answer is not
/// kept without its check.
#[test]
fn an_answer_that_cannot_be_remembered_is_not_parked() {
    let mut h = parked_answer();
    let mut out = Vec::new();
    let kept = with_fault("completed_outcome", || {
        h.core
            .keep_parked_completed(h.clk(), rid_of(2, 1), &h.meta, &mut out)
    });
    assert!(!kept, "the caller goes on with a park that is gone");
    assert!(h.core.rd.parked_len() == 0);
    assert_eq!(forward_outcome(&out, 1), Some(MutateOutcome::Busy));
}

/// A decided drop whose plan cannot be read is not taken as fenced. Fails
/// before: no plan, so the drop was cancelled with its record in the journal.
#[test]
fn a_drop_whose_plan_cannot_be_read_is_not_cancelled() {
    let (mut h, broken) = holder_with_a_seed();
    h.meta.set_parent_taint_conservative(false);
    exec_as(&h, RowCommit::LONE, rid_of(1, 6), &chmod(broken, 0o600));
    let out = drop_held_decide_via_core(&mut h, broken);
    let done = |out: &[Action]| {
        out.iter()
            .any(|a| matches!(a, Action::ControlDone { op: OpId(900), .. }))
    };
    assert!(!done(&out), "decided and waiting for the log: {out:?}");
    let parked = h.core.rd.parked_len();
    let mut out = Vec::new();
    with_fault("drop plan", || {
        h.core.complete_ready(h.clk(), &h.meta, &mut out)
    });
    assert!(!done(&out), "cancelled: {out:?}");
    assert_eq!(h.core.rd.parked_len(), parked);
    assert_eq!(h.meta.drop_plans().unwrap().len(), 1);
}

/// The core's cursor and its fencing floor at a start are the replica's, read
/// until they can be. Fails before: the cursor went back to segment 1 and the
/// log was applied over itself.
#[test]
fn a_start_does_not_take_an_unreadable_position_for_zero() {
    let mut h = Harness::new(1);
    let now = h.clk();
    let theirs = crate::segment::encode(1, 3, 5, &[], &[], &[]).unwrap();
    h.core
        .apply_incoming(now, 1, &theirs, &h.meta, &mut Vec::new())
        .unwrap();
    for read in ["applied_seq", "applied position"] {
        h.core = Core::new(h.core.cfg.clone());
        with_fault(read, || h.core.start(now, &h.meta, &mut Vec::new()));
        assert_eq!(h.core.ship().next_seq, 2, "{read}");
        assert_eq!(h.core.ship().max_epoch, 3, "{read}");
    }
    let epoch = with_fault("applied position", || Replica::applied_epoch(&h.meta));
    assert_eq!(epoch, 3);
}

/// What this node promised, lost or owes survives one failed read of it: the
/// port reads again instead of answering that there is nothing.
#[test]
fn the_ports_persisted_facts_are_not_forgotten() {
    let mut h = Harness::new(1);
    h.hold(1, None);
    let op = h.create("f");
    let rid = rid_of(1, 1);
    exec_as(&h, RowCommit::LONE, rid, &op);
    let m = &h.meta;
    Replica::persist_lost(m, true).unwrap();
    m.persist_epoch_owes_move(Some((3, 4))).unwrap();
    m.persist_lease_released(Some((5, 6))).unwrap();
    let marker = [LogRecord::Completed { rid }];
    m.persist_gate_marker(Some((7, &marker))).unwrap();
    m.persist_gate_orphan_proof(Some((8, Default::default())))
        .unwrap();
    let rows = m.journal_txs_from(0, usize::MAX).unwrap();
    Meta::member_copy_put(m, 9, 1, &rows).unwrap();
    assert!(with_fault("kv_get", || Replica::lost_persisted(m)));
    let owed = with_fault("kv_get", || Replica::epoch_owes_move(m));
    assert_eq!(owed, Some((3, 4)));
    let released = with_fault("kv_get", || Replica::lease_released(m));
    assert_eq!(released, Some((5, 6)));
    assert!(with_fault("kv_get", || Replica::gate_marker_persisted(m)).is_some());
    assert!(with_fault("kv_get", || Replica::gate_orphan_proof_persisted(m)).is_some());
    let epochs = with_fault("member_copy_epochs", || Replica::member_copy_epochs(m));
    assert_eq!(epochs, vec![9]);
    assert!(with_fault("outcome_row", || Replica::outcome_row(m, rid)).is_some());
    let class = with_fault("journal_rows_of_rid", || {
        Replica::journal_class_of_rid(m, rid)
    });
    assert!(class.is_some());
    let txs = with_fault("journal_txs_from", || {
        Replica::journal_txs_from(m, 0, usize::MAX)
    });
    assert!(!txs.is_empty());
    let origins = with_fault("journal_origins", || Replica::try_journal_origins(m, &[1]));
    assert!(origins.is_err());
}

/// A delegate's own rows are not taken as shipped, nor its stream as empty,
/// when they cannot be read.
#[test]
fn a_streams_rows_do_not_vanish() {
    let h = Harness::new(3);
    let before = h.meta.before_the_core_for_tests();
    let dir = h.meta.mkdir(ROOT_INO, "a", 0o755, 0, 0).unwrap().ino;
    drop(before);
    constellation_meta::MetaStore::ack_journal(&h.meta, h.meta.journal_tip().unwrap()).unwrap();
    let grant = [LogRecord::DelegateNode {
        node: 3,
        gen: 7,
        dirs: vec![constellation_meta::SubtreeGrant {
            dir,
            kind: constellation_meta::SubtreeKind::Placed,
        }],
    }];
    h.meta
        .apply_segment_rows(1, 1, 1, &[1], &[(0, 0)], &grant, &Default::default())
        .unwrap();
    let op = create_in(dir, "f", h.meta.allocate_ino(dir).unwrap());
    let none = constellation_meta::Position::ZERO;
    Replica::delegate_execute(
        &h.meta,
        &op,
        Some(rid_of(3, 1)),
        7,
        none,
        &LockTag::NONE,
        h.clk(),
    )
    .unwrap();
    let idx = with_fault("delegate_idx", || Replica::delegate_idx(&h.meta, 7));
    assert_eq!(idx, 1);
    let rows = with_fault("delegate_txs_from", || {
        Replica::delegate_txs_from(&h.meta, 7, 1, 1)
    });
    assert_eq!(rows.len(), 1);
    // The segment that carries the row back: with the journal unreadable it is
    // refused whole, never applied beside the own copy.
    let records = &rows[0].records;
    let seqs: Vec<u64> = (2..).take(records.len()).collect();
    let origins = vec![(7, 1); records.len()];
    let through = *seqs.last().unwrap();
    let apply = || {
        let none = Default::default();
        h.meta
            .apply_segment_rows(2, 1, through, &seqs, &origins, records, &none)
    };
    assert!(with_fault("own row of a segment", apply).is_err());
    assert_eq!(h.meta.applied_seq().unwrap(), 1);
    apply().unwrap();
    assert_eq!(Replica::delegate_idx(&h.meta, 7), 1);
}

/// A fact this node persisted that does not decode is not an unset one: the
/// port stops instead of answering that nothing is owed.
#[test]
fn an_undecodable_fact_is_not_an_unset_one() {
    for key in [
        "epoch_owes_move",
        "lease_released",
        "gate_orphan_proof",
        "gate_marker",
    ] {
        let h = Harness::new(1);
        h.meta.kv_set(key, "damaged").unwrap();
        h.meta.panic_on_store_fault_for_tests();
        let read = || match key {
            "epoch_owes_move" => Replica::epoch_owes_move(&h.meta).is_none(),
            "lease_released" => Replica::lease_released(&h.meta).is_none(),
            "gate_orphan_proof" => Replica::gate_orphan_proof_persisted(&h.meta).is_none(),
            _ => Replica::gate_marker_persisted(&h.meta).is_none(),
        };
        let stopped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(read));
        assert!(stopped.is_err(), "{key}: {stopped:?}");
    }
}

/// An in-doubt op of this node's whose outcome cannot be read is held: not
/// answered from a second read as some other row. Fails before: a settle's
/// refusal was answered without its settle rule.
#[test]
fn an_own_outcome_that_cannot_be_read_holds_the_op() {
    let mut h = Harness::new(1);
    h.hold(1, None);
    let rid = rid_of(1, 1);
    h.meta
        .journal_refusal(rid, crate::ABANDONED_CODE, None)
        .unwrap();
    let mut out = Vec::new();
    let now = h.clk();
    let got = with_fault("completed_outcome", || {
        h.core.own_completed_answer(now, rid, 1, &h.meta, &mut out)
    });
    assert_eq!(got, Some(MutateOutcome::held(0)));
    assert_eq!(h.core.stats.unreadable_held, 1);
    // No row of the rid: no answer, nothing held.
    let other = rid_of(1, 2);
    let got = h
        .core
        .own_completed_answer(now, other, 1, &h.meta, &mut out);
    assert_eq!(got, None);
    assert_eq!(h.core.stats.unreadable_held, 1);
}

/// A replay queue that cannot be read holds an op behind it. Fails before: the
/// op ran ahead of the node's own replays.
#[test]
fn an_unreadable_replay_queue_counts_as_unsettled() {
    let h = Harness::new(1);
    let rid = Some(rid_of(1, 9));
    assert!(!h.core.own_replays_unsettled_ahead_of(&h.meta, rid));
    let unsettled = with_fault("replay queue", || {
        h.core.own_replays_unsettled_ahead_of(&h.meta, rid)
    });
    assert!(unsettled);
}

/// The second read of the queue (the rows the op owes) fails: held, not sent
/// as owing none.
#[test]
fn an_op_is_not_sent_without_the_rows_its_queue_entry_owes() {
    for unreadable in [false, true] {
        let mut h = Harness::new(2);
        h.core.cfg.delegation = true;
        h.core.cfg.p2p = true;
        h.core.cfg.forwarding = true;
        h.core.lease.cached_holder = Some(1);
        let (rid, _) = create_nowait(&mut h, 1, "f");
        let mut out = Vec::new();
        let now = h.clk();
        fail_reads_on_this_thread_for_tests("replay queue", 1, u32::from(unreadable));
        let held = h.core.hold_for_lost_deps(now, rid, &h.meta, &mut out);
        assert_eq!(armed_read_faults_for_tests("replay queue"), 0);
        assert_eq!(held, unreadable);
    }
}

/// An op that was never sent and whose outcome cannot be read at its deadline
/// is not abandoned: the log may carry it. The deadline's own lookup failing
/// holds it; a later read failing is no "no row" either. Fails before:
/// `Abandoned` over a row that could not be read.
#[test]
fn a_deadline_does_not_abandon_an_op_on_an_unreadable_outcome() {
    // How many reads succeed before they fail; `None`: all succeed.
    for readable in [None, Some(0), Some(1)] {
        let mut h = Harness::new(2);
        let (rid, out) = create_nowait(&mut h, 1, "f");
        let deadline = timers(&out, TimerKind::ClientDeadline)[0];
        if let Some(skip) = readable {
            fail_reads_on_this_thread_for_tests("completed_outcome", skip, 100);
        }
        h.advance(120_000);
        let out = h.step(Event::Timer { id: deadline });
        fail_reads_on_this_thread_for_tests("completed_outcome", 0, 0);
        let abandoned = replies(&out).iter().any(|(r, reply)| {
            *r == rid && matches!(reply, ClientReply::Outcome(MutateOutcome::Abandoned))
        });
        assert_eq!(abandoned, readable.is_none(), "{readable:?}: {out:?}");
        assert_eq!(h.core.stats.settled_local, u64::from(readable.is_none()));
    }
}

/// A delegate (node 3, generation 7) with node 2's create of `/d/a` to run.
fn delegate_with_a_forward(done: bool) -> (Harness, Ino, Event) {
    let (h, dir, _, _) = delegate_renewed_once();
    let rid = Rid {
        node: 2,
        incarnation: 1,
        seq: 1,
    };
    let op = MutateOp::Create {
        parent: dir,
        name: "a".into(),
        ino: h.meta.allocate_ino(dir).unwrap(),
        mode: 0o644,
        uid: 0,
        gid: 0,
    };
    if done {
        let row = [LogRecord::Completed { rid }];
        Replica::apply_segment(&h.meta, 2, 1, 0, &[], &[], &row).unwrap();
    }
    let event = Event::Peer {
        from: 2,
        msg: PeerMsg::MutateRequest {
            req: OpId(500),
            rid,
            op,
            acked_through: 0,
            deps: constellation_meta::Position::ZERO,
            applied: 0,
            tag: Default::default(),
            settle: false,
            routed_gen: 7,
            touched_gen: 0,
            inbox_ever: false,
            echo: None,
            df: Default::default(),
        },
    };
    (h, dir, event)
}

fn reply_position(out: &[Action]) -> Option<(MutateOutcome, u64)> {
    sends(out).into_iter().find_map(|(_, m)| match m {
        PeerMsg::MutateReply {
            outcome, position, ..
        } => Some((outcome.clone(), position.seq)),
        _ => None,
    })
}

/// A delegate that cannot read a rid's outcome, at whichever read, does not
/// run the op. Fails before: an op the log carried ran again.
#[test]
fn a_delegate_does_not_run_an_op_on_an_unreadable_outcome() {
    let mut busy = 0;
    for skip in 0.. {
        let (mut h, dir, event) = delegate_with_a_forward(true);
        fail_reads_on_this_thread_for_tests("completed_outcome", skip, 100);
        let out = h.step(event);
        let met = armed_read_faults_for_tests("completed_outcome") < 100;
        fail_reads_on_this_thread_for_tests("completed_outcome", 0, 0);
        assert!(h.meta.lookup(dir, "a").unwrap().is_none(), "ran at {skip}");
        busy += u32::from(matches!(
            reply_position(&out),
            Some((MutateOutcome::Busy, _))
        ));
        if !met {
            break;
        }
    }
    assert!(busy > 0);
}

/// A delegate's answer and its read index name the applied position even when
/// a read of it fails. Fails before: 0, below what the answer depends on.
#[test]
fn a_delegates_position_is_not_zero_on_an_unreadable_row() {
    for skip in 0.. {
        let (mut h, _, event) = delegate_with_a_forward(true);
        let applied = h.meta.applied_seq().unwrap();
        assert!(applied > 0);
        fail_reads_on_this_thread_for_tests("applied_seq", skip, 1);
        let out = h.step(event);
        let met = armed_read_faults_for_tests("applied_seq") == 0;
        fail_reads_on_this_thread_for_tests("applied_seq", 0, 0);
        let (_, seq) = reply_position(&out).expect("an answer from the row");
        assert_eq!(seq, applied, "read {skip}");
        if !met {
            assert!(skip > 0);
            break;
        }
    }
    let (mut h, dir, _, _) = delegate_renewed_once();
    let applied = h.meta.applied_seq().unwrap();
    let now = h.clk();
    let got = with_fault("applied_seq", || h.deleg_read_index(now, 2, dir, None));
    let Some(crate::event::ReadIndexOutcome::Ok { position, .. }) = got else {
        panic!("{got:?}");
    };
    assert_eq!(position.seq, applied);
}

/// Readable, a delegate runs an op with no outcome row and answers one that
/// has it from the row.
#[test]
fn a_delegate_runs_an_op_with_no_outcome_row_and_dedups_one_with_it() {
    for done in [false, true] {
        let (mut h, dir, event) = delegate_with_a_forward(done);
        let out = h.step(event);
        assert_eq!(h.meta.lookup(dir, "a").unwrap().is_some(), !done);
        // (A fresh row's answer waits for its group: parked, not refused.)
        match reply_position(&out) {
            Some((outcome, _)) => {
                assert!(matches!(outcome, MutateOutcome::Accepted { .. }), "{out:?}")
            }
            None => assert!(!done, "{out:?}"),
        }
        assert_eq!(h.core.stats.unreadable_held, 0);
    }
}

/// A delegation installed with the applied position unreadable still floors
/// its reply bases at what is applied.
#[test]
fn an_installed_delegations_floor_is_not_zero_on_an_unreadable_row() {
    let mut h = Harness::new(3);
    h.core.cfg.delegation = true;
    h.core.cfg.p2p = true;
    h.core.lease.cached_holder = Some(1);
    delegated_to_me(&h.meta, 3);
    let applied = h.meta.applied_seq().unwrap();
    let now = h.clk();
    let mut out = Vec::new();
    with_fault("applied_seq", || {
        h.core.delegation_sync(now, &h.meta, &mut out)
    });
    assert_eq!(h.core.shipped_floor, applied);
}

/// The record a stream of the root's own waits for is not 0 (covered by the
/// archive at once) when the journal cannot be read.
#[test]
fn an_own_grants_row_is_not_zero_on_an_unreadable_journal() {
    let mut h = Harness::new(1);
    h.hold(1, None);
    h.meta
        .journal_refusal(rid_of(1, 1), crate::ABANDONED_CODE, None)
        .unwrap();
    let tip = h.meta.max_journal_seq().unwrap();
    assert!(tip > 0);
    constellation_meta::take_last_journaled();
    with_fault("max_journal_seq", || h.core.note_own_grant_row(7, &h.meta));
    assert_eq!(h.core.dl.own_grants[&7].record, tip);
    // An empty journal is 0, as before.
    let h = Harness::new(1);
    assert_eq!(Replica::max_journal_seq_known(&h.meta), 0);
    assert_eq!(Replica::journal_tip(&h.meta), 0);
    assert!(Replica::journal_own_gens_known(&h.meta).is_empty());
    assert!(Replica::deleg_prev_roots_known(&h.meta, 7).is_empty());
}

/// An unreadable leave row is not "none": a note is not marked over it, nor is
/// a mark taken back for a new incarnation.
#[test]
fn an_unreadable_leave_row_is_not_no_row() {
    let mut h = Harness::new(1);
    h.hold(1, None);
    let now = h.clk();
    assert!(!h.core.leave_note_stale(2, OpId(5), &h.meta));
    constellation_meta::fail_store_reads_after_on_this_thread_for_tests(0, 1);
    assert!(h.core.leave_note_stale(2, OpId(5), &h.meta));
    // The log's row is the new incarnation's; this root's mark the old one's.
    let row = |req| LogRecord::NodeLeaving {
        node: 2,
        req,
        leaving: true,
    };
    let old = (1 << 40) | 1;
    Replica::apply_records_journaled(&h.meta, &[row((2 << 40) | 1)], None).unwrap();
    h.core.dl.leaving.insert(
        2,
        crate::core::delegate::LeaveMark {
            req: old,
            operator: false,
            last_note: now.wait,
            unnamed_at: None,
            journaled: None,
            note: None,
        },
    );
    constellation_meta::fail_store_reads_after_on_this_thread_for_tests(0, 1);
    h.core.leave_incarnation_back(now, 2, 2, &h.meta);
    constellation_meta::fail_store_reads_after_on_this_thread_for_tests(0, 0);
    assert!(
        h.core.dl.leaving.contains_key(&2),
        "the mark was taken back"
    );
}

/// A new incarnation whose leave row could not be read is looked at again at
/// its next lock request: it is noted as seen only once. Fails before: the
/// node stayed refused until the lapse.
#[test]
fn an_unread_leave_row_is_read_at_the_next_lock_request() {
    let mut h = Harness::new(1);
    h.hold(1, None);
    let now = h.clk();
    h.core.dl.leaving.insert(
        2,
        crate::core::delegate::LeaveMark {
            req: (1 << 40) | 1,
            operator: false,
            last_note: now.wait,
            unnamed_at: None,
            journaled: None,
            note: None,
        },
    );
    h.core.lk.incarnations.insert(2, 1);
    let ask = |h: &mut Harness| {
        h.core
            .lock_note_incarnation(now, 2, 2, &h.meta, &mut Vec::new())
    };
    constellation_meta::fail_store_reads_after_on_this_thread_for_tests(0, 1);
    assert!(ask(&mut h));
    constellation_meta::fail_store_reads_after_on_this_thread_for_tests(0, 0);
    assert!(h.core.dl.leaving.contains_key(&2));
    assert!(ask(&mut h));
    assert!(!h.core.dl.leaving.contains_key(&2), "taken back");
}

/// With no leave row at all, a new incarnation takes the old one's mark back.
#[test]
fn a_mark_with_no_row_is_taken_back_for_a_new_incarnation() {
    let mut h = Harness::new(1);
    h.hold(1, None);
    let now = h.clk();
    h.core.dl.leaving.insert(
        2,
        crate::core::delegate::LeaveMark {
            req: (1 << 40) | 1,
            operator: false,
            last_note: now.wait,
            unnamed_at: None,
            journaled: None,
            note: None,
        },
    );
    h.core.leave_incarnation_back(now, 2, 2, &h.meta);
    assert!(!h.core.dl.leaving.contains_key(&2));
}

/// The roots an earlier tenure still owed are sealed though the set cannot be
/// read at first.
#[test]
fn inherited_previous_roots_survive_an_unreadable_row() {
    let mut h = Harness::new(1);
    h.core.cfg.delegation = true;
    h.core.cfg.p2p = true;
    h.hold(1, None);
    delegated_to_me(&h.meta, 2);
    let now = h.clk();
    let mut out = Vec::new();
    h.core.delegation_sync(now, &h.meta, &mut out);
    h.meta.set_deleg_prev_roots(7, &[5]).unwrap();
    with_fault("deleg_prev_roots", || {
        h.core.deleg_inherit_prev_roots(now, 7, &h.meta, &mut out)
    });
    let owed = &h.core.dl.gens[&7].prev_roots;
    assert!(owed.contains(&5), "{owed:?}");
}

/// The journal's tip, highest seq and own generations are read again rather
/// than taken as none.
#[test]
fn the_journals_bounds_are_not_zero_on_an_unreadable_row() {
    let h = Harness::new(1);
    let before = h.meta.before_the_core_for_tests();
    h.meta
        .journal_refusal(rid_of(1, 1), crate::ABANDONED_CODE, None)
        .unwrap();
    drop(before);
    let m = &h.meta;
    let tip = with_fault("journal_tip", || Replica::journal_tip(m));
    assert!(tip > 0);
    let max = with_fault("max_journal_seq", || Replica::max_journal_seq_known(m));
    assert_eq!(max, tip);
    let (mut h, _, event) = delegate_with_a_forward(false);
    h.step(event);
    h.meta.fail_journal_emptiness_reads_for_tests(1);
    assert_eq!(Replica::journal_own_gens_known(&h.meta), vec![7]);
}

/// The end of a claimed stream waits while the held rows' origins cannot be
/// read. Fails before: taken as another stream's, the end cut below them.
#[test]
fn a_claims_end_waits_on_unreadable_origins() {
    let held = Ok([3u64].into_iter().collect());
    let unreadable = |_: &[u64]| Err(constellation_meta::MetaError::Invalid("unreadable".into()));
    assert_eq!(
        Core::claim_wait_from(7, false, held, unreadable),
        Some(super::super::delegate::ClaimWait::Unknown)
    );
}

/// A refusal is not delivered over a row that cannot be read; with no row at
/// all nothing is withheld.
#[test]
fn a_refusal_waits_on_an_unreadable_outcome() {
    let h = Harness::new(2);
    let rid = rid_of(2, 1);
    assert!(h.core.executed_row_stands(rid, &h.meta).is_none());
    let got = with_fault("completed_outcome", || {
        h.core.executed_row_stands(rid, &h.meta)
    });
    assert!(got.is_some());
}

/// Where a settle's refusal came from decides what its answer waits for:
/// unreadable, the op is held.
#[test]
fn a_refusal_of_unknown_origin_holds_the_op() {
    let mut h = Harness::new(1);
    h.hold(1, None);
    let rid = rid_of(1, 1);
    h.meta
        .journal_refusal(rid, crate::ABANDONED_CODE, None)
        .unwrap();
    let mut out = Vec::new();
    let now = h.clk();
    let got = with_fault("outcome_from_log", || {
        h.core.own_completed_answer(now, rid, 1, &h.meta, &mut out)
    });
    assert_eq!(got, Some(MutateOutcome::held(0)));
}

/// The log says `rid` ran.
fn completed_in_the_log(h: &Harness, rid: Rid) {
    h.meta
        .apply_records(&[LogRecord::Completed { rid }])
        .unwrap();
}

fn queued(h: &Harness, rid: Rid) -> bool {
    h.meta
        .pending_replays()
        .unwrap()
        .iter()
        .any(|q| q.rid == rid)
}

/// The gate's replay runs an entry whose rid has no outcome, and `execute`
/// does not look again: an unreadable row leaves the entry queued. Fails
/// before: the op ran a second time.
#[test]
fn the_gates_replay_does_not_run_an_op_over_an_unreadable_outcome() {
    for ran in [true, false] {
        let mut h = Harness::new(1);
        h.hold(1, None);
        let rid = rid_of(1, 1);
        let op = h.create("f");
        h.meta.queue_replay(rid, &op, &Default::default()).unwrap();
        if ran {
            completed_in_the_log(&h, rid);
        }
        let now = h.clk();
        with_fault("completed_outcome", || {
            h.core
                .replay_queue_locally(now, &h.meta, &mut Vec::new())
                .unwrap()
        });
        assert!(!executed(&h, "f"));
        assert!(queued(&h, rid));
        assert_eq!(h.core.stats.unreadable_held, 1);
        h.core
            .replay_queue_locally(h.clk(), &h.meta, &mut Vec::new())
            .unwrap();
        assert_eq!(executed(&h, "f"), !ran, "readable: as before");
        assert!(!queued(&h, rid));
    }
}

/// A folded truncate that cannot be read holds the commit folded over it.
/// Fails before: the gate went on without knowing whether the truncate took
/// effect, and ran the commit.
#[test]
fn a_folded_truncate_with_an_unreadable_outcome_holds_its_commit() {
    let mut h = Harness::new(1);
    let before = h.meta.before_the_core_for_tests();
    let file = h.meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap();
    drop(before);
    let truncate = MutateOp::Setattr {
        ino: file.ino,
        mode: None,
        uid: None,
        gid: None,
        size: Some(0),
        atime_ns: None,
        mtime_ns: None,
    };
    let commit = MutateOp::SetManifest {
        ino: file.ino,
        base_manifest: None,
        manifest: Vec::new(),
        size: 0,
        mtime_ns: None,
        ctime_ns: None,
    };
    let (cut, write) = (rid_of(1, 1), rid_of(1, 2));
    h.meta
        .queue_replay(cut, &truncate, &Default::default())
        .unwrap();
    h.meta
        .queue_replay(write, &commit, &Default::default())
        .unwrap();
    completed_in_the_log(&h, cut);
    h.hold(1, None);
    let now = h.clk();
    with_fault("completed_outcome", || {
        h.core
            .replay_queue_locally(now, &h.meta, &mut Vec::new())
            .unwrap()
    });
    assert!(queued(&h, cut) && queued(&h, write));
    assert_eq!(h.meta.completed_outcome(write).unwrap(), None);
}

/// The drain sends nothing for an entry whose outcome it cannot read. Fails
/// before: it submitted the op again.
#[test]
fn the_drain_waits_on_an_unreadable_outcome() {
    let mut h = Harness::new(1);
    h.hold(1, None);
    let rid = rid_of(1, 1);
    let op = h.create("f");
    h.meta.queue_replay(rid, &op, &Default::default()).unwrap();
    completed_in_the_log(&h, rid);
    let mut out = Vec::new();
    let now = h.clk();
    with_fault("completed_outcome", || {
        h.core.on_drain_tick(now, &h.meta, &mut out)
    });
    assert!(queued(&h, rid), "{out:?}");
    assert!(!executed(&h, "f"));
    assert_eq!(h.core.stats.unreadable_held, 1);
    h.core.on_drain_tick(h.clk(), &h.meta, &mut out);
    assert!(!queued(&h, rid), "readable: forgotten, as before");
    assert!(!executed(&h, "f"));
}

/// A dropped row's refused entry is neither settled nor copied while its rid's
/// outcome cannot be read. Fails before: a settle went out for a completed rid.
#[test]
fn a_refused_entry_waits_on_an_unreadable_outcome() {
    let (mut h, rid) = super::await_retry::deposed_after_a_drop();
    completed_in_the_log(&h, rid);
    let mut out = Vec::new();
    let now = h.clk();
    with_fault("completed_outcome", || {
        h.core.on_drain_tick(now, &h.meta, &mut out)
    });
    assert!(
        super::await_retry::settle_sent(&out, rid).is_none(),
        "{out:?}"
    );
    assert!(!super::await_retry::copy_started(&out), "{out:?}");
    assert!(queued(&h, rid));
    assert_eq!(h.core.stats.unreadable_held, 1);
    h.core.on_drain_tick(h.clk(), &h.meta, &mut out);
    assert!(!queued(&h, rid), "readable: the write survived, as before");
    assert!(!super::await_retry::copy_started(&out), "{out:?}");
}

/// An op accepted in an epoch the log moved past is not sent to the new holder
/// while its outcome cannot be read. Fails before: it was.
#[test]
fn an_op_awaiting_the_log_is_not_rerouted_over_an_unreadable_outcome() {
    let (mut requester, rid, _) = awaiting_log_forward("v");
    crate::replica::Replica::apply_segment(&requester.meta, 1, 2, 0, &[], &[], &[]).unwrap();
    requester.core.ship.max_epoch = 2;
    requester.core.ship.next_seq = 2;
    requester.core.lease.cached_holder = Some(3);
    fail_reads_on_this_thread_for_tests("completed_outcome", 0, 1000);
    let _ = activity(&mut requester);
    fail_reads_on_this_thread_for_tests("completed_outcome", 0, 0);
    assert_eq!(requester.core.stats.awaiting_log_rerouted, 0);
    assert!(requester.core.clients.contains_key(&rid));
    assert!(requester.core.stats.unreadable_held > 0);
    let _ = activity(&mut requester);
    assert_eq!(
        requester.core.stats.awaiting_log_rerouted, 1,
        "readable: as before"
    );
}

/// No op is ended in doubt while its outcome cannot be read: its row may say
/// it ran. Fails before: its caller got `EIO`. With the row readable and
/// absent it ends in doubt, as before.
#[test]
fn an_op_with_an_unreadable_outcome_is_not_ended_in_doubt() {
    let (mut requester, rid, _) = awaiting_log_forward("v");
    let mut out = Vec::new();
    let now = requester.clk();
    with_fault("completed_outcome", || {
        requester
            .core
            .finish_in_doubt(now, rid, &requester.meta, &mut out)
    });
    assert!(requester.core.clients.contains_key(&rid), "{out:?}");
    assert_eq!(requester.core.stats.unreadable_held, 1);
    assert!(
        !timers(&out, TimerKind::ClientDeadline).is_empty(),
        "asked again: {out:?}"
    );
    requester
        .core
        .finish_in_doubt(requester.clk(), rid, &requester.meta, &mut out);
    assert!(!requester.core.clients.contains_key(&rid), "{out:?}");
}

/// A deadline whose lookup of the outcome fails once holds the op, whatever a
/// later read would say. Fails before: it was looked up again and the op went
/// on to its in-doubt end with an answerable row.
#[test]
fn a_deadline_over_an_unreadable_outcome_is_extended() {
    let (mut requester, rid, _) = awaiting_log_forward("v");
    completed_in_the_log(&requester, rid);
    let mut out = Vec::new();
    let now = requester.clk();
    with_fault("completed_outcome", || {
        requester
            .core
            .on_client_deadline_timer(now, rid, &requester.meta, &mut out)
    });
    assert!(requester.core.clients.contains_key(&rid), "{out:?}");
    assert_eq!(requester.core.stats.unreadable_held, 1);
    assert_eq!(timers(&out, TimerKind::ClientDeadline).len(), 1, "{out:?}");
    requester
        .core
        .on_client_deadline_timer(requester.clk(), rid, &requester.meta, &mut out);
    assert!(!requester.core.clients.contains_key(&rid), "{out:?}");
    assert_eq!(requester.core.stats.in_doubt, 0);
}

/// Where a journaled rid's row came from cannot be read: the deadline's
/// lookup says so instead of "no answer".
#[test]
fn a_deadline_lookup_reports_an_unreadable_origin() {
    let mut h = Harness::new(1);
    let rid = rid_of(1, 1);
    let before = h.meta.before_the_core_for_tests();
    h.meta
        .journal_refusal(rid, crate::ABANDONED_CODE, None)
        .unwrap();
    drop(before);
    h.core.lease.lost = true;
    assert_eq!(h.core.settled_outcome(rid, &h.meta).unwrap(), None);
    let got = with_fault("outcome_from_log", || h.core.settled_outcome(rid, &h.meta));
    assert!(got.is_err(), "{got:?}");
}

/// The S-check does not answer a refusal for an executed rid whose origin it
/// cannot read. Fails before: a node holding no lease delivered it.
#[test]
fn a_refusal_waits_on_an_executed_rid_of_unreadable_origin() {
    let h = Harness::new(2);
    let rid = rid_of(2, 1);
    completed_in_the_log(&h, rid);
    let got = with_fault("outcome_from_log", || {
        h.core.executed_row_stands(rid, &h.meta)
    });
    assert_eq!(got, Some(crate::core::client::ExecutedRow::Unreadable));
}

/// An awaiting-log op whose row cannot be read is looked at again on a timer:
/// the log may bring nothing more.
#[test]
fn an_unreadable_wait_for_the_log_is_looked_at_again() {
    let (mut requester, rid, _) = awaiting_log_forward("v");
    completed_in_the_log(&requester, rid);
    let mut out = Vec::new();
    let now = requester.clk();
    with_fault("completed_outcome", || {
        requester
            .core
            .answer_awaiting_log(now, &requester.meta, &mut out)
    });
    assert!(requester.core.clients.contains_key(&rid), "{out:?}");
    let ticks = timers(&out, TimerKind::ForwardBackoff);
    assert_eq!(ticks.len(), 1, "{out:?}");
    requester.advance(1_000);
    let out = requester.step(Event::Timer { id: ticks[0] });
    assert!(!requester.core.clients.contains_key(&rid), "{out:?}");
}

/// A forward the driver could not send backs off and goes out again, and says
/// nothing of the peer.
#[test]
fn an_unsent_forward_backs_off_and_is_sent_again() {
    let (_, mut h) = pair();
    let (_, out) = create_nowait(&mut h, 1, "f");
    let req = out
        .iter()
        .find_map(|a| match a {
            Action::Send {
                msg: PeerMsg::MutateRequest { req, .. },
                ..
            } => Some(*req),
            _ => None,
        })
        .expect("forwarded");
    let heard = h.core.stats.forwards_err;
    let out = h.step(Event::ForwardUnsent { req });
    assert!(
        !out.iter().any(|a| matches!(a, Action::Send { .. })),
        "{out:?}"
    );
    assert_eq!(h.core.stats.forwards_err, heard);
    assert_eq!(h.core.stats.unreadable_held, 1);
    let ticks = timers(&out, TimerKind::ForwardBackoff);
    assert_eq!(ticks.len(), 1, "{out:?}");
    h.advance(10_000);
    let out = h.step(Event::Timer { id: ticks[0] });
    assert!(
        out.iter().any(|a| matches!(
            a,
            Action::Send {
                msg: PeerMsg::MutateRequest { .. },
                ..
            }
        )),
        "sent again: {out:?}"
    );
}

/// An unreadable entry holds its keys, not the queue: an entry on other keys
/// goes out. Fails before: the tick ended at the head.
#[test]
fn an_unreadable_queue_head_does_not_hold_other_keys() {
    let mut h = Harness::new(1);
    h.hold(1, None);
    let (first, second) = (rid_of(1, 1), rid_of(1, 2));
    let (f, g) = (h.create("f"), h.create("g"));
    h.meta.queue_replay(first, &f, &Default::default()).unwrap();
    h.meta
        .queue_replay(second, &g, &Default::default())
        .unwrap();
    let now = h.clk();
    with_fault("completed_outcome", || {
        h.core.on_drain_tick(now, &h.meta, &mut Vec::new())
    });
    assert!(queued(&h, first));
    assert!(!executed(&h, "f"));
    assert!(executed(&h, "g"), "the other keys wait for nothing");
}

/// A deposed node whose only queued entry cannot be read still asks for the
/// lease once it has been stuck.
#[test]
fn a_queue_stuck_on_an_unreadable_entry_asks_for_the_lease() {
    let mut h = Harness::new(1);
    let rid = rid_of(1, 1);
    let op = h.create("f");
    h.meta.queue_replay(rid, &op, &Default::default()).unwrap();
    let tick = |h: &mut Harness| {
        let now = h.clk();
        let mut out = Vec::new();
        with_fault("completed_outcome", || {
            h.core.on_drain_tick(now, &h.meta, &mut out)
        });
        out
    };
    tick(&mut h);
    h.advance(h.core.cfg.replay_lease_fallback_ms + 1);
    let out = tick(&mut h);
    assert!(
        out.iter().any(|a| matches!(a, Action::S3 { .. })),
        "{out:?}"
    );
}

/// An entry behind a placeholder whose outcome cannot be read is not exempt
/// from the wait for this node's replays.
#[test]
fn an_unreadable_entry_behind_a_placeholder_is_still_waited_for() {
    let (h, broken) = super::await_retry::holder_with_a_seed();
    let remote = rid_of(2, 1);
    exec_as(
        &h,
        constellation_meta::RowCommit::ARCHIVE,
        remote,
        &chmod(broken, 0o600),
    );
    super::await_retry::drop_held(&h, broken);
    h.meta
        .queue_replay(rid_of(1, 9), &chmod(broken, 0o640), &Default::default())
        .unwrap();
    let queue = h.meta.pending_replays().unwrap();
    let held = || super::super::replay::held_behind_placeholders(&queue, &h.meta);
    let all = held();
    assert!(!all.is_empty(), "{queue:?}");
    let mut fewer = 0;
    for skip in 0..queue.len() as u32 {
        fail_reads_on_this_thread_for_tests("completed_outcome", skip, 1);
        fewer += u32::from(held().len() < all.len());
        fail_reads_on_this_thread_for_tests("completed_outcome", 0, 0);
    }
    assert!(fewer >= all.len() as u32, "{fewer} of {all:?}: {queue:?}");
}
