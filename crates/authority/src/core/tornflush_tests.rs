//! A keyspace the store flushes on its own must not outlive, in a power loss,
//! the rest of the transactions it was part of. A child of `tests`.

use super::*;

/// A process of node 1 over the store at `path`, holding `epoch` alone.
fn lone_root(path: &std::path::Path, epoch: Epoch) -> Harness {
    let mut h = Harness::new(1);
    h.meta = Meta::open(path).unwrap();
    h.meta.set_node_prefix(1).unwrap();
    h.meta.settle_deleg_grant_horizon(h.clk()).unwrap();
    h.core = Core::new(h.core.cfg.clone());
    h.core.start(h.clk(), &h.meta, &mut Vec::new());
    h.core.roster.make_singleton_for_test(1);
    h.core.roster.set_read_only_for_test((2..=8).collect());
    h.hold(epoch, None);
    h
}

/// A forwarded op that was never answered, then a flush of `completed` alone
/// and a power loss: the retry must not be told "done" for an op the store no
/// longer has.
#[test]
fn a_retry_after_a_power_loss_is_not_answered_done_for_a_lost_op() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = lone_root(dir.path(), 1);
    h.meta.arm_power_loss_for_tests().unwrap();
    let out = forward_from_2(&mut h, 5, "x");
    assert!(
        forward_outcome(&out, 5).is_none(),
        "answered before the archive has it: {out:?}"
    );
    h.meta.flush_keyspace_for_tests("completed").unwrap();
    let Harness { meta, .. } = h;
    meta.drop_losing_unsynced_for_tests();

    let mut h = lone_root(dir.path(), 2);
    let mut out = forward_from_2(&mut h, 5, "x");
    out.extend(h.archive_lands());
    let outcome = forward_outcome(&out, 5);
    assert!(
        matches!(outcome, Some(MutateOutcome::Accepted { .. })),
        "{out:?}"
    );
    assert!(
        h.meta.lookup(ROOT_INO, "x").unwrap().is_some(),
        "answered {outcome:?} for a file the store does not have"
    );
}

/// One node, an op its program was told succeeded and that is queued to be
/// replayed (the queue is on disk): the replay runs, the store flushes
/// `completed` alone and the power goes. The queue entry is back, and so must
/// the file be: a `completed` row that outlived the replay's own rows would
/// let the drain drop the entry as done.
#[test]
fn a_queued_replay_is_not_dropped_as_done_after_a_power_loss() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = lone_root(dir.path(), 1);
    h.meta.arm_power_loss_for_tests().unwrap();
    let rid = h.rid(7);
    let op = h.create("queued");
    h.meta.queue_replay(rid, &op, &Default::default()).unwrap();
    h.meta.sync().unwrap();
    h.core
        .replay_queue_locally(h.clk(), &h.meta, &mut Vec::new())
        .unwrap();
    assert!(
        h.meta.lookup(ROOT_INO, "queued").unwrap().is_some(),
        "premise: the replay ran"
    );
    h.meta.flush_keyspace_for_tests("completed").unwrap();
    let Harness { meta, .. } = h;
    meta.drop_losing_unsynced_for_tests();

    let mut h = lone_root(dir.path(), 2);
    h.core
        .replay_queue_locally(h.clk(), &h.meta, &mut Vec::new())
        .unwrap();
    let there = h.meta.lookup(ROOT_INO, "queued").unwrap().is_some();
    let queued = h.meta.pending_replays().unwrap().len();
    assert!(there, "the file is gone and {queued} replays are queued");
}

/// One node, a change whose segment is in the bucket: the ack moves the
/// applied position and removes the journal rows in one transaction. The
/// store flushes `local` alone and the power goes. The node must not come back
/// past a segment whose change it lacks: it never applies it again.
#[test]
fn the_applied_position_is_not_ahead_of_a_lone_nodes_contents_after_a_power_loss() {
    let dir = tempfile::tempdir().unwrap();
    let h = lone_root(dir.path(), 1);
    h.meta.arm_power_loss_for_tests().unwrap();
    h.meta.create(ROOT_INO, "shipped", 0o644, 0, 0).unwrap();
    let rows: Vec<u64> = MetaStore::take_journal(&h.meta, usize::MAX)
        .unwrap()
        .into_iter()
        .map(|(seq, _)| seq)
        .collect();
    h.meta.ack_journal_rows_at(&rows, 1).unwrap();
    h.meta.flush_keyspace_for_tests("local").unwrap();
    let Harness { meta, .. } = h;
    meta.drop_losing_unsynced_for_tests();

    let h = lone_root(dir.path(), 2);
    let applied = h.meta.applied_seq().unwrap();
    let there = h.meta.lookup(ROOT_INO, "shipped").unwrap().is_some();
    assert!(
        there || applied < 1,
        "applied position {applied}, and the change of segment 1 is gone"
    );
}
