//! A keyspace the store flushes on its own must not outlive, in a power loss,
//! the rest of the transactions it was part of. A child of `tests`.

use super::*;
use constellation_fs_core::Ino;

/// A process of node 1 over the store at `path`, holding `epoch` alone.
fn lone_root(path: &std::path::Path, epoch: Epoch) -> Harness {
    lone_root_as(1, path, epoch)
}

/// [`lone_root`] as node `node`.
fn lone_root_as(node: NodeId, path: &std::path::Path, epoch: Epoch) -> Harness {
    let mut h = Harness::new(node);
    h.meta = Meta::open(path).unwrap();
    h.meta.set_node_prefix(node).unwrap();
    h.meta.settle_deleg_grant_horizon(h.clk()).unwrap();
    h.core = Core::new(h.core.cfg.clone());
    h.core.start(h.clk(), &h.meta, &mut Vec::new());
    h.core.roster.make_singleton_for_test(node);
    h.core
        .roster
        .set_read_only_for_test((1..=8).filter(|n| *n != node).collect());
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

/// A `repair drop-held` whose segment is uploaded, and a power loss right after. The
/// node starts again and meets its own segment. The journal numbers in it are in the
/// log: the node must not give them to other changes. (A backup would take such a
/// change for the one it has under that number, and confirm it.) Fails before: the
/// drop's own number was given again.
#[test]
fn the_numbers_of_a_drop_in_the_log_are_not_given_again_after_a_power_loss() {
    let dir = tempfile::tempdir().unwrap();
    numbers_are_not_given_again(dir.path(), (1, 1), dropper(dir.path()));
}

/// The same for a node that took over from one that had decided a drop. It does not
/// upload that one, which never happened, and has the write under its own numbers.
#[test]
fn the_numbers_of_a_drop_after_a_takeover_are_not_given_again_either() {
    let dir = tempfile::tempdir().unwrap();
    numbers_are_not_given_again(dir.path(), (2, 2), successor(dir.path()));
}

/// `h`, node `node` with epoch `epoch` on `path`, uploads its drop and loses its power.
fn numbers_are_not_given_again(
    path: &std::path::Path,
    (node, epoch): (NodeId, Epoch),
    (mut h, out): (Harness, Vec<Action>),
) {
    // (A change behind the drop goes out in the same segment.)
    h.meta.create(ROOT_INO, "behind", 0o644, 0, 0).unwrap();
    let behind = h.meta.journal_tip().unwrap();
    let (seq, payload) = uploaded_segment(&mut h, out);
    let last = drop_in(&payload).rows.iter().max().copied().unwrap();
    assert_eq!(last, behind, "premise");
    let Harness { meta, .. } = h;
    meta.drop_losing_unsynced_for_tests();

    let mut h = lone_root_as(node, path, epoch);
    assert_eq!(h.core.ship.next_seq, seq, "premise");
    h.core
        .apply_incoming(h.clk(), seq, &payload, &h.meta, &mut Vec::new())
        .unwrap();
    h.meta.create(ROOT_INO, "later", 0o644, 0, 0).unwrap();
    let journal = h.meta.journal_txs_from(0, usize::MAX).unwrap();
    let later = journal.last().unwrap().first;
    assert!(later > last, "row {later} again, and the log has {last}");
}

/// The power goes when the drop is on the disk and its segment is not in the log. The
/// node uploads the same segment when it is back, and the drop only this once.
#[test]
fn a_drop_that_did_not_reach_the_log_before_a_power_loss_goes_out_once() {
    let dir = tempfile::tempdir().unwrap();
    let (mut h, out) = dropper(dir.path());
    let lost = uploaded_segment(&mut h, out);
    let Harness { meta, .. } = h;
    meta.drop_losing_unsynced_for_tests();

    let mut h = lone_root(dir.path(), 1);
    let (seq, payload) = uploaded_segment(&mut h, Vec::new());
    assert_eq!((seq, &payload), (lost.0, &lost.1));
    let rows = drop_in(&payload).rows;
    h.meta.ack_journal_rows_at(&rows, seq).unwrap();
    let left = MetaStore::take_journal(&h.meta, usize::MAX).unwrap();
    assert!(!left.iter().any(|(_, record)| is_drop(record)), "{left:?}");
}

/// The disk fails when the drop is to be synced: the node stops, and nothing of the
/// drop is uploaded.
#[test]
fn a_drop_that_cannot_be_synced_is_not_uploaded() {
    let dir = tempfile::tempdir().unwrap();
    let (mut h, out) = dropper(dir.path());
    h.meta.panic_on_store_fault_for_tests();
    h.meta.poison_for_tests();
    let upload = std::panic::AssertUnwindSafe(|| uploaded_segment(&mut h, out));
    let uploaded = std::panic::catch_unwind(upload);
    assert!(uploaded.is_err(), "uploaded: {uploaded:?}");
}

/// A segment with a drop needs the numbers of its rows, also in a process that has not
/// synced for any drop yet.
#[test]
fn a_drop_without_its_rows_is_not_uploaded() {
    let dir = tempfile::tempdir().unwrap();
    let (h, _) = dropper(dir.path());
    let journal = h.meta.journal_txs_from(0, usize::MAX).unwrap();
    let drop: Vec<_> = (journal.iter().flat_map(|tx| &tx.records))
        .filter(|rec| is_drop(rec))
        .cloned()
        .collect();
    assert!(
        !drop.is_empty() && h.core.ship.drop_synced.is_empty(),
        "setup"
    );
    assert!(h.core.segment_to_upload(1, 1, &[], &[], &drop).is_err());
}

/// The rows of a segment with a drop are not those that the store was synced for (a
/// fault in the code). It is not uploaded, the round fails with the reason, and the
/// drop is still to be uploaded. The next round comes after the usual wait, not at
/// once, syncs again, and uploads the drop once the rows are right.
#[test]
fn a_drop_in_rows_that_are_not_the_synced_ones_waits_for_a_later_round() {
    let dir = tempfile::tempdir().unwrap();
    let (mut h, mut out) = dropper(dir.path());
    h.core.ship.drops_not_noted = 3;
    for left in [2, 1, 0] {
        out = upload_or_failed_round(&mut h, out).expect_err("uploaded");
        assert_eq!(h.core.ship.drops_not_noted, left, "one try a round");
        let shown = h.core.ship.last_error.clone().unwrap_or_default();
        assert!(shown.contains("a drop in rows"), "{shown:?}");
        let journal = h.meta.journal_txs_from(0, usize::MAX).unwrap();
        assert!(journal.iter().any(|tx| tx.records.iter().any(is_drop)));
        let done = |a: &Action| matches!(a, Action::ControlDone { result: Ok(_), .. });
        assert!(!out.iter().any(done), "{out:?}");
        let wait = out.iter().find_map(|a| match a {
            Action::SetTimer { after_ms, kind, .. } if *kind == TimerKind::Poll => Some(*after_ms),
            _ => None,
        });
        assert_eq!(wait, Some(h.core.next_poll_ms(h.clk())), "{out:?}");
        assert!(wait > Some(0));
        out = poll_round(&mut h, &out);
    }
    let (_, payload) = upload_or_failed_round(&mut h, out).expect("uploaded");
    assert_eq!(h.core.ship.drop_synced, drop_in(&payload).rows);
}

/// A backup hears of a decided drop, and the root loses its power before it synced
/// anything else. The backup has retired the numbers that the drop names. The root's next
/// change, which the backup confirms, must be there when the backup takes over. Fails
/// before: it got such a number, and the backup kept an empty row for it.
#[test]
fn a_change_after_a_drop_that_a_backup_knows_survives_a_takeover() {
    let (dir, other) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (h, _) = dropper(dir.path());
    let broken = h.meta.lookup(ROOT_INO, "broken").unwrap().unwrap().ino;
    let sent = tail_of(&h);
    let backup = backup_with(other.path(), broken, &sent);
    for tx in &sent {
        let (first, last, records) = (tx.first, tx.last, &tx.records);
        (backup.meta)
            .install_streamed_committed(1, 1, first, last, records, true, tx.origin)
            .unwrap();
    }
    let Harness { meta, .. } = h;
    meta.drop_losing_unsynced_for_tests();

    let h = lone_root(dir.path(), 1);
    let answered = h
        .meta
        .create(ROOT_INO, "answered", 0o644, 0, 0)
        .unwrap()
        .ino;
    let sent = tail_of(&h).pop().unwrap();
    let confirmed = backup
        .meta
        .backup_append_above(1, std::slice::from_ref(&sent), false);
    assert!(confirmed.unwrap().is_some());
    takes_over(&backup, sent.last);
    let there = backup.meta.lookup(ROOT_INO, "answered").unwrap();
    assert_eq!(there.map(|d| d.ino), Some(answered), "{sent:?}");
}

/// A backup confirmed changes that the root's disk did not have yet. The power goes. The root,
/// back, gives the numbers again: the first one to the write whose content it then loses, and
/// which it had before under a higher number. `repair drop-held` drops that write, and the root
/// is gone for good. The backup must not bring the write back, and the change that had the
/// number must keep its name. Fails before: the write came back, and the other change was gone
/// without a word.
#[test]
fn a_drop_takes_out_its_change_and_no_other() {
    for before in 1..=3u64 {
        let (dir, other) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (h, broken) = root_with_a_file(dir.path());
        let write = await_retry::rid_of(1, 100);
        let answered: Vec<Rid> = (1..=before).map(|n| await_retry::rid_of(1, n)).collect();
        for rid in &answered {
            let create = h.create(&format!("answered{}", rid.seq));
            constellation_meta::execute_mutate(&h.meta, &create, Some(*rid)).unwrap();
        }
        lose_write(&h, broken, write);
        let sent = tail_of(&h);
        let backup = backup_with(other.path(), broken, &sent);
        let Harness { meta, .. } = h;
        meta.drop_losing_unsynced_for_tests();

        let h = lone_root(dir.path(), 1);
        lose_write(&h, broken, write);
        let again = tail_of(&h);
        assert_eq!((again.len(), again[0].first), (1, sent[0].first), "premise");
        let (mut h, out) = decided(h, broken);
        let (_, payload) = uploaded_segment(&mut h, out);
        let segment = drop_in(&payload);
        crate::replica::Replica::apply_segment(
            &backup.meta,
            2,
            1,
            segment.through,
            &segment.rows,
            &segment.origins,
            &segment.records,
        )
        .unwrap();
        takes_over(&backup, sent.last().unwrap().last);
        let rows = backup.meta.journal_txs_from(0, usize::MAX).unwrap();
        let shipped: Vec<Rid> = (rows.iter().flat_map(|t| &t.records))
            .filter_map(|r| match r {
                LogRecord::Completed { rid } => Some(*rid),
                _ => None,
            })
            .collect();
        assert!(!shipped.contains(&write), "{before}: the write is back");
        let aside = backup.meta.aside_rids_for_tests().unwrap();
        assert!(!aside.contains(&write), "{before}: {aside:?}");
        assert!(aside.contains(&answered[0]), "{before}: {aside:?}");
        for rid in &answered {
            let there = shipped.contains(rid) || aside.contains(rid);
            assert!(there, "{before}: {rid:?} is gone, {aside:?}");
        }
    }
}

/// A drop takes along a change that builds on the lost one, and that the backup confirmed. The
/// root is gone for good once the log has the drop, before it ran that change again. Whoever
/// takes over must name it. Fails before: no node had it any more, and none said so.
#[test]
fn a_change_that_a_drop_took_along_is_named_if_the_dropper_is_gone() {
    let (dir, other) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (h, broken) = root_with_a_file(dir.path());
    h.meta.set_parent_taint_conservative(true);
    let (write, along) = (await_retry::rid_of(1, 100), await_retry::rid_of(1, 101));
    lose_write(&h, broken, write);
    let chmod = await_retry::chmod(broken, 0o600);
    await_retry::exec_as(&h, constellation_meta::RowCommit::LONE, along, &chmod);
    let sent = tail_of(&h);
    let backup = backup_with(other.path(), broken, &sent);
    let (mut h, out) = decided(h, broken);
    let (_, payload) = uploaded_segment(&mut h, out);
    let segment = drop_in(&payload);
    crate::replica::Replica::apply_segment(
        &backup.meta,
        2,
        1,
        segment.through,
        &segment.rows,
        &segment.origins,
        &segment.records,
    )
    .unwrap();
    assert_eq!(backup.meta.kept_aside_count().unwrap(), 0, "too early");
    let through = sent.last().unwrap().last;
    let marker = [LogRecord::TailFollowsThrough {
        prev_epoch: 1,
        through,
    }];
    let at = constellation_meta::JournalPos { epoch: 2, jseq: 0 };
    backup.meta.ack_own_marker(3, at, &marker).unwrap();
    takes_over(&backup, through);
    let aside = backup.meta.aside_rids_for_tests().unwrap();
    assert_eq!(aside, [along].into_iter().collect());
}

/// The same, and the node that takes over never had a copy of these changes. It does not take
/// over without a word: it lists the requests of the lost write and of what was taken along.
#[test]
fn who_takes_over_without_a_copy_names_what_a_drop_took_out() {
    let (dir, other) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (h, broken) = root_with_a_file(dir.path());
    h.meta.set_parent_taint_conservative(true);
    let (write, along) = (await_retry::rid_of(1, 100), await_retry::rid_of(1, 101));
    lose_write(&h, broken, write);
    let chmod = await_retry::chmod(broken, 0o600);
    await_retry::exec_as(&h, constellation_meta::RowCommit::LONE, along, &chmod);
    let mut holes = tail_of(&h);
    holes.iter_mut().for_each(|row| row.records.clear());
    let through = holes.last().unwrap().last;
    let next = backup_with(other.path(), broken, &holes);
    let (mut h, out) = decided(h, broken);
    let (_, payload) = uploaded_segment(&mut h, out);
    let segment = drop_in(&payload);
    crate::replica::Replica::apply_segment(
        &next.meta,
        2,
        1,
        segment.through,
        &segment.rows,
        &segment.origins,
        &segment.records,
    )
    .unwrap();
    assert_eq!(next.meta.kept_aside_count().unwrap(), 0, "too early");
    let marker = [LogRecord::TailFollowsThrough {
        prev_epoch: 1,
        through,
    }];
    let at = constellation_meta::JournalPos { epoch: 2, jseq: 0 };
    next.meta.ack_own_marker(3, at, &marker).unwrap();
    takes_over(&next, through);
    let named = next.meta.kept_aside().unwrap();
    let named: Vec<&str> = named.iter().map(|kept| kept.changes[0].as_str()).collect();
    assert_eq!(named.len(), 2, "{named:?}");
    for rid in [write, along] {
        let request = format!("request {} of node {},", rid.seq, rid.node);
        assert!(
            named.iter().any(|name| name.starts_with(&request)),
            "{named:?}"
        );
    }
}

/// `h` runs `rid`, which writes [`GONE`] to `ino`, and the chunk is lost before its upload.
fn lose_write(h: &Harness, ino: Ino, rid: Rid) {
    let (lost, size) = (replicix_chunkfmt::ChunkHash::of(GONE), GONE.len() as u64);
    let manifest = constellation_fs_core::Manifest {
        layout: replicix_chunkfmt::ChunkLayout::new(4096),
        file_len: size,
        chunks: constellation_fs_core::ChunkInfo::Inline([(0, lost)].into_iter().collect()),
    }
    .encode();
    let op = MutateOp::SetManifest {
        ino,
        base_manifest: None,
        manifest,
        size,
        mtime_ns: None,
        ctime_ns: None,
    };
    h.meta.add_pending_upload(&lost, ino).unwrap();
    constellation_meta::execute_mutate(&h.meta, &op, Some(rid)).unwrap();
    h.meta
        .note_unrecoverable_chunks(&[(lost, ino)], true)
        .unwrap();
}

/// The follow-up of a decided drop is on the disk with it.
#[test]
fn the_follow_up_of_a_drop_survives_a_power_loss() {
    let dir = tempfile::tempdir().unwrap();
    let (h, broken) = root_with_a_file(dir.path());
    h.meta.set_parent_taint_conservative(false);
    await_retry::write_lost_content(&h, broken, GONE);
    let chmod = await_retry::chmod(broken, 0o600);
    await_retry::exec_as(
        &h,
        constellation_meta::RowCommit::LONE,
        await_retry::rid_of(1, 6),
        &chmod,
    );
    let (h, _) = decided(h, broken);
    let (_, redone) = h.meta.drop_plan_rids_for_tests(broken);
    assert!(!redone.is_empty(), "premise");
    let decided = h.meta.drop_held_follow_up_for_tests(broken, &redone);
    decided.unwrap();
    let Harness { meta, .. } = h;
    meta.drop_losing_unsynced_for_tests();

    let h = lone_root(dir.path(), 1);
    let drops = tail_of(&h).into_iter().flat_map(|tx| tx.records);
    assert_eq!(drops.filter(is_drop).count(), 2);
}

/// The disk fails when a drop is decided: the node stops, and nobody ever reads the drop.
#[test]
fn a_drop_that_cannot_be_synced_is_not_decided() {
    let dir = tempfile::tempdir().unwrap();
    let (h, broken) = root_with_a_file(dir.path());
    await_retry::write_lost_content(&h, broken, GONE);
    h.meta.panic_on_store_fault_for_tests();
    h.meta.poison_for_tests();
    let decide = std::panic::AssertUnwindSafe(|| await_retry::drop_held(&h, broken));
    assert!(std::panic::catch_unwind(decide).is_err());
    let left = MetaStore::take_journal(&h.meta, usize::MAX).unwrap();
    assert!(!left.iter().any(|(_, record)| is_drop(record)), "{left:?}");
}

/// The root (node 1) on `path`, armed for a power loss, with a file that is in the log.
fn root_with_a_file(path: &std::path::Path) -> (Harness, Ino) {
    let broken = {
        let h = lone_root(path, 1);
        let broken = h.meta.create(ROOT_INO, "broken", 0o644, 0, 0).unwrap().ino;
        let rows = MetaStore::take_journal(&h.meta, usize::MAX).unwrap();
        let rows: Vec<u64> = rows.into_iter().map(|(seq, _)| seq).collect();
        h.meta.ack_journal_rows_at(&rows, 1).unwrap();
        broken
    };
    let h = lone_root(path, 1);
    h.meta.arm_power_loss_for_tests().unwrap();
    (h, broken)
}

/// [`root_with_a_file`] has decided to drop a write whose content is gone. With what the
/// core asked for then.
fn dropper(path: &std::path::Path) -> (Harness, Vec<Action>) {
    let (h, broken) = root_with_a_file(path);
    await_retry::write_lost_content(&h, broken, GONE);
    decided(h, broken)
}

/// What a backup gets of `h`'s journal.
fn tail_of(h: &Harness) -> Vec<constellation_meta::BackupTx> {
    let mut tail = h.meta.journal_txs_from(0, usize::MAX).unwrap();
    tail.retain(|tx| !tx.records.is_empty());
    tail
}

const GONE: &[u8] = b"bytes that are gone";

/// `h` decides to drop the held write of `broken`.
fn decided(mut h: Harness, broken: Ino) -> (Harness, Vec<Action>) {
    let out = await_retry::drop_held_decide_via_core(&mut h, broken);
    assert_eq!(h.meta.drop_plans().unwrap().len(), 1, "premise: {out:?}");
    (h, out)
}

/// Node 2 on `path` has taken over from a [`dropper`] whose drop is not in the log, and
/// decides to drop the same write.
fn successor(path: &std::path::Path) -> (Harness, Vec<Action>) {
    let before = tempfile::tempdir().unwrap();
    let (gone, _) = dropper(before.path());
    let broken = gone.meta.lookup(ROOT_INO, "broken").unwrap().unwrap().ino;
    let tail = tail_of(&gone);
    let h = backup_with(path, broken, &tail);
    let report = takes_over(&h, tail.last().unwrap().last);
    assert_eq!((report.tail_applied, report.tail_drop_fenced), (1, 1));
    let lost = replicix_chunkfmt::ChunkHash::of(GONE);
    h.meta.add_pending_upload(&lost, broken).unwrap();
    h.meta
        .note_unrecoverable_chunks(&[(lost, broken)], true)
        .unwrap();
    drop(h);
    let h = lone_root_as(2, path, 2);
    h.meta.arm_power_loss_for_tests().unwrap();
    decided(h, broken)
}

/// Node 2 on `path` has the root's segment 1, which creates `broken`, and backs the rows
/// of `tail`, the first ones after it.
fn backup_with(
    path: &std::path::Path,
    broken: Ino,
    tail: &[constellation_meta::BackupTx],
) -> Harness {
    let h = lone_root_as(2, path, 2);
    let created = LogRecord::Create {
        parent: ROOT_INO,
        name: "broken".into(),
        ino: broken,
        mode: 0o644,
        uid: 0,
        gid: 0,
        time_ns: 1,
    };
    let shipped = tail[0].first - 1;
    crate::replica::Replica::apply_segment(&h.meta, 1, 1, shipped, &[], &[], &[created]).unwrap();
    let hole = constellation_meta::BackupTx {
        first: 1,
        last: shipped,
        records: Vec::new(),
        origin: (0, 0),
    };
    let rows = [&[hole], tail].concat();
    h.meta.backup_append(1, &rows).unwrap();
    h
}

/// The backup `h` takes over from node 1, whose rows it has up to `through`.
fn takes_over(h: &Harness, through: u64) -> constellation_meta::ReshipReport {
    let strand = constellation_meta::StrandArgs {
        epoch: 2,
        own_gens: &[],
        abandoned: None,
        carried: &Default::default(),
        proof: &Default::default(),
        marker: &[],
        own_lost_from: &Default::default(),
        reappend_version: 0,
    };
    let tail = constellation_meta::TailArgs {
        epoch: 1,
        through,
        config_version: 1,
        class: None,
    };
    h.meta.reship_at_takeover(Some(strand), Some(tail)).unwrap()
}

fn is_drop(record: &LogRecord) -> bool {
    matches!(record, LogRecord::DropHeld { .. })
}

/// The segment in `payload`, which has one drop.
fn drop_in(payload: &[u8]) -> crate::segment::Segment {
    let segment = crate::segment::decode(payload).unwrap();
    let drops = segment.records.iter().filter(|r| is_drop(r)).count();
    assert_eq!(drops, 1, "premise");
    segment
}

fn uploaded_segment(h: &mut Harness, out: Vec<Action>) -> (Seq, Vec<u8>) {
    upload_or_failed_round(h, out).unwrap_or_else(|out| panic!("a round failed: {out:?}"))
}

/// Goes on from `out`, with the rounds that it armed, until one uploads a segment or
/// fails (`Err`, with what the core asked for then).
fn upload_or_failed_round(
    h: &mut Harness,
    mut out: Vec<Action>,
) -> Result<(Seq, Vec<u8>), Vec<Action>> {
    for _ in 0..20 {
        let failed = |a: &Action| matches!(a, Action::RoundDone { failed: Some(_) });
        if out.iter().any(failed) {
            return Err(out);
        }
        let upload = out.iter().find_map(|a| match a {
            Action::UploadDirtyChunks { op, .. } => Some(*op),
            _ => None,
        });
        if let Some(op) = upload {
            let result = UploadResult::Done { held: 0 };
            out = h.step(Event::UploadsDone { op, result });
            continue;
        }
        let Some((op, req)) =
            (s3_ops(&out).into_iter()).find(|(_, r)| !matches!(r, S3Op::HeartbeatRead))
        else {
            out = poll_round(h, &out);
            continue;
        };
        let result = match req {
            S3Op::SegmentPut { seq, payload } => return Ok((*seq, payload.clone())),
            S3Op::SegmentRun { .. } => S3Result::SegmentRun(Ok(Vec::new())),
            S3Op::SegmentGap { .. } => S3Result::SegmentGap(Ok(None)),
            other => panic!("unexpected {other:?}"),
        };
        out = h.step(Event::S3 { op, result });
    }
    panic!("no segment is uploaded");
}
