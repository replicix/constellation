//! A rid is never given out twice, also not after a power loss: the
//! transactions that no client gave a rid complete one made of their mount and
//! journal seq (`LOCAL_REPLAY_FLAG`), and a rid that is done is not run again.
#![cfg(feature = "test-util")]

use constellation_fs_core::types::ROOT_INO;
use constellation_meta::{
    BackupTx, LogRecord, Meta, MetaStore, PendingClass, Rid, RowCommit, TouchSet,
};
use constellation_types::clock::Now;
use replicix_chunkfmt::ChunkHash;

const A: u64 = (3 << 40) | 1;
const B: u64 = (3 << 40) | 2;

fn create(name: &str, ino: u64) -> LogRecord {
    LogRecord::Create {
        parent: ROOT_INO,
        name: name.into(),
        ino,
        mode: 0o644,
        uid: 0,
        gid: 0,
        time_ns: 10,
    }
}

fn manifest_of(bytes: &[u8]) -> Vec<u8> {
    let chunks = [(0u64, ChunkHash::of(bytes))].into_iter().collect();
    constellation_fs_core::Manifest::from_sparse_chunks(
        4096,
        bytes.len() as u64,
        chunks,
        64,
        ChunkHash::of,
    )
    .0
    .encode()
}

fn apply(meta: &Meta, seq: u64, epoch: u64, log: &[LogRecord]) {
    meta.apply_segment_rows(seq, epoch, 0, &[], &[], log, &TouchSet::default())
        .unwrap();
}

/// What a backup is sent of `op`, run by the holder of `epoch`.
fn commit(meta: &Meta, epoch: u64, class: RowCommit, op: impl FnOnce(&Meta)) -> Vec<BackupTx> {
    meta.set_holder_epoch(epoch);
    let _class = PendingClass::set(class);
    let from = meta.journal_tip().unwrap() + 1;
    op(meta);
    meta.journal_txs_from(from, usize::MAX).unwrap()
}

/// The next holder's re-ship of `tail`, what the backup kept of `epoch`.
fn take_over(meta: &Meta, epoch: u64, tail: &[BackupTx]) -> constellation_meta::ReshipReport {
    meta.backup_append(epoch, tail).unwrap();
    meta.reship_at_takeover(
        Some(constellation_meta::StrandArgs {
            epoch: epoch + 1,
            own_gens: &[],
            abandoned: None,
            carried: &Default::default(),
            proof: &Default::default(),
            marker: &[],
            own_lost_from: &Default::default(),
            reappend_version: 0,
        }),
        Some(constellation_meta::TailArgs {
            epoch,
            through: tail.last().unwrap().last,
            config_version: 3,
            class: None,
        }),
    )
    .unwrap()
}

/// The start of a process: the registry gives each mount an incarnation of its own.
fn mount(path: &std::path::Path, incarnation: u32) -> Meta {
    let meta = Meta::open(path).unwrap();
    let nonce = format!("mount-{incarnation}");
    let lo = u64::from(incarnation) << 20;
    meta.note_mount_write(&nonce).unwrap();
    meta.adopt_mount(incarnation, lo, lo + (1 << 20), &nonce)
        .unwrap();
    meta
}

/// A holder's own change is acknowledged and on the backup; the holder loses
/// power, and its store forgets the change. The backup takes over and ships it.
/// The node returns, becomes the holder and makes another change, which is
/// acknowledged and on the backup too. When the backup takes over again, it must
/// ship that one as well. `first` and `second`: the changes, by the holder.
fn both_changes_reach_the_log(first: impl FnOnce(&Meta), second: impl FnOnce(&Meta)) -> Meta {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("m.db");
    let log = [create("a", A), create("b", B)];
    let backup = Meta::open_in_memory().unwrap();
    apply(&backup, 1, 1, &log);

    let holder = mount(&path, 1);
    holder.set_node_prefix(3).unwrap();
    apply(&holder, 1, 1, &log);
    holder.arm_power_loss_for_tests().unwrap();
    let kept = commit(&holder, 1, RowCommit::ROOT_GROUP, first);
    holder.drop_losing_unsynced_for_tests();

    let report = take_over(&backup, 1, &kept);
    assert_eq!((report.tail_applied, report.tail_done), (1, 0));
    let shipped: Vec<LogRecord> = backup
        .journal_txs_from(1, usize::MAX)
        .unwrap()
        .into_iter()
        .flat_map(|tx| tx.records)
        .collect();

    // What the log has: a third node takes over next time.
    let next = Meta::open_in_memory().unwrap();
    apply(&next, 1, 1, &log);
    apply(&next, 2, 2, &shipped);
    let holder = mount(&path, 2);
    assert_eq!(holder.journal_len().unwrap(), 0, "the power loss took it");
    apply(&holder, 2, 2, &shipped);
    let kept = commit(&holder, 3, RowCommit::ROOT_GROUP, second);
    let report = take_over(&next, 3, &kept);
    assert_eq!(
        (report.tail_applied, report.tail_done),
        (1, 0),
        "an acknowledged change was taken for one that the log has: {kept:?}"
    );
    next
}

fn write(ino: u64, bytes: &'static [u8]) -> impl FnOnce(&Meta) {
    move |meta| {
        let manifest = manifest_of(bytes);
        meta.set_manifest_dirty(ino, None, &manifest, bytes.len() as u64, None, None, &[])
            .unwrap();
    }
}

#[test]
fn a_write_after_a_power_loss_is_not_taken_for_the_one_before_it() {
    let next = both_changes_reach_the_log(write(A, b"first"), write(B, b"second"));
    assert_eq!(next.manifest(A).unwrap(), Some(manifest_of(b"first")));
    assert_eq!(next.manifest(B).unwrap(), Some(manifest_of(b"second")));
}

/// The change a mount makes under `epoch`: its journal seq and the id it completes.
fn id(meta: &Meta, epoch: u64, ino: u64) -> (u64, Rid) {
    let kept = commit(meta, epoch, RowCommit::LONE, write(ino, b"own"));
    let done = kept[0].records.iter().find_map(|r| match r {
        LogRecord::Completed { rid } => Some(*rid),
        _ => None,
    });
    (kept[0].first, done.expect("an id"))
}

/// A store as the log has it, in its first mount, about to lose power.
fn first_mount(path: &std::path::Path) -> Meta {
    let meta = mount(path, 1);
    meta.set_node_prefix(3).unwrap();
    apply(&meta, 1, 1, &[create("a", A), create("b", B)]);
    meta.arm_power_loss_for_tests().unwrap();
    meta
}

/// A power loss takes the journal's counter back, and the ids stay apart, also
/// without a lease. A restart changes no row's id: a strand after it finds the
/// outcome under the id that the row completed.
#[test]
fn no_mount_repeats_the_id_of_another() {
    for epoch in [1, 0] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.db");
        let meta = first_mount(&path);
        let lost = id(&meta, epoch, A);
        meta.drop_losing_unsynced_for_tests();
        let meta = mount(&path, 2);
        let next = id(&meta, epoch, B);
        assert_eq!(lost.0, next.0, "premise: the same seq");
        assert_ne!(lost.1, next.1, "epoch {epoch}");
        meta.close().unwrap();
        drop(meta);
        let meta = mount(&path, 3);
        meta.strand_below_epoch(epoch + 1).unwrap();
        let queued = queued(&meta);
        // (Without a lease no epoch ends the row.)
        assert_eq!(queued, if epoch == 0 { vec![] } else { vec![next.1] });
    }
}

/// ... and those of a delegate's rows, which end with their generation: two
/// generations of one epoch, before and after the power loss.
#[test]
fn no_mount_repeats_the_id_of_a_delegates_row() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("m.db");
    let own = |meta: &Meta, gen: u64| {
        let op = constellation_meta::MutateOp::Create {
            parent: ROOT_INO,
            name: "c".into(),
            ino: B + 1,
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        let from = meta.journal_tip().unwrap();
        let (deps, tag, now) = (Default::default(), Default::default(), Now::same(0));
        meta.delegate_execute(&op, None, gen, deps, &tag, now)
            .unwrap();
        meta.strand_for_takeover(2, &[gen], None).unwrap();
        (from, queued(meta))
    };
    let gen = 1 << 32;
    let meta = first_mount(&path);
    let lost = own(&meta, gen | 1);
    meta.drop_losing_unsynced_for_tests();
    let next = own(&mount(&path, 2), gen | 2);
    assert_eq!(lost.0, next.0, "premise: the same seq");
    assert_eq!((lost.1.len(), next.1.len()), (1, 1));
    assert_ne!(lost.1, next.1);
}

/// A successor that re-ships a row and has to take it back queues it under the id
/// the row came with, not under one of its own node and mount.
#[test]
fn a_successor_queues_a_row_under_the_id_it_came_with() {
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let [holder, successor] = [(3, 1), (4, 9)].map(|(node, incarnation)| {
        let path = dirs[node as usize - 3].path().join("m.db");
        let meta = mount(&path, incarnation);
        meta.set_node_prefix(node).unwrap();
        apply(&meta, 1, 1, &[create("a", A), create("b", B)]);
        meta
    });
    let kept = commit(&holder, 1, RowCommit::ROOT_GROUP, write(A, b"own"));
    successor.set_holder_epoch(2);
    let _class = PendingClass::set(RowCommit::LONE);
    assert_eq!(take_over(&successor, 1, &kept).tail_applied, 1);
    successor.strand_below_epoch(3).unwrap();
    let id = Rid {
        node: 3,
        incarnation: constellation_meta::LOCAL_REPLAY_FLAG | 1,
        seq: kept[0].first,
    };
    assert_eq!(queued(&successor), [id]);
}

fn queued(meta: &Meta) -> Vec<Rid> {
    let queued = meta.pending_replays().unwrap();
    queued.iter().map(|q| q.rid).collect()
}
