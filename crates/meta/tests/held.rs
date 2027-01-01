//! Plan 30 §M4 item 2: poison-record isolation (`store::held`).
//!
//! One pending chunk gone from the local cache holds back only the
//! transactions that need it — its manifest, and whatever touches a key a
//! held transaction touched — while everything else ships, out of journal
//! order. These tests pin down that the held work stays exactly M3b
//! speculation: the publish view is still the log prefix, a segment
//! inserted before local work lands after the out-of-order shipped rows, a
//! deposition rolls the held rows back, and `drop_held` turns them into a
//! conflict copy plus replays.

use constellation_fs_core::types::ROOT_INO;
use constellation_fs_core::{ChunkInfo, Ino, Manifest};
use constellation_meta::{
    DropEnd, LogRecord, Meta, MetaStore, MutateOp, PublishBasis, ShadowInstall, TouchSet,
};
use constellation_types::Code;
use replicix_chunkfmt::{ChunkHash, ChunkLayout};
use std::collections::BTreeMap;

fn manifest_naming(hash: ChunkHash, len: u64) -> Vec<u8> {
    Manifest {
        layout: ChunkLayout::new(4096),
        file_len: len,
        chunks: ChunkInfo::Inline(BTreeMap::from([(0u64, hash)])),
    }
    .encode()
}

fn batch(meta: &Meta) -> Vec<(u64, LogRecord)> {
    meta.take_journal_grouped(10_000)
        .unwrap()
        .into_iter()
        .flat_map(|(_, b)| b)
        .collect()
}

fn ship(meta: &Meta, rows: &[(u64, LogRecord)], segment: u64) {
    let seqs: Vec<u64> = rows.iter().map(|(s, _)| *s).collect();
    meta.ack_journal_rows_at(&seqs, segment).unwrap();
}

fn basis(meta: &Meta) -> PublishBasis {
    meta.read_consistent(|snap| meta.publish_basis_at(snap))
        .unwrap()
}

/// `ns` as the publisher would see it through `basis`, without the root
/// inode (its genesis timestamps differ between two replicas).
fn published_view(meta: &Meta, basis: &PublishBasis) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let mut map: BTreeMap<Vec<u8>, Vec<u8>> = meta.ns_dump().unwrap().into_iter().collect();
    if let PublishBasis::Substituted(view) = basis {
        for (k, v) in view.iter() {
            match v {
                Some(v) => {
                    map.insert(k.to_vec(), v.to_vec());
                }
                None => {
                    map.remove(k);
                }
            }
        }
    }
    map.remove(&constellation_mtree::keys::inode(ROOT_INO));
    map
}

/// A replica that replayed exactly `records`: the log prefix.
fn replayed(records: &[LogRecord]) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let r = Meta::open_in_memory().unwrap();
    r.apply_records(records).unwrap();
    let mut map: BTreeMap<Vec<u8>, Vec<u8>> = r.ns_dump().unwrap().into_iter().collect();
    map.remove(&constellation_mtree::keys::inode(ROOT_INO));
    map
}

fn records(rows: &[(u64, LogRecord)]) -> Vec<LogRecord> {
    rows.iter().map(|(_, r)| r.clone()).collect()
}

fn mode_of(meta: &Meta, ino: Ino) -> u32 {
    meta.getattr(ino).unwrap().unwrap().mode & 0o7777
}

struct Setup {
    meta: Meta,
    lost: ChunkHash,
    broken: Ino,
    other: Ino,
}

/// A holder with: `broken` created (ships), its manifest naming a lost
/// chunk (the seed), a chmod of it (a dependent), and `other` created
/// after both (independent).
fn setup(epoch: u64) -> Setup {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(epoch);
    let lost = ChunkHash::of(b"bytes that are gone");
    let broken = meta.create(ROOT_INO, "broken", 0o644, 0, 0).unwrap().ino;
    meta.set_manifest_dirty(
        broken,
        None,
        &manifest_naming(lost, 19),
        19,
        None,
        None,
        &[lost],
    )
    .unwrap();
    meta.setattr(broken, Some(0o600), None, None, None, None, None)
        .unwrap();
    let other = meta.create(ROOT_INO, "other", 0o644, 0, 0).unwrap().ino;
    meta.note_unrecoverable_chunks(&[(lost, broken)], true)
        .unwrap();
    Setup {
        meta,
        lost,
        broken,
        other,
    }
}

#[test]
fn only_the_poisoned_manifest_and_its_dependents_are_held() {
    let s = setup(1);
    let rows = batch(&s.meta);
    let recs = records(&rows);
    assert!(
        recs.iter().all(|r| !matches!(
            r,
            LogRecord::WriteManifest { .. } | LogRecord::Setattr { .. }
        )),
        "the seed and its dependent must not ship: {recs:?}"
    );
    let names: Vec<&str> = recs
        .iter()
        .filter_map(|r| match r {
            LogRecord::Create { name, .. } => Some(name.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(names, vec!["broken", "other"], "everything else ships");
    let held = s.meta.held_summary();
    assert_eq!(held.transactions, 2, "{held:?}");
    assert_eq!(held.inodes[&s.broken].missing, vec![s.lost]);
    assert_eq!(held.inodes[&s.broken].seeds, 1);
    assert!(!held.opaque);

    // Before and after the ship, the publish view is the log prefix.
    let b = basis(&s.meta);
    assert!(matches!(b, PublishBasis::Substituted(_)), "{b:?}");
    ship(&s.meta, &rows, 1);
    let b = basis(&s.meta);
    assert!(matches!(b, PublishBasis::Substituted(_)), "{b:?}");
    assert_eq!(published_view(&s.meta, &b), replayed(&recs));

    // Still journaled, still captured, still held next round.
    assert_eq!(s.meta.speculation_counts().unwrap().local, 2);
    assert!(batch(&s.meta).is_empty());
    let left = s.meta.take_journal(usize::MAX).unwrap();
    assert!(left
        .iter()
        .any(|(_, r)| matches!(r, LogRecord::WriteManifest { ino, .. } if *ino == s.broken)));
    // The replica itself still shows the held work.
    assert_eq!(mode_of(&s.meta, s.broken), 0o600);
}

/// Our own segment found again by a tail (after a restart) matches the
/// journal as a subsequence of whole transactions, skipping held ones.
#[test]
fn an_own_segment_matches_the_journal_around_held_transactions() {
    let s = setup(1);
    let rows = batch(&s.meta);
    let recs = records(&rows);
    let refs: Vec<&LogRecord> = recs.iter().collect();
    let seqs = s.meta.match_own_segment(&refs).unwrap().expect("a match");
    assert_eq!(seqs, rows.iter().map(|(q, _)| *q).collect::<Vec<_>>());
    // Records the journal does not hold do not match.
    let stranger = LogRecord::Create {
        parent: ROOT_INO,
        name: "stranger".into(),
        ino: 99,
        mode: 0o644,
        uid: 0,
        gid: 0,
        time_ns: 1,
    };
    assert!(s.meta.match_own_segment(&[&stranger]).unwrap().is_none());
    assert_eq!(s.meta.match_own_segment(&[]).unwrap(), Some(vec![]));
}

/// A late segment tailed while held rows are outstanding goes before the
/// local work but *after* the rows that already shipped out of order: a
/// record in it that depends on one of those (a chmod of `other`) must see
/// it.
#[test]
fn a_segment_inserted_before_held_work_lands_after_the_rows_that_shipped() {
    let s = setup(2);
    let rows = batch(&s.meta);
    let recs = records(&rows);
    ship(&s.meta, &rows, 1);
    let late = vec![LogRecord::Setattr {
        ino: s.other,
        mode: Some(0o640),
        uid: None,
        gid: None,
        size: None,
        atime_ns: None,
        mtime_ns: None,
        time_ns: i64::MAX / 2,
    }];
    // Epoch 1 < 2: a late write of the previous holder, not a deposition.
    let applied = s
        .meta
        .apply_segment(2, 1, &late, &TouchSet::default())
        .unwrap();
    assert!(applied.inserted_before_local);
    assert!(!applied.stranded.any());
    assert_eq!(mode_of(&s.meta, s.other), 0o640);
    assert_eq!(mode_of(&s.meta, s.broken), 0o600, "held work redone on top");
    let mut log = recs.clone();
    log.extend(late.clone());
    let b = basis(&s.meta);
    assert_eq!(published_view(&s.meta, &b), replayed(&log));
}

/// A deposition strands the held rows like any unshipped work; the rows
/// that shipped out of order stay.
#[test]
fn a_deposition_rolls_back_held_rows_and_keeps_the_shipped_ones() {
    let s = setup(1);
    let rows = batch(&s.meta);
    let recs = records(&rows);
    ship(&s.meta, &rows, 1);
    let stranded = s.meta.strand_below_epoch(2).unwrap();
    assert_eq!(stranded.locals, 2);
    assert_eq!(s.meta.journal_len().unwrap(), 0);
    let mut now: BTreeMap<Vec<u8>, Vec<u8>> = s.meta.ns_dump().unwrap().into_iter().collect();
    now.remove(&constellation_mtree::keys::inode(ROOT_INO));
    assert_eq!(now, replayed(&recs));
    assert_eq!(s.meta.pending_replays().unwrap().len(), 2);
}

/// `repair drop-held`: the seed becomes a refused replay (its conflict
/// copy carries the manifest with the lost chunk as a hole), the
/// dependent is rolled back and queued for replay, the unrecoverable
/// pending row goes, and nothing is held any more.
#[test]
fn drop_held_turns_the_seed_into_a_conflict_copy_and_keeps_the_rest() {
    let s = setup(1);
    let rows = batch(&s.meta);
    ship(&s.meta, &rows, 1);
    let dropped = s.meta.drop_held(s.broken, 1234).unwrap();
    assert_eq!(
        (
            dropped.dropped,
            dropped.requeued,
            dropped.redone,
            dropped.pending_removed
        ),
        (1, 0, 1, 1),
        "the chmod needs no byte of the lost chunk: kept, not requeued"
    );
    assert!(dropped.follow_ups == 0);
    assert_eq!(
        s.meta.journal_len().unwrap(),
        5,
        "the chmod and its outcome stay; the drop's DropHeld record, its spans and the dropped op's refusal join them"
    );
    assert!(s.meta.pending_uploads().unwrap().is_empty());
    assert!(s.meta.unrecoverable_chunks().unwrap().is_empty());
    assert_eq!(s.meta.held_summary().transactions, 0);
    assert_eq!(
        mode_of(&s.meta, s.broken),
        0o600,
        "the chmod was redone in place"
    );
    assert!(s.meta.manifest(s.broken).unwrap().is_none());

    let queued = s.meta.pending_replays().unwrap();
    assert_eq!(queued.len(), 1, "{queued:?}");
    let seed = &queued[0];
    let refusal = seed.refused.as_ref().expect("the seed is refused");
    assert!(refusal.reason.contains("drop-held"), "{refusal:?}");
    assert!(seed.dropped, "the drop's own refusal: {seed:?}");
    assert_eq!(refusal.ts_unix, 1234);
    let MutateOp::SetManifest { ino, manifest, .. } = &seed.op else {
        panic!("{:?}", seed.op);
    };
    assert_eq!(*ino, s.broken);
    let kept = Manifest::decode(manifest).unwrap();
    assert_eq!(kept.file_len, 19);
    assert_eq!(kept.chunks, ChunkInfo::Inline(BTreeMap::new()));
    // The seed's acknowledged write is the one loss, and it is listed.
    assert_eq!(
        dropped
            .acked_lost
            .iter()
            .map(|(r, _)| *r)
            .collect::<Vec<_>>(),
        vec![seed.rid],
        "{dropped:?}"
    );
    assert_eq!(s.meta.held_summary().acked_lost_total, 1);
    // Nothing is held any more: the next plan ships everything — the
    // chmod, and the dropped op's outcome (fix "capture under an epoch
    // hold": a requester's shadow of it rolls back on it).
    let recs = records(&batch(&s.meta));
    assert!(
        matches!(
            recs.as_slice(),
            [
                LogRecord::Setattr { mode: Some(0o600), .. },
                LogRecord::Completed { .. },
                LogRecord::DropHeld { rolled_back: idents, .. },
                LogRecord::DropHeldSpans { .. },
                LogRecord::Refused { rid, code: Code::Io }
            ] if *rid == seed.rid && idents.len() == 1
        ),
        "the chmod, then the record of what was rolled back ahead of the refusal: {recs:?}"
    );
    assert!(
        s.meta.drop_held(s.broken, 1).is_err(),
        "nothing left to drop"
    );
}

/// The operator was shown that node 7's write is lost. Before the drop is
/// decided, running node 9 writes the file too, and its chunk is on its way. The
/// drop is refused: nobody was shown that write, nor asked about node 9.
/// Fails before: both writes were dropped.
#[test]
fn a_drop_is_refused_if_another_write_came_after_the_look() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    let file = meta.create(ROOT_INO, "file", 0o644, 0, 0).unwrap().ino;
    let write = |node: u64, content: &[u8]| {
        let chunk = ChunkHash::of(content);
        meta.enroll_remote_chunks(file, &[chunk], node).unwrap();
        let base = meta.manifest(file).unwrap();
        let manifest = manifest_naming(chunk, 19);
        meta.set_manifest_with_base(file, base.as_deref(), &manifest, 19, None, None)
            .unwrap();
        manifest
    };
    let drop_as_seen = |seen: &constellation_meta::DropPreview| {
        let sessions = Default::default();
        let (none, no_ops) = (|_| false, |_: &ChunkHash| Vec::new());
        meta.drop_held_knowing(file, 1, true, Some(seen), &none, &no_ops, &sessions, true)
    };
    write(7, b"only on the node that died");
    let seen = meta.drop_held_preview(file, true).unwrap();
    let newer = write(9, b"on its way from a running node");
    let rows = meta.journal_len().unwrap();

    let refused = drop_as_seen(&seen).unwrap_err().to_string();

    assert!(refused.contains("has changed"), "{refused}");
    assert_eq!(meta.journal_len().unwrap(), rows);
    assert_eq!(meta.manifest(file).unwrap(), Some(newer));
    assert!(meta.unrecoverable_chunks().unwrap().is_empty());
    assert!(meta.drop_plans().unwrap().is_empty());

    let seen = meta.drop_held_preview(file, true).unwrap();
    assert!(
        seen.writers.contains(&7) && seen.writers.contains(&9),
        "{seen:?}"
    );
    drop_as_seen(&seen).unwrap();
}

/// The dropper was deposed before its copy was made, and the log then carries the
/// drop's refusal in a segment that also strands another change of the dropper. The
/// refused entry stays as it is, with what it knows of the lost chunks, so
/// that the copy says what it lacks.
/// Fails before: the entry left the queue, and the copy was never made.
#[test]
fn a_droppers_entry_outlives_the_refusal_in_the_log() {
    for settled in [false, true] {
        let s = setup(1);
        let rows = batch(&s.meta);
        ship(&s.meta, &rows, 1);
        s.meta.drop_held(s.broken, 1234).unwrap();
        s.meta.set_holder_epoch(0);
        s.meta.strand_below_epoch(2).unwrap();
        let entry = |meta: &Meta| {
            let queue = meta.pending_replays().unwrap();
            queue.into_iter().find(|e| e.refused.is_some())
        };
        let before = entry(&s.meta).expect("the dropped write");
        let given_up = s.meta.replay_given_up(before.queue_seq).unwrap();
        assert_eq!(given_up.as_ref().unwrap().lost, vec![s.lost]);
        if settled {
            let MutateOp::SetManifest { manifest, .. } = &before.op else {
                panic!("{before:?}");
            };
            s.meta
                .settle_given_up(before.queue_seq, manifest.clone(), vec![(0, 19)])
                .unwrap();
            // (The missing chunks stay named as long as the copy exists.)
            s.meta.note_copy_made(before.queue_seq, s.broken).unwrap();
            let copies = s.meta.copies_with_zeros().unwrap();
            assert_eq!(Some(&copies[0].written), given_up.as_ref());
        }
        let other = constellation_meta::Rid {
            node: 1,
            incarnation: 9,
            seq: 77,
        };
        let op = MutateOp::Mkdir {
            parent: ROOT_INO,
            name: "later".into(),
            ino: 4242,
            mode: 0o755,
            uid: 0,
            gid: 0,
        };
        let made = LogRecord::Mkdir {
            parent: ROOT_INO,
            name: "later".into(),
            ino: 4242,
            mode: 0o755,
            uid: 0,
            gid: 0,
            time_ns: 5,
        };
        let records = [made, LogRecord::Completed { rid: other }];
        assert!(s
            .meta
            .install_shadow(other, 2, &op, &records)
            .unwrap()
            .installed());

        let refused = LogRecord::Refused {
            rid: before.rid,
            code: constellation_meta::DROPPED_CODE,
        };
        let applied = s
            .meta
            .apply_segment(2, 3, &[refused], &TouchSet::default())
            .unwrap();

        assert_eq!(applied.stranded.shadows, 1, "the other change");
        assert_eq!(entry(&s.meta), Some(before.clone()));
        let incomplete = s.meta.replay_is_incomplete(before.queue_seq).unwrap();
        assert_eq!(incomplete, settled);
        if !settled {
            let after = s.meta.replay_given_up(before.queue_seq).unwrap();
            assert_eq!(after, given_up);
        }
    }
}

/// `repair drop-held --remote` (fix "capture under an epoch hold"): a
/// manifest another node forwarded naming a chunk still pending there
/// (`enroll_remote_chunks`) is *deferred*, not held — the plan ships
/// around it, and plain `drop-held` has nothing to drop. When that node
/// is gone for good, `--remote` declares the chunk unrecoverable and
/// drops it the held way: the seed becomes a refused replay (a conflict
/// copy with the chunk as a hole), its dependent is rolled back and
/// queued, the remote-marked pending row goes, and the plan is clean.
#[test]
fn drop_held_remote_drops_a_transaction_deferred_on_a_departed_nodes_chunk() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    let away = ChunkHash::of(b"only on the node that died");
    let file = meta.create(ROOT_INO, "file", 0o644, 0, 0).unwrap().ino;
    // The forward arrives: its chunk is enrolled before the op executes.
    meta.enroll_remote_chunks(file, &[away], 7).unwrap();
    meta.set_manifest_with_base(file, None, &manifest_naming(away, 19), 19, None, None)
        .unwrap();
    meta.setattr(file, Some(0o600), None, None, None, None, None)
        .unwrap();
    let other = meta.create(ROOT_INO, "other", 0o644, 0, 0).unwrap().ino;

    // Deferred, not held: the create of `file` and everything unrelated
    // ships; the manifest and its chmod wait.
    let rows = batch(&meta);
    let recs = records(&rows);
    assert!(
        recs.iter().all(|r| !matches!(
            r,
            LogRecord::WriteManifest { .. } | LogRecord::Setattr { .. }
        )),
        "{recs:?}"
    );
    assert!(recs
        .iter()
        .any(|r| matches!(r, LogRecord::Create { ino, .. } if *ino == other)));
    let summary = meta.held_summary();
    assert_eq!(
        (summary.transactions, summary.deferred),
        (0, 2),
        "{summary:?}"
    );
    assert_eq!(meta.remote_chunks().unwrap().len(), 1);
    ship(&meta, &rows, 1);
    let err = meta.drop_held(file, 1).unwrap_err().to_string();
    assert!(err.contains("--remote"), "{err}");

    let dropped = meta.drop_held_remote(file, 4321).unwrap();
    assert_eq!(
        (
            dropped.dropped,
            dropped.requeued,
            dropped.redone,
            dropped.pending_removed
        ),
        (1, 0, 1, 1)
    );
    assert_eq!(
        meta.journal_len().unwrap(),
        5,
        "the chmod and its outcome stay; the DropHeld record, its spans and the refusal wait to ship"
    );
    assert!(meta.pending_uploads().unwrap().is_empty());
    assert!(meta.remote_chunks().unwrap().is_empty());
    assert!(meta.unrecoverable_chunks().unwrap().is_empty());
    assert_eq!(mode_of(&meta, file), 0o600, "the chmod was redone in place");
    assert!(meta.manifest(file).unwrap().is_none());
    let queued = meta.pending_replays().unwrap();
    assert_eq!(queued.len(), 1, "{queued:?}");
    let refusal = queued[0].refused.as_ref().expect("the seed is refused");
    assert!(refusal.reason.contains("drop-held"), "{refusal:?}");
    assert_eq!(refusal.ts_unix, 4321);
    let MutateOp::SetManifest { ino, manifest, .. } = &queued[0].op else {
        panic!("{:?}", queued[0].op);
    };
    assert_eq!(*ino, file);
    let kept = Manifest::decode(manifest).unwrap();
    assert_eq!(kept.file_len, 19);
    assert_eq!(kept.chunks, ChunkInfo::Inline(BTreeMap::new()), "a hole");
    // The dropped op's outcome is in the journal, to ship: a requester's
    // shadow of it is rolled back by it, and a retry by rid is refused.
    let recs = records(&batch(&meta));
    assert!(
        matches!(
            recs.as_slice(),
            [
                LogRecord::Setattr { mode: Some(0o600), .. },
                LogRecord::Completed { .. },
                LogRecord::DropHeld { rolled_back: idents, .. },
                LogRecord::DropHeldSpans { .. },
                LogRecord::Refused { rid, code: Code::Io }
            ] if *rid == queued[0].rid && idents.len() == 1
        ),
        "the record of what was rolled back ahead of the refusal: {recs:?}"
    );
    assert!(meta.drop_held_remote(file, 1).is_err(), "nothing left");
}

/// Fix "capture under an epoch hold": a refusal writes nothing, but its
/// op *observed* the keys it was refused on (`JournalTx::observed`). One
/// refused because of the deferred transaction's state — a link of the
/// deferred file's inode — is deferred with it; one on an unrelated name
/// ships. Shipped ahead, the log carried a refusal its own prefix could
/// not explain (flex-crash seed 481: `rename f2 f3` refused `ENOENT` at
/// a position where `f2` existed).
#[test]
fn a_refusal_that_observed_a_deferred_transactions_keys_is_deferred_with_it() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    let away = ChunkHash::of(b"pending on another node");
    let file = meta.create(ROOT_INO, "file", 0o644, 0, 0).unwrap().ino;
    meta.enroll_remote_chunks(file, &[away], 7).unwrap();
    meta.set_manifest_with_base(file, None, &manifest_naming(away, 19), 19, None, None)
        .unwrap();
    let rid = |seq: u64| constellation_meta::Rid {
        node: 3,
        incarnation: 1,
        seq,
    };
    // Refused because `file` (whose manifest is deferred) already exists
    // under that name: it looked at the file's inode.
    meta.journal_refusal(
        rid(1),
        Code::Exists,
        Some(&MutateOp::Link {
            ino: file,
            parent: ROOT_INO,
            name: "file".into(),
        }),
    )
    .unwrap();
    // Refused on a name nothing deferred touched.
    meta.journal_refusal(
        rid(2),
        Code::NotFound,
        Some(&MutateOp::Unlink {
            parent: ROOT_INO,
            name: "missing".into(),
        }),
    )
    .unwrap();
    let recs = records(&batch(&meta));
    let refused: Vec<u64> = recs
        .iter()
        .filter_map(|r| match r {
            LogRecord::Refused { rid, .. } => Some(rid.seq),
            _ => None,
        })
        .collect();
    assert_eq!(
        refused,
        vec![2],
        "only the unrelated refusal ships: {recs:?}"
    );
    assert!(
        !recs
            .iter()
            .any(|r| matches!(r, LogRecord::WriteManifest { .. })),
        "the manifest is deferred"
    );
    let summary = meta.held_summary();
    assert_eq!(
        summary.deferred, 2,
        "the manifest and the refusal on it: {summary:?}"
    );
}

/// A chunk that turns up after all (its pending row acked) stops
/// poisoning: the next plan ships everything.
#[test]
fn an_acked_pending_row_stops_poisoning() {
    let s = setup(1);
    s.meta.ack_upload(&s.lost, s.broken).unwrap();
    assert!(s.meta.unrecoverable_chunks().unwrap().is_empty());
    let recs = records(&batch(&s.meta));
    assert!(recs
        .iter()
        .any(|r| matches!(r, LogRecord::WriteManifest { .. })));
    assert_eq!(s.meta.held_summary().transactions, 0);
}

/// Without capture (journaled while not holding) a transaction has
/// no known key set: once one is held, everything after it is held too —
/// the pre-M4 behaviour from that point on.
#[test]
fn uncaptured_transactions_after_a_held_one_are_held() {
    let s = setup(0);
    let recs = records(&batch(&s.meta));
    let names: Vec<&str> = recs
        .iter()
        .filter_map(|r| match r {
            LogRecord::Create { name, .. } => Some(name.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(names, vec!["broken"], "only what precedes the seed ships");
    let held = s.meta.held_summary();
    assert!(held.opaque, "{held:?}");
    assert_eq!(held.transactions, 3);
    assert!(
        s.meta.drop_held(s.broken, 1).is_err(),
        "uncaptured transactions cannot be rolled back"
    );
}

// ---- plan 30 §M7: deferral behind chunks still uploading ----

/// A write-back burst's manifest names a chunk that is still uploading:
/// it is *deferred* — not held (nothing is lost, no repair is needed) —
/// while the unrelated marker created after it ships at once; once the
/// chunk is acked the manifest ships too. The segment's `through` never
/// claims the deferred row.
#[test]
fn a_manifest_whose_chunk_is_uploading_is_deferred_and_others_ship() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    let pending = ChunkHash::of(b"a burst's chunk, still uploading");
    let big = meta.create(ROOT_INO, "big", 0o644, 0, 0).unwrap().ino;
    meta.set_manifest_dirty(
        big,
        None,
        &manifest_naming(pending, 33),
        33,
        None,
        None,
        &[pending],
    )
    .unwrap();
    let marker = meta.create(ROOT_INO, "marker", 0o644, 0, 0).unwrap().ino;
    let rows = batch(&meta);
    let recs = records(&rows);
    assert!(
        !recs
            .iter()
            .any(|r| matches!(r, LogRecord::WriteManifest { ino, .. } if *ino == big)),
        "the manifest waits for its chunk: {recs:?}"
    );
    assert!(
        recs.iter()
            .any(|r| matches!(r, LogRecord::Create { ino, .. } if *ino == marker)),
        "the marker ships ahead of it: {recs:?}"
    );
    let held = meta.held_summary();
    assert_eq!(held.transactions, 0, "deferred work is not held: {held:?}");
    assert_eq!(held.deferred, 1, "{held:?}");
    let seqs: Vec<u64> = rows.iter().map(|(s, _)| *s).collect();
    let through = meta.journal_through_after(&seqs).unwrap();
    assert!(
        through < *seqs.iter().max().unwrap(),
        "`through` {through} claims the deferred row shipped ({seqs:?})"
    );
    ship(&meta, &rows, 1);
    assert!(batch(&meta).is_empty(), "nothing else is shippable yet");

    meta.ack_upload(&pending, big).unwrap();
    let rest = batch(&meta);
    assert!(
        records(&rest)
            .iter()
            .any(|r| matches!(r, LogRecord::WriteManifest { ino, .. } if *ino == big)),
        "the manifest ships once its chunk is up: {rest:?}"
    );
    // Chunk close-stall-followup: the segment carrying the deferred
    // manifest claims everything through the marker, which shipped ahead
    // of it — not just its own rows (a node that observed the holder's
    // position past the marker waited for the next segment).
    let rest_seqs: Vec<u64> = rest.iter().map(|(s, _)| *s).collect();
    let last = *seqs.iter().chain(&rest_seqs).max().unwrap();
    assert!(
        rest_seqs.iter().max().unwrap() < &last,
        "the marker came after"
    );
    assert_eq!(meta.journal_through_after(&rest_seqs).unwrap(), last);
    ship(&meta, &rest, 2);
    assert_eq!(meta.journal_len().unwrap(), 0);
    assert_eq!(meta.journal_acked_seq().unwrap(), last);
}

/// A later change to the deferred file depends on its manifest and waits
/// with it; nothing is skipped out of dependency order.
#[test]
fn a_dependent_of_a_deferred_manifest_waits_with_it() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    let pending = ChunkHash::of(b"still uploading");
    let big = meta.create(ROOT_INO, "big", 0o644, 0, 0).unwrap().ino;
    meta.set_manifest_dirty(
        big,
        None,
        &manifest_naming(pending, 15),
        15,
        None,
        None,
        &[pending],
    )
    .unwrap();
    meta.setattr(big, Some(0o600), None, None, None, None, None)
        .unwrap();
    let rows = batch(&meta);
    assert!(
        records(&rows).iter().all(|r| !matches!(
            r,
            LogRecord::WriteManifest { .. } | LogRecord::Setattr { .. }
        )),
        "{rows:?}"
    );
    assert_eq!(meta.held_summary().deferred, 2);
    ship(&meta, &rows, 1);
    meta.ack_upload(&pending, big).unwrap();
    let rest = records(&batch(&meta));
    let manifest_at = rest
        .iter()
        .position(|r| matches!(r, LogRecord::WriteManifest { .. }))
        .expect("manifest");
    let chmod_at = rest
        .iter()
        .position(|r| matches!(r, LogRecord::Setattr { .. }))
        .expect("chmod");
    assert!(
        manifest_at < chmod_at,
        "journal order within the deferred work"
    );
    assert_eq!(mode_of(&meta, big), 0o600);
}

/// Chunk close-stall-metered (review must-fix 1): a sequencer tells a
/// forwarder which of its pending chunks an op's transaction waits for
/// (`Meta::remote_blockers`) — not only the chunks its own manifest
/// names, but those of every deferred transaction it depends on by key.
/// A `chmod` or a `rename` of a file right after node 7's `back` close of
/// it names no chunk, yet the ship plan defers it with the close until
/// node 7 reports its chunk up; an op on an unrelated file waits for
/// nothing of node 7's, and nothing waits for another node.
#[test]
fn an_op_depending_on_a_deferred_close_waits_for_the_forwarders_chunks() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    let away = ChunkHash::of(b"pending on node 7");
    let rid = |seq: u64| constellation_meta::Rid {
        node: 7,
        incarnation: 1,
        seq,
    };
    let file = meta.create(ROOT_INO, "file", 0o644, 0, 0).unwrap().ino;
    let other = meta.create(ROOT_INO, "other", 0o644, 0, 0).unwrap().ino;
    let ex = |seq: u64, op: MutateOp| {
        constellation_meta::execute_mutate(&meta, &op, Some(rid(seq))).unwrap()
    };
    let setattr = |ino| MutateOp::Setattr {
        ino,
        mode: Some(0o600),
        uid: None,
        gid: None,
        size: None,
        atime_ns: None,
        mtime_ns: None,
    };
    // Unshipped too, but journaled before the close.
    let before = ex(5, setattr(other));
    meta.enroll_remote_chunks(file, &[away], 7).unwrap();
    let close = ex(
        1,
        MutateOp::SetManifest {
            ino: file,
            base_manifest: None,
            manifest: manifest_naming(away, 19),
            size: 19,
            mtime_ns: None,
            ctime_ns: None,
        },
    );
    let chmod = ex(2, setattr(file));
    let unrelated = ex(3, setattr(other));
    let rename = ex(
        4,
        MutateOp::Rename {
            parent: ROOT_INO,
            name: "file".into(),
            new_parent: ROOT_INO,
            new_name: "moved".into(),
            noreplace: false,
        },
    );
    let blockers = |seq: u64, records: &[LogRecord], node: u64| {
        meta.remote_blockers(rid(seq), 0, records, node, None)
            .unwrap()
    };
    assert_eq!(blockers(1, &close, 7).inos, vec![file], "its own manifest");
    let dependent = blockers(2, &chmod, 7);
    assert_eq!(dependent.inos, vec![file], "the chmod depends on the close");
    assert!(dependent.through.is_some());
    assert_eq!(blockers(4, &rename, 7).inos, vec![file], "and the rename");
    // Chunk close-stall-followup: an op on an unrelated file does not wait
    // for the close, but the position it was evaluated at does (node 7
    // observes it), so its answer names the close's inode too; one
    // journaled before the close waits for nothing of node 7's.
    let unrelated = blockers(3, &unrelated, 7);
    assert_eq!(unrelated.inos, vec![file], "its position: {unrelated:?}");
    assert!(
        unrelated.through.is_some(),
        "still unshipped: {unrelated:?}"
    );
    let free = blockers(5, &before, 7);
    assert!(free.inos.is_empty(), "{free:?}");
    assert!(free.through.is_some(), "still unshipped: {free:?}");
    assert!(blockers(2, &chmod, 8).inos.is_empty(), "not node 8's");
    // The plan agrees: the close, the chmod and the rename are deferred.
    assert!(records(&batch(&meta))
        .iter()
        .all(|r| !matches!(r, LogRecord::Setattr { ino, .. } if *ino == file)),);
    assert_eq!(meta.held_summary().deferred, 3);
    // Reported up: nothing waits for node 7 any more.
    meta.ack_remote_chunks(&[away]).unwrap();
    assert!(blockers(2, &chmod, 7).inos.is_empty());
    assert!(blockers(3, &[], 7).inos.is_empty());
}

/// Plan 45 follow-up (the authority sim's `flex+links` seed 4): a rename
/// of a name onto another name of the same inode is a no-op that
/// completes its rid on a row of its own. That row observed the link that
/// made the two names one inode; deferred with it, it ships after it — not
/// ahead, where the log put an `Ok` before the state it was evaluated on —
/// and a later op of the directory ships after it (seeds 191 and 335: the
/// log put a create invoked after the rename returned ahead of it).
#[test]
fn a_same_inode_rename_completes_behind_the_deferred_link_it_observed() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    let away = ChunkHash::of(b"pending on another node");
    let file = meta.create(ROOT_INO, "file", 0o644, 0, 0).unwrap().ino;
    meta.enroll_remote_chunks(file, &[away], 7).unwrap();
    meta.set_manifest_with_base(file, None, &manifest_naming(away, 19), 19, None, None)
        .unwrap();
    // Deferred too: it writes the deferred file's inode.
    meta.link(file, ROOT_INO, "alias").unwrap();
    let rid = constellation_meta::Rid {
        node: 3,
        incarnation: 1,
        seq: 1,
    };
    let rename = MutateOp::Rename {
        parent: ROOT_INO,
        name: "file".into(),
        new_parent: ROOT_INO,
        new_name: "alias".into(),
        noreplace: false,
    };
    let rows = constellation_meta::execute_mutate(&meta, &rename, Some(rid)).unwrap();
    assert!(
        matches!(rows.as_slice(), [LogRecord::Completed { rid: r }] if *r == rid),
        "{rows:?}"
    );
    // Its `Ok` returned: a create in the directory invoked after it
    // follows it in the log.
    meta.create(ROOT_INO, "later", 0o644, 0, 0).unwrap();
    let completes = |r: &LogRecord| matches!(r, LogRecord::Completed { rid: c } if *c == rid);
    let later = |r: &LogRecord| matches!(r, LogRecord::Create { name, .. } if name == "later");
    let recs = records(&batch(&meta));
    assert!(
        !recs.iter().any(completes),
        "the completion shipped ahead of the link it observed: {recs:?}"
    );
    assert!(
        !recs.iter().any(later),
        "a create invoked after the rename returned shipped ahead of it: {recs:?}"
    );
    meta.ack_remote_chunks(&[away]).unwrap();
    let recs = records(&batch(&meta));
    let link = recs
        .iter()
        .position(|r| matches!(r, LogRecord::Link { name, .. } if name == "alias"));
    let done = recs.iter().position(completes);
    let created = recs.iter().position(later);
    assert!(
        link.is_some() && done.is_some() && created.is_some() && link < done && done < created,
        "the link, the completion, then the create: {recs:?}"
    );
}

/// Plan 45 follow-up (the authority sim's `metered-shared+links` seed
/// 449): a record that applied as a no-op writes nothing — here a
/// stranded op's `unlink f1` replayed after `rename f1 f0` took the name —
/// but the log replays it by name wherever it ships. Shipped ahead of the
/// deferred rename, every replica unlinked `f1` and then skipped the
/// rename, while the holder had renamed the file. The rows a transaction
/// names count as its keys.
#[test]
fn a_no_op_record_ships_behind_the_deferred_transaction_of_its_name() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    let away = ChunkHash::of(b"pending on another node");
    let file = meta.create(ROOT_INO, "f1", 0o644, 0, 0).unwrap().ino;
    meta.enroll_remote_chunks(file, &[away], 7).unwrap();
    meta.set_manifest_with_base(file, None, &manifest_naming(away, 19), 19, None, None)
        .unwrap();
    meta.rename(ROOT_INO, "f1", ROOT_INO, "f0").unwrap();
    let unlink = LogRecord::Unlink {
        parent: ROOT_INO,
        name: "f1".into(),
        time_ns: 1,
    };
    meta.apply_records_journaled(std::slice::from_ref(&unlink))
        .unwrap();
    assert_eq!(
        meta.lookup(ROOT_INO, "f0").unwrap().map(|e| e.ino),
        Some(file)
    );
    let renamed = |r: &LogRecord| matches!(r, LogRecord::Rename { .. });
    let unlinked = |r: &LogRecord| matches!(r, LogRecord::Unlink { name, .. } if name == "f1");
    let recs = records(&batch(&meta));
    assert!(
        !recs.iter().any(renamed),
        "the rename is deferred: {recs:?}"
    );
    assert!(
        !recs.iter().any(unlinked),
        "the no-op unlink of the name shipped ahead of the rename: {recs:?}"
    );
    meta.ack_remote_chunks(&[away]).unwrap();
    let recs = records(&batch(&meta));
    let (r, u) = (
        recs.iter().position(renamed),
        recs.iter().position(unlinked),
    );
    assert!(r.is_some() && u.is_some() && r < u, "{recs:?}");
}

// ---------------------------------------------------------------------
// Plan 46 M0.2 (R1): `repair drop-held` and another node's unanswered row.
// ---------------------------------------------------------------------

fn rid_of(node: u64, seq: u64) -> constellation_meta::Rid {
    constellation_meta::Rid {
        node,
        incarnation: 1,
        seq,
    }
}

fn chmod(ino: Ino, mode: u32) -> MutateOp {
    MutateOp::Setattr {
        ino,
        mode: Some(mode),
        uid: None,
        gid: None,
        size: None,
        atime_ns: None,
        mtime_ns: None,
    }
}

/// A size change: a write of the file's content (what a drop of its lost
/// chunk undoes, unlike a `chmod`).
fn truncate(ino: Ino, size: u64) -> MutateOp {
    MutateOp::Setattr {
        ino,
        mode: None,
        uid: None,
        gid: None,
        size: Some(size),
        atime_ns: None,
        mtime_ns: None,
    }
}

/// Execute `op` as `rid`, journaled under `class` (what the core sets
/// around its call).
fn exec_as(
    meta: &Meta,
    class: constellation_meta::RowCommit,
    rid: constellation_meta::Rid,
    op: &MutateOp,
) {
    let _class = constellation_meta::PendingClass::set(class);
    constellation_meta::execute_mutate(meta, op, Some(rid)).unwrap();
}

/// A drop while the answers of `rids` wait, parked, in the core.
fn drop_held_unanswered(
    meta: &Meta,
    ino: Ino,
    now: i64,
    rids: &[constellation_meta::Rid],
) -> constellation_meta::DroppedHeld {
    let unanswered = |rid| rids.contains(&rid);
    let no_ops = |_: &ChunkHash| Vec::new();
    let sessions = Default::default();
    meta.drop_held_knowing_now(ino, now, false, &unanswered, &no_ops, &sessions, true)
        .unwrap()
}

/// A node 1 holder with `broken` created (ships), its manifest naming a
/// lost chunk (the seed), and the chunk marked unrecoverable.
fn node_one_with_a_seed() -> (Meta, Ino) {
    with_a_seed(Meta::open_in_memory().unwrap())
}

fn with_a_seed(meta: Meta) -> (Meta, Ino) {
    meta.set_node_prefix(1).unwrap();
    meta.set_holder_epoch(1);
    let lost = ChunkHash::of(b"bytes that are gone");
    let broken = meta.create(ROOT_INO, "broken", 0o644, 0, 0).unwrap().ino;
    let rows = batch(&meta);
    ship(&meta, &rows, 1);
    meta.set_manifest_dirty(
        broken,
        None,
        &manifest_naming(lost, 19),
        19,
        None,
        None,
        &[lost],
    )
    .unwrap();
    meta.note_unrecoverable_chunks(&[(lost, broken)], true)
        .unwrap();
    (meta, broken)
}

/// R1: a rolled-back row of another node whose answer was never given is
/// not queued as a copy of its op — its requester holds the one copy that
/// may execute — but as a placeholder keeping its place, the keys it
/// touched and the time it was dropped. The rows whose answer may have
/// been given (a group's), this node's own, and the seed keep what they
/// had.
#[test]
fn drop_held_marks_remote_rows_await_retry() {
    use constellation_meta::RowCommit;
    #[allow(non_upper_case_globals)]
    const Archive: RowCommit = RowCommit::ARCHIVE;
    #[allow(non_upper_case_globals)]
    const Lone: RowCommit = RowCommit::LONE;
    #[allow(non_upper_case_globals)]
    const RootGroup: RowCommit = RowCommit::ROOT_GROUP;
    let (meta, broken) = node_one_with_a_seed();
    // Another node's rows: the answers wait for the archive.
    exec_as(&meta, Archive, rid_of(7, 1), &truncate(broken, 3));
    // Another node's row its group held: answered, perhaps.
    exec_as(&meta, RootGroup, rid_of(8, 1), &truncate(broken, 4));
    // This node's own client.
    exec_as(&meta, Lone, rid_of(1, 5), &truncate(broken, 5));
    // Another node's row on keys nothing held touches: ships, not dropped.
    let other = meta.create(ROOT_INO, "other", 0o644, 0, 0).unwrap().ino;
    exec_as(&meta, Archive, rid_of(7, 2), &chmod(other, 0o600));

    let dropped = drop_held_unanswered(&meta, broken, 1234, &[rid_of(7, 1)]);
    assert_eq!((dropped.dropped, dropped.requeued), (1, 3), "{dropped:?}");

    let queue = meta.pending_replays().unwrap();
    let by = |rid| {
        queue
            .iter()
            .find(|q| q.rid == rid)
            .unwrap_or_else(|| panic!("{rid:?} not queued: {queue:?}"))
    };
    // The unanswered remote row: a placeholder.
    let p = by(rid_of(7, 1));
    let await_retry = p
        .await_retry
        .as_ref()
        .unwrap_or_else(|| panic!("an unanswered remote row stays a copy of its op: {p:?}"));
    assert!(await_retry.keys.inos.contains(&broken), "{await_retry:?}");
    assert_eq!(await_retry.since_ms, 1_234_000, "wall ms of the drop");
    assert!(p.is_await_retry() && p.refused.is_none());
    assert!(
        !p.class.gated(),
        "a placeholder is never a gated copy: {p:?}"
    );
    assert!(!p.foreign);
    assert_eq!(
        meta.completed_outcome(p.rid).unwrap(),
        None,
        "the rid has no outcome: its requester's retry executes it"
    );
    // A group's row, this node's own: executable, as before.
    let g = by(rid_of(8, 1));
    assert!(g.await_retry.is_none(), "{g:?}");
    assert!(
        matches!(&g.op, MutateOp::Setattr { size: Some(4), .. }),
        "{g:?}"
    );
    assert_eq!(g.class, RootGroup);
    let own = by(rid_of(1, 5));
    assert!(own.await_retry.is_none(), "{own:?}");
    assert!(
        matches!(&own.op, MutateOp::Setattr { size: Some(5), .. }),
        "{own:?}"
    );
    // The seed is still the refused replay of its conflict copy.
    let seed = queue
        .iter()
        .find(|q| q.refused.is_some())
        .expect("the seed is refused");
    assert!(seed.await_retry.is_none());
    // The independent row was never held.
    assert!(!queue.iter().any(|q| q.rid == rid_of(7, 2)), "{queue:?}");
    assert_eq!(queue.len(), 4, "{queue:?}");
}

/// Another node's change was answered under a backup group, and a drop queued it. The
/// root is alone when it runs the change again: the row waits for the archive now, but no
/// answer does. The next drop that takes the row back keeps the change in the queue,
/// whether the entry had been forgotten or not: nobody will send it again.
#[test]
fn a_change_that_was_answered_before_it_ran_again_is_no_placeholder() {
    use constellation_meta::RowCommit;
    let answered = rid_of(7, 1);
    for forgotten in [false, true] {
        let (meta, broken) = node_one_with_a_seed();
        exec_as(&meta, RowCommit::ROOT_GROUP, answered, &truncate(broken, 3));
        meta.drop_held(broken, 1234).unwrap();
        let queue = meta.pending_replays().unwrap();
        let entry = queue.iter().find(|q| q.rid == answered).expect("premise");
        assert_eq!(entry.class, RowCommit::ROOT_GROUP, "premise");
        // Another content of the file is lost.
        let lost = ChunkHash::of(b"more bytes that are gone");
        let manifest = manifest_naming(lost, 24);
        meta.set_manifest_dirty(broken, None, &manifest, 24, None, None, &[lost])
            .unwrap();
        meta.note_unrecoverable_chunks(&[(lost, broken)], true)
            .unwrap();
        exec_as(&meta, RowCommit::ARCHIVE, answered, &entry.op);
        if forgotten {
            assert!(meta.forget_accepted_replay(entry.queue_seq).unwrap());
        }
        let dropped = meta.drop_held(broken, 1235).unwrap();
        assert_eq!(dropped.requeued, 1, "premise: {dropped:?}");
        let queue = meta.pending_replays().unwrap();
        let entry = queue.iter().find(|q| q.rid == answered).expect("queued");
        assert!(!entry.is_await_retry(), "forgotten {forgotten}: {entry:?}");
        assert!(matches!(&entry.op, MutateOp::Setattr { size: Some(3), .. }));
    }
}

/// Run the first `n` entries of the queue that are not refused as a node alone
/// does: it answers at once, and the entry goes.
fn run_replays(meta: &Meta, n: usize) {
    let queue = meta.pending_replays().unwrap();
    for q in queue.iter().filter(|q| q.refused.is_none()).take(n) {
        exec_as(meta, constellation_meta::RowCommit::LONE, q.rid, &q.op);
        meta.forget_replay(q.queue_seq).unwrap();
    }
}

fn queued_rids(meta: &Meta) -> Vec<constellation_meta::Rid> {
    let queue = meta.pending_replays().unwrap();
    let runs = queue.iter().filter(|q| q.refused.is_none());
    runs.map(|q| q.rid).collect()
}

fn write_whole(ino: Ino, text: &[u8]) -> MutateOp {
    MutateOp::SetManifest {
        ino,
        base_manifest: None,
        manifest: manifest_naming(ChunkHash::of(text), text.len() as u64),
        size: text.len() as u64,
        mtime_ns: None,
        ctime_ns: None,
    }
}

/// `ops` are queued, the first `ran` of them run, and `take_back` takes those rows
/// out of the journal. They are queued again where they were: in their old order,
/// ahead of the ones that did not run. Then all run. With a restart before the
/// rows are taken back, too.
fn runs_in_the_old_order(ops: &[MutateOp], take_back: &dyn Fn(&Meta, Ino)) {
    let rids: Vec<_> = (1..=ops.len() as u64).map(|seq| rid_of(1, seq)).collect();
    for ran in 1..=ops.len() {
        for restart in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("m.db");
            let (mut meta, broken) = with_a_seed(Meta::open(&path).unwrap());
            for (rid, op) in rids.iter().zip(ops) {
                meta.queue_replay(*rid, op, &Default::default()).unwrap();
            }
            run_replays(&meta, ran);
            assert_eq!(queued_rids(&meta), rids[ran..], "premise");
            if restart {
                drop(meta);
                meta = Meta::open(&path).unwrap();
                meta.set_holder_epoch(1);
            }
            take_back(&meta, broken);
            let mut queued = queued_rids(&meta);
            queued.retain(|rid| rids.contains(rid));
            assert_eq!(queued, rids, "{ran} ran, restart {restart}");
            run_replays(&meta, usize::MAX);
            assert_eq!(meta.getattr(broken).unwrap().unwrap().size, 6);
            assert_eq!(meta.child_ino(ROOT_INO, "new~").unwrap(), None);
        }
    }
}

/// Two acknowledged writes of the same bytes wait in the queue. The first runs, its
/// row is taken back, then all run: the file has what the second wrote.
fn the_later_write_stays(take_back: &dyn Fn(&Meta, Ino)) {
    let (meta, broken) = node_one_with_a_seed();
    for (seq, text) in [(1, b"first "), (2, b"second")] {
        let op = write_whole(broken, text);
        meta.queue_replay(rid_of(1, seq), &op, &Default::default())
            .unwrap();
    }
    run_replays(&meta, 1);
    let content = || meta.manifest(broken).unwrap();
    let written = |text: &[u8]| Some(manifest_naming(ChunkHash::of(text), 6));
    assert_eq!(content(), written(b"first "), "premise");
    take_back(&meta, broken);
    assert_ne!(content(), written(b"first "), "premise: taken back");
    run_replays(&meta, usize::MAX);
    assert_eq!(content(), written(b"second"), "the newer write is lost");
}

#[test]
fn the_later_write_stays_after_a_drop() {
    the_later_write_stays(&|meta, broken| {
        meta.drop_held(broken, 1234).unwrap();
    });
}

#[test]
fn the_later_write_stays_after_a_deposition() {
    the_later_write_stays(&|meta, _| {
        meta.strand_deposed(2).unwrap();
    });
}

/// The row of the first write is taken back before its entry is forgotten: a crash
/// came in between, or a node of a group waits for its peers. The entry keeps its place,
/// also if the row is taken back again after it, and a late word that the change was
/// accepted does not remove it.
#[test]
fn a_write_taken_back_while_it_is_queued_is_queued_once() {
    let (meta, broken) = node_one_with_a_seed();
    let ops = [b"first ", b"second"].map(|text| write_whole(broken, text));
    let (first, later) = (rid_of(1, 1), rid_of(1, 2));
    for (rid, op) in [first, later].iter().zip(&ops) {
        meta.queue_replay(*rid, op, &Default::default()).unwrap();
    }
    let ours = |meta: &Meta| {
        let mut queued = queued_rids(meta);
        queued.retain(|rid| [first, later].contains(rid));
        queued
    };
    let run_all = |meta: &Meta| {
        for q in meta.pending_replays().unwrap() {
            if q.refused.is_none() && meta.completed_outcome(q.rid).unwrap().is_none() {
                exec_as(meta, constellation_meta::RowCommit::LONE, q.rid, &q.op);
            }
            assert!(meta.forget_accepted_replay(q.queue_seq).unwrap());
        }
    };
    exec_as(&meta, constellation_meta::RowCommit::LONE, first, &ops[0]);
    for epoch in [2, 4] {
        meta.strand_deposed(epoch).unwrap();
        assert_eq!(ours(&meta), [first, later], "{epoch}");
        for q in meta.pending_replays().unwrap() {
            let ours = [first, later].contains(&q.rid);
            assert!(!ours || !meta.forget_accepted_replay(q.queue_seq).unwrap());
        }
        assert_eq!(ours(&meta), [first, later], "{epoch}");
        meta.set_holder_epoch(epoch + 1);
        run_all(&meta);
    }
    let last = Some(manifest_naming(ChunkHash::of(b"second"), 6));
    assert_eq!(
        meta.manifest(broken).unwrap(),
        last,
        "the newer write is lost"
    );
}

/// A queued write ran, and its entry is not forgotten yet. A drop takes its row back:
/// the write is dropped (it names the lost chunk) or becomes the placeholder of the
/// other node's op. No second entry is left that would run it.
#[test]
fn a_drop_finds_the_entry_of_a_queued_write_that_ran() {
    use constellation_meta::RowCommit;
    let (meta, broken) = node_one_with_a_seed();
    let (dropped, others) = (rid_of(1, 1), rid_of(7, 1));
    let of_lost = write_whole(broken, b"bytes that are gone");
    for (rid, op) in [(dropped, &of_lost), (others, &truncate(broken, 3))] {
        meta.queue_replay(rid, op, &Default::default()).unwrap();
        exec_as(&meta, RowCommit::ARCHIVE, rid, op);
    }
    drop_held_unanswered(&meta, broken, 1234, &[others]);
    let queue = meta.pending_replays().unwrap();
    let of = |rid| -> Vec<_> { queue.iter().filter(|q| q.rid == rid).collect() };
    assert_eq!(of(dropped).len(), 1, "{queue:?}");
    assert!(of(dropped)[0].refused.is_some(), "{queue:?}");
    assert_eq!(of(others).len(), 1, "{queue:?}");
    assert!(of(others)[0].is_await_retry(), "{queue:?}");
}

/// The holder runs the first write, and this node gets the row from the holder's
/// stream before the answer. A new holder's segment without it takes it back: it goes
/// ahead of the write that was queued behind it.
#[test]
fn a_write_that_came_back_in_the_holders_stream_keeps_its_place() {
    let (meta, broken) = with_a_seed(Meta::open_in_memory().unwrap());
    let (first, later) = (rid_of(1, 1), rid_of(1, 2));
    let write = truncate(broken, 3);
    for (rid, op) in [(first, &write), (later, &truncate(broken, 2))] {
        meta.queue_replay(rid, op, &Default::default()).unwrap();
    }
    meta.set_holder_epoch(0);
    let rows = [
        LogRecord::SetXattr {
            ino: ROOT_INO,
            name: "user.v".into(),
            value: b"one".to_vec(),
            time_ns: 1,
        },
        LogRecord::Completed { rid: first },
    ];
    meta.install_streamed(3, 2, 1, 2, &rows).unwrap();
    let answer = meta.install_shadow(first, 3, &write, &rows).unwrap();
    assert!(answer.installed(), "premise");
    let entry = meta.pending_replays().unwrap()[0].queue_seq;
    meta.forget_replay(entry).unwrap();
    meta.strand_below_epoch(4).unwrap();
    let mut queued = queued_rids(&meta);
    queued.retain(|rid| [first, later].contains(rid));
    assert_eq!(queued, [first, later]);
}

/// Writes of the same bytes that a drop takes back.
#[test]
fn a_change_that_a_drop_takes_back_keeps_its_place_in_the_queue() {
    let (_, broken) = node_one_with_a_seed();
    let ops = [
        truncate(broken, 3),
        write_whole(broken, b"first"),
        truncate(broken, 2),
        write_whole(broken, b"second"),
    ];
    runs_in_the_old_order(&ops, &|meta, broken| {
        meta.drop_held(broken, 1234).unwrap();
    });
}

/// The same without a drop: a node alone loses the lease while it runs the queue.
/// That takes back every row, also a file that is made and then renamed.
#[test]
fn a_change_that_a_deposition_takes_back_keeps_its_place_in_the_queue() {
    let (_, broken) = node_one_with_a_seed();
    let ops = [
        MutateOp::Create {
            parent: ROOT_INO,
            name: "new~".into(),
            ino: broken + 100,
            mode: 0o644,
            uid: 0,
            gid: 0,
        },
        write_whole(broken, b"first"),
        MutateOp::Rename {
            parent: ROOT_INO,
            name: "new~".into(),
            new_parent: ROOT_INO,
            new_name: "new".into(),
            noreplace: false,
        },
        write_whole(broken, b"second"),
    ];
    runs_in_the_old_order(&ops, &|meta, _| {
        meta.strand_deposed(2).unwrap();
    });
}

/// ADR-59: a drop rolls back only what needs the lost content. A chmod of
/// the damaged file, a rename of it and creates next to it depend on the
/// seed by key (they write the file's inode, its name or its directory),
/// but need none of its bytes: they ship once the seed is gone, in journal
/// order, with their answers and their `completed` rows as they were, and
/// nothing of them is queued for a replay.
#[test]
fn drop_held_keeps_the_rows_that_do_not_need_the_lost_content() {
    use constellation_meta::RowCommit;
    #[allow(non_upper_case_globals)]
    const Archive: RowCommit = RowCommit::ARCHIVE;
    #[allow(non_upper_case_globals)]
    const Lone: RowCommit = RowCommit::LONE;
    let (meta, broken) = node_one_with_a_seed();
    let rename = MutateOp::Rename {
        parent: ROOT_INO,
        name: "broken".into(),
        new_parent: ROOT_INO,
        new_name: "moved".into(),
        noreplace: false,
    };
    let create = |name: &str, ino| MutateOp::Create {
        parent: ROOT_INO,
        name: name.into(),
        ino,
        mode: 0o644,
        uid: 0,
        gid: 0,
    };
    // seed, an own chmod, a remote rename (rid 7/1), an own create in the
    // directory the rename touched, a remote create in it (rid 8/1), and
    // an own chmod of the renamed file.
    exec_as(&meta, Lone, rid_of(1, 5), &chmod(broken, 0o600));
    exec_as(&meta, Archive, rid_of(7, 1), &rename);
    exec_as(&meta, Lone, rid_of(1, 6), &create("x", 1 << 40));
    exec_as(&meta, Archive, rid_of(8, 1), &create("y", (1 << 40) + 1));
    exec_as(&meta, Lone, rid_of(1, 7), &chmod(broken, 0o640));
    // The creates are not held at all: they merge the directory the held
    // rename merges, and name other dentries.
    let shipped = records(&batch(&meta));
    let held = meta.held_summary();
    assert_eq!(held.transactions, 4, "seed, chmod, rename, chmod: {held:?}");
    let created: Vec<&str> = shipped
        .iter()
        .filter_map(|r| match r {
            LogRecord::Create { name, .. } => Some(name.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(created, vec!["x", "y"], "{shipped:?}");

    let dropped = meta.drop_held(broken, 1).unwrap();
    assert_eq!(
        (dropped.dropped, dropped.requeued, dropped.redone),
        (1, 0, 3),
        "{dropped:?}"
    );
    assert_eq!(dropped.follow_ups, 0);
    let queue = meta.pending_replays().unwrap();
    assert_eq!(queue.len(), 1, "only the seed's refused entry: {queue:?}");
    assert!(queue[0].refused.is_some());
    // The renamed file resolves, with the last chmod.
    let moved = meta.lookup(ROOT_INO, "moved").unwrap().expect("renamed");
    assert_eq!(moved.ino, broken);
    assert_eq!(mode_of(&meta, broken), 0o640);
    assert!(meta.lookup(ROOT_INO, "broken").unwrap().is_none());
    // The rename's rid still has its outcome: a retry by rid meets it.
    assert!(
        meta.completed_outcome(rid_of(7, 1)).unwrap().is_some(),
        "the redone rename keeps its completed row"
    );
    // Nothing is held now: the redone rows ship, in journal order, ahead
    // of the drop's own records.
    assert_eq!(meta.held_summary().transactions, 0);
    let recs = records(&batch(&meta));
    let kinds: Vec<&str> = recs
        .iter()
        .map(|r| match r {
            LogRecord::Setattr { .. } => "setattr",
            LogRecord::Rename { .. } => "rename",
            LogRecord::Completed { .. } => "completed",
            LogRecord::DropHeld { .. } => "dropheld",
            LogRecord::Refused { .. } => "refused",
            _ => "other",
        })
        .collect();
    let at = |k: &str| kinds.iter().position(|x| *x == k).unwrap();
    assert!(
        at("setattr") < at("rename") && at("rename") < at("dropheld"),
        "{kinds:?}"
    );
}

/// R1 with ADR-59: the queue keeps every rolled-back row in journal order
/// — the placeholders among the executable entries — so the drain can run
/// the dependents of a remote row behind it. The rows are the ones that
/// need the lost content: writes of the damaged file.
#[test]
fn drop_held_keeps_the_rows_that_need_the_content_in_journal_order() {
    use constellation_meta::RowCommit;
    #[allow(non_upper_case_globals)]
    const Archive: RowCommit = RowCommit::ARCHIVE;
    #[allow(non_upper_case_globals)]
    const Lone: RowCommit = RowCommit::LONE;
    let (meta, broken) = node_one_with_a_seed();
    // seed, an own truncate, a remote truncate (rid 7/1), an own one, a
    // remote one (rid 8/1), and an unrelated chmod of the damaged file in
    // the middle, which is kept.
    exec_as(&meta, Lone, rid_of(1, 5), &truncate(broken, 10));
    exec_as(&meta, Archive, rid_of(7, 1), &truncate(broken, 9));
    exec_as(&meta, Lone, rid_of(1, 6), &chmod(broken, 0o600));
    exec_as(&meta, Lone, rid_of(1, 7), &truncate(broken, 8));
    exec_as(&meta, Archive, rid_of(8, 1), &truncate(broken, 7));

    let dropped = drop_held_unanswered(&meta, broken, 1, &[rid_of(7, 1), rid_of(8, 1)]);
    assert_eq!(
        (dropped.dropped, dropped.requeued, dropped.redone),
        (1, 4, 1),
        "{dropped:?}"
    );
    let queue = meta.pending_replays().unwrap();
    let order: Vec<_> = queue
        .iter()
        .map(|q| {
            (
                q.rid.node,
                q.rid.seq,
                q.is_await_retry(),
                q.refused.is_some(),
            )
        })
        .collect();
    // The seed's rid is the journal seq of its transaction on this node.
    let seed = queue.iter().find(|q| q.refused.is_some()).unwrap().rid;
    assert_eq!(
        order,
        vec![
            (seed.node, seed.seq, false, true),
            (1, 5, false, false),
            (7, 1, true, false),
            (1, 7, false, false),
            (8, 1, true, false),
        ],
        "journal order, the placeholders in their place: {queue:?}"
    );
    assert!(
        queue.windows(2).all(|w| w[0].queue_seq < w[1].queue_seq),
        "queue order is the journal's"
    );
    // The acknowledged ones are listed: the seed and the own rows (the
    // remote rows are placeholders, never answered).
    let lost: Vec<_> = dropped.acked_lost.iter().map(|(r, _)| *r).collect();
    assert!(
        lost.contains(&seed) && lost.contains(&rid_of(1, 5)),
        "{lost:?}"
    );
    assert!(
        !lost.contains(&rid_of(7, 1)) && !lost.contains(&rid_of(8, 1)),
        "{lost:?}"
    );
    // The chmod was kept.
    assert_eq!(mode_of(&meta, broken), 0o600);
    // A read of a name only a placeholder stands for waits like a read of
    // a queued replay's: the requester's retry writes it again.
    use constellation_meta::ReadKey;
    assert!(meta.replay_touches(&[ReadKey::Dentry(ROOT_INO, "broken".into())]));
    assert!(!meta.replay_touches(&[ReadKey::Dentry(ROOT_INO, "unrelated".into())]));
}

/// ADR-59 (part B): a row that depends on the seed by key but needs none of
/// the lost content (a chmod, a rename of the file, a utimes of the directory
/// the held rename merged, a later chmod of the renamed file) is not rolled
/// back: it is redone in place, and the drop lists its rid in `redone_rids`.
/// Under the conservative control every dependent is rolled back, as before
/// the ADR.
#[test]
fn drop_held_names_the_rolled_back_rows_that_depend_on_the_damaged_inode() {
    use constellation_meta::RowCommit;
    let lone = RowCommit::LONE;
    let rename = MutateOp::Rename {
        parent: ROOT_INO,
        name: "broken".into(),
        new_parent: ROOT_INO,
        new_name: "moved".into(),
        noreplace: false,
    };
    let utimes_of_root = MutateOp::Setattr {
        ino: ROOT_INO,
        mode: None,
        uid: None,
        gid: None,
        size: None,
        atime_ns: None,
        mtime_ns: Some(5),
    };
    let build = || {
        let (meta, broken) = node_one_with_a_seed();
        exec_as(&meta, lone, rid_of(1, 5), &chmod(broken, 0o600));
        exec_as(&meta, lone, rid_of(1, 6), &rename);
        exec_as(&meta, lone, rid_of(1, 7), &utimes_of_root);
        // (A later chmod of the renamed file: on the inode again.)
        exec_as(&meta, lone, rid_of(1, 8), &chmod(broken, 0o640));
        (meta, broken)
    };
    let (meta, broken) = build();
    let shown = meta.changes_a_drop_takes(broken, false).unwrap();
    let dropped = meta.drop_held(broken, 1).unwrap();
    for seq in [5, 6, 7, 8] {
        let ends = shown.iter().filter(|c| c.rid == Some(rid_of(1, seq)));
        let ends: Vec<_> = ends.map(|c| c.end).collect();
        assert_eq!(ends, [DropEnd::Stays], "{seq}");
        assert!(
            dropped.redone_rids.contains(&rid_of(1, seq)),
            "{seq}: {dropped:?}"
        );
        assert!(
            !dropped.rolled_back.contains(&rid_of(1, seq)),
            "{dropped:?}"
        );
    }
    assert_eq!(dropped.redone, 4, "{dropped:?}");
    assert!(!dropped.strand_all);
    // A dropper that is not the sequencer in force decides nothing (part B,
    // D1): refused before anything changes.
    let (meta, broken) = build();
    let err = meta
        .drop_held_knowing_now(
            broken,
            1,
            false,
            &|_| false,
            &|_| Vec::new(),
            &Default::default(),
            false,
        )
        .unwrap_err()
        .to_string();
    assert!(err.contains("not the sequencer in force"), "{err}");
    assert!(meta.pending_replays().unwrap().is_empty());
    // The control: every dependent is rolled back.
    let (meta, broken) = build();
    meta.set_parent_taint_conservative(true);
    let dropped = meta.drop_held(broken, 1).unwrap();
    assert!(dropped.strand_all);
    for seq in [5, 6, 7, 8] {
        assert!(
            dropped.rolled_back.contains(&rid_of(1, seq)),
            "{seq}: {dropped:?}"
        );
    }
}

/// Review item 8: the queue is decoded once per generation of the queue,
/// and every change to it — an entry queued, refused, marked, forgotten —
/// is a new generation.
#[test]
fn the_queue_snapshot_is_cached_and_every_change_invalidates_it() {
    use constellation_meta::RowCommit;
    #[allow(non_upper_case_globals)]
    const Archive: RowCommit = RowCommit::ARCHIVE;
    use std::sync::Arc;
    let (meta, broken) = node_one_with_a_seed();
    assert!(meta.queue_snapshot().unwrap().is_empty());
    exec_as(&meta, Archive, rid_of(7, 1), &truncate(broken, 3));
    drop_held_unanswered(&meta, broken, 5, &[rid_of(7, 1)]);
    let first = meta.queue_snapshot().unwrap();
    assert_eq!(first.entries.len(), 2);
    assert!(
        Arc::ptr_eq(&first, &meta.queue_snapshot().unwrap()),
        "cached"
    );
    // Queued again: a new generation.
    meta.queue_replay(rid_of(1, 50), &chmod(broken, 0o640), &Default::default())
        .unwrap();
    let second = meta.queue_snapshot().unwrap();
    assert!(!Arc::ptr_eq(&first, &second));
    assert_eq!(second.entries.len(), 3);
    // Refused in place: the count is the same, the generation is not.
    let seq = second.entries[2].queue_seq;
    meta.mark_replay_refused(
        seq,
        constellation_meta::Refusal {
            reason: "x".into(),
            ts_unix: 1,
        },
        false,
    )
    .unwrap();
    let third = meta.queue_snapshot().unwrap();
    assert!(!Arc::ptr_eq(&second, &third));
    assert!(third.entries[2].refused.is_some());
    // Marked unacked in place.
    meta.mark_replay_unacked(second.entries[1].queue_seq)
        .unwrap();
    let fourth = meta.queue_snapshot().unwrap();
    assert!(!Arc::ptr_eq(&third, &fourth));
    // Forgotten.
    meta.forget_replay(seq).unwrap();
    let fifth = meta.queue_snapshot().unwrap();
    assert!(!Arc::ptr_eq(&fourth, &fifth));
    assert_eq!(fifth.entries.len(), 2);
}

/// Review MUST 1 (a), the FUSE fast path: an own write on keys the queue
/// holds an entry for does not take the fast path (the core parks it
/// behind the queue); one on other keys does.
#[test]
fn the_fast_path_refuses_an_op_on_keys_the_queue_holds() {
    use constellation_meta::RowCommit;
    #[allow(non_upper_case_globals)]
    const Archive: RowCommit = RowCommit::ARCHIVE;
    let (meta, broken) = node_one_with_a_seed();
    let other = meta.create(ROOT_INO, "other", 0o644, 0, 0).unwrap().ino;
    exec_as(&meta, Archive, rid_of(7, 1), &truncate(broken, 3));
    assert!(
        meta.root_fast_path(&chmod(broken, 0o700)).is_some(),
        "empty queue"
    );
    drop_held_unanswered(&meta, broken, 5, &[rid_of(7, 1)]);
    assert!(
        meta.root_fast_path(&chmod(broken, 0o700)).is_none(),
        "behind the placeholder and the seed"
    );
    assert!(meta.root_fast_path(&chmod(other, 0o700)).is_some());
}

/// Review MUST 1 (b): a read waits for a placeholder's names, not for a
/// sibling name or the parent's own attributes.
#[test]
fn a_read_of_a_sibling_of_a_placeholders_name_is_not_blocked() {
    use constellation_meta::ReadKey;
    use constellation_meta::RowCommit;
    #[allow(non_upper_case_globals)]
    const Archive: RowCommit = RowCommit::ARCHIVE;
    let (meta, broken) = node_one_with_a_seed();
    exec_as(&meta, Archive, rid_of(7, 1), &truncate(broken, 3));
    drop_held_unanswered(&meta, broken, 1, &[rid_of(7, 1)]);
    let queue = meta.pending_replays().unwrap();
    assert_eq!(
        queue.iter().filter(|q| q.is_await_retry()).count(),
        1,
        "{queue:?}"
    );
    assert!(meta.replay_touches(&[ReadKey::Dentry(ROOT_INO, "broken".into())]));
    assert!(meta.replay_touches(&[ReadKey::Ino(broken)]));
    assert!(
        !meta.replay_touches(&[ReadKey::Dentry(ROOT_INO, "sibling".into())]),
        "a sibling name"
    );
    assert!(
        !meta.replay_touches(&[ReadKey::Ino(ROOT_INO)]),
        "the parent's own attributes"
    );
}

/// Review item 9: a placeholder holds the planner's keys — what its row
/// wrote, not only what its records name: a write of the file's content
/// names an inode, but writes the attribute copy its name carries too, and
/// a later `chmod` of that inode waits behind it.
#[test]
fn a_placeholder_holds_the_keys_its_row_wrote_not_only_the_ones_it_names() {
    use constellation_meta::RowCommit;
    #[allow(non_upper_case_globals)]
    const Archive: RowCommit = RowCommit::ARCHIVE;
    let (meta, broken) = node_one_with_a_seed();
    exec_as(&meta, Archive, rid_of(7, 1), &truncate(broken, 3));
    drop_held_unanswered(&meta, broken, 1, &[rid_of(7, 1)]);
    let queue = meta.pending_replays().unwrap();
    let keys = &queue
        .iter()
        .find(|q| q.rid == rid_of(7, 1))
        .and_then(|q| q.await_retry.as_ref())
        .expect("a placeholder")
        .keys;
    assert!(keys.inos.contains(&broken));
    assert!(
        keys.dentries.contains(&(ROOT_INO, "broken".to_string())),
        "the attribute copy the row wrote is missing: {keys:?}"
    );
}

/// Review item 10: a remote row whose rid the log already carries (a
/// segment completed it) is not a placeholder: the drain finds the rid done
/// and forgets the entry; nobody is going to retry what completed.
#[test]
fn a_remote_row_the_log_completed_is_not_a_placeholder() {
    use constellation_meta::RowCommit;
    #[allow(non_upper_case_globals)]
    const Archive: RowCommit = RowCommit::ARCHIVE;
    let (meta, broken) = node_one_with_a_seed();
    exec_as(&meta, Archive, rid_of(7, 1), &truncate(broken, 3));
    exec_as(&meta, Archive, rid_of(7, 2), &truncate(broken, 4));
    // The log carries the first one's completion (a late segment).
    meta.apply_segment(
        1,
        1,
        &[LogRecord::Completed { rid: rid_of(7, 1) }],
        &TouchSet::default(),
    )
    .unwrap();
    drop_held_unanswered(&meta, broken, 1, &[rid_of(7, 1), rid_of(7, 2)]);
    let queue = meta.pending_replays().unwrap();
    let entry = |rid| queue.iter().find(|q| q.rid == rid).expect("queued");
    assert!(!entry(rid_of(7, 1)).is_await_retry(), "{queue:?}");
    assert!(entry(rid_of(7, 2)).is_await_retry());
}

// ---------------------------------------------------------------------
// A drop keeps the pending row of a lost chunk an op in flight names.
// ---------------------------------------------------------------------

/// A holder with `file` created and shipped, one pending upload of `lost`
/// for it and the chunk recorded as unrecoverable: the state the upload
/// pass leaves while the close that will name the chunk has not journaled
/// its manifest yet (a handoff pause, a parked forward, a reattached write
/// session).
fn lost_chunk_before_its_manifest() -> (Meta, Ino, ChunkHash) {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_node_prefix(1).unwrap();
    meta.set_holder_epoch(1);
    let lost = ChunkHash::of(b"bytes that are gone");
    let file = meta.create(ROOT_INO, "file", 0o644, 0, 0).unwrap().ino;
    let rows = batch(&meta);
    ship(&meta, &rows, 1);
    meta.add_pending_upload(&lost, file).unwrap();
    meta.note_unrecoverable_chunks(&[(lost, file)], true)
        .unwrap();
    (meta, file, lost)
}

/// The op executes after the drop: its manifest must still be held, not
/// shipped naming a chunk S3 never received.
fn assert_the_manifest_is_held(meta: &Meta, file: Ino, lost: ChunkHash) {
    meta.set_manifest_with_base(file, None, &manifest_naming(lost, 19), 19, None, None)
        .unwrap();
    let recs = records(&batch(meta));
    assert!(
        !recs
            .iter()
            .any(|r| matches!(r, LogRecord::WriteManifest { .. })),
        "the manifest naming the lost chunk shipped: {recs:?}"
    );
    assert_eq!(meta.held_summary().transactions, 1);
}

#[test]
fn a_drop_keeps_the_pending_row_of_a_lost_chunk_a_live_op_names() {
    let (meta, file, lost) = lost_chunk_before_its_manifest();
    let live = rid_of(1, 14);
    let dropped = meta
        .drop_held_knowing_now(
            file,
            1234,
            false,
            &|_| false,
            &|h| if *h == lost { vec![live] } else { Vec::new() },
            &constellation_meta::LiveSessions::default(),
            true,
        )
        .unwrap();
    assert_eq!(dropped.dropped, 0);
    assert_eq!(dropped.pending_removed, 0, "the row stays: {dropped:?}");
    assert_eq!(dropped.kept_pending, vec![lost]);
    assert_eq!(dropped.kept_for, vec![live]);
    assert!(dropped.describe().contains("run drop-held again"));
    assert_eq!(meta.pending_uploads().unwrap(), vec![(lost, file)]);
    assert_eq!(meta.unrecoverable_chunks().unwrap(), vec![(lost, file)]);
    assert_the_manifest_is_held(&meta, file, lost);

    // Once the op has journaled, the next drop is the seed's: the row goes.
    let dropped = meta.drop_held(file, 1235).unwrap();
    assert_eq!((dropped.dropped, dropped.pending_removed), (1, 1));
    assert!(dropped.kept_pending.is_empty());
    assert!(meta.pending_uploads().unwrap().is_empty());
    assert!(meta.unrecoverable_chunks().unwrap().is_empty());
}

/// An op that is no longer in flight (it settled, or was refused) keeps
/// nothing; a chunk no op names goes as before.
#[test]
fn a_drop_removes_the_row_of_a_lost_chunk_no_op_names() {
    let (meta, file, lost) = lost_chunk_before_its_manifest();
    let dropped = meta
        .drop_held_knowing_now(
            file,
            1,
            false,
            &|_| false,
            &|_| Vec::new(),
            &constellation_meta::LiveSessions::default(),
            true,
        )
        .unwrap();
    assert_eq!(dropped.pending_removed, 1);
    assert!(dropped.kept_pending.is_empty() && dropped.kept_for.is_empty());
    assert!(meta.pending_uploads().unwrap().is_empty());
    assert!(meta.unrecoverable_chunks().unwrap().is_empty());
    let _ = lost;
}

/// An open write session of the inode (the engine's `WriteState` that
/// sealed the chunk) keeps it as well, with no rid to name; so does a
/// session whose flush is in flight (the engine cannot read its manifest).
#[test]
fn a_drop_keeps_the_pending_row_of_a_chunk_a_write_session_names() {
    for sessions in [
        constellation_meta::LiveSessions {
            hashes: [ChunkHash::of(b"bytes that are gone")].into(),
            in_flight: false,
        },
        constellation_meta::LiveSessions {
            hashes: Default::default(),
            in_flight: true,
        },
    ] {
        let (meta, file, lost) = lost_chunk_before_its_manifest();
        let dropped = meta
            .drop_held_knowing_now(file, 1, false, &|_| false, &|_| Vec::new(), &sessions, true)
            .unwrap();
        assert_eq!(dropped.pending_removed, 0, "{dropped:?}");
        assert_eq!(dropped.kept_pending, vec![lost]);
        assert!(dropped.kept_for.is_empty());
        assert!(dropped.missing.contains(&lost));
        assert_the_manifest_is_held(&meta, file, lost);
    }
}

/// An op the drop itself rolled back is a seed, refused with its conflict
/// copy: it keeps nothing held.
#[test]
fn an_op_the_drop_rolled_back_does_not_keep_its_chunk() {
    use constellation_meta::RowCommit;
    #[allow(non_upper_case_globals)]
    const Lone: RowCommit = RowCommit::LONE;
    let meta = Meta::open_in_memory().unwrap();
    meta.set_node_prefix(1).unwrap();
    meta.set_holder_epoch(1);
    let lost = ChunkHash::of(b"bytes that are gone");
    let file = meta.create(ROOT_INO, "file", 0o644, 0, 0).unwrap().ino;
    let rows = batch(&meta);
    ship(&meta, &rows, 1);
    meta.add_pending_upload(&lost, file).unwrap();
    let seed = rid_of(1, 9);
    exec_as(
        &meta,
        Lone,
        seed,
        &MutateOp::SetManifest {
            ino: file,
            base_manifest: None,
            manifest: manifest_naming(lost, 19),
            size: 19,
            mtime_ns: None,
            ctime_ns: None,
        },
    );
    meta.note_unrecoverable_chunks(&[(lost, file)], true)
        .unwrap();
    // The core still lists the executed op among its clients (it awaits
    // its reply): the drop's own seed, not a reason to keep the chunk.
    let dropped = meta
        .drop_held_knowing_now(
            file,
            1,
            false,
            &|_| false,
            &|_| vec![seed],
            &constellation_meta::LiveSessions::default(),
            true,
        )
        .unwrap();
    assert_eq!(dropped.rolled_back, vec![seed], "{dropped:?}");
    assert!(dropped.kept_pending.is_empty(), "{dropped:?}");
    assert_eq!(dropped.pending_removed, 1);
}

/// An op the drop rolled back is not in flight any more: it does not keep
/// its chunk held (the dropper is the sequencer in force; a node without the
/// lease drops nothing).
#[test]
fn an_op_the_drop_rolled_back_does_not_keep_its_chunk_held() {
    use constellation_meta::RowCommit;
    #[allow(non_upper_case_globals)]
    const Lone: RowCommit = RowCommit::LONE;
    let (exclude, kept) = (true, false);
    {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_node_prefix(1).unwrap();
        meta.set_holder_epoch(1);
        let lost = ChunkHash::of(b"bytes that are gone");
        let file = meta.create(ROOT_INO, "file", 0o644, 0, 0).unwrap().ino;
        let rows = batch(&meta);
        ship(&meta, &rows, 1);
        meta.add_pending_upload(&lost, file).unwrap();
        let seed = rid_of(1, 9);
        exec_as(
            &meta,
            Lone,
            seed,
            &MutateOp::SetManifest {
                ino: file,
                base_manifest: None,
                manifest: manifest_naming(lost, 19),
                size: 19,
                mtime_ns: None,
                ctime_ns: None,
            },
        );
        meta.note_unrecoverable_chunks(&[(lost, file)], true)
            .unwrap();
        let dropped = meta
            .drop_held_knowing_now(
                file,
                1,
                false,
                &|_| false,
                &|_| vec![seed],
                &constellation_meta::LiveSessions::default(),
                exclude,
            )
            .unwrap();
        assert_eq!(dropped.rolled_back, vec![seed]);
        assert_eq!(!dropped.kept_pending.is_empty(), kept, "{dropped:?}");
    }
}

/// The rows of every member copy of this node that still carry a
/// transaction (a hole carries none).
fn member_copy_live_rows(meta: &Meta) -> usize {
    meta.member_copy_epochs()
        .unwrap()
        .into_iter()
        .map(|e| {
            meta.member_copy_rows(e).unwrap().map_or(0, |(_, rows)| {
                rows.iter().filter(|r| !r.tx.records.is_empty()).count()
            })
        })
        .sum()
}

/// A holder with a seed, and its own member copy of the seed's identity
/// (the node was a member of epoch 1's group, took over, and re-shipped the
/// seed under that identity). Returns the store, the inode, the seed's
/// journal seq and its transaction.
fn dropper_with_a_member_copy_of_its_seed() -> (Meta, Ino, u64, constellation_meta::BackupTx) {
    use constellation_meta::{MemberTx, RowCommit};
    let (meta, broken) = node_one_with_a_seed();
    let seed = meta
        .journal_txs_from(0, usize::MAX)
        .unwrap()
        .into_iter()
        .find(|t| {
            t.records
                .iter()
                .any(|r| matches!(r, LogRecord::WriteManifest { .. }))
        })
        .expect("the seed");
    meta.member_copy_put_rows(
        1,
        1,
        &[MemberTx {
            tx: seed.clone(),
            class: RowCommit::ROOT_GROUP,
            rid: None,
            op: None,
            lock_tag: Default::default(),
        }],
    )
    .unwrap();
    assert_eq!(member_copy_live_rows(&meta), 1);
    let first = seed.first;
    (meta, broken, first, seed)
}

/// ADR-59 part B (D2), fail-before `drop-held-chain-backed+durability` 41 and
/// 53: the dropper ships its `DropHeld` and never applies its own segment, so
/// the ship is where its own copies of the rows the record names become
/// holes. Before: the idents were retired and nothing holed, and the member
/// copy of the seed stayed (`member_copies_drained`).
#[test]
fn the_dropper_holes_its_own_copies_of_what_its_record_names_when_it_ships_it() {
    let (meta, broken, seed, _) = dropper_with_a_member_copy_of_its_seed();
    meta.drop_held_knowing_now(
        broken,
        1,
        false,
        &|_| false,
        &|_| Vec::new(),
        &Default::default(),
        true,
    )
    .unwrap();
    // Decided and applied locally; the record has not shipped: the copy is a
    // copy of a row the log may yet carry (the dropper may be deposed first).
    assert_eq!(
        member_copy_live_rows(&meta),
        1,
        "nothing is holed before the ship"
    );
    assert!(!meta.number_dropped_for_tests(1, seed));
    let rows = batch(&meta);
    assert!(rows
        .iter()
        .any(|(_, r)| matches!(r, LogRecord::DropHeld { .. })));
    ship(&meta, &rows, 2);
    assert!(meta.number_dropped_for_tests(1, seed));
    // (The copy became a hole, and the ship's own coverage pass swept it:
    // no row with records lies above it. `member_copies_drained` counts
    // holes too.)
    assert_eq!(member_copy_live_rows(&meta), 0, "no live copy");
    assert_eq!(meta.member_copy_rows_total().unwrap(), 0, "no hole left");
}

/// ADR-59 part B (D2): a copy streamed after its identity was retired is
/// stored as a hole: the member copy and the backup tail consult `retired`.
#[test]
fn a_copy_streamed_after_its_identity_was_retired_is_stored_as_a_hole() {
    use constellation_meta::{MemberTx, RowCommit};
    let (meta, broken, seed, tx) = dropper_with_a_member_copy_of_its_seed();
    meta.drop_held_knowing_now(
        broken,
        1,
        false,
        &|_| false,
        &|_| Vec::new(),
        &Default::default(),
        true,
    )
    .unwrap();
    ship(&meta, &batch(&meta), 2);
    assert!(meta.number_dropped_for_tests(1, seed));
    // A backup brought up in the window gets the row after the record.
    meta.backup_append(1, std::slice::from_ref(&tx)).unwrap();
    let tail = meta.backup_tail(1).unwrap();
    assert!(tail.iter().all(|t| t.records.is_empty()), "{tail:?}");
    assert!(
        tail.iter().any(|t| t.first == seed),
        "the span is kept: {tail:?}"
    );
    // And a member copy put of it (a claimant's seal snapshot, a strand).
    meta.member_copy_put_rows(
        1,
        1,
        &[MemberTx {
            tx: tx.clone(),
            class: RowCommit::ROOT_GROUP,
            rid: None,
            op: None,
            lock_tag: Default::default(),
        }],
    )
    .unwrap();
    assert_eq!(
        member_copy_live_rows(&meta),
        0,
        "no live copy of a retired row"
    );
}

// ---------------------------------------------------------------------
// ADR-59: a directory's merged attributes order nothing.
// ---------------------------------------------------------------------

fn shipped_records(meta: &Meta, segment: u64) -> Vec<LogRecord> {
    let rows = batch(meta);
    ship(meta, &rows, segment);
    records(&rows)
}

/// A holder with `d/broken` shipped, `broken`'s manifest naming a lost
/// chunk (the seed, held) and the chunk recorded unrecoverable. Returns
/// the records that shipped.
fn seed_in_a_subdirectory() -> (Meta, Ino, Ino, Vec<LogRecord>) {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    let lost = ChunkHash::of(b"bytes that are gone");
    let d = meta.mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap().ino;
    let broken = meta.create(d, "broken", 0o644, 0, 0).unwrap().ino;
    let all = shipped_records(&meta, 1);
    meta.set_manifest_dirty(
        broken,
        None,
        &manifest_naming(lost, 19),
        19,
        None,
        None,
        &[lost],
    )
    .unwrap();
    meta.note_unrecoverable_chunks(&[(lost, broken)], true)
        .unwrap();
    (meta, d, broken, all)
}

#[test]
fn a_create_of_another_name_ships_past_a_held_rename_in_its_directory() {
    let (meta, d, _broken, _) = seed_in_a_subdirectory();
    // Held: it writes the seed's inode and name.
    meta.rename(d, "broken", d, "moved").unwrap();
    // Not held: another name, and the directory's record is a merge on
    // both sides.
    meta.create(d, "x", 0o644, 0, 0).unwrap();
    let recs = records(&batch(&meta));
    assert!(
        recs.iter()
            .any(|r| matches!(r, LogRecord::Create { name, .. } if name == "x")),
        "the create ships past the held rename: {recs:?}"
    );
    assert!(recs.iter().all(|r| !matches!(
        r,
        LogRecord::Rename { .. } | LogRecord::WriteManifest { .. }
    )));
    assert_eq!(
        meta.held_summary().transactions,
        2,
        "the seed and the rename"
    );
}

#[test]
fn the_publish_view_merges_a_shipped_sibling_into_the_held_parent() {
    let (meta, d, _broken, mut all) = seed_in_a_subdirectory();
    meta.rename(d, "broken", d, "moved").unwrap();
    meta.create(d, "x", 0o644, 0, 0).unwrap();
    meta.mkdir(d, "sub", 0o755, 0, 0).unwrap();
    meta.mkdir(ROOT_INO, "elsewhere", 0o755, 0, 0).unwrap();
    let rows = batch(&meta);
    ship(&meta, &rows, 2);
    all.extend(records(&rows));
    for name in ["x", "sub", "elsewhere"] {
        assert!(
            all.iter().any(|r| matches!(
                r,
                LogRecord::Create { name: n, .. } | LogRecord::Mkdir { name: n, .. } if n == name
            )),
            "{name} ships past the held rename"
        );
    }
    let basis = basis(&meta);
    assert!(
        matches!(basis, PublishBasis::Substituted(_)),
        "the held rename and seed are outstanding: {basis:?}"
    );
    assert_eq!(
        published_view(&meta, &basis),
        replayed(&all),
        "the publish view is the log prefix: d's times and link count carry the \
         shipped create and mkdir, and so does d's name in the root"
    );
}

/// ADR-59, the publisher's rule for an exclusive outstanding write of the
/// directory above a sibling that shipped: the sibling's create is in the
/// log, the held rename and the `utimes` of the directory behind it are not.
/// The log-prefix value of the directory's record is its value before the
/// first outstanding row plus the shipped create's merge (the `utimes`
/// writes it exclusively but sits above the create in the journal, so its
/// own before-image is not the log prefix and is not taken).
#[test]
fn the_publish_view_carries_a_shipped_sibling_under_an_outstanding_utimes_of_the_parent() {
    let (meta, d, _broken, mut all) = seed_in_a_subdirectory();
    meta.rename(d, "broken", d, "moved").unwrap();
    meta.create(d, "x", 0o644, 0, 0).unwrap();
    meta.setattr(d, None, None, None, None, None, Some(1))
        .unwrap();
    let rows = batch(&meta);
    ship(&meta, &rows, 2);
    let shipped = records(&rows);
    assert!(
        shipped
            .iter()
            .any(|r| matches!(r, LogRecord::Create { name, .. } if name == "x")),
        "x ships past the held rename: {shipped:?}"
    );
    assert!(
        shipped
            .iter()
            .all(|r| !matches!(r, LogRecord::Setattr { .. })),
        "the utimes of d waits: {shipped:?}"
    );
    all.extend(shipped);
    let basis = basis(&meta);
    let PublishBasis::Substituted(_) = &basis else {
        panic!("a view the log prefix can be built from: {basis:?}");
    };
    assert_eq!(
        published_view(&meta, &basis),
        replayed(&all),
        "d's record in the log prefix carries the shipped create and not the utimes"
    );
}

#[test]
fn an_explicit_utimes_of_the_directory_waits_behind_a_held_create_in_it() {
    let (meta, d, _broken, _) = seed_in_a_subdirectory();
    meta.rename(d, "broken", d, "moved").unwrap();
    meta.setattr(d, None, None, None, None, None, Some(1))
        .unwrap();
    let recs = records(&batch(&meta));
    assert!(
        recs.iter().all(|r| !matches!(r, LogRecord::Setattr { .. })),
        "the utimes of d is an exclusive write of what the held rename merged: {recs:?}"
    );
    assert_eq!(meta.held_summary().transactions, 3);
}

#[test]
fn a_create_of_the_renamed_away_name_waits() {
    let (meta, d, _broken, _) = seed_in_a_subdirectory();
    meta.rename(d, "broken", d, "moved").unwrap();
    meta.create(d, "broken", 0o644, 0, 0).unwrap();
    let recs = records(&batch(&meta));
    assert!(
        recs.iter()
            .all(|r| !matches!(r, LogRecord::Create { name, .. } if name == "broken")),
        "the name the held rename took away: {recs:?}"
    );
    assert_eq!(meta.held_summary().transactions, 3);
}

#[test]
fn a_drop_strands_a_later_write_of_the_lost_file_and_lists_it() {
    use constellation_meta::RowCommit;
    let (meta, broken) = node_one_with_a_seed();
    let other = ChunkHash::of(b"an overwrite");
    // An acknowledged overwrite of the damaged file, classed Group: its
    // answer may have left.
    exec_as(
        &meta,
        RowCommit::ROOT_GROUP,
        rid_of(1, 9),
        &MutateOp::SetManifest {
            ino: broken,
            base_manifest: None,
            manifest: manifest_naming(other, 5),
            size: 5,
            mtime_ns: None,
            ctime_ns: None,
        },
    );
    // What is shown before it.
    let shown = meta.changes_a_drop_takes(broken, false).unwrap();
    let dropped = meta.drop_held(broken, 1).unwrap();
    assert_eq!(
        (dropped.dropped, dropped.requeued, dropped.redone),
        (1, 1, 0)
    );
    let queue = meta.pending_replays().unwrap();
    let seed = queue.iter().find(|q| q.refused.is_some()).unwrap().rid;
    let shown: Vec<_> = shown.iter().map(|c| (c.rid.unwrap(), c.end)).collect();
    assert_eq!(
        shown,
        [
            (seed, DropEnd::GivenUp),
            (rid_of(1, 9), DropEnd::TriedAgain)
        ]
    );
    let lost: Vec<_> = dropped.acked_lost.iter().map(|(r, _)| *r).collect();
    assert_eq!(lost.len(), 2, "{dropped:?}");
    assert!(
        lost.contains(&seed) && lost.contains(&rid_of(1, 9)),
        "{lost:?}"
    );
    assert_eq!(meta.held_summary().acked_lost_total, 2);
    assert!(dropped.describe().contains("acked_lost"));
}

/// A queued replay of the damaged file's manifest that stands for a shadow
/// a delegate accepted (`gen` other than 0) is not the drop's to refuse: the
/// row is the delegate's, which re-streams it to the root or ends the
/// generation, so refusing the local copy rolls back nothing a `DropHeld`
/// can name, and listing it as lost reports a loss the log never records
/// (far-root-writes+lost-chunk seed 1051: `drop_acked_loss_unrecorded`, and
/// the delegate's row then landed). A replay of the root's own (`gen` 0) is
/// refused and listed. Fails without the `gen` test in `drop_held_apply`:
/// both are refused and listed.
#[test]
fn a_drop_leaves_a_queued_replay_of_a_delegates_shadow_alone() {
    let (meta, broken) = node_one_with_a_seed();
    let lost = ChunkHash::of(b"bytes that are gone");
    let write = MutateOp::SetManifest {
        ino: broken,
        base_manifest: None,
        manifest: manifest_naming(lost, 19),
        size: 19,
        mtime_ns: None,
        ctime_ns: None,
    };
    let tag = constellation_meta::locks::LockTag::default();
    // The root's own replay of the write, queued by an earlier deposition.
    meta.queue_replay(rid_of(1, 7), &write, &tag).unwrap();
    // A delegate's acceptance of the write that arrived after a takeover:
    // queued under the delegate's generation.
    let gen = (1u64 << 32) | 1;
    assert_eq!(
        meta.install_shadow_answered(rid_of(1, 8), 0, gen, &write, &tag, &[], (true, None))
            .unwrap(),
        ShadowInstall::QueuedBehindTakeover
    );
    let dropped = meta.drop_held(broken, 1).unwrap();
    assert_eq!(dropped.queued_dropped, 1, "{dropped:?}");
    let lost: Vec<_> = dropped.acked_lost.iter().map(|(r, _)| *r).collect();
    assert!(lost.contains(&rid_of(1, 7)), "{lost:?}");
    assert!(!lost.contains(&rid_of(1, 8)), "{lost:?}");
    assert!(!dropped.rolled_back.contains(&rid_of(1, 8)), "{dropped:?}");
    let queue = meta.pending_replays().unwrap();
    let shadow = queue
        .iter()
        .find(|q| q.rid == rid_of(1, 8))
        .unwrap_or_else(|| panic!("the delegate's shadow is not queued: {queue:?}"));
    assert!(shadow.refused.is_none(), "{shadow:?}");
    assert_eq!(shadow.gen, gen);
}

/// Seed 226 of `far-root-writes+lost-chunk-late`: a seed that is the root's
/// own re-append of a stream row of its generation (`gen != 0`, appended) is
/// never queued by the strand, but it has a real rid, the one the `DropHeld`
/// names. The apply listed it, journaled `Refused` for it and queued its
/// conflict copy under the synthetic `replay_rid_for` rid instead. Fails on
/// the parent: the synthetic rid is listed and refused, the real one is not.
#[test]
fn a_drop_names_a_reappended_seed_by_its_own_rid() {
    a_reappended_seed_drop(false);
}

/// The same with the retry of the seed's rid parked behind the row (its
/// answer certainly not given). A re-appended row carries the re-append's
/// gated class, not the rule its first answer was given under (an epoch's
/// hold, Final, Singleton: the client may have been told OK before the root
/// crashed), so the class says nothing and the loss is still listed. Fails
/// before the fix: the gated class and the parked answer left it out of
/// `acked_lost`.
#[test]
fn a_parked_reappended_seed_is_still_an_acknowledged_loss() {
    a_reappended_seed_drop(true);
}

fn a_reappended_seed_drop(parked: bool) {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_node_prefix(1).unwrap();
    meta.set_holder_epoch(1);
    let lost = ChunkHash::of(b"bytes that are gone");
    let broken = meta.create(ROOT_INO, "broken", 0o644, 0, 0).unwrap().ino;
    let rows = batch(&meta);
    ship(&meta, &rows, 1);
    let rid = rid_of(1, 23);
    let gen = (1u64 << 32) | 3;
    meta.apply_adopted_records_from(
        &[
            LogRecord::WriteManifest {
                ino: broken,
                base_manifest: None,
                manifest: manifest_naming(lost, 19),
                size: 19,
                time_ns: 11,
                mtime_ns: 11,
            },
            LogRecord::Completed { rid },
        ],
        Some(rid),
        (gen, 9),
    )
    .unwrap();
    // The stream's rows 10..18 sit above the seed, journaled: the log index
    // of the generation is at the last of them.
    meta.kv_set(&format!("deleg_log_idx:{gen}"), "18").unwrap();
    assert_eq!(meta.log_stream_idx(gen).unwrap(), 18);
    meta.note_unrecoverable_chunks(&[(lost, broken)], true)
        .unwrap();
    let decided = meta
        .drop_held_knowing(
            broken,
            1,
            false,
            None,
            &|r| parked && r == rid,
            &|_| Vec::new(),
            &Default::default(),
            true,
        )
        .unwrap();
    assert_eq!(decided.dropped, 1, "{decided:?}");
    let rows = batch(&meta);
    assert!(
        rows.iter().any(|(_, r)| matches!(
            r,
            LogRecord::DropHeld { rolled_back, .. }
                if rolled_back.iter().any(|(_, r)| *r == Some(rid))
        )),
        "the record names the seed's rid: {rows:?}"
    );
    ship(&meta, &rows, 2);
    let done = meta
        .drop_held_apply(
            broken,
            1,
            &|r| parked && r == rid,
            &|_| Vec::new(),
            &Default::default(),
            true,
        )
        .unwrap();
    // The record fills (gen, 9): the seed's strand leaves the log index where
    // the rows above it put it (it was taken back to the fill, 9).
    assert_eq!(meta.log_stream_idx(gen).unwrap(), 18, "{done:?}");
    let lost_rids: Vec<_> = done.acked_lost.iter().map(|(r, _)| *r).collect();
    assert!(lost_rids.contains(&rid), "{done:?}");
    assert!(done.rolled_back.contains(&rid), "{done:?}");
    for r in lost_rids.iter().chain(&done.rolled_back) {
        assert_eq!(
            r.incarnation & constellation_meta::LOCAL_REPLAY_FLAG,
            0,
            "a synthetic rid named: {done:?}"
        );
    }
    let journal = batch(&meta);
    assert!(
        journal
            .iter()
            .any(|(_, r)| matches!(r, LogRecord::Refused { rid: x, .. } if *x == rid)),
        "no Refused for the seed's rid: {journal:?}"
    );
}

/// A node-one root whose stream `gen` holds a re-appended seed of `broken`
/// at index 9 and real journaled rows 10..18 above it (index 18), the drop of
/// `broken` decided and its record not shipped.
fn a_decided_drop_with_rows_above_its_seed() -> (Meta, Ino, u64) {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_node_prefix(1).unwrap();
    meta.set_holder_epoch(1);
    let lost = ChunkHash::of(b"bytes that are gone");
    let broken = meta.create(ROOT_INO, "broken", 0o644, 0, 0).unwrap().ino;
    let rows = batch(&meta);
    ship(&meta, &rows, 1);
    let rid = rid_of(1, 23);
    let gen = (1u64 << 32) | 3;
    meta.apply_adopted_records_from(
        &[
            LogRecord::WriteManifest {
                ino: broken,
                base_manifest: None,
                manifest: manifest_naming(lost, 19),
                size: 19,
                time_ns: 11,
                mtime_ns: 11,
            },
            LogRecord::Completed { rid },
        ],
        Some(rid),
        (gen, 9),
    )
    .unwrap();
    for idx in 10..=18u64 {
        let r = rid_of(1, 100 + idx);
        meta.apply_adopted_records_from(&[LogRecord::Completed { rid: r }], Some(r), (gen, idx))
            .unwrap();
    }
    assert_eq!(meta.log_stream_idx(gen).unwrap(), 18);
    meta.note_unrecoverable_chunks(&[(lost, broken)], true)
        .unwrap();
    let decided = meta
        .drop_held_knowing(
            broken,
            1,
            false,
            None,
            &|_| false,
            &|_| Vec::new(),
            &Default::default(),
            true,
        )
        .unwrap();
    assert_eq!(decided.dropped, 1, "{decided:?}");
    (meta, broken, gen)
}

/// Review of fix226, M1: a strand other than the drop's apply (a deposed
/// root's) must not keep the index at a position a decided drop's record
/// fills while that record has not shipped: the plan can still be cancelled
/// and the log then never carries the position. Fails when `drop_fills_tx`
/// counts unshipped plans: the index stays at 9 (a hole).
#[test]
fn a_strand_does_not_keep_a_position_an_unshipped_drop_may_never_fill() {
    let (meta, broken, gen) = a_decided_drop_with_rows_above_its_seed();
    let stranded = meta.strand_deposed(2).unwrap();
    assert!(stranded.any());
    meta.drop_held_cancel(broken).unwrap();
    let idx = meta.log_stream_idx(gen).unwrap();
    assert!(
        idx <= 8,
        "the index claims a position the log never carries: {idx}"
    );
}

/// Review of fix226, S1: after the apply of a shipped drop (the index stays
/// at 18, the record fills 9), a later strand of the real journaled rows
/// above the seed (a deposed root's) takes the index back to the fill, 9
/// (its marker), not below it.
#[test]
fn a_strand_of_the_rows_above_an_applied_seed_stops_at_its_fill() {
    let (meta, broken, gen) = a_decided_drop_with_rows_above_its_seed();
    // Only the drop's record ships: the rows above the seed stay journaled.
    let rows: Vec<_> = batch(&meta)
        .into_iter()
        .filter(|(_, r)| matches!(r, LogRecord::DropHeld { .. }))
        .collect();
    assert_eq!(rows.len(), 1, "{rows:?}");
    ship(&meta, &rows, 2);
    meta.drop_held_apply(
        broken,
        1,
        &|_| false,
        &|_| Vec::new(),
        &Default::default(),
        true,
    )
    .unwrap();
    assert_eq!(meta.log_stream_idx(gen).unwrap(), 18);
    let stranded = meta.strand_deposed(2).unwrap();
    assert!(stranded.any());
    assert_eq!(meta.log_stream_idx(gen).unwrap(), 9);
}

/// Final review of ADR-59 part B, SHOULD 1 and 2: a queued replay the drop
/// leaves alone (a delegate's shadow) is counted and warned of
/// (`queued_kept`), and it keeps the chunk's pending row and poison mark, as
/// an op in flight does: the delegate's row, or the replay once the
/// generation ends, names the lost chunk and must be held at once, not
/// after the next upload pass re-marks it. Fails on the parent: no
/// `queued_kept` count, and the marks went with the drop.
#[test]
fn a_queued_shadow_the_drop_leaves_alone_keeps_the_chunks_marks() {
    let (meta, broken) = node_one_with_a_seed();
    let lost = ChunkHash::of(b"bytes that are gone");
    let write = MutateOp::SetManifest {
        ino: broken,
        base_manifest: None,
        manifest: manifest_naming(lost, 19),
        size: 19,
        mtime_ns: None,
        ctime_ns: None,
    };
    let tag = constellation_meta::locks::LockTag::default();
    let gen = (1u64 << 32) | 1;
    assert_eq!(
        meta.install_shadow_answered(rid_of(1, 8), 0, gen, &write, &tag, &[], (true, None))
            .unwrap(),
        ShadowInstall::QueuedBehindTakeover
    );
    let dropped = meta.drop_held(broken, 1).unwrap();
    assert_eq!(dropped.dropped, 1, "{dropped:?}");
    assert_eq!(dropped.queued_kept, 1, "{dropped:?}");
    assert_eq!(dropped.kept_pending, vec![lost], "{dropped:?}");
    assert_eq!(
        meta.unrecoverable_chunks().unwrap(),
        vec![(lost, broken)],
        "the chunk's mark went with the drop"
    );
}

/// Final review of ADR-59 part B, SHOULD 3: a drop with no journaled seed
/// left (an earlier drop kept the chunk's marks for an op that still named
/// it) that refuses a replay of the damaged manifest an earlier deposition
/// queued here decides it in the log (D1): a `DropHeld` names the rid (no
/// transaction: `DropHeld::queued`), and the refusal waits for the
/// apply. Before, the seedless path applied at once with no record: the
/// rid was refused and listed lost while nothing in the log named it
/// (`drop_acked_loss_unrecorded`, the shape of seed 1051). Fails on the
/// parent: the decision is not pending and the journal carries no record.
#[test]
fn a_seedless_drop_names_the_queued_replays_it_refuses() {
    let (meta, broken) = node_one_with_a_seed();
    let lost = ChunkHash::of(b"bytes that are gone");
    let sessions = Default::default();
    // An op in flight still names the chunk: the first drop strands the seed
    // and keeps the marks.
    let first = meta
        .drop_held_knowing_now(
            broken,
            1,
            false,
            &|_| false,
            &|_| vec![rid_of(3, 1)],
            &sessions,
            true,
        )
        .unwrap();
    assert_eq!(first.dropped, 1, "{first:?}");
    assert_eq!(first.kept_pending, vec![lost], "{first:?}");
    let rows = batch(&meta);
    ship(&meta, &rows, 2);
    // The root's own replay of a write of the file, queued by a deposition.
    let write = MutateOp::SetManifest {
        ino: broken,
        base_manifest: None,
        manifest: manifest_naming(lost, 19),
        size: 19,
        mtime_ns: None,
        ctime_ns: None,
    };
    meta.queue_replay(rid_of(1, 7), &write, &Default::default())
        .unwrap();
    let decided = meta
        .drop_held_knowing(
            broken,
            2,
            false,
            None,
            &|_| false,
            &|_| Vec::new(),
            &sessions,
            true,
        )
        .unwrap();
    assert!(decided.pending.is_some(), "{decided:?}");
    let rows = batch(&meta);
    let named: Vec<_> = rows
        .iter()
        .filter_map(|(_, rec)| match rec {
            LogRecord::DropHeld {
                rolled_back,
                queued,
                ..
            } => Some((rolled_back.clone(), queued.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(named, vec![(Vec::new(), vec![rid_of(1, 7)])]);
    // Not refused before the log carries the record.
    let queued = meta.pending_replays().unwrap();
    assert!(
        queued
            .iter()
            .any(|q| q.rid == rid_of(1, 7) && q.refused.is_none()),
        "{queued:?}"
    );
    ship(&meta, &rows, 3);
    let applied = meta
        .drop_held_apply(broken, 2, &|_| false, &|_| Vec::new(), &sessions, true)
        .unwrap();
    assert_eq!(applied.queued_dropped, 1, "{applied:?}");
    assert!(applied.refused.contains(&rid_of(1, 7)), "{applied:?}");
    assert!(meta.unrecoverable_chunks().unwrap().is_empty());
}

/// A row classed for the archive alone is no proof its answer never left:
/// a configuration that formed after it was journaled (an epoch's hold) can
/// release the answer before the row ships (flex-crash+durability seed
/// 26). Only an answer the core still holds parked has certainly not left.
#[test]
fn a_drop_lists_an_archive_classed_row_unless_its_answer_is_known_parked() {
    use constellation_meta::RowCommit;
    let (meta, broken) = node_one_with_a_seed();
    let other = ChunkHash::of(b"an overwrite");
    let overwrite = MutateOp::SetManifest {
        ino: broken,
        base_manifest: None,
        manifest: manifest_naming(other, 5),
        size: 5,
        mtime_ns: None,
        ctime_ns: None,
    };
    exec_as(&meta, RowCommit::ARCHIVE, rid_of(1, 9), &overwrite);
    // The core knows nothing of it being parked: its answer may have left.
    let dropped = meta.drop_held(broken, 1).unwrap();
    let lost: Vec<_> = dropped.acked_lost.iter().map(|(r, _)| *r).collect();
    assert!(lost.contains(&rid_of(1, 9)), "{dropped:?}");

    // The same with the core holding the answer parked: not listed.
    let (meta, broken) = node_one_with_a_seed();
    let overwrite = MutateOp::SetManifest {
        ino: broken,
        base_manifest: None,
        manifest: manifest_naming(other, 5),
        size: 5,
        mtime_ns: None,
        ctime_ns: None,
    };
    exec_as(&meta, RowCommit::ARCHIVE, rid_of(1, 9), &overwrite);
    let parked = |rid| rid == rid_of(1, 9);
    let dropped = meta
        .drop_held_knowing_now(
            broken,
            1,
            false,
            &parked,
            &|_| Vec::new(),
            &constellation_meta::LiveSessions::default(),
            true,
        )
        .unwrap();
    let lost: Vec<_> = dropped.acked_lost.iter().map(|(r, _)| *r).collect();
    assert!(!lost.contains(&rid_of(1, 9)), "{dropped:?}");
}

// ---------------------------------------------------------------------
// ADR-59 part B (D1, D2): the ship plan holds what a drop names or retired.
// ---------------------------------------------------------------------

fn whether_shipped_manifest(rows: &[(u64, LogRecord)]) -> bool {
    rows.iter()
        .any(|(_, r)| matches!(r, LogRecord::WriteManifest { .. }))
}

/// P1 (ii): from the decision until the apply, the rows the record names stay
/// held in the dropper's journal whatever else clears their poison marks (a
/// clean upload pass replaces the whole mark set). Before: the marks were the
/// only thing holding them, and the seed shipped.
#[test]
fn a_transaction_a_decided_drop_names_stays_held_when_the_marks_clear() {
    let (meta, broken) = node_one_with_a_seed();
    let decided = meta
        .drop_held_knowing(
            broken,
            1,
            false,
            None,
            &|_| false,
            &|_| Vec::new(),
            &Default::default(),
            true,
        )
        .unwrap();
    assert!(decided.pending.is_some());
    // A full upload pass that finds nothing missing, and the chunk's pending
    // row gone (it was uploaded after all): nothing but the record holds the
    // seed back.
    meta.note_unrecoverable_chunks(&[], true).unwrap();
    meta.cancel_pending_upload(&ChunkHash::of(b"bytes that are gone"), broken)
        .unwrap();
    let rows = batch(&meta);
    assert!(
        !whether_shipped_manifest(&rows),
        "the named seed ships: {rows:?}"
    );
    assert!(
        rows.iter()
            .any(|(_, r)| matches!(r, LogRecord::DropHeld { .. })),
        "the record itself ships"
    );
    // Held, not skipped: the status sees it.
    assert_eq!(meta.held_summary().transactions, 1);
    ship(&meta, &rows, 2);
    // The record is in the log: the identity is retired, still held.
    assert!(!whether_shipped_manifest(&batch(&meta)));
    let done = meta
        .drop_held_apply(
            broken,
            1,
            &|_| false,
            &|_| Vec::new(),
            &Default::default(),
            true,
        )
        .unwrap();
    assert_eq!(done.dropped, 1, "{done:?}");
    assert_eq!(done.leftovers, 0);
    assert!(!whether_shipped_manifest(&batch(&meta)));
    assert!(meta
        .journal_txs_from(0, usize::MAX)
        .unwrap()
        .iter()
        .all(|t| !t
            .records
            .iter()
            .any(|r| matches!(r, LogRecord::WriteManifest { .. }))));
}

/// P1 (i), 186's shape: a successor re-shipped its predecessor's rows under
/// `TailOf`, one of them a seed; the drop of it is decided, shipped and
/// applied. After the apply no journal transaction carries the retired
/// identity and the next plan ships nothing of it.
#[test]
fn a_drop_of_a_re_shipped_tail_row_leaves_nothing_of_its_identity_to_ship() {
    use constellation_meta::{BackupTx, StrandArgs, TailArgs};
    let meta = Meta::open_in_memory().unwrap();
    meta.set_node_prefix(2).unwrap();
    meta.set_holder_epoch(2);
    let lost = ChunkHash::of(b"bytes that are gone");
    let file = (1u64 << 40) | 7;
    let tail = vec![
        BackupTx {
            first: 1,
            last: 2,
            records: vec![
                LogRecord::Create {
                    parent: ROOT_INO,
                    name: "seed".into(),
                    ino: file,
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                    time_ns: 10,
                },
                LogRecord::Completed { rid: rid_of(3, 1) },
            ],
            origin: (0, 0),
        },
        BackupTx {
            first: 3,
            last: 4,
            records: vec![
                LogRecord::WriteManifest {
                    ino: file,
                    base_manifest: None,
                    manifest: manifest_naming(lost, 19),
                    size: 19,
                    time_ns: 11,
                    mtime_ns: 11,
                },
                LogRecord::Completed { rid: rid_of(3, 2) },
            ],
            origin: (0, 0),
        },
        // A later truncate of the file: it needs the lost content, so the
        // drop rolls it back and its rid is redone.
        BackupTx {
            first: 5,
            last: 6,
            records: vec![
                LogRecord::Setattr {
                    ino: file,
                    mode: None,
                    uid: None,
                    gid: None,
                    size: Some(5),
                    atime_ns: None,
                    mtime_ns: None,
                    time_ns: 12,
                },
                LogRecord::Completed { rid: rid_of(3, 3) },
            ],
            origin: (0, 0),
        },
    ];
    meta.backup_append(1, &tail).unwrap();
    let proof = Default::default();
    let carried = Default::default();
    meta.reship_at_takeover(
        Some(StrandArgs {
            epoch: 2,
            own_gens: &[],
            abandoned: None,
            carried: &carried,
            proof: &proof,
            marker: &[],
            own_lost_from: &Default::default(),
            reappend_version: 0,
        }),
        Some(TailArgs {
            epoch: 1,
            through: 6,
            config_version: 3,
            class: None,
        }),
    )
    .unwrap();
    meta.note_unrecoverable_chunks(&[(lost, file)], true)
        .unwrap();
    let carries = |meta: &Meta| -> usize {
        meta.journal_txs_from(0, usize::MAX)
            .unwrap()
            .iter()
            .filter(|t| {
                matches!(t.records.first(), Some(LogRecord::TailOf { epoch: 1, jseq, .. }) if *jseq == 3 || *jseq == 5)
            })
            .count()
    };
    assert_eq!(carries(&meta), 2, "the re-shipped rows are journaled");
    let decided = meta
        .drop_held_knowing(
            file,
            1,
            false,
            None,
            &|_| false,
            &|_| Vec::new(),
            &Default::default(),
            true,
        )
        .unwrap();
    assert_eq!(decided.dropped, 1, "{decided:?}");
    let rows = batch(&meta);
    assert!(rows
        .iter()
        .any(|(_, r)| matches!(r, LogRecord::DropHeld { .. })));
    assert!(!whether_shipped_manifest(&rows), "{rows:?}");
    ship(&meta, &rows, 2);
    assert!(meta.number_dropped_for_tests(1, 3) && meta.number_dropped_for_tests(1, 5));
    let done = meta
        .drop_held_apply(
            file,
            1,
            &|_| false,
            &|_| Vec::new(),
            &Default::default(),
            true,
        )
        .unwrap();
    assert_eq!(done.leftovers, 0, "{done:?}");
    assert_eq!(done.requeued, 1, "{done:?}");
    assert_eq!(carries(&meta), 0, "the retired identity left the journal");
    let next = batch(&meta);
    assert!(!whether_shipped_manifest(&next), "{next:?}");
    assert!(next
        .iter()
        .all(|(_, r)| !matches!(r, LogRecord::TailOf { epoch: 1, .. })));
    // The rolled-back truncate is redone by its rid. The redo is a fresh
    // execution: it does not journal the identity the record retired (and
    // the plan, which holds what is retired, ships it).
    let queued = meta.pending_replays().unwrap();
    let redo = queued
        .iter()
        .find(|q| q.rid == rid_of(3, 3))
        .expect("the truncate is queued for replay by its rid");
    {
        let _class = constellation_meta::PendingClass::set(constellation_meta::RowCommit::LONE);
        constellation_meta::execute_mutate(&meta, &redo.op, Some(redo.rid)).unwrap();
    }
    assert_eq!(carries(&meta), 0, "the redo carries no retired identity");
    let redone = batch(&meta);
    assert!(
        redone
            .iter()
            .any(|(_, r)| matches!(r, LogRecord::Setattr { size: Some(5), .. })),
        "the redo ships: {redone:?}"
    );
}

/// ADR-59 part B (D2), review F5: a replay of a re-shipped row (its records led
/// by the `TailOf` of the first journaling) that runs after the log retired
/// that identity is a fresh execution. Before: it journaled the retired
/// identity, which the ship plan holds for good (nothing names it, nothing
/// strands it): it never shipped.
#[test]
fn a_replay_of_a_re_shipped_row_whose_identity_was_retired_journals_without_it() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_node_prefix(2).unwrap();
    meta.apply_segment_rows(
        1,
        1,
        0,
        &[9],
        &[(0, 0)],
        &[LogRecord::DropHeld {
            ino: 9,
            chunks: Vec::new(),
            rolled_back: vec![((1, 3), None)],
            fills: Vec::new(),
            queued: Vec::new(),
        }],
        &Default::default(),
    )
    .unwrap();
    assert!(meta.number_dropped_for_tests(1, 3));
    meta.set_holder_epoch(2);
    meta.apply_records_journaled(&[
        LogRecord::TailOf {
            epoch: 1,
            jseq: 3,
            last: 3,
        },
        LogRecord::Create {
            parent: ROOT_INO,
            name: "redo".into(),
            ino: (1 << 40) | 5,
            mode: 0o644,
            uid: 0,
            gid: 0,
            time_ns: 10,
        },
    ])
    .unwrap();
    assert!(meta
        .journal_txs_from(0, usize::MAX)
        .unwrap()
        .iter()
        .all(|t| !matches!(t.records.first(), Some(LogRecord::TailOf { .. }))));
    let rows = batch(&meta);
    assert!(
        rows.iter()
            .any(|(_, r)| matches!(r, LogRecord::Create { .. })),
        "the redo ships: {rows:?}"
    );
}

/// The exclusion of the ops the drop rolled back holds only while the node
/// is the sequencer (it replaces the pre-ADR-59-part-B pin of the same
/// property, `exclude_rolled_back: false`). A dropper applying its record
/// without the lease journals no refusal, so the op's retry by rid reaches
/// the successor with no outcome of it and names its chunk like any other op:
/// the chunk's pending row and mark stay held. Fail before: the apply
/// excluded the rolled-back op whatever the lease, and removed the row.
#[test]
fn an_op_the_drop_rolled_back_keeps_its_chunk_when_the_apply_has_no_lease() {
    use constellation_meta::RowCommit;
    let lost = ChunkHash::of(b"bytes that are gone");
    for (sequencer, kept) in [(true, false), (false, true)] {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_node_prefix(1).unwrap();
        meta.set_holder_epoch(1);
        let file = meta.create(ROOT_INO, "file", 0o644, 0, 0).unwrap().ino;
        let rows = batch(&meta);
        ship(&meta, &rows, 1);
        meta.add_pending_upload(&lost, file).unwrap();
        let seed = rid_of(1, 9);
        exec_as(
            &meta,
            RowCommit::LONE,
            seed,
            &MutateOp::SetManifest {
                ino: file,
                base_manifest: None,
                manifest: manifest_naming(lost, 19),
                size: 19,
                mtime_ns: None,
                ctime_ns: None,
            },
        );
        meta.note_unrecoverable_chunks(&[(lost, file)], true)
            .unwrap();
        let sessions = constellation_meta::LiveSessions::default();
        let decided = meta
            .drop_held_knowing(
                file,
                1,
                false,
                None,
                &|_| false,
                &|_| vec![seed],
                &sessions,
                true,
            )
            .unwrap();
        assert!(decided.pending.is_some(), "{decided:?}");
        let dropped = meta
            .drop_held_apply(file, 1, &|_| false, &|_| vec![seed], &sessions, sequencer)
            .unwrap();
        assert_eq!(dropped.rolled_back, vec![seed], "{dropped:?}");
        assert_eq!(!dropped.kept_pending.is_empty(), kept, "{dropped:?}");
        assert_eq!(dropped.pending_removed, usize::from(!kept), "{dropped:?}");
        assert_eq!(dropped.deposed, !sequencer);
    }
}

/// ADR-59 D1 (lcres review SHOULD-6): a deferred row that is a live stream's
/// row the root appended is that stream holder's to drop, `--remote`
/// included. The root's remote form is refused for it ("run it on that
/// stream's holder"), so that the root and the holder cannot both decide one
/// inode's drop, each with a record of its own. Fails on the parent: the root
/// decides the drop.
#[test]
fn the_roots_remote_drop_of_a_live_streams_appended_row_is_refused() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    let dir = meta.mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap().ino;
    let file = meta.create(dir, "f", 0o644, 0, 0).unwrap().ino;
    let gen = (1u64 << 32) | 1;
    meta.apply_segment(
        1,
        1,
        &[LogRecord::delegate_one(
            2,
            gen,
            dir,
            constellation_meta::SubtreeKind::Sticky,
        )],
        &TouchSet::default(),
    )
    .unwrap();
    let away = ChunkHash::of(b"only on the node that lost it");
    meta.enroll_remote_chunks(file, &[away], 7).unwrap();
    meta.apply_delegate_tx(
        &[LogRecord::WriteManifest {
            ino: file,
            base_manifest: None,
            manifest: manifest_naming(away, 19),
            size: 19,
            time_ns: 1,
            mtime_ns: 1,
        }],
        None,
        gen,
        1,
        constellation_meta::Position::ZERO,
    )
    .unwrap();
    let err = meta.drop_held_remote(file, 1).unwrap_err().to_string();
    assert!(err.contains("live delegation stream"), "{err}");
    assert_eq!(
        meta.remote_chunks().unwrap().len(),
        1,
        "nothing was marked or dropped"
    );
}

/// ADR-58 C5 / FX-3: a node 1 root with `f1` (its manifest names a lost
/// chunk: the seed A), a size change of it (B, a dependent the drop rolls
/// back), a rename of it (C, held by taint, redone in place), a new file under
/// the renamed name (D, held through C only) and `f2`, whose own chunk is lost
/// too (E, another drop's). Their rids, in that order.
fn five_rows_behind_two_lost_chunks() -> (Meta, Ino, [constellation_meta::Rid; 5]) {
    use constellation_meta::RowCommit;
    let meta = Meta::open_in_memory().unwrap();
    meta.set_node_prefix(1).unwrap();
    meta.set_holder_epoch(1);
    let f1 = meta.create(ROOT_INO, "f1", 0o644, 0, 0).unwrap().ino;
    let f2 = meta.create(ROOT_INO, "f2", 0o644, 0, 0).unwrap().ino;
    let rows = batch(&meta);
    ship(&meta, &rows, 1);
    let (lost1, lost2) = (ChunkHash::of(b"gone one"), ChunkHash::of(b"gone two"));
    meta.add_pending_upload(&lost1, f1).unwrap();
    meta.add_pending_upload(&lost2, f2).unwrap();
    let rids = [
        rid_of(1, 11),
        rid_of(1, 12),
        rid_of(1, 13),
        rid_of(1, 14),
        rid_of(1, 15),
    ];
    let set_manifest = |ino: Ino, hash: ChunkHash| MutateOp::SetManifest {
        ino,
        base_manifest: None,
        manifest: manifest_naming(hash, 19),
        size: 19,
        mtime_ns: None,
        ctime_ns: None,
    };
    exec_as(&meta, RowCommit::LONE, rids[0], &set_manifest(f1, lost1));
    exec_as(&meta, RowCommit::LONE, rids[1], &truncate(f1, 3));
    let rename = MutateOp::Rename {
        parent: ROOT_INO,
        name: "f1".into(),
        new_parent: ROOT_INO,
        new_name: "f1b".into(),
        noreplace: false,
    };
    exec_as(&meta, RowCommit::LONE, rids[2], &rename);
    let create = MutateOp::Create {
        parent: ROOT_INO,
        name: "f1".into(),
        ino: meta.allocate_ino(ROOT_INO).unwrap(),
        mode: 0o644,
        uid: 0,
        gid: 0,
    };
    exec_as(&meta, RowCommit::LONE, rids[3], &create);
    exec_as(&meta, RowCommit::LONE, rids[4], &set_manifest(f2, lost2));
    meta.note_unrecoverable_chunks(&[(lost1, f1), (lost2, f2)], true)
        .unwrap();
    (meta, f1, rids)
}

fn decide(meta: &Meta, ino: Ino) {
    let decided = meta
        .drop_held_knowing(
            ino,
            1,
            false,
            None,
            &|_| false,
            &|_| Vec::new(),
            &Default::default(),
            true,
        )
        .unwrap();
    assert!(decided.pending.is_some(), "{decided:?}");
}

/// What the last ship round says of each rid: behind a lost chunk, and
/// released by a decided drop.
fn words(meta: &Meta, rids: &[constellation_meta::Rid]) -> Vec<(bool, bool)> {
    rids.iter()
        .map(|r| {
            (
                meta.rid_behind_lost_chunk(*r),
                meta.rid_released_by_decided_drop(*r),
            )
        })
        .collect()
}

/// A drop decided and not yet applied releases the rows it names (A, B) and
/// those held only through them (C, D), not E, whose own chunk another drop
/// has to cure; `rid_behind_lost_chunk`, which the oracle reads, never
/// changes. The record's ship does not end the word (the plan key lives until
/// the apply), the apply empties the summary, and a cancel takes the word
/// back at once.
#[test]
fn a_decided_drop_releases_its_rows_and_their_dependents_only() {
    let (meta, f1, rids) = five_rows_behind_two_lost_chunks();
    batch(&meta);
    assert_eq!(
        words(&meta, &rids),
        vec![(true, false); 5],
        "{:?}",
        meta.held_summary()
    );
    decide(&meta, f1);
    // The summary is the last round's: the decision is not in it yet.
    assert_eq!(words(&meta, &rids), vec![(true, false); 5]);
    let rows = batch(&meta);
    assert_eq!(
        words(&meta, &rids),
        vec![
            (true, true),
            (true, true),
            (true, true),
            (true, true),
            (true, false)
        ],
        "{:?}",
        meta.held_summary()
    );
    // The record ships (its row is acknowledged), the apply has not run: the
    // plan key is read, not `Named` (which lists unshipped records only).
    let record: Vec<_> = rows
        .into_iter()
        .filter(|(_, r)| matches!(r, LogRecord::DropHeld { .. }))
        .collect();
    assert_eq!(record.len(), 1, "{record:?}");
    ship(&meta, &record, 2);
    batch(&meta);
    assert_eq!(
        words(&meta, &rids),
        vec![
            (true, true),
            (true, true),
            (true, true),
            (true, true),
            (true, false)
        ],
        "after the record's ship: {:?}",
        meta.held_summary()
    );
    meta.drop_held_apply(
        f1,
        1,
        &|_| false,
        &|_| Vec::new(),
        &Default::default(),
        true,
    )
    .unwrap();
    assert_eq!(meta.held_summary().transactions, 0);
    assert!(rids.iter().all(|r| !meta.rid_released_by_decided_drop(*r)));
}

/// ... and a cancelled drop takes the word back at once (a deposed dropper
/// may never plan again), before and after the next ship round.
#[test]
fn a_cancelled_drop_takes_its_release_back() {
    let (meta, f1, rids) = five_rows_behind_two_lost_chunks();
    batch(&meta);
    decide(&meta, f1);
    batch(&meta);
    assert!(meta.rid_released_by_decided_drop(rids[2]), "decided");
    meta.drop_held_cancel(f1).unwrap();
    assert_eq!(
        words(&meta, &rids),
        vec![(true, false); 5],
        "at once, before any round"
    );
    batch(&meta);
    assert_eq!(
        words(&meta, &rids),
        vec![(true, false); 5],
        "{:?}",
        meta.held_summary()
    );
}
