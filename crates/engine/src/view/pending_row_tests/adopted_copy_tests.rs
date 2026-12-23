//! This node has a copy of a chunk that only another node was to upload, and
//! that node is gone before its PUT. The copy may be the last one: as long as
//! a row here needs the chunk and nobody has seen it in S3, it stays in the
//! cache, and this node uploads it.
//!
//! The three tests with a small file's row (it names its chunks itself) passed
//! before ADR-113 as well: they are here so that it stays so.

use super::*;
use constellation_fs_core::Manifest;
use constellation_meta::store::ship_gate::ShipGate;
use constellation_meta::{execute_mutate, LogRecord, MutateOp, Rid};
use object_store::ObjectStoreExt;

const BYTES: &[u8] = b"written on a node that is gone";

/// How the row comes to this node.
#[derive(Clone, Copy, Debug)]
enum Row {
    /// The writer forwarded its close and named the chunk as still pending.
    Forwarded,
    /// From the backup of the writer, which was the root.
    Adopted,
}

/// A one-chunk file; `spilled`: its chunk list is an object of its own.
/// Returns the manifest and the list.
fn manifest(spilled: bool) -> (Vec<u8>, Option<Vec<u8>>) {
    let inline = if spilled { 0 } else { usize::MAX };
    let len = BYTES.len() as u64;
    let (manifest, blob) = Manifest::from_chunks(
        CHUNK,
        len,
        vec![ChunkHash::of(BYTES)],
        inline,
        ChunkHash::of,
    );
    assert_eq!(blob.is_some(), spilled);
    (manifest.encode(), blob)
}

fn row_arrives(e: &Env, how: Row, manifest: Vec<u8>) -> Ino {
    let ino = e.meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
    let size = BYTES.len() as u64;
    let rid = Rid {
        node: 2,
        incarnation: 1,
        seq: 1,
    };
    match how {
        Row::Forwarded => {
            e.meta
                .enroll_remote_chunks(ino, &[ChunkHash::of(BYTES)], 2)
                .unwrap();
            let op = MutateOp::SetManifest {
                ino,
                base_manifest: None,
                manifest,
                size,
                mtime_ns: None,
                ctime_ns: None,
            };
            execute_mutate(&e.meta, &op, Some(rid)).unwrap();
        }
        Row::Adopted => {
            let now = constellation_fs_core::types::now_ns();
            let record = LogRecord::WriteManifest {
                ino,
                base_manifest: None,
                manifest,
                size,
                time_ns: now,
                mtime_ns: now,
            };
            e.meta.apply_adopted_records(&[record], Some(rid)).unwrap();
        }
    }
    ino
}

/// As a fetch from the writer leaves it.
fn copy_arrives(cache: &DiskCache) {
    cache
        .insert(&ChunkHash::of(BYTES), BYTES, ChunkState::Clean)
        .unwrap();
}

/// A round of the node: the uploads, then what may ship is chosen.
fn round(e: &Env, cache: &DiskCache) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let upload = crate::upload::UploadRuntime::for_test(true);
    let raw = CompressionSetting::RAW;
    // (S3 may be away.)
    let _ = rt.block_on(crate::upload::upload_dirty_chunks_report(
        cache, &e.meta, &e.store, raw, &upload, None, None,
    ));
    e.meta.take_journal_grouped(100).unwrap();
}

/// The first step of a round: it reads the chunk lists, and uploads nothing.
fn read_lists(e: &Env, cache: &DiskCache) {
    let read = crate::upload::expand_adopted_spills(cache, &e.meta, &e.store, None);
    e.rt.block_on(read).unwrap();
}

/// Take everything from `cache` that may go. The chunk is still there, a round
/// puts it into S3, and then it may go too.
fn assert_kept_until_in_s3(e: &Env, cache: &Arc<DiskCache>) {
    let hash = ChunkHash::of(BYTES);
    assert!(!e.in_s3(&hash));
    cache.prune_to(0).unwrap();
    assert!(cache.contains(&hash), "the last copy was evicted");
    // (A list is read in one round, its chunks go up in the same or the next.)
    for _ in 0..2 {
        round(e, cache);
        cache.prune_to(0).unwrap();
        assert!(
            cache.contains(&hash) || e.in_s3(&hash),
            "evicted before S3 had it"
        );
    }
    assert!(e.in_s3(&hash));
    assert!(e.meta.unrecoverable_chunks().unwrap().is_empty());
}

/// The next process, up to its first round: nothing in memory is left of the
/// first. Returns its cache.
fn restarted(e: &Env) -> Arc<DiskCache> {
    let cache = Arc::new(DiskCache::open(e._dir.path().join("cache"), 1 << 30).unwrap());
    crate::upload::restore_pending_dirty(&cache, &e.meta).unwrap();
    let nudge = Box::new(|| {});
    crate::ship_gate::install(&e.meta, cache.clone(), e.store.clone(), None, nudge);
    cache
}

/// The row of a large file arrives. Its chunk list is in S3 and not here; its
/// chunk is here and not in S3.
fn list_only_in_s3(e: &Env, how: Row) {
    copy_arrives(&e.cache);
    let (manifest, list) = manifest(true);
    let (list, raw) = (list.unwrap(), CompressionSetting::RAW);
    let blob = ChunkHash::of(&list);
    e.rt.block_on(e.store.put_chunk(&blob, &list, raw)).unwrap();
    row_arrives(e, how, manifest);
}

#[test]
fn a_copy_that_was_here_before_the_row_stays() {
    for how in [Row::Forwarded, Row::Adopted] {
        let e = env();
        copy_arrives(&e.cache);
        row_arrives(&e, how, manifest(false).0);
        assert_kept_until_in_s3(&e, &e.cache);
    }
}

#[test]
fn a_copy_that_comes_after_the_row_stays() {
    for how in [Row::Forwarded, Row::Adopted] {
        let e = env();
        row_arrives(&e, how, manifest(false).0);
        copy_arrives(&e.cache);
        assert_kept_until_in_s3(&e, &e.cache);
    }
}

#[test]
fn the_copy_stays_across_a_restart() {
    for how in [Row::Forwarded, Row::Adopted] {
        let e = env();
        copy_arrives(&e.cache);
        row_arrives(&e, how, manifest(false).0);
        let cache = restarted(&e);
        assert_kept_until_in_s3(&e, &cache);
    }
}

#[test]
fn a_copy_named_by_a_list_that_is_not_here_stays() {
    let e = env();
    list_only_in_s3(&e, Row::Adopted);
    assert_kept_until_in_s3(&e, &e.cache);
}

#[test]
fn a_copy_named_by_a_forwarded_list_that_is_not_here_stays() {
    let e = env();
    list_only_in_s3(&e, Row::Forwarded);
    assert_kept_until_in_s3(&e, &e.cache);
}

#[test]
fn a_copy_named_by_a_list_that_is_not_here_stays_across_a_restart() {
    for how in [Row::Forwarded, Row::Adopted] {
        let e = env();
        list_only_in_s3(&e, how);
        let cache = restarted(&e);
        assert_kept_until_in_s3(&e, &cache);
    }
}

/// The pressure comes only after the round that read the list, while no PUT gets
/// through.
#[test]
fn a_copy_named_by_a_list_read_later_stays() {
    let e = env();
    copy_arrives(&e.cache);
    let (manifest, list) = manifest(true);
    let blob = ChunkHash::of(list.as_ref().unwrap());
    let ino = row_arrives(&e, Row::Adopted, manifest);
    // What the round does once it has the list, before any upload.
    let chunks = vec![ChunkHash::of(BYTES)];
    e.meta
        .expand_adopted_spill(ino, &blob, &chunks, false)
        .unwrap();
    e.gate.list_read(&blob, chunks);
    e.meta.hold_listed().unwrap();
    e.cache
        .insert(&blob, list.as_ref().unwrap(), ChunkState::Clean)
        .unwrap();
    assert_kept_until_in_s3(&e, &e.cache);
}

/// The pass after a restart reads the list, the node goes down before anything
/// is uploaded, and S3 is away at the next start.
#[test]
fn a_copy_named_by_a_list_read_after_a_restart_stays_across_the_next() {
    use crate::upload::pending_upload_tests::{FailingStore, PutFailure};
    let bucket = FailingStore::new();
    let e = env_of(ChunkStore::new(bucket.clone()), CHUNK, 1 << 30, 1 << 30);
    list_only_in_s3(&e, Row::Adopted);
    let cache = restarted(&e);
    read_lists(&e, &cache);
    bucket.set_get_failure(PutFailure::Unreachable);
    bucket.set_fail_puts(true);
    let cache = restarted(&e);
    for _ in 0..2 {
        cache.prune_to(0).unwrap();
        assert!(cache.contains(&ChunkHash::of(BYTES)), "evicted");
        round(&e, &cache);
    }
    bucket.set_get_failure(PutFailure::None);
    bucket.set_fail_puts(false);
    assert_kept_until_in_s3(&e, &cache);
}

/// The list is in S3, but it can't be read: whoever asks what is left to upload
/// hears of it, whatever a `HEAD` says.
#[test]
fn an_unread_list_is_pending_although_s3_has_it() {
    use crate::upload::pending_upload_tests::{FailingStore, PutFailure};
    let bucket = FailingStore::new();
    let e = env_of(ChunkStore::new(bucket.clone()), CHUNK, 1 << 30, 1 << 30);
    list_only_in_s3(&e, Row::Adopted);
    bucket.set_get_failure(PutFailure::Unreachable);
    for _ in 0..2 {
        round(&e, &e.cache);
        assert_eq!(e.meta.pending_upload_count().unwrap(), 1);
    }
    // Nor does it help that the writer reports the list.
    let (ino, blob) = e.meta.adopted_spills().unwrap()[0];
    e.meta.enroll_remote_chunks(ino, &[blob], 2).unwrap();
    // (It waits for the writer no more: somebody has to read it now.)
    assert_eq!(e.meta.ack_remote_chunks(&[blob]).unwrap(), [(blob, ino)]);
    assert_eq!(e.meta.pending_upload_count().unwrap(), 1);

    bucket.set_get_failure(PutFailure::None);
    for _ in 0..2 {
        round(&e, &e.cache);
    }
    assert!(e.in_s3(&ChunkHash::of(BYTES)));
    assert_eq!(e.meta.pending_upload_count().unwrap(), 0);
}

/// The writer still has the list to upload, and will report it: it is awaited,
/// as its chunks are, and asked for no more often than they are. After the report
/// nobody else brings it: then it's unread.
#[test]
fn a_list_that_its_writer_still_uploads_is_awaited() {
    let bucket = crate::upload::pending_upload_tests::FailingStore::new();
    let e = env_of(ChunkStore::new(bucket.clone()), CHUNK, 1 << 30, 1 << 30);
    let (manifest, list) = manifest(true);
    let blob = ChunkHash::of(&list.unwrap());
    let ino = row_arrives(&e, Row::Adopted, manifest);
    e.meta.enroll_remote_chunks(ino, &[blob], 2).unwrap();
    let upload = crate::upload::UploadRuntime::for_test(true);
    let pass = |only| {
        let raw = CompressionSetting::RAW;
        let pass = crate::upload::upload_dirty_chunks_report(
            &e.cache, &e.meta, &e.store, raw, &upload, only, None,
        );
        e.rt.block_on(pass).unwrap()
    };
    pass(None);
    let asked = bucket.gets();
    for only in [None, Some(ino), Some(ino)] {
        let report = pass(only);
        assert_eq!((report.awaiting, report.unread), (1, vec![]));
    }
    assert_eq!(bucket.gets(), asked);
    e.meta.ack_remote_chunks(&[blob]).unwrap();
    let report = pass(None);
    assert_eq!((report.unread.len(), report.unread[0].damaged), (1, false));
}

/// S3 has the awaited list by now, and can't be read: a drain that called the
/// file done would be wrong.
#[test]
fn an_awaited_list_that_cannot_be_read_still_counts() {
    use crate::upload::pending_upload_tests::{FailingStore, PutFailure};
    let bucket = FailingStore::new();
    let e = env_of(ChunkStore::new(bucket.clone()), CHUNK, 1 << 30, 1 << 30);
    list_only_in_s3(&e, Row::Adopted);
    let (ino, blob) = e.meta.adopted_spills().unwrap()[0];
    e.meta.enroll_remote_chunks(ino, &[blob], 2).unwrap();
    bucket.set_get_failure(PutFailure::Unreachable);
    let upload = crate::upload::UploadRuntime::for_test(true);
    // (So that this pass asks S3 at once, whose `HEAD` says it's there.)
    upload.note_reported(blob, None);
    let pass = crate::upload::upload_dirty_chunks_report(
        &e.cache,
        &e.meta,
        &e.store,
        CompressionSetting::RAW,
        &upload,
        Some(ino),
        None,
    );
    let report = e.rt.block_on(pass).unwrap();
    assert!(report.awaiting > 0 || !report.unread.is_empty());
}

/// Another adopted version of the large file `ino`, over `base_manifest`; its
/// chunk list is in S3. Returns the row, the manifest and the list's name.
fn adopt_version(
    e: &Env,
    ino: Ino,
    base_manifest: Option<Vec<u8>>,
    hashes: &[ChunkHash],
    seq: u64,
) -> (LogRecord, Vec<u8>, ChunkHash) {
    let size = hashes.len() as u64 * u64::from(CHUNK);
    let (manifest, list) = Manifest::from_chunks(CHUNK, size, hashes.to_vec(), 0, ChunkHash::of);
    let (manifest, list) = (manifest.encode(), list.unwrap());
    let blob = ChunkHash::of(&list);
    let put = e.store.put_chunk(&blob, &list, CompressionSetting::RAW);
    e.rt.block_on(put).unwrap();
    let record = LogRecord::WriteManifest {
        ino,
        base_manifest,
        manifest: manifest.clone(),
        size,
        time_ns: seq as i64,
        mtime_ns: seq as i64,
    };
    let rid = Rid {
        node: 2,
        incarnation: 1,
        seq,
    };
    let row = std::slice::from_ref(&record);
    e.meta.apply_adopted_records(row, Some(rid)).unwrap();
    (record, manifest, blob)
}

/// One ask to S3 that stalls must not hold back the answers there are: a proof
/// is good for a short time only.
#[test]
fn an_ask_that_stalls_does_not_hold_back_the_others() {
    use crate::upload::pending_upload_tests::FailingStore;
    let bucket = FailingStore::new();
    let e = env_of(ChunkStore::new(bucket.clone()), CHUNK, 1 << 30, 1 << 30);
    let ino = e.meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
    let (there, stalls) = (ChunkHash::of(BYTES), ChunkHash::of(b"stalls"));
    let put = e.store.put_chunk(&there, BYTES, CompressionSetting::RAW);
    e.rt.block_on(put).unwrap();
    adopt_version(&e, ino, None, &[there, stalls], 1);
    read_lists(&e, &e.cache);
    bucket.hold(&stalls);
    let upload = crate::upload::UploadRuntime::for_test(true);
    let raw = CompressionSetting::RAW;
    let pass = crate::upload::upload_dirty_chunks_report(
        &e.cache, &e.meta, &e.store, raw, &upload, None, None,
    );
    let settled = async {
        for _ in 0..1000 {
            let waiting = e.meta.pending_uploads_for_ino(ino).unwrap();
            if !waiting.contains(&there) {
                return waiting.contains(&stalls);
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        false
    };
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    let settled = rt.block_on(async {
        tokio::select! {
            report = pass => panic!("ended with a stalled ask: {report:?}"),
            settled = settled => settled,
        }
    });
    assert!(settled, "nothing is settled while one ask stalls");
}

/// A row that changes a little of a large file is no reason to ask S3 about all
/// of it: the chunks of the version before are in S3, or have rows of their own.
/// Everything is asked for if that version's list can't be read, or if the row is
/// in the log already and only then found.
#[test]
fn only_what_an_adopted_row_adds_is_enrolled() {
    for (base_is_readable, in_the_log, enrolled) in
        [(true, false, 2), (false, false, 6), (true, true, 6)]
    {
        let e = env();
        let old: Vec<Vec<u8>> = (0..4).map(|i| vec![i; 100]).collect();
        let mut hashes: Vec<_> = old.iter().map(|bytes| ChunkHash::of(bytes)).collect();
        for (hash, bytes) in hashes.iter().zip(&old) {
            let put = e.store.put_chunk(hash, bytes, CompressionSetting::RAW);
            e.rt.block_on(put).unwrap();
        }
        let ino = e.meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
        let (_, base, base_list) = adopt_version(&e, ino, None, &hashes, 1);
        read_lists(&e, &e.cache);
        assert_eq!(e.meta.pending_upload_count().unwrap(), 5, "a new file");
        for _ in 0..2 {
            round(&e, &e.cache);
        }
        assert_eq!(e.meta.pending_upload_count().unwrap(), 0);

        copy_arrives(&e.cache);
        hashes.push(ChunkHash::of(BYTES));
        let (row, ..) = adopt_version(&e, ino, Some(base), &hashes, 2);
        if !base_is_readable {
            let key = constellation_store_s3::layout::chunk_key(&base_list);
            e.rt.block_on(e.store.inner().delete(&key)).unwrap();
            e.cache.remove(&base_list).unwrap();
        }
        if in_the_log {
            e.meta.recheck_records([&row]).unwrap();
        }
        read_lists(&e, &e.cache);
        assert_eq!(e.meta.pending_upload_count().unwrap(), enrolled);
        assert_kept_until_in_s3(&e, &e.cache);
    }
}

/// The file goes back to the version it had: that list's first row is the one
/// that says what is new in it.
#[test]
fn a_list_that_comes_twice_is_enrolled_for_its_first_row() {
    let e = env();
    copy_arrives(&e.cache);
    let ino = e.meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
    let hash = ChunkHash::of(BYTES);
    let (_, first, _) = adopt_version(&e, ino, None, &[hash], 1);
    let (_, second, _) = adopt_version(&e, ino, Some(first), &[hash, hash], 2);
    adopt_version(&e, ino, Some(second), &[hash], 3);
    read_lists(&e, &e.cache);
    assert_eq!(e.meta.pending_upload_count().unwrap(), 3, "and two lists");
    assert_kept_until_in_s3(&e, &e.cache);
}

/// The list was wanted already, for a row whose chunks are known to the gate's
/// sender: the adopted row needs more than that.
#[test]
fn a_list_that_was_wanted_before_is_enrolled_for_the_adopted_row() {
    let e = env();
    copy_arrives(&e.cache);
    let ino = e.meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
    let hash = ChunkHash::of(BYTES);
    let size = u64::from(CHUNK);
    let (manifest, _) = Manifest::from_chunks(CHUNK, size, vec![hash], 0, ChunkHash::of);
    let op = MutateOp::SetManifest {
        ino,
        base_manifest: None,
        manifest: manifest.encode(),
        size,
        mtime_ns: None,
        ctime_ns: None,
    };
    execute_mutate(&e.meta, &op, None).unwrap();
    e.meta.take_journal_grouped(100).unwrap();
    assert_eq!(e.meta.adopted_spills().unwrap().len(), 1, "setup");
    adopt_version(&e, ino, Some(manifest.encode()), &[hash], i64::MAX as u64);
    read_lists(&e, &e.cache);
    assert_eq!(e.meta.pending_upload_count().unwrap(), 2);
    assert_kept_until_in_s3(&e, &e.cache);
}

/// After a restart the gate judges the row, and forgets its list again before
/// the row holds its chunks by name.
#[test]
fn a_copy_named_by_a_list_that_is_forgotten_again_stays() {
    let e = env();
    copy_arrives(&e.cache);
    let (manifest, list) = manifest(true);
    let blob = ChunkHash::of(&list.unwrap());
    let ino = row_arrives(&e, Row::Adopted, manifest);
    let chunks = [ChunkHash::of(BYTES)];
    e.meta
        .expand_adopted_spill(ino, &blob, &chunks, true)
        .unwrap();
    e.meta.hold_listed().unwrap();
    e.cache.prune_to(0).unwrap();
    assert!(e.cache.contains(&chunks[0]));
}

/// The list's object in S3 is damaged. Nothing goes, and `status` says what to
/// do; once the object is right, the rest goes by itself.
#[test]
fn a_damaged_list_is_shown_and_frees_nothing() {
    let e = env();
    copy_arrives(&e.cache);
    let (manifest, list) = manifest(true);
    let (list, raw) = (list.unwrap(), CompressionSetting::RAW);
    let blob = ChunkHash::of(&list);
    let key = constellation_store_s3::layout::chunk_key(&blob);
    let put = |bytes: Vec<u8>| {
        let put = e.store.inner().put(&key, bytes.into());
        e.rt.block_on(put).unwrap();
    };
    e.rt.block_on(e.store.put_chunk(&blob, &list, raw)).unwrap();
    let get = async { e.store.inner().get(&key).await.unwrap().bytes().await };
    let good = e.rt.block_on(get).unwrap().to_vec();
    let mut damaged = good.clone();
    *damaged.last_mut().unwrap() ^= 1;
    put(damaged);
    let ino = row_arrives(&e, Row::Adopted, manifest);

    let upload = crate::upload::UploadRuntime::for_test(true);
    let pass = || {
        let pass = crate::upload::upload_dirty_chunks_report(
            &e.cache, &e.meta, &e.store, raw, &upload, None, None,
        );
        e.rt.block_on(pass).unwrap();
    };
    for _ in 0..2 {
        pass();
        e.cache.prune_to(0).unwrap();
        assert!(e.cache.contains(&ChunkHash::of(BYTES)));
        assert_eq!(e.meta.pending_upload_count().unwrap(), 1);
        assert!(e.meta.unrecoverable_chunks().unwrap().is_empty());
        let shown = crate::held::unread_lists(&e.meta, &upload);
        assert_eq!((shown.len(), shown[0].ino), (1, ino));
        assert!(shown[0].damaged && shown[0].error.contains(&key.to_string()));
        // An unmount and a leave stop at once, and say the same.
        let unmount = crate::upload::upload_dirty_chunks(
            &e.cache, &e.meta, &e.store, raw, &upload, None, None,
        );
        let refused = e.rt.block_on(unmount).unwrap_err().to_string();
        assert_eq!(refused, shown[0].error);
        let lists = upload.unread_lists.lock().unwrap().clone();
        let leave = crate::leave::refuse_unread_lists(&lists).unwrap_err();
        assert!(leave.contains(&refused));
    }
    put(good);
    pass();
    pass();
    assert!(e.in_s3(&ChunkHash::of(BYTES)));
    assert!(crate::held::unread_lists(&e.meta, &upload).is_empty());
}

/// While a list is unknown, what was read from S3 or proven there may go, and a
/// peer's bytes may not.
#[test]
fn only_copies_that_nobody_saw_in_s3_stay_for_an_unknown_list() {
    let e = env();
    list_only_in_s3(&e, Row::Adopted);
    let read = ChunkHash::of(b"read from S3");
    e.cache
        .insert(&read, b"read from S3", ChunkState::Clean)
        .unwrap();
    e.cache.saw_in_s3(&read);
    let sent = ChunkHash::of(b"uploaded here");
    e.cache
        .insert(&sent, b"uploaded here", ChunkState::Clean)
        .unwrap();
    e.cache.prove_in_s3(&sent, crate::s3_proof::asked_now());
    e.cache.prune_to(0).unwrap();
    assert!(!e.cache.contains(&read) && !e.cache.contains(&sent));
    assert!(e.cache.contains(&ChunkHash::of(BYTES)));
}

/// Once the list is read, the file's chunks are held and no others, before
/// anything is uploaded.
#[test]
fn a_list_that_was_read_frees_the_other_copies() {
    let e = env();
    list_only_in_s3(&e, Row::Adopted);
    let other = ChunkHash::of(b"another file's");
    e.cache
        .insert(&other, b"another file's", ChunkState::Clean)
        .unwrap();
    e.cache.prune_to(0).unwrap();
    assert!(e.cache.contains(&other), "it may be named by the list");
    read_lists(&e, &e.cache);
    e.cache.prune_to(0).unwrap();
    assert!(!e.cache.contains(&other));
    assert!(e.cache.contains(&ChunkHash::of(BYTES)));
}

/// The writer went before it had uploaded the list: nobody can say which
/// chunks the file has. It is recorded as lost, and the cache is free again.
#[test]
fn a_lost_list_keeps_nothing() {
    let e = env();
    copy_arrives(&e.cache);
    let (manifest, list) = manifest(true);
    let ino = row_arrives(&e, Row::Adopted, manifest);
    e.cache.prune_to(0).unwrap();
    assert!(e.cache.contains(&ChunkHash::of(BYTES)), "it may turn up");
    round(&e, &e.cache);
    let list = ChunkHash::of(&list.unwrap());
    assert_eq!(e.meta.unrecoverable_chunks().unwrap(), [(list, ino)]);
    e.cache.prune_to(0).unwrap();
    assert!(!e.cache.contains(&ChunkHash::of(BYTES)));
}

/// The writer's name is in `status`: started again, it still has the chunk.
#[test]
fn status_names_the_writer_of_a_lost_chunk() {
    let e = env();
    let ino = row_arrives(&e, Row::Adopted, manifest(false).0);
    round(&e, &e.cache);
    let status = crate::held::status(&e.meta);
    let of_file: Vec<_> = status
        .inodes
        .iter()
        .map(|i| (i.ino, &i.written_by))
        .collect();
    assert_eq!(of_file, [(ino, &vec![2])]);
}

/// The cache is full of copies that may be the last ones, and S3 is away: a
/// write is refused as in any full cache, and nothing is evicted for it. With
/// S3 back it waits until the rows of those copies are in the log, and goes on.
#[test]
fn a_write_into_a_cache_full_of_last_copies_waits_for_their_upload() {
    use crate::upload::pending_upload_tests::{FailingStore, PutFailure};
    let bucket = FailingStore::new();
    let store = ChunkStore::new(bucket.clone());
    let e = env_of(store, CHUNK, 1 << 30, 100);
    list_only_in_s3(&e, Row::Adopted);
    let hash = ChunkHash::of(BYTES);
    let new = [7u8; 90];
    let write = |patience_ms| {
        let hash = ChunkHash::of(&new);
        crate::ship_gate::insert_dirty_within(&e.cache, &e.meta, &hash, &new, patience_ms)
    };

    bucket.set_fail_puts(true);
    bucket.set_get_failure(PutFailure::Unreachable);
    for _ in 0..2 {
        assert!(matches!(
            write(1),
            Err(constellation_fs_core::CoreError::CacheFull { .. })
        ));
        round(&e, &e.cache);
        assert!(e.cache.contains(&hash));
    }

    e.nudges.store(0, std::sync::atomic::Ordering::Relaxed);
    std::thread::scope(|s| {
        s.spawn(|| {
            // Once the writer waits, and has asked for a round.
            while e.nudges.load(std::sync::atomic::Ordering::Relaxed) == 0 {
                std::thread::yield_now();
            }
            bucket.set_fail_puts(false);
            bucket.set_get_failure(PutFailure::None);
            for _ in 0..2 {
                round(&e, &e.cache);
            }
            assert!(e.in_s3(&hash));
            // The row is in the log.
            e.gate.release(e.gate.holders());
        });
        write(60_000).unwrap();
    });
}

/// A restart with a large clean cache costs no request per chunk and keeps
/// nothing, unless a row's list is unknown: then until the first round.
#[test]
fn a_restart_asks_nothing_about_a_clean_cache() {
    const CACHED: usize = 500;
    for row in [false, true] {
        let (e, bucket) = super::gc_tests::watched_production(500);
        for n in 0..CACHED {
            let bytes = n.to_le_bytes();
            let hash = ChunkHash::of(&bytes);
            e.cache.insert(&hash, &bytes, ChunkState::Clean).unwrap();
        }
        if row {
            list_only_in_s3(&e, Row::Adopted);
        }
        let cache = restarted(&e);
        if row {
            assert_eq!(cache.prune_to(0).unwrap().freed_chunks, 0);
        }
        bucket.take();
        round(&e, &cache);
        assert!(cache.prune_to(0).unwrap().freed_chunks >= CACHED as u64);
        round(&e, &cache);
        let (puts, heads, _) = bucket.take();
        println!("row {row}: {puts} PUT, {heads} HEAD, {CACHED} chunks cached");
        // (The list and the one chunk.)
        assert!(heads <= if row { 2 } else { 0 }, "{heads} HEAD");
        assert_eq!(puts, usize::from(row));
    }
}

/// The writer forwarded a large file and went for good, and its list never
/// comes. What it said it had yet to upload stays, and only that: the wait may
/// have no end.
#[test]
fn a_forwarded_list_that_never_comes_keeps_only_what_was_named() {
    let e = env();
    copy_arrives(&e.cache);
    let (manifest, list) = manifest(true);
    let ino = row_arrives(&e, Row::Forwarded, manifest);
    let list = ChunkHash::of(&list.unwrap());
    e.meta.enroll_remote_chunks(ino, &[list], 2).unwrap();
    // A ship asks for the list, and marks the file to wait for it.
    e.meta.take_journal_grouped(100).unwrap();
    let cache = restarted(&e);
    let other = ChunkHash::of(b"from a peer");
    cache
        .insert(&other, b"from a peer", ChunkState::Clean)
        .unwrap();
    for _ in 0..2 {
        cache.prune_to(0).unwrap();
        assert!(!cache.contains(&other));
        let hash = ChunkHash::of(BYTES);
        assert!(cache.contains(&hash) || e.in_s3(&hash));
        cache
            .insert(&other, b"from a peer", ChunkState::Clean)
            .unwrap();
        round(&e, &cache);
    }
    assert!(!e.meta.adopted_spills().unwrap().is_empty(), "setup");
}
