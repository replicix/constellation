//! What keeps a chunk until the log names it: the copy a pending row rests
//! on, and the chunks only an open session or a scratch file names
//! ([`crate::chunk_claims`]).

use super::super::flush::pause;
use super::gc_tests::{
    gc_config, scratch_file, ship, time_passes, unlink, watched_production, watched_writer, writer,
    Peer, DAY,
};
use super::*;
use crate::chunk_claims::{Enrol, Watch};
use object_store::ObjectStoreExt;

/// `data` in S3 with nothing in the log naming it: old enough for the next
/// round.
fn orphan(e: &Env, data: &[u8]) -> ChunkHash {
    let hash = ChunkHash::of(data);
    let ino = e.meta.create(ROOT_INO, "orphan", 0o644, 0, 0).unwrap().ino;
    e.fs.do_write(ino, 0, data).unwrap();
    e.fs.flush_inode(ino, false).unwrap();
    ship(e);
    unlink(e, "orphan", ino);
    ship(e);
    e.cache.remove(&hash).unwrap();
    assert!(e.in_s3(&hash));
    hash
}

/// List `hash` as a round does that will delete it.
fn condemn(e: &Env, hash: &ChunkHash) {
    e.rt.block_on(constellation_store_s3::publish_condemned(
        e.store.inner(),
        vec![hash.to_hex()],
        7,
        60_000,
    ))
    .unwrap();
}

fn renew(e: &Env, watch: &mut Watch) {
    e.rt.block_on(watch.renew(&e.cache, &e.store, CompressionSetting::RAW))
        .unwrap();
}

/// A copy just read from S3 waits for its background sync. The row that
/// names it must not rest on it as it is.
#[test]
fn an_enrolled_copy_is_on_the_device_and_dirty() {
    let e = env();
    e.cache.hold_sync(true);
    let (ino, bytes) = uploaded_file(&e, "f", 1);
    let hash = ChunkHash::of(&bytes);
    e.cache.remove(&hash).unwrap();
    read_whole(&e, ino);
    assert_eq!(e.cache.is_synced(&hash), Some(false), "setup");

    let manifest = e.fs.load_manifest(ino).unwrap();
    e.fs.enrol_unproven_chunks(ino, &manifest).unwrap();
    assert_eq!(claims(&e, ino), 1);
    assert_eq!(e.cache.state_of(&hash), Some(ChunkState::Dirty));
    assert_eq!(e.cache.is_synced(&hash), Some(true));
}

#[test]
fn a_pinned_chunk_written_again_is_still_pinned_after_its_upload() {
    let e = env();
    let (_, bytes) = uploaded_file(&e, "f", 1);
    let hash = ChunkHash::of(&bytes);
    assert!(e
        .cache
        .set_state_if(&hash, ChunkState::Clean, ChunkState::Pinned));
    time_passes(&e, DAY);
    uploaded_file(&e, "again", 1);
    assert_eq!(e.cache.state_of(&hash), Some(ChunkState::Pinned));
}

/// Another row's ack between "Dirty" and the row must not demote the copy;
/// an enrolment given up must not leave it Dirty for good.
#[test]
fn a_copy_stays_dirty_while_its_row_is_being_written() {
    let e = env();
    let (ino, bytes) = uploaded_file(&e, "f", 1);
    let hash = ChunkHash::of(&bytes);
    let settle = || crate::chunk_claims::demote_if_settled(&e.cache, &e.meta, &hash).unwrap();

    let enrol = Enrol::begin(&e.cache, &e.meta, &hash);
    e.cache.make_dirty(&hash).unwrap();
    settle();
    assert_eq!(e.cache.state_of(&hash), Some(ChunkState::Dirty));
    e.meta.add_pending_upload(&hash, ino).unwrap();
    drop(enrol);
    assert_eq!(e.cache.state_of(&hash), Some(ChunkState::Dirty));
    e.upload_round();
    assert_eq!(e.cache.state_of(&hash), Some(ChunkState::Clean));

    let given_up = Enrol::begin(&e.cache, &e.meta, &hash);
    e.cache.make_dirty(&hash).unwrap();
    drop(given_up);
    assert_eq!(e.cache.state_of(&hash), Some(ChunkState::Clean));
}

/// An upload is skipped only on a good proof and a row that was read. With the
/// row unreadable a good proof is not enough, and the name is refused; with the
/// proof expired the row does not matter: the chunk is enrolled, and its copy
/// stays `Dirty` while nobody can tell that no row needs it.
#[test]
fn neither_an_unreadable_row_nor_an_expired_proof_skips_an_upload() {
    use constellation_meta::{armed_read_faults_for_tests, fail_reads_on_this_thread_for_tests};
    const ROWS: &str = "upload_pending_for_hash";
    let e = env();
    let (ino, bytes) = uploaded_file(&e, "f", 1);
    let hash = ChunkHash::of(&bytes);
    let manifest = e.fs.load_manifest(ino).unwrap();
    assert!(e.fs.chunk_known_durable(&hash).unwrap(), "setup");

    fail_reads_on_this_thread_for_tests(ROWS, 0, 1);
    assert!(e.fs.enrol_unproven_chunks(ino, &manifest).is_err());
    assert_eq!(armed_read_faults_for_tests(ROWS), 0);
    assert_eq!(claims(&e, ino), 0);

    time_passes(&e, DAY);
    fail_reads_on_this_thread_for_tests(ROWS, 0, 1);
    e.fs.enrol_unproven_chunks(ino, &manifest).unwrap();
    assert_eq!(armed_read_faults_for_tests(ROWS), 0);
    assert_eq!(claims(&e, ino), 1);
    assert_eq!(e.cache.state_of(&hash), Some(ChunkState::Dirty));

    // The same for an enrolment given up: with no row at all, the copy stays.
    e.upload_round();
    assert_eq!(e.cache.state_of(&hash), Some(ChunkState::Clean));
    time_passes(&e, DAY);
    let given_up = Enrol::begin(&e.cache, &e.meta, &hash);
    e.cache.make_dirty(&hash).unwrap();
    fail_reads_on_this_thread_for_tests(ROWS, 0, 1);
    drop(given_up);
    assert_eq!(armed_read_faults_for_tests(ROWS), 0);
    assert_eq!(e.cache.state_of(&hash), Some(ChunkState::Dirty));
}

/// The review's case: the sealed chunk was in S3 already, old and
/// unreferenced; the round deletes it while the session is open, and the
/// cache wants its room.
#[test]
fn a_session_keeps_a_chunk_gc_collects_under_cache_pressure() {
    let e = writer();
    let gc_node = Peer::new(2);
    let data = chunk(b'O');
    let hash = orphan(&e, &data);
    let ino = seal_in(&e, "open", &data);
    e.upload_round();
    assert_eq!(gc_node.gc(&e, 8 * DAY).len(), 1, "no log record names it");
    time_passes(&e, DAY);
    e.cache.prune_to(0).unwrap();
    assert!(e.cache.contains(&hash), "the only copy");

    e.fs.flush_inode(ino, false).unwrap();
    ship(&e);
    gc_node.assert_the_log_names_only_chunks_in_s3(&e, 1);
    assert_eq!(&read_whole(&e, ino)[..data.len()], data);
}

#[test]
fn a_scratch_file_keeps_a_chunk_gc_collects_under_cache_pressure() {
    let e = writer();
    let gc_node = Peer::new(2);
    let data = chunk(b'T');
    let (dir, ino) = scratch_file(&e, "tmp", &data);
    let hash = ChunkHash::of(&data);
    e.upload_round();
    assert_eq!(gc_node.gc(&e, 8 * DAY).len(), 1, "no log record names it");
    time_passes(&e, DAY);
    e.cache.prune_to(0).unwrap();
    assert!(e.cache.contains(&hash), "the only copy");

    e.meta.scratch_unlink(dir, "tmp").unwrap();
    e.fs.scratch_gone(ino);
    e.cache.prune_to(0).unwrap();
    assert!(!e.cache.contains(&hash), "nothing names it any more");
}

/// A file larger than the cache: its uploaded chunks make room, and the
/// watch keeps them in S3 while only the session names them.
#[test]
fn an_evicted_session_chunk_is_saved_from_a_round() {
    let e = writer();
    let data = chunk(b'E');
    let hash = orphan(&e, &data);
    let ino = seal_in(&e, "open", &data);
    e.upload_round();
    e.cache.prune_to(0).unwrap();
    assert!(
        !e.cache.contains(&hash),
        "evictable while its proof is good"
    );

    let mut watch = Watch::default();
    renew(&e, &mut watch);
    condemn(&e, &hash);
    let before = e.rt.block_on(e.store.inner().head(&key(&hash))).unwrap();
    renew(&e, &mut watch);
    let after = e.rt.block_on(e.store.inner().head(&key(&hash))).unwrap();
    assert_ne!(before.e_tag, after.e_tag, "uploaded again");
    renew(&e, &mut watch);
    let once = e.rt.block_on(e.store.inner().head(&key(&hash))).unwrap();
    assert_eq!(after.e_tag, once.e_tag, "once per list");

    let named = e.cache.named_chunks();
    assert!(named.iter().any(|n| n.hash == hash && n.proof.is_some()));
    e.fs.flush_inode(ino, false).unwrap();
    e.upload_round();
    assert_eq!(&read_whole(&e, ino)[..data.len()], data);
}

fn key(hash: &ChunkHash) -> object_store::path::Path {
    constellation_store_s3::layout::chunk_key(hash)
}

/// The watch renews a proof only if it was still good when the pointer
/// read was answered; else it asks for the chunk itself.
#[test]
fn a_renewal_needs_a_good_proof_or_the_chunk_itself() {
    let (e, bucket) = watched_production(1 << 10);
    let data = chunk(b'R');
    let hash = ChunkHash::of(&data);
    seal_in(&e, "open", &data);
    e.upload_round();
    let mut watch = Watch::default();
    bucket.take();
    renew(&e, &mut watch);
    assert_eq!(
        bucket.take(),
        (0, 0, 1),
        "one pointer read, no chunk request"
    );

    time_passes(&e, DAY);
    renew(&e, &mut watch);
    assert_eq!(bucket.take().1, 1, "expired: a HEAD");
    assert!(crate::s3_proof::is_fresh(&e.cache, &e.store, &hash));

    e.rt.block_on(e.store.inner().delete(&key(&hash))).unwrap();
    time_passes(&e, DAY);
    renew(&e, &mut watch);
    assert!(e.in_s3(&hash), "gone: uploaded from the cache");
}

/// The round that listed a chunk may have been about to delete it when the
/// watch uploaded it again: only S3 can say that it is still there.
#[test]
fn a_chunk_saved_from_a_round_is_asked_for_while_it_is_listed() {
    // Production deletes no chunk, and takes no listed one on trust either.
    for (e, bucket) in [watched_writer(), watched_production(1 << 10)] {
        let data = chunk(b'A');
        let hash = orphan(&e, &data);
        seal_in(&e, "open", &data);
        e.upload_round();
        let mut watch = Watch::default();
        condemn(&e, &hash);
        renew(&e, &mut watch);
        bucket.take();
        renew(&e, &mut watch);
        let (puts, heads, _) = bucket.take();
        assert_eq!((puts, heads), (0, 1));

        e.rt.block_on(e.store.inner().delete(&key(&hash))).unwrap();
        renew(&e, &mut watch);
        let there = e.rt.block_on(e.store.has_chunk(&hash)).unwrap();
        assert!(there, "gone: uploaded from the cache");
    }
}

/// One chunk S3 will not answer for must not cost the others their renewal.
#[test]
fn a_renewal_goes_on_past_a_chunk_that_fails() {
    use constellation_store_s3::faulty::{Calls, Fault, FaultyStore, OpKind};
    let bucket = FaultyStore::new();
    let e = env_over(bucket.clone(), CHUNK, 1 << 30);
    e.meta.set_node_prefix(1).unwrap();
    let hashes: Vec<ChunkHash> = (0..4_u8)
        .map(|n| {
            let data = chunk(b'0' + n);
            seal_in(&e, &format!("open{n}"), &data);
            ChunkHash::of(&data)
        })
        .collect();
    e.upload_round();
    time_passes(&e, DAY);
    let fresh = |hash: &ChunkHash| crate::s3_proof::is_fresh(&e.cache, &e.store, hash);
    let mut watch = Watch::default();
    for bad in &hashes {
        time_passes(&e, DAY);
        bucket.clear();
        bucket.script(
            OpKind::Head,
            &bad.to_hex(),
            Calls::Every,
            Fault::Status(500),
        );
        let renewed = watch.renew(&e.cache, &e.store, CompressionSetting::RAW);
        assert!(e.rt.block_on(renewed).is_err());
        for hash in &hashes {
            assert_eq!(fresh(hash), hash != bad);
        }
        assert_eq!(e.cache.watch_counts(), (0, 1));
    }
}

/// The watch looks just before a sealed chunk goes into the cache: S3 has not
/// got it either, and nothing is lost.
#[test]
fn a_chunk_on_its_way_into_the_cache_is_not_lost() {
    let e = writer();
    let data = chunk(b'W');
    let hash = ChunkHash::of(&data);
    let looked = Arc::new(std::sync::Mutex::new(None));
    let (cache, store, seen) = (e.cache.clone(), e.store.clone(), looked.clone());
    let rt = e.rt.handle().clone();
    pause::BEFORE_CACHED.set(Some(Box::new(move || {
        let mut watch = Watch::default();
        rt.block_on(watch.renew(&cache, &store, CompressionSetting::RAW))
            .unwrap();
        *seen.lock().unwrap() = Some((cache.contains(&hash), cache.watch_counts()));
    })));
    let ino = seal_in(&e, "open", &data);
    assert_eq!(e.cache.state_of(&hash), Some(ChunkState::Dirty));
    assert_eq!(e.cache.get_verified(&hash).unwrap().unwrap()[..], data[..]);
    assert_eq!(claims(&e, ino), 1);
    let named = |e: &Env| e.cache.named_chunks().iter().any(|n| n.hash == hash);
    assert!(named(&e));
    assert_eq!(*looked.lock().unwrap(), Some((false, (0, 0))));
}

/// A seal that fails keeps no hold of the chunk: neither the name nor the
/// enrolment stands in the way of its eviction.
#[test]
fn a_failed_seal_leaves_the_chunk_evictable() {
    let e = writer();
    let (_, data) = uploaded_file(&e, "f", 1);
    ship(&e);
    let hash = ChunkHash::of(&data);
    let f = e.meta.create(ROOT_INO, "open", 0o644, 0, 0).unwrap();
    const ROWS: &str = "upload_pending_for_hash";
    constellation_meta::fail_reads_on_this_thread_for_tests(ROWS, 0, 1);
    let first = e.fs.do_write(f.ino, 0, &data);
    let sealed = first.and_then(|_| e.fs.do_write(f.ino, u64::from(CHUNK), b"x"));
    assert!(sealed.is_err());
    assert_eq!(constellation_meta::armed_read_faults_for_tests(ROWS), 0);
    assert!(e.cache.named_chunks().is_empty());
    assert!(e.cache.dirty_mark(&hash).is_some(), "still being enrolled");
    e.cache.prune_to(0).unwrap();
    assert_eq!(e.cache.state_of(&hash), None);
}

/// Between a chunk's way into the cache and its name, its row goes and the
/// cache wants the room: the enrolment keeps the copy, `Dirty`, in a session
/// and in a scratch file.
#[test]
fn a_chunk_not_named_yet_stays_in_the_cache() {
    let settle_and_evict = |e: &Env, hash: ChunkHash| {
        let (cache, meta) = (e.cache.clone(), e.meta.clone());
        pause::BEFORE_NAMED.set(Some(Box::new(move || {
            let inos = meta.pending_inos_for_hash(&hash).unwrap();
            assert_eq!(inos.len(), 1, "cached, and its row is there");
            meta.ack_upload(&hash, inos[0]).unwrap();
            crate::chunk_claims::demote_if_settled(&cache, &meta, &hash).unwrap();
            cache.prune_to(0).unwrap();
            assert_eq!(cache.state_of(&hash), Some(ChunkState::Dirty));
        })));
    };
    let kept = |e: &Env, hash: ChunkHash| {
        assert!(pause::BEFORE_NAMED.take().is_none(), "the hook ran");
        assert!(e.cache.named_chunks().iter().any(|n| n.hash == hash));
        e.cache.prune_to(0).unwrap();
        assert!(e.cache.contains(&hash), "named, and without a proof");
    };
    let e = writer();
    let (sealed, tail) = (chunk(b'S'), b"less than a chunk");
    let hash = ChunkHash::of(&sealed);
    settle_and_evict(&e, hash);
    seal_in(&e, "open", &sealed);
    kept(&e, hash);

    let hash = ChunkHash::of(tail);
    settle_and_evict(&e, hash);
    scratch_file(&e, "tmp", tail);
    kept(&e, hash);
}

/// A chunk that is gone from both places is reported while a session needs it,
/// and not if the session let go of it while S3 was asked.
#[test]
fn a_chunk_gone_from_both_places_is_lost_only_while_it_is_needed() {
    let (e, bucket) = watched_writer();
    let data = chunk(b'G');
    let hash = ChunkHash::of(&data);
    let ino = seal_in(&e, "open", &data);
    e.upload_round();
    e.cache.prune_to(0).unwrap();
    assert!(!e.cache.contains(&hash), "setup");
    time_passes(&e, DAY);
    renew(&e, &mut Watch::default());
    assert_eq!(
        e.cache.watch_counts(),
        (0, 0),
        "no proof left, but S3 has it"
    );
    e.rt.block_on(e.store.inner().delete(&key(&hash))).unwrap();
    renew(&e, &mut Watch::default());
    assert_eq!(e.cache.watch_counts(), (1, 0));

    let (cache, store) = (e.cache.clone(), e.store.clone());
    let (go, watching) = bucket.stopped("HEAD", move |rt| {
        let mut watch = Watch::default();
        rt.block_on(watch.renew(&cache, &store, CompressionSetting::RAW))
    });
    e.fs.truncate(ino, 0).unwrap();
    assert!(e.cache.named_chunks().is_empty(), "setup");
    go.send(()).unwrap();
    watching.join().unwrap().unwrap();
    assert_eq!(e.cache.watch_counts(), (0, 0));
}

/// Without the pointer nothing says that a chunk is unlisted.
#[test]
fn a_renewal_without_a_pointer_asks_for_the_chunk() {
    let (e, bucket) = watched_production(1 << 10);
    let data = chunk(b'P');
    seal_in(&e, "open", &data);
    e.upload_round();
    let mut watch = Watch::default();
    renew(&e, &mut watch);
    let pointer = constellation_store_s3::layout::gc_condemned();
    e.rt.block_on(e.store.inner().delete(&pointer)).unwrap();
    bucket.take();
    renew(&e, &mut watch);
    let (puts, heads, _) = bucket.take();
    assert_eq!((puts, heads), (0, 1));
}

/// With chunk deletes on and no list rule, an unlisted chunk can be deleted:
/// the pointer alone renews nothing.
#[test]
fn a_renewal_asks_for_the_chunk_where_chunks_are_deleted() {
    let (e, bucket) = watched_writer();
    seal_in(&e, "open", &chunk(b'D'));
    e.upload_round();
    let mut watch = Watch::default();
    renew(&e, &mut watch);
    bucket.take();
    renew(&e, &mut watch);
    let (puts, heads, _) = bucket.take();
    assert_eq!((puts, heads), (0, 1));
}

/// A file system from before the grace, as production runs it: the pointer
/// names none, lists a chunk that is written again, or is gone. A file larger
/// than the cache can be written all the same, and no chunk goes up more than
/// once, or once more if listed.
#[test]
fn a_file_larger_than_the_cache_over_an_old_pointer() {
    let listed = ChunkHash::of(&chunk(b'a')).to_hex();
    let old = format!(r#"{{"epoch":4,"hashes":["{listed}"],"published_ms":1}}"#);
    for pointer in [Some(old), None] {
        let (e, bucket) = watched_production(4);
        let key = constellation_store_s3::layout::gc_condemned();
        let inner = e.store.inner().clone();
        e.rt.block_on(async {
            match &pointer {
                Some(json) => inner.put(&key, json.clone().into()).await.map(|_| ()),
                None => inner.delete(&key).await,
            }
        })
        .unwrap();
        bucket.take();
        let mut watch = Watch::default();
        let ino = e.meta.create(ROOT_INO, "big", 0o644, 0, 0).unwrap().ino;
        for n in 0..12_u8 {
            let at = u64::from(n) * u64::from(CHUNK);
            e.fs.do_write(ino, at, &chunk(b'a' + n)).unwrap();
            e.upload_round();
            renew(&e, &mut watch);
        }
        time_passes(&e, DAY);
        for _ in 0..3 {
            renew(&e, &mut watch);
        }
        let once_more = usize::from(pointer.is_some());
        assert_eq!(bucket.take().0, 12 + once_more);

        // What a node does when it starts.
        let replaced =
            crate::gc::replace_old_pointer(&inner, 60_000, crate::gc::Deletes::production());
        e.rt.block_on(replaced).unwrap();
        bucket.take();
        renew(&e, &mut watch);
        assert_eq!(e.store.gc_grace_ms(), Some(60_000));
        e.fs.flush_inode(ino, false).unwrap();
        e.upload_round();
        use futures::TryStreamExt;
        let stored = inner.list(Some(&"chunks".into())).try_collect::<Vec<_>>();
        let others = e.rt.block_on(stored).unwrap().len() - 12;
        assert_eq!(bucket.take().0, others, "only what the manifest spilled");
        for n in 0..12_u8 {
            assert!(e.in_s3(&ChunkHash::of(&chunk(b'a' + n))));
        }
    }
}

/// The task goes with the runtime it runs on; the next named chunk must get
/// another.
#[test]
fn a_watch_that_dies_can_be_replaced() {
    let e = writer();
    let hold = e.cache.name_chunk(&ChunkHash::of(b"named"));
    let watch = || {
        let cache = Arc::downgrade(&e.cache);
        crate::chunk_claims::watch_named(cache, e.store.clone(), CompressionSetting::RAW)
    };
    assert!(e.cache.begin_watch());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let task = runtime.spawn(watch());
    runtime.block_on(async {
        task.abort();
        let _ = task.await;
    });
    assert!(e.cache.begin_watch(), "nobody watches");
    assert!(!e.cache.begin_watch());
    drop(hold);
}

/// Half the grace the bucket publishes, whoever's TTL is longer; nothing is
/// a proof before the grace is known.
#[test]
fn a_proof_lives_half_the_published_grace() {
    let e = env();
    let (_, bytes) = uploaded_file(&e, "f", 1);
    let hash = ChunkHash::of(&bytes);
    assert_eq!(
        e.store.gc_grace_ms(),
        Some(60_000),
        "learned by the upload pass"
    );

    let bucket: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
    let store = ChunkStore::new(bucket.clone()).resurrecting();
    e.cache.prove_in_s3(&hash, crate::s3_proof::asked_now());
    assert!(!crate::s3_proof::is_fresh(&e.cache, &store, &hash));
    e.rt.block_on(constellation_store_s3::create_pointer(&bucket, 10_000))
        .unwrap();
    e.rt.block_on(store.learn_gc_grace()).unwrap();
    assert_eq!(crate::s3_proof::life_ms(&store), Some(5_000));
    time_passes(&e, Duration::from_secs(5));
    assert!(!crate::s3_proof::is_fresh(&e.cache, &store, &hash));
    assert!(crate::s3_proof::is_fresh(&e.cache, &e.store, &hash));
}

/// A collector configured with a shorter TTL than the writers relied on.
#[test]
fn a_round_waits_the_published_grace_whatever_its_own_ttl() {
    let e = writer();
    orphan(&e, &chunk(b'G'));
    assert_eq!(gc_config().lease_ttl_ms, 1, "setup");
    let started = std::time::Instant::now();
    let (deleted, waited) = Peer::new(2).timed_gc(&e, 8 * DAY);
    assert_eq!(deleted.len(), 1);
    assert!(waited >= Duration::from_secs(60), "{waited:?}");
    assert!(started.elapsed() < Duration::from_secs(50), "paused clock");
}

/// The pointer is lost while the file system is in use: a chunk S3 already
/// holds is not relied on and its row stays, until an operator has restored
/// the pointer.
#[test]
fn without_a_pointer_an_existing_chunk_stays_pending() {
    let e = writer();
    let data = chunk(b'L');
    let hash = orphan(&e, &data);
    time_passes(&e, 8 * DAY);
    let pointer = constellation_store_s3::layout::gc_condemned();
    e.rt.block_on(e.store.inner().delete(&pointer)).unwrap();
    let ino = e.meta.create(ROOT_INO, "again", 0o644, 0, 0).unwrap().ino;
    e.fs.do_write(ino, 0, &data).unwrap();
    e.fs.flush_inode(ino, false).unwrap();
    let pass = || {
        e.rt.block_on(crate::upload::upload_dirty_chunks(
            &e.cache,
            &e.meta,
            &e.store,
            CompressionSetting::RAW,
            &crate::upload::UploadRuntime::for_test(true),
            None,
            None,
        ))
    };
    let error = format!("{:#}", pass().unwrap_err());
    assert!(error.contains("fs restore-gc-pointer"), "{error}");
    assert_ne!(e.meta.pending_upload_claims(&hash, ino).unwrap(), 0);
    assert_eq!(e.cache.state_of(&hash), Some(ChunkState::Dirty));

    let store = e.store.inner().clone();
    let restored = constellation_store_s3::create_pointer(&store, 60_000);
    assert!(e.rt.block_on(restored).unwrap());
    pass().unwrap();
    assert_eq!(e.meta.pending_upload_claims(&hash, ino).unwrap(), 0);
    assert_eq!(e.cache.state_of(&hash), Some(ChunkState::Clean));
}

/// Two writers enrol the same content at the same moment, and nothing has
/// uploaded it yet. One gives up. The other's row must keep the only copy.
#[test]
fn an_enrolment_given_up_does_not_release_the_copy_another_one_enrols() {
    let e = env();
    let data = [7u8; 4096];
    let hash = ChunkHash::of(&data);
    for round in 0..2000 {
        let start = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let given_up = Enrol::begin(&e.cache, &e.meta, &hash);
                start.wait();
                drop(given_up);
            });
            scope.spawn(|| {
                let enrol = Enrol::begin(&e.cache, &e.meta, &hash);
                start.wait();
                e.cache.insert(&hash, &data, ChunkState::Dirty).unwrap();
                e.meta.add_pending_upload(&hash, 7).unwrap();
                drop(enrol);
            });
        });
        e.cache.prune_to(0).unwrap();
        assert!(
            e.cache.get(&hash).unwrap().is_some(),
            "round {round}: evicted with a pending row, never uploaded"
        );
        e.meta.ack_upload(&hash, 7).unwrap();
        e.cache.remove(&hash).unwrap();
    }
}

/// The same with an upload that finishes while the copy is enrolled again.
#[test]
fn a_finished_upload_does_not_release_the_copy_a_new_row_names() {
    let e = env();
    let data = [8u8; 4096];
    let hash = ChunkHash::of(&data);
    for round in 0..2000 {
        e.cache.insert(&hash, &data, ChunkState::Dirty).unwrap();
        e.meta.add_pending_upload(&hash, 7).unwrap();
        let start = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                start.wait();
                e.meta.ack_upload(&hash, 7).unwrap();
                crate::chunk_claims::demote_if_settled(&e.cache, &e.meta, &hash).unwrap();
            });
            scope.spawn(|| {
                start.wait();
                let _enrol = Enrol::begin(&e.cache, &e.meta, &hash);
                e.cache.insert(&hash, &data, ChunkState::Dirty).unwrap();
                e.meta.add_pending_upload(&hash, 8).unwrap();
            });
        });
        assert_eq!(
            e.cache.state_of(&hash),
            Some(ChunkState::Dirty),
            "round {round}: evictable with a pending row"
        );
        e.meta.ack_upload(&hash, 8).unwrap();
        crate::chunk_claims::demote_if_settled(&e.cache, &e.meta, &hash).unwrap();
        assert_eq!(e.cache.state_of(&hash), Some(ChunkState::Clean));
    }
}
