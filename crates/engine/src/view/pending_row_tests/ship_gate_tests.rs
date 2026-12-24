//! A row leaves the node only with chunks S3 holds then (`crate::ship_gate`,
//! `constellation_meta::store::ship_gate`), and reaches the log within the
//! grace of that check.

use super::gc_tests::*;
use super::*;
use crate::authority_driver::Standalone;
use crate::ship_gate::Gate;
use constellation_meta::store::ship_gate::{Holder, Proof, ShipGate};
use constellation_meta::{execute_mutate, DelegateTx, MutateOp, Position, Rid};
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, ObjectStoreExt};
use replicix_objcas::LeaseMode;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

/// The node another node's rows go through: a replica with an upload pass
/// and a ship gate, and a cache with none of the bytes.
struct Root {
    peer: Peer,
    cache: Arc<DiskCache>,
    gate: Arc<Gate>,
    nudges: Arc<AtomicU64>,
    _dir: TempDir,
}

impl Root {
    fn new(id: u64, e: &Env) -> Root {
        let peer = Peer::new(id);
        let dir = TempDir::new().unwrap();
        let cache = Arc::new(DiskCache::open(dir.path().join("cache"), 1 << 30).unwrap());
        let nudges = Arc::new(AtomicU64::new(0));
        let asked = nudges.clone();
        let gate = crate::ship_gate::install(
            &peer.meta,
            cache.clone(),
            e.store.clone(),
            None,
            Box::new(move || {
                asked.fetch_add(1, Relaxed);
            }),
        );
        Root {
            peer,
            cache,
            gate,
            nudges,
            _dir: dir,
        }
    }

    /// Rounds of this node as the lease holder, while the gate asks for
    /// another. Returns whether everything shipped.
    fn rounds(&self, e: &Env) -> bool {
        e.rt.block_on(async {
            let mut driver = self.peer.driver(e);
            assert!(driver.acquire().await.unwrap());
            for _ in 0..5 {
                self.nudges.store(0, Relaxed);
                crate::upload::upload_dirty_chunks_report(
                    &self.cache,
                    &self.peer.meta,
                    &e.store,
                    CompressionSetting::RAW,
                    &crate::upload::UploadRuntime::for_test(true),
                    None,
                    None,
                )
                .await
                .unwrap();
                let synced = driver.sync().await;
                if self.nudges.load(Relaxed) == 0 {
                    return synced.is_ok();
                }
            }
            panic!("the ship gate asks for rounds without end");
        })
    }
}

/// What the writer would stream now, from the head of its journal.
fn stream(e: &Env) -> Vec<DelegateTx> {
    e.meta.delegate_txs_from(0, 0, 10_000).unwrap()
}

fn set_manifest(e: &Env, ino: Ino) -> MutateOp {
    MutateOp::SetManifest {
        ino,
        base_manifest: None,
        manifest: e.meta.manifest(ino).unwrap().unwrap(),
        size: e.meta.getattr(ino).unwrap().unwrap().size,
        mtime_ns: None,
        ctime_ns: None,
    }
}

/// The absent node's rows reach the log through another node: the root
/// appends a returning delegate's stream (a sticky holder's), or the new
/// holder executes the op a deposed node replays or copies. (The calls the
/// root's core makes, without the core or the wire.) `checked`: the sender
/// is a daemon, which judges what it sends.
fn returns_through_another_node(streamed: bool, checked: bool, away: Duration) -> (Env, Root) {
    let e = writer();
    let gc_node = Peer::new(2);
    let root = Root::new(3, &e);
    let (ino, _) = uploaded_file(&e, "answered", 1);
    let unchecked = stream(&e);
    let set = set_manifest(&e, ino);
    gc_node.gc(&e, away);
    time_passes(&e, away);

    if streamed {
        let txs = if checked {
            let held = stream(&e);
            assert!(held.len() < unchecked.len(), "the manifest's row waits");
            // One look at the pointer, and the check a new round calls for.
            for _ in 0..2 {
                e.upload_round();
                stream(&e);
            }
            stream(&e)
        } else {
            unchecked
        };
        assert_eq!(txs.len(), 2, "the create and the manifest");
        for (idx, tx) in (1..).zip(&txs) {
            assert!(root
                .peer
                .meta
                .apply_delegate_tx(&tx.records, None, 7, idx, Position::ZERO)
                .unwrap());
        }
    } else {
        let rid = |seq| {
            Some(Rid {
                node: 1,
                incarnation: 1,
                seq,
            })
        };
        let create = MutateOp::Create {
            parent: ROOT_INO,
            name: "answered".into(),
            ino,
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        if checked {
            let pending =
                crate::upload::try_forwarded_pending_chunks(&e.meta, &e.cache, &set).unwrap();
            assert_eq!(pending.len(), 1, "sent as still uploading here");
            e.upload_round();
        }
        execute_mutate(&root.peer.meta, &create, rid(1)).unwrap();
        execute_mutate(&root.peer.meta, &set, rid(2)).unwrap();
    }
    (e, root)
}

#[test]
fn a_returning_delegates_stream_brings_no_dangling_manifest() {
    let (e, root) = returns_through_another_node(true, true, 8 * DAY);
    assert!(root.rounds(&e));
    Peer::new(4).assert_the_log_names_only_chunks_in_s3(&e, 1);
}

#[test]
fn a_replayed_op_brings_no_dangling_manifest() {
    let (e, root) = returns_through_another_node(false, true, 8 * DAY);
    assert!(root.rounds(&e));
    Peer::new(4).assert_the_log_names_only_chunks_in_s3(&e, 1);
}

/// The sequencer believes nobody: rows whose chunk S3 lacks and no one here
/// has are held, visibly, whatever their sender thought.
#[test]
fn the_sequencer_holds_a_row_whose_chunk_is_nowhere() {
    for streamed in [true, false] {
        let (e, root) = returns_through_another_node(streamed, false, 8 * DAY);
        assert!(!root.rounds(&e), "a barrier says the row did not ship");
        let held = crate::held::status(&root.peer.meta);
        assert!(held.transactions > 0, "streamed {streamed}: {held:?}");
        assert_eq!(held.inodes.len(), 1);
        assert_eq!(root.gate.waiting().len(), 1, "and since when it waits");
        Peer::new(4).assert_the_log_names_only_chunks_in_s3(&e, 0);
    }
}

/// What rests on a row the gate holds waits with it: another delegate's row
/// whose `deps` name it, though it touches other names. A row that does not
/// name it ships.
#[test]
fn a_row_that_names_a_row_the_gate_holds_waits_with_it() {
    let e = writer();
    let gc_node = Peer::new(2);
    let root = Root::new(3, &e);
    uploaded_file(&e, "answered", 1);
    let txs = stream(&e);
    gc_node.gc(&e, 8 * DAY);
    time_passes(&e, 8 * DAY);
    // (It has the lease before the streams come: a takeover strands rows.)
    assert!(root.rounds(&e));

    let meta = &root.peer.meta;
    for (idx, tx) in (1..).zip(&txs) {
        meta.apply_delegate_tx(&tx.records, None, 7, idx, Position::ZERO)
            .unwrap();
    }
    let last = txs.len() as u64;
    let mut names_it = Position::ZERO;
    assert!(names_it.streams.raise(7, last));
    for (gen, deps) in [(8, names_it), (9, Position::ZERO)] {
        let mkdir = constellation_meta::LogRecord::Mkdir {
            parent: ROOT_INO,
            name: format!("of-{gen}"),
            ino: (gen << 40) | 1,
            mode: 0o755,
            uid: 0,
            gid: 0,
            time_ns: 5,
        };
        meta.apply_delegate_tx(&[mkdir], None, gen, 1, deps)
            .unwrap();
    }
    assert!(!root.rounds(&e), "a barrier says the rows did not ship");
    let left = |gen: u64| -> Vec<u64> {
        let rows = meta.delegate_rows_for_audit(gen).unwrap();
        rows.into_iter().map(|(idx, ..)| idx).collect()
    };
    assert_eq!(
        left(7),
        [last],
        "premise: the gate holds the manifest's row"
    );
    assert_eq!(left(8), [1], "in the log without the row it names");
    assert!(left(9).is_empty(), "a row that rests on nothing waits");
}

/// Control: with a round inside the horizon every way into the log leaves
/// the chunk in S3.
#[test]
fn a_round_inside_the_horizon_leaves_every_way_back_whole() {
    let e = writer();
    let gc_node = Peer::new(2);
    uploaded_file(&e, "answered", 1);
    assert!(gc_node.gc(&e, 6 * DAY).is_empty());
    ship(&e);
    gc_node.assert_the_log_names_only_chunks_in_s3(&e, 1);
    for streamed in [true, false] {
        let (e, root) = returns_through_another_node(streamed, false, 6 * DAY);
        assert!(root.rounds(&e));
        Peer::new(4).assert_the_log_names_only_chunks_in_s3(&e, 1);
    }
}

/// A suspend after the upload pass and before the ship, with a GC round in
/// it: the proofs are expired when the journal is taken, so the row stays and
/// a round is asked for. Unrelated rows go.
#[test]
fn a_suspend_between_the_upload_and_the_ship_holds_the_row() {
    let e = writer();
    // As the sequencer: its transactions are captured, so the plan can tell
    // what depends on what.
    e.meta.set_holder_epoch(1);
    let (ino, _) = uploaded_file(&e, "slept", 2);
    e.meta.mkdir(ROOT_INO, "unrelated", 0o755, 0, 0).unwrap();
    let whole = e.meta.take_journal_grouped(10_000).unwrap()[0].1.len();
    assert_eq!(claims(&e, ino), 0, "fresh proofs: nothing asked again");

    time_passes(&e, 8 * DAY);
    Peer::new(2).gc(&e, 6 * DAY);
    publish(&e, &[]);
    look(&e);
    e.nudges.store(0, Relaxed);
    let rest = e.meta.take_journal_grouped(10_000).unwrap()[0].1.clone();
    assert!(rest.len() < whole);
    assert!(
        rest.iter()
            .any(|(_, r)| matches!(r, constellation_meta::LogRecord::Mkdir { .. })),
        "journaled after the row that waits"
    );
    assert!(!rest
        .iter()
        .any(|(_, r)| matches!(r, constellation_meta::LogRecord::WriteManifest { .. })));
    assert_eq!(claims(&e, ino), 2);
    assert_eq!(e.nudges.load(Relaxed), 1, "one round is asked for");
    assert_eq!(e.gate.waiting().len(), 1);

    ship(&e);
    assert!(e.gate.waiting().is_empty());
    Peer::new(2).assert_the_log_names_only_chunks_in_s3(&e, 1);
}

/// The bucket, with the PUTs of log segments kept back while `slow`: the
/// caller never gets an answer, and the last one can be let land.
#[derive(Debug, Default)]
struct SlowLog {
    inner: Arc<InMemory>,
    slow: std::sync::atomic::AtomicBool,
    stuck: std::sync::Mutex<Option<(ObjPath, object_store::PutPayload)>>,
}

impl std::fmt::Display for SlowLog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SlowLog")
    }
}

#[async_trait::async_trait]
impl ObjectStore for SlowLog {
    async fn put_opts(
        &self,
        location: &ObjPath,
        payload: object_store::PutPayload,
        options: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if location.as_ref().starts_with("log/") && self.slow.load(Relaxed) {
            *self.stuck.lock().unwrap() = Some((location.clone(), payload));
            return std::future::pending().await;
        }
        self.inner.put_opts(location, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjPath,
        options: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, options).await
    }

    async fn get_opts(
        &self,
        location: &ObjPath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<'static, object_store::Result<ObjPath>>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<ObjPath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&ObjPath>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjPath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjPath,
        to: &ObjPath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// A segment PUT that outlives the proofs is given up; a round deletes the
/// chunk; then the PUT lands after all.
fn given_up_then_landed() -> (Env, Peer) {
    let bucket = Arc::new(SlowLog::default());
    let e = env_over(bucket.clone(), CHUNK, 1 << 30);
    e.meta.set_node_prefix(1).unwrap();
    let gc_node = Peer::new(2);
    let (_, bytes) = uploaded_file(&e, "late", 1);
    bucket.slow.store(true, Relaxed);
    *e.gate.put_bound.lock().unwrap() = Some(Duration::from_millis(50));
    e.rt.block_on(async {
        let mut driver =
            Standalone::new(e.meta.clone(), e.store.inner().clone(), 1, LeaseMode::Cas);
        assert!(driver.acquire().await.unwrap());
        tokio::time::timeout(Duration::from_secs(60), driver.sync())
            .await
            .expect("the PUT is given up")
            .expect_err("and the barrier says so");
    });
    assert_eq!(
        gc_node.gc(&e, 8 * DAY).len(),
        1,
        "nothing in the log names it"
    );
    assert!(!e.in_s3(&ChunkHash::of(&bytes)));

    let (at, payload) = bucket.stuck.lock().unwrap().take().expect("a PUT was sent");
    e.rt.block_on(bucket.inner.put(&at, payload)).unwrap();
    bucket.slow.store(false, Relaxed);
    *e.gate.put_bound.lock().unwrap() = None;
    time_passes(&e, 8 * DAY);
    (e, gc_node)
}

#[test]
fn a_segment_that_lands_after_it_was_given_up_gets_its_chunks_back() {
    let (e, gc_node) = given_up_then_landed();
    // (The look at rows that wait for long was just before, so the next one
    // is half a TTL away.)
    assert_eq!(e.gate.overdue().len(), 1);
    // The tail finds the segment and acks its rows: no ship would ask.
    e.rt.block_on(async {
        Standalone::new(e.meta.clone(), e.store.inner().clone(), 1, LeaseMode::Cas)
            .tail_to_head()
            .await
            .unwrap();
    });
    assert_eq!(e.meta.journal_len().unwrap(), 0, "the rows are acked");
    e.upload_round();
    gc_node.assert_the_log_names_only_chunks_in_s3(&e, 1);
}

/// The same with the process gone in between: what the next one finds
/// unshipped is enrolled before its first round.
#[test]
fn a_mount_enrols_the_chunks_of_every_unshipped_row() {
    let (e, gc_node) = given_up_then_landed();
    assert_eq!(e.meta.pending_upload_count().unwrap(), 0);
    let gate = crate::ship_gate::install(
        &e.meta,
        e.cache.clone(),
        e.store.clone(),
        None,
        Box::new(|| {}),
    );
    assert_eq!(e.meta.pending_upload_count().unwrap(), 1);
    assert_eq!(gate.waiting().len(), 1);
    e.upload_round();
    gc_node.assert_the_log_names_only_chunks_in_s3(&e, 1);
}

/// A PUT that answers after its bound (a suspend lay in between) counts, but
/// its chunks are checked again; one that answers in time costs nothing.
#[test]
fn a_put_that_ends_too_late_has_its_chunks_checked_again() {
    for late in [false, true] {
        let e = writer();
        let (ino, _) = uploaded_file(&e, "f", 1);
        let records: Vec<_> = e.meta.take_journal_grouped(10_000).unwrap()[0]
            .1
            .iter()
            .map(|(_, r)| r.clone())
            .collect();
        let payload =
            constellation_authority::segment::encode(1, 1, 0, &[], &[], &records).unwrap();
        if late {
            time_passes(&e, 8 * DAY);
        }
        let now = crate::s3_proof::asked_now();
        let bound = constellation_types::clock::HonourMs(now.0 + if late { 20 } else { 60_000 });
        e.rt.block_on(crate::ship_gate::put_within(
            &e.meta,
            Some(bound),
            &payload,
            async {
                std::thread::sleep(Duration::from_millis(40));
                Ok(())
            },
        ))
        .unwrap();
        assert_eq!(claims(&e, ino), usize::from(late), "late {late}");
    }
}

/// An append to a shipped file: the old chunks are named by the log's own
/// version of the file, so only the new one is asked about, however old the
/// others' proofs are. Without a current tail nothing says that version is
/// the log's, and the row waits for one.
#[test]
fn an_append_asks_only_about_what_it_adds() {
    let (e, bucket) = watched_writer();
    let (ino, _) = uploaded_file(&e, "grown", 4);
    ship(&e);
    time_passes(&e, 8 * DAY);
    bucket.take();

    e.fs.do_write(ino, 4 * u64::from(CHUNK), &chunk(b'z'))
        .unwrap();
    e.fs.flush_inode(ino, false).unwrap();
    e.upload_round();
    e.nudges.store(0, Relaxed);
    let has_manifest = |e: &Env| {
        e.meta
            .take_journal_grouped(10_000)
            .unwrap()
            .iter()
            .flat_map(|(_, batch)| batch)
            .any(|(_, r)| matches!(r, constellation_meta::LogRecord::WriteManifest { .. }))
    };
    assert!(!has_manifest(&e), "the last tail is 8 days old");
    assert_eq!(e.nudges.load(Relaxed), 1);
    assert_eq!(claims(&e, ino), 0, "a tail settles it, not a HEAD");

    ship(&e);
    let asked = bucket.take();
    // (The HEAD is the upload's own existence probe of the new chunk; one of
    // the gate's comes with a pointer read.)
    assert_eq!(asked, (1, 1, 0));
    Peer::new(2).assert_the_log_names_only_chunks_in_s3(&e, 1);
}

/// During the writer's absence another node replaces the file the writer's
/// row builds on, and a round deletes the old version's chunk.
#[test]
fn a_row_over_a_base_another_node_replaced_is_not_exempt() {
    let e = writer();
    let other = Root::new(2, &e);
    let (ino, bytes) = uploaded_file(&e, "both", 1);
    ship_and_release(&e, 1, &e.meta);
    // Away: an append whose row names the old chunk and a new one.
    let before = e.meta.before_the_core_for_tests(); // (The turn above started one.)
    e.fs.do_write(ino, u64::from(CHUNK), &chunk(b'z')).unwrap();
    e.fs.flush_inode(ino, false).unwrap();
    drop(before);
    e.upload_round();

    e.rt.block_on(other.peer.driver(&e).tail_to_head()).unwrap();
    let base = other.peer.meta.manifest(ino).unwrap();
    let theirs = chunk(b'T');
    let hash = ChunkHash::of(&theirs);
    other
        .cache
        .insert(&hash, &theirs, ChunkState::Dirty)
        .unwrap();
    let (manifest, spilled) = constellation_fs_core::Manifest::from_chunks(
        CHUNK,
        u64::from(CHUNK),
        vec![hash],
        8,
        ChunkHash::of,
    );
    assert!(spilled.is_none());
    let before = other.peer.meta.before_the_core_for_tests(); // (The tail above started one.)
    other
        .peer
        .meta
        .set_manifest_with_base(
            ino,
            base.as_deref(),
            &manifest.encode(),
            u64::from(CHUNK),
            None,
            None,
        )
        .unwrap();
    drop(before);
    assert!(other.rounds(&e));
    e.rt.block_on(async { other.peer.driver(&e).flush_release().await })
        .unwrap();
    other.peer.gc(&e, 8 * DAY);
    assert!(
        !e.in_s3(&ChunkHash::of(&bytes)),
        "setup: the old chunk is gone"
    );
    time_passes(&e, 8 * DAY);

    let shipped = e.meta.take_journal_grouped(10_000).unwrap();
    assert!(
        !shipped
            .iter()
            .flat_map(|(_, batch)| batch)
            .any(|(_, r)| matches!(r, constellation_meta::LogRecord::WriteManifest { .. })),
        "nothing vouches for the old chunk"
    );
    e.rt.block_on(async {
        let mut driver =
            Standalone::new(e.meta.clone(), e.store.inner().clone(), 1, LeaseMode::Cas);
        // (The row conflicts: it is stranded and becomes a copy in a daemon.)
        let _ = driver.acquire().await;
        let _ = driver.sync().await;
    });
    Peer::new(4).assert_the_log_names_only_chunks_in_s3(&e, 1);
}

/// A pending row that cannot be read is neither "uploaded" nor "enrolled":
/// no segment leaves, and the rows ship once it can be read.
#[test]
fn an_unreadable_pending_row_keeps_the_segment_back() {
    use constellation_meta::{armed_read_faults_for_tests, fail_reads_on_this_thread_for_tests};
    for (read, expired) in [
        ("pending rows of a ship", false),
        ("pending row of an enrolment", true),
    ] {
        let e = writer();
        if expired {
            uploaded_file(&e, "f", 2);
            time_passes(&e, 8 * DAY);
        } else {
            let ino = e.meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
            e.fs.do_write(ino, 0, &chunk(0x31)).unwrap();
            e.fs.flush_inode(ino, false).unwrap();
        }
        let mut driver = e.rt.block_on(async {
            let mut driver =
                Standalone::new(e.meta.clone(), e.store.inner().clone(), 1, LeaseMode::Cas);
            assert!(driver.acquire().await.unwrap());
            driver
        });
        // The plan itself fails: it does not count on the gate behind it.
        fail_reads_on_this_thread_for_tests(read, 0, 1);
        assert!(e.meta.take_journal_grouped(10_000).is_err(), "{read}");
        fail_reads_on_this_thread_for_tests(read, 0, 1);
        assert!(e.rt.block_on(driver.sync()).is_err(), "{read}");
        assert_eq!(armed_read_faults_for_tests(read), 0, "{read}: met");
        Peer::new(2).assert_the_log_names_only_chunks_in_s3(&e, 0);
        drop(driver);
        ship(&e);
        Peer::new(2).assert_the_log_names_only_chunks_in_s3(&e, 1);
    }
}

/// The same for a delegate's stream.
#[test]
fn an_unreadable_pending_row_stops_a_stream() {
    let e = writer();
    let ino = e.meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
    e.fs.do_write(ino, 0, &chunk(0x31)).unwrap();
    e.fs.flush_inode(ino, false).unwrap();
    let names_the_file = |txs: &[DelegateTx]| {
        let mut records = txs.iter().flat_map(|tx| &tx.records);
        records.any(|rec| rec.manifests().next().is_some())
    };
    assert!(!names_the_file(&stream(&e)), "setup: its chunk is pending");
    constellation_meta::fail_reads_on_this_thread_for_tests("pending row of a stream", 0, 1);
    assert!(e.meta.delegate_txs_from(0, 0, 10_000).is_err());
    assert!(!names_the_file(&stream(&e)));
    e.upload_round();
    assert!(names_the_file(&stream(&e)));
}

/// A conflict copy's content is written over the empty base, which is no
/// manifest: nothing the row names is exempt, neither from the hold nor from
/// the check.
#[test]
fn a_copy_over_the_empty_base_has_every_chunk_checked() {
    let e = writer();
    let (source, bytes) = uploaded_file(&e, "source", 2);
    ship(&e);
    let copy = e.meta.create(ROOT_INO, "copy", 0o600, 0, 0).unwrap().ino;
    let op = MutateOp::SetManifest {
        ino: copy,
        base_manifest: Some(Vec::new()),
        manifest: e.meta.manifest(source).unwrap().unwrap(),
        size: bytes.len() as u64,
        mtime_ns: None,
        ctime_ns: None,
    };
    execute_mutate(&e.meta, &op, None).unwrap();
    let names_the_copy = || {
        let txs = stream(&e);
        let mut records = txs.iter().flat_map(|tx| &tx.records);
        records.any(|rec| rec.manifests().any(|named| named.ino == copy))
    };
    assert!(names_the_copy(), "setup: fresh proofs");
    evict(&e);
    for chunk in bytes.chunks(CHUNK as usize) {
        assert!(e.cache.contains(&ChunkHash::of(chunk)));
    }
    time_passes(&e, 8 * DAY);
    assert!(!names_the_copy());
    assert_eq!(claims(&e, copy), 2);
    e.upload_round();
    assert!(names_the_copy());
}

/// A stream ended while the gate keeps one of its rows back: the end counts
/// the row, which is sent once its chunks are proved again, and a write the
/// fence refuses holds nothing.
#[test]
fn a_fenced_streams_end_counts_the_row_the_gate_keeps_back() {
    const GEN: u64 = 5;
    let e = writer();
    let (ino, _) = uploaded_file(&e, "written", 1);
    let (source, _) = uploaded_file(&e, "source", 2);
    let write = |chunks: Ino, seq| {
        let op = MutateOp::SetManifest {
            ino,
            base_manifest: e.meta.manifest(ino).unwrap(),
            manifest: e.meta.manifest(chunks).unwrap().unwrap(),
            size: e.meta.getattr(chunks).unwrap().unwrap().size,
            mtime_ns: None,
            ctime_ns: None,
        };
        let rid = Rid {
            node: 1,
            incarnation: 9,
            seq,
        };
        e.meta.delegate_execute(
            &op,
            Some(rid),
            GEN,
            Position::ZERO,
            &Default::default(),
            constellation_types::clock::Now::same(0),
        )
    };
    let sent = || -> Vec<u64> {
        let txs = e.meta.delegate_txs_from(GEN, 0, 10_000).unwrap();
        txs.iter().map(|tx| tx.idx).collect()
    };
    let (other, _) = uploaded_file(&e, "other", 3);
    (e.meta.ack_journal(e.meta.journal_tip().unwrap())).unwrap();
    write(source, 1).unwrap();
    assert_eq!(sent(), [1], "setup: fresh proofs");
    time_passes(&e, 8 * DAY);
    assert!(sent().is_empty(), "setup: kept back");

    let holders = e.gate.holders();
    assert_eq!(e.meta.end_stream_at_release(GEN).unwrap(), 1);
    let refused = write(other, 2);
    assert!(
        matches!(refused, Err(constellation_meta::MetaError::NotAdmitted)),
        "{refused:?}"
    );
    assert_eq!(e.gate.holders(), holders);
    assert!(sent().is_empty());
    e.upload_round();
    assert_eq!(sent(), [1]);
}

/// Nor is a forward sent whose chunks could not be enrolled: the recipient
/// would take them as uploaded.
#[test]
fn a_forward_is_not_sent_when_its_chunks_cannot_be_enrolled() {
    let e = writer();
    let (ino, bytes) = uploaded_file(&e, "f", 1);
    let set = set_manifest(&e, ino);
    time_passes(&e, 8 * DAY);
    let pending = || crate::upload::try_forwarded_pending_chunks(&e.meta, &e.cache, &set);
    constellation_meta::fail_reads_on_this_thread_for_tests("pending row of an enrolment", 0, 1);
    assert!(pending().is_err());
    assert_eq!(pending().unwrap(), [ChunkHash::of(&bytes)]);
}

/// A clone of `ino`'s content, out of the snapshot `/@{name}`: one that is there, or one
/// that is deleted right after.
fn clone_file(e: &Env, name: &str, ino: Ino) {
    let id = constellation_meta::snapshot_id("/", name);
    let kept = e.meta.snapshot_by_id(&id).unwrap().is_some();
    if !kept {
        snapshot(e, name);
    }
    let spec = |parent_index, name: &str, kind, size, manifest| constellation_meta::CloneSpec {
        parent_index,
        name: name.into(),
        kind,
        mode: 0o755,
        uid: 0,
        gid: 0,
        size,
        mtime_ns: 1,
        target: None,
        manifest,
        xattrs: Vec::new(),
    };
    let size = e.meta.getattr(ino).unwrap().unwrap().size;
    let manifest = e.meta.manifest(ino).unwrap();
    e.meta
        .eager_clone(
            "/",
            name,
            "root-1",
            "/copy",
            &[
                spec(None, "", InodeKind::Dir, 0, None),
                spec(Some(0), "f", InodeKind::File, size, manifest),
            ],
        )
        .unwrap();
    if !kept {
        assert!(e.meta.delete_snapshot("/", name).unwrap());
    }
}

fn snapshot(e: &Env, name: &str) {
    e.meta
        .record_snapshot(&constellation_meta::SnapshotRow {
            id: constellation_meta::snapshot_id("/", name),
            path: "/".into(),
            name: name.into(),
            root_hash: "root-1".into(),
            created_unix_ms: 1,
            origin: 0,
            policy_ino: 0,
            held: false,
            creator: 1,
            held_by: None,
            refer_bytes: None,
        })
        .unwrap();
}

/// A clone's row names every chunk of its source. The snapshot is deleted
/// and the source's chunks are collected while the row waits.
#[test]
fn a_clone_whose_source_was_collected_does_not_dangle() {
    let e = writer();
    let gc_node = Peer::new(2);
    let (source, bytes) = uploaded_file(&e, "source", 2);
    clone_file(&e, "deleted", source);
    let row = e.meta.take_journal_grouped(10_000).unwrap()[0].1.clone();
    assert!(row
        .iter()
        .any(|(_, r)| matches!(r, constellation_meta::LogRecord::Clone { .. })));
    assert_eq!(gc_node.gc(&e, 8 * DAY).len(), 2);
    assert!(!e.in_s3(&ChunkHash::of(&bytes[..CHUNK as usize])));
    unlink(&e, "source", source);
    time_passes(&e, 8 * DAY);

    ship(&e);
    gc_node.assert_the_log_names_only_chunks_in_s3(&e, 1);
}

/// And where nobody has the bytes, the clone is held, not shipped.
#[test]
fn a_clone_with_a_lost_chunk_is_held() {
    let e = writer();
    let (source, bytes) = uploaded_file(&e, "source", 1);
    clone_file(&e, "deleted", source);
    unlink(&e, "source", source);
    let gc_node = Peer::new(2);
    gc_node.gc(&e, 8 * DAY);
    time_passes(&e, 8 * DAY);
    e.cache.remove(&ChunkHash::of(&bytes)).unwrap();
    let round = || {
        e.rt.block_on(crate::upload::upload_dirty_chunks_report(
            &e.cache,
            &e.meta,
            &e.store,
            CompressionSetting::RAW,
            &crate::upload::UploadRuntime::for_test(true),
            None,
            None,
        ))
        .unwrap();
        e.meta.take_journal_grouped(10_000).unwrap()
    };
    round();
    let shipped = round();
    assert!(!shipped
        .iter()
        .flat_map(|(_, batch)| batch)
        .any(|(_, r)| matches!(r, constellation_meta::LogRecord::Clone { .. })));
    assert!(crate::held::status(&e.meta).transactions >= 1);
}

/// A clone's chunks are enrolled again at a mount and when its segment turns
/// out to have landed late, as a write's are.
#[test]
fn a_clone_is_judged_at_a_mount_and_after_a_late_segment() {
    use constellation_meta::LogRecord;
    for late in [true, false] {
        let e = writer();
        let (source, _) = uploaded_file(&e, "source", 2);
        ship(&e);
        clone_file(&e, "deleted", source);
        let rows = e.meta.take_journal_grouped(10_000).unwrap();
        let clone = rows
            .iter()
            .flat_map(|(_, batch)| batch)
            .map(|(_, rec)| rec)
            .find(|rec| matches!(rec, LogRecord::Clone { .. }))
            .expect("setup: the clone's row");
        assert!(!e.meta.recheck_records([clone]).unwrap(), "proved now");
        assert_eq!(e.meta.enrol_unshipped().unwrap(), 0, "proved now");
        time_passes(&e, 8 * DAY);
        if late {
            assert!(e.meta.recheck_records([clone]).unwrap());
        } else {
            assert_eq!(e.meta.enrol_unshipped().unwrap(), 2);
        }
    }
}

/// A clone of a snapshot that the log still has costs no request, however
/// old the proofs are; one of a snapshot that this node has not shipped yet
/// is checked chunk by chunk.
#[test]
fn a_clone_of_a_snapshot_in_the_log_asks_nothing() {
    for logged in [true, false] {
        let (e, bucket) = watched_writer();
        let (source, _) = uploaded_file(&e, "source", 4);
        ship(&e);
        snapshot(&e, "kept");
        if logged {
            ship(&e);
        }
        clone_file(&e, "kept", source);
        // (A GC round since, or the proofs would be renewed.)
        publish(&e, &[]);
        time_passes(&e, 8 * DAY);
        bucket.take();
        ship(&e);
        let (put, head, _) = bucket.take();
        assert_eq!(
            (put, head),
            (0, if logged { 0 } else { 4 }),
            "logged {logged}"
        );
        Peer::new(2).assert_the_log_names_only_chunks_in_s3(&e, 2);
    }
}

/// Evict all the cache lets go of.
fn evict(e: &Env) {
    e.cache.prune_to(0).unwrap();
}

/// Rule P: the bytes of an uploaded chunk stay until its row is in the log,
/// so a node that was away for longer than the horizon still has them. Then
/// they may go.
#[test]
fn a_chunk_stays_cached_until_its_row_is_in_the_log() {
    let e = writer();
    let gc_node = Peer::new(2);
    let (ino, bytes) = uploaded_file(&e, "answered", 2);
    let hash = ChunkHash::of(&bytes[..CHUNK as usize]);
    assert_eq!(claims(&e, ino), 0, "setup: uploaded, so no longer Dirty");
    evict(&e);
    assert!(e.cache.contains(&hash), "its row has not shipped");
    assert_eq!(gc_node.gc(&e, 8 * DAY).len(), 2);
    time_passes(&e, 8 * DAY);

    ship(&e);
    gc_node.assert_the_log_names_only_chunks_in_s3(&e, 1);
    evict(&e);
    assert!(!e.cache.contains(&hash), "shipped");
    assert!(e.gate.holders().is_empty());
}

/// A row that reuses a cached chunk has no pending row for it, and holds it
/// all the same; an append holds what it adds, not the file.
#[test]
fn a_row_holds_the_chunks_it_adds() {
    let e = writer();
    let (first, bytes) = uploaded_file(&e, "first", 3);
    ship(&e);
    let hashes: Vec<_> = bytes.chunks(CHUNK as usize).map(ChunkHash::of).collect();
    let (copy, _) = uploaded_file(&e, "copy", 3);
    assert_eq!(claims(&e, copy), 0, "setup: fresh proofs");
    evict(&e);
    assert!(hashes.iter().all(|hash| e.cache.contains(hash)));
    ship(&e);

    let added = chunk(0xA7);
    e.fs.do_write(first, 3 * u64::from(CHUNK), &added).unwrap();
    e.fs.flush_inode(first, false).unwrap();
    e.upload_round();
    evict(&e);
    assert!(e.cache.contains(&ChunkHash::of(&added)));
    assert!(!hashes.iter().any(|hash| e.cache.contains(hash)));
}

/// One bracket's close holds the chunks its rows add and records the
/// transaction its completion names: the held row is that transaction's, and
/// both end with its ship.
#[test]
fn a_completed_write_holds_its_chunks_and_names_its_transaction() {
    let e = writer();
    let (ino, _) = uploaded_file(&e, "written", 1);
    let (other, bytes) = uploaded_file(&e, "source", 2);
    ship(&e);
    assert!(e.gate.holders().is_empty(), "setup: all shipped");
    // (The first chunks of the two files are the same.)
    let added = ChunkHash::of(&bytes[CHUNK as usize..]);
    let op = MutateOp::SetManifest {
        ino,
        base_manifest: e.meta.manifest(ino).unwrap(),
        manifest: e.meta.manifest(other).unwrap().unwrap(),
        size: 2 * u64::from(CHUNK),
        mtime_ns: None,
        ctime_ns: None,
    };
    let rid = Rid {
        node: 1,
        incarnation: 9,
        seq: 1,
    };
    execute_mutate(&e.meta, &op, Some(rid)).unwrap();
    let row = e.meta.outcome_row(rid).unwrap().expect("journaled");
    assert_eq!(e.gate.holders(), [Holder::Row(row.jseq)]);
    evict(&e);
    assert!(e.cache.contains(&added));

    ship(&e);
    assert!(e.meta.outcome_row(rid).unwrap().is_none());
    assert!(e.gate.holders().is_empty());
    evict(&e);
    assert!(!e.cache.contains(&added));
}

/// A mount takes the holds again: they are in memory only.
#[test]
fn a_mount_holds_the_chunks_of_unshipped_rows_again() {
    let e = writer();
    let (_, bytes) = uploaded_file(&e, "answered", 1);
    let hash = ChunkHash::of(&bytes);
    let rows = e.gate.holders();
    assert_eq!(rows.len(), 1);
    e.gate.release(rows);
    assert_eq!(e.cache.open_pin_count(&hash), 0, "setup: a new process");
    let gate = crate::ship_gate::install(
        &e.meta,
        e.cache.clone(),
        e.store.clone(),
        None,
        Box::new(|| {}),
    );
    assert_eq!(e.cache.open_pin_count(&hash), 1);
    drop(gate);
}

/// An own write another node executed: its bytes stay here until this
/// replica finds it in the log, also over a mount.
#[test]
fn a_forwarded_write_holds_its_chunks_until_the_log_has_it() {
    let e = writer();
    let (ino, bytes) = uploaded_file(&e, "f", 1);
    ship_and_release(&e, 1, &e.meta);
    let hash = ChunkHash::of(&bytes);
    let root = Root::new(3, &e);
    e.rt.block_on(async {
        assert!(root.peer.driver(&e).acquire().await.unwrap());
    });
    let data = chunk(0x5C);
    let new = ChunkHash::of(&data);
    e.cache.insert(&new, &data, ChunkState::Clean).unwrap();
    let mut manifest =
        constellation_fs_core::Manifest::decode(&e.meta.manifest(ino).unwrap().unwrap()).unwrap();
    let constellation_fs_core::ChunkInfo::Inline(chunks) = &mut manifest.chunks else {
        panic!("a small file's manifest is inline");
    };
    chunks.insert(0, new);
    let op = MutateOp::SetManifest {
        ino,
        base_manifest: e.meta.manifest(ino).unwrap(),
        manifest: manifest.encode(),
        size: u64::from(CHUNK),
        mtime_ns: None,
        ctime_ns: None,
    };
    let rid = Rid {
        node: 1,
        incarnation: 9,
        seq: 1,
    };
    let records = execute_mutate(&root.peer.meta, &op, Some(rid)).unwrap();
    assert_eq!(
        e.meta.install_shadow(rid, 2, &op, &records).unwrap(),
        constellation_meta::ShadowInstall::Installed
    );

    e.meta.settle_ship_holds().unwrap();
    evict(&e);
    assert!(e.cache.contains(&new), "the log does not have it yet");
    assert!(!e.cache.contains(&hash), "what it replaces is not held");
    e.gate.release(e.gate.holders());
    let gate = crate::ship_gate::install(
        &e.meta,
        e.cache.clone(),
        e.store.clone(),
        None,
        Box::new(|| {}),
    );
    assert_eq!(e.cache.open_pin_count(&new), 1, "a mount holds it again");

    e.rt.block_on(e.store.put_chunk(&new, &data, CompressionSetting::RAW))
        .unwrap();
    assert!(root.rounds(&e));
    e.rt.block_on(async {
        Standalone::new(e.meta.clone(), e.store.inner().clone(), 1, LeaseMode::Cas)
            .tail_to_head()
            .await
            .unwrap();
    });
    e.meta.settle_ship_holds().unwrap();
    assert!(gate.holders().is_empty());
}

/// A deposed node's rows leave the journal without having shipped: their
/// chunks are needed for the replay, and stay.
#[test]
fn a_stranded_row_keeps_its_chunks_while_its_replay_is_queued() {
    let e = writer();
    e.meta.set_holder_epoch(1);
    let (_, bytes) = uploaded_file(&e, "answered", 1);
    e.meta.set_holder_epoch(0);
    e.meta.strand_below_epoch(2).unwrap();
    assert!(e.meta.has_pending_replays());
    assert_eq!(e.meta.journal_len().unwrap(), 0, "setup: stranded");
    e.meta.settle_ship_holds().unwrap();
    evict(&e);
    assert!(e.cache.contains(&ChunkHash::of(&bytes)));

    for replay in e.meta.pending_replays().unwrap() {
        e.meta.forget_replay(replay.queue_seq).unwrap();
    }
    e.meta.settle_ship_holds().unwrap();
    assert!(e.gate.holders().is_empty(), "nothing needs them any more");
}

/// A cache full of chunks whose rows are about to ship: a write waits for
/// them. With nothing leaving, it is refused as it always was.
#[test]
fn a_write_into_a_cache_full_of_held_chunks_waits_for_the_ship() {
    let e = writer();
    let dir = TempDir::new().unwrap();
    let cache = Arc::new(DiskCache::open(dir.path(), 100).unwrap());
    let nudges = Arc::new(AtomicU64::new(0));
    let asked = nudges.clone();
    let gate = crate::ship_gate::install(
        &e.meta,
        cache.clone(),
        e.store.clone(),
        None,
        Box::new(move || {
            asked.fetch_add(1, Relaxed);
        }),
    );
    let (old, new) = (vec![1u8; 64], vec![2u8; 64]);
    let (old_hash, new_hash) = (ChunkHash::of(&old), ChunkHash::of(&new));
    cache.insert(&old_hash, &old, ChunkState::Clean).unwrap();
    let row = constellation_meta::store::ship_gate::Holder::Row(1);
    let what = constellation_meta::store::ship_gate::ToHold {
        chunks: vec![(1, old_hash)],
        ..Default::default()
    };
    gate.hold(row, what);
    let insert = |ms| crate::ship_gate::insert_dirty_within(&cache, &e.meta, &new_hash, &new, ms);
    assert!(matches!(
        insert(1),
        Err(constellation_fs_core::CoreError::CacheFull { .. })
    ));
    assert!(cache.contains(&old_hash));
    // (Asked for already: a pass is under way, and may take long.)
    gate.held_back(&[]);
    nudges.store(0, Relaxed);
    std::thread::scope(|s| {
        s.spawn(|| {
            // Once the writer waits, and has asked for a round.
            let began = std::time::Instant::now();
            while nudges.load(Relaxed) == 0 && began.elapsed() < Duration::from_secs(60) {
                std::thread::yield_now();
            }
            std::thread::sleep(Duration::from_millis(200));
            assert_eq!(nudges.load(Relaxed), 1, "not on every try");
            gate.release(vec![row]);
        });
        insert(60_000).unwrap();
    });
    assert!(cache.contains(&new_hash));
}

/// A gate over a cache of 100 bytes, 64 of them a clean chunk that a row holds.
struct FullOfHeld {
    e: Env,
    cache: Arc<DiskCache>,
    gate: Arc<Gate>,
    held: ChunkHash,
    _dir: TempDir,
}

const HELD_FOR: Holder = Holder::Row(1);

impl FullOfHeld {
    fn new() -> Self {
        let e = writer();
        let dir = TempDir::new().unwrap();
        let cache = Arc::new(DiskCache::open(dir.path(), 100).unwrap());
        let nudge = Box::new(|| ());
        let gate = crate::ship_gate::install(&e.meta, cache.clone(), e.store.clone(), None, nudge);
        let old = [1u8; 64];
        let held = ChunkHash::of(&old);
        cache.insert(&held, &old, ChunkState::Clean).unwrap();
        let what = constellation_meta::store::ship_gate::ToHold {
            chunks: vec![(1, held)],
            ..Default::default()
        };
        gate.hold(HELD_FOR, what);
        FullOfHeld {
            e,
            cache,
            gate,
            held,
            _dir: dir,
        }
    }

    /// A write of 64 bytes more, with a minute's patience.
    fn write(&self) -> Result<(), constellation_fs_core::CoreError> {
        let new = [2u8; 64];
        let hash = ChunkHash::of(&new);
        crate::ship_gate::insert_dirty_within(&self.cache, &self.e.meta, &hash, &new, 60_000)
    }
}

/// The last holder goes after the write found the cache full, and before it counts the
/// holders: there is room now, and the write gets it.
#[test]
fn a_write_whose_last_holder_goes_after_it_found_the_cache_full_succeeds() {
    let f = FullOfHeld::new();
    let gate = f.gate.clone();
    crate::ship_gate::pause::FULL.set(Some(Box::new(move || gate.release(vec![HELD_FOR]))));
    f.write().unwrap();
    assert!(!f.cache.contains(&f.held));
}

/// A write that comes while the last holder is being released does not find it gone with
/// its chunks still held.
#[test]
fn a_write_during_the_release_of_the_last_holder_succeeds() {
    let f = FullOfHeld::new();
    let (at_stop, stopped) = std::sync::mpsc::channel();
    let (wrote, written) = std::sync::mpsc::channel();
    std::thread::scope(|s| {
        let gate = f.gate.clone();
        s.spawn(move || {
            crate::ship_gate::pause::LET_GO.set(Some(Box::new(move || {
                at_stop.send(()).unwrap();
                // (The write may have to wait for the release: then this runs out.)
                let _ = written.recv_timeout(Duration::from_millis(500));
            })));
            gate.release(vec![HELD_FOR]);
        });
        stopped.recv().unwrap();
        let done = f.write();
        let _ = wrote.send(());
        done.unwrap();
    });
    assert!(!f.cache.contains(&f.held));
}

/// Full of what no row holds: refused, long before the patience with holders ends.
#[test]
fn a_write_into_a_cache_full_without_holders_is_refused_at_once() {
    let f = FullOfHeld::new();
    let open = f.cache.hold(&f.held);
    f.gate.release(vec![HELD_FOR]);
    let began = std::time::Instant::now();
    let full = f.write();
    assert!(
        matches!(
            full,
            Err(constellation_fs_core::CoreError::CacheFull { .. })
        ),
        "{full:?}"
    );
    assert!(began.elapsed() < Duration::from_secs(30));
    drop(open);
    f.write().unwrap();
}

/// `status` names the file whose row waits, and no longer does once it left.
#[test]
fn status_names_a_file_that_waits_for_the_gate() {
    let e = writer();
    let (ino, _) = uploaded_file(&e, "slept", 2);
    time_passes(&e, 8 * DAY);
    e.gate.look_failed();
    e.meta.take_journal_grouped(10_000).unwrap();
    let waiting = crate::held::status(&e.meta).unconfirmed;
    assert_eq!(waiting.len(), 1);
    assert_eq!((waiting[0].ino, waiting[0].chunks), (ino, 2));
    assert_eq!(waiting[0].path.as_deref(), Some("/slept"));
    ship(&e);
    assert!(crate::held::status(&e.meta).unconfirmed.is_empty());
}

/// A proof that has run out costs one `HEAD` per distinct chunk, whether or
/// not a GC round ran meanwhile: an unchanged pointer does not say that no
/// late delete has landed.
#[test]
fn a_node_back_from_an_outage_asks_once_for_each_chunk() {
    for round in [false, true] {
        let (e, bucket) = watched_writer();
        let (_, bytes) = uploaded_file(&e, "f", 5);
        // The same chunks once more, in another row.
        let copy = e.meta.create(ROOT_INO, "copy", 0o644, 0, 0).unwrap().ino;
        for (i, part) in bytes.chunks(CHUNK as usize).enumerate() {
            e.fs.do_write(copy, (i * CHUNK as usize) as u64, part)
                .unwrap();
        }
        e.fs.flush_inode(copy, false).unwrap();
        if round {
            publish(&e, &[]);
        }
        time_passes(&e, 8 * DAY);
        bucket.take();
        ship(&e);
        let (puts, heads, reads) = bucket.take();
        assert_eq!((puts, heads), (0, 5), "round {round}");
        assert!(reads <= 2, "before and after the answers: {reads}");
        assert_eq!(e.meta.journal_len().unwrap(), 0);
    }
}

/// The case that rules out a renewal by the pointer: a delete of an older
/// round lands late, while the current pointer does not list the chunk.
#[test]
fn a_late_delete_during_an_outage_is_noticed() {
    let e = writer();
    let (_, bytes) = uploaded_file(&e, "f", 2);
    let first = ChunkHash::of(&bytes[..CHUNK as usize]);
    let object = constellation_store_s3::layout::chunk_key(&first);
    e.rt.block_on(e.store.inner().delete(&object)).unwrap();
    time_passes(&e, Duration::from_secs(60));
    ship(&e);
    Peer::new(2).assert_the_log_names_only_chunks_in_s3(&e, 1);
}

/// A round that publishes while the answers come in: they are asked for
/// again, and one the round lists is uploaded.
#[test]
fn a_round_during_the_check_voids_the_answers_before_it() {
    let (e, bucket) = watched_writer();
    let (ino, bytes) = uploaded_file(&e, "f", 3);
    time_passes(&e, 8 * DAY);
    e.meta.take_journal_grouped(10_000).unwrap();
    let first = ChunkHash::of(&bytes[..CHUNK as usize]);
    assert_eq!(claims(&e, ino), 3, "setup: to be checked");
    let (cache, meta, store) = (e.cache.clone(), e.meta.clone(), e.store.clone());
    let (go, pass) = bucket.stopped("HEAD", move |rt| {
        rt.block_on(crate::upload::upload_dirty_chunks(
            &cache,
            &meta,
            &store,
            CompressionSetting::RAW,
            &crate::upload::UploadRuntime::for_test(true),
            None,
            None,
        ))
        .unwrap();
    });
    publish(&e, &[first]);
    bucket.take();
    go.send(()).unwrap();
    pass.join().unwrap();
    let (puts, heads, _) = bucket.take();
    assert!(puts >= 1, "the listed one");
    assert!(heads >= 2, "{heads}: the others once more");
    assert_eq!(claims(&e, ino), 0);
}

/// A look that is about to run out stamps no vouch: the row would find its
/// proof gone when it ships, and S3 be asked for the chunk.
#[test]
fn a_vouch_is_stamped_by_a_look_that_lasts_until_the_ship() {
    let (e, _) = production();
    let hash = ChunkHash::of(b"vouched");
    let look = || {
        e.gate
            .observed((9, 9), Default::default(), crate::s3_proof::asked_now());
    };
    look();
    let life = crate::s3_proof::life_ms(&e.store).unwrap();
    e.gate.age(i64::try_from(life * 3 / 4).unwrap());
    e.gate.vouched(&[hash].into(), (9, 9));
    assert_eq!(e.gate.proof(&hash), Proof::Vouched);
    assert!(e.gate.wants_round(), "one look, for all of them");
    look();
    assert!(matches!(e.gate.proof(&hash), Proof::Good(_)));
}

/// One read of the pointer serves all reports that arrive while the last one
/// is too old, not one read each.
#[test]
fn reports_share_the_read_of_the_pointer_they_need() {
    let (e, bucket) = production();
    let root = Root::new(3, &e);
    let (ino, bytes) = uploaded_file(&e, "f", 6);
    let hashes: Vec<ChunkHash> = bytes.chunks(CHUNK as usize).map(ChunkHash::of).collect();
    let meta = &root.peer.meta;
    meta.enroll_remote_chunks(ino, &hashes, 1).unwrap();
    let life = crate::s3_proof::life_ms(&e.store).unwrap();
    e.store
        .age_pointer_look(i64::try_from(life * 3 / 4).unwrap());
    let upload = crate::upload::UploadRuntime::for_test(true);
    bucket.take();
    let reports = hashes.iter().map(|hash| {
        crate::upload::ack_reported(
            &root.cache,
            meta,
            &e.store,
            &upload,
            vec![*hash],
            e.store.pointer_seen(),
        )
    });
    let acked = e.rt.block_on(futures::future::join_all(reports));
    assert_eq!(acked.iter().sum::<usize>(), hashes.len());
    assert_eq!(bucket.take(), (0, 0, 1));
}

/// The checks of a pass take a while. A forwarded chunk that is reported
/// meanwhile is settled then, not one that this node has lost.
#[test]
fn a_chunk_reported_during_the_checks_is_not_asked_for() {
    let (e, bucket) = production();
    let root = Root::new(3, &e);
    let forwarded = |name: &str, chunks: u8| {
        let (ino, bytes) = uploaded_file(&e, name, chunks);
        let create = MutateOp::Create {
            parent: ROOT_INO,
            name: name.into(),
            ino,
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        execute_mutate(&root.peer.meta, &create, None).unwrap();
        execute_mutate(&root.peer.meta, &set_manifest(&e, ino), None).unwrap();
        (
            ino,
            bytes.chunks(CHUNK as usize).map(ChunkHash::of).collect(),
        )
    };
    let (_, checked): (_, Vec<ChunkHash>) = forwarded("checked", 1);
    root.peer.meta.take_journal_grouped(10_000).unwrap();
    assert_eq!(root.gate.checks(), checked, "setup: nobody vouched");
    // (Its first chunk is the same as the other file's.)
    let (ino, chunks) = forwarded("reported", 2);
    let reported = chunks[1];
    assert_ne!(reported, checked[0]);
    let meta = &root.peer.meta;
    meta.enroll_remote_chunks(ino, &[reported], 1).unwrap();

    let upload = Arc::new(crate::upload::UploadRuntime::for_test(true));
    bucket.take();
    let (cache, store) = (root.cache.clone(), e.store.clone());
    let (its_meta, its_upload) = (meta.clone(), upload.clone());
    let (go, pass) = bucket.stopped("HEAD", move |rt| {
        rt.block_on(crate::upload::upload_dirty_chunks(
            &cache,
            &its_meta,
            &store,
            CompressionSetting::RAW,
            &its_upload,
            None,
            None,
        ))
        .unwrap();
    });
    let acked = e.rt.block_on(crate::upload::ack_reported(
        &root.cache,
        meta,
        &e.store,
        &upload,
        vec![reported],
        e.store.pointer_seen(),
    ));
    assert_eq!(acked, 1);
    go.send(()).unwrap();
    pass.join().unwrap();
    let (puts, heads, _) = bucket.take();
    assert_eq!((puts, heads), (0, 1), "the one to be checked");
}

fn look_as(root: &Root, e: &Env) {
    root.gate.want_round();
    e.rt.block_on(crate::ship_gate::look_at_rounds(&*root.gate, &e.store));
}

/// Condition of a vouch: two rounds with the same (empty) list are two
/// rounds.
#[test]
fn rounds_with_equal_lists_are_told_apart() {
    let e = writer();
    let gc_node = Peer::new(2);
    publish(&e, &[]);
    look(&e);
    let (ino, bytes) = uploaded_file(&e, "answered", 1);
    let set = set_manifest(&e, ino);
    let round = e.meta.vouch(set.manifests(), &[]).unwrap();
    assert_eq!(gc_node.gc(&e, 8 * DAY).len(), 1, "setup: deleted");
    publish(&e, &[]);
    let root = Root::new(3, &e);
    root.peer.meta.take_vouch(set.manifests(), &[], round);
    look_as(&root, &e);
    assert_eq!(root.gate.proof(&ChunkHash::of(&bytes)), Proof::None);
}

/// Without a look at the pointer no vouch counts: the chunks are enrolled,
/// so that only what depends on them waits.
#[test]
fn a_failed_look_enrols_vouched_chunks() {
    let e = writer();
    let (ino, bytes) = uploaded_file(&e, "f", 2);
    time_passes(&e, 8 * DAY);
    let chunks = bytes
        .chunks(CHUNK as usize)
        .map(ChunkHash::of)
        .collect::<std::collections::HashSet<_>>();
    e.gate.vouched(&chunks, (0, 0));
    e.meta.take_journal_grouped(10_000).unwrap();
    assert_eq!(claims(&e, ino), 0, "one look may do");
    e.gate.look_failed();
    e.meta.take_journal_grouped(10_000).unwrap();
    assert_eq!(claims(&e, ino), 2);
    ship(&e);
}

/// A node as in production, where nothing deletes a chunk: only there does a
/// peer's vouch count (`gc::unlisted_chunks_are_safe`).
fn production() -> (Env, Arc<Watched>) {
    let (e, bucket) = watched_production(1 << 10);
    look(&e);
    (e, bucket)
}

/// A delegate judges its waiting row on every event, and a round that is asked
/// for is one more event. It is asked for once, until its upload pass begins:
/// asked for by each judgement, the rounds multiplied (over 60,000 a second),
/// and a release request waited behind them until the delegation had run out.
#[test]
fn a_row_that_waits_asks_for_one_round() {
    let e = writer();
    let (ino, bytes) = uploaded_file(&e, "f", 2);
    let chunks: std::collections::HashSet<_> =
        bytes.chunks(CHUNK as usize).map(ChunkHash::of).collect();
    look(&e);
    time_passes(&e, 8 * DAY);
    e.gate.vouched(&chunks, (0, 0));
    e.nudges.store(0, Relaxed);
    let judged = || {
        for _ in 0..1_000 {
            let sent = stream(&e);
            assert!(!sent.iter().any(|tx| names(tx, ino)), "it has to wait");
        }
        e.nudges.swap(0, Relaxed)
    };
    assert_eq!(judged(), 1, "one look may do");
    look(&e);
    assert_eq!(judged(), 1, "the look was not enough: S3 is asked");
    e.upload_round();
    assert!(stream(&e).iter().any(|tx| names(tx, ino)));
}

fn names(tx: &DelegateTx, ino: Ino) -> bool {
    tx.records
        .iter()
        .flat_map(|record| record.manifests())
        .any(|named| named.ino == ino)
}

/// A row was judged to wait, and before it asked for a round the pass that is
/// on its way began, or began and ended: that pass may not have seen it.
#[test]
fn a_row_that_begins_to_wait_during_a_pass_asks_for_another() {
    let e = writer();
    let asked = || e.nudges.swap(0, Relaxed);
    asked();
    e.gate.held_back(&[]);
    e.gate.held_back(&[(1, ChunkHash::of(b"new"))]);
    assert_eq!(asked(), 1, "the pass that is to come sees both");
    look(&e);
    e.gate.held_back(&[]);
    assert_eq!(asked(), 1);
    e.gate.held_back(&[]);
    assert_eq!(asked(), 0);
}

/// The checks of a pass that has long to go find chunks in S3: what waited for
/// them ships at once, also if a row that began to wait during the pass has
/// asked for a round already. Asked for once for all of them.
#[test]
fn rows_whose_checks_are_in_do_not_wait_for_the_pass_to_end() {
    let (e, bucket) = watched_writer();
    uploaded_file(&e, "f", 3);
    time_passes(&e, 8 * DAY);
    e.meta.take_journal_grouped(10_000).unwrap();
    let (cache, meta, store) = (e.cache.clone(), e.meta.clone(), e.store.clone());
    let (go, pass) = bucket.stopped("HEAD", move |rt| {
        rt.block_on(crate::upload::upload_dirty_chunks(
            &cache,
            &meta,
            &store,
            CompressionSetting::RAW,
            &crate::upload::UploadRuntime::for_test(true),
            None,
            None,
        ))
        .unwrap();
    });
    e.nudges.store(0, Relaxed);
    e.gate.held_back(&[]);
    assert_eq!(e.nudges.swap(0, Relaxed), 1, "the pass has begun");
    go.send(()).unwrap();
    pass.join().unwrap();
    assert_eq!(e.nudges.load(Relaxed), 1);
}

/// Where chunks are deleted, a delete can be on its way to a chunk the last
/// round does not list: a vouch counts for nothing, before the look or after.
#[test]
fn no_vouch_counts_where_chunks_are_deleted() {
    let e = writer();
    let hash = ChunkHash::of(b"vouched");
    let look = || {
        e.gate
            .observed((9, 9), Default::default(), crate::s3_proof::asked_now());
    };
    look();
    e.gate.vouched(&[hash].into(), (9, 9));
    assert_eq!(e.gate.proof(&hash), Proof::None);
    e.gate.age(60_000);
    e.gate.vouched(&[hash].into(), (9, 9));
    look();
    assert_eq!(e.gate.proof(&hash), Proof::None);
}

/// A peer's row whose chunks the peer vouches for under the last GC round
/// costs the sequencer no request per chunk; under another round, or for a
/// chunk the round condemned, S3 is asked.
#[test]
fn a_vouch_counts_only_under_the_last_round() {
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Case {
        Same,
        Older,
        Condemned,
        None,
    }
    for case in [Case::Same, Case::Older, Case::Condemned, Case::None] {
        let (e, bucket) = production();
        let root = Root::new(3, &e);
        let (ino, bytes) = uploaded_file(&e, "f", 3);
        let set = set_manifest(&e, ino);
        let round = e.meta.vouch(set.manifests(), &[]).unwrap();
        match case {
            Case::Same | Case::None => {}
            Case::Older => publish(&e, &[]),
            Case::Condemned => publish(&e, &[ChunkHash::of(&bytes[..CHUNK as usize])]),
        }
        let create = MutateOp::Create {
            parent: ROOT_INO,
            name: "f".into(),
            ino,
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        if case != Case::None {
            root.peer.meta.take_vouch(set.manifests(), &[], round);
        }
        execute_mutate(&root.peer.meta, &create, None).unwrap();
        execute_mutate(&root.peer.meta, &set, None).unwrap();
        bucket.take();
        assert!(root.rounds(&e), "{case:?}");
        let (_, heads, _) = bucket.take();
        assert_eq!(heads > 0, case != Case::Same, "{case:?}: {heads}");
        Peer::new(4).assert_the_log_names_only_chunks_in_s3(&e, 1);
    }
}

/// A vouch covers what the operation adds. A base chunk the sender knows
/// nothing about is not covered, and one that is not in S3 or still pending
/// is not vouched for.
#[test]
fn a_sender_vouches_only_for_what_it_proved_under_one_round() {
    let e = writer();
    let (ino, _) = uploaded_file(&e, "f", 2);
    let set = set_manifest(&e, ino);
    assert!(e.meta.vouch(set.manifests(), &[]).is_some());
    publish(&e, &[]);
    look(&e);
    assert_eq!(e.meta.vouch(set.manifests(), &[]), None, "an older round");

    e.fs.do_write(ino, 0, &chunk(0x77)).unwrap();
    e.fs.flush_inode(ino, false).unwrap();
    let set = set_manifest(&e, ino);
    assert_eq!(e.meta.vouch(set.manifests(), &[]), None, "pending");
}

/// A forwarded write whose sequencer cannot ship it for long: the node with
/// the bytes puts them back itself.
#[test]
fn a_sender_looks_after_a_write_that_does_not_reach_the_log() {
    let e = writer();
    let (ino, bytes) = uploaded_file(&e, "f", 1);
    let set = set_manifest(&e, ino);
    let rid = Rid {
        node: 1,
        incarnation: 9,
        seq: 1,
    };
    // (The row the test's own flush journaled is not what holds it here.)
    let rows: Vec<u64> = e.meta.take_journal_grouped(10_000).unwrap()[0]
        .1
        .iter()
        .map(|(seq, _)| *seq)
        .collect();
    e.meta.ack_journal_rows_at(&rows, 0).unwrap();
    e.meta
        .queue_replay(rid, &set, &constellation_meta::locks::LockTag::NONE)
        .unwrap();
    e.meta.enrol_unshipped().unwrap();
    let hash = ChunkHash::of(&bytes);
    assert_eq!(e.cache.open_pin_count(&hash), 1, "setup: for the replay");
    e.upload_round();
    assert_eq!(claims(&e, ino), 0, "a young one is left alone");

    assert_eq!(Peer::new(2).gc(&e, 8 * DAY).len(), 1);
    time_passes(&e, 8 * DAY);
    // The look that finds a new round, then the check.
    for _ in 0..2 {
        e.upload_round();
        time_passes(&e, Duration::from_secs(60));
    }
    // (The round's list still names it; the object is newer.)
    let object = constellation_store_s3::layout::chunk_key(&hash);
    e.rt.block_on(e.store.inner().head(&object)).unwrap();
}

/// A request that was sent before the look that found a round says nothing
/// about the time between them: a round may have run there. Nor does a proof
/// that has run out, and a later look does not renew it.
#[test]
fn only_a_good_proof_from_after_the_look_is_vouched_for() {
    let e = writer();
    let (before, after) = (ChunkHash::of(b"before"), ChunkHash::of(b"after"));
    let later = crate::s3_proof::asked_now();
    let asked = constellation_types::clock::HonourMs(later.0 - 1);
    e.gate.observed((9, 9), Default::default(), later);
    e.gate.proven(&before, asked);
    e.gate.proven(&after, later);
    assert_eq!(e.gate.proof(&before), Proof::Good(asked));
    assert_eq!(e.gate.vouch(&[before].into()), None);
    assert_eq!(e.gate.vouch(&[after].into()), Some((9, 9)));
    e.gate.age(60_000);
    e.gate
        .observed((9, 9), Default::default(), crate::s3_proof::asked_now());
    assert_eq!(e.gate.proof(&after), Proof::None);
    assert_eq!(e.gate.vouch(&[after].into()), None);
}

/// What a vouch does not cover at the recipient: chunks still pending at the
/// sender, and chunks of the base, which the sender did not look at.
#[test]
fn a_vouch_covers_neither_pending_nor_base_chunks() {
    let (e, _) = production();
    let (ino, bytes) = uploaded_file(&e, "f", 2);
    let base = e.meta.manifest(ino).unwrap();
    let added = chunk(0x42);
    e.fs.do_write(ino, 2 * u64::from(CHUNK), &added).unwrap();
    e.fs.flush_inode(ino, false).unwrap();
    let (base_chunk, added) = (
        ChunkHash::of(&bytes[..CHUNK as usize]),
        ChunkHash::of(&added),
    );
    let MutateOp::SetManifest { manifest, size, .. } = set_manifest(&e, ino) else {
        unreachable!("set_manifest makes one");
    };
    let set = MutateOp::SetManifest {
        ino,
        base_manifest: base,
        manifest,
        size,
        mtime_ns: None,
        ctime_ns: None,
    };
    let proofs = |pending: &[ChunkHash]| {
        let root = Root::new(3, &e);
        root.peer.meta.take_vouch(set.manifests(), pending, (9, 9));
        root.gate
            .observed((9, 9), Default::default(), crate::s3_proof::asked_now());
        (root.gate.proof(&base_chunk), root.gate.proof(&added))
    };
    assert_eq!(proofs(&[added]), (Proof::None, Proof::None));
    let (base_proof, added_proof) = proofs(&[]);
    assert_eq!(base_proof, Proof::None);
    assert!(matches!(added_proof, Proof::Good(_)));
}

/// A run of segments as long as was asked for may have more behind it, so it
/// is no look at the log's head.
#[test]
fn a_full_run_is_no_tail_to_the_head() {
    let e = writer();
    let asked = crate::s3_proof::asked_now();
    let run = Ok(vec![(7, Vec::new()), (8, Vec::new())]);
    e.rt.block_on(crate::ship_gate::note_run(&e.meta, asked, 7, 2, &run));
    assert_eq!(e.gate.tailed(8), None);
    e.rt.block_on(crate::ship_gate::note_run(&e.meta, asked, 7, 3, &run));
    assert_eq!(e.gate.tailed(8), Some(asked));
    assert_eq!(e.gate.tailed(7), None, "the replica is behind that head");
}

/// The round whose list names the chunk may still delete it: nobody vouches
/// for it, and nobody's vouch counts, before the look or after it.
#[test]
fn a_chunk_the_round_lists_is_not_vouched_for() {
    let (e, _) = production();
    let (listed, free) = (ChunkHash::of(b"listed"), ChunkHash::of(b"free"));
    let both = [listed, free].into();
    let list: std::collections::HashSet<String> = [listed.to_hex()].into();
    let look = || {
        e.gate
            .observed((9, 9), list.clone().into(), crate::s3_proof::asked_now());
    };
    let judged = |when: &str| {
        assert_eq!(e.gate.proof(&listed), Proof::None, "{when}");
        assert!(matches!(e.gate.proof(&free), Proof::Good(_)), "{when}");
    };
    look();
    e.gate.vouched(&both, (9, 9));
    judged("a look at hand");
    e.gate.age(60_000);
    e.gate.vouched(&both, (9, 9));
    assert_eq!(e.gate.proof(&free), Proof::Vouched);
    look();
    judged("the next look");

    let asked = crate::s3_proof::asked_now();
    e.gate.proven(&listed, asked);
    e.gate.proven(&free, asked);
    assert_eq!(e.gate.vouch(&[listed].into()), None);
    assert_eq!(e.gate.vouch(&[free].into()), Some((9, 9)));
}

/// A file of so many chunks that its row names a list of them. A node that
/// does not have the list reads it before it judges the row, and a vouch
/// for a list it cannot read says nothing.
#[test]
fn a_row_that_names_a_chunk_list_waits_for_every_chunk_of_the_list() {
    for (vouched, lost) in [(false, false), (true, false), (false, true), (true, true)] {
        let e = writer();
        let root = Root::new(3, &e);
        let chunks = constellation_fs_core::INLINE_CHUNKS_MAX as u8 + 1;
        let (ino, bytes) = uploaded_file(&e, "long", chunks);
        let set = set_manifest(&e, ino);
        let named = Manifest::decode(&e.meta.manifest(ino).unwrap().unwrap()).unwrap();
        assert!(matches!(
            named.chunks,
            constellation_fs_core::manifest::ChunkInfo::Spilled(_)
        ));
        let round = e.meta.vouch(set.manifests(), &[]).expect("all proven");
        if lost {
            let last = ChunkHash::of(&bytes[bytes.len() - CHUNK as usize..]);
            let path = constellation_store_s3::layout::chunk_key(&last);
            e.rt.block_on(e.store.inner().delete(&path)).unwrap();
        }
        let create = MutateOp::Create {
            parent: ROOT_INO,
            name: "long".into(),
            ino,
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        if vouched {
            root.peer.meta.take_vouch(set.manifests(), &[], round);
        }
        execute_mutate(&root.peer.meta, &create, None).unwrap();
        execute_mutate(&root.peer.meta, &set, None).unwrap();
        assert_eq!(root.rounds(&e), !lost, "vouched {vouched}, lost {lost}");
        Peer::new(4).assert_the_log_names_only_chunks_in_s3(&e, usize::from(!lost));
    }
}

/// A delegate's row over a base that is not the version the root holds. The
/// log does not name that base's chunks, however fresh the root's tail is,
/// so its ship checks them too.
#[test]
fn a_streamed_row_over_a_base_the_root_does_not_hold_is_not_exempt() {
    let e = writer();
    let root = Root::new(3, &e);
    let (ino, _) = uploaded_file(&e, "f", 1);
    ship_and_release(&e, 1, &e.meta);
    // (It has the lease before the stream comes: a takeover strands rows.)
    assert!(root.rounds(&e));
    assert!(root.peer.meta.manifest(ino).unwrap().is_some());

    let before = e.meta.before_the_core_for_tests(); // (The turn above started one.)
    e.fs.do_write(ino, u64::from(CHUNK), &chunk(b'z')).unwrap();
    e.fs.flush_inode(ino, false).unwrap();
    drop(before);
    e.upload_round();
    let lost = ChunkHash::of(&chunk(b'L'));
    let encoded = |hashes: Vec<ChunkHash>| {
        let len = hashes.len() as u64 * u64::from(CHUNK);
        let (manifest, spilled) =
            constellation_fs_core::Manifest::from_chunks(CHUNK, len, hashes, 8, ChunkHash::of);
        assert!(spilled.is_none());
        manifest.encode()
    };
    let mut txs = stream(&e);
    let mut changed = 0;
    for record in txs.iter_mut().flat_map(|tx| &mut tx.records) {
        if let constellation_meta::LogRecord::WriteManifest {
            manifest,
            base_manifest,
            ..
        } = record
        {
            *base_manifest = Some(encoded(vec![lost]));
            *manifest = encoded(vec![lost, ChunkHash::of(&chunk(b'z'))]);
            changed += 1;
        }
    }
    assert_eq!(changed, 1);
    for (idx, tx) in (1..).zip(&txs) {
        root.peer
            .meta
            .apply_delegate_tx(&tx.records, None, 7, idx, Position::ZERO)
            .unwrap();
    }
    assert!(!root.rounds(&e), "a barrier says the row did not ship");
    assert_eq!(root.gate.waiting().len(), 1);
    Peer::new(4).assert_the_log_names_only_chunks_in_s3(&e, 1);
}

/// A report that proves a chunk also proves it to the sequencer's ship,
/// which has no copy of it: with the stamp of the sequencer's own look, and
/// so without another request while that is good.
#[test]
fn a_reported_chunk_ships_on_the_stamp_of_the_report() {
    let (e, bucket) = production();
    let root = Root::new(3, &e);
    let (ino, bytes) = uploaded_file(&e, "f", 1);
    let hash = ChunkHash::of(&bytes);
    let create = MutateOp::Create {
        parent: ROOT_INO,
        name: "f".into(),
        ino,
        mode: 0o644,
        uid: 0,
        gid: 0,
    };
    execute_mutate(&root.peer.meta, &create, None).unwrap();
    execute_mutate(&root.peer.meta, &set_manifest(&e, ino), None).unwrap();
    root.peer
        .meta
        .enroll_remote_chunks(ino, &[hash], 1)
        .unwrap();
    assert_eq!(root.cache.state_of(&hash), None);
    let upload = crate::upload::UploadRuntime::for_test(true);
    bucket.take();
    let acked = e.rt.block_on(crate::upload::ack_reported(
        &root.cache,
        &root.peer.meta,
        &e.store,
        &upload,
        vec![hash],
        e.store.pointer_seen(),
    ));
    assert_eq!(acked, 1);
    let asked = e.store.pointer_look().unwrap().asked;
    assert_eq!(root.gate.proof(&hash), Proof::Good(asked));
    assert!(root.rounds(&e));
    let (_, heads, _) = bucket.take();
    assert_eq!(heads, 0);
    Peer::new(4).assert_the_log_names_only_chunks_in_s3(&e, 1);
}

/// Whether a clone's snapshot is still in the log is only known from a
/// recent read of the log: the row waits for that read, and for nothing else.
#[test]
fn a_clone_waits_for_a_tail_that_shows_its_snapshot_still_there() {
    let e = writer();
    let (source, _) = uploaded_file(&e, "source", 1);
    ship(&e);
    snapshot(&e, "kept");
    ship(&e);
    clone_file(&e, "kept", source);
    publish(&e, &[]);
    time_passes(&e, 8 * DAY);
    let clones = || {
        let batch = e.meta.take_journal_grouped(10_000).unwrap();
        batch
            .iter()
            .flat_map(|(_, rows)| rows)
            .filter(|(_, r)| matches!(r, constellation_meta::LogRecord::Clone { .. }))
            .count()
    };
    assert_eq!(clones(), 0, "the last read of the log is old");
    assert!(e.meta.pending_uploads().unwrap().is_empty());
    let head = e.meta.applied_seq().unwrap();
    e.gate.note_tail(crate::s3_proof::asked_now(), head);
    assert_eq!(clones(), 1);
}

/// The checks run in parallel, but never more at once than the maximum
/// leaves beside the uploads, or than the user has pinned.
#[test]
fn the_checks_stay_within_the_bound_on_requests() {
    use crate::upload::UploadRuntime;
    for (upload, bound) in [
        (UploadRuntime::for_test_fixed(true, 3), 3),
        (UploadRuntime::for_test(true), 124),
    ] {
        let (e, bucket) = watched_writer();
        for i in 0..200 {
            let name = format!("f{i}");
            let ino = e.meta.create(ROOT_INO, &name, 0o644, 0, 0).unwrap().ino;
            e.fs.do_write(ino, 0, name.as_bytes()).unwrap();
            e.fs.flush_inode(ino, false).unwrap();
        }
        e.upload_round();
        time_passes(&e, 8 * DAY);
        e.meta.take_journal_grouped(10_000).unwrap();
        bucket.take();
        *bucket.latency.lock().unwrap() = Duration::from_millis(20);
        e.rt.block_on(crate::upload::upload_dirty_chunks(
            &e.cache,
            &e.meta,
            &e.store,
            CompressionSetting::RAW,
            &upload,
            None,
            None,
        ))
        .unwrap();
        assert_eq!(bucket.take().1, 200);
        assert_eq!(bucket.peak.load(Relaxed), bound);
    }
}

/// A node back from an outage with 20,000 unshipped files, 50 ms from S3,
/// with its upload pass in the background as the daemon runs it. Prints how
/// long the rows take, and one that names no chunk, last in the journal.
#[test]
#[ignore = "a measurement; about a minute"]
fn measure_a_backlog_after_an_outage() {
    const FILES: usize = 20_000;
    let (e, bucket) = watched_writer();
    e.meta.set_holder_epoch(1);
    for i in 0..FILES {
        let name = format!("f{i}");
        let ino = e.meta.create(ROOT_INO, &name, 0o644, 0, 0).unwrap().ino;
        e.fs.do_write(ino, 0, name.as_bytes()).unwrap();
        e.fs.flush_inode(ino, false).unwrap();
    }
    e.upload_round();
    let dir = e.meta.mkdir(ROOT_INO, "last", 0o755, 0, 0).unwrap().ino;
    time_passes(&e, 8 * DAY);
    bucket.take();
    *bucket.latency.lock().unwrap() = Duration::from_millis(50);

    let started = std::time::Instant::now();
    let left = || e.meta.journal_len().unwrap();
    let mut driver = Standalone::new(e.meta.clone(), e.store.inner().clone(), 1, LeaseMode::Cas);
    assert!(e.rt.block_on(driver.acquire()).unwrap());
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let passes = {
        let (cache, meta, store) = (e.cache.clone(), e.meta.clone(), e.store.clone());
        let done = done.clone();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Runtime::new().unwrap();
            let upload = crate::upload::UploadRuntime::for_test(true);
            let mut slowest = Duration::ZERO;
            while !done.load(Relaxed) {
                let pass = std::time::Instant::now();
                rt.block_on(crate::upload::upload_dirty_chunks(
                    &cache,
                    &meta,
                    &store,
                    CompressionSetting::RAW,
                    &upload,
                    None,
                    None,
                ))
                .unwrap();
                slowest = slowest.max(pass.elapsed());
                std::thread::sleep(Duration::from_millis(20));
            }
            slowest
        })
    };
    let other = Peer::new(2);
    let mut last_at = None;
    while left() > 0 {
        assert!(started.elapsed() < Duration::from_secs(600), "{}", left());
        // (Fails while rows wait.)
        let _ = e.rt.block_on(driver.sync());
        if last_at.is_none() {
            e.rt.block_on(other.driver(&e).tail_to_head()).unwrap();
            if other.meta.getattr(dir).unwrap().is_some() {
                last_at = Some(started.elapsed());
            }
        }
    }
    let all = started.elapsed();
    done.store(true, Relaxed);
    let slowest = passes.join().unwrap();
    println!(
        "MEASURED {FILES} files: no-chunk row {last_at:?}, all {all:?}, slowest pass {slowest:?}, \
         proof life {:?} ms, (PUT, HEAD, pointer) {:?}",
        crate::s3_proof::life_ms(&e.store),
        bucket.take()
    );
}
