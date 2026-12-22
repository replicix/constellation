//! Bucket GC against chunks that only an unshipped row names, or that a
//! node believes to be in S3 because it once was: the log must never name
//! a chunk the bucket lacks.
//!
//! The rounds are the real ones (`gc::run_chunks`: tail, mark, condemn,
//! wait, tail, sweep) and so are the write path, the upload pass, the
//! journal and the ship. The clock is the collecting node's: [`Later`]
//! shows it every object `ahead` older than it is, which is what a node
//! whose clock has moved on by that much reads.

use super::*;
use crate::authority_driver::Standalone;
use crate::gc::GcConfig;
use constellation_meta::{execute_mutate, LogRecord, MutateOp, Position, Rid};
use object_store::path::Path as ObjPath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use replicix_objcas::LeaseMode;

pub(super) const DAY: Duration = Duration::from_secs(86_400);

/// The bucket as a node reads it whose clock is `ahead` of the writers'.
#[derive(Debug)]
struct Later {
    inner: Arc<dyn ObjectStore>,
    ahead: Duration,
}

impl std::fmt::Display for Later {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Later({:?})", self.ahead)
    }
}

#[async_trait::async_trait]
impl ObjectStore for Later {
    async fn put_opts(
        &self,
        location: &ObjPath,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjPath,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, options).await
    }

    async fn get_opts(
        &self,
        location: &ObjPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let mut got = self.inner.get_opts(location, options).await?;
        got.meta.last_modified -= self.ahead;
        Ok(got)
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
    ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        use futures::StreamExt;
        let ahead = self.ahead;
        self.inner
            .list(prefix)
            .map(move |object| {
                object.map(|mut meta| {
                    meta.last_modified -= ahead;
                    meta
                })
            })
            .boxed()
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjPath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjPath,
        to: &ObjPath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// The default horizon of seven days.
pub(super) fn gc_config() -> GcConfig {
    GcConfig {
        horizon_ms: 7 * DAY.as_millis() as i64,
        retention_segments: 128,
        lease_ttl_ms: 1,
        completion_retention_ms: 0,
        snap_walk: crate::gc::SnapWalkMode::Diff,
        deletes: crate::gc::Deletes::all_for_tests(),
    }
}

/// Another node of the file system: its replica, and what it knows of the
/// bucket from the log alone.
pub(super) struct Peer {
    id: u64,
    meta: Arc<Meta>,
}

impl Peer {
    pub(super) fn new(id: u64) -> Peer {
        let meta = Arc::new(Meta::open_in_memory().unwrap());
        meta.set_node_prefix(id).unwrap();
        Peer { id, meta }
    }

    fn driver(&self, e: &Env) -> Standalone {
        Standalone::new(
            self.meta.clone(),
            e.store.inner().clone(),
            self.id,
            LeaseMode::Cas,
        )
    }

    /// One real GC round on this node, `ahead` from now, at the default
    /// horizon of seven days. Returns the chunks it deleted.
    pub(super) fn gc(&self, e: &Env, ahead: Duration) -> Vec<String> {
        self.timed_gc(e, ahead).0
    }

    /// [`Self::gc`], and how long the round took on its own (paused) clock.
    pub(super) fn timed_gc(&self, e: &Env, ahead: Duration) -> (Vec<String>, Duration) {
        let store: Arc<dyn ObjectStore> = Arc::new(Later {
            inner: e.store.inner().clone(),
            ahead,
        });
        let config = gc_config();
        let round = crate::gc::timed_round_for_test(store, self.meta.clone(), &config);
        let (report, took) = e.rt.block_on(round).unwrap();
        (report.deleted, took)
    }

    /// Every chunk the log names, read from a tail to its head.
    pub(super) fn assert_the_log_names_only_chunks_in_s3(&self, e: &Env, files: usize) {
        e.rt.block_on(self.driver(e).tail_to_head()).unwrap();
        let manifests = self.meta.live_manifests().unwrap();
        assert_eq!(manifests.len(), files, "the log carries the files");
        let mut named = 0;
        for manifest in manifests {
            let hashes =
                e.rt.block_on(crate::holds::manifest_chunk_hashes(&e.store, &manifest))
                    .unwrap();
            for hash in hashes {
                named += 1;
                assert!(
                    e.rt.block_on(e.store.has_chunk(&hash)).unwrap(),
                    "the log names chunk {hash}, which the bucket lacks"
                );
            }
        }
        assert!(files == 0 || named > 0, "no chunk was checked");
    }
}

/// Node 1: a view, a cache, an upload pass, a journal.
pub(super) fn writer() -> Env {
    let e = env();
    e.meta.set_node_prefix(1).unwrap();
    e
}

/// The writer as its daemon runs a round: the upload pass, then the ship.
pub(super) fn ship(e: &Env) {
    e.upload_round();
    e.rt.block_on(async {
        let mut driver =
            Standalone::new(e.meta.clone(), e.store.inner().clone(), 1, LeaseMode::Cas);
        assert!(driver.acquire().await.unwrap());
        driver.sync().await.unwrap();
    });
}

pub(super) fn unlink(e: &Env, name: &str, ino: Ino) {
    e.meta.unlink(ROOT_INO, name).unwrap();
    e.meta.reap_orphan(ino).unwrap();
}

/// Rule A-13: a node uploads a file's chunks and stops before its rows are
/// in the log. Inside the horizon a round elsewhere keeps the chunks
/// (control); past it they are deleted, and the returning node ships.
#[test]
#[ignore = "open: GC deletes a chunk an unshipped or later row names"]
fn a_node_away_longer_than_the_horizon_ships_no_dangling_manifest() {
    let e = writer();
    let gc_node = Peer::new(2);
    let (_, bytes) = uploaded_file(&e, "answered", 1);
    let hash = ChunkHash::of(&bytes);
    gc_node.assert_the_log_names_only_chunks_in_s3(&e, 0);

    assert!(gc_node.gc(&e, 6 * DAY).is_empty(), "inside the horizon");
    assert!(e.in_s3(&hash));

    gc_node.gc(&e, 8 * DAY);
    ship(&e);
    gc_node.assert_the_log_names_only_chunks_in_s3(&e, 1);
}

/// The horizon counts from the chunk's upload, not from its last use: a
/// row that reuses an old chunk is exposed from the first round on,
/// however short its writer was away.
#[test]
#[ignore = "open: GC deletes a chunk an unshipped or later row names"]
fn a_row_that_reuses_an_old_chunk_does_not_dangle_after_a_short_absence() {
    let e = writer();
    let gc_node = Peer::new(2);
    let (old, bytes) = uploaded_file(&e, "old", 1);
    ship(&e);
    unlink(&e, "old", old);
    ship(&e);
    // The same bytes again, no longer cached here: the upload asks S3 and
    // finds them. The row is not shipped yet.
    e.cache.remove(&ChunkHash::of(&bytes)).unwrap();
    uploaded_file(&e, "new", 1);
    assert!(e.in_s3(&ChunkHash::of(&bytes)));

    gc_node.gc(&e, 8 * DAY);
    ship(&e);
    gc_node.assert_the_log_names_only_chunks_in_s3(&e, 1);
}

/// How a test makes a proof older than any it may use.
pub(super) fn time_passes(e: &Env, by: Duration) {
    e.cache.age_s3_proofs(by.as_millis() as i64);
    e.store.age_pointer_look(by.as_millis() as i64);
}

/// No absence at all: the writer uploaded the chunk once, the file was
/// deleted, a round collected the chunk, and the writer's cache still says
/// S3 has it when the same bytes are written again.
#[test]
fn a_cached_chunk_gc_has_deleted_is_uploaded_again() {
    let e = writer();
    let gc_node = Peer::new(2);
    let (old, bytes) = uploaded_file(&e, "old", 1);
    ship(&e);
    unlink(&e, "old", old);
    ship(&e);
    assert_eq!(gc_node.gc(&e, 8 * DAY).len(), 1, "unreferenced and old");
    assert!(!e.in_s3(&ChunkHash::of(&bytes)));
    time_passes(&e, 8 * DAY);

    uploaded_file(&e, "new", 1);
    ship(&e);
    gc_node.assert_the_log_names_only_chunks_in_s3(&e, 1);
}

/// One node's turn as the sequencer: ship, then release the lease.
fn ship_and_release(e: &Env, id: u64, meta: &Arc<Meta>) {
    e.rt.block_on(async {
        let mut driver = Standalone::new(meta.clone(), e.store.inner().clone(), id, LeaseMode::Cas);
        assert!(driver.acquire().await.unwrap(), "node {id} got no lease");
        driver.sync().await.unwrap();
        driver.flush_release().await.unwrap();
    });
}

/// Two nodes: one deletes the file and collects its chunk, the other
/// writes the same content again from its cache.
#[test]
fn a_chunk_another_node_deleted_and_collected_is_uploaded_again() {
    let e = writer();
    let other = Peer::new(2);
    let (old, bytes) = uploaded_file(&e, "old", 1);
    ship_and_release(&e, 1, &e.meta);

    e.rt.block_on(other.driver(&e).tail_to_head()).unwrap();
    other.meta.unlink(ROOT_INO, "old").unwrap();
    other.meta.reap_orphan(old).unwrap();
    ship_and_release(&e, 2, &other.meta);
    assert_eq!(other.gc(&e, 8 * DAY).len(), 1, "unreferenced and old");
    assert!(!e.in_s3(&ChunkHash::of(&bytes)));
    assert!(e.cache.contains(&ChunkHash::of(&bytes)), "still cached");
    time_passes(&e, 8 * DAY);

    uploaded_file(&e, "new", 1);
    ship_and_release(&e, 1, &e.meta);
    other.assert_the_log_names_only_chunks_in_s3(&e, 1);
}

/// A chunk sealed and uploaded in a write session that stays open: no
/// manifest names it until the close, which must ask S3 again.
#[test]
fn a_session_open_longer_than_the_horizon_publishes_no_dangling_manifest() {
    let e = writer();
    let gc_node = Peer::new(2);
    let data = chunk(b'S');
    let hash = ChunkHash::of(&data);
    let ino = seal_in(&e, "long", &data);
    e.upload_round();
    assert!(e.in_s3(&hash), "setup: the sealed chunk is up");
    assert_eq!(gc_node.gc(&e, 8 * DAY).len(), 1);
    time_passes(&e, 8 * DAY);

    e.fs.flush_inode(ino, false).unwrap();
    ship(&e);
    gc_node.assert_the_log_names_only_chunks_in_s3(&e, 1);
}

/// A flushed file `name` with content `data` in a new scratch directory:
/// the directory and the file.
pub(super) fn scratch_file(e: &Env, name: &str, data: &[u8]) -> (Ino, Ino) {
    let dir = e.meta.mkdir(ROOT_INO, "s", 0o755, 0, 0).unwrap().ino;
    let set = constellation_meta::SetXattrMode::Set;
    e.meta
        .set_xattr(dir, constellation_meta::SCRATCH_XATTR, b"1", set)
        .unwrap();
    let ino = e.meta.allocate_ino(dir).unwrap();
    e.meta.scratch_create(dir, name, ino, 0o644, 0, 0).unwrap();
    e.fs.do_write(ino, 0, data).unwrap();
    e.fs.flush_inode(ino, false).unwrap();
    (dir, ino)
}

/// The same through the real rename out of a scratch directory.
#[test]
fn an_old_scratch_file_is_published_with_no_dangling_manifest() {
    use constellation_vfs::{Blocking, Caller, Name, OpCtx, OpKind, RenameFlags, Vfs};
    let e = writer();
    let gc_node = Peer::new(2);
    let data = chunk(b'T');
    let hash = ChunkHash::of(&data);
    let (dir, _) = scratch_file(&e, "tmp", &data);
    e.upload_round();
    assert!(e.in_s3(&hash), "setup: the scratch file's chunk is up");
    assert_eq!(gc_node.gc(&e, 8 * DAY).len(), 1, "no log record names it");
    time_passes(&e, 8 * DAY);

    let caller = Caller::new(0, 0, None);
    Blocking::run(|r| {
        e.fs.rename(
            &OpCtx::new(OpKind::Rename, &caller),
            dir,
            Name::new("tmp"),
            ROOT_INO,
            Name::new("kept"),
            RenameFlags::empty(),
            r,
        )
    })
    .unwrap();
    ship(&e);
    gc_node.assert_the_log_names_only_chunks_in_s3(&e, 1);
}

/// A scratch file is in no log, so GC may collect its chunks at any time:
/// publishing it enrols each one whose proof has expired.
#[test]
fn publishing_an_old_file_enrols_the_chunks_with_no_fresh_proof() {
    let e = writer();
    let (ino, bytes) = uploaded_file(&e, "scratch", 2);
    let manifest = e.fs.load_manifest(ino).unwrap();
    e.fs.enrol_unproven_chunks(ino, &manifest).unwrap();
    assert_eq!(claims(&e, ino), 0, "fresh proofs cost nothing");

    time_passes(&e, 8 * DAY);
    e.fs.enrol_unproven_chunks(ino, &manifest).unwrap();
    assert_eq!(claims(&e, ino), 2);
    let first = ChunkHash::of(&bytes[..CHUNK as usize]);
    assert_eq!(e.cache.state_of(&first), Some(ChunkState::Dirty));
}

/// The bucket with a record of the requests for chunks and the pointer,
/// and a gate that stops one of the round's requests on its way.
#[derive(Debug, Default)]
pub(super) struct Watched {
    inner: InMemory,
    requests: std::sync::Mutex<Vec<&'static str>>,
    gate: std::sync::Mutex<Option<Gate>>,
    /// When the last PUT of a chunk arrived; it is answered a little later.
    last_chunk_put: std::sync::Mutex<Option<constellation_types::clock::HonourMs>>,
}

#[derive(Debug)]
struct Gate {
    /// `"DELETE"` of a chunk, or `"PUBLISH"` of the pointer.
    at: &'static str,
    reached: std::sync::mpsc::Sender<()>,
    go: tokio::sync::oneshot::Receiver<()>,
}

impl Watched {
    async fn pass_gate(&self, at: &str) {
        let gate = self.gate.lock().unwrap().take_if(|gate| gate.at == at);
        if let Some(gate) = gate {
            gate.reached.send(()).expect("the test waits");
            gate.go.await.expect("the test lets the request go");
        }
    }

    /// A round of `gc_node` on a thread of its own, up to its request `at`.
    fn round_stopped(
        &self,
        e: &Env,
        gc_node: &Peer,
        at: &'static str,
    ) -> (
        tokio::sync::oneshot::Sender<()>,
        std::thread::JoinHandle<Vec<String>>,
    ) {
        let (reached_tx, reached) = std::sync::mpsc::channel();
        let (go, go_rx) = tokio::sync::oneshot::channel();
        *self.gate.lock().unwrap() = Some(Gate {
            at,
            reached: reached_tx,
            go: go_rx,
        });
        let store: Arc<dyn ObjectStore> = Arc::new(Later {
            inner: e.store.inner().clone(),
            ahead: 8 * DAY,
        });
        let meta = gc_node.meta.clone();
        let round = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(crate::gc::round_for_test(store, meta, &gc_config()))
                .unwrap()
                .deleted
        });
        reached
            .recv_timeout(Duration::from_secs(60))
            .expect("the round reaches its request");
        (go, round)
    }

    fn note(&self, path: &ObjPath, request: &'static str) {
        if path.as_ref().starts_with("chunks/") || path.as_ref().ends_with("condemned.json") {
            self.requests.lock().unwrap().push(request);
        }
    }

    /// `(PUT, HEAD, pointer read)` since the last call.
    pub(super) fn take(&self) -> (usize, usize, usize) {
        let taken = std::mem::take(&mut *self.requests.lock().unwrap());
        let count = |what| taken.iter().filter(|r| **r == what).count();
        (count("PUT"), count("HEAD"), count("GET pointer"))
    }
}

impl std::fmt::Display for Watched {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Watched")
    }
}

/// [`Watched`] behind its `Arc`, which a delete's stream outlives.
#[derive(Debug, Clone)]
struct Bucket(Arc<Watched>);

impl std::fmt::Display for Bucket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

#[async_trait::async_trait]
impl ObjectStore for Bucket {
    async fn put_opts(
        &self,
        location: &ObjPath,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.0.note(location, "PUT");
        if location.as_ref().ends_with("condemned.json") {
            self.0.pass_gate("PUBLISH").await;
        }
        if location.as_ref().starts_with("chunks/") {
            *self.0.last_chunk_put.lock().unwrap() = Some(crate::s3_proof::asked_now());
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        self.0.inner.put_opts(location, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjPath,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.0.inner.put_multipart_opts(location, options).await
    }

    async fn get_opts(
        &self,
        location: &ObjPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let request = match (options.head, location.as_ref().starts_with("chunks/")) {
            (true, _) => "HEAD",
            (false, true) => "GET",
            (false, false) => "GET pointer",
        };
        self.0.note(location, request);
        self.0.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<'static, object_store::Result<ObjPath>>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<ObjPath>> {
        use futures::StreamExt;
        let bucket = self.0.clone();
        locations
            .then(move |location| {
                let bucket = bucket.clone();
                async move {
                    let location = location?;
                    if location.as_ref().starts_with("chunks/") {
                        bucket.pass_gate("DELETE").await;
                    }
                    object_store::ObjectStoreExt::delete(&bucket.inner, &location).await?;
                    Ok(location)
                }
            })
            .boxed()
    }

    fn list(
        &self,
        prefix: Option<&ObjPath>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.0.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjPath>,
    ) -> object_store::Result<ListResult> {
        self.0.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjPath,
        to: &ObjPath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.0.inner.copy_opts(from, to, options).await
    }
}

pub(super) fn watched_writer() -> (Env, Arc<Watched>) {
    let bucket = Arc::new(Watched::default());
    let e = env_over(Arc::new(Bucket(bucket.clone())), CHUNK, 1 << 30);
    e.meta.set_node_prefix(1).unwrap();
    (e, bucket)
}

/// The same bucket and node as production has it: nothing deletes a chunk.
/// The cache holds `cached` chunks.
pub(super) fn watched_production(cached: u64) -> (Env, Arc<Watched>) {
    let bucket = Arc::new(Watched::default());
    let store = constellation_store_s3::ChunkStore::new(Arc::new(Bucket(bucket.clone())));
    let e = env_of(store, CHUNK, 1 << 30, cached * u64::from(CHUNK));
    e.meta.set_node_prefix(1).unwrap();
    (e, bucket)
}

/// DESIGN.md §14 rule 3: the sweep asks for the object's age, finds the one
/// it marked, and sends the `DELETE`; the chunk is uploaded again before
/// that lands. The uploader read the pointer, found the chunk condemned and
/// PUT it, as the handshake asks, and its proof is fresh.
#[test]
#[ignore = "open: a chunk uploaded again between the sweep's HEAD and DELETE is lost"]
fn a_chunk_uploaded_again_while_its_delete_is_on_the_way_survives() {
    let (e, bucket) = watched_writer();
    let gc_node = Peer::new(2);
    let (old, bytes) = uploaded_file(&e, "old", 1);
    let hash = ChunkHash::of(&bytes);
    ship(&e);
    unlink(&e, "old", old);
    ship(&e);
    time_passes(&e, 8 * DAY);

    let (go, round) = bucket.round_stopped(&e, &gc_node, "DELETE");
    bucket.take();
    uploaded_file(&e, "new", 1);
    assert_eq!(bucket.take().0, 1, "setup: condemned, so uploaded again");
    assert!(
        crate::s3_proof::is_fresh(&e.cache, &e.store, &hash),
        "setup"
    );
    go.send(()).unwrap();
    assert_eq!(round.join().unwrap().len(), 1);

    ship(&e);
    gc_node.assert_the_log_names_only_chunks_in_s3(&e, 1);
}

/// The race the proof's life is cut for: the round has listed the chunk but
/// not published yet, so the writer's check finds it there and not
/// condemned. Its row is in the log before the round's second tail.
#[test]
fn a_proof_from_just_before_the_list_is_published_holds() {
    let (e, bucket) = watched_writer();
    let gc_node = Peer::new(2);
    let (old, _) = uploaded_file(&e, "old", 1);
    ship(&e);
    unlink(&e, "old", old);
    ship(&e);
    time_passes(&e, 8 * DAY);

    let (go, round) = bucket.round_stopped(&e, &gc_node, "PUBLISH");
    bucket.take();
    uploaded_file(&e, "new", 1);
    let (puts, heads, _) = bucket.take();
    assert_eq!((puts, heads > 0), (0, true), "setup: checked, not PUT");
    ship(&e);
    go.send(()).unwrap();
    assert!(round.join().unwrap().is_empty(), "the second tail finds it");
    gc_node.assert_the_log_names_only_chunks_in_s3(&e, 1);
}

/// S3 answers a PUT late: the proof counts from before the request.
#[test]
fn an_uploads_proof_is_stamped_before_its_request() {
    let (e, bucket) = watched_writer();
    let (_, bytes) = uploaded_file(&e, "f", 1);
    let answered = bucket.last_chunk_put.lock().unwrap().unwrap();
    let proof = e.cache.s3_proof(&ChunkHash::of(&bytes)).unwrap();
    assert!(proof <= answered, "{proof:?} after {answered:?}");
}

/// What each kind of write asks of S3, for four chunks.
#[test]
fn a_rewrite_asks_s3_only_once_the_proof_has_expired() {
    let (e, bucket) = watched_writer();
    e.rt.block_on(e.store.learn_gc_grace()).unwrap();
    bucket.take();
    let (first, bytes) = uploaded_file(&e, "first", 4);
    let new = bucket.take();
    assert_eq!(new.0, 4, "new data is PUT once per chunk: {new:?}");
    assert_eq!(new.2, 0, "and reads no pointer: {new:?}");

    // However long that took.
    for part in bytes.chunks(CHUNK as usize) {
        let hash = ChunkHash::of(part);
        e.cache.prove_in_s3(&hash, crate::s3_proof::asked_now());
    }
    uploaded_file(&e, "fresh", 4);
    assert_eq!(bucket.take(), (0, 0, 0), "a fresh proof costs nothing");

    time_passes(&e, 8 * DAY);
    uploaded_file(&e, "expired", 4);
    let (puts, heads, reads) = bucket.take();
    assert_eq!((puts, heads), (0, 4), "a HEAD each");
    assert!((1..=4).contains(&reads), "and at most a pointer read each");

    // A file just read from S3: a GET is no proof.
    for part in bytes.chunks(CHUNK as usize) {
        e.cache.remove(&ChunkHash::of(part)).unwrap();
    }
    assert_eq!(read_whole(&e, first), bytes);
    bucket.take();
    uploaded_file(&e, "copy", 4);
    let (puts, heads, reads) = bucket.take();
    assert_eq!((puts, heads), (0, 4), "a HEAD each");
    assert!((1..=4).contains(&reads), "and at most a pointer read each");
}

/// The absent node's rows reach the log through another node: the root
/// appends a returning delegate's stream (a sticky holder's), or the new
/// holder executes the op a deposed node replays or copies. (The calls the
/// root's core makes, without the core or the wire.)
fn returns_through_another_node(streamed: bool, away: Duration) {
    let e = writer();
    let gc_node = Peer::new(2);
    let root = Peer::new(3);
    let (ino, bytes) = uploaded_file(&e, "answered", 1);
    gc_node.gc(&e, away);

    if streamed {
        let records: Vec<LogRecord> = e
            .meta
            .take_journal_grouped(10_000)
            .unwrap()
            .into_iter()
            .flat_map(|(_, batch)| batch)
            .map(|(_, record)| record)
            .collect();
        assert!(records
            .iter()
            .any(|r| matches!(r, LogRecord::WriteManifest { .. })));
        assert!(root
            .meta
            .apply_delegate_tx(&records, None, 7, 1, Position::ZERO)
            .unwrap());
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
        let set = MutateOp::SetManifest {
            ino,
            base_manifest: None,
            manifest: e.meta.manifest(ino).unwrap().unwrap(),
            size: bytes.len() as u64,
            mtime_ns: None,
            ctime_ns: None,
        };
        execute_mutate(&root.meta, &create, rid(1)).unwrap();
        execute_mutate(&root.meta, &set, rid(2)).unwrap();
    }
    e.rt.block_on(async {
        let mut driver = root.driver(&e);
        assert!(driver.acquire().await.unwrap());
        driver.sync().await.unwrap();
    });
    gc_node.assert_the_log_names_only_chunks_in_s3(&e, 1);
}

#[test]
#[ignore = "open: GC deletes a chunk an unshipped or later row names"]
fn a_returning_delegates_stream_brings_no_dangling_manifest() {
    returns_through_another_node(true, 8 * DAY);
}

#[test]
#[ignore = "open: GC deletes a chunk an unshipped or later row names"]
fn a_replayed_op_brings_no_dangling_manifest() {
    returns_through_another_node(false, 8 * DAY);
}

/// Control: the same three ways into the log, with a round inside the
/// horizon, leave every named chunk in S3.
#[test]
fn a_round_inside_the_horizon_leaves_every_way_back_whole() {
    let e = writer();
    let gc_node = Peer::new(2);
    uploaded_file(&e, "answered", 1);
    assert!(gc_node.gc(&e, 6 * DAY).is_empty());
    ship(&e);
    gc_node.assert_the_log_names_only_chunks_in_s3(&e, 1);
    returns_through_another_node(true, 6 * DAY);
    returns_through_another_node(false, 6 * DAY);
}
