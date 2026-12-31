//! Which state directories an engine starts on (ADR-93), through
//! `Engine::start` itself, on a bucket in a local directory.

use crate::{Engine, EngineConfig, EngineProfile, P2pMode};
use constellation_fs_core::types::ROOT_INO;
use constellation_meta::Meta;
use constellation_platform::HostServices;
use constellation_store_s3::{ChunkStore, FsMeta};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

struct Fixture {
    rt: tokio::runtime::Runtime,
    // Last: the store and what writes to it end before the folder goes.
    root: tempfile::TempDir,
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap()
}

impl Fixture {
    fn new() -> Self {
        let f = Self {
            root: tempfile::tempdir().unwrap(),
            rt: runtime(),
        };
        let store = ChunkStore::new(f.store());
        f.rt.block_on(store.create_fs(&FsMeta::new(1024 * 1024, "raw")))
            .unwrap();
        f
    }

    fn uuid(&self) -> String {
        let store = ChunkStore::new(self.store());
        self.rt.block_on(store.load_fs()).unwrap().uuid.to_string()
    }

    fn url(&self) -> String {
        format!("file://{}", self.bucket().display())
    }

    fn bucket(&self) -> PathBuf {
        self.root.path().join("bucket")
    }

    fn dir(&self, name: &str) -> PathBuf {
        self.root.path().join(name)
    }

    fn store(&self) -> std::sync::Arc<dyn object_store::ObjectStore> {
        self.rt
            .block_on(crate::backend::open_backend(&self.url()))
            .unwrap()
    }

    fn start(&self, rt: &tokio::runtime::Runtime, dir: &str) -> anyhow::Result<Engine> {
        self.start_as(rt, dir, false)
    }

    fn start_as(
        &self,
        rt: &tokio::runtime::Runtime,
        dir: &str,
        read_only_member: bool,
    ) -> anyhow::Result<Engine> {
        self.start_with(rt, dir, |cfg| cfg.read_only_member = read_only_member)
    }

    fn start_with(
        &self,
        rt: &tokio::runtime::Runtime,
        dir: &str,
        set: impl FnOnce(&mut EngineConfig),
    ) -> anyhow::Result<Engine> {
        let mut cfg = EngineConfig {
            state_dir: Some(self.dir(dir)),
            cache_size: 64 * 1024 * 1024,
            runtime: Some(rt.handle().clone()),
            ..EngineConfig::new(self.url())
        };
        set(&mut cfg);
        Engine::start(
            cfg,
            HostServices::native(),
            EngineProfile {
                p2p: P2pMode::Off,
                ..EngineProfile::desktop()
            },
        )
    }

    /// Start a node on `dir`, let it ship what it has, and stop it, on a runtime of its own: its background
    /// tasks end with that, as they do with a daemon's process.
    fn run(&self, dir: &str) {
        let rt = runtime();
        let engine = self.start(&rt, dir).unwrap();
        let started = std::time::Instant::now();
        while let Some(work) = engine.meta().unshipped_work().unwrap() {
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "not shipped: {work}"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        engine.shutdown().unwrap();
        drop(engine);
        rt.shutdown_timeout(std::time::Duration::from_secs(10));
        self.closed(dir);
    }

    /// Wait until nothing holds `dir`'s store open (background tasks of a
    /// stopped engine let go of it a moment later).
    fn closed(&self, dir: &str) -> Meta {
        let mut last = None;
        for _ in 0..200 {
            match Meta::open(self.dir(dir).join("meta.db")) {
                Ok(m) => return m,
                Err(e) => last = Some(e),
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        panic!("{dir} is still open: {last:?}");
    }

    fn node_id(&self, dir: &str) -> u64 {
        self.closed(dir)
            .kv_get("node_id")
            .unwrap()
            .unwrap()
            .parse()
            .unwrap()
    }

    /// The refusal of a start on `dir`, which must leave every object of the
    /// bucket as it was.
    fn refused(&self, dir: &str) -> String {
        self.refused_as(dir, false)
    }

    fn refused_as(&self, dir: &str, read_only_member: bool) -> String {
        let before = files(&self.bucket());
        let err = match self.start_as(&self.rt, dir, read_only_member) {
            Ok(_) => panic!("{dir} started"),
            Err(e) => format!("{e:#}"),
        };
        assert_eq!(files(&self.bucket()), before, "the bucket changed: {err}");
        err
    }
}

/// Every file below `dir`, with its bytes.
fn files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut out = BTreeMap::new();
    let mut todo = vec![dir.to_path_buf()];
    while let Some(d) = todo.pop() {
        for e in std::fs::read_dir(d).unwrap() {
            let e = e.unwrap();
            if e.file_type().unwrap().is_dir() {
                todo.push(e.path());
            } else {
                out.insert(e.path(), std::fs::read(e.path()).unwrap());
            }
        }
    }
    out
}

/// The first mount of `dir` ended after the registry had its mode and before
/// the directory did (a crash).
/// Returns the node id.
fn interrupted_first_mount(f: &Fixture, dir: &str, read_only: bool) -> u64 {
    let claim = constellation_store_s3::claim_node_id_as(f.store(), read_only);
    let id = f.rt.block_on(claim).unwrap();
    std::fs::create_dir_all(f.dir(dir)).unwrap();
    let meta = Meta::open(f.dir(dir).join("meta.db")).unwrap();
    meta.kv_set("node_id", &id.to_string()).unwrap();
    id
}

/// The other nodes take a read-only member for no peer: a root that answers
/// alone would go on doing so beside a writer registered as one. (Fails
/// before: each started in the other mode, and the registry kept the first.)
#[test]
fn an_interrupted_first_mount_is_not_finished_in_the_other_mode() {
    for read_only in [true, false] {
        let f = Fixture::new();
        interrupted_first_mount(&f, "a", read_only);
        let err = f.refused_as("a", !read_only);
        assert!(err.contains("fixed on first mount"), "{read_only}: {err}");
    }
}

#[test]
fn an_interrupted_first_mount_is_finished_in_its_own_mode() {
    for read_only in [true, false] {
        let f = Fixture::new();
        let id = interrupted_first_mount(&f, "a", read_only);
        let rt = runtime();
        let engine = f.start_as(&rt, "a", read_only).unwrap();
        engine.shutdown().unwrap();
        drop(engine);
        rt.shutdown_timeout(Duration::from_secs(10));
        let recorded = f.closed("a").kv_get("read_only_member").unwrap();
        assert_eq!(recorded.as_deref(), Some(if read_only { "1" } else { "0" }));
        let info = constellation_store_s3::get_node(f.store(), id);
        assert_eq!(f.rt.block_on(info).unwrap().unwrap().ro, read_only);
    }
}

/// A first mount that ends right after it claimed its id is finished by the
/// next one in the same mode. (Fails before for a read-only member: the
/// registry had it as a writer until a second write, so it was refused from
/// then on and stayed listed as a writer that never answers.)
#[test]
fn a_first_mount_that_ended_after_the_claim_is_finished() {
    for read_only_member in [true, false] {
        let f = Fixture::new();
        let rt = runtime();
        let ended = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            f.start_with(&rt, "a", |cfg| {
                cfg.read_only_member = read_only_member;
                cfg.on_phase = Some(std::sync::Arc::new(|phase: &str| {
                    assert!(!phase.contains("leave whose outcome"), "ended");
                }));
            })
            .map(|_| ())
        }));
        assert!(ended.is_err(), "premise: it ended ({ended:?})");
        rt.shutdown_timeout(Duration::from_secs(10));
        let meta = f.closed("a");
        assert!(meta.kv_get("node_id").unwrap().is_some(), "premise");
        assert_eq!(meta.kv_get("read_only_member").unwrap(), None, "premise");
        drop(meta);

        let rt = runtime();
        let engine = f.start_as(&rt, "a", read_only_member).unwrap();
        engine.shutdown().unwrap();
        drop(engine);
        rt.shutdown_timeout(Duration::from_secs(10));
        let info = constellation_store_s3::get_node(f.store(), f.node_id("a"));
        let info = f.rt.block_on(info).unwrap().unwrap();
        assert_eq!(info.ro, read_only_member);
    }
}

/// Work in a directory whose id is registered as read-only is shipped by no
/// mount: it is refused in either mode, and says that the directory must be
/// kept. (Fails before: it started as a writer.)
#[test]
fn a_read_only_id_with_unshipped_work_is_refused_and_kept() {
    use constellation_meta::MetaStore;
    let f = Fixture::new();
    let id = interrupted_first_mount(&f, "a", true);
    let meta = f.closed("a");
    meta.set_node_prefix(id).unwrap();
    meta.create(constellation_fs_core::types::ROOT_INO, "f", 0o644, 0, 0)
        .unwrap();
    let work = meta.unshipped_work().unwrap();
    assert!(work.is_some(), "premise");
    drop(meta);
    for read_only in [false, true] {
        let err = f.refused_as("a", read_only);
        assert!(err.contains("do not delete it"), "{read_only}: {err}");
    }
    assert_eq!(f.closed("a").unshipped_work().unwrap(), work);
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let to = to.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy_dir(&e.path(), &to);
        } else if e.file_type().unwrap().is_file() {
            std::fs::copy(e.path(), to).unwrap();
        }
    }
}

/// An empty directory is a new node whatever ran at its path before: it claims
/// an id nobody had, and never meets the old id's record. The old node stays
/// in the registry, not retired, for the operator to see and retire.
#[test]
fn an_empty_directory_claims_a_new_id_and_the_old_node_stays_registered() {
    let f = Fixture::new();
    f.run("state");
    let old = f.node_id("state");
    f.run("state");
    assert_eq!(f.node_id("state"), old, "a restart keeps the id");
    let record = f.bucket().join(format!("mounts/{old:016x}.json"));
    let before = std::fs::read(&record).unwrap();
    std::fs::remove_dir_all(f.dir("state")).unwrap();
    f.run("state");
    let new = f.node_id("state");
    assert_ne!(new, old);
    assert_eq!(std::fs::read(&record).unwrap(), before, "not its record");
    let live: Vec<u64> =
        f.rt.block_on(constellation_store_s3::list_nodes(f.store()))
            .unwrap()
            .into_iter()
            .map(|n| n.node_id)
            .collect();
    assert_eq!(live, vec![old, new]);
}

/// A refused start: an older copy, a directory that carries the id and never
/// mounted, and the newest directory of a node that was retired. Each says
/// what it is, and none changes an object of the bucket or gives an engine to
/// serve from.
#[test]
fn a_refused_start_changes_nothing_in_the_bucket() {
    let f = Fixture::new();
    f.run("state");
    let id = f.node_id("state");
    copy_dir(&f.dir("state"), &f.dir("copy"));
    f.run("state");
    let err = f.refused("copy");
    assert!(
        err.contains("another copy of it has mounted since"),
        "{err}"
    );

    std::fs::create_dir_all(f.dir("made")).unwrap();
    let made = Meta::open(f.dir("made").join("meta.db")).unwrap();
    made.kv_set_durable("node_id", &id.to_string()).unwrap();
    drop(made);
    let err = f.refused("made");
    assert!(err.contains("has never mounted"), "{err}");
    assert!(!err.contains("another copy"), "{err}");

    f.run("state");
    f.rt.block_on(constellation_store_s3::leave_node(f.store(), id))
        .unwrap();
    let err = f.refused("state");
    assert!(err.contains("retired"), "{err}");
    let (store, info) =
        f.rt.block_on(crate::backend::open_backend_described(&f.url()))
            .unwrap();
    let dir = f.dir("state");
    let repair = crate::mount_record::reassert(store, &info, &dir);
    let err = format!("{:#}", f.rt.block_on(repair).unwrap_err());
    assert!(err.contains("retired"), "nor is it repaired: {err}");
}

/// A start that refuses a retired node writes nothing to its directory first:
/// its files and the rows of its store are as they were. (Fails before: the
/// start dropped the scratch files, then refused.)
#[test]
fn a_retired_nodes_directory_is_refused_as_it_was() {
    let f = Fixture::new();
    f.run("state");
    let meta = f.closed("state");
    let ino = meta.allocate_ino(ROOT_INO).unwrap();
    meta.scratch_create(ROOT_INO, "private", ino, 0o600, 0, 0)
        .unwrap();
    drop(meta);
    let id = f.node_id("state");
    f.rt.block_on(constellation_store_s3::leave_node(f.store(), id))
        .unwrap();

    let before = directory(&f, "state");
    let err = f.refused("state");
    assert!(err.contains("is retired in the registry"), "{err}");
    assert_eq!(
        directory(&f, "state"),
        before,
        "the directory changed: {err}"
    );
    assert!(f.closed("state").scratch_getattr(ino).unwrap().is_some());
}

/// The same directory on a host of another name: the node's record names the
/// host that claimed the id, and no start asks which one that was.
#[test]
fn a_retired_nodes_directory_is_refused_under_another_host_name() {
    let f = Fixture::new();
    f.run("state");
    let id = f.node_id("state");
    let record = f.bucket().join(format!("nodes/{id:08x}.json"));
    let mut info: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&record).unwrap()).unwrap();
    assert_ne!(info["hostname"], "elsewhere");
    info["hostname"] = "elsewhere".into();
    info["retired"] = true.into();
    std::fs::write(&record, serde_json::to_vec(&info).unwrap()).unwrap();

    let before = directory(&f, "state");
    let err = f.refused("state");
    assert!(err.contains("is retired in the registry"), "{err}");
    assert_eq!(
        directory(&f, "state"),
        before,
        "the directory changed: {err}"
    );
}

/// With the bucket out of reach at the start, a retired node's directory is
/// refused too, and left as it was. Once the bucket answers again it is refused
/// as retired.
#[test]
fn a_retired_nodes_directory_is_refused_with_the_bucket_away() {
    let f = Fixture::new();
    f.run("state");
    let id = f.node_id("state");
    f.rt.block_on(constellation_store_s3::leave_node(f.store(), id))
        .unwrap();
    let before = directory(&f, "state");

    let away = f.dir("bucket-away");
    std::fs::rename(f.bucket(), &away).unwrap();
    std::fs::write(f.bucket(), b"not a directory").unwrap();
    let started = f.start(&f.rt, "state").map(drop);
    std::fs::remove_file(f.bucket()).unwrap();
    std::fs::rename(&away, f.bucket()).unwrap();
    assert!(started.is_err(), "it started with the bucket away");
    assert_eq!(directory(&f, "state"), before);

    let err = f.refused("state");
    assert!(err.contains("is retired in the registry"), "{err}");
}

type Directory = (BTreeMap<PathBuf, Vec<u8>>, Rows);
type Rows = BTreeMap<String, Vec<(Vec<u8>, Vec<u8>)>>;

/// What the state directory `dir` holds: every file but the store's own, and
/// every row of the store.
fn directory(f: &Fixture, dir: &str) -> Directory {
    let rows = f.closed(dir).rows_for_tests().unwrap();
    let mut outside = files(&f.dir(dir));
    outside.retain(|path, _| !path.starts_with(f.dir(dir).join("meta.db")));
    (outside, rows)
}

/// What `meta` says of its node and holds of it: every name of its root, what is not
/// shipped, and the notes a start acts on.
fn held(meta: &Meta) -> (Vec<String>, Option<String>, Vec<Option<String>>, u64) {
    use constellation_meta::MetaStore;
    let names = meta
        .readdir(constellation_fs_core::types::ROOT_INO)
        .unwrap();
    let mut names: Vec<_> = names.into_iter().map(|e| e.name).collect();
    names.sort();
    let notes = ["node_id", "left", UNSETTLED, RETIRE].map(|key| meta.kv_get(key).unwrap());
    let (work, applied) = (meta.unshipped_work(), meta.applied_seq());
    (names, work.unwrap(), notes.to_vec(), applied.unwrap())
}

const UNSETTLED: &str = "leave_unsettled";
const RETIRE: &str = "retire_after_reenroll";

/// The state directory of another file system, whose node has the same id, is
/// refused before anything in it or in the bucket changes. (Fails before: the start
/// put this file system's tree in place of the other one's, marked its node as
/// departed or retired a node of this one, and only then refused.)
#[test]
fn another_file_systems_directory_is_refused_untouched() {
    use constellation_meta::MetaStore;
    let create = |f: &Fixture, name: &str| {
        let node = f.node_id("state");
        let meta = f.closed("state");
        meta.set_node_prefix(node).unwrap();
        meta.create(constellation_fs_core::types::ROOT_INO, name, 0o644, 0, 0)
            .unwrap();
    };
    let (a, b) = (Fixture::new(), Fixture::new());
    b.run("state");
    create(&b, "shipped");
    b.run("state");
    create(&b, "pending");
    a.run("state");
    for name in ["a1", "a2", "a3", "a4", "a5", "a6"] {
        create(&a, name);
        a.run("state");
    }
    let node = a.node_id("state");
    assert_eq!(b.node_id("state"), node, "premise: the same id");
    // What GC does once a commit has it: the log no longer reaches back to where the
    // other store stands.
    let mut log: Vec<PathBuf> = files(&a.bucket().join("log")).into_keys().collect();
    log.sort();
    assert!(log.len() > 4, "premise: {log:?}");
    for old in &log[..log.len() - 1] {
        std::fs::remove_file(old).unwrap();
    }
    a.run("fresh");
    assert_eq!(
        held(&a.closed("fresh")).0.len(),
        6,
        "premise: a commit has it"
    );

    for note in [None, Some(UNSETTLED), Some(RETIRE)] {
        let dir = note.unwrap_or("plain");
        copy_dir(&b.dir("state"), &a.dir(dir));
        if let Some(note) = note {
            // (Node 2 is the fresh one.)
            a.closed(dir).kv_set_durable(note, "2").unwrap();
        }
        // The store of a version that didn't note its file system yet.
        let old = note == Some(RETIRE);
        if old {
            a.closed(dir).kv_del("fs_uuid").unwrap();
        }
        let before = held(&a.closed(dir));
        assert_eq!(before.0, ["pending", "shipped"], "premise");
        assert!(before.1.is_some(), "premise: unshipped work");
        let err = a.refused(dir);
        let both = err.contains(&a.uuid()) && err.contains(&b.uuid());
        assert_eq!(both, !old, "{err}");
        assert_eq!(
            err.contains("may belong to another file system"),
            old,
            "{err}"
        );
        assert_eq!(held(&a.closed(dir)), before, "{note:?}: the store changed");
    }

    // The same with that node retired here: the other one has not left.
    a.rt.block_on(constellation_store_s3::leave_node(a.store(), node))
        .unwrap();
    let before = held(&a.closed(UNSETTLED));
    a.refused(UNSETTLED);
    assert_eq!(held(&a.closed(UNSETTLED)), before, "marked as departed");

    // Back in its place it goes on, and its file system has all of it.
    copy_dir(&a.dir("plain"), &b.dir("back"));
    b.run("back");
    b.run("fresh");
    assert_eq!(held(&b.closed("fresh")).0, ["pending", "shipped"]);

    // An id the file system never had: nobody may take the directory for empty.
    std::fs::remove_dir_all(b.bucket().join("nodes")).unwrap();
    let err = b.refused("back");
    assert!(err.contains("may belong to another one"), "{err}");
    assert!(!err.contains("left the cluster"), "{err}");
}

/// The bucket's record goes back under the node's own directory: the start is
/// refused, the repair works on that directory and on no other, and the node
/// starts again under its id.
#[test]
fn a_bucket_that_went_back_is_repaired_by_the_operator() {
    let f = Fixture::new();
    f.run("state");
    let id = f.node_id("state");
    let record = f.bucket().join(format!("mounts/{id:016x}.json"));
    let old = std::fs::read(&record).unwrap();
    f.run("state");
    let (store, info) =
        f.rt.block_on(crate::backend::open_backend_described(&f.url()))
            .unwrap();
    let repair = |dir: &str| {
        f.rt.block_on(crate::mount_record::reassert(
            store.clone(),
            &info,
            &f.dir(dir),
        ))
    };
    let err = format!("{:#}", repair("state").unwrap_err());
    assert!(err.contains("just mount it"), "{err}");
    std::fs::write(&record, &old).unwrap();
    let err = f.refused("state");
    assert!(err.contains("went back"), "{err}");
    assert!(repair("nowhere").is_err());
    let (node, _) = repair("state").unwrap();
    assert_eq!(node, id);
    f.run("state");
    assert_eq!(f.node_id("state"), id);
}

/// A second leave that comes while the first still flushes, with the gate open,
/// is refused before it reaches the core: it failed later, at the gate, and
/// took back that the node leaves, so the node acknowledged other nodes' rows
/// again while the first leave went on to retire it.
#[test]
fn a_second_leave_during_the_first_ones_flush_is_refused() {
    let f = Fixture::new();
    f.run("state");
    let id = f.node_id("state");
    let engine = f.start(&f.rt, "state").unwrap();
    // (Both queued at once: the first needs further turns of the driver.)
    let [first, second] = [(); 2].map(|()| {
        let (reply, answer) = tokio::sync::oneshot::channel();
        let leave = crate::sync::SyncRequest::Leave {
            force: false,
            reply,
        };
        assert!(engine.sync_tx().send(leave).is_ok());
        answer
    });
    type Answer = tokio::sync::oneshot::Receiver<Result<String, String>>;
    let answered = |answer: Answer| {
        f.rt.block_on(async { tokio::time::timeout(Duration::from_secs(120), answer).await })
            .expect("no answer")
            .expect("the driver is gone")
    };
    assert_eq!(answered(second), Err("leave: under way".to_string()));
    answered(first).unwrap();
    let record =
        f.rt.block_on(constellation_store_s3::get_node(f.store(), id));
    assert!(record.unwrap().unwrap().retired);
}

/// Whoever has the answer of a leave that failed may ask for the next one at once:
/// nothing of the first is in its way, though its task has not ended. One that left
/// lets no other start. (Fails before: "leave: under way" for the leave that was over.)
#[test]
fn a_leave_that_has_answered_is_over() {
    use constellation_fs_core::types::ROOT_INO;
    use std::sync::atomic::Ordering;
    let f = Fixture::new();
    let engine = f.start(&f.rt, "state").unwrap();
    let leave = || {
        let (reply, answer) = tokio::sync::oneshot::channel();
        let force = false;
        let leave = crate::sync::SyncRequest::Leave { force, reply };
        assert!(engine.sync_tx().send(leave).is_ok());
        f.rt.block_on(async { tokio::time::timeout(Duration::from_secs(120), answer).await })
            .expect("no answer")
            .expect("the driver is gone")
    };
    let hold = &engine.lease().leave_gate.hold_after_answer;
    hold.store(true, Ordering::SeqCst);

    // It fails at the start: the registry gives no answer that can be used.
    let id = engine.meta().kv_get("node_id").unwrap().unwrap();
    let id: u64 = id.parse().unwrap();
    let record = f.bucket().join(format!("nodes/{id:08x}.json"));
    let good = std::fs::read(&record).unwrap();
    std::fs::write(&record, "{").unwrap();
    for _ in 0..2 {
        let refused = leave().unwrap_err();
        assert!(refused.contains("while S3 does not answer"), "{refused}");
    }
    std::fs::write(&record, good).unwrap();

    // It fails at the upload.
    let lost = replicix_chunkfmt::ChunkHash::of(b"nowhere");
    engine.meta().add_pending_upload(&lost, ROOT_INO).unwrap();
    for _ in 0..2 {
        let refused = leave().unwrap_err();
        assert!(refused.contains("1 chunks not uploaded"), "{refused}");
    }
    engine.meta().clear_pending_uploads().unwrap();

    // It fails at the very end: the node's record is of another claim.
    let claim = engine.meta().kv_get(crate::leave::CLAIM).unwrap();
    engine
        .meta()
        .kv_set(crate::leave::CLAIM, "another")
        .unwrap();
    let refused = [(); 2].map(|()| leave().unwrap_err());
    assert!(!refused[0].contains("under way"), "{refused:?}");
    assert_eq!(refused[0], refused[1]);
    assert_eq!(engine.lease().leave_gate.state(), None);

    let claim = claim.expect("a mount notes its claim");
    engine.meta().kv_set(crate::leave::CLAIM, &claim).unwrap();
    leave().unwrap();
    assert_eq!(leave(), Err("leave: under way".to_string()));
    hold.store(false, Ordering::SeqCst);
}

/// A process died between sending its node's retirement and hearing of it. The
/// next one finds out before it serves: the node has left, or it is a member
/// and the old retirement, arriving now, no longer lands.
#[test]
fn a_start_settles_a_leave_whose_outcome_was_unknown() {
    let f = Fixture::new();
    f.run("state");
    let id = f.node_id("state");
    let record = || {
        f.rt.block_on(constellation_store_s3::get_node(f.store(), id))
            .unwrap()
            .unwrap()
    };
    assert!(record().settled.is_none());
    let in_doubt = || {
        let meta = f.closed("state");
        meta.kv_set_durable("leave_unsettled", "1").unwrap();
    };
    in_doubt();
    f.run("state");
    assert!(!record().retired && record().settled.is_some());
    assert_eq!(f.closed("state").kv_get("leave_unsettled").unwrap(), None);

    in_doubt();
    f.rt.block_on(constellation_store_s3::leave_node(f.store(), id))
        .unwrap();
    let err = f.refused("state");
    assert!(err.contains("has left the cluster"), "{err}");
    let meta = f.closed("state");
    assert_eq!(meta.kv_get("left").unwrap().as_deref(), Some("1"));
    assert_eq!(meta.kv_get("leave_unsettled").unwrap(), None);
}

/// A file that another node created came here in rows nobody sequences any more,
/// and its chunk list is damaged in S3. A leave and an unmount stop and name it,
/// also after a restart. Lost chunks are named before it: no wait helps them.
#[test]
fn a_leave_and_an_unmount_name_a_damaged_chunk_list() {
    use constellation_fs_core::{types::ROOT_INO, Manifest};
    use constellation_meta::{LogRecord, Rid, INO_PREFIX_SHIFT};
    use replicix_chunkfmt::{ChunkHash, CompressionSetting};
    let f = Fixture::new();
    let (size, chunk) = (1024 * 1024, ChunkHash::of(b"on a node that is gone"));
    let (manifest, list) = Manifest::from_chunks(size as u32, size, vec![chunk], 0, ChunkHash::of);
    let list = list.unwrap();
    let blob = ChunkHash::of(&list);
    let store = ChunkStore::new(f.store());
    f.rt.block_on(store.put_chunk(&blob, &list, CompressionSetting::RAW))
        .unwrap();
    let key = constellation_store_s3::layout::chunk_key(&blob).to_string();
    let object = f.bucket().join(&key);
    let mut bytes = std::fs::read(&object).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    std::fs::write(&object, bytes).unwrap();

    let ino = (77 << INO_PREFIX_SHIFT) | 5;
    let rows = [
        LogRecord::Create {
            parent: ROOT_INO,
            name: "f".into(),
            ino,
            mode: 0o644,
            uid: 0,
            gid: 0,
            time_ns: 1,
        },
        LogRecord::WriteManifest {
            ino,
            base_manifest: None,
            manifest: manifest.encode(),
            size,
            time_ns: 1,
            mtime_ns: 1,
        },
    ];
    let rid = Rid {
        node: 77,
        incarnation: 1,
        seq: 1,
    };
    let bound = Duration::from_secs(60);
    let leave = |engine: &Engine| {
        let (reply, answer) = tokio::sync::oneshot::channel();
        let leave = crate::sync::SyncRequest::Leave {
            force: false,
            reply,
        };
        assert!(engine.sync_tx().send(leave).is_ok());
        let answer =
            f.rt.block_on(async { tokio::time::timeout(bound, answer).await });
        let refused = answer.expect("the leave hangs").expect("no driver");
        let record = constellation_store_s3::get_node(f.store(), engine.node_id());
        assert!(!f.rt.block_on(record).unwrap().unwrap().retired);
        refused.unwrap_err()
    };
    let advice = format!("inode {ino} ({key}) is damaged in S3");

    let rt = runtime();
    let engine = f.start(&rt, "state").unwrap();
    assert_ne!(engine.node_id(), 77);
    engine
        .meta()
        .apply_adopted_records(&rows, Some(rid))
        .unwrap();
    let refused = leave(&engine);
    assert!(
        refused.contains("stays a member") && refused.contains(&advice),
        "{refused}"
    );
    let began = std::time::Instant::now();
    let refused = engine.shutdown().unwrap_err().to_string();
    assert!(
        refused.contains("Keep the state directory") && refused.contains(&advice),
        "{refused}"
    );
    assert!(began.elapsed() < bound, "{:?}", began.elapsed());
    drop(engine);
    rt.shutdown_timeout(Duration::from_secs(10));
    drop(f.closed("state"));

    let rt = runtime();
    let engine = f.start(&rt, "state").unwrap();
    assert_eq!(engine.meta().pending_uploads().unwrap(), [(blob, ino)]);
    let refused = leave(&engine);
    assert!(refused.contains(&advice), "{refused}");
    let lost = ChunkHash::of(b"nowhere");
    engine.meta().add_pending_upload(&lost, ino).unwrap();
    let refused = leave(&engine);
    assert!(refused.contains("1 chunks not uploaded"), "{refused}");
}

/// `gc` and `fsck` without a daemon read the log into the store of the directory they
/// are given: not into another file system's, and not beside a tree of unknown origin.
/// (Fails before: another node's changes were applied to the other store.)
#[test]
fn a_command_without_a_daemon_brings_only_its_own_store_up_to_the_log() {
    let (a, b) = (Fixture::new(), Fixture::new());
    a.run("state");
    b.run("state");
    assert_eq!(a.node_id("state"), b.node_id("state"), "premise");
    let log = constellation_store_s3::LogStore::new(a.store());
    let open = |dir: &str| {
        let dir = a.dir(dir);
        let opened = crate::shipper::open_offline(&dir, &log);
        a.rt.block_on(opened).map_err(|e| format!("{e:#}"))
    };
    copy_dir(&b.dir("state"), &a.dir("other"));
    let before = held(&a.closed("other"));
    let err = open("other").err().expect("refused");
    assert!(err.contains(&a.uuid()) && err.contains(&b.uuid()), "{err}");
    assert_eq!(held(&a.closed("other")), before);
    // Its own, and none yet.
    assert!(!open("state").unwrap().1);
    assert!(open("none").unwrap().1);
    // One that no node claimed: kept, also half loaded. A mount loads it again.
    a.closed("none").kv_set_durable("whose", "unknown").unwrap();
    let err = open("none").err().expect("refused");
    assert!(
        err.contains("has no node id") && err.contains("move it away"),
        "{err}"
    );
    let whose = |dir: &str| a.closed(dir).kv_get("whose").unwrap();
    assert_eq!(whose("none").as_deref(), Some("unknown"));
    let db = a.dir("half").join("meta.db");
    std::fs::create_dir_all(a.dir("half")).unwrap();
    constellation_meta::Meta::open(&db)
        .unwrap()
        .begin_bootstrap()
        .unwrap();
    let err = open("half").err().expect("refused");
    assert!(err.contains("nothing was removed"), "{err}");
    assert!(db.exists());
    a.run("none");
    assert_eq!(whose("none"), None);
    // One with a change nobody shipped: a mount keeps it too.
    drop(open("new").unwrap());
    let meta = a.closed("new");
    meta.set_node_prefix(1).unwrap();
    constellation_meta::MetaStore::mkdir(
        &meta,
        constellation_fs_core::types::ROOT_INO,
        "d",
        0o755,
        0,
        0,
    )
    .unwrap();
    drop(meta);
    let before = held(&a.closed("new"));
    let err = open("new").err().expect("refused");
    assert!(err.contains("has no node id"), "{err}");
    assert!(a.refused("new").contains("has no node id"));
    assert_eq!(held(&a.closed("new")), before);
    // A node id that this file system doesn't know.
    std::fs::remove_dir_all(a.bucket().join("nodes")).unwrap();
    let err = open("state").err().expect("refused");
    assert!(err.contains("may belong to another one"), "{err}");
}

/// A start for one node takes that node's store and no other, and makes none.
#[test]
fn a_start_for_one_node_makes_no_store_and_takes_no_others() {
    let f = Fixture::new();
    f.run("ours");
    f.run("other");
    let (ours, other) = (f.node_id("ours"), f.node_id("other"));
    let start = |rt: &tokio::runtime::Runtime, dir: &str| {
        let config = EngineConfig {
            state_dir: Some(f.dir(dir)),
            only_node: Some(ours),
            cache_size: 64 * 1024 * 1024,
            runtime: Some(rt.handle().clone()),
            ..EngineConfig::new(f.url())
        };
        let profile = EngineProfile {
            p2p: P2pMode::Off,
            ..EngineProfile::desktop()
        };
        Engine::start(config, HostServices::native(), profile)
    };
    let bucket = files(&f.bucket());
    std::fs::create_dir(f.dir("empty")).unwrap();
    for dir in ["missing", "empty", "other"] {
        let refused = start(&f.rt, dir).err().expect(dir).to_string();
        assert!(refused.contains("does not hold the store"), "{refused}");
    }
    assert!(!f.dir("missing").exists() && files(&f.dir("empty")).is_empty());
    assert_eq!(files(&f.bucket()), bucket);
    assert_eq!(f.node_id("other"), other);
    // Another file system's node of the same id, its disk mounted there meanwhile.
    let foreign = Fixture::new();
    foreign.run("state");
    assert_eq!(foreign.node_id("state"), ours, "premise");
    copy_dir(&foreign.dir("state"), &f.dir("foreign"));
    let before = held(&f.closed("foreign"));
    let refused = start(&f.rt, "foreign").err().expect("foreign");
    let refused = format!("{refused:#}");
    assert!(
        refused.contains(&f.uuid()) && refused.contains(&foreign.uuid()),
        "{refused}"
    );
    assert_eq!(held(&f.closed("foreign")), before);
    assert_eq!(files(&f.bucket()), bucket);
    let engine = start(&f.rt, "ours").unwrap();
    assert_eq!(engine.node_id(), ours);
    engine.shutdown().unwrap();
}

/// Whether the running `engine` has stopped writing, and whether its store is
/// marked as one that has left.
fn stopped(engine: &Engine) -> (bool, bool) {
    let departed = engine.departed().load(std::sync::atomic::Ordering::Relaxed);
    let left = engine.meta().kv_get("left").unwrap();
    (departed, left.as_deref() == Some("1"))
}

fn stops_within(engine: &Engine, bound: Duration) -> bool {
    let started = std::time::Instant::now();
    while started.elapsed() < bound {
        if stopped(engine).0 {
            return true;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    false
}

/// Longer than two rounds of the check of a node's own record.
const TWO_CHECKS: Duration = Duration::from_secs(12);

/// The whole registry answers "not found", as with a missing bucket or a proxy
/// that has none: the node has not left. It goes on, and its store mounts again
/// once the registry is back. Fails before: marked as left for good.
#[test]
fn a_registry_that_is_not_found_retires_no_running_node() {
    let f = Fixture::new();
    let rt = runtime();
    let engine = f.start(&rt, "state").unwrap();
    let (nodes, away) = (f.bucket().join("nodes"), f.dir("away"));
    std::fs::rename(&nodes, &away).unwrap();
    assert!(!stops_within(&engine, TWO_CHECKS), "stopped without proof");
    assert_eq!(stopped(&engine), (false, false));
    std::fs::rename(&away, &nodes).unwrap();
    engine.shutdown().unwrap();
    drop(engine);
    rt.shutdown_timeout(Duration::from_secs(10));
    f.closed("state");
    f.run("state");
}

/// A start without the bucket ends at the registry, before anything is served: no
/// program writes, and the store has no new row. The next start goes on.
#[test]
fn a_start_without_the_bucket_serves_nothing_and_the_next_one_goes_on() {
    let f = Fixture::new();
    f.run("state");
    let rows = |f: &Fixture| f.closed("state").journal_txs_from(0, usize::MAX).unwrap();
    let before = rows(&f);
    let away = f.dir("away");
    std::fs::rename(f.bucket(), &away).unwrap();
    let rt = runtime();
    assert!(f.start(&rt, "state").is_err(), "it started");
    rt.shutdown_timeout(Duration::from_secs(10));
    assert_eq!(rows(&f), before);
    let _ = std::fs::remove_dir_all(f.bucket());
    std::fs::rename(&away, f.bucket()).unwrap();
    f.run("state");
}

/// Its record alone is gone: the node stops, but nobody retired it. Its store
/// is refused without the word on which a store is deleted, and mounts again
/// with the record back. Fails before: marked as left for good.
#[test]
fn a_node_whose_record_alone_is_gone_stops_and_can_come_back() {
    let f = Fixture::new();
    f.run("other");
    let rt = runtime();
    let engine = f.start(&rt, "state").unwrap();
    let id = engine.node_id();
    let record = f.bucket().join(format!("nodes/{id:08x}.json"));
    let away = f.dir("away");
    std::fs::rename(&record, &away).unwrap();
    assert!(stops_within(&engine, Duration::from_secs(60)));
    assert_eq!(stopped(&engine), (true, false));
    let _ = engine.shutdown();
    drop(engine);
    rt.shutdown_timeout(Duration::from_secs(10));
    f.closed("state");
    let said = f.refused("state");
    assert!(said.contains("no registry record"), "{said}");
    assert!(!said.contains("left the cluster"), "{said}");
    // Nor does it say so if a leave had been sent: nothing tells how it ended.
    let meta = f.closed("state");
    meta.kv_set_durable("leave_unsettled", "1").unwrap();
    drop(meta);
    let said = f.refused("state");
    assert!(said.contains("no registry record"), "{said}");
    assert!(!said.contains("left the cluster"), "{said}");
    assert_eq!(f.closed("state").kv_get("left").unwrap(), None);
    std::fs::rename(&away, &record).unwrap();
    f.run("state");
}

/// The bucket became another file system's, whose node of the same number is
/// retired: this node stops, and its store mounts again on the right bucket.
/// Fails before: marked as left for good.
#[test]
fn a_running_node_takes_no_other_claims_retirement_for_its_own() {
    let f = Fixture::new();
    let rt = runtime();
    let engine = f.start(&rt, "state").unwrap();
    let id = engine.node_id();
    let record = f.bucket().join(format!("nodes/{id:08x}.json"));
    let ours = std::fs::read(&record).unwrap();
    let mut other: serde_json::Value = serde_json::from_slice(&ours).unwrap();
    assert!(other["claim"].is_string(), "premise: {other}");
    other["claim"] = "another".into();
    other["retired"] = true.into();
    let put = |body: &[u8]| {
        let new = f.dir("record");
        std::fs::write(&new, body).unwrap();
        std::fs::rename(&new, &record).unwrap();
    };
    put(&serde_json::to_vec(&other).unwrap());
    assert!(stops_within(&engine, Duration::from_secs(60)));
    assert_eq!(stopped(&engine), (true, false));
    let _ = engine.shutdown();
    drop(engine);
    rt.shutdown_timeout(Duration::from_secs(10));
    f.closed("state");
    put(&ours);
    f.run("state");
}

/// The record of a file system's only node was deleted, so the registry gives
/// its number away again. The mount record, which is still there, guards it: the
/// new directory is refused, and the old one mounts.
#[test]
fn a_number_given_away_again_is_guarded_by_the_mount_record() {
    let f = Fixture::new();
    f.run("state");
    let id = f.node_id("state");
    let name = format!("nodes/{id:08x}.json");
    let record = f.bucket().join(&name);
    std::fs::remove_file(&record).unwrap();
    let mut before = files(&f.bucket());
    let said = f.start(&f.rt, "new").err().expect("refused");
    let said = format!("{said:#}");
    assert!(said.contains("has never mounted"), "{said}");
    // The registry record is made again, nothing else, and the refusal says so.
    before.insert(record.clone(), std::fs::read(&record).unwrap());
    assert_eq!(files(&f.bucket()), before);
    assert!(said.contains(&name), "{said}");
    assert!(!said.contains("bucket was not changed"), "{said}");
    // The number is the directory's now: the next start writes nothing.
    let said = f.refused("new");
    assert!(said.contains("has never mounted"), "{said}");
    assert!(!said.contains(&name), "{said}");
    assert_eq!(
        f.node_id("new"),
        id,
        "premise: the number was claimed again"
    );
    f.run("state");
    f.run("newer");
    assert_ne!(f.node_id("newer"), id);
}

/// Retired by another node (`leave --node-id`): it still stops, for good.
#[test]
fn a_running_node_that_is_retired_stops_for_good() {
    let f = Fixture::new();
    let rt = runtime();
    let engine = f.start(&rt, "state").unwrap();
    let id = engine.node_id();
    f.rt.block_on(constellation_store_s3::leave_node(f.store(), id))
        .unwrap();
    assert!(stops_within(&engine, Duration::from_secs(60)));
    let _ = engine.shutdown();
    drop(engine);
    rt.shutdown_timeout(Duration::from_secs(10));
    let left = f.closed("state").kv_get("left").unwrap();
    assert_eq!(left.as_deref(), Some("1"));
}

/// `status` says how long reads of a key have been held back. A hold from before a restart
/// counts from the start: it was read before the node had its clock, which runs since the
/// machine booted, and looked as old as the machine.
#[test]
fn a_read_hold_that_a_start_finds_is_as_old_as_the_start() {
    let f = Fixture::new();
    f.run("node");
    let meta = f.closed("node");
    meta.test_hold_ino_committed(5, 1, 1 << 50).unwrap();
    meta.close().unwrap();
    drop(meta);

    // (On a machine that has only just booted both clocks say about the same.)
    let started = std::time::Instant::now();
    let rt = runtime();
    let engine = f.start(&rt, "node").unwrap();
    let held = engine.meta().read_hold_stats();
    let most = u64::try_from(started.elapsed().as_millis()).unwrap();
    assert_eq!(held.holds, 1, "setup: the hold is there");
    assert!(
        held.oldest_ms <= most,
        "{} ms after {most} ms",
        held.oldest_ms
    );
    engine.shutdown().unwrap();
}
