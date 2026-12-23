//! A node writes into a file that another node created, and restarts before the
//! chunks are uploaded: the restart must not forget the upload it still owes.
//!
//! Two real engines on one in-memory bucket. The uploads of the written chunks
//! stall, the writer stops at once, and a new engine starts on a copy of its
//! state directory.
use super::fsync_drain_tests::{noise, try_open_fsync_close, write_and_close};
use crate::node::Preopened;
use crate::upload::pending_upload_tests::FailingStore;
use crate::writeback::WriteMode;
use crate::{Engine, EngineConfig, EngineProfile};
use constellation_platform::HostServices;
use constellation_store_s3::{ChunkStore, FsMeta};
use constellation_vfs::{
    Blocking, Caller, FrontendCaps, LockOwner, OpCtx, OpKind, OpenFlags, OpenOwner, Vfs, WriteData,
};
use replicix_chunkfmt::ChunkHash;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

const URL: &str = "s3://bucket/fs";

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

fn start(
    rt: &tokio::runtime::Runtime,
    bucket: &Arc<FailingStore>,
    state: PathBuf,
    mode: WriteMode,
    secrets: &Path,
) -> Engine {
    // Each node its own P2P key: one process's engines would share the host's.
    let host = HostServices {
        secrets: Arc::new(constellation_platform::FileSecretStore::new(
            secrets.to_path_buf(),
        )),
        ..HostServices::native()
    };
    Engine::start(
        EngineConfig {
            state_dir: Some(state),
            cache_size: 64 * 1024 * 1024,
            runtime: Some(rt.handle().clone()),
            preopened: Some(rt.block_on(Preopened::for_test(URL, bucket.clone()))),
            initial_write_mode: mode,
            ..EngineConfig::new(URL)
        },
        host,
        EngineProfile::desktop(),
    )
    .expect("Engine::start")
}

fn view(engine: &Engine) -> Arc<super::View> {
    engine
        .open_view(
            crate::ViewSpec::new("/"),
            FrontendCaps::linux_fuse(false),
            crate::DeferredEvents::new(),
        )
        .expect("open_view")
}

/// Open the existing `ino`, write `data` and close it.
fn overwrite_and_close(view: &super::View, ino: u64, data: &[u8]) {
    let caller = Caller::root();
    let cx = |kind| OpCtx::new(kind, &caller);
    let flags = OpenFlags::WRITE;
    let fh = Blocking::run(|r| view.open(&cx(OpKind::Open), ino, flags, OpenOwner::NONE, r))
        .unwrap()
        .fh;
    let bytes = WriteData::Borrowed(data);
    Blocking::run(|r| view.write(&cx(OpKind::Write), ino, fh, 0, bytes, flags, r)).unwrap();
    Blocking::run(|r| view.flush(&cx(OpKind::Flush), ino, fh, LockOwner(0), r)).unwrap();
    Blocking::run(|r| view.release(&cx(OpKind::Release), ino, fh, flags, None, r)).unwrap();
}

/// The two nodes find each other: what their registry polls would do.
fn connect(owner: &Engine, writer: &Engine) {
    for engine in [writer, owner] {
        let registry = engine.store().inner().clone();
        let refresh = crate::p2p::refresh_peers(engine.peers(), registry, None);
        engine.runtime().block_on(refresh);
    }
    let node_id = writer.node_id();
    let ping = constellation_net::Payload::Ping { node_id };
    let within = Duration::from_secs(20);
    let asked = writer
        .peers()
        .request_to_node_timeout(owner.node_id(), &ping, within);
    let pong = writer.runtime().block_on(asked);
    assert!(
        matches!(pong, Ok(constellation_net::Payload::Pong { .. })),
        "the writer reaches the owner over P2P: {pong:?}"
    );
}

fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let within = Duration::from_secs(60);
    let started = Instant::now();
    while started.elapsed() < within {
        if done() {
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("not within {within:?}: {what}");
}

fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let (src, dst) = (entry.path(), to.join(entry.file_name()));
        let kind = entry.file_type().unwrap();
        if kind.is_dir() {
            copy_tree(&src, &dst);
        } else if kind.is_file() {
            std::fs::copy(&src, &dst).unwrap();
        }
    }
}

struct Nodes {
    bucket: Arc<FailingStore>,
    _creator: Engine,
    writer: Engine,
    hashes: Vec<ChunkHash>,
    ino: u64,
    _rts: Vec<tokio::runtime::Runtime>,
    _dir: tempfile::TempDir,
}

/// The writer has overwritten the creator's file with `chunks` chunks, was
/// killed before one of them was in S3, and is back. Their uploads still stall.
fn writer_is_back(chunks: usize) -> Nodes {
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| dir.path().join(name);
    let bucket = FailingStore::new();
    let creator_rt = runtime();
    let store = ChunkStore::new(bucket.clone());
    creator_rt
        .block_on(store.create_fs(&FsMeta::new(1024 * 1024, "raw")))
        .expect("create_fs");
    let through = WriteMode::Through;
    let creator = start(&creator_rt, &bucket, at("creator"), through, &at("s1"));
    let creator_view = view(&creator);
    let ino = write_and_close(&creator_view, &Caller::root(), "file", b"the creator's");
    drop(creator_view);

    let writer_rt = runtime();
    let (state, back) = (at("writer"), WriteMode::Back);
    let writer = start(&writer_rt, &bucket, state.clone(), back, &at("s2"));
    assert_ne!(
        ino >> constellation_meta::INO_PREFIX_SHIFT,
        writer.node_id()
    );
    connect(&creator, &writer);
    let writer_view = view(&writer);
    let data = noise(77, chunks * 1024 * 1024);
    let hashes: Vec<_> = data
        .chunks(1024 * 1024)
        .map(|bytes| writer.store().hash(bytes))
        .collect();
    hashes.iter().for_each(|hash| bucket.hold(hash));
    // Without a backup a close at the lease's holder waits for the uploads.
    wait_for("a backup", || {
        let status = creator.core_status();
        let status = status.lock().unwrap();
        !status.ack.backups.is_empty()
    });
    overwrite_and_close(&writer_view, ino, &data);
    let owed = writer.meta().pending_uploads().unwrap();
    assert!(hashes.iter().all(|hash| owed.contains(&(*hash, ino))));

    writer.stop_for_local_handoff().expect("the stop");
    drop(writer_view);
    drop(writer);
    writer_rt.shutdown_timeout(Duration::from_secs(5));
    // (Only now: a live store replaces files while they are copied. The stop
    // ships and uploads nothing.)
    let image = at("writer-after");
    copy_tree(&state, &image);
    let writer_rt = runtime();
    let writer = start(&writer_rt, &bucket, image, back, &at("s2"));
    Nodes {
        bucket,
        _creator: creator,
        writer,
        hashes,
        ino,
        _rts: vec![creator_rt, writer_rt],
        _dir: dir,
    }
}

/// An `fsync` answers 0 only with everything in S3.
fn assert_fsync_waits(nodes: &Nodes) {
    let (view, ino) = (view(&nodes.writer), nodes.ino);
    let (answer, answered) = std::sync::mpsc::channel();
    let fsync = std::thread::spawn(move || {
        let _ = answer.send(try_open_fsync_close(&view, &Caller::root(), ino));
    });
    let early = answered.recv_timeout(Duration::from_secs(8));
    for hash in &nodes.hashes {
        nodes.bucket.release(hash);
    }
    assert!(early.is_err(), "answered {early:?} with nothing in S3");
    let synced = answered.recv_timeout(Duration::from_secs(60)).unwrap();
    assert!(synced.is_ok(), "{synced:?}");
    for hash in &nodes.hashes {
        let asked = nodes.writer.store().chunk_durable(hash);
        assert!(nodes.writer.runtime().block_on(asked).unwrap());
    }
    fsync.join().unwrap();
}

#[test]
fn an_fsync_after_a_restart_waits_for_a_chunk_of_a_foreign_file() {
    assert_fsync_waits(&writer_is_back(1));
}

#[test]
fn an_fsync_after_a_restart_waits_for_a_foreign_file_with_a_chunk_list() {
    assert_fsync_waits(&writer_is_back(12));
}
