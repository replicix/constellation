//! `mount --rw path@snapshot` on a node that never asks another one for the write lease
//! (`LeaseMode::ForwardOnly`), while another node has it.
use super::foreign_file_restart_tests::{runtime, start_as, view, wait_for, CACHE};
use super::fsync_drain_tests::write_and_close;
use crate::control_ack::{ControlAck, CLONE_LEASE_WAIT};
use crate::snapshot_batch::{ItemResult, SnapshotItem};
use crate::upload::pending_upload_tests::FailingStore;
use crate::writeback::WriteMode;
use crate::{Engine, EngineProfile, LeaseMode, ViewSpec};
use constellation_meta::MetaStore;
use constellation_store_s3::{ChunkStore, FsMeta};
use constellation_vfs::{Caller, FrontendCaps};
use std::sync::Arc;
use std::time::Instant;

/// Take the snapshot `/@before` at `engine`.
fn snapshot_of_the_root(engine: &Engine) {
    let create = SnapshotItem::Create {
        path: "/".into(),
        name: "before".into(),
        origin: 0,
        policy_ino: 0,
        creator: engine.node_id(),
        held: false,
        held_by: None,
        skip_if_unchanged_since: None,
    };
    let rid = engine.forward().next_system_rid(engine.node_id());
    let made = engine
        .runtime()
        .block_on(engine.snapshot_batches().submit(rid, vec![create]))
        .unwrap();
    assert!(matches!(made[..], [ItemResult::Created { .. }]), "{made:?}");
}

fn control(engine: &Arc<Engine>) -> Arc<crate::control::EngineControl> {
    crate::control::EngineControl::new(
        engine.clone(),
        Arc::new(crate::control::snapsched_tests::NoViews),
        crate::log_buffer::LogBuffer::default(),
        Arc::new(crate::prefetch::PrefetchStats::default()),
        "test",
    )
}

/// The mount says at once what to do instead, and that works: the clone made at the node
/// with the lease is mounted here.
#[test]
fn a_node_that_never_leads_is_told_to_clone_at_the_one_that_does() {
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| dir.path().join(name);
    let bucket = FailingStore::new();
    let (main_rt, phone_rt) = (runtime(), runtime());
    let store = ChunkStore::new(bucket.clone());
    main_rt
        .block_on(store.create_fs(&FsMeta::new(1024 * 1024, "raw")))
        .expect("create_fs");
    let through = WriteMode::Through;
    let desktop = EngineProfile::desktop();
    let main = start_as(
        &main_rt,
        &bucket,
        at("main"),
        through,
        &at("s1"),
        CACHE,
        desktop,
    );
    write_and_close(&view(&main), &Caller::root(), "file", b"in the snapshot");
    snapshot_of_the_root(&main);

    let forward_only = EngineProfile {
        leases: LeaseMode::ForwardOnly,
        ..EngineProfile::desktop()
    };
    let phone = start_as(
        &phone_rt,
        &bucket,
        at("phone"),
        through,
        &at("s2"),
        CACHE,
        forward_only,
    );
    wait_for("the snapshot on the other node", || {
        phone.snapshots().row("/@before").is_ok()
    });
    let mount = |spec| {
        let caps = FrontendCaps::linux_fuse(false);
        phone.open_view(spec, caps, crate::DeferredEvents::new())
    };
    let asked = Instant::now();
    let refused = mount(ViewSpec {
        rw_snapshot: true,
        clone_name: Some("/copy".into()),
        ..ViewSpec::new("/@before")
    });
    let why = format!("{:#}", refused.err().expect("mounted without the lease"));
    assert!(asked.elapsed() < CLONE_LEASE_WAIT / 2, "it waited");
    for part in [
        format!("(node {})", main.node_id()),
        "constellation clone <filesystem>:/@before".into(),
        "nothing was cloned".into(),
    ] {
        assert!(why.contains(&part), "{why}");
    }
    assert_eq!(phone.meta().resolve_path("/copy").unwrap(), None);
    assert_eq!(phone.meta().journal_len().unwrap(), 0);

    let ack = ControlAck {
        meta: main.meta().clone(),
        tx: main.sync_tx().clone(),
        lease: main.lease().clone(),
    };
    ack.clone_snapshot(
        main_rt.handle(),
        main.snapshots(),
        ("/", "before"),
        "/copy",
        &main.clone_lease_wait(),
    )
    .expect("the clone at the node with the lease");
    wait_for("the clone on the other node", || {
        phone.meta().resolve_path("/copy").unwrap().is_some()
    });
    let mounted = mount(ViewSpec::new("/copy")).expect("the clone's mount");
    let file = phone.meta().child_ino(mounted.view_root(), "file").unwrap();
    assert!(file.is_some());
}

/// The `clone` command waits for the lease as the mount does. Without P2P the node that
/// holds it hears of the request only later. Fails on the parent: refused at once.
#[test]
fn the_clone_command_waits_for_the_node_that_hands_the_lease_over() {
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| dir.path().join(name);
    let bucket = FailingStore::new();
    let (first_rt, second_rt) = (runtime(), runtime());
    let store = ChunkStore::new(bucket.clone());
    first_rt
        .block_on(store.create_fs(&FsMeta::new(1024 * 1024, "raw")))
        .expect("create_fs");
    let node = |rt: &_, name: &str, secrets: &str| {
        let alone = EngineProfile {
            p2p: crate::P2pMode::Off,
            ..EngineProfile::desktop()
        };
        let through = WriteMode::Through;
        start_as(rt, &bucket, at(name), through, &at(secrets), CACHE, alone)
    };
    let first = Arc::new(node(&first_rt, "first", "s1"));
    write_and_close(&view(&first), &Caller::root(), "file", b"in the snapshot");
    snapshot_of_the_root(&first);
    let second = Arc::new(node(&second_rt, "second", "s2"));
    wait_for("the snapshot on the other node", || {
        second.snapshots().row("/@before").is_ok()
    });
    assert!(first.lease().usable(), "premise: the first node leads");
    let cloned = control(&second).clone_snapshot("/@before", "/copy");
    assert!(cloned.is_ok(), "{cloned:?}");
    assert!(second.lease().usable(), "the lease moved");
}
