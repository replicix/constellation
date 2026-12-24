//! Plan 30 §M9 with §M6: under a durability gate, the holder's own
//! manifest commit on close is acknowledged only once its row is
//! durable, so its next read never waits for it
//! (`session-forwarded-ryw`'s regression: the close returned at once
//! and the file's next `stat`/`cat` waited in
//! `Meta::durability_pending` instead).
use super::*;
use constellation_authority::core::LeaseState;
use constellation_authority::{Config, Ms, Now};
use constellation_fs_core::types::ROOT_INO;
use constellation_meta::{ReadKey, SessionWait};
use object_store::memory::InMemory;
use replicix_objcas::lease::now_unix_ms;
use replicix_objcas::{Lease, LeaseMode, LeaseStore};
use tempfile::TempDir;

/// How long a test thread may take to reach a state it waits for (a row
/// journaled, a task parked) before the test calls it hung. A bound on
/// liveness only: on a host loaded with builds a thread can wait for a CPU
/// for seconds, which is not a failure of what the test checks.
const LIVENESS_DEADLINE: Duration = Duration::from_secs(60);

/// A holder's filesystem: the lease view is held with the durability
/// gate `gated`; the core's side of the channel is returned (kept
/// open, never answered — nothing here goes through the core).
pub(super) fn holder_fs(
    meta: Arc<Meta>,
    gated: bool,
) -> (
    View,
    TempDir,
    tokio::sync::mpsc::UnboundedReceiver<SyncRequest>,
) {
    let dir = TempDir::new().unwrap();
    let cache = Arc::new(DiskCache::open(dir.path().join("cache"), 1 << 30).unwrap());
    let store = Arc::new(ChunkStore::new(Arc::new(InMemory::new())));
    let snapshots = Arc::new(crate::snapshot::SnapshotManager::new(
        meta.clone(),
        store.clone(),
        constellation_fs_core::DEFAULT_CHUNK_SIZE,
        1,
    ));
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let tag = rt.block_on(async {
        LeaseStore::new(Arc::new(InMemory::new()), "p0", LeaseMode::Cas)
            .try_create(&Lease::granted("p0", 1, 1, 1000))
            .await
            .unwrap()
    });
    let cfg = Config::defaults(1, 1);
    let now = Ms(now_unix_ms());
    let mut state = LeaseState::default();
    let lease = state.granted_lease(Now::same(now.0), &cfg, None, false, false);
    state.adopt(Now::same(now.0), lease, tag, None);
    let view = Arc::new(crate::lease::LeaseView::default());
    view.mirror(&state, Now::same(now.0), &cfg, gated);
    assert!(
        view.admit().is_some(),
        "the fast path is open to the holder"
    );
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let handle = rt.handle().clone();
    let fs = View::new(
        FsDependencies {
            listing: crate::view::Listing::for_test(),
            meta,
            store,
            cache,
            rt: handle,
            sync: Some(SyncHandle {
                tx,
                coalesce: None,
                fsync_s3: false,
                fsync: crate::fsync_wait::default_waits(),
                cto_strict: false,
                lease: view,
                delegates: Arc::new(crate::lease::DelegateView::default()),
                acquire_deadline: Duration::from_secs(1),
                epoch_frozen: None,
                epoch_active: None,
                departed: None,
                read_only_member: false,
                write_mode: Arc::new(crate::writeback::WriteModeState::new(
                    crate::writeback::WriteMode::Back,
                )),
                node_id: 1,
                incarnation: 1,
                locks: None,
                next_rid_seq: Arc::new(std::sync::atomic::AtomicU64::new(FIRST_RID_SEQ)),
                acked: Arc::new(std::sync::Mutex::new(Vec::new())),
                reads_abort: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            }),
            coop: None,
            staging_dir: dir.path().join("staging"),
            staging_budget: StagingBudget::new(1 << 30),
            snapshots,
            atime: Arc::new(crate::atime::AtimeAccumulator::new(
                crate::atime::AtimeMode::Off,
                crate::atime::AtimeStats::new(),
            )),
            prune_stats: crate::prune::PruneStats::new(),
            snapsched_stats: crate::snapsched::SnapSchedStats::new(),
            inflight: crate::kernel_inval::InFlight::disabled(),
            holds: None,
            watch: OpWatch::manual("test-watch", Duration::from_secs(30)),
            caps: FrontendCaps::linux_fuse(false),
            host: constellation_platform::HostServices::native(),
        },
        constellation_fs_core::DEFAULT_CHUNK_SIZE,
        CompressionSetting::RAW,
    );
    std::mem::forget(rt);
    (fs, dir, rx)
}

/// A non-owner's close, driven against a scripted core: what it asks
/// the sync task for, in order, answering each (a drain succeeds, a
/// forward is accepted).
fn nonowner_close(mode: crate::writeback::WriteMode) -> (Vec<&'static str>, Arc<Meta>, Ino) {
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let file = meta.create(ROOT_INO, "a", 0o644, 0, 0).unwrap();
    let (mut fs, _dir, mut core) = holder_fs(meta.clone(), false);
    {
        let h = fs.sync.as_mut().unwrap();
        // Not the holder: the fast path is closed, the close forwards.
        h.lease = Arc::new(crate::lease::LeaseView::default());
        h.write_mode.set(mode);
    }
    fs.do_write(file.ino, 0, b"small file").unwrap();
    let mut seen = Vec::new();
    std::thread::scope(|scope| {
        let close = scope.spawn(|| fs.flush_inode(file.ino, false));
        let started = std::time::Instant::now();
        loop {
            match core.try_recv() {
                Ok(SyncRequest::DrainInode { reply, .. }) => {
                    seen.push("drain");
                    reply.send(Ok(())).unwrap();
                }
                Ok(SyncRequest::Submit { op, reply, .. }) => {
                    assert!(matches!(
                        op,
                        constellation_meta::MutateOp::SetManifest { .. }
                    ));
                    seen.push("forward");
                    reply
                        .send(constellation_authority::ClientReply::Outcome(
                            constellation_meta::MutateOutcome::Accepted {
                                epoch: 1,
                                records: Vec::new(),
                            },
                        ))
                        .unwrap();
                }
                Ok(SyncRequest::Nudge) => seen.push("nudge"),
                Ok(_) => {}
                Err(_) if close.is_finished() => break,
                Err(_) => {
                    assert!(
                        started.elapsed() < Duration::from_secs(10),
                        "the close is stuck: {seen:?}"
                    );
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }
        close.join().unwrap().unwrap();
    });
    while let Ok(req) = core.try_recv() {
        if matches!(req, SyncRequest::Nudge) {
            seen.push("nudge");
        }
    }
    (seen, meta, file.ino)
}

/// The small-file fix: under `through` a non-owner uploads before it
/// forwards (the log never names a chunk S3 lacks); under `back` it
/// forwards at once — its chunks stay enrolled here, the forward names
/// them as pending, and the next round uploads them.
#[test]
fn a_nonowner_back_close_forwards_before_its_upload() {
    let (seen, _, _) = nonowner_close(crate::writeback::WriteMode::Through);
    assert_eq!(&seen[..2], ["drain", "forward"], "through: {seen:?}");
    let (seen, meta, ino) = nonowner_close(crate::writeback::WriteMode::Back);
    assert!(!seen.contains(&"drain"), "back: {seen:?}");
    assert_eq!(seen.first(), Some(&"forward"), "back: {seen:?}");
    assert!(
        seen.contains(&"nudge"),
        "back: the upload is started: {seen:?}"
    );
    let pending: Vec<_> = meta
        .pending_uploads()
        .unwrap()
        .into_iter()
        .filter(|(_, i)| *i == ino)
        .collect();
    assert_eq!(pending.len(), 1, "the chunk stays enrolled for the upload");
}

/// EC2 finding 1: a close waiting on its drain (S3 unreachable) holds
/// no write shard — `getattr` and `lookup` of every inode sharing the
/// shard (the round-1 `ls -la`) answer at once, and the file's own size
/// is its new one. Nor the inode's operation lock: its commit was
/// answered before the drain began, so a write and a read of the same
/// file go on meanwhile (the write in a new session over the published
/// manifest), and the next close publishes over it. Until the lock
/// ended with the commit, every op on the file waited one upload per
/// close (xcheckfs `lock_traffic_concurrent_with_io`).
#[test]
fn a_close_stuck_in_its_drain_holds_no_write_shard() {
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let file = meta.create(ROOT_INO, "a", 0o644, 0, 0).unwrap();
    let (fs, _dir, mut core) = holder_fs(meta.clone(), false);
    fs.sync
        .as_ref()
        .unwrap()
        .write_mode
        .set(crate::writeback::WriteMode::Through);
    fs.do_write(file.ino, 0, b"hello").unwrap();
    std::thread::scope(|scope| {
        let close = scope.spawn(|| fs.flush_inode(file.ino, false));
        let started = std::time::Instant::now();
        let reply = loop {
            match core.try_recv() {
                Ok(SyncRequest::DrainInode { ino, reply, .. }) => {
                    assert_eq!(ino, file.ino);
                    break reply;
                }
                Ok(_) => {}
                Err(_) => {
                    assert!(
                        started.elapsed() < LIVENESS_DEADLINE,
                        "the close never asked for its drain"
                    );
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
        };
        assert!(
            fs.writes.maps[file.ino as usize % WRITE_SHARDS]
                .try_lock()
                .is_ok(),
            "a close waiting on S3 holds its write shard"
        );
        let shard = fs.writes.lock(file.ino);
        let size = fs
            .writes
            .pending_len(&shard, file.ino)
            .unwrap_or_else(|| meta.getattr(file.ino).unwrap().unwrap().size);
        drop(shard);
        assert_eq!(size, 5);
        assert_eq!(
            meta.getattr(file.ino).unwrap().unwrap().size,
            5,
            "the close's commit was answered before its drain"
        );
        // Each waited for at most a while, and the drain answered
        // whatever happened: a write still waiting would never end.
        fn done_soon<T>(h: &std::thread::ScopedJoinHandle<'_, T>) -> bool {
            let started = std::time::Instant::now();
            while !h.is_finished() && started.elapsed() < LIVENESS_DEADLINE {
                std::thread::sleep(Duration::from_millis(1));
            }
            h.is_finished()
        }
        let write = scope.spawn(|| fs.do_write(file.ino, 5, b"!"));
        let wrote = done_soon(&write);
        let read = wrote.then(|| scope.spawn(|| fs.do_read(file.ino, 0, 16)));
        let read_back = read.as_ref().is_some_and(|r| done_soon(r));
        reply.send(Ok(())).unwrap();
        close.join().unwrap().unwrap();
        write.join().unwrap().unwrap();
        assert!(wrote, "a write waited for the same file's drain");
        assert!(read_back, "a read waited for the same file's drain");
        let data = read.unwrap().join().unwrap().unwrap();
        assert_eq!(&*data.contiguous().unwrap(), b"hello!");
    });
    // The next close publishes the write over the first close's manifest.
    std::thread::scope(|scope| {
        let close = scope.spawn(|| fs.flush_inode(file.ino, false));
        let started = std::time::Instant::now();
        loop {
            match core.try_recv() {
                Ok(SyncRequest::DrainInode { reply, .. }) => {
                    reply.send(Ok(())).unwrap();
                    break;
                }
                Ok(_) => {}
                Err(_) => {
                    assert!(started.elapsed() < LIVENESS_DEADLINE);
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }
        close.join().unwrap().unwrap();
    });
    assert_eq!(meta.getattr(file.ino).unwrap().unwrap().size, 6);
    assert_eq!(
        &*fs.do_read(file.ino, 0, 16).unwrap().contiguous().unwrap(),
        b"hello!"
    );
}

#[test]
fn a_gated_holders_close_returns_once_its_manifest_row_is_durable() {
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let file = meta.create(ROOT_INO, "a", 0o644, 0, 0).unwrap();
    // Everything journaled so far is durable (on the backups).
    let session = meta.session();
    session.set_durable(
        true,
        meta.journal_tip().unwrap(),
        false,
        constellation_meta::RowCommit::ROOT_GROUP,
        false,
    );
    let (fs, _dir, _core) = holder_fs(meta.clone(), true);
    fs.do_write(file.ino, 0, b"hello").unwrap();

    let keys = [ReadKey::Ino(file.ino)];
    std::thread::scope(|scope| {
        let close = scope.spawn(|| fs.flush_inode(file.ino, false));
        // The manifest row is journaled, not yet durable: the close
        // has not returned.
        let tip = {
            let started = std::time::Instant::now();
            loop {
                let tip = meta.journal_tip().unwrap();
                if tip > session.durable_jseq() {
                    break tip;
                }
                assert!(
                    started.elapsed() < LIVENESS_DEADLINE,
                    "the manifest commit never journaled"
                );
                std::thread::sleep(Duration::from_millis(1));
            }
        };
        std::thread::sleep(Duration::from_millis(200));
        assert!(
            !close.is_finished(),
            "the close returned before its manifest row was durable"
        );
        assert!(meta.durability_pending(&keys));
        // The backups acknowledge it: the close returns.
        session.set_durable(
            true,
            tip,
            false,
            constellation_meta::RowCommit::ROOT_GROUP,
            false,
        );
        assert_eq!(close.join().unwrap(), Ok(()));
    });
    // Read-your-writes without a wait: nothing of the file's is
    // tentative any more.
    assert!(!meta.durability_pending(&keys));
    assert_eq!(meta.session_wait(&keys), SessionWait::Fast);
    assert_eq!(meta.getattr(file.ino).unwrap().unwrap().size, 5);
    assert_eq!(session.stats().fast_acks_waited, 1);
}

/// The gate goes off while a fast-path close waits, the lease still this
/// node's: `published` is the rule the core publishes with it (`Final`: an
/// epoch's hold; the lone node's otherwise). Returns the row's rule after
/// the close and the session's downgrade count. The row is journaled under
/// configuration version 5.
fn close_with_the_gate_going_off(
    published: constellation_meta::RowCommit,
) -> (constellation_meta::RowCommit, u64) {
    use constellation_meta::{GroupOn, RowCommit};
    let group = RowCommit::group(5, GroupOn::Root);
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let file = meta.create(ROOT_INO, "a", 0o644, 0, 0).unwrap();
    let session = meta.session();
    session.set_durable(true, meta.journal_tip().unwrap(), false, group, false);
    let (fs, _dir, _core) = holder_fs(meta.clone(), true);
    fs.do_write(file.ino, 0, b"hello").unwrap();
    let mut after = RowCommit::LONE;
    std::thread::scope(|scope| {
        let close = scope.spawn(|| fs.flush_inode(file.ino, false));
        let started = std::time::Instant::now();
        let tip = loop {
            let tip = meta.journal_tip().unwrap();
            if tip > session.durable_jseq() {
                break tip;
            }
            assert!(started.elapsed() < LIVENESS_DEADLINE, "never journaled");
            std::thread::sleep(Duration::from_millis(1));
        };
        // Journaled under the class the core published with the gate.
        assert_eq!(meta.journal_tx_class(tip).unwrap(), Some(group));
        std::thread::sleep(Duration::from_millis(100));
        assert!(!close.is_finished(), "the close waits for the group");
        // The gate goes off, the lease still this node's.
        session.set_durable(false, u64::MAX, false, published, true);
        assert_eq!(close.join().unwrap(), Ok(()));
        after = meta.journal_tx_class(tip).unwrap().unwrap();
    });
    (after, session.stats().fast_acks_downgraded)
}

/// Plan 43 C1-2 (D4), plan 46 M1.1 review (SHOULD-1): the gate goes off while
/// a fast-path close waits, in a continuation epoch's hold (`Final` is what
/// the core publishes) or as a lone root's of the configuration the row was
/// journaled in (before the event's singleton test was assessed): the row is
/// answered on this disk alone, and is re-tagged `Singleton` in the version
/// it was journaled in, never the placeholder 0.
#[test]
fn ungated_fast_path_answer_retags_the_row_keeping_its_version() {
    use constellation_meta::RowCommit;
    for published in [RowCommit::FINAL, RowCommit::Singleton { config_version: 5 }] {
        let (after, downgraded) = close_with_the_gate_going_off(published);
        assert_eq!(
            after,
            RowCommit::Singleton { config_version: 5 },
            "published {published:?}"
        );
        assert_eq!(downgraded, 1, "published {published:?}");
    }
}

/// ADR-33 step 5: a row of a configuration a change has replaced (the
/// published version is a later one, outside a hold) is committed by its
/// own rule once the gate is off, and keeps it: no re-tag. Fails on the
/// parent: the row was re-tagged `Singleton` whatever took the gate off.
#[test]
fn ungated_fast_path_answer_of_a_replaced_configuration_keeps_its_rule() {
    use constellation_meta::{GroupOn, RowCommit};
    let (after, downgraded) =
        close_with_the_gate_going_off(RowCommit::Singleton { config_version: 6 });
    assert_eq!(after, RowCommit::group(5, GroupOn::Root));
    assert_eq!(downgraded, 0);
}

/// The node's tenure ends, another node leads epoch 2, and this node leads epoch 3 alone,
/// its takeover gate done.
fn leads_epoch_3_alone(meta: &Meta) -> constellation_meta::Stranded {
    use constellation_meta::RowCommit;
    let session = meta.session();
    session.set_durable(false, 0, true, RowCommit::LONE, false);
    meta.set_holder_epoch(0);
    meta.set_holder_epoch(3);
    let stranded = meta.strand_for_takeover(3, &[], None).unwrap();
    session.set_durable(false, u64::MAX, false, RowCommit::LONE, true);
    stranded
}

/// A holder journals an op in epoch 1 as an `Archive` row (a peer is listed, no backup).
/// Before the wait for its answer begins, the tenure ends, another node leads epoch 2,
/// and this node leads epoch 3 alone: its takeover gate drops the row, which the log
/// lacks. Runs `op` on `/a` with `hello` written to it and returns its answer and the
/// ops the core was asked for by then. Whoever answers success without asking the core
/// has confirmed a write that is gone.
fn answered_after_the_row_was_dropped<T: Send>(
    op: impl FnOnce(&View, Ino) -> T + Send,
) -> (T, Vec<constellation_meta::MutateOp>) {
    use constellation_meta::{GroupOn, MutateOutcome, RowCommit};
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let file = meta.create(ROOT_INO, "a", 0o644, 0, 0).unwrap();
    meta.set_holder_epoch(1);
    meta.session().set_durable(
        true,
        meta.journal_tip().unwrap(),
        false,
        RowCommit::group(5, GroupOn::Archive),
        false,
    );
    let (fs, _dir, mut core) = holder_fs(meta.clone(), true);
    fs.do_write(file.ino, 0, b"hello").unwrap();
    let mut asked = Vec::new();
    let answer = std::thread::scope(|scope| {
        let there = meta.clone();
        let caller = scope.spawn(|| {
            crate::view::write_gate::before_wait::set(Box::new(move || {
                let stranded = leads_epoch_3_alone(&there);
                assert_eq!(stranded.archive_dropped, 1, "setup: the row is dropped");
            }));
            op(&fs, file.ino)
        });
        let started = std::time::Instant::now();
        while !caller.is_finished() {
            match core.try_recv() {
                Ok(SyncRequest::DrainInode { reply, .. }) => reply.send(Ok(())).unwrap(),
                Ok(SyncRequest::Submit {
                    op,
                    in_doubt,
                    reply,
                    ..
                }) => {
                    assert!(in_doubt, "it may have run");
                    asked.push(op);
                    let outcome = MutateOutcome::Accepted {
                        epoch: 3,
                        records: Vec::new(),
                    };
                    let _ = reply.send(constellation_authority::ClientReply::Outcome(outcome));
                }
                Ok(_) => {}
                Err(_) => {
                    assert!(started.elapsed() < LIVENESS_DEADLINE, "the op is stuck");
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }
        caller.join().unwrap()
    });
    assert_eq!(meta.session().stats().fast_acks_downgraded, 0);
    (answer, asked)
}

/// Fails on the parent: the `fsync` answered 0 with its write dropped, and nobody was
/// asked.
#[test]
fn an_fsync_whose_row_a_takeover_dropped_asks_the_core() {
    let (answer, asked) = answered_after_the_row_was_dropped(|fs, ino| {
        fs.fsync_durable(ino, constellation_vfs::Durability::Configured, None)
    });
    assert_eq!(answer, Ok(()));
    assert!(
        matches!(
            asked[..],
            [constellation_meta::MutateOp::SetManifest { size: 5, .. }]
        ),
        "{asked:?}"
    );
}

/// The same for the flush of a lock's release. Fails on the parent: the release told
/// the next holder that the writes are published.
#[test]
fn a_lock_release_whose_row_a_takeover_dropped_asks_the_core() {
    use crate::locks::LockFlush;
    let grant = constellation_meta::locks::GrantId { node: 1, seq: 1 };
    let (flushed, asked) =
        answered_after_the_row_was_dropped(|fs, ino| fs.flush_for_lock(ino, grant).ok);
    assert!(flushed);
    assert!(
        matches!(
            asked[..],
            [constellation_meta::MutateOp::SetManifest { size: 5, .. }]
        ),
        "{asked:?}"
    );
}

/// The same for a namespace op. Fails on the parent: `mkdir` answered 0 with no such
/// directory anywhere.
#[test]
fn a_mkdir_whose_row_a_takeover_dropped_asks_the_core() {
    let (answer, asked) = answered_after_the_row_was_dropped(|fs, _| {
        let ino = fs.meta.allocate_ino(ROOT_INO).unwrap();
        fs.mutate_op(
            ROOT_INO,
            constellation_meta::MutateOp::Mkdir {
                parent: ROOT_INO,
                name: "d".into(),
                ino,
                mode: 0o755,
                uid: 0,
                gid: 0,
            },
        )
    });
    assert!(answer.is_ok(), "{answer:?}");
    assert!(
        matches!(asked[..], [constellation_meta::MutateOp::Mkdir { .. }]),
        "{asked:?}"
    );
}

/// The row of a node that leads alone needs no wait. A takeover does not drop it, it runs
/// the op again, and what the other node did in between can refuse it. Written in a tenure
/// that is over, it is no answer either. Fails on the parent: answered at once.
#[test]
fn a_mkdir_of_a_lone_nodes_earlier_tenure_asks_the_core() {
    use constellation_meta::{MutateOp, MutateOutcome, RowCommit};
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    meta.set_holder_epoch(1);
    let session = meta.session();
    session.set_durable(false, u64::MAX, false, RowCommit::LONE, true);
    let (fs, _dir, mut core) = holder_fs(meta.clone(), false);
    let ino = meta.allocate_ino(ROOT_INO).unwrap();
    let there = meta.clone();
    let (answer, asked) = std::thread::scope(|scope| {
        let caller = scope.spawn(|| {
            constellation_meta::set_after_write_hook_for_tests(Some(Box::new(move || {
                if there.holder_epoch() == 1 {
                    let stranded = leads_epoch_3_alone(&there);
                    assert_eq!(stranded.locals, 1, "setup: queued to run again");
                }
            })));
            let mkdir = MutateOp::Mkdir {
                parent: ROOT_INO,
                name: "d".into(),
                ino,
                mode: 0o755,
                uid: 0,
                gid: 0,
            };
            let answer = fs.mutate_op(ROOT_INO, mkdir);
            constellation_meta::set_after_write_hook_for_tests(None);
            answer
        });
        let mut asked = None;
        while !caller.is_finished() {
            match core.try_recv() {
                Ok(SyncRequest::Submit {
                    in_doubt, reply, ..
                }) => {
                    asked = Some(in_doubt);
                    let exists = MutateOutcome::Errno(Code::Exists);
                    let _ = reply.send(constellation_authority::ClientReply::Outcome(exists));
                }
                _ => std::thread::sleep(Duration::from_millis(1)),
            }
        }
        (caller.join().unwrap(), asked)
    });
    assert_eq!(asked, Some(true), "in doubt");
    assert_eq!(answer.unwrap_err(), Code::Exists);
}

/// The node leads again at once, with no other tenure between, while a close waits for
/// its `Archive` row: the gate goes off, and the row, still here, is one the new
/// tenure's takeover gate drops next. The close is not answered on it: the core is
/// asked, by the rid, and the row keeps its rule.
#[test]
fn a_close_that_waits_across_the_nodes_own_new_tenure_asks_the_core() {
    use constellation_meta::{GroupOn, MutateOutcome, RowCommit};
    let archive = RowCommit::group(5, GroupOn::Archive);
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    meta.set_holder_epoch(1);
    let file = meta.create(ROOT_INO, "a", 0o644, 0, 0).unwrap();
    let session = meta.session();
    session.set_durable(true, meta.journal_tip().unwrap(), false, archive, false);
    let (fs, _dir, mut core) = holder_fs(meta.clone(), true);
    fs.do_write(file.ino, 0, b"hello").unwrap();
    std::thread::scope(|scope| {
        let close = scope.spawn(|| fs.flush_inode(file.ino, false));
        let tip = journaled_past_durable(&meta);
        std::thread::sleep(Duration::from_millis(100));
        assert!(!close.is_finished(), "the close waits for the log");
        meta.set_holder_epoch(2);
        session.set_durable(false, u64::MAX, false, RowCommit::LONE, true);
        let started = std::time::Instant::now();
        let reply = loop {
            match core.try_recv() {
                Ok(SyncRequest::Submit {
                    in_doubt, reply, ..
                }) => {
                    assert!(in_doubt);
                    break reply;
                }
                Ok(SyncRequest::DrainInode { reply, .. }) => reply.send(Ok(())).unwrap(),
                Ok(_) => {}
                Err(_) => {
                    assert!(!close.is_finished(), "answered without asking");
                    assert!(started.elapsed() < LIVENESS_DEADLINE, "never asked");
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        };
        assert_eq!(meta.journal_tx_class(tip).unwrap(), Some(archive));
        let outcome = MutateOutcome::Accepted {
            epoch: 2,
            records: Vec::new(),
        };
        let _ = reply.send(constellation_authority::ClientReply::Outcome(outcome));
        assert_eq!(close.join().unwrap(), Ok(()));
    });
    assert_eq!(session.stats().fast_acks_downgraded, 0);
}

/// Waits until something journaled past the durable watermark; returns
/// the journal's tip.
fn journaled_past_durable(meta: &Meta) -> u64 {
    let session = meta.session();
    let started = std::time::Instant::now();
    loop {
        let tip = meta.journal_tip().unwrap();
        if tip > session.durable_jseq() {
            return tip;
        }
        assert!(started.elapsed() < LIVENESS_DEADLINE, "never journaled");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Plan 43 C1-2 (D4), the C1-2/C1-3 review: the gate goes off while a
/// fast-path close waits, and the store fails the `Lone` re-tag. The close
/// is not acknowledged (`EIO`, the staged state kept): the row is still
/// gated-class, and an answer on it would claim a class nothing recorded.
/// Fails on the parent: the error was ignored and the close returned
/// `Ok`.
#[test]
fn a_failed_retag_fails_the_fast_path_close() {
    use constellation_meta::RowCommit;
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let file = meta.create(ROOT_INO, "a", 0o644, 0, 0).unwrap();
    let session = meta.session();
    session.set_durable(
        true,
        meta.journal_tip().unwrap(),
        false,
        RowCommit::ROOT_GROUP,
        false,
    );
    let (fs, _dir, _core) = holder_fs(meta.clone(), true);
    fs.do_write(file.ino, 0, b"hello").unwrap();
    std::thread::scope(|scope| {
        let close = scope.spawn(|| {
            constellation_meta::fail_reclass_on_this_thread_for_tests(1);
            let r = fs.flush_inode(file.ino, false);
            constellation_meta::fail_reclass_on_this_thread_for_tests(0);
            r
        });
        let tip = journaled_past_durable(&meta);
        std::thread::sleep(Duration::from_millis(100));
        assert!(!close.is_finished(), "the close waits for the group");
        session.set_durable(false, u64::MAX, false, RowCommit::LONE, true);
        assert_eq!(close.join().unwrap(), Err(Code::Io));
        assert_eq!(
            meta.journal_tx_class(tip).unwrap(),
            Some(RowCommit::ROOT_GROUP)
        );
    });
    assert_eq!(session.stats().fast_acks_downgraded, 0);
}

/// The same for a namespace op on the fast path: `EIO`, not `Ok`, when the
/// re-tag fails. Fails on the parent: the create was answered `Ok`.
#[test]
fn a_failed_retag_fails_the_fast_path_op() {
    use constellation_meta::RowCommit;
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let session = meta.session();
    session.set_durable(
        true,
        meta.journal_tip().unwrap(),
        false,
        RowCommit::ROOT_GROUP,
        false,
    );
    let (fs, _dir, _core) = holder_fs(meta.clone(), true);
    let ino = meta.allocate_ino(ROOT_INO).unwrap();
    std::thread::scope(|scope| {
        let op = scope.spawn(|| {
            constellation_meta::fail_reclass_on_this_thread_for_tests(1);
            let r = fs.mutate_op(
                ROOT_INO,
                constellation_meta::MutateOp::Create {
                    parent: ROOT_INO,
                    name: "c".into(),
                    ino,
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                },
            );
            constellation_meta::fail_reclass_on_this_thread_for_tests(0);
            r
        });
        let tip = journaled_past_durable(&meta);
        std::thread::sleep(Duration::from_millis(100));
        assert!(!op.is_finished(), "the op waits for the group");
        session.set_durable(false, u64::MAX, false, RowCommit::LONE, true);
        assert_eq!(
            op.join().unwrap(),
            Err(Code::Io),
            "answered on a row whose class could not be recorded"
        );
        assert_eq!(
            meta.journal_tx_class(tip).unwrap(),
            Some(RowCommit::ROOT_GROUP)
        );
    });
    assert_eq!(session.stats().fast_acks_downgraded, 0);
}

/// What a fast-path op asked the sync task for while it waited for its
/// row's commit (`nudge`, `journaled`, anything else as `other`), under
/// `published`. With `rowless` the op is an empty atime batch, which
/// journals no row: it waits for the tip, a row another op journaled
/// (created here, past the durable mark). Otherwise it is a create, which
/// journals its own row; the row's class comes back too.
fn fast_path_requests_under(
    published: constellation_meta::RowCommit,
    rowless: bool,
) -> (Vec<&'static str>, Option<constellation_meta::RowCommit>) {
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let session = meta.session();
    session.set_durable(true, meta.journal_tip().unwrap(), false, published, false);
    let (fs, _dir, mut core) = holder_fs(meta.clone(), true);
    let ino = meta.allocate_ino(ROOT_INO).unwrap();
    if rowless {
        meta.create(ROOT_INO, "other", 0o644, 0, 0).unwrap();
    }
    let mut seen = Vec::new();
    let class = std::thread::scope(|scope| {
        let op = scope.spawn(|| {
            let op = if rowless {
                constellation_meta::MutateOp::AtimeBatch {
                    entries: Vec::new(),
                }
            } else {
                constellation_meta::MutateOp::Create {
                    parent: ROOT_INO,
                    name: "n".into(),
                    ino,
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                }
            };
            fs.mutate_op(ROOT_INO, op)
        });
        let tip = journaled_past_durable(&meta);
        let mut note = |req: SyncRequest| {
            seen.push(match req {
                SyncRequest::Nudge => "nudge",
                SyncRequest::Journaled => "journaled",
                _ => "other",
            });
        };
        // The op's first request arrives before it parks; then drain what
        // else it sent.
        let started = std::time::Instant::now();
        loop {
            if let Ok(req) = core.try_recv() {
                note(req);
                break;
            }
            assert!(started.elapsed() < LIVENESS_DEADLINE, "no request");
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(!op.is_finished(), "the op waits for its row's commit");
        while let Ok(req) = core.try_recv() {
            note(req);
        }
        // The round ships the row (or the group holds it): answered.
        session.set_durable(true, tip, false, published, false);
        assert_eq!(op.join().unwrap(), Ok(()));
        meta.journal_tx_class(tip).unwrap()
    });
    (seen, class)
}

/// ADR-50's interim cost: a root with a write-eligible peer and no backup
/// listed journals its own ops `Archive`, committed only by a ship. The
/// fast path asks for that round at once (a nudge, as a close or an fsync
/// does), and the op costs one S3 PUT rather than the next poll round's
/// wait (one sync interval: about 200 ms in bench topology 5). Fails on
/// the parent: the op sent `Journaled`, which starts no round.
#[test]
fn an_archive_bound_fast_path_op_nudges_a_ship() {
    use constellation_meta::RowCommit;
    let (seen, class) = fast_path_requests_under(RowCommit::ARCHIVE, false);
    assert_eq!(class, Some(RowCommit::ARCHIVE));
    assert_eq!(
        seen.iter().filter(|r| **r == "nudge").count(),
        1,
        "one nudge: {seen:?}"
    );
}

/// An op that journals no row waits for the tip, which the published rule
/// commits: under `Archive` that is a ship, so it nudges too (the row's
/// class cannot say so; the published class does).
#[test]
fn a_rowless_fast_path_op_under_the_archive_class_nudges_a_ship() {
    use constellation_meta::RowCommit;
    let (seen, _) = fast_path_requests_under(RowCommit::ARCHIVE, true);
    assert_eq!(
        seen.iter().filter(|r| **r == "nudge").count(),
        1,
        "one nudge: {seen:?}"
    );
}

/// The same op under a group with members: its row is streamed to them on
/// any event, so no round is started for it (a burst of small ops on a
/// backed root starts no ship per op).
#[test]
fn a_group_bound_fast_path_op_starts_no_round() {
    use constellation_meta::RowCommit;
    let (seen, class) = fast_path_requests_under(RowCommit::ROOT_GROUP, false);
    assert_eq!(class, Some(RowCommit::ROOT_GROUP));
    assert!(!seen.contains(&"nudge"), "{seen:?}");
    assert!(seen.contains(&"journaled"), "{seen:?}");
}

/// What one fast-path create came to: its answer, the class its row is left
/// with, and how many times it went through the core in doubt.
struct FastCreate {
    answer: Result<(), Code>,
    class: Option<constellation_meta::RowCommit>,
    in_doubt: usize,
}

/// Run one fast-path create under epoch 5, gated by `published`; `arm` runs on
/// the op's thread just before it (to set this thread's hooks), and the core
/// answers a resubmission in doubt.
fn fast_create(
    meta: &Arc<Meta>,
    published: constellation_meta::RowCommit,
    arm: impl FnOnce() + Send,
) -> FastCreate {
    use std::sync::atomic::{AtomicBool, Ordering};
    let durable = meta.journal_tip().unwrap();
    meta.set_holder_epoch(5);
    meta.session()
        .set_durable(true, durable, false, published, false);
    let (fs, _dir, mut core) = holder_fs(meta.clone(), true);
    let ino = meta.allocate_ino(ROOT_INO).unwrap();
    let (stop, submitted) = (AtomicBool::new(false), Mutex::new(Vec::new()));
    let answer = std::thread::scope(|scope| {
        let responder = scope.spawn(|| core_answering_in_doubt(&mut core, &stop, &submitted));
        // (A thread of its own: its hooks go with it.)
        let op = scope.spawn(|| {
            arm();
            fs.mutate_op(
                ROOT_INO,
                constellation_meta::MutateOp::Create {
                    parent: ROOT_INO,
                    name: "r".into(),
                    ino,
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                },
            )
        });
        let answer = op.join().unwrap();
        stop.store(true, Ordering::Relaxed);
        responder.join().unwrap();
        answer
    });
    let tip = meta.journal_tip().unwrap();
    assert!(tip > durable, "the op journaled its row");
    let submitted = submitted.into_inner().unwrap();
    assert!(submitted.iter().all(|(_, in_doubt)| *in_doubt));
    FastCreate {
        answer,
        class: meta.journal_tx_class(tip).unwrap(),
        in_doubt: submitted.len(),
    }
}

/// The gate goes off between the wait's look at the gate and its look at the
/// watermark (`u64::MAX` by then), for each reason it can: the op is answered
/// by that reason, never as durable. Lost or released: in doubt, through the
/// core; alone: answered once its row is re-tagged. Fails on the parent:
/// answered `Ok` on the group's row, all three, which a deposition drops.
#[test]
fn a_gate_that_goes_off_between_the_waits_looks_confirms_no_uncommitted_row() {
    use constellation_meta::RowCommit;
    let mut wrong = Vec::new();
    for (reason, lost, lone_ok) in [
        ("lost", true, false),
        ("released", false, false),
        ("alone", false, true),
    ] {
        let meta = Arc::new(Meta::open_in_memory().unwrap());
        let publisher = meta.clone();
        let got = fast_create(&meta, RowCommit::ROOT_GROUP, move || {
            constellation_meta::set_durable_wait_hook_for_tests(Some(Box::new(move || {
                let (published, seen) = std::sync::mpsc::channel::<()>();
                std::thread::spawn(move || {
                    publisher.session().set_durable(
                        false,
                        u64::MAX,
                        lost,
                        RowCommit::LONE,
                        lone_ok,
                    );
                    // (The wait may have stopped listening.)
                    let _ = published.send(());
                });
                // (Where the wait lets nothing in between, this runs out.)
                let _ = seen.recv_timeout(Duration::from_millis(200));
            })));
        });
        let right = if lone_ok {
            got.answer.is_ok() && got.class == Some(RowCommit::LONE) && got.in_doubt == 0
        } else {
            got.answer.is_err() && got.class == Some(RowCommit::ROOT_GROUP) && got.in_doubt == 1
        };
        if !right {
            wrong.push((reason, got.answer, got.class, got.in_doubt));
        }
    }
    assert!(wrong.is_empty(), "{wrong:?}");
}

/// Run a fast-path create whose gate is off in an epoch's hold (`Final`)
/// when it looks, and `publish` once it has judged that (from the veto, the
/// last thing the wait asks).
fn fast_create_in_a_hold_then(publish: fn(&Meta)) -> FastCreate {
    use constellation_meta::{GroupOn, RowCommit};
    use std::sync::atomic::{AtomicBool, Ordering};
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let armed = Arc::new(AtomicBool::new(false));
    // (Weak: the session keeps the guard, and the store the session.)
    let (weak, vetoes) = (Arc::downgrade(&meta), armed.clone());
    meta.session().set_lone_guard(Arc::new(move || {
        if vetoes.swap(false, Ordering::SeqCst) {
            publish(&weak.upgrade().unwrap());
        }
        false
    }));
    let (holder, arming) = (meta.clone(), armed.clone());
    let got = fast_create(&meta, RowCommit::group(1, GroupOn::Archive), move || {
        constellation_meta::set_after_write_hook_for_tests(Some(Box::new(move || {
            arming.store(true, Ordering::SeqCst);
            holder
                .session()
                .set_durable(false, u64::MAX, false, RowCommit::FINAL, true);
        })));
    });
    assert!(!armed.load(Ordering::SeqCst), "the wait asked the veto");
    got
}

/// The answer of an epoch's hold rests on this disk alone, so its row is
/// re-tagged, whatever configuration is published after the wait's verdict: a
/// newer one does not make the row one its own configuration committed. Fails
/// on the parent: `Ok` on a row left with its group's class, uncommitted.
#[test]
fn a_holds_answer_is_retagged_whatever_is_published_after_the_verdict() {
    use constellation_meta::{GroupOn, RowCommit};
    let got = fast_create_in_a_hold_then(|m| {
        m.session()
            .set_durable(true, 0, false, RowCommit::group(2, GroupOn::Archive), false)
    });
    assert_eq!(got.answer, Ok(()));
    assert_eq!(
        got.class,
        Some(RowCommit::Singleton { config_version: 1 }),
        "answered alone on a row nothing committed"
    );
    assert_eq!(got.in_doubt, 0);
}

/// The lease is lost and held again, alone, between the wait's verdict and
/// the answer: a usable lease is then a later tenure's, and the row may have
/// been stranded meanwhile. In doubt. Fails on the parent: `Ok`.
#[test]
fn a_tenure_lost_and_regained_after_the_verdict_leaves_the_op_in_doubt() {
    use constellation_meta::RowCommit;
    let got = fast_create_in_a_hold_then(|m| {
        let s = m.session();
        s.set_durable(false, u64::MAX, true, RowCommit::LONE, false);
        s.set_durable(false, u64::MAX, false, RowCommit::LONE, true);
    });
    assert!(got.answer.is_err(), "{:?}", got.answer);
    assert_eq!(got.in_doubt, 1);
}

/// The lease is lost and held again between the op's journaling and its
/// wait: the later tenure's watermark, past the row, does not confirm it. In
/// doubt. Fails on the parent: `Ok`.
#[test]
fn a_later_tenures_watermark_does_not_confirm_a_row() {
    use constellation_meta::RowCommit;
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let holder = meta.clone();
    let got = fast_create(&meta, RowCommit::ROOT_GROUP, move || {
        constellation_meta::set_after_write_hook_for_tests(Some(Box::new(move || {
            let s = holder.session();
            s.set_durable(false, u64::MAX, true, RowCommit::LONE, false);
            holder.set_holder_epoch(0);
            holder.set_holder_epoch(6);
            let past = holder.journal_tip().unwrap() + 1;
            s.set_durable(true, past, false, RowCommit::ROOT_GROUP, false);
        })));
    });
    assert!(got.answer.is_err(), "{:?}", got.answer);
    assert_eq!(got.in_doubt, 1);
}

/// Plan 43 C2 (§5.4, D5): the gate goes off while a fast-path op waits, on
/// a node that is neither lone nor holding a continuation epoch (a release
/// or a handoff after the write): nothing committed the row and nothing lets
/// this node answer on its disk alone. The op is counted and resubmitted in
/// doubt by rid; its row keeps its class. Fails on the parent: the op was
/// answered `Ok` and its row re-tagged `Lone`.
#[test]
fn an_unexpected_ungated_wait_is_counted_and_resubmitted() {
    use constellation_meta::RowCommit;
    use std::sync::atomic::{AtomicBool, Ordering};
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let session = meta.session();
    session.set_durable(
        true,
        meta.journal_tip().unwrap(),
        false,
        RowCommit::ROOT_GROUP,
        false,
    );
    let (fs, _dir, mut core) = holder_fs(meta.clone(), true);
    let ino = meta.allocate_ino(ROOT_INO).unwrap();
    let (stop, submitted) = (AtomicBool::new(false), Mutex::new(Vec::new()));
    let result = std::thread::scope(|scope| {
        let responder = scope.spawn(|| core_answering_in_doubt(&mut core, &stop, &submitted));
        let op = scope.spawn(|| {
            fs.mutate_op(
                ROOT_INO,
                constellation_meta::MutateOp::Create {
                    parent: ROOT_INO,
                    name: "u".into(),
                    ino,
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                },
            )
        });
        let waiting = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let tip = journaled_past_durable(&meta);
            std::thread::sleep(Duration::from_millis(100));
            assert!(!op.is_finished(), "the op waits for the group");
            // Released: the gate is off, the node may not answer alone.
            session.set_durable(false, u64::MAX, false, RowCommit::LONE, false);
            tip
        }));
        let result = op.join().unwrap();
        stop.store(true, Ordering::Relaxed);
        responder.join().unwrap();
        let tip = waiting.unwrap_or_else(|e| std::panic::resume_unwind(e));
        assert_eq!(
            meta.journal_tx_class(tip).unwrap(),
            Some(RowCommit::ROOT_GROUP),
            "not answered as a lone node's"
        );
        result
    });
    assert!(result.is_err(), "not answered OK: {result:?}");
    let submitted = submitted.lock().unwrap();
    assert_eq!(submitted.len(), 1, "resubmitted once: {submitted:?}");
    assert!(submitted[0].1, "in doubt");
    assert_eq!(session.stats().ungated_unexpected, 1);
    assert_eq!(session.stats().fast_acks_downgraded, 0);
}

/// A holder's close whose published class (`Final`, an epoch hold, the gate
/// off) was neither a group's nor a singleton's when the flush decided what
/// to keep, but whose node may no longer answer alone by the time the row is
/// waited for (a continuation epoch closed): the wait comes back in doubt.
/// The close re-commits through the core from the inputs it kept and
/// returns `Ok`. Fails on the parent: no inputs were kept for such a row,
/// and the close returned `EIO` (and an `fsync` around it did not retry).
#[test]
fn an_in_doubt_close_without_a_gated_class_recommits_through_the_core() {
    use constellation_meta::RowCommit;
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let file = meta.create(ROOT_INO, "a", 0o644, 0, 0).unwrap();
    let session = meta.session();
    session.set_durable(false, u64::MAX, false, RowCommit::FINAL, false);
    let (fs, _dir, mut core) = holder_fs(meta.clone(), false);
    fs.do_write(file.ino, 0, b"small file").unwrap();
    let mut forwarded = Vec::new();
    std::thread::scope(|scope| {
        let close = scope.spawn(|| fs.flush_inode(file.ino, false));
        let started = std::time::Instant::now();
        loop {
            match core.try_recv() {
                Ok(SyncRequest::DrainInode { reply, .. }) => reply.send(Ok(())).unwrap(),
                Ok(SyncRequest::Submit {
                    op,
                    reply,
                    in_doubt,
                    ..
                }) => {
                    forwarded.push((op, in_doubt));
                    reply
                        .send(constellation_authority::ClientReply::Outcome(
                            constellation_meta::MutateOutcome::Accepted {
                                epoch: 1,
                                records: Vec::new(),
                            },
                        ))
                        .unwrap();
                }
                Ok(_) => {}
                Err(_) if close.is_finished() => break,
                Err(_) => {
                    assert!(
                        started.elapsed() < LIVENESS_DEADLINE,
                        "the close is stuck: {forwarded:?}"
                    );
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }
        close
            .join()
            .unwrap()
            .expect("the in-doubt close re-commits");
    });
    assert!(
        session.stats().ungated_unexpected >= 1,
        "the wait was in doubt"
    );
    assert!(
        forwarded
            .iter()
            .any(|(op, _)| matches!(op, constellation_meta::MutateOp::SetManifest { .. })),
        "the manifest went through the core: {forwarded:?}"
    );
}

/// Plan 43 C2f review (D5): the core published that this node may no longer
/// answer alone (a release, a handoff, a deposition: published before the
/// replica stops being the holder's), while the engine's lease mirror still
/// admits the write and the class it journals with is the stale `Lone`. The
/// row is not answered at once on this disk: the op is in doubt, by rid
/// through the core. Fails on the parent: a `Lone` row was answered `Ok` at
/// once, whatever the core said.
#[test]
fn a_lone_row_journaled_after_the_node_stopped_being_lone_is_in_doubt() {
    use constellation_meta::RowCommit;
    use std::sync::atomic::{AtomicBool, Ordering};
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let session = meta.session();
    session.set_durable(false, u64::MAX, false, RowCommit::LONE, false);
    let (fs, _dir, mut core) = holder_fs(meta.clone(), false);
    let ino = meta.allocate_ino(ROOT_INO).unwrap();
    let (stop, submitted) = (AtomicBool::new(false), Mutex::new(Vec::new()));
    let result = std::thread::scope(|scope| {
        let responder = scope.spawn(|| core_answering_in_doubt(&mut core, &stop, &submitted));
        let result = fs.mutate_op(
            ROOT_INO,
            constellation_meta::MutateOp::Create {
                parent: ROOT_INO,
                name: "w".into(),
                ino,
                mode: 0o644,
                uid: 0,
                gid: 0,
            },
        );
        stop.store(true, Ordering::Relaxed);
        responder.join().unwrap();
        result
    });
    assert!(result.is_err(), "not answered OK: {result:?}");
    let tip = meta.journal_tip().unwrap();
    assert_eq!(meta.journal_tx_class(tip).unwrap(), Some(RowCommit::LONE));
    let submitted = submitted.lock().unwrap();
    assert_eq!(submitted.len(), 1, "resubmitted once: {submitted:?}");
    assert!(submitted[0].1, "in doubt");
    assert_eq!(session.stats().ungated_unexpected, 1);
}

/// ADR-52: the in-lock check precedes the commit; a commit that stalls past
/// the lease (the lease mirror says it is gone by the time the row is
/// acknowledged) leaves the `Singleton` row in doubt: resubmitted through
/// the core under its rid, not answered at once. A lease still usable
/// answers at once. Fails on the parent: answered `Ok` at once.
#[test]
fn a_singleton_row_whose_lease_ran_out_under_the_commit_is_in_doubt() {
    use constellation_meta::RowCommit;
    use std::sync::atomic::{AtomicBool, Ordering};
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let session = meta.session();
    session.set_durable(false, u64::MAX, false, RowCommit::LONE, true);
    let (fs, _dir, mut core) = holder_fs(meta.clone(), false);
    let lease = fs.sync.as_ref().unwrap().lease.clone();
    let create = |name: &str| constellation_meta::MutateOp::Create {
        parent: ROOT_INO,
        name: name.into(),
        ino: meta.allocate_ino(ROOT_INO).unwrap(),
        mode: 0o644,
        uid: 0,
        gid: 0,
    };
    // Usable at the acknowledgement: answered at once.
    assert_eq!(fs.mutate_op(ROOT_INO, create("fresh")), Ok(()));
    assert_eq!(session.stats().fast_acks_stale_lease, 0);
    // The commit stalls past the lease.
    constellation_meta::set_after_write_hook_for_tests(Some(Box::new(move || {
        lease.mirror(
            &LeaseState::default(),
            Now::same(now_unix_ms()),
            &Config::defaults(1, 1),
            false,
        );
    })));
    let (stop, submitted) = (AtomicBool::new(false), Mutex::new(Vec::new()));
    let result = std::thread::scope(|scope| {
        let responder = scope.spawn(|| core_answering_in_doubt(&mut core, &stop, &submitted));
        let result = fs.mutate_op(ROOT_INO, create("stalled"));
        stop.store(true, Ordering::Relaxed);
        responder.join().unwrap();
        result
    });
    constellation_meta::set_after_write_hook_for_tests(None);
    assert!(result.is_err(), "not answered OK: {result:?}");
    let submitted = submitted.lock().unwrap();
    assert_eq!(submitted.len(), 1, "resubmitted once: {submitted:?}");
    assert!(submitted[0].1, "in doubt");
    assert_eq!(session.stats().fast_acks_stale_lease, 1);
}

/// ADR-52 (review MUST-1): the gate goes off while a fast-path op waits, on
/// a lone node, and the lease has run out meanwhile (the wait is long, the
/// node stalled): the answer would be a singleton's on a lease a reading
/// taken here finds gone. The op is not re-tagged and not answered: in
/// doubt, by rid through the core. With `after_retag` the lease runs out
/// inside the re-tag's own store write instead: the row is re-tagged
/// (what a deposition does with it matches what the core will answer) and
/// the op is still in doubt. Fails on the parent: answered `Ok`.
fn ungated_wait_with_a_lease_that_ran_out(after_retag: bool) {
    let stats = ungated_wait_in_doubt(after_retag, |_, lease| {
        lease.mirror(
            &LeaseState::default(),
            Now::same(now_unix_ms()),
            &Config::defaults(1, 1),
            false,
        );
    });
    assert_eq!(stats.fast_acks_stale_lease, 1);
}

/// `change` happens while a fast-path op waits, just before the gate goes off on a lone
/// node, or with `after_retag` inside the re-tag of its row. The op is not answered here.
fn ungated_wait_in_doubt(
    after_retag: bool,
    change: fn(&Meta, &crate::lease::LeaseView),
) -> constellation_meta::SessionStats {
    use constellation_meta::RowCommit;
    use std::sync::atomic::{AtomicBool, Ordering};
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let session = meta.session();
    session.set_durable(
        true,
        meta.journal_tip().unwrap(),
        false,
        RowCommit::ROOT_GROUP,
        false,
    );
    let (fs, _dir, mut core) = holder_fs(meta.clone(), true);
    let lease = fs.sync.as_ref().unwrap().lease.clone();
    let there = meta.clone();
    let change = move || change(&there, &lease);
    let ino = meta.allocate_ino(ROOT_INO).unwrap();
    let fs = &fs;
    let (stop, submitted) = (AtomicBool::new(false), Mutex::new(Vec::new()));
    let (result, tip) = std::thread::scope(|scope| {
        let responder = scope.spawn(|| core_answering_in_doubt(&mut core, &stop, &submitted));
        let change_in_op = change.clone();
        let op = scope.spawn(move || {
            if after_retag {
                constellation_meta::set_after_reclass_hook_for_tests(Some(Box::new(change_in_op)));
            }
            let r = fs.mutate_op(
                ROOT_INO,
                constellation_meta::MutateOp::Create {
                    parent: ROOT_INO,
                    name: "g".into(),
                    ino,
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                },
            );
            constellation_meta::set_after_reclass_hook_for_tests(None);
            r
        });
        let tip = journaled_past_durable(&meta);
        std::thread::sleep(Duration::from_millis(100));
        assert!(!op.is_finished(), "the op waits for the group");
        if !after_retag {
            change();
        }
        session.set_durable(false, u64::MAX, false, RowCommit::LONE, true);
        let result = op.join().unwrap();
        stop.store(true, Ordering::Relaxed);
        responder.join().unwrap();
        (result, tip)
    });
    assert!(result.is_err(), "not answered OK: {result:?}");
    assert_eq!(
        meta.journal_tx_class(tip).unwrap(),
        Some(if after_retag {
            RowCommit::LONE
        } else {
            RowCommit::ROOT_GROUP
        })
    );
    let submitted = submitted.lock().unwrap();
    assert_eq!(submitted.len(), 1, "resubmitted once: {submitted:?}");
    assert!(submitted[0].1, "in doubt");
    session.stats()
}

#[test]
fn an_ungated_answer_on_a_lease_that_ran_out_in_the_wait_is_in_doubt() {
    ungated_wait_with_a_lease_that_ran_out(false);
}

#[test]
fn an_ungated_answer_on_a_lease_that_ran_out_in_the_retag_is_in_doubt() {
    ungated_wait_with_a_lease_that_ran_out(true);
}

/// The node leads a later tenure by the time the re-tag is written, its lease usable: the
/// answer would be the new tenure's for a row of the old one. Fails without the second look
/// at the epoch.
#[test]
fn an_ungated_answer_whose_tenure_ends_in_the_retag_is_in_doubt() {
    let stats = ungated_wait_in_doubt(true, |meta, _| meta.set_holder_epoch(3));
    assert_eq!(stats.fast_acks_stale_lease, 0);
}

/// ADR-52 (review SHOULD-1): a lone holder's close whose manifest commit
/// stalls past its lease is in doubt like a gated one: it re-commits through
/// the core (which dedups and answers through the same gate), not `EIO`.
/// Fails on the parent: the retry inputs were kept only when gated, so the
/// close failed with `EIO` and no forward was sent.
#[test]
fn a_stalled_lone_close_recommits_through_the_core() {
    let stats = close_whose_lease_ends(None);
    assert_eq!(stats.fast_acks_stale_lease, 1);
}

/// The lease ends while the close's commit waits for the store's writer lock: nothing
/// is written here, and the core gets the whole content.
#[test]
fn a_close_whose_lease_ends_before_the_write_goes_through_the_core() {
    let stats = close_whose_lease_ends(Some(1));
    assert_eq!(
        (stats.refused_at_write, stats.fast_acks_stale_lease),
        (1, 0)
    );
}

/// The same after a first attempt that met another node's newer content: what the core
/// gets is the session's own content on its own base, not the refused attempt's.
#[test]
fn a_close_whose_lease_ends_after_a_rebase_goes_through_the_core() {
    let stats = close_whose_lease_ends(Some(2));
    assert_eq!(
        (stats.refused_at_write, stats.fast_acks_stale_lease),
        (1, 0)
    );
}

/// A close on a lone holder. Its lease ends once the attempt `at_lock` of its commit has
/// the store's writer lock (attempts before that meet a newer manifest), or right after
/// the commit is written (`None`). The core gets it once, with its data.
fn close_whose_lease_ends(at_lock: Option<u32>) -> constellation_meta::SessionStats {
    use constellation_meta::{write_check_hook, RowCommit};
    use replicix_chunkfmt::ChunkHash;
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let file = meta.create(ROOT_INO, "a", 0o644, 0, 0).unwrap();
    let session = meta.session();
    session.set_durable(false, u64::MAX, false, RowCommit::LONE, true);
    let (fs, _dir, mut core) = holder_fs(meta.clone(), false);
    let lease = fs.sync.as_ref().unwrap().lease.clone();
    let mut there = None;
    if at_lock == Some(2) {
        fs.do_write(file.ino, 0, b"first").unwrap();
        fs.flush_inode(file.ino, false).unwrap();
        there = meta.manifest(file.ino).unwrap();
        assert!(there.is_some());
    }
    fs.do_write(file.ino, 0, b"hello").unwrap();
    let base = there.clone();
    if base.is_some() {
        // Another node's: nothing but zeros, and longer.
        let theirs = constellation_fs_core::Manifest::from_sparse_chunks(
            fs.chunk_size,
            14,
            Default::default(),
            64,
            ChunkHash::of,
        )
        .0
        .encode();
        meta.set_manifest(file.ino, &theirs, 14).unwrap();
        there = Some(theirs);
    }
    let mut forwards = 0;
    let closed = std::thread::scope(|scope| {
        let close = scope.spawn(|| {
            // (A thread-local hook: set on the thread that closes.)
            let expire = move || {
                lease.mirror(
                    &LeaseState::default(),
                    Now::same(now_unix_ms()),
                    &Config::defaults(1, 1),
                    false,
                );
            };
            if let Some(at_lock) = at_lock {
                let mut attempts = 0;
                write_check_hook::set(Some(Box::new(move |at| {
                    if at == write_check_hook::At::Locked {
                        attempts += 1;
                        if attempts == at_lock {
                            expire();
                        }
                    }
                    true
                })));
            } else {
                constellation_meta::set_after_write_hook_for_tests(Some(Box::new(expire)));
            }
            let r = fs.flush_inode(file.ino, false);
            constellation_meta::set_after_write_hook_for_tests(None);
            write_check_hook::set(None);
            r
        });
        let started = std::time::Instant::now();
        loop {
            match core.try_recv() {
                Ok(SyncRequest::DrainInode { reply, .. }) => reply.send(Ok(())).unwrap(),
                Ok(SyncRequest::Submit { op, reply, .. }) => {
                    let constellation_meta::MutateOp::SetManifest {
                        size,
                        manifest,
                        base_manifest,
                        ..
                    } = op
                    else {
                        panic!("{op:?}")
                    };
                    assert_eq!(size, 5);
                    if base.is_some() {
                        assert_eq!(base_manifest, base, "the session's own base");
                    }
                    let sent = constellation_fs_core::Manifest::decode(&manifest).unwrap();
                    let constellation_fs_core::ChunkInfo::Inline(chunks) = &sent.chunks else {
                        panic!("{sent:?}")
                    };
                    assert_eq!(chunks.len(), 1, "with its data");
                    let here = meta.manifest(file.ino).unwrap();
                    if at_lock.is_some() {
                        assert_eq!(here, there, "written here");
                    } else {
                        assert!(here.is_some(), "not written here");
                    }
                    forwards += 1;
                    reply
                        .send(constellation_authority::ClientReply::Outcome(
                            constellation_meta::MutateOutcome::Accepted {
                                epoch: 1,
                                records: Vec::new(),
                            },
                        ))
                        .unwrap();
                }
                Ok(_) => {}
                Err(_) if close.is_finished() => break,
                Err(_) => {
                    assert!(
                        started.elapsed() < Duration::from_secs(10),
                        "the close is stuck"
                    );
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }
        close.join().unwrap()
    });
    assert_eq!(closed, Ok(()), "the close fails instead of re-committing");
    assert_eq!(forwards, 1, "re-committed once through the core");
    session.stats()
}

/// I1 class 2: a root resumed from a process freeze runs its FUSE threads
/// before its driver can hand the core the lapse (and the directory snapshots
/// queued behind it). What the core last published, that this node may
/// answer alone, was judged on a directory older than the lapse: while the
/// probe reports a lapse the driver has not stepped on, the row journaled
/// `Lone` is in doubt, by rid through the core (D5); once the driver has
/// handed it (and the core has published again), the published word stands.
/// Fails on the parent: the row was answered `Ok` at once on this disk.
#[test]
fn a_lone_row_is_in_doubt_while_a_lapse_is_not_handed_to_the_core() {
    use constellation_meta::RowCommit;
    use std::sync::atomic::{AtomicBool, Ordering};
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let session = meta.session();
    // The core's last word: lone, the gate off.
    session.set_durable(false, u64::MAX, false, RowCommit::LONE, true);
    let off = Arc::new(crate::authority_driver::OffCore::new(5_000));
    {
        let off = off.clone();
        session.set_lone_guard(Arc::new(move || {
            off.lapse_unhanded(crate::authority_driver::wait_now_ms())
        }));
    }
    let (fs, _dir, mut core) = holder_fs(meta.clone(), false);
    let create = |name: &str| constellation_meta::MutateOp::Create {
        parent: ROOT_INO,
        name: name.into(),
        ino: meta.allocate_ino(ROOT_INO).unwrap(),
        mode: 0o644,
        uid: 0,
        gid: 0,
    };
    // No lapse: answered at once, nothing sent to the core.
    assert_eq!(fs.mutate_op(ROOT_INO, create("before")), Ok(()));
    // The process was frozen: the probe's tick is overdue by seconds.
    let now = crate::authority_driver::wait_now_ms();
    off.note_probe(now, 3_000);
    assert!(!session.durable_lone_ok());
    let (stop, submitted) = (AtomicBool::new(false), Mutex::new(Vec::new()));
    let result = std::thread::scope(|scope| {
        let responder = scope.spawn(|| core_answering_in_doubt(&mut core, &stop, &submitted));
        let result = fs.mutate_op(ROOT_INO, create("during"));
        stop.store(true, Ordering::Relaxed);
        responder.join().unwrap();
        result
    });
    assert!(result.is_err(), "not answered OK: {result:?}");
    {
        let submitted = submitted.lock().unwrap();
        assert_eq!(submitted.len(), 1, "resubmitted once: {submitted:?}");
        assert!(submitted[0].1, "in doubt");
    }
    assert_eq!(session.stats().ungated_unexpected, 1);
    // The driver hands the lapse and the core publishes again.
    off.lapse_stepped(now);
    assert!(session.durable_lone_ok());
    assert_eq!(fs.mutate_op(ROOT_INO, create("after")), Ok(()));
    assert_eq!(session.stats().ungated_unexpected, 1);
}

/// Plan 46 M1.1 step 5 (C8 condition 2): with the singleton's bump landed
/// but the archive short of the change's position, the core publishes the
/// gate on and `lone_ok` off: a `Singleton` row the fast path journals then
/// is not answered at once, it waits for the gate (the published watermark)
/// like a gated row, and is answered once the core publishes the node lone.
#[test]
fn a_singleton_row_waits_while_a_closed_configuration_is_uncommitted() {
    use constellation_meta::RowCommit;
    use std::sync::atomic::{AtomicBool, Ordering};
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let session = meta.session();
    // Gate on below the tip, the class the lease stamps, not lone.
    session.set_durable(true, 0, false, RowCommit::LONE, false);
    let (fs, _dir, _core) = holder_fs(meta.clone(), true);
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            let ino = meta.allocate_ino(ROOT_INO).unwrap();
            let r = fs.mutate_op(
                ROOT_INO,
                constellation_meta::MutateOp::Create {
                    parent: ROOT_INO,
                    name: "w".into(),
                    ino,
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                },
            );
            done.store(true, Ordering::SeqCst);
            r
        });
        std::thread::sleep(std::time::Duration::from_millis(400));
        assert!(
            !done.load(Ordering::SeqCst),
            "answered alone with the closed configuration uncommitted"
        );
        // The archive carries the journal: the core publishes lone again.
        session.set_durable(false, u64::MAX, false, RowCommit::LONE, true);
        assert_eq!(writer.join().unwrap(), Ok(()));
    });
}

/// Plan 43 C1-2: the fast path's wait follows the class the row was
/// journaled under, not the gate as it stands after the execution: a row
/// journaled `Lone` (the gate was off) is answered at once, whatever the
/// lease view says by then.
#[test]
fn the_fast_path_waits_by_the_rows_own_class() {
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let file = meta.create(ROOT_INO, "a", 0o644, 0, 0).unwrap();
    // The view says gated (a stale mirror, a gate that came on a moment
    // ago); the published class is the lone node's: the row is `Lone`.
    let (fs, _dir, _core) = holder_fs(meta.clone(), true);
    fs.do_write(file.ino, 0, b"hello").unwrap();
    fs.flush_inode(file.ino, false).unwrap();
    assert_eq!(meta.session().stats().fast_acks_waited, 0);
    assert_eq!(meta.session().stats().fast_acks_in_doubt, 0);
}

#[test]
fn an_ungated_holders_close_does_not_wait() {
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let file = meta.create(ROOT_INO, "a", 0o644, 0, 0).unwrap();
    let (fs, _dir, _core) = holder_fs(meta.clone(), false);
    fs.do_write(file.ino, 0, b"hello").unwrap();
    fs.flush_inode(file.ino, false).unwrap();
    assert_eq!(meta.getattr(file.ino).unwrap().unwrap().size, 5);
    assert_eq!(meta.session().stats().fast_acks_waited, 0);
}

/// What [`ops_against`] runs, in order.
#[derive(Clone, Copy)]
enum SyncOp {
    Fsync,
    /// A write on an `O_SYNC` descriptor.
    SyncWrite,
    /// The `close` of a write-through descriptor that wrote (ADR-66).
    Close,
}

/// Plan 39 §3.2: `fsyncs` `fsync`s drive the scripted core's drain
/// replies — each failure classified as `class` — and the drains they
/// asked for.
fn fsync_against(
    replies: Vec<Result<(), crate::sync::ErrorClass>>,
    fsyncs: usize,
) -> (Vec<Result<(), Code>>, usize) {
    ops_against(replies, &vec![SyncOp::Fsync; fsyncs])
}

fn ops_against(
    replies: Vec<Result<(), crate::sync::ErrorClass>>,
    ops: &[SyncOp],
) -> (Vec<Result<(), Code>>, usize) {
    ops_against_on(replies, ops, false)
}

/// [`ops_against`] on a node that does not hold the lease when `forwarding`:
/// its publication drains before it forwards the manifest, and the scripted
/// core accepts the forward.
fn ops_against_on(
    replies: Vec<Result<(), crate::sync::ErrorClass>>,
    ops: &[SyncOp],
    forwarding: bool,
) -> (Vec<Result<(), Code>>, usize) {
    use constellation_vfs::{Blocking, Caller, OpCtx, OpKind, OpenFlags, Vfs, WriteData};
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let file = meta.create(ROOT_INO, "a", 0o644, 0, 0).unwrap();
    let (mut fs, _dir, mut core) = holder_fs(meta, false);
    if forwarding {
        fs.sync.as_mut().unwrap().lease = Arc::new(crate::lease::LeaseView::default());
    }
    // As an engine opens it: a close may finish on the `fsync` pool.
    let fs = Arc::new(fs);
    fs.bind();
    fs.do_write(file.ino, 0, b"must reach the bucket").unwrap();
    fs.sync
        .as_ref()
        .unwrap()
        .write_mode
        .set(crate::writeback::WriteMode::Through);
    let handle = fs.any_handle(file.ino);
    let caller = Caller::new(0, 0, None);
    let mut drains = 0;
    let mut results = Vec::new();
    std::thread::scope(|scope| {
        let fsync = scope.spawn(|| {
            ops.iter()
                .map(|op| match op {
                    SyncOp::Fsync => Blocking::run(|r| {
                        fs.fsync(
                            &OpCtx::new(OpKind::Fsync, &caller),
                            file.ino,
                            constellation_vfs::Fh(0),
                            constellation_vfs::Durability::Configured,
                            r,
                        )
                    })
                    .map_err(|e| e.code()),
                    SyncOp::SyncWrite => Blocking::run(|r| {
                        fs.write(
                            &OpCtx::new(OpKind::Write, &caller),
                            file.ino,
                            constellation_vfs::Fh(0),
                            0,
                            WriteData::Borrowed(b"must reach"),
                            OpenFlags::WRITE | OpenFlags::SYNC,
                            r,
                        )
                    })
                    .map(|_| ())
                    .map_err(|e| e.code()),
                    SyncOp::Close => Blocking::run(|r| {
                        fs.flush(
                            &OpCtx::new(OpKind::Flush, &caller),
                            file.ino,
                            handle,
                            constellation_vfs::LockOwner(0),
                            r,
                        )
                    })
                    .map_err(|e| e.code()),
                })
                .collect::<Vec<_>>()
        });
        let mut replies = replies.into_iter();
        while !fsync.is_finished() {
            match core.try_recv() {
                Ok(SyncRequest::DrainInode { ino, reply, .. }) => {
                    assert_eq!(ino, file.ino);
                    drains += 1;
                    let answer = replies.next().expect("more drains than scripted");
                    let _ = reply.send(answer.map_err(|class| crate::sync::SyncFailure {
                        class,
                        message: format!("scripted {} failure", class.as_str()),
                    }));
                }
                Ok(SyncRequest::Submit { reply, .. }) => {
                    let _ = reply.send(constellation_authority::ClientReply::Outcome(
                        constellation_meta::MutateOutcome::Accepted {
                            epoch: 1,
                            records: Vec::new(),
                        },
                    ));
                }
                Ok(_) => {}
                Err(_) => std::thread::sleep(Duration::from_millis(2)),
            }
        }
        results = fsync.join().unwrap();
    });
    (results, drains)
}

/// The `hard` contract on the drain: a transient failure is retried — the
/// retry drains again although the first attempt already published the
/// write session — and the `fsync` returns 0 only once a drain succeeded.
#[test]
fn an_fsync_retries_a_transient_drain_failure_until_it_succeeds() {
    use crate::sync::ErrorClass::Transient;
    let (results, drains) = fsync_against(vec![Err(Transient), Err(Transient), Ok(())], 1);
    assert_eq!(results, vec![Ok(())]);
    assert_eq!(drains, 3, "every retry drains; only the last one succeeded");
}

/// A permanent failure is `EIO` at once, and the next `fsync` — with
/// nothing new written — still waits for the chunks the failed one could
/// not upload: never a false success.
#[test]
fn a_permanent_drain_failure_is_eio_and_the_next_fsync_drains_again() {
    use crate::sync::ErrorClass::Permanent;
    let (results, drains) = fsync_against(vec![Err(Permanent), Err(Permanent), Ok(())], 3);
    assert_eq!(results, vec![Err(Code::Io), Err(Code::Io), Ok(())]);
    assert_eq!(drains, 3);
}

/// ADR-66: a write-through close waits out a transient S3 failure as an
/// `fsync` does. Fails on the parent: the close answered `EIO` after its one
/// drain (a drain that gave up on the first failed attempt).
#[test]
fn a_close_retries_a_transient_drain_failure() {
    use crate::sync::ErrorClass::Transient;
    let (results, drains) = ops_against(vec![Err(Transient), Ok(())], &[SyncOp::Close]);
    assert_eq!(results, vec![Ok(())]);
    assert_eq!(drains, 2, "the close drained again");
}

/// The same on a node that does not hold the lease (a non-sequencer, a file
/// a delegate owns, the window after a continuation epoch): its publication
/// drains *before* it forwards the manifest, and that drain is in the retry
/// loop too. Fails on the parent: the pre-forward drain gave up after its
/// failed first try (outside any wait) and the close answered `EIO`.
#[test]
fn a_forwarding_close_retries_a_transient_drain_failure() {
    use crate::sync::ErrorClass::Transient;
    let (results, drains) =
        ops_against_on(vec![Err(Transient), Ok(()), Ok(())], &[SyncOp::Close], true);
    assert_eq!(results, vec![Ok(())]);
    assert!(drains >= 2, "the pre-forward drain was retried: {drains}");
}

/// A close's responder over a ring whose lock-wait entries are all spent
/// (`WaitStart::Refused` for every `begin_wait`): counts the calls.
struct NoWaitSlots {
    begun: Arc<std::sync::atomic::AtomicUsize>,
    answer: std::sync::mpsc::Sender<constellation_vfs::VfsResult<()>>,
}

impl constellation_vfs::Responder<()> for NoWaitSlots {
    fn done(self, result: constellation_vfs::VfsResult<()>) {
        let _ = self.answer.send(result);
    }

    fn begin_wait(&mut self) -> constellation_vfs::WaitStart {
        self.begun.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        constellation_vfs::WaitStart::Refused
    }
}

/// ADR-66, over io_uring: a waiting close takes no lock-wait entry of its
/// queue (it asks its responder for none: with every entry spent a close
/// that asked was refused and ran its wait inline, on the ring thread, and
/// the entries it did take made blocking `fcntl` locks answer `ENOLCK`),
/// and the call returns while the drain is still outstanding: the wait is
/// the `fsync` pool's. Fails on the parent: the close asked, was refused and
/// blocked its calling thread in the drain.
#[test]
fn a_waiting_close_takes_no_lock_wait_entry_and_never_blocks_its_caller() {
    use constellation_vfs::{Caller, OpCtx, OpKind, Vfs};
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let file = meta.create(ROOT_INO, "a", 0o644, 0, 0).unwrap();
    let (fs, _dir, mut core) = holder_fs(meta, false);
    let fs = Arc::new(fs);
    fs.bind();
    fs.do_write(file.ino, 0, b"must reach the bucket").unwrap();
    fs.sync
        .as_ref()
        .unwrap()
        .write_mode
        .set(crate::writeback::WriteMode::Through);
    let handle = fs.any_handle(file.ino);
    let caller = Caller::new(0, 0, None);
    let begun = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (answer, answered) = std::sync::mpsc::channel();
    let returned = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|scope| {
        let ring_thread = scope.spawn(|| {
            fs.flush(
                &OpCtx::new(OpKind::Flush, &caller),
                file.ino,
                handle,
                constellation_vfs::LockOwner(0),
                NoWaitSlots {
                    begun: begun.clone(),
                    answer,
                },
            );
            returned.store(true, std::sync::atomic::Ordering::SeqCst);
        });
        let started = std::time::Instant::now();
        let drain = loop {
            match core.try_recv() {
                Ok(SyncRequest::DrainInode { reply, .. }) => break reply,
                Ok(_) => {}
                Err(_) => {
                    assert!(started.elapsed() < LIVENESS_DEADLINE, "no drain asked");
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        };
        // The drain is outstanding: the ring thread must already be free.
        let freed = std::time::Instant::now();
        while !ring_thread.is_finished() && freed.elapsed() < Duration::from_secs(5) {
            std::thread::sleep(Duration::from_millis(1));
        }
        let was_free = returned.load(std::sync::atomic::Ordering::SeqCst);
        let _ = drain.send(Ok(()));
        ring_thread.join().unwrap();
        assert!(
            was_free,
            "the close blocked its calling thread in the drain"
        );
    });
    assert_eq!(answered.recv_timeout(LIVENESS_DEADLINE).unwrap(), Ok(()));
    assert_eq!(
        begun.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "the close asked for a lock-wait entry"
    );
}

/// Fix C's re-commit is idempotent: the first commit survived (the core
/// answers the forwarded re-commit `Conflict` and this node's replica holds
/// the first commit), so the rebased second commit carries the very manifest
/// the first one did, and the file reads back unchanged.
#[test]
fn an_in_doubt_recommit_that_conflicts_with_its_own_first_commit_is_the_same_manifest() {
    use constellation_meta::RowCommit;
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let file = meta.create(ROOT_INO, "a", 0o644, 0, 0).unwrap();
    let session = meta.session();
    session.set_durable(false, u64::MAX, false, RowCommit::FINAL, false);
    let (fs, _dir, mut core) = holder_fs(meta.clone(), false);
    fs.do_write(file.ino, 0, b"small file").unwrap();
    let mut commits: Vec<Vec<u8>> = Vec::new();
    std::thread::scope(|scope| {
        let close = scope.spawn(|| fs.flush_inode(file.ino, false));
        let started = std::time::Instant::now();
        loop {
            match core.try_recv() {
                Ok(SyncRequest::DrainInode { reply, .. }) => reply.send(Ok(())).unwrap(),
                Ok(SyncRequest::Submit { op, reply, .. }) => {
                    let constellation_meta::MutateOp::SetManifest { manifest, .. } = op else {
                        continue;
                    };
                    commits.push(manifest);
                    let outcome = if commits.len() == 1 {
                        constellation_meta::MutateOutcome::Conflict { manifest: None }
                    } else {
                        constellation_meta::MutateOutcome::Accepted {
                            epoch: 1,
                            records: Vec::new(),
                        }
                    };
                    reply
                        .send(constellation_authority::ClientReply::Outcome(outcome))
                        .unwrap();
                }
                Ok(_) => {}
                Err(_) if close.is_finished() => break,
                Err(_) => {
                    assert!(started.elapsed() < LIVENESS_DEADLINE, "the close is stuck");
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }
        close.join().unwrap().expect("the close re-commits");
    });
    assert_eq!(commits.len(), 2, "one conflict, one acceptance");
    let first_commit = meta.getattr(file.ino).unwrap().unwrap();
    assert_eq!(first_commit.size, 10);
    let replica = fs.load_manifest(file.ino).unwrap();
    assert_eq!(
        commits[1],
        replica.encode(),
        "the rebased re-commit is the first commit's manifest"
    );
    assert_eq!(
        constellation_fs_core::Manifest::decode(&commits[0])
            .unwrap()
            .chunks,
        constellation_fs_core::Manifest::decode(&commits[1])
            .unwrap()
            .chunks,
        "the same chunk set"
    );
}

/// A permanent failure stays `EIO` at once for a close: one drain.
#[test]
fn a_close_answers_eio_at_once_on_a_permanent_drain_failure() {
    use crate::sync::ErrorClass::Permanent;
    let (results, drains) = ops_against(vec![Err(Permanent)], &[SyncOp::Close]);
    assert_eq!(results, vec![Err(Code::Io)]);
    assert_eq!(drains, 1);
}

/// The caller of a close blocked on a transient outage is killed (the
/// frontend cancels the request's token): the wait ends with `EIO`, never
/// `EINTR`, and the data stays pending.
#[test]
fn a_cancelled_close_blocked_on_an_outage_ends_with_eio() {
    use constellation_vfs::{Blocking, Caller, CancelToken, OpCtx, OpKind, Vfs};
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let file = meta.create(ROOT_INO, "a", 0o644, 0, 0).unwrap();
    let (fs, _dir, mut core) = holder_fs(meta.clone(), false);
    let fs = Arc::new(fs);
    fs.bind();
    fs.do_write(file.ino, 0, b"must reach the bucket").unwrap();
    fs.sync
        .as_ref()
        .unwrap()
        .write_mode
        .set(crate::writeback::WriteMode::Through);
    let handle = fs.any_handle(file.ino);
    let caller = Caller::new(0, 0, None);
    let token = CancelToken::new();
    let mut drains = 0;
    let result = std::thread::scope(|scope| {
        let close = scope.spawn(|| {
            Blocking::run(|r| {
                fs.flush(
                    &OpCtx::new(OpKind::Flush, &caller).with_cancel(&token),
                    file.ino,
                    handle,
                    constellation_vfs::LockOwner(0),
                    r,
                )
            })
            .map_err(|e| e.code())
        });
        let started = std::time::Instant::now();
        while !close.is_finished() {
            match core.try_recv() {
                Ok(SyncRequest::DrainInode { reply, .. }) => {
                    drains += 1;
                    let _ = reply.send(Err(crate::sync::SyncFailure {
                        class: crate::sync::ErrorClass::Transient,
                        message: "scripted outage".into(),
                    }));
                    if drains == 2 {
                        token.cancel();
                    }
                }
                Ok(_) => {}
                Err(_) => std::thread::sleep(Duration::from_millis(2)),
            }
            assert!(
                started.elapsed() < LIVENESS_DEADLINE,
                "the close never ended"
            );
        }
        close.join().unwrap()
    });
    assert_eq!(result, Err(Code::Io));
    assert!(drains >= 2, "it retried before the caller was killed");
    assert!(
        meta.upload_pending_for_ino(file.ino).unwrap(),
        "the data stays pending"
    );
}

/// The soft `--fsync-timeout` ends a write-through close blocked on a
/// transient outage (ADR-66: without it the close waits the outage out):
/// the close answers `EIO` and the data stays pending.
#[test]
fn a_close_blocked_on_an_outage_ends_with_eio_at_the_soft_timeout() {
    use constellation_vfs::{Blocking, Caller, OpCtx, OpKind, Vfs};
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let file = meta.create(ROOT_INO, "a", 0o644, 0, 0).unwrap();
    let (mut fs, _dir, mut core) = holder_fs(meta.clone(), false);
    fs.sync.as_mut().unwrap().fsync = Arc::new(crate::fsync_wait::FsyncWaits::with_kernel_timeout(
        Some(Duration::from_millis(300)),
        None,
    ));
    let fs = Arc::new(fs);
    fs.bind();
    fs.do_write(file.ino, 0, b"must reach the bucket").unwrap();
    fs.sync
        .as_ref()
        .unwrap()
        .write_mode
        .set(crate::writeback::WriteMode::Through);
    let handle = fs.any_handle(file.ino);
    let caller = Caller::new(0, 0, None);
    let mut drains = 0;
    let result = std::thread::scope(|scope| {
        let close = scope.spawn(|| {
            Blocking::run(|r| {
                fs.flush(
                    &OpCtx::new(OpKind::Flush, &caller),
                    file.ino,
                    handle,
                    constellation_vfs::LockOwner(0),
                    r,
                )
            })
            .map_err(|e| e.code())
        });
        let started = std::time::Instant::now();
        while !close.is_finished() {
            match core.try_recv() {
                Ok(SyncRequest::DrainInode { reply, .. }) => {
                    drains += 1;
                    let _ = reply.send(Err(crate::sync::SyncFailure {
                        class: crate::sync::ErrorClass::Transient,
                        message: "scripted outage".into(),
                    }));
                }
                Ok(_) => {}
                Err(_) => std::thread::sleep(Duration::from_millis(2)),
            }
            assert!(
                started.elapsed() < LIVENESS_DEADLINE,
                "the close outlived the soft timeout"
            );
        }
        close.join().unwrap()
    });
    assert_eq!(result, Err(Code::Io));
    assert!(drains >= 1, "the close tried the drain before giving up");
    assert!(
        meta.upload_pending_for_ino(file.ino).unwrap(),
        "the data stays pending"
    );
}

/// The same for an `O_SYNC` write that fails: it publishes the write
/// session, so the `fsync` after it finds none — and under `--fsync-mode
/// local` would skip the drain and answer 0 for chunks still only on this
/// node — unless the failed write left the inode owed, as a failed
/// `fsync` does.
#[test]
fn a_failed_o_sync_write_leaves_the_next_fsync_draining_again() {
    use crate::sync::ErrorClass::Permanent;
    let (results, drains) = ops_against(
        vec![Err(Permanent), Err(Permanent), Ok(())],
        &[SyncOp::SyncWrite, SyncOp::Fsync, SyncOp::Fsync],
    );
    assert_eq!(results, vec![Err(Code::Io), Err(Code::Io), Ok(())]);
    assert_eq!(drains, 3, "each fsync after the failed write drained");
}

/// Plan 39 §3.7 through the real fence: data written under a cluster-lock
/// grant that then lapses is discarded at the first publication point
/// (`lock_publish_gate`), and every open file description that was open
/// then reports `EIO` exactly once — the descriptor whose `fsync` found
/// the discard, and a second one at its own next `fsync` (before, the
/// inode's one-shot "owed" flag let the second `fsync` return 0 for
/// thrown-away data). A descriptor opened after the discard owes nothing.
#[test]
fn a_lapsed_grants_discard_is_eio_once_on_every_descriptor_open_at_the_time() {
    use constellation_meta::locks::{GrantId, HeldGrant, LockMode};
    use constellation_vfs::{Blocking, Caller, Fh, OpCtx, OpKind, OpenFlags, OpenOwner, Vfs};
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let file = meta.create(ROOT_INO, "a", 0o644, 0, 0).unwrap();
    let (mut fs, _dir, mut core) = holder_fs(meta.clone(), false);
    {
        let h = fs.sync.as_mut().unwrap();
        h.locks = Some(Arc::new(crate::locks::ClusterLocks {
            meta: meta.clone(),
            tx: h.tx.clone(),
            inval: None,
            lineage: Default::default(),
            owner_wait_max: std::time::Duration::from_secs(50),
            poll_hint: std::time::Duration::from_millis(50),
            waits: Default::default(),
            orphans: Default::default(),
            kq: Default::default(),
        }));
    }
    let caller = Caller::new(0, 0, None);
    let open = || {
        Blocking::run(|r| {
            fs.open(
                &OpCtx::new(OpKind::Open, &caller),
                file.ino,
                OpenFlags::READ | OpenFlags::WRITE,
                OpenOwner::NONE,
                r,
            )
        })
        .unwrap()
        .fh
    };
    let fsync = |fh: Fh| {
        Blocking::run(|r| {
            fs.fsync(
                &OpCtx::new(OpKind::Fsync, &caller),
                file.ino,
                fh,
                constellation_vfs::Durability::Configured,
                r,
            )
        })
        .map_err(|e| e.code())
    };
    let (first, second) = (open(), open());
    // An exclusive grant, about to lapse without its release's flush.
    let now = crate::locks::now().honour;
    meta.locks().install_held(
        file.ino,
        HeldGrant {
            id: GrantId { node: 1, seq: 1 },
            mode: LockMode::Exclusive,
            until: now.plus(300),
            renew_at: now.plus(150),
            owner: 1,
            recalled: false,
            position: constellation_meta::Position::ZERO,
            renewing: None,
            releasing: false,
            first_use: false,
            idle_since: None,
            installed: now,
            lapsing: None,
            written: false,
            route: None,
            turns: 0,
            laundered: None,
            relaunders: 0,
        },
    );
    Blocking::run(|r| {
        fs.write(
            &OpCtx::new(OpKind::Write, &caller),
            file.ino,
            first,
            0,
            constellation_vfs::WriteData::Borrowed(b"written under the grant"),
            OpenFlags::WRITE,
            r,
        )
    })
    .unwrap();
    std::thread::sleep(Duration::from_millis(400));
    let stop = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|scope| {
        // The core: every drain succeeds (nothing is left to drain).
        scope.spawn(|| {
            while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                match core.try_recv() {
                    Ok(SyncRequest::DrainInode { reply, .. }) => {
                        let _ = reply.send(Ok(()));
                    }
                    Ok(_) => {}
                    Err(_) => std::thread::sleep(Duration::from_millis(2)),
                }
            }
        });
        assert_eq!(fsync(first), Err(Code::Io), "the fence discards");
        let later = open();
        assert_eq!(fsync(second), Err(Code::Io), "a second descriptor");
        assert_eq!(fsync(second), Ok(()), "reported once");
        assert_eq!(fsync(first), Ok(()), "the first reported it itself");
        assert_eq!(fsync(later), Ok(()), "opened after the discard");
        stop.store(true, std::sync::atomic::Ordering::SeqCst);
    });
    assert_eq!(
        meta.getattr(file.ino).unwrap().unwrap().size,
        0,
        "nothing written under the lapsed grant was published"
    );
}

/// Q-LOCK-CROSSFILE-INFLIGHT (the `sync_view` fence gap): `syncfs` is a
/// publication point too. Data written under a cluster-lock grant that then
/// lapses is discarded by it (`lock_publish_gate`) and the sync answers
/// `EIO`, as `fsync` and `close` do; before, `sync_view` published it.
#[test]
fn xfile_x16_sync_view_discards_data_written_under_a_lapsed_grant() {
    use constellation_meta::locks::{GrantId, HeldGrant, LockMode};
    use constellation_vfs::{Blocking, Caller, OpCtx, OpKind, OpenFlags, OpenOwner, Vfs};
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let file = meta.create(ROOT_INO, "a", 0o644, 0, 0).unwrap();
    let (mut fs, _dir, mut core) = holder_fs(meta.clone(), false);
    {
        let h = fs.sync.as_mut().unwrap();
        h.locks = Some(Arc::new(crate::locks::ClusterLocks {
            meta: meta.clone(),
            tx: h.tx.clone(),
            inval: None,
            lineage: Default::default(),
            owner_wait_max: std::time::Duration::from_secs(50),
            poll_hint: std::time::Duration::from_millis(50),
            waits: Default::default(),
            orphans: Default::default(),
            kq: Default::default(),
        }));
    }
    let caller = Caller::new(0, 0, None);
    let open = || {
        Blocking::run(|r| {
            fs.open(
                &OpCtx::new(OpKind::Open, &caller),
                file.ino,
                OpenFlags::READ | OpenFlags::WRITE,
                OpenOwner::NONE,
                r,
            )
        })
        .unwrap()
        .fh
    };
    let sync_view = || {
        Blocking::run(|r| fs.sync_view(&OpCtx::new(OpKind::Fsync, &caller), r))
            .map_err(|e| e.code())
    };
    let first = open();
    // An exclusive grant, about to lapse without its release's flush.
    let now = crate::locks::now().honour;
    meta.locks().install_held(
        file.ino,
        HeldGrant {
            id: GrantId { node: 1, seq: 1 },
            mode: LockMode::Exclusive,
            until: now.plus(300),
            renew_at: now.plus(150),
            owner: 1,
            recalled: false,
            position: constellation_meta::Position::ZERO,
            renewing: None,
            releasing: false,
            first_use: false,
            idle_since: None,
            installed: now,
            lapsing: None,
            written: false,
            route: None,
            turns: 0,
            laundered: None,
            relaunders: 0,
        },
    );
    Blocking::run(|r| {
        fs.write(
            &OpCtx::new(OpKind::Write, &caller),
            file.ino,
            first,
            0,
            constellation_vfs::WriteData::Borrowed(b"written under the grant"),
            OpenFlags::WRITE,
            r,
        )
    })
    .unwrap();
    std::thread::sleep(Duration::from_millis(400));
    let stop = std::sync::atomic::AtomicBool::new(false);
    /// Ends the core's loop when the scope body returns or panics: a failed
    /// assertion must not leave the scope waiting for the loop for ever.
    struct Stop<'a>(&'a std::sync::atomic::AtomicBool);
    impl Drop for Stop<'_> {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }
    std::thread::scope(|scope| {
        let _stop = Stop(&stop);
        // The core: every drain and barrier succeeds (nothing is left to
        // drain).
        scope.spawn(|| {
            while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                match core.try_recv() {
                    Ok(SyncRequest::DrainInode { reply, .. }) => {
                        let _ = reply.send(Ok(()));
                    }
                    Ok(SyncRequest::Barrier { reply, .. }) => {
                        let _ = reply.send(Ok(()));
                    }
                    Ok(_) => {}
                    Err(_) => std::thread::sleep(Duration::from_millis(2)),
                }
            }
        });
        assert_eq!(sync_view(), Err(Code::Io), "the fence discards");
        assert_eq!(sync_view(), Ok(()), "nothing is left to publish");
    });
    assert_eq!(
        meta.getattr(file.ino).unwrap().unwrap().size,
        0,
        "nothing written under the lapsed grant was published"
    );
    // Discarded by the fence before any commit (ADR-91's stamp would also
    // have the commit refused, and kept as a conflict copy: not this path).
    assert!(
        !meta
            .pending_replays()
            .unwrap()
            .iter()
            .any(|q| matches!(q.op, constellation_meta::MutateOp::Publish { .. })),
        "the sync committed the data instead of discarding it at the fence"
    );
}

/// Plan 39b, scripted: one `fsync` of `file` (already written as the
/// caller left it) against a core that answers every drain `Ok` and
/// counts them.
fn fsync_counting_drains(
    fs: &View,
    core: &mut tokio::sync::mpsc::UnboundedReceiver<SyncRequest>,
    ino: Ino,
) -> (Result<(), Code>, usize) {
    use constellation_vfs::{Blocking, Caller, OpCtx, OpKind, Vfs};
    let caller = Caller::new(0, 0, None);
    let mut drains = 0;
    let mut result = Ok(());
    std::thread::scope(|scope| {
        let fsync = scope.spawn(|| {
            Blocking::run(|r| {
                fs.fsync(
                    &OpCtx::new(OpKind::Fsync, &caller),
                    ino,
                    constellation_vfs::Fh(0),
                    constellation_vfs::Durability::Configured,
                    r,
                )
            })
            .map_err(|e| e.code())
        });
        while !fsync.is_finished() {
            match core.try_recv() {
                Ok(SyncRequest::DrainInode {
                    ino: drained,
                    reply,
                    ..
                }) => {
                    assert_eq!(drained, ino);
                    drains += 1;
                    let _ = reply.send(Ok(()));
                }
                Ok(_) => {}
                Err(_) => std::thread::sleep(Duration::from_millis(2)),
            }
        }
        result = fsync.join().unwrap();
    });
    (result, drains)
}

/// Plan 39b: an `fsync` of a file whose chunks are all up — nothing of it
/// in `pending_upload` — asks the sync task for no drain at all, however
/// the file got there (here: a `back` close whose upload has since
/// finished).
#[test]
fn an_fsync_with_nothing_pending_asks_for_no_drain() {
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let file = meta.create(ROOT_INO, "a", 0o644, 0, 0).unwrap();
    let (fs, _dir, mut core) = holder_fs(meta.clone(), false);
    fs.do_write(file.ino, 0, b"closed under back").unwrap();
    fs.flush_inode(file.ino, false).unwrap();
    let rows: Vec<_> = meta
        .pending_uploads()
        .unwrap()
        .into_iter()
        .filter(|(_, i)| *i == file.ino)
        .collect();
    assert!(!rows.is_empty(), "the back close queued its chunk");
    // The background upload went through.
    for (hash, ino) in rows {
        meta.ack_upload(&hash, ino).unwrap();
    }
    let (result, drains) = fsync_counting_drains(&fs, &mut core, file.ino);
    assert_eq!(result, Ok(()));
    assert_eq!(drains, 0, "nothing pending: no drain");
}

/// Plan 39b: a `back` close's queued chunks are drained by the next
/// `fsync` of the file under `--fsync-mode local` (no write session left
/// to publish), and so they are inside a continuation epoch: the epoch
/// exempts a `close()`, never a barrier (before, both returned 0 with the
/// chunks only on this node).
#[test]
fn an_fsync_drains_a_back_closes_chunks_in_and_out_of_an_epoch() {
    for epoch in [false, true] {
        let meta = Arc::new(Meta::open_in_memory().unwrap());
        let file = meta.create(ROOT_INO, "a", 0o644, 0, 0).unwrap();
        let (mut fs, _dir, mut core) = holder_fs(meta.clone(), false);
        fs.sync.as_mut().unwrap().epoch_active =
            Some(Arc::new(std::sync::atomic::AtomicBool::new(epoch)));
        fs.do_write(file.ino, 0, b"closed under back").unwrap();
        fs.flush_inode(file.ino, false).unwrap();
        let (result, drains) = fsync_counting_drains(&fs, &mut core, file.ino);
        assert_eq!(result, Ok(()), "epoch={epoch}");
        assert_eq!(
            drains, 1,
            "epoch={epoch}: the fsync drained the queued chunk"
        );
    }
}

/// The loser of a create race (harness `concurrent-create-no-excl`):
/// `ino` is the winner's file, which this replica knows only through the
/// `Exists` hint; the replica wrote `b` at offset 1, and then a later
/// epoch's segment stranded the hint (the answering tenure ended before
/// shipping it), so the inode is gone here. `fs` is not the holder.
fn hinted_and_lost(
    meta: &Arc<Meta>,
    ino: Ino,
) -> (
    View,
    TempDir,
    tokio::sync::mpsc::UnboundedReceiver<SyncRequest>,
) {
    let hinted = meta
        .install_hint(
            &[constellation_meta::LogRecord::Create {
                parent: ROOT_INO,
                name: "p19".into(),
                ino,
                mode: 0o644,
                uid: 0,
                gid: 0,
                time_ns: 1,
            }],
            constellation_meta::Position {
                seq: 0,
                pending: Some(constellation_meta::JournalPos { epoch: 1, jseq: 5 }),
                ..constellation_meta::Position::ZERO
            },
            1,
        )
        .unwrap();
    assert!(hinted.installed());
    let (mut fs, dir, core) = holder_fs(meta.clone(), false);
    // Not the holder: the close forwards.
    fs.sync.as_mut().unwrap().lease = Arc::new(crate::lease::LeaseView::default());
    fs.do_write(ino, 1, b"b").unwrap();
    // A later epoch's segment: the hint strands, the inode is gone here.
    meta.apply_segment(1, 2, &[], &constellation_meta::TouchSet::default())
        .unwrap();
    assert!(meta.getattr(ino).unwrap().is_none());
    (fs, dir, core)
}

/// Close `ino` on `fs`, the sequencer answering its forward with
/// `answer`: the close's result and the op it forwarded.
fn close_answered(
    fs: &View,
    core: &mut tokio::sync::mpsc::UnboundedReceiver<SyncRequest>,
    ino: Ino,
    answer: constellation_meta::MutateOutcome,
) -> (Result<(), Code>, Option<constellation_meta::MutateOp>) {
    let mut forwarded = None;
    let mut answer = Some(answer);
    let result = std::thread::scope(|scope| {
        let close = scope.spawn(|| fs.flush_inode(ino, false));
        let started = std::time::Instant::now();
        loop {
            match core.try_recv() {
                Ok(SyncRequest::DrainInode { reply, .. }) => reply.send(Ok(())).unwrap(),
                Ok(SyncRequest::Submit { op, reply, .. }) => {
                    forwarded = Some(op);
                    reply
                        .send(constellation_authority::ClientReply::Outcome(
                            answer.take().expect("one forward"),
                        ))
                        .unwrap();
                }
                Ok(_) => {}
                Err(_) if close.is_finished() => break,
                Err(_) => {
                    assert!(
                        started.elapsed() < Duration::from_secs(10),
                        "the close is stuck"
                    );
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }
        close.join().unwrap()
    });
    (result, forwarded)
}

/// Harness `concurrent-create-no-excl`'s lost byte: the hint is rolled
/// back before the loser's close. The close must not take an inode the
/// replica merely lacks for an unlinked one — that answered success,
/// published nothing, and the last close dropped the bytes. It asks the
/// sequencer, which has the file.
#[test]
fn a_close_of_a_file_the_replica_lost_asks_the_sequencer() {
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let ino = (7 << 40) | 19;
    let (fs, _dir, mut core) = hinted_and_lost(&meta, ino);
    let (result, forwarded) = close_answered(
        &fs,
        &mut core,
        ino,
        constellation_meta::MutateOutcome::Accepted {
            epoch: 2,
            records: Vec::new(),
        },
    );
    result.unwrap();
    match forwarded {
        Some(constellation_meta::MutateOp::SetManifest { ino: i, size, .. }) => {
            assert_eq!((i, size), (ino, 2), "the write went to the sequencer");
        }
        other => panic!("the close published nothing: {other:?}"),
    }
}

/// The takeover window: the hint is rolled back because the create it
/// carried was stranded with the old holder's tenure, so the new holder
/// has no such file either and answers the forwarded manifest
/// `NotFound`. The close must fail — a close that answered 0 must never
/// have lost its write — and the bytes stay for a later close to retry.
#[test]
fn a_close_the_sequencer_answers_not_found_fails_and_keeps_the_bytes() {
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let ino = (7 << 40) | 19;
    let (fs, _dir, mut core) = hinted_and_lost(&meta, ino);
    let (result, forwarded) = close_answered(
        &fs,
        &mut core,
        ino,
        constellation_meta::MutateOutcome::Errno(Code::NotFound),
    );
    assert!(
        matches!(
            forwarded,
            Some(constellation_meta::MutateOp::SetManifest { ino: i, .. }) if i == ino
        ),
        "the close asked the sequencer: {forwarded:?}"
    );
    assert_eq!(
        result,
        Err(Code::Stale),
        "nothing was written: not a success"
    );
    let writes = fs.writes.lock(ino);
    assert_eq!(
        fs.writes.pending_len(&writes, ino),
        Some(2),
        "the session stays for a retry"
    );
}

/// stress-ng-fs-nodes: a non-holder's `fallocate` (allocate, keep-size,
/// punch, zero-range) changes its write state like a write or a truncation
/// and never asks the core for the lease — before, it waited out a busy
/// holder for 2xTTL and failed with EIO. The new size and the zeroed
/// ranges are this session's until the close forwards them.
#[test]
fn a_nonowner_fallocate_never_asks_for_the_lease() {
    use constellation_vfs::{Blocking, FallocateMode, Fh, OpCtx, OpKind, Vfs};
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let file = meta.create(ROOT_INO, "a", 0o644, 0, 0).unwrap();
    let (mut fs, _dir, mut core) = holder_fs(meta.clone(), false);
    // Not the holder: the fast path is closed.
    fs.sync.as_mut().unwrap().lease = Arc::new(crate::lease::LeaseView::default());
    fs.do_write(file.ino, 0, &[7u8; 4096]).unwrap();
    let caller = constellation_vfs::Caller::root();
    let falloc = |off: u64, len: u64, mode: FallocateMode| {
        Blocking::run(|r| {
            fs.fallocate(
                &OpCtx::new(OpKind::Fallocate, &caller),
                file.ino,
                Fh(0),
                off,
                len,
                mode,
                r,
            )
        })
    };
    std::thread::scope(|scope| {
        let ops = scope.spawn(|| {
            falloc(0, 1 << 20, FallocateMode::empty())?;
            falloc(1 << 20, 1 << 20, FallocateMode::KEEP_SIZE)?;
            falloc(
                1024,
                1024,
                FallocateMode::PUNCH_HOLE | FallocateMode::KEEP_SIZE,
            )?;
            falloc(2048, 1024, FallocateMode::ZERO_RANGE)
        });
        let started = std::time::Instant::now();
        while !ops.is_finished() {
            if let Ok(req) = core.try_recv() {
                assert!(
                    !matches!(req, SyncRequest::Acquire { .. }),
                    "fallocate asked for the lease"
                );
            }
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "fallocate is stuck"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        ops.join().unwrap().unwrap();
    });
    while let Ok(req) = core.try_recv() {
        assert!(!matches!(req, SyncRequest::Acquire { .. }));
    }
    let ws = fs.writes.lock(file.ino);
    assert_eq!(ws.get(&file.ino).unwrap().file_len, 1 << 20);
}

/// F1/F9: the fast path judges its lease again once the op's transaction
/// holds the store's writer lock. One that ran out while the op waited for
/// the lock (a slow writer ahead of it) journals nothing locally — a row a
/// takeover would strand and replay — and sends the op through the core
/// under the same rid, as an op refused at admission goes.
#[test]
fn a_lease_that_ran_out_before_the_write_sends_the_op_through_the_core() {
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let (fs, _dir, mut core) = holder_fs(meta.clone(), false);
    let lease = fs.sync.as_ref().unwrap().lease.clone();
    let before = meta.journal_len().unwrap();
    let ino = meta.allocate_ino(ROOT_INO).unwrap();
    let mut submitted = 0;
    std::thread::scope(|scope| {
        let op = scope.spawn(|| {
            // Admitted; then, waiting for the writer lock, the lease runs
            // out (the core mirrors a lease it no longer holds).
            constellation_meta::set_before_write_hook_for_tests(Some(Box::new(move || {
                lease.mirror(
                    &LeaseState::default(),
                    Now::same(now_unix_ms()),
                    &Config::defaults(1, 1),
                    false,
                );
                true
            })));
            let r = fs.mutate_op(
                ROOT_INO,
                constellation_meta::MutateOp::Create {
                    parent: ROOT_INO,
                    name: "late".into(),
                    ino,
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                },
            );
            constellation_meta::set_before_write_hook_for_tests(None);
            r
        });
        let started = std::time::Instant::now();
        loop {
            match core.try_recv() {
                Ok(SyncRequest::Submit { op, reply, .. }) => {
                    assert!(matches!(op, constellation_meta::MutateOp::Create { .. }));
                    assert_eq!(
                        meta.journal_len().unwrap(),
                        before,
                        "journaled locally under a lease that ran out"
                    );
                    submitted += 1;
                    reply
                        .send(constellation_authority::ClientReply::Outcome(
                            constellation_meta::MutateOutcome::Accepted {
                                epoch: 1,
                                records: Vec::new(),
                            },
                        ))
                        .unwrap();
                }
                Ok(_) => {}
                Err(_) if op.is_finished() => break,
                Err(_) => {
                    assert!(started.elapsed() < Duration::from_secs(10), "stuck");
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }
        op.join().unwrap().unwrap();
    });
    assert_eq!(submitted, 1, "the op went through the core once");
    assert!(meta.lookup(ROOT_INO, "late").unwrap().is_none());
}

/// The view of a node the core has just reported deposed (`LEASE LOST`:
/// node 2 holds epoch 2): the mirror says `lost`, the fast path is
/// closed, and the recovery round has not run yet.
fn mirror_deposed(fs: &View) {
    let mut state = LeaseState::default();
    state.mark_lost(2, 2, 1);
    let lease = &fs.sync.as_ref().unwrap().lease;
    lease.mirror(
        &state,
        Now::same(now_unix_ms()),
        &Config::defaults(1, 1),
        false,
    );
    assert!(lease.is_lost());
    assert!(lease.admit().is_none(), "the fast path is closed");
}

/// `load-probe-takeover` under `pause:lock-lapse+500:10000@b`: a deposed
/// node's mutation admitted between `LEASE LOST` and the recovery round
/// (a replica rebuild from the log: 90 to 200 ms there, seconds on a slow
/// S3) was refused with `EIO` at the write gate. It goes through the
/// core, which forwards it to the new holder once the node's replays are
/// settled, like the one resubmitted in doubt and every one admitted
/// after the round.
#[test]
fn a_deposed_nodes_write_goes_through_the_core_not_eio() {
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let (fs, _dir, mut core) = holder_fs(meta.clone(), false);
    mirror_deposed(&fs);
    let before = meta.journal_len().unwrap();
    let ino = meta.allocate_ino(ROOT_INO).unwrap();
    let mut submitted = 0;
    std::thread::scope(|scope| {
        let op = scope.spawn(|| {
            fs.mutate_op(
                ROOT_INO,
                constellation_meta::MutateOp::Create {
                    parent: ROOT_INO,
                    name: "deposed".into(),
                    ino,
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                },
            )
        });
        let started = std::time::Instant::now();
        loop {
            match core.try_recv() {
                Ok(SyncRequest::Submit { op, reply, .. }) => {
                    assert!(matches!(op, constellation_meta::MutateOp::Create { .. }));
                    assert_eq!(
                        meta.journal_len().unwrap(),
                        before,
                        "journaled locally by a deposed node"
                    );
                    submitted += 1;
                    reply
                        .send(constellation_authority::ClientReply::Outcome(
                            constellation_meta::MutateOutcome::Accepted {
                                epoch: 2,
                                records: Vec::new(),
                            },
                        ))
                        .unwrap();
                }
                Ok(_) => {}
                Err(_) if op.is_finished() => break,
                Err(_) => {
                    assert!(started.elapsed() < Duration::from_secs(10), "stuck");
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }
        op.join().unwrap().expect("not refused while deposed");
    });
    assert_eq!(submitted, 1, "the op went through the core once");
}

/// A change of the file is refused while an `fsync` waits for the log, and the barrier
/// has told another description: this one is `EIO` all the same, once.
#[test]
fn an_fsync_reports_what_was_lost_while_it_waited() {
    use constellation_vfs::{Blocking, Caller, Durability, OpCtx, OpKind, Vfs};
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let ino = meta.create(ROOT_INO, "a", 0o644, 0, 0).unwrap().ino;
    let (fs, _dir, mut core) = holder_fs(meta.clone(), false);
    let fh = fs.any_handle(ino);
    let caller = Caller::root();
    let results = std::thread::scope(|scope| {
        let fsyncs = scope.spawn(|| {
            [(); 2].map(|()| {
                let cx = OpCtx::new(OpKind::Fsync, &caller);
                Blocking::run(|r| fs.fsync(&cx, ino, fh, Durability::Durable, r))
                    .map_err(|e| e.code())
            })
        });
        let started = std::time::Instant::now();
        let mut lost = false;
        while !fsyncs.is_finished() {
            assert!(started.elapsed() < LIVENESS_DEADLINE, "stuck");
            match core.try_recv() {
                Ok(SyncRequest::Barrier { reply, .. }) => {
                    if !std::mem::replace(&mut lost, true) {
                        meta.locks().note_discard(ino);
                    }
                    let _ = reply.send(Ok(()));
                }
                Ok(_) => {}
                Err(_) => std::thread::sleep(Duration::from_millis(1)),
            }
        }
        fsyncs.join().unwrap()
    });
    assert_eq!(results, [Err(Code::Io), Ok(())]);
}

/// The same refusal met by the commit an `fsync` flushes: the manifest
/// commit of a deposed node is submitted to the core (which forwards it),
/// and the `fsync` returns once the core answers it.
#[test]
fn a_deposed_nodes_fsync_commits_through_the_core_not_eio() {
    use constellation_vfs::{Blocking, Caller, OpCtx, OpKind, Vfs};
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let file = meta.create(ROOT_INO, "a", 0o644, 0, 0).unwrap();
    let (fs, _dir, mut core) = holder_fs(meta.clone(), false);
    fs.do_write(file.ino, 0, b"must reach the bucket").unwrap();
    mirror_deposed(&fs);
    let caller = Caller::new(0, 0, None);
    let mut commits = 0;
    let mut result = None;
    std::thread::scope(|scope| {
        let fsync = scope.spawn(|| {
            Blocking::run(|r| {
                fs.fsync(
                    &OpCtx::new(OpKind::Fsync, &caller),
                    file.ino,
                    constellation_vfs::Fh(0),
                    constellation_vfs::Durability::Configured,
                    r,
                )
            })
            .map_err(|e| e.code())
        });
        let started = std::time::Instant::now();
        while !fsync.is_finished() {
            match core.try_recv() {
                Ok(SyncRequest::DrainInode { reply, .. }) => {
                    let _ = reply.send(Ok(()));
                }
                Ok(SyncRequest::Submit { op, reply, .. }) => {
                    assert!(
                        matches!(op, constellation_meta::MutateOp::SetManifest { .. }),
                        "{op:?}"
                    );
                    commits += 1;
                    reply
                        .send(constellation_authority::ClientReply::Outcome(
                            constellation_meta::MutateOutcome::Accepted {
                                epoch: 2,
                                records: Vec::new(),
                            },
                        ))
                        .unwrap();
                }
                Ok(_) => {}
                Err(_) => {
                    assert!(started.elapsed() < Duration::from_secs(10), "stuck");
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }
        result = Some(fsync.join().unwrap());
    });
    assert_eq!(commits, 1, "the commit went through the core once");
    assert_eq!(result, Some(Ok(())));
}

// ---- plan 43 C2d: the delegate's fast path writes, then waits ----

const DELEG_GEN: u64 = 7;

/// A delegate's filesystem: `holder_fs` for node 1, with a directory
/// delegated to it as generation [`DELEG_GEN`], the fast path's view of
/// that delegation honoured, and the core's publication of the class
/// (`class`) and the committed stream index (`through`) for it. Returns
/// the directory too.
fn delegate_fs(
    class: constellation_meta::RowCommit,
    through: u64,
) -> (
    View,
    Arc<Meta>,
    Ino,
    TempDir,
    tokio::sync::mpsc::UnboundedReceiver<SyncRequest>,
) {
    use constellation_meta::LogRecord;
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let dir: Ino = (1 << 40) | 9;
    meta.apply_records(&[
        LogRecord::Mkdir {
            parent: ROOT_INO,
            name: "d".into(),
            ino: dir,
            mode: 0o755,
            uid: 0,
            gid: 0,
            time_ns: 1,
        },
        LogRecord::delegate_one(1, DELEG_GEN, dir, constellation_meta::SubtreeKind::Placed),
    ])
    .unwrap();
    let (fs, tmp, core) = holder_fs(meta.clone(), false);
    fs.sync
        .as_ref()
        .unwrap()
        .delegates
        .mirror(&constellation_authority::core::DelegView {
            mine: vec![(
                vec![dir],
                DELEG_GEN,
                i64::MAX,
                false,
                0,
                0,
                0,
                String::new(),
            )],
            ..Default::default()
        });
    meta.session().set_deleg_durable(
        DELEG_GEN,
        Some(constellation_meta::DelegDurable {
            commit: class,
            through,
            lost: false,
        }),
    );
    (fs, meta, dir, tmp, core)
}

fn delegate_create(dir: Ino, seq: u64) -> (constellation_meta::MutateOp, constellation_meta::Rid) {
    (
        constellation_meta::MutateOp::Create {
            parent: dir,
            name: format!("f{seq}"),
            ino: (1 << 40) | (100 + seq),
            mode: 0o644,
            uid: 0,
            gid: 0,
        },
        constellation_meta::Rid {
            node: 1,
            incarnation: 1,
            seq,
        },
    )
}

/// Waits until the delegate has journaled its `n`th row.
fn journaled_stream_row(meta: &Meta, n: u64) {
    let started = std::time::Instant::now();
    while meta.delegate_idx(DELEG_GEN).unwrap() < n {
        assert!(started.elapsed() < LIVENESS_DEADLINE, "never journaled");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// A stand-in for the core that answers whatever the write sends it with
/// "in doubt" (for at most 20 s), counting the submissions: a write that
/// should stay on the fast path never sends one, and one that does not
/// (the interim gate of C2c) fails the test instead of hanging it.
fn core_answering_in_doubt(
    core: &mut tokio::sync::mpsc::UnboundedReceiver<SyncRequest>,
    stop: &std::sync::atomic::AtomicBool,
    submitted: &Mutex<Vec<(constellation_meta::Rid, bool)>>,
) {
    use std::sync::atomic::Ordering;
    let started = std::time::Instant::now();
    while !stop.load(Ordering::Relaxed) && started.elapsed() < Duration::from_secs(20) {
        match core.try_recv() {
            Ok(SyncRequest::Submit {
                reply,
                rid,
                in_doubt,
                ..
            }) => {
                submitted.lock().unwrap().push((rid, in_doubt));
                let _ = reply.send(constellation_authority::ClientReply::InDoubt);
            }
            Ok(_) => {}
            Err(_) => std::thread::sleep(Duration::from_millis(1)),
        }
    }
}

/// Plan 43 C2d: with a class that waits, the delegate's fast path
/// journals the row with it and returns only once the core's watermark
/// covers the row. The interim gate (C2c) closed the path whenever the
/// class waited: the write went through the core and parked there.
#[test]
fn the_delegates_fast_path_writes_then_waits_for_its_group() {
    use constellation_meta::RowCommit;
    use std::sync::atomic::{AtomicBool, Ordering};
    let (fs, meta, dir, _tmp, mut core) = delegate_fs(RowCommit::DELEG_GROUP, 0);
    let h = fs.sync.as_ref().unwrap();
    let (op, rid) = delegate_create(dir, 1);
    let (stop, submitted) = (AtomicBool::new(false), Mutex::new(Vec::new()));
    std::thread::scope(|scope| {
        let responder = scope.spawn(|| core_answering_in_doubt(&mut core, &stop, &submitted));
        let write = scope.spawn(|| fs.mutate_op_rebasable_with_rid(h, dir, &op, rid));
        let journaled = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            journaled_stream_row(&meta, 1);
            // Journaled on this thread, under the published class.
            assert_eq!(
                meta.journal_tx_class(meta.journal_tip().unwrap()).unwrap(),
                Some(RowCommit::DELEG_GROUP)
            );
            std::thread::sleep(Duration::from_millis(100));
            assert!(!write.is_finished(), "the write waits for its group");
            // The group holds the stream through the row.
            meta.session().set_deleg_durable(
                DELEG_GEN,
                Some(constellation_meta::DelegDurable {
                    commit: RowCommit::DELEG_GROUP,
                    through: 1,
                    lost: false,
                }),
            );
        }));
        let result = write.join().unwrap();
        stop.store(true, Ordering::Relaxed);
        responder.join().unwrap();
        if let Err(e) = journaled {
            std::panic::resume_unwind(e);
        }
        assert!(result.is_ok());
    });
    // It never went through the core: only the stream's nudge.
    assert!(
        submitted.lock().unwrap().is_empty(),
        "the write went through the core"
    );
    let stats = meta.session().stats();
    assert_eq!((stats.fast_acks_waited, stats.fast_acks_in_doubt), (1, 0));
    assert_eq!(h.delegates.executed(), 1);
}

/// A stream holder's fast path leaves an op to the core while a row this
/// node appended as the root for another delegate has not shipped, also one
/// the session does not name yet (a client can read it before the core has
/// noted it), and takes ops again once the row has shipped. Before, it
/// executed and answered at once: a deposition strands the append, and the
/// answered op was replayed. (The fixture is a delegate's file system that
/// also holds a root append; its core only answers in doubt.)
#[test]
fn the_fast_path_leaves_an_op_on_an_unshipped_append_to_the_core() {
    use constellation_meta::{LogRecord, MetaStore, Position, Rid, RowCommit};
    use std::sync::atomic::{AtomicBool, Ordering};
    const FAR_GEN: u64 = 9;
    let (fs, meta, dir, _tmp, mut core) = delegate_fs(RowCommit::FINAL, 0);
    let h = fs.sync.as_ref().unwrap();
    meta.set_holder_epoch(1);
    let far = Rid {
        node: 2,
        incarnation: 1,
        seq: 1,
    };
    let row = [
        LogRecord::Create {
            parent: ROOT_INO,
            name: "far".into(),
            ino: (2 << 40) | 1,
            mode: 0o644,
            uid: 0,
            gid: 0,
            time_ns: 5,
        },
        LogRecord::Completed { rid: far },
    ];
    assert!(meta
        .apply_delegate_tx(&row, Some(far), FAR_GEN, 1, Position::ZERO)
        .unwrap());
    assert_eq!(meta.session().stream_applied(FAR_GEN), 0, "premise");
    let tip = meta.journal_tip().unwrap();
    let (stop, submitted) = (AtomicBool::new(false), Mutex::new(Vec::new()));
    std::thread::scope(|scope| {
        let responder = scope.spawn(|| core_answering_in_doubt(&mut core, &stop, &submitted));
        let (op, rid) = delegate_create(dir, 1);
        let held = fs.mutate_op_rebasable_with_rid(h, dir, &op, rid);
        let executed = h.delegates.executed();
        meta.ack_journal(tip).unwrap();
        let (op, rid) = delegate_create(dir, 2);
        let shipped = fs.mutate_op_rebasable_with_rid(h, dir, &op, rid);
        stop.store(true, Ordering::Relaxed);
        responder.join().unwrap();
        assert_eq!(executed, 0, "executed on an append that has not shipped");
        assert!(held.is_err(), "answered on an append that has not shipped");
        assert!(shipped.is_ok(), "not taken after the ship");
    });
    assert_eq!(submitted.lock().unwrap().len(), 1);
    assert_eq!(h.delegates.executed(), 1);
}

/// A row the core says is committed already (the watermark covers it by
/// the time the write is done) is answered without a wait; a class that
/// does not wait (`Final`, a designation's) never looks at the watermark.
#[test]
fn the_delegates_fast_path_answers_a_final_row_and_a_committed_row_at_once() {
    use constellation_meta::RowCommit;
    use std::sync::atomic::{AtomicBool, Ordering};
    let (fs, meta, dir, _tmp, mut core) = delegate_fs(RowCommit::FINAL, 0);
    let h = fs.sync.as_ref().unwrap();
    let (stop, submitted) = (AtomicBool::new(false), Mutex::new(Vec::new()));
    let (first, second) = std::thread::scope(|scope| {
        let responder = scope.spawn(|| core_answering_in_doubt(&mut core, &stop, &submitted));
        let (op, rid) = delegate_create(dir, 1);
        let first = fs.mutate_op_rebasable_with_rid(h, dir, &op, rid).is_ok();
        assert_eq!(
            meta.journal_tx_class(meta.journal_tip().unwrap()).unwrap(),
            Some(RowCommit::FINAL)
        );
        assert_eq!(meta.session().stats().fast_acks_waited, 0);
        // A group class with the watermark past the row: answered, counted.
        meta.session().set_deleg_durable(
            DELEG_GEN,
            Some(constellation_meta::DelegDurable {
                commit: RowCommit::DELEG_GROUP,
                through: u64::MAX,
                lost: false,
            }),
        );
        let (op, rid) = delegate_create(dir, 2);
        let second = fs.mutate_op_rebasable_with_rid(h, dir, &op, rid).is_ok();
        stop.store(true, Ordering::Relaxed);
        responder.join().unwrap();
        (first, second)
    });
    assert!(first && second);
    assert!(
        submitted.lock().unwrap().is_empty(),
        "went through the core"
    );
    assert_eq!(
        meta.journal_tx_class(meta.journal_tip().unwrap()).unwrap(),
        Some(RowCommit::DELEG_GROUP)
    );
    assert_eq!(meta.session().stats().fast_acks_waited, 1);
    assert_eq!(h.delegates.executed(), 2);
}

/// ADR-132: a row is stamped `Final`, and before it is committed the core
/// begins to wait (a backup is brought up). The answer waits too: the backup may
/// have been listed at a journal tip without the row. Fails on the parent: the
/// write is answered at once.
#[test]
fn a_final_row_committed_after_the_rule_changed_waits() {
    use constellation_meta::{write_check_hook, DelegDurable, RowCommit};
    use std::sync::atomic::{AtomicBool, Ordering};
    let (fs, meta, dir, _tmp, mut core) = delegate_fs(RowCommit::FINAL, 0);
    let h = fs.sync.as_ref().unwrap();
    let publish = |through| {
        Some(DelegDurable {
            commit: RowCommit::group(0, constellation_meta::GroupOn::Archive),
            through,
            lost: false,
        })
    };
    let (op, rid) = delegate_create(dir, 1);
    let (stop, submitted) = (AtomicBool::new(false), Mutex::new(Vec::new()));
    let waited = std::thread::scope(|scope| {
        let responder = scope.spawn(|| core_answering_in_doubt(&mut core, &stop, &submitted));
        let stamped = meta.clone();
        let write = scope.spawn(|| {
            // (A thread-local hook.)
            write_check_hook::set(Some(Box::new(move |at| {
                if at == write_check_hook::At::Classed {
                    stamped.session().set_deleg_durable(DELEG_GEN, publish(0));
                }
                true
            })));
            let r = fs.mutate_op_rebasable_with_rid(h, dir, &op, rid);
            write_check_hook::set(None);
            r
        });
        journaled_stream_row(&meta, 1);
        std::thread::sleep(Duration::from_millis(100));
        let waited = !write.is_finished();
        meta.session().set_deleg_durable(DELEG_GEN, publish(1));
        assert!(write.join().unwrap().is_ok());
        stop.store(true, Ordering::Relaxed);
        responder.join().unwrap();
        waited
    });
    assert_eq!(
        meta.journal_tx_class(meta.journal_tip().unwrap()).unwrap(),
        Some(RowCommit::FINAL),
        "premise: stamped before the change"
    );
    assert!(waited, "answered before the archive had the row");
}

/// A generation the core stops publishing (ended here), or one it marks
/// lost, is not an answer: the op is in doubt and goes back through the
/// core under its rid, which answers from the row's commit.
#[test]
fn the_delegates_fast_path_resubmits_in_doubt_when_its_generation_is_lost() {
    use constellation_meta::RowCommit;
    use std::sync::atomic::{AtomicBool, Ordering};
    for withdraw in [false, true] {
        let (fs, meta, dir, _tmp, mut core) = delegate_fs(RowCommit::DELEG_GROUP, 0);
        let h = fs.sync.as_ref().unwrap();
        let (op, rid) = delegate_create(dir, 1);
        let (stop, submitted) = (AtomicBool::new(false), Mutex::new(Vec::new()));
        let result = std::thread::scope(|scope| {
            let responder = scope.spawn(|| core_answering_in_doubt(&mut core, &stop, &submitted));
            let write = scope.spawn(|| fs.mutate_op_rebasable_with_rid(h, dir, &op, rid));
            let waiting = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                journaled_stream_row(&meta, 1);
                std::thread::sleep(Duration::from_millis(50));
                assert!(!write.is_finished());
                if withdraw {
                    meta.session().set_deleg_durable(DELEG_GEN, None);
                } else {
                    meta.session().set_deleg_durable(
                        DELEG_GEN,
                        Some(constellation_meta::DelegDurable {
                            commit: RowCommit::DELEG_GROUP,
                            through: 0,
                            lost: true,
                        }),
                    );
                }
            }));
            let result = write.join().unwrap();
            stop.store(true, Ordering::Relaxed);
            responder.join().unwrap();
            if let Err(e) = waiting {
                std::panic::resume_unwind(e);
            }
            result
        });
        assert_eq!(
            *submitted.lock().unwrap(),
            vec![(rid, true)],
            "resubmitted once, in doubt"
        );
        assert!(result.is_err(), "not answered OK");
        assert_eq!(meta.session().stats().fast_acks_in_doubt, 1);
    }
}

/// Review claim 1 (fail-before): the row's class is decided when it is
/// journaled (plan 43 §5.1), not at the admission. A write admitted while
/// the core published the archive's rule, then waiting for the writer lock
/// while the core publishes `DelegateNodeGroup` (a backup was recorded), must be
/// journaled `DelegateNodeGroup` and wait for its group.
#[test]
fn a_delegates_row_is_classed_when_it_is_journaled_not_when_admitted() {
    use constellation_meta::RowCommit;
    use std::sync::atomic::{AtomicBool, Ordering};
    let (fs, meta, dir, _tmp, mut core) = delegate_fs(RowCommit::ARCHIVE, 0);
    let h = fs.sync.as_ref().unwrap();
    let (op, rid) = delegate_create(dir, 1);
    let (stop, submitted) = (AtomicBool::new(false), Mutex::new(Vec::new()));
    let hook_ran = std::sync::Arc::new(AtomicBool::new(false));
    let (class, waited) = std::thread::scope(|scope| {
        let responder = scope.spawn(|| core_answering_in_doubt(&mut core, &stop, &submitted));
        let write = scope.spawn(|| {
            // Admitted under the archive's rule; while it waits for the writer lock the
            // core publishes the group's class.
            let m = meta.clone();
            let ran = hook_ran.clone();
            constellation_meta::set_before_write_hook_for_tests(Some(Box::new(move || {
                ran.store(true, Ordering::Relaxed);
                m.session().set_deleg_durable(
                    DELEG_GEN,
                    Some(constellation_meta::DelegDurable {
                        commit: RowCommit::DELEG_GROUP,
                        through: 0,
                        lost: false,
                    }),
                );
                true
            })));
            let r = fs.mutate_op_rebasable_with_rid(h, dir, &op, rid);
            constellation_meta::set_before_write_hook_for_tests(None);
            r
        });
        journaled_stream_row(&meta, 1);
        let class = meta.journal_tx_class(meta.journal_tip().unwrap()).unwrap();
        std::thread::sleep(Duration::from_millis(100));
        let waited = !write.is_finished();
        // The group holds the stream through the row.
        meta.session().set_deleg_durable(
            DELEG_GEN,
            Some(constellation_meta::DelegDurable {
                commit: RowCommit::DELEG_GROUP,
                through: 1,
                lost: false,
            }),
        );
        let _ = write.join().unwrap();
        stop.store(true, Ordering::Relaxed);
        responder.join().unwrap();
        (class, waited)
    });
    assert!(hook_ran.load(Ordering::Relaxed), "the hook never ran");
    assert!(
        class == Some(RowCommit::DELEG_GROUP) && waited,
        "the core published DelegateNodeGroup before the row was journaled: journaled class {class:?}, \
         write waited for its group: {waited}"
    );
}

/// Plan 46 M1.1 step 4 (fail-before: the row is stamped with the published
/// version): a `DelegateNodeGroup` record the store applies between the core's
/// publication and the fast path's journal sends the op through the core,
/// and the row is journaled by the fast path again once the core publishes
/// the version the store records.
#[test]
fn a_delegates_fast_path_row_waits_for_the_published_version_to_reach_the_store() {
    use constellation_meta::{GroupOn, RowCommit};
    use std::sync::atomic::{AtomicBool, Ordering};
    let (fs, meta, dir, _tmp, mut core) = delegate_fs(RowCommit::group(0, GroupOn::Delegate), 10);
    let h = fs.sync.as_ref().unwrap();
    let publish = |version| {
        meta.session().set_deleg_durable(
            DELEG_GEN,
            Some(constellation_meta::DelegDurable {
                commit: RowCommit::group(version, GroupOn::Delegate),
                through: 10,
                lost: false,
            }),
        );
    };
    let (op1, rid1) = delegate_create(dir, 1);
    let (op2, rid2) = delegate_create(dir, 2);
    let (stop, submitted) = (AtomicBool::new(false), Mutex::new(Vec::new()));
    std::thread::scope(|scope| {
        let responder = scope.spawn(|| core_answering_in_doubt(&mut core, &stop, &submitted));
        // The store applies the group's version 1; the core still publishes 0.
        meta.apply_records(&[constellation_meta::LogRecord::DelegateNodeGroup {
            node: 1,
            gen: DELEG_GEN,
            version: 1,
            backups: vec![2],
        }])
        .unwrap();
        let _ = fs.mutate_op_rebasable_with_rid(h, dir, &op1, rid1);
        assert_eq!(meta.delegate_idx(DELEG_GEN).unwrap(), 0, "not journaled");
        assert!(submitted
            .lock()
            .unwrap()
            .iter()
            .any(|(rid, _)| *rid == rid1));
        // The core publishes the new version: the fast path stamps it.
        publish(1);
        let second = fs.mutate_op_rebasable_with_rid(h, dir, &op2, rid2);
        let stamped = meta.journal_tx_class(meta.journal_tip().unwrap()).unwrap();
        stop.store(true, Ordering::Relaxed);
        responder.join().unwrap();
        assert!(second.is_ok());
        assert_eq!(stamped, Some(RowCommit::group(1, GroupOn::Delegate)));
    });
}

/// Indicative cost of the per-operation lone check, one to eight threads
/// (`cargo test -p constellation-engine --release --lib -- --ignored
/// lone_check_cost --nocapture`): the published word alone, as before the
/// guard, against the guarded check.
#[test]
#[ignore]
fn lone_check_cost() {
    use constellation_meta::RowCommit;
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let session = meta.session();
    session.set_durable(false, u64::MAX, false, RowCommit::LONE, true);
    let off = Arc::new(crate::authority_driver::OffCore::new(5_000));
    let n: u64 = 20_000_000;
    let run = |threads: usize| -> f64 {
        let started = std::time::Instant::now();
        std::thread::scope(|scope| {
            for _ in 0..threads {
                scope.spawn(|| {
                    let mut ok = 0u64;
                    for _ in 0..n {
                        ok += session.durable_lone_ok() as u64;
                    }
                    std::hint::black_box(ok);
                });
            }
        });
        started.elapsed().as_nanos() as f64 / n as f64
    };
    for threads in [1, 4, 8] {
        eprintln!(
            "LONECHECK unguarded threads={threads} ns/op {:.1}",
            run(threads)
        );
    }
    {
        let off = off.clone();
        session.set_lone_guard(Arc::new(move || {
            off.lapse_unhanded(crate::authority_driver::wait_now_ms())
        }));
    }
    for threads in [1, 4, 8] {
        eprintln!(
            "LONECHECK guarded threads={threads} ns/op {:.1}",
            run(threads)
        );
    }
}

/// `stress-ng-fs`, single node holding its own sticky stream (ADR-55): each
/// delegate fast-path write sent a payload-free `Journaled`, queued tens of
/// thousands deep behind a drain and a `getlk`. With the views' wake-ups
/// coalesced a flood of writes queues one, whatever their number; the next
/// one queues again once the driver has taken it.
#[test]
fn a_flood_of_delegate_writes_queues_one_journaled() {
    use constellation_meta::RowCommit;
    const WRITES: u64 = 200;
    let (mut fs, meta, dir, _tmp, mut core) = delegate_fs(RowCommit::FINAL, 0);
    let wake = Arc::new(crate::sync::WakeCoalesce::default());
    fs.sync.as_mut().unwrap().coalesce = Some(wake.clone());
    let h = fs.sync.as_ref().unwrap();
    for seq in 1..=WRITES {
        let (op, rid) = delegate_create(dir, seq);
        assert!(fs.mutate_op_rebasable_with_rid(h, dir, &op, rid).is_ok());
    }
    assert_eq!(h.delegates.executed(), WRITES, "every write ran here");
    assert_eq!(meta.delegate_idx(DELEG_GEN).unwrap(), WRITES);
    let mut queued = Vec::new();
    while let Ok(req) = core.try_recv() {
        queued.push(req);
    }
    assert_eq!(
        queued
            .iter()
            .filter(|r| matches!(r, SyncRequest::Journaled))
            .count(),
        1,
        "{} requests queued for {WRITES} writes",
        queued.len()
    );
    // The driver takes it and acts; the next write wakes it again.
    wake.taken(&queued[0]);
    let (op, rid) = delegate_create(dir, WRITES + 1);
    assert!(fs.mutate_op_rebasable_with_rid(h, dir, &op, rid).is_ok());
    assert!(matches!(core.try_recv(), Ok(SyncRequest::Journaled)));
    assert!(core.try_recv().is_err());
}

/// The same for the sealed chunks' `Nudge`.
#[test]
fn a_flood_of_nudges_queues_one() {
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let (mut fs, _dir, mut core) = holder_fs(meta, false);
    let wake = Arc::new(crate::sync::WakeCoalesce::default());
    fs.sync.as_mut().unwrap().coalesce = Some(wake.clone());
    for _ in 0..1000 {
        fs.nudge_sync();
    }
    let first = core.try_recv().expect("one nudge queued");
    assert!(matches!(first, SyncRequest::Nudge));
    assert!(core.try_recv().is_err(), "more than one nudge queued");
    wake.taken(&first);
    fs.nudge_sync();
    assert!(matches!(core.try_recv(), Ok(SyncRequest::Nudge)));
}

/// While a leave makes sure that nothing is left behind, a mutation and the
/// close or fsync of a file with unwritten data wait and have not run: no
/// row appears that the leave's check did not see. A failed leave lets them
/// go on; once the node has left they are refused, still without having run,
/// and so is whatever comes after.
#[test]
fn mutations_wait_for_a_leave_and_run_only_if_it_failed() {
    for left in [false, true] {
        let meta = Arc::new(Meta::open_in_memory().unwrap());
        let closed = meta.create(ROOT_INO, "closed", 0o644, 0, 0).unwrap().ino;
        let synced = meta.create(ROOT_INO, "synced", 0o644, 0, 0).unwrap().ino;
        let (fs, _dir, mut core) = holder_fs(meta.clone(), false);
        let h = fs.sync.as_ref().unwrap();
        fs.do_write(closed, 0, b"hello").unwrap();
        fs.do_write(synced, 0, b"hello").unwrap();
        let tip = meta.journal_tip().unwrap();
        std::thread::scope(|scope| {
            // (In the scope: a failed assertion opens it, and no thread hangs.)
            // A commit admitted before is one the leave waits for.
            let admitted = h.lease.admit().expect("open");
            let leaving = crate::leave::Leaving::begin(&h.lease).unwrap();
            let shut = crate::leave::Shut::new(Arc::new(leaving), meta.clone());
            assert_eq!(h.lease.running(), 1);
            drop(admitted);
            assert!(h.lease.admit().is_none(), "admitted behind the gate");
            let (op, rid) = delegate_create(ROOT_INO, 1);
            let view = &fs;
            let create = scope
                .spawn(move || fs_result(view.mutate_op_rebasable_with_rid(h, ROOT_INO, &op, rid)));
            let close = scope.spawn(|| fs.flush_inode(closed, false));
            let sync = scope.spawn(|| fs.flush_inode(synced, true));
            std::thread::sleep(Duration::from_millis(300));
            let done = [
                create.is_finished(),
                close.is_finished(),
                sync.is_finished(),
            ];
            assert_eq!(done, [false; 3], "create, close, fsync");
            assert_eq!(meta.journal_tip().unwrap(), tip, "ran behind the gate");
            if left {
                meta.kv_set("left", "1").unwrap();
            }
            drop(shut);
            // The core, for the fsync's drain.
            let started = std::time::Instant::now();
            while !(create.is_finished() && close.is_finished() && sync.is_finished()) {
                if let Ok(SyncRequest::DrainInode { reply, .. }) = core.try_recv() {
                    let _ = reply.send(Ok(()));
                }
                if started.elapsed() > LIVENESS_DEADLINE {
                    // (Whoever still waits for the core gets its error.)
                    core.close();
                    while core.try_recv().is_ok() {}
                    panic!("still waiting after the leave ended");
                }
                std::thread::sleep(Duration::from_millis(1));
            }
            let results = [
                create.join().unwrap(),
                close.join().unwrap(),
                sync.join().unwrap(),
            ];
            let wanted = if left { Err(Code::Io) } else { Ok(()) };
            assert_eq!(results, [wanted; 3], "left: {left}");
        });
        // (Asked first: a write that got past the gate would wait for the
        // core, which nobody runs from here on.)
        let open = h.lease.leave_gate.enter(Duration::ZERO).is_some();
        assert_eq!(open, !left, "the gate after the leave");
        let (op, rid) = delegate_create(ROOT_INO, 2);
        let later = fs_result(fs.mutate_op_rebasable_with_rid(h, ROOT_INO, &op, rid));
        assert_eq!(later.is_ok(), !left);
        assert_eq!(meta.journal_tip().unwrap() == tip, left, "left: {left}");
    }
}

fn fs_result(result: Result<(), MutateFail>) -> Result<(), Code> {
    result.map_err(|e| match e {
        MutateFail::Errno(code) => code,
        MutateFail::InDoubt { .. } => Code::Io,
        _ => panic!("not an errno"),
    })
}
