//! Log bootstrap and the segment codec's daemon-side helpers (what is
//! left of the shipper after plan 30 M5 phase 2).
//!
//! The shipping, tailing, publishing and lease sequencing that lived here
//! — one PUT per round, the GET-next probe, own-segment recovery, epoch
//! fencing, the ride-along atime drain, the takeover's epoch marker, the
//! publish cadence — is the authority core's (`constellation_authority::
//! core::jobs`), driven by `crate::authority_driver` in the daemon and by
//! the simulation in tests. The segment envelope itself is
//! `constellation_authority::segment` (postcard, version 2).
//!
//! What stays: building a fresh replica from S3 (`bootstrap`: the commit
//! chain's head plus the log after it, or a genesis replay), and the
//! knobs the driver reads.

use anyhow::{bail, Context, Result};
use constellation_authority::segment::{decode, Segment};
use constellation_meta::removal::{delete_removed_store, remove_store};
use constellation_meta::{Meta, MetaStore, SegmentApplied};
use constellation_store_s3::log::PARTITION;
use constellation_store_s3::LogStore;
use std::collections::HashSet;
use std::sync::Arc;

/// Default for `CONSTELLATION_PUBLISH_IDLE_S`: publish whenever `ns` has
/// dirty keys and this many seconds have passed since the last publish
/// attempt (the every-`publish_every`-segments cadence only fires for a
/// node actively shipping its own writes).
const PUBLISH_IDLE_S_DEFAULT: u64 = 30;

pub fn publish_idle_interval() -> std::time::Duration {
    let secs: u64 = std::env::var("CONSTELLATION_PUBLISH_IDLE_S")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(PUBLISH_IDLE_S_DEFAULT);
    std::time::Duration::from_secs(secs)
}

/// Plan 28 S6: rebuild the replica from the commit chain's head, then
/// tail the log from the commit's `applied` position. `false` when the
/// chain is empty (a fresh filesystem with no commit yet), so the caller
/// falls back to a genesis replay of the whole log.
///
/// A half-written replica is removed on failure, so the fallback (or a
/// retry) starts from nothing rather than from a partial load.
async fn bootstrap_from_tree(db_path: &std::path::Path, log: &LogStore) -> Result<bool> {
    let scratch = db_path.with_extension(SCRATCH);
    let _ = std::fs::remove_dir_all(&scratch);
    let result = async {
        let reader = crate::mtree_read::ChainReader::for_log(log, &scratch)?;
        if reader.head().await?.is_none() {
            return Ok(None);
        }
        let meta = Arc::new(Meta::open(db_path)?);
        let Some(loaded) =
            crate::mtree_read::bootstrap_from_commit(&reader, Arc::clone(&meta)).await?
        else {
            return Ok(None);
        };
        let replayed = replay_from(&meta, log, PARTITION, loaded.commit.applied).await?;
        crate::mtree_publish::remember_loaded_commit(&meta, &loaded.commit)?;
        for ino in meta.orphans()? {
            meta.reap_orphan(ino)?;
        }
        // Everything the load left to do is done: a crash before this point
        // leaves the marker, and the store is wiped and loaded again.
        meta.finish_bootstrap()?;
        tracing::info!(
            seq = loaded.commit.seq,
            inodes = loaded.inodes,
            dentries = loaded.dentries,
            replayed,
            "bootstrapped metadata replica from commit"
        );
        anyhow::Ok(Some(()))
    }
    .await;
    let _ = std::fs::remove_dir_all(&scratch);
    match result {
        Ok(Some(())) => Ok(true),
        Ok(None) => {
            remove_db(db_path);
            Ok(false)
        }
        Err(e) => {
            remove_db(db_path);
            Err(e.context("bootstrapping the metadata replica from the commit chain"))
        }
    }
}

/// The replica at `db_path`, if there is one worth keeping: `None` when
/// the directory is absent, or when a crash left it half-loaded (a
/// bootstrap from a commit that never finished: names without the rows
/// derived from them, `MetaError::BootstrapInterrupted`), or no node claimed it
/// and it holds no change of its own: nothing says of which file system it is a
/// replica. Those are removed, so the caller bootstraps it afresh.
///
/// # Errors
/// Any other failure to open the store.
pub fn open_existing_replica(db_path: &std::path::Path) -> Result<Option<Meta>> {
    if let Err(error) = delete_removed_store(db_path) {
        tracing::warn!(%error, path = %db_path.display(), "a removed replica stays");
    }
    if !db_path.exists() {
        return Ok(None);
    }
    match Meta::open(db_path) {
        Ok(meta) => {
            if meta.kv_get("node_id")?.is_some()
                || meta.unshipped_work()?.is_some()
                || meta.kept_aside_count()? > 0
                || meta.kept_aside_waiting()? > 0
                || meta.set_aside_count()? > 0
            {
                return Ok(Some(meta));
            }
            drop(meta);
            tracing::info!("no node claimed the metadata replica; removing it to bootstrap again");
            remove_store(db_path).with_context(|| format!("removing {}", db_path.display()))?;
            Ok(None)
        }
        Err(constellation_meta::MetaError::BootstrapInterrupted) => {
            tracing::warn!(
                "the metadata replica was left half-loaded by an interrupted bootstrap; \
                 removing it to bootstrap again"
            );
            remove_db(db_path);
            Ok(None)
        }
        Err(e) => Err(anyhow::Error::new(e).context(format!(
            "opening {}: the replica was not removed. Another --state-dir loads the file system afresh",
            db_path.display()
        ))),
    }
}

/// The replica in `state_dir` for a command that runs without the daemon, which brings
/// it up to the log of this file system, and whether it was loaded just now, for this
/// command. One that was there is never removed: it is refused if it is another file
/// system's, or if nothing says whose it is. The caller holds `daemon.lock`.
///
/// # Errors
/// When the store can't be opened or loaded, when S3 can't be read, and when the store
/// there is not known to be this file system's ([`crate::mount_record::check`]).
pub async fn open_offline(state_dir: &std::path::Path, log: &LogStore) -> Result<(Meta, bool)> {
    let db_path = state_dir.join("meta.db");
    if !db_path.exists() {
        bootstrap(&db_path, log).await?;
        return Ok((Meta::open(&db_path)?, true));
    }
    let meta = Meta::open(&db_path).with_context(|| {
        format!(
            "opening {}: nothing was removed. If an interrupted start left it, mount the file \
             system with this state directory, which loads it again; or use another --state-dir",
            db_path.display()
        )
    })?;
    crate::mount_record::check(log.inner().clone(), &meta, state_dir).await?;
    Ok((meta, false))
}

/// The side store of a rebuild, in the state directory.
pub(crate) const REBUILD_DB: &str = ".replica-rebuild.db";
/// The extension of a bootstrap's scratch folder, beside the store it fills.
const SCRATCH: &str = "bootstrap-nodes";

/// Deletes what a rebuild or a bootstrap left in `state_dir` when its process died:
/// it may be what fills the disk, and the store needs space to open.
///
/// Nothing in it is an only copy. The side store holds what the log and the registry
/// in S3 say; a rebuild that reached the node's own store copied all of it in one
/// transaction. The scratch folders cache tree nodes from S3.
///
/// Only for the process that holds the directory's lock: another one's rebuild may
/// be running.
pub fn delete_leftover_rebuild(state_dir: &std::path::Path) {
    let side = state_dir.join(REBUILD_DB);
    let own = state_dir.join("meta.db");
    if let Err(error) = delete_removed_store(&own) {
        tracing::warn!(%error, path = %own.display(), "a removed replica stays");
    }
    for left in [
        side.with_extension(SCRATCH),
        side,
        own.with_extension(SCRATCH),
    ] {
        match std::fs::remove_dir_all(&left) {
            Ok(()) => tracing::info!(path = %left.display(), "deleted an unfinished rebuild"),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                tracing::warn!(%error, path = %left.display(), "an unfinished rebuild stays")
            }
        }
    }
}

/// `db_path` is an fjall database directory (plan 29 M1: no more
/// `.db`/`-wal`/`-shm` sibling files to clean up).
fn remove_db(db_path: &std::path::Path) {
    if let Err(error) = remove_store(db_path) {
        tracing::warn!(%error, path = %db_path.display(), "the replica stays");
    }
}

/// Apply `part`'s contiguous log run after `start` and record where it
/// stopped. Shared by both bootstrap paths (from a commit, and genesis),
/// and so by every rebuild (`authority_driver::rebuild_replica`).
///
/// Plan 43 §11 Q20 (h): "applied, unfenced" means here what it means to
/// the running core's tail (`Core::apply_incoming`) and to its start: a
/// segment of a superseded epoch (`0 < epoch <` the highest applied so
/// far, seeded from the replica's recorded applied position, which a commit
/// carries) is skipped, and the others are applied as a tail applies them
/// (`Meta::apply_segment_rows`), with everything it records beside the
/// namespace: the journal position, whose epoch is the floor a core started
/// on this replica fences from (`Replica::applied_epoch`), the outcomes, the
/// inbox positions, and what the log holds of every stream and tail.
async fn replay_from(meta: &Meta, log: &LogStore, part: &str, start: u64) -> Result<usize> {
    let part_log = log.with_partition(part);
    let mut applied = start;
    let mut replayed = 0usize;
    let mut max_epoch = meta.applied_pos()?.map_or(0, |pos| pos.epoch);
    let seqs = part_log.list_segments_from(start + 1).await?;
    // A first segment past `start + 1` means retention already pruned the
    // records this base needs. Stopping at the gap would hand back a
    // replica silently missing that history, so this must fail loudly.
    if let Some(&first) = seqs.first() {
        if first > start + 1 {
            bail!(
                "{part}: the log starts at segment {first}, but this bootstrap base \
                 covers only up to {start}; segments in between were pruned"
            );
        }
    }
    meta.set_applied_seq(start)?;
    for seq in seqs {
        if seq != applied + 1 {
            break;
        }
        let seg = decode(&part_log.get_segment(seq).await?)?;
        let step = replay_segment(meta, seq, &seg, &mut max_epoch)
            .with_context(|| format!("replaying {part} log segment {seq}"))?;
        if let Replayed::Applied(_) = step {
            replayed += seg.records.len();
        }
        applied = seq;
    }
    Ok(replayed)
}

/// What [`replay_segment`] did with a segment.
#[derive(Debug)]
pub(crate) enum Replayed {
    /// Of a superseded epoch: only the position moved.
    Fenced,
    Applied(SegmentApplied),
}

/// Bring one segment of the log into a store that has no work of its own: the
/// one place that says how the log reads ([`replay_from`], and the check of a
/// commit against the log, [`crate::logcheck`]). `max_epoch` is the highest
/// epoch applied so far.
pub(crate) fn replay_segment(
    meta: &Meta,
    seq: u64,
    seg: &Segment,
    max_epoch: &mut u64,
) -> Result<Replayed> {
    if seg.epoch > 0 && seg.epoch < *max_epoch {
        tracing::error!(
            seq,
            epoch = seg.epoch,
            max_epoch = *max_epoch,
            "FENCING VIOLATION: segment from a superseded lease epoch; skipping"
        );
        meta.set_applied_seq(seq)?;
        return Ok(Replayed::Fenced);
    }
    let applied = meta.apply_segment_rows(
        seq,
        seg.epoch,
        seg.through,
        &seg.rows,
        &seg.origins,
        &seg.records,
        &constellation_meta::TouchSet::default(),
    )?;
    *max_epoch = (*max_epoch).max(seg.epoch);
    Ok(Replayed::Applied(applied))
}

/// A mount of an existing replica: if the log was pruned past its
/// applied position while it was offline (DESIGN.md §14 "Falling behind
/// segment GC"), rebuild the namespace from the head commit before the
/// sync task tails — the running core would find the gap on its first
/// probe (`Core::gap_check_due`), but a mount should not serve a stale
/// replica even briefly, and a rebuild before any view opens costs no
/// open handle. Returns whether a rebuild happened. The check is one LIST
/// with offset (`LogStore::first_segment_from`), the same question the
/// core asks: nothing at or after `applied + 1` is "at head", `applied +
/// 1` itself is "there is a tail to apply", anything later is a gap.
pub async fn rebuild_if_pruned(
    meta: &Meta,
    log: &LogStore,
    state_dir: &std::path::Path,
) -> Result<bool> {
    let applied = meta.applied_seq()?;
    let next = applied + 1;
    match log
        .with_partition(PARTITION)
        .first_segment_from(next)
        .await
        .context("checking the log for a retention gap")?
    {
        Some(first) if first > next => {
            tracing::warn!(
                applied,
                first_retained = first,
                "the log was pruned past this replica's position while it was \
                 offline; rebuilding the namespace from the head commit"
            );
            // No view is mounted yet: no orphan can be open.
            crate::authority_driver::rebuild_replica(meta, log, state_dir, &|| Ok(HashSet::new()))
                .await
                .context("rebuilding the replica after a log retention gap")?;
            Ok(true)
        }
        _ => Ok(false),
    }
}

/// Build a fresh local replica from S3. Used when the state dir has no
/// metadata DB: a fresh mount, or a read-only member, which bootstraps
/// from commits published by writers exactly like everyone else.
///
/// Plan 29 M0b retired the whole-DB `VACUUM INTO` checkpoint: the source
/// is the commit chain's head when one exists (restore the tree, then
/// replay the log from its `applied` position), or — a genuinely fresh
/// filesystem with no commit yet — a replay of the whole log from seq 1.
pub async fn bootstrap(db_path: &std::path::Path, log: &LogStore) -> Result<()> {
    if bootstrap_from_tree(db_path, log).await? {
        return Ok(());
    }
    let meta = Meta::open(db_path)?;
    let replayed = replay_from(&meta, log, PARTITION, 0).await?;
    for ino in meta.orphans()? {
        meta.reap_orphan(ino)?;
    }
    // Plan 25: a brand-new replica has never written local content, so any
    // `pending_upload` row would be another node's obligation — foreign
    // replay never inserts into that table, so this is normally a no-op;
    // it stays as a defensive clear after bootstrap.
    meta.clear_pending_uploads()
        .context("clearing inherited pending_upload rows after bootstrap")?;
    tracing::info!(replayed, "bootstrapped metadata replica from genesis");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::authority_driver::Standalone;
    use constellation_meta::MetaStore;
    use object_store::memory::InMemory;
    use object_store::ObjectStore;
    use replicix_objcas::LeaseMode;
    use std::sync::Arc as StdArc;

    /// A removal of the replica that was killed at any step leaves a state
    /// the next start gets past by itself. A replica that lost a file in
    /// place is refused and left.
    #[test]
    fn a_killed_removal_of_the_replica_is_finished_at_the_next_start() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.db");
        let aside = dir.path().join("meta.db.deleting");
        // Killed before the rename: unclaimed, so it goes now.
        drop(Meta::open(&db).unwrap());
        assert!(open_existing_replica(&db).unwrap().is_none());
        assert!(!db.exists() && !aside.exists());
        // Killed after the rename, and in the middle of deleting.
        for gone in [
            None,
            Some("version"),
            Some("keyspaces/1/current"),
            Some("keyspaces/0"),
        ] {
            drop(Meta::open(&db).unwrap());
            std::fs::rename(&db, &aside).unwrap();
            if let Some(gone) = gone {
                let gone = aside.join(gone);
                if gone.is_dir() {
                    std::fs::remove_dir_all(gone).unwrap();
                } else {
                    std::fs::remove_file(gone).unwrap();
                }
            }
            assert!(open_existing_replica(&db).unwrap().is_none(), "{gone:?}");
            assert!(!db.exists() && !aside.exists(), "{gone:?}");
        }
        // Lost in place: not ours to remove.
        drop(Meta::open(&db).unwrap());
        std::fs::remove_file(db.join("keyspaces/1/current")).unwrap();
        let error = open_existing_replica(&db).map(drop).expect_err("refused");
        let text = format!("{error:#}");
        assert!(text.contains("keyspaces/1/current"), "{text}");
        assert!(text.contains(&db.display().to_string()), "{text}");
        assert!(db.join("version").exists());
    }

    /// A replica a crash left half-loaded is removed, so the node
    /// bootstraps it again; a complete one that a node claimed opens, and a
    /// missing one is `None`.
    #[test]
    fn a_half_loaded_replica_is_removed_not_opened() {
        let tmp = tempfile::tempdir().unwrap();
        let db = tmp.path().join("meta.db");
        assert!(open_existing_replica(&db).unwrap().is_none());
        let meta = Meta::open(&db).unwrap();
        meta.kv_set_durable("node_id", "1").unwrap();
        drop(meta);
        assert!(open_existing_replica(&db).unwrap().is_some());
        {
            let meta = Meta::open(&db).unwrap();
            // The first page of a bootstrap, then the process dies.
            let key = constellation_mtree::keys::rdentry(7, 1, b"x");
            meta.begin_bootstrap().unwrap();
            meta.ns_ingest_page(&[(key, Vec::new())]).unwrap();
        }
        assert!(open_existing_replica(&db).unwrap().is_none());
        assert!(!db.exists());
    }

    /// (Fails before: it was removed.)
    #[test]
    fn an_unclaimed_replica_with_an_operation_set_aside_is_not_removed() {
        let tmp = tempfile::tempdir().unwrap();
        let db = tmp.path().join("meta.db");
        let meta = Meta::open(&db).unwrap();
        meta.set_an_operation_aside_for_tests().unwrap();
        drop(meta);
        let opened = open_existing_replica(&db).unwrap();
        assert!(opened.is_some() && db.exists());
    }

    /// A writing node for these tests: the real core over a real `Meta`,
    /// with IO run inline (`Standalone`), and a tree publisher.
    struct Node {
        meta: Arc<Meta>,
        driver: Standalone,
        _nodes: tempfile::TempDir,
    }

    fn node(store: &StdArc<InMemory>, id: u64) -> Node {
        node_on(store.clone(), id)
    }

    fn node_on(backend: StdArc<dyn ObjectStore>, id: u64) -> Node {
        node_with(Arc::new(Meta::open_in_memory().unwrap()), backend, id)
    }

    /// The node `id` over the replica `meta`.
    fn node_with(meta: Arc<Meta>, backend: StdArc<dyn ObjectStore>, id: u64) -> Node {
        meta.set_node_prefix(id).unwrap();
        let (publisher, dir) = publisher(&meta, &backend, id);
        let driver =
            Standalone::with_publisher(meta.clone(), backend, id, LeaseMode::Cas, Some(publisher));
        Node {
            meta,
            driver,
            _nodes: dir,
        }
    }

    fn publisher(
        meta: &Arc<Meta>,
        backend: &StdArc<dyn ObjectStore>,
        id: u64,
    ) -> (crate::mtree_publish::TreePublisher, tempfile::TempDir) {
        use constellation_fs_core::cache::DiskCache;
        use constellation_mtree::{record, Hasher};
        use constellation_store_s3::{BlobStore, CommitChain, NodeCache, PackStore};
        let dir = tempfile::TempDir::new().unwrap();
        let cache = Arc::new(NodeCache::new(
            PackStore::new(backend.clone()),
            Arc::new(DiskCache::open(dir.path(), 1 << 30).unwrap()),
            Hasher::Plain,
            tokio::runtime::Handle::current(),
        ));
        let mut publisher = crate::mtree_publish::TreePublisher::new(
            meta.clone(),
            cache,
            BlobStore::new(backend.clone(), Hasher::Plain),
            CommitChain::new(backend.clone()),
            record::config(),
            id,
        );
        publisher.restore().unwrap();
        (publisher, dir)
    }

    impl Node {
        /// Take the lease, which a write of an application does before it is journaled.
        async fn lead(&mut self) {
            assert!(self.driver.acquire().await.unwrap());
        }

        /// What the daemon's sync task does per round: take authority if
        /// it is available, then tail + ship.
        async fn sync(&mut self) {
            self.lead().await;
            self.driver.sync().await.unwrap();
        }
    }

    /// Its holder has been away for longer than the lease's TTL. A claimant
    /// watches the lease for one TTL of its holder first: make that short.
    async fn expire_lease(backend: &StdArc<dyn ObjectStore>) {
        let leases = replicix_objcas::LeaseStore::new(backend.clone(), PARTITION, LeaseMode::Cas);
        let (mut lease, tag) = leases.get().await.unwrap().unwrap();
        lease.expires_unix_ms = 1;
        lease.ttl_ms = 1;
        leases.try_swap(&lease, &tag).await.unwrap();
    }

    const REQUESTER: u64 = 7;

    fn set_attr(value: &str) -> constellation_meta::MutateOp {
        constellation_meta::MutateOp::SetXattr {
            ino: 1,
            name: "user.v".into(),
            value: value.into(),
            mode: 0,
        }
    }

    fn batch(n: u64, value: &str) -> constellation_store_s3::inbox::InboxBatch {
        use constellation_store_s3::inbox::{InboxBatch, InboxOp, InboxRid};
        InboxBatch {
            epoch: 1,
            node: REQUESTER,
            incarnation: 1,
            n,
            submitted_unix_ms: 0,
            ops: vec![InboxOp {
                rid: InboxRid {
                    node: REQUESTER,
                    incarnation: 1,
                    seq: n + 1,
                },
                op: set_attr(value).to_postcard().unwrap(),
                deps: Vec::new(),
                lock_tag: Vec::new(),
                settle: false,
                touched_gen: 0,
                from_journal: false,
            }],
            wants_lease: false,
        }
    }

    /// The holder's side of one batch: run its op under its rid, with its
    /// position.
    fn run_batch(meta: &Meta, batch: &constellation_store_s3::inbox::InboxBatch) {
        use constellation_authority::Replica;
        let op = &batch.ops[0];
        let rid = constellation_meta::Rid {
            node: op.rid.node,
            incarnation: op.rid.incarnation,
            seq: op.rid.seq,
        };
        let ack = constellation_meta::InboxAck {
            epoch: batch.epoch,
            node: batch.node,
            n: batch.n,
            i: 0,
        };
        let decoded = constellation_meta::MutateOp::from_postcard(&op.op).unwrap();
        meta.execute_inbox(
            ack,
            &decoded,
            rid,
            &constellation_meta::locks::LockTag::NONE,
            crate::locks::now(),
        )
        .unwrap();
    }

    /// Take the lease, all S3 requests served by `backend` (`Standalone`
    /// answers every inbox request with "nothing"): with `inbox`, until the
    /// takeover's drain has run, else until the takeover is done.
    async fn take_over(
        meta: &Arc<Meta>,
        backend: &StdArc<dyn ObjectStore>,
        id: u64,
        inbox_on: bool,
    ) -> constellation_authority::core::Core {
        use constellation_authority::action::{Action, ControlOk, S3Op};
        use constellation_authority::event::{
            CasFailure, Control, Event, S3Failure, S3Result, SegmentRunFailure, UploadResult,
        };
        let log = LogStore::new(backend.clone()).with_partition(PARTITION);
        let leases = replicix_objcas::LeaseStore::new(backend.clone(), PARTITION, LeaseMode::Cas);
        let inbox = constellation_store_s3::inbox::InboxStore::new(backend.clone());
        let mut cfg = constellation_authority::core::Config::defaults(id, 0);
        cfg.clock_id = constellation_platform::clock::protocol().id();
        cfg.clock_rate_budget_ppm = constellation_platform::clock::protocol().rate_budget_ppm();
        cfg.p2p = false;
        cfg.inbox = inbox_on;
        cfg.publisher = false;
        cfg.forwarding = false;
        cfg.locks = false;
        cfg.ttl_ms = crate::lease::lease_ttl_ms();
        let mut core = constellation_authority::core::Core::new(cfg);
        core.set_clock(Arc::new(crate::locks::now));
        let mut out = Vec::new();
        core.start(crate::locks::now(), &**meta, &mut out);
        let mut events = std::collections::VecDeque::from([
            Event::Roster {
                seq: 0,
                write_eligible: vec![id],
                read_only: Vec::new(),
                replaced: Vec::new(),
                complete: true,
                lapses: 0,
                issued: crate::locks::now().wait,
            },
            Event::Control {
                op: constellation_authority::OpId(1 << 48),
                req: Control::Acquire,
            },
        ]);
        for _ in 0..1_000 {
            for action in std::mem::take(&mut out) {
                match action {
                    Action::S3 { op, req } => {
                        let failed = |e: String| CasFailure::Failed(e);
                        let result = match req {
                            S3Op::LeaseGet => S3Result::LeaseGet(
                                leases.get().await.map_err(|e| S3Failure(e.to_string())),
                            ),
                            S3Op::LeaseSwap { lease, tag } => S3Result::LeasePut(
                                leases
                                    .try_swap(&lease, &tag)
                                    .await
                                    .map_err(|e| failed(e.to_string())),
                            ),
                            S3Op::SegmentPut { seq, payload } => S3Result::SegmentPut(
                                log.put_segment(seq, &payload)
                                    .await
                                    .map_err(|e| failed(e.to_string())),
                            ),
                            S3Op::SegmentRun { from, width } => {
                                S3Result::SegmentRun(log.get_run_prefix(from, width).await.map_err(
                                    |partial| SegmentRunFailure {
                                        prefix: partial.prefix,
                                        error: S3Failure(partial.error.to_string()),
                                    },
                                ))
                            }
                            S3Op::SegmentGap { from } => S3Result::SegmentGap(
                                log.first_segment_from(from)
                                    .await
                                    .map_err(|e| S3Failure(e.to_string())),
                            ),
                            S3Op::InboxDrain { below_epoch } => S3Result::InboxDrain(
                                inbox
                                    .drain_below(below_epoch)
                                    .await
                                    .map_err(|e| S3Failure(e.to_string())),
                            ),
                            S3Op::InboxDelete { .. } => {
                                // After the drain.
                                return core;
                            }
                            S3Op::HeartbeatRead => S3Result::Heartbeats(Ok(Vec::new())),
                            S3Op::HeartbeatPut { .. } => S3Result::HeartbeatPut(Ok(())),
                            other => panic!("not served here: {other:?}"),
                        };
                        events.push_back(Event::S3 { op, result });
                    }
                    Action::UploadDirtyChunks { op, .. } => events.push_back(Event::UploadsDone {
                        op,
                        result: UploadResult::Done { held: 0 },
                    }),
                    Action::ControlDone { op, result } => match result {
                        // (What it drained is deleted later, once it shipped.)
                        Ok(ControlOk::Lease { acquired: true, .. })
                            if !inbox_on
                                || core.stats.inbox_executed_ops + core.stats.inbox_deduped_ops
                                    > 0 =>
                        {
                            return core
                        }
                        Ok(ControlOk::Lease {
                            acquired: false, ..
                        }) => {
                            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                            events.push_back(Event::Control {
                                op,
                                req: Control::Acquire,
                            });
                        }
                        other => panic!("no batch was drained: {other:?}"),
                    },
                    _ => {}
                }
            }
            let event = events.pop_front().expect("the takeover waits for nothing");
            out = core.handle(crate::locks::now(), event, &**meta);
        }
        panic!("the takeover did not end");
    }

    /// The node that takes over from node 1.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Taker {
        /// Applied every segment.
        Tailed,
        /// Starts from the head commit.
        Fresh,
        /// Applied the first segment, was away while the log was pruned past
        /// it, and rebuilt itself from the head commit.
        Rebuilt,
    }

    impl Taker {
        /// The replica of the taker, `b` (node 2, which applied the first
        /// segment) or a new one (node 3) in `dir`, and its node id. `a`
        /// published before.
        async fn ready(
            self,
            backend: &StdArc<dyn ObjectStore>,
            a: &mut Node,
            b: &mut Node,
            dir: &std::path::Path,
        ) -> (Arc<Meta>, u64) {
            use object_store::ObjectStoreExt;
            let log = LogStore::new(backend.clone());
            if self == Taker::Rebuilt {
                a.meta.mkdir(1, "later", 0o755, 0, 0).unwrap();
                a.sync().await;
                let segments = log.list_segments().await.unwrap();
                for seq in &segments[..segments.len() - 1] {
                    let key = constellation_store_s3::layout::log_segment(PARTITION, *seq);
                    backend.delete(&key).await.unwrap();
                }
            }
            if self == Taker::Fresh {
                let db = dir.join("fresh.db");
                bootstrap(&db, &log).await.unwrap();
                let meta = Meta::open(&db).unwrap();
                meta.set_node_prefix(3).unwrap();
                return (Arc::new(meta), 3);
            }
            b.driver.tail_to_head().await.unwrap();
            let at = a.meta.applied_seq().unwrap();
            assert_eq!(b.meta.applied_seq().unwrap(), at, "setup");
            (b.meta.clone(), 2)
        }
    }

    /// Node 7's batches 0 ("one") and 1 ("two") were run and shipped by the
    /// holder, then the holder set "three" itself and published. What GC
    /// leaves in the inbox is batch 1, the requester's newest. The holder
    /// is gone and `taker` takes over. `late`: a duplicate of batch 0's
    /// `PUT` lands first, and batch 1 is gone.
    async fn a_takeover_after_the_inbox_was_used(taker: Taker, late: bool) {
        use object_store::ObjectStoreExt;
        let backend: StdArc<dyn ObjectStore> = StdArc::new(InMemory::new());
        let inbox = constellation_store_s3::inbox::InboxStore::new(backend.clone());
        let mut a = node_on(backend.clone(), 1);
        let mut b = node_on(backend.clone(), 2);
        a.lead().await;
        a.meta.mkdir(1, "first", 0o755, 0, 0).unwrap();
        a.sync().await;
        b.driver.tail_to_head().await.unwrap();
        let (one, two) = (batch(0, "one"), batch(1, "two"));
        for batch in [&one, &two] {
            inbox.put_batch(batch).await.unwrap();
            run_batch(&a.meta, batch);
        }
        a.sync().await;
        let kept = if late { &one } else { &two };
        for batch in [&one, &two] {
            backend.delete(&batch.key().path()).await.unwrap();
        }
        a.meta
            .set_xattr(1, "user.v", b"three", constellation_meta::SetXattrMode::Set)
            .unwrap();
        a.sync().await;
        a.driver.publish().await.unwrap();
        inbox.put_batch(kept).await.unwrap();

        let dir = tempfile::TempDir::new().unwrap();
        let (meta, id) = taker.ready(&backend, &mut a, &mut b, dir.path()).await;
        let value = || meta.get_xattr(1, "user.v").unwrap().unwrap();
        assert_eq!(value(), b"three", "setup");
        expire_lease(&backend).await;
        let core = take_over(&meta, &backend, id, true).await;
        let executed = core.stats.inbox_executed_ops;
        assert_eq!(
            String::from_utf8(value()).unwrap(),
            "three",
            "{taker:?}: the drain ran {executed} op(s) that had run before"
        );
    }

    #[tokio::test]
    async fn a_node_that_tailed_runs_no_inbox_batch_twice() {
        a_takeover_after_the_inbox_was_used(Taker::Tailed, false).await;
        a_takeover_after_the_inbox_was_used(Taker::Tailed, true).await;
    }

    #[tokio::test]
    async fn a_fresh_node_runs_no_inbox_batch_twice() {
        a_takeover_after_the_inbox_was_used(Taker::Fresh, false).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_rebuilt_node_runs_no_inbox_batch_twice() {
        a_takeover_after_the_inbox_was_used(Taker::Rebuilt, false).await;
        a_takeover_after_the_inbox_was_used(Taker::Rebuilt, true).await;
    }

    #[tokio::test]
    async fn a_fresh_node_runs_no_late_duplicate_of_an_inbox_batch() {
        a_takeover_after_the_inbox_was_used(Taker::Fresh, true).await;
    }

    /// Requester 7 asks `core` over P2P to run `op` under `rid`, as a client's
    /// forward (`from_journal`: as a replay of its own journal row): once
    /// without a stamp of this holder, then again with the one it is given.
    fn forward(
        core: &mut constellation_authority::core::Core,
        meta: &Meta,
        rid: constellation_meta::Rid,
        op: constellation_meta::MutateOp,
        from_journal: bool,
    ) -> constellation_meta::MutateOutcome {
        use constellation_authority::action::Action;
        use constellation_authority::event::{DoubtFence, Echo, Event, PeerMsg};
        use constellation_authority::OpId;
        let mut echo = None;
        for req in 1..=3 {
            let msg = PeerMsg::MutateRequest {
                req: OpId(req),
                rid,
                op: op.clone(),
                acked_through: 0,
                deps: constellation_meta::Position::ZERO,
                applied: 0,
                tag: Default::default(),
                settle: false,
                routed_gen: 0,
                touched_gen: 0,
                inbox_ever: false,
                echo: echo.take(),
                df: DoubtFence {
                    from_journal,
                    ..Default::default()
                },
            };
            let from = REQUESTER;
            let out = core.handle(crate::locks::now(), Event::Peer { from, msg }, meta);
            let reply = out.into_iter().find_map(|action| match action {
                Action::Send {
                    to: REQUESTER,
                    msg:
                        PeerMsg::MutateReply {
                            req: r,
                            outcome,
                            stamp,
                            ..
                        },
                } if r == OpId(req) => Some((outcome, stamp)),
                _ => None,
            });
            match reply {
                Some((constellation_meta::MutateOutcome::Stale { .. }, Some(stamp))) => {
                    echo = Some(Echo {
                        stamp,
                        elapsed_ms: 0,
                        // The settle window, the most a requester promises.
                        budget_ms: crate::lease::lease_ttl_ms() / 2,
                    });
                }
                Some((outcome, _)) => return outcome,
                // Its answer waits for the log: it ran.
                None => {
                    return constellation_meta::MutateOutcome::Accepted {
                        epoch: 0,
                        records: Vec::new(),
                    }
                }
            }
        }
        panic!("no answer to a forward with a fresh echo");
    }

    /// Requester 7's op ("one") ran at the holder over P2P and was shipped;
    /// the answer was lost. The holder then set "two" itself, published, and
    /// died. `taker` takes over, and the requester asks again. No inbox is
    /// involved.
    async fn a_forward_is_retried_after_a_takeover(taker: Taker, from_journal: bool) {
        use constellation_authority::Replica;
        let backend: StdArc<dyn ObjectStore> = StdArc::new(InMemory::new());
        let mut a = node_on(backend.clone(), 1);
        let mut b = node_on(backend.clone(), 2);
        a.lead().await;
        a.meta.mkdir(1, "first", 0o755, 0, 0).unwrap();
        a.sync().await;
        b.driver.tail_to_head().await.unwrap();
        let rid = constellation_meta::Rid {
            node: REQUESTER,
            incarnation: 1,
            seq: 1,
        };
        let none = constellation_meta::locks::LockTag::NONE;
        a.meta
            .execute(&set_attr("one"), Some(rid), &none, crate::locks::now())
            .unwrap();
        a.sync().await;
        a.meta
            .set_xattr(1, "user.v", b"two", constellation_meta::SetXattrMode::Set)
            .unwrap();
        a.sync().await;
        a.driver.publish().await.unwrap();

        let dir = tempfile::TempDir::new().unwrap();
        let (meta, id) = taker.ready(&backend, &mut a, &mut b, dir.path()).await;
        let value = || {
            let value = meta.get_xattr(1, "user.v").unwrap().unwrap();
            String::from_utf8(value).unwrap()
        };
        assert_eq!(value(), "two", "setup");
        expire_lease(&backend).await;
        let mut core = take_over(&meta, &backend, id, false).await;
        let outcome = forward(&mut core, &meta, rid, set_attr("one"), from_journal);
        assert_eq!(
            value(),
            "two",
            "{taker:?}: an answered op ran again: {outcome:?}"
        );
        assert!(
            matches!(outcome, constellation_meta::MutateOutcome::Accepted { .. }),
            "{outcome:?}"
        );
    }

    #[tokio::test]
    async fn a_node_that_tailed_runs_no_retried_forward_twice() {
        a_forward_is_retried_after_a_takeover(Taker::Tailed, false).await;
        a_forward_is_retried_after_a_takeover(Taker::Tailed, true).await;
    }

    #[tokio::test]
    async fn a_fresh_node_runs_no_retried_forward_twice() {
        a_forward_is_retried_after_a_takeover(Taker::Fresh, false).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_rebuilt_node_runs_no_retried_forward_twice() {
        a_forward_is_retried_after_a_takeover(Taker::Rebuilt, false).await;
        a_forward_is_retried_after_a_takeover(Taker::Rebuilt, true).await;
    }

    #[tokio::test]
    async fn a_fresh_node_runs_no_replayed_journal_row_twice() {
        a_forward_is_retried_after_a_takeover(Taker::Fresh, true).await;
    }

    /// Requester 7 is away while the outcome of its accepted op is trimmed
    /// (its floor is past the op, the retention has passed) and the log is
    /// pruned to the commit. `shadow`: the op ran at the holder and is a
    /// shadow at the requester; else it is a row of the requester's own
    /// tenure, whose segment landed without the requester hearing of it.
    async fn an_op_is_trimmed_while_its_requester_is_away(shadow: bool, trim: bool) {
        use constellation_authority::Replica;
        let backend: StdArc<dyn ObjectStore> = StdArc::new(InMemory::new());
        let rid = constellation_meta::Rid {
            node: REQUESTER,
            incarnation: 1,
            seq: 1,
        };
        let floor = constellation_meta::FloorPins {
            floor: 1,
            pins: Vec::new(),
        };
        let none = constellation_meta::locks::LockTag::NONE;
        let dirs = tempfile::TempDir::new().unwrap();
        let mut a = node_on(backend.clone(), 1);
        let mut r;
        if shadow {
            r = node_on(backend.clone(), REQUESTER);
            a.lead().await;
            a.meta.mkdir(1, "first", 0o755, 0, 0).unwrap();
            a.sync().await;
            r.driver.tail_to_head().await.unwrap();
            a.meta
                .execute(&set_attr("one"), Some(rid), &none, crate::locks::now())
                .unwrap();
            let records = [constellation_meta::LogRecord::SetXattr {
                ino: 1,
                name: "user.v".into(),
                value: b"one".to_vec(),
                time_ns: 1,
            }];
            let _ = r
                .meta
                .install_shadow(rid, 1, &set_attr("one"), &records)
                .unwrap();
        } else {
            let db = dirs.path().join("r");
            let meta = Arc::new(Meta::open(&db).unwrap());
            let mut first = node_with(meta, backend.clone(), REQUESTER);
            first.lead().await;
            first.meta.mkdir(1, "first", 0o755, 0, 0).unwrap();
            first.sync().await;
            first
                .meta
                .execute(&set_attr("one"), Some(rid), &none, crate::locks::now())
                .unwrap();
            first.meta.sync().unwrap();
            // The crash: the state before the ack of the segment below.
            let copy = dirs.path().join("copy");
            copy_dir(&db, &copy);
            first.sync().await;
            expire_lease(&backend).await;
            drop(first);
            let meta = Arc::new(Meta::open(&copy).unwrap());
            r = node_with(meta, backend.clone(), REQUESTER);
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            while !a.driver.acquire().await.unwrap() {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        }
        a.meta.journal_requester_floor(7, 1, &floor).unwrap();
        a.meta
            .set_xattr(1, "user.v", b"two", constellation_meta::SetXattrMode::Set)
            .unwrap();
        a.sync().await;
        if trim {
            let now = constellation_fs_core::types::now_ns() / 1_000_000 + 10_000_000;
            assert!(a.meta.prune_completed(now, 1).unwrap() > 0, "setup");
        }
        a.driver.publish().await.unwrap();
        Taker::Rebuilt
            .ready(&backend, &mut a, &mut r, dirs.path())
            .await;

        let known = r.meta.completed_outcome(rid).unwrap().is_some();
        assert_eq!(known, !trim, "the commit has the outcomes the holder keeps");
        if known {
            return;
        }
        let queued = r.meta.pending_replays().unwrap();
        let again = queued.iter().find(|q| q.rid == rid).expect("it asks again");
        expire_lease(&backend).await;
        let mut core = take_over(&a.meta, &backend, 1, false).await;
        let outcome = forward(&mut core, &a.meta, rid, again.op.clone(), true);
        let value = a.meta.get_xattr(1, "user.v").unwrap().unwrap();
        assert_eq!(
            String::from_utf8(value).unwrap(),
            "two",
            "an answered op ran again: {outcome:?}"
        );
        // A holder that starts from the commit after the trim knows as much.
        let db = dirs.path().join("fresh");
        bootstrap(&db, &LogStore::new(backend.clone()))
            .await
            .unwrap();
        let fresh = Meta::open(&db).unwrap();
        assert!(fresh.outcome_trimmed(rid).unwrap() && !fresh.trims_unscoped());
        let later = constellation_meta::Rid { seq: 2, ..rid };
        assert!(!fresh.outcome_trimmed(later).unwrap());
    }

    fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
        if from.is_dir() {
            std::fs::create_dir_all(to).unwrap();
            for entry in std::fs::read_dir(from).unwrap() {
                let entry = entry.unwrap();
                copy_dir(&entry.path(), &to.join(entry.file_name()));
            }
        } else {
            std::fs::copy(from, to).unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_requester_that_was_away_learns_an_outcome_from_the_commit() {
        an_op_is_trimmed_while_its_requester_is_away(true, false).await;
        an_op_is_trimmed_while_its_requester_is_away(false, false).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_shadow_whose_outcome_was_trimmed_does_not_run_again() {
        an_op_is_trimmed_while_its_requester_is_away(true, true).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_own_row_whose_outcome_was_trimmed_does_not_run_again() {
        an_op_is_trimmed_while_its_requester_is_away(false, true).await;
    }

    #[tokio::test]
    async fn bootstrap_from_genesis_has_no_pending_upload() {
        let dir = tempfile::tempdir().unwrap();
        let store: StdArc<dyn ObjectStore> = StdArc::new(InMemory::new());
        let log = LogStore::new(store);

        let boot = dir.path().join("boot.db");
        bootstrap(&boot, &log).await.unwrap();
        let restored = Meta::open(&boot).unwrap();
        assert_eq!(restored.pending_upload_count().unwrap(), 0);
        assert!(restored.log_facts_whole().unwrap(), "it read the whole log");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_publish_commits_the_metadata_tree() {
        use constellation_store_s3::{CommitChain, SHARD0};

        let store = StdArc::new(InMemory::new());
        let mut a = node(&store, 1);
        let backend = store.clone() as StdArc<dyn ObjectStore>;

        a.lead().await;
        let d = a.meta.mkdir(1, "d", 0o755, 0, 0).unwrap();
        a.meta.create(d.ino, "f", 0o644, 0, 0).unwrap();
        a.sync().await;
        a.driver.publish().await.unwrap();

        let chain = CommitChain::new(backend);
        let head = chain.discover_head(0).await.unwrap().expect("a commit");
        let commit = chain.get(head).await.unwrap().unwrap();
        assert_eq!((commit.seq, commit.author), (1, 1));
        assert!(commit.root(SHARD0).is_some());
        assert!(commit.agg.keys >= 6, "{:?}", commit.agg);
        assert_eq!(commit.agg.files, 1, "only regular files count (§P7)");

        // A second publish with nothing new publishes nothing: an empty
        // changed set is not a commit.
        a.driver.publish().await.unwrap();
        assert_eq!(chain.discover_head(0).await.unwrap(), Some(1));
    }

    /// Plan 28 S6: a fresh replica restores the chain head and tails the
    /// log from the commit's vector, and ends up equal — table by table
    /// — to the replica that published it. Every segment the commit
    /// covers is deleted first, so nothing but the commit chain can have
    /// produced the result.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_fresh_replica_bootstraps_from_the_commit_chain() {
        use constellation_meta::{SetXattrMode, SnapshotRow};
        use object_store::ObjectStoreExt;

        let store = StdArc::new(InMemory::new());
        let mut a = node(&store, 1);

        a.lead().await;
        let d = a.meta.mkdir(1, "d", 0o755, 0, 0).unwrap();
        let f = a.meta.create(d.ino, "f", 0o644, 7, 8).unwrap();
        a.meta
            .set_manifest(f.ino, &vec![0xab; 4096], 1 << 20)
            .unwrap();
        a.meta
            .set_xattr(f.ino, "user.small", b"v", SetXattrMode::Set)
            .unwrap();
        let big = a.meta.create(d.ino, "big", 0o600, 0, 0).unwrap();
        for i in 0..40 {
            a.meta
                .set_xattr(big.ino, &format!("user.k{i}"), b"vvvv", SetXattrMode::Set)
                .unwrap();
        }
        a.meta
            .set_xattr(big.ino, "user.huge", &vec![7u8; 40_000], SetXattrMode::Set)
            .unwrap();
        a.meta.symlink(d.ino, "s", &"t".repeat(3000), 0, 0).unwrap();
        a.meta.link(f.ino, 1, "hard").unwrap();
        a.meta.write_quota(Some(1 << 40)).unwrap();
        a.meta
            .record_snapshot(&SnapshotRow::new(
                "snap-1",
                "/d",
                "one",
                "ab".repeat(32),
                42,
            ))
            .unwrap();
        a.sync().await;
        a.driver.publish().await.unwrap();

        // Shipped after the commit: only the log tail carries these.
        a.meta.create(d.ino, "late", 0o644, 0, 0).unwrap();
        a.meta.unlink(d.ino, "s").unwrap();
        a.sync().await;

        let chain = constellation_store_s3::CommitChain::new(store.clone());
        let head = chain
            .get(chain.discover_head(0).await.unwrap().unwrap())
            .await
            .unwrap()
            .unwrap();
        let covered = head.applied;
        assert!(covered >= 1);
        for seq in 1..=covered {
            store
                .delete(&constellation_store_s3::layout::log_segment(PARTITION, seq))
                .await
                .unwrap();
        }

        let dir = tempfile::TempDir::new().unwrap();
        let db = dir.path().join("fresh.db");
        bootstrap(&db, &LogStore::new(store.clone())).await.unwrap();
        let fresh = Meta::open(&db).unwrap();
        assert_replicas_equal(&fresh, &a.meta);
        assert_eq!(fresh.applied_seq().unwrap(), a.meta.applied_seq().unwrap());
        assert!(fresh.child_ino(d.ino, "late").unwrap().is_some());
        assert!(fresh
            .chunk_ref_exists(&replicix_chunkfmt::ChunkHash([0; 32]))
            .is_ok());
    }

    /// DESIGN.md §14 "Falling behind segment GC": a replica the log was
    /// pruned past (offline longer than retention; here `retention_
    /// segments = 2`) rebuilds itself from the head commit instead of
    /// stalling on a deleted slot — at mount (`rebuild_if_pruned`), on a
    /// running tail (the core's gap check), and, the safety half, when it
    /// tries to take the lease: the takeover never CASes across the gap,
    /// so no epoch marker is ever created in a pruned slot (before: the
    /// GET-next `404` read as "at head", the CAS won, and the marker
    /// forked the log at the old position).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_replica_the_log_was_pruned_past_rebuilds_and_never_appends_below_the_head() {
        use object_store::ObjectStoreExt;
        let store = StdArc::new(InMemory::new());
        let backend = store.clone() as StdArc<dyn ObjectStore>;
        let log = LogStore::new(backend.clone());
        let mut a = node(&store, 1);
        // Two followers stop tailing after segment 1: one will tail again
        // (the follower path), one will try to take the lease (the taker
        // path). A third never tails before its mount-time check.
        let mut b = node(&store, 2);
        let mut c = node(&store, 3);
        let dir_d = tempfile::TempDir::new().unwrap();
        let db_d = dir_d.path().join("d.db");
        a.lead().await;
        a.meta.mkdir(1, "d0", 0o755, 0, 0).unwrap();
        a.sync().await;
        b.driver.tail_to_head().await.unwrap();
        c.driver.tail_to_head().await.unwrap();
        bootstrap(&db_d, &log).await.unwrap();
        assert_eq!(b.meta.applied_seq().unwrap(), 1);
        assert_eq!(Meta::open(&db_d).unwrap().applied_seq().unwrap(), 1);

        // A ships a segment per directory and publishes as it goes; the
        // head commit's applied position ends far past 1.
        for i in 1..8 {
            a.meta.mkdir(1, &format!("d{i}"), 0o755, 0, 0).unwrap();
            a.sync().await;
            a.driver.publish().await.unwrap();
        }
        let head = a.meta.applied_seq().unwrap();
        assert!(head >= 8, "{head}");
        // Retention (the real rule, with a two-segment window and no
        // completion floor) prunes everything below `applied - 2`.
        let config = crate::gc::GcConfig {
            horizon_ms: 0,
            retention_segments: 2,
            lease_ttl_ms: 1,
            completion_retention_ms: 0,
            snap_walk: crate::gc::SnapWalkMode::Diff,
            deletes: crate::gc::Deletes::all_for_tests(),
        };
        let marks = crate::gc::metadata_candidates(
            &backend,
            None,
            &config,
            replicix_objcas::lease::now_unix_ms(),
        )
        .await
        .unwrap();
        assert!(!marks.is_empty());
        for mark in &marks {
            store
                .delete(&object_store::path::Path::from(mark.key.as_str()))
                .await
                .unwrap();
        }
        let retained = log.list_segments().await.unwrap();
        let floor = *retained.first().unwrap();
        assert!(
            floor > 2,
            "segment 2 (B's next slot) was pruned: {retained:?}"
        );
        a.driver.shutdown().await.unwrap();

        // The follower path: B's tail-to-head finds the gap and rebuilds.
        b.driver.tail_to_head().await.unwrap();
        assert_replicas_equal(&b.meta, &a.meta);
        assert_eq!(b.meta.applied_seq().unwrap(), a.meta.applied_seq().unwrap());
        assert_eq!(
            log.list_segments().await.unwrap(),
            retained,
            "a follower's rebuild writes nothing to the log"
        );

        // The taker path: C tries to take the released lease from its
        // stale position. The acquisition ends unacquired, the replica is
        // rebuilt, and the log is untouched — no marker in the pruned
        // slot 2.
        assert!(
            !c.driver.acquire().await.unwrap(),
            "an acquisition across a pruned gap must not succeed"
        );
        assert_eq!(
            log.list_segments().await.unwrap(),
            retained,
            "no segment was created below the head"
        );
        assert_replicas_equal(&c.meta, &a.meta);
        // From the rebuilt position the next acquisition succeeds (A
        // released cleanly: no epoch marker is needed) and C's first ship
        // lands at head + 1.
        assert!(c.driver.acquire().await.unwrap());
        assert_eq!(log.list_segments().await.unwrap(), retained);
        c.meta.mkdir(1, "from-c", 0o755, 0, 0).unwrap();
        c.driver.sync().await.unwrap();
        let after = log.list_segments().await.unwrap();
        assert_eq!(after.first(), Some(&floor));
        assert_eq!(*after.last().unwrap(), head + 1, "{after:?}");

        // The mount path: a replica opened at its old position is
        // rebuilt before anything tails.
        let meta_d = Meta::open(&db_d).unwrap();
        assert!(rebuild_if_pruned(&meta_d, &log, dir_d.path())
            .await
            .unwrap());
        assert!(meta_d.applied_seq().unwrap() >= head);
        assert!(meta_d.child_ino(1, "d7").unwrap().is_some());
        assert!(
            !rebuild_if_pruned(&meta_d, &log, dir_d.path())
                .await
                .unwrap(),
            "a replica inside the retained log is left alone"
        );
    }

    /// A retention-gap rebuild on a node with an unlinked file open: the
    /// orphan record (and its manifest) survive the namespace swap, so
    /// the handle keeps reading, and the node's hold still claims the
    /// chunk afterwards; an orphan nobody has open is dropped by the
    /// rebuild like any other.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_rebuild_keeps_the_orphans_a_view_has_open() {
        rebuild_with_an_open_file(true, None).await;
    }

    /// The same with the unlink in the part of the log B misses: the open
    /// file still has its name here when the rebuild starts. So does a
    /// directory removed there.
    /// Fails before: the rebuild asked for open orphans only, and the file
    /// was lost to its handle (`ESTALE`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_rebuild_keeps_an_open_file_unlinked_in_the_gap() {
        rebuild_with_an_open_file(false, None).await;
    }

    /// Both with each read of what the rebuild keeps for the open files
    /// failing in turn (an orphan's record, the outstanding creates, a named
    /// file's record): the rebuild fails, the replica is not swapped without
    /// them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_rebuild_that_cannot_list_the_open_orphans_keeps_them() {
        // Two open inodes: a read each for the orphan's record, and in the
        // gap one more each for the named record and one of the creates.
        for (applied, reads) in [(true, 2), (false, 5)] {
            let mut met = 0;
            while rebuild_with_an_open_file(applied, Some(met)).await {
                met += 1;
            }
            assert_eq!(met, reads, "reads met, unlink applied: {applied}");
        }
    }

    #[tokio::test]
    async fn a_failed_rebuild_deletes_its_side_store() {
        let store = StdArc::new(InMemory::new());
        let b = node(&store, 2);
        let state = tempfile::tempdir().unwrap();
        let failed = crate::authority_driver::rebuild_replica(
            &b.meta,
            &LogStore::new(store.clone()),
            state.path(),
            &|| anyhow::bail!("the disk is full"),
        )
        .await;
        assert!(failed.is_err());
        assert_eq!(std::fs::read_dir(state.path()).unwrap().count(), 0);
    }

    /// `applied`: B applies A's unlink before it falls behind. Returns
    /// whether the fault armed after `skip` reads was met.
    async fn rebuild_with_an_open_file(applied: bool, skip: Option<u32>) -> bool {
        use constellation_fs_core::manifest::{ChunkInfo, Manifest};
        use constellation_store_s3::ChunkStore;
        use object_store::ObjectStoreExt;
        use replicix_chunkfmt::CompressionSetting;
        use replicix_chunkfmt::{ChunkHash, ChunkLayout};
        use std::sync::Mutex;

        struct Opens(Mutex<Vec<constellation_fs_core::Ino>>);
        impl crate::holds::OpenHandles for Opens {
            fn open_inos(&self) -> Vec<constellation_fs_core::Ino> {
                self.0.lock().unwrap().clone()
            }
        }

        let store = StdArc::new(InMemory::new());
        let backend = store.clone() as StdArc<dyn ObjectStore>;
        let chunks = Arc::new(ChunkStore::new(backend.clone()));
        let mut a = node(&store, 1);
        let mut b = node(&store, 2);
        let content = b"open on b across a rebuild";
        let hash = ChunkHash::of(content);
        chunks
            .put_chunk(&hash, content, CompressionSetting::RAW)
            .await
            .unwrap();
        let manifest = Manifest {
            layout: ChunkLayout::new(4096),
            file_len: content.len() as u64,
            chunks: ChunkInfo::Inline([(0u64, hash)].into_iter().collect()),
        }
        .encode();
        a.lead().await;
        let open = a.meta.create(1, "open", 0o644, 0, 0).unwrap();
        a.meta
            .set_manifest(open.ino, &manifest, content.len() as u64)
            .unwrap();
        let closed = a.meta.create(1, "closed", 0o644, 0, 0).unwrap();
        let dir = a.meta.mkdir(1, "dir", 0o755, 0, 0).unwrap();
        let kept = vec![open.ino, dir.ino];
        a.sync().await;
        b.driver.tail_to_head().await.unwrap();
        // A unlinks both (nothing open on A) and ships; B applies with
        // `open` held open by a view.
        a.meta.unlink(1, "open").unwrap();
        a.meta.unlink(1, "closed").unwrap();
        a.meta.rmdir(1, "dir").unwrap();
        a.meta.reap_orphan(dir.ino).unwrap();
        a.meta.reap_orphan(open.ino).unwrap();
        a.meta.reap_orphan(closed.ino).unwrap();
        a.sync().await;
        if applied {
            b.driver.tail_to_head().await.unwrap();
        }
        assert_eq!(b.meta.orphans().unwrap().len(), if applied { 3 } else { 0 });
        let view = StdArc::new(Opens(Mutex::new(kept.clone())));
        let sources = Arc::new(crate::holds::HoldSources::default());
        sources.register(
            1,
            StdArc::downgrade(&view) as std::sync::Weak<dyn crate::holds::OpenHandles>,
        );
        let holds = crate::holds::Holds::new(
            backend.clone(),
            chunks.clone(),
            b.meta.clone(),
            2,
            sources,
            crate::holds::HoldConfig {
                refresh: std::time::Duration::from_millis(10),
                ttl: std::time::Duration::from_secs(60),
            },
        );
        holds.refresh_once().await.unwrap();
        b.driver.set_holds(holds.clone());
        let orphans = b.meta.orphans().unwrap();
        if applied {
            assert_eq!(orphans, kept, "the closed one reaped");
        } else {
            assert!(orphans.is_empty(), "the unlink was applied: {orphans:?}");
        }

        // The log moves on and is pruned past B.
        for i in 0..8 {
            a.meta.mkdir(1, &format!("d{i}"), 0o755, 0, 0).unwrap();
            a.sync().await;
            a.driver.publish().await.unwrap();
        }
        let config = crate::gc::GcConfig {
            horizon_ms: 0,
            retention_segments: 2,
            lease_ttl_ms: 1,
            completion_retention_ms: 0,
            snap_walk: crate::gc::SnapWalkMode::Diff,
            deletes: crate::gc::Deletes::all_for_tests(),
        };
        for mark in crate::gc::metadata_candidates(
            &backend,
            None,
            &config,
            replicix_objcas::lease::now_unix_ms(),
        )
        .await
        .unwrap()
        {
            store
                .delete(&object_store::path::Path::from(mark.key.as_str()))
                .await
                .unwrap();
        }
        if let Some(skip) = skip {
            const READ: &str = "open inode to keep";
            constellation_meta::fail_reads_on_this_thread_for_tests(READ, skip, 1);
            let result = b.driver.tail_to_head().await;
            let met = constellation_meta::armed_read_faults_for_tests(READ) == 0;
            constellation_meta::fail_reads_on_this_thread_for_tests(READ, 0, 0);
            for ino in kept {
                assert!(
                    b.meta.getattr(ino).unwrap().is_some(),
                    "open inode {ino} was dropped at read {skip} ({result:?})"
                );
            }
            return met;
        }
        b.driver.tail_to_head().await.unwrap();
        assert_replicas_equal(&b.meta, &a.meta);

        // The open orphan came through the rebuild; the hold still names
        // its chunk; the last close reaps it and withdraws the hold.
        assert_eq!(b.meta.orphans().unwrap(), kept);
        assert_eq!(b.meta.getattr(dir.ino).unwrap().unwrap().nlink, 0);
        assert_eq!(b.meta.manifest(open.ino).unwrap(), Some(manifest));
        assert_eq!(b.meta.getattr(open.ino).unwrap().unwrap().nlink, 0);
        holds.refresh_once().await.unwrap();
        let roots = crate::gc::hold_roots(backend.clone(), replicix_objcas::lease::now_unix_ms())
            .await
            .unwrap();
        assert!(roots.contains(&hash));
        view.0.lock().unwrap().clear();
        holds.refresh_once().await.unwrap();
        assert!(b.meta.orphans().unwrap().is_empty());
        assert!(backend
            .head(&constellation_store_s3::layout::hold(2))
            .await
            .is_err());
        false
    }

    /// A bootstrap base older than the log's retention floor must fail
    /// loudly: replaying from the first segment present would hand back
    /// a replica silently missing everything that was pruned.
    #[tokio::test]
    async fn replay_refuses_a_base_the_log_was_pruned_past() {
        let store = StdArc::new(InMemory::new());
        let mut a = node(&store, 1);
        a.lead().await;
        for i in 0..4 {
            a.meta.mkdir(1, &format!("d{i}"), 0o755, 0, 0).unwrap();
            a.sync().await;
        }
        let log = LogStore::new(store.clone());
        use object_store::ObjectStoreExt;
        store
            .delete(&constellation_store_s3::layout::log_segment(PARTITION, 1))
            .await
            .unwrap();
        let fresh = Meta::open_in_memory().unwrap();
        let err = replay_from(&fresh, &log, PARTITION, 0).await.unwrap_err();
        assert!(err.to_string().contains("pruned"), "{err:#}");
        // From a base the log still covers, the same replay succeeds.
        let covered = Meta::open_in_memory().unwrap();
        assert!(replay_from(&covered, &log, PARTITION, 1).await.unwrap() > 0);
    }

    /// Plan 43 §11 Q20 (h): a bootstrap (and so every rebuild) applies the
    /// log as the running core's tail does — a segment of a superseded
    /// epoch behind a newer one is skipped — and records the applied
    /// journal position, whose epoch a core started on the replica fences
    /// from. Before, every segment was applied and no position recorded.
    #[tokio::test]
    async fn replay_fences_a_superseded_epoch_and_records_the_position() {
        use constellation_authority::segment::encode;
        use constellation_meta::LogRecord;
        let store = StdArc::new(InMemory::new());
        let log = LogStore::new(store.clone());
        let mkdir = |name: &str, ino| LogRecord::Mkdir {
            parent: constellation_fs_core::types::ROOT_INO,
            name: name.into(),
            ino,
            mode: 0o755,
            uid: 0,
            gid: 0,
            time_ns: 0,
        };
        let part = log.with_partition(PARTITION);
        let seg =
            |node, epoch, through, rec| encode(node, epoch, through, &[], &[], &[rec]).unwrap();
        part.put_segment(1, &seg(2, 3, 7, mkdir("new", 1_000)))
            .await
            .unwrap();
        // A deposed epoch-2 holder's segment behind the epoch-3 one.
        part.put_segment(2, &seg(1, 2, 9, mkdir("late", 1_001)))
            .await
            .unwrap();
        part.put_segment(3, &seg(2, 3, 8, mkdir("after", 1_002)))
            .await
            .unwrap();
        let fresh = Meta::open_in_memory().unwrap();
        replay_from(&fresh, &log, PARTITION, 0).await.unwrap();
        let root = constellation_fs_core::types::ROOT_INO;
        assert!(fresh.lookup(root, "new").unwrap().is_some());
        assert!(
            fresh.lookup(root, "late").unwrap().is_none(),
            "a superseded epoch's segment was applied"
        );
        assert!(fresh.lookup(root, "after").unwrap().is_some());
        assert_eq!(fresh.applied_seq().unwrap(), 3);
        assert_eq!(
            fresh.applied_pos().unwrap(),
            Some(constellation_meta::JournalPos { epoch: 3, jseq: 8 })
        );
    }

    /// The same right after a bootstrap from a commit: the commit says which
    /// epoch the log had reached at its position, so a late segment of the
    /// one before is fenced though the replica applied none of the newer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_fresh_node_fences_the_epoch_before_its_commits() {
        use constellation_authority::segment::encode;
        use constellation_meta::LogRecord;
        let store = StdArc::new(InMemory::new());
        let log = LogStore::new(store.clone());
        let part = log.with_partition(PARTITION);
        let mkdir = |name: &str, ino| LogRecord::Mkdir {
            parent: constellation_fs_core::types::ROOT_INO,
            name: name.into(),
            ino,
            mode: 0o755,
            uid: 0,
            gid: 0,
            time_ns: 0,
        };
        let mut a = node(&store, 1);
        a.lead().await;
        a.meta.mkdir(1, "old", 0o755, 0, 0).unwrap();
        a.sync().await;
        let old = a.meta.applied_pos().unwrap().unwrap();
        a.driver.shutdown().await.unwrap();
        let mut b = node(&store, 2);
        b.driver.tail_to_head().await.unwrap();
        b.lead().await;
        b.meta.mkdir(1, "new", 0o755, 0, 0).unwrap();
        b.sync().await;
        b.driver.publish().await.unwrap();
        let new = b.meta.applied_pos().unwrap().unwrap();
        assert!(new.epoch > old.epoch, "setup: {old:?} {new:?}");
        let head = b.meta.applied_seq().unwrap();
        let late = encode(1, old.epoch, 99, &[], &[], &[mkdir("late", 1_001)]).unwrap();
        part.put_segment(head + 1, &late).await.unwrap();

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("fresh.db");
        bootstrap(&db, &log).await.unwrap();
        let fresh = Meta::open(&db).unwrap();
        assert!(fresh.child_ino(1, "new").unwrap().is_some());
        assert_eq!(
            fresh.child_ino(1, "late").unwrap(),
            None,
            "a superseded epoch's segment was applied"
        );
        assert_eq!(fresh.applied_pos().unwrap(), Some(new));
        assert_eq!(fresh.applied_seq().unwrap(), head + 1);
    }

    /// Replace the head commit's facts root by none, as a commit from before
    /// there were facts has it.
    async fn forget_the_facts(backend: &StdArc<dyn ObjectStore>) {
        use object_store::ObjectStoreExt;
        let chain = constellation_store_s3::CommitChain::new(backend.clone());
        let head = chain.discover_head(0).await.unwrap().unwrap();
        let mut commit = chain.get(head).await.unwrap().unwrap();
        assert!(commit
            .roots
            .remove(crate::mtree_publish::LOG_FACTS)
            .is_some());
        let key = constellation_store_s3::layout::commit(head);
        backend.delete(&key).await.unwrap();
        chain.create(&commit).await.unwrap();
    }

    /// Who does not know the facts says so in its commits, and so does every
    /// node after it that starts from one, whether it claimed and published
    /// itself or rebuilt its replica: nothing it does proves them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_that_does_not_know_the_facts_never_publishes_them_as_known() {
        let backend: StdArc<dyn ObjectStore> = StdArc::new(InMemory::new());
        let log = LogStore::new(backend.clone());
        let mut a = node_on(backend.clone(), 1);
        a.lead().await;
        run_batch(&a.meta, &batch(0, "one"));
        a.sync().await;
        a.driver.publish().await.unwrap();
        a.driver.shutdown().await.unwrap();
        forget_the_facts(&backend).await;

        let dir = tempfile::tempdir().unwrap();
        for id in 2..5u64 {
            let db = dir.path().join(format!("{id}.db"));
            bootstrap(&db, &log).await.unwrap();
            let mut n = node_with(Arc::new(Meta::open(&db).unwrap()), backend.clone(), id);
            assert!(!n.meta.log_facts_whole().unwrap(), "node {id}");
            // It answers a request, claims, ships and publishes.
            n.lead().await;
            n.meta.mkdir(1, &format!("d{id}"), 0o755, 0, 0).unwrap();
            run_batch(&n.meta, &batch(id, "more"));
            n.sync().await;
            n.driver.publish().await.unwrap();
            assert!(!n.meta.log_facts_whole().unwrap(), "node {id} published");
            n.driver.shutdown().await.unwrap();
        }

        // A state directory from before commits had facts.
        let mut old = node_on(backend.clone(), 9);
        old.driver.tail_to_head().await.unwrap();
        old.meta.kv_del("log_facts").unwrap();
        old.lead().await;
        old.meta.mkdir(1, "old", 0o755, 0, 0).unwrap();
        old.sync().await;
        old.driver.publish().await.unwrap();
        let db = dir.path().join("after-old.db");
        bootstrap(&db, &log).await.unwrap();
        assert!(!Meta::open(&db).unwrap().log_facts_whole().unwrap());
    }

    /// While a `DropHeld` has not shipped there is no commit. The log keeps
    /// every segment since the last one, a new node starts from that and them,
    /// and the next ship round ends the wait.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_publish_that_waits_for_a_drop_keeps_mounts_working_and_ends_with_the_ship() {
        let store = StdArc::new(InMemory::new());
        let log = LogStore::new(store.clone());
        let mut a = node(&store, 1);
        a.lead().await;
        a.meta.mkdir(1, "first", 0o755, 0, 0).unwrap();
        a.sync().await;
        a.driver.publish().await.unwrap();
        for i in 0..3 {
            a.meta.mkdir(1, &format!("d{i}"), 0o755, 0, 0).unwrap();
            a.sync().await;
        }
        let drop = constellation_meta::LogRecord::DropHeld {
            ino: 5,
            chunks: Vec::new(),
            rolled_back: Vec::new(),
            fills: Vec::new(),
            queued: Vec::new(),
        };
        a.meta.apply_records_journaled(&[drop]).unwrap();
        // (The driver's own publish ships first.)
        let (mut publisher, _nodes) = publisher(&a.meta, &(store.clone() as _), 1);
        assert!(publisher.publish(1).await.unwrap().is_none());
        assert!(a.meta.publish_waits_for_drop());

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meanwhile.db");
        bootstrap(&db, &log).await.unwrap();
        assert_eq!(
            Meta::open(&db).unwrap().applied_seq().unwrap(),
            a.meta.applied_seq().unwrap()
        );

        a.sync().await;
        assert!(publisher.publish(1).await.unwrap().is_some());
        assert!(!a.meta.publish_waits_for_drop());
    }

    /// Everything the log says beside the namespace, but the times at which
    /// the outcomes were recorded.
    fn log_facts(meta: &Meta) -> Vec<(String, Vec<u8>)> {
        let facts = meta
            .read_for_publish(|snap, changed| meta.log_facts_at(snap, changed, true))
            .unwrap()
            .expect("nothing to wait for");
        let outcomes = facts.outcomes.into_iter().map(|(k, v)| {
            let mut v = v.unwrap();
            // The time leads: a varint, its last byte without the high bit.
            let time = v.iter().position(|b| b & 0x80 == 0).unwrap() + 1;
            (k, v.split_off(time))
        });
        facts
            .small
            .into_iter()
            .chain(outcomes)
            .map(|(k, v)| (String::from_utf8_lossy(&k).into_owned(), v))
            .collect()
    }

    /// A node that starts from the head commit knows what one that applied
    /// every segment knows, over a change of holder and a tail of the log.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_fresh_node_knows_what_a_tailing_one_knows() {
        use constellation_authority::Replica;
        let store = StdArc::new(InMemory::new());
        let mut a = node(&store, 1);
        let mut c = node(&store, 3);
        a.lead().await;
        for n in 0..3 {
            run_batch(&a.meta, &batch(n, "a"));
            a.sync().await;
        }
        a.driver.shutdown().await.unwrap();
        let mut b = node(&store, 2);
        b.driver.tail_to_head().await.unwrap();
        let rid = |seq| constellation_meta::Rid {
            node: 9,
            incarnation: 4,
            seq,
        };
        let floor = constellation_meta::FloorPins {
            floor: 2,
            pins: vec![(1, 1)],
        };
        b.lead().await;
        b.meta.journal_requester_floor(9, 4, &floor).unwrap();
        let none = constellation_meta::locks::LockTag::NONE;
        for seq in 3..6 {
            b.meta
                .execute(&set_attr("b"), Some(rid(seq)), &none, crate::locks::now())
                .unwrap();
            b.sync().await;
        }
        b.driver.publish().await.unwrap();
        c.driver.tail_to_head().await.unwrap();

        let dir = tempfile::tempdir().unwrap();
        let log = LogStore::new(store.clone());
        for (name, tail) in [("at-the-head.db", false), ("with-a-tail.db", true)] {
            if tail {
                b.meta
                    .execute(&set_attr("c"), Some(rid(6)), &none, crate::locks::now())
                    .unwrap();
                b.sync().await;
                c.driver.tail_to_head().await.unwrap();
            }
            let db = dir.path().join(name);
            bootstrap(&db, &log).await.unwrap();
            let fresh = Meta::open(&db).unwrap();
            assert!(fresh.log_facts_whole().unwrap());
            assert_eq!(log_facts(&fresh), log_facts(&c.meta), "{name}");
            assert_eq!(log_facts(&b.meta), log_facts(&c.meta), "{name}: the holder");
        }
    }

    /// Facts that are gone from the bucket or damaged there are an error, not
    /// unknown: the load goes back to the newest commit whose facts can be
    /// read, and the log after that one says the rest. Without such a commit
    /// it fails. Only a commit from before there were facts loads without.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_commit_with_unreadable_facts_is_passed_over() {
        use crate::mtree_publish::LOG_FACTS;
        use constellation_store_s3::{CommitChain, SHARD0};
        use object_store::ObjectStoreExt;
        let store = StdArc::new(InMemory::new());
        let backend = store.clone() as StdArc<dyn ObjectStore>;
        let log = LogStore::new(backend.clone());
        let chain = CommitChain::new(backend.clone());
        let mut a = node(&store, 1);
        let mut commits = Vec::new();
        a.lead().await;
        for (n, value) in [(0, "one"), (1, "two")] {
            run_batch(&a.meta, &batch(n, value));
            a.sync().await;
            a.driver.publish().await.unwrap();
            let head = chain.discover_head(0).await.unwrap().unwrap();
            commits.push(chain.get(head).await.unwrap().unwrap());
        }
        let [first, second] = &commits[..] else {
            panic!("two commits");
        };
        let ns = second.root(SHARD0).unwrap();
        let dir = tempfile::tempdir().unwrap();
        // A hash no pack holds is a node that is gone; the namespace's root
        // is a tree, but not of facts; the first commit's facts are of
        // another position.
        let gone = constellation_mtree::NodeHash([9; 32]);
        let replace = |root: Option<constellation_mtree::NodeHash>| {
            let mut next = second.clone();
            next.roots = [(SHARD0, Some(ns)), (LOG_FACTS, root)]
                .into_iter()
                .filter_map(|(shard, root)| Some((shard.to_string(), root?.to_hex())))
                .collect();
            next
        };
        let key = |seq| constellation_store_s3::layout::commit(seq);
        let answered = |meta: &Meta, seq| {
            let rid = constellation_meta::Rid {
                node: REQUESTER,
                incarnation: 1,
                seq,
            };
            meta.completed_outcome(rid).unwrap().is_some()
        };
        for (i, bad) in [gone, ns, first.root(LOG_FACTS).unwrap()]
            .into_iter()
            .enumerate()
        {
            backend.delete(&key(second.seq)).await.unwrap();
            chain.create(&replace(Some(bad))).await.unwrap();
            let db = dir.path().join(format!("{i}.db"));
            bootstrap(&db, &log).await.unwrap();
            let fresh = Meta::open(&db).unwrap();
            assert!(fresh.log_facts_whole().unwrap(), "{i}");
            assert_eq!(fresh.applied_seq().unwrap(), a.meta.applied_seq().unwrap());
            let mut last = 0;
            while answered(&a.meta, last + 1) {
                last += 1;
                assert!(answered(&fresh, last), "{i}: {last}");
            }
            assert!(last > 1, "setup");

            // A commit without facts before it does not say what it could
            // not say either, nor does no commit at all.
            let bytes = backend.get(&key(first.seq)).await.unwrap();
            let bytes = bytes.bytes().await.unwrap();
            backend.delete(&key(first.seq)).await.unwrap();
            let mut old = first.clone();
            old.roots.remove(LOG_FACTS);
            for without in [Some(&old), None] {
                if let Some(old) = without {
                    chain.create(old).await.unwrap();
                }
                let db = dir.path().join(format!("{i}-none.db"));
                let error = bootstrap(&db, &log).await.unwrap_err();
                assert!(format!("{error:#}").contains("cannot be read"), "{error:#}");
                assert!(!db.exists(), "a replica without facts stayed");
                if without.is_some() {
                    backend.delete(&key(first.seq)).await.unwrap();
                }
            }
            backend.put(&key(first.seq), bytes.into()).await.unwrap();
        }

        backend.delete(&key(second.seq)).await.unwrap();
        chain.create(&replace(None)).await.unwrap();
        let db = dir.path().join("old.db");
        bootstrap(&db, &log).await.unwrap();
        let fresh = Meta::open(&db).unwrap();
        assert!(fresh.get_xattr(1, "user.v").unwrap().is_some());
        assert!(!fresh.log_facts_whole().unwrap());
        assert!(!answered(&fresh, 1));
    }

    /// Facts the bucket has but does not deliver are no unknown facts: the
    /// bootstrap fails, and is tried again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_commit_whose_facts_cannot_be_fetched_is_not_loaded() {
        use crate::mtree_publish::LOG_FACTS;
        use constellation_store_s3::{CommitChain, SHARD0};
        use object_store::ObjectStoreExt;
        let store = StdArc::new(InMemory::new());
        let backend = store.clone() as StdArc<dyn ObjectStore>;
        let mut a = node(&store, 1);
        let chain = CommitChain::new(backend.clone());
        let mut commits = Vec::new();
        a.lead().await;
        for n in 0..2 {
            run_batch(&a.meta, &batch(n, "v"));
            a.sync().await;
            a.driver.publish().await.unwrap();
            let head = chain.discover_head(0).await.unwrap().unwrap();
            commits.push(chain.get(head).await.unwrap().unwrap());
        }
        // The namespace of the second commit, whose nodes are all in its own
        // packs, and the facts of the first. Its packs are gone, their
        // indices are not.
        let mut next = commits[1].clone();
        next.seq += 1;
        next.applied = commits[0].applied;
        next.roots = [
            (SHARD0, commits[1].root(SHARD0)),
            (LOG_FACTS, commits[0].root(LOG_FACTS)),
        ]
        .into_iter()
        .map(|(shard, root)| (shard.to_string(), root.unwrap().to_hex()))
        .collect();
        chain.create(&next).await.unwrap();
        for pack in commits[0].pack_hashes().unwrap() {
            let key = constellation_store_s3::layout::pack(&pack.to_hex());
            backend.delete(&key).await.unwrap();
        }
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("fresh.db");
        let error = bootstrap(&db, &LogStore::new(backend)).await.unwrap_err();
        assert!(
            format!("{error:#}").contains("what the log answered"),
            "{error:#}"
        );
        assert!(!db.exists(), "a half-loaded replica stayed");
    }

    /// What a publish costs with few and with many requesters, each with the
    /// same number of outcomes in all. Ignored: a measurement, run by hand in
    /// release with `--ignored --nocapture`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore]
    async fn publish_cost_by_requesters() {
        use constellation_meta::{LogRecord, Rid, TouchSet};
        const OUTCOMES: u64 = 200_000;
        const ROUNDS: u32 = 40;
        for requesters in [4u64, 1_000, 20_000] {
            let backend: StdArc<dyn ObjectStore> = StdArc::new(InMemory::new());
            let meta = Arc::new(Meta::open_in_memory().unwrap());
            meta.set_node_prefix(1).unwrap();
            let each = OUTCOMES / requesters;
            let mkdir = |name: String, ino| LogRecord::Mkdir {
                parent: 1,
                name,
                ino,
                mode: 0o755,
                uid: 0,
                gid: 0,
                time_ns: 1,
            };
            let mut records = vec![mkdir("d".into(), 999_999)];
            for node in 0..requesters {
                let node = 100 + node;
                records.extend((1..=each).map(|seq| LogRecord::Completed {
                    rid: Rid {
                        node,
                        incarnation: 1,
                        seq,
                    },
                }));
                records.push(LogRecord::RequesterFloor {
                    node,
                    incarnation: 1,
                    floor: each / 2,
                    pins: Vec::new(),
                });
                records.push(LogRecord::InboxAck {
                    epoch: 1,
                    node,
                    n: each,
                    i: 0,
                });
            }
            let apply = |seq: u64, records: &[LogRecord]| {
                let none = TouchSet::default();
                meta.apply_segment_rows(seq, 1, seq, &[], &[], records, &none)
                    .unwrap();
            };
            apply(1, &records);
            let (mut publisher, _nodes) = publisher(&meta, &backend, 1);
            let t = std::time::Instant::now();
            assert!(publisher.publish(1).await.unwrap().is_some());
            let first = t.elapsed();
            let mut took = Vec::new();
            for round in 0..ROUNDS {
                // One directory, and two outcomes of each of ten requesters.
                let mut records = vec![mkdir(format!("r{round}"), 1_000_000 + u64::from(round))];
                for i in 0..20u64 {
                    records.push(LogRecord::Completed {
                        rid: Rid {
                            node: 100 + (u64::from(round) * 7 + i / 2) % requesters,
                            incarnation: 1,
                            seq: each + 1 + u64::from(round) * 20 + i,
                        },
                    });
                }
                apply(2 + u64::from(round), &records);
                let t = std::time::Instant::now();
                assert!(publisher.publish(1).await.unwrap().is_some());
                took.push(t.elapsed());
            }
            took.sort();
            eprintln!(
                "{requesters} requesters, {OUTCOMES} outcomes: first publish {first:?}, \
                 then p50 {:?}, p90 {:?}",
                took[took.len() / 2],
                took[took.len() * 9 / 10]
            );
        }
    }

    /// Table-by-table equality of two replicas' shared state, reporting
    /// only the rows that differ (a full dump buries them in manifests).
    fn assert_replicas_equal(got: &Meta, want: &Meta) {
        let got = got.dump_replicated().unwrap();
        let want = want.dump_replicated().unwrap();
        let short = |row: &String| row.chars().take(240).collect::<String>();
        let missing: Vec<String> = want
            .iter()
            .filter(|r| !got.contains(r))
            .map(short)
            .collect();
        let extra: Vec<String> = got
            .iter()
            .filter(|r| !want.contains(r))
            .map(short)
            .collect();
        assert!(
            missing.is_empty() && extra.is_empty(),
            "replicas differ\nmissing: {missing:#?}\nextra: {extra:#?}"
        );
    }
}

#[cfg(test)]
mod root_owner_tests {
    use super::*;
    use crate::authority_driver::Standalone;
    use constellation_meta::MetaStore;
    use object_store::memory::InMemory;
    use object_store::ObjectStore;
    use replicix_objcas::LeaseMode;
    use std::sync::Arc as StdArc;

    fn node(store: &StdArc<InMemory>, id: u64) -> (Arc<Meta>, Standalone, tempfile::TempDir) {
        use constellation_fs_core::cache::DiskCache;
        use constellation_mtree::{record, Hasher};
        use constellation_store_s3::{BlobStore, CommitChain, NodeCache, PackStore};
        let meta = Arc::new(Meta::open_in_memory().unwrap());
        meta.set_node_prefix(id).unwrap();
        let backend = store.clone() as StdArc<dyn ObjectStore>;
        let dir = tempfile::TempDir::new().unwrap();
        let cache = Arc::new(NodeCache::new(
            PackStore::new(backend.clone()),
            Arc::new(DiskCache::open(dir.path(), 1 << 30).unwrap()),
            Hasher::Plain,
            tokio::runtime::Handle::current(),
        ));
        let mut publisher = crate::mtree_publish::TreePublisher::new(
            meta.clone(),
            cache,
            BlobStore::new(backend.clone(), Hasher::Plain),
            CommitChain::new(backend.clone()),
            record::config(),
            id,
        );
        publisher.restore().unwrap();
        let driver =
            Standalone::with_publisher(meta.clone(), backend, id, LeaseMode::Cas, Some(publisher));
        (meta, driver, dir)
    }

    /// Plan 30 M5 round 3 (`fresh-node-bootstrap`): the root directory's
    /// owner, set at the first mount (`adopt_root` through the core), must
    /// survive every later commit — the mid-run cadence publishes included
    /// — so a fresh node bootstrapping from the head commit gets the
    /// user's root, not genesis' `0:0`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_bootstrapped_replica_has_the_adopted_root_owner() {
        bootstrapped_root_owner(false).await;
    }

    /// The same with a log tail past the head commit (the shape main's
    /// `fresh-node-bootstrap` runs always had, which is why the shadowed
    /// genesis root never showed there: the replay's own writes
    /// re-wrote the root above it).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_bootstrapped_replica_with_a_log_tail_has_the_adopted_root_owner() {
        bootstrapped_root_owner(true).await;
    }

    async fn bootstrapped_root_owner(tail: bool) {
        use constellation_fs_core::types::ROOT_INO;
        let store = StdArc::new(InMemory::new());
        let (meta, mut driver, _dir) = node(&store, 1);
        assert!(driver.acquire().await.unwrap());
        let rid = constellation_meta::Rid {
            node: 1,
            incarnation: 1,
            seq: 1,
        };
        let op = constellation_meta::MutateOp::Setattr {
            ino: ROOT_INO,
            mode: None,
            uid: Some(1000),
            gid: Some(1000),
            size: None,
            atime_ns: None,
            mtime_ns: None,
        };
        let outcome = driver.submit(rid, op).await.unwrap();
        assert!(matches!(
            outcome,
            constellation_authority::ClientReply::Outcome(
                constellation_meta::MutateOutcome::Accepted { .. }
            )
        ));
        driver.sync().await.unwrap();
        driver.publish().await.unwrap();
        for i in 0..40 {
            meta.create(ROOT_INO, &format!("f{i}"), 0o644, 1000, 1000)
                .unwrap();
            if i % 10 == 9 {
                driver.sync().await.unwrap();
                driver.publish().await.unwrap();
            }
        }
        driver.sync().await.unwrap();
        let backend = store.clone() as StdArc<dyn ObjectStore>;
        let chain = constellation_store_s3::CommitChain::new(backend.clone());
        let head = chain.discover_head(0).await.unwrap().unwrap();
        assert!(head >= 2, "several commits: {head}");
        if tail {
            meta.create(ROOT_INO, "late", 0o644, 1000, 1000).unwrap();
            driver.sync().await.unwrap();
        }

        let dir = tempfile::TempDir::new().unwrap();
        let db = dir.path().join("fresh.db");
        bootstrap(&db, &LogStore::new(backend)).await.unwrap();
        let fresh = Meta::open(&db).unwrap();
        let root = MetaStore::getattr(&fresh, ROOT_INO).unwrap().unwrap();
        assert_eq!((root.uid, root.gid), (1000, 1000), "the fresh root owner");
        let mine = MetaStore::getattr(&*meta, ROOT_INO).unwrap().unwrap();
        assert_eq!((mine.uid, mine.gid), (1000, 1000));
    }
}
