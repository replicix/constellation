//! `constellation repair mount-record`: the operator's repair of a bucket whose
//! mount record of a node went back or vanished (a bucket restored to an
//! earlier state, or failed over to a replica that lags), while the node's own
//! state directory is intact. Its mount refuses it (ADR-93), since the bucket
//! cannot show any more which directory of the node ran last.

use crate::backend::{BackendInfo, BackendKind};
use anyhow::{bail, Context, Result};
use constellation_meta::Meta;
use constellation_store_s3::mount::{Backend, MountRecord};
use constellation_store_s3::{ChunkStore, FsMeta, StoreError};
use object_store::ObjectStore;
use std::path::Path;
use std::sync::Arc;

/// What the bucket's store can arbitrate between two mounts of a node id: only
/// the local directory lacks conditional updates. A new kind of backend must be
/// placed here, or this does not compile.
pub(crate) fn arbitration(kind: BackendKind) -> Backend {
    match kind {
        BackendKind::LocalDir => Backend::LocalFile,
        BackendKind::S3 => Backend::Conditional,
    }
}

/// The key, in a node's store, of the file system it mounted.
const FS_UUID: &str = "fs_uuid";

/// Note that `meta` is a node's store in the file system `fs`, for [`check`]'s message.
pub(crate) fn note_file_system(meta: &Meta, fs: &FsMeta) -> Result<()> {
    let fs = fs.uuid.to_string();
    if meta.kv_get(FS_UUID)?.as_deref() != Some(&fs) {
        meta.kv_set_durable(FS_UUID, &fs)?;
    }
    Ok(())
}

/// Whether `meta`, the store in `state_dir`, is the one that its node last ran on in
/// the file system of `store`. Comes before anything changes either of them by what
/// the other one says: the nodes of two file systems have the same ids, and with a
/// wrong disk at its path a command opens the other one's store. Only reads.
///
/// # Errors
/// When it is not, or cannot be told: the store and the bucket are to be left alone.
pub(crate) async fn check(
    store: Arc<dyn ObjectStore>,
    meta: &Meta,
    state_dir: &Path,
) -> Result<()> {
    let Err(error) = check_record(store.clone(), meta, state_dir).await else {
        return Ok(());
    };
    // The record decides. This only says it better where the store knows.
    let (own, here) = (meta.kv_get(FS_UUID), ChunkStore::new(store).load_fs().await);
    match (own, here) {
        (Ok(Some(own)), Ok(here)) if own != here.uuid.to_string() => bail!(
            "{} belongs to the file system {own}, and this is {}. Nothing was changed in the \
             directory or in the bucket. Do not delete it: put the right one there (in \
             Kubernetes: attach the right volume)",
            state_dir.display(),
            here.uuid
        ),
        _ => Err(error),
    }
}

async fn check_record(store: Arc<dyn ObjectStore>, meta: &Meta, state_dir: &Path) -> Result<()> {
    let Some(node) = meta.kv_get("node_id")? else {
        // A bootstrap that no node claimed. (A mount loads one that holds nothing of its
        // own again: [`crate::shipper::open_existing_replica`].)
        let (holds, way_out) = match meta.unshipped_work()? {
            None => (
                String::new(),
                "mount the file system with it, which loads the store again, or move it away",
            ),
            Some(work) => (format!(" and holds {work}"), "do not delete it"),
        };
        bail!(
            "{} has no node id{holds}: it cannot be told which file system it belongs to. \
             Nothing was changed; {way_out}, or use another --state-dir",
            state_dir.display()
        );
    };
    let node: u64 = node.parse().context("corrupt node_id in state dir")?;
    if constellation_store_s3::get_node(store.clone(), node)
        .await
        .with_context(|| format!("reading the registry record of node {node}"))?
        .is_none()
    {
        return Err(not_registered(node, state_dir));
    }
    let checked =
        constellation_authority::mount::check_in_registry(store.as_ref(), meta, node).await;
    checked.map_err(|e| {
        let not_its_own = matches!(
            e,
            StoreError::StateDirBehind { .. } | StoreError::StateDirNeverMounted { .. }
        );
        let e = anyhow::Error::new(e);
        if !not_its_own {
            return e.context(format!("checking the mount record of node {node}"));
        }
        e.context(format!(
            "{} is not the state directory that node {node} of this file system last mounted: \
             it may belong to another file system. Nothing was changed in it or in the bucket; \
             keep it, and use the right one (in Kubernetes: attach the right volume)",
            state_dir.display()
        ))
    })
}

/// (Not a node that left: whoever reads that may delete the directory.)
pub(crate) fn not_registered(node: u64, state_dir: &Path) -> anyhow::Error {
    anyhow::anyhow!(
        "node {node} has no registry record in this file system: {} may belong to another one. \
         Do not change or delete it; use the right --state-dir (in Kubernetes: attach the right \
         volume), or a fresh one to claim a new id",
        state_dir.display()
    )
}

/// Write the mount record of the node whose directory `state_dir` is again,
/// with a nonce of that directory, over exactly the version read here. The
/// caller has the operator's word that no newer directory of the node exists.
/// Returns the node id and the record.
///
/// # Errors
/// When the record did not go back (it is this directory's own, or another
/// directory's), when the node left the cluster, when a daemon has the
/// directory open, and when the bucket or the directory fails.
pub async fn reassert(
    store: Arc<dyn ObjectStore>,
    info: &BackendInfo,
    state_dir: &Path,
) -> Result<(u64, MountRecord)> {
    let db = state_dir.join("meta.db");
    if !db.exists() {
        bail!("{} holds no node (no meta.db)", state_dir.display());
    }
    let meta = Meta::open(&db)
        .with_context(|| format!("opening {} (is its daemon running?)", db.display()))?;
    let node: u64 = meta
        .kv_get("node_id")?
        .context("this state directory has no node id: just mount it")?
        .parse()
        .context("corrupt node_id in the state directory")?;
    if matches!(meta.kv_get("left")?.as_deref(), Some("1")) {
        bail!("node {node} left the cluster from this directory; mount with a fresh --state-dir");
    }
    match constellation_store_s3::get_node(store.clone(), node).await? {
        None => return Err(not_registered(node, state_dir)),
        Some(n) if n.retired => {
            bail!("node {node} is retired in the registry; mount with a fresh --state-dir")
        }
        Some(_) => {}
    }
    let record = constellation_authority::mount::reassert_in_registry(
        store,
        &meta,
        node,
        arbitration(info.kind),
    )
    .await?;
    Ok((node, record))
}

/// ADR-88: a replica from a commit without the log's facts, or from a version
/// before the trim marks, does not know which outcomes were trimmed before it.
/// Tell it whose they can be: the incarnations up to each node's last mount.
/// `own`: this node and the incarnation of this mount, which began after the
/// replica was loaded (`None`: a rebuild while mounted, in doubt as any). Node
/// ids are never used again, so one enrolled later is not among them.
///
/// Not told (the registry could not be read), the replica goes on refusing any
/// replay of a dead rid it has no outcome of; the next mount asks again.
pub(crate) async fn scope_trims(store: Arc<dyn ObjectStore>, meta: &Meta, own: Option<(u64, u32)>) {
    if !meta.trims_unscoped() {
        return;
    }
    let scoped = async {
        let mut existing = Vec::new();
        for id in constellation_store_s3::list_node_ids(store.clone()).await? {
            let last = match own.filter(|(node, _)| *node == id) {
                Some((_, incarnation)) => Some(incarnation.saturating_sub(1)),
                None => constellation_store_s3::mount::last_incarnation(store.as_ref(), id).await?,
            };
            // (Without a record nothing says which there were.)
            existing.push((id, last.unwrap_or(u32::MAX)));
        }
        anyhow::Ok(meta.scope_trims(existing)?)
    };
    if let Err(error) = scoped.await {
        tracing::warn!(%error, "the nodes' last mounts could not be read: a replay whose outcome is unknown stays refused for all of them until the next mount");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Only an incarnation that may have begun before the replica was loaded
    /// is in doubt: this node's own new one is not, nor one of a node that
    /// enrolled later.
    #[tokio::test]
    async fn a_loaded_replica_doubts_only_the_incarnations_before_it() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let mut ids = Vec::new();
        for _ in 0..3 {
            let id = constellation_store_s3::claim_node_id(store.clone())
                .await
                .unwrap();
            ids.push(id);
        }
        // Node 0 mounted twice, node 1 is this one, node 2 has no record.
        let other = Meta::open_in_memory().unwrap();
        for _ in 0..2 {
            constellation_authority::mount::adopt_in_registry(
                store.clone(),
                &other,
                ids[0],
                Backend::Conditional,
            )
            .await
            .unwrap();
        }
        let meta = Meta::open_in_memory().unwrap();
        meta.begin_bootstrap().unwrap();
        meta.finish_bootstrap().unwrap();
        assert!(meta.trims_unscoped());
        scope_trims(store.clone(), &meta, Some((ids[1], 5))).await;
        assert!(!meta.trims_unscoped());
        let late = constellation_store_s3::claim_node_id(store).await.unwrap();
        let floor = constellation_meta::FloorPins {
            floor: 9,
            pins: Vec::new(),
        };
        let in_doubt = |node, incarnation| {
            meta.journal_requester_floor(node, incarnation, &floor)
                .unwrap();
            meta.outcome_trimmed(constellation_meta::Rid {
                node,
                incarnation,
                seq: 3,
            })
            .unwrap()
        };
        assert!(in_doubt(ids[0], 1) && in_doubt(ids[0], 2));
        assert!(!in_doubt(ids[0], 3), "it began after the load");
        assert!(in_doubt(ids[1], 4) && !in_doubt(ids[1], 5));
        assert!(in_doubt(ids[2], 1), "no record tells");
        assert!(!in_doubt(late, 1));
    }
}
