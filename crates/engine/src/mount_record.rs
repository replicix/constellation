//! `constellation repair mount-record`: the operator's repair of a bucket whose
//! mount record of a node went back or vanished (a bucket restored to an
//! earlier state, or failed over to a replica that lags), while the node's own
//! state directory is intact. Its mount refuses it (ADR-93), since the bucket
//! cannot show any more which directory of the node ran last.

use crate::backend::{BackendInfo, BackendKind};
use anyhow::{bail, Context, Result};
use constellation_meta::Meta;
use constellation_store_s3::mount::{Backend, MountRecord};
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
    if constellation_store_s3::get_node(store.clone(), node)
        .await?
        .is_some_and(|n| n.retired)
    {
        bail!("node {node} is retired in the registry; mount with a fresh --state-dir");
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
