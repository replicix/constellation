//! A mount's incarnation and ino range come from the registry
//! (`constellation_store_s3::mount`), adopted into the state directory
//! before anything is minted (Q-INCARNATION-REUSE, ADR-93).

use anyhow::{Context, Result};
use constellation_authority::mount::adopt_in_registry;
use constellation_meta::{Meta, INO_PREFIX_SHIFT, INO_RESERVE};
use constellation_store_s3::mount::{blocking_extender, Backend, MountGrant};
use constellation_store_s3::StoreError;
use object_store::ObjectStore;
use std::sync::Arc;

/// What a mount runs under.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Adopted {
    pub node_id: u64,
    pub incarnation: u32,
    /// The node id was replaced because the old one ran out of incarnations
    /// or inos: the id has granted nothing and has no history.
    pub reenrolled: bool,
}

/// Adopt this mount's incarnation and ino range for `node_id`, in the
/// registry first and in `meta` second. A node id with no incarnations or
/// inos left re-enrolls under a new one ([`reenroll`]). `backend` says what
/// the bucket's store can arbitrate: only the engine's local file backend may
/// lack conditional updates.
///
/// A state directory the registry's record is not of is refused
/// (`constellation_store_s3::mount::judge`), and nothing is written.
pub(crate) async fn adopt(
    store: Arc<dyn ObjectStore>,
    meta: &Meta,
    node_id: u64,
    read_only_member: bool,
    backend: Backend,
    handle: &tokio::runtime::Handle,
) -> Result<Adopted> {
    finish_retirement(store.clone(), meta).await?;
    let mut node_id = node_id;
    let mut reenrolled = false;
    let grant = loop {
        match adopt_in_registry(store.clone(), meta, node_id, backend).await {
            // Near the end of the id's incarnations or inos, with nothing
            // unshipped: leave now, while the directory can. At the limit
            // itself a directory holding unshipped work could not.
            Ok(grant)
                if grant.near_limit
                    && !reenrolled
                    && meta
                        .unshipped_work()
                        .context("looking for unshipped work")?
                        .is_none() =>
            {
                tracing::warn!(node_id, "this node id is near the end of its incarnations or inos; enrolling under a new one while nothing is unshipped");
                node_id = reenroll(store.clone(), meta, node_id, read_only_member)
                    .await
                    .context("re-enrolling a node id near its limit")?;
                reenrolled = true;
            }
            Ok(grant) => {
                if grant.near_limit {
                    tracing::warn!(
                        node_id,
                        incarnation = grant.incarnation,
                        "this node id is near the end of its incarnations or inos and the \
                         directory holds unshipped work: let it ship (stay mounted until the \
                         journal is empty), then restart: the next mount enrolls a new id"
                    );
                }
                break grant;
            }
            Err(
                e
                @ (StoreError::IncarnationExhausted { .. } | StoreError::InoSpaceExhausted { .. }),
            ) if !reenrolled => {
                tracing::error!(node_id, error = %e, "re-enrolling under a new node id");
                node_id = reenroll(store.clone(), meta, node_id, read_only_member)
                    .await
                    .context("re-enrolling a node id that ran out of incarnations")?;
                reenrolled = true;
            }
            Err(e) => return Err(e).context("adopting the mount record"),
        }
    };
    install_extender(meta, store, node_id, backend, &grant, handle);
    Ok(Adopted {
        node_id,
        incarnation: grant.incarnation,
        reenrolled,
    })
}

/// How the running mount gets more inos: through the registry's record, for
/// this incarnation only.
fn install_extender(
    meta: &Meta,
    store: Arc<dyn ObjectStore>,
    node_id: u64,
    backend: Backend,
    grant: &MountGrant,
    handle: &tokio::runtime::Handle,
) {
    let extender = blocking_extender(
        store,
        node_id,
        backend,
        grant.incarnation,
        INO_RESERVE,
        1u64 << INO_PREFIX_SHIFT,
        handle.clone(),
    );
    meta.set_ino_extender(Arc::new(
        move |hi: u64, wanted: u64, note: constellation_meta::NoteWrite<'_>| {
            let to_err = |e: constellation_meta::MetaError| StoreError::LocalState(e.to_string());
            extender(
                hi,
                wanted,
                &constellation_store_s3::mount::RecordNotes {
                    holds: &|nonce: &str| (note.holds)(nonce).map_err(to_err),
                    will_write: &|nonce: &str| (note.will_write)(nonce).map_err(to_err),
                    lost: &|nonce: &str| (note.lost)(nonce).map_err(to_err),
                },
            )
            .map_err(|e| constellation_meta::MetaError::InoExtension(e.to_string()))
        },
    ));
}

/// Replace `old`, which has no incarnations or inos left, by a new node id.
///
/// Refused (nothing changes) while the directory holds work under `old`:
/// the mount cannot flush it, and a new id would strand it. Otherwise: claim
/// the new id in the directory's mode, move the directory to it in one synced
/// transaction (which records the old id as still to retire), then tombstone
/// the old id. A crash anywhere leaves the directory on a registered id, and
/// [`finish_retirement`] completes the tombstone at the next mount.
pub(crate) async fn reenroll(
    store: Arc<dyn ObjectStore>,
    meta: &Meta,
    old: u64,
    read_only_member: bool,
) -> Result<u64> {
    meta.check_can_reenroll(old)?;
    let new = constellation_store_s3::claim_node_id_as(store.clone(), read_only_member)
        .await
        .context("claiming a new node id")?;
    meta.reenroll_as(old, new)
        .context("moving the state directory to the new node id")?;
    tracing::warn!(
        old,
        new,
        "this node id used up its incarnations; enrolled under a new one"
    );
    finish_retirement(store, meta).await?;
    Ok(new)
}

/// Tombstone the node id a re-enrollment replaced, if one is still pending
/// (idempotent: a crash after the move and before the tombstone lands here
/// at the next mount).
pub(crate) async fn finish_retirement(store: Arc<dyn ObjectStore>, meta: &Meta) -> Result<()> {
    let Some(old) = meta
        .pending_retirement()
        .context("reading the pending retirement")?
    else {
        return Ok(());
    };
    constellation_store_s3::leave_node(store, old)
        .await
        .with_context(|| format!("retiring node {old}"))?;
    meta.retirement_confirmed()
        .context("recording the retirement")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use constellation_authority::mount::mount_params;
    use constellation_meta::INO_BLOCK_SIZE;
    use constellation_store_s3::mount::{adopt_mount, LocalNonces, MountHooks, MountParams};
    use constellation_store_s3::{claim_node_id, get_node};
    use object_store::memory::InMemory;

    /// A state directory enrolled as node `id` of `store`, whose mounts stand
    /// at `incarnation` (the registry's record and the directory's counter).
    async fn enrolled_at(store: &Arc<dyn ObjectStore>, incarnation: u32) -> (Meta, u64) {
        let id = claim_node_id(store.clone()).await.unwrap();
        let meta = Meta::open_in_memory().unwrap();
        meta.kv_set("node_id", &id.to_string()).unwrap();
        meta.set_node_prefix(id).unwrap();
        if incarnation > 0 {
            // As if `incarnation - 1` mounts came before: a registry grant at
            // that height, adopted the way a mount does.
            let p = MountParams {
                local_incarnation: incarnation - 1,
                ..mount_params(&meta, Backend::Conditional).unwrap()
            };
            let holds = |n: &str| {
                meta.note_mount_holds(n)
                    .map_err(|e| StoreError::LocalState(e.to_string()))
            };
            let will_write = |n: &str| {
                meta.note_mount_write(n)
                    .map_err(|e| StoreError::LocalState(e.to_string()))
            };
            let g = adopt_mount(
                store.clone(),
                id,
                &p,
                &MountHooks {
                    known: &|| Ok(LocalNonces::default()),
                    work: &|| Ok(String::new()),
                    notes: constellation_store_s3::mount::RecordNotes {
                        holds: &holds,
                        will_write: &will_write,
                        lost: &|_| Ok(()),
                    },
                },
            )
            .await
            .unwrap();
            assert_eq!(g.incarnation, incarnation);
            meta.adopt_mount(g.incarnation, g.ino_lo, g.ino_hi, &g.nonce)
                .unwrap();
        }
        (meta, id)
    }

    /// T6 (W): a mount at the incarnation limit refuses it, mints nothing
    /// under the old id, and re-enrolls under a new one: the old id is
    /// retired, the new one is live with incarnation 1, and the directory's
    /// inos carry the new prefix.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_node_at_the_incarnation_limit_re_enrolls_under_a_new_id() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (meta, id) = enrolled_at(&store, constellation_meta::INC_LIMIT).await;
        let handle = tokio::runtime::Handle::current();
        let adopted = adopt(
            store.clone(),
            &meta,
            id,
            false,
            Backend::Conditional,
            &handle,
        )
        .await
        .unwrap();
        assert!(adopted.reenrolled);
        assert_ne!(adopted.node_id, id);
        assert_eq!(adopted.incarnation, 1);
        assert!(get_node(store.clone(), id).await.unwrap().unwrap().retired);
        let fresh = get_node(store.clone(), adopted.node_id)
            .await
            .unwrap()
            .unwrap();
        assert!(!fresh.retired);
        assert_eq!(
            meta.kv_get("node_id").unwrap(),
            Some(adopted.node_id.to_string())
        );
        assert_eq!(meta.local_incarnation().unwrap(), 1);
        let ino = meta
            .allocate_ino(constellation_fs_core::types::ROOT_INO)
            .unwrap();
        assert_eq!(ino >> INO_PREFIX_SHIFT, adopted.node_id);
    }

    /// The new id is registered in the directory's mode from the start.
    #[tokio::test]
    async fn a_re_enrolled_node_keeps_its_mode() {
        for read_only in [true, false] {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let (meta, id) = enrolled_at(&store, 0).await;
            let new = reenroll(store.clone(), &meta, id, read_only).await.unwrap();
            assert_ne!(new, id);
            assert_eq!(get_node(store, new).await.unwrap().unwrap().ro, read_only);
        }
    }

    /// A directory that still holds this node's unshipped work is not moved
    /// to another id by a mount: it refuses, and nothing in the registry
    /// changes.
    #[tokio::test(flavor = "multi_thread")]
    async fn re_enrolling_refuses_a_directory_with_unshipped_work() {
        use constellation_meta::MetaStore;
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (meta, id) = enrolled_at(&store, constellation_meta::INC_LIMIT).await;
        meta.create(constellation_fs_core::types::ROOT_INO, "f", 0o644, 0, 0)
            .unwrap();
        assert!(meta.unmarked_journal_len().unwrap() > 0, "premise");
        let handle = tokio::runtime::Handle::current();
        let err = adopt(
            store.clone(),
            &meta,
            id,
            false,
            Backend::Conditional,
            &handle,
        )
        .await;
        assert!(err.is_err());
        assert!(!get_node(store.clone(), id).await.unwrap().unwrap().retired);
        assert!(get_node(store.clone(), id + 1).await.unwrap().is_none());
        assert_eq!(meta.kv_get("node_id").unwrap(), Some(id.to_string()));
    }

    /// A mount that is not at a limit takes the registry's next incarnation
    /// and installs an extender that follows the mount.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_ordinary_mount_adopts_and_extends() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (meta, id) = enrolled_at(&store, 3).await;
        let handle = tokio::runtime::Handle::current();
        let adopted = adopt(
            store.clone(),
            &meta,
            id,
            false,
            Backend::Conditional,
            &handle,
        )
        .await
        .unwrap();
        assert!(!adopted.reenrolled);
        assert_eq!((adopted.node_id, adopted.incarnation), (id, 4));
        let hi = meta.ino_reserved_hi().unwrap().unwrap();
        // The registry grows the range on the meta's request (from a thread
        // that is not the runtime's).
        let m = std::sync::Arc::new(meta);
        let m2 = m.clone();
        let grown = tokio::task::spawn_blocking(move || {
            let mut last = 0;
            // Draw blocks until the first range is used up.
            for dir in 0..(INO_RESERVE / INO_BLOCK_SIZE + 2) {
                last = m2.allocate_ino(1000 + dir).unwrap();
            }
            last
        })
        .await
        .unwrap();
        assert!(m.ino_reserved_hi().unwrap().unwrap() > hi);
        assert!((grown & ((1 << INO_PREFIX_SHIFT) - 1)) >= hi - INO_RESERVE);
    }

    /// SHOULD (proactive re-enrolment): a node id in the last stretch of its
    /// incarnations with nothing unshipped moves to a new id at this mount,
    /// not at the limit; with unshipped work it keeps mounting (and warns), so
    /// the directory can ship before the limit forces the move.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_node_near_its_limit_leaves_while_it_has_nothing_unshipped() {
        use constellation_meta::MetaStore;
        let near = constellation_meta::INC_LIMIT - constellation_meta::INC_LIMIT / 16;
        let handle = tokio::runtime::Handle::current();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (meta, id) = enrolled_at(&store, near).await;
        let adopted = adopt(
            store.clone(),
            &meta,
            id,
            false,
            Backend::Conditional,
            &handle,
        )
        .await
        .unwrap();
        assert!(adopted.reenrolled, "clean and near the limit");
        assert_ne!(adopted.node_id, id);

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (meta, id) = enrolled_at(&store, near).await;
        meta.create(constellation_fs_core::types::ROOT_INO, "f", 0o644, 0, 0)
            .unwrap();
        let adopted = adopt(
            store.clone(),
            &meta,
            id,
            false,
            Backend::Conditional,
            &handle,
        )
        .await
        .unwrap();
        assert!(!adopted.reenrolled, "unshipped work keeps the id");
        assert_eq!((adopted.node_id, adopted.incarnation), (id, near + 1));
    }
}
