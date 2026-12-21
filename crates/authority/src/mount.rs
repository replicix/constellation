//! A mount's registry grant, adopted into its state directory (ADR-93,
//! Q-INCARNATION-REUSE): the one function the daemon and the simulation share,
//! so what the simulation judges is what ships.
//!
//! The registry half is `constellation_store_s3::mount`; this is the glue
//! with the state directory ([`Meta`]) and the lease:
//!
//! - the directory's nonces go to the registry, and the registry's record is
//!   compared with them before anything is written;
//! - a directory **behind** the record (a restored copy, or a second process
//!   of the node id) that holds unshipped work is refused whole: replaying
//!   that work could run again what the lost process already executed;
//! - a directory behind the record **without** such work mounts, but never
//!   resumes the holder epoch its lost process had: the node seals the epoch
//!   of the lease it still holds, so its claim is a takeover at a fresh
//!   epoch, and no position `(epoch, jseq)` the lost process shipped or
//!   acknowledged is minted again for other records.

use constellation_meta::{Meta, INC_LIMIT, INO_BLOCK_SIZE, INO_PREFIX_SHIFT, INO_RESERVE};
use constellation_store_s3::mount::{
    adopt_mount, Backend, LocalNonces, MountGrant, MountHooks, MountParams, RecordNotes,
};
use constellation_store_s3::StoreError;
use object_store::ObjectStore;
use replicix_objcas::{LeaseMode, LeaseStore};
use std::sync::Arc;

/// The numbers `meta`'s state directory brings to the registry.
pub fn mount_params(meta: &Meta, backend: Backend) -> Result<MountParams, StoreError> {
    Ok(MountParams {
        local_incarnation: meta
            .local_incarnation()
            .map_err(|e| StoreError::LocalState(format!("the incarnation counter: {e}")))?,
        local_next_ino: meta
            .local_next_ino()
            .map_err(|e| StoreError::LocalState(format!("the ino counter: {e}")))?,
        inc_limit: INC_LIMIT,
        ino_align: INO_BLOCK_SIZE,
        ino_reserve: INO_RESERVE,
        ino_space: 1u64 << INO_PREFIX_SHIFT,
        backend,
    })
}

/// The epoch of the lease `node` still holds (named, unreleased), if any.
async fn own_lease_epoch(
    store: &Arc<dyn ObjectStore>,
    node: u64,
) -> Result<Option<u64>, StoreError> {
    let lease = LeaseStore::new(
        store.clone(),
        constellation_store_s3::log::PARTITION,
        LeaseMode::Cas,
    )
    .get()
    .await
    .map_err(|e| StoreError::Registry(format!("reading the lease: {e}")))?;
    Ok(lease
        .map(|(l, _)| l)
        .filter(|l| l.holder == node && !l.released)
        .map(|l| l.epoch))
}

/// Take this mount's incarnation and ino range from the registry and adopt
/// them into `meta`, before anything is minted. See the module notes.
///
/// # Errors
/// What `constellation_store_s3::mount::adopt_mount` refuses
/// ([`StoreError::IncarnationExhausted`], [`StoreError::InoSpaceExhausted`],
/// [`StoreError::NoConditionalUpdate`]); [`StoreError::RestoredWithWork`]
/// when the directory is behind the registry and holds unshipped work (nothing
/// is written); [`StoreError::LocalState`] when the directory cannot record
/// the grant.
pub async fn adopt_in_registry(
    store: Arc<dyn ObjectStore>,
    meta: &Meta,
    node: u64,
    backend: Backend,
) -> Result<MountGrant, StoreError> {
    let params = mount_params(meta, backend)?;
    let (confirmed, pending) = meta
        .mount_nonces()
        .map_err(|e| StoreError::LocalState(format!("the mount nonces: {e}")))?;
    // Read before the registry is written, since the seal must precede the
    // write. A failed read matters only to a directory that is behind (the
    // closure below): a current one mounts without it.
    let own_epoch = own_lease_epoch(&store, node).await;
    let restored = || -> Result<(), StoreError> {
        let work = meta
            .unshipped_work()
            .map_err(|e| StoreError::LocalState(format!("looking for unshipped work: {e}")))?;
        if let Some(work) = work {
            return Err(StoreError::RestoredWithWork { node, work });
        }
        tracing::error!(
            node,
            "this state directory is older than the registry's record of the node: it was \
             restored from a copy, or another process mounted the node id since; it holds no \
             unshipped work, so mounting above everything the registry has seen, at a fresh \
             holder epoch"
        );
        let own_epoch = match &own_epoch {
            Ok(e) => *e,
            Err(e) => {
                return Err(StoreError::Registry(format!(
                    "this directory is behind the registry and the lease that may still name \
                     the node could not be read to seal it: {e}"
                )))
            }
        };
        if let Some(epoch) = own_epoch {
            // The lost process may have shipped and acknowledged positions
            // of this epoch that this directory never saw: never resume it.
            meta.backup_seal(epoch)
                .map_err(|e| StoreError::LocalState(format!("sealing the lost epoch: {e}")))?;
        }
        // The nonces of the copy's era are held by every other copy of it
        // too: the record is written with a new one.
        meta.forget_mount_nonces()
            .map_err(|e| StoreError::LocalState(format!("forgetting the old nonces: {e}")))?;
        Ok(())
    };
    let holds = |nonce: &str| -> Result<(), StoreError> {
        meta.note_mount_holds(nonce)
            .map_err(|e| StoreError::LocalState(format!("noting the registry's nonce: {e}")))
    };
    let will_write = |nonce: &str| -> Result<(), StoreError> {
        meta.note_mount_write(nonce)
            .map_err(|e| StoreError::LocalState(format!("noting the registry write: {e}")))
    };
    let grant = adopt_mount(
        store,
        node,
        &params,
        &MountHooks {
            known: LocalNonces { confirmed, pending },
            restored: &restored,
            notes: RecordNotes {
                holds: &holds,
                will_write: &will_write,
            },
        },
    )
    .await?;
    meta.adopt_mount(grant.incarnation, grant.ino_lo, grant.ino_hi, &grant.nonce)
        .map_err(|e| StoreError::LocalState(format!("adopting the grant: {e}")))?;
    Ok(grant)
}

#[cfg(test)]
mod tests {
    use super::*;
    use constellation_meta::MetaStore;
    use object_store::memory::InMemory;
    use replicix_objcas::Lease;

    const ROOT: u64 = constellation_fs_core::types::ROOT_INO;

    fn store() -> Arc<dyn ObjectStore> {
        Arc::new(InMemory::new())
    }

    fn meta(node: u64) -> Meta {
        let m = Meta::open_in_memory().unwrap();
        m.set_node_prefix(node).unwrap();
        m
    }

    async fn mount(store: &Arc<dyn ObjectStore>, m: &Meta) -> Result<MountGrant, StoreError> {
        adopt_in_registry(store.clone(), m, 1, Backend::Conditional).await
    }

    /// M1: a directory restored from a copy that holds unshipped work is
    /// refused before anything is written: the registry's record and the
    /// directory are as they were. Red before: it mounted and replayed.
    #[tokio::test]
    async fn a_restored_directory_with_unshipped_work_is_refused_untouched() {
        let store = store();
        let live = meta(1);
        mount(&store, &live).await.unwrap();
        live.create(ROOT, "queued", 0o644, 0, 0).unwrap();
        let copy = live.fork_for_tests().unwrap();
        assert!(copy.unshipped_work().unwrap().is_some(), "premise: work");
        // The live process goes on and mounts twice more.
        mount(&store, &live).await.unwrap();
        mount(&store, &live).await.unwrap();
        let before =
            replicix_objcas::control::get_json::<constellation_store_s3::mount::MountRecord>(
                store.as_ref(),
                &object_store::path::Path::from("mounts/0000000000000001.json"),
            )
            .await
            .unwrap()
            .unwrap()
            .0;
        let (inc, nonces) = (
            copy.local_incarnation().unwrap(),
            copy.mount_nonces().unwrap(),
        );
        let err = mount(&store, &copy).await;
        assert!(
            matches!(err, Err(StoreError::RestoredWithWork { node: 1, .. })),
            "{err:?}"
        );
        let after =
            replicix_objcas::control::get_json::<constellation_store_s3::mount::MountRecord>(
                store.as_ref(),
                &object_store::path::Path::from("mounts/0000000000000001.json"),
            )
            .await
            .unwrap()
            .unwrap()
            .0;
        assert_eq!(before, after, "the registry is untouched");
        assert_eq!(copy.local_incarnation().unwrap(), inc);
        assert_eq!(
            copy.mount_nonces().unwrap(),
            nonces,
            "and so is the directory"
        );
    }

    /// M1: the same directory with nothing unshipped mounts, above everything,
    /// and says it was behind. A directory that wrote the record last is
    /// never refused, work or not (an ordinary restart).
    #[tokio::test]
    async fn a_restored_directory_without_work_mounts_and_a_current_one_is_never_refused() {
        let store = store();
        let live = meta(1);
        mount(&store, &live).await.unwrap();
        let copy = live.fork_for_tests().unwrap();
        // An ordinary restart with queued work: the record is its own.
        live.create(ROOT, "queued", 0o644, 0, 0).unwrap();
        let g = mount(&store, &live).await.unwrap();
        assert!(!g.state_behind);
        assert!(live.unshipped_work().unwrap().is_some(), "premise: work");
        // The copy holds nothing unshipped: it mounts, above everything.
        let g = mount(&store, &copy).await.unwrap();
        assert!(g.state_behind);
        assert_eq!(g.incarnation, 3);
    }

    /// M1: a mount that died between the registry's write and its own local
    /// write is not a restore, even with queued work: its directory holds the
    /// record's nonce as pending.
    #[tokio::test]
    async fn a_mount_that_died_between_the_registry_and_the_directory_is_not_refused() {
        let store = store();
        let m = meta(1);
        mount(&store, &m).await.unwrap();
        m.create(ROOT, "queued", 0o644, 0, 0).unwrap();
        // The next mount's registry write lands; the process dies before it
        // adopts: the nonce is pending, the grant never reached the directory.
        let params = mount_params(&m, Backend::Conditional).unwrap();
        let (confirmed, pending) = m.mount_nonces().unwrap();
        let holds = |n: &str| {
            m.note_mount_holds(n)
                .map_err(|e| StoreError::LocalState(e.to_string()))
        };
        let will_write = |n: &str| {
            m.note_mount_write(n)
                .map_err(|e| StoreError::LocalState(e.to_string()))
        };
        adopt_mount(
            store.clone(),
            1,
            &params,
            &MountHooks {
                known: LocalNonces { confirmed, pending },
                restored: &|| Ok(()),
                notes: RecordNotes {
                    holds: &holds,
                    will_write: &will_write,
                },
            },
        )
        .await
        .unwrap();
        assert!(!m.mount_nonces().unwrap().1.is_empty(), "premise: pending");
        let g = mount(&store, &m).await.unwrap();
        assert!(!g.state_behind, "its own crash is not a restore");
    }

    /// Script a GET fault on every read of the record after the first (the
    /// first read of a mount is the record it starts from; the ones after it
    /// are the PUT's own checks and the read-back), however many there are.
    fn fail_reads_after_the_first(faulty: &constellation_store_s3::faulty::FaultyStore) {
        use constellation_store_s3::faulty::{Calls, Fault, OpKind};
        faulty.script(OpKind::Get, "mounts/0", Calls::From(2), Fault::Timeout);
    }

    /// MUST (S3 brownout, no crash): a mount whose write landed behind a lost
    /// reply and an unreadable record, then a mount whose write did not land,
    /// leave a directory that is still the record's own: the third mount is
    /// not taken for a restore and not refused for its queued work. Red
    /// before: the second mount's nonce replaced the first's, and the third
    /// saw the first's as a stranger's. Scripted by phase: the first mount's
    /// write lands and every read after its first fails, the second's write
    /// is refused, the third meets a healthy store.
    #[tokio::test]
    async fn a_brownout_over_three_mounts_never_refuses_the_current_directory() {
        use constellation_store_s3::faulty::{Calls, Fault, FaultyStore, OpKind};
        let faulty = FaultyStore::new();
        let store: Arc<dyn ObjectStore> = faulty.clone();
        let m = meta(1);
        mount(&store, &m).await.unwrap();
        m.create(ROOT, "queued", 0o644, 0, 0).unwrap();
        assert!(m.unshipped_work().unwrap().is_some(), "premise: work");
        // Phase 1: the PUT lands, the reply is a timeout, the read-back too.
        faulty.script(
            OpKind::Put,
            "mounts/0",
            Calls::Nth(1),
            Fault::AppliedThenTimeout,
        );
        fail_reads_after_the_first(&faulty);
        assert!(mount(&store, &m).await.is_err(), "mount 1 fails");
        faulty.clear();
        // Phase 2: reads work, the PUT never lands.
        faulty.script(OpKind::Put, "mounts/0", Calls::Every, Fault::Status(503));
        assert!(mount(&store, &m).await.is_err(), "mount 2 fails");
        faulty.clear();
        // Phase 3: the store is back.
        let g = mount(&store, &m)
            .await
            .expect("a current directory with work is not refused");
        assert!(!g.state_behind, "its own record, not a restore's");
        assert_eq!(m.local_incarnation().unwrap(), g.incarnation);
    }

    /// MUST (a long brownout, more attempts than the pending set keeps): one
    /// write lands behind a lost reply and an unreadable record, then the PUT
    /// is refused for more than 1024 attempts. The first attempt that reads
    /// the record sees the landed write and confirms it, so no eviction can
    /// lose it: the store recovers and the current directory, with its queued
    /// work, is not refused. Red when a read does not confirm a pending nonce
    /// the record holds: the landed nonce was evicted by the 1025th.
    #[tokio::test]
    async fn a_long_brownout_after_a_landed_write_never_refuses_the_current_directory() {
        use constellation_store_s3::faulty::{Calls, Fault, FaultyStore, OpKind};
        let faulty = FaultyStore::new();
        let store: Arc<dyn ObjectStore> = faulty.clone();
        let m = meta(1);
        mount(&store, &m).await.unwrap();
        m.create(ROOT, "queued", 0o644, 0, 0).unwrap();
        faulty.script(
            OpKind::Put,
            "mounts/0",
            Calls::Nth(1),
            Fault::AppliedThenTimeout,
        );
        fail_reads_after_the_first(&faulty);
        assert!(
            mount(&store, &m).await.is_err(),
            "the landed write's mount fails"
        );
        faulty.clear();
        faulty.script(OpKind::Put, "mounts/0", Calls::Every, Fault::Status(503));
        for _ in 0..1100 {
            assert!(mount(&store, &m).await.is_err());
        }
        faulty.clear();
        let g = mount(&store, &m)
            .await
            .expect("a current directory with work is not refused");
        assert!(!g.state_behind, "the record is its own");
    }

    /// MUST (a backup in the pending window): a backup taken while a write
    /// that landed unseen is pending must not own what a later mount of the
    /// live node writes. Red with the pending nonce reused: the later mount
    /// wrote the same nonce, and the restored backup was judged current, with
    /// no seal and no refusal.
    #[tokio::test]
    async fn a_backup_taken_in_the_pending_window_is_judged_behind() {
        use constellation_store_s3::faulty::{Calls, Fault, FaultyStore, OpKind};
        let faulty = FaultyStore::new();
        let store: Arc<dyn ObjectStore> = faulty.clone();
        let live = meta(1);
        mount(&store, &live).await.unwrap();
        live.create(ROOT, "queued", 0o644, 0, 0).unwrap();
        // A mount whose write lands and whose reply and read-back are lost.
        faulty.script(
            OpKind::Put,
            "mounts/0",
            Calls::Nth(1),
            Fault::AppliedThenTimeout,
        );
        fail_reads_after_the_first(&faulty);
        assert!(mount(&store, &live).await.is_err());
        faulty.clear();
        assert!(
            !live.mount_nonces().unwrap().1.is_empty(),
            "premise: pending"
        );
        let backup = live.fork_for_tests().unwrap();
        // The live node mounts again, runs, and is lost.
        let g = mount(&store, &live).await.unwrap();
        assert!(!g.state_behind, "the live directory owns the pending write");
        // The backup is restored: the record is the live node's later write.
        let err = mount(&store, &backup).await;
        assert!(
            matches!(err, Err(StoreError::RestoredWithWork { node: 1, .. })),
            "the backup is behind, {err:?}"
        );
    }

    /// M2: a restored directory never resumes the holder epoch its lost
    /// process held: the epoch of the lease still naming the node is sealed,
    /// so the claim is a takeover at a fresh one. A current directory seals
    /// nothing (an ordinary restart re-adopts its lease), and a lease of
    /// another node is none of its business. Red before: nothing was sealed.
    #[tokio::test]
    async fn a_restored_holder_seals_the_epoch_it_never_saw_the_end_of() {
        let store = store();
        replicix_objcas::LeaseStore::new(store.clone(), "p0", LeaseMode::Cas)
            .try_create(&Lease::granted("p0", 1, 7, 60_000))
            .await
            .unwrap();
        let live = meta(1);
        mount(&store, &live).await.unwrap();
        let copy = live.fork_for_tests().unwrap();
        mount(&store, &live).await.unwrap();
        assert_eq!(
            live.backup_sealed_epoch().unwrap(),
            0,
            "a restart seals nothing"
        );
        mount(&store, &copy).await.unwrap();
        assert_eq!(copy.backup_sealed_epoch().unwrap(), 7);
    }

    #[tokio::test]
    async fn a_restored_node_that_holds_no_lease_seals_nothing() {
        let store = store();
        replicix_objcas::LeaseStore::new(store.clone(), "p0", LeaseMode::Cas)
            .try_create(&Lease::granted("p0", 2, 9, 60_000))
            .await
            .unwrap();
        let live = meta(1);
        mount(&store, &live).await.unwrap();
        let copy = live.fork_for_tests().unwrap();
        mount(&store, &live).await.unwrap();
        mount(&store, &copy).await.unwrap();
        assert_eq!(copy.backup_sealed_epoch().unwrap(), 0);
    }
}
