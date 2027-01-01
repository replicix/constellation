//! A mount's registry grant, adopted into its state directory (ADR-93,
//! Q-INCARNATION-REUSE): the one function the daemon and the simulation share,
//! so what the simulation judges is what ships.
//!
//! The registry half is `constellation_store_s3::mount`; this is the glue
//! with the state directory ([`Meta`]):
//!
//! - the directory's nonces go to the registry, and the registry's record is
//!   compared with them before anything is written;
//! - a directory **behind** the record (a restored copy, or a second process
//!   of the node id) is refused whole, with or without unshipped work: the
//!   directory that mounted since may hold rows it answered that are in no log
//!   and that only it can ship. Mounted, the copy would resume the node's
//!   delegated generations (a sticky or designated one is honoured from disk)
//!   and answer other rows at the stream positions those rows have.

use constellation_meta::{Meta, INC_LIMIT, INO_BLOCK_SIZE, INO_PREFIX_SHIFT, INO_RESERVE};
use constellation_store_s3::mount::{
    adopt_mount, check_mount, reassert_mount, Backend, LocalNonces, MountGrant, MountHooks,
    MountParams, MountRecord, RecordNotes,
};
use constellation_store_s3::StoreError;
use object_store::ObjectStore;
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

fn local(what: &'static str) -> impl Fn(constellation_meta::MetaError) -> StoreError {
    move |e| StoreError::LocalState(format!("{what}: {e}"))
}

/// Run `f` with the hooks through which `meta` takes part in the registry's
/// protocol.
async fn with_hooks<T>(
    meta: &Meta,
    f: impl AsyncFnOnce(&MountHooks<'_>) -> Result<T, StoreError>,
) -> Result<T, StoreError> {
    f(&MountHooks {
        known: &|| {
            let (confirmed, pending) = meta.mount_nonces().map_err(local("the mount nonces"))?;
            let recent = meta
                .recent_mount_nonces()
                .map_err(local("the mount nonces"))?;
            Ok(LocalNonces {
                confirmed,
                pending,
                recent,
            })
        },
        work: &|| {
            Ok(meta
                .unshipped_work()
                .map_err(local("looking for unshipped work"))?
                .unwrap_or_else(|| "no unshipped work".into()))
        },
        notes: RecordNotes {
            holds: &|nonce| {
                meta.note_mount_holds(nonce)
                    .map_err(local("noting the registry's nonce"))
            },
            will_write: &|nonce| {
                meta.note_mount_write(nonce)
                    .map_err(local("noting the registry write"))
            },
            lost: &|nonce| {
                meta.note_mount_lost(nonce)
                    .map_err(local("noting the refused registry write"))
            },
        },
    })
    .await
}

/// Whether `meta` is the state directory that `node`'s record is of, before
/// anything is done for the bucket's sake in either of them: another file system's
/// store has the same node ids, and a mount rebuilds from the bucket's log, settles
/// a leave and retires an old id by what it finds. Only reads.
///
/// # Errors
/// The refusals of [`adopt_in_registry`], and a failed read.
pub async fn check_in_registry(
    store: &dyn ObjectStore,
    meta: &Meta,
    node: u64,
) -> Result<(), StoreError> {
    let incarnation = meta
        .local_incarnation()
        .map_err(local("the incarnation counter"))?;
    with_hooks(meta, async |hooks| {
        check_mount(store, node, incarnation, hooks).await
    })
    .await
}

/// Take this mount's incarnation and ino range from the registry and adopt
/// them into `meta`, before anything is minted. See the module notes.
///
/// # Errors
/// What `constellation_store_s3::mount::adopt_mount` refuses
/// ([`StoreError::IncarnationExhausted`], [`StoreError::InoSpaceExhausted`],
/// [`StoreError::NoConditionalUpdate`]); [`StoreError::StateDirBehind`],
/// [`StoreError::StateDirNeverMounted`] and
/// [`StoreError::MountRecordWentBack`] when the record is not this
/// directory's, whatever it holds (nothing is written, in the bucket or in the
/// directory); [`StoreError::LocalState`] when the directory cannot record the
/// grant.
pub async fn adopt_in_registry(
    store: Arc<dyn ObjectStore>,
    meta: &Meta,
    node: u64,
    backend: Backend,
) -> Result<MountGrant, StoreError> {
    let params = mount_params(meta, backend)?;
    let grant = with_hooks(meta, async |hooks| {
        adopt_mount(store, node, &params, hooks).await
    })
    .await?;
    meta.adopt_mount(grant.incarnation, grant.ino_lo, grant.ino_hi, &grant.nonce)
        .map_err(local("adopting the grant"))?;
    Ok(grant)
}

/// The operator's repair of a record that went back or vanished while `meta`
/// is the node's newest directory, which the operator vouches for
/// (`constellation_store_s3::mount::reassert_mount`).
///
/// # Errors
/// [`StoreError::NothingToReassert`] in every other case, and what the
/// registry's write returns.
pub async fn reassert_in_registry(
    store: Arc<dyn ObjectStore>,
    meta: &Meta,
    node: u64,
    backend: Backend,
) -> Result<MountRecord, StoreError> {
    let params = mount_params(meta, backend)?;
    let hwm = meta
        .ino_reserved_hi()
        .map_err(local("the ino range"))?
        .unwrap_or(0);
    with_hooks(meta, async |hooks| {
        reassert_mount(store, node, &params, hwm, hooks).await
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use constellation_meta::MetaStore;
    use object_store::memory::InMemory;
    use replicix_objcas::{Lease, LeaseMode, LeaseStore};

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
            matches!(err, Err(StoreError::StateDirBehind { node: 1, .. })),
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

    /// The registry's record of node 1.
    async fn record(store: &Arc<dyn ObjectStore>) -> constellation_store_s3::mount::MountRecord {
        replicix_objcas::control::get_json(store.as_ref(), &record_key())
            .await
            .unwrap()
            .expect("a record")
            .0
    }

    fn record_key() -> object_store::path::Path {
        object_store::path::Path::from("mounts/0000000000000001.json")
    }

    /// Put `rec` as node 1's record, whatever is there.
    async fn put_record(
        store: &Arc<dyn ObjectStore>,
        rec: &constellation_store_s3::mount::MountRecord,
    ) {
        let body = serde_json::to_vec(rec).unwrap();
        object_store::ObjectStoreExt::put(store.as_ref(), &record_key(), body.into())
            .await
            .unwrap();
    }

    fn refused(r: &Result<MountGrant, StoreError>) -> bool {
        matches!(r, Err(StoreError::StateDirBehind { node: 1, .. }))
    }

    /// The same directory with nothing unshipped is refused too, and the
    /// refusal says what to do. A directory that wrote the record last is
    /// never refused, work or not (an ordinary restart), before the copy's
    /// attempt and after it. Red before: the copy mounted, and the original
    /// was refused from then on.
    #[tokio::test]
    async fn a_restored_directory_without_work_is_refused_and_a_current_one_never() {
        let store = store();
        let live = meta(1);
        mount(&store, &live).await.unwrap();
        let copy = live.fork_for_tests().unwrap();
        assert_eq!(copy.unshipped_work().unwrap(), None, "premise: no work");
        // An ordinary restart with queued work: the record is its own.
        live.create(ROOT, "queued", 0o644, 0, 0).unwrap();
        mount(&store, &live).await.unwrap();
        assert!(live.unshipped_work().unwrap().is_some(), "premise: work");
        let before = record(&store).await;
        let err = mount(&store, &copy).await;
        assert!(refused(&err), "{err:?}");
        let text = err.unwrap_err().to_string();
        for part in [
            "no unshipped work",
            "newer",
            "incarnation 2, written 20",
            "this directory: incarnation 1",
            "--state-dir",
            "leave <target> --node-id 1",
            "operations/stuck-changes.md",
        ] {
            assert!(text.contains(part), "`{part}` is not in: {text}");
        }
        assert_eq!(record(&store).await, before, "the registry is untouched");
        let g = mount(&store, &live).await.unwrap();
        assert_eq!(g.incarnation, 3);
    }

    /// A directory that holds a node id and no nonce, beside a record of that
    /// id: a copy taken before the node's first mount. Every write of the
    /// record is noted, synced, in the directory that makes it, so whoever
    /// wrote this one is another directory. Red before: a directory with no
    /// nonce and no incarnation passed as new.
    #[tokio::test]
    async fn a_copy_from_before_the_first_mount_is_refused() {
        let store = store();
        let live = meta(1);
        let copy = live.fork_for_tests().unwrap();
        mount(&store, &live).await.unwrap();
        assert_eq!(copy.mount_nonces().unwrap(), (None, vec![]), "premise");
        let err = mount(&store, &copy).await;
        assert!(
            matches!(err, Err(StoreError::StateDirNeverMounted { node: 1, .. })),
            "{err:?}"
        );
        let text = err.unwrap_err().to_string();
        assert!(text.contains("never mounted"), "{text}");
        assert!(!text.contains("abandon"), "{text}");
        assert!(!text.contains("stuck-changes"), "{text}");
        mount(&store, &live).await.unwrap();
    }

    /// The legitimate first mounts: an id claimed and never mounted has no
    /// record; a first mount whose write landed unseen, or never landed, left
    /// its nonce in the directory.
    #[tokio::test]
    async fn an_interrupted_first_mount_goes_on() {
        use constellation_store_s3::faulty::{Calls, Fault, FaultyStore, OpKind};
        for fault in [Fault::AppliedThenTimeout, Fault::Status(503)] {
            let faulty = FaultyStore::new();
            let store: Arc<dyn ObjectStore> = faulty.clone();
            let m = meta(1);
            faulty.script(OpKind::Put, "mounts/0", Calls::Every, fault);
            fail_reads_after_the_first(&faulty);
            assert!(mount(&store, &m).await.is_err(), "premise, {fault:?}");
            faulty.clear();
            mount(&store, &m).await.unwrap();
        }
    }

    /// A write whose reply never came stays this directory's however many
    /// attempts fail after it: the version it names is still the record's, so
    /// it can land after all of them. Red before: the 1025th attempt dropped
    /// its nonce, and the true directory was refused.
    #[tokio::test]
    async fn a_write_that_lands_after_a_thousand_failed_ones_is_still_ours() {
        use constellation_store_s3::faulty::{Calls, Fault, FaultyStore, OpKind};
        let faulty = FaultyStore::new();
        let store: Arc<dyn ObjectStore> = faulty.clone();
        let m = meta(1);
        mount(&store, &m).await.unwrap();
        faulty.script(OpKind::Put, "mounts/0", Calls::Every, Fault::Timeout);
        assert!(mount(&store, &m).await.is_err(), "premise: in doubt");
        let first = m.mount_nonces().unwrap().1[0].clone();
        for _ in 0..1100 {
            assert!(mount(&store, &m).await.is_err());
        }
        faulty.clear();
        let mut late = record(&store).await;
        late.incarnation += 1;
        late.ino_hwm += INO_RESERVE;
        late.nonce = first;
        put_record(&store, &late).await;
        let g = mount(&store, &m).await.expect("the write is its own");
        assert_eq!(g.incarnation, late.incarnation + 1);
        assert_eq!(m.mount_nonces().unwrap(), (Some(g.nonce), vec![]));
    }

    /// The refusal comes before the limits of the node id: a copy whose node
    /// ran out of incarnations is not re-enrolled (which would retire the id
    /// the original's rows are under).
    #[tokio::test]
    async fn a_copy_behind_a_record_at_its_limit_is_refused_not_re_enrolled() {
        let store = store();
        let live = meta(1);
        mount(&store, &live).await.unwrap();
        let copy = live.fork_for_tests().unwrap();
        mount(&store, &live).await.unwrap();
        let mut at_limit = record(&store).await;
        at_limit.incarnation = INC_LIMIT;
        put_record(&store, &at_limit).await;
        let err = mount(&store, &copy).await;
        assert!(refused(&err), "{err:?}");
        let err = mount(&store, &live).await;
        assert!(
            matches!(err, Err(StoreError::IncarnationExhausted { node: 1 })),
            "the original is judged by the limit: {err:?}"
        );
    }

    /// A record that is gone, or went back to an earlier write of this
    /// directory, proves nothing about which directory ran last: refused with
    /// an error of its own, and nothing is written. The operator who knows
    /// that no newer directory exists has the record written again, and the
    /// directory, its queued work with it, mounts.
    #[tokio::test]
    async fn a_directory_whose_record_went_back_is_refused_until_it_is_repaired() {
        for gone in [true, false] {
            let store = store();
            let m = meta(1);
            mount(&store, &m).await.unwrap();
            let old = record(&store).await;
            mount(&store, &m).await.unwrap();
            m.create(ROOT, "queued", 0o644, 0, 0).unwrap();
            let refused = reassert_in_registry(store.clone(), &m, 1, Backend::Conditional).await;
            assert!(
                matches!(refused, Err(StoreError::NothingToReassert { node: 1, .. })),
                "{refused:?}"
            );
            if gone {
                object_store::ObjectStoreExt::delete(store.as_ref(), &record_key())
                    .await
                    .unwrap();
            } else {
                put_record(&store, &old).await;
            }
            let nonces = m.mount_nonces().unwrap();
            let err = mount(&store, &m).await;
            assert!(
                matches!(err, Err(StoreError::MountRecordWentBack { node: 1, .. })),
                "{err:?}"
            );
            assert_eq!(m.mount_nonces().unwrap(), nonces, "nothing was noted");
            let hi = m.ino_reserved_hi().unwrap().unwrap();
            let rec = reassert_in_registry(store.clone(), &m, 1, Backend::Conditional)
                .await
                .unwrap();
            assert_eq!((rec.incarnation, rec.ino_hwm), (2, hi));
            let g = mount(&store, &m).await.unwrap();
            assert_eq!(g.incarnation, 3);
            assert!(g.ino_lo >= hi);
            assert!(m.unshipped_work().unwrap().is_some(), "the work is kept");
        }
    }

    /// The local directory backend: the machine loses power, and the bucket,
    /// which is on it, loses a record that was renamed into place and not
    /// synced. (A PUT that succeeded is synced: the engine's store sees to
    /// it.) The true directory mounts whether the unsynced write was made by
    /// the attempt before, or read by one whose own write failed. Red when a
    /// read confirms the record's nonce there.
    #[tokio::test]
    async fn a_local_bucket_that_loses_an_unsynced_record_never_refuses_the_true_directory() {
        use constellation_store_s3::faulty::{Calls, Fault, FaultyStore, OpKind};
        for read_again in [false, true] {
            let faulty = FaultyStore::new();
            let store: Arc<dyn ObjectStore> = faulty.clone();
            let m = meta(1);
            let go = || adopt_in_registry(store.clone(), &m, 1, Backend::LocalFile);
            go().await.unwrap();
            let synced = record(&store).await;
            faulty.script(
                OpKind::Put,
                "mounts/0",
                Calls::Nth(1),
                Fault::AppliedThen(500),
            );
            assert!(go().await.is_err(), "renamed, not synced: in doubt");
            assert_ne!(record(&store).await, synced, "premise: it reads as there");
            faulty.clear();
            if read_again {
                faulty.script(OpKind::Put, "mounts/0", Calls::Every, Fault::Status(500));
                assert!(go().await.is_err());
                faulty.clear();
            }
            put_record(&store, &synced).await;
            go().await
                .unwrap_or_else(|e| panic!("read again {read_again}: {e}"));
        }
    }

    /// The registry half of a range extension and its local half, as a
    /// running mount's extender does them.
    async fn extend(
        store: &Arc<dyn ObjectStore>,
        m: &Meta,
        incarnation: u32,
    ) -> Result<(), StoreError> {
        let local = |e: constellation_meta::MetaError| StoreError::LocalState(e.to_string());
        let hi = m.ino_reserved_hi().unwrap().unwrap();
        let (hi, nonce) = constellation_store_s3::mount::extend_ino_reserve(
            store.clone(),
            1,
            Backend::Conditional,
            incarnation,
            hi,
            hi + 1,
            INO_RESERVE,
            1u64 << INO_PREFIX_SHIFT,
            &RecordNotes {
                holds: &|n: &str| m.note_mount_holds(n).map_err(local),
                will_write: &|n: &str| m.note_mount_write(n).map_err(local),
                lost: &|n: &str| m.note_mount_lost(n).map_err(local),
            },
        )
        .await?;
        m.extend_ino_reserve(hi, &nonce).map_err(local)
    }

    /// The directory that ran last is never refused: the process dies, or the
    /// machine loses power (every commit not synced is gone), at each step of
    /// a mount and of a range extension, with and without queued work, twice
    /// in a row. The steps: the nonce noted and the PUT never landed; the PUT
    /// landed and its reply (and the read-back) lost, so nothing was adopted;
    /// the reply lost but read back; the step complete. (A death between the
    /// adoption's commit and its sync leaves what one before the commit, or
    /// one after the sync, leaves.) Red without the sync of the note before
    /// the PUT.
    #[tokio::test]
    async fn a_directory_that_died_at_any_step_of_a_write_is_never_refused() {
        use constellation_store_s3::faulty::{Calls, Fault, FaultyStore, OpKind};
        #[derive(Clone, Copy, Debug, PartialEq)]
        enum Step {
            NotLanded,
            LandedUnseen,
            LandedReadBack,
            Complete,
        }
        let mut cells = 0;
        for step in [
            Step::NotLanded,
            Step::LandedUnseen,
            Step::LandedReadBack,
            Step::Complete,
        ] {
            for (extension, power, work) in (0..8).map(|b| (b & 1 != 0, b & 2 != 0, b & 4 != 0)) {
                let cell = format!("{step:?} extension {extension} power {power} work {work}");
                let faulty = FaultyStore::new();
                let store: Arc<dyn ObjectStore> = faulty.clone();
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("meta.db");
                let mut m = Meta::open(&path).unwrap();
                m.set_node_prefix(1).unwrap();
                m.arm_power_loss_for_tests().unwrap();
                let mut g = mount(&store, &m).await.unwrap();
                if work {
                    m.create(ROOT, "queued", 0o644, 0, 0).unwrap();
                    m.sync().unwrap();
                }
                for round in 0..2 {
                    let before = record(&store).await;
                    match step {
                        Step::NotLanded => {
                            faulty.script(OpKind::Put, "mounts/0", Calls::Every, Fault::Status(503))
                        }
                        Step::LandedUnseen | Step::LandedReadBack => faulty.script(
                            OpKind::Put,
                            "mounts/0",
                            Calls::Nth(1),
                            Fault::AppliedThenTimeout,
                        ),
                        Step::Complete => {}
                    }
                    if step == Step::LandedUnseen {
                        fail_reads_after_the_first(&faulty);
                    }
                    let done = if extension {
                        extend(&store, &m, g.incarnation).await
                    } else {
                        mount(&store, &m).await.map(|_| ())
                    };
                    faulty.clear();
                    assert_eq!(
                        done.is_ok(),
                        matches!(step, Step::LandedReadBack | Step::Complete),
                        "premise, {cell}: {done:?}"
                    );
                    assert_eq!(
                        record(&store).await != before,
                        step != Step::NotLanded,
                        "premise, {cell}: whether the write landed"
                    );
                    if power {
                        m.drop_losing_unsynced_for_tests();
                    } else {
                        drop(m);
                    }
                    m = Meta::open(&path).unwrap();
                    m.arm_power_loss_for_tests().unwrap();
                    assert_eq!(m.unshipped_work().unwrap().is_some(), work, "{cell}");
                    g = mount(&store, &m)
                        .await
                        .unwrap_or_else(|e| panic!("{cell}, round {round}: {e}"));
                    cells += 1;
                }
            }
        }
        assert_eq!(cells, 64);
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
        with_hooks(&m, async |hooks| {
            adopt_mount(store.clone(), 1, &params, hooks).await
        })
        .await
        .unwrap();
        assert!(!m.mount_nonces().unwrap().1.is_empty(), "premise: pending");
        mount(&store, &m).await.unwrap();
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
        assert_eq!(m.local_incarnation().unwrap(), g.incarnation);
    }

    /// MUST (a long brownout): one write lands behind a lost reply and an
    /// unreadable record, then the PUT is refused for more than 1024
    /// attempts. The store recovers and the current directory, with its
    /// queued work, is not refused. (Red when the pending set was bounded and
    /// a read did not confirm the landed nonce.)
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
        mount(&store, &m)
            .await
            .expect("a current directory with work is not refused");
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
        mount(&store, &live).await.unwrap();
        // The backup is restored: the record is the live node's later write.
        let err = mount(&store, &backup).await;
        assert!(
            matches!(err, Err(StoreError::StateDirBehind { node: 1, .. })),
            "the backup is behind, {err:?}"
        );
    }

    /// A refused copy leaves the lease that names its node alone, and seals
    /// nothing in itself: the original goes on under its epoch.
    #[tokio::test]
    async fn a_refused_copy_of_the_holder_touches_no_lease_and_seals_nothing() {
        let store = store();
        let leases = LeaseStore::new(store.clone(), "p0", LeaseMode::Cas);
        leases
            .try_create(&Lease::granted("p0", 1, 7, 60_000))
            .await
            .unwrap();
        let live = meta(1);
        mount(&store, &live).await.unwrap();
        let copy = live.fork_for_tests().unwrap();
        mount(&store, &live).await.unwrap();
        let before = leases.get().await.unwrap().unwrap().0;
        let err = mount(&store, &copy).await;
        assert!(refused(&err), "{err:?}");
        assert_eq!(leases.get().await.unwrap().unwrap().0, before);
        assert_eq!(copy.backup_sealed_epoch().unwrap(), 0);
        assert_eq!(live.backup_sealed_epoch().unwrap(), 0);
    }
}
