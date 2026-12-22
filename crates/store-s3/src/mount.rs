//! Mount records (Q-INCARNATION-REUSE): the registry half of a node's
//! incarnation and ino reservation.
//!
//! A node's incarnation and the inos it hands out were once remembered by
//! its state directory alone. A directory restored from an older copy (a
//! backup, a snapshot, a volume that failed over to a lagging replica)
//! repeated an incarnation an earlier process of the same node id had
//! already minted request ids, op ids and lock grant ids under, and handed
//! out inos that process had already used.
//!
//! `mounts/<node:016x>.json` closes that. At every mount the node reads the
//! record and replaces it, by a conditional PUT, with one whose incarnation
//! is above both the record's and its own state directory's, and whose
//! `ino_hwm` reserves a fresh range above both. The PUT lands **before**
//! anything is minted under the new values, and a conditional PUT is
//! linearizable, so each mount sees every earlier mount's record: whatever
//! a lost process minted came from a version of this record the winner of
//! the next version has read. What cannot be covered here is two live
//! processes of one node id, and a process resumed from a memory snapshot:
//! neither mounts (an identity lease would cover them, ADR-93).
//!
//! Every write of the record carries a nonce the state directory persists
//! **before** the PUT and keeps after it ([`LocalNonces`]). A directory whose
//! last nonce is not the record's was left behind by a later writer: a restore
//! (or a second live process), which the caller may refuse
//! ([`MountHooks::restored`]) before anything is written. So was one with no
//! nonce at all beside a record: whoever wrote it noted its nonce elsewhere,
//! and an id that never mounted has no record. A directory that
//! died between the PUT and its own write holds the record's nonce as
//! *pending*, so its own crash is not mistaken for a restore. What no nonce
//! can show is a copy taken after the record's last write, with the process
//! that ran after it gone: the residual of ADR-93.
//!
//! TODO(option D, ADR-93): a node-identity lease on this record, renewed by
//! compare-and-swap, fenced before any mint, and a mount that waits a lease
//! term. It closes the two-live-copies and memory-snapshot cases, and is the
//! same mechanism the doubtfence admission fence needs (its P4b).

use crate::error::StoreError;
use object_store::{ObjectStore, PutMode, UpdateVersion};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

fn mount_key(node: u64) -> object_store::path::Path {
    object_store::path::Path::from(format!("mounts/{node:016x}.json"))
}

/// The registry's record of a node id's mounts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MountRecord {
    /// The incarnation of the latest mount of this node id.
    pub incarnation: u32,
    /// The ino counter below which this node id may have handed out inos:
    /// every range any mount drew from lies below it.
    pub ino_hwm: u64,
    /// Unique to the writing process and write: lets a PUT whose answer was
    /// lost be recognised as our own.
    pub nonce: String,
    pub updated_unix: i64,
}

/// The nonces of the record writes a state directory made, as it holds them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LocalNonces {
    /// The nonce of the last record write the directory saw land.
    pub confirmed: Option<String>,
    /// The nonces of the writes it began and has not confirmed, oldest
    /// first: persisted before each PUT, so a PUT that landed and was not
    /// confirmed (a crash, a lost reply) is still recognised. Every write
    /// has a nonce of its own, so a later attempt never hides an earlier one
    /// and a nonce names one write.
    pub pending: Vec<String>,
}

impl LocalNonces {
    fn owns(&self, nonce: &str) -> bool {
        self.confirmed.as_deref() == Some(nonce) || self.pending.iter().any(|n| n == nonce)
    }
}

/// What a state directory is told about the registry record, as the mount
/// reads and writes it.
pub struct RecordNotes<'a> {
    /// A successful read showed the record holding this nonce: if it is one
    /// the directory noted and has not confirmed, that write landed, and the
    /// directory confirms it at once (so that no later failure can lose it).
    pub holds: &'a (dyn Fn(&str) -> Result<(), StoreError> + Sync),
    /// The write about to be sent carries this nonce, which the directory
    /// must have on stable storage before this returns. **Every** PUT attempt,
    /// a retry after a lost race included, has a nonce of its own.
    pub will_write: &'a (dyn Fn(&str) -> Result<(), StoreError> + Sync),
}

/// What a mount's state directory does for the registry.
pub struct MountHooks<'a> {
    /// The directory's nonces, read before anything is written.
    pub known: LocalNonces,
    /// Called, before any write, when the record is not one this directory
    /// wrote (it was restored from a copy, or another process mounted the
    /// node id since): the caller refuses by returning an error, and nothing
    /// is written.
    pub restored: &'a (dyn Fn() -> Result<(), StoreError> + Sync),
    /// The record's reads and writes, as the directory must hear of them.
    pub notes: RecordNotes<'a>,
}

/// What a mount brings to [`adopt_mount`]: its state directory's half, and
/// the numeric bounds of the embedding (the caller's, so that this crate
/// does not duplicate the meta crate's constants).
#[derive(Debug, Clone, Copy)]
pub struct MountParams {
    /// The state directory's own incarnation counter (0: none yet).
    pub local_incarnation: u32,
    /// The state directory's own ino counter.
    pub local_next_ino: u64,
    /// The highest incarnation a node id may reach.
    pub inc_limit: u32,
    /// Ranges are aligned to this many inos (the ino block size).
    pub ino_align: u64,
    /// The size of the range one mount, or one extension, reserves.
    pub ino_reserve: u64,
    /// Exclusive top of a node's ino counter (`1 << 40`).
    pub ino_space: u64,
    /// What the store can arbitrate.
    pub backend: Backend,
}

/// What a mount may mint under: an incarnation, and inos in `[ino_lo, ino_hi)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MountGrant {
    pub incarnation: u32,
    pub ino_lo: u64,
    pub ino_hi: u64,
    /// The record's last write is not one this directory made or began: it
    /// is older than a process that ran under this node id (a restored copy,
    /// or a second process of the node id). The caller's
    /// [`MountHooks::restored`] has judged it before the grant.
    pub state_behind: bool,
    /// The nonce the record now carries: the directory adopts it with the
    /// grant.
    pub nonce: String,
    /// The grant is within [`NEAR_LIMIT_DIVISOR`]'s share of the end of the
    /// incarnations or of the ino space: a node with nothing unshipped
    /// re-enrolls now, while it can, rather than at the limit, where a
    /// directory holding unshipped work could not.
    pub near_limit: bool,
}

/// A grant is "near the limit" in the last `1 / NEAR_LIMIT_DIVISOR` of the
/// incarnations or of the ino space (about 6 %: a quarter million mounts of
/// a node id, at the incarnation limit's width).
pub const NEAR_LIMIT_DIVISOR: u64 = 16;

fn now_unix() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn version_of(meta: &object_store::ObjectMeta) -> UpdateVersion {
    UpdateVersion {
        e_tag: meta.e_tag.clone(),
        version: meta.version.clone(),
    }
}

async fn read_record(
    store: &dyn ObjectStore,
    node: u64,
) -> Result<Option<(MountRecord, UpdateVersion)>, StoreError> {
    Ok(
        replicix_objcas::control::get_json::<MountRecord>(store, &mount_key(node))
            .await?
            .map(|(r, m)| (r, version_of(&m))),
    )
}

/// How a mount's registry writes are made.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Backend {
    /// A store that must enforce conditional updates (`If-Match`): S3 and
    /// compatible. A write that cannot be made conditional fails the mount.
    Conditional,
    /// The engine's local file backend: one machine, no conditional update,
    /// and no lease either. Records are written unconditionally; two
    /// processes of one node id on it are not arbitrated (ADR-93).
    LocalFile,
}

/// One conditional write of `next` over `expected` (`None`: create).
/// `Ok(true)`: the record now holds `next` (a lost reply included).
async fn write_record(
    store: &dyn ObjectStore,
    node: u64,
    backend: Backend,
    expected: Option<UpdateVersion>,
    next: &MountRecord,
) -> Result<bool, StoreError> {
    let expected_update = expected.is_some();
    let mode = match expected {
        Some(v) => PutMode::Update(v),
        None => PutMode::Create,
    };
    let body: bytes::Bytes = serde_json::to_vec(next)?.into();
    match replicix_objcas::cas::put_conditional(
        store,
        &mount_key(node),
        body.clone(),
        mode,
        replicix_objcas::cas::Verify::Body,
    )
    .await
    {
        Ok(replicix_objcas::cas::CasPut::Won(_)) => Ok(true),
        Ok(replicix_objcas::cas::CasPut::Lost | replicix_objcas::cas::CasPut::Missing) => Ok(false),
        Err(object_store::Error::NotImplemented { .. })
            if expected_update && backend == Backend::LocalFile =>
        {
            object_store::ObjectStoreExt::put(store, &mount_key(node), body.into()).await?;
            Ok(true)
        }
        Err(object_store::Error::NotImplemented { .. }) => {
            Err(StoreError::NoConditionalUpdate { node })
        }
        // A reply that never came (a 5xx, a timeout): the write may have
        // landed. If the record is ours it is our write, and if it is not,
        // either ours never landed or another mount replaced it; the mount
        // fails either way and starts over from a fresh read, which burns
        // at most one incarnation.
        Err(e) => match read_record(store, node).await {
            Ok(Some((now, _))) if now == *next => Ok(true),
            _ => Err(e.into()),
        },
    }
}

/// Whether `store` enforces `If-Match`: a conditional update over a version
/// that is not the object's must be refused. A store that accepts it
/// arbitrates nothing, and a mount record on it protects nothing, so the
/// mount fails closed. Leaves nothing behind.
///
/// # Errors
/// [`StoreError::NoConditionalUpdate`] when the update is accepted (or the
/// store has no conditional update).
pub async fn probe_conditional_update(
    store: &dyn ObjectStore,
    node: u64,
) -> Result<(), StoreError> {
    let key = object_store::path::Path::from(format!(
        "mount-probes/{node:016x}-{}.json",
        uuid::Uuid::new_v4()
    ));
    let first: bytes::Bytes = b"{}".to_vec().into();
    let second: bytes::Bytes = b"{\"probe\":true}".to_vec().into();
    object_store::ObjectStoreExt::put(store, &key, first.into()).await?;
    let bogus = UpdateVersion {
        e_tag: Some("\"no-such-version\"".to_string()),
        version: None,
    };
    let outcome = replicix_objcas::cas::put_conditional(
        store,
        &key,
        second,
        PutMode::Update(bogus),
        replicix_objcas::cas::Verify::Caller,
    )
    .await;
    // Best effort: a probe object left behind is harmless (never read).
    if let Err(e) = object_store::ObjectStoreExt::delete(store, &key).await {
        tracing::warn!(error = %e, "removing the conditional-update probe object failed");
    }
    match outcome {
        Ok(replicix_objcas::cas::CasPut::Lost | replicix_objcas::cas::CasPut::Missing) => Ok(()),
        Ok(replicix_objcas::cas::CasPut::Won(_))
        | Err(object_store::Error::NotImplemented { .. }) => {
            Err(StoreError::NoConditionalUpdate { node })
        }
        Err(e) => Err(e.into()),
    }
}

/// Round `n` up to a multiple of `align`.
fn align_up(n: u64, align: u64) -> Option<u64> {
    n.div_ceil(align).checked_mul(align)
}

/// Take this mount's incarnation and ino range from the registry:
/// `incarnation = max(record, local) + 1`, and a range of `ino_reserve`
/// above `max(record.ino_hwm, local_next_ino)`, written to the record before
/// it is returned. Retries a lost race (another adopter of the same node id)
/// from a fresh read.
///
/// A record whose nonce this directory neither wrote nor began to write
/// ([`MountHooks::known`]) is a directory left behind: `hooks.restored` is
/// asked before anything is written, and may refuse.
///
/// # Errors
/// [`StoreError::IncarnationExhausted`] when the new incarnation would pass
/// `inc_limit`: nothing is written and nothing may be minted; the node
/// re-enrolls under a new id. [`StoreError::InoSpaceExhausted`] likewise for
/// the ino space. [`StoreError::NoConditionalUpdate`] when the store does not
/// enforce `If-Match` (and is not the local file backend).
/// [`StoreError::CasConflict`] when the record kept moving past the retry
/// budget. Whatever `hooks` return.
pub async fn adopt_mount(
    store: Arc<dyn ObjectStore>,
    node: u64,
    p: &MountParams,
    hooks: &MountHooks<'_>,
) -> Result<MountGrant, StoreError> {
    if p.backend == Backend::Conditional {
        probe_conditional_update(store.as_ref(), node).await?;
    }
    // The directory's nonces, with the ones this call notes.
    let mut known = hooks.known.clone();
    for _ in 0..replicix_objcas::cas::busy_retries().max(1) {
        let current = read_record(store.as_ref(), node).await?;
        if let Some((r, _)) = &current {
            (hooks.notes.holds)(&r.nonce)?;
        }
        let (rec_inc, rec_hwm, expected) = match &current {
            Some((r, v)) => (r.incarnation, r.ino_hwm, Some(v.clone())),
            None => (0, 0, None),
        };
        // Every write of the record is noted, synced, in the directory that
        // makes it, before it is sent. So a record with a nonce this
        // directory does not hold is another directory's write, and that
        // includes a directory with no nonce at all: a node id that was
        // claimed and never mounted (an interrupted registration, a
        // re-enrollment) has no record. A record that is gone, when the
        // directory remembers one, is a registry that is not the one it
        // belonged to.
        let state_behind = match &current {
            Some((r, _)) => !known.owns(&r.nonce),
            None => known.confirmed.is_some(),
        };
        if state_behind {
            (hooks.restored)()?;
        }
        let incarnation = rec_inc
            .max(p.local_incarnation)
            .checked_add(1)
            .filter(|i| *i <= p.inc_limit)
            .ok_or(StoreError::IncarnationExhausted { node })?;
        let ino_lo = align_up(rec_hwm.max(p.local_next_ino), p.ino_align)
            .ok_or(StoreError::InoSpaceExhausted { node })?;
        let ino_hi = ino_lo
            .checked_add(p.ino_reserve)
            .filter(|hi| *hi <= p.ino_space)
            .ok_or(StoreError::InoSpaceExhausted { node })?;
        // A nonce for this attempt alone: a retry after a lost race is a new
        // write, and a landed nonce names one write.
        let nonce = uuid::Uuid::new_v4().to_string();
        (hooks.notes.will_write)(&nonce)?;
        known.pending.push(nonce.clone());
        let next = MountRecord {
            incarnation,
            ino_hwm: ino_hi,
            nonce: nonce.clone(),
            updated_unix: now_unix(),
        };
        if write_record(store.as_ref(), node, p.backend, expected, &next).await? {
            let near_limit = u64::from(incarnation)
                > u64::from(p.inc_limit) - u64::from(p.inc_limit) / NEAR_LIMIT_DIVISOR
                || ino_hi > p.ino_space - p.ino_space / NEAR_LIMIT_DIVISOR;
            return Ok(MountGrant {
                incarnation,
                ino_lo,
                ino_hi,
                state_behind,
                nonce,
                near_limit,
            });
        }
    }
    Err(StoreError::CasConflict)
}

/// Reserve more inos for the mount running under `incarnation`, whose range
/// ends at `current_hi`: `ino_reserve` of them, or up to `wanted_hi` if that
/// is more (a clone of a large tree draws many blocks at once). Returns the
/// new top and the nonce the record holds at that top (the caller confirms
/// that one: another extension may have written the record meanwhile, and
/// then the nonce this call generated is not in it).
/// A record already above `current_hi` and at `wanted_hi` (our own earlier
/// extension, whose reply was lost) is adopted as it is: a range recorded and
/// not used is harmless.
///
/// `notes` hears of every read of the record and of every write about to be
/// sent, each attempt with a nonce of its own ([`RecordNotes`]).
///
/// # Errors
/// [`StoreError::MountSuperseded`] when the record's incarnation is not
/// `incarnation`: another process mounted this node id, and this one must
/// not draw more inos.
#[allow(clippy::too_many_arguments)] // one request: the mount, the range, the bounds, the hook
pub async fn extend_ino_reserve(
    store: Arc<dyn ObjectStore>,
    node: u64,
    backend: Backend,
    incarnation: u32,
    current_hi: u64,
    wanted_hi: u64,
    ino_reserve: u64,
    ino_space: u64,
    notes: &RecordNotes<'_>,
) -> Result<(u64, String), StoreError> {
    for _ in 0..replicix_objcas::cas::busy_retries().max(1) {
        let Some((rec, version)) = read_record(store.as_ref(), node).await? else {
            return Err(StoreError::MountSuperseded { node });
        };
        if rec.incarnation != incarnation || rec.ino_hwm < current_hi {
            return Err(StoreError::MountSuperseded { node });
        }
        (notes.holds)(&rec.nonce)?;
        if rec.ino_hwm > current_hi && rec.ino_hwm >= wanted_hi {
            return Ok((rec.ino_hwm, rec.nonce));
        }
        let new_hi = rec
            .ino_hwm
            .checked_add(ino_reserve)
            .map(|hi| hi.max(wanted_hi))
            .filter(|hi| *hi <= ino_space)
            .ok_or(StoreError::InoSpaceExhausted { node })?;
        let nonce = uuid::Uuid::new_v4().to_string();
        (notes.will_write)(&nonce)?;
        let next = MountRecord {
            incarnation,
            ino_hwm: new_hi,
            nonce: nonce.clone(),
            updated_unix: now_unix(),
        };
        if write_record(store.as_ref(), node, backend, Some(version), &next).await? {
            return Ok((new_hi, nonce));
        }
    }
    Err(StoreError::CasConflict)
}

/// The ino extension of a running mount ([`extend_ino_reserve`]) as a plain
/// blocking call: `meta` asks for it on the thread that needs the inos, from
/// inside or outside the runtime, so the future runs on a thread of its own.
pub fn blocking_extender(
    store: Arc<dyn ObjectStore>,
    node: u64,
    backend: Backend,
    incarnation: u32,
    ino_reserve: u64,
    ino_space: u64,
    handle: tokio::runtime::Handle,
) -> impl Fn(u64, u64, &RecordNotes<'_>) -> Result<(u64, String), StoreError> + Send + Sync + 'static
{
    // The plain-PUT backend has no compare-and-swap to order concurrent
    // writes: two extensions could land in the opposite order to the one
    // their nonces were noted in, leaving the record with a nonce the
    // directory has already dropped. They run one at a time there.
    let serial = std::sync::Mutex::new(());
    move |current_hi, wanted_hi, notes| {
        let _one_at_a_time = (backend == Backend::LocalFile)
            .then(|| serial.lock().unwrap_or_else(|e| e.into_inner()));
        let (store, handle) = (store.clone(), handle.clone());
        std::thread::scope(|scope| {
            scope
                .spawn(move || {
                    handle.block_on(extend_ino_reserve(
                        store,
                        node,
                        backend,
                        incarnation,
                        current_hi,
                        wanted_hi,
                        ino_reserve,
                        ino_space,
                        notes,
                    ))
                })
                .join()
                .unwrap_or_else(|_| {
                    Err(StoreError::Parallel(
                        "the ino extension thread panicked".into(),
                    ))
                })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::faulty::{Calls, Fault, FaultyStore, OpKind};
    use object_store::memory::InMemory;

    const ALIGN: u64 = 1024;
    const RESERVE: u64 = 1 << 20;
    const SPACE: u64 = 1 << 40;
    const LIMIT: u32 = (1 << 22) - 1;

    fn params(local_incarnation: u32, local_next_ino: u64) -> MountParams {
        MountParams {
            local_incarnation,
            local_next_ino,
            inc_limit: LIMIT,
            ino_align: ALIGN,
            ino_reserve: RESERVE,
            ino_space: SPACE,
            backend: Backend::Conditional,
        }
    }

    /// `adopt_mount` for a directory that stands at `p.local_incarnation`: it
    /// holds the record's nonce when its counter is at or above the record's
    /// (it wrote the record last), and none otherwise (a copy left behind).
    async fn adopt_mount(
        store: Arc<dyn ObjectStore>,
        node: u64,
        p: &MountParams,
    ) -> Result<MountGrant, StoreError> {
        let rec = read_record(store.as_ref(), node).await?.map(|(r, _)| r);
        let known = match rec {
            Some(r) if p.local_incarnation >= r.incarnation => LocalNonces {
                confirmed: Some(r.nonce),
                pending: Vec::new(),
            },
            _ => LocalNonces::default(),
        };
        super::adopt_mount(
            store,
            node,
            p,
            &MountHooks {
                known,
                restored: &|| Ok(()),
                notes: nothing(),
            },
        )
        .await
    }

    /// The extension, with the hook that records nothing.
    async fn extend_ino_reserve(
        store: Arc<dyn ObjectStore>,
        node: u64,
        incarnation: u32,
        current_hi: u64,
        wanted_hi: u64,
        ino_reserve: u64,
        ino_space: u64,
    ) -> Result<u64, StoreError> {
        super::extend_ino_reserve(
            store,
            node,
            Backend::Conditional,
            incarnation,
            current_hi,
            wanted_hi,
            ino_reserve,
            ino_space,
            &nothing(),
        )
        .await
        .map(|(hi, _)| hi)
    }

    /// Notes that record nothing.
    fn nothing() -> RecordNotes<'static> {
        RecordNotes {
            holds: &|_| Ok(()),
            will_write: &|_| Ok(()),
        }
    }

    /// What the state directory does when a nonce is confirmed: it becomes
    /// the confirmed one and it and the older pending ones go; the ones noted
    /// after it stay.
    fn confirm(n: &mut LocalNonces, nonce: &str) -> bool {
        let Some(i) = n.pending.iter().position(|p| p == nonce) else {
            return false;
        };
        n.confirmed = Some(nonce.to_string());
        n.pending.drain(..=i);
        true
    }

    fn mem() -> Arc<dyn ObjectStore> {
        Arc::new(InMemory::new())
    }

    /// T1: a state directory put back to an older copy mounts above what the
    /// registry saw, not above its own counter. Red before: the local counter
    /// alone gave 2.
    #[tokio::test]
    async fn a_restored_state_dir_mounts_above_the_registry() {
        let store = mem();
        let a = adopt_mount(store.clone(), 1, &params(0, 1)).await.unwrap();
        let b = adopt_mount(store.clone(), 1, &params(a.incarnation, a.ino_lo))
            .await
            .unwrap();
        let c = adopt_mount(store.clone(), 1, &params(b.incarnation, b.ino_lo))
            .await
            .unwrap();
        assert_eq!([a.incarnation, b.incarnation, c.incarnation], [1, 2, 3]);
        // The directory goes back to its copy taken after the first mount.
        let d = adopt_mount(store, 1, &params(a.incarnation, a.ino_lo))
            .await
            .unwrap();
        assert_eq!(d.incarnation, 4, "above every incarnation any process used");
        assert!(d.state_behind);
        assert!(
            d.ino_lo >= c.ino_hi,
            "the restored directory's inos start above every range handed out: {} < {}",
            d.ino_lo,
            c.ino_hi
        );
    }

    #[tokio::test]
    async fn a_fresh_node_starts_at_one_and_a_current_directory_is_not_behind() {
        let store = mem();
        let a = adopt_mount(store.clone(), 7, &params(0, 1)).await.unwrap();
        assert_eq!(a.incarnation, 1);
        assert!(!a.state_behind);
        assert_eq!(a.ino_lo % ALIGN, 0);
        assert_eq!(a.ino_hi - a.ino_lo, RESERVE);
        let b = adopt_mount(store, 7, &params(1, a.ino_lo + 5))
            .await
            .unwrap();
        assert_eq!(b.incarnation, 2);
        assert!(!b.state_behind);
    }

    /// The registry is per node id: another node's record does not move ours.
    #[tokio::test]
    async fn node_ids_do_not_share_a_record() {
        let store = mem();
        adopt_mount(store.clone(), 1, &params(0, 1)).await.unwrap();
        let b = adopt_mount(store, 2, &params(0, 1)).await.unwrap();
        assert_eq!(b.incarnation, 1);
    }

    /// The local file backend has no conditional update: a node id mounting
    /// again on it still gets a higher incarnation and a disjoint range.
    #[tokio::test]
    async fn a_backend_without_conditional_update_still_records_the_mount() {
        let dir = tempfile::tempdir().unwrap();
        let store: Arc<dyn ObjectStore> =
            Arc::new(object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap());
        let p = MountParams {
            backend: Backend::LocalFile,
            ..params(0, 1)
        };
        let a = adopt_mount(store.clone(), 1, &p).await.unwrap();
        let b = adopt_mount(store.clone(), 1, &p).await.unwrap();
        assert!(b.incarnation > a.incarnation);
        assert!(b.ino_lo >= a.ino_hi);
        let hi = super::extend_ino_reserve(
            store.clone(),
            1,
            Backend::LocalFile,
            b.incarnation,
            b.ino_hi,
            b.ino_hi + 1,
            RESERVE,
            SPACE,
            &nothing(),
        )
        .await
        .unwrap()
        .0;
        assert!(hi > b.ino_hi);
        // Anywhere else the same store is refused: no plain-PUT fallback.
        let err = adopt_mount(store, 1, &params(b.incarnation, b.ino_lo)).await;
        assert!(
            matches!(err, Err(StoreError::NoConditionalUpdate { node: 1 })),
            "{err:?}"
        );
    }

    /// MUST (extension race): an extension returns the nonce the record holds
    /// at the top it returns: its own when it wrote, the record's when it
    /// found the range already recorded and wrote nothing.
    #[tokio::test]
    async fn an_extension_returns_the_nonce_the_record_holds() {
        let store = mem();
        let a = adopt_mount(store.clone(), 1, &params(0, 1)).await.unwrap();
        let ask = |store: Arc<dyn ObjectStore>| async move {
            super::extend_ino_reserve(
                store,
                1,
                Backend::Conditional,
                a.incarnation,
                a.ino_hi,
                0,
                RESERVE,
                SPACE,
                &nothing(),
            )
            .await
            .unwrap()
        };
        let (hi, nonce) = ask(store.clone()).await;
        assert_eq!(nonce, record(&store).await.nonce, "it wrote");
        let (hi2, nonce2) = ask(store.clone()).await;
        assert_eq!((hi2, nonce2), (hi, nonce), "it found the range recorded");
    }

    /// A 5xx whose write did not land is not adopted because the record
    /// reads like it: "ours" is the whole record (incarnation, range, nonce),
    /// so an extension that failed is not taken for the one before it. Red
    /// with the read-back comparing the incarnation alone.
    #[tokio::test]
    async fn a_failed_extension_is_not_adopted_from_the_one_before_it() {
        let faulty = FaultyStore::new();
        let store: Arc<dyn ObjectStore> = faulty.clone();
        let a = adopt_mount(store.clone(), 1, &params(0, 1)).await.unwrap();
        // E1 lands.
        let e1 = extend_ino_reserve(
            store.clone(),
            1,
            a.incarnation,
            a.ino_hi,
            a.ino_hi + 1,
            RESERVE,
            SPACE,
        )
        .await
        .unwrap();
        // E2 asks for more and is answered 503 without landing.
        faulty.script(OpKind::Put, "mounts/0", Calls::Every, Fault::Status(503));
        let e2 =
            extend_ino_reserve(store.clone(), 1, a.incarnation, e1, e1 + 1, RESERVE, SPACE).await;
        assert!(
            e2.is_err(),
            "E2 did not land and must not be adopted: {e2:?}"
        );
        assert_eq!(record(&store).await.ino_hwm, e1, "the record is E1's");
    }

    /// SHOULD (every PUT notes a fresh nonce): Ea reads the record and notes
    /// its write; Eb extends in the gap and lands; Ea's PUT is refused (412)
    /// and it reads again and writes again. That second PUT is a write of its
    /// own, with a nonce of its own, and the record ends with the nonce Ea
    /// returned. Red with the nonce generated once per call: the same nonce
    /// went into both PUTs, and a confirmation of Eb's dropped it.
    #[tokio::test]
    async fn a_put_retried_after_a_lost_race_notes_a_fresh_nonce() {
        let store = mem();
        let a = adopt_mount(store.clone(), 1, &params(0, 1)).await.unwrap();
        let noted = std::sync::Mutex::new(Vec::<String>::new());
        let first = std::sync::atomic::AtomicBool::new(true);
        let eb_nonce = std::sync::Mutex::new(String::new());
        let ea = super::extend_ino_reserve(
            store.clone(),
            1,
            Backend::Conditional,
            a.incarnation,
            a.ino_hi,
            a.ino_hi + 2 * RESERVE,
            RESERVE,
            SPACE,
            &RecordNotes {
                holds: &|_| Ok(()),
                will_write: &|n| {
                    noted.lock().unwrap().push(n.to_string());
                    if first.swap(false, std::sync::atomic::Ordering::SeqCst) {
                        // Eb gets in between Ea's read and Ea's PUT.
                        let (_, nonce) = futures::executor::block_on(super::extend_ino_reserve(
                            store.clone(),
                            1,
                            Backend::Conditional,
                            a.incarnation,
                            a.ino_hi,
                            a.ino_hi + 1,
                            RESERVE,
                            SPACE,
                            &nothing(),
                        ))
                        .unwrap();
                        *eb_nonce.lock().unwrap() = nonce;
                    }
                    Ok(())
                },
            },
        )
        .await
        .unwrap();
        let noted = noted.into_inner().unwrap();
        assert_eq!(noted.len(), 2, "Ea wrote twice: {noted:?}");
        assert_ne!(noted[0], noted[1], "a nonce of its own for each PUT");
        assert_ne!(noted[1], eb_nonce.into_inner().unwrap());
        assert_eq!(ea.1, noted[1]);
        assert_eq!(record(&store).await.nonce, noted[1]);
    }

    /// The same for a mount: when another adopter lands between this one's
    /// read and its PUT, the PUT is refused and the retry is a write of its
    /// own, with a nonce of its own.
    #[tokio::test]
    async fn a_mount_retried_after_a_lost_race_notes_a_fresh_nonce() {
        let store = mem();
        adopt_mount(store.clone(), 1, &params(0, 1)).await.unwrap();
        let noted = std::sync::Mutex::new(Vec::<String>::new());
        let first = std::sync::atomic::AtomicBool::new(true);
        let grant = super::adopt_mount(
            store.clone(),
            1,
            &params(0, 1),
            &MountHooks {
                known: LocalNonces::default(),
                restored: &|| Ok(()),
                notes: RecordNotes {
                    holds: &|_| Ok(()),
                    will_write: &|n| {
                        noted.lock().unwrap().push(n.to_string());
                        if first.swap(false, std::sync::atomic::Ordering::SeqCst) {
                            // A rival adopter lands in the gap.
                            futures::executor::block_on(adopt_mount(
                                store.clone(),
                                1,
                                &params(0, 1),
                            ))
                            .unwrap();
                        }
                        Ok(())
                    },
                },
            },
        )
        .await
        .unwrap();
        let noted = noted.into_inner().unwrap();
        assert_eq!(noted.len(), 2, "{noted:?}");
        assert_ne!(noted[0], noted[1], "a nonce of its own for each PUT");
        assert_eq!(grant.nonce, noted[1]);
        assert_eq!(record(&store).await.nonce, noted[1]);
    }

    /// On the plain-PUT backend extensions run one at a time: with no
    /// compare-and-swap, concurrent ones could land in a different order from
    /// the one their nonces were noted in. Red without the lock: two
    /// extensions are inside at once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn extensions_on_the_local_file_backend_run_one_at_a_time() {
        let dir = tempfile::tempdir().unwrap();
        let store: Arc<dyn ObjectStore> =
            Arc::new(object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap());
        let p = MountParams {
            backend: Backend::LocalFile,
            ..params(0, 1)
        };
        let a = adopt_mount(store.clone(), 1, &p).await.unwrap();
        let ext = Arc::new(blocking_extender(
            store.clone(),
            1,
            Backend::LocalFile,
            a.incarnation,
            RESERVE,
            SPACE,
            tokio::runtime::Handle::current(),
        ));
        let inside = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let most = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let threads: Vec<_> = (0..4)
            .map(|_| {
                let (ext, inside, most) = (ext.clone(), inside.clone(), most.clone());
                let hi = a.ino_hi;
                std::thread::spawn(move || {
                    // Every extension reads the record first, so it calls
                    // `holds`; the sleep keeps it inside while others come.
                    let notes = RecordNotes {
                        holds: &|_| {
                            use std::sync::atomic::Ordering::SeqCst;
                            let now = inside.fetch_add(1, SeqCst) + 1;
                            most.fetch_max(now, SeqCst);
                            std::thread::sleep(std::time::Duration::from_millis(50));
                            inside.fetch_sub(1, SeqCst);
                            Ok(())
                        },
                        will_write: &|_| Ok(()),
                    };
                    ext(hi, hi + 1, &notes).unwrap();
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        assert_eq!(most.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    /// A request larger than the usual range is met whole.
    #[tokio::test]
    async fn an_extension_covers_what_a_large_request_wants() {
        let store = mem();
        let a = adopt_mount(store.clone(), 1, &params(0, 1)).await.unwrap();
        let wanted = a.ino_hi + 5 * RESERVE;
        let hi = extend_ino_reserve(store, 1, a.incarnation, a.ino_hi, wanted, RESERVE, SPACE)
            .await
            .unwrap();
        assert_eq!(hi, wanted);
    }

    /// A PUT that landed behind a lost reply is our own write: no second
    /// bump.
    #[tokio::test]
    async fn a_put_whose_reply_was_lost_is_adopted_not_repeated() {
        let faulty = FaultyStore::new();
        faulty.script(
            OpKind::Put,
            "mounts/0",
            Calls::Nth(2),
            Fault::AppliedThen(412),
        );
        let store: Arc<dyn ObjectStore> = faulty;
        let a = adopt_mount(store.clone(), 1, &params(0, 1)).await.unwrap();
        let b = adopt_mount(store.clone(), 1, &params(1, a.ino_lo))
            .await
            .unwrap();
        assert_eq!(
            b.incarnation, 2,
            "the lost-reply PUT is adopted, not bumped again"
        );
        let c = adopt_mount(store, 1, &params(2, b.ino_lo)).await.unwrap();
        assert_eq!(c.incarnation, 3);
        assert!(c.ino_lo >= b.ino_hi);
    }

    /// Two mounts of one node id at once: each version of the record has
    /// one winner, and the incarnations and ranges are distinct.
    #[tokio::test]
    async fn concurrent_adopters_get_distinct_incarnations_and_ranges() {
        let store = mem();
        let mut tasks = Vec::new();
        for _ in 0..4 {
            let store = store.clone();
            tasks.push(tokio::spawn(async move {
                adopt_mount(store, 1, &params(0, 1)).await.unwrap()
            }));
        }
        let mut grants = Vec::new();
        for t in tasks {
            grants.push(t.await.unwrap());
        }
        grants.sort_by_key(|g| g.incarnation);
        let incs: Vec<u32> = grants.iter().map(|g| g.incarnation).collect();
        assert_eq!(incs, vec![1, 2, 3, 4]);
        for w in grants.windows(2) {
            assert!(w[0].ino_hi <= w[1].ino_lo, "ranges overlap: {w:?}");
        }
    }

    /// T6 (W): at the limit nothing is written and nothing may be minted.
    #[tokio::test]
    async fn the_incarnation_limit_refuses_and_writes_nothing() {
        let store = mem();
        let a = adopt_mount(store.clone(), 1, &params(LIMIT - 1, 1))
            .await
            .unwrap();
        assert_eq!(a.incarnation, LIMIT);
        let before = read_record(store.as_ref(), 1).await.unwrap().unwrap().0;
        let err = adopt_mount(store.clone(), 1, &params(LIMIT, a.ino_lo)).await;
        assert!(
            matches!(err, Err(StoreError::IncarnationExhausted { node: 1 })),
            "{err:?}"
        );
        // A restored (older) directory is refused by the registry's value too.
        let err = adopt_mount(store.clone(), 1, &params(0, 1)).await;
        assert!(
            matches!(err, Err(StoreError::IncarnationExhausted { .. })),
            "{err:?}"
        );
        let after = read_record(store.as_ref(), 1).await.unwrap().unwrap().0;
        assert_eq!(before, after, "a refused mount leaves the record alone");
    }

    #[tokio::test]
    async fn the_ino_space_is_a_limit_too() {
        let store = mem();
        let near_top = params(0, SPACE - RESERVE / 2);
        let err = adopt_mount(store, 1, &near_top).await;
        assert!(
            matches!(err, Err(StoreError::InoSpaceExhausted { node: 1 })),
            "{err:?}"
        );
    }

    /// The extension reserves the next range above the mount's own, and is
    /// refused once another process mounted the node id.
    #[tokio::test]
    async fn an_extension_follows_the_mount_and_stops_when_superseded() {
        let store = mem();
        let a = adopt_mount(store.clone(), 1, &params(0, 1)).await.unwrap();
        let hi = extend_ino_reserve(store.clone(), 1, a.incarnation, a.ino_hi, 0, RESERVE, SPACE)
            .await
            .unwrap();
        assert_eq!(hi, a.ino_hi + RESERVE);
        // A later mount starts above the extension.
        let b = adopt_mount(store.clone(), 1, &params(a.incarnation, a.ino_lo))
            .await
            .unwrap();
        assert!(b.ino_lo >= hi);
        // The first process may not draw more.
        let err = extend_ino_reserve(store, 1, a.incarnation, hi, 0, RESERVE, SPACE).await;
        assert!(
            matches!(err, Err(StoreError::MountSuperseded { node: 1 })),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn an_extension_whose_reply_was_lost_is_adopted() {
        let faulty = FaultyStore::new();
        faulty.script(
            OpKind::Put,
            "mounts/0",
            Calls::Nth(2),
            Fault::AppliedThen(412),
        );
        let store: Arc<dyn ObjectStore> = faulty;
        let a = adopt_mount(store.clone(), 1, &params(0, 1)).await.unwrap();
        let hi = extend_ino_reserve(store.clone(), 1, a.incarnation, a.ino_hi, 0, RESERVE, SPACE)
            .await
            .unwrap();
        assert_eq!(hi, a.ino_hi + RESERVE);
        let again = extend_ino_reserve(store, 1, a.incarnation, a.ino_hi, 0, RESERVE, SPACE)
            .await
            .unwrap();
        assert_eq!(again, hi, "a range already recorded is taken, not doubled");
    }

    /// What a state directory holds, as the registry protocol sees it.
    struct Dir {
        nonces: std::sync::Mutex<LocalNonces>,
        refused: std::sync::atomic::AtomicBool,
        judged: std::sync::atomic::AtomicU32,
    }

    impl Dir {
        fn new(confirmed: Option<&str>, pending: Option<&str>) -> Self {
            Dir {
                nonces: std::sync::Mutex::new(LocalNonces {
                    confirmed: confirmed.map(str::to_string),
                    pending: pending.map(str::to_string).into_iter().collect(),
                }),
                refused: std::sync::atomic::AtomicBool::new(false),
                judged: std::sync::atomic::AtomicU32::new(0),
            }
        }

        fn refusing(self) -> Self {
            self.refused
                .store(true, std::sync::atomic::Ordering::SeqCst);
            self
        }

        async fn adopt(
            &self,
            store: &Arc<dyn ObjectStore>,
            local_incarnation: u32,
        ) -> Result<MountGrant, StoreError> {
            let known = self.nonces.lock().unwrap().clone();
            let grant = super::adopt_mount(
                store.clone(),
                1,
                &params(local_incarnation, 1),
                &MountHooks {
                    known,
                    restored: &|| {
                        self.judged
                            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        if self.refused.load(std::sync::atomic::Ordering::SeqCst) {
                            Err(StoreError::RestoredWithWork {
                                node: 1,
                                work: "test".into(),
                            })
                        } else {
                            Ok(())
                        }
                    },
                    // As the state directory does: a set of pending nonces,
                    // confirmed through the one a read or a grant shows.
                    notes: RecordNotes {
                        holds: &|n| {
                            confirm(&mut self.nonces.lock().unwrap(), n);
                            Ok(())
                        },
                        will_write: &|n| {
                            self.nonces.lock().unwrap().pending.push(n.to_string());
                            Ok(())
                        },
                    },
                },
            )
            .await?;
            let mut n = self.nonces.lock().unwrap();
            assert!(
                confirm(&mut n, &grant.nonce),
                "the grant's nonce was noted and is still pending"
            );
            Ok(grant)
        }
    }

    async fn record(store: &Arc<dyn ObjectStore>) -> MountRecord {
        read_record(store.as_ref(), 1).await.unwrap().unwrap().0
    }

    /// A write of this same call is the directory's own too: one that is in
    /// the record although its attempt was told it lost is not taken for a
    /// stranger's. Red without the call's own nonces in the judgement.
    #[tokio::test]
    async fn a_write_noted_earlier_in_the_same_mount_is_not_a_strangers() {
        let store = mem();
        let dir = Dir::new(None, None).refusing();
        dir.adopt(&store, 0).await.unwrap();
        let known = dir.nonces.lock().unwrap().clone();
        let first = std::sync::atomic::AtomicBool::new(true);
        let at = store.clone();
        let grant = super::adopt_mount(
            store.clone(),
            1,
            &params(1, 1),
            &MountHooks {
                known,
                restored: &|| {
                    Err(StoreError::RestoredWithWork {
                        node: 1,
                        work: "test".into(),
                    })
                },
                notes: RecordNotes {
                    holds: &|_| Ok(()),
                    will_write: &|n| {
                        if first.swap(false, std::sync::atomic::Ordering::SeqCst) {
                            let landed = MountRecord {
                                incarnation: 2,
                                ino_hwm: 2 * RESERVE,
                                nonce: n.to_string(),
                                updated_unix: 0,
                            };
                            let body = serde_json::to_vec(&landed).unwrap();
                            futures::executor::block_on(object_store::ObjectStoreExt::put(
                                at.as_ref(),
                                &mount_key(1),
                                body.into(),
                            ))
                            .unwrap();
                        }
                        Ok(())
                    },
                },
            },
        )
        .await
        .unwrap();
        assert!(!grant.state_behind);
        assert_eq!(grant.incarnation, 3);
    }

    /// M1: a copy of a directory taken after one mount, put back after the
    /// record moved on, is judged before anything is written; a refusal
    /// leaves the record alone. A directory that wrote the record last is not
    /// judged at all.
    #[tokio::test]
    async fn a_directory_behind_the_record_is_judged_before_any_write() {
        let store = mem();
        let live = Dir::new(None, None);
        live.adopt(&store, 0).await.unwrap();
        let copy = Dir::new(live.nonces.lock().unwrap().confirmed.as_deref(), None);
        live.adopt(&store, 1).await.unwrap();
        live.adopt(&store, 2).await.unwrap();
        assert_eq!(live.judged.load(std::sync::atomic::Ordering::SeqCst), 0);
        let before = record(&store).await;
        assert_eq!(before.incarnation, 3);
        let copy = copy.refusing();
        let err = copy.adopt(&store, 1).await;
        assert!(
            matches!(err, Err(StoreError::RestoredWithWork { node: 1, .. })),
            "{err:?}"
        );
        assert_eq!(copy.judged.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(
            record(&store).await,
            before,
            "a refused mount writes nothing"
        );
        assert_eq!(
            copy.nonces.lock().unwrap().pending,
            Vec::<String>::new(),
            "nor does it record a write it never made"
        );
    }

    /// M1: the mount's own crash between the PUT and its local write is not a
    /// restore: the directory holds the record's nonce as pending.
    #[tokio::test]
    async fn a_mount_that_died_after_its_put_is_not_taken_for_a_restore() {
        let store = mem();
        let dir = Dir::new(None, None);
        let a = dir.adopt(&store, 0).await.unwrap();
        // The next mount's PUT lands and the process dies before it confirms:
        // the directory still holds the older nonce, and the new one pending.
        let landed = dir.adopt(&store, 1).await.unwrap();
        let crashed = Dir::new(Some(&a.nonce), Some(&landed.nonce)).refusing();
        let again = crashed.adopt(&store, 1).await.unwrap();
        assert!(
            !again.state_behind,
            "its own pending write is not a restore"
        );
        assert_eq!(crashed.judged.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_eq!(again.incarnation, landed.incarnation + 1);
        // The same directory without the pending nonce is a restore.
        let copy = Dir::new(Some(&a.nonce), None).refusing();
        assert!(copy.adopt(&store, 1).await.is_err());
    }

    /// M1: an extension made after the copy was taken (same incarnation) moves
    /// the record's nonce too, so the copy is behind.
    #[tokio::test]
    async fn a_copy_taken_before_an_extension_is_behind() {
        let store = mem();
        let live = Dir::new(None, None);
        let a = live.adopt(&store, 0).await.unwrap();
        let copy = Dir::new(Some(&a.nonce), None);
        extend_ino_reserve(store.clone(), 1, a.incarnation, a.ino_hi, 0, RESERVE, SPACE)
            .await
            .unwrap();
        let b = copy.adopt(&store, 1).await.unwrap();
        assert!(b.state_behind);
        assert_eq!(b.incarnation, 2);
    }

    /// M1: what no nonce can show: a copy taken after the record's last write,
    /// whose process went on to mint under the same incarnation, looks current.
    /// Pinned so the residual is a decision, not an accident (ADR-93).
    #[tokio::test]
    async fn a_copy_taken_after_the_last_record_write_is_not_detectable() {
        let store = mem();
        let live = Dir::new(None, None);
        let a = live.adopt(&store, 0).await.unwrap();
        let copy = Dir::new(Some(&a.nonce), None);
        let b = copy.adopt(&store, 1).await.unwrap();
        assert!(!b.state_behind, "the record is the copy's own last write");
    }

    /// A reply that never came (5xx, timeout) after the write landed is
    /// our write: adopted, the incarnation not bumped again.
    #[tokio::test]
    async fn a_put_answered_5xx_or_timeout_after_it_landed_is_adopted() {
        for fault in [Fault::AppliedThen(500), Fault::AppliedThenTimeout] {
            let faulty = FaultyStore::new();
            faulty.script(OpKind::Put, "mounts/0", Calls::Nth(1), fault);
            let store: Arc<dyn ObjectStore> = faulty;
            let a = adopt_mount(store.clone(), 1, &params(0, 1)).await.unwrap();
            assert_eq!(a.incarnation, 1, "{fault:?}");
            assert_eq!(record(&store).await.incarnation, 1, "{fault:?}");
        }
    }

    /// A reply that never came and a write that did not land (or was replaced
    /// before the read-back): the mount fails, and a fresh mount goes above
    /// whatever is there.
    #[tokio::test]
    async fn a_put_that_failed_or_was_overwritten_burns_at_most_a_value() {
        let faulty = FaultyStore::new();
        faulty.script(OpKind::Put, "mounts/0", Calls::Nth(1), Fault::Status(500));
        let store: Arc<dyn ObjectStore> = faulty.clone();
        let err = adopt_mount(store.clone(), 1, &params(0, 1)).await;
        assert!(err.is_err(), "{err:?}");
        // Another mount replaced the record behind the first one's lost reply.
        let rival = adopt_mount(store.clone(), 1, &params(0, 1)).await.unwrap();
        let after = adopt_mount(store.clone(), 1, &params(0, 1)).await.unwrap();
        assert!(after.incarnation > rival.incarnation);
        assert!(after.ino_lo >= rival.ino_hi);
    }

    /// SHOULD: a store that accepts `If-Match` and ignores it arbitrates
    /// nothing: the mount fails closed rather than record on it.
    #[tokio::test]
    async fn a_store_that_ignores_if_match_is_refused() {
        let faulty = FaultyStore::new();
        faulty.script(
            OpKind::Put,
            "mount-probes/",
            Calls::Every,
            Fault::IgnoreCondition,
        );
        let store: Arc<dyn ObjectStore> = faulty;
        let err = adopt_mount(store.clone(), 1, &params(0, 1)).await;
        assert!(
            matches!(err, Err(StoreError::NoConditionalUpdate { node: 1 })),
            "{err:?}"
        );
        assert!(
            read_record(store.as_ref(), 1).await.unwrap().is_none(),
            "nothing was recorded"
        );
    }

    /// The nonce is handed to the directory before the record holds it, and it
    /// is the record's: a crash after the PUT then leaves it pending.
    #[tokio::test]
    async fn the_nonce_is_noted_before_the_record_holds_it() {
        let store = mem();
        let seen = std::sync::Mutex::new(Vec::new());
        let grant = super::adopt_mount(
            store.clone(),
            1,
            &params(0, 1),
            &MountHooks {
                known: LocalNonces::default(),
                restored: &|| Ok(()),
                notes: RecordNotes {
                    holds: &|_| Ok(()),
                    will_write: &|n| {
                        let held = read_record(store.as_ref(), 1);
                        seen.lock()
                            .unwrap()
                            .push((n.to_string(), futures::executor::block_on(held)));
                        Ok(())
                    },
                },
            },
        )
        .await
        .unwrap();
        let seen = seen.into_inner().unwrap();
        assert_eq!(seen.len(), 1, "once per write");
        assert!(
            seen[0].1.as_ref().unwrap().is_none(),
            "before the PUT landed"
        );
        assert_eq!(seen[0].0, grant.nonce);
        assert_eq!(record(&store).await.nonce, grant.nonce);
    }

    /// An extension notes its nonce before its write too.
    #[tokio::test]
    async fn an_extension_notes_its_nonce_before_the_record_holds_it() {
        let store = mem();
        let a = adopt_mount(store.clone(), 1, &params(0, 1)).await.unwrap();
        let noted = std::sync::Mutex::new(Vec::new());
        super::extend_ino_reserve(
            store.clone(),
            1,
            Backend::Conditional,
            a.incarnation,
            a.ino_hi,
            0,
            RESERVE,
            SPACE,
            &RecordNotes {
                holds: &|_| Ok(()),
                will_write: &|n| {
                    noted.lock().unwrap().push(n.to_string());
                    Ok(())
                },
            },
        )
        .await
        .unwrap();
        let noted = noted.into_inner().unwrap();
        assert_eq!(noted, vec![record(&store).await.nonce]);
        assert_ne!(noted[0], a.nonce);
    }

    /// The plain-PUT fallback is the local file backend's alone: a store that
    /// answers `NotImplemented` to a conditional update fails the write on any
    /// other backend setting (red with the fallback on the error alone).
    #[tokio::test]
    async fn no_conditional_update_fails_a_write_unless_the_backend_is_local() {
        let dir = tempfile::tempdir().unwrap();
        let store = object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap();
        let rec = MountRecord {
            incarnation: 1,
            ino_hwm: 1,
            nonce: "n".into(),
            updated_unix: 0,
        };
        let version = UpdateVersion {
            e_tag: Some("\"x\"".into()),
            version: None,
        };
        let err = write_record(&store, 1, Backend::Conditional, Some(version.clone()), &rec).await;
        assert!(
            matches!(err, Err(StoreError::NoConditionalUpdate { node: 1 })),
            "{err:?}"
        );
        assert!(
            read_record(&store, 1).await.unwrap().is_none(),
            "nothing written"
        );
        assert!(
            write_record(&store, 1, Backend::LocalFile, Some(version), &rec)
                .await
                .unwrap()
        );
    }
}
