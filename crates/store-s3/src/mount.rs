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
//! nonces do not include the record's is refused before anything is written
//! ([`judge`]): it was left behind by a later writer (a restore, or a second
//! live process), or it has no nonce at all beside a record (whoever wrote
//! that noted its nonce elsewhere, and an id that never mounted has no
//! record), or the record itself went back or vanished under it (a bucket
//! restored or failed over to an older state), which an operator repairs with
//! [`reassert_mount`]. A directory that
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
    /// The last confirmed nonces, oldest first: a record that holds one of
    /// them, and not the last, went back.
    pub recent: Vec<String>,
}

impl LocalNonces {
    fn owns(&self, nonce: &str) -> bool {
        self.confirmed.as_deref() == Some(nonce) || self.pending.iter().any(|n| n == nonce)
    }
}

/// Where a state directory stands against the registry's record of its node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Standing {
    /// The record is this directory's own last write (or one it began), or
    /// there is none and the directory never saw one land.
    Current,
    /// The record is a write of another directory of the node.
    Newer(MountRecord),
    /// There is a record, and this directory never began to write one.
    NeverMounted(MountRecord),
    /// The record is an earlier write of this directory than its last one:
    /// the registry went back, or (`None`) lost the record.
    RecordWentBack(Option<MountRecord>),
}

/// Judge a directory that holds `known` against `record`.
///
/// Every write of the record is noted, synced, in the directory that makes it,
/// before it is sent. So a record with a nonce this directory does not hold is
/// another directory's write, and that includes a directory with no nonce at
/// all: a node id that was claimed and never mounted (an interrupted
/// registration, a re-enrollment) has no record.
pub fn judge(known: &LocalNonces, record: Option<&MountRecord>) -> Standing {
    match record {
        None if known.confirmed.is_some() => Standing::RecordWentBack(None),
        None => Standing::Current,
        Some(r) if known.owns(&r.nonce) => Standing::Current,
        Some(r) if known.recent.contains(&r.nonce) => Standing::RecordWentBack(Some(r.clone())),
        Some(r) if known.confirmed.is_none() && known.pending.is_empty() => {
            Standing::NeverMounted(r.clone())
        }
        Some(r) => Standing::Newer(r.clone()),
    }
}

/// `unix` seconds as UTC, for an operator to read.
pub(crate) fn utc(unix: i64) -> String {
    // Days to a civil date (Howard Hinnant's algorithm).
    let (days, secs) = (unix.div_euclid(86_400), unix.rem_euclid(86_400));
    let z = days.saturating_add(719_468);
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let (d, m) = (
        doy - (153 * mp + 2) / 5 + 1,
        if mp < 10 { mp + 3 } else { mp - 9 },
    );
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02} {:02}:{:02}:{:02} UTC",
        secs / 3_600,
        secs / 60 % 60,
        secs % 60
    )
}

fn seen(r: &MountRecord) -> String {
    format!(
        "incarnation {}, written {}",
        r.incarnation,
        utc(r.updated_unix)
    )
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
    /// The write noted with this nonce was refused for good (the record had
    /// moved from the version it was based on, so no copy of the request can
    /// land any more): the directory may forget the nonce.
    pub lost: &'a (dyn Fn(&str) -> Result<(), StoreError> + Sync),
}

/// What a mount's state directory does for the registry.
pub struct MountHooks<'a> {
    /// The directory's nonces as they are now, asked for at every read of the
    /// record: this call notes some, and so may an extension of the mount
    /// before it.
    pub known: &'a (dyn Fn() -> Result<LocalNonces, StoreError> + Sync),
    /// What the directory holds that is not shipped, for a refusal's text.
    pub work: &'a (dyn Fn() -> Result<String, StoreError> + Sync),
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

/// The incarnation of `node`'s last mount; `None` without a record.
///
/// # Errors
/// When the store or the record cannot be read.
pub async fn last_incarnation(
    store: &dyn ObjectStore,
    node: u64,
) -> Result<Option<u32>, StoreError> {
    Ok(read_record(store, node).await?.map(|(r, _)| r.incarnation))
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
        // On a local directory an error can come after the rename and before
        // the sync: the record reads as ours and a power loss can still take
        // it back. The write stays in doubt.
        Err(e) if backend == Backend::LocalFile => Err(e.into()),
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
/// A directory the record says is not the node's is refused before anything
/// is written ([`judge`], [`refusal`]).
///
/// # Errors
/// [`StoreError::IncarnationExhausted`] when the new incarnation would pass
/// `inc_limit`: nothing is written and nothing may be minted; the node
/// re-enrolls under a new id. [`StoreError::InoSpaceExhausted`] likewise for
/// the ino space. [`StoreError::NoConditionalUpdate`] when the store does not
/// enforce `If-Match` (and is not the local file backend).
/// [`StoreError::CasConflict`] when the record kept moving past the retry
/// budget. [`StoreError::StateDirBehind`], [`StoreError::StateDirNeverMounted`]
/// and [`StoreError::MountRecordWentBack`] when the record is not this
/// directory's. Whatever `hooks` return.
pub async fn adopt_mount(
    store: Arc<dyn ObjectStore>,
    node: u64,
    p: &MountParams,
    hooks: &MountHooks<'_>,
) -> Result<MountGrant, StoreError> {
    let mut probed = false;
    for _ in 0..replicix_objcas::cas::busy_retries().max(1) {
        let current = read_record(store.as_ref(), node).await?;
        if let Some((r, _)) = &current {
            // On a local directory a record that reads as ours may not be on
            // stable storage (the process that wrote it died before the
            // sync): it stays pending, and this mount's own write settles it.
            if p.backend == Backend::Conditional {
                (hooks.notes.holds)(&r.nonce)?;
            }
        }
        let standing = judge(&(hooks.known)()?, current.as_ref().map(|(r, _)| r));
        if let Some(refused) = refusal(node, p.local_incarnation, standing, hooks.work)? {
            return Err(refused);
        }
        // After the judgement: a refused mount writes nothing at all.
        if p.backend == Backend::Conditional && !probed {
            probe_conditional_update(store.as_ref(), node).await?;
            probed = true;
        }
        let (rec_inc, rec_hwm, expected) = match &current {
            Some((r, v)) => (r.incarnation, r.ino_hwm, Some(v.clone())),
            None => (0, 0, None),
        };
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
                nonce,
                near_limit,
            });
        }
        (hooks.notes.lost)(&nonce)?;
    }
    Err(StoreError::CasConflict)
}

/// Whether a mount of `node` would be refused because the directory is not the
/// one its record is of. Reads the record and nothing else: neither the bucket nor
/// the directory is written.
///
/// # Errors
/// The refusal, as [`adopt_mount`] has it, and a failed read.
pub async fn check_mount(
    store: &dyn ObjectStore,
    node: u64,
    local_incarnation: u32,
    hooks: &MountHooks<'_>,
) -> Result<(), StoreError> {
    let current = read_record(store, node).await?;
    let standing = judge(&(hooks.known)()?, current.as_ref().map(|(r, _)| r));
    refusal(node, local_incarnation, standing, hooks.work)?.map_or(Ok(()), Err)
}

/// The error a mount refuses a directory of `standing` with (`None`: it is the
/// node's).
fn refusal(
    node: u64,
    local_incarnation: u32,
    standing: Standing,
    work: &(dyn Fn() -> Result<String, StoreError> + Sync),
) -> Result<Option<StoreError>, StoreError> {
    Ok(match standing {
        Standing::Current => None,
        Standing::Newer(r) => Some(StoreError::StateDirBehind {
            node,
            work: work()?,
            record: seen(&r),
            local_incarnation,
        }),
        Standing::NeverMounted(r) => Some(StoreError::StateDirNeverMounted {
            node,
            record: seen(&r),
        }),
        Standing::RecordWentBack(r) => Some(StoreError::MountRecordWentBack {
            node,
            work: work()?,
            record: r.map_or_else(
                || "the record is gone".into(),
                |r| {
                    format!(
                        "the record is back at an earlier write of this directory ({})",
                        seen(&r)
                    )
                },
            ),
            local_incarnation,
        }),
    })
}

/// The operator's repair of a record that went back or vanished
/// ([`Standing::RecordWentBack`], and nothing else): write the record again,
/// with a nonce of this directory, over exactly the version just read, so that
/// this directory mounts next. The operator vouches for what the bucket cannot
/// show any more: that no newer directory of the node exists. The incarnation
/// and the range recorded are not below this directory's
/// (`local_ino_hwm`: the top of the last range it adopted).
///
/// # Errors
/// [`StoreError::NothingToReassert`] when the record is in any other standing;
/// [`StoreError::CasConflict`] when it moved meanwhile (look again);
/// [`StoreError::NoConditionalUpdate`]; whatever `hooks` return.
pub async fn reassert_mount(
    store: Arc<dyn ObjectStore>,
    node: u64,
    p: &MountParams,
    local_ino_hwm: u64,
    hooks: &MountHooks<'_>,
) -> Result<MountRecord, StoreError> {
    let current = read_record(store.as_ref(), node).await?;
    let why = match judge(&(hooks.known)()?, current.as_ref().map(|(r, _)| r)) {
        Standing::RecordWentBack(_) => None,
        Standing::Current => Some("the record is this directory's own: just mount it".to_string()),
        Standing::NeverMounted(r) => Some(format!(
            "this directory never mounted as the node ({})",
            seen(&r)
        )),
        Standing::Newer(r) => Some(format!(
            "another directory of the node wrote the record ({}): mount that one",
            seen(&r)
        )),
    };
    if let Some(why) = why {
        return Err(StoreError::NothingToReassert { node, why });
    }
    if p.backend == Backend::Conditional {
        probe_conditional_update(store.as_ref(), node).await?;
    }
    let nonce = uuid::Uuid::new_v4().to_string();
    (hooks.notes.will_write)(&nonce)?;
    let (rec_inc, rec_hwm, expected) = match current {
        Some((r, v)) => (r.incarnation, r.ino_hwm, Some(v)),
        None => (0, 0, None),
    };
    let next = MountRecord {
        incarnation: rec_inc.max(p.local_incarnation),
        ino_hwm: rec_hwm.max(local_ino_hwm).max(p.local_next_ino),
        nonce: nonce.clone(),
        updated_unix: now_unix(),
    };
    if !write_record(store.as_ref(), node, p.backend, expected, &next).await? {
        (hooks.notes.lost)(&nonce)?;
        return Err(StoreError::CasConflict);
    }
    (hooks.notes.holds)(&nonce)?;
    Ok(next)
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
        // (Not on a local directory, where the record read may be a write
        // whose sync failed: it is written again.)
        if backend == Backend::Conditional {
            (notes.holds)(&rec.nonce)?;
            if rec.ino_hwm > current_hi && rec.ino_hwm >= wanted_hi {
                return Ok((rec.ino_hwm, rec.nonce));
            }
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
        (notes.lost)(&nonce)?;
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

    /// `adopt_mount` for an adopter the judgement always admits: it holds
    /// whatever nonce the record shows. The numbers and the write protocol
    /// alone; who is admitted is tested with [`Dir`].
    async fn adopt_mount(
        store: Arc<dyn ObjectStore>,
        node: u64,
        p: &MountParams,
    ) -> Result<MountGrant, StoreError> {
        let reads = store.clone();
        super::adopt_mount(
            store,
            node,
            p,
            &MountHooks {
                known: &|| {
                    // On a thread of its own: a test may mount from a hook.
                    let rec = std::thread::scope(|t| {
                        t.spawn(|| futures::executor::block_on(read_record(reads.as_ref(), node)))
                            .join()
                            .unwrap()
                    })?;
                    Ok(LocalNonces {
                        confirmed: rec.map(|(r, _)| r.nonce),
                        ..Default::default()
                    })
                },
                work: &no_work,
                notes: nothing(),
            },
        )
        .await
    }

    fn no_work() -> Result<String, StoreError> {
        Ok("no unshipped work".into())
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
            lost: &|_| Ok(()),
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
        n.recent.push(nonce.to_string());
        n.pending.drain(..=i);
        true
    }

    fn mem() -> Arc<dyn ObjectStore> {
        Arc::new(InMemory::new())
    }

    /// T1: a mount goes above what the registry saw, not above the directory's
    /// own counter (a copy no nonce can show is behind, ADR-93's residual).
    /// Red before: the local counter alone gave 2.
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
        assert!(
            d.ino_lo >= c.ino_hi,
            "the restored directory's inos start above every range handed out: {} < {}",
            d.ino_lo,
            c.ino_hi
        );
    }

    #[tokio::test]
    async fn a_fresh_node_starts_at_one() {
        let store = mem();
        let a = adopt_mount(store.clone(), 7, &params(0, 1)).await.unwrap();
        assert_eq!(a.incarnation, 1);
        assert_eq!(a.ino_lo % ALIGN, 0);
        assert_eq!(a.ino_hi - a.ino_lo, RESERVE);
        let b = adopt_mount(store, 7, &params(1, a.ino_lo + 5))
            .await
            .unwrap();
        assert_eq!(b.incarnation, 2);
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
                lost: &|_| Ok(()),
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
                known: &|| {
                    // Whatever the record shows: always admitted.
                    let rec = futures::executor::block_on(read_record(store.as_ref(), 1))?;
                    Ok(LocalNonces {
                        confirmed: rec.map(|(r, _)| r.nonce),
                        ..Default::default()
                    })
                },
                work: &no_work,
                notes: RecordNotes {
                    holds: &|_| Ok(()),
                    lost: &|_| Ok(()),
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
                    // Every extension writes; the sleep keeps it inside while
                    // others come.
                    let notes = RecordNotes {
                        holds: &|_| Ok(()),
                        lost: &|_| Ok(()),
                        will_write: &|_| {
                            use std::sync::atomic::Ordering::SeqCst;
                            let now = inside.fetch_add(1, SeqCst) + 1;
                            most.fetch_max(now, SeqCst);
                            std::thread::sleep(std::time::Duration::from_millis(50));
                            inside.fetch_sub(1, SeqCst);
                            Ok(())
                        },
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
    }

    impl Dir {
        fn new(confirmed: Option<&str>, pending: Option<&str>) -> Self {
            let list = |n: Option<&str>| n.map(str::to_string).into_iter().collect::<Vec<_>>();
            Dir {
                nonces: std::sync::Mutex::new(LocalNonces {
                    confirmed: confirmed.map(str::to_string),
                    pending: list(pending),
                    recent: list(confirmed),
                }),
            }
        }

        fn copy(&self) -> Self {
            Dir {
                nonces: std::sync::Mutex::new(self.nonces.lock().unwrap().clone()),
            }
        }

        fn known(&self) -> LocalNonces {
            self.nonces.lock().unwrap().clone()
        }

        /// As the state directory keeps them: a set of pending nonces,
        /// confirmed through the one a read or a grant shows. `raced` runs
        /// once, between a write's note and its PUT.
        async fn adopt_racing(
            &self,
            store: &Arc<dyn ObjectStore>,
            local_incarnation: u32,
            raced: &(dyn Fn(&str) + Sync),
        ) -> Result<MountGrant, StoreError> {
            let first = std::sync::atomic::AtomicBool::new(true);
            let grant = super::adopt_mount(
                store.clone(),
                1,
                &params(local_incarnation, 1),
                &MountHooks {
                    known: &|| Ok(self.known()),
                    work: &no_work,
                    notes: RecordNotes {
                        holds: &|n| {
                            confirm(&mut self.nonces.lock().unwrap(), n);
                            Ok(())
                        },
                        will_write: &|n| {
                            self.nonces.lock().unwrap().pending.push(n.to_string());
                            if first.swap(false, std::sync::atomic::Ordering::SeqCst) {
                                raced(n);
                            }
                            Ok(())
                        },
                        lost: &|n| {
                            self.nonces.lock().unwrap().pending.retain(|p| p != n);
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

        async fn adopt(
            &self,
            store: &Arc<dyn ObjectStore>,
            local_incarnation: u32,
        ) -> Result<MountGrant, StoreError> {
            self.adopt_racing(store, local_incarnation, &|_| {}).await
        }

        async fn reassert(
            &self,
            store: &Arc<dyn ObjectStore>,
            local_incarnation: u32,
        ) -> Result<MountRecord, StoreError> {
            super::reassert_mount(
                store.clone(),
                1,
                &params(local_incarnation, 1),
                9 * RESERVE,
                &MountHooks {
                    known: &|| Ok(self.known()),
                    work: &no_work,
                    notes: RecordNotes {
                        holds: &|n| {
                            confirm(&mut self.nonces.lock().unwrap(), n);
                            Ok(())
                        },
                        will_write: &|n| {
                            self.nonces.lock().unwrap().pending.push(n.to_string());
                            Ok(())
                        },
                        lost: &|n| {
                            self.nonces.lock().unwrap().pending.retain(|p| p != n);
                            Ok(())
                        },
                    },
                },
            )
            .await
        }
    }

    fn put_record(store: &Arc<dyn ObjectStore>, rec: &MountRecord) {
        let body = serde_json::to_vec(rec).unwrap();
        futures::executor::block_on(object_store::ObjectStoreExt::put(
            store.as_ref(),
            &mount_key(1),
            body.into(),
        ))
        .unwrap();
    }

    async fn record(store: &Arc<dyn ObjectStore>) -> MountRecord {
        read_record(store.as_ref(), 1).await.unwrap().unwrap().0
    }

    /// The directory's nonces are asked for at every read: a write noted after
    /// the mount began, by this call or by an extension of the mount before it,
    /// is the directory's own when the next read shows it. Red with the nonces
    /// read once: the true directory was refused.
    #[tokio::test]
    async fn a_write_noted_since_the_mount_began_is_not_a_strangers() {
        let store = mem();
        let dir = Dir::new(None, None);
        dir.adopt(&store, 0).await.unwrap();
        let landed = |nonce: &str| MountRecord {
            incarnation: 2,
            ino_hwm: 2 * RESERVE,
            nonce: nonce.to_string(),
            updated_unix: 0,
        };
        // The extension of the mount before: noted and landed in between.
        let grant = dir
            .adopt_racing(&store, 1, &|_| {
                dir.nonces.lock().unwrap().pending.push("ext".into());
                put_record(&store, &landed("ext"));
            })
            .await
            .unwrap();
        assert_eq!(grant.incarnation, 3);
        assert_eq!(dir.known().pending, Vec::<String>::new());
    }

    /// M1: a copy of a directory taken after one mount, put back after the
    /// record moved on, is refused before anything is written, in the bucket
    /// (the probe of the store included) or in the directory. A directory that
    /// wrote the record last is not.
    #[tokio::test]
    async fn a_directory_behind_the_record_is_refused_before_any_write() {
        let faulty = FaultyStore::new();
        let store: Arc<dyn ObjectStore> = faulty.clone();
        let live = Dir::new(None, None);
        live.adopt(&store, 0).await.unwrap();
        let copy = live.copy();
        live.adopt(&store, 1).await.unwrap();
        live.adopt(&store, 2).await.unwrap();
        let before = record(&store).await;
        assert_eq!(before.incarnation, 3);
        // From here no PUT works: a refusal must not need one.
        faulty.script(OpKind::Put, "mount", Calls::Every, Fault::Status(500));
        let held = copy.known();
        let err = copy.adopt(&store, 1).await;
        assert!(
            matches!(
                err,
                Err(StoreError::StateDirBehind {
                    node: 1,
                    local_incarnation: 1,
                    ..
                })
            ),
            "{err:?}"
        );
        assert_eq!(record(&store).await, before);
        assert_eq!(copy.known(), held, "the directory notes nothing");
    }

    /// Two copies of one directory: the first to mount is the node, and the
    /// other, the original included, is refused from then on.
    #[tokio::test]
    async fn the_first_of_two_copies_to_mount_is_the_node() {
        let store = mem();
        let original = Dir::new(None, None);
        original.adopt(&store, 0).await.unwrap();
        let copy = original.copy();
        copy.adopt(&store, 1).await.unwrap();
        let err = original.adopt(&store, 1).await;
        assert!(
            matches!(err, Err(StoreError::StateDirBehind { .. })),
            "{err:?}"
        );
        copy.adopt(&store, 2).await.unwrap();
    }

    /// Two copies that start together both read the same record; the one whose
    /// write loses is refused at its next read, and forgets the write that
    /// was refused.
    #[tokio::test]
    async fn the_loser_of_two_copies_racing_is_refused() {
        let store = mem();
        let winner = Dir::new(None, None);
        winner.adopt(&store, 0).await.unwrap();
        let loser = winner.copy();
        let err = loser
            .adopt_racing(&store, 1, &|_| {
                futures::executor::block_on(winner.adopt(&store, 1)).unwrap();
            })
            .await;
        assert!(
            matches!(err, Err(StoreError::StateDirBehind { .. })),
            "{err:?}"
        );
        assert_eq!(
            record(&store).await.nonce,
            winner.known().confirmed.unwrap()
        );
        assert_eq!(loser.known().pending, Vec::<String>::new());
    }

    /// A record that went back to an earlier write of this directory, or that
    /// is gone, is told apart from a newer directory's; the repair makes the
    /// directory the node again, above what it had, and works in these two
    /// cases alone.
    #[tokio::test]
    async fn a_record_that_went_back_is_repaired_by_its_own_command_only() {
        for gone in [false, true] {
            let store = mem();
            let dir = Dir::new(None, None);
            dir.adopt(&store, 0).await.unwrap();
            let old = record(&store).await;
            let old_copy = dir.copy();
            dir.adopt(&store, 1).await.unwrap();
            let last = dir.adopt(&store, 2).await.unwrap();
            let err = dir.reassert(&store, 3).await;
            assert!(
                matches!(err, Err(StoreError::NothingToReassert { node: 1, .. })),
                "a current directory needs none: {err:?}"
            );
            let err = old_copy.reassert(&store, 1).await;
            assert!(
                matches!(err, Err(StoreError::NothingToReassert { node: 1, .. })),
                "a copy that is behind gets none: {err:?}"
            );
            let err = Dir::new(None, None).reassert(&store, 0).await;
            assert!(
                matches!(err, Err(StoreError::NothingToReassert { node: 1, .. })),
                "nor one that never mounted: {err:?}"
            );
            if gone {
                object_store::ObjectStoreExt::delete(store.as_ref(), &mount_key(1))
                    .await
                    .unwrap();
            } else {
                put_record(&store, &old);
            }
            let err = dir.adopt(&store, 3).await;
            let text = err.as_ref().unwrap_err().to_string();
            assert!(
                matches!(err, Err(StoreError::MountRecordWentBack { node: 1, .. })),
                "{err:?}"
            );
            assert!(!text.contains("abandon"), "{text}");
            assert!(!text.contains("stuck-changes"), "{text}");
            assert!(text.contains("repair mount-record"), "{text}");
            let rec = dir.reassert(&store, 3).await.unwrap();
            assert_eq!(rec, record(&store).await);
            assert_eq!(rec.incarnation, last.incarnation, "not below the directory");
            assert_eq!(rec.ino_hwm, 9 * RESERVE, "nor its range");
            let g = dir.adopt(&store, 3).await.unwrap();
            assert_eq!(g.incarnation, last.incarnation + 1);
            // The old copy, which owned the record that came back, does not
            // own the repaired one.
            assert!(old_copy.adopt(&store, 1).await.is_err());
        }
    }

    /// The repair writes over the version it read and no other: a mount that
    /// lands in between wins.
    #[tokio::test]
    async fn a_repair_loses_to_a_write_in_between() {
        let store = mem();
        let dir = Dir::new(Some("n5"), None);
        let moved = MountRecord {
            incarnation: 7,
            ino_hwm: RESERVE,
            nonce: "other".into(),
            updated_unix: 0,
        };
        let err = super::reassert_mount(
            store.clone(),
            1,
            &params(5, 1),
            RESERVE,
            &MountHooks {
                known: &|| Ok(dir.known()),
                work: &no_work,
                notes: RecordNotes {
                    will_write: &|_| {
                        put_record(&store, &moved);
                        Ok(())
                    },
                    ..nothing()
                },
            },
        )
        .await;
        assert!(matches!(err, Err(StoreError::CasConflict)), "{err:?}");
        assert_eq!(record(&store).await, moved);
    }

    /// The judgement, case by case.
    #[test]
    fn judge_tells_the_four_standings_apart() {
        let rec = |n: &str| MountRecord {
            incarnation: 3,
            ino_hwm: 1,
            nonce: n.into(),
            updated_unix: 0,
        };
        let all = LocalNonces {
            confirmed: Some("n5".into()),
            pending: vec!["n6".into()],
            recent: vec!["n3".into(), "n5".into()],
        };
        let pending_only = LocalNonces {
            pending: vec!["n1".into()],
            ..Default::default()
        };
        let none = LocalNonces::default();
        for own in ["n5", "n6"] {
            assert_eq!(judge(&all, Some(&rec(own))), Standing::Current, "{own}");
        }
        assert_eq!(
            judge(&all, Some(&rec("n3"))),
            Standing::RecordWentBack(Some(rec("n3")))
        );
        assert_eq!(judge(&all, None), Standing::RecordWentBack(None));
        assert_eq!(judge(&all, Some(&rec("x"))), Standing::Newer(rec("x")));
        // A first mount in doubt: its write landed, never landed, or another
        // directory of the id wrote.
        assert_eq!(judge(&pending_only, Some(&rec("n1"))), Standing::Current);
        assert_eq!(judge(&pending_only, None), Standing::Current);
        assert_eq!(
            judge(&pending_only, Some(&rec("x"))),
            Standing::Newer(rec("x"))
        );
        assert_eq!(judge(&none, None), Standing::Current);
        assert_eq!(
            judge(&none, Some(&rec("x"))),
            Standing::NeverMounted(rec("x"))
        );
    }

    #[test]
    fn a_records_time_reads_as_utc() {
        assert_eq!(utc(0), "1970-01-01 00:00:00 UTC");
        assert_eq!(utc(951_827_696), "2000-02-29 12:34:56 UTC");
        assert_eq!(utc(1_798_761_599), "2026-12-31 23:59:59 UTC");
        assert_eq!(utc(-1), "1969-12-31 23:59:59 UTC");
    }

    /// On a local directory a write whose sync failed, or whose process died
    /// before it, reads as ours and may still be taken back by a power loss:
    /// it is not adopted, and a later read does not confirm it. Red with
    /// either: the older record was then a stranger's to the true directory.
    #[tokio::test]
    async fn an_unsynced_record_of_a_local_directory_is_never_confirmed() {
        let faulty = FaultyStore::new();
        let store: Arc<dyn ObjectStore> = faulty.clone();
        let p = MountParams {
            backend: Backend::LocalFile,
            ..params(0, 1)
        };
        let dir = Dir::new(None, None);
        let confirmed = std::sync::Mutex::new(Vec::<String>::new());
        let hooks = MountHooks {
            known: &|| Ok(dir.known()),
            work: &no_work,
            notes: RecordNotes {
                holds: &|n| {
                    confirmed.lock().unwrap().push(n.to_string());
                    Ok(())
                },
                will_write: &|n| {
                    dir.nonces.lock().unwrap().pending.push(n.to_string());
                    Ok(())
                },
                lost: &|_| Ok(()),
            },
        };
        faulty.script(
            OpKind::Put,
            "mounts/0",
            Calls::Nth(1),
            Fault::AppliedThen(500),
        );
        let r = super::adopt_mount(store.clone(), 1, &p, &hooks).await;
        assert!(r.is_err(), "in doubt: {r:?}");
        faulty.clear();
        let g = super::adopt_mount(store.clone(), 1, &p, &hooks)
            .await
            .unwrap();
        assert_eq!(g.incarnation, 2, "it is its own");
        // An extension finds its range recorded by a write in doubt.
        faulty.script(
            OpKind::Put,
            "mounts/0",
            Calls::Nth(1),
            Fault::AppliedThen(500),
        );
        let ask = || {
            super::extend_ino_reserve(
                store.clone(),
                1,
                Backend::LocalFile,
                g.incarnation,
                g.ino_hi,
                0,
                RESERVE,
                SPACE,
                &hooks.notes,
            )
        };
        assert!(ask().await.is_err());
        let in_doubt = record(&store).await;
        faulty.clear();
        let (_, nonce) = ask().await.unwrap();
        assert_ne!(nonce, in_doubt.nonce, "written again, not taken as it is");
        assert_eq!(*confirmed.lock().unwrap(), Vec::<String>::new());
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
        let crashed = Dir::new(Some(&a.nonce), Some(&landed.nonce));
        let again = crashed.adopt(&store, 1).await.unwrap();
        assert_eq!(again.incarnation, landed.incarnation + 1);
        // The same directory without the pending nonce is a restore.
        let copy = Dir::new(Some(&a.nonce), None);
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
        let err = copy.adopt(&store, 1).await;
        assert!(
            matches!(err, Err(StoreError::StateDirBehind { .. })),
            "{err:?}"
        );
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
        copy.adopt(&store, 1)
            .await
            .expect("the record is the copy's own last write");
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
                known: &|| {
                    // Whatever the record shows: always admitted.
                    let rec = futures::executor::block_on(read_record(store.as_ref(), 1))?;
                    Ok(LocalNonces {
                        confirmed: rec.map(|(r, _)| r.nonce),
                        ..Default::default()
                    })
                },
                work: &no_work,
                notes: RecordNotes {
                    holds: &|_| Ok(()),
                    lost: &|_| Ok(()),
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
                lost: &|_| Ok(()),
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
