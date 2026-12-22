//! Bucket-GC coordination objects (DESIGN.md §14).
//!
//! The condemned pointer closes delete-vs-dedup: it is CAS-published before
//! the grace wait, and every dedup decision (an upload finding its object
//! already there) checks it before relying on the existing object — see
//! [`CondemnedView`] for when, and why reading it *after* the existence
//! answer is as safe as reading it before. The journal is write-new, never
//! overwritten, so fsck can audit every destructive action independently
//! of daemon logs.

use crate::{layout, StoreError};
use constellation_types::clock::HonourMs;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutPayload, UpdateVersion};
use replicix_chunkfmt::ChunkHash;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CondemnedList {
    pub epoch: u64,
    pub hashes: Vec<String>,
    pub published_ms: i64,
    /// The chunk pointer only: how long a round waits, at least, between
    /// publishing the pointer and its first delete. Writers derive from it
    /// how long "S3 holds this chunk" stays true, so it never decreases
    /// ([`publish_condemned`]) and a round waits for the published value,
    /// whatever its own configuration says. A pointer without it promises
    /// nothing: every dedup hit then counts as condemned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grace_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GcJournalEntry {
    pub key: String,
    pub rule: String,
    pub evidence: serde_json::Value,
    pub ts: i64,
}

pub async fn read_condemned(
    store: &Arc<dyn ObjectStore>,
) -> Result<Option<CondemnedList>, StoreError> {
    match store.get(&layout::gc_condemned()).await {
        Ok(result) => Ok(Some(serde_json::from_slice(&result.bytes().await?)?)),
        Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// Which state of the condemned pointer an observation saw. Every
/// publication writes a new `(epoch, published_ms)` (the epoch is CAS-
/// advanced; nothing ever deletes the pointer), so two observations with
/// the same identity saw the same publication and no other one landed
/// between them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PointerId {
    epoch: u64,
    published_ms: i64,
}

impl PointerId {
    /// The epoch and publication time, to be told to another node.
    pub fn to_parts(self) -> (u64, i64) {
        (self.epoch, self.published_ms)
    }

    pub fn from_parts((epoch, published_ms): (u64, i64)) -> Self {
        Self {
            epoch,
            published_ms,
        }
    }
}

/// The pointer as a node had read it, for another node to compare with its
/// own read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PointerSeen {
    pub id: PointerId,
    pub e_tag: Option<String>,
}

impl PointerSeen {
    /// Whether both are the same publication. The epoch alone does not say
    /// so: a restored pointer starts again at 0.
    pub fn same_publication(&self, other: &Self) -> bool {
        let same_object = match (&self.e_tag, &other.e_tag) {
            (Some(a), Some(b)) => a == b,
            _ => true,
        };
        self.id == other.id && same_object
    }
}

/// The last read of the pointer.
#[derive(Debug, Clone)]
pub struct PointerLook {
    pub seen: PointerSeen,
    /// From before its request.
    pub asked: HonourMs,
    listed: Arc<std::collections::HashSet<String>>,
}

impl PointerLook {
    pub fn lists(&self, hash: &ChunkHash) -> bool {
        self.listed.contains(&hash.to_hex())
    }
}

/// One completed read of the pointer.
#[derive(Debug, Clone)]
struct Observation {
    id: PointerId,
    /// From before the read's request, also when S3 answered `304`.
    asked: HonourMs,
    /// For the next read's `If-None-Match` (a `304` costs no body).
    e_tag: Option<String>,
    hashes: Arc<std::collections::HashSet<String>>,
    grace_ms: Option<u64>,
}

impl From<&Observation> for PointerLook {
    fn from(o: &Observation) -> Self {
        Self {
            seen: PointerSeen {
                id: o.id,
                e_tag: o.e_tag.clone(),
            },
            asked: o.asked,
            listed: o.hashes.clone(),
        }
    }
}

/// The pointer is written when the file system is created ([`create_pointer`])
/// and never deleted, so a missing one was lost, with whatever a round listed
/// in it. Nothing may be concluded from that, least of all "no round ever
/// ran": no dedup hit is sound and no round starts until an operator has put
/// it back (`constellation fs restore-gc-pointer`), which is safe only while
/// every node is stopped.
fn pointer_lost() -> StoreError {
    StoreError::Meta(
        "gc/condemned.json is missing, so what GC is about to delete is unknown: no existing \
         chunk is relied on. A node writes it when it starts, if its version deletes no \
         chunks; otherwise stop every node, then run `constellation fs restore-gc-pointer`"
            .into(),
    )
}

/// What a dedup hit may conclude from the pointer (see [`CondemnedView`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DedupVerdict {
    /// The existing object may stand in for an upload.
    Sound,
    /// A GC round intends to delete it: upload the bytes (an unconditional
    /// PUT, which resurrects it if the delete already happened).
    Condemned,
    /// Undecided: the pointer changed between the last observation made
    /// before the existence answer and the read made after it (or nothing
    /// was observed before). Ask the existence question again now that
    /// the read precedes it (or upload the bytes).
    Unordered,
}

/// The condemned pointer as one upload path sees it: the last completed
/// read, kept so a dedup decision can tell whether the pointer moved
/// around its existence check.
///
/// # When the pointer is read, and why that is safe
///
/// DESIGN.md §14's handshake: a GC round `R` lists candidates, CAS-
/// publishes them as the pointer, waits one lease TTL, tails the log,
/// re-checks liveness, and deletes (each candidate at most once, never
/// one that is not on its own list). The pointer only matters to an
/// upload that finds its object *already there* and wants to rely on it
/// (a dedup hit): that is the one decision a deletion could invalidate.
///
/// Before plan 30's small-file fix every chunk upload GET the pointer
/// first, then asked S3 (a conditional create or a `HEAD`) — two serialized
/// round trips per unique file. Now:
///
/// 1. **The object turned out absent** (the create created it, or the
///    `HEAD` found nothing and the bytes were PUT): the pointer is not
///    read at all. With the object absent, a create and an unconditional
///    PUT have the same effect and the same result, and the pointer's
///    answer only ever chose between those two — so whatever it would
///    have said, the old order would have left the bucket in exactly this
///    state. (And no round deletes the new object: a round deletes each
///    of its candidates once, and an absent candidate was already
///    deleted; a new round lists it with a fresh modification time, far
///    inside `gc.horizon`.)
/// 2. **The object was there** (at time `t_e`): the pointer is read
///    *after* that answer (at `t_r > t_e`), and
///    - it lists the hash → upload the bytes unconditionally, exactly the
///      old path for a condemned hash;
///    - it is absent → an error ([`create_pointer`]): the upload fails and
///      its row stays pending;
///    - it does not list the hash and has the same identity as an
///      observation *completed before the existence request was sent*
///      (`t_s < t_e`) → no publication landed in `(t_s, t_r)`. The round
///      whose list was current throughout does not list the hash, so it
///      deletes nothing of it; earlier rounds finished before that list
///      was published, i.e. before `t_e`, when the object existed. So the
///      object still exists at `t_r`: again an execution of the old
///      order (read at `t_r`, object found right after);
///    - otherwise (the pointer moved, or nothing was observed before) →
///      [`DedupVerdict::Unordered`]: a deletion by a round that a newer
///      round already superseded could have fallen between `t_e` and
///      `t_r`, so the hit is not relied on. The caller asks again — a
///      `HEAD` sent after this read (at `t_h > t_r`): found, that is the
///      old order exactly (read at `t_r`, not condemned, object found
///      after it); absent, it uploads the bytes. (Uploading is never less
///      safe than a hit either: it only makes the object present with a
///      fresher modification time, and GC's choices depend on nothing
///      else.)
///
/// Every execution of the new order is therefore one the old order could
/// produce, so the old order's argument (the horizon, the TTL wait, the
/// post-wait tail and re-check) carries over unchanged. Same premise as
/// before: the deletes of a round happen while its own list is current
/// (the `_gc` singleton lease; the pointer's CAS stops two holders from
/// both advancing the epoch).
///
/// Reads use `If-None-Match` with the last observation's ETag, so an
/// unchanged pointer (the common case: rounds are daily) answers `304`
/// with no body; a store that ignores the header answers `200` and the
/// identity is compared from the body instead. Callers that wait for a read
/// at the same time share one: it must only have *started* after each
/// caller's existence answer.
#[derive(Debug)]
pub struct CondemnedView {
    last: std::sync::Mutex<Option<Observation>>,
    /// Reads started so far.
    started: std::sync::atomic::AtomicU64,
    /// The number of the last read that succeeded; held across a read.
    turn: tokio::sync::Mutex<u64>,
    /// See [`Self::grace_ms`].
    grace: std::sync::Mutex<Option<u64>>,
    /// The last read that S3 answered found no pointer.
    lost: std::sync::atomic::AtomicBool,
    /// See [`Self::proofs_since`].
    since: std::sync::Mutex<HonourMs>,
    /// Set once a store refused a conditional GET outright: plain GETs.
    unconditional: std::sync::atomic::AtomicBool,
}

impl Default for CondemnedView {
    fn default() -> Self {
        Self {
            last: Default::default(),
            started: Default::default(),
            turn: Default::default(),
            grace: Default::default(),
            lost: Default::default(),
            since: std::sync::Mutex::new(HonourMs(i64::MIN)),
            unconditional: Default::default(),
        }
    }
}

impl CondemnedView {
    /// Nothing asked before this proves that S3 still has a chunk. It moves
    /// when a pointer published after the last one read names no grace: an
    /// older version's round wrote it, which does not wait for the grace that
    /// proofs rest on. Such a collector must not run at all; this only limits
    /// what one can do.
    pub fn proofs_since(&self) -> HonourMs {
        *self.since.lock().unwrap()
    }

    /// The identity of the last completed read, taken *before* sending
    /// the existence request a later [`Self::verdict`] judges.
    pub fn snapshot(&self) -> Option<PointerId> {
        self.last.lock().unwrap().as_ref().map(|o| o.id)
    }

    /// The grace every round observes that this view must reckon with: the
    /// smallest value read so far. The published value only grows, but a
    /// round that published a smaller one may have run between a proof and
    /// the read of the larger one. `None`: no value read, or the last read
    /// found none.
    pub fn grace_ms(&self) -> Option<u64> {
        *self.grace.lock().unwrap()
    }

    /// The pointer's identity and the hashes it lists, from a read that starts after this call.
    pub(crate) async fn listed(
        &self,
        store: &Arc<dyn ObjectStore>,
    ) -> Result<(PointerId, Arc<std::collections::HashSet<String>>), StoreError> {
        let now = self.read(store).await?;
        Ok((now.id, now.hashes))
    }

    /// Learn the grace if it is not known yet: one read.
    pub(crate) async fn learn_grace(
        &self,
        store: &Arc<dyn ObjectStore>,
    ) -> Result<Option<u64>, StoreError> {
        if self.grace_ms().is_none() {
            self.read(store).await?;
        }
        Ok(self.grace_ms())
    }

    /// What the last read found, and when.
    pub fn look(&self) -> Option<PointerLook> {
        let last = self.last.lock().unwrap();
        last.as_ref().map(PointerLook::from)
    }

    /// Make the last read `by_ms` older, as if that much time had passed.
    #[doc(hidden)]
    pub(crate) fn age(&self, by_ms: i64) {
        if let Some(last) = self.last.lock().unwrap().as_mut() {
            last.asked = HonourMs(last.asked.0.saturating_sub(by_ms));
        }
    }

    /// Read the pointer again unless the last read is `enough`. Callers that
    /// arrive during a read judge that one first.
    pub(crate) async fn look_unless(
        &self,
        store: &Arc<dyn ObjectStore>,
        enough: impl Fn(&PointerLook) -> bool,
    ) -> Result<(), StoreError> {
        let turn = self.turn.lock().await;
        if self.look().is_some_and(|look| enough(&look)) {
            return Ok(());
        }
        self.read_in_turn(turn, store).await.map(|_| ())
    }

    /// Read the pointer (conditionally on the last observation's ETag) and
    /// remember it, or share the read of a caller ahead in line.
    async fn read(&self, store: &Arc<dyn ObjectStore>) -> Result<Observation, StoreError> {
        use std::sync::atomic::Ordering::SeqCst;
        let before = self.started.load(SeqCst);
        let turn = self.turn.lock().await;
        if *turn > before {
            if let Some(shared) = self.last.lock().unwrap().clone() {
                return Ok(shared);
            }
        }
        self.read_in_turn(turn, store).await
    }

    async fn read_in_turn(
        &self,
        mut turn: tokio::sync::MutexGuard<'_, u64>,
        store: &Arc<dyn ObjectStore>,
    ) -> Result<Observation, StoreError> {
        let number = self
            .started
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            + 1;
        let asked = constellation_platform::clock::protocol().honour();
        // Others wait for their turn, and an answer that comes later than any
        // proof lives is of no use.
        let limit = std::time::Duration::from_millis(replicix_objcas::lease::lease_ttl_ms() / 2);
        let read = tokio::time::timeout(limit, self.read_now(store))
            .await
            .map_err(|elapsed| object_store::Error::Generic {
                store: "gc/condemned.json",
                source: elapsed.into(),
            })??;
        let observed = Observation { asked, ..read };
        self.lost.store(false, std::sync::atomic::Ordering::Relaxed);
        let before = self.last.lock().unwrap().replace(observed.clone());
        if observed.grace_ms.is_none() && before.is_some_and(|b| b.id.epoch < observed.id.epoch) {
            tracing::error!(
                epoch = observed.id.epoch,
                "an older version's GC round published gc/condemned.json: it must not run on this \
                 filesystem any more"
            );
            *self.since.lock().unwrap() = constellation_platform::clock::protocol().honour();
        }
        {
            let mut grace = self.grace.lock().unwrap();
            *grace = match (*grace, observed.grace_ms) {
                (Some(known), Some(read)) => Some(known.min(read)),
                (_, read) => read,
            };
        }
        *turn = number;
        Ok(observed)
    }

    /// Whether the pointer is missing, as the last answer said (for status).
    pub fn is_lost(&self) -> bool {
        self.lost.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn lost(&self) -> StoreError {
        self.lost.store(true, std::sync::atomic::Ordering::Relaxed);
        pointer_lost()
    }

    async fn read_now(&self, store: &Arc<dyn ObjectStore>) -> Result<Observation, StoreError> {
        let cached = self.last.lock().unwrap().clone();
        let conditional = !self
            .unconditional
            .load(std::sync::atomic::Ordering::Relaxed);
        let if_none_match = cached
            .as_ref()
            .filter(|_| conditional)
            .and_then(|o| o.e_tag.clone());
        let options = object_store::GetOptions {
            if_none_match: if_none_match.clone(),
            ..Default::default()
        };
        let result = match store.get_opts(&layout::gc_condemned(), options).await {
            Err(object_store::Error::NotModified { .. }) => {
                if let Some(cached) = cached {
                    return Ok(cached);
                }
                // A 304 with nothing cached cannot happen (no ETag was
                // sent); read plainly.
                store.get(&layout::gc_condemned()).await
            }
            Err(object_store::Error::NotFound { .. }) => {
                return Err(self.lost());
            }
            Err(_) if if_none_match.is_some() => {
                // Maybe a store that rejects the conditional header: read
                // plainly, and if that works, stop sending it (comparing
                // the body's identity is enough). A plain read failing too
                // is the store's transient error, reported as such.
                let plain = store.get(&layout::gc_condemned()).await;
                if matches!(&plain, Ok(_) | Err(object_store::Error::NotFound { .. })) {
                    self.unconditional
                        .store(true, std::sync::atomic::Ordering::Relaxed);
                }
                if let Err(object_store::Error::NotFound { .. }) = plain {
                    return Err(self.lost());
                }
                plain
            }
            other => other,
        }?;
        let e_tag = result.meta.e_tag.clone();
        let list: CondemnedList = serde_json::from_slice(&result.bytes().await?)?;
        Ok(Observation {
            id: PointerId {
                epoch: list.epoch,
                published_ms: list.published_ms,
            },
            asked: HonourMs(i64::MIN), // the caller knows
            e_tag,
            hashes: Arc::new(list.hashes.into_iter().collect()),
            grace_ms: list.grace_ms.filter(|ms| *ms > 0),
        })
    }

    /// Judge a dedup hit on `hash`: read the pointer now — after the
    /// existence answer — and compare it with `before`, the
    /// [`Self::snapshot`] taken before that request was sent. See the
    /// type's doc for the argument.
    pub async fn verdict(
        &self,
        store: &Arc<dyn ObjectStore>,
        hash: &ChunkHash,
        before: Option<PointerId>,
    ) -> Result<DedupVerdict, StoreError> {
        let now = self.read(store).await?;
        if now.hashes.contains(&hash.to_hex()) {
            return Ok(DedupVerdict::Condemned);
        }
        if now.grace_ms.is_none() {
            return Ok(DedupVerdict::Condemned);
        }
        if before == Some(now.id) {
            return Ok(DedupVerdict::Sound);
        }
        Ok(DedupVerdict::Unordered)
    }
}

/// CAS-publish a replacement pointer. Concurrent GC holders cannot both
/// advance the epoch even if lease fencing is accidentally bypassed.
///
/// The published grace is the larger of `grace_ms` (this round's own) and
/// the current pointer's; the round must wait for the value this returns.
pub async fn publish_condemned(
    store: &Arc<dyn ObjectStore>,
    hashes: Vec<String>,
    published_ms: i64,
    grace_ms: u64,
) -> Result<CondemnedList, StoreError> {
    let (seen, tag) = current_condemned(store).await?;
    let list = CondemnedList {
        epoch: next_epoch(&seen)?,
        hashes,
        published_ms,
        grace_ms: Some(grace_ms.max(seen.grace_ms.unwrap_or(0))),
    };
    replace_condemned(store, list, PutMode::Update(tag)).await
}

/// The pointer of a new file system: epoch 0, nothing condemned, and
/// `grace_ms` as the grace every round observes from the start. One that is
/// there already stays. Whether it was created.
pub async fn create_pointer(
    store: &Arc<dyn ObjectStore>,
    grace_ms: u64,
) -> Result<bool, StoreError> {
    let list = CondemnedList {
        published_ms: replicix_objcas::lease::now_unix_ms(),
        grace_ms: Some(grace_ms),
        ..CondemnedList::default()
    };
    match replace_condemned(store, list, PutMode::Create).await {
        Ok(_) => Ok(true),
        Err(StoreError::CasConflict) => Ok(false),
        Err(error) => Err(error),
    }
}

/// The pointer is plain JSON in the bucket: a corrupt or hostile epoch at
/// `u64::MAX` must not wrap to 0 (the epoch is what orders condemned lists)
/// — refuse it instead.
fn next_epoch(list: &CondemnedList) -> Result<u64, StoreError> {
    list.epoch.checked_add(1).ok_or_else(|| {
        StoreError::Meta("gc/condemned.json: epoch exhausted; the pointer is corrupt".into())
    })
}

async fn current_condemned(
    store: &Arc<dyn ObjectStore>,
) -> Result<(CondemnedList, UpdateVersion), StoreError> {
    match store.get(&layout::gc_condemned()).await {
        Ok(result) => {
            let version = UpdateVersion {
                e_tag: result.meta.e_tag.clone(),
                version: result.meta.version.clone(),
            };
            let list = serde_json::from_slice(&result.bytes().await?)?;
            Ok((list, version))
        }
        Err(object_store::Error::NotFound { .. }) => Err(pointer_lost()),
        Err(error) => Err(error.into()),
    }
}

/// Plan 30 §M4 item 1 (`replicix_objcas::cas`): a 409 retries the same
/// attempt, and a 412/404 is a lost race unless the pointer is this very list
/// (epoch, hashes and a millisecond timestamp: our own earlier attempt
/// landed behind a retried 5xx or a lost reply).
async fn replace_condemned(
    store: &Arc<dyn ObjectStore>,
    list: CondemnedList,
    mode: PutMode,
) -> Result<CondemnedList, StoreError> {
    match replicix_objcas::cas::put_conditional(
        store.as_ref(),
        &layout::gc_condemned(),
        serde_json::to_vec(&list)?.into(),
        mode,
        replicix_objcas::cas::Verify::Body,
    )
    .await?
    {
        replicix_objcas::cas::CasPut::Won(_) => Ok(list),
        replicix_objcas::cas::CasPut::Lost | replicix_objcas::cas::CasPut::Missing => {
            Err(StoreError::CasConflict)
        }
    }
}

/// Plan 28 S7b: the metadata packs a GC round intends to delete or
/// rewrite, as hex pack hashes (`hashes`). Same handshake as chunks: the
/// list is published before the grace wait, and a tree publisher never
/// deduplicates a node against a pack on it (and re-checks right before
/// its commit CAS). Written only by the `_gc` singleton-lease holder.
pub async fn read_condemned_packs(
    store: &Arc<dyn ObjectStore>,
) -> Result<std::collections::HashSet<crate::packs::PackHash>, StoreError> {
    match store.get(&layout::gc_condemned_packs()).await {
        Ok(result) => {
            let list: CondemnedList = serde_json::from_slice(&result.bytes().await?)?;
            Ok(list
                .hashes
                .iter()
                .filter_map(|hex| crate::packs::PackHash::from_hex(hex))
                .collect())
        }
        Err(object_store::Error::NotFound { .. }) => Ok(Default::default()),
        Err(error) => Err(error.into()),
    }
}

/// Replace the condemned-pack list (an empty set clears it).
pub async fn publish_condemned_packs(
    store: &Arc<dyn ObjectStore>,
    packs: &std::collections::HashSet<crate::packs::PackHash>,
    epoch: u64,
    published_ms: i64,
) -> Result<(), StoreError> {
    let mut hashes: Vec<String> = packs.iter().map(|pack| pack.to_hex()).collect();
    hashes.sort();
    let list = CondemnedList {
        epoch,
        hashes,
        published_ms,
        grace_ms: None,
    };
    store
        .put(
            &layout::gc_condemned_packs(),
            PutPayload::from(serde_json::to_vec(&list)?),
        )
        .await?;
    Ok(())
}

/// Plan 29 M3a: the `blobs/*` hashes a GC round intends to delete, as
/// hex blob hashes. Same handshake shape as
/// [`read_condemned_packs`]/[`publish_condemned_packs`]: published
/// before the grace wait, and a tree publisher never references a blob
/// on this list without re-checking right before its commit CAS.
/// Written only by the `_gc` singleton-lease holder.
pub async fn read_condemned_blobs(
    store: &Arc<dyn ObjectStore>,
) -> Result<std::collections::HashSet<constellation_mtree::BlobHash>, StoreError> {
    match store.get(&layout::gc_condemned_blobs()).await {
        Ok(result) => {
            let list: CondemnedList = serde_json::from_slice(&result.bytes().await?)?;
            Ok(list
                .hashes
                .iter()
                .filter_map(|hex| {
                    constellation_mtree::NodeHash::from_hex(hex)
                        .map(|h| constellation_mtree::BlobHash(h.0))
                })
                .collect())
        }
        Err(object_store::Error::NotFound { .. }) => Ok(Default::default()),
        Err(error) => Err(error.into()),
    }
}

/// Replace the condemned-blob list (an empty set clears it).
pub async fn publish_condemned_blobs(
    store: &Arc<dyn ObjectStore>,
    blobs: &std::collections::HashSet<constellation_mtree::BlobHash>,
    epoch: u64,
    published_ms: i64,
) -> Result<(), StoreError> {
    let mut hashes: Vec<String> = blobs
        .iter()
        .map(|hash| constellation_mtree::NodeHash(hash.0).to_hex())
        .collect();
    hashes.sort();
    let list = CondemnedList {
        epoch,
        hashes,
        published_ms,
        grace_ms: None,
    };
    store
        .put(
            &layout::gc_condemned_blobs(),
            PutPayload::from(serde_json::to_vec(&list)?),
        )
        .await?;
    Ok(())
}

pub async fn append_journal(
    store: &Arc<dyn ObjectStore>,
    entry: &GcJournalEntry,
) -> Result<(), StoreError> {
    let key = layout::gc_journal(entry.ts, &uuid::Uuid::new_v4().to_string());
    // The key is fresh (a uuid), so an object already there can only be
    // this very write landed behind a lost reply; a 409 (the OVH run's
    // finding 5: some stores answer a conditional write with 409 before
    // settling) retries rather than failing the GC round.
    replicix_objcas::cas::create_content_addressed(
        store.as_ref(),
        &key,
        serde_json::to_vec(entry)?.into(),
    )
    .await?;
    Ok(())
}

/// Plan 32 §6.1: what a chunk GC round's LIST of `chunks/` saw — every
/// chunk object and their stored (physical: compressed, sealed) bytes —
/// and when. The space-accounting index turns logical bytes into an
/// *estimate* of physical ones with it; nothing else reads it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChunkCensus {
    pub chunk_objects: u64,
    pub physical_bytes: u64,
    /// When the LIST ran (unix ms).
    pub as_of_ms: i64,
}

/// The newest round's census, at `gc/summary.json` (overwritten by every
/// round that completes its mark: one PUT a round).
pub async fn write_chunk_census(
    store: &Arc<dyn ObjectStore>,
    census: &ChunkCensus,
) -> Result<(), StoreError> {
    store
        .put(&layout::gc_summary(), serde_json::to_vec(census)?.into())
        .await?;
    Ok(())
}

/// The last census written, if any round has written one.
pub async fn read_chunk_census(
    store: &Arc<dyn ObjectStore>,
) -> Result<Option<ChunkCensus>, StoreError> {
    match store.get(&layout::gc_summary()).await {
        Ok(result) => Ok(Some(serde_json::from_slice(&result.bytes().await?)?)),
        Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    /// The OVH run's finding 5: a 409 on the GC journal's create-if-
    /// absent is retried, not a failed round.
    #[tokio::test]
    async fn a_409_on_the_gc_journal_append_retries() {
        use crate::faulty::{Calls, Fault, FaultyStore, OpKind};
        let faulty = FaultyStore::new();
        let store: Arc<dyn ObjectStore> = faulty.clone();
        faulty.script(OpKind::Put, "gc", Calls::First(2), Fault::Status(409));
        let entry = GcJournalEntry {
            key: "chunks/x".into(),
            rule: "test".into(),
            evidence: serde_json::Value::Null,
            ts: 1,
        };
        append_journal(&store, &entry).await.unwrap();
        assert_eq!(faulty.calls(OpKind::Put, "gc"), 3);
    }

    /// Plan 30 §M4 item 1: the condemned pointer's CAS under each error
    /// code. A 409 is retried; a publish that landed behind a 412 is ours;
    /// a genuine 412 (another GC round's pointer) is a conflict; a 500 is
    /// the store's error.
    #[tokio::test]
    async fn condemned_pointer_cas_error_codes() {
        use crate::faulty::{Calls, Fault, FaultyStore, OpKind};
        let faulty = FaultyStore::new();
        let store: Arc<dyn ObjectStore> = faulty.clone();
        create_pointer(&store, 60_000).await.unwrap();
        faulty.script(OpKind::Put, "condemned", Calls::Nth(1), Fault::Status(409));
        assert_eq!(
            publish_condemned(&store, vec![], 1, 60_000)
                .await
                .unwrap()
                .epoch,
            1
        );
        faulty.clear();
        faulty.script(
            OpKind::Put,
            "condemned",
            Calls::Nth(1),
            Fault::AppliedThen(412),
        );
        assert_eq!(
            publish_condemned(&store, vec![], 2, 60_000)
                .await
                .unwrap()
                .epoch,
            2
        );
        faulty.clear();
        faulty.script(OpKind::Put, "condemned", Calls::Nth(1), Fault::Status(412));
        assert!(matches!(
            publish_condemned(&store, vec![], 3, 60_000).await,
            Err(StoreError::CasConflict)
        ));
        faulty.clear();
        faulty.script(OpKind::Put, "condemned", Calls::Nth(1), Fault::Status(500));
        assert!(matches!(
            publish_condemned(&store, vec![], 4, 60_000).await,
            Err(StoreError::ObjectStore(_))
        ));
        assert_eq!(read_condemned(&store).await.unwrap().unwrap().epoch, 2);
    }

    #[tokio::test]
    async fn condemned_pointer_advances_and_is_queryable() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        create_pointer(&store, 60_000).await.unwrap();
        let hash = ChunkHash::of(b"race");
        let first = publish_condemned(&store, vec![hash.to_hex()], 10, 60_000)
            .await
            .unwrap();
        let second = publish_condemned(&store, Vec::new(), 20, 60_000)
            .await
            .unwrap();
        assert_eq!(first.epoch, 1);
        assert_eq!(second.epoch, 2);
        let view = CondemnedView::default();
        assert_eq!(
            view.verdict(&store, &hash, None).await.unwrap(),
            DedupVerdict::Unordered,
            "nothing observed before the existence answer"
        );
        let before = view.snapshot();
        assert_eq!(
            view.verdict(&store, &hash, before).await.unwrap(),
            DedupVerdict::Sound
        );
    }
}

#[cfg(test)]
mod grace_tests {
    use super::*;
    use object_store::memory::InMemory;

    async fn bucket() -> Arc<dyn ObjectStore> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        create_pointer(&store, 10).await.unwrap();
        store
    }

    async fn published(store: &Arc<dyn ObjectStore>) -> CondemnedList {
        read_condemned(store).await.unwrap().unwrap()
    }

    #[tokio::test]
    async fn a_published_grace_never_decreases() {
        let store = bucket().await;
        for (own, expected) in [(10, 10), (60, 60), (10, 60)] {
            let list = publish_condemned(&store, vec![], 1, own).await.unwrap();
            assert_eq!(list.grace_ms, Some(expected), "a round of {own}");
            assert_eq!(published(&store).await.grace_ms, Some(expected));
        }
    }

    #[tokio::test]
    async fn a_view_learns_the_grace_the_filesystem_was_created_with() {
        let store = bucket().await;
        let view = CondemnedView::default();
        assert_eq!(view.grace_ms(), None);
        assert_eq!(view.learn_grace(&store).await.unwrap(), Some(10));
        assert_eq!(published(&store).await.epoch, 0);
    }

    /// A round that observed the smaller value may have run before the
    /// larger one was published.
    #[tokio::test]
    async fn a_view_keeps_the_smallest_grace_it_has_read() {
        let store = bucket().await;
        let view = CondemnedView::default();
        for (own, expected) in [(10, 10), (60, 10)] {
            publish_condemned(&store, vec![], 1, own).await.unwrap();
            view.listed(&store).await.unwrap();
            assert_eq!(view.grace_ms(), Some(expected));
        }
    }

    #[tokio::test]
    async fn a_pointer_without_a_grace_condemns_every_hit() {
        let store = bucket().await;
        let hash = ChunkHash::of(b"x");
        for grace in ["", r#","grace_ms":0"#] {
            let body = format!(r#"{{"epoch":3,"hashes":[],"published_ms":1{grace}}}"#);
            store
                .put(&layout::gc_condemned(), body.into())
                .await
                .unwrap();
            let view = CondemnedView::default();
            view.listed(&store).await.unwrap();
            assert_eq!(view.grace_ms(), None);
            let verdict = view.verdict(&store, &hash, view.snapshot()).await.unwrap();
            assert_eq!(verdict, DedupVerdict::Condemned);
        }
        // The next round publishes its own.
        publish_condemned(&store, vec![], 2, 60).await.unwrap();
        let view = CondemnedView::default();
        assert_eq!(view.learn_grace(&store).await.unwrap(), Some(60));
        let verdict = view.verdict(&store, &hash, view.snapshot()).await.unwrap();
        assert_eq!(verdict, DedupVerdict::Sound);
    }

    /// A lost pointer is not "no round has run": what the last round listed
    /// is lost with it. The same for a process that never saw one.
    #[tokio::test]
    async fn a_missing_pointer_makes_no_hit_sound_and_starts_no_round() {
        let store = bucket().await;
        let hash = ChunkHash::of(b"x");
        let seen = CondemnedView::default();
        seen.learn_grace(&store).await.unwrap();
        store.delete(&layout::gc_condemned()).await.unwrap();
        for view in [seen, CondemnedView::default()] {
            let verdict = view.verdict(&store, &hash, view.snapshot()).await;
            assert!(matches!(verdict, Err(StoreError::Meta(_))), "{verdict:?}");
            assert!(view.learn_grace(&store).await.is_err() || view.grace_ms().is_some());
        }
        assert!(publish_condemned(&store, vec![], 1, 60).await.is_err());
        assert!(
            read_condemned(&store).await.unwrap().is_none(),
            "not made up"
        );
    }

    #[tokio::test]
    async fn creating_a_pointer_leaves_an_existing_one() {
        let store = bucket().await;
        publish_condemned(&store, vec!["aa".into()], 1, 60)
            .await
            .unwrap();
        create_pointer(&store, 10).await.unwrap();
        assert_eq!(published(&store).await.hashes, ["aa"]);
    }

    /// A look proves what was so when it was asked, not when S3 answered.
    #[tokio::test]
    async fn a_look_is_stamped_before_its_request() {
        use object_store::throttle::{ThrottleConfig, ThrottledStore};
        let slow = ThrottleConfig {
            wait_get_per_call: std::time::Duration::from_millis(50),
            ..Default::default()
        };
        let store: Arc<dyn ObjectStore> = Arc::new(ThrottledStore::new(
            object_store::memory::InMemory::new(),
            slow,
        ));
        create_pointer(&store, 10_000).await.unwrap();
        let view = CondemnedView::default();
        view.listed(&store).await.unwrap();
        let answered = constellation_platform::clock::protocol().honour();
        assert!(answered.0 - view.look().unwrap().asked.0 >= 50);
    }

    /// Callers waiting together share a read, but only one that started
    /// after they asked.
    #[tokio::test(start_paused = true)]
    async fn a_shared_pointer_read_starts_after_every_caller_asked() {
        use crate::faulty::{FaultyStore, OpKind};
        use object_store::throttle::{ThrottleConfig, ThrottledStore};
        let faulty = FaultyStore::new();
        let bucket: Arc<dyn ObjectStore> = faulty.clone();
        let store: Arc<dyn ObjectStore> = Arc::new(ThrottledStore::new(
            bucket,
            ThrottleConfig {
                wait_get_per_call: std::time::Duration::from_millis(50),
                ..Default::default()
            },
        ));
        create_pointer(&store, 10).await.unwrap();
        let view = CondemnedView::default();
        let gets = || faulty.calls(OpKind::Get, "condemned");
        let before = gets();
        let all = futures::future::join_all((0..50).map(|_| view.listed(&store))).await;
        assert!(all.iter().all(Result::is_ok));
        assert_eq!(gets() - before, 2, "the first one's, then one for the rest");
        view.listed(&store).await.unwrap();
        assert_eq!(gets() - before, 3, "a later caller reads again");
    }
}
