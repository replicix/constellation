//! What keeps a chunk's bytes until the log names it: the claim of a
//! pending row that is being written ([`Enrol`]), and the watch over chunks
//! that only an open write session or a scratch file names
//! ([`watch_named`]).
//!
//! # Why named chunks are watched
//!
//! A session's sealed chunk and a scratch file's chunk are uploaded early,
//! so that a file larger than the cache can be written at all, but nothing
//! in the bucket says that they are needed: once older than the horizon (a
//! chunk that was in S3 before may be so at once), a GC round deletes them.
//! With the cached copy evicted, that would lose the bytes.
//!
//! So while such a chunk is named, the cache evicts it only under a good
//! proof ([`crate::s3_proof`]), and the watch renews the proofs before they
//! end, twice in a proof's life. One pointer read renews all of them: if
//! the last proof is still good when the read is answered, and the pointer
//! does not list the chunk, no round has listed it since that proof, and one
//! that publishes later waits the whole grace after the read. (That needs
//! [`crate::gc::unlisted_chunks_are_safe`]; else each chunk is asked for.) A listed chunk
//! is uploaded again, from the cache or from S3 itself, inside the grace the
//! round waits; the sweep then finds a newer object and keeps it.
//!
//! Still open: a node that cannot reach S3 for a whole grace period while a
//! round elsewhere lists and deletes a chunk it has already evicted. That
//! needs a chunk older than the horizon, and an outage or a suspend that
//! covers the round's wait but not its sweep. To be closed before
//! [`crate::gc::deletes_enabled`] lets a round delete chunks.

use constellation_fs_core::cache::{ChunkHold, ChunkState, DiskCache, NamedStatus};
use constellation_meta::{Meta, MetaError};
use constellation_store_s3::{ChunkPutMode, ChunkStore, PointerId, StoreError};
use replicix_chunkfmt::{ChunkHash, CompressionSetting};
use std::collections::HashMap;
use std::sync::{Arc, Weak};
use std::time::Duration;

/// A chunk that is being made `Dirty` for a pending row: not evictable, and
/// not demoted by another row's ack. Drop it once the row is written, or
/// given up: the entry is then demoted if no row names it.
pub(crate) struct Enrol {
    meta: Arc<Meta>,
    cache: Arc<DiskCache>,
    hash: ChunkHash,
    hold: Option<ChunkHold>,
}

impl Enrol {
    pub(crate) fn begin(cache: &Arc<DiskCache>, meta: &Arc<Meta>, hash: &ChunkHash) -> Self {
        Self {
            meta: meta.clone(),
            cache: cache.clone(),
            hash: *hash,
            hold: Some(cache.begin_enrol(hash)),
        }
    }

    pub(crate) fn hash(&self) -> ChunkHash {
        self.hash
    }
}

impl Drop for Enrol {
    fn drop(&mut self) {
        // First the hold, then the look at the rows: whoever wrote a row
        // under a hold of its own has written it by the time the last one
        // looks. (The others change nothing while a hold is left.)
        drop(self.hold.take());
        if let Err(error) = demote_if_settled(&self.cache, &self.meta, &self.hash) {
            tracing::warn!(hash = %self.hash, %error, "could not look for a chunk's pending rows; it stays Dirty");
        }
    }
}

/// `hash` lost a pending row: with none left, its `Dirty` copy becomes
/// evictable (`Pinned` again if it was).
///
/// The mark is read before the rows: a row written after this look comes with
/// a later mark or under a hold, and the demotion is refused.
pub(crate) fn demote_if_settled(
    cache: &DiskCache,
    meta: &Meta,
    hash: &ChunkHash,
) -> Result<(), MetaError> {
    let Some(mark) = cache.dirty_mark(hash) else {
        return Ok(());
    };
    if !meta.upload_pending_for_hash(hash)? {
        cache.demote_uploaded(hash, mark);
    }
    Ok(())
}

/// Whatever ends the watch task early (its runtime goes, a panic): the next
/// chunk that is named starts another. Until then a cached named chunk is not
/// evicted, for want of a proof.
struct Watching(Option<Weak<DiskCache>>);

impl Drop for Watching {
    fn drop(&mut self) {
        if let Some(cache) = self.0.take().and_then(|cache| cache.upgrade()) {
            cache.abandon_watch();
        }
    }
}

/// Renew the proofs of the named chunks until none is left. One task per
/// cache ([`DiskCache::begin_watch`]).
pub(crate) fn watch_named(
    cache: Weak<DiskCache>,
    store: Arc<ChunkStore>,
    compression: CompressionSetting,
) -> impl std::future::Future<Output = ()> {
    // Taken here: a task may be dropped before it ever ran.
    let watching = Watching(Some(cache.clone()));
    watch(watching, cache, store, compression)
}

async fn watch(
    mut watching: Watching,
    cache: Weak<DiskCache>,
    store: Arc<ChunkStore>,
    compression: CompressionSetting,
) {
    let mut watch = Watch::default();
    loop {
        // Without a known grace nothing is a proof: learn it first.
        let wait = match crate::s3_proof::life_ms(&store) {
            Some(life) => life / 2,
            None => crate::lease::lease_ttl_ms() / 4,
        };
        tokio::time::sleep(Duration::from_millis(wait.max(1))).await;
        let Some(cache) = cache.upgrade() else {
            return;
        };
        if cache.named_chunks().is_empty() && cache.end_watch() {
            watching.0 = None;
            return;
        }
        if let Err(error) = watch.renew(&cache, &store, compression).await {
            tracing::warn!(%error, "could not renew the proofs of unpublished chunks");
        }
    }
}

/// See the module docs.
#[derive(Default)]
pub(crate) struct Watch {
    /// Chunks this watch has uploaded again, and the pointer it did so
    /// under.
    saved: HashMap<ChunkHash, Option<PointerId>>,
}

impl Watch {
    pub(crate) async fn renew(
        &mut self,
        cache: &DiskCache,
        store: &ChunkStore,
        compression: CompressionSetting,
    ) -> Result<(), StoreError> {
        let asked = crate::s3_proof::asked_now();
        // Without deletes a pointer that is lost or cannot be read costs the
        // short cut, not the renewal: each chunk is asked for.
        let look = match store.condemned_now().await {
            Ok((pointer, listed)) => Some((pointer, listed)),
            Err(error) if store.chunks_are_deleted() => return Err(error),
            Err(error) => {
                tracing::debug!(%error, "renewing proofs without the condemned pointer");
                None
            }
        };
        let pointer = look.as_ref().map(|(pointer, _)| *pointer);
        let named = cache.named_chunks();
        let mut lost = 0;
        let mut failed = 0;
        let mut first = None;
        self.saved.retain(|_, saved_from| *saved_from == pointer);
        for chunk in named {
            // Not uploaded yet: its pending row brings the first proof.
            if chunk.state == Some(ChunkState::Dirty) {
                continue;
            }
            let hash = chunk.hash;
            let listed = look
                .as_ref()
                .is_some_and(|(_, listed)| listed.contains(&hash.to_hex()));
            let saved = self.saved.contains_key(&hash);
            let proven = chunk
                .proof
                .is_some_and(|proof| crate::s3_proof::is_good(proof, store));
            let vouched = pointer.is_some() && !listed;
            if proven && vouched && crate::gc::unlisted_chunks_are_safe(store) {
                cache.prove_in_s3(&hash, asked);
                continue;
            }
            // One chunk's failure must not cost the others their renewal.
            match prove_again(cache, store, compression, &chunk, listed, saved).await {
                Ok(Renewal::Uploaded) => {
                    self.saved.insert(hash, pointer);
                }
                Ok(Renewal::Found) => {}
                Ok(Renewal::Lost) => lost += 1,
                Err(error) => {
                    failed += 1;
                    first.get_or_insert(error);
                }
            }
        }
        cache.note_watch(lost, failed);
        match first {
            Some(error) => {
                tracing::warn!(
                    failed,
                    "could not renew the proofs of all unpublished chunks"
                );
                Err(error)
            }
            None => Ok(()),
        }
    }
}

enum Renewal {
    /// Nothing to do: S3 has it, or nothing needs it from there any more.
    Found,
    Uploaded,
    /// In neither the cache nor S3.
    Lost,
}

/// Ask S3 for `chunk`, and upload it if it is condemned or gone.
async fn prove_again(
    cache: &DiskCache,
    store: &ChunkStore,
    compression: CompressionSetting,
    chunk: &NamedStatus,
    listed: bool,
    saved: bool,
) -> Result<Renewal, StoreError> {
    let hash = chunk.hash;
    let asked = crate::s3_proof::asked_now();
    // One upload for each pointer: the round behind it finds that object,
    // and what it lists, or that it names no grace, says no more about the
    // chunk. It may have been about to delete the chunk all the same, so
    // only S3 can say that it is still there.
    let there = if saved {
        store.has_chunk(&hash).await?
    } else {
        !listed && store.chunk_durable(&hash).await?
    };
    if there {
        cache.prove_in_s3(&hash, asked);
        return Ok(Renewal::Found);
    }
    let cached = cache.get_verified(&hash).unwrap_or_else(|error| {
        tracing::warn!(%hash, %error, "could not read the cached copy of a condemned chunk");
        None
    });
    let asked = crate::s3_proof::asked_now();
    match cached {
        Some(data) => {
            store
                .put_chunk_mode(&hash, &data, compression, ChunkPutMode::Overwrite)
                .await?;
        }
        None if store.chunk_durable_or_saved(&hash, compression).await? => {}
        // Its file went, or was written again, while this asked.
        None if !cache.lacks_named(&hash) => return Ok(Renewal::Found),
        None => {
            tracing::error!(%hash, "a chunk of an unpublished file is in neither the cache nor S3");
            return Ok(Renewal::Lost);
        }
    }
    cache.prove_in_s3(&hash, asked);
    Ok(Renewal::Uploaded)
}
