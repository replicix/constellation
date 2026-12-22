//! How long "S3 holds this chunk" stays true: the proof that lets a write
//! skip an upload, and why it expires.
//!
//! A cached chunk whose content is written again is not uploaded again
//! while the cache holds a proof that S3 has it. The proof used to be a
//! flag that never went away. Bucket GC deletes a chunk that no manifest
//! names and tells no cache, so a file deleted, collected, and written
//! again from the cache was published naming a chunk the bucket lacked.
//!
//! # The rule
//!
//! - A proof is this node's own PUT of the chunk, or an existence check of
//!   it that the condemned pointer judged (`ChunkStore::put_chunk_mode`,
//!   `ChunkStore::chunk_durable`), or a peer's such request that this node
//!   asked for (a chunk handoff). An S3 GET is not one: it did not read the
//!   pointer, so a round may already have condemned the chunk. A peer's
//!   unasked report is not one by itself: this node cannot say when S3
//!   answered. See "A peer's report" below.
//! - Its stamp ([`asked_now`]) is taken before the request is sent.
//! - It is good for less than half the grace ([`life_ms`]): the time every GC
//!   round waits between its list and its deletes, which the condemned pointer
//!   publishes. The pointer exists from the creation of the file system, its
//!   grace never decreases, and a round whose own TTL is shorter waits the
//!   published one. Where chunks are deleted, nothing is a proof while the
//!   grace is unknown, a pointer that names none condemns every chunk, and a
//!   missing one is an error: an existing chunk is not relied on and its row
//!   stays pending. While none is deleted (ADR-95) see [`life_ms`].
//! - Past that, or without a proof, the chunk is enrolled as a pending upload
//!   again, and the upload pass asks S3: one `HEAD` and one pointer read (usually a
//!   `304`), and the bytes only if S3 lacks the chunk or GC condemned it.
//! - The clock is HONOUR, not WAIT: a proof is a right this node uses up,
//!   so the reading must never under-count. HONOUR counts a suspend and WAIT
//!   does not, so on WAIT a proof would survive a night's sleep. A backward
//!   step of the wall clock does not reach it: HONOUR never runs backwards
//!   (`constellation_types::clock::HonourMs`), and a forward step only ends
//!   proofs early.
//! - An older version's round waits no published grace. It must not run on the
//!   file system at all; a node that sees its pointer, a newer one without a
//!   grace, drops every proof and look it has.
//!
//! # Why a round cannot delete a chunk under a fresh proof
//!
//! Let the request be sent at `t0`, and let S3's answer and the pointer read
//! make the verdict. A round lists its candidates, publishes them as the
//! condemned pointer (at `tp`), waits the grace `G`, tails the log to its
//! head (at `tt >= tp + G`), and deletes what no manifest names.
//!
//! - *`tp` before the verdict.* The pointer lists the chunk, so the verdict
//!   is "upload again". The object is then newer than the one the round
//!   marked, and the sweep's `HEAD` keeps it.
//! - *`tp` after the verdict*, also when the round had listed the chunk
//!   before it: `tt >= t0 + G`. The proof is used before `t0 + G/2`, so
//!   the row that names the chunk has the other half of the grace to reach
//!   the log, and the round's second tail then finds it.
//! - *A suspend between the check and the use* ages the proof, because the
//!   clock counts it.
//!
//! The rule above judges a proof when a row is **made**. The row can leave
//! much later: `crate::ship_gate` judges it again then, and bounds the time
//! from there to the log.
//!
//! "The pointer does not list the chunk" counts for something only if no
//! round deletes a chunk that the current pointer does not list. With two
//! collectors that is **not** so: a delete of an old round that was sent, or
//! decided, before another round took over can land after a newer list has
//! dropped the chunk. If it lands before a `HEAD`, the `HEAD` finds the chunk
//! gone, and the pointer alone does not tell. If it lands after, both are
//! wrong; that is "A delete already on its way" below. So the two rules that
//! take a read of the pointer for a look at the chunk (the next section, also
//! for the rows of a forward in `crate::ship_gate`, and the watch of
//! [`crate::chunk_claims`]) hold only under
//! [`crate::gc::unlisted_chunks_are_safe`]: today because no chunk is deleted
//! at all (ADR-95). Otherwise they ask S3 for the chunk.
//!
//! # A peer's report
//!
//! A peer that has put a forwarded chunk into S3 says so, and names the
//! condemned pointer it had read **before** its request ([`vouched`]). That is
//! a proof here if this node's own last read, sent at `s`, found the same
//! publication, which does not list the chunk, and `s` is still good as any
//! stamp is. The proof is then stamped `s`:
//!
//! - The pointer was the same one before the peer's request and at `s`, and no
//!   publication comes twice. So any other round publishes after `s` and
//!   deletes after `s + G`, and the round of this pointer did not list the
//!   chunk. No clock of the peer's is used.
//! - *A slow or repeated report* changes nothing: it names the pointer of its
//!   request, and `s` does not depend on when it arrives. Stamped at its
//!   arrival instead, it could pass just before the delete of a round that
//!   published after `s`.
//! - *A peer that sleeps* between its read and its request, while a round
//!   lists and deletes: by then `s` has expired, and the next read finds
//!   another pointer.
//! - *A restored pointer* starts again at epoch 0, so the epoch alone does not
//!   identify a publication; the publication time and the ETag count too.
//!
//! `s` must have half its life left ([`is_young`]), or the pointer is read
//! again first: the row has yet to ship on this proof.
//!
//! In every other case (no pointer named, another one, the chunk listed, no
//! grace known) this node asks S3 itself, and the row stays pending until S3
//! has answered.
//!
//! # What is still open
//!
//! These cases still lose the chunk, and were open before the rule too. The
//! test named is ignored, in `view/pending_row_tests/gc_tests.rs`.
//!
//! - **A delete already on its way.** The sweep's `HEAD` and `DELETE` are
//!   two requests. A chunk uploaded again between them is deleted, although
//!   its uploader did what the pointer asked and holds a fresh proof. A
//!   delete bound to the ETag would not help: the same bytes normally have
//!   the same ETag. DESIGN.md §14 rule 3 names this gap. Test:
//!   `a_chunk_uploaded_again_while_its_delete_is_on_the_way_survives`.
//! - **A chunk no row names yet** (an open session's, a scratch file's): see
//!   [`crate::chunk_claims`]. No test.

use constellation_fs_core::cache::DiskCache;
use constellation_store_s3::{ChunkStore, PointerLook, PointerSeen, StoreError};
use constellation_types::clock::HonourMs;
use replicix_chunkfmt::ChunkHash;

/// The stamp of a proof: take it before the request is sent.
pub(crate) fn asked_now() -> HonourMs {
    constellation_platform::clock::protocol().honour()
}

/// How long a proof is good: half the grace every GC round observes, and no
/// more than half this node's own lease TTL. `None`: `store` has not learned
/// the grace, so nothing is a proof yet. While no chunk is deleted at all
/// (ADR-95) there is nothing to wait for: an old file system's pointer without
/// a grace, or none, then leaves the own TTL, unless an older version's round,
/// which does delete, was seen at work.
pub(crate) fn life_ms(store: &ChunkStore) -> Option<u64> {
    let own = crate::lease::lease_ttl_ms();
    let grace = match store.gc_grace_ms() {
        Some(grace) => grace.min(own),
        None if store.chunks_are_deleted() || store.saw_an_older_round() => return None,
        None => own,
    };
    Some(grace / 2)
}

/// Whether a proof stamped `asked` is still good now.
pub(crate) fn is_good(asked: HonourMs, store: &ChunkStore) -> bool {
    asked > store.proofs_since()
        && life_ms(store).is_some_and(|life| good_at(asked, asked_now(), life))
}

/// The proof that a peer's report of `hash` gives this node, if any: the one
/// place that decides it (the module docs have the argument). `reported` is
/// the condemned pointer the peer had read before it asked S3, `look` this
/// node's own last read. The stamp is that read's, never the report's
/// arrival.
fn vouched(
    look: &PointerLook,
    reported: &PointerSeen,
    hash: &ChunkHash,
    now: HonourMs,
    life_ms: u64,
    unlisted_is_safe: bool,
) -> Option<HonourMs> {
    let good = unlisted_is_safe
        && look.seen.same_publication(reported)
        && !look.lists(hash)
        && good_at(look.asked, now, life_ms);
    good.then_some(look.asked)
}

/// Whether a read of the pointer stamped `asked` may still stamp another
/// chunk's proof: it has half its life left, for the row that needs the proof
/// to ship. With less, the row would find its proof run out and S3 be asked
/// for each chunk, which costs more than one more read of the pointer.
pub(crate) fn is_young(asked: HonourMs, store: &ChunkStore) -> bool {
    asked > store.proofs_since()
        && life_ms(store).is_some_and(|life| good_at(asked, asked_now(), life / 2))
}

/// [`vouched`] by this node's last read of the pointer; no request.
pub(crate) fn vouched_now(
    store: &ChunkStore,
    reported: Option<&PointerSeen>,
    hash: &ChunkHash,
) -> Option<HonourMs> {
    let look = store
        .pointer_look()
        .filter(|look| look.asked > store.proofs_since())?;
    vouched(
        &look,
        reported?,
        hash,
        asked_now(),
        life_ms(store)?,
        crate::gc::unlisted_chunks_are_safe(store),
    )
}

/// Read the pointer if the last read is too old to judge a report by, or
/// older than what the report names.
pub(crate) async fn look_for(store: &ChunkStore, reported: &PointerSeen) -> Result<(), StoreError> {
    store
        .look_unless(|look| {
            is_young(look.asked, store) && look.seen.id.to_parts().0 >= reported.id.to_parts().0
        })
        .await
}

/// Whether `cache` holds a proof that S3 has `hash` which is still good now.
/// The caller must also find no pending row for the hash.
pub(crate) fn is_fresh(cache: &DiskCache, store: &ChunkStore, hash: &ChunkHash) -> bool {
    cache
        .s3_proof(hash)
        .is_some_and(|asked| is_good(asked, store))
}

/// A stamp from the future is no proof: it is not from this clock.
fn good_at(asked: HonourMs, now: HonourMs, life_ms: u64) -> bool {
    let life = i64::try_from(life_ms).unwrap_or(i64::MAX);
    now.0
        .checked_sub(asked.0)
        .is_some_and(|age| (0..life).contains(&age))
}

#[cfg(test)]
mod tests {
    use super::*;
    use constellation_store_s3::{create_pointer, layout, publish_condemned};
    use object_store::{memory::InMemory, ObjectStoreExt};
    use std::sync::Arc;

    const G: u64 = 60_000;

    fn node(bucket: &Arc<dyn object_store::ObjectStore>) -> ChunkStore {
        ChunkStore::new(bucket.clone())
    }

    async fn look(node: &ChunkStore) -> PointerLook {
        node.condemned_now().await.unwrap();
        node.pointer_look().unwrap()
    }

    async fn bucket() -> Arc<dyn object_store::ObjectStore> {
        let bucket: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        create_pointer(&bucket, G).await.unwrap();
        bucket
    }

    fn at(look: &PointerLook, later_ms: i64) -> HonourMs {
        HonourMs(look.asked.0 + later_ms)
    }

    const LIFE: u64 = G / 2;

    /// However late the report arrives and however often: what counts is
    /// when this node read the pointer.
    #[tokio::test]
    async fn a_report_is_as_old_as_this_nodes_own_look() {
        let bucket = bucket().await;
        let hash = ChunkHash::of(b"x");
        let reported = look(&node(&bucket)).await.seen;
        let mine = look(&node(&bucket)).await;
        for later in [0, 10, LIFE as i64 - 1] {
            let proof = vouched(&mine, &reported, &hash, at(&mine, later), LIFE, true);
            assert_eq!(proof, Some(mine.asked), "{later} ms later");
        }
        for later in [-1, LIFE as i64, i64::from(u32::MAX)] {
            let proof = vouched(&mine, &reported, &hash, at(&mine, later), LIFE, true);
            assert_eq!(proof, None, "{later} ms later");
        }
    }

    #[tokio::test]
    async fn a_listed_chunk_is_not_vouched_for() {
        let bucket = bucket().await;
        let (listed, other) = (ChunkHash::of(b"listed"), ChunkHash::of(b"other"));
        publish_condemned(&bucket, vec![listed.to_hex()], 1, G)
            .await
            .unwrap();
        let reported = look(&node(&bucket)).await.seen;
        let mine = look(&node(&bucket)).await;
        assert!(vouched(&mine, &reported, &listed, mine.asked, LIFE, true).is_none());
        assert!(vouched(&mine, &reported, &other, mine.asked, LIFE, true).is_some());
    }

    /// An older version's round publishes a newer pointer without a grace: no
    /// proof or look from before it counts, not even once a grace is known
    /// again.
    #[tokio::test]
    async fn an_older_versions_round_ends_every_proof() {
        let bucket = bucket().await;
        let node = node(&bucket);
        let mine = look(&node).await;
        assert!(is_good(mine.asked, &node));
        let old = r#"{"epoch":1,"hashes":[],"published_ms":5}"#;
        bucket
            .put(&layout::gc_condemned(), old.into())
            .await
            .unwrap();
        look(&node).await;
        publish_condemned(&bucket, vec![], 6, G).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        let now = look(&node).await;
        assert!(!is_good(mine.asked, &node));
        assert!(is_good(now.asked, &node), "one made since does");
        assert!(vouched_now(&node, Some(&now.seen), &ChunkHash::of(b"x")).is_some());
    }

    /// A look that names the reported publication and is too old to vouch is
    /// taken again; a young one is not.
    #[tokio::test]
    async fn an_old_look_is_taken_again_for_a_report() {
        let bucket = bucket().await;
        let node = node(&bucket);
        let first = look(&node).await;
        look_for(&node, &first.seen).await.unwrap();
        assert_eq!(node.pointer_look().unwrap().asked, first.asked);
        // (Still good, and too old for a row that has yet to ship.)
        let life = life_ms(&node).unwrap() as i64;
        node.age_pointer_look(life * 3 / 4);
        assert!(is_good(node.pointer_look().unwrap().asked, &node));
        let aged = node.pointer_look().unwrap().asked;
        look_for(&node, &first.seen).await.unwrap();
        assert!(node.pointer_look().unwrap().asked > aged);
        assert!(vouched_now(&node, Some(&first.seen), &ChunkHash::of(b"x")).is_some());
    }

    /// Without a known grace nothing is a proof where chunks are deleted, or
    /// once an older version's round, which deletes, was seen.
    #[tokio::test]
    async fn an_unknown_grace_is_harmless_only_without_deletes() {
        let bucket: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let old = |epoch: u64| format!(r#"{{"epoch":{epoch},"hashes":[],"published_ms":5}}"#);
        let key = layout::gc_condemned();
        bucket.put(&key, old(1).into()).await.unwrap();
        let production = node(&bucket);
        let deleting = node(&bucket).resurrecting();
        for node in [&production, &deleting] {
            look(node).await;
        }
        assert!(life_ms(&production).is_some());
        assert!(life_ms(&deleting).is_none());
        bucket.put(&key, old(2).into()).await.unwrap();
        look(&production).await;
        assert!(life_ms(&production).is_none());
    }

    /// Chunk deletes switched on without a list that keeps a chunk for as long
    /// as a delete of it can land: only S3 can say whether it is still there.
    #[tokio::test]
    async fn nothing_is_vouched_for_while_an_unlisted_chunk_can_be_deleted() {
        let bucket = bucket().await;
        let hash = ChunkHash::of(b"x");
        let mine = look(&node(&bucket)).await;
        assert!(vouched(&mine, &mine.seen, &hash, mine.asked, LIFE, true).is_some());
        assert!(vouched(&mine, &mine.seen, &hash, mine.asked, LIFE, false).is_none());
    }

    /// A round between the peer's read and this node's, or the other way
    /// round.
    #[tokio::test]
    async fn a_pointer_that_moved_in_between_vouches_for_nothing() {
        let bucket = bucket().await;
        let hash = ChunkHash::of(b"x");
        let old = look(&node(&bucket)).await;
        publish_condemned(&bucket, vec![], 1, G).await.unwrap();
        let new = look(&node(&bucket)).await;
        assert!(vouched(&new, &old.seen, &hash, new.asked, LIFE, true).is_none());
        assert!(vouched(&old, &new.seen, &hash, old.asked, LIFE, true).is_none());
    }

    /// The same epoch again: a pointer that was lost and restored, with a
    /// round forgotten in between.
    #[tokio::test]
    async fn the_epoch_alone_does_not_identify_a_publication() {
        let bucket = bucket().await;
        let hash = ChunkHash::of(b"x");
        let peer = look(&node(&bucket)).await;
        bucket.delete(&layout::gc_condemned()).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        create_pointer(&bucket, G).await.unwrap();
        let mine = look(&node(&bucket)).await;
        assert_eq!(
            peer.seen.id.to_parts().0,
            mine.seen.id.to_parts().0,
            "setup"
        );
        assert!(vouched(&mine, &peer.seen, &hash, mine.asked, LIFE, true).is_none());

        let mut other_object = mine.seen.clone();
        other_object.e_tag = Some("another".into());
        assert!(vouched(&mine, &other_object, &hash, mine.asked, LIFE, true).is_none());
        other_object.e_tag = None;
        assert!(vouched(&mine, &other_object, &hash, mine.asked, LIFE, true).is_some());
    }

    /// The peer reads the pointer and sleeps. A round lists the chunk, waits
    /// and deletes it. The peer wakes up, finds or puts the chunk, and names
    /// what it had read. This node last looked before the round.
    #[tokio::test]
    async fn a_peer_that_slept_through_a_round_vouches_for_nothing() {
        let bucket = bucket().await;
        let hash = ChunkHash::of(b"x");
        let peer = look(&node(&bucket)).await;
        let sequencer = node(&bucket);
        let mine = look(&sequencer).await;
        publish_condemned(&bucket, vec![hash.to_hex()], 1, G)
            .await
            .unwrap();
        // The round published after `mine` was read and deletes a whole
        // grace later: half a grace before that, this look is worth nothing.
        let deleted = at(&mine, G as i64);
        assert!(vouched(&mine, &peer.seen, &hash, deleted, LIFE, true).is_none());
        let again = look(&sequencer).await;
        assert!(vouched(&again, &peer.seen, &hash, again.asked, LIFE, true).is_none());
    }

    #[test]
    fn a_proof_is_good_until_its_life_ends() {
        let at = |age: i64| good_at(HonourMs(1_000), HonourMs(1_000 + age), 30_000);
        assert!(at(0));
        assert!(at(29_999));
        assert!(!at(30_000));
        assert!(!at(86_400_000));
        assert!(!at(-1), "a stamp from the future");
        assert!(!good_at(HonourMs(i64::MIN), HonourMs(i64::MAX), 30_000));
    }
}
