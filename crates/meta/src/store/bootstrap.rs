//! Plan 29 M2's ingestion-based bootstrap-from-commit loader
//! (`ns_ingest_page`, `put_local_blob`, `apply_bootstrap_indexes`,
//! `clear_all_dirty`) and the fallback deposition's atomic namespace
//! swap (`replace_ns_from_rebuilt`, plan 30 §M3b).
//!
//! Bootstrap no longer reconstructs `TreeInode` rows and re-derives
//! `0x01`/`0x02` records through the ordinary write path: since M1,
//! `ns`'s key/value encoding *is* the published tree's (modulo the
//! local-vs-published spill of `0x01`/`0x03` payloads), so loading a
//! commit is a bulk copy of its keys, not a translation. The caller
//! (`cli::mtree_read::bootstrap_from_commit`) walks the tree with one
//! ordered cursor, converts each spilled payload's blob reference from
//! the bucket's addressing to this replica's local `blobs` keyspace, and
//! hands pages of `(key, value)` pairs to [`Meta::ns_ingest_page`], which
//! loads them with `fjall::Keyspace::start_ingestion` — bypassing the
//! write-transaction/dirty-tracking path entirely, which is exactly
//! right here: the loaded rows already equal the published tree, so
//! nothing about them is unpublished. [`Meta::clear_all_dirty`] wipes
//! whatever `Meta::open`'s genesis root insert speculatively dirtied, so
//! a bootstrapped replica's very first publish is the log tail's delta
//! alone, not a rebuild.

use crate::error::MetaError;
use crate::store::local::{DELEG_LOG_IDX_PREFIX, DELEG_VOID_CUT_PREFIX};
use crate::store::primaries::PrimaryRow;
use crate::store::store_fault::FaultRow;
use crate::store::{
    kv_get_u64, kv_set_tx, misc, ns, Meta, KV_APPLIED_SEQ, KV_BOOTSTRAPPING, KV_USAGE_BYTES,
    KV_USAGE_FILES,
};
use constellation_fs_core::Ino;
use constellation_mtree::keys;
use constellation_mtree::record::{self, Attrs, BlobHash, InodeRecord, Kind, XattrPlacement};
use fjall::{Readable, SingleWriterTxKeyspace, SingleWriterWriteTx};
use replicix_chunkfmt::ChunkHash;

/// One inode's `0x01` record, re-encoded in this replica's *local*
/// spill scheme, plus any `0x03` entries the xattr set spilled to — the
/// bootstrap ingestion counterpart of `ns::put_inode`, which cannot be
/// used directly because ingestion never opens a write transaction.
pub struct LocalInodeEncoding {
    /// The `0x01` value.
    pub record: Vec<u8>,
    /// `(name, encoded Payload)` for each spilled xattr, empty when the
    /// set is inline (already folded into `record`).
    pub xattrs: Vec<(Vec<u8>, Vec<u8>)>,
}

/// Accumulates `chunk_ref`/`chunk_ref_by_ino`/`xattr_by_name`/usage from
/// one pass over a bootstrap's inodes, fed by the *same* decode
/// `cli::mtree_read::load_tree` already pays for while converting each
/// inode to its local encoding (plan 29 M3a).
///
/// Before this existed, a bootstrap called a `rebuild_derived_from_ns`
/// method after ingestion, which re-read and re-decoded every `0x01`
/// value from `ns` twice more (once for the indexes, once for usage) —
/// measured at ~215 ms of a 100k-inode bootstrap that, after the M3a
/// xattr-probe fix elsewhere in this milestone, otherwise ran in
/// ~330 ms. [`Meta::apply_bootstrap_indexes`] takes this instead: the
/// same information, collected for free during the one pass that
/// already happens, applied with zero re-decoding.
#[derive(Default)]
pub struct BootstrapIndexBuilder {
    chunk_hashes: Vec<(ChunkHash, Ino)>,
    xattr_by_name: Vec<(String, Ino, Vec<u8>)>,
    usage_bytes: u64,
    usage_files: u64,
    /// The primary rows ([`Self::observe_name`]), in `ino` order: each
    /// inode and where its encoded row (`flags | tail`, as
    /// [`PrimaryRow::encode`] writes it) starts in `primary_bytes`. A row
    /// ends where the next one starts.
    primaries: Vec<(Ino, usize)>,
    /// The encoded rows, back to back: one buffer, not one allocation a row.
    primary_bytes: Vec<u8>,
    /// A `0x04` key arrived out of key order, or without a name: the rows
    /// may not be the lowest keys, and [`Meta::apply_bootstrap_indexes`]
    /// refuses them.
    disordered: bool,
    /// The rows were taken out ([`Self::take_settled_primaries`]) for
    /// [`Meta::ingest_primary_runs`]: [`Meta::apply_bootstrap_indexes`]
    /// leaves `primaries` alone.
    streamed: bool,
}

/// A run of primary rows, in `ino` order, taken out of a
/// [`BootstrapIndexBuilder`] for [`Meta::ingest_primary_runs`].
pub struct PrimaryRun {
    rows: Vec<(Ino, usize)>,
    bytes: Vec<u8>,
}

impl PrimaryRun {
    fn rows(&self) -> impl Iterator<Item = (Ino, &[u8])> + '_ {
        rows_of(&self.rows, &self.bytes)
    }
}

/// `(ino, encoded row)` for rows that start at the given offsets of `bytes`.
fn rows_of<'a>(
    rows: &'a [(Ino, usize)],
    bytes: &'a [u8],
) -> impl Iterator<Item = (Ino, &'a [u8])> + 'a {
    let ends = rows
        .iter()
        .skip(1)
        .map(|&(_, start)| start)
        .chain(std::iter::once(bytes.len()));
    rows.iter()
        .zip(ends)
        .map(move |(&(ino, start), end)| (ino, &bytes[start..end]))
}

impl BootstrapIndexBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record one inode's derived state. `manifest` and `xattrs` are the
    /// already-resolved plaintext the caller used (or is about to use)
    /// to build this inode's local encoding — never re-fetched or
    /// re-decoded here.
    pub fn observe(
        &mut self,
        ino: Ino,
        attrs: &Attrs,
        manifest: Option<&[u8]>,
        xattrs: &[(Vec<u8>, Vec<u8>)],
    ) {
        for hash in misc::manifest_hashes(manifest) {
            self.chunk_hashes.push((hash, ino));
        }
        for (name, value) in xattrs {
            self.xattr_by_name.push((
                String::from_utf8_lossy(name).into_owned(),
                ino,
                value.clone(),
            ));
        }
        if attrs.kind == Kind::File {
            self.usage_bytes += attrs.size;
            self.usage_files += 1;
        }
    }

    /// Record one `0x04` key. The keys must arrive in key order, as a tree
    /// cursor yields them: the first of an inode is its primary name, and
    /// a second one means the row's `ONE` flag is clear. A key that is not
    /// a `0x04` key is ignored; one out of order, or without a name, makes
    /// [`Meta::apply_bootstrap_indexes`] refuse the rows.
    pub fn observe_name(&mut self, key: &[u8]) {
        if key.first() != Some(&keys::RANGE_RDENTRY) {
            return;
        }
        if key.len() <= 1 + 2 * keys::INO_LEN {
            // A `0x04` key without a name: no row can stand for it.
            self.disordered = true;
            return;
        }
        let mut b = [0u8; keys::INO_LEN];
        b.copy_from_slice(&key[1..1 + keys::INO_LEN]);
        let ino = Ino::from_be_bytes(b);
        let tail = &key[1 + keys::INO_LEN..];
        match self.primaries.last() {
            Some(&(last, start)) if last == ino => {
                // The row holds the inode's first key; a later one must
                // sort above it, or the row is not the lowest.
                if tail <= &self.primary_bytes[start + 1..] {
                    self.disordered = true;
                }
                self.primary_bytes[start] = PrimaryRow::flags(false);
            }
            last => {
                if last.is_some_and(|&(last, _)| last > ino) {
                    self.disordered = true;
                }
                self.primaries.push((ino, self.primary_bytes.len()));
                self.primary_bytes.push(PrimaryRow::flags(true));
                self.primary_bytes.extend_from_slice(tail);
            }
        }
    }

    /// Each row as `(ino, encoded row)`, in `ino` order.
    fn primary_rows(&self) -> impl Iterator<Item = (Ino, &[u8])> + '_ {
        rows_of(&self.primaries, &self.primary_bytes)
    }

    /// The rows no later key can change (every inode's but the last one's,
    /// which a later key may still clear `ONE` of), once there are more than
    /// `min` of them. The builder keeps the last row.
    pub fn take_settled_primaries(&mut self, min: usize) -> Option<PrimaryRun> {
        if self.primaries.len() <= min {
            return None;
        }
        let (last, start) = self.primaries.pop()?;
        let kept = self.primary_bytes.split_off(start);
        let run = PrimaryRun {
            rows: std::mem::take(&mut self.primaries),
            bytes: std::mem::replace(&mut self.primary_bytes, kept),
        };
        self.primaries.push((last, 0));
        self.streamed = true;
        Some(run)
    }

    /// Every row left, at the end of the walk.
    pub fn take_all_primaries(&mut self) -> PrimaryRun {
        self.streamed = true;
        PrimaryRun {
            rows: std::mem::take(&mut self.primaries),
            bytes: std::mem::take(&mut self.primary_bytes),
        }
    }
}

/// Wholesale clear of a keyspace, inside the caller's write transaction.
fn clear_tx(tx: &mut SingleWriterWriteTx, ks: &SingleWriterTxKeyspace) -> Result<(), MetaError> {
    let keys: Vec<Vec<u8>> = tx
        .iter(ks)
        .map(|g| g.into_inner().map(|(k, _)| k.to_vec()))
        .collect::<Result<_, _>>()?;
    for k in keys {
        tx.remove(ks, k);
    }
    Ok(())
}

/// Rebuild `chunk_ref`/`chunk_ref_by_ino`/`xattr_by_name` from whatever
/// is currently in `ns` — the fjall equivalent of the old engine's
/// `DELETE FROM chunk_ref; rebuild_chunk_ref(&tx)`, extended to the
/// `xattr_by_name` index this engine also maintains.
fn rebuild_indexes_tx(
    tx: &mut SingleWriterWriteTx,
    ns_ks: &SingleWriterTxKeyspace,
    blobs: &SingleWriterTxKeyspace,
    chunk_ref: &SingleWriterTxKeyspace,
    chunk_ref_by_ino: &SingleWriterTxKeyspace,
    xattr_by_name: &SingleWriterTxKeyspace,
) -> Result<(), MetaError> {
    clear_tx(tx, chunk_ref)?;
    clear_tx(tx, chunk_ref_by_ino)?;
    clear_tx(tx, xattr_by_name)?;
    let range = keys::whole_range(keys::RANGE_INODE);
    let rows: Vec<(Ino, InodeRecord)> = tx
        .range(ns_ks, ns::key_range_bounds(&range))
        .map(|g| {
            g.into_inner().map_err(MetaError::from).and_then(|(k, v)| {
                let ino = match keys::Key::parse(&k)? {
                    keys::Key::Inode { ino } => ino,
                    _ => return Err(MetaError::Invalid("expected an inode key".into())),
                };
                Ok((ino, InodeRecord::decode(&v)?))
            })
        })
        .collect::<Result<_, MetaError>>()?;
    for (ino, rec) in &rows {
        let manifest = rec
            .manifest
            .as_ref()
            .map(|p| ns::resolve_payload(tx, blobs, p))
            .transpose()?;
        misc::track_manifest_transition_tx(
            tx,
            chunk_ref,
            chunk_ref_by_ino,
            *ino,
            None,
            manifest.as_deref(),
        )?;
        for (name, value) in ns::all_xattrs(tx, ns_ks, blobs, rec, *ino)? {
            misc::xattr_by_name_put_tx(tx, xattr_by_name, &name, *ino, &value);
        }
    }
    Ok(())
}

impl Meta {
    /// Bulk-load one page of already-ordered `ns` key/value pairs
    /// (plan 29 M2 bootstrap) via `fjall::Keyspace::start_ingestion`,
    /// bypassing the write-transaction/dirty-tracking path: these rows
    /// are exactly the published tree's bytes (the caller has already
    /// converted any spilled payload's blob reference to this replica's
    /// local `blobs` keyspace), so nothing about them is unpublished.
    ///
    /// [`Self::begin_bootstrap`] must have run first.
    ///
    /// `page` must be strictly ascending by key (ingestion's own
    /// requirement) and, across calls, each page's keys must sort after
    /// the previous page's — exactly what a single ordered tree cursor,
    /// paged, already produces. Never journals: there is nothing to
    /// journal, the rows *are* the shared state at the commit's vector.
    pub fn ns_ingest_page(&self, page: &[(Vec<u8>, Vec<u8>)]) -> Result<(), MetaError> {
        if page.is_empty() {
            return Ok(());
        }
        self.debug_assert_bootstrapping();
        let mut ingestion = self.ns.inner().start_ingestion()?;
        for (k, v) in page {
            ingestion.write(k.clone(), v.clone())?;
        }
        ingestion.finish()?;
        Ok(())
    }

    /// Record, before any row is ingested, that this store is half-loaded
    /// ([`KV_BOOTSTRAPPING`]), and make the marker durable. The caller of a
    /// bootstrap runs it once, first, before it starts any thread that
    /// ingests ([`Self::ns_ingest_page`], [`Self::ns_ingest_drain`],
    /// [`Self::ingest_primary_runs`]): a crash at any later point leaves a
    /// store [`Meta::open`] refuses, until [`Self::finish_bootstrap`] clears
    /// the marker once the caller's bootstrap is whole.
    ///
    /// The sync matters: the ingested tables are fsynced as they are
    /// registered, but a buffered commit reaches only the OS, so a power loss
    /// could keep the names and lose the marker, and the next open would take
    /// a partial store for a complete one. No ingestion marks or syncs on its
    /// own (two threads that did would let the second skip the sync while the
    /// first was still in it). One sync per bootstrap.
    ///
    /// # Errors
    /// A store error; nothing may be ingested then.
    pub fn begin_bootstrap(&self) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        kv_set_tx(&mut tx, &self.local, KV_BOOTSTRAPPING, "1");
        self.forget_trims_tx(&mut tx);
        // What the log said is not known until the commit's facts are in
        // (`Meta::load_log_facts`).
        tx.remove(&self.local, crate::store::facts::KV_LOG_FACTS);
        tx.commit()?;
        #[cfg(any(test, feature = "test-util"))]
        {
            let pause = self
                .marker_pause
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            if let Some(pause) = pause {
                pause(self);
            }
        }
        self.sync()
    }

    /// Debug builds: an ingestion starts only after [`Self::begin_bootstrap`].
    fn debug_assert_bootstrapping(&self) {
        debug_assert!(
            self.kv_get(KV_BOOTSTRAPPING).is_ok_and(|v| v.is_some()),
            "an ingestion before begin_bootstrap"
        );
    }

    /// The bootstrap is whole: clear the marker ([`KV_BOOTSTRAPPING`]) and
    /// sync, so a store that opens again holds the names, the derived rows,
    /// the replayed log and the recorded commit together. Called once, by
    /// the caller of the load, after everything that follows it: until
    /// then a crash leaves a store [`Meta::open`] refuses.
    ///
    /// # Errors
    /// A store error; the marker stays then.
    pub fn finish_bootstrap(&self) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        tx.remove(&self.local, KV_BOOTSTRAPPING.as_bytes().to_vec());
        tx.commit()?;
        self.sync()
    }

    /// [`Self::ns_ingest_page`] that moves the pairs out of `page` (leaving
    /// it empty, its capacity kept) instead of copying each key and value
    /// once more on the way into the ingestion.
    pub fn ns_ingest_drain(&self, page: &mut Vec<(Vec<u8>, Vec<u8>)>) -> Result<(), MetaError> {
        if page.is_empty() {
            return Ok(());
        }
        self.debug_assert_bootstrapping();
        let mut ingestion = self.ns.inner().start_ingestion()?;
        for (k, v) in page.drain(..) {
            ingestion.write(k, v)?;
        }
        ingestion.finish()?;
        Ok(())
    }

    /// Whether a bootstrap may stream the primary rows in
    /// ([`Self::ingest_primary_runs`]): `primaries` is empty, as a fresh
    /// replica's is.
    pub fn primaries_ingestible(&self) -> Result<bool, MetaError> {
        Ok(self.primaries.inner().is_empty()?)
    }

    /// Ingest the primary rows `runs` delivers as one sorted run, ending the
    /// ingestion at the `None` that says the walk is over. A channel that
    /// closes before it (the walk failed) abandons the ingestion, as does a
    /// row out of `ino` order (ingestion would panic on it).
    pub fn ingest_primary_runs(
        &self,
        runs: std::sync::mpsc::Receiver<Option<PrimaryRun>>,
    ) -> Result<(), MetaError> {
        self.debug_assert_bootstrapping();
        let mut ingestion = self.primaries.inner().start_ingestion()?;
        let mut last: Option<Ino> = None;
        while let Ok(run) = runs.recv() {
            let Some(run) = run else {
                ingestion.finish()?;
                return Ok(());
            };
            for (ino, row) in run.rows() {
                if last.is_some_and(|last| last >= ino) {
                    return Err(MetaError::Invalid(
                        "bootstrap: the primary rows are not in inode order".into(),
                    ));
                }
                last = Some(ino);
                ingestion.write(ino.to_be_bytes(), row)?;
            }
        }
        Err(MetaError::Invalid(
            "bootstrap: the primary rows ended before the walk did".into(),
        ))
    }

    /// Re-write one ingested `ns` row through an ordinary write, so it
    /// sits above whatever the memtable already held for that key. A
    /// bootstrap needs it for exactly one key: the root inode, which
    /// `Meta::open` inserts as genesis (`0:0`) before the tree is loaded,
    /// and which an ingested segment (below the memtable) cannot
    /// override. Neither dirties nor journals: the value *is* the
    /// published tree's.
    pub fn ns_overwrite_after_ingest(&self, key: &[u8], value: &[u8]) -> Result<(), MetaError> {
        // Not the funnel: the root's `0x01` only, which no primary row
        // follows (`store::primaries`).
        if key.first() == Some(&keys::RANGE_RDENTRY) {
            return Err(MetaError::Invalid(
                "ns_overwrite_after_ingest: a 0x04 key has a primary row; use the funnel".into(),
            ));
        }
        let mut tx = self.db.write_tx();
        tx.insert(&self.ns, key.to_vec(), value.to_vec());
        tx.commit()?;
        Ok(())
    }

    /// Store `body` under its local (plain blake3) hash, for a bootstrap
    /// converting a published `Payload::Spilled` reference (fetched from
    /// the bucket's `blobs/`, under whatever hash the filesystem's E2E
    /// mode used) back to this replica's node-local spill scheme.
    pub fn put_local_blob(&self, body: Vec<u8>) -> Result<BlobHash, MetaError> {
        let hash = Self::hash_blob(&body);
        self.blobs.insert(hash.0, body)?;
        Ok(hash)
    }

    /// Re-encode one inode's plaintext content (already resolved by the
    /// caller from whatever the *published* side spilled it to) into
    /// this replica's local `0x01`/`0x03` encoding: the same
    /// `record::plan_inode`/local-hash spill decision `ns::put_inode`
    /// makes for an ordinary write, but returning the bytes rather than
    /// writing them — a bootstrap loads them via `ns_ingest_page`
    /// instead, which cannot share a write transaction with anything.
    pub fn encode_local_inode(
        &self,
        attrs: Attrs,
        manifest: Option<Vec<u8>>,
        symlink_target: Option<Vec<u8>>,
        xattrs: &[(Vec<u8>, Vec<u8>)],
    ) -> Result<LocalInodeEncoding, MetaError> {
        let planned = record::plan_inode(attrs, manifest, symlink_target, xattrs, Self::hash_blob);
        for blob in planned.blobs {
            self.put_local_blob(blob)?;
        }
        let mut spilled = Vec::new();
        if planned.xattrs == XattrPlacement::Spilled {
            for (name, value) in xattrs {
                let (payload, blob) = record::place_value(value.clone(), Self::hash_blob);
                if let Some(blob) = blob {
                    self.put_local_blob(blob)?;
                }
                spilled.push((name.clone(), payload.encode()));
            }
        }
        Ok(LocalInodeEncoding {
            record: planned.record.encode(),
            xattrs: spilled,
        })
    }

    /// After a bootstrap's `ns_ingest_page` calls are all in: apply the
    /// `chunk_ref`/`chunk_ref_by_ino`/`xattr_by_name`/usage state a
    /// [`BootstrapIndexBuilder`] accumulated while the caller walked the
    /// tree — the derived state an ordinary write path maintains
    /// incrementally, which bulk ingestion bypassed, applied here with
    /// no re-decoding of what was already decoded once.
    ///
    /// Clears the index keyspaces first (idempotent: a bootstrap that
    /// retries lands on the same state either way), then inserts
    /// `builder`'s rows directly. `primaries` is left alone when the rows
    /// were streamed in ([`Self::ingest_primary_runs`]); otherwise its rows
    /// go in as one sorted ingestion when the keyspace is empty (a fresh
    /// replica), and through the transaction, after a clear, when it is not.
    ///
    /// # Errors
    /// The builder saw a `0x04` key out of key order or without a name
    /// ([`BootstrapIndexBuilder::observe_name`]); a store error. The
    /// bootstrap marker stays then, so the store is refused at its next open.
    pub fn apply_bootstrap_indexes(&self, builder: BootstrapIndexBuilder) -> Result<(), MetaError> {
        // The primary rows go in as one sorted run (`start_ingestion`, as
        // `ns` itself does), not as one transaction insert each: a fresh
        // replica's `primaries` is empty, and the builder saw the `0x04`
        // keys in key order, so its rows are strictly ascending by `ino`.
        // A store that already has rows takes them through the transaction
        // below, after the clear. (Out-of-order keys were refused above:
        // ingestion would panic on them, and the rows would be wrong.)
        if builder.disordered {
            return Err(MetaError::Invalid(
                "bootstrap: the 0x04 keys were not observed in key order, or one had no name"
                    .into(),
            ));
        }
        let ingested = builder.streamed || self.primaries.inner().is_empty()?;
        if ingested && !builder.streamed && !builder.primaries.is_empty() {
            let mut ingestion = self.primaries.inner().start_ingestion()?;
            for (ino, row) in builder.primary_rows() {
                ingestion.write(ino.to_be_bytes(), row)?;
            }
            ingestion.finish()?;
        }
        let mut tx = self.db.write_tx();
        // The marker stays: the bootstrap is finished only when the caller
        // has also replayed the log from the commit and recorded where the
        // load stands ([`Self::finish_bootstrap`]).
        clear_tx(&mut tx, &self.chunk_ref)?;
        clear_tx(&mut tx, &self.chunk_ref_by_ino)?;
        clear_tx(&mut tx, &self.xattr_by_name)?;
        if !ingested {
            clear_tx(&mut tx, &self.primaries)?;
            for (ino, row) in builder.primary_rows() {
                tx.insert(&self.primaries, ino.to_be_bytes(), row);
            }
        }
        for (hash, ino) in &builder.chunk_hashes {
            tx.insert(&self.chunk_ref, misc::cr_key(hash, *ino), Vec::new());
            tx.insert(
                &self.chunk_ref_by_ino,
                misc::cri_key(*ino, hash),
                Vec::new(),
            );
        }
        for (name, ino, value) in &builder.xattr_by_name {
            misc::xattr_by_name_put_tx(&mut tx, &self.xattr_by_name, name, *ino, value);
        }
        crate::store::kv_set_tx(
            &mut tx,
            &self.local,
            KV_USAGE_BYTES,
            &builder.usage_bytes.to_string(),
        );
        crate::store::kv_set_tx(
            &mut tx,
            &self.local,
            KV_USAGE_FILES,
            &builder.usage_files.to_string(),
        );
        tx.commit()?;
        self.usage_tracker()
            .reseat(builder.usage_bytes, builder.usage_files);
        Ok(())
    }

    /// Wipe `dirty` outright. `Meta::open`'s genesis root insert always
    /// dirties `ROOT_INO`'s key speculatively (a truly fresh filesystem
    /// has no commit to bootstrap from, so that insert has to be able to
    /// stand on its own); a bootstrap that then ingests a real commit
    /// over it must retract that guess; the ingested tree already equals
    /// the published one by construction, so the honest post-bootstrap
    /// dirty set is empty, not "whatever genesis guessed".
    pub fn clear_all_dirty(&self) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        clear_tx(&mut tx, &self.dirty)?;
        tx.commit()?;
        Ok(())
    }

    /// Plan 30 §M3b's deposition rebuild (journal rows the strand by epoch
    /// left: a delegation's rows this root appended, or rows without
    /// before-images): replace
    /// this replica's namespace wholesale with `side`'s — a replica
    /// bootstrapped from the shared log, i.e. exactly the log-prefix state
    /// — and queue every outstanding shadow and every one of this node's
    /// unshipped transactions for replay by rid, except a gated append of a
    /// delegate's row, which its generation re-delivers
    /// (`store::spec::Strand::rebuild`: also for the retention rebuild, a
    /// replica the log was pruned past), in one transaction.
    ///
    /// Without before-images there is nothing to roll the deposed journal
    /// back with, so this is the only way to a log-prefix replica; the
    /// replays then re-execute the journal through the new holder exactly
    /// as the capture path would (`store::spec::reset_for_rebuilt_ns_tx`).
    /// Re-expressed from the old reintegration swap (fjall has no
    /// cross-database transaction; the rebuilt state arrives as an
    /// already-open side `Meta`): wipe and bulk-copy `ns`, `orphans` and
    /// `atime` from a snapshot of `side`, copy its local blobs, rebuild the
    /// derived `chunk_ref`/`xattr_by_name` indexes and the usage counters
    /// from the new `ns`, and adopt `side`'s `applied_seq`.
    ///
    /// `keep_open`: the inodes some view of this node has open
    /// (`cli::holds::Holds::open_orphans`). Those the rebuilt namespace does
    /// not name survive the swap as orphans, manifest and xattrs included
    /// (the node-local state a handle reads through): one that is an orphan
    /// here already, and one that still has a name here, whose unlink lies
    /// in the part of the log this replica never applied. Every other
    /// orphan is `side`'s to decide (a rebuilt replica reaps them all). A
    /// kept inode that `side`'s namespace still names is not an orphan
    /// there (the unlink was this node's own, unshipped, and the rebuild
    /// rolled it back): the namespace record wins and the orphan copy is
    /// dropped. Nor is one that an outstanding transaction here created:
    /// the log did not unlink it, it may not have it yet, and as an orphan
    /// its writes would be dropped at the last close.
    pub fn replace_ns_from_rebuilt(
        &self,
        side: &Meta,
        keep_open: &std::collections::HashSet<Ino>,
    ) -> Result<(), MetaError> {
        let side_snap = side.db.read_tx();
        let mut tx = self.db.write_tx();
        // This node's own markers come first, before the rebuilt log settles
        // what they queue. (The usage is counted anew below, and the generations
        // they end are read back into the session with the others.)
        let staged = super::UsageTracker::staging();
        self.apply_own_markers_tx(&mut tx, &staged, u64::MAX)?;
        let mut kept: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let mut named: std::collections::HashSet<Ino> = std::collections::HashSet::new();
        for &ino in keep_open {
            if side_snap.get(&side.ns, keys::inode(ino))?.is_some() {
                continue;
            }
            super::read_faults::check("open inode to keep")?;
            if let Some(v) = tx.get(&self.orphans, ino.to_be_bytes())? {
                kept.push((ino.to_be_bytes().to_vec(), v.to_vec()));
                // Its xattrs with it (`ns::orphan_xattr_key`).
                for (name, value) in ns::orphan_xattrs(&tx, &self.orphans, ino)? {
                    kept.push((ns::orphan_xattr_key(ino, name.as_bytes()), value));
                }
            } else {
                named.insert(ino);
            }
        }
        // Unlinked in the part of the log this replica missed: what applying
        // the unlink would have left (`ns::orphan_inode`).
        if !named.is_empty() {
            super::read_faults::check("open inode to keep")?;
            for ino in crate::store::spec::unsettled_creates_tx(&tx, self, &named)? {
                named.remove(&ino);
            }
        }
        for ino in named {
            super::read_faults::check("open inode to keep")?;
            let Some(mut rec) = ns::get_inode_record(&tx, &self.ns, ino)? else {
                continue;
            };
            for (name, value) in ns::all_xattrs(&tx, &self.ns, &self.blobs, &rec, ino)? {
                kept.push((ns::orphan_xattr_key(ino, name.as_bytes()), value));
            }
            rec.xattrs.clear();
            rec.xattrs_spilled = false;
            rec.attrs.nlink = 0;
            rec.attrs.ctime_ns = rec.attrs.ctime_ns.max(crate::hlc::now_ns());
            kept.push((ino.to_be_bytes().to_vec(), rec.encode()));
        }
        // The namespace is replaced wholesale, so every key that was live
        // before or is live after has to be treated as changed for the
        // next publish's sake: dirty each existing key while clearing it,
        // then dirty each key the copy-in inserts. A key left unchanged is
        // simply dirtied twice, which costs an extra harmless entry.
        let old_ns_keys: Vec<Vec<u8>> = tx
            .iter(&self.ns)
            .map(|g| g.into_inner().map(|(k, _)| k.to_vec()))
            .collect::<Result<_, _>>()?;
        for k in old_ns_keys {
            ns::ns_remove(&mut tx, &self.ns, self.dirty_for_ns(), k)?;
        }
        clear_tx(&mut tx, &self.orphans)?;
        clear_tx(&mut tx, &self.atime)?;
        let (mut usage_bytes, mut usage_files) = (0i64, 0i64);
        for guard in side_snap.iter(&side.ns) {
            let (k, v) = guard.into_inner()?;
            if let Ok(keys::Key::Inode { .. }) = keys::Key::parse(&k) {
                let rec = InodeRecord::decode(&v)?;
                if rec.attrs.kind == Kind::File {
                    usage_bytes += rec.attrs.size as i64;
                    usage_files += 1;
                }
            }
            ns::ns_insert(
                &mut tx,
                &self.ns,
                self.dirty_for_ns(),
                k.to_vec(),
                v.to_vec(),
            )?;
        }
        for guard in side_snap.iter(&side.orphans) {
            let (k, v) = guard.into_inner()?;
            tx.insert(&self.orphans, k.to_vec(), v.to_vec());
        }
        for (k, v) in kept {
            tx.insert(&self.orphans, k, v);
        }
        for guard in side_snap.iter(&side.atime) {
            let (k, v) = guard.into_inner()?;
            tx.insert(&self.atime, k.to_vec(), v.to_vec());
        }
        // `side`'s `ns` may reference `Payload::Spilled` bodies that only
        // exist in `side.blobs`; without this, resolving them against
        // `self.blobs` after the swap would silently come back empty.
        // Content-addressed, so a plain union copy is safe.
        for guard in side_snap.iter(&side.blobs) {
            let (k, v) = guard.into_inner()?;
            tx.insert(&self.blobs, k.to_vec(), v.to_vec());
        }
        rebuild_indexes_tx(
            &mut tx,
            &self.ns,
            &self.blobs,
            &self.chunk_ref,
            &self.chunk_ref_by_ino,
            &self.xattr_by_name,
        )?;
        // The outcomes the rebuilt range of the log carries: the dedup
        // (`completed_outcome`) must know them as a tail would have. The
        // strand below then keeps the `completed` row of a stranded
        // transaction whose rid the log completed (a successor re-shipped
        // it from its backup tail) — left out, the rid's replay found no
        // row here and executed a second time once this node held the
        // lease (the C0 simulation's real rebuild, `long-delegated-late-
        // answers` seeds 403 and 900 at 5f3a0e8). A row this node holds
        // already is overwritten by the log's (position 0: "the log
        // carries it"), as applying the segment would have.
        for guard in side_snap.iter(&side.completed) {
            let (k, v) = guard.into_inner()?;
            let rid = crate::rid::Rid::from_key(&k)
                .ok_or_else(|| MetaError::Invalid("completed key".into()))?;
            self.completed
                .put(&mut tx, rid, Meta::strip_tx_first(&v).to_vec());
        }
        // Plan 43 C1-4: what the rebuilt log says of each epoch's tail, and
        // how far it reaches, so that a committed entry the reset keeps is
        // judged by that log (`member::log_carries_tx`): the applied
        // position is installed below, after the reset.
        crate::store::member::adopt_log_tail_facts_tx(&mut tx, self, &side_snap, side)?;
        // (First what its drops took back: a settled row goes, and with it the only
        // name of the content this node may still have.)
        crate::store::dropped::adopt_drops_tx(&mut tx, self, &side_snap, side)?;
        // (A copy of a dropped change goes as one, before the log's word settles its row.)
        crate::store::dropped::hole_dropped_tx(&mut tx, self)?;
        // ... and the member copies already here are judged by it.
        crate::store::member::drop_settled_rows_tx(&mut tx, self)?;
        let side_pos = crate::store::applied_pos_at(&side_snap, &side.local)?;
        crate::store::spec::reset_for_rebuilt_ns_tx(&mut tx, self, side_pos)?;
        crate::store::dropped::keep_what_is_held_tx(&mut tx, self)?;
        // The reset moved this node's acknowledged rows the rebuilt log lacks
        // to member copies and held reads of their keys (ADR-57); a row the
        // log carries (the facts adopted above) is not rolled back for good.
        crate::store::dropped::hole_dropped_tx(&mut tx, self)?;
        crate::store::member::drop_settled_rows_tx(&mut tx, self)?;
        // ADR-43 (review S-1): what the rebuilt log holds of each
        // generation's stream and the cut of each end it carries
        // (`deleg_log_idx`, `deleg_void_cut`), raised over what is here, and
        // after the reset (whose strand retracts only this node's own
        // counts and cuts). A generation that ended inside the rebuild
        // window leaves no key in a namespace replaced wholesale; without
        // these, the session below meets the rebuilt table's end of it with
        // a cut of 0 (a dependency at or below the real cut reported lost)
        // or, an in-process rebuild reopening nothing, never meets it at
        // all (a dependency on it waits for the rest of the process).
        for prefix in [DELEG_LOG_IDX_PREFIX, DELEG_VOID_CUT_PREFIX] {
            for guard in side_snap.prefix(&side.local, prefix.as_bytes()) {
                let (k, v) = guard.into_inner()?;
                // (No absent one: the position adopted below covers it.)
                let new = std::str::from_utf8(&v)
                    .ok()
                    .and_then(|v| v.parse::<u64>().ok())
                    .ok_or_else(|| MetaError::Invalid(format!("{prefix} is not a number")))?;
                let cur = tx.get(&self.local, &k)?.and_then(|v| {
                    std::str::from_utf8(&v)
                        .ok()
                        .and_then(|v| v.parse::<u64>().ok())
                });
                if cur.is_none_or(|c| new > c) {
                    tx.insert(&self.local, k.to_vec(), new.to_string().into_bytes());
                }
                // The rows the log now holds of a generation are back: the
                // holds a strand set on them go (ADR-57), as in
                // `bump_log_idx_tx`.
                if prefix == DELEG_LOG_IDX_PREFIX {
                    if let Some(gen) = std::str::from_utf8(&k)
                        .ok()
                        .and_then(|k| k.strip_prefix(DELEG_LOG_IDX_PREFIX))
                        .and_then(|g| g.parse::<u64>().ok())
                    {
                        self.release_through_tx(
                            &mut tx,
                            crate::store::backup::deleg_epoch(gen),
                            new,
                        )?;
                    }
                }
                // A generation the rebuilt log ended: its rows are final
                // (ADR-57), whatever the reset held for them above.
                if prefix == DELEG_VOID_CUT_PREFIX {
                    if let Some(gen) = std::str::from_utf8(&k)
                        .ok()
                        .and_then(|k| k.strip_prefix(DELEG_VOID_CUT_PREFIX))
                        .and_then(|g| g.parse::<u64>().ok())
                    {
                        self.release_ended_gen_tx(&mut tx, gen)?;
                        // WP6.2b: the rebuilt log ended it; its mark goes.
                        crate::store::local::clear_released_whole_tx(&mut tx, &self.local, gen)?;
                    }
                }
            }
        }
        // ADR-88 (DF0): the requesters' logged floors the rebuilt log carries
        // (the rows below the adopted position are not applied here again).
        crate::store::floor::carry_floors_tx(&mut tx, self, &side_snap, side)?;
        self.carry_trims_tx(&mut tx, &side_snap, side)?;
        crate::store::facts::adopt_rebuilt_facts_tx(&mut tx, self, &side_snap, side)?;
        let adopted = match kv_get_u64(&side_snap, &side.local, KV_APPLIED_SEQ)? {
            Some(at) => at,
            None => crate::store::applied_seq_at(&tx, &self.local)?,
        };
        // (May have changed an entry: what was known of the log this store
        // applied itself says nothing of the position it adopts.)
        crate::store::note_applied_seq_tx(&mut tx, &self.local, adopted, true)?;
        if let Some(v) = side_snap.get(&side.local, crate::store::KV_APPLIED_POS.as_bytes())? {
            tx.insert(
                &self.local,
                crate::store::KV_APPLIED_POS.as_bytes().to_vec(),
                v.to_vec(),
            );
        }
        crate::store::dropped::hole_streamed_tx(&mut tx, self)?;
        tx.insert(
            &self.local,
            KV_USAGE_BYTES.as_bytes().to_vec(),
            usage_bytes.to_string().into_bytes(),
        );
        tx.insert(
            &self.local,
            KV_USAGE_FILES.as_bytes().to_vec(),
            usage_files.to_string().into_bytes(),
        );
        // ADR-43 (review round 3): what the session is seeded with is the
        // side replica's table (the durable log's), read here, not the one
        // this store holds after the commit (the reset's kept streamed
        // entries are on it).
        let side_table = crate::delegation::read_table_tx(&side_snap, side)?;
        // The table row above was copied without `write_table_tx`: the fast path's
        // flag follows the rebuilt table, with the kept entries on it.
        crate::delegation::note_table_tx(self, &crate::delegation::read_table_tx(&tx, self)?);
        self.note_replaced();
        tx.commit()?;
        let _ = self.refresh_member_copy_flag();
        self.usage_tracker()
            .reseat(usage_bytes.max(0) as u64, usage_files.max(0) as u64);
        // What the reset's strand rolled back, after the commit (the
        // session voids it lifted, the rows the hook invalidates), and that
        // everything else may have changed too: no segment apply reports the
        // part of the log that the rebuilt namespace brought.
        self.report_rolled_back();
        // ... and the session, as a restart would have seeded it from this
        // store (ADR-43, review S-1): the side replica's table is the
        // durable log's, so a generation it lists as ended is ended for
        // good, and the open-table snapshot the lazy void rests on is its
        // own.
        // The namespace is replaced: there is no failing from here on, only
        // reading until it answers.
        let seeds = self.must_read_as(&FaultRow::Generations, || {
            self.read_generation_seeds(&side_table, self.speculatively_ended_generations()?)
        });
        self.seed_session_generations(seeds);
        // (Now that the floors are committed: they say which outcomes may be trimmed. What
        // fails here is done by the next segment or start.)
        if let Err(error) = self.expect_outcomes_of_drops() {
            tracing::warn!(%error, "what the log's drops took out is not judged yet");
        }
        Ok(())
    }
}
