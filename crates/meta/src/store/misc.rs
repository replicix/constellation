//! `chunk_ref`/`chunk_ref_by_ino`, `pending_upload`, `xattr_by_name`,
//! `pins`, `epochs` and the prune-policy root-discovery helpers.

use crate::error::MetaError;
use crate::store::spec::MergeDelta;
use crate::store::{kv_get_tx, kv_set_tx, ns, EpochRow, Meta};
use constellation_fs_core::Ino;
use constellation_mtree::record::{InodeRecord, Payload};
use constellation_types::clock::{Now, WaitMs};
use fjall::{Readable, SingleWriterTxKeyspace, SingleWriterWriteTx};
use replicix_chunkfmt::ChunkHash;
use std::collections::HashSet;

// ---------------------------------------------------------------- generic

/// Touch `mtime_ns`/`ctime_ns` on `ino`'s `0x01` record (parent-directory
/// timestamp bumps). A no-op if the inode is gone (a cascade of an
/// already-skipped conflict during replay).
pub(crate) fn touch_times_tx(
    tx: &mut SingleWriterWriteTx,
    ns_ks: &SingleWriterTxKeyspace,
    dirty: ns::Dirty,
    ino: Ino,
    t: i64,
) -> Result<(), MetaError> {
    if let Some(mut rec) = ns::get_inode_record(tx, ns_ks, ino)? {
        let before = rec.attrs;
        // Plan 30 §M12: a `max` merge — the parent's times commute
        // under any replay order of its children's records (HLC stamps,
        // `crate::hlc`), and never go backwards.
        rec.attrs.mtime_ns = rec.attrs.mtime_ns.max(t);
        rec.attrs.ctime_ns = rec.attrs.ctime_ns.max(t);
        // ADR-59: a merge, not an exclusive write: the capture says so.
        let delta = MergeDelta {
            nlink: 0,
            mtime_ns: Some(t),
            ctime_ns: t,
        };
        ns::put_inode_record(tx, ns_ks, dirty.merging(delta), ino, &rec, Some(before))?;
    }
    Ok(())
}

/// A *directory's* `nlink += delta` (saturating at 0) plus an mtime and
/// ctime touch, in one re-encode of the `0x01` record: a directory's
/// link count changes when a subdirectory (`..`) comes or goes, which is
/// a change of its content.
pub(crate) fn bump_nlink_tx(
    tx: &mut SingleWriterWriteTx,
    ns_ks: &SingleWriterTxKeyspace,
    dirty: ns::Dirty,
    ino: Ino,
    delta: i64,
    t: i64,
) -> Result<Option<InodeRecord>, MetaError> {
    bump_nlink_touching(tx, ns_ks, dirty, ino, delta, t, true)
}

/// A name added to or removed from a *non-directory* (`link`, `unlink`
/// or a rename over one of several names): `nlink += delta` and a ctime
/// touch only. POSIX: a link count change is a status change; the file's
/// data, and so its mtime, did not change (the directory gaining or
/// losing the name gets both, through [`touch_times_tx`]).
pub(crate) fn bump_file_nlink_tx(
    tx: &mut SingleWriterWriteTx,
    ns_ks: &SingleWriterTxKeyspace,
    dirty: ns::Dirty,
    ino: Ino,
    delta: i64,
    t: i64,
) -> Result<Option<InodeRecord>, MetaError> {
    bump_nlink_touching(tx, ns_ks, dirty, ino, delta, t, false)
}

fn bump_nlink_touching(
    tx: &mut SingleWriterWriteTx,
    ns_ks: &SingleWriterTxKeyspace,
    dirty: ns::Dirty,
    ino: Ino,
    delta: i64,
    t: i64,
    mtime: bool,
) -> Result<Option<InodeRecord>, MetaError> {
    let Some(mut rec) = ns::get_inode_record(tx, ns_ks, ino)? else {
        return Ok(None);
    };
    // Plan 30 §M12: an additive delta and a `max` time merge, both
    // commutative across the replay order.
    let before = rec.attrs;
    rec.attrs.nlink = (rec.attrs.nlink as i64 + delta).max(0) as u32;
    if mtime {
        rec.attrs.mtime_ns = rec.attrs.mtime_ns.max(t);
    }
    rec.attrs.ctime_ns = rec.attrs.ctime_ns.max(t);
    // The dentries of the inode follow `nlink` (plan 45): a change that
    // takes it across one name rewrites them, any other leaves them be.
    // ADR-59: a *directory's* change is a merge, a file's is exclusive.
    let dirty = if mtime {
        dirty.merging(MergeDelta {
            nlink: delta,
            mtime_ns: Some(t),
            ctime_ns: t,
        })
    } else {
        dirty
    };
    ns::put_inode_record(tx, ns_ks, dirty, ino, &rec, Some(before))?;
    Ok(Some(rec))
}

pub(crate) fn get_one_xattr(
    r: &impl Readable,
    ns_ks: &SingleWriterTxKeyspace,
    blobs: &SingleWriterTxKeyspace,
    ino: Ino,
    name: &str,
) -> Result<Option<Vec<u8>>, MetaError> {
    let Some(rec) = ns::get_inode_record(r, ns_ks, ino)? else {
        return Ok(None);
    };
    if !rec.xattrs.is_empty() {
        return Ok(rec
            .xattrs
            .iter()
            .find(|(n, _)| n == name.as_bytes())
            .map(|(_, v)| v.clone()));
    }
    match r.get(
        ns_ks,
        constellation_mtree::keys::xattr(ino, name.as_bytes()),
    )? {
        Some(v) => Ok(Some(ns::resolve_payload(r, blobs, &Payload::decode(&v)?)?)),
        None => Ok(None),
    }
}

// ------------------------------------------------------------- chunk_ref

pub(crate) fn manifest_hashes(bytes: Option<&[u8]>) -> HashSet<ChunkHash> {
    use constellation_fs_core::manifest::ChunkInfo;
    let Some(bytes) = bytes else {
        return HashSet::new();
    };
    let Ok(manifest) = constellation_fs_core::manifest::Manifest::decode(bytes) else {
        return HashSet::new();
    };
    match manifest.chunks {
        ChunkInfo::Inline(hashes) => hashes.into_values().collect(),
        ChunkInfo::Spilled(hash) => [hash].into_iter().collect(),
    }
}

pub(crate) fn cr_key(hash: &ChunkHash, ino: Ino) -> Vec<u8> {
    let mut k = hash.0.to_vec();
    k.extend_from_slice(&ino.to_be_bytes());
    k
}

/// A `pending_upload` row's claim count. Rows written before counts
/// existed carry an empty value and hold one claim.
pub(crate) fn pending_claims(value: &[u8]) -> u32 {
    value
        .get(..4)
        .map_or(1, |b| u32::from_le_bytes(b.try_into().unwrap()).max(1))
}

pub(crate) fn encode_claims(n: u32) -> Vec<u8> {
    n.to_le_bytes().to_vec()
}

/// What follows the claims in a pending row that a decided drop gives up, until
/// the drop is applied or cancelled. A new claim writes the row without it:
/// whoever enrolled since then needs the chunk, and the apply leaves the row.
const GIVEN_UP: u8 = 1;

/// Mark `(hash, ino)`'s pending row, if there is one, as given up by a drop, or
/// take the mark back.
pub(crate) fn set_given_up_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    hash: &ChunkHash,
    ino: Ino,
    given_up: bool,
) -> Result<(), MetaError> {
    let key = cr_key(hash, ino);
    if let Some(row) = tx.get(&meta.pending_upload, &key)? {
        let mut value = encode_claims(pending_claims(&row));
        value.extend(given_up.then_some(GIVEN_UP));
        tx.insert(&meta.pending_upload, key, value);
    }
    Ok(())
}

/// Whether `(hash, ino)` has a pending row that a drop gave up and nobody
/// enrolled again since.
pub(crate) fn is_given_up(
    r: &impl Readable,
    meta: &Meta,
    hash: &ChunkHash,
    ino: Ino,
) -> Result<bool, MetaError> {
    let row = r.get(&meta.pending_upload, cr_key(hash, ino))?;
    Ok(row.is_some_and(|value| value.get(4) == Some(&GIVEN_UP)))
}

/// Add one claim to `(hash, ino)`'s pending row inside `tx` (and, for a
/// new row, its `pending_upload_by_ino` mirror).
pub(crate) fn add_pending_claim_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    hash: &ChunkHash,
    ino: Ino,
) -> Result<(), MetaError> {
    let key = cr_key(hash, ino);
    let n = tx
        .get(&meta.pending_upload, &key)?
        .map_or(0, |v| pending_claims(&v));
    if n == 0 {
        tx.insert(&meta.pending_upload_by_ino, cri_key(ino, hash), Vec::new());
    }
    tx.insert(
        &meta.pending_upload,
        key,
        encode_claims(n.saturating_add(1)),
    );
    // The loss is an older copy's: whoever enrolls the chunk has the bytes, or
    // another node does. (Else the next upload pass records it again.)
    super::held::forget_loss_tx(tx, meta, hash, ino)
}

/// Remove `(hash, ino)`'s pending row and its `pending_upload_by_ino`
/// mirror inside `tx`. Every removal of a row goes through here, so the
/// mirror names exactly the rows that exist.
pub(crate) fn remove_pending_row_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    hash: &ChunkHash,
    ino: Ino,
) {
    tx.remove(&meta.pending_upload, cr_key(hash, ino));
    tx.remove(&meta.pending_upload_by_ino, cri_key(ino, hash));
}

pub(crate) fn cri_key(ino: Ino, hash: &ChunkHash) -> Vec<u8> {
    let mut k = ino.to_be_bytes().to_vec();
    k.extend_from_slice(&hash.0);
    k
}

/// The chunks `ino` has pending-upload rows for, read through `r` from
/// the `pending_upload_by_ino` mirror.
pub(crate) fn pending_for_ino_tx(
    r: &impl Readable,
    meta: &Meta,
    ino: Ino,
) -> Result<Vec<ChunkHash>, MetaError> {
    let mut out = Vec::new();
    for guard in r.prefix(&meta.pending_upload_by_ino, ino.to_be_bytes()) {
        let (k, _) = guard.into_inner()?;
        if k.len() != 40 {
            return Err(MetaError::Invalid(
                "pending_upload_by_ino key length".into(),
            ));
        }
        out.push(ChunkHash(k[8..40].try_into().unwrap()));
    }
    Ok(out)
}

/// Maintain `chunk_ref`/`chunk_ref_by_ino` in the same transaction as an
/// inode's manifest change (incremental diff of old vs. new referenced
/// hashes).
pub(crate) fn track_manifest_transition_tx(
    tx: &mut SingleWriterWriteTx,
    chunk_ref: &SingleWriterTxKeyspace,
    chunk_ref_by_ino: &SingleWriterTxKeyspace,
    ino: Ino,
    old: Option<&[u8]>,
    new: Option<&[u8]>,
) -> Result<(), MetaError> {
    let old_set = manifest_hashes(old);
    let new_set = manifest_hashes(new);
    for hash in new_set.difference(&old_set) {
        tx.insert(chunk_ref, cr_key(hash, ino), Vec::new());
        tx.insert(chunk_ref_by_ino, cri_key(ino, hash), Vec::new());
    }
    for hash in old_set.difference(&new_set) {
        tx.remove(chunk_ref, cr_key(hash, ino));
        tx.remove(chunk_ref_by_ino, cri_key(ino, hash));
    }
    Ok(())
}

#[cfg(any(test, feature = "test-util"))]
impl Meta {
    /// Tests only (`test-util`): fail this store's next `n` reads of
    /// [`crate::MetaStore::journal_is_empty`], [`crate::MetaStore::journal_len`] and
    /// [`Meta::journal_own_gens`] with an I/O error, whichever thread makes them.
    pub fn fail_journal_emptiness_reads_for_tests(&self, n: u32) {
        self.journal_read_faults
            .store(n, std::sync::atomic::Ordering::SeqCst);
    }

    /// Tests only (`test-util`): fail this store's next `n` reads of
    /// [`Meta::released_whole`] with an I/O error.
    pub fn fail_released_whole_reads_for_tests(&self, n: u32) {
        self.released_mark_faults
            .store(n, std::sync::atomic::Ordering::SeqCst);
    }

    /// Tests only (`test-util`): fail this store's next `n` calls of
    /// [`Meta::mark_released_whole`] before anything is written.
    pub fn fail_released_whole_writes_for_tests(&self, n: u32) {
        self.released_mark_write_faults
            .store(n, std::sync::atomic::Ordering::SeqCst);
    }

    /// Tests only (`test-util`): fail this store's next `n` calls of
    /// [`Meta::mark_released_whole`] after the commit, before the sync.
    pub fn fail_released_whole_syncs_for_tests(&self, n: u32) {
        self.released_mark_sync_faults
            .store(n, std::sync::atomic::Ordering::SeqCst);
    }

    pub(crate) fn take_released_mark_write_fault(&self) -> Result<(), MetaError> {
        Self::take_fault(&self.released_mark_write_faults, "write")
    }

    pub(crate) fn take_released_mark_sync_fault(&self) -> Result<(), MetaError> {
        Self::take_fault(&self.released_mark_sync_faults, "sync")
    }

    fn take_fault(faults: &std::sync::atomic::AtomicU32, what: &str) -> Result<(), MetaError> {
        use std::sync::atomic::Ordering::SeqCst;
        if faults
            .fetch_update(SeqCst, SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            return Err(MetaError::Io(std::io::Error::other(format!(
                "injected released-whole {what} fault (testing only)"
            ))));
        }
        Ok(())
    }

    /// Tests only (`test-util`): fail this store's next `n` reads of a
    /// requester's logged floor (`req_floor:*`, [`Meta::requester_floor`])
    /// with an I/O error.
    pub fn fail_floor_reads_for_tests(&self, n: u32) {
        self.floor_read_faults
            .store(n, std::sync::atomic::Ordering::SeqCst);
    }

    /// Tests only (`test-util`): forget the floors seen on forwards, as a
    /// restart does (the logged ones stay).
    pub fn forget_seen_floors_for_tests(&self) {
        self.floors
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    pub(crate) fn take_floor_read_fault(&self) -> Result<(), MetaError> {
        Self::take_fault(&self.floor_read_faults, "floor read")
    }

    pub(crate) fn take_released_mark_fault(&self) -> Result<(), MetaError> {
        Self::take_fault(&self.released_mark_faults, "read")
    }

    /// The hook's check: consume one injected fault, if any is left.
    pub(crate) fn take_journal_read_fault(&self) -> Result<(), MetaError> {
        use std::sync::atomic::Ordering::SeqCst;
        let took = self
            .journal_read_faults
            .fetch_update(SeqCst, SeqCst, |n| n.checked_sub(1))
            .is_ok();
        if took {
            return Err(MetaError::Io(std::io::Error::other(
                "injected journal read fault (testing only)",
            )));
        }
        Ok(())
    }
}

impl Meta {
    pub fn chunk_ref_exists(&self, hash: &ChunkHash) -> Result<bool, MetaError> {
        let r = self.db.read_tx();
        let prefix = hash.0.to_vec();
        for guard in r.prefix(&self.chunk_ref, prefix) {
            let (k, _) = guard.into_inner()?;
            if k.len() != 40 {
                continue;
            }
            let ino = u64::from_be_bytes(k[32..40].try_into().unwrap());
            if r.get(&self.pending_upload, cr_key(hash, ino))?.is_none() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether any live inode's manifest names `hash` directly (a data
    /// chunk of an inline list, or a spilled list itself), whether or not
    /// its upload is still pending: liveness, where
    /// [`Meta::chunk_ref_exists`] answers "may a writer dedup against
    /// it". Chunks inside a spilled list have no `chunk_ref` row.
    pub fn chunk_ref_any(&self, hash: &ChunkHash) -> Result<bool, MetaError> {
        let r = self.db.read_tx();
        for guard in r.prefix(&self.chunk_ref, hash.0) {
            if guard.key()?.len() == 40 {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub fn live_manifest_hashes(&self) -> Result<HashSet<ChunkHash>, MetaError> {
        let r = self.db.read_tx();
        let mut out = HashSet::new();
        for guard in r.range(
            &self.ns,
            ns::key_range_bounds(&constellation_mtree::keys::whole_range(
                constellation_mtree::keys::RANGE_INODE,
            )),
        ) {
            let (_, v) = guard.into_inner()?;
            let rec = InodeRecord::decode(&v)?;
            if let Some(m) = &rec.manifest {
                let bytes = ns::resolve_payload(&r, &self.blobs, m)?;
                out.extend(manifest_hashes(Some(&bytes)));
            }
        }
        Ok(out)
    }

    pub fn live_manifests(&self) -> Result<Vec<Vec<u8>>, MetaError> {
        let r = self.db.read_tx();
        let mut out = Vec::new();
        for guard in r.range(
            &self.ns,
            ns::key_range_bounds(&constellation_mtree::keys::whole_range(
                constellation_mtree::keys::RANGE_INODE,
            )),
        ) {
            let (_, v) = guard.into_inner()?;
            let rec = InodeRecord::decode(&v)?;
            if let Some(m) = &rec.manifest {
                out.push(ns::resolve_payload(&r, &self.blobs, m)?);
            }
        }
        Ok(out)
    }

    // --------------------------------------------------------- pending_upload

    pub fn pending_uploads(&self) -> Result<Vec<(ChunkHash, Ino)>, MetaError> {
        super::read_faults::check("pending_uploads")?;
        let r = self.db.read_tx();
        let mut out = Vec::new();
        for guard in r.iter(&self.pending_upload) {
            let (k, _) = guard.into_inner()?;
            if k.len() != 40 {
                return Err(MetaError::Invalid("pending_upload key length".into()));
            }
            let hash = ChunkHash(k[..32].try_into().unwrap());
            let ino = u64::from_be_bytes(k[32..40].try_into().unwrap());
            out.push((hash, ino));
        }
        Ok(out)
    }

    /// Enrol one claim on uploading `hash` for `ino`.
    ///
    /// A row is a *count* of claims (see [`pending_claims`]): one inode can
    /// need the same content for several reasons at once — two chunk
    /// indices with identical bytes, a sealed chunk of the open write
    /// session plus an earlier, still unshipped manifest — and
    /// [`Self::cancel_pending_upload`] must withdraw only the claim it
    /// made. With a plain presence row, rewriting one of two identical
    /// sealed chunks cancelled the row the other still needed, and its
    /// manifest was committed naming a chunk nothing would ever upload.
    /// An upload satisfies every claim at once ([`Self::ack_upload`]
    /// removes the row).
    pub fn add_pending_upload(&self, hash: &ChunkHash, ino: Ino) -> Result<(), MetaError> {
        self.add_pending_uploads(std::slice::from_ref(hash), ino)
    }

    /// [`Self::add_pending_upload`] for each of `hashes`, in one transaction.
    pub fn add_pending_uploads(&self, hashes: &[ChunkHash], ino: Ino) -> Result<(), MetaError> {
        if hashes.is_empty() {
            return Ok(());
        }
        let mut tx = self.db.write_tx();
        for hash in hashes {
            add_pending_claim_tx(&mut tx, self, hash, ino)?;
        }
        tx.commit()?;
        Ok(())
    }

    /// How many claims `(hash, ino)`'s pending row holds (0: no row).
    pub fn pending_upload_claims(&self, hash: &ChunkHash, ino: Ino) -> Result<u32, MetaError> {
        let r = self.db.read_tx();
        Ok(r.get(&self.pending_upload, cr_key(hash, ino))?
            .map_or(0, |v| pending_claims(&v)))
    }

    /// [`MetaStore::journal_len`] in the snapshot `r`.
    pub(super) fn journal_len_at(&self, r: &impl Readable) -> Result<u64, MetaError> {
        #[cfg(any(test, feature = "test-util"))]
        self.take_journal_read_fault()?;
        super::journal::len(r, &self.journal_ks, &self.local)
    }

    pub fn pending_upload_count(&self) -> Result<u64, MetaError> {
        super::read_faults::check("pending upload count")?;
        self.pending_upload_count_at(&self.db.read_tx())
    }

    pub(super) fn pending_upload_count_at(&self, r: &impl Readable) -> Result<u64, MetaError> {
        let mut n = 0u64;
        for guard in r.iter(&self.pending_upload) {
            guard.into_inner()?;
            n += 1;
        }
        Ok(n)
    }

    pub fn upload_pending_for_hash(&self, hash: &ChunkHash) -> Result<bool, MetaError> {
        super::read_faults::check("upload_pending_for_hash")?;
        let r = self.db.read_tx();
        Ok(r.prefix(&self.pending_upload, hash.0).next().is_some())
    }

    /// Whether `ino` has any pending-upload row: its content (or content
    /// another node forwarded for it, `store::remote`) still owes S3 a
    /// PUT. One seek in the `pending_upload_by_ino` mirror, whatever the
    /// size of the table: every `fsync` asks this first (plan 39b), and
    /// one with nothing pending pays only this.
    pub fn upload_pending_for_ino(&self, ino: Ino) -> Result<bool, MetaError> {
        let r = self.db.read_tx();
        match r
            .prefix(&self.pending_upload_by_ino, ino.to_be_bytes())
            .next()
        {
            None => Ok(false),
            Some(guard) => {
                guard.into_inner()?;
                Ok(true)
            }
        }
    }

    /// The chunks `ino` has pending-upload rows for, from the
    /// `pending_upload_by_ino` mirror: O(rows of `ino`), not O(table) — an
    /// inode drain's (an `fsync`'s) view of the queue.
    pub fn pending_uploads_for_ino(&self, ino: Ino) -> Result<Vec<ChunkHash>, MetaError> {
        let r = self.db.read_tx();
        pending_for_ino_tx(&r, self, ino)
    }

    /// The inodes with a pending-upload row for `hash` (a prefix of the
    /// hash-first table).
    pub fn pending_inos_for_hash(&self, hash: &ChunkHash) -> Result<Vec<Ino>, MetaError> {
        super::read_faults::check("pending_inos_for_hash")?;
        let r = self.db.read_tx();
        let mut out = Vec::new();
        for guard in r.prefix(&self.pending_upload, hash.0) {
            let (k, _) = guard.into_inner()?;
            if k.len() != 40 {
                return Err(MetaError::Invalid("pending_upload key length".into()));
            }
            out.push(u64::from_be_bytes(k[32..40].try_into().unwrap()));
        }
        Ok(out)
    }

    /// S3 has `hash`: `ino`'s row for it goes. The row of a chunk list that has
    /// not been read yet stays, whatever S3 has: it stands for the chunks
    /// nobody here can name, so that no reader of the rows takes the file for
    /// uploaded. It goes at the first upload pass after the list was read.
    pub fn ack_upload(&self, hash: &ChunkHash, ino: Ino) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        if !super::held::list_is_unread_tx(&tx, self, ino, hash)? {
            remove_pending_row_tx(&mut tx, self, hash, ino);
        }
        // The row may have been another node's (`store::remote`): the
        // content is up, so its mark goes too.
        super::remote::forget_remote_mark_tx(&mut tx, self, hash, ino)?;
        tx.commit()?;
        Ok(())
    }

    /// Withdraw one claim enrolled by [`Self::add_pending_upload`] (a
    /// sealed chunk the writer has since overwritten or punched). The row
    /// goes only with its last claim; other claims on the same content
    /// keep it, so the chunk still uploads.
    pub fn cancel_pending_upload(&self, hash: &ChunkHash, ino: Ino) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        let key = cr_key(hash, ino);
        match tx
            .get(&self.pending_upload, &key)?
            .map(|v| pending_claims(&v))
        {
            None => return Ok(()),
            Some(n) if n <= 1 => remove_pending_row_tx(&mut tx, self, hash, ino),
            Some(n) => tx.insert(&self.pending_upload, key, encode_claims(n - 1)),
        }
        tx.commit()?;
        Ok(())
    }

    pub fn clear_pending_uploads(&self) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        let keys: Vec<Vec<u8>> = tx
            .iter(&self.pending_upload)
            .map(|g| g.into_inner().map(|(k, _)| k.to_vec()))
            .collect::<Result<_, _>>()?;
        for k in keys {
            tx.remove(&self.pending_upload, k);
        }
        let mirror: Vec<Vec<u8>> = tx
            .iter(&self.pending_upload_by_ino)
            .map(|g| g.into_inner().map(|(k, _)| k.to_vec()))
            .collect::<Result<_, _>>()?;
        for k in mirror {
            tx.remove(&self.pending_upload_by_ino, k);
        }
        // Plan 30 §M4: the unrecoverable marks describe pending rows; with
        // the rows gone they would only be filtered out, so drop them too.
        let marks: Vec<Vec<u8>> = tx
            .prefix(&self.local, b"poisoned/")
            .map(|g| g.into_inner().map(|(k, _)| k.to_vec()))
            .collect::<Result<_, _>>()?;
        for k in marks {
            tx.remove(&self.local, k);
        }
        crate::store::counter_set_tx(&mut tx, &self.local, crate::store::KV_POISONED_COUNT, 0);
        self.clear_remote_marks_tx(&mut tx)?;
        tx.commit()?;
        Ok(())
    }

    // --------------------------------------------------------- xattr_by_name

    /// Whether any inode carries the xattr `name` (one probe of the
    /// by-name index): e.g. "is there a snapshot-policy root at all".
    pub fn any_xattr_named(&self, name: &str) -> Result<bool, MetaError> {
        let r = self.db.read_tx();
        let mut prefix = name.as_bytes().to_vec();
        prefix.push(0);
        Ok(r.prefix(&self.xattr_by_name, prefix).next().is_some())
    }

    /// Every directory carrying a plan-22 prune policy, by inode.
    pub fn prune_roots(&self) -> Result<Vec<(Ino, String)>, MetaError> {
        self.xattr_roots(crate::prune::PRUNE_XATTR)
    }

    /// Every directory carrying a plan-32 snapshot policy, by inode: the
    /// policy roots. The xattr is the whole binding (no registry), so a
    /// renamed root is still found, and its identity is the inode.
    pub fn snapshot_policy_roots(&self) -> Result<Vec<(Ino, String)>, MetaError> {
        self.xattr_roots(crate::snapsched::SNAPSHOT_POLICY_XATTR)
    }

    /// Every inode carrying the xattr `name`, with its value (lossily as
    /// UTF-8), ascending by inode: one prefix scan of the `xattr_by_name`
    /// index, which replay maintains for every shared xattr.
    fn xattr_roots(&self, name: &str) -> Result<Vec<(Ino, String)>, MetaError> {
        let r = self.db.read_tx();
        let mut prefix = name.as_bytes().to_vec();
        prefix.push(0);
        let mut out = Vec::new();
        for guard in r.prefix(&self.xattr_by_name, prefix.clone()) {
            let (k, v) = guard.into_inner()?;
            if k.len() < 8 {
                continue;
            }
            let ino = u64::from_be_bytes(k[k.len() - 8..].try_into().unwrap());
            out.push((ino, String::from_utf8_lossy(&v).into_owned()));
        }
        out.sort_by_key(|(ino, _)| *ino);
        Ok(out)
    }

    pub fn effective_prune_policy(&self, ino: Ino) -> Result<Option<(Ino, String)>, MetaError> {
        let r = self.db.read_tx();
        let mut cursor = Some(ino);
        while let Some(cur) = cursor {
            if let Some(v) =
                get_one_xattr(&r, &self.ns, &self.blobs, cur, crate::prune::PRUNE_XATTR)?
            {
                return Ok(Some((cur, String::from_utf8_lossy(&v).into_owned())));
            }
            cursor = self.parent_of_at(&r, cur)?;
        }
        Ok(None)
    }
}

pub(crate) fn xattr_by_name_key(name: &str, ino: Ino) -> Vec<u8> {
    let mut k = name.as_bytes().to_vec();
    k.push(0);
    k.extend_from_slice(&ino.to_be_bytes());
    k
}

pub(crate) fn xattr_by_name_put_tx(
    tx: &mut SingleWriterWriteTx,
    ks: &SingleWriterTxKeyspace,
    name: &str,
    ino: Ino,
    value: &[u8],
) {
    tx.insert(ks, xattr_by_name_key(name, ino), value.to_vec());
}

pub(crate) fn xattr_by_name_del_tx(
    tx: &mut SingleWriterWriteTx,
    ks: &SingleWriterTxKeyspace,
    name: &str,
    ino: Ino,
) {
    tx.remove(ks, xattr_by_name_key(name, ino));
}

pub(crate) fn xattr_by_name_del_all_tx(
    tx: &mut SingleWriterWriteTx,
    ks: &SingleWriterTxKeyspace,
    ino: Ino,
    names: impl IntoIterator<Item = Vec<u8>>,
) {
    for name in names {
        tx.remove(ks, {
            let mut k = name;
            k.push(0);
            k.extend_from_slice(&ino.to_be_bytes());
            k
        });
    }
}

// --------------------------------------------------------------- pins

#[derive(serde::Serialize, serde::Deserialize)]
struct PinRow {
    ino: Ino,
    pinned_at: i64,
}

impl Meta {
    pub fn add_pin(&self, path: &str, ino: Ino) -> Result<(), MetaError> {
        let row = PinRow {
            ino,
            pinned_at: constellation_fs_core::types::now_ns(),
        };
        self.pins
            .insert(path.as_bytes(), postcard::to_allocvec(&row)?)?;
        Ok(())
    }

    /// Returns whether `path` was pinned (and is now removed).
    pub fn remove_pin(&self, path: &str) -> Result<bool, MetaError> {
        Ok(self.pins.take(path.as_bytes())?.is_some())
    }

    pub fn pins(&self) -> Result<Vec<(String, Ino)>, MetaError> {
        let r = self.db.read_tx();
        let mut out = Vec::new();
        for guard in r.iter(&self.pins) {
            let (k, v) = guard.into_inner()?;
            let row: PinRow = postcard::from_bytes(&v)?;
            out.push((String::from_utf8_lossy(&k).into_owned(), row.ino));
        }
        out.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(out)
    }
}

// -------------------------------------------------------------- epochs

const PROMISE_ISSUED: &str = "epoch_promise_issued_ms";
const PROMISE_JOINING: &str = "epoch_promise_joining";

#[cfg(any(test, feature = "test-util"))]
thread_local! {
    static FAIL_EPOCH_SYNC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Tests only: the next sync of an epoch row on this thread fails, after the
/// row was committed.
#[cfg(any(test, feature = "test-util"))]
pub fn fail_next_epoch_sync_on_this_thread_for_tests() {
    FAIL_EPOCH_SYNC.with(|f| f.set(true));
}

#[derive(serde::Serialize)]
struct EpochRowEnc {
    members: Vec<u64>,
    base: std::collections::BTreeMap<String, u64>,
    promised_at: i64,
    state: String,
    /// ADR-51: the lease tenure `(holder, lease epoch)` the epoch's
    /// activation resolved as its carrier; `None` with `heard`: it carried
    /// none.
    carrier: Option<(u64, u64)>,
    /// ADR-99: this node knows of the activation, so `carrier` is the whole
    /// truth. Never taken back.
    heard: bool,
    /// ADR-99: this node takes no activation of it from its proposer any
    /// more ([`Meta::bar_epoch`]).
    barred: bool,
}

/// How this node's part in an epoch ends ([`Meta::end_epoch`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EpochEnd {
    /// It is over.
    Closed,
    /// It was over before this node heard of its activation; it carried
    /// this tenure.
    Over(Option<(u64, u64)>),
    /// It was never activated and never will be.
    Void,
    /// This node leaves it without knowing either. It stays evidence for
    /// every tenure of a member until it is resolved
    /// ([`Meta::unresolved_epochs`]).
    Unresolved,
}

/// What this node's row says of an epoch ([`Meta::epoch_fate`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EpochFate {
    /// No row: this node never acked it.
    Unknown,
    /// Acked, its activation not heard. `open`: this node is still in it.
    /// `barred`: see [`Meta::bar_epoch`].
    Promised { open: bool, barred: bool },
    /// Activated, and still open here.
    Active,
    /// Activated once and over.
    Over { carrier: Option<(u64, u64)> },
    /// Never activated.
    Void,
    /// No ack of it on record when it was barred ([`Meta::bar_epoch`]), and
    /// it gets none any more.
    Refused,
}

const EPOCH_CLOSED: &str = "closed";
const EPOCH_VOID: &str = "void";
const EPOCH_REFUSED: &str = "refused";

/// The row as builds before ADR-99 wrote it, which is how it still begins:
/// `(members, base, promised_at, state, carrier)`.
type EpochRowHead = (
    Vec<u64>,
    std::collections::BTreeMap<String, u64>,
    i64,
    String,
    Option<(u64, u64)>,
);

impl EpochRowEnc {
    /// A row that ends after its head is one of a build before ADR-99. It
    /// says that the epoch was activated by its state or its carrier. Closed
    /// without a carrier it may also be one whose activation this node never
    /// heard, so it counts as unresolved.
    fn decode(bytes: &[u8]) -> Result<Self, MetaError> {
        let (head, tail) = postcard::take_from_bytes::<EpochRowHead>(bytes)?;
        let (members, base, promised_at, state, carrier) = head;
        let (heard, barred) = if tail.is_empty() {
            let heard = carrier.is_some() || state == "active" || state == "frozen";
            (heard, false)
        } else {
            postcard::from_bytes(tail)?
        };
        Ok(Self {
            members,
            base,
            promised_at,
            state,
            carrier,
            heard,
            barred,
        })
    }

    /// Whether the epoch may have carried the lease of `holder` at `epoch`, as far as this
    /// node knows.
    fn may_carry(&self, holder: u64, epoch: u64) -> bool {
        let unresolved = !self.heard && self.state != EPOCH_VOID;
        self.members.contains(&holder) && (unresolved || self.carrier == Some((holder, epoch)))
    }

    fn ended(&self) -> bool {
        [EPOCH_CLOSED, EPOCH_VOID, EPOCH_REFUSED].contains(&self.state.as_str())
    }

    fn end(&mut self, end: EpochEnd) {
        self.state = EPOCH_CLOSED.into();
        match end {
            EpochEnd::Closed | EpochEnd::Unresolved => {}
            EpochEnd::Over(carrier) => {
                self.heard = true;
                self.carrier = carrier;
            }
            EpochEnd::Void if !self.heard => self.state = EPOCH_VOID.into(),
            // An activation that was heard is not unheard.
            EpochEnd::Void => {}
        }
    }
}

impl Meta {
    fn epoch_row(&self, epoch_id: &str) -> Result<Option<EpochRowEnc>, MetaError> {
        self.epochs
            .get(epoch_id.as_bytes())?
            .map(|v| EpochRowEnc::decode(&v))
            .transpose()
    }

    /// Persist the open epoch row `epoch_id`. `carrier` is recorded once the
    /// activation resolved it; `None` keeps what the row already records
    /// (a state change after the activation does not forget it). An epoch
    /// that ended here never opens again (ADR-99): refused.
    pub fn persist_epoch(
        &self,
        epoch_id: &str,
        members: &[u64],
        base: &std::collections::BTreeMap<String, u64>,
        promised_at: i64,
        state: &str,
        carrier: Option<(u64, u64)>,
    ) -> Result<(), MetaError> {
        let old = self.epoch_row(epoch_id)?;
        if old.as_ref().is_some_and(EpochRowEnc::ended) {
            return Err(MetaError::Invalid(format!("epoch {epoch_id} ended here")));
        }
        let old_barred = old.as_ref().is_some_and(|r| r.barred);
        let row = EpochRowEnc {
            members: members.to_vec(),
            base: base.clone(),
            promised_at,
            state: state.to_string(),
            carrier: carrier.or(old.as_ref().and_then(|r| r.carrier)),
            heard: carrier.is_some()
                || state == "active"
                || state == "frozen"
                || old.is_some_and(|r| r.heard),
            barred: old_barred,
        };
        let bytes = postcard::to_allocvec(&row)?;
        // Called after every epoch-machine step: write (and sync) only a
        // change. M16: an epoch promise or membership forgotten on a
        // power loss is a safety problem (the node could accept a second
        // proposal, or promise while still a member), so it is synced
        // before the machine acts on it further.
        if self
            .epochs
            .get(epoch_id.as_bytes())?
            .is_some_and(|v| *v == *bytes)
        {
            return Ok(());
        }
        self.epochs.insert(epoch_id.as_bytes(), bytes)?;
        self.sync_epoch_row()
    }

    /// Record the activation of the promised epoch `epoch_id` with the lease
    /// tenure it carries, and `note` (a key of the local table, its value)
    /// with it, in one synced transaction (ADR-99). An epoch that ended
    /// here, or that this node never promised, is refused.
    pub fn activate_epoch(
        &self,
        epoch_id: &str,
        carrier: Option<(u64, u64)>,
        note: (&str, &str),
    ) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        let row = tx.get(&self.epochs, epoch_id.as_bytes())?;
        let mut row = match row.map(|v| EpochRowEnc::decode(&v)).transpose()? {
            Some(row) if !row.ended() => row,
            _ => {
                return Err(MetaError::Invalid(format!(
                    "epoch {epoch_id} is not promised here"
                )))
            }
        };
        row.state = "active".into();
        row.heard = true;
        row.carrier = carrier;
        tx.insert(
            &self.epochs,
            epoch_id.as_bytes().to_vec(),
            postcard::to_allocvec(&row)?,
        );
        kv_set_tx(&mut tx, &self.local, note.0, note.1);
        tx.commit()?;
        self.sync_epoch_row()
    }

    /// ADR-118: whether this node is in an epoch that may carry the lease of `holder` at
    /// `epoch`, or about to join one. The gate comes before the epoch's row, so a gate
    /// without an open row is a join under way: it may.
    pub(super) fn joined_may_carry(
        &self,
        r: &impl Readable,
        holder: u64,
        epoch: u64,
    ) -> Result<bool, MetaError> {
        if kv_get_tx(r, &self.local, PROMISE_JOINING)?.as_deref() != Some("1") {
            return Ok(false);
        }
        let mut open = false;
        for guard in r.iter(&self.epochs) {
            let row = EpochRowEnc::decode(&guard.into_inner()?.1)?;
            if row.ended() {
                continue;
            }
            open = true;
            if row.may_carry(holder, epoch) {
                return Ok(true);
            }
        }
        Ok(!open)
    }

    /// The sync behind an epoch row that was just committed. After a failed
    /// one the row may or may not outlive this process.
    fn sync_epoch_row(&self) -> Result<(), MetaError> {
        #[cfg(any(test, feature = "test-util"))]
        if FAIL_EPOCH_SYNC.with(|f| f.replace(false)) {
            return Err(MetaError::Fjall(fjall::Error::Poisoned));
        }
        self.sync()
    }

    /// The epochs this node left without knowing what became of them, with
    /// their members (ADR-99): it goes on asking.
    pub fn unresolved_epochs(&self) -> Result<Vec<(String, Vec<u64>)>, MetaError> {
        let r = self.db.read_tx();
        let mut out = Vec::new();
        for guard in r.iter(&self.epochs) {
            let (k, v) = guard.into_inner()?;
            let row = EpochRowEnc::decode(&v)?;
            if row.state == EPOCH_CLOSED && !row.heard {
                out.push((String::from_utf8_lossy(&k).into_owned(), row.members));
            }
        }
        Ok(out)
    }

    /// Promise `epoch_id`, and end `replaced`, the epoch this node leaves
    /// for it, in one synced transaction: no crash leaves it in both, or in
    /// neither. An id this node has a row for is refused, unless it is the
    /// same promise again (ADR-99).
    pub fn join_epoch(
        &self,
        epoch_id: &str,
        members: &[u64],
        base: &std::collections::BTreeMap<String, u64>,
        promised_at: i64,
        replaced: Option<(&str, EpochEnd)>,
    ) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        if let Some(v) = tx.get(&self.epochs, epoch_id.as_bytes())? {
            let row = EpochRowEnc::decode(&v)?;
            if row.ended() || row.members != members {
                return Err(MetaError::Invalid(format!(
                    "epoch {epoch_id} is on record as another promise, or as ended"
                )));
            }
        } else {
            let row = EpochRowEnc {
                members: members.to_vec(),
                base: base.clone(),
                promised_at,
                state: "promised".into(),
                carrier: None,
                heard: false,
                barred: false,
            };
            tx.insert(
                &self.epochs,
                epoch_id.as_bytes().to_vec(),
                postcard::to_allocvec(&row)?,
            );
        }
        if let Some((id, end)) = replaced {
            if let Some(v) = tx.get(&self.epochs, id.as_bytes())? {
                let mut row = EpochRowEnc::decode(&v)?;
                row.end(end);
                tx.insert(
                    &self.epochs,
                    id.as_bytes().to_vec(),
                    postcard::to_allocvec(&row)?,
                );
            }
        }
        tx.commit()?;
        self.sync_epoch_row()
    }

    /// ADR-51 (membership evidence): the member sets of the persisted epoch
    /// rows that may have carried the lease tenure `(holder, lease_epoch)`:
    /// rows whose members contain `holder` and whose recorded carrier is
    /// that tenure exactly, or whose activation this node cannot rule out
    /// (ADR-99: promised, or left [`EpochEnd::Unresolved`]). Rows are never
    /// pruned, so a node that joined an epoch before it formed reports it
    /// whatever it holds.
    pub fn epochs_possibly_carrying(
        &self,
        holder: u64,
        lease_epoch: u64,
    ) -> Result<Vec<Vec<u64>>, MetaError> {
        super::read_faults::check("epochs_possibly_carrying")?;
        let r = self.db.read_tx();
        let mut out = Vec::new();
        for guard in r.iter(&self.epochs) {
            let (_, v) = guard.into_inner()?;
            let row = EpochRowEnc::decode(&v)?;
            if row.may_carry(holder, lease_epoch) {
                let mut members = row.members;
                members.sort_unstable();
                out.push(members);
            }
        }
        out.sort();
        out.dedup();
        Ok(out)
    }

    pub fn load_open_epoch(&self) -> Result<Option<EpochRow>, MetaError> {
        super::read_faults::check("open epoch")?;
        let r = self.db.read_tx();
        let mut best: Option<(String, EpochRowEnc)> = None;
        for guard in r.iter(&self.epochs) {
            let (k, v) = guard.into_inner()?;
            let row = EpochRowEnc::decode(&v)?;
            if row.ended() {
                continue;
            }
            let id = String::from_utf8_lossy(&k).into_owned();
            if best
                .as_ref()
                .is_none_or(|(_, b)| row.promised_at > b.promised_at)
            {
                best = Some((id, row));
            }
        }
        Ok(best.map(|(id, row)| (id, row.members, row.base, row.promised_at, row.state)))
    }

    /// Tests only: `bytes` as the row of `epoch_id`.
    #[cfg(any(test, feature = "test-util"))]
    pub fn put_raw_epoch_row_for_tests(&self, epoch_id: &str, bytes: &[u8]) {
        self.epochs
            .insert(epoch_id.as_bytes(), bytes.to_vec())
            .expect("a test's row");
    }

    /// What this node has on record of `epoch_id` (ADR-99).
    pub fn epoch_fate(&self, epoch_id: &str) -> Result<EpochFate, MetaError> {
        Ok(match self.epoch_row(epoch_id)? {
            None => EpochFate::Unknown,
            Some(r) if r.state == EPOCH_VOID => EpochFate::Void,
            Some(r) if r.state == EPOCH_REFUSED => EpochFate::Refused,
            Some(r) if !r.heard => EpochFate::Promised {
                open: !r.ended(),
                barred: r.barred,
            },
            Some(r) if r.ended() => EpochFate::Over { carrier: r.carrier },
            Some(_) => EpochFate::Active,
        })
    }

    /// The lease tenure the row of `epoch_id` says it carried.
    pub fn epoch_carrier(&self, epoch_id: &str) -> Result<Option<(u64, u64)>, MetaError> {
        Ok(self.epoch_row(epoch_id)?.and_then(|r| r.carrier))
    }

    /// This node takes no activation of `epoch_id` from its proposer from
    /// here on, synced: the proposer was retired, and the other members ask
    /// whether anybody heard one (ADR-99). An epoch this node has no row for
    /// is refused for good. (That is no proof that it was never activated:
    /// the row may have gone with an earlier store.)
    pub fn bar_epoch(&self, epoch_id: &str) -> Result<EpochFate, MetaError> {
        let mut tx = self.db.write_tx();
        let row = match tx.get(&self.epochs, epoch_id.as_bytes())? {
            Some(v) => EpochRowEnc {
                barred: true,
                ..EpochRowEnc::decode(&v)?
            },
            None => EpochRowEnc {
                members: Vec::new(),
                base: Default::default(),
                promised_at: 0,
                state: EPOCH_REFUSED.into(),
                carrier: None,
                heard: false,
                barred: true,
            },
        };
        tx.insert(
            &self.epochs,
            epoch_id.as_bytes().to_vec(),
            postcard::to_allocvec(&row)?,
        );
        tx.commit()?;
        self.sync_epoch_row()?;
        self.epoch_fate(epoch_id)
    }

    /// The proposer of `epoch_id` gave it up, and this node has not acked it:
    /// a proposal of it that comes in late is refused (ADR-99).
    pub fn void_epoch(&self, epoch_id: &str) -> Result<(), MetaError> {
        if self.bar_epoch(epoch_id)? == EpochFate::Refused {
            self.end_epoch(epoch_id, EpochEnd::Void)?;
        }
        Ok(())
    }

    /// The largest number in an epoch id `<node>-<number>-<random>` this node
    /// has a row for: its next proposal takes a larger one, so its ids grow
    /// also when the clock steps back (ADR-99).
    pub fn last_epoch_stamp(&self, node: u64) -> Result<i64, MetaError> {
        let prefix = format!("{node}-");
        let r = self.db.read_tx();
        let mut last = 0;
        for guard in r.iter(&self.epochs) {
            let (k, _) = guard.into_inner()?;
            let stamp = std::str::from_utf8(&k)
                .ok()
                .and_then(|id| id.strip_prefix(&prefix))
                .and_then(|n| n.split('-').next()?.parse::<i64>().ok());
            last = last.max(stamp.unwrap_or(0));
        }
        Ok(last)
    }

    /// End this node's part in `epoch_id`, synced: only then may the
    /// machine leave it, or another node be told (ADR-99). A row that has
    /// ended stays as it is, except that an unresolved one may be resolved.
    pub fn end_epoch(&self, epoch_id: &str, end: EpochEnd) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        if let Some(v) = tx.get(&self.epochs, epoch_id.as_bytes())? {
            let mut row = EpochRowEnc::decode(&v)?;
            if row.ended() && (row.heard || row.state == EPOCH_VOID) {
                return Ok(());
            }
            row.end(end);
            tx.insert(
                &self.epochs,
                epoch_id.as_bytes().to_vec(),
                postcard::to_allocvec(&row)?,
            );
        }
        tx.commit()?;
        self.sync_epoch_row()
    }

    // ------------------------------------------- plan 30 §M10: promises

    /// The last heartbeat promise this node *issued*, as the instant on its
    /// wall clock it ends (persisted before its PUT; 0: none): token 0 of
    /// the persisted stamp, or the whole value an older build wrote. Status
    /// only; the join gate counts the wait-clock end.
    pub fn promise_issued(&self) -> Result<i64, MetaError> {
        Ok(self
            .kv_get(PROMISE_ISSUED)?
            .and_then(|v| {
                v.split_whitespace()
                    .next()
                    .and_then(|t| t.parse::<i64>().ok())
            })
            .unwrap_or(0))
    }

    /// At start, before any promise is issued or any join considered: the
    /// last promise the previous process issued, on this process's wait
    /// clock, from its persisted boot stamp (plan 43 C7a: from the raw
    /// clock on the same boot, the recorded span on another boot, and
    /// `default_span_ms`, the longest a promise lives, for a value an
    /// older build wrote). Never lowers what is known. `None`: nothing
    /// issued, or nothing left of it.
    pub fn load_promise_issued(&self, now: Now, default_span_ms: i64) -> Option<WaitMs> {
        let stored = match self.read_horizon_value(PROMISE_ISSUED) {
            Ok(v) => v?,
            Err(error) => {
                // Not "nothing issued": the join gate waits the longest a
                // promise lives, and the next promise stores at least that
                // ([`Meta::promise_issue`]).
                tracing::warn!(%error, "the last promise could not be read; waiting its default span");
                let fallback = now.wait.plus(default_span_ms.max(0) as u64);
                let mut twin = self.promise_issued_wait.lock().unwrap();
                *twin = Some((*twin).unwrap_or(WaitMs(0)).max(fallback));
                self.promise_unverified
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                return Some(fallback);
            }
        };
        let stamp = crate::store::horizon::parse_stamp(&stored, default_span_ms);
        let end = now.wait_of_stamp(&stamp);
        let mut twin = self.promise_issued_wait.lock().unwrap();
        // Known, even when nothing is left: the gate then has no wait.
        let known = (*twin).unwrap_or(WaitMs(0)).max(end.unwrap_or(now.wait));
        *twin = Some(known);
        end
    }

    /// The span a promise left by an unknown writer is waited out for when
    /// nothing loaded it at start (tests; the daemon and the simulation
    /// load it with their promise TTL).
    const PROMISE_FALLBACK_SPAN_MS: i64 = 60_000;

    /// Persist a new promise before publishing it. Refused (`Ok(false)`,
    /// nothing written) while a continuation-epoch join holds the gate
    /// ([`Meta::promise_join_begin`]): a member publishes no promise. The
    /// check and the write are one write transaction, and the join gate
    /// takes the same (single) writer lock, so a promise can never be
    /// issued between a join's check and its gate.
    ///
    /// The promise binds this node for `span_ms` from `now` on its wait
    /// clock, where the join gate waits it out (plan 43 C7b, row 3: a
    /// duration measured by the promiser alone; no wall value of this node
    /// is mapped, and none is compared by another). It is stamped with the
    /// boot (plan 43 C7a): the persisted value is `<wall> <span> <boot>
    /// <raw_until>` ([`crate::store::horizon`]), `<wall>` being the instant
    /// it ends on this node's wall clock, for status only.
    pub fn promise_issue(&self, span_ms: u64, now: Now) -> Result<bool, MetaError> {
        self.ensure_promise_loaded(now);
        let mut tx = self.db.write_tx();
        if kv_get_tx(&tx, &self.local, PROMISE_JOINING)?.as_deref() == Some("1") {
            return Ok(false);
        }
        let end = now.wait.plus(span_ms);
        let known = *self.promise_issued_wait.lock().unwrap();
        let unverified = self
            .promise_unverified
            .load(std::sync::atomic::Ordering::SeqCst);
        let extends = unverified || known.is_none_or(|known| end > known);
        // An unreadable stored promise (the fallback in `known`) is not
        // lowered: this one stores at least that end.
        let end = if unverified {
            end.max(known.unwrap_or(end))
        } else {
            end
        };
        if extends {
            let mut stamp = now.stamp_of_wait(end);
            stamp.wall = now.wall.plus(end.since(now.wait).max(0) as u64);
            kv_set_tx(
                &mut tx,
                &self.local,
                PROMISE_ISSUED,
                &crate::store::horizon::format_stamp(&stamp),
            );
        }
        tx.commit()?;
        // M16: on stable storage before it is published. A node that
        // forgot a promise after a power loss could join an epoch before
        // the time it promised, which a taker counted on.
        if extends {
            self.sync()?;
            *self.promise_issued_wait.lock().unwrap() = Some(end);
            self.promise_unverified
                .store(false, std::sync::atomic::Ordering::SeqCst);
        }
        Ok(true)
    }

    /// The promise of an earlier process, if nothing has loaded it yet.
    fn ensure_promise_loaded(&self, now: Now) {
        if self.promise_issued_wait.lock().unwrap().is_none() {
            self.load_promise_issued(now, Self::PROMISE_FALLBACK_SPAN_MS);
        }
    }

    /// A continuation-epoch join: allowed only once the last issued
    /// promise has run out on this node's wait clock, and from then on no
    /// promise is issued until [`Meta::promise_join_end`]. Idempotent while
    /// the gate is held.
    ///
    /// Plan 43 C7a: a wait, so it is measured on the wait clock whoever
    /// issued the promise: this process (its end is in memory) or an earlier
    /// one (loaded from its boot stamp: a forward step of the wall clock
    /// while this node was up or down cannot let the promiser join early,
    /// Appendix B row 14).
    pub fn promise_join_begin(&self, now: Now) -> Result<bool, MetaError> {
        self.ensure_promise_loaded(now);
        let mut tx = self.db.write_tx();
        if kv_get_tx(&tx, &self.local, PROMISE_JOINING)?.as_deref() == Some("1") {
            return Ok(true);
        }
        let early = self
            .promise_issued_wait
            .lock()
            .unwrap()
            .is_some_and(|end| now.wait < end);
        if early {
            return Ok(false);
        }
        kv_set_tx(&mut tx, &self.local, PROMISE_JOINING, "1");
        tx.commit()?;
        // M16: a member publishes no promise; that must survive a power
        // loss as it survives a process crash.
        self.sync()?;
        Ok(true)
    }

    /// The node is in no open epoch any more: promises may be issued.
    pub fn promise_join_end(&self) -> Result<(), MetaError> {
        if self.promise_joining()? {
            self.kv_set(PROMISE_JOINING, "0")?;
        }
        Ok(())
    }

    pub fn promise_joining(&self) -> Result<bool, MetaError> {
        Ok(self.kv_get(PROMISE_JOINING)?.as_deref() == Some("1"))
    }

    // ---------------------------------------------------------- reintegration

    pub fn unmarked_journal(&self) -> Result<crate::store::JournalBatch, MetaError> {
        let r = self.db.read_tx();
        crate::store::journal::unmarked(&r, &self.journal_ks, &self.reintegration)
    }

    pub fn unmarked_journal_len(&self) -> Result<u64, MetaError> {
        super::read_faults::check("unmarked journal count")?;
        let r = self.db.read_tx();
        crate::store::journal::unmarked_len(&r, &self.journal_ks, &self.reintegration)
    }

    pub fn unmarked_journal_parts(&self) -> Result<Vec<String>, MetaError> {
        let r = self.db.read_tx();
        crate::store::journal::unmarked_parts(&r, &self.journal_ks, &self.reintegration)
    }

    pub fn reintegration_conflict_count(&self) -> Result<u64, MetaError> {
        let r = self.db.read_tx();
        crate::store::journal::conflict_count(&r, &self.reintegration)
    }
}

#[cfg(test)]
mod pending_claim_tests {
    use crate::store::Meta;
    use crate::MetaStore;
    use replicix_chunkfmt::ChunkHash;

    /// One inode needing the same content twice (identical bytes at two
    /// chunk indices, or a sealed chunk plus an earlier manifest) holds
    /// two claims; cancelling one leaves the row, so the chunk still
    /// uploads. An upload satisfies every claim at once.
    #[test]
    fn a_row_counts_claims_and_cancel_withdraws_only_one() {
        let meta = Meta::open_in_memory().unwrap();
        let h = ChunkHash::of(b"same bytes at two indices");
        meta.add_pending_upload(&h, 7).unwrap();
        meta.add_pending_upload(&h, 7).unwrap();
        assert_eq!(meta.pending_upload_claims(&h, 7).unwrap(), 2);
        meta.cancel_pending_upload(&h, 7).unwrap();
        assert_eq!(meta.pending_uploads().unwrap(), vec![(h, 7)]);
        assert!(meta.upload_pending_for_hash(&h).unwrap());
        meta.cancel_pending_upload(&h, 7).unwrap();
        assert!(meta.pending_uploads().unwrap().is_empty());
        // Cancelling what is not there is a no-op.
        meta.cancel_pending_upload(&h, 7).unwrap();

        // The manifest commit's claims count too, and other inodes' rows
        // are separate.
        meta.add_pending_upload(&h, 7).unwrap();
        let file = meta
            .create(constellation_fs_core::types::ROOT_INO, "f", 0o644, 0, 0)
            .unwrap();
        meta.set_manifest_dirty(file.ino, None, b"M", 1, None, None, &[h])
            .unwrap();
        meta.add_pending_upload(&h, file.ino).unwrap();
        assert_eq!(meta.pending_upload_claims(&h, file.ino).unwrap(), 2);
        meta.cancel_pending_upload(&h, file.ino).unwrap();
        assert_eq!(meta.pending_upload_claims(&h, file.ino).unwrap(), 1);
        assert_eq!(meta.pending_upload_claims(&h, 7).unwrap(), 1);
        assert!(meta.upload_pending_for_ino(file.ino).unwrap());
        meta.ack_upload(&h, file.ino).unwrap();
        assert_eq!(meta.pending_upload_claims(&h, file.ino).unwrap(), 0);
        assert_eq!(meta.pending_uploads().unwrap(), vec![(h, 7)]);
        // Per inode: 7's row is not `file`'s.
        assert!(!meta.upload_pending_for_ino(file.ino).unwrap());
        assert!(meta.upload_pending_for_ino(7).unwrap());
    }

    /// Rows written before claims were counted have an empty value: one
    /// claim.
    #[test]
    fn a_legacy_empty_row_is_one_claim() {
        let meta = Meta::open_in_memory().unwrap();
        let h = ChunkHash::of(b"legacy");
        meta.pending_upload
            .insert(super::cr_key(&h, 3), Vec::new())
            .unwrap();
        assert_eq!(meta.pending_upload_claims(&h, 3).unwrap(), 1);
        meta.add_pending_upload(&h, 3).unwrap();
        assert_eq!(meta.pending_upload_claims(&h, 3).unwrap(), 2);
        meta.cancel_pending_upload(&h, 3).unwrap();
        meta.cancel_pending_upload(&h, 3).unwrap();
        assert!(meta.pending_uploads().unwrap().is_empty());
    }

    /// `pending_upload_by_ino` names exactly the rows `pending_upload`
    /// holds.
    fn assert_mirror(meta: &Meta) {
        let mut table: Vec<(u64, ChunkHash)> = meta
            .pending_uploads()
            .unwrap()
            .into_iter()
            .map(|(h, i)| (i, h))
            .collect();
        table.sort();
        let r = meta.db.read_tx();
        let mut mirror: Vec<(u64, ChunkHash)> =
            fjall::Readable::iter(&r, &meta.pending_upload_by_ino)
                .map(|g| {
                    let (k, _) = g.into_inner().unwrap();
                    (
                        u64::from_be_bytes(k[..8].try_into().unwrap()),
                        ChunkHash(k[8..].try_into().unwrap()),
                    )
                })
                .collect();
        mirror.sort();
        assert_eq!(table, mirror);
        for (ino, _) in &table {
            assert!(meta.upload_pending_for_ino(*ino).unwrap());
            let mut by_ino = meta.pending_uploads_for_ino(*ino).unwrap();
            by_ino.sort();
            let want: Vec<ChunkHash> = table
                .iter()
                .filter(|(i, _)| i == ino)
                .map(|(_, h)| *h)
                .collect();
            assert_eq!(by_ino, want);
        }
    }

    /// Plan 39b: the by-inode mirror follows every way a row comes and
    /// goes — claims, cancels, acks, a remote enrolment and its report, a
    /// clear.
    #[test]
    fn the_by_ino_mirror_follows_every_row() {
        let meta = Meta::open_in_memory().unwrap();
        let (a, b, c) = (
            ChunkHash::of(b"a"),
            ChunkHash::of(b"b"),
            ChunkHash::of(b"c"),
        );
        let foreign = (7u64 << crate::store::INO_PREFIX_SHIFT) | 9;
        meta.add_pending_upload(&a, 5).unwrap();
        meta.add_pending_upload(&a, 5).unwrap();
        meta.add_pending_upload(&b, 5).unwrap();
        meta.add_pending_upload(&a, 6).unwrap();
        meta.add_pending_upload(&c, foreign).unwrap();
        assert_mirror(&meta);
        assert!(!meta.upload_pending_for_ino(4).unwrap());
        assert_eq!(meta.pending_inos_for_hash(&a).unwrap(), vec![5, 6]);
        // One of two claims: the row (and its mirror) stays.
        meta.cancel_pending_upload(&a, 5).unwrap();
        assert_mirror(&meta);
        assert_eq!(meta.pending_uploads_for_ino(5).unwrap().len(), 2);
        meta.cancel_pending_upload(&a, 5).unwrap();
        assert_mirror(&meta);
        meta.ack_upload(&b, 5).unwrap();
        assert_mirror(&meta);
        assert!(!meta.upload_pending_for_ino(5).unwrap());
        meta.enroll_remote_chunks(8, &[b], 2).unwrap();
        assert_mirror(&meta);
        assert!(meta.upload_pending_for_ino(8).unwrap());
        meta.ack_remote_chunks(&[b]).unwrap();
        assert_mirror(&meta);
        assert!(!meta.upload_pending_for_ino(8).unwrap());
        meta.clear_pending_uploads().unwrap();
        assert_mirror(&meta);
        assert!(!meta.upload_pending_for_ino(6).unwrap());
        assert!(!meta.upload_pending_for_ino(foreign).unwrap());
    }

    /// A store whose rows predate the mirror gets it built at open, once.
    #[test]
    fn a_store_from_before_the_mirror_builds_it_at_open() {
        let dir = tempfile::tempdir().unwrap();
        let h = ChunkHash::of(b"old row");
        {
            let meta = Meta::open(dir.path()).unwrap();
            meta.pending_upload
                .insert(super::cr_key(&h, 11), super::encode_claims(1))
                .unwrap();
            meta.local.remove(crate::store::KV_PENDING_BY_INO).unwrap();
            assert!(!meta.upload_pending_for_ino(11).unwrap());
            meta.sync().unwrap();
        }
        let meta = Meta::open(dir.path()).unwrap();
        assert!(meta.upload_pending_for_ino(11).unwrap());
        assert_mirror(&meta);
        meta.ack_upload(&h, 11).unwrap();
        assert_mirror(&meta);
    }

    /// Plan 39b's measurement (run by hand: `cargo test --release -p
    /// constellation-meta -- --ignored --nocapture pending_by_ino_cost`):
    /// "does this inode have anything pending" and "this inode's rows"
    /// with a large pending table of other inodes — the scan the review
    /// flagged (what `upload_pending_for_ino` and an inode drain's listing
    /// did before the mirror) against the mirror.
    #[test]
    #[ignore]
    fn pending_by_ino_cost() {
        use fjall::Readable;
        let dir = tempfile::tempdir().unwrap();
        let meta = Meta::open(dir.path()).unwrap();
        for rows in [100_000u64, 400_000] {
            let have = meta.pending_upload_count().unwrap();
            for i in have..rows {
                let h = ChunkHash::of(&i.to_le_bytes());
                meta.add_pending_upload(&h, 1_000 + i % 5_000).unwrap();
            }
            let wanted = 999u64;
            let reps = 20u32;
            let started = std::time::Instant::now();
            for _ in 0..reps {
                let r = meta.db.read_tx();
                let mut found = false;
                for guard in r.iter(&meta.pending_upload) {
                    let (k, _) = guard.into_inner().unwrap();
                    if k[32..40] == wanted.to_be_bytes() {
                        found = true;
                        break;
                    }
                }
                assert!(!found);
            }
            let scan = started.elapsed() / reps;
            let started = std::time::Instant::now();
            for _ in 0..reps {
                assert!(!meta.upload_pending_for_ino(wanted).unwrap());
            }
            let seek = started.elapsed() / reps;
            let started = std::time::Instant::now();
            for _ in 0..reps {
                let n = meta
                    .pending_uploads()
                    .unwrap()
                    .into_iter()
                    .filter(|(_, i)| *i == 1_000)
                    .count();
                assert!(n > 0);
            }
            let list_scan = started.elapsed() / reps;
            let started = std::time::Instant::now();
            for _ in 0..reps {
                assert!(!meta.pending_uploads_for_ino(1_000).unwrap().is_empty());
            }
            let list_seek = started.elapsed() / reps;
            println!(
                "{rows} pending rows: nothing-pending check scan {scan:?} -> mirror {seek:?}; \
                 one inode's rows scan {list_scan:?} -> mirror {list_seek:?}"
            );
        }
    }
}

#[cfg(test)]
mod journal_read_fault_tests {
    use crate::store::Meta;
    use crate::MetaStore;

    /// The test hook fails exactly the next `n` emptiness reads, whichever
    /// thread makes them, and then lets reads through again.
    #[test]
    fn the_journal_read_fault_hook_fails_n_reads_on_any_thread() {
        let meta = std::sync::Arc::new(Meta::open_in_memory().unwrap());
        meta.fail_journal_emptiness_reads_for_tests(2);
        assert!(meta.journal_is_empty().is_err());
        let other = meta.clone();
        let err = std::thread::spawn(move || other.journal_len())
            .join()
            .unwrap()
            .unwrap_err();
        assert!(err.to_string().contains("injected journal read fault"));
        assert!(meta.journal_is_empty().unwrap());
        assert_eq!(meta.journal_len().unwrap(), 0);
    }
}
