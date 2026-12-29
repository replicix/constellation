//! Path resolution, the plan 29 M2 publisher's read surface
//! (`tree_inode_at`, `ns_get_at`, `resolve_local_payload_at`,
//! `dump_replicated`), and `recursive_size` (a DFS over `0x02` since
//! there is no maintained per-directory counter yet — that is plan 29
//! M3).

use crate::error::MetaError;
use crate::store::{atime, ns, Meta};
use crate::TreeInode;
use constellation_fs_core::types::ROOT_INO;
use constellation_fs_core::{FileAttr, Ino};
use constellation_mtree::keys;
use constellation_mtree::record::{InodeRecord, Kind, Payload};
use fjall::Readable;

/// Plan 42 §5.1.1: the content identity of a regular file's committed
/// record — blake3 over its size, mtime, ctime and manifest as stored
/// (the hash of a spilled manifest's blob, or the bytes of an inline
/// one: no blob read), truncated to 128 bits. `None` for every other
/// kind. Equal stamps mean the same committed content: every manifest,
/// size or time change (a commit, a truncate, an apply of another node's
/// write) moves at least one of the four, and a commit's `ctime` never
/// goes back (`writes::commit_ctime`); what can return a row verbatim (a
/// stranding rollback) reports itself ([`Meta::set_rollback_hook`]).
pub fn content_stamp(rec: &InodeRecord) -> Option<u128> {
    if rec.attrs.kind != Kind::File {
        return None;
    }
    let mut h = blake3::Hasher::new();
    h.update(b"constellation content stamp v1");
    h.update(&rec.attrs.size.to_le_bytes());
    h.update(&rec.attrs.mtime_ns.to_le_bytes());
    h.update(&rec.attrs.ctime_ns.to_le_bytes());
    match &rec.manifest {
        None => {
            h.update(&[0]);
        }
        Some(Payload::Inline(bytes)) => {
            h.update(&[1]);
            h.update(&(bytes.len() as u64).to_le_bytes());
            h.update(bytes);
        }
        Some(Payload::Spilled(hash)) => {
            h.update(&[2]);
            h.update(&hash.0);
        }
    }
    let digest = h.finalize();
    let mut out = [0u8; 16];
    out.copy_from_slice(&digest.as_bytes()[..16]);
    Some(u128::from_le_bytes(out))
}

/// [`Meta::attr_and_manifest`]'s answer.
type AttrAndManifest = (FileAttr, Option<Vec<u8>>);

/// [`Meta::attr_and_any_manifest`]'s answer.
type AttrAndAnyManifest = (Option<FileAttr>, Option<Vec<u8>>);

impl Meta {
    /// Plan 42 §5.1.1: [`crate::MetaStore::getattr`] and the inode's
    /// [`content_stamp`] from one record read (an open needs both).
    pub fn getattr_stamped(&self, ino: Ino) -> Result<Option<(FileAttr, Option<u128>)>, MetaError> {
        let r = self.db.read_tx();
        let Some(rec) = ns::get_inode_any(&r, &self.ns, &self.orphans, ino)? else {
            return Ok(None);
        };
        let at = atime::get_atime(&r, &self.atime, ino)?;
        Ok(Some((
            ns::attrs_to_fileattr(ino, &rec.attrs, at),
            content_stamp(&rec),
        )))
    }

    /// The inode's [`content_stamp`] alone (`None` too for an inode this
    /// replica does not hold).
    pub fn content_stamp(&self, ino: Ino) -> Result<Option<u128>, MetaError> {
        Ok(self.getattr_stamped(ino)?.and_then(|(_, stamp)| stamp))
    }

    pub fn resolve_path(&self, path: &str) -> Result<Option<Ino>, MetaError> {
        super::read_faults::check("resolve_path")?;
        let r = self.db.read_tx();
        let mut cur = ROOT_INO;
        for seg in path.split('/').filter(|s| !s.is_empty()) {
            match ns::child_ino(&r, &self.ns, cur, seg)? {
                Some(next) => cur = next,
                None => return Ok(None),
            }
        }
        Ok(Some(cur))
    }

    pub fn parent_of(&self, ino: Ino) -> Result<Option<Ino>, MetaError> {
        super::read_faults::check("parent_of")?;
        let r = self.db.read_tx();
        self.parent_of_at(&r, ino)
    }

    /// Every directory holding a name for `ino` (one for a directory,
    /// one per hard link otherwise; empty for the root and for an
    /// unlinked orphan). A node-private scratch entry (`scratch.rs`) has
    /// its names in the scratch namespace, and they are answered from
    /// there when the shared one has none. One read snapshot.
    pub fn parents_of(&self, ino: Ino) -> Result<Vec<Ino>, MetaError> {
        if ino == ROOT_INO {
            return Ok(Vec::new());
        }
        let r = self.db.read_tx();
        let range = keys::names_of(ino);
        for (keyspace, primaries) in [(&self.ns, Some(&self.primaries)), (&self.scratch, None)] {
            let mut parents = Vec::new();
            let mut span = ns::key_range_bounds(&range);
            if let Some(primaries) = primaries {
                // From the primary name: no live name lies below it.
                let row = crate::store::primaries::primary_of(&r, primaries, ino)?;
                #[cfg(any(test, feature = "test-util"))]
                crate::store::primaries::assert_row_is_first_key(
                    &r,
                    keyspace,
                    ino,
                    row.as_ref(),
                    "parents_of",
                );
                match row {
                    Some(row) => span.start = row.key(ino),
                    None => continue,
                }
            }
            for guard in r.range(keyspace, span) {
                let (k, _) = guard.into_inner()?;
                if let keys::Key::RDentry { parent_ino, .. } = keys::Key::parse(&k)? {
                    if parents.last() != Some(&parent_ino) {
                        parents.push(parent_ino);
                    }
                }
            }
            if !parents.is_empty() {
                return Ok(parents);
            }
        }
        Ok(Vec::new())
    }

    pub(crate) fn parent_of_at(
        &self,
        r: &impl Readable,
        ino: Ino,
    ) -> Result<Option<Ino>, MetaError> {
        ns::parent_of(r, &self.ns, Some(&self.primaries), ino)
    }

    /// The attributes and the manifest of `ino` as one commit left them.
    pub fn attr_and_manifest(&self, ino: Ino) -> Result<Option<AttrAndManifest>, MetaError> {
        self.attr_and_manifest_at(&self.db.read_tx(), ino)
    }

    /// The same for what a file's content is read by: a node-private scratch
    /// file (`scratch.rs`) has its manifest here, and no attributes, as from
    /// [`crate::MetaStore::getattr`]. One read snapshot: `None` is no file at
    /// all, not one that a rename out of a scratch directory moves just now.
    pub fn attr_and_any_manifest(&self, ino: Ino) -> Result<Option<AttrAndAnyManifest>, MetaError> {
        let r = self.db.read_tx();
        if let Some((attr, manifest)) = self.attr_and_manifest_at(&r, ino)? {
            return Ok(Some((Some(attr), manifest)));
        }
        let private = self.scratch_manifest_at(&r, ino)?;
        Ok(private.map(|manifest| (None, manifest)))
    }

    fn attr_and_manifest_at(
        &self,
        r: &impl Readable,
        ino: Ino,
    ) -> Result<Option<AttrAndManifest>, MetaError> {
        let Some(rec) = ns::get_inode_any(r, &self.ns, &self.orphans, ino)? else {
            return Ok(None);
        };
        // Past the attributes: a write here must not reach the manifest.
        super::read_faults::check("manifest")?;
        let at = atime::get_atime(r, &self.atime, ino)?;
        let manifest = match &rec.manifest {
            Some(p) => Some(ns::resolve_payload(r, &self.blobs, p)?),
            None => None,
        };
        Ok(Some((ns::attrs_to_fileattr(ino, &rec.attrs, at), manifest)))
    }

    /// Upward walk to the root via the `0x04` reverse index. Silently
    /// stops (returning a partial path) on a broken parent chain,
    /// matching the old engine.
    pub fn path_of(&self, ino: Ino) -> Result<String, MetaError> {
        super::read_faults::check("path_of")?;
        if ino == ROOT_INO {
            return Ok("/".to_string());
        }
        let r = self.db.read_tx();
        let mut names = Vec::new();
        let mut cur = ino;
        loop {
            let row = crate::store::primaries::primary_of(&r, &self.primaries, cur)?;
            #[cfg(any(test, feature = "test-util"))]
            crate::store::primaries::assert_row_is_first_key(
                &r,
                &self.ns,
                cur,
                row.as_ref(),
                "path_of",
            );
            let Some(row) = row else {
                break;
            };
            let parent_ino = row.parent();
            names.push(row.name_lossy());
            if parent_ino == ROOT_INO {
                break;
            }
            cur = parent_ino;
        }
        names.reverse();
        Ok(format!("/{}", names.join("/")))
    }

    /// The directories from the root down to `ino` with the name each
    /// has in the one above: `[(ROOT_INO, ""), (a, "a"), …, (ino, "x")]`,
    /// in one read snapshot. Unlike [`Self::path_of`] a chain that does
    /// not reach the root (an unlinked directory, a broken reverse index)
    /// is `None`, never a partial path.
    pub fn ancestry(&self, ino: Ino) -> Result<Option<Vec<(Ino, String)>>, MetaError> {
        let r = self.db.read_tx();
        let mut chain = vec![(ino, String::new())];
        let mut cur = ino;
        while cur != ROOT_INO {
            let row = crate::store::primaries::primary_of(&r, &self.primaries, cur)?;
            #[cfg(any(test, feature = "test-util"))]
            crate::store::primaries::assert_row_is_first_key(
                &r,
                &self.ns,
                cur,
                row.as_ref(),
                "ancestry",
            );
            let Some(row) = row else {
                return Ok(None);
            };
            let parent_ino = row.parent();
            chain.last_mut().unwrap().1 = row.name_lossy();
            // A directory has one parent; a cycle is a corrupt index.
            if chain.iter().any(|(seen, _)| *seen == parent_ino) {
                return Ok(None);
            }
            chain.push((parent_ino, String::new()));
            cur = parent_ino;
        }
        chain.reverse();
        Ok(Some(chain))
    }

    pub fn child_ino(&self, parent: Ino, name: &str) -> Result<Option<Ino>, MetaError> {
        let r = self.db.read_tx();
        ns::child_ino(&r, &self.ns, parent, name)
    }

    pub fn child_ino_at(
        &self,
        r: &impl Readable,
        parent: Ino,
        name: &str,
    ) -> Result<Option<Ino>, MetaError> {
        ns::child_ino(r, &self.ns, parent, name)
    }

    // ------------------------------------------------------- publisher

    /// One inode's local content, fully resolved (attrs, manifest,
    /// symlink target, whole xattr set), under the caller's snapshot —
    /// the publisher's "expand" half of local-to-published payload
    /// conversion (plan 29 M2): re-placing this against a spill
    /// threshold needs the plaintext, not whatever local `Payload` it
    /// currently sits behind.
    pub fn tree_inode_at(
        &self,
        r: &impl Readable,
        ino: Ino,
    ) -> Result<Option<TreeInode>, MetaError> {
        let Some(rec) = ns::get_inode_record(r, &self.ns, ino)? else {
            return Ok(None);
        };
        let attr = ns::attrs_to_fileattr(
            ino,
            &rec.attrs,
            crate::store::atime::get_atime(r, &self.atime, ino)?,
        );
        let target = match &rec.symlink_target {
            Some(p) => {
                Some(String::from_utf8_lossy(&ns::resolve_payload(r, &self.blobs, p)?).into_owned())
            }
            None => None,
        };
        let manifest = match &rec.manifest {
            Some(p) => Some(ns::resolve_payload(r, &self.blobs, p)?),
            None => None,
        };
        let xattrs = ns::all_xattrs(r, &self.ns, &self.blobs, &rec, ino)?;
        Ok(Some(TreeInode {
            attr,
            target,
            manifest,
            xattrs,
        }))
    }

    /// A raw point read of `ns` by literal key, under the caller's
    /// snapshot — what the publisher uses for a dirty `0x02`/`0x04`/
    /// `0x30` key, which (unlike `0x01`/`0x03`) needs no local-vs-
    /// published payload conversion and so copies verbatim.
    pub fn ns_get_at(&self, r: &impl Readable, key: &[u8]) -> Result<Option<Vec<u8>>, MetaError> {
        Ok(r.get(&self.ns, key)?.map(|v| v.to_vec()))
    }

    /// Resolve a `Payload` decoded from a *local* `ns`/`0x03` value
    /// (spilled to this replica's own `blobs` keyspace, if at all) to
    /// its plaintext bytes.
    pub fn resolve_local_payload_at(
        &self,
        r: &impl Readable,
        payload: &Payload,
    ) -> Result<Vec<u8>, MetaError> {
        ns::resolve_payload(r, &self.blobs, payload)
    }

    /// DFS over `0x02` in one snapshot: no maintained per-directory
    /// counter yet (plan 29 M3), so this walks the subtree exactly like
    /// the old `WITH RECURSIVE` CTE did.
    ///
    /// Plan 29 M3c measured this against the decision rule (>100ms per
    /// 100k entries warm means bad): comfortably fine, so the fix here is
    /// the two cheap wins the measurement's writeup called for rather
    /// than maintained per-directory counters. (1) The root's
    /// `InodeRecord` used to be fetched twice — once to check it exists,
    /// once to read its size — for no reason; one lookup now does both.
    /// (2) Every *child* used to cost a full `0x01` point read per file
    /// just to learn its size, on top of the `0x02` range scan already
    /// visiting it: the dentry's own attr copy (§P6, kept byte-for-byte
    /// in sync with `0x01` in the same commit — see [`DentryRecord`]'s
    /// doc) already carries `size`, so decoding the whole dentry instead
    /// of just `ino_and_kind` answers a file child from the scan alone.
    /// Directories still only need the ino to push onto the stack. A name
    /// of a hard-linked file has no copy (plan 45) and costs one `0x01`
    /// read per distinct inode; it is counted once per name, as before.
    pub fn recursive_size(&self, ino: Ino) -> Result<(u64, u64), MetaError> {
        use constellation_mtree::record::{DentryRecord, Kind};

        let r = self.db.read_tx();
        let root = ns::get_inode_record(&r, &self.ns, ino)?.ok_or(MetaError::NoEnt(ino))?;
        let (mut bytes, mut files) = (0u64, 0u64);
        if root.attrs.kind == Kind::File {
            bytes += root.attrs.size;
            files += 1;
        }
        // A hard-linked file's names hold no copy (plan 45): its size is
        // one `0x01` read, made once however many names the walk meets.
        let mut linked: std::collections::HashMap<Ino, u64> = std::collections::HashMap::new();
        let mut stack = vec![ino];
        while let Some(dir) = stack.pop() {
            let range = keys::dentries_of(dir);
            for guard in r.range(&self.ns, ns::key_range_bounds(&range)) {
                let (_, v) = guard.into_inner()?;
                let dentry = DentryRecord::decode(&v)?;
                match (dentry.kind, dentry.attrs) {
                    (Kind::File, Some(attrs)) => {
                        bytes += attrs.size;
                        files += 1;
                    }
                    (Kind::File, None) => {
                        let size = match linked.get(&dentry.ino) {
                            Some(size) => *size,
                            None => {
                                self.note_inode_read();
                                let rec = ns::get_inode_record(&r, &self.ns, dentry.ino)?
                                    .ok_or(MetaError::NoEnt(dentry.ino))?;
                                linked.insert(dentry.ino, rec.attrs.size);
                                rec.attrs.size
                            }
                        };
                        bytes += size;
                        files += 1;
                    }
                    (Kind::Dir, _) => stack.push(dentry.ino),
                    _ => {}
                }
            }
        }
        Ok((bytes, files))
    }

    /// The record that would create `parent/name` as it exists now, for
    /// a holder answering a create-family op with `EEXIST`
    /// (`MutateOutcome::Exists`): the requester applies it so the entry
    /// it was just refused is resolvable locally. `None` when the name
    /// is free.
    pub fn entry_as_record(
        &self,
        parent: Ino,
        name: &str,
    ) -> Result<Option<crate::record::LogRecord>, MetaError> {
        use crate::record::LogRecord;
        use constellation_mtree::record::Kind;

        let r = self.db.read_tx();
        let Some(dentry) = ns::get_dentry_record(&r, &self.ns, parent, name)? else {
            return Ok(None);
        };
        let ino = dentry.ino;
        let Some(rec) = ns::get_inode_record(&r, &self.ns, ino)? else {
            return Ok(None);
        };
        let a = rec.attrs;
        let (name, time_ns) = (name.to_string(), a.ctime_ns);
        Ok(Some(match a.kind {
            Kind::Dir => LogRecord::Mkdir {
                parent,
                name,
                ino,
                mode: a.mode,
                uid: a.uid,
                gid: a.gid,
                time_ns,
            },
            Kind::File => LogRecord::Create {
                parent,
                name,
                ino,
                mode: a.mode,
                uid: a.uid,
                gid: a.gid,
                time_ns,
            },
            Kind::Symlink => LogRecord::Symlink {
                parent,
                name,
                ino,
                target: String::from_utf8_lossy(&self.resolve_local_payload_at(
                    &r,
                    rec.symlink_target.as_ref().ok_or(MetaError::NoEnt(ino))?,
                )?)
                .into_owned(),
                uid: a.uid,
                gid: a.gid,
                time_ns,
            },
            other => LogRecord::Mknod {
                parent,
                name,
                ino,
                kind: crate::store::ns::kind_from_mtree(other).as_u8(),
                mode: a.mode,
                uid: a.uid,
                gid: a.gid,
                rdev: a.rdev,
                time_ns,
            },
        }))
    }

    /// Every file's manifest under `ino` (including `ino` itself if it
    /// is a file): `(ino, manifest_bytes, logical_size)`. Used by pin
    /// admission to compute a subtree's chunk footprint.
    pub fn subtree_manifests(&self, ino: Ino) -> Result<Vec<(Ino, Vec<u8>, u64)>, MetaError> {
        let r = self.db.read_tx();
        let mut out = Vec::new();
        let push_if_file = |out: &mut Vec<(Ino, Vec<u8>, u64)>,
                            ino: Ino,
                            rec: &constellation_mtree::record::InodeRecord|
         -> Result<(), MetaError> {
            if rec.attrs.kind == constellation_mtree::record::Kind::File {
                if let Some(p) = &rec.manifest {
                    out.push((
                        ino,
                        ns::resolve_payload(&r, &self.blobs, p)?,
                        rec.attrs.size,
                    ));
                }
            }
            Ok(())
        };
        let Some(root_rec) = ns::get_inode_record(&r, &self.ns, ino)? else {
            return Err(MetaError::NoEnt(ino));
        };
        push_if_file(&mut out, ino, &root_rec)?;
        let mut stack = vec![ino];
        while let Some(dir) = stack.pop() {
            let range = keys::dentries_of(dir);
            for guard in r.range(&self.ns, ns::key_range_bounds(&range)) {
                let (_, v) = guard.into_inner()?;
                let (child_ino, kind) =
                    constellation_mtree::record::DentryRecord::ino_and_kind(&v)?;
                if kind == constellation_mtree::record::Kind::Dir {
                    stack.push(child_ino);
                } else if let Some(rec) = ns::get_inode_record(&r, &self.ns, child_ino)? {
                    push_if_file(&mut out, child_ino, &rec)?;
                }
            }
        }
        Ok(out)
    }

    /// The apparent bytes of the files at or under `ino`: Σ `attrs.size`,
    /// each inode once however many names it has in the subtree (as the
    /// filesystem-wide usage counter counts), files without a manifest
    /// (sized by truncate) included. Reads inode records only, never a
    /// manifest payload.
    pub fn subtree_file_bytes(&self, ino: Ino) -> Result<u64, MetaError> {
        let r = self.db.read_tx();
        let Some(root_rec) = ns::get_inode_record(&r, &self.ns, ino)? else {
            return Err(MetaError::NoEnt(ino));
        };
        if root_rec.attrs.kind == constellation_mtree::record::Kind::File {
            return Ok(root_rec.attrs.size);
        }
        let mut seen = std::collections::HashSet::new();
        let mut total = 0u64;
        let mut stack = vec![ino];
        while let Some(dir) = stack.pop() {
            let range = keys::dentries_of(dir);
            for guard in r.range(&self.ns, ns::key_range_bounds(&range)) {
                let (_, v) = guard.into_inner()?;
                let (child_ino, kind) =
                    constellation_mtree::record::DentryRecord::ino_and_kind(&v)?;
                if kind == constellation_mtree::record::Kind::Dir {
                    stack.push(child_ino);
                } else if kind == constellation_mtree::record::Kind::File && seen.insert(child_ino)
                {
                    if let Some(rec) = ns::get_inode_record(&r, &self.ns, child_ino)? {
                        total = total.saturating_add(rec.attrs.size);
                    }
                }
            }
        }
        Ok(total)
    }

    /// Every raw key currently in `ns`, in key order. Exposed for tests
    /// and tooling that want to compare the local replica's key set
    /// against an independently built tree (plan 28 §P6: `ns`'s key set
    /// must equal the published tree's, modulo spilling).
    pub fn ns_keys(&self) -> Result<Vec<Vec<u8>>, MetaError> {
        let r = self.db.read_tx();
        let mut out = Vec::new();
        for guard in r.iter(&self.ns) {
            let (k, _) = guard.into_inner()?;
            out.push(k.to_vec());
        }
        Ok(out)
    }

    /// [`Self::ns_keys`] plus the bytes: a full raw dump of `ns`, in key
    /// order. Exposed for the plan 29 M2 dirty-tracking test, which
    /// diffs two dumps to get the exact key set a mutation touched and
    /// checks it against `dirty_snapshot`.
    #[allow(clippy::type_complexity)]
    pub fn ns_dump(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, MetaError> {
        let r = self.db.read_tx();
        self.ns_dump_at(&r)
    }

    /// [`Self::ns_dump`], under the caller's snapshot — what `fsck`'s
    /// full rebuild (`cli::mtree_publish::rebuild_root`) walks.
    #[allow(clippy::type_complexity)]
    pub fn ns_dump_at(&self, r: &impl Readable) -> Result<Vec<(Vec<u8>, Vec<u8>)>, MetaError> {
        self.ns_from_at(r, &[]).collect()
    }

    /// Every `ns` entry from the key `start` on, in key order, read as it is
    /// asked for.
    pub fn ns_from_at(
        &self,
        r: &impl Readable,
        start: &[u8],
    ) -> impl Iterator<Item = Result<(Vec<u8>, Vec<u8>), MetaError>> {
        r.range(&self.ns, start.to_vec()..).map(|guard| {
            let (k, v) = guard.into_inner()?;
            Ok((k.to_vec(), v.to_vec()))
        })
    }

    /// Sorted debug dump of the replicated namespace (`ns`'s inodes with
    /// `nlink > 0` — everything in `ns` already satisfies that — plus
    /// dentries, xattrs and subsystem records), for cross-replica
    /// equality checks after a tree rebuild.
    pub fn dump_replicated(&self) -> Result<Vec<String>, MetaError> {
        let r = self.db.read_tx();
        let mut out = Vec::new();
        for guard in r.range(
            &self.ns,
            ns::key_range_bounds(&keys::whole_range(keys::RANGE_INODE)),
        ) {
            let (k, v) = guard.into_inner()?;
            let keys::Key::Inode { ino } = keys::Key::parse(&k)? else {
                continue;
            };
            let rec = constellation_mtree::record::InodeRecord::decode(&v)?;
            out.push(format!(
                "inode {ino} {:?} {} {} {} {} {}",
                rec.attrs.kind,
                rec.attrs.size,
                rec.attrs.mode,
                rec.attrs.uid,
                rec.attrs.gid,
                rec.attrs.nlink
            ));
        }
        for guard in r.range(
            &self.ns,
            ns::key_range_bounds(&keys::whole_range(keys::RANGE_DENTRY)),
        ) {
            let (k, v) = guard.into_inner()?;
            let keys::Key::Dentry { parent_ino, name } = keys::Key::parse(&k)? else {
                continue;
            };
            let (ino, _) = constellation_mtree::record::DentryRecord::ino_and_kind(&v)?;
            out.push(format!(
                "dentry {parent_ino} {} {ino}",
                String::from_utf8_lossy(name)
            ));
        }
        for guard in r.range(
            &self.ns,
            ns::key_range_bounds(&keys::whole_range(keys::RANGE_INODE)),
        ) {
            let (k, v) = guard.into_inner()?;
            let keys::Key::Inode { ino } = keys::Key::parse(&k)? else {
                continue;
            };
            let rec = constellation_mtree::record::InodeRecord::decode(&v)?;
            for (name, value) in ns::all_xattrs(&r, &self.ns, &self.blobs, &rec, ino)? {
                out.push(format!("xattr {ino} {name} {}", hex(&value)));
            }
        }
        for row in self.snapshots_at(&r, None)? {
            out.push(format!(
                "snapshot {} {} {} {} {}",
                row.id, row.path, row.name, row.root_hash, row.created_unix_ms
            ));
        }
        if let Some(v) = r.get(&self.ns, keys::subsystem(keys::Subsystem::Quota, b""))? {
            out.push(format!("kv quota_max_bytes {}", hex(&v)));
        }
        out.sort();
        Ok(out)
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
