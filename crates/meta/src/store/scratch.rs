//! The scratch-directory node-local namespace: private staging content
//! under a directory marked with [`crate::store::SCRATCH_XATTR`]. Never
//! journaled, never replicated, but stored in the same
//! `constellation_mtree` key/value encoding as `ns` (so a scratch → shared
//! publish, `Meta::publish_file`, is a record copy rather than a
//! translation).
//!
//! A small, deliberate fix over the old SQLite engine: `scratch_mkdir`
//! pre-checks for an existing ino the way `scratch_create` always did.

use crate::error::MetaError;
use crate::store::{atime, ns, Meta};
use crate::{DirEntry, MetaStore, RawDirEntry, SetXattrMode};
use constellation_fs_core::types::now_ns;
use constellation_fs_core::{FileAttr, Ino};
use constellation_mtree::keys::{self, Key};
use constellation_mtree::record::{Attrs, InodeRecord, Kind};
use fjall::{Readable, SingleWriterWriteTx};

impl Meta {
    /// Whether the names under `ino` are this node's private scratch ones: a
    /// marked directory, or one inside the scratch area. `Err`: it cannot be
    /// said, and the op must not run in either namespace (in the shared one
    /// it could meet another file of the same name).
    pub fn in_scratch(&self, ino: Ino) -> Result<bool, MetaError> {
        super::read_faults::check("scratch area")?;
        match self.is_scratch_dir(ino) {
            Ok(true) => Ok(true),
            // (An inode of the scratch area is not one of the shared
            // namespace.)
            Ok(false) | Err(MetaError::NoEnt(_)) => Ok(self.scratch_getattr(ino)?.is_some()),
            Err(e) => Err(e),
        }
    }

    pub fn is_scratch_dir(&self, ino: Ino) -> Result<bool, MetaError> {
        super::read_faults::check("is_scratch_dir")?;
        Ok(self.get_xattr(ino, crate::store::SCRATCH_XATTR)?.as_deref() == Some(b"1"))
    }

    pub fn scratch_create(
        &self,
        _parent: Ino,
        name: &str,
        ino: Ino,
        mode: u32,
        uid: u32,
        gid: u32,
    ) -> Result<FileAttr, MetaError> {
        self.scratch_new(_parent, name, ino, Kind::File, mode, uid, gid, 1)
    }

    pub fn scratch_mkdir(
        &self,
        parent: Ino,
        name: &str,
        ino: Ino,
        mode: u32,
        uid: u32,
        gid: u32,
    ) -> Result<FileAttr, MetaError> {
        self.scratch_new(parent, name, ino, Kind::Dir, mode, uid, gid, 2)
    }

    #[allow(clippy::too_many_arguments)]
    fn scratch_new(
        &self,
        parent: Ino,
        name: &str,
        ino: Ino,
        kind: Kind,
        mode: u32,
        uid: u32,
        gid: u32,
        nlink: u32,
    ) -> Result<FileAttr, MetaError> {
        let mut tx = self.db.write_tx();
        if ns::get_inode_record(&tx, &self.scratch, ino)?.is_some() {
            return Err(MetaError::Exists);
        }
        if ns::child_ino(&tx, &self.scratch, parent, name)?.is_some() {
            return Err(MetaError::Exists);
        }
        let t = now_ns();
        let attrs = Attrs {
            kind,
            mode: mode & 0o7777,
            uid,
            gid,
            nlink,
            size: 0,
            mtime_ns: t,
            ctime_ns: t,
            rdev: constellation_types::Rdev::default(),
        };
        ns::put_inode(
            &mut tx,
            &self.scratch,
            ns::Dirty::Untracked,
            &self.blobs,
            ino,
            attrs,
            None,
            None,
            &[],
            None,
        )?;
        ns::put_dentry(
            &mut tx,
            &self.scratch,
            ns::Dirty::Untracked,
            parent,
            name,
            ino,
            attrs,
        )?;
        tx.commit()?;
        Ok(ns::attrs_to_fileattr(ino, &attrs, t))
    }

    pub fn scratch_lookup(&self, parent: Ino, name: &str) -> Result<Option<FileAttr>, MetaError> {
        let r = self.db.read_tx();
        let Some(d) = ns::get_dentry_record(&r, &self.scratch, parent, name)? else {
            return Ok(None);
        };
        // Scratch files have one name, so the copy is there; an entry
        // without one resolves through the scratch inode.
        let (attrs, _) = ns::dentry_attrs(&r, &self.scratch, &d)?;
        let at = self.scratch_atime(&r, d.ino, &attrs)?;
        Ok(Some(ns::attrs_to_fileattr(d.ino, &attrs, at)))
    }

    pub fn scratch_unlink(&self, parent: Ino, name: &str) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        let Some(d) = ns::get_dentry_record(&tx, &self.scratch, parent, name)? else {
            return Err(MetaError::NoEntry);
        };
        self.scratch_not_publishing(&tx, d.ino)?;
        self.scratch_unlink_tx(&mut tx, parent, name, d.ino)?;
        tx.commit()?;
        Ok(())
    }

    /// The name, and the file with all it has.
    pub(super) fn scratch_unlink_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        parent: Ino,
        name: &str,
        ino: Ino,
    ) -> Result<(), MetaError> {
        let untracked = ns::Dirty::Untracked;
        ns::remove_dentry(tx, &self.scratch, untracked, parent, name, ino)?;
        tx.remove(&self.scratch, keys::inode(ino));
        ns::clear_spilled_xattrs(tx, &self.scratch, untracked, ino)?;
        self.drop_scratch_atime_tx(tx, ino)
    }

    /// Remove the name `name` of a scratch file. The file itself, `nlink` 0
    /// now, stays for its open descriptors, until [`Self::scratch_forget`] or
    /// the next mount.
    pub fn scratch_remove_name(&self, parent: Ino, name: &str) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        let Some(d) = ns::get_dentry_record(&tx, &self.scratch, parent, name)? else {
            return Err(MetaError::NoEntry);
        };
        self.scratch_not_publishing(&tx, d.ino)?;
        self.scratch_unname_tx(&mut tx, parent, name, d.ino)?;
        tx.commit()?;
        Ok(())
    }

    fn scratch_unname_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        parent: Ino,
        name: &str,
        ino: Ino,
    ) -> Result<(), MetaError> {
        let untracked = ns::Dirty::Untracked;
        ns::remove_dentry(tx, &self.scratch, untracked, parent, name, ino)?;
        let Some(mut rec) = ns::get_inode_record(tx, &self.scratch, ino)? else {
            return Err(MetaError::NoEnt(ino));
        };
        let before = rec.attrs;
        rec.attrs.nlink = 0;
        rec.attrs.ctime_ns = now_ns();
        // (No name is left whose copy of the attributes would change.)
        ns::put_inode_record(tx, &self.scratch, untracked, ino, &rec, Some(before))
    }

    /// Drop the scratch file `ino` if it has no name any more.
    pub fn scratch_forget(&self, ino: Ino) -> Result<bool, MetaError> {
        let mut tx = self.db.write_tx();
        match ns::get_inode_record(&tx, &self.scratch, ino)? {
            Some(rec) if rec.attrs.nlink == 0 => {}
            _ => return Ok(false),
        }
        tx.remove(&self.scratch, keys::inode(ino));
        ns::clear_spilled_xattrs(&mut tx, &self.scratch, ns::Dirty::Untracked, ino)?;
        self.drop_scratch_atime_tx(&mut tx, ino)?;
        tx.commit()?;
        Ok(true)
    }

    /// Rename a scratch entry, over what has the new name, as `rename(2)`:
    /// a file over a file, a directory over an empty directory. Answers the
    /// inode that was replaced; a file stays for its descriptors, as after
    /// [`Self::scratch_remove_name`].
    pub fn scratch_rename(
        &self,
        parent: Ino,
        name: &str,
        new_parent: Ino,
        new_name: &str,
    ) -> Result<Option<Ino>, MetaError> {
        let mut tx = self.db.write_tx();
        let Some(d) = ns::get_dentry_record(&tx, &self.scratch, parent, name)? else {
            return Err(MetaError::NoEntry);
        };
        self.scratch_not_publishing(&tx, d.ino)?;
        let (attrs, _) = ns::dentry_attrs(&tx, &self.scratch, &d)?;
        let mut replaced = None;
        if let Some(old) = ns::get_dentry_record(&tx, &self.scratch, new_parent, new_name)? {
            if old.ino == d.ino {
                return Ok(None);
            }
            self.scratch_not_publishing(&tx, old.ino)?;
            let (target, _) = ns::dentry_attrs(&tx, &self.scratch, &old)?;
            match (attrs.kind == Kind::Dir, target.kind == Kind::Dir) {
                (true, false) => return Err(MetaError::NotDir),
                (false, true) => return Err(MetaError::IsDir),
                (true, true) if ns::has_children(&tx, &self.scratch, old.ino)? => {
                    return Err(MetaError::NotEmpty)
                }
                _ => {}
            }
            self.scratch_unname_tx(&mut tx, new_parent, new_name, old.ino)?;
            replaced = Some(old.ino);
        }
        ns::remove_dentry(
            &mut tx,
            &self.scratch,
            ns::Dirty::Untracked,
            parent,
            name,
            d.ino,
        )?;
        ns::put_dentry(
            &mut tx,
            &self.scratch,
            ns::Dirty::Untracked,
            new_parent,
            new_name,
            d.ino,
            attrs,
        )?;
        tx.commit()?;
        Ok(replaced)
    }

    /// Whether this node has private entries under `ino`.
    pub fn scratch_has_children(&self, ino: Ino) -> Result<bool, MetaError> {
        ns::has_children(&self.db.read_tx(), &self.scratch, ino)
    }

    pub fn scratch_readdir(&self, parent: Ino) -> Result<Vec<DirEntry>, MetaError> {
        let r = self.db.read_tx();
        ns::readdir_entries(&r, &self.scratch, parent, &self.dentries_read)
    }

    /// [`MetaStore::readdir_after`] over the scratch namespace. Like
    /// `scratch_readdir` it does not `require_dir`: a scratch directory
    /// that is gone lists as empty.
    pub fn scratch_readdir_after(
        &self,
        parent: Ino,
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<RawDirEntry>, MetaError> {
        let r = self.db.read_tx();
        ns::readdir_after_entries(&r, &self.scratch, parent, after, limit, &self.dentries_read)
    }

    /// The scratch record of `ino`, unless the shared namespace has the inode:
    /// it was published then, and that record is the file. A publish keeps the
    /// inode number, so both can be there while its rename is not done.
    pub(super) fn scratch_record(
        &self,
        r: &impl Readable,
        ino: Ino,
    ) -> Result<Option<InodeRecord>, MetaError> {
        let Some(rec) = ns::get_inode_record(r, &self.scratch, ino)? else {
            return Ok(None);
        };
        let shared = ns::get_inode_any(r, &self.ns, &self.orphans, ino)?;
        Ok(shared.is_none().then_some(rec))
    }

    /// Give the scratch file `name` (`ino`) under `parent` the inode number
    /// `to`, with all it has. Its publish is in doubt: the inode may turn up in
    /// the shared namespace at any time, or never, and what is written under
    /// this name from now on belongs to neither outcome.
    pub(super) fn scratch_renumber_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        parent: Ino,
        name: &str,
        (ino, to): (Ino, Ino),
    ) -> Result<(), MetaError> {
        let Some(rec) = ns::get_inode_record(tx, &self.scratch, ino)? else {
            return Err(MetaError::NoEnt(ino));
        };
        if ns::get_inode_record(tx, &self.scratch, to)?.is_some() {
            return Err(MetaError::Exists);
        }
        let manifest = self.scratch_manifest_of(tx, &rec)?;
        let xattrs: Vec<(Vec<u8>, Vec<u8>)> =
            ns::all_xattrs(tx, &self.scratch, &self.blobs, &rec, ino)?
                .into_iter()
                .map(|(n, v)| (n.into_bytes(), v))
                .collect();
        let at = atime::get_atime(tx, &self.atime, ino)?;
        self.scratch_unlink_tx(tx, parent, name, ino)?;
        let (scratch, untracked) = (&self.scratch, ns::Dirty::Untracked);
        ns::put_inode(
            tx,
            scratch,
            untracked,
            &self.blobs,
            to,
            rec.attrs,
            manifest,
            None,
            &xattrs,
            None,
        )?;
        ns::put_dentry(tx, scratch, untracked, parent, name, to, rec.attrs)?;
        if at != 0 {
            atime::set_atime_tx(tx, &self.atime, to, at);
        }
        Ok(())
    }

    pub(super) fn scratch_manifest_of(
        &self,
        r: &impl Readable,
        rec: &InodeRecord,
    ) -> Result<Option<Vec<u8>>, MetaError> {
        rec.manifest
            .as_ref()
            .map(|p| ns::resolve_payload(r, &self.blobs, p))
            .transpose()
    }

    pub fn scratch_getattr(&self, ino: Ino) -> Result<Option<FileAttr>, MetaError> {
        super::read_faults::check("scratch_getattr")?;
        let r = self.db.read_tx();
        let Some(rec) = self.scratch_record(&r, ino)? else {
            return Ok(None);
        };
        let at = self.scratch_atime(&r, ino, &rec.attrs)?;
        Ok(Some(ns::attrs_to_fileattr(ino, &rec.attrs, at)))
    }

    /// The attributes of a file, shared or private.
    pub fn file_attr(&self, ino: Ino) -> Result<Option<FileAttr>, MetaError> {
        self.shared_or_scratch(|| self.getattr(ino), || self.scratch_getattr(ino))
    }

    /// The manifest of a file, shared or private.
    pub fn file_manifest(&self, ino: Ino) -> Result<Option<Vec<u8>>, MetaError> {
        self.shared_or_scratch(|| self.manifest(ino), || self.scratch_manifest(ino))
    }

    /// The value of an attribute of a file, private or shared.
    pub fn file_xattr(&self, ino: Ino, name: &str) -> Result<Option<Vec<u8>>, MetaError> {
        let private = || self.scratch_get_xattr(ino, name);
        match self.of_private(ino, private, Option::is_none)? {
            Some(found) => Ok(found),
            None => self.get_xattr(ino, name),
        }
    }

    /// The names of the attributes of a file, private or shared.
    pub fn file_xattrs(&self, ino: Ino) -> Result<Vec<String>, MetaError> {
        match self.of_private(ino, || self.scratch_list_xattrs(ino), Vec::is_empty)? {
            Some(found) => Ok(found),
            None => self.list_xattrs(ino),
        }
    }

    /// What `read` finds of the private file `ino`; `None`: it is none, or was
    /// published before the answer, which then says `nothing`.
    fn of_private<T>(
        &self,
        ino: Ino,
        read: impl FnOnce() -> Result<T, MetaError>,
        nothing: impl FnOnce(&T) -> bool,
    ) -> Result<Option<T>, MetaError> {
        if self.scratch_getattr(ino)?.is_none() {
            return Ok(None);
        }
        match read() {
            Ok(found) if nothing(&found) && self.scratch_getattr(ino)?.is_none() => Ok(None),
            Err(MetaError::NoEnt(gone)) if gone == ino => Ok(None),
            done => done.map(Some),
        }
    }

    /// What `shared` finds, else `scratch`. A file that a rename publishes
    /// between the two is in neither: it only goes that way, so `shared` has it
    /// the second time.
    pub fn shared_or_scratch<T>(
        &self,
        shared: impl Fn() -> Result<Option<T>, MetaError>,
        scratch: impl FnOnce() -> Result<Option<T>, MetaError>,
    ) -> Result<Option<T>, MetaError> {
        if let Some(found) = shared()? {
            return Ok(Some(found));
        }
        match scratch()? {
            Some(found) => Ok(Some(found)),
            None => shared(),
        }
    }

    /// The atime somebody set, else the mtime: reads do not move it.
    pub(super) fn scratch_atime(
        &self,
        r: &impl Readable,
        ino: Ino,
        attrs: &Attrs,
    ) -> Result<i64, MetaError> {
        Ok(match atime::get_atime(r, &self.atime, ino)? {
            0 => attrs.mtime_ns,
            set => set,
        })
    }

    /// The atime of a scratch inode that goes, unless a publish took the
    /// inode over.
    fn drop_scratch_atime_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        ino: Ino,
    ) -> Result<(), MetaError> {
        if ns::get_inode_any(tx, &self.ns, &self.orphans, ino)?.is_none() {
            atime::remove_atime_tx(tx, &self.atime, ino);
        }
        Ok(())
    }

    /// `chmod`, `chown` and `utimes` of a scratch inode. Its length is not
    /// set here: a truncate goes through the write session.
    pub fn scratch_setattr(
        &self,
        ino: Ino,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        atime_ns: Option<i64>,
        mtime_ns: Option<i64>,
    ) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        let Some(mut rec) = ns::get_inode_record(&tx, &self.scratch, ino)? else {
            return Err(MetaError::NoEnt(ino));
        };
        self.scratch_not_publishing(&tx, ino)?;
        let before = rec.attrs;
        rec.attrs.mode = mode.map_or(before.mode, |mode| mode & 0o7777);
        rec.attrs.uid = uid.unwrap_or(before.uid);
        rec.attrs.gid = gid.unwrap_or(before.gid);
        rec.attrs.mtime_ns = mtime_ns.unwrap_or(before.mtime_ns);
        rec.attrs.ctime_ns = now_ns();
        let untracked = ns::Dirty::Untracked;
        ns::put_inode_record(&mut tx, &self.scratch, untracked, ino, &rec, Some(before))?;
        if let Some(at) = atime_ns {
            atime::set_atime_tx(&mut tx, &self.atime, ino, at);
        }
        tx.commit()?;
        Ok(())
    }

    pub fn scratch_set_manifest(
        &self,
        ino: Ino,
        manifest: &[u8],
        size: u64,
        mtime_ns: Option<i64>,
        ctime_ns: Option<i64>,
    ) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        let Some(rec) = ns::get_inode_record(&tx, &self.scratch, ino)? else {
            return Err(MetaError::NoEnt(ino));
        };
        self.scratch_not_publishing(&tx, ino)?;
        let mut attrs = rec.attrs;
        let t = now_ns();
        attrs.size = size;
        attrs.mtime_ns = mtime_ns.unwrap_or(t);
        attrs.ctime_ns = crate::store::writes::commit_ctime(rec.attrs.ctime_ns, ctime_ns, t);
        let target = rec
            .symlink_target
            .as_ref()
            .map(|p| ns::resolve_payload(&tx, &self.blobs, p))
            .transpose()?;
        ns::put_inode_keeping_xattrs(
            &mut tx,
            &self.scratch,
            ns::Dirty::Untracked,
            &self.blobs,
            ino,
            &rec,
            attrs,
            Some(manifest.to_vec()),
            target,
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn scratch_manifest(&self, ino: Ino) -> Result<Option<Vec<u8>>, MetaError> {
        let manifest = self.scratch_manifest_at(&self.db.read_tx(), ino)?;
        Ok(manifest.flatten())
    }

    /// `None`: there is no such private file. `Some(None)`: it has no content yet.
    pub(crate) fn scratch_manifest_at(
        &self,
        r: &impl Readable,
        ino: Ino,
    ) -> Result<Option<Option<Vec<u8>>>, MetaError> {
        super::read_faults::check("scratch_manifest")?;
        let Some(rec) = self.scratch_record(r, ino)? else {
            return Ok(None);
        };
        self.scratch_manifest_of(r, &rec).map(Some)
    }

    /// The manifest in the scratch record of `ino`, also if the shared
    /// namespace has the inode.
    pub fn scratch_own_manifest(&self, ino: Ino) -> Result<Option<Vec<u8>>, MetaError> {
        let r = self.db.read_tx();
        match ns::get_inode_record(&r, &self.scratch, ino)? {
            Some(rec) => self.scratch_manifest_of(&r, &rec),
            None => Ok(None),
        }
    }

    fn scratch_exists(&self, ino: Ino) -> Result<bool, MetaError> {
        let r = self.db.read_tx();
        Ok(ns::get_inode_record(&r, &self.scratch, ino)?.is_some())
    }

    pub fn scratch_get_xattr(&self, ino: Ino, name: &str) -> Result<Option<Vec<u8>>, MetaError> {
        super::read_faults::check("scratch xattrs")?;
        if !self.scratch_exists(ino)? {
            return Err(MetaError::NoEnt(ino));
        }
        let r = self.db.read_tx();
        crate::store::misc::get_one_xattr(&r, &self.scratch, &self.blobs, ino, name)
    }

    pub fn scratch_list_xattrs(&self, ino: Ino) -> Result<Vec<String>, MetaError> {
        super::read_faults::check("scratch xattrs")?;
        if !self.scratch_exists(ino)? {
            return Err(MetaError::NoEnt(ino));
        }
        let r = self.db.read_tx();
        let rec = ns::get_inode_record(&r, &self.scratch, ino)?.ok_or(MetaError::NoEnt(ino))?;
        Ok(ns::all_xattrs(&r, &self.scratch, &self.blobs, &rec, ino)?
            .into_iter()
            .map(|(n, _)| n)
            .collect())
    }

    pub fn scratch_xattrs(&self, ino: Ino) -> Result<Vec<(String, Vec<u8>)>, MetaError> {
        let r = self.db.read_tx();
        let Some(rec) = ns::get_inode_record(&r, &self.scratch, ino)? else {
            return Ok(Vec::new());
        };
        ns::all_xattrs(&r, &self.scratch, &self.blobs, &rec, ino)
    }

    pub fn scratch_set_xattr(
        &self,
        ino: Ino,
        name: &str,
        value: &[u8],
        mode: SetXattrMode,
    ) -> Result<(), MetaError> {
        if !self.scratch_exists(ino)? {
            return Err(MetaError::NoEnt(ino));
        }
        let mut tx = self.db.write_tx();
        let Some(rec) = ns::get_inode_record(&tx, &self.scratch, ino)? else {
            return Err(MetaError::NoEnt(ino));
        };
        self.scratch_not_publishing(&tx, ino)?;
        let existing =
            crate::store::misc::get_one_xattr(&tx, &self.scratch, &self.blobs, ino, name)?;
        match mode {
            SetXattrMode::Create if existing.is_some() => return Err(MetaError::Exists),
            SetXattrMode::Replace if existing.is_none() => return Err(MetaError::NoData),
            _ => {}
        }
        let t = now_ns();
        let mut xattrs = ns::all_xattrs(&tx, &self.scratch, &self.blobs, &rec, ino)?;
        if let Some(slot) = xattrs.iter_mut().find(|(n, _)| n == name) {
            slot.1 = value.to_vec();
        } else {
            xattrs.push((name.to_string(), value.to_vec()));
        }
        let mut attrs = rec.attrs;
        attrs.ctime_ns = t;
        let xattr_pairs: Vec<(Vec<u8>, Vec<u8>)> = xattrs
            .into_iter()
            .map(|(n, v)| (n.into_bytes(), v))
            .collect();
        let manifest = rec
            .manifest
            .as_ref()
            .map(|p| ns::resolve_payload(&tx, &self.blobs, p))
            .transpose()?;
        let target = rec
            .symlink_target
            .as_ref()
            .map(|p| ns::resolve_payload(&tx, &self.blobs, p))
            .transpose()?;
        ns::put_inode(
            &mut tx,
            &self.scratch,
            ns::Dirty::Untracked,
            &self.blobs,
            ino,
            attrs,
            manifest,
            target,
            &xattr_pairs,
            Some(rec.attrs),
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn scratch_remove_xattr(&self, ino: Ino, name: &str) -> Result<(), MetaError> {
        if !self.scratch_exists(ino)? {
            return Err(MetaError::NoEnt(ino));
        }
        let mut tx = self.db.write_tx();
        let Some(rec) = ns::get_inode_record(&tx, &self.scratch, ino)? else {
            return Err(MetaError::NoEnt(ino));
        };
        self.scratch_not_publishing(&tx, ino)?;
        let existing =
            crate::store::misc::get_one_xattr(&tx, &self.scratch, &self.blobs, ino, name)?;
        if existing.is_none() {
            return Err(MetaError::NoData);
        }
        let t = now_ns();
        let mut xattrs = ns::all_xattrs(&tx, &self.scratch, &self.blobs, &rec, ino)?;
        xattrs.retain(|(n, _)| n != name);
        let mut attrs = rec.attrs;
        attrs.ctime_ns = t;
        let xattr_pairs: Vec<(Vec<u8>, Vec<u8>)> = xattrs
            .into_iter()
            .map(|(n, v)| (n.into_bytes(), v))
            .collect();
        let manifest = rec
            .manifest
            .as_ref()
            .map(|p| ns::resolve_payload(&tx, &self.blobs, p))
            .transpose()?;
        let target = rec
            .symlink_target
            .as_ref()
            .map(|p| ns::resolve_payload(&tx, &self.blobs, p))
            .transpose()?;
        ns::put_inode(
            &mut tx,
            &self.scratch,
            ns::Dirty::Untracked,
            &self.blobs,
            ino,
            attrs,
            manifest,
            target,
            &xattr_pairs,
            Some(rec.attrs),
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Drop the whole scratch area, at the start of a mount.
    pub fn scratch_purge_all(&self) -> Result<(), MetaError> {
        for file in self.scratch_interrupted() {
            tracing::warn!(
                file,
                "the node stopped while a rename published this scratch file: if the rename ran, \
                 the file is where it was renamed to, and if not, it is gone"
            );
        }
        let mut tx = self.db.write_tx();
        let keys: Vec<Vec<u8>> = tx
            .iter(&self.scratch)
            .map(|g| g.into_inner().map(|(k, _)| k.to_vec()))
            .collect::<Result<_, _>>()?;
        for k in keys {
            if !Self::is_scratch_publish(&k) {
                if let Key::Inode { ino } = Key::parse(&k)? {
                    self.drop_scratch_atime_tx(&mut tx, ino)?;
                }
            }
            tx.remove(&self.scratch, k);
        }
        tx.commit()?;
        Ok(())
    }
}
