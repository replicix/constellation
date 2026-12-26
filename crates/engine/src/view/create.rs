//! `create(2)` as POSIX has it, on a cluster (`View::create_or_open`).

use super::*;
use constellation_meta::MutateOp;

#[cfg(test)]
type Hook = std::cell::RefCell<Option<Box<dyn FnOnce()>>>;

#[cfg(test)]
thread_local! {
    /// Runs once, after the next op that makes an inode or a link has executed and
    /// before the attributes are read ([`View::make`]).
    pub(super) static AFTER_MAKE: Hook = const { Hook::new(None) };
    /// Runs once, while the hold writer reads which inodes this view has open.
    pub(super) static BETWEEN_READS: Hook = const { Hook::new(None) };
}

#[cfg(test)]
pub(super) fn run_hook(hook: &'static std::thread::LocalKey<Hook>) {
    if let Some(hook) = hook.with(|hook| hook.borrow_mut().take()) {
        hook();
    }
}

/// How many times a non-`O_EXCL` create retries when the name it lost
/// to is gone again before it could be opened (a create/unlink storm);
/// past that, the last `EEXIST` stands.
pub(super) const CREATE_OR_OPEN_ATTEMPTS: usize = 8;

/// The kernel's `may_open` for an existing regular file opened with
/// `flags` (mode bits only: the mount enables no ACLs).
pub(super) fn may_open(caller: &Caller, attr: &FileAttr, flags: OpenFlags) -> bool {
    if caller.uid == 0 {
        return true;
    }
    let read = flags.contains(OpenFlags::READ);
    let write = flags.contains(OpenFlags::WRITE) || flags.contains(OpenFlags::TRUNC);
    let bits = if caller.uid == attr.uid {
        (attr.mode >> 6) & 7
    } else if caller.in_group(attr.gid) {
        (attr.mode >> 3) & 7
    } else {
        attr.mode & 7
    };
    (!read || bits & 4 != 0) && (!write || bits & 2 != 0)
}

/// `S_ISGID` on a directory: its new entries take its group, and its new
/// subdirectories the bit (POSIX `open`/`mkdir`; Linux `inode_init_owner`).
const S_ISGID: u32 = 0o2000;

/// The attributes `op` gives the inode it makes, and `None` for an op that
/// makes none.
fn attr_of_new(op: &MutateOp) -> Option<FileAttr> {
    let new = |ino, kind, size, mode, uid, gid| {
        let now = constellation_meta::hlc::now_ns();
        FileAttr {
            kind,
            size,
            nlink: if kind == InodeKind::Dir { 2 } else { 1 },
            ..FileAttr::new_dir(ino, mode, uid, gid, now)
        }
    };
    match *op {
        MutateOp::Create {
            ino,
            mode,
            uid,
            gid,
            ..
        } => Some(new(ino, InodeKind::File, 0, mode, uid, gid)),
        MutateOp::Mkdir {
            ino,
            mode,
            uid,
            gid,
            ..
        } => Some(new(ino, InodeKind::Dir, 0, mode, uid, gid)),
        MutateOp::Mknod {
            ino,
            kind,
            mode,
            uid,
            gid,
            rdev,
            ..
        } => Some(FileAttr {
            rdev,
            ..new(ino, InodeKind::from_u8(kind)?, 0, mode, uid, gid)
        }),
        MutateOp::Symlink {
            ino,
            ref target,
            uid,
            gid,
            ..
        } => {
            let size = target.len() as u64;
            Some(new(ino, InodeKind::Symlink, size, 0o777, uid, gid))
        }
        _ => None,
    }
}

/// While this lives, the inode's record is not reaped, as if it was open
/// ([`View::making`]).
pub(super) struct Making<'a> {
    view: &'a View,
    ino: Ino,
    /// This replica has the record.
    pub(super) recorded: bool,
}

impl Drop for Making<'_> {
    fn drop(&mut self) {
        let mut making = self.view.making.lock().unwrap();
        if let Some(at) = making.iter().position(|ino| *ino == self.ino) {
            making.swap_remove(at);
        }
    }
}

impl View {
    /// Keep `ino`, which an op is about to give a name, until that op is
    /// answered. Another node can remove the name as soon as it is there, and
    /// the hold writer reaps an unlinked inode that no view has open
    /// (`holds::Holds`): the op, though it succeeded, then found nothing to
    /// answer with.
    pub(super) fn making(&self, ino: Ino) -> Making<'_> {
        self.making.lock().unwrap().push(ino);
        Making {
            view: self,
            ino,
            recorded: true,
        }
    }

    /// Execute `op`, which makes an inode: its attributes, `nlink` 0 if its name
    /// is gone again. The record stays as long as the [`Making`].
    pub(super) fn make(&self, parent: Ino, op: MutateOp) -> Result<(FileAttr, Making<'_>), Code> {
        let new = attr_of_new(&op).ok_or(Code::Invalid)?;
        let mut making = self.making(new.ino);
        self.change(FileRef::exact(parent), op)?;
        #[cfg(test)]
        run_hook(&AFTER_MAKE);
        // (No record at all: this replica was rebuilt since, without the
        // name. The op succeeded all the same; what is written to the file is
        // the sequencer's to judge, see `release`.)
        let attr = self.meta.getattr(new.ino).map_err(|e| e.code())?;
        making.recorded = attr.is_some();
        Ok((attr.unwrap_or(new), making))
    }

    /// The answer to an op that made `attr`'s inode, or gave it another name;
    /// `recorded`: as this replica has it ([`Making::recorded`]).
    pub(super) fn made(&self, attr: &FileAttr, recorded: bool) -> Entry {
        let mut entry = self.entry_out(attr);
        if attr.nlink == 0 || !recorded {
            // The name is gone again, or not known here: nothing for the kernel
            // to cache. (The hold writer reaps the inode once it is not open.)
            entry.attr.ttl = std::time::Duration::ZERO;
        }
        entry
    }

    /// The owner `(uid, gid)` and mode of a new entry `caller` makes in
    /// `parent` from the requested `mode`, as Linux's `inode_init_owner`
    /// gives them: in a set-group-ID directory the entry takes the
    /// directory's group instead of the caller's, and a new subdirectory
    /// (`dir`) inherits the bit. Under FUSE this is the filesystem's job —
    /// the kernel sends the caller's gid and leaves it at that (it has
    /// already stripped `S_ISGID` from a new file's mode when the caller
    /// may not have it, `mode_strip_sgid`). Kubernetes' `fsGroup` (plan 37
    /// settled decision 11) rests on it: kubelet marks the volume root
    /// `g+s` with the pod's group, so every file a pod creates is the
    /// group's. An unreadable parent leaves the caller's group, as before.
    pub(super) fn new_owner(
        &self,
        caller: &Caller,
        parent: Ino,
        mode: u32,
        dir: bool,
    ) -> (u32, u32, u32) {
        let (uid, gid) = self.policies.identity.owner(caller);
        let parent_attr = match self.meta.getattr(parent) {
            Ok(Some(a)) => Some(a),
            Ok(None) => self.meta.scratch_getattr(parent).ok().flatten(),
            Err(e) => {
                tracing::debug!(parent, error = %e, "new_owner: parent unreadable, keeping the caller's group");
                None
            }
        };
        match parent_attr {
            Some(p) if p.mode & S_ISGID != 0 => {
                (uid, p.gid, if dir { mode | S_ISGID } else { mode })
            }
            _ => (uid, gid, mode),
        }
    }

    /// `create(2)` as POSIX has it: create `name` in `parent`, or — when
    /// the name exists and `flags` lacks `O_EXCL` — open what is there.
    /// `Ok((attr, made))`, `made` being `None` for a file that was there.
    ///
    /// The kernel sends `create` only after its own lookup found no
    /// entry, but on a cluster that lookup can be stale: another node's
    /// create of the same name lands between it and this call (at the
    /// sequencer, which refuses our forwarded op `Exists`, or in this
    /// replica already, where the local execution does), and the kernel
    /// surfaces whatever this returns. `EEXIST` there broke every
    /// "create if missing" opener racing another node (the OVH run's
    /// finding 1: three of four racing nodes got `EEXIST`; SQLite said
    /// "attempt to write a readonly database"). Every path — the
    /// sequencer's fast path, a delegate's, a forward, the S3 inbox —
    /// reports the lost race the same way, so it is handled here once:
    /// look the name up (after the refusal's read floor: the `Exists`
    /// hint, or the observed position, covers the winner's entry) and
    /// open it:
    /// - a regular file is opened here, with the permission check and
    ///   the `O_TRUNC` the kernel skips for a file it believes this call
    ///   created (`FMODE_CREATED`);
    /// - a directory is `EISDIR`, as `open(O_CREAT)` of one is;
    /// - anything else (a symlink to follow, a FIFO or device node the
    ///   kernel opens itself) is `ESTALE`: the kernel's `do_filp_open`
    ///   repeats the walk once with `LOOKUP_REVAL`, which looks the
    ///   now-existing entry up and opens it the ordinary way;
    /// - a name gone again (unlinked meanwhile) is created afresh.
    ///
    /// With `O_EXCL` the `EEXIST` stands.
    pub(super) fn create_or_open(
        &self,
        parent: Ino,
        name: &str,
        mode: u32,
        flags: OpenFlags,
        caller: &Caller,
        w: &mut super::lock_gate::Waiter<'_>,
    ) -> Result<(FileAttr, Option<Making<'_>>), Code> {
        let excl = flags.contains(OpenFlags::EXCL);
        let scratch = self.meta.in_scratch(parent).map_err(|e| e.code())?;
        let (uid, gid, mode) = self.new_owner(caller, parent, mode, false);
        let mut attempt = 0;
        loop {
            attempt += 1;
            let ino = self.meta.allocate_ino(parent).map_err(|e| e.code())?;
            let created = if scratch {
                self.meta
                    .scratch_create(parent, name, ino, mode, uid, gid)
                    .map(|attr| (attr, self.making(ino)))
                    .map_err(|e| e.code())
            } else {
                self.make(
                    parent,
                    MutateOp::Create {
                        parent,
                        name: name.to_string(),
                        ino,
                        mode,
                        uid,
                        gid,
                    },
                )
            };
            match created {
                Ok((attr, making)) => return Ok((attr, Some(making))),
                Err(Code::Exists) if !excl => {
                    if let Some(attr) =
                        self.open_existing(parent, name, flags, caller, scratch, w)?
                    {
                        tracing::debug!(
                            parent,
                            name,
                            ino = attr.ino,
                            attempt,
                            "create found its name existing; opened the file there"
                        );
                        return Ok((attr, None));
                    }
                    if attempt >= CREATE_OR_OPEN_ATTEMPTS {
                        return Err(Code::Exists);
                    }
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// `setattr(size)` alone, for an open with `O_TRUNC` (`setattr` with only a
    /// size does exactly this).
    pub(super) fn setattr_size(
        &self,
        file: FileRef,
        size: u64,
        w: &mut super::lock_gate::Waiter<'_>,
    ) -> Result<(), Code> {
        let ino = file.ino;
        // Plan 30 §M14: a truncation is a write (fenced under a lapsed
        // lock grant).
        self.lock_fenced(ino, w)?;
        self.lock_discard_tainted_for_write(ino, w)?;
        let (op, truncating, private) = self.lock_and_begin_truncate(file, size, None, w)?;
        if private {
            drop(op);
            return self.truncate_by_name(truncating, file, size);
        }
        let Some(truncating) = truncating else {
            return self.cut(file, size);
        };
        drop(op);
        match self.change(
            file,
            constellation_meta::MutateOp::Setattr {
                ino,
                mode: None,
                uid: None,
                gid: None,
                size: Some(size),
                atime_ns: None,
                mtime_ns: None,
            },
        ) {
            // An unlinked-but-open file (see `View::setattr`).
            Err(Code::NotFound) if self.unlinked(ino) => {
                self.meta
                    .orphan_setattr(ino, None, None, None, Some(size), None, None)
                    .map_err(|error| error.code())?;
                self.end_orphan_truncate(truncating, ino, size)
            }
            Err(error) => Err(error),
            Ok(()) => self.end_truncate(truncating, ino, size),
        }
    }

    /// The open half of [`Self::create_or_open`]: `Ok(None)` when `name`
    /// is not there (any more).
    pub(super) fn open_existing(
        &self,
        parent: Ino,
        name: &str,
        flags: OpenFlags,
        caller: &Caller,
        scratch: bool,
        w: &mut super::lock_gate::Waiter<'_>,
    ) -> Result<Option<FileAttr>, Code> {
        let began = Instant::now();
        let found = if scratch {
            let write = flags.intersects(OpenFlags::WRITE | OpenFlags::TRUNC);
            self.scratch_entry(parent, name, write)?
        } else {
            // The lookup's read wait (and under `--cto strict` its
            // freshness): the refusal raised this node's read floor to
            // the sequencer's state that holds the entry.
            self.strict_read(
                parent,
                true,
                Some(name),
                &[ReadKey::Dentry(parent, name.to_string())],
            )?;
            self.meta.lookup(parent, name).map_err(|e| e.code())?
        };
        let Some(attr) = found else {
            return Ok(None);
        };
        #[cfg(test)]
        super::ops::PUBLISH_STEPS.with(|steps| steps.meet("looked up"));
        match attr.kind {
            InodeKind::File => {}
            InodeKind::Dir => return Err(Code::IsDir),
            _ => return Err(Code::Stale),
        }
        if !may_open(caller, &attr, flags) {
            return Err(Code::Access);
        }
        let ino = attr.ino;
        let file = FileRef::found(ino, began);
        if !scratch {
            // The close-to-open point, as `open` has it.
            self.strict_read(ino, false, None, &[ReadKey::Ino(ino)])?;
        }
        if flags.contains(OpenFlags::TRUNC) {
            // What the kernel's `handle_truncate` would have sent.
            self.setattr_size(file, 0, w)?;
        }
        // The current attributes, a pending write's size included (as a
        // lookup reports them).
        let attr = self.current_attr(ino)?;
        match flags.contains(OpenFlags::WRITE) {
            true => self.one_file(file)?,
            false => self.still_named(file)?,
        }
        Ok(attr)
    }
}

/// The OVH run's finding 1: `create` without `O_EXCL` that finds its name
/// existing (another node's create landed after the kernel's lookup)
/// opens the file there; with `O_EXCL` it is `EEXIST`.
#[cfg(test)]
mod tests {
    use super::*;
    use constellation_fs_core::types::ROOT_INO;

    const RDONLY: OpenFlags = OpenFlags::READ;
    const WRONLY: OpenFlags = OpenFlags::WRITE;
    const RDWR: OpenFlags = OpenFlags::READ.union(OpenFlags::WRITE);

    fn me() -> Caller {
        Caller::new(1000, 1000, None)
    }

    fn no_wait() -> super::super::lock_gate::Waiter<'static> {
        super::super::lock_gate::Waiter::cancel(None)
    }

    fn fs() -> (Arc<Meta>, View, tempfile::TempDir) {
        let meta = Arc::new(Meta::open_in_memory().unwrap());
        let (fs, dir) = super::super::quota_tests::test_fs(meta.clone());
        (meta, fs, dir)
    }

    #[test]
    fn an_absent_name_is_created() {
        let (_meta, fs, _dir) = fs();
        for flags in [RDWR, RDWR | OpenFlags::EXCL] {
            let name = format!("new-{}", flags.bits());
            let (attr, created) = fs
                .create_or_open(ROOT_INO, &name, 0o100644, flags, &me(), &mut no_wait())
                .unwrap();
            assert!(created.is_some());
            assert_eq!(attr.kind, InodeKind::File);
            assert_eq!(
                fs.meta.lookup(ROOT_INO, &name).unwrap().unwrap().ino,
                attr.ino
            );
        }
    }

    #[test]
    fn a_lost_race_opens_the_winners_file_without_o_excl() {
        let (meta, fs, _dir) = fs();
        // The winner's create, already in this replica when ours runs.
        let won = meta.create(ROOT_INO, "db", 0o644, 1000, 1000).unwrap();
        for flags in [RDWR, WRONLY, RDONLY] {
            let (attr, created) = fs
                .create_or_open(ROOT_INO, "db", 0o100644, flags, &me(), &mut no_wait())
                .unwrap();
            assert!(created.is_none(), "flags {flags:?}");
            assert_eq!(attr.ino, won.ino);
        }
        assert_eq!(
            fs.create_or_open(
                ROOT_INO,
                "db",
                0o100644,
                RDWR | OpenFlags::EXCL,
                &me(),
                &mut no_wait()
            )
            .map(drop)
            .unwrap_err(),
            Code::Exists
        );
        // Nothing else was created under the name.
        assert_eq!(meta.lookup(ROOT_INO, "db").unwrap().unwrap().ino, won.ino);
    }

    #[test]
    fn o_trunc_truncates_the_file_it_found() {
        let (meta, fs, _dir) = fs();
        let won = meta.create(ROOT_INO, "f", 0o644, 1000, 1000).unwrap();
        meta.setattr(won.ino, None, None, None, Some(40), None, None)
            .unwrap();
        let (attr, created) = fs
            .create_or_open(
                ROOT_INO,
                "f",
                0o100644,
                RDWR | OpenFlags::TRUNC,
                &me(),
                &mut no_wait(),
            )
            .unwrap();
        assert!(created.is_none());
        assert_eq!(attr.ino, won.ino);
        assert_eq!(attr.size, 0);
        assert_eq!(meta.getattr(won.ino).unwrap().unwrap().size, 0);
        // Without O_TRUNC the size is what it is (the truncating open's
        // release flushed first).
        fs.flush_inode(won.ino, false).unwrap();
        meta.setattr(won.ino, None, None, None, Some(7), None, None)
            .unwrap();
        let (attr, _) = fs
            .create_or_open(ROOT_INO, "f", 0o100644, RDWR, &me(), &mut no_wait())
            .unwrap();
        assert_eq!(attr.size, 7);
    }

    #[test]
    fn a_directory_is_eisdir_and_a_symlink_or_node_is_estale() {
        let (meta, fs, _dir) = fs();
        meta.mkdir(ROOT_INO, "d", 0o755, 1000, 1000).unwrap();
        meta.symlink(ROOT_INO, "l", "target", 1000, 1000).unwrap();
        meta.mknod(
            ROOT_INO,
            "p",
            InodeKind::Fifo,
            0o644,
            1000,
            1000,
            Default::default(),
        )
        .unwrap();
        let open = |name: &str| {
            fs.create_or_open(ROOT_INO, name, 0o100644, RDWR, &me(), &mut no_wait())
                .map(drop)
                .unwrap_err()
        };
        assert_eq!(open("d"), Code::IsDir);
        // The kernel walks again (`LOOKUP_REVAL`) and follows or opens it.
        assert_eq!(open("l"), Code::Stale);
        assert_eq!(open("p"), Code::Stale);
    }

    #[test]
    fn the_permission_check_the_kernel_skips_is_made() {
        let (meta, fs, _dir) = fs();
        meta.create(ROOT_INO, "mine", 0o600, 1000, 1000).unwrap();
        meta.create(ROOT_INO, "group-r", 0o640, 2000, 1000).unwrap();
        meta.create(ROOT_INO, "other-r", 0o644, 2000, 2000).unwrap();
        let open = |name: &str, flags: OpenFlags, who: &Caller| {
            fs.create_or_open(ROOT_INO, name, 0o100644, flags, who, &mut no_wait())
                .map(|(_, created)| created.is_some())
        };
        assert_eq!(open("mine", RDWR, &me()), Ok(false));
        let stranger = Caller::new(3000, 3000, None);
        assert_eq!(open("mine", RDONLY, &stranger), Err(Code::Access));
        assert_eq!(open("group-r", RDONLY, &me()), Ok(false));
        assert_eq!(open("group-r", RDWR, &me()), Err(Code::Access));
        assert_eq!(open("other-r", RDONLY, &me()), Ok(false));
        assert_eq!(open("other-r", WRONLY, &me()), Err(Code::Access));
        // O_TRUNC needs write permission even on a read-only open.
        assert_eq!(
            open("other-r", RDONLY | OpenFlags::TRUNC, &me()),
            Err(Code::Access)
        );
        let root = Caller::new(0, 0, None);
        assert_eq!(open("mine", RDWR, &root), Ok(false));
    }
}
