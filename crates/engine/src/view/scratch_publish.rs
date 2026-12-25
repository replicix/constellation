//! The rename of a file out of a scratch directory, and what the rest of the
//! view does with a file while one runs and after one that ended in doubt
//! (`constellation_meta::store::scratch_publish` has the state).

use super::*;
use constellation_meta::{MetaStore, ScratchFrozen, ScratchPublish, SCRATCH_NAME_KNOWN};

// The kernel knows the entry for its time to live, and an answer may be on its
// way as long again.
const _: () = assert!(SCRATCH_NAME_KNOWN.as_millis() >= 2 * TTL.as_millis());

/// A file that a request changes or opens, and how it came by the number. What
/// changes a file by its number takes this and not the number alone, so that
/// nobody forgets the question.
///
/// A name in a scratch directory leads to another number once a publish of the
/// file ended in doubt, and the number it led to before is the published file's
/// alone. So a request by name whose number was given up after the name was
/// looked up means another file than the one it would change: it gets `Stale`,
/// changes nothing, and the kernel looks the path up again. How long it waited
/// does not matter.
#[derive(Debug, Clone, Copy)]
pub(crate) struct FileRef {
    pub(crate) ino: Ino,
    /// Its name was looked up at this time or later. `None`: it did not come by
    /// a name that a publish can take away.
    looked_up: Option<LookedUp>,
}

#[derive(Debug, Clone, Copy)]
enum LookedUp {
    /// By the kernel, which had the number at this time and may have kept the
    /// name for [`SCRATCH_NAME_KNOWN`].
    Kernel(Instant),
    /// By this request itself.
    Here(Instant),
}

impl FileRef {
    /// A descriptor's file, which stays the same, a directory, or a file that
    /// has no private side.
    pub(crate) fn exact(ino: Ino) -> Self {
        let looked_up = None;
        Self { ino, looked_up }
    }

    /// The kernel sent the number, at `arrived` ([`OpCtx::arrived`]), without a
    /// descriptor.
    pub(crate) fn by_name(ino: Ino, arrived: Instant) -> Self {
        let looked_up = Some(LookedUp::Kernel(arrived));
        Self { ino, looked_up }
    }

    /// The request itself looked the name up, after `began`.
    pub(crate) fn found(ino: Ino, began: Instant) -> Self {
        let looked_up = Some(LookedUp::Here(began));
        Self { ino, looked_up }
    }

    pub(super) fn is_by_name(self) -> bool {
        self.looked_up.is_some()
    }

    /// Whether its name may have led to the number before that was `given_up`.
    fn is_from_before(self, given_up: Option<Instant>) -> bool {
        let (Some(looked_up), Some(given_up)) = (self.looked_up, given_up) else {
            return false;
        };
        match looked_up {
            LookedUp::Kernel(arrived) => arrived <= given_up + SCRATCH_NAME_KNOWN,
            LookedUp::Here(began) => began <= given_up,
        }
    }
}

/// Which file an inode number means to a request ([`View::file_now`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FileOf {
    /// A private one, in a scratch directory. It can be published before the
    /// request changes it: the store refuses the change then
    /// ([`MetaError::ScratchPublishing`]), or has no such row any more
    /// ([`MetaError::NoEnt`]), and the request asks again.
    Private,
    /// The shared namespace's, or none. That stays so.
    Shared,
    /// Not decided before the rename that publishes it is over.
    Publishing,
}

/// A publish that is ready to be sent, or was.
pub(super) struct ReadyPublish<'a> {
    pub(super) frozen: ScratchFrozen,
    pub(super) manifest: Vec<u8>,
    publish: ScratchPublish<'a>,
    ino: Ino,
    to: Ino,
}

impl View {
    /// Everything that a publish of the scratch file `name` (`ino`) needs and
    /// that can fail, before it is sent: the number that the private file gets
    /// if the publish ends in doubt, the names of its chunks for that number,
    /// and the chunks in S3. After an error the file is private as before.
    pub(super) fn ready_publish(
        &self,
        parent: Ino,
        name: &str,
        ino: Ino,
    ) -> Result<ReadyPublish<'_>, Code> {
        let to = self.meta.allocate_ino(parent).map_err(|e| e.code())?;
        let begun = self.on_scratch(|| self.meta.scratch_publish_begin(parent, name, ino, to))?;
        let Some((frozen, publish)) = begun else {
            // Another view renamed or removed it.
            return Err(Code::Stale);
        };
        #[cfg(test)]
        ops::PUBLISH_STEPS.with(|steps| steps.meet("frozen"));
        let manifest = match &frozen.manifest {
            Some(manifest) => manifest.clone(),
            None => Manifest::empty(self.chunk_size).encode(),
        };
        let ready = ReadyPublish {
            frozen,
            manifest,
            publish,
            ino,
            to,
        };
        let content = Manifest::decode(&ready.manifest).map_err(|_| Code::Io);
        let sendable = content.and_then(|content| {
            let names = self.named_by(&content)?;
            let holds: Vec<ChunkHold> = names.iter().map(|hash| self.name_chunk(hash)).collect();
            self.cache.keep_named(to, names.into_iter().collect());
            drop(holds);
            // The file's chunks may have gone up long ago, and no log record
            // names a scratch file: GC may have collected them since.
            self.enrol_unproven_chunks(ino, &content)?;
            self.drain_inode(ino)
        });
        match sendable {
            Ok(()) => Ok(ready),
            Err(code) => {
                self.publish_withdrawn(ready);
                Err(code)
            }
        }
    }

    /// It was not sent, or refused.
    pub(super) fn publish_withdrawn(&self, ready: ReadyPublish<'_>) {
        let ReadyPublish {
            publish, ino, to, ..
        } = ready;
        match publish.withdraw() {
            Ok(()) => self.scratch_gone(to),
            Err(error) => {
                tracing::warn!(ino, %error, "a scratch file stays frozen after its rename");
                // (Failing too: whoever changes the file next has to do it.)
                let _ = self.move_apart(ino);
            }
        }
    }

    /// It ran. An error: the private file is still there, as after
    /// [`Self::publish_in_doubt`].
    pub(super) fn publish_done(&self, ready: ReadyPublish<'_>) -> Result<(), Code> {
        let ReadyPublish {
            publish, ino, to, ..
        } = ready;
        match publish.done() {
            Ok(()) => {
                // The log names its chunks now.
                self.scratch_gone(ino);
                self.scratch_gone(to);
                Ok(())
            }
            Err(error) => {
                let _ = self.move_apart(ino);
                Err(error.code())
            }
        }
    }

    /// Nobody can say whether it ran: the published file, if there is or will
    /// be one, and the private file are two from here on. A descriptor from
    /// before has the published one, or a stale handle as long as there is none.
    pub(super) fn publish_in_doubt(&self, ready: ReadyPublish<'_>) {
        let ino = ready.ino;
        drop(ready);
        let _ = self.move_apart(ino);
    }

    /// If `ino` is the number of a private file and of one that its publish made
    /// or may still make, give the private one its own. `Io`: not possible now,
    /// and neither may be changed through this number.
    pub(super) fn move_apart(&self, ino: Ino) -> Result<(), Code> {
        if !self.meta.scratch_in_doubt(ino) {
            return Ok(());
        }
        match self.meta.scratch_move_apart(ino) {
            Ok(Some((parent, name))) => {
                self.scratch_gone(ino);
                self.inflight.forget_name(parent, name);
                Ok(())
            }
            Ok(None) => Ok(()),
            Err(error) => {
                tracing::warn!(
                    ino,
                    %error,
                    "a scratch file still has the inode number of the file its rename may have \
                     published: it takes no change until it has its own"
                );
                Err(Code::Io)
            }
        }
    }

    /// Wait until no rename publishes the scratch file `ino`, then have the
    /// number lead to one file. `Io` after `until`, the default wait of a
    /// held-back op, and at once under the inode's operation lock: nobody
    /// else's use of the file waits for a sequencer.
    pub(super) fn await_publish(&self, ino: Ino, until: &mut Option<Instant>) -> Result<(), Code> {
        let until = *until.get_or_insert_with(super::admission::default_deadline);
        if self.meta.scratch_publish_runs(ino) {
            if self.inode_ops.held_here(ino) {
                return Err(Code::Io);
            }
            constellation_vfs::watch::stage("rename out of a scratch directory");
            let over = self.meta.scratch_publish_wait(ino, until);
            constellation_vfs::watch::stage("running");
            if !over {
                return Err(Code::Io);
            }
        }
        self.move_apart(ino)
    }

    /// `change` something in the scratch area: once no file it changes is being
    /// published.
    pub(super) fn on_scratch<T>(
        &self,
        mut change: impl FnMut() -> Result<T, MetaError>,
    ) -> Result<T, Code> {
        let mut until = None;
        loop {
            match change() {
                Err(MetaError::ScratchPublishing(ino)) => self.await_publish(ino, &mut until)?,
                done => return done.map_err(|error| error.code()),
            }
        }
    }

    /// `Stale` if `file` is not the file that the request means any more.
    pub(super) fn still_named(&self, file: FileRef) -> Result<(), Code> {
        if !file.is_by_name() {
            return Ok(());
        }
        let (_, given_up) = self.meta.scratch_publish_stage(file.ino);
        match file.is_from_before(given_up) {
            true => Err(Code::Stale),
            false => Ok(()),
        }
    }

    /// Which file `file` is now, for a change or an open. A request by name
    /// waits for a rename that runs, and gets `Stale` as [`FileRef`] says.
    pub(super) fn file_now(&self, file: FileRef) -> Result<FileOf, Code> {
        use constellation_meta::ScratchStage;
        self.move_apart(file.ino)?;
        let private = self.meta.scratch_getattr(file.ino).map_err(|e| e.code())?;
        // Read after the row: whatever takes a row away notes this first.
        let (stage, given_up) = self.meta.scratch_publish_stage(file.ino);
        if file.is_from_before(given_up) {
            return Err(Code::Stale);
        }
        Ok(match stage {
            Some(ScratchStage::InDoubt { .. }) => FileOf::Publishing,
            Some(ScratchStage::Running) if file.is_by_name() => FileOf::Publishing,
            Some(ScratchStage::Running) | None if private.is_some() => FileOf::Private,
            Some(ScratchStage::Running) | None => FileOf::Shared,
        })
    }

    /// [`Self::file_now`], after a rename that has to end first: whether the
    /// file is private. (If not, it stays so.)
    pub(super) fn is_private(
        &self,
        file: FileRef,
        until: &mut Option<Instant>,
    ) -> Result<bool, Code> {
        loop {
            match self.file_now(file)? {
                FileOf::Private => return Ok(true),
                FileOf::Shared => return Ok(false),
                FileOf::Publishing => self.await_publish(file.ino, until)?,
            }
        }
    }

    /// For a change of attributes: the inode's operation lock, if an mtime is
    /// set (`times`) and there is a session, and whether the file is private. A
    /// rename that has to end first is waited for without the lock.
    pub(super) fn lock_to_set(
        &self,
        file: FileRef,
        times: bool,
    ) -> Result<(Option<InodeOpGuard<'_>>, bool), Code> {
        let mut until = None;
        loop {
            let op =
                (times && self.writes.has_session(file.ino)).then(|| self.inode_ops.lock(file.ino));
            match self.file_now(file)? {
                FileOf::Private => return Ok((op, true)),
                FileOf::Shared => return Ok((op, false)),
                FileOf::Publishing => {}
            }
            drop(op);
            self.await_publish(file.ino, &mut until)?;
        }
    }

    /// Wait until the number of `file` leads to one file, the one it means.
    pub(super) fn one_file(&self, file: FileRef) -> Result<(), Code> {
        use constellation_meta::ScratchStage;
        let mut until = None;
        loop {
            self.move_apart(file.ino)?;
            let (stage, given_up) = self.meta.scratch_publish_stage(file.ino);
            if file.is_from_before(given_up) {
                return Err(Code::Stale);
            }
            match stage {
                Some(ScratchStage::Running) if !file.is_by_name() => return Ok(()),
                Some(ScratchStage::Running | ScratchStage::InDoubt { .. }) => {
                    self.await_publish(file.ino, &mut until)?;
                }
                None => return Ok(()),
            }
        }
    }

    /// `change` the scratch file `file`; `Ok(false)`: it is none (any more).
    pub(super) fn on_scratch_file(
        &self,
        file: FileRef,
        mut change: impl FnMut() -> Result<(), MetaError>,
    ) -> Result<bool, Code> {
        let mut until = None;
        while self.is_private(file, &mut until)? {
            match change() {
                Ok(()) => return Ok(true),
                Err(MetaError::ScratchPublishing(ino)) => self.await_publish(ino, &mut until)?,
                // Published or removed since it was private.
                Err(MetaError::NoEnt(gone)) if gone == file.ino => {}
                Err(error) => return Err(error.code()),
            }
        }
        Ok(false)
    }

    /// The rest of a `setattr` of the scratch file `file`, its length apart. If
    /// it was published meanwhile, the shared file's.
    pub(super) fn set_scratch_attrs(
        &self,
        file: FileRef,
        set: &constellation_vfs::SetAttr,
        atime_ns: Option<i64>,
        mtime_ns: Option<i64>,
    ) -> Result<(), Code> {
        let ino = file.ino;
        let (mode, uid, gid) = (set.mode, set.uid, set.gid);
        let to_session = || {
            if let (Some(mtime), Some(ws)) = (mtime_ns, self.writes.lock(ino).get_mut(&ino)) {
                ws.times_set(mtime);
            }
        };
        let private = self.on_scratch_file(file, || {
            // (Against a flush: the session and its times change together.)
            let _op = self.inode_ops.lock(ino);
            (self.meta).scratch_setattr(ino, mode, uid, gid, atime_ns, mtime_ns)?;
            to_session();
            Ok(())
        })?;
        if private {
            return Ok(());
        }
        let op = constellation_meta::MutateOp::Setattr {
            ino,
            mode,
            uid,
            gid,
            size: None,
            atime_ns,
            mtime_ns,
        };
        let _op = mtime_ns.map(|_| self.inode_ops.lock(ino));
        self.change(file, op)?;
        to_session();
        Ok(())
    }

    /// [`Self::one_file`] for an open by name that only reads: a file that
    /// cannot have its own number now can be read as long as the published one
    /// has the same content, and a rename that runs does not matter.
    pub(super) fn reads_one_file(&self, file: FileRef) -> Result<(), Code> {
        self.still_named(file)?;
        if self.meta.scratch_publish_runs(file.ino) {
            return Ok(());
        }
        match self.one_file(file) {
            Err(Code::Io) => self.same_as_published(file.ino),
            done => done,
        }
    }

    /// Whether a publish that was refused can be taken back: nothing of it is
    /// in the shared namespace. (A store that failed at the commit is an error
    /// like any other.)
    pub(super) fn did_not_run(&self, ino: Ino) -> bool {
        matches!(self.meta.getattr(ino), Ok(None))
    }

    fn same_as_published(&self, ino: Ino) -> Result<(), Code> {
        let Some(shared) = self.meta.manifest(ino).map_err(|e| e.code())? else {
            return Ok(());
        };
        let own = self.meta.scratch_own_manifest(ino).map_err(|e| e.code())?;
        if own.is_none_or(|own| own == shared) {
            return Ok(());
        }
        Err(Code::Io)
    }

    /// The entry `name` of a scratch directory, under its own number: `Io` if it
    /// has none and is to be written, or cannot be read either.
    pub(super) fn scratch_entry(
        &self,
        parent: Ino,
        name: &str,
        write: bool,
    ) -> Result<Option<FileAttr>, Code> {
        let find = || {
            let found = self.meta.scratch_lookup(parent, name);
            found.map_err(|e| e.code())
        };
        let Some(attr) = find()? else {
            return Ok(None);
        };
        if !self.meta.scratch_in_doubt(attr.ino) {
            return Ok(Some(attr));
        }
        match self.move_apart(attr.ino) {
            Ok(()) => find(),
            Err(code) if write => Err(code),
            Err(_) => self.same_as_published(attr.ino).map(|()| Some(attr)),
        }
    }
}
