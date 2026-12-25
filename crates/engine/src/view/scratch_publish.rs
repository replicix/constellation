//! The rename of a file out of a scratch directory, and what the rest of the
//! view does with a file while one runs and after one that ended in doubt
//! (`constellation_meta::store::scratch_publish` has the state).

use super::*;
use constellation_meta::{MetaStore, ScratchFrozen, ScratchPublish, SCRATCH_NAME_KNOWN};

// The kernel knows the entry for its time to live, and an answer may be on its
// way as long again.
const _: () = assert!(SCRATCH_NAME_KNOWN.as_millis() >= 2 * TTL.as_millis());

/// Which file an inode number means to a request ([`View::file_of`]).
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

    /// Which file `ino` means to a request that came with this number, for a
    /// change or an open: the one place that decides it. `by_name`: the request
    /// has no descriptor, so it may have come by the private name, which leads
    /// to another number if the publish ends in doubt. It then waits for a
    /// rename that runs, and gets `Stale` when the number was given up a moment
    /// ago: the kernel looks the path up again and finds the right one.
    pub(super) fn file_now(&self, ino: Ino, by_name: bool) -> Result<FileOf, Code> {
        use constellation_meta::ScratchStage;
        self.move_apart(ino)?;
        let private = self.meta.scratch_getattr(ino).map_err(|e| e.code())?;
        // Read after the row: whatever takes a row away sets this first.
        match self.meta.scratch_publish_stage(ino) {
            Some(ScratchStage::Running) if by_name => Ok(FileOf::Publishing),
            Some(ScratchStage::InDoubt { .. }) => Ok(FileOf::Publishing),
            Some(ScratchStage::Apart(_)) if by_name => Err(Code::Stale),
            Some(ScratchStage::Running | ScratchStage::Apart(_)) | None => {
                Ok(if private.is_some() {
                    FileOf::Private
                } else {
                    FileOf::Shared
                })
            }
        }
    }

    /// [`Self::file_now`], after a rename that has to end first: whether the
    /// file is private.
    pub(super) fn is_private(
        &self,
        ino: Ino,
        by_name: bool,
        until: &mut Option<Instant>,
    ) -> Result<bool, Code> {
        loop {
            match self.file_now(ino, by_name)? {
                FileOf::Private => return Ok(true),
                FileOf::Shared => return Ok(false),
                FileOf::Publishing => self.await_publish(ino, until)?,
            }
        }
    }

    /// [`Self::is_private`] for a caller that only needs the number to lead to
    /// one file; nothing is read while no file is being published.
    pub(super) fn one_file(&self, ino: Ino, by_name: bool) -> Result<(), Code> {
        if !self.meta.scratch_any_publish() {
            return Ok(());
        }
        self.is_private(ino, by_name, &mut None).map(|_| ())
    }

    /// `change` the scratch file `ino`; `Ok(false)`: it is none (any more).
    pub(super) fn on_scratch_file(
        &self,
        ino: Ino,
        by_name: bool,
        mut change: impl FnMut() -> Result<(), MetaError>,
    ) -> Result<bool, Code> {
        let mut until = None;
        while self.is_private(ino, by_name, &mut until)? {
            match change() {
                Ok(()) => return Ok(true),
                Err(MetaError::ScratchPublishing(ino)) => self.await_publish(ino, &mut until)?,
                // Published or removed since it was private.
                Err(MetaError::NoEnt(gone)) if gone == ino => {}
                Err(error) => return Err(error.code()),
            }
        }
        Ok(false)
    }

    /// The rest of a `setattr` of the scratch file `ino`, its length apart. If
    /// it was published meanwhile, the shared file's.
    pub(super) fn set_scratch_attrs(
        &self,
        ino: Ino,
        by_name: bool,
        set: &constellation_vfs::SetAttr,
        atime_ns: Option<i64>,
        mtime_ns: Option<i64>,
    ) -> Result<(), Code> {
        let (mode, uid, gid) = (set.mode, set.uid, set.gid);
        let private = self.on_scratch_file(ino, by_name, || {
            // (Against a flush: the session and its times change together.)
            let _op = self.inode_ops.lock(ino);
            (self.meta).scratch_setattr(ino, mode, uid, gid, atime_ns, mtime_ns)?;
            if let (Some(mtime), Some(ws)) = (mtime_ns, self.writes.lock(ino).get_mut(&ino)) {
                ws.times_set(mtime);
            }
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
        self.mutate_op(ino, op)
    }

    /// [`Self::one_file`] for an open by name that only reads: a file that
    /// cannot have its own number now can be read as long as the published one
    /// has the same content.
    pub(super) fn reads_one_file(&self, ino: Ino) -> Result<(), Code> {
        match self.meta.scratch_publish_stage(ino) {
            Some(constellation_meta::ScratchStage::Running) => Ok(()),
            _ => match self.one_file(ino, true) {
                Err(Code::Io) => self.same_as_published(ino),
                done => done,
            },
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
