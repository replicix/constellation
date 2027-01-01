//! Plan 39: the `fsync` family's durability waits, and the open file
//! descriptions they report errors to.
//!
//! **Waits.** [`View::fsync_durable`] is what an `fsync` (and `fsyncdir`,
//! which is the same barrier applied to a directory's committed entries)
//! does once the lock fence let it through: publish the write session,
//! drain every chunk of the file still pending upload on this node,
//! whoever queued it (plan 39b), and the barrier of the mount's
//! `--fsync-mode` — retried through `crate::fsync_wait` while S3 is
//! transiently away. A frontend that answers from another thread runs it on
//! the `fsync` pool (`crate::fsync_wait::pool`), never on its own worker.
//!
//! **Descriptions.** A view hands out one [`Fh`] per open (§6.12 still
//! holds: a handle addresses only the inode it was opened on). What a
//! handle remembers is the last discard error event on its inode it has
//! seen (`LockTables::note_discard`, errseq-style): sampled at open, so a
//! description opened after a discard never reports it, and compared at
//! each publication point (close, `fsync`), so every description open when
//! it happened reports `EIO` exactly once. Before, the inode carried one
//! "owed" flag the first publication point consumed: a second descriptor's
//! `fsync` then returned 0 for data that had been thrown away — the shape
//! of the 2018 "fsyncgate" (PostgreSQL's checkpointer `fsync`ed through a
//! descriptor other than the one the writeback error was charged to).

use super::*;
use constellation_vfs::{Durability, Fh};

/// The open file descriptions of a view (see the module doc).
#[derive(Default)]
pub(super) struct Handles {
    next: std::sync::atomic::AtomicU64,
    open: Mutex<HashMap<u64, Handle>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Handle {
    pub ino: Ino,
    /// The newest discard error event on `ino` this description has seen.
    pub seen: u64,
    /// Opened for writing: its `close` publishes the file's pending writes
    /// (close-to-open). A read-only description's does not: it would
    /// publish another descriptor's writes mid-stream — a 4 MiB chunk
    /// hashed, uploaded and committed per reader's close, 40-80 ms each
    /// (xcheckfs's read-back after every write made writes 40-175 times
    /// slower). Missing from a handover export: writable, as before.
    #[serde(default = "writable")]
    pub write: bool,
    /// Opened `O_SYNC`/`O_DSYNC` (which `fcntl` cannot change): what a
    /// `copy_file_range` into it publishes before answering, as each of
    /// its writes does. A write carries the open's flags itself; a FUSE
    /// copy names only the handle. New in the handover's handle table,
    /// which is postcard (positional): a handover from a daemon built
    /// before it fails to decode — accepted, no compatibility is kept for
    /// handover formats.
    pub sync: bool,
    /// What it wrote is in a conflict copy and not in the file (ADR-173), and no `fsync`
    /// through it has said so.
    pub gave_way: bool,
}

fn writable() -> bool {
    true
}

impl Handles {
    /// A new description of `ino`, having seen everything up to `seen`.
    pub(super) fn open(&self, ino: Ino, seen: u64, write: bool, sync: bool) -> Fh {
        // Never 0: a frontend passes `Fh(0)` for "no handle".
        let fh = self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
        self.open.lock().unwrap().insert(
            fh,
            Handle {
                ino,
                seen,
                write,
                sync,
                gave_way: false,
            },
        );
        Fh(fh)
    }

    /// Whether `fh` was opened for writing (`true` for a handle this view
    /// does not know: its close publishes, as every close used to).
    pub(super) fn writes(&self, fh: Fh) -> bool {
        self.open.lock().unwrap().get(&fh.0).is_none_or(|h| h.write)
    }

    /// `fh`, if this view gave it out: its inode, whether it was opened
    /// for writing, and whether `O_SYNC` (`copy_file_range`'s checks).
    pub(super) fn mode(&self, fh: Fh) -> Option<(Ino, bool, bool)> {
        self.open
            .lock()
            .unwrap()
            .get(&fh.0)
            .map(|h| (h.ino, h.write, h.sync))
    }

    pub(super) fn ino(&self, fh: Fh) -> Option<Ino> {
        self.open.lock().unwrap().get(&fh.0).map(|h| h.ino)
    }

    /// How many descriptions of `ino` are open.
    pub(super) fn count(&self, ino: Ino) -> u32 {
        let open = self.open.lock().unwrap();
        open.values().filter(|h| h.ino == ino).count() as u32
    }

    pub(super) fn close(&self, fh: Fh) {
        self.open.lock().unwrap().remove(&fh.0);
    }

    /// Closes `fh` when dropped (`release`, whatever path it answers by).
    pub(super) fn closing(&self, fh: Fh) -> Closing<'_> {
        Closing(self, fh)
    }

    /// Whether `fh` (a description of `ino`) has an error event newer than
    /// `current`'s it has not reported; marks it reported. A handle this
    /// view never gave out (a directory's `Fh(0)`) is owed nothing.
    pub(super) fn take_error(&self, fh: Fh, ino: Ino, current: u64) -> bool {
        let mut open = self.open.lock().unwrap();
        match open.get_mut(&fh.0) {
            Some(h) if h.ino == ino && h.seen < current => {
                h.seen = current;
                true
            }
            _ => false,
        }
    }

    /// What `written_by` wrote gave way. Each of their closes reports it, as it is not
    /// known whether anybody reads its result: the descriptors of a description, which a
    /// shell and its children share, are closed one by one. An `fsync` ends that.
    pub(super) fn gave_way(&self, written_by: &std::collections::BTreeSet<u64>) {
        let mut open = self.open.lock().unwrap();
        for fh in written_by {
            if let Some(h) = open.get_mut(fh) {
                h.gave_way = true;
            }
        }
    }

    pub(super) fn has_given_way(&self, fh: Fh) -> bool {
        let open = self.open.lock().unwrap();
        open.get(&fh.0).is_some_and(|h| h.gave_way)
    }

    /// [`Self::has_given_way`], until now.
    pub(super) fn take_given_way(&self, fh: Fh) -> bool {
        let mut open = self.open.lock().unwrap();
        (open.get_mut(&fh.0)).is_some_and(|h| std::mem::take(&mut h.gave_way))
    }

    /// Whether `fh` owes its program no error up to `seq`.
    pub(super) fn has_seen(&self, fh: Fh, seq: u64) -> bool {
        let open = self.open.lock().unwrap();
        open.get(&fh.0).is_some_and(|h| h.seen >= seq)
    }

    /// `fh` has just been told about `seq` (it reported the discard itself).
    pub(super) fn mark_seen(&self, fh: Fh, seq: u64) {
        if let Some(h) = self.open.lock().unwrap().get_mut(&fh.0) {
            h.seen = h.seen.max(seq);
        }
    }

    /// For a handover: every description and the numbering.
    pub(super) fn export(&self) -> (Vec<(u64, Handle)>, u64) {
        let mut all: Vec<(u64, Handle)> = self
            .open
            .lock()
            .unwrap()
            .iter()
            .map(|(fh, h)| (*fh, *h))
            .collect();
        all.sort_unstable_by_key(|(fh, _)| *fh);
        (all, self.next.load(std::sync::atomic::Ordering::Relaxed))
    }

    pub(super) fn import(&self, handles: &[(u64, Handle)], next: u64) {
        let mut open = self.open.lock().unwrap();
        for (fh, h) in handles {
            open.insert(*fh, *h);
        }
        self.next
            .fetch_max(next, std::sync::atomic::Ordering::Relaxed);
    }
}

/// See [`Handles::closing`].
pub(super) struct Closing<'a>(&'a Handles, Fh);

impl Drop for Closing<'_> {
    fn drop(&mut self) {
        self.0.close(self.1);
    }
}

/// What a write-through close holds until its commit is answered: the
/// turn's publication guard and the caller's fencing scope (none on the
/// inline close, which keeps its scope through its bounded drain).
pub(super) struct CommitGuards {
    pub(super) publishing: Option<crate::locks::Publishing>,
    pub(super) scope: Option<crate::locks::TagScope>,
}

impl CommitGuards {
    /// Ends both: the drain after the commit carries no token.
    fn end(&mut self) {
        drop(self.publishing.take());
        drop(self.scope.take());
    }
}

impl View {
    /// A new open file description of `ino`, opened with `flags` (see
    /// the module doc).
    pub(super) fn open_handle(&self, ino: Ino, flags: constellation_vfs::OpenFlags) -> Fh {
        use constellation_vfs::OpenFlags;
        self.handles.open(
            ino,
            self.meta.locks().error_seq(ino),
            flags.intersects(OpenFlags::WRITE | OpenFlags::TRUNC),
            flags.contains(OpenFlags::SYNC),
        )
    }

    /// This view's last description of `ino` closed: forget the inode's
    /// discard error events once no view on the node has it open either
    /// (the events are the node's, `LockTables`; a description of another
    /// mount opened before the event still owes its `EIO`). A description
    /// opened afterwards has seen the event, so forgetting it later loses
    /// nothing.
    pub(super) fn forget_discard_errors(&self, ino: Ino) {
        let locks = self.meta.locks();
        if locks.error_seq(ino) == 0 {
            return;
        }
        let open_elsewhere = self
            .holds
            .as_ref()
            .is_some_and(|h| h.sources().is_open(ino));
        if !open_elsewhere && !self.opens.lock().unwrap().contains_key(&ino) {
            locks.forget_errors(ino);
        }
    }

    /// The inode `fh` was opened on, if this view gave it out.
    pub(super) fn handle_ino(&self, fh: Fh) -> Option<Ino> {
        self.handles.ino(fh)
    }

    /// A handle on `ino` for a test that reads without caring which:
    /// one already open, else a bare one (no open counted).
    #[cfg(test)]
    pub(super) fn any_handle(&self, ino: Ino) -> Fh {
        let open = self.handles.open.lock().unwrap();
        if let Some((fh, _)) = open.iter().find(|(_, h)| h.ino == ino) {
            return Fh(*fh);
        }
        drop(open);
        self.handles.open(ino, 0, true, false)
    }

    /// The node's `fsync` policy and waits.
    pub(crate) fn fsync_waits(&self) -> Arc<crate::fsync_wait::FsyncWaits> {
        self.sync
            .as_ref()
            .map(|h| h.fsync.clone())
            .unwrap_or_else(crate::fsync_wait::default_waits)
    }

    /// This view's `Arc`, when an `fsync` (`kind` `Fsync`) or an
    /// `O_SYNC` write's publication (`Write`) may finish on the `fsync`
    /// pool: the frontend answers that op from another thread, the view
    /// was opened by an engine, and there is a sync task to wait for at
    /// all.
    pub(super) fn fsync_deferral(&self, kind: constellation_vfs::OpKind) -> Option<Arc<View>> {
        if self.sync.is_none() || !self.caps.deferrable.contains(kind) {
            return None;
        }
        self.this.get().and_then(std::sync::Weak::upgrade)
    }

    /// This view's `Arc`, when a `copy_file_range` may run on the
    /// completion pool: the frontend answers it from another thread and
    /// the view was opened by an engine (`copy`'s module doc).
    pub(super) fn copy_deferral(&self) -> Option<Arc<View>> {
        if !self
            .caps
            .deferrable
            .contains(constellation_vfs::OpKind::CopyFileRange)
        {
            return None;
        }
        self.this.get().and_then(std::sync::Weak::upgrade)
    }

    /// The `fsync` barrier for `ino` once the lock fence let it through
    /// (see the module doc), waiting out transient S3 failures. `cancel`:
    /// the caller is gone (for FUSE: its thread has a fatal signal
    /// pending), `EINTR`.
    pub(super) fn fsync_durable(
        &self,
        ino: Ino,
        level: Durability,
        cancel: Option<constellation_vfs::CancelToken>,
    ) -> Result<(), Code> {
        self.durable_run(ino, cancel, || self.sync_barrier_at(ino, level))
    }

    /// The retry loop shared by `fsync` and an `O_SYNC` write: publish
    /// `ino` write-through, then drain every chunk of `ino` still in the
    /// durable `pending_upload` table, then `then`.
    ///
    /// Plan 39b: the drain is the file's, not the call's. Linux `fsync(2)`
    /// covers "all modified in-core data of the file", whoever wrote it —
    /// a PostgreSQL checkpointer `fsync`s files backends wrote and closed
    /// — so in both `--fsync-mode`s this waits for the chunks an earlier
    /// `close()` under `--write-mode back` left queued, a failed
    /// write-through close's, a failed earlier `fsync`'s or `O_SYNC`
    /// write's (what the per-view, in-memory `fsync_owed` set used to
    /// track; the table is the source of truth and survives a restart),
    /// and a retry's own. And it waits for them in a continuation epoch
    /// too (plan 30 §M10), hard-mount style: the epoch exempts a
    /// `close()`, never a barrier. An inode with no pending row costs one
    /// seek in the table's by-inode mirror and no sync-task round trip.
    /// The drain itself (`SyncRequest::DrainInode { fsync: true }`) never
    /// answers success with a row of the inode left: a lost chunk is a
    /// permanent failure, rows another node still has to upload a
    /// transient one this loop waits out.
    fn durable_run(
        &self,
        ino: Ino,
        cancel: Option<constellation_vfs::CancelToken>,
        then: impl Fn() -> Result<(), Code>,
    ) -> Result<(), Code> {
        self.fsync_waits().run(ino, cancel, || {
            self.flush_inode(ino, true)?;
            if self
                .meta
                .upload_pending_for_ino(ino)
                .map_err(|error| error.code())?
            {
                self.drain_inode(ino)?;
            }
            then()
        })
    }

    /// A write-through close's retry loop (ADR-66): `attempt` (its
    /// publication, see [`Self::close_publication`]) run as an `fsync`'s is,
    /// waiting out a transient failure (the same backoff, the soft timeout
    /// and the kernel cap; a permanent failure is `EIO` at once). Ended early
    /// (the caller killed, `cancel`; the timeout) it answers `EIO`, never
    /// `EINTR`: the bytes were written but are not durable, and a `close`
    /// that returns claims nothing, yet its caller must not be told they
    /// are. The data stays pending either way.
    pub(super) fn close_run(
        &self,
        ino: Ino,
        cancel: Option<constellation_vfs::CancelToken>,
        attempt: impl FnMut() -> Result<(), Code>,
    ) -> Result<(), Code> {
        self.fsync_waits()
            .run(ino, cancel, attempt)
            .map_err(|code| match code {
                Code::Intr => Code::Io,
                code => code,
            })
    }

    /// One attempt of a write-through close: publish `ino`
    /// ([`Self::publish_inode`]: the commit, and on a node that forwards it
    /// the drain before the forward, which a failure here retries), then drain
    /// its pending chunks. `published` is the publication's outcome once it
    /// succeeded (whether a drain follows), so a retry after a failed drain
    /// does not publish again; `guards` hold `publishing` (the turn's guard, see
    /// [`crate::locks::begin_close`]) and `scope` (the caller's fencing scope
    /// the pool thread continues, [`crate::locks::handoff_scope`]) end with
    /// that commit, as the drain after it only waits for what is published
    /// to reach S3 (it carries no fencing token), and another node waiting
    /// for the grant must not wait out an outage for it.
    pub(super) fn close_publication(
        &self,
        ino: Ino,
        guards: &mut CommitGuards,
        published: &mut Option<bool>,
    ) -> Result<(), Code> {
        let drain = match *published {
            Some(drain) => drain,
            None => {
                let drain = self.publish_inode(ino, false)?;
                guards.end();
                *published = Some(drain);
                drain
            }
        };
        if drain {
            self.drain_inode(ino)?;
        }
        Ok(())
    }

    /// An `O_SYNC`/`O_DSYNC` write's publication: [`Self::flush_inode`]
    /// write-through and the inode's drain, waiting out transient S3
    /// failures like an `fsync`. A write that failed here leaves its
    /// chunks pending, so the next `fsync` drains them.
    ///
    /// Ended early (the caller killed, `cancel`; the soft timeout or the
    /// kernel cap) it answers `EIO`, never `EINTR`: the bytes are written,
    /// but they are not durable, and an `O_SYNC` write that returns
    /// claims they are. The data stays pending either way.
    ///
    /// Its `EIO`, as an `fsync`'s, is `fh`'s report of every discard on
    /// the file it has not reported yet, the one its own publication may
    /// just have raised (a commit refused for an ended grant) among them.
    pub(super) fn flush_sync_write(
        &self,
        ino: Ino,
        fh: Fh,
        cancel: Option<constellation_vfs::CancelToken>,
    ) -> Result<(), Code> {
        let r = self
            .durable_run(ino, cancel, || Ok(()))
            .map_err(|code| match code {
                Code::Intr => Code::Io,
                code => code,
            });
        if r == Err(Code::Io) {
            self.lock_errors_reported(ino, fh);
        }
        // (Or its writes went into a conflict copy while it waited.)
        let r = match r {
            Ok(()) if self.takes_error(ino, fh) => Err(Code::Io),
            r => r,
        };
        r.inspect_err(|code| self.note_left(ino, *code))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handles_are_unique_and_address_their_inode() {
        let h = Handles::default();
        let a = h.open(7, 0, true, false);
        let b = h.open(7, 0, true, false);
        assert_ne!(a, b);
        assert_ne!(a, Fh(0));
        assert_eq!(h.ino(a), Some(7));
        h.close(a);
        assert_eq!(h.ino(a), None);
        assert_eq!(h.ino(b), Some(7));
    }

    /// errseq: each description open at an event reports it once; one
    /// opened after it never does.
    #[test]
    fn an_error_event_is_reported_once_per_description_open_at_the_time() {
        let h = Handles::default();
        let a = h.open(7, 0, true, false);
        let b = h.open(7, 0, true, false);
        let event = 3;
        let c = h.open(7, event, true, false);
        assert!(h.take_error(a, 7, event));
        assert!(!h.take_error(a, 7, event), "reported once");
        assert!(h.take_error(b, 7, event));
        assert!(!h.take_error(c, 7, event), "opened after the event");
        assert!(!h.take_error(Fh(0), 7, event), "no description");
        assert!(h.take_error(c, 7, event + 1), "a newer event");
    }
}
