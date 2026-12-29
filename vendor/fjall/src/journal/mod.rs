// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

pub mod batch_reader;
pub mod entry;
pub mod error;
pub mod manager;
pub mod reader;
mod recovery;
// CONSTELLATION PATCH (CONSTELLATION-PATCH.md, change 7).
pub mod rotation;
pub mod writer;

#[cfg(test)]
mod flush_sync_test;
#[cfg(test)]
mod rotation_test;
#[cfg(test)]
mod test;

use self::writer::PersistMode;
use crate::file::fsync_directory;
use batch_reader::JournalBatchReader;
use lsm_tree::{CompressionType, SeqNo};
use reader::JournalReader;
use recovery::{recover_journals, RecoveryResult};
use std::{
    path::{Path, PathBuf},
    sync::{Mutex, MutexGuard},
};
use writer::Writer;

/// # The store's locks, in the order they are taken
///
/// CONSTELLATION PATCH (CONSTELLATION-PATCH.md, change 15). A thread takes
/// a lock only below every one it holds:
///
/// 1. `single_writer_lock` (a single-writer write transaction);
/// 2. `Journal::rotation` (one rotation at a time);
/// 3. `Journal::syncing` (one syncing persist at a time);
/// 4. `Journal::writer` (every commit, memtable rotation, clear, ingestion);
/// 5. `journal_manager` (rotation, maintenance);
/// 6. `keyspaces` (a commit reads it, a rotation and a keyspace's creation
///    write it; its holders never take the writer);
/// 7. a tree's flush lock (a flush, an ingestion's end, the creation of a
///    keyspace in the meta tree). A flush worker holds nothing above it, so
///    its journal sync comes before it;
/// 8. a tree's `major_compaction_lock`, then its `compaction_state` (a
///    flush's and an ingestion's registration, a clear, a compaction), then
///    its version history lock;
/// 9. leaves, held around nothing else of these: `gc_lock`, a `Seal`'s
///    fields, `thread_handles`, the poison and optimistic-oracle locks.
///
/// Waits: a syncing persist and a recovery wait for a `Seal`, whose owner (a
/// rotation, after it released 4 to 6) needs none of these to complete it.
pub struct Journal {
    writer: Mutex<Writer>,
    /// CONSTELLATION PATCH (CONSTELLATION-PATCH.md, change 7): held by a
    /// rotation from the next file's creation to the swap.
    rotation: Mutex<()>,
    /// CONSTELLATION PATCH (CONSTELLATION-PATCH.md, change 15): held by a
    /// syncing persist around its sync, and by a commit only if it syncs.
    syncing: Mutex<SyncState>,
    /// Called after every persist's successful sync (a test's model of what
    /// is on disk).
    on_sync: std::sync::OnceLock<Box<dyn Fn() + Send + Sync>>,
}

/// What the syncs of [`Journal::persist_with`] have established.
#[derive(Default)]
pub(crate) struct SyncState {
    /// Every batch up to this seqno is on disk.
    through: Option<SeqNo>,
    /// A sync failed. The kernel reports a failed write-back once, so a
    /// later sync that succeeds proves nothing: no persist succeeds again.
    failed: bool,
}

impl std::fmt::Debug for Journal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}",
            self.path()
                .map(|p| p.display().to_string())
                .unwrap_or_else(|_| String::from("<failed to read path>"))
        )
    }
}

impl Drop for Journal {
    fn drop(&mut self) {
        log::trace!("Dropping journal, trying to flush");

        match self.persist(PersistMode::SyncAll) {
            Ok(()) => {
                log::trace!("Flushed journal successfully");
            }
            Err(e) => {
                log::error!("Flush error on drop: {e:?}");
            }
        }

        #[cfg(feature = "__internal_whitebox")]
        crate::drop::decrement_drop_counter();
    }
}

impl Journal {
    pub fn with_compression(self, comp: CompressionType, threshold: usize) -> Self {
        {
            let mut writer = self.writer.lock().expect("lock is poisoned");
            writer.set_compression(comp, threshold);
        }
        self
    }

    fn from_file<P: AsRef<Path>>(path: P) -> crate::Result<Self> {
        Ok(Self {
            writer: Mutex::new(Writer::from_file(path)?),
            rotation: Mutex::default(),
            syncing: Mutex::default(),
            on_sync: std::sync::OnceLock::new(),
        })
    }

    pub fn create_new<P: AsRef<Path>>(path: P) -> crate::Result<Self> {
        let path = path.as_ref();
        log::trace!("Creating new journal at {}", path.display());

        let folder = path.parent().expect("parent should exist");

        std::fs::create_dir_all(folder).inspect_err(|e| {
            log::error!(
                "Failed to create journal folder at {}: {e:?}",
                path.display(),
            );
        })?;

        let writer = Writer::create_new(path)?;

        // IMPORTANT: fsync folder on Unix
        fsync_directory(folder)?;

        #[cfg(feature = "__internal_whitebox")]
        crate::drop::increment_drop_counter();

        Ok(Self {
            writer: Mutex::new(writer),
            rotation: Mutex::default(),
            syncing: Mutex::default(),
            on_sync: std::sync::OnceLock::new(),
        })
    }

    /// Hands out write access to the journal.
    ///
    /// # Errors
    ///
    /// Returns an error if the journal writer is poisoned.
    pub(crate) fn get_writer(&self) -> crate::Result<MutexGuard<'_, Writer>> {
        self.writer.lock().map_err(|_| crate::Error::Poisoned)
    }

    /// CONSTELLATION PATCH (CONSTELLATION-PATCH.md, change 7): the
    /// rotation lock (it guards no data: a poisoned one is taken).
    pub(crate) fn lock_rotation(&self) -> MutexGuard<'_, ()> {
        self.rotation
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// CONSTELLATION PATCH (CONSTELLATION-PATCH.md, change 7): waits for
    /// the syncs of the journals sealed so far.
    pub(crate) fn wait_for_sealed(&self) -> crate::Result<()> {
        let seal = self.get_writer()?.pending_seal();
        seal.map_or(Ok(()), |seal| seal.wait().map_err(Into::into))
    }

    pub fn path(&self) -> crate::Result<PathBuf> {
        Ok(self.get_writer()?.path.clone())
    }

    pub fn get_reader(&self) -> crate::Result<JournalBatchReader> {
        let raw_reader = JournalReader::new(self.path()?)?;
        Ok(JournalBatchReader::new(raw_reader))
    }

    /// Persists the journal.
    ///
    /// CONSTELLATION PATCH (CONSTELLATION-PATCH.md, change 4): the buffer
    /// is flushed under the writer lock, but the file is synced through a
    /// duplicate of its descriptor after the lock is released. Upstream
    /// held the lock across the `fsync`, and every commit takes it, so one
    /// thread's sync stalled every writer of the database for as long as
    /// the disk took (seconds on a busy one).
    pub fn persist(&self, mode: PersistMode) -> crate::Result<()> {
        self.persist_with(mode, || {})
    }

    /// [`Self::persist`], calling `at_lock` with the journal writer's lock
    /// held, right before the buffer is flushed: every batch whose commit
    /// returned before `at_lock` runs is covered by this persist.
    ///
    /// CONSTELLATION PATCH (CONSTELLATION-PATCH.md, change 8): a caller
    /// that shares one persist among several (Constellation's `Meta::sync`)
    /// admits a request to it up to that point, not only up to the call.
    pub fn persist_with(&self, mode: PersistMode, at_lock: impl FnOnce()) -> crate::Result<()> {
        if mode == PersistMode::Buffer {
            let mut writer = self.get_writer()?;
            at_lock();
            writer.flush_for_sync(mode)?;
            return Ok(());
        }
        let state = self.lock_sync()?;
        self.sync_locked(state, mode, at_lock)
    }

    /// Returns once every batch up to `seqno` is on disk, syncing only if
    /// that is not yet so. A flush calls this with the highest seqno of the
    /// memtables it is about to write: a table is durable, so the journal's
    /// half of the same transactions, in other keyspaces, must be first.
    ///
    /// CONSTELLATION PATCH (CONSTELLATION-PATCH.md, change 15).
    pub(crate) fn sync_through(&self, seqno: Option<SeqNo>) -> crate::Result<()> {
        #[cfg(test)]
        rotation::test_hooks::at_flush_sync(&self.path()?);
        let state = self.lock_sync()?;
        if seqno.is_none_or(|seqno| state.through.is_some_and(|through| seqno <= through)) {
            return Ok(());
        }
        self.sync_locked(state, PersistMode::SyncAll, || {})
    }

    /// The sync lock. A clear, an ingestion or a commit that syncs takes it
    /// before the writer's and syncs with [`Self::sync_writer`].
    pub(crate) fn lock_sync(&self) -> crate::Result<MutexGuard<'_, SyncState>> {
        let state = self.syncing.lock().map_err(|_| crate::Error::Poisoned)?;
        if state.failed {
            return Err(crate::Error::Poisoned);
        }
        Ok(state)
    }

    /// The sync of a clear, an ingestion or a commit, which holds the writer:
    /// it counts as any other (nothing succeeds after a failed one).
    ///
    /// CONSTELLATION PATCH (CONSTELLATION-PATCH.md, change 15).
    pub(crate) fn sync_writer(
        &self,
        state: &mut SyncState,
        writer: &mut Writer,
    ) -> std::io::Result<()> {
        let synced = writer.persist(PersistMode::SyncAll);
        #[cfg(test)]
        let synced = synced.and_then(|()| rotation::test_hooks::sync_result(&writer.path));
        synced.inspect_err(|_| state.failed = true)?;
        state.through = state.through.max(writer.last_seqno());
        if let Some(hook) = self.on_sync.get() {
            hook();
        }
        Ok(())
    }

    fn sync_locked(
        &self,
        mut state: MutexGuard<'_, SyncState>,
        mode: PersistMode,
        at_lock: impl FnOnce(),
    ) -> crate::Result<()> {
        let (target, last) = {
            let mut writer = self.get_writer()?;
            at_lock();
            let target = writer.flush_for_sync(mode).inspect_err(|_| state.failed = true)?;
            (target, writer.last_seqno())
        };
        let Some((file, path, seal)) = target else {
            return Ok(());
        };
        let synced = if mode == PersistMode::SyncData {
            file.sync_data()
        } else {
            file.sync_all()
        };
        #[cfg(test)]
        let synced = synced.and_then(|()| rotation::test_hooks::sync_result(&path));
        #[cfg(test)]
        rotation::test_hooks::at_synced(&path);
        // CONSTELLATION PATCH (change 7): writes before a rotation are in
        // the sealed journal, whose sync runs outside the writer lock.
        let synced = synced.and_then(|()| seal.map_or(Ok(()), |seal| seal.wait()));
        // A rotation since the descriptor was taken syncs this same open
        // file, and the kernel tells one of the two of a failed write-back:
        // its outcome is this persist's too.
        let synced = synced.map_err(crate::Error::from);
        if let Err(e) = synced.and_then(|()| self.wait_for_sealed()) {
            log::error!("Failed to sync journal file at {}: {e:?}", path.display());
            state.failed = true;
            return Err(e);
        }
        state.through = state.through.max(last);
        drop(state);
        rotation::after_sync(&path);
        if let Some(hook) = self.on_sync.get() {
            hook();
        }
        Ok(())
    }

    /// CONSTELLATION PATCH (CONSTELLATION-PATCH.md, change 15): sets the
    /// hook called after every persist's successful sync; the first one set
    /// stays.
    pub(crate) fn set_sync_hook(&self, hook: Box<dyn Fn() + Send + Sync>) {
        let _ = self.on_sync.set(hook);
    }

    pub fn recover<P: AsRef<Path>>(
        path: P,
        compression: CompressionType,
        compression_threshold: usize,
    ) -> crate::Result<RecoveryResult> {
        recover_journals(path, compression, compression_threshold)
    }
}
