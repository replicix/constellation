// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

pub mod item;

use crate::{Database, Keyspace, PersistMode};
use item::Item;
use lsm_tree::{AbstractTree, UserKey, UserValue, ValueType};
use std::collections::HashSet;

// CONSTELLATION PATCH (CONSTELLATION-PATCH.md, change 5).
mod slow_commit;
use slow_commit::{Phase, SlowCommit};

/// An atomic write batch
///
/// Allows atomically writing across keyspaces inside the [`Database`].
pub struct WriteBatch {
    pub(crate) data: Vec<Item>,
    db: Database,
    durability: Option<PersistMode>,
}

impl WriteBatch {
    /// Initializes a new write batch.
    ///
    /// This function is called by [`Database::batch`].
    pub(crate) fn new(db: Database) -> Self {
        Self {
            data: Vec::new(),
            db,
            durability: None,
        }
    }

    /// Initializes a new write batch with preallocated capacity.
    ///
    /// ### Note
    ///
    /// "Capacity" refers to the number of batch item slots, not their size in memory.
    #[must_use]
    pub fn with_capacity(db: Database, capacity: usize) -> Self {
        Self {
            data: Vec::with_capacity(capacity),
            db,
            durability: None,
        }
    }

    /// Gets the number of batched items.
    #[must_use]
    pub fn len(&self) -> usize {
        self.data.len()
    }

    /// Returns `true` if there are no batches items (yet).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Sets the durability level.
    #[must_use]
    pub fn durability(mut self, mode: Option<PersistMode>) -> Self {
        self.durability = mode;
        self
    }

    /// Inserts a key-value pair into the batch.
    pub fn insert<K: Into<UserKey>, V: Into<UserValue>>(&mut self, p: &Keyspace, key: K, value: V) {
        self.data
            .push(Item::new(p.clone(), key, value, ValueType::Value));
    }

    /// Removes a key-value pair.
    pub fn remove<K: Into<UserKey>>(&mut self, p: &Keyspace, key: K) {
        self.data
            .push(Item::new(p.clone(), key, vec![], ValueType::Tombstone));
    }

    /// Adds a weak tombstone marker for a key.
    ///
    /// The tombstone marker of this delete operation will vanish when it
    /// collides with its corresponding insertion.
    /// This may cause older versions of the value to be resurrected, so it should
    /// only be used and preferred in scenarios where a key is only ever written once.
    ///
    /// # Experimental
    ///
    /// This function is currently experimental.
    #[doc(hidden)]
    pub fn remove_weak<K: Into<UserKey>>(&mut self, p: &Keyspace, key: K) {
        self.data
            .push(Item::new(p.clone(), key, vec![], ValueType::WeakTombstone));
    }

    /// Commits the batch to the [`Database`] atomically.
    ///
    /// # Errors
    ///
    /// Will return `Err` if an IO error occurs.
    #[allow(clippy::missing_panics_doc)]
    pub fn commit(self) -> crate::Result<()> {
        self.commit_then_backpressure()?.apply();
        Ok(())
    }

    // CONSTELLATION PATCH (CONSTELLATION-PATCH.md, change 9): the commit
    // without its keyspaces' write stall/halt, which the returned
    // [`Backpressure`] applies. A single-writer transaction releases its
    // writer lock in between: the batch is in the journal and the
    // memtables, and published, so the next writer may go; only this one
    // is held back (a halt sleeps until its keyspace's flushes catch up),
    // not every writer of the database behind it.
    #[allow(clippy::missing_panics_doc)]
    pub(crate) fn commit_then_backpressure(mut self) -> crate::Result<Backpressure> {
        if self.is_empty() {
            return Ok(Backpressure::none());
        }

        log::trace!("batch: Acquiring journal writer");
        // CONSTELLATION PATCH (CONSTELLATION-PATCH.md, change 5).
        let mut timing = SlowCommit::start();
        let items = self.data.len();
        // CONSTELLATION PATCH (CONSTELLATION-PATCH.md, change 15): the sync of a
        // commit counts as any other; its lock comes before the writer's.
        let mut sync = match self.durability {
            Some(PersistMode::SyncAll | PersistMode::SyncData) => {
                Some(self.db.supervisor.journal.lock_sync()?)
            }
            _ => None,
        };
        let mut journal_writer = self.db.supervisor.journal.get_writer()?;
        timing.mark(Phase::JournalLock);

        // IMPORTANT: Check the poisoned flag after getting journal mutex, otherwise TOCTOU
        if self.db.is_poisoned.is_poisoned() {
            return Err(crate::Error::Poisoned);
        }

        let batch_seqno = self.db.supervisor.seqno.next();

        journal_writer
            .write_batch(self.data.iter(), self.data.len(), batch_seqno)
            .inspect_err(|e| {
                log::error!(
                    "persist failed, which is a FATAL, and possibly hardware-related, failure: {e:?}",
                );
                self.db.is_poisoned.poison(e);
            })?;

        timing.mark(Phase::JournalWrite);
        if let Some(mode) = self.durability {
            match &mut sync {
                Some(sync) => self
                    .db
                    .supervisor
                    .journal
                    .sync_writer(sync, &mut journal_writer),
                None => journal_writer.persist(mode),
            }
            .inspect_err(|e| {
                log::error!(
                    "persist failed, which is a FATAL, and possibly hardware-related, failure: {e:?}",
                );
                self.db.is_poisoned.poison(e);
            })?;
        }
        drop(sync);

        // TODO: maybe we can use a stack alloc hashset/vec here, such as smallset
        #[expect(clippy::mutable_key_type)]
        let mut keyspaces_with_possible_stall = HashSet::new();

        timing.mark(Phase::Persist);
        #[expect(clippy::expect_used)]
        let keyspaces = self
            .db
            .supervisor
            .keyspaces
            .read()
            .expect("lock is poisoned");
        timing.mark(Phase::KeyspacesLock);

        let mut batch_size = 0u64;

        log::trace!("Applying batch (size={}) to memtable(s)", self.data.len());

        for item in std::mem::take(&mut self.data) {
            // TODO: need a better, generic write op
            let (item_size, _) = match item.value_type {
                ValueType::Value => item.keyspace.tree.insert(item.key, item.value, batch_seqno),
                ValueType::Tombstone => item.keyspace.tree.remove(item.key, batch_seqno),
                ValueType::WeakTombstone => item.keyspace.tree.remove_weak(item.key, batch_seqno),
                ValueType::Indirection => unreachable!(),
            };

            batch_size += item_size;

            // IMPORTANT: Clone the handle, because we don't want to keep the keyspaces lock open
            keyspaces_with_possible_stall.insert(item.keyspace.clone());
        }

        timing.mark(Phase::Memtables);
        self.db.supervisor.snapshot_tracker.publish(batch_seqno);

        drop(journal_writer);

        log::trace!("batch: Freed journal writer");

        drop(keyspaces);

        // IMPORTANT: Add batch size to current write buffer size
        // Otherwise write buffer growth is unbounded when using batches
        self.db.supervisor.write_buffer_size.allocate(batch_size);

        Ok(Backpressure {
            keyspaces: keyspaces_with_possible_stall,
            timing: Some(timing),
            items,
        })
    }
}

/// CONSTELLATION PATCH (CONSTELLATION-PATCH.md, change 9): what is left of
/// a committed batch: its keyspaces' memtable rotation check and write
/// stall/halt, and its slow-commit report.
#[must_use]
pub(crate) struct Backpressure {
    keyspaces: HashSet<Keyspace>,
    timing: Option<SlowCommit>,
    items: usize,
}

impl Backpressure {
    fn none() -> Self {
        Self {
            keyspaces: HashSet::new(),
            timing: None,
            items: 0,
        }
    }

    /// Check each affected keyspace for write stall/halt (and a memtable
    /// rotation), then report a slow commit.
    pub(crate) fn apply(self) {
        for keyspace in &self.keyspaces {
            let memtable_size = keyspace.tree.active_memtable().size();
            keyspace.check_memtable_rotate(memtable_size);
            keyspace.local_backpressure();
        }
        if let Some(mut timing) = self.timing {
            timing.mark(Phase::Backpressure);
            timing.report(self.items);
        }
    }
}
