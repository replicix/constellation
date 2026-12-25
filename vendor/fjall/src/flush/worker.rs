// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::{
    flush::Task, snapshot_tracker::SnapshotTracker, stats::Stats,
    write_buffer_manager::WriteBufferManager,
};
use lsm_tree::AbstractTree;

/// Runs flush logic.
pub fn run(
    task: &Task,
    write_buffer_manager: &WriteBufferManager,
    snapshot_tracker: &SnapshotTracker,
    _stats: &Stats,
    // CONSTELLATION PATCH (CONSTELLATION-PATCH.md, change 15).
    sync_journal: impl Fn(Option<lsm_tree::SeqNo>) -> crate::Result<()>,
) -> crate::Result<()> {
    log::debug!("Flushing keyspace {:?}", task.keyspace.name);

    let gc_watermark = snapshot_tracker.get_seqno_safe_to_gc();

    // CONSTELLATION PATCH (CONSTELLATION-PATCH.md, change 15): the journal
    // goes to disk before any table is written, and without the flush lock,
    // which an ingestion takes under the journal writer. Only what the sync
    // covers is flushed: a memtable sealed after this has its own task.
    let highest_seqno = task.keyspace.tree.sealed_highest_seqno();
    sync_journal(highest_seqno).inspect_err(|e| {
        log::error!("Flush skipped, the journal sync failed: {e:?}");
    })?;

    let flush_lock = task.keyspace.tree.get_flush_lock();

    let flushed =
        task.keyspace
            .tree
            .flush_up_to(&flush_lock, gc_watermark, highest_seqno.unwrap_or(0));

    match flushed.inspect_err(|e| {
        log::error!("Flush error: {e:?}");
    })? {
        Some(flushed_bytes) => {
            write_buffer_manager.free(flushed_bytes);

            log::debug!("Flush completed");
        }
        None => {
            log::trace!("Flush did not return a table");
        }
    }

    Ok(())
}
