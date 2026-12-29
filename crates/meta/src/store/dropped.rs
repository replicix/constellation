//! The writer's side of `repair drop-held`.
//!
//! An operator drops a held write whose content the dropper cannot find. The writer
//! may be away and still have it. When it is back, its log names the write
//! (`LogRecord::DropHeld`). From then on the write must not run again: the file may
//! have other content by now, or another file its name. But the writer's store is
//! the only place that names the content. So the write goes into the replay queue as
//! refused, and the drain makes the usual conflict copy, once the log refused its rid.
//!
//! The writer can hold the write in several places: its queue, its stream, a member
//! copy, a row that it streamed. [`keep_tx`] is asked at each, and keeps one entry for
//! all of them.
//!
//! The rows that a drop rolls back and that do not name the lost content are the
//! dropper's to run again.

use super::held::names_any;
use super::inbox::{completed_outcome_tx, CompletedOutcome};
use super::{member, misc, spec, Meta};
use crate::error::MetaError;
use crate::mutate::MutateOp;
use crate::record::LogRecord;
use crate::rid::Rid;
use constellation_fs_core::Ino;
use fjall::{Readable, SingleWriterWriteTx};
use replicix_chunkfmt::ChunkHash;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

const PREFIX: &[u8] = b"dropped_rid/";

fn key(rid: Rid) -> Vec<u8> {
    [PREFIX, &rid.to_key()[..]].concat()
}

/// The `local` row of a rid that a drop in the log rolled back. Never forgotten, as
/// the retired identities are not.
#[derive(Serialize, Deserialize)]
struct DroppedRid {
    ino: Ino,
    /// What the dropper gave up of `ino`.
    lost: BTreeSet<ChunkHash>,
    /// The entry for this node's own copy was queued.
    kept: bool,
}

/// `records` are in the log, or committed: keep which writes their drops took back.
/// What waits in the queue to run again is refused at once.
pub(crate) fn note_drops_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    records: &[LogRecord],
) -> Result<(), MetaError> {
    let mut any = false;
    for rec in records {
        let LogRecord::DropHeld {
            ino,
            chunks,
            rolled_back,
            queued,
            ..
        } = rec
        else {
            continue;
        };
        any = true;
        let rolled_back = rolled_back.iter().filter_map(|(_, rid)| *rid);
        for rid in rolled_back.chain(queued.iter().copied()) {
            if tx.get(&meta.local, key(rid))?.is_none() {
                let row = DroppedRid {
                    ino: *ino,
                    lost: chunks.iter().copied().collect(),
                    kept: false,
                };
                tx.insert(&meta.local, key(rid), postcard::to_allocvec(&row)?);
            }
        }
    }
    if any {
        keep_what_is_held_tx(tx, meta)?;
    }
    Ok(())
}

/// The same for the drops in a log that `side` was rebuilt from.
pub(crate) fn adopt_drops_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    side_snap: &impl Readable,
    side: &Meta,
) -> Result<(), MetaError> {
    for guard in side_snap.prefix(&side.local, PREFIX) {
        let (k, v) = guard.into_inner()?;
        if tx.get(&meta.local, &k)?.is_none() {
            tx.insert(&meta.local, k.to_vec(), v.to_vec());
        }
    }
    keep_what_is_held_tx(tx, meta)
}

/// [`keep_tx`] for the queue, the member copies, and what a holder streamed back to
/// this node.
pub(crate) fn keep_what_is_held_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
) -> Result<(), MetaError> {
    if tx.prefix(&meta.local, PREFIX).next().is_none() {
        return Ok(());
    }
    for queued in spec::read_queue(&*tx, meta)? {
        if queued.refused.is_none() && !queued.is_await_retry() && queued.source.is_none() {
            keep_tx(tx, meta, Some(queued.queue_seq), queued.rid, &queued.op)?;
        }
    }
    for row in member::rows_with_records(&*tx, meta)? {
        let rid = row.rid.or_else(|| spec::completed_rid(&row.tx.records));
        let op = row.op.or_else(|| spec::derive_replay_op(&row.tx.records));
        if let (Some(rid), Some(op)) = (rid, op) {
            keep_tx(tx, meta, None, rid, &op)?;
        }
    }
    for (origin, rid, op) in spec::own_streamed(&*tx, meta)? {
        keep_tx(tx, meta, Some(origin), rid, &op)?;
    }
    Ok(())
}

/// Whether `op`, a change `rid` of this node that leaves the place where it was held,
/// is a write whose content a drop in the log gave up. Then its refused entry is in
/// the queue, or its copy was made: the caller must not let it run again.
/// `at`: its place in the queue, if it has one.
pub(crate) fn keep_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    at: Option<u64>,
    rid: Rid,
    op: &MutateOp,
) -> Result<bool, MetaError> {
    if !matches!(op, MutateOp::SetManifest { .. } | MutateOp::Publish { .. }) {
        return Ok(false);
    }
    let Some(v) = tx.get(&meta.local, key(rid))? else {
        return Ok(false);
    };
    let mut dropped: DroppedRid = crate::record::from_bytes_exact(&v)?;
    let Some(manifest) = op
        .manifests()
        .find(|named| named.ino == dropped.ino && names_any(named.manifest, &dropped.lost))
        .map(|named| named.manifest.to_vec())
    else {
        return Ok(false);
    };
    // (The dropper's own writes are refused by the drop itself.)
    if rid.node != super::prefix_of(&*tx, &meta.local)? || meta.drop_plan_names_rid(rid) {
        return Ok(false);
    }
    if dropped.kept {
        return Ok(true);
    }
    // (A successor had the write, and it is in the log.)
    let outcome = completed_outcome_tx(&*tx, meta, rid)?;
    if matches!(outcome, Some(CompletedOutcome::Executed { position: 0 })) {
        return Ok(false);
    }
    let ino = dropped.ino;
    let mut lost = dropped.lost.clone();
    lost.extend(misc::pending_for_ino_tx(&*tx, meta, ino)?);
    dropped.kept = true;
    tx.insert(&meta.local, key(rid), postcard::to_allocvec(&dropped)?);
    if spec::read_queue(&*tx, meta)?
        .iter()
        .any(|queued| queued.rid == rid && queued.refused.is_some())
    {
        return Ok(true);
    }
    let at = match at {
        Some(at) => at,
        None => spec::next_spec_seq_tx(tx, &meta.local)?,
    };
    let refusal = spec::Refusal {
        reason: format!("dropped by `constellation repair drop-held {ino}` on another node"),
        ts_unix: constellation_fs_core::types::now_ns() / 1_000_000_000,
    };
    spec::refuse_queued_tx(tx, meta, at, rid, op.clone(), refusal, true)?;
    let given_up = spec::GivenUp {
        manifest,
        lost: lost.into_iter().collect(),
    };
    spec::put_given_up_tx(tx, meta, at, &given_up)?;
    Ok(true)
}
