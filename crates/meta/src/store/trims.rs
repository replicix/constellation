//! ADR-88: which outcomes this store has dropped, or never had.
//!
//! A rid without an outcome either never ran, or ran and its outcome was
//! trimmed ([`Meta::prune_completed`]). A replay of the first must run, a
//! replay of the second must not. A requester pins the rids it may still
//! replay, so no outcome of theirs is trimmed; what is here tells the two
//! apart where a floor was published without those pins (by a version before
//! them).
//!
//! The mark of a requester incarnation is the highest seq whose outcome this
//! store trimmed, moved in the transaction that trims it. A pinned rid below
//! it keeps its outcome, so the mark counts only for a rid the floor kills. A
//! store loaded from a commit, or written before the mark, does not know what
//! was trimmed before it: any dead rid may have been.

use crate::error::MetaError;
use crate::rid::Rid;
use crate::store::{kv_get_tx, kv_get_u64, kv_set_tx, Meta};
use fjall::{Readable, SingleWriterTxKeyspace, SingleWriterWriteTx};
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;

/// What the store knows of the trims before it: [`KNOWN`] or [`UNKNOWN`].
const KV_TRIMS: &str = "trims";
const KNOWN: &str = "known";
const UNKNOWN: &str = "unknown";
const MARK_PREFIX: &str = "trim_mark:";

fn mark_key(node: u64, incarnation: u32) -> String {
    format!("{MARK_PREFIX}{node:016x}:{incarnation:08x}")
}

/// The highest seq a prune's batch trimmed, by requester incarnation.
#[derive(Default)]
pub(crate) struct Trimmed(BTreeMap<(u64, u32), u64>);

impl Trimmed {
    pub(crate) fn note(&mut self, completed_key: &[u8]) {
        if let Some(rid) = Rid::from_key(completed_key) {
            let top = self.0.entry((rid.node, rid.incarnation)).or_default();
            *top = rid.seq.max(*top);
        }
    }

    /// Moves the marks, in the transaction that removes the rows.
    pub(crate) fn write_tx(
        self,
        tx: &mut SingleWriterWriteTx,
        local: &SingleWriterTxKeyspace,
    ) -> Result<(), MetaError> {
        for ((node, incarnation), seq) in self.0 {
            raise_mark_tx(tx, local, &mark_key(node, incarnation), seq)?;
        }
        Ok(())
    }
}

fn raise_mark_tx(
    tx: &mut SingleWriterWriteTx,
    local: &SingleWriterTxKeyspace,
    key: &str,
    seq: u64,
) -> Result<(), MetaError> {
    if kv_get_u64(&*tx, local, key)?.is_none_or(|old| old < seq) {
        kv_set_tx(tx, local, key, &seq.to_string());
    }
    Ok(())
}

impl Meta {
    /// Reads what this store knows, at open. A store without the entry is new
    /// (it has applied and recorded nothing) or from a version before it.
    pub(crate) fn init_trims(&self) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        let known = match kv_get_tx(&tx, &self.local, KV_TRIMS)? {
            Some(v) => v == KNOWN,
            None => {
                let new = self.applied_seq_at(&tx)? == 0
                    && tx.iter(&self.completed).next().is_none()
                    && tx.iter(&self.ns).next().is_none();
                let value = if new { KNOWN } else { UNKNOWN };
                kv_set_tx(&mut tx, &self.local, KV_TRIMS, value);
                tx.commit()?;
                new
            }
        };
        self.trims_unknown.store(!known, Ordering::Release);
        Ok(())
    }

    /// The namespace of this store comes from a commit: the outcomes before
    /// it are not here, and nothing says which there were.
    pub(crate) fn forget_trims_tx(&self, tx: &mut SingleWriterWriteTx) {
        kv_set_tx(tx, &self.local, KV_TRIMS, UNKNOWN);
        self.trims_unknown.store(true, Ordering::Release);
    }

    /// A rebuild adopts the position of `side`: what `side` does not know of
    /// the outcomes up to there, this store does not know either.
    pub(crate) fn carry_trims_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        side_snap: &impl Readable,
        side: &Meta,
    ) -> Result<(), MetaError> {
        if side.trims_unknown.load(Ordering::Acquire) {
            self.forget_trims_tx(tx);
        }
        for guard in side_snap.prefix(&side.local, MARK_PREFIX.as_bytes()) {
            let (k, _) = guard.into_inner()?;
            let key =
                std::str::from_utf8(&k).map_err(|_| MetaError::Invalid("trim mark key".into()))?;
            if let Some(seq) = kv_get_u64(side_snap, &side.local, key)? {
                raise_mark_tx(tx, &self.local, key, seq)?;
            }
        }
        Ok(())
    }

    /// Whether `rid` has no outcome here because it may have been trimmed: a
    /// floor killed the rid, and this store trimmed outcomes of its requester
    /// up to it or does not know what was trimmed. Such a rid may have run.
    ///
    /// # Errors
    /// A read error is no answer: the caller must not run the rid.
    pub fn outcome_trimmed(&self, rid: Rid) -> Result<bool, MetaError> {
        if !self.trims_unknown.load(Ordering::Acquire) {
            let mark = {
                let r = self.db.read_tx();
                kv_get_u64(&r, &self.local, &mark_key(rid.node, rid.incarnation))?
            };
            if mark.is_none_or(|mark| mark < rid.seq) {
                return Ok(false);
            }
        }
        Ok(self.rid_is_dead(rid)?
            && self.recent_outcome(rid).is_none()
            && self.completed_outcome(rid)?.is_none())
    }
}
