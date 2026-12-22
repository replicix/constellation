//! ADR-88 (DF0): the requesters' floors and pins, as a replica knows them.
//!
//! Two views of one fact (which rids of an incarnation are dead):
//! - the **logged** floor, `LogRecord::RequesterFloor` applied into the
//!   node-local `local` keyspace like an inbox watermark. Every replica has
//!   it, it survives a restart and a re-bootstrap, and it is what the
//!   retention of `completed` rows reads;
//! - the **seen** floor, in memory: the latest a forward of the requester
//!   carried here. The executor of a forward reads it to discard a dead
//!   copy, and the holder's `recent` outcomes are dropped by it.
//!
//! A replica merges what it hears ([`FloorPins::merge`]): a rid some floor
//! killed is never live again here, so a client's retry by rid (which pins
//! the rid again at its requester) dedups to the rid's row or is discarded
//! and ends in doubt again; a journal replay is fenced by no floor.

use crate::error::MetaError;
use crate::floor::FloorPins;
use crate::record::LogRecord;
use crate::rid::Rid;
use crate::store::{journal, kv_get_tx, kv_set_tx, Meta};
use fjall::{Readable, SingleWriterWriteTx};

const PREFIX: &str = "req_floor:";

fn key(node: u64, incarnation: u32) -> String {
    format!("{PREFIX}{node:016x}:{incarnation:08x}")
}

/// A namespace rebuild adopts the rebuilt log's applied position
/// (`Meta::replace_ns_from_rebuilt`), so the `RequesterFloor` rows below it
/// are never applied here: the floors the rebuilt replica holds (applied from
/// those rows) are merged into this store's. A floor missing here would let a
/// rid this node's prune dropped, by a floor of the log, be run again.
pub(crate) fn carry_floors_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    side_snap: &impl Readable,
    side: &Meta,
) -> Result<(), MetaError> {
    for guard in side_snap.prefix(&side.local, PREFIX.as_bytes()) {
        let (k, v) = guard.into_inner()?;
        let k = std::str::from_utf8(&k)
            .map_err(|_| MetaError::Invalid("requester floor key".into()))?;
        let fp = std::str::from_utf8(&v)
            .ok()
            .and_then(FloorPins::decode)
            .ok_or_else(|| MetaError::Invalid("requester floor row".into()))?;
        let merged = match get_tx(&*tx, &meta.local, k)? {
            Some(old) => old.merge(&fp),
            None => fp,
        };
        kv_set_tx(tx, &meta.local, k, &merged.encode());
    }
    Ok(())
}

/// Merges `fp` into the logged floor of `(node, incarnation)`: what either
/// killed stays dead ([`FloorPins::merge`]).
pub(crate) fn set_requester_floor_tx(
    tx: &mut SingleWriterWriteTx,
    local: &fjall::SingleWriterTxKeyspace,
    node: u64,
    incarnation: u32,
    fp: &FloorPins,
) -> Result<(), MetaError> {
    let k = key(node, incarnation);
    let merged = match get_tx(&*tx, local, &k)? {
        Some(old) => {
            let merged = old.merge(fp);
            if merged == old {
                return Ok(());
            }
            merged
        }
        None => fp.clone(),
    };
    kv_set_tx(tx, local, &k, &merged.encode());
    Ok(())
}

pub(crate) fn get_tx(
    r: &impl Readable,
    local: &fjall::SingleWriterTxKeyspace,
    k: &str,
) -> Result<Option<FloorPins>, MetaError> {
    let Some(v) = kv_get_tx(r, local, k)? else {
        return Ok(None);
    };
    FloorPins::decode(&v)
        .map(Some)
        .ok_or_else(|| MetaError::Invalid("requester floor row".into()))
}

/// The logged floors one pass over `completed` has read, by requester
/// incarnation (a prune looks at many rows of few requesters).
#[derive(Default)]
pub(crate) struct FloorCache(std::collections::HashMap<(u64, u32), Option<FloorPins>>);

impl FloorCache {
    pub(crate) fn get(
        &mut self,
        r: &impl Readable,
        local: &fjall::SingleWriterTxKeyspace,
        node: u64,
        incarnation: u32,
    ) -> Result<Option<&FloorPins>, MetaError> {
        use std::collections::hash_map::Entry;
        let slot = match self.0.entry((node, incarnation)) {
            Entry::Occupied(e) => e.into_mut(),
            Entry::Vacant(e) => e.insert(get_tx(r, local, &key(node, incarnation))?),
        };
        Ok(slot.as_ref())
    }
}

impl Meta {
    /// The floor of `(node, incarnation)` the log carries, if any.
    pub fn requester_floor(
        &self,
        node: u64,
        incarnation: u32,
    ) -> Result<Option<FloorPins>, MetaError> {
        #[cfg(any(test, feature = "test-util"))]
        self.take_floor_read_fault()?;
        let r = self.db.read_tx();
        get_tx(&r, &self.local, &key(node, incarnation))
    }

    /// Journals `fp` as `RequesterFloor` for `(node, incarnation)` and
    /// applies it here, in one transaction (as `journal_inbox_ack`). The
    /// caller sets the row's class.
    pub fn journal_requester_floor(
        &self,
        node: u64,
        incarnation: u32,
        fp: &FloorPins,
    ) -> Result<(), MetaError> {
        let record = LogRecord::RequesterFloor {
            node,
            incarnation,
            floor: fp.floor,
            pins: fp.pins.clone(),
        };
        let mut tx = self.db.write_tx();
        let local = self.begin_local(&tx)?;
        let seq = journal::next_seq_tx(&mut tx, &self.local)?;
        tx.insert(
            &self.journal_ks,
            journal::seq_key(seq),
            record.to_postcard()?,
        );
        set_requester_floor_tx(&mut tx, &self.local, node, incarnation, fp)?;
        self.finish_local(&mut tx, local)?;
        tx.commit()?;
        Ok(())
    }

    /// Notes the floor a forward of `(node, incarnation)` carried: merged
    /// into the seen floor, and the holder's `recent` outcomes it kills are
    /// dropped (a requester that has decided a rid retries it no more; a
    /// retry that pins it again does not make it live).
    pub fn note_requester_floor(&self, node: u64, incarnation: u32, fp: FloorPins) {
        let known = {
            let mut seen = self.floors.lock().unwrap_or_else(|e| e.into_inner());
            let merged = match seen.get(&(node, incarnation)) {
                Some(old) => old.merge(&fp),
                None => fp,
            };
            seen.insert((node, incarnation), merged.clone());
            merged
        };
        self.forget_dead_recent(node, incarnation, &known);
    }

    /// The floor of `(node, incarnation)` as last seen on a forward here.
    pub fn seen_requester_floor(&self, node: u64, incarnation: u32) -> Option<FloorPins> {
        self.floors
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(node, incarnation))
            .cloned()
    }

    /// Whether `rid` is dead by what this replica knows of its requester's
    /// floor (seen on a forward, or in the log): at or below the floor and
    /// not pinned.
    ///
    /// # Errors
    /// A read error of the logged floor is no answer: the seen floor did not
    /// kill the rid, and the logged one (a prune may have dropped the rid's
    /// row by it, and a restart forgot the seen one) cannot be read, so
    /// "live" would run a pruned rid a second time. A caller holds the copy.
    pub fn rid_is_dead(&self, rid: Rid) -> Result<bool, MetaError> {
        if self
            .seen_requester_floor(rid.node, rid.incarnation)
            .is_some_and(|f| f.kills_rid(rid))
        {
            return Ok(true);
        }
        Ok(self
            .requester_floor(rid.node, rid.incarnation)?
            .is_some_and(|f| f.kills_rid(rid)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::LogRecord;
    use crate::store::MAX_RECENT_PER_INCARNATION;

    fn rid(node: u64, seq: u64) -> Rid {
        Rid {
            node,
            incarnation: 1,
            seq,
        }
    }

    fn put(meta: &Meta, rid: Rid, position: u64, recorded_at: i64) {
        let mut tx = meta.db.write_tx();
        tx.insert(
            &meta.completed,
            rid.to_key(),
            Meta::encode_completed_row(position, recorded_at, &meta.local),
        );
        tx.commit().unwrap();
    }

    fn has(meta: &Meta, rid: Rid) -> bool {
        meta.completed_position(rid).unwrap().is_some()
    }

    /// D11 (ADR-88, DF0): an outcome row is dropped only when the retention
    /// has passed *and* its rid is dead by the requester's logged floor (at
    /// or below it, not pinned). A row above the floor, a pinned one, one of
    /// a requester that published no floor, and one of this node's own
    /// unshipped journal all stay, however old. Fails on the parent, which
    /// dropped every row past the retention by age alone.
    #[test]
    fn prune_completed_drops_only_dead_rids_past_the_retention() {
        let meta = Meta::open_in_memory().unwrap();
        let (now, retention) = (10_000_000i64, 1_000i64);
        let old = now - retention - 1;
        for seq in 1..=6 {
            put(&meta, rid(2, seq), 0, old);
        }
        put(&meta, rid(3, 1), 0, old);
        // Dead by its incarnation's floor, but this node's own row, not shipped.
        let unshipped = Rid {
            node: 2,
            incarnation: 2,
            seq: 5,
        };
        put(&meta, unshipped, 99, old);
        meta.journal_requester_floor(
            2,
            2,
            &FloorPins {
                floor: 10,
                pins: Vec::new(),
            },
        )
        .unwrap();
        meta.journal_requester_floor(
            2,
            1,
            &FloorPins {
                floor: 4,
                pins: vec![(2, 2)],
            },
        )
        .unwrap();
        meta.prune_completed(now, retention).unwrap();
        let dead = [1, 3, 4];
        for seq in 1..=6 {
            assert_eq!(
                has(&meta, rid(2, seq)),
                !dead.contains(&seq),
                "seq {seq}: dropped only if at or below the floor and not pinned"
            );
        }
        assert!(has(&meta, rid(3, 1)), "a requester with no floor: kept");
        assert!(
            has(&meta, unshipped),
            "an unshipped row of this journal: kept"
        );
        // Inside the retention nothing is dropped, dead or not.
        let fresh = rid(2, 3);
        put(&meta, fresh, 0, now);
        meta.prune_completed(now, retention).unwrap();
        assert!(has(&meta, fresh), "a dead rid inside the retention stays");
    }

    /// The floor row is monotone: a re-tailed older segment never lowers
    /// what a replica knows, and two floors of one height keep the pins
    /// both have.
    #[test]
    fn a_floor_row_never_goes_back() {
        let meta = Meta::open_in_memory().unwrap();
        let row = |floor, pins: &[(u64, u64)]| FloorPins {
            floor,
            pins: pins.to_vec(),
        };
        meta.journal_requester_floor(2, 1, &row(9, &[(5, 5)]))
            .unwrap();
        meta.journal_requester_floor(2, 1, &row(4, &[])).unwrap();
        assert_eq!(meta.requester_floor(2, 1).unwrap(), Some(row(9, &[(5, 5)])));
        meta.journal_requester_floor(2, 1, &row(9, &[])).unwrap();
        assert_eq!(meta.requester_floor(2, 1).unwrap(), Some(row(9, &[])));
        // Applied from the log, too.
        meta.apply_segment(
            1,
            1,
            &[LogRecord::RequesterFloor {
                node: 2,
                incarnation: 1,
                floor: 12,
                pins: vec![(10, 11)],
            }],
            &crate::replay::TouchSet::default(),
        )
        .unwrap();
        assert_eq!(
            meta.requester_floor(2, 1).unwrap(),
            Some(row(12, &[(10, 11)]))
        );
    }

    /// The holder's `recent` outcomes at or below a forward's floor are
    /// dropped, except the pinned ones: a copy of a pinned rid may still
    /// arrive and must dedup to its outcome. Fails on the parent, which
    /// dropped everything at or below the floor.
    #[test]
    fn a_floor_drops_the_recent_outcomes_it_kills_and_not_the_pinned() {
        let meta = Meta::open_in_memory().unwrap();
        let rec = [LogRecord::Unlink {
            parent: 1,
            name: "x".into(),
            time_ns: 0,
        }];
        for seq in 1..=6 {
            meta.remember_outcome(rid(2, seq), &rec);
        }
        meta.note_requester_floor(
            2,
            1,
            FloorPins {
                floor: 5,
                pins: vec![(2, 3)],
            },
        );
        for seq in 1..=6 {
            let live = [2, 3, 6].contains(&seq);
            assert_eq!(
                meta.recent_outcome(rid(2, seq)).is_some(),
                live,
                "seq {seq}"
            );
        }
    }

    /// D11f (N2): the per-requester cap of `recent` evicts only outcomes
    /// whose rid is dead; with none to evict the bucket grows past the cap
    /// (counted) and keeps the pinned rows. Fails on the parent, which
    /// evicted the lowest seqs, pinned or not.
    #[test]
    fn the_recent_cap_never_evicts_a_pinned_outcome() {
        let meta = Meta::open_in_memory().unwrap();
        let rec = [LogRecord::Unlink {
            parent: 1,
            name: "x".into(),
            time_ns: 0,
        }];
        meta.note_requester_floor(
            2,
            1,
            FloorPins {
                floor: 40,
                pins: vec![(1, 10)],
            },
        );
        let over = MAX_RECENT_PER_INCARNATION as u64 + 50;
        for seq in 1..=over {
            meta.remember_outcome(rid(2, seq), &rec);
        }
        for seq in 1..=10 {
            assert!(
                meta.recent_outcome(rid(2, seq)).is_some(),
                "the pinned seq {seq} was evicted for room"
            );
        }
        // The dead ones (11..=40) made room until they ran out; the live ones
        // above the floor then grew the bucket past the cap.
        assert!(meta.recent_outcome(rid(2, 20)).is_none());
        assert!(meta.recent_outcome(rid(2, over)).is_some());
        assert!(meta.take_recent_over_cap() > 0, "counted");
    }

    /// The age-based sweep of `recent` drops an old outcome only if its rid is
    /// dead by the requester's floor: a pinned one stays however old, and so
    /// does one of a requester whose floor was never seen. Fails on the
    /// parent, which dropped every outcome past the retention.
    #[test]
    fn prune_recent_older_than_keeps_what_is_not_dead() {
        let meta = Meta::open_in_memory().unwrap();
        let rec = [LogRecord::Unlink {
            parent: 1,
            name: "x".into(),
            time_ns: 0,
        }];
        for seq in 1..=4 {
            meta.remember_outcome(rid(2, seq), &rec);
        }
        meta.remember_outcome(rid(3, 1), &rec);
        meta.floors.lock().unwrap().insert(
            (2, 1),
            FloorPins {
                floor: 3,
                pins: vec![(2, 2)],
            },
        );
        // Everything is far past the retention.
        let dropped = meta.prune_recent_older_than(i64::MAX / 2, 1);
        assert_eq!(dropped, 2, "only seqs 1 and 3 are dead");
        for (rid, kept) in [
            (rid(2, 1), false),
            (rid(2, 2), true),
            (rid(2, 3), false),
            (rid(2, 4), true),
            (rid(3, 1), true),
        ] {
            assert_eq!(meta.recent_outcome(rid).is_some(), kept, "{rid:?}");
        }
    }

    /// `rid_is_dead` reads the floor the log carries as well as the one a
    /// forward showed: after a restart only the log has it.
    #[test]
    fn a_rid_is_dead_by_the_logged_floor_alone() {
        let meta = Meta::open_in_memory().unwrap();
        meta.journal_requester_floor(
            2,
            1,
            &FloorPins {
                floor: 5,
                pins: vec![(3, 3)],
            },
        )
        .unwrap();
        assert!(meta.seen_requester_floor(2, 1).is_none());
        assert!(meta.rid_is_dead(rid(2, 2)).unwrap());
        assert!(!meta.rid_is_dead(rid(2, 3)).unwrap(), "pinned");
        assert!(!meta.rid_is_dead(rid(2, 6)).unwrap(), "above the floor");
        assert!(!meta.rid_is_dead(rid(4, 1)).unwrap(), "no floor known");
    }

    /// ADR-88 review MUST-2: deadness is monotone per `(node,
    /// incarnation)`. A rid a floor killed (at or below it, not pinned) is
    /// never live again on this replica, whether a later floor pins it (a
    /// client's retry by rid of a rid it heard in doubt: the requester pins
    /// it again), or two floors of one height disagree on a pin. Fails on
    /// the parent, which let the higher floor replace the row.
    #[test]
    fn a_killed_rid_stays_dead_whatever_a_later_floor_pins() {
        let row = |floor, pins: &[(u64, u64)]| FloorPins {
            floor,
            pins: pins.to_vec(),
        };
        // The logged floor, journaled and applied from the log.
        let meta = Meta::open_in_memory().unwrap();
        meta.journal_requester_floor(2, 1, &row(10, &[])).unwrap();
        assert!(
            meta.rid_is_dead(rid(2, 6)).unwrap(),
            "killed by the floor 10"
        );
        meta.journal_requester_floor(2, 1, &row(12, &[(6, 6), (11, 11)]))
            .unwrap();
        assert!(
            meta.rid_is_dead(rid(2, 6)).unwrap(),
            "pinned again, not revived"
        );
        assert!(
            !meta.rid_is_dead(rid(2, 11)).unwrap(),
            "a pin above the old floor"
        );
        assert_eq!(
            meta.requester_floor(2, 1).unwrap(),
            Some(row(12, &[(11, 11)]))
        );
        meta.apply_segment(
            1,
            1,
            &[LogRecord::RequesterFloor {
                node: 2,
                incarnation: 1,
                floor: 14,
                pins: vec![(6, 7), (13, 13)],
            }],
            &crate::replay::TouchSet::default(),
        )
        .unwrap();
        assert!(meta.rid_is_dead(rid(2, 6)).unwrap(), "applied from the log");
        assert!(
            meta.rid_is_dead(rid(2, 7)).unwrap(),
            "killed by the floor 10 as well"
        );
        assert!(
            !meta.rid_is_dead(rid(2, 13)).unwrap(),
            "a pin above the floor 12"
        );
        // The tie: the pin that ended and the new one replace each other no more.
        let meta = Meta::open_in_memory().unwrap();
        meta.journal_requester_floor(2, 1, &row(10, &[(5, 5)]))
            .unwrap();
        meta.journal_requester_floor(2, 1, &row(10, &[(6, 6)]))
            .unwrap();
        assert!(
            meta.rid_is_dead(rid(2, 5)).unwrap() && meta.rid_is_dead(rid(2, 6)).unwrap(),
            "only what both publications pin stays live"
        );
        // The seen floor (a forward's), as the log.
        let meta = Meta::open_in_memory().unwrap();
        meta.note_requester_floor(2, 1, row(10, &[]));
        meta.note_requester_floor(2, 1, row(12, &[(6, 6)]));
        assert!(meta.rid_is_dead(rid(2, 6)).unwrap(), "seen: not revived");
        meta.note_requester_floor(2, 1, row(3, &[]));
        assert_eq!(meta.seen_requester_floor(2, 1), Some(row(12, &[])));
    }
}
