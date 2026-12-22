//! `Meta::prune_recent_shipped` visits what a ship covered, not every
//! `recent` entry (it used to read one `completed` row per entry, on the
//! critical path of every applied own segment).

use crate::mutate::{execute, MutateOp};
use crate::rid::Rid;
use crate::store::{Meta, MAX_RECENT_PER_INCARNATION};
use constellation_fs_core::types::ROOT_INO;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;

fn rid(seq: u64) -> Rid {
    Rid {
        node: 7,
        incarnation: 1,
        seq,
    }
}

fn create(seq: u64) -> MutateOp {
    MutateOp::Create {
        parent: ROOT_INO,
        name: format!("f{seq}"),
        ino: (7 << 40) | seq,
        mode: 0o644,
        uid: 0,
        gid: 0,
    }
}

/// The row the log writes for an applied segment's `Completed`.
fn log_row(meta: &Meta, rid: Rid) {
    let mut tx = meta.db.write_tx();
    tx.insert(
        &meta.completed,
        rid.to_key(),
        Meta::encode_completed_row(0, 0, &meta.local),
    );
    tx.commit().expect("commit the log's row");
}

#[test]
fn prune_reads_only_the_rows_a_ship_covered() {
    let meta = Meta::open_in_memory().expect("open");
    let k = MAX_RECENT_PER_INCARNATION as u64;
    for seq in 1..=k {
        execute(&meta, &create(seq), Some(rid(seq))).expect("execute");
        meta.remember_outcome(rid(seq), &[]);
        // The segment that carried the op has been applied: the log's row.
        log_row(&meta, rid(seq));
    }
    let reads = Arc::new(AtomicU64::new(0));
    let counter = reads.clone();
    meta.set_read_hook_for_tests(Some(Arc::new(move || {
        counter.fetch_add(1, Relaxed);
    })));
    // Everything shipped; the log's rows are kept (position 0).
    assert_eq!(meta.prune_recent_shipped(u64::MAX).expect("prune"), 0);
    assert_eq!(meta.recent.lock().expect("recent")[&(7, 1)].len() as u64, k);

    // One more op, shipped: the next prune is about it alone.
    let fresh = k + 1;
    execute(&meta, &create(fresh), Some(rid(fresh))).expect("execute");
    meta.remember_outcome(rid(fresh), &[]);
    reads.store(0, Relaxed);
    assert_eq!(meta.prune_recent_shipped(u64::MAX).expect("prune"), 1);
    assert!(meta.recent_outcome(rid(fresh)).is_none());
    assert_eq!(meta.recent.lock().expect("recent")[&(7, 1)].len() as u64, k);
    let n = reads.load(Relaxed);
    assert!(n <= 2, "{n} reads for one shipped entry among {k}");
}
