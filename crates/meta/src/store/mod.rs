//! fjall 3 metadata engine (plan 29 M1).
//!
//! Replaces the SQLite engine (`meta::sqlite`, removed) with
//! `fjall::SingleWriterTxDatabase`: one write transaction at a time
//! (`db.write_tx()`, serialized by fjall's own single-writer lock) gives
//! the same "namespace change + journal row in one transaction"
//! guarantee the SQLite writer mutex gave; readers take a lock-free
//! `db.read_tx()` snapshot (`fjall::Snapshot`, MVCC).
//!
//! Keyspaces (see `docs/plans/v1/done/29-fjall-metadata-engine.md` and
//! plan 28 §P5/§P6):
//!
//! - `ns` — the replicated namespace, in *exactly* plan 28 §P6's key
//!   encoding (`constellation_mtree::keys`/`record`): `0x01` inode,
//!   `0x02` dentry, `0x03` spilled xattr, `0x04` reverse dentry, `0x30`
//!   subsystem (snapshots, quota). Only inodes with `nlink > 0` live
//!   here — an unlinked-but-open inode moves to `orphans` in the same
//!   transaction. `ns`'s key set is exactly the published tree's (M2
//!   makes publishing a delta of this keyspace); values are always
//!   `Payload::Inline` or `Payload::Spilled` to `blobs` (never to S3 —
//!   that only happens at publish).
//! - `atime` — `ino -> atime_ns` (i64 LE). Node-local: §P6 excludes
//!   atime from the tree entirely, and `constellation_mtree::record::Attrs`
//!   has no atime field, so unlike the old SQLite `inode.atime_ns`
//!   column this is a value-side overlay applied at read time by every
//!   method that returns a `FileAttr`.
//! - `orphans` — `ino -> InodeRecord` for `nlink == 0` inodes some file
//!   descriptor still has open. Xattrs are cleared before an inode
//!   moves here (mirroring the old behaviour), so no dentry/xattr keys
//!   are needed for an orphan. `reap_orphan` deletes the row (and its
//!   `atime` entry) once the kernel's last close arrives.
//! - `journal` — `seq: u64 BE -> postcard(LogRecord)`. `seq` is a
//!   persisted counter in `local` (`next_journal_seq`), incremented in
//!   the same write transaction as the journal insert — the
//!   replacement for SQLite's `AUTOINCREMENT` (monotonic, and not
//!   reused across deletes). A power loss takes it back with the rows it
//!   counted: what must stay unique names the epoch or the mount too.
//! - `atime_journal` — `ino: u64 BE -> postcard(atime_ns, time_ns)`,
//!   the not-yet-shipped atime outbox (distinct from `atime`, the live
//!   merged value). Plan 29 M0a removed namespace partitions, so unlike
//!   the old schema this has no `part` column — every row belongs to
//!   the one implicit partition.
//! - `local` — node-local string-keyed settings and counters:
//!   `node_prefix`, `next_ino`, `applied_seq`, `next_journal_seq`,
//!   `next_spec_seq`, `usage_bytes`/`usage_files` (the persisted
//!   mirror of `UsageTracker`, updated in the same transaction as the
//!   change that moves them — replacing the old O(namespace)
//!   `recursive_size(ROOT)` seed at open), quota's node-local mirror,
//!   `left`/`lease_lost`/`read_only_member`, the mtree publisher's
//!   own bookkeeping keys (`cli::mtree_publish`), and (plan 30 §M4) the
//!   `poisoned/<hash><ino>` marks of pending uploads whose chunk is gone
//!   from the local cache (`store::held`).
//! - `pending_upload` — `hash(32) ++ ino(8 BE) -> claims(u32 LE)`, the
//!   number of outstanding claims on uploading that chunk for that inode
//!   (an empty value, as older rows have, is one claim).
//! - `pending_upload_by_ino` — `ino(8 BE) ++ hash(32) -> ()`, the by-ino
//!   mirror of `pending_upload`'s rows (plan 39b: an `fsync` asks "does
//!   this inode have anything pending" and drains just that inode's rows,
//!   O(rows of the inode) rather than a scan of the whole queue). Written
//!   in the same transaction as every row it mirrors
//!   (`misc::add_pending_claim_tx` / `misc::remove_pending_row_tx`);
//!   built from `pending_upload` once, at open, on a store that predates
//!   it (`KV_PENDING_BY_INO`).
//! - `chunk_ref` / `chunk_ref_by_ino` — `hash(32) ++ ino(8 BE) -> ()`
//!   and its by-ino mirror `ino(8 BE) ++ hash(32) -> ()`, maintained in
//!   the same transaction as every manifest change.
//! - `xattr_by_name` — `name ++ 0x00 ++ ino(8 BE) -> value`, a
//!   redundant-but-simple index for prune-policy root discovery
//!   (`constellation_meta::prune`) over the *shared* namespace's
//!   xattrs (`ns`'s xattrs are ino-major, never name-major).
//! - `primaries` — `ino(8 BE) -> flags | parent(8 BE) | name`, each
//!   inode's primary name (the lowest `0x04` key of `ns`, ADR-42), kept in
//!   the `ns` funnel in the transaction of the name write
//!   (`store::primaries`, ADR-42); the first-name reads are a point get and
//!   one seek, whatever tombstones the unlinked names left.
//! - `scratch` — a scratch directory's private content, same
//!   `constellation_mtree` key/value encoding as `ns` (so scratch → shared
//!   publish is a record copy), but never journaled or replicated.
//! - `pins`, `epochs`, `reintegration` — node-local, one reasonable key
//!   layout each (see their modules).
//! - `spec`, `spec_live`, `pending_replay` — plan 30 §M3a's speculation
//!   log: every effect applied to `ns` ahead of the durable log, with
//!   its before-images; the index of outstanding entries; and the
//!   replay-by-rid queue of stranded ops. Node-local, never published.
//!   See `store::spec`.
//! - `journal_tx` — plan 30 §M3b: one row per journaled transaction,
//!   keyed by its first journal seq: where it ends (so a segment never
//!   splits it), the op and rid a replay re-executes, the epoch it ran
//!   under, and — when holder capture is on — the `spec` row holding its
//!   before-images. See `store::local`.
//! - `blobs` — `blake3(bytes) -> bytes`, the local content-addressed
//!   store `Payload::Spilled` values resolve against. §P6's spill rule
//!   (`VALUE_SPILL = 1024 B`) is applied locally exactly as it will be
//!   at publish time, but the spilled body is kept here (an ordinary
//!   fjall keyspace, unbounded value size) rather than pushed to a
//!   bucket blob — that upload only happens when M2's publisher spills
//!   a key it is about to ship. This is what lets an inline `Payload`
//!   never need to hold more than `VALUE_SPILL` bytes, so its `u16`
//!   length prefix (debug-assert-only guarded against a 64 KiB
//!   overflow in `constellation_mtree::record::Payload`) is never at risk
//!   locally either, for xattrs up to Linux's 64 KiB limit or for
//!   arbitrarily large manifests.

pub mod aside;
pub(crate) mod atime;
pub mod backup;
mod bootstrap;
pub(crate) mod dropped;
mod ended_dirs;
pub(crate) mod facts;
pub(crate) mod floor;
pub(crate) mod gate;
pub mod horizon;
pub(crate) mod member;
pub use gate::{
    fault_caller_scope, gate_totals, priority_writes, FaultCallerScope, GateTotals, PriorityStats,
};
#[cfg(test)]
mod changed_seq_tests;
#[cfg(test)]
mod clear_dirty_tests;
#[cfg(test)]
mod close_tests;
pub mod held;
mod held_reads;
pub mod inbox;
pub mod inspect;
pub(crate) mod journal;
pub mod keep;
#[cfg(test)]
mod live_scan_tests;
pub(crate) mod local;
#[cfg(test)]
mod lock_bench;
#[cfg(test)]
mod merge_tests;
pub(crate) mod misc;
pub mod mount;
pub(crate) mod ns;
#[cfg(test)]
mod originwalk_tests;
pub mod power;
pub mod premise;
pub(crate) mod primaries;
#[cfg(test)]
mod primaries_tests;
#[cfg(test)]
mod prune_tests;
pub(crate) mod read_faults;
#[cfg(test)]
mod read_faults_tests;
mod reads;
#[cfg(test)]
mod recent_prune_perf_tests;
#[cfg(test)]
mod recent_prune_tests;
pub mod remote;
mod scratch;
pub(crate) mod scratch_publish;
pub mod settle;
pub mod ship_gate;
pub(crate) mod snapshot;
pub mod spec;
pub mod store_fault;
mod sync_group;
pub(crate) mod trims;
#[cfg(test)]
mod trims_tests;
pub(crate) mod writes;

pub use bootstrap::{BootstrapIndexBuilder, PrimaryRun};
pub use facts::{ChangedOutcomes, LoadedFacts, LogFacts};
pub use local::{DelegateTx, LogPrefixView, PublishBasis};
#[cfg(any(test, feature = "test-util"))]
pub use misc::fail_next_epoch_sync_on_this_thread_for_tests;
pub use misc::{EpochEnd, EpochFate};
pub use scratch_publish::{ScratchFrozen, ScratchPublish, ScratchStage, SCRATCH_NAME_KNOWN};
pub use snapshot::{parse_quota_record, parse_snapshot_record, quota_record, snapshot_record};

use crate::error::MetaError;
use constellation_fs_core::types::{now_ns, ROOT_INO};
use constellation_mtree::keys;
use constellation_mtree::record::{Attrs, InodeRecord, Kind};
use fjall::config::{HashRatioPolicy, PinningPolicy};
use fjall::{
    KeyspaceCreateOptions, Readable, SingleWriterTxDatabase, SingleWriterTxKeyspace,
    SingleWriterWriteTx, Snapshot,
};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;

/// Keys one write transaction of [`Meta::clear_dirty_upto`] clears.
pub(crate) const CLEAR_DIRTY_CHUNK: usize = 1024;

/// Inos are `node_prefix << 40 | counter`: 24 bits of node id, 40 bits
/// (~1.1e12) of per-node allocations. Prefix 0 belongs to `fs create`
/// genesis (the root inode is 1).
pub const INO_PREFIX_SHIFT: u32 = 40;

/// Size of the ino block a directory's children are drawn from (plan 28
/// §S1b). `alloc_ino_tx` gives every directory a lazily-allocated,
/// contiguous span of `INO_BLOCK_SIZE` counter values: the first child
/// created under a directory reserves a fresh block from the node's
/// global counter (`KV_NEXT_INO`), and subsequent children in that same
/// directory draw the next unused number in that block instead of
/// advancing the global counter — so a directory's children cluster in
/// one `0x01`-range span instead of scattering across the whole
/// per-node ino range as the filesystem ages (measured at ~7× write
/// amplification in §14.10 under the old global `counter++` policy).
///
/// 1024 matches §14.10's own "distinct 1024-ino buckets" statistic, so
/// a directory that stays under one block also stays in one bucket by
/// that measure. **Overflow rule:** once a directory's active block is
/// full (all `INO_BLOCK_SIZE` numbers handed out), the next child for
/// that directory reserves a brand-new block from the global counter —
/// there is no cross-directory reuse and no bound on how many blocks one
/// directory can accumulate, so a directory with 100k children simply
/// owns ~100 blocks, each internally clustered. This is pure allocation
/// *policy*: an ino never moves once assigned, nothing migrates when a
/// block fills, and existing (pre-locality) inos are unaffected.
pub const INO_BLOCK_SIZE: u64 = 1024;

/// How many inos one mount, and each extension of it, reserves in the
/// registry (`constellation_store_s3::mount`): 1024 blocks. A node id has
/// 2^40 / 2^20 = about a million of them, one per mount and per extension,
/// before it re-enrolls under a new id. Larger spends the ino space faster;
/// smaller asks the registry for an extension more often.
pub const INO_RESERVE: u64 = 1 << 20;
pub const SCRATCH_XATTR: &str = "user.constellation.scratch";
pub const QUOTA_KV_KEY: &str = "quota_max_bytes";
/// Node-local mirror of `meta.json`'s creation-time cap. Never journaled:
/// every node re-derives it from `meta.json` at mount, so it needs no
/// replication and a node that has not yet tailed a live `SetQuota` still
/// enforces the cap the filesystem was created with.
pub const QUOTA_CREATION_KV_KEY: &str = "quota_creation_bytes";

pub(crate) const KV_NODE_PREFIX: &str = "node_prefix";
pub(crate) const KV_NEXT_INO: &str = "next_ino";
/// The top (exclusive) of the ino range the registry reserved for this
/// mount ([`Meta::adopt_mount`]); a block draw never crosses it. Absent
/// before a mount adopted one: a store no mount ever ran on (unit tests)
/// owns its whole ino space.
pub(crate) const KV_INO_RESERVED_HI: &str = "ino_reserved_hi";
/// The nonce of the last write of the registry's mount record this directory
/// saw land, and of the last one it began ([`Meta::note_mount_write`]): what
/// tells a restored copy (the record moved on without it) from a mount that
/// died between the registry's write and its own.
pub(crate) const KV_MOUNT_NONCE: &str = "mount_nonce";
pub(crate) const KV_MOUNT_PENDING: &str = "mount_nonce_pending";
/// The last few confirmed nonces, oldest first (the latest is `KV_MOUNT_NONCE`):
/// a write confirmed by a read may be confirmed again by its own writer after
/// a later write was.
pub(crate) const KV_MOUNT_RECENT: &str = "mount_nonce_recent";
/// The node id a re-enrollment replaced, until the registry's tombstone for
/// it is confirmed ([`Meta::pending_retirement`]).
pub(crate) const KV_RETIRE_AFTER_REENROLL: &str = "retire_after_reenroll";
pub(crate) const KV_APPLIED_SEQ: &str = "applied_seq";
/// `changed:applied`: the log position of the last segment that may have
/// changed an entry of the namespace, and the applied position it was noted
/// at. Without it, or once [`KV_APPLIED_SEQ`] is no longer `applied` (moved by
/// a program that does not know the row), the applied position itself stands
/// for it ([`Meta::changed_seq_at`]).
pub(crate) const KV_CHANGED_SEQ: &str = "changed_seq";
/// The journal position (`epoch:jseq`) the last applied or shipped
/// segment reached (`SessionState::advance`'s `through`), so a restarted
/// replica's session knows what it already holds (EC2 campaign 7 B-2: a
/// lock grant's `pending` part was unreachable for a whole incarnation,
/// the session's applied position being volatile).
pub(crate) const KV_APPLIED_POS: &str = "applied_pos";
pub(crate) const KV_NEXT_JOURNAL_SEQ: &str = "next_journal_seq";
/// Plan 30 §M3a: the speculation log's row counter (`store::spec`), raw
/// big-endian bytes like `KV_NEXT_JOURNAL_SEQ`. Never rolled back, so a
/// `spec_seq` is never reused.
pub(crate) const KV_NEXT_SPEC_SEQ: &str = "next_spec_seq";
/// Plan 30 §M2: this node's mount counter, set once at every mount before
/// serving any mutation ([`Meta::adopt_mount`]). The registry's mount record
/// is its authority; this is the local half (the next one is the larger of
/// the two, plus one). Persisted so it survives a crash. The volatile
/// per-incarnation rid `seq` counter does not need to be: the incarnation
/// alone keeps a post-restart rid from colliding with a pre-crash one.
pub(crate) const KV_INCARNATION: &str = "incarnation";
/// ADR-91 (M6): the first incarnation of this node whose own ops carry
/// file tokens ([`Meta::file_tokens_since`]).
pub(crate) const KV_FILE_TOKENS_SINCE: &str = "file_tokens_since";
pub(crate) const KV_USAGE_BYTES: &str = "usage_bytes";
pub(crate) const KV_USAGE_FILES: &str = "usage_files";
/// Plan 30 §M3b bookkeeping, raw big-endian `u64`s in `local`, each
/// maintained incrementally in the same transaction as the change it
/// describes, so that no hot path — a journaled write, a ship's ack, a
/// tailed segment, a `status` call — has to scan a keyspace to answer:
/// - `spec_live_count`: rows in `spec_live` (outstanding shadows/hints);
/// - `pending_replay_count`: rows in `pending_replay`;
/// - `local_spec_count`: `journal_tx` rows with a `spec_seq` (outstanding
///   captured `Local` transactions);
/// - `uncaptured_tx_count`: `journal_tx` rows without one;
/// - `deleg_spec_count`: the `local_spec_count` rows journaled under a
///   delegation origin (`gen` != 0), so a tailed segment knows without a
///   scan whether a holder's own captured row (`gen` 0) is outstanding;
/// - `spec_floor`: every `spec` row below it is deleted, so compaction
///   ranges from here instead of from the (tombstone-laden) start;
/// - `journal_acked`: every `journal` and `journal_tx` row at or below it
///   is deleted (acks always remove a head prefix), so journal and
///   `journal_tx` scans start past the shipped history's tombstones.
pub(crate) const KV_SPEC_LIVE_COUNT: &str = "spec_live_count";
pub(crate) const KV_PENDING_REPLAY_COUNT: &str = "pending_replay_count";
/// The rows in `pending_replay` that are changes of this node's own as the root
/// and wait to run again (`spec::undecided_own_change`): what an op of a stream
/// held here waits for (`Meta::taken_back_ahead`).
pub(crate) const KV_UNDECIDED_REPLAY_COUNT: &str = "undecided_replay_count";
/// Bumped, in the same transaction, by every change to `pending_replay`:
/// what the queue snapshot cache ([`spec::QueueSnapshot`]) is valid for.
pub(crate) const KV_PENDING_REPLAY_GEN: &str = "pending_replay_gen";
pub(crate) const KV_LOCAL_SPEC_COUNT: &str = "local_spec_count";
pub(crate) const KV_UNCAPTURED_TX_COUNT: &str = "uncaptured_tx_count";
pub(crate) const KV_DELEG_SPEC_COUNT: &str = "deleg_spec_count";
pub(crate) const KV_SPEC_FLOOR: &str = "spec_floor";
pub(crate) const KV_JOURNAL_ACKED: &str = "journal_acked";
/// Plan 30 §M4: how many unrecoverable-chunk marks (`poisoned/` keys in
/// `local`, `store::held`) exist, so the ship path's "is anything
/// poisoned?" is one point read, not a range scan of a keyspace every
/// journaled write rewrites.
pub(crate) const KV_POISONED_COUNT: &str = "poisoned_count";
/// WP6.2b: `DelegateNodeEnded` records this node journaled and not yet
/// shipped or stranded: the ship path reads its rows (to clear the
/// released-whole marks of the ends it carries) only while this is nonzero.
pub(crate) const KV_DELEGATE_ENDS_UNACKED: &str = "delegate_ends_unacked";
/// `InboxAck` records this node journaled and not yet shipped or stranded: the
/// ship path reads its rows (to note the positions the log now says are
/// answered) only while this is nonzero.
pub(crate) const KV_INBOX_ACKS_UNSHIPPED: &str = "inbox_acks_unshipped";
/// `Unvouched` records this node journaled and not yet shipped or stranded,
/// counted for the same reason.
pub(crate) const KV_UNVOUCHED_UNSHIPPED: &str = "unvouched_unshipped";
/// ADR-59: how many acknowledged operations `repair drop-held` rolled
/// back for good (`held::DroppedHeld::acked_lost`), for `status`.
pub(crate) const KV_ACKED_LOST_TOTAL: &str = "acked_lost_total";
/// Set once `pending_upload_by_ino` mirrors every `pending_upload` row
/// (`Meta::build_pending_by_ino`).
pub(crate) const KV_PENDING_BY_INO: &str = "pending_upload_by_ino_built";
/// Monotonic counter behind the `dirty` keyspace (plan 29 M2): every key
/// written to `ns` records the counter value it was touched at, so
/// `clear_dirty_upto` can tell "still dirty at the counter a publish
/// observed" from "re-dirtied since".
pub(crate) const KV_NEXT_DIRTY_SEQ: &str = "next_dirty_seq";
/// The layout version of this store's persisted rows, written when the
/// store is created and checked by every open ([`Meta::check_format`]).
pub(crate) const KV_FORMAT: &str = "format";
/// `local` kv: the store has the `primaries` index (written at genesis; a
/// store with a root inode and no marker predates it and is refused).
pub(crate) const KV_PRIMARIES_INDEX: &str = "primaries_index";
/// `local` kv: a bootstrap from a commit has begun loading this store and
/// has not finished. Set (and synced) by the first ingested page, removed
/// by `Meta::finish_bootstrap` once the caller has loaded the tree
/// (`Meta::apply_bootstrap_indexes` writes the derived rows), replayed the
/// log and recorded the commit; an open that finds it refuses the store
/// ([`MetaError::BootstrapInterrupted`]).
pub(crate) const KV_BOOTSTRAPPING: &str = "bootstrapping";
/// The on-disk format this binary reads and writes. There is no migration:
/// a store of another format is refused at open. 3: `local` counts each
/// node's remote-pending marks (`store::remote`, `remote_marks/<node>`),
/// which a format-2 store has without the counts. 2: a `spec` hint row
/// carries the reply's whole `Position` (`SpecKind::Hint::at`), not a
/// `seq` floor; 1 is every store written before the marker existed.
pub const META_FORMAT: u32 = 3;

pub type JournalBatch = Vec<(u64, crate::record::LogRecord)>;
/// Plan 30 §M2: `Meta::recent`'s value type — see that field's doc. Each
/// leaf carries the local wall-clock time (ms) it was recorded at, so a
/// periodic sweep can drop entries older than the completion retention
/// window independently of whether `acked_through` ever arrives for
/// them (a requester that crashes or never sends another op would
/// otherwise leave its rids in here forever).
pub(crate) type RecentOutcomes = std::collections::HashMap<
    (u64, u32),
    std::collections::BTreeMap<u64, (i64, Vec<crate::record::LogRecord>)>,
>;
/// Which own journal positions `completed` rows were written at, for the
/// rids `recent` holds: what lets [`Meta::prune_recent_shipped`] visit only
/// the entries a ship has just covered instead of every entry.
///
/// It is a set of *candidates*, never a verdict: the prune re-reads each
/// candidate's row and applies the old rule, so a stale candidate (a
/// rolled-back write, a row the log has since overwritten with position 0,
/// refused or removed) drops nothing. What it must not do is lose a
/// candidate whose row still stands:
/// - A position is noted only for a rid in `recent` (`live`, kept equal to
///   `recent`'s keys by `remember_outcome`'s insert and every removal), so
///   the index is bounded by `recent`.
/// - A row written (`journal::append_tx`, `journal::append_completion_tx`,
///   before commit) while the rid is live is noted by the writer. One
///   written before is read by `remember_outcome` after it inserted.
/// - A candidate is taken only at or below the `upto` of a ship, and a ship
///   covers committed rows only: a write in flight has a journal seq above
///   every committed one, so a candidate taken is a committed write or a
///   rolled-back one.
/// - A row `remember_outcome` could not read is a `suspect`, read again by
///   every prune, which fails while it stays unreadable (as the walk did).
#[derive(Debug, Default)]
pub(crate) struct RecentPositions {
    inner: std::sync::Mutex<PositionIndex>,
}

#[derive(Debug, Default)]
struct PositionIndex {
    live: std::collections::HashSet<crate::rid::Rid>,
    by_pos: std::collections::BTreeSet<(u64, crate::rid::Rid)>,
    by_rid: std::collections::BTreeSet<(crate::rid::Rid, u64)>,
    suspect: std::collections::BTreeSet<crate::rid::Rid>,
}

impl RecentPositions {
    fn lock(&self) -> std::sync::MutexGuard<'_, PositionIndex> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// `rid` entered `recent`, its row read as `row`: `Ok(Some(p))` an
    /// executed row at `p`, `Ok(None)` none to drop on, `Err` unreadable.
    /// Called under `recent`'s lock, right after the insert.
    pub(crate) fn admit(&self, rid: crate::rid::Rid, row: Result<Option<u64>, ()>) {
        let mut ix = self.lock();
        ix.live.insert(rid);
        match row {
            Ok(Some(position)) if position != 0 => {
                ix.by_pos.insert((position, rid));
                ix.by_rid.insert((rid, position));
            }
            Ok(_) => {}
            Err(()) => {
                ix.suspect.insert(rid);
            }
        }
    }

    /// `rid`'s completed row is (or may be) an executed one at `position`.
    /// Position 0 is the log's row, which the prune never drops on.
    pub(crate) fn note(&self, rid: crate::rid::Rid, position: u64) {
        if position == 0 {
            return;
        }
        let mut ix = self.lock();
        if ix.live.contains(&rid) {
            ix.by_pos.insert((position, rid));
            ix.by_rid.insert((rid, position));
        }
    }

    pub(crate) fn is_live(&self, rid: crate::rid::Rid) -> bool {
        self.lock().live.contains(&rid)
    }

    /// Every candidate at or below `upto`, removed.
    pub(crate) fn take_through(&self, upto: u64) -> Vec<(u64, crate::rid::Rid)> {
        let mut ix = self.lock();
        let keep = match upto.checked_add(1) {
            Some(first_kept) => ix.by_pos.split_off(&(
                first_kept,
                crate::rid::Rid {
                    node: 0,
                    incarnation: 0,
                    seq: 0,
                },
            )),
            None => std::collections::BTreeSet::new(),
        };
        let taken = std::mem::replace(&mut ix.by_pos, keep);
        for (position, rid) in &taken {
            ix.by_rid.remove(&(*rid, *position));
        }
        taken.into_iter().collect()
    }

    /// The rids whose row did not read when they were remembered, removed.
    pub(crate) fn take_suspects(&self) -> Vec<crate::rid::Rid> {
        std::mem::take(&mut self.lock().suspect)
            .into_iter()
            .collect()
    }

    /// Suspects a failed prune did not clear.
    pub(crate) fn restore_suspects(&self, left: &[crate::rid::Rid]) {
        let mut ix = self.lock();
        for rid in left {
            if ix.live.contains(rid) {
                ix.suspect.insert(*rid);
            }
        }
    }

    /// Candidates a failed prune did not get to.
    pub(crate) fn restore(&self, left: &[(u64, crate::rid::Rid)]) {
        for (position, rid) in left {
            self.note(*rid, *position);
        }
    }

    /// `rid` left `recent`: its candidates go with it.
    pub(crate) fn forget(&self, rid: crate::rid::Rid) {
        let mut ix = self.lock();
        ix.live.remove(&rid);
        ix.suspect.remove(&rid);
        let positions: Vec<u64> = ix
            .by_rid
            .range((rid, 0)..=(rid, u64::MAX))
            .map(|(_, p)| *p)
            .collect();
        for position in positions {
            ix.by_rid.remove(&(rid, position));
            ix.by_pos.remove(&(position, rid));
        }
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        let ix = self.lock();
        debug_assert_eq!(ix.by_pos.len(), ix.by_rid.len());
        ix.by_pos.len()
    }

    #[cfg(test)]
    pub(crate) fn live_len(&self) -> usize {
        self.lock().live.len()
    }
}

#[cfg(test)]
type RememberPause = Box<dyn Fn(&Meta)>;

#[cfg(test)]
thread_local! {
    /// Tests: runs in `remember_outcome` after the row read, before the insert.
    pub(crate) static REMEMBER_PAUSE: std::cell::RefCell<Option<RememberPause>> =
        const { std::cell::RefCell::new(None) };
}

/// Plan 30 §M2: cap on how many rids one (node, incarnation)'s `recent`
/// bucket keeps, independent of `acked_through` ever advancing — a
/// second line of defense (the first is fixing `acked_through` itself
/// to advance on every completion path, not just the forward one)
/// against an unbounded requester (crashed, or simply never sending
/// another op) pinning memory here forever. Oldest (lowest seq) entries
/// are dropped first when a bucket would exceed this.
pub(crate) const MAX_RECENT_PER_INCARNATION: usize = 4096;
/// How many `completed` rows one write transaction of
/// [`Meta::prune_completed`] looks at at most: the bound on how long the
/// prune holds the store's writer lock at a time (a point read and a remove
/// per row), whatever the table's size.
pub(crate) const PRUNE_COMPLETED_BATCH: usize = 256;
/// The least [`Meta::prune_completed`] stays away from the writer lock
/// between two batches.
pub(crate) const PRUNE_COMPLETED_PAUSE_MIN: std::time::Duration =
    std::time::Duration::from_micros(200);
pub type EpochRow = (
    String,
    Vec<u64>,
    std::collections::BTreeMap<String, u64>,
    i64,
    String,
);

/// Whole-FS logical usage: sum of reachable file `inode.size` values and
/// file count. Persisted in `local` (`usage_bytes`/`usage_files`),
/// updated inside the same write transaction as the change that moves
/// them, and mirrored here as an in-memory atomic pair for O(1) reads.
pub struct UsageTracker {
    bytes: AtomicI64,
    files: AtomicI64,
}

impl UsageTracker {
    fn new(bytes: u64, files: u64) -> Self {
        Self {
            bytes: AtomicI64::new(bytes as i64),
            files: AtomicI64::new(files as i64),
        }
    }

    pub fn load(&self) -> (u64, u64) {
        (
            self.bytes.load(Ordering::Relaxed).max(0) as u64,
            self.files.load(Ordering::Relaxed).max(0) as u64,
        )
    }

    pub fn adjust(&self, d_bytes: i64, d_files: i64) {
        // Saturating, not `fetch_add`: atomics wrap silently on overflow
        // whatever the build profile, and a delta comes from a decoded
        // record's `size` (clamped to the i64 range by `replay::size_delta`,
        // but two hostile records still sum past it). A pinned counter
        // reads as an implausible usage; a wrapped one as a plausible
        // wrong one.
        let saturate = |counter: &AtomicI64, delta: i64| {
            if delta != 0 {
                let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                    Some(v.saturating_add(delta))
                });
            }
        };
        saturate(&self.bytes, d_bytes);
        saturate(&self.files, d_files);
    }

    pub fn reseat(&self, bytes: u64, files: u64) {
        self.bytes.store(bytes as i64, Ordering::Relaxed);
        self.files.store(files as i64, Ordering::Relaxed);
    }

    /// A zeroed accumulator. Replay stages its deltas in one of these and
    /// only folds them into the live counter once its transaction commits,
    /// so a rolled-back batch cannot leave the counter shifted.
    pub(crate) fn staging() -> Self {
        Self::new(0, 0)
    }

    /// Fold staged deltas into `live`, resetting this accumulator.
    pub(crate) fn drain_into(&self, live: &UsageTracker) {
        let bytes = self.bytes.swap(0, Ordering::Relaxed);
        let files = self.files.swap(0, Ordering::Relaxed);
        live.adjust(bytes, files);
    }

    /// The accumulated signed delta, unclamped (unlike [`Self::load`],
    /// which reports an absolute value and clamps negative to zero) —
    /// what a caller needs to persist a staging accumulator's net effect.
    pub(crate) fn raw_delta(&self) -> (i64, i64) {
        (
            self.bytes.load(Ordering::Relaxed),
            self.files.load(Ordering::Relaxed),
        )
    }
}

/// Read one of the raw big-endian `u64` counters in `local` (0 if unset).
pub(crate) fn counter_get(
    r: &impl Readable,
    local: &SingleWriterTxKeyspace,
    key: &str,
) -> Result<u64, MetaError> {
    match r.get(local, key.as_bytes())? {
        Some(v) => {
            Ok(u64::from_be_bytes(v.as_ref().try_into().map_err(|_| {
                MetaError::Invalid(format!("{key} counter"))
            })?))
        }
        None => Ok(0),
    }
}

pub(crate) fn counter_set_tx(
    tx: &mut SingleWriterWriteTx,
    local: &SingleWriterTxKeyspace,
    key: &str,
    value: u64,
) {
    tx.insert(local, key.as_bytes().to_vec(), value.to_be_bytes().to_vec());
}

/// Move a counter by `delta`, saturating at zero.
pub(crate) fn counter_add_tx(
    tx: &mut SingleWriterWriteTx,
    local: &SingleWriterTxKeyspace,
    key: &str,
    delta: i64,
) -> Result<(), MetaError> {
    if delta == 0 {
        return Ok(());
    }
    counter_add_get_tx(tx, local, key, delta).map(|_| ())
}

/// [`counter_add_tx`], returning the counter's new value.
pub(crate) fn counter_add_get_tx(
    tx: &mut SingleWriterWriteTx,
    local: &SingleWriterTxKeyspace,
    key: &str,
    delta: i64,
) -> Result<u64, MetaError> {
    let now = counter_get(tx, local, key)?;
    if delta == 0 {
        return Ok(now);
    }
    let next = if delta >= 0 {
        now.saturating_add(delta as u64)
    } else {
        now.saturating_sub(delta.unsigned_abs())
    };
    counter_set_tx(tx, local, key, next);
    Ok(next)
}

thread_local! {
    static USAGE_NOTE: std::cell::Cell<Option<(i64, i64)>> = const { std::cell::Cell::new(None) };
}

/// Plan 30 §M3b: start noting every usage move `adjust_usage_tx` makes on
/// this thread, for a captured transaction's `Local` row
/// (`store::local`). Cheaper than reading the persisted counters before
/// and after: a thread-local add instead of four point reads and two
/// decimal parses per journaled write. A write transaction runs start to
/// commit on one call stack, and `Meta::begin_local` resets the note, so a
/// note left behind by a transaction that errored out is never read.
pub(crate) fn usage_note_begin() {
    USAGE_NOTE.with(|c| c.set(Some((0, 0))));
}

/// The usage moved since [`usage_note_begin`], ending the note.
pub(crate) fn usage_note_take() -> (i64, i64) {
    USAGE_NOTE.with(|c| c.take()).unwrap_or((0, 0))
}

/// Fold `(d_bytes, d_files)` into the persisted `usage_bytes`/`usage_files`
/// counters in `local`, inside the caller's write transaction — the
/// durable half of every usage change; the in-memory [`UsageTracker`] is
/// updated separately, only after the transaction actually commits.
pub(crate) fn adjust_usage_tx(
    tx: &mut SingleWriterWriteTx,
    local: &SingleWriterTxKeyspace,
    d_bytes: i64,
    d_files: i64,
) -> Result<(), MetaError> {
    if d_bytes == 0 && d_files == 0 {
        return Ok(());
    }
    USAGE_NOTE.with(|c| {
        if let Some((b, f)) = c.get() {
            c.set(Some((b + d_bytes, f + d_files)));
        }
    });
    let bytes = kv_get_i64(tx, local, KV_USAGE_BYTES)?.unwrap_or(0) + d_bytes;
    let files = kv_get_i64(tx, local, KV_USAGE_FILES)?.unwrap_or(0) + d_files;
    kv_set_tx(tx, local, KV_USAGE_BYTES, &bytes.to_string());
    kv_set_tx(tx, local, KV_USAGE_FILES, &files.to_string());
    Ok(())
}

fn kv_get_i64(
    r: &impl Readable,
    ks: &SingleWriterTxKeyspace,
    key: &str,
) -> Result<Option<i64>, MetaError> {
    match kv_get_tx(r, ks, key)? {
        Some(s) => s
            .parse()
            .map(Some)
            .map_err(|_| MetaError::Invalid(format!("{key} is not an i64"))),
        None => Ok(None),
    }
}

/// `CONSTELLATION_META_CACHE_BYTES`, default 256 MiB (plan 29's
/// benchmarked configuration).
fn cache_bytes() -> u64 {
    std::env::var("CONSTELLATION_META_CACHE_BYTES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(256 * 1024 * 1024)
}

/// `min(available_parallelism, 16).max(4)` — fjall 3's own default
/// (`min(cores, 4)`) falls behind on compaction under churn (plan 29's
/// `RESULTS.md`); this is the benchmarked configuration.
fn worker_threads() -> usize {
    std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(4)
        .clamp(4, 16)
}

/// Point-read-heavy: `expect_point_read_hits` (skip building a filter on
/// the last, largest level), a non-zero hash-ratio for data blocks
/// (point reads that hit the hash index skip the binary search), and
/// L0-L2 filter/index blocks pinned resident.
fn ns_options() -> KeyspaceCreateOptions {
    KeyspaceCreateOptions::default()
        .expect_point_read_hits(true)
        .data_block_hash_ratio_policy(HashRatioPolicy::all(0.5))
        .filter_block_pinning_policy(PinningPolicy::new([true, true, true, false]))
        .index_block_pinning_policy(PinningPolicy::new([true, true, true, false]))
}

/// Tests: told `(key, value)` just before a horizon write reaches the store.
#[cfg(test)]
pub(crate) type HorizonWriteHook =
    std::sync::Arc<dyn Fn(&'static str, constellation_types::clock::WaitMs) + Send + Sync>;

/// [`Meta::before_the_core_for_tests`].
#[cfg(any(test, feature = "test-util"))]
pub struct BeforeTheCore<'a>(&'a Meta);

#[cfg(any(test, feature = "test-util"))]
impl Drop for BeforeTheCore<'_> {
    fn drop(&mut self) {
        self.0.note_core_started();
    }
}

/// fjall-backed [`crate::MetaStore`].
pub struct Meta {
    pub(crate) db: gate::GatedDb,
    pub(crate) ns: SingleWriterTxKeyspace,
    pub(crate) atime: SingleWriterTxKeyspace,
    pub(crate) orphans: SingleWriterTxKeyspace,
    pub(crate) journal_ks: SingleWriterTxKeyspace,
    pub(crate) atime_journal: SingleWriterTxKeyspace,
    pub(crate) local: SingleWriterTxKeyspace,
    pub(crate) pending_upload: SingleWriterTxKeyspace,
    pub(crate) pending_upload_by_ino: SingleWriterTxKeyspace,
    pub(crate) chunk_ref: SingleWriterTxKeyspace,
    pub(crate) chunk_ref_by_ino: SingleWriterTxKeyspace,
    pub(crate) xattr_by_name: SingleWriterTxKeyspace,
    /// `ino BE -> flags | parent BE | name`: each inode's primary name,
    /// kept by the `ns` funnel ([`primaries`]). Local derived state.
    pub(crate) primaries: SingleWriterTxKeyspace,
    pub(crate) scratch: SingleWriterTxKeyspace,
    /// The publishes out of `scratch` that are not over.
    scratch_publishes: scratch_publish::Publishes,
    /// Plan 29 M2: `key -> counter: u64 BE`, the set of `ns` keys changed
    /// since the last publish observed them. Every write to `ns` records
    /// its key here in the same transaction (centralised in the `ns`
    /// write helpers — see `store::ns::Dirty`), so a publish's read set
    /// is exactly this keyspace rather than something re-derived from
    /// the journal.
    pub(crate) dirty: SingleWriterTxKeyspace,
    pub(crate) pins: SingleWriterTxKeyspace,
    pub(crate) epochs: SingleWriterTxKeyspace,
    pub(crate) reintegration: SingleWriterTxKeyspace,
    /// Plan 30 §M3a speculation log (`store::spec`): `spec_seq(8 BE) ->
    /// postcard(SpecRow)`, every captured application to `ns` ahead of
    /// (or, for `Foreign` rows, while older speculation is outstanding
    /// alongside) the durable log, with the before-images to undo it.
    pub(crate) spec: SingleWriterTxKeyspace,
    /// Plan 30 §M3a: `spec_seq(8 BE) -> postcard(LiveEntry)`, the
    /// outstanding (unretired, unstranded) shadow and hint entries —
    /// what the tailer's stranding check, the publish rule and `status`
    /// read, without decoding `spec` rows.
    pub(crate) spec_live: SingleWriterTxKeyspace,
    /// Plan 30 §M3a: `spec_seq(8 BE) -> postcard(QueuedReplay)`, stranded
    /// ops rolled back and queued for replay by rid, in original order.
    pub(crate) pending_replay: SingleWriterTxKeyspace,
    /// Plan 30 §M3b: `first_journal_seq(8 BE) -> postcard(JournalTx)`, one
    /// row per journaled transaction still in `journal` (see
    /// `store::local`). Removed with the transaction's journal rows when
    /// they ship, or when a deposition strands them.
    pub(crate) journal_tx: SingleWriterTxKeyspace,
    /// `gen(8 BE) ++ idx(8 BE) ++ first_journal_seq(8 BE) -> ()`: the
    /// `journal_tx` rows of a delegation origin (`gen` != 0), by origin
    /// (`store::local::put_journal_origin`). Written and removed with the
    /// `journal_tx` row in the same transaction, so a delegate's stream
    /// from an index, or whether one transaction of it is still here, is
    /// a seek, not a walk of every outstanding row.
    pub(crate) journal_origin: SingleWriterTxKeyspace,
    /// Where each generation's live `journal_origin` keys start
    /// (`store::local::OriginFloors`).
    pub(crate) origin_floors: std::sync::Mutex<local::OriginFloors>,
    pub(crate) blobs: SingleWriterTxKeyspace,
    /// Plan 28 §S1b: `dir_ino(8 BE) -> block_start(8 BE) ++ used(4 BE)`,
    /// the per-directory ino allocation cursor `alloc_ino_tx` reads and
    /// advances. Node-local only — never journaled or replicated, since
    /// it is pure allocation policy and every node has its own disjoint
    /// ino-prefix range to draw blocks from.
    pub(crate) ino_alloc: SingleWriterTxKeyspace,
    /// Plan 30 §M2: `Rid::to_key() -> position(8 BE) ++
    /// recorded_at_ms(8 BE)`, plus `ROW_TAG_REFUSED ++ code(2 BE)` for a
    /// refused rid (`encode_completed_row`, `encode_refused_row`); position
    /// 0 means the outcome came from the log. Node-local
    /// and replicated-but-unpublished, like `spec`/`pins`/`epochs` —
    /// never touches `ns`/`dirty`, never appears in `dump_replicated`,
    /// but (unlike those ephemeral ones) is populated by replaying the
    /// durable log (`LogRecord::Completed`), so it survives a
    /// re-bootstrap the same way `ns` itself does.
    pub(crate) completed: facts::Completed,
    /// Plan 30 §M9: the journal transactions this node holds as a
    /// synchronous backup for the holder it backs (`store::backup`).
    pub(crate) backup_tail: SingleWriterTxKeyspace,
    /// Plan 30 §M2 holder dedup: the in-memory "recent outcomes" map for
    /// ops this node executed as holder but has not yet shipped.
    /// Deliberately not a keyspace — it is volatile by design (lost on
    /// restart; that's fine, an already-shipped completion is covered by
    /// `completed`/the log instead).
    ///
    /// Keyed `(node, incarnation) -> (seq -> records)` rather than a
    /// flat list: `recent_outcome`/`remember_outcome` are on the hot
    /// path (every forwarded execution checks this before running), so
    /// a lookup must not scan every other requester's in-flight ops to
    /// find this one's — that turned an O(1)-ish operation into an
    /// O(total in-flight across every requester) one under concurrent
    /// load, which is exactly where the plan's own "forwarded latency
    /// within ±10%" measurement caught it (a flat `Vec` regressed
    /// several `meta-bench` 3-node configs by 20-45%). The inner
    /// `BTreeMap` also makes `forget_dead_recent`'s walk of the rids at
    /// or below a floor a range, not a scan of the bucket.
    pub(crate) recent: std::sync::Mutex<RecentOutcomes>,
    /// The own positions of `completed` rows that `recent` entries may be
    /// dropped at (`RecentPositions`). Lock order: the writer lock, then
    /// `recent`, then this one; it is a leaf.
    pub(crate) recent_pos: Arc<RecentPositions>,
    /// ADR-88 (DF0): the latest floor and pins a forward of each requester
    /// incarnation carried here (`store::floor`). Volatile like `recent`:
    /// the logged floors, in `local`, are what survives a restart.
    pub(crate) recent_over_cap: AtomicU64,
    /// ADR-88: outcomes may have been trimmed that this store does not know
    /// of (`store::trims`; the durable entry is in `local`).
    pub(crate) trims_known: std::sync::atomic::AtomicU8,
    /// `store::trims`: the log or this journal has an `Unvouched` row.
    pub(crate) any_unvouched: AtomicBool,
    /// Own ops whose streamed row was adopted in place since the last
    /// [`Meta::refresh_replayable`].
    pub(crate) adopted_own: std::sync::Mutex<Vec<crate::rid::Rid>>,
    pub(crate) floors:
        std::sync::Mutex<std::collections::HashMap<(u64, u32), crate::floor::FloorPins>>,
    /// Plan 30 §M3b: the lease epoch this node currently executes under
    /// as holder, 0 when it holds none. Written by the lease layer
    /// (`cli::lease::LeaseKeeper`, through [`Self::holder_epoch_cell`])
    /// the moment a CAS makes this node the holder — before the takeover
    /// gate runs — and cleared when it releases or is deposed. Two things
    /// read it: holder capture stamps every `Local` speculation row with
    /// it (`store::local`), and [`Self::install_shadow`] refuses to
    /// install a forward reply accepted at a lower epoch (the op is
    /// queued for replay instead).
    pub(crate) holder_epoch: Arc<AtomicU64>,
    /// A node's driver runs on this store ([`Self::note_served`]).
    served: AtomicBool,
    /// An authority core leads this store ([`Self::note_core_started`]).
    pub(crate) core_started: AtomicBool,
    /// Plan 43 C3: at least the last journal seq of any delegation row this
    /// node journaled as a root (`appended`: a root's append, a takeover gate's
    /// re-applied tail or re-append), 0 when it never did since the open
    /// and its journal held none then. A cheap gate for
    /// [`Self::holder_append_of`]: a plain delegate never pays its seek.
    pub(crate) holder_append_tip: AtomicU64,
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) premise_refused_once: std::sync::atomic::AtomicBool,
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) append_rule_off: std::sync::atomic::AtomicBool,
    /// Tests only: the changes that a drop took out and of which this node had a copy, since it
    /// was opened.
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) had_a_copy: std::sync::Mutex<std::collections::HashSet<crate::Rid>>,
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) root_change_rule_off: std::sync::atomic::AtomicBool,
    /// ADR-59 part B (D3): whether a drop plan may be stored here, as
    /// `generation << 1 | maybe`. Every write of a plan bumps the generation
    /// and sets `maybe` twice: in its transaction, before the commit, and
    /// again once the transaction has committed
    /// ([`Self::after_drop_plan_commit`]). A reader that finds no plan clears
    /// `maybe` only if the generation it loaded before its scan is unchanged.
    /// So a reader may clear it while a write is in flight (its scan did not
    /// see the uncommitted plan), but the write's second bump sets it again
    /// before the writer returns: from then on every reader scans. Starts
    /// `maybe` (the first read after the open finds out).
    /// [`Self::drop_plan_names_rid`] costs one atomic load on a node with no
    /// plan (every answer the emission gate lets out asks it).
    pub(crate) drop_plans_state: AtomicU64,
    /// A plan was written in the transaction being committed: the commit's
    /// second bump of `drop_plans_state` is owed.
    pub(crate) drop_plan_written: AtomicBool,
    /// Whether a failed read of the drop plans has been warned of (once).
    pub(crate) drop_plan_read_warned: AtomicBool,
    /// Tests only (`test-util`): how many of this store's next
    /// `journal_is_empty` / `journal_len` / `journal_own_gens` reads fail with an I/O error
    /// ([`Meta::fail_journal_emptiness_reads_for_tests`]). Per store, not per
    /// thread: the release guard reads the journal on a spawned task.
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) journal_read_faults: std::sync::atomic::AtomicU32,
    /// Tests only (`test-util`): how many of this store's next
    /// [`Meta::released_whole`] reads fail with an I/O error
    /// ([`Meta::fail_released_whole_reads_for_tests`]).
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) released_mark_faults: std::sync::atomic::AtomicU32,
    /// Tests only: how many of the next logged-floor reads fail
    /// ([`Meta::fail_floor_reads_for_tests`]).
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) floor_read_faults: std::sync::atomic::AtomicU32,
    /// Tests only: how many of the next [`Meta::mark_released_whole`] calls
    /// fail before writing anything
    /// ([`Meta::fail_released_whole_writes_for_tests`]).
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) released_mark_write_faults: std::sync::atomic::AtomicU32,
    /// Tests only: how many of the next [`Meta::mark_released_whole`] calls
    /// fail between the commit and the sync
    /// ([`Meta::fail_released_whole_syncs_for_tests`]).
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) released_mark_sync_faults: std::sync::atomic::AtomicU32,
    /// Unit tests of the tree publisher only: publish `ns` as it stands
    /// though this node's unshipped journal holds uncaptured writes
    /// (`Meta::publish_basis_at`). Never set by the daemon.
    pub(crate) publish_unshipped: AtomicBool,
    /// Plan 30 §M12: whether the delegation table names any live
    /// delegation (`delegation::note_table_tx` raises it, and
    /// `Meta::lower_deleg_any` lowers it after the commit): the
    /// root's FUSE fast path reads this atomic before it looks at the
    /// table at all, so a cluster without delegations pays nothing.
    pub(crate) deleg_any: AtomicBool,
    /// A transaction emptied the table since the last `Meta::lower_deleg_any`.
    pub(crate) deleg_emptied: AtomicBool,
    /// Plan 46 M1.3 step 15b (ADR-64): a node-local `deleg_own_cut` key was
    /// written here (or found at open). Lowered when the last key is cleared
    /// (`own_cut_gens` empty): while it is clear,
    /// [`Meta::delegation_table`] is the raw fold with no look at the keys.
    pub(crate) own_cut_any: AtomicBool,
    /// Whether `store::ended_dirs` may have a row.
    ended_dirs_any: AtomicBool,
    /// WP6.2b: a `deleg_released_whole` mark may exist (raised before a
    /// commit that writes one, and at open when one is found). It gates the
    /// *clear* at the ack of a shipped own end only, never the install
    /// loop's read (a flag lowered before a failed clear would fail open);
    /// a scan that finds no mark lowers it.
    pub(crate) released_whole_any: AtomicBool,
    /// Tests only: shipped rows the released-whole clear decoded
    /// ([`Meta::clear_rows_decoded_for_tests`]).
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) clear_rows_decoded: std::sync::atomic::AtomicU64,
    /// The generations a `deleg_own_cut` key is held for (kept beside the
    /// keys: raised before the commit that writes one, lowered with the
    /// transaction that clears the last subtree of a generation):
    /// `own_cut_any` comes down with the last of them.
    pub(crate) own_cut_gens: std::sync::Mutex<std::collections::BTreeSet<u64>>,
    /// Executions the store refused because they touch a subtree this node's
    /// stream cut (ADR-64's fence, `deleg_exec_in_cut`); read by
    /// [`Meta::take_deleg_exec_in_cut`].
    deleg_exec_in_cut: AtomicU64,
    /// Plan 30 §M12: the root's FUSE fast path holds this *shared*
    /// from its ownership check through its execution; a transaction
    /// that journals a `DelegateNode` or `DelegateNodeEnded` record here
    /// (`apply_records_journaled_completing`, the root's grant) holds it
    /// *exclusively*. So a fast-path write that checked the table
    /// before a grant is journaled before the grant's record, and one
    /// checking after it sees the grant — the root never executes,
    /// behind a delegate's back, a name the log has just given away
    /// (harness `chaos-soak-4` under the placement: double winners).
    pub(crate) deleg_gate: std::sync::RwLock<()>,
    /// The ownership reads that failed, and the fence of a store fault
    /// ([`store_fault`]).
    pub(crate) fault: Arc<store_fault::FaultState>,
    /// The rows whose readers hold because they cannot be read.
    pub(crate) unreadable: held_reads::Unreadable,
    /// Plan 30 §M4: what the last ship plan held back behind an
    /// unrecoverable pending chunk (`store::held`), for `status`.
    pub(crate) held: std::sync::Mutex<held::HeldSummary>,
    /// Whether `held` may be non-default, so a ship with nothing poisoned
    /// does not take its lock (plan 30 §M4 round 2).
    pub(crate) held_any: AtomicBool,
    /// ADR-59: shipped rows of this node that the publisher's log-prefix
    /// view could not place (`spec::local_before_images_from`): a shipped
    /// row that wrote, or merged, a key an older outstanding row wrote
    /// exclusively. The ship planner makes this unreachable; expected 0.
    pub(crate) publish_unplaced: AtomicU64,
    /// ADR-59: the persisted `KV_ACKED_LOST_TOTAL`, mirrored.
    pub(crate) acked_lost: AtomicU64,
    /// ADR-59 part B: the last drops this process applied (a bounded
    /// account, drained by [`Meta::take_applied_drops`]): the simulation's
    /// oracle reads what a drop did also when the dropper restarted between
    /// its decision and its apply and the operator's command never heard.
    pub(crate) applied_drops: std::sync::Mutex<Vec<held::DroppedHeld>>,
    /// ADR-59's negative control (the simulation's
    /// `parent_taint_conservative`): the ship rule treats a directory's
    /// merged attributes as exclusive writes again and `repair drop-held`
    /// rolls back everything that depends on the seeds, as before the ADR.
    pub(crate) parent_taint_conservative: AtomicBool,
    /// The decoded replay queue at its last read generation
    /// (`Meta::queue_snapshot`).
    pub(crate) queue_cache: std::sync::Mutex<Option<std::sync::Arc<spec::QueueSnapshot>>>,
    /// Plan 30 §M5: the dentries and inodes this node's *unshipped*
    /// journal touched, kept in memory so a forward reply can say whether
    /// the holder evaluated the op behind unshipped work on the same keys
    /// (`Meta::unshipped_overlaps`). Fed by `mutate::execute` — every
    /// journaled op, the FUSE fast path included — and cleared the moment
    /// the journal ships out completely, unless a row was noted since the
    /// ship's acknowledgement looked (`unshipped_gen`). Conservative when
    /// it is stale (a key stays until the next full ship), never
    /// permissive.
    pub(crate) unshipped: std::sync::Mutex<crate::replay::TouchSet>,
    /// How many times `unshipped` was added to, bumped under its lock: a
    /// ship's acknowledgement reads it under the store's write lock and
    /// clears only if no row was noted since ([`Meta::clear_unshipped_since`]).
    pub(crate) unshipped_gen: AtomicU64,
    /// Plan 30 §M9, per row: for each key of `unshipped`, an upper bound
    /// on the journal seq of the rows that touched it (see
    /// [`UnshippedSeqs`]), so a gated holder's read waits for the rows it
    /// would observe, not for every row. Cleared with `unshipped`.
    pub(crate) unshipped_seqs: std::sync::Mutex<UnshippedSeqs>,
    /// What the outstanding journal transactions of a delegation origin
    /// (`gen` != 0: a delegate's own stream rows, a root's appended ones)
    /// may touch, kept in memory so a tailed segment that touches none of
    /// them does not read every one ([`spec::DelegRows`]). Conservative
    /// when stale, never permissive.
    pub(crate) deleg_rows: std::sync::Mutex<spec::DelegRows>,
    /// Plan 30 §M9 round 2: a lower bound on every live `backup_tail`
    /// key, `(epoch, first)`, so a trim scans the live tail and not the
    /// tombstones of everything trimmed before it (`Meta::backup_trim`).
    /// `None`: unknown (fresh open, or cleared), the next trim scans
    /// from the start and establishes it.
    pub(crate) backup_tail_floor: std::sync::Mutex<Option<(u64, u64)>>,
    /// ADR-59 review 3 (S1): an upper bound `(epoch, last)` on where every
    /// live `backup_tail` span of `epoch` ends, so an append past it (the
    /// steady state) skips the overlap probes (`Meta::backup_append`).
    /// `None`: unknown (fresh open, or cleared), the next append of a
    /// span that overlaps nothing it knows of probes and establishes it.
    pub(crate) backup_tail_top: std::sync::Mutex<Option<(u64, u64)>>,
    /// Plan 43 C1-4: this node holds a member copy (`store::member`); the
    /// segment path reads it before looking for one.
    pub(crate) any_member_copy: std::sync::atomic::AtomicBool,
    /// [`aside`]: rows that may have been answered and are not in the log.
    pub(crate) kept_aside: SingleWriterTxKeyspace,
    /// Entries of it read to see whether a change is listed already.
    aside_entry_reads: std::sync::atomic::AtomicU64,
    /// `kept_aside` holds an entry (answered ones too).
    pub(crate) any_kept_aside: std::sync::atomic::AtomicBool,
    /// Entries of it the log has not spoken of (or more).
    pub(crate) open_kept_aside: std::sync::atomic::AtomicU64,
    /// Their requests (or more).
    pub(crate) open_aside_rids: std::sync::Mutex<std::collections::HashSet<crate::Rid>>,
    /// Entries written to `kept_aside`, and gone since the log showed them.
    pub(crate) aside_moved: std::sync::atomic::AtomicU64,
    pub(crate) aside_gone: std::sync::atomic::AtomicU64,
    /// Those of them whose number a drop named for another change.
    pub(crate) numbers_reused: std::sync::atomic::AtomicU64,
    /// The outcomes of the segments applied while a tail row was stored.
    pub(crate) shipped_now: std::sync::Mutex<aside::Now>,
    /// Per epoch, where the trimmed rows of its tail end that wait for this
    /// replica to read the log (`store::backup`, the trimmed mark).
    pub(crate) backup_marks: std::sync::Mutex<std::collections::BTreeMap<u64, backup::TailMark>>,
    /// Held by whoever moves a mark, from reading it to setting
    /// `backup_marks` after the commit. Taken before every other lock of the
    /// tail and before the write transaction.
    pub(crate) backup_mark_writes: std::sync::Mutex<()>,
    /// ADR-59 part B (D2): some identity is retired (`retired:` keys, a
    /// `DropHeld` applied or shipped): the copy stores consult the set only
    /// then (one atomic read per batch otherwise).
    pub(crate) any_retired: std::sync::atomic::AtomicBool,
    /// ADR-59 part B (drop contiguity): some stream position is filled by a
    /// `DropHeld` (`deleg_fill:` keys): a raise of a generation's log index
    /// looks for a fill above it only then.
    pub(crate) any_stream_fill: std::sync::atomic::AtomicBool,
    /// The index of the persisted read holds (`read_hold:` keys,
    /// `store::member::HeldCopy`, ADR-57): what [`Meta::member_copy_touches`]
    /// consults.
    pub(crate) held_copies: std::sync::Mutex<Vec<member::HeldCopy>>,
    /// `held_copies` is not empty (one atomic load per read when it is).
    pub(crate) any_held_copy: std::sync::atomic::AtomicBool,
    /// [`Meta::publish_waits_for_drop`]: the journal seq of the drop, 0 for
    /// none.
    pub(crate) publish_waits_drop: AtomicU64,
    /// [`Meta::facts_unreadable`].
    pub(crate) facts_unreadable: AtomicU64,
    /// How long a read of a held key waits before it is refused, ms
    /// ([`Meta::set_read_hold_span`]).
    pub(crate) read_hold_span_ms: AtomicU64,
    /// [`Meta::strict_wait_span`], in milliseconds.
    pub(crate) strict_wait_span_ms: AtomicU64,
    /// Reads refused after the span, and holds an operator's abandon
    /// released, since the process start.
    pub(crate) read_holds_refused: AtomicU64,
    pub(crate) read_holds_abandoned: AtomicU64,
    /// [`Meta::held_copy_now_ms`] of the last refusal warning (rate limit).
    pub(crate) held_copy_last_warn_ms: std::sync::atomic::AtomicI64,
    /// Plan 46 M0.4: ships of a `Local` row whose index this node assigned
    /// under a generation the table does not list and that has no void cut
    /// (`Meta::note_unjustified_ship`). Must stay 0.
    pub(crate) ship_unjustified: AtomicU64,
    /// [`Meta::control_rows_again`].
    pub(crate) control_rows_again: AtomicU64,
    /// ADR-55 (M1): an upper bound of the journal seq of the latest
    /// transaction that is not a delegate-stream row (`Meta::journal_root_bound`):
    /// raised by every such journaling, and read once from the journal at
    /// the open. Below the shipped watermark, no root row of the journal is
    /// unshipped, and the scan is skipped.
    pub(crate) root_tx_hint: AtomicU64,
    /// 0: this node's journal has no unshipped row an op of a stream held here
    /// could rest on. Else the highest journal seq one was given
    /// (`Meta::note_possible_cause`), raised before its commit.
    pub(crate) causes_tip: AtomicU64,
    /// How many looks the journal took for such a row (the cost tests).
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) cause_looks: AtomicU64,
    /// How many looks the replay queue took for one.
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) queue_looks: AtomicU64,
    /// Tests: how often the replay queue was decoded (`Meta::queue_snapshot`).
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) queue_builds: AtomicU64,
    /// Tests: how often it was asked for.
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) queue_reads: AtomicU64,
    /// Through this journal seq no row that is not a delegate-stream row and
    /// changed a name is left unshipped (`Meta::unshipped_root_change`'s memo).
    pub(crate) root_changes_clear: AtomicU64,
    /// By tenure and journal seq, each such row a strand took back
    /// (`Meta::stranded_causes`). (In memory: so are the ops that rest on it.)
    pub(crate) root_changes_stranded: std::sync::Mutex<
        std::collections::BTreeMap<u64, std::collections::BTreeMap<u64, premise::TakenBack>>,
    >,
    pub(crate) root_changes_were_stranded: AtomicBool,
    /// Whether the replay queue may hold an undecided change of this node's own
    /// (`Meta::taken_back_ahead`): raised before the entry's commit, and at the
    /// open.
    pub(crate) replays_queued: AtomicBool,
    /// How many times a ship plan, a retirement or an ack took a held-set
    /// path (plan 30 §M4 round 2). Only ever moves while something is
    /// poisoned or held; the cost tests in `store::local` pin that it stays
    /// at zero otherwise.
    pub(crate) held_work: AtomicU64,
    /// Chunk metered-own-rows: per forwarding node, the ship rule's blame
    /// walk kept between answers (`held::BlameCache`).
    pub(crate) blame_cache: std::sync::Mutex<std::collections::HashMap<u64, held::BlameCache>>,
    /// What says whether a row's chunks are in S3 when it leaves
    /// (`store::ship_gate`).
    pub(crate) ship_gate: std::sync::RwLock<Option<Arc<dyn ship_gate::ShipGate>>>,
    /// Rows left the journal without their holds being released
    /// ([`Meta::settle_ship_holds`] looks for them).
    pub(crate) ship_holds_stale: std::sync::atomic::AtomicBool,
    /// Plan 30 §M6: positions, the `observed` watermark and the read
    /// wait (`crate::session`).
    pub(crate) session: crate::session::SessionState,
    /// Plan 30 §M8: read delegations, both sides (`crate::readdeleg`).
    pub(crate) read_delegations: crate::readdeleg::ReadDelegations,
    /// Plan 43 C7a: the end, on this process's wait clock, of the last
    /// promise this process issued or loaded from its persisted stamp
    /// ([`Meta::promise_issue`], [`Meta::load_promise_issued`]), for the join
    /// gate ([`Meta::promise_join_begin`]): a promiser waits its promise out
    /// on a clock a wall step cannot move. `None`: not loaded yet (the first
    /// use loads it from the persisted stamp).
    pub(crate) promise_issued_wait: std::sync::Mutex<Option<constellation_types::clock::WaitMs>>,
    /// Plan 43 C7a: the persisted horizons of this process (the read-grant
    /// and lock-grant keys) as far as they are known, on its wait clock: the
    /// latest of what the previous process left (loaded at start) and what
    /// this one wrote. A write never lowers what the stored value required,
    /// and a graceful shutdown clears a horizon that has passed
    /// ([`Meta::clear_passed_horizons`]).
    pub(crate) horizon_wait: std::sync::Mutex<
        std::collections::HashMap<&'static str, constellation_types::clock::WaitMs>,
    >,
    /// The writer of each persisted horizon key (the read-grant, lock-grant
    /// takeover-floor and delegate read-grant keys, in [`Meta::horizon_writer`]'s order): the
    /// highest value written to it and not cleared, held across the read of
    /// that value, the `kv_set` and the update, so writes of one key reach
    /// the store in value order whichever threads make them ([`Meta::note_horizon`]).
    pub(crate) horizon_written: [std::sync::Mutex<constellation_types::clock::WaitMs>; 4],
    /// Per horizon key (same order): its stored value could not be read at
    /// start, so `horizon_written` holds the fallback the caller waits
    /// instead and nothing of it is on disk. The next write of the key
    /// stores at least that fallback ([`Meta::note_horizon`]), so that no
    /// write lowers what the unreadable value may have said.
    pub(crate) horizon_unverified: [std::sync::atomic::AtomicBool; 4],
    /// The same for the promise ([`Meta::load_promise_issued`]).
    pub(crate) promise_unverified: std::sync::atomic::AtomicBool,
    /// Tests: told `(key, value)` just before a horizon write reaches the
    /// store, to hold a writer there.
    #[cfg(test)]
    pub(crate) horizon_write_hook: std::sync::Mutex<Option<HorizonWriteHook>>,
    /// Plan 46 M1.2 step 8b review: the generations whose `DelegateNode` an
    /// ungated streamed spec entry carries, by the entry's spec seq (an
    /// entry is immutable and its seq never reused), so the retry tick of a
    /// parked install decodes a row once ([`Meta::uncommitted_streamed_grants`]).
    pub(crate) streamed_grant_gens: std::sync::Mutex<std::collections::BTreeMap<u64, Vec<u64>>>,
    /// Simulation oracle: the highest `DelegateNodeGroup` version this replica ever
    /// applied per generation (the group row goes with the generation, so
    /// the store alone cannot say which version a row of an ended
    /// generation was journaled under: [`Meta::deleg_group_top`]).
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) deleg_group_top: std::sync::Mutex<std::collections::BTreeMap<u64, u64>>,
    /// Simulation oracle: each `DelegateNodeGroup` version this replica applied per
    /// generation with the journal's next seq at that moment (a row whose
    /// first seq is at or past it was journaled under the version or a later
    /// one: [`Meta::deleg_group_at`]).
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) deleg_group_history:
        std::sync::Mutex<std::collections::BTreeMap<u64, Vec<(u64, u64)>>>,
    /// Plan 30 §M14: lock grants (sequencer side), grants held and local
    /// locks (node side) (`crate::locks`).
    pub(crate) locks: crate::locks::LockTables,
    /// Plan 30 §M7: told the records of every foreign segment this replica
    /// applied (the daemon invalidates the kernel's FUSE caches for what
    /// they touched, so another node's write is visible without waiting
    /// out the attribute/entry TTL).
    foreign_apply_hook: std::sync::OnceLock<ForeignApplyHook>,
    /// Tests only: told of each delegate row a recall dropped from the
    /// journal (`gen`, `idx`, the row's rid). ADR-57 P5: a recall only drops
    /// rows nobody was told were committed.
    #[cfg(any(test, feature = "test-util"))]
    recall_drop_hook: std::sync::OnceLock<RecallDropHook>,
    /// Tests only: called by `reap_completed_holds` between the check that
    /// found holds back and the write transaction that removes them.
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) reap_hook: std::sync::OnceLock<Box<dyn Fn() + Send + Sync>>,
    /// Plan 42 §5.1.5: told what every stranding pass rolled back
    /// ([`Meta::set_rollback_hook`]), and what it has not been told yet.
    rollback_hook: std::sync::OnceLock<RollbackHook>,
    /// The rows noted and not reported yet, by the thread whose pass
    /// noted them: a pass notes inside its transaction and reports after
    /// its commit on the same thread, so another thread's report never
    /// takes rows of a transaction that has not committed.
    rolled_back: std::sync::Mutex<Vec<(std::thread::ThreadId, RolledBack)>>,
    /// Generations a stranding pass made live again (their journaled end
    /// rolled back), per thread, until its transaction committed
    /// ([`Meta::stage_unvoid`], [`Meta::report_rolled_back`]).
    staged_unvoids: std::sync::Mutex<Vec<(std::thread::ThreadId, u64)>>,
    /// The generations a pass took own rows of back, per thread
    /// ([`Self::stage_own_rows_gone`]).
    staged_own_gone: std::sync::Mutex<Vec<(std::thread::ThreadId, u64)>>,
    /// Member copy rows a transaction took out, per thread, until it
    /// committed ([`Meta::flush_held_releases`]).
    pub(crate) staged_releases:
        std::sync::Mutex<Vec<(std::thread::ThreadId, member::StagedRelease)>>,
    /// Holds a transaction indexed in memory before its commit, per thread,
    /// until it committed ([`Meta::hold_row_tx`], [`Meta::flush_held_releases`]):
    /// one whose key is not in the committed set then (the transaction was
    /// dropped) leaves the index.
    pub(crate) staged_holds: std::sync::Mutex<Vec<(std::thread::ThreadId, u64, u64)>>,
    /// Bumped whenever a hold is indexed: a read that waited and read
    /// compares it ([`Meta::hold_raced`]).
    pub(crate) hold_epoch: AtomicU64,
    /// A hold whose row is back (its rid is completed here) was seen and not
    /// reaped yet ([`Meta::reap_completed_holds`]).
    pub(crate) reap_needed: std::sync::atomic::AtomicBool,
    /// Tests only: where the age (ms, the node's wait clock) of each hold at
    /// its release is noted ([`Meta::set_hold_lifetime_sink`]).
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) hold_lifetime_sink:
        std::sync::Mutex<Option<std::sync::Arc<std::sync::Mutex<Vec<u64>>>>>,
    /// Plan 45: `0x01` point reads made on behalf of a dentry — the read a
    /// hard-linked name's `Remote` entry costs, where a single-name entry
    /// answers from its copy ([`Meta::inode_reads`]).
    inode_reads: AtomicU64,
    /// Journal transaction heads decoded, and `Local` rows' touched keys
    /// read, on behalf of this node's outstanding journal
    /// ([`Meta::local_rows_read`]).
    local_rows_read: AtomicU64,
    /// Probes of the `dirty` keyspace for any entry ([`Meta::dirty_probes`]).
    dirty_probes: AtomicU64,
    /// Scans of a generation's unshipped holder appends
    /// ([`Meta::holder_scans`]).
    holder_scans: AtomicU64,
    /// Plan 46 M1.2 step 14's negative control, never set in production
    /// (`Config::deleg_append_replay`): a stranding pass queues a root's
    /// append of a delegate's row for replay.
    deleg_append_replay: std::sync::atomic::AtomicBool,
    /// Plan 46 M1.2 step 4: records of a delegate's transaction the root's
    /// append journaled but could not apply (a tolerant apply; the sim
    /// fails a seed that has any), not yet taken by the core
    /// ([`Meta::take_deleg_append_skipped`]).
    deleg_append_skipped: AtomicU64,
    /// Appended rows with a rid whose records carry no `Completed` or
    /// `Refused` for it, or that could run again and complete no rid
    /// ([`Meta::take_deleg_append_uncompleted`]).
    deleg_append_uncompleted: AtomicU64,
    /// Stream rows refused because the log refused their rid
    /// ([`Meta::take_deleg_append_over_refusal`]), and which (each counts
    /// once however often it is streamed again).
    deleg_append_over_refusal: AtomicU64,
    /// Off only under ADR-47's must-fail controls
    /// ([`Meta::set_append_over_refusal_stop`]).
    over_refusal_appends: AtomicBool,
    over_refusal_rows: std::sync::Mutex<std::collections::BTreeSet<(u64, u64)>>,
    /// Streams this process ended ([`Meta::end_stream_at_release`], a whole
    /// release row): no further execution in them.
    fenced_streams: std::sync::Mutex<std::collections::BTreeSet<u64>>,
    /// The highest inbox position per `(epoch, node)` this process journaled
    /// ([`Meta::journal_inbox_ack`]). It only spares a batch that is read
    /// again its second `InboxAck` rows; it answers nothing.
    journaled_acks: std::sync::Mutex<std::collections::HashMap<(u64, u64), (u64, u32)>>,
    /// Plan 40: dentries decoded by the directory reads (`readdir`,
    /// `readdir_after` and their scratch twins) — what a page costs
    /// ([`Meta::dentries_read`]).
    dentries_read: AtomicU64,
    /// Plan 32 §6.3: bumped (and the hook told) whenever a snapshot row
    /// may have appeared or gone, so the accounting index reconciles
    /// without polling the rows.
    snapshot_gen: AtomicU64,
    snapshot_hook: std::sync::RwLock<Option<SnapshotChangeHook>>,
    /// [`Meta::vacuum_churn`]: each churn keyspace's entry count right
    /// after its last vacuum.
    vacuum_baselines: std::sync::Mutex<std::collections::HashMap<&'static str, usize>>,
    usage: UsageTracker,
    /// How many times [`Meta::sync`] ran (M16: the tests pin that every
    /// safety-relevant write — a promise, an epoch join or ack, a seal, a
    /// grant horizon — requests one before it is acted on).
    syncs: AtomicU64,
    /// The writes of the sealed tenures, counted under the write lock, and the last one
    /// that a sync is known to cover ([`Meta::seal_tenure`]).
    seal_writes: AtomicU64,
    seal_writes_synced: AtomicU64,
    /// Concurrent [`Meta::sync`] calls share journal syncs (finding 14).
    sync_group: sync_group::SyncGroup,
    #[allow(dead_code)]
    path: Option<PathBuf>,
    /// How the mount extends its reserved ino range ([`Meta::set_ino_extender`]).
    ino_extender: std::sync::RwLock<Option<mount::InoExtender>>,
    ino_extension: std::sync::Mutex<mount::ExtensionGate>,
    /// The directory the files live in (a temporary store's too).
    #[cfg_attr(not(any(test, feature = "test-util")), allow(dead_code))]
    dir: PathBuf,
    /// [`Meta::close`] has run, or the open has not finished: `Drop` does
    /// not flush. An open that refuses the store (another format, a failed
    /// check) leaves it as it found it, its journals included.
    closed: AtomicBool,
    /// Tests only, once [`Meta::arm_power_loss_for_tests`] ran: each journal
    /// file's bytes as of the last completed [`Meta::sync`] (what a power
    /// loss would leave of it; fjall preallocates the files, so a length
    /// says nothing about what was written).
    #[cfg(any(test, feature = "test-util"))]
    synced_journals: std::sync::Arc<SyncedJournals>,
    /// Tests only: called, with this store, between the bootstrap marker's
    /// commit and its sync ([`Meta::set_marker_pause_for_tests`]).
    #[cfg(any(test, feature = "test-util"))]
    marker_pause: std::sync::Mutex<Option<MarkerPause>>,
}

/// See [`Meta::synced_journals`].
#[cfg(any(test, feature = "test-util"))]
type SyncedJournals = std::sync::Mutex<Option<std::collections::HashMap<PathBuf, Vec<u8>>>>;

/// See [`Meta::set_marker_pause_for_tests`].
#[cfg(any(test, feature = "test-util"))]
type MarkerPause = std::sync::Arc<dyn Fn(&Meta) + Send + Sync>;

/// The most journal bytes fjall keeps before it asks the keyspaces that
/// lag behind the oldest journal to flush (fjall's default is 512 MiB, its
/// minimum 64 MiB). `journal`, `journal_tx` and the like grow slowly, never
/// reach their memtable size and keep every sealed journal alive, so this
/// bound is also what a crash's reopen replays (about 13 s for 493 MB):
/// 128 MiB asks them every second rotation instead of every eighth.
const MAX_JOURNALING_SIZE: u64 = 128 * 1024 * 1024;

/// How long [`Meta::close`] waits for the flushes it asked for. A flush
/// that fails (a full disk) never finishes, and a close must not hang on it:
/// the journals stay, and the next open replays them.
const CLOSE_FLUSH_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);

/// [`Meta::vacuum_churn`] leaves a keyspace alone below this many
/// entries (tombstones included): scanning that many is cheap.
pub const VACUUM_MIN_ENTRIES: usize = 4096;

/// How long a vacuum waits for a flush. The next one tries again.
const VACUUM_FLUSH_WAIT: std::time::Duration = std::time::Duration::from_secs(60);

/// See [`Meta::set_recall_drop_hook`].
#[cfg(any(test, feature = "test-util"))]
pub type RecallDropHook = Box<dyn Fn(u64, u64, crate::rid::Rid) + Send + Sync>;

/// See [`Meta::set_foreign_apply_hook`].
pub type ForeignApplyHook = Box<dyn Fn(&[crate::record::LogRecord]) + Send + Sync>;

/// See [`Meta::set_rollback_hook`].
pub type RollbackHook = Box<dyn Fn(&[RolledBack]) + Send + Sync>;

/// A namespace row a stranding pass restored from its before-image
/// (plan 42 §5.1.5): an inode's record, or a directory entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RolledBack {
    Inode(constellation_fs_core::Ino),
    Dentry {
        parent: constellation_fs_core::Ino,
        name: String,
    },
    /// The whole namespace was replaced by one rebuilt from the log
    /// ([`Meta::replace_ns_from_rebuilt`]): any row may differ.
    Everything,
}

/// See [`Meta::set_snapshot_change_hook`].
pub type SnapshotChangeHook = Arc<dyn Fn() + Send + Sync>;

impl Meta {
    /// Plan 30 §M7: call `hook` with the records of every foreign segment
    /// applied from now on ([`Meta::note_foreign_applied`]). Set once; a
    /// second call is ignored.
    pub fn set_foreign_apply_hook(&self, hook: ForeignApplyHook) {
        let _ = self.foreign_apply_hook.set(hook);
    }

    /// Plan 42 §5.1.5: call `hook` with the namespace rows every stranding
    /// pass restores from their before-images from now on (a deposed
    /// holder's unshipped transactions, a takeover's or a recall's
    /// stranded speculation, `repair drop-held`), after the pass has
    /// committed. A rolled-back row returns to a value a frontend's kernel
    /// may have seen before the transaction — content and times, `ctime`
    /// included — while that kernel holds what the transaction wrote; no
    /// foreign apply reports it. Set once; a second call is ignored.
    /// Tests only: see the field. Set once; a second call is ignored.
    #[cfg(any(test, feature = "test-util"))]
    pub fn set_recall_drop_hook(&self, hook: RecallDropHook) {
        let _ = self.recall_drop_hook.set(hook);
    }

    pub fn set_rollback_hook(&self, hook: RollbackHook) {
        let _ = self.rollback_hook.set(hook);
    }

    /// A stranding pass is restoring `before`'s keys (inside its
    /// transaction): remembered until [`Self::report_rolled_back`].
    pub(crate) fn note_rolled_back<'a>(&self, keys: impl IntoIterator<Item = &'a [u8]>) {
        let me = std::thread::current().id();
        let mut out = self.rolled_back.lock().unwrap();
        for key in keys {
            match constellation_mtree::keys::Key::parse(key) {
                Ok(constellation_mtree::keys::Key::Inode { ino }) => {
                    out.push((me, RolledBack::Inode(ino)))
                }
                Ok(constellation_mtree::keys::Key::Dentry { parent_ino, name }) => out.push((
                    me,
                    RolledBack::Dentry {
                        parent: parent_ino,
                        name: String::from_utf8_lossy(name).into_owned(),
                    },
                )),
                // An xattr's or a reverse entry's row: its inode's record
                // changes with it (ctime), which is listed on its own.
                _ => {}
            }
        }
    }

    /// Tell the hook what this thread's stranding passes rolled back since
    /// its last call — after their transactions committed. Only the
    /// calling thread's rows: another thread's may belong to a transaction
    /// still open, and reported now they would be delivered (and the
    /// kernel's pages dropped and refetched) before the rollback is
    /// visible. A pass that failed before its commit leaves its rows here,
    /// reported with the thread's next one: an invalidation of something
    /// that did not change costs a refetch, a missing one a stale page.
    /// A stranding pass rolled back this root's journaled end of `gen`
    /// (inside its transaction): its session void is lifted
    /// (`SessionState::unvoid`) at the thread's next
    /// [`Self::report_rolled_back`], after the commit. A pass that failed
    /// before its commit leaves it for the thread's next one: lifting a
    /// void satisfies no wait, it can only make one.
    pub(crate) fn stage_unvoid(&self, gen: u64) {
        let me = std::thread::current().id();
        self.staged_unvoids.lock().unwrap().push((me, gen));
    }

    /// A stranding pass took own rows of stream `gen` out of the journal, with their
    /// effects: the thread's next [`Self::report_rolled_back`] brings the session down to
    /// what the node holds. (Not before the commit, as for a root's append: were the
    /// commit to fail, the rows would be there and [`crate::session::SessionState::deps`]
    /// would not name them. In between nobody orders a write by them: a takeover's gate
    /// runs on the core's own thread, and beside a rebuild no root tenure begins; what the
    /// node runs in the stream itself lands above the hole, where the stream is released
    /// and runs again.)
    pub(crate) fn stage_own_rows_gone(&self, gen: u64) {
        let me = std::thread::current().id();
        self.staged_own_gone.lock().unwrap().push((me, gen));
    }

    fn take_back_own_rows(&self) {
        let me = std::thread::current().id();
        let mut gens = std::collections::BTreeSet::new();
        self.staged_own_gone
            .lock()
            .unwrap()
            .retain(|&(thread, gen)| {
                if thread == me {
                    gens.insert(gen);
                }
                thread != me
            });
        if gens.is_empty() {
            return;
        }
        // (Under the writer lock: a new row is in the journal here, or comes later and
        // raises the stream again.)
        let _writer = self.db.write_tx();
        // What is there now, whatever became of the pass: it may have failed, or the
        // gate put rows back under their places.
        let lower = || {
            let heads = local::read_journal_tx_heads(&self.db.read_tx(), self)?;
            let own = own_rows(&heads);
            for &gen in &gens {
                let held = self.held_past(&own, gen, self.log_stream_idx(gen)?)?;
                self.session.lower_stream(gen, held);
            }
            Ok::<_, MetaError>(())
        };
        if let Err(error) = lower() {
            tracing::warn!(%error, "what is left of rolled back delegate rows could not be read: asked again");
            for gen in gens {
                self.stage_own_rows_gone(gen);
            }
        }
    }

    pub(crate) fn report_rolled_back(&self) {
        // Past the delegation-origin keys the pass removed. Takes the writer
        // lock when a floor is dirty: every caller is past its commit, with
        // no write transaction of its thread open.
        self.raise_origin_floors();
        // The holds of the copy rows this thread's transaction took out,
        // now that it committed.
        self.flush_held_releases();
        let me = std::thread::current().id();
        let gens: Vec<u64> = {
            let mut all = self.staged_unvoids.lock().unwrap();
            if all.is_empty() {
                Vec::new()
            } else {
                let (mine, others): (Vec<_>, Vec<_>) = std::mem::take(&mut *all)
                    .into_iter()
                    .partition(|(t, _)| *t == me);
                *all = others;
                mine.into_iter().map(|(_, g)| g).collect()
            }
        };
        for gen in gens {
            self.session.unvoid(gen);
        }
        self.take_back_own_rows();
        let rows: Vec<RolledBack> = {
            let mut all = self.rolled_back.lock().unwrap();
            if all.is_empty() {
                return;
            }
            let (mine, others): (Vec<_>, Vec<_>) = std::mem::take(&mut *all)
                .into_iter()
                .partition(|(t, _)| *t == me);
            *all = others;
            mine.into_iter().map(|(_, r)| r).collect()
        };
        if rows.is_empty() {
            return;
        }
        if let Some(hook) = self.rollback_hook.get() {
            hook(&rows);
        }
    }

    /// Plan 32 §6.3: call `hook` whenever a snapshot row may have been
    /// created or deleted (a local write, or any record replayed). It is
    /// a hint, called from inside the writer's path, so it must be cheap
    /// and must not block; it can fire before the change's transaction
    /// commits, so a listener reads the rows a moment later and keeps a
    /// periodic reconcile as the backstop. Replaces any previous hook.
    pub fn set_snapshot_change_hook(&self, hook: Option<SnapshotChangeHook>) {
        *self.snapshot_hook.write().expect("snapshot hook lock") = hook;
    }

    /// How many snapshot-row changes [`Meta::note_snapshot_change`] has
    /// seen: a cheap "did anything change since" check.
    pub fn snapshot_gen(&self) -> u64 {
        self.snapshot_gen.load(Ordering::Acquire)
    }

    pub(crate) fn note_snapshot_change(&self) {
        self.snapshot_gen.fetch_add(1, Ordering::AcqRel);
        let hook = self
            .snapshot_hook
            .read()
            .expect("snapshot hook lock")
            .clone();
        if let Some(hook) = hook {
            hook();
        }
    }

    /// A transaction that replaces the namespace is about to commit:
    /// remembered as [`Self::note_rolled_back`] does.
    pub(crate) fn note_replaced(&self) {
        let me = std::thread::current().id();
        let mut out = self.rolled_back.lock().unwrap();
        out.push((me, RolledBack::Everything));
    }

    /// Tell the hook of `records`, another node's, now that the transaction
    /// that applied them has committed.
    pub(crate) fn tell_foreign_applied(&self, records: &[crate::record::LogRecord]) {
        if let Some(hook) = self.foreign_apply_hook.get() {
            hook(records);
        }
    }

    /// A foreign segment carrying `records` was applied to this replica.
    pub fn note_foreign_applied(&self, records: &[crate::record::LogRecord]) {
        self.tell_foreign_applied(records);
        // The segment's own stranding (on this thread), should a path
        // have missed it.
        self.report_rolled_back();
    }

    /// Force every committed write to stable storage.
    ///
    /// Commits use `PersistMode::Buffer`: they reach the OS on commit, so
    /// a process crash loses nothing, but a power loss (or kernel crash)
    /// can drop the tail (as SQLite's `synchronous=NORMAL` did). An
    /// `fsync(2)` on the mount, and an orderly shutdown, call this to
    /// close that window. So does every write whose *safety* rests on
    /// being remembered (M16): a published promise and an epoch join
    /// (`promise_issue`, `promise_join_begin`), an epoch's persisted
    /// state (`persist_epoch`, the epoch hold), a backup's seal
    /// (`backup_seal`, `deleg_backup_seal`) and the read-grant horizon
    /// (`note_grant_horizon`) — each syncs before the caller acts on it.
    /// What a *durability* contract covers (a journal, a backup tail) is
    /// described in `docs/reference/features/durability-and-failover.md`.
    ///
    /// An error leaves the outcome unknown, [`MetaError::StoreFault`] as any
    /// other: the row may be on stable storage, and ships after a restart.
    /// The caller does not act on it, and neither takes it back nor answers
    /// that it was refused.
    ///
    /// Concurrent calls share journal syncs: a call is served by a sync
    /// whose flush of the journal comes after it (`store::sync_group`,
    /// finding 14).
    pub fn sync(&self) -> Result<(), MetaError> {
        let started = std::time::Instant::now();
        self.sync_group.run(
            |close| self.db.persist_with(fjall::PersistMode::SyncAll, close),
            || fjall::Error::Poisoned,
        )?;
        // Nobody acts on a sync of a fenced store (its outcome is unknown).
        self.check_fence()?;
        gate::note_sync(started.elapsed());
        self.syncs.fetch_add(1, Ordering::Relaxed);
        #[cfg(any(test, feature = "test-util"))]
        self.note_synced_journals();
        Ok(())
    }

    /// Tests only: remember each journal file's bytes now, when armed.
    #[cfg(any(test, feature = "test-util"))]
    fn note_synced_journals(&self) {
        let mut slot = self
            .synced_journals
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if slot.is_some() {
            *slot = self.snapshot_journals();
        }
    }

    #[cfg(any(test, feature = "test-util"))]
    fn snapshot_journals(&self) -> Option<std::collections::HashMap<PathBuf, Vec<u8>>> {
        self.path.as_deref().map(read_journals)
    }

    /// Plan 45: how many `0x01` records were read to answer for a dentry
    /// (`lookup` of a hard-linked name, `recursive_size`'s file sizes
    /// under hard-linked names). A name that is its inode's only name
    /// answers from its dentry's copy and adds nothing, so a listing with
    /// attributes of a tree without hard links leaves this where it was.
    pub fn inode_reads(&self) -> u64 {
        self.inode_reads.load(Ordering::Relaxed)
    }

    /// Plan 40: how many dentries the directory reads have decoded in all.
    /// A page of `readdir_after` adds the entries it returned, so a listing
    /// by pages reads each dentry once; a read that decoded the directory
    /// to find a page would add the whole directory per page.
    pub fn dentries_read(&self) -> u64 {
        self.dentries_read.load(Ordering::Relaxed)
    }

    /// How many journal transaction heads were decoded, and how many
    /// `Local` rows' touched keys read, in all: what looking at this
    /// node's outstanding journal costs. A tailed segment that touches
    /// none of a delegate's outstanding stream rows reads none of them.
    pub fn local_rows_read(&self) -> u64 {
        self.local_rows_read.load(Ordering::Relaxed)
    }

    /// How many times [`Self::has_dirty`] looked into the `dirty` keyspace:
    /// each look steps over every tombstone a publish's clear left at the
    /// keyspace's start since the last vacuum, so a hot path asks it only
    /// when its answer matters.
    pub fn dirty_probes(&self) -> u64 {
        self.dirty_probes.load(Ordering::Relaxed)
    }

    /// How many times a generation's unshipped holder appends were scanned
    /// ([`Self::holder_appends_from`]): a scan of a stranded generation
    /// yields no live row ([`Self::local_rows_read`] does not count it) but
    /// walks the tombstones of its `journal_origin` keys.
    pub fn holder_scans(&self) -> u64 {
        self.holder_scans.load(Ordering::Relaxed)
    }

    /// Records the root's verbatim appends of delegate transactions could
    /// not apply since the last call (and reset).
    /// Whether a stream row that runs a refused rid stops the append (the
    /// default). The core turns it off only under the simulation's controls
    /// that break ADR-47, whose oracles need the row in the log.
    pub fn set_append_over_refusal_stop(&self, stop: bool) {
        self.over_refusal_appends.store(!stop, Ordering::Relaxed);
    }

    /// Rows not appended since the last call because the log refused their
    /// rid (must stay 0).
    pub fn take_deleg_append_over_refusal(&self) -> u64 {
        self.deleg_append_over_refusal.swap(0, Ordering::Relaxed)
    }

    pub fn take_deleg_append_uncompleted(&self) -> u64 {
        self.deleg_append_uncompleted.swap(0, Ordering::Relaxed)
    }

    /// Plan 46 M1.3 step 15b: the executions refused since the last call
    /// because they touch a subtree this node's stream cut (must stay 0: the
    /// core never admits one).
    pub fn take_deleg_exec_in_cut(&self) -> u64 {
        self.deleg_exec_in_cut.swap(0, Ordering::Relaxed)
    }

    pub fn take_deleg_append_skipped(&self) -> u64 {
        self.deleg_append_skipped.swap(0, Ordering::Relaxed)
    }

    pub(crate) fn note_local_rows_read(&self, n: usize) {
        self.local_rows_read.fetch_add(n as u64, Ordering::Relaxed);
    }

    pub(crate) fn note_inode_read(&self) {
        self.inode_reads.fetch_add(1, Ordering::Relaxed);
    }

    /// How many times [`Self::sync`] completed (tests).
    pub fn sync_count(&self) -> u64 {
        self.syncs.load(Ordering::Relaxed)
    }

    /// Writes the rows that only the journals hold into tables, while the store
    /// serves: the open after an upgrade must do that before anything else
    /// (`begin_new_journal`), and by then nobody can refuse the upgrade.
    /// `free` is the space left on the store's file system.
    ///
    /// # Errors
    /// Too little space, with nothing written, so that the store does not run
    /// into a full disk here; or a table that could not be written.
    pub fn flush_before_upgrade(&self, free: u64) -> Result<(), String> {
        self.room_for_upgrade(free)?;
        self.db.inner().flush_memtables().map_err(|failed| {
            store_fault::unwritable(&failed.text, store_fault::is_full(failed.kind)).to_string()
        })
    }

    /// Whether `free` bytes are enough for the next open to write the rows that only
    /// the journals hold now.
    ///
    /// # Errors
    /// What to tell the user when they are not.
    pub fn room_for_upgrade(&self, free: u64) -> Result<(), String> {
        // The tables, and once more for the compaction they may start.
        let needed = self.db.write_buffer_size().saturating_mul(2);
        if free < needed {
            return Err(format!(
                "the disk of the state directory has {} KB left, and the new daemon may need {} KB \
                 to open the metadata store. Nothing was changed, and the mounts go on as before. \
                 Free space on that disk, then upgrade again",
                free / 1024,
                needed.div_ceil(1024)
            ));
        }
        Ok(())
    }

    /// Flush every keyspace's memtable and let go of the journals that
    /// flushed past, then sync: what an orderly shutdown does so the next
    /// [`Meta::open`] has (almost) no journal to replay.
    ///
    /// fjall deletes a sealed journal only once *every* keyspace has
    /// flushed past it, and `Drop` flushes nothing, so the keyspaces that
    /// grow slowly (`journal`, `journal_tx`, ...) leave up to
    /// [`MAX_JOURNALING_SIZE`] of journal behind, which the next open
    /// replays item by item (13 s for 493 MB after 300 000 creates).
    /// A crash still leaves them, and the open still replays them
    /// (`recovery` in the vendored fjall); this only empties them on a
    /// clean exit.
    ///
    /// Safe to call while the store is in use (the daemon's shutdown calls
    /// it while background threads may still write: what they write after
    /// stays in the journal, as after any commit), and to call again. The
    /// first failure is returned, but every step still runs: a flush that
    /// did not finish within [`CLOSE_FLUSH_TIMEOUT`] leaves its journals
    /// for the next open. `Drop` calls this when nobody has.
    pub fn close(&self) -> Result<(), MetaError> {
        self.closed.store(true, Ordering::Release);
        self.fault.closing.store(true, Ordering::Release);
        let mut first: Option<MetaError> = None;
        let mut note = |r: Result<(), MetaError>| {
            if let Err(e) = r {
                first.get_or_insert(e);
            }
        };
        note(self.flush_all_keyspaces());
        note(self.db.rotate_journal_and_evict().map_err(MetaError::from));
        note(
            self.db
                .persist(fjall::PersistMode::SyncAll)
                .map_err(MetaError::from),
        );
        first.map_or(Ok(()), Err)
    }

    /// Seal every non-empty memtable and wait until they are flushed.
    /// Sealing them all first lets the flush workers run them in parallel.
    fn flush_all_keyspaces(&self) -> Result<(), MetaError> {
        let inner = self.db.inner();
        let mut keyspaces = Vec::new();
        for name in inner.list_keyspace_names() {
            keyspaces.push(inner.keyspace(&name, KeyspaceCreateOptions::default)?);
        }
        let mut first: Option<MetaError> = None;
        for keyspace in &keyspaces {
            if let Err(e) = keyspace.rotate_memtable() {
                first.get_or_insert(e.into());
            }
        }
        let deadline = std::time::Instant::now() + CLOSE_FLUSH_TIMEOUT;
        for keyspace in &keyspaces {
            while keyspace.sealed_memtable_count() > 0 {
                // A failed flush ends its worker and poisons the database:
                // nobody flushes what is left sealed, so waiting for it
                // would only hold the exit for the whole timeout.
                if inner.is_poisoned() {
                    tracing::warn!(
                        keyspace = %keyspace.name(),
                        "close: a memtable flush failed; its journals stay for the next open"
                    );
                    first.get_or_insert(MetaError::Invalid(
                        "close: a memtable flush failed (the store is poisoned)".into(),
                    ));
                    return first.map_or(Ok(()), Err);
                }
                if std::time::Instant::now() >= deadline {
                    tracing::warn!(
                        keyspace = %keyspace.name(),
                        "close: a memtable flush did not finish in time; its journals stay for the next open"
                    );
                    first.get_or_insert(MetaError::Invalid(
                        "close: a memtable flush did not finish in time".into(),
                    ));
                    return first.map_or(Ok(()), Err);
                }
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
        }
        first.map_or(Ok(()), Err)
    }

    /// Tests only: the store as a journal write leaves it that found the disk
    /// full.
    #[cfg(any(test, feature = "test-util"))]
    pub fn poison_for_tests(&self) {
        self.db.inner().poison_for_tests();
    }

    /// Whether [`Self::close`] has run (and `Drop` will not run it again).
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Tests only: drop the store the way a crash leaves it: the journals
    /// stay as they are, nothing is flushed ([`Meta::close`] is not run).
    #[cfg(any(test, feature = "test-util"))]
    pub fn drop_without_close_for_tests(self) {
        self.closed.store(true, Ordering::Release);
    }

    /// Tests only: run `pause` (given this store) in the window after the
    /// bootstrap marker is committed and before its sync starts, so a test
    /// can see what else happens while the marker is only buffered.
    #[cfg(any(test, feature = "test-util"))]
    pub fn set_marker_pause_for_tests(&self, pause: impl Fn(&Meta) + Send + Sync + 'static) {
        *self.marker_pause.lock().unwrap_or_else(|e| e.into_inner()) =
            Some(std::sync::Arc::new(pause));
    }

    /// Tests only: from now on remember what each [`Meta::sync`] made
    /// durable, for [`Self::drop_losing_unsynced_for_tests`]. Syncs first.
    #[cfg(any(test, feature = "test-util"))]
    pub fn arm_power_loss_for_tests(&self) -> Result<(), MetaError> {
        self.sync()?;
        *self
            .synced_journals
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = self.snapshot_journals();
        // The store also syncs its journal by itself (before a flush): that
        // survives a power loss as much as a `Meta::sync` does.
        if let Some(root) = self.path.clone() {
            let synced = self.synced_journals.clone();
            self.db.inner().set_journal_sync_hook_for_tests(move || {
                *synced.lock().unwrap_or_else(|e| e.into_inner()) = Some(read_journals(&root));
            });
        }
        Ok(())
    }

    /// Tests only: flush one keyspace's memtable alone, as the vacuum or a
    /// journal rotation does, and wait for it.
    #[cfg(any(test, feature = "test-util"))]
    pub fn flush_keyspace_for_tests(&self, name: &str) -> Result<(), MetaError> {
        let keyspace = self
            .db
            .inner()
            .keyspace(name, KeyspaceCreateOptions::default)?;
        keyspace.rotate_memtable_and_wait()?;
        Ok(())
    }

    /// Every row of `table` gone.
    #[cfg(any(test, feature = "test-util"))]
    pub fn clear_table_for_tests(&self, table: &str) -> Result<(), MetaError> {
        let table = self.db.keyspace(table, KeyspaceCreateOptions::default)?;
        let keys: Vec<Vec<u8>> = self
            .db
            .read_tx()
            .iter(&table)
            .map(|guard| guard.key().map(|key| key.to_vec()))
            .collect::<Result<_, _>>()?;
        for key in keys {
            table.remove(key)?;
        }
        Ok(())
    }

    /// A row under `key` of `table`, whatever the table holds.
    #[cfg(any(test, feature = "test-util"))]
    pub fn insert_raw_for_tests(
        &self,
        table: &str,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), MetaError> {
        let table = self.db.keyspace(table, KeyspaceCreateOptions::default)?;
        table.insert(key, value)?;
        Ok(())
    }

    /// Tests only: every row of every keyspace, for a test that says a store was
    /// left as it was. (Its files change at every open.)
    #[cfg(any(test, feature = "test-util"))]
    #[allow(clippy::type_complexity)]
    pub fn rows_for_tests(
        &self,
    ) -> Result<std::collections::BTreeMap<String, Vec<(Vec<u8>, Vec<u8>)>>, MetaError> {
        let snap = self.db.read_tx();
        let mut out = std::collections::BTreeMap::new();
        for name in self.db.inner().list_keyspace_names() {
            let keyspace = self.db.keyspace(&name, KeyspaceCreateOptions::default)?;
            let rows = snap
                .iter(&keyspace)
                .map(|g| g.into_inner().map(|(k, v)| (k.to_vec(), v.to_vec())))
                .collect::<Result<Vec<_>, _>>()?;
            out.insert(name.to_string(), rows);
        }
        Ok(out)
    }

    /// Tests only: drop the store the way a power loss leaves it. Commits
    /// reach the OS but not the disk until [`Meta::sync`]: every journal
    /// goes back to its bytes at the last completed sync since
    /// [`Self::arm_power_loss_for_tests`] (a journal created since is
    /// removed), then the store is dropped without closing. Tables and the
    /// version file were fsynced when written, so they stay.
    ///
    /// The snapshot is taken after a sync returns, so a commit another
    /// thread made in between counts as synced: single-threaded callers
    /// only, or callers that order their commits around the sync.
    ///
    /// # Panics
    /// The store was not armed, or a journal cannot be rewritten.
    #[cfg(any(test, feature = "test-util"))]
    pub fn drop_losing_unsynced_for_tests(self) {
        self.closed.store(true, Ordering::Release);
        let root = self.path.clone().expect("an on-disk store");
        let synced = self
            .synced_journals
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .expect("arm_power_loss_for_tests first");
        drop(self);
        for file in journal_files(&root) {
            match synced.get(&file) {
                Some(bytes) => std::fs::write(&file, bytes).expect("rewrite a journal"),
                None => std::fs::remove_file(&file).expect("remove an unsynced journal"),
            }
        }
    }

    /// [`Self::kv_set`], then [`Self::sync`]: for a value whose loss on
    /// power failure would be a safety problem, not just lost work.
    pub fn kv_set_durable(&self, key: &str, value: &str) -> Result<(), MetaError> {
        self.kv_set(key, value)?;
        self.sync()
    }

    /// [`Self::kv_set_durable`] of several keys, in one transaction.
    pub fn kv_set_all_durable(&self, pairs: &[(&str, &str)]) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        for (key, value) in pairs {
            kv_set_tx(&mut tx, &self.local, key, value);
        }
        tx.commit()?;
        self.sync()
    }

    pub fn open(path: impl AsRef<Path>) -> Result<Self, MetaError> {
        Self::open_as(path.as_ref(), true)
    }

    fn open_as(path: &Path, to_serve: bool) -> Result<Self, MetaError> {
        // A store fault an earlier run recorded: refused while it stands.
        let recorded = Self::recorded_fault(path)?;
        let db = SingleWriterTxDatabase::builder(path)
            .cache_size(cache_bytes())
            .worker_threads(worker_threads())
            .max_journaling_size(MAX_JOURNALING_SIZE)
            .open()
            .map_err(|e| match e {
                fjall::Error::Damaged(what) => MetaError::Damaged(what),
                e => e.into(),
            })?;
        Self::init(
            db,
            Some(path.to_path_buf()),
            path.to_path_buf(),
            recorded,
            to_serve,
        )
    }

    /// Open a COPY of a node's store to read what it holds (`heal keep`):
    /// without the steps of [`Self::open`] that set counts, marks and caches
    /// right for a node that goes on. They decode rows, and one that does not
    /// decode would keep every other row from being read. Opening still writes
    /// (the database's own recovery): never on a node's own store.
    ///
    /// # Errors
    /// The database can't be opened, or is of another format.
    pub fn open_copy_to_read(path: impl AsRef<Path>) -> Result<Self, MetaError> {
        Self::open_as(path.as_ref(), false)
    }

    /// A `temporary(true)` database in a fresh tempdir, cleaned up on
    /// drop. Kept under this name for source compatibility with the old
    /// SQLite `:memory:` engine's tests.
    pub fn open_in_memory() -> Result<Self, MetaError> {
        let dir = tempfile::Builder::new()
            .prefix("constellation-meta-")
            .tempdir()?
            .keep();
        let db = SingleWriterTxDatabase::builder(&dir)
            .cache_size(cache_bytes())
            .worker_threads(worker_threads())
            .max_journaling_size(MAX_JOURNALING_SIZE)
            .temporary(true)
            .open()?;
        Self::init(db, None, dir, None, true)
    }

    /// Tests only: [`Self::open`] over a copy of a state directory that is
    /// the store's own, deleted when it drops (as [`Self::open_in_memory`]'s
    /// is). `dir` must be a fresh directory no one else uses.
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) fn open_owned_copy_for_tests(dir: PathBuf) -> Result<Self, MetaError> {
        let db = SingleWriterTxDatabase::builder(&dir)
            .cache_size(cache_bytes())
            .worker_threads(worker_threads())
            .max_journaling_size(MAX_JOURNALING_SIZE)
            .temporary(true)
            .open()?;
        Self::init(db, None, dir, None, true)
    }

    fn init(
        db: SingleWriterTxDatabase,
        path: Option<PathBuf>,
        dir: PathBuf,
        recorded: Option<store_fault::RecordedFault>,
        to_serve: bool,
    ) -> Result<Self, MetaError> {
        let _no_wait = crate::NoWait::enter();
        let ns = db.keyspace("ns", ns_options)?;
        let atime = db.keyspace("atime", KeyspaceCreateOptions::default)?;
        let orphans = db.keyspace("orphans", KeyspaceCreateOptions::default)?;
        let journal_ks = db.keyspace("journal", KeyspaceCreateOptions::default)?;
        let atime_journal = db.keyspace("atime_journal", KeyspaceCreateOptions::default)?;
        let local = db.keyspace("local", KeyspaceCreateOptions::default)?;
        let pending_upload = db.keyspace("pending_upload", KeyspaceCreateOptions::default)?;
        let pending_upload_by_ino =
            db.keyspace("pending_upload_by_ino", KeyspaceCreateOptions::default)?;
        let chunk_ref = db.keyspace("chunk_ref", KeyspaceCreateOptions::default)?;
        let chunk_ref_by_ino = db.keyspace("chunk_ref_by_ino", KeyspaceCreateOptions::default)?;
        let xattr_by_name = db.keyspace("xattr_by_name", KeyspaceCreateOptions::default)?;
        let primaries = db.keyspace("primaries", KeyspaceCreateOptions::default)?;
        let scratch = db.keyspace("scratch", ns_options)?;
        let dirty = db.keyspace("dirty", KeyspaceCreateOptions::default)?;
        let pins = db.keyspace("pins", KeyspaceCreateOptions::default)?;
        let epochs = db.keyspace("epochs", KeyspaceCreateOptions::default)?;
        let reintegration = db.keyspace("reintegration", KeyspaceCreateOptions::default)?;
        let spec = db.keyspace("spec", KeyspaceCreateOptions::default)?;
        let spec_live = db.keyspace("spec_live", KeyspaceCreateOptions::default)?;
        let pending_replay = db.keyspace("pending_replay", KeyspaceCreateOptions::default)?;
        let journal_tx = db.keyspace("journal_tx", KeyspaceCreateOptions::default)?;
        let journal_origin = db.keyspace("journal_origin", KeyspaceCreateOptions::default)?;
        let blobs = db.keyspace("blobs", KeyspaceCreateOptions::default)?;
        let ino_alloc = db.keyspace("ino_alloc", KeyspaceCreateOptions::default)?;
        let completed =
            facts::Completed::new(db.keyspace("completed", KeyspaceCreateOptions::default)?);
        let backup_tail = db.keyspace("backup_tail", KeyspaceCreateOptions::default)?;
        let kept_aside = db.keyspace("kept_aside", KeyspaceCreateOptions::default)?;

        let origin_floors = local::load_origin_floors(&db.read_tx(), &journal_origin)?;

        let meta = Meta {
            db: gate::GatedDb::new(db),
            ns,
            atime,
            orphans,
            journal_ks,
            atime_journal,
            local,
            pending_upload,
            pending_upload_by_ino,
            chunk_ref,
            chunk_ref_by_ino,
            xattr_by_name,
            primaries,
            scratch,
            scratch_publishes: Default::default(),
            dirty,
            pins,
            epochs,
            reintegration,
            spec,
            spec_live,
            pending_replay,
            journal_tx,
            journal_origin,
            origin_floors: std::sync::Mutex::new(origin_floors),
            blobs,
            ino_alloc,
            completed,
            backup_tail,
            kept_aside,
            aside_entry_reads: Default::default(),
            any_kept_aside: std::sync::atomic::AtomicBool::new(false),
            open_kept_aside: Default::default(),
            open_aside_rids: Default::default(),
            aside_moved: Default::default(),
            aside_gone: Default::default(),
            numbers_reused: Default::default(),
            shipped_now: Default::default(),
            backup_marks: Default::default(),
            backup_mark_writes: Default::default(),
            recent: std::sync::Mutex::new(std::collections::HashMap::new()),
            recent_pos: Arc::new(RecentPositions::default()),
            floors: std::sync::Mutex::new(std::collections::HashMap::new()),
            trims_known: std::sync::atomic::AtomicU8::new(trims::TrimsKnown::Nothing as u8),
            any_unvouched: AtomicBool::new(false),
            adopted_own: Default::default(),
            recent_over_cap: AtomicU64::new(0),
            holder_epoch: Arc::new(AtomicU64::new(0)),
            served: AtomicBool::new(false),
            core_started: AtomicBool::new(false),
            holder_append_tip: AtomicU64::new(0),
            #[cfg(any(test, feature = "test-util"))]
            premise_refused_once: std::sync::atomic::AtomicBool::new(false),
            #[cfg(any(test, feature = "test-util"))]
            had_a_copy: Default::default(),
            #[cfg(any(test, feature = "test-util"))]
            append_rule_off: std::sync::atomic::AtomicBool::new(false),
            #[cfg(any(test, feature = "test-util"))]
            root_change_rule_off: std::sync::atomic::AtomicBool::new(false),
            drop_plans_state: AtomicU64::new(1),
            drop_plan_written: AtomicBool::new(false),
            drop_plan_read_warned: AtomicBool::new(false),
            #[cfg(any(test, feature = "test-util"))]
            journal_read_faults: std::sync::atomic::AtomicU32::new(0),
            #[cfg(any(test, feature = "test-util"))]
            released_mark_faults: std::sync::atomic::AtomicU32::new(0),
            #[cfg(any(test, feature = "test-util"))]
            floor_read_faults: std::sync::atomic::AtomicU32::new(0),
            #[cfg(any(test, feature = "test-util"))]
            released_mark_write_faults: std::sync::atomic::AtomicU32::new(0),
            #[cfg(any(test, feature = "test-util"))]
            released_mark_sync_faults: std::sync::atomic::AtomicU32::new(0),
            publish_unshipped: AtomicBool::new(false),
            deleg_any: AtomicBool::new(false),
            deleg_emptied: AtomicBool::new(false),
            own_cut_any: AtomicBool::new(false),
            ended_dirs_any: AtomicBool::new(false),
            released_whole_any: AtomicBool::new(false),
            #[cfg(any(test, feature = "test-util"))]
            clear_rows_decoded: std::sync::atomic::AtomicU64::new(0),
            own_cut_gens: std::sync::Mutex::new(std::collections::BTreeSet::new()),
            deleg_exec_in_cut: AtomicU64::new(0),
            deleg_gate: std::sync::RwLock::new(()),
            fault: Arc::new(store_fault::FaultState::new(dir.clone())),
            unreadable: Default::default(),
            held: std::sync::Mutex::new(held::HeldSummary::default()),
            held_any: AtomicBool::new(false),
            publish_unplaced: AtomicU64::new(0),
            acked_lost: AtomicU64::new(0),
            applied_drops: std::sync::Mutex::new(Vec::new()),
            parent_taint_conservative: AtomicBool::new(false),
            ship_gate: std::sync::RwLock::new(None),
            ship_holds_stale: std::sync::atomic::AtomicBool::new(false),
            queue_cache: std::sync::Mutex::new(None),
            unshipped: std::sync::Mutex::new(crate::replay::TouchSet::default()),
            unshipped_gen: AtomicU64::new(0),
            unshipped_seqs: std::sync::Mutex::new(UnshippedSeqs::default()),
            deleg_rows: std::sync::Mutex::new(spec::DelegRows::default()),
            backup_tail_floor: std::sync::Mutex::new(None),
            backup_tail_top: std::sync::Mutex::new(None),
            any_member_copy: std::sync::atomic::AtomicBool::new(false),
            any_retired: std::sync::atomic::AtomicBool::new(false),
            any_stream_fill: std::sync::atomic::AtomicBool::new(false),
            held_copies: std::sync::Mutex::new(Vec::new()),
            any_held_copy: std::sync::atomic::AtomicBool::new(false),
            publish_waits_drop: AtomicU64::new(0),
            facts_unreadable: AtomicU64::new(0),
            read_hold_span_ms: AtomicU64::new(member::DEFAULT_READ_HOLD_SPAN_MS),
            strict_wait_span_ms: AtomicU64::new(0),
            read_holds_refused: AtomicU64::new(0),
            read_holds_abandoned: AtomicU64::new(0),
            held_copy_last_warn_ms: std::sync::atomic::AtomicI64::new(i64::MIN),
            ship_unjustified: AtomicU64::new(0),
            control_rows_again: AtomicU64::new(0),
            root_tx_hint: AtomicU64::new(0),
            causes_tip: AtomicU64::new(0),
            #[cfg(any(test, feature = "test-util"))]
            queue_looks: AtomicU64::new(0),
            #[cfg(any(test, feature = "test-util"))]
            queue_builds: AtomicU64::new(0),
            #[cfg(any(test, feature = "test-util"))]
            queue_reads: AtomicU64::new(0),
            #[cfg(any(test, feature = "test-util"))]
            cause_looks: AtomicU64::new(0),
            root_changes_clear: AtomicU64::new(0),
            root_changes_stranded: std::sync::Mutex::default(),
            root_changes_were_stranded: AtomicBool::new(false),
            replays_queued: AtomicBool::new(false),
            held_work: AtomicU64::new(0),
            blame_cache: Default::default(),
            session: crate::session::SessionState::default(),
            read_delegations: crate::readdeleg::ReadDelegations::default(),
            promise_issued_wait: std::sync::Mutex::new(None),
            horizon_wait: std::sync::Mutex::new(std::collections::HashMap::new()),
            horizon_written: Default::default(),
            horizon_unverified: Default::default(),
            promise_unverified: Default::default(),
            #[cfg(test)]
            horizon_write_hook: std::sync::Mutex::new(None),
            streamed_grant_gens: std::sync::Mutex::new(std::collections::BTreeMap::new()),
            #[cfg(any(test, feature = "test-util"))]
            deleg_group_top: std::sync::Mutex::new(std::collections::BTreeMap::new()),
            #[cfg(any(test, feature = "test-util"))]
            deleg_group_history: std::sync::Mutex::new(std::collections::BTreeMap::new()),
            locks: crate::locks::LockTables::default(),
            foreign_apply_hook: std::sync::OnceLock::new(),
            #[cfg(any(test, feature = "test-util"))]
            recall_drop_hook: std::sync::OnceLock::new(),
            #[cfg(any(test, feature = "test-util"))]
            reap_hook: std::sync::OnceLock::new(),
            rollback_hook: std::sync::OnceLock::new(),
            rolled_back: std::sync::Mutex::new(Vec::new()),
            staged_unvoids: std::sync::Mutex::new(Vec::new()),
            staged_own_gone: std::sync::Mutex::new(Vec::new()),
            staged_releases: std::sync::Mutex::new(Vec::new()),
            staged_holds: std::sync::Mutex::new(Vec::new()),
            hold_epoch: AtomicU64::new(0),
            reap_needed: std::sync::atomic::AtomicBool::new(false),
            #[cfg(any(test, feature = "test-util"))]
            hold_lifetime_sink: std::sync::Mutex::new(None),
            inode_reads: AtomicU64::new(0),
            local_rows_read: AtomicU64::new(0),
            dirty_probes: AtomicU64::new(0),
            holder_scans: AtomicU64::new(0),
            deleg_append_replay: std::sync::atomic::AtomicBool::new(false),
            deleg_append_skipped: AtomicU64::new(0),
            deleg_append_uncompleted: AtomicU64::new(0),
            deleg_append_over_refusal: AtomicU64::new(0),
            over_refusal_appends: AtomicBool::new(false),
            over_refusal_rows: Default::default(),
            fenced_streams: Default::default(),
            journaled_acks: Default::default(),
            dentries_read: AtomicU64::new(0),
            snapshot_gen: AtomicU64::new(0),
            snapshot_hook: std::sync::RwLock::new(None),
            vacuum_baselines: Default::default(),
            usage: UsageTracker::new(0, 0),
            syncs: AtomicU64::new(0),
            // (What an earlier process wrote last may not be synced.)
            seal_writes: AtomicU64::new(1),
            seal_writes_synced: AtomicU64::new(0),
            sync_group: Default::default(),
            path,
            dir,
            ino_extender: std::sync::RwLock::new(None),
            ino_extension: std::sync::Mutex::default(),
            closed: AtomicBool::new(true),
            #[cfg(any(test, feature = "test-util"))]
            synced_journals: Default::default(),
            #[cfg(any(test, feature = "test-util"))]
            marker_pause: std::sync::Mutex::default(),
        };
        meta.check_format()?;
        // First: the reads below may meet the recorded row.
        // (A failed write is the node's to settle: `serve_a_node`.)
        if let Some(fault) = recorded.filter(|fault| !fault.is_a_write()) {
            meta.settle_recorded_fault(fault)?;
        }
        if meta.path.is_some() {
            // Before anything is confirmed: the last process may have left a journal
            // with a hole that only the disk knows of.
            meta.db.inner().begin_new_journal().map_err(|failed| {
                store_fault::unwritable(&failed.text, store_fault::is_full(failed.kind))
            })?;
        }
        // (Before `bootstrap`: a store that is still empty here has trimmed
        // nothing.)
        if to_serve {
            meta.init_trims()?;
            meta.init_root_tx_hint()?;
            meta.init_replays_queued()?;
        }
        meta.bootstrap()?;
        if to_serve {
            meta.refresh_member_copy_flag()?;
            meta.load_kept_aside()?;
            meta.load_tail_marks()?;
            meta.load_read_holds()?;
            meta.refresh_holder_append_tip()?;
            meta.load_own_cut_flag()?;
            meta.load_ended_dirs_flag()?;
            meta.load_released_whole_flag()?;
            meta.build_pending_by_ino()?;
            meta.verify_mark_counts()?;
            {
                let r = meta.db.read_tx();
                meta.acked_lost.store(
                    counter_get(&r, &meta.local, KV_ACKED_LOST_TOTAL)?,
                    Ordering::Relaxed,
                );
            }
            meta.read_log_state()?;
        }
        store_fault::reserve_record(&meta.dir).map_err(|e| {
            store_fault::unwritable(&e.to_string(), store_fault::is_full(Some(e.kind())))
        })?;
        meta.closed.store(false, Ordering::Release);
        Ok(meta)
    }

    /// Makes this the store that a node runs on, right after the open: the process
    /// stops when it takes no more writes (ADR-65), and what an earlier run had
    /// stopped on for that reason is cleared, since this open has written.
    ///
    /// Any other store, a tool's or the side store of a rebuild, reports the error to
    /// its user, and leaves the record for the node.
    ///
    /// # Errors
    /// The store cannot be written, or refuses a start for a while because its
    /// faults repeat.
    pub fn serve_a_node(&self) -> Result<(), MetaError> {
        let recorded = Self::recorded_fault(&self.dir)?;
        if let Some(fault) = recorded.filter(|fault| fault.is_a_write()) {
            self.settle_recorded_fault(fault)?;
        }
        self.stop_when_unwritable()
    }

    /// Read into memory what the store's rows say of the log: the
    /// retirements, the stream fills, the generations and the position.
    pub(crate) fn read_log_state(&self) -> Result<(), MetaError> {
        self.refresh_retired_flag()?;
        self.expect_outcomes_of_drops()?;
        self.forget_deleted_copies()?;
        self.load_stream_fills()?;
        // The table and the speculatively ended generations, one snapshot
        // (ADR-43, `Meta::speculatively_ended_generations`).
        let (table, speculative) = {
            let r = self.db.read_tx();
            (
                // An unreadable table fails the open: an empty one would
                // leave the fast path's check off for good.
                crate::delegation::read_table_tx(&r, self).map_err(|error| {
                    MetaError::StoreFault(format!(
                        "the delegation table cannot be read: {error}. {}",
                        store_fault::advice(&self.dir)
                    ))
                })?,
                self.speculatively_ended_generations_at(&r)?,
            )
        };
        self.deleg_any
            .store(!table.is_empty(), std::sync::atomic::Ordering::Release);
        // (Every read before the first seed: an open that fails leaves no
        // session begun at a part of them.)
        let applied = (self.applied_seq()?, self.applied_pos()?);
        // Plan 30 §M11: the session state's generations survive a
        // restart (see `SessionState::seed_generations`).
        let seeds = self.read_generation_seeds(&table, speculative)?;
        self.seed_session_generations(seeds);
        // The applied journal position is volatile too; what this
        // replica holds of the log is not. Without this a watermark
        // naming the holder's journal (a lock grant's floor) stays
        // unreached until the next segment arrives — for good on an idle
        // cluster (EC2 campaign 7 B-2).
        self.session.seed_applied(applied.0, applied.1);
        Ok(())
    }

    /// What [`Self::seed_session_generations`] seeds the session with, for
    /// `table`: at the open, the table the store holds; after an in-process
    /// rebuild replaced the namespace ([`Meta::replace_ns_from_rebuilt`]), the
    /// side replica's, read before the commit. Not the table this store holds
    /// then: the reset re-applies kept committed entries onto the rebuilt
    /// namespace, and a streamed-ahead `DelegateNodeEnded` among them writes
    /// the table row without the void (only the durable log voids), so reading
    /// it back would void that end here and call it ended before the open.
    ///
    /// # Errors
    /// A row that cannot be read. A cut read as none would have a dependency
    /// lost with its generation wait, or pass, instead of being refused.
    pub(crate) fn read_generation_seeds(
        &self,
        table: &crate::delegation::DelegationTable,
        speculative: std::collections::BTreeSet<u64>,
    ) -> Result<GenerationSeeds, MetaError> {
        let mut live: std::collections::BTreeSet<u64> = table.gens().collect();
        // ADR-43 (the restart path): an end only outstanding speculation
        // carries is not an end yet (see `speculatively_ended_generations`).
        // `speculative` is read with `table` in one snapshot at the open;
        // after a rebuild, from this store once the commit landed.
        live.extend(speculative);
        let mut gens = self.persisted_generations()?;
        gens.extend(live.iter().copied());
        // ADR-69: what the log carries of each generation, for what a
        // requester's `deps` may leave out. The persisted index also counts
        // the rows this node's journal holds unshipped (a root's appended
        // rows, a takeover's tail, adopted rows): the seed stays below the
        // lowest of them.
        //
        // It does not count the rows this node executed itself under its own
        // generation until they are acknowledged, though their effects are in
        // the store: `held` goes on over them. (After a rebuild there are none: the reset
        // took them out of the journal.)
        let mut lowest = std::collections::BTreeMap::new();
        let heads = local::read_journal_tx_heads(&self.db.read_tx(), self)?;
        for (_, head) in heads.iter().filter(|(_, head)| head.gen != 0) {
            let e = lowest.entry(head.gen).or_insert(u64::MAX);
            *e = head.idx.min(*e);
        }
        let own = own_rows(&heads);
        let mut of = std::collections::BTreeMap::new();
        for &gen in &gens {
            read_faults::check("generation seed")?;
            let idx = self.log_stream_idx(gen)?;
            let shipped = match lowest.get(&gen) {
                Some(low) => idx.min(low.saturating_sub(1)),
                None => idx,
            };
            let held = self.held_past(&own, gen, idx)?;
            of.insert(
                gen,
                GenerationSeed {
                    idx,
                    held,
                    cut: self.void_cut(gen)?,
                    shipped,
                },
            );
        }
        Ok(GenerationSeeds {
            max_gen: table.max_gen(),
            live,
            gens,
            of,
        })
    }

    /// How far this store holds stream `gen` from the log's index `idx` on: over fills
    /// and the node's `own` rows, not past a hole (a row above one may rest on what is
    /// not here).
    fn held_past(
        &self,
        own: &std::collections::BTreeSet<(u64, u64)>,
        gen: u64,
        idx: u64,
    ) -> Result<u64, MetaError> {
        let mut held = self.stream_fills_past(gen, idx)?;
        while own.contains(&(gen, held + 1)) {
            held = self.stream_fills_past(gen, held + 1)?;
        }
        Ok(held)
    }

    /// Seed the session's generations (see
    /// [`SessionState::seed_generations`]) and remember the table
    /// ([`SessionState::seed_ended_before_open`]).
    pub(crate) fn seed_session_generations(&self, seeds: GenerationSeeds) {
        let GenerationSeeds {
            max_gen,
            live,
            gens,
            of,
        } = seeds;
        self.session.seed_ended_before_open(max_gen, &live);
        self.session.seed_generations(
            max_gen,
            &gens,
            &live,
            &|gen| of.get(&gen).map_or(0, |s| s.idx),
            &|gen| of.get(&gen).and_then(|s| s.cut),
        );
        for (gen, seed) in &of {
            if seed.held > seed.idx {
                self.session.note_stream(*gen, seed.held);
            }
            self.session.seed_shipped(*gen, seed.shipped);
        }
    }

    /// Refuse a store of another on-disk format ([`META_FORMAT`]) before
    /// anything reads its rows, and mark a brand-new one (no root inode
    /// yet) with this binary's. A store with a root but no marker
    /// predates the marker: format 1.
    fn check_format(&self) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        if kv_get_tx(&tx, &self.local, KV_BOOTSTRAPPING)?.is_some() {
            return Err(MetaError::BootstrapInterrupted);
        }
        let found = match kv_get_tx(&tx, &self.local, KV_FORMAT)? {
            Some(v) => v.parse::<u32>().ok(),
            None if tx.get(&self.ns, keys::inode(ROOT_INO))?.is_none() => {
                kv_set_tx(&mut tx, &self.local, KV_FORMAT, &META_FORMAT.to_string());
                kv_set_tx(&mut tx, &self.local, KV_PRIMARIES_INDEX, "1");
                kv_set_tx(&mut tx, &self.local, facts::KV_LOG_FACTS, facts::WHOLE);
                tx.commit()?;
                return Ok(());
            }
            None => Some(1),
        };
        if found == Some(META_FORMAT) {
            if kv_get_tx(&tx, &self.local, KV_PRIMARIES_INDEX)?.is_none()
                && tx.get(&self.ns, keys::inode(ROOT_INO))?.is_some()
            {
                return Err(MetaError::Invalid(
                    "the store was written by an older version (it has no primaries index). \
                     Nothing was changed. Keep this folder: it may hold changes that no other \
                     node has. Start the version that wrote it, until its status shows nothing \
                     pending"
                        .into(),
                ));
            }
            return self.check_records(&tx);
        }
        let found = found.map_or_else(|| "unreadable".to_string(), |f| f.to_string());
        let at = self.shown_path();
        Err(MetaError::Invalid(format!(
            "metadata store {at} was written by another version: it has on-disk format \
             {found}, this version reads only format {META_FORMAT} and has no migration. \
             Nothing was changed. Keep this folder: it may hold changes that no other node \
             has. Start the version that wrote it, until its status shows nothing pending"
        )))
    }

    /// Where this store is, for a message.
    fn shown_path(&self) -> String {
        self.path
            .as_ref()
            .map_or_else(|| "(in memory)".to_string(), |p| p.display().to_string())
    }

    /// Refuse a store with a record that this version cannot read, where the node
    /// would start and then answer nothing: with a seal it cannot read, the next
    /// takeover of the lease waits for it without end. Such a record is an older
    /// version's (its encoding changed, there is no migration) or damaged.
    fn check_records(&self, r: &impl Readable) -> Result<(), MetaError> {
        // One line per record whose encoding changes in place.
        let read = [("sealed tenures", self.sealed_bodies_in(r).map(drop))];
        for (what, read) in read {
            match read {
                Ok(()) => {}
                Err(MetaError::Invalid(why)) => {
                    return Err(MetaError::UnreadableRecord(format!(
                        "metadata store {}: this version cannot read its {what} ({why}): an \
                         older version wrote them, or they are damaged. Nothing was changed, \
                         and the file system in the bucket is not affected. Keep this \
                         directory: the older version still starts on it. Let the node leave \
                         there (`constellation leave`), then mount it here with a new, empty \
                         state directory, or use a new file system. See \"A directory of an \
                         older version\" in \
                         docs/how-to-guides/operations/restore-a-state-directory.md",
                        self.shown_path()
                    )));
                }
                Err(error) => return Err(error),
            }
        }
        let unread = held::unread_plans(r, self)?;
        if !unread.is_empty() {
            return Err(MetaError::UnreadableRecord(format!(
                "metadata store {}: the `repair drop-held` of inode(s) {unread:?} is decided and \
                 not finished, and this version cannot read it: an older version wrote it, or it \
                 is damaged. Nothing was changed. Keep this directory, and run the older version \
                 on it, with S3 there, until it has finished the drop. This version starts then. \
                 It refuses again before that, so trying it does no harm",
                self.shown_path()
            )));
        }
        Ok(())
    }

    /// A store written before `pending_upload_by_ino` existed: build the
    /// mirror from the table, once (marked by `KV_PENDING_BY_INO`).
    fn build_pending_by_ino(&self) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        if kv_get_tx(&tx, &self.local, KV_PENDING_BY_INO)?.is_some() {
            return Ok(());
        }
        let rows: Vec<Vec<u8>> = tx
            .iter(&self.pending_upload)
            .map(|g| g.into_inner().map(|(k, _)| k.to_vec()))
            .collect::<Result<_, _>>()?;
        for k in rows {
            if k.len() != 40 {
                return Err(MetaError::Invalid("pending_upload key length".into()));
            }
            let hash = replicix_chunkfmt::ChunkHash(k[..32].try_into().expect("32 bytes"));
            let ino = u64::from_be_bytes(k[32..].try_into().expect("8 bytes"));
            tx.insert(
                &self.pending_upload_by_ino,
                misc::cri_key(ino, &hash),
                Vec::new(),
            );
        }
        kv_set_tx(&mut tx, &self.local, KV_PENDING_BY_INO, "1");
        tx.commit()?;
        Ok(())
    }

    fn bootstrap(&self) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        if tx.get(&self.ns, keys::inode(ROOT_INO))?.is_none() {
            let t = now_ns();
            let attrs = Attrs {
                kind: Kind::Dir,
                mode: 0o755,
                uid: 0,
                gid: 0,
                nlink: 2,
                size: 0,
                mtime_ns: t,
                ctime_ns: t,
                rdev: constellation_types::Rdev::default(),
            };
            // Genesis (plan 29 M2): a brand-new filesystem has no commit
            // to bootstrap from, so the root inode's own creation has to
            // dirty itself — the mechanism a bootstrap-from-commit relies
            // on (the loaded root is already published, so ingestion
            // leaves `dirty` empty) does not apply here.
            ns::ns_insert(
                &mut tx,
                &self.ns,
                self.dirty_for_ns(),
                keys::inode(ROOT_INO),
                InodeRecord::new(attrs).encode(),
            )?;
            tx.insert(&self.atime, ROOT_INO.to_be_bytes(), t.to_le_bytes());
            kv_set_tx(&mut tx, &self.local, KV_PRIMARIES_INDEX, "1");
        }
        if kv_get_tx(&tx, &self.local, KV_NEXT_INO)?.is_none() {
            kv_set_tx(
                &mut tx,
                &self.local,
                KV_NEXT_INO,
                &(ROOT_INO + 1).to_string(),
            );
        }
        tx.commit()?;

        let r = self.db.read_tx();
        let bytes = kv_get_u64(&r, &self.local, KV_USAGE_BYTES)?.unwrap_or(0);
        let files = kv_get_u64(&r, &self.local, KV_USAGE_FILES)?.unwrap_or(0);
        self.usage.reseat(bytes, files);
        Ok(())
    }

    /// One snapshot for every read `f` makes: replaces `with_reader` +
    /// SQLite's begin-deferred-then-throwaway-read trick with fjall's
    /// native MVCC snapshot. `f` receives the snapshot explicitly (a
    /// `WriteTransaction` also implements `Readable`, so the same `f`
    /// can run mid-write-transaction call sites too).
    pub fn read_consistent<T, E>(&self, f: impl FnOnce(&Snapshot) -> Result<T, E>) -> Result<T, E>
    where
        E: From<MetaError>,
    {
        let snap = self.db.read_tx();
        f(&snap)
    }

    pub fn usage_bytes_files(&self) -> (u64, u64) {
        self.usage.load()
    }

    pub(crate) fn usage_tracker(&self) -> &UsageTracker {
        &self.usage
    }

    // ---- generic kv (the `local` keyspace) ----

    pub fn kv_get(&self, key: &str) -> Result<Option<String>, MetaError> {
        read_faults::check("kv_get")?;
        let r = self.db.read_tx();
        kv_get_tx(&r, &self.local, key)
    }

    pub fn kv_set(&self, key: &str, value: &str) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        kv_set_tx(&mut tx, &self.local, key, value);
        tx.commit()?;
        Ok(())
    }

    pub fn kv_del(&self, key: &str) -> Result<(), MetaError> {
        self.local.remove(key.as_bytes())?;
        Ok(())
    }

    // ---- ino allocation / node prefix ----

    pub fn node_prefix(&self) -> Result<u64, MetaError> {
        let r = self.db.read_tx();
        prefix_of(&r, &self.local)
    }

    /// Plan 46 M1.2 step 14's negative control: see
    /// [`Self::deleg_append_replay`].
    pub fn set_deleg_append_replay(&self, on: bool) {
        self.deleg_append_replay
            .store(on, std::sync::atomic::Ordering::SeqCst);
    }

    pub fn set_node_prefix(&self, prefix: u64) -> Result<(), MetaError> {
        if prefix >= 1u64 << (64 - INO_PREFIX_SHIFT) {
            return Err(MetaError::Invalid("node prefix out of range".into()));
        }
        let mut tx = self.db.write_tx();
        if prefix_of(&tx, &self.local)? == prefix {
            return Ok(());
        }
        kv_set_tx(&mut tx, &self.local, KV_NODE_PREFIX, &prefix.to_string());
        kv_set_tx(&mut tx, &self.local, KV_NEXT_INO, "1");
        tx.commit()?;
        Ok(())
    }

    /// Allocate a new ino for a child of `dir` (plan 28 §S1b): draws the
    /// next number from `dir`'s active block, reserving a fresh block
    /// from the node's global counter if `dir` has none yet or its
    /// current block is full. `dir` is a locality *hint*, not a
    /// correctness requirement — passing the same value for every call
    /// degrades to one directory's worth of clustering, never a
    /// collision, since the block reservation itself is what guarantees
    /// disjoint ranges.
    pub fn allocate_ino(
        &self,
        dir: constellation_fs_core::Ino,
    ) -> Result<constellation_fs_core::Ino, MetaError> {
        read_faults::check("allocate ino")?;
        // The mount's range may be used up: take the next one from the
        // registry (no store lock is held here) and draw again. A writer that
        // went first can take the new block too, so this asks again, a
        // bounded number of times, for what the counter now needs.
        const PASSES: u32 = 8;
        let mut result = self.allocate_ino_once(dir);
        for _ in 0..PASSES {
            let Err(MetaError::InoReserveExhausted { .. }) = result else {
                break;
            };
            let missing = {
                let r = self.db.read_tx();
                self.ino_room_missing(&r, 1)?
            };
            // A writer that went first already extended: draw again, and do
            // not spend another reserve of the registry's finite space.
            if let Some((hi, wanted)) = missing {
                self.extend_through_registry(hi, wanted)?;
            }
            result = self.allocate_ino_once(dir);
        }
        result
    }

    fn allocate_ino_once(
        &self,
        dir: constellation_fs_core::Ino,
    ) -> Result<constellation_fs_core::Ino, MetaError> {
        let mut tx = self.db.write_tx();
        let ino = alloc_ino_tx(&mut tx, &self.local, &self.ino_alloc, dir)?;
        tx.commit()?;
        Ok(ino)
    }

    // ---- holder state (plan 30 §M3b) ----

    /// The shared cell behind [`Self::holder_epoch`], for the lease layer
    /// to write (`LeaseKeeper::share_holder_epoch`).
    pub fn holder_epoch_cell(&self) -> Arc<AtomicU64> {
        self.holder_epoch.clone()
    }

    /// Plan 30 §M5: whether the unshipped journal touched any key `keys`
    /// names — the base a forward reply reports to its requester (see
    /// `constellation_authority`'s `PeerMsg::MutateReply::base`).
    pub fn unshipped_overlaps(&self, keys: &crate::replay::TouchSet) -> bool {
        let mine = self.unshipped.lock().unwrap();
        keys.dentries.iter().any(|d| mine.dentries.contains(d))
            || keys.inos.iter().any(|i| mine.inos.contains(i))
    }

    /// Plan 30 §M9: whether the unshipped journal touched what a read of
    /// `keys` reads (a holder under a non-`Local` acknowledgement policy
    /// answers such a read only once those rows are durable). A `Dir`
    /// key is touched by any unshipped dentry under it.
    pub fn unshipped_touches_keys(&self, keys: &[crate::session::ReadKey]) -> bool {
        let mine = self.unshipped.lock().unwrap();
        if mine.dentries.is_empty() && mine.inos.is_empty() {
            return false;
        }
        keys.iter().any(|k| match k {
            crate::session::ReadKey::Dentry(parent, name) => {
                mine.dentries.contains(&(*parent, name.clone()))
            }
            crate::session::ReadKey::Ino(ino) => mine.inos.contains(ino),
            crate::session::ReadKey::Dir(dir) => {
                mine.inos.contains(dir) || mine.dentries.iter().any(|(p, _)| p == dir)
            }
        })
    }

    /// Records just journaled: their keys join the unshipped set.
    pub(crate) fn note_unshipped(&self, records: &[crate::record::LogRecord]) {
        let touched = crate::replay::TouchSet::from_records(records.iter());
        {
            let mut mine = self.unshipped.lock().unwrap();
            mine.dentries.extend(touched.dentries.iter().cloned());
            mine.inos.extend(touched.inos.iter().copied());
            self.unshipped_gen.fetch_add(1, Ordering::SeqCst);
        }
        self.note_unshipped_seqs(&touched);
    }

    /// An inode's record just journaled outside `mutate::execute` (the
    /// holder's own manifest commit): it joins the unshipped set.
    pub(crate) fn note_unshipped_ino(&self, ino: u64) {
        {
            let mut mine = self.unshipped.lock().unwrap();
            mine.inos.insert(ino);
            self.unshipped_gen.fetch_add(1, Ordering::SeqCst);
        }
        let mut touched = crate::replay::TouchSet::default();
        touched.inos.insert(ino);
        self.note_unshipped_seqs(&touched);
    }

    /// Plan 30 §M9, per row: `touched`'s rows are journaled (committed),
    /// so the journal tip read now bounds their seqs from above. The tip
    /// costs a point read, paid only while the durability gate is on;
    /// with it off the keys are marked untracked (compared against the
    /// tip at read time, as before) until the journal ships out — a gate
    /// that comes on later must not trust a bound that missed rows.
    fn note_unshipped_seqs(&self, touched: &crate::replay::TouchSet) {
        if touched.dentries.is_empty() && touched.inos.is_empty() {
            return;
        }
        let seq = if self.session.durable_gated() {
            self.journal_tip().unwrap_or(UNTRACKED)
        } else {
            UNTRACKED
        };
        self.unshipped_seqs.lock().unwrap().note(touched, seq);
    }

    /// Plan 30 §M9, per row: the journal seq through which the rows the
    /// unshipped journal wrote for `keys` reach — `None` when none of
    /// them is touched, [`UNTRACKED`] when some key's rows are not
    /// tracked (the caller compares the tip). The read semantics are
    /// [`Self::unshipped_touches_keys`]'s.
    pub(crate) fn unshipped_seq_for(&self, keys: &[crate::session::ReadKey]) -> Option<u64> {
        if !self.unshipped_touches_keys(keys) {
            return None;
        }
        let seqs = self.unshipped_seqs.lock().unwrap();
        let mut need = 0u64;
        for k in keys {
            let s = match k {
                crate::session::ReadKey::Dentry(parent, name) => seqs
                    .dentries
                    .get(&(*parent, name.clone()))
                    .copied()
                    .unwrap_or(0),
                crate::session::ReadKey::Ino(ino) => seqs.inos.get(ino).copied().unwrap_or(0),
                crate::session::ReadKey::Dir(dir) => seqs
                    .inos
                    .get(dir)
                    .copied()
                    .unwrap_or(0)
                    .max(seqs.dirs.get(dir).copied().unwrap_or(0)),
            };
            need = need.max(s);
        }
        // A key of the set with no bound at all (journaled before this
        // map existed for it): untracked.
        Some(if need == 0 { UNTRACKED } else { need })
    }

    /// [`Self::unshipped_gen`]'s value, for [`Self::clear_unshipped_since`].
    pub(crate) fn unshipped_gen(&self) -> u64 {
        self.unshipped_gen.load(Ordering::SeqCst)
    }

    /// The journal shipped out completely when the ship's acknowledgement
    /// read it, `gen` ([`Self::unshipped_gen`]) taken then, under the
    /// store's write lock: nothing unshipped touches anything any more —
    /// unless a row was noted since. A writer notes its rows after its
    /// commit, and one that committed after the acknowledgement's commit
    /// may have noted them before this runs: clearing then made its
    /// unshipped row invisible to a ReadIndex position (plan 30 §M8; the
    /// strict reader read the shipped state, `readdirplus-strict`'s `""`)
    /// and to a forward reply's `base` (§M5). The set then stays as it is,
    /// conservative, until the next acknowledgement with no writer beside
    /// it. Both sets are cleared under `unshipped`'s lock, which a writer
    /// takes first, so a note after this keeps both its parts.
    pub(crate) fn clear_unshipped_since(&self, gen: u64) {
        let mut mine = self.unshipped.lock().unwrap();
        if self.unshipped_gen.load(Ordering::SeqCst) != gen {
            return;
        }
        *mine = crate::replay::TouchSet::default();
        *self.unshipped_seqs.lock().unwrap() = UnshippedSeqs::default();
    }

    /// Tests only: every journaled row has shipped (the unshipped set is
    /// empty), as a ship's acknowledgement with no writer beside it leaves it.
    #[cfg(any(test, feature = "test-util"))]
    pub fn mark_shipped_for_tests(&self) {
        self.clear_unshipped_since(self.unshipped_gen());
    }

    /// Tests only: `ino`'s record was journaled and has not shipped (the
    /// holder's own manifest commit notes it so).
    #[cfg(any(test, feature = "test-util"))]
    pub fn note_unshipped_ino_for_tests(&self, ino: u64) {
        self.note_unshipped_ino(ino);
    }

    /// A node serves this store from now on: no other authority core may start on it.
    pub fn note_served(&self) {
        self.served.store(true, Ordering::SeqCst);
    }

    pub fn is_served(&self) -> bool {
        self.served.load(Ordering::SeqCst)
    }

    /// The epoch this node executes under as holder, 0 when it holds none.
    pub fn holder_epoch(&self) -> u64 {
        self.holder_epoch.load(Ordering::SeqCst)
    }

    /// Set (or, with 0, clear) the holder epoch: every change of tenure comes
    /// through here. What this process journaled of the inbox positions
    /// (`journaled_acks`) is the old tenure's, whose rows can be stranded.
    pub fn set_holder_epoch(&self, epoch: u64) {
        self.journaled_acks().clear();
        self.holder_epoch.store(epoch, Ordering::SeqCst);
    }

    /// From here on this node journals a row of its own only while it holds a lease
    /// ([`Self::holder_epoch`]).
    pub fn note_core_started(&self) {
        self.core_started.store(true, Ordering::SeqCst);
    }

    /// For tests that write what their node has from before its core started (a journal
    /// that is on disk at the start), or in place of what another node would have sent:
    /// until the guard is dropped.
    #[cfg(any(test, feature = "test-util"))]
    pub fn before_the_core_for_tests(&self) -> BeforeTheCore<'_> {
        self.core_started.store(false, Ordering::SeqCst);
        BeforeTheCore(self)
    }

    /// For unit tests of the tree publisher, which publish local writes
    /// nothing shipped: treat them as the log (see `publish_unshipped`).
    pub fn set_publish_unshipped_for_tests(&self, on: bool) {
        self.publish_unshipped.store(on, Ordering::Relaxed);
    }

    // ---- incarnation (plan 30 §M2) ----

    /// ADR-91 (M6): the first incarnation of this node whose own ops carry
    /// a file token (R2), recorded at the first start of a binary that mints
    /// them as `incarnation`, the one starting. An own queued replay whose
    /// rid is of an earlier incarnation was tagged one token per minter and
    /// may lack its file's grant. A value that cannot be read as an
    /// incarnation is [`u32::MAX`]: every own replay counts as unmarked.
    ///
    /// The mark is the incarnation, not a field of the record: a downgrade to
    /// a binary without file tokens followed by an upgrade keeps the old
    /// value, so replays queued by the older binary in between (their tags
    /// again one token per minter) count as marked. Not enforceable here (the
    /// older binary does not know the mark), and a rollback is outside what
    /// ADR-91 covers: the same replays are as exposed as on a tree without
    /// ADR-91.
    pub fn file_tokens_since(&self, incarnation: u32) -> Result<u32, MetaError> {
        let mut tx = self.db.write_tx();
        if let Some(v) = kv_get_u64(&tx, &self.local, KV_FILE_TOKENS_SINCE)? {
            return Ok(u32::try_from(v).unwrap_or(u32::MAX));
        }
        kv_set_tx(
            &mut tx,
            &self.local,
            KV_FILE_TOKENS_SINCE,
            &incarnation.to_string(),
        );
        tx.commit()?;
        Ok(incarnation)
    }

    // ---- completed (plan 30 §M2 exactly-once) ----

    /// The position (journal seq) `rid` was completed at, if this
    /// replica has tailed a segment carrying its `Completed` record (or,
    /// for a rid this node itself executed as holder and has not yet
    /// shipped, the record it produced — see `recent_outcome`).
    ///
    /// Plan 30 §M13: an *executed* rid only. A rid the log refused
    /// (`LogRecord::Refused`, inbox path) has a `completed` row too but
    /// answers `None` here and `Some(code)` from [`Self::refused_code`];
    /// every dedup site asks both (`Self::completed_outcome`).
    pub fn completed_position(&self, rid: crate::rid::Rid) -> Result<Option<u64>, MetaError> {
        Ok(match self.completed_outcome(rid)? {
            Some(inbox::CompletedOutcome::Executed { position }) => Some(position),
            _ => None,
        })
    }

    /// Encode a `completed` row value: `position(8 BE) ++
    /// recorded_at_ms(8 BE)`. `recorded_at_ms` is this replica's own
    /// clock at apply time (not the writer's), matching the tolerance
    /// the rest of the system already gives cross-node clocks (e.g.
    /// atime's skew guard) — retention only needs a rough age, not a
    /// linearizable one.
    pub(crate) fn encode_completed_row(
        position: u64,
        recorded_at_ms: i64,
        local: &SingleWriterTxKeyspace,
    ) -> Vec<u8> {
        let mut v = Self::completed_row_base(position, recorded_at_ms);
        Self::push_tx_first(&mut v, position, local);
        v
    }

    fn completed_row_base(position: u64, recorded_at_ms: i64) -> Vec<u8> {
        let mut v = Vec::with_capacity(27);
        v.extend_from_slice(&position.to_be_bytes());
        v.extend_from_slice(&recorded_at_ms.to_be_bytes());
        v
    }

    /// A row of this node's own journal written inside a local-write bracket
    /// ends in the bracket's `journal_tx` key.
    fn push_tx_first(v: &mut Vec<u8>, position: u64, local: &SingleWriterTxKeyspace) {
        if let Some(first) = journal::TxFirstGuard::current(local) {
            if position != 0 && first <= position {
                v.extend_from_slice(&first.to_be_bytes());
            }
        }
    }

    /// Plan 30 §M13: a `completed` row for a rid the log *refused*:
    /// the executed row's first 16 bytes (so retention reads the same
    /// `recorded_at`), then an outcome tag `1` and the refusal's portable
    /// [`constellation_types::Code`] wire number (plan 31 §7). Either row
    /// may end in its transaction's first journal seq: an executed row is 16
    /// or 24 bytes, a refused one 19 or 27.
    pub(crate) fn encode_refused_row(
        position: u64,
        recorded_at_ms: i64,
        code: constellation_types::Code,
        local: &SingleWriterTxKeyspace,
    ) -> Vec<u8> {
        let mut v = Self::completed_row_base(position, recorded_at_ms);
        v.push(inbox::ROW_TAG_REFUSED);
        v.extend_from_slice(&code.to_wire().to_be_bytes());
        Self::push_tx_first(&mut v, position, local);
        v
    }

    /// A `completed` row of another store, as this one may keep it: without
    /// the other journal's transaction key.
    pub(crate) fn strip_tx_first(row: &[u8]) -> &[u8] {
        match row.len() {
            24 => &row[..16],
            27 => &row[..19],
            _ => row,
        }
    }

    /// The holder's in-memory answer for `rid`, if it executed it as
    /// holder and has not yet dropped it from `recent` (dead by its
    /// requester's floor, or aged out and dead: `forget_dead_recent`,
    /// `prune_recent_older_than`). Kept separate from
    /// `completed_position` because `recent` also carries *which*
    /// records the reply must repeat verbatim, not just "did this
    /// happen".
    pub fn recent_outcome(&self, rid: crate::rid::Rid) -> Option<Vec<crate::record::LogRecord>> {
        let recent = self.recent.lock().unwrap();
        recent
            .get(&(rid.node, rid.incarnation))?
            .get(&rid.seq)
            .map(|(_, recs)| recs.clone())
    }

    /// Record that the holder just executed `rid`, producing `records`,
    /// so a retry (same rid, same still-live holder) gets an identical
    /// reply instead of executing again. Refusals are never recorded
    /// here (per plan 30 §M2: "a retried refused op is re-evaluated").
    ///
    /// Bounds the per-`(node, incarnation)` bucket at
    /// [`MAX_RECENT_PER_INCARNATION`] regardless of whether
    /// `acked_through` ever advances for it — dropping the oldest
    /// (lowest-seq) entries first, since those are the ones a live
    /// requester would have acked first if it were still around. This
    /// is defense in depth: the primary fix is every completion path in
    /// `mutate_op_rebasable` calling `mark_acked`, so the requester's own
    /// `acked_through` should keep this bucket far under the cap in
    /// practice.
    pub fn remember_outcome(&self, rid: crate::rid::Rid, records: &[crate::record::LogRecord]) {
        let now_ms = constellation_fs_core::types::now_ns() / 1_000_000;
        // The row this outcome belongs to is committed before the caller
        // remembers the outcome. Its position is noted once the entry is in
        // `recent` (`RecentPositions::admit`), for a ship that covered the
        // row before: the writer's own note found no entry to keep it for.
        let row = match self.completed_entry(rid) {
            Ok(Some((inbox::CompletedOutcome::Executed { .. }, position))) => Ok(Some(position)),
            Ok(Some((inbox::CompletedOutcome::Refused { .. }, _))) | Ok(None) => Ok(None),
            Err(error) => {
                tracing::error!(
                    %error,
                    node = rid.node,
                    incarnation = rid.incarnation,
                    seq = rid.seq,
                    "recent: the row of a remembered outcome did not read; every ship's prune fails until it does"
                );
                Err(())
            }
        };
        #[cfg(test)]
        REMEMBER_PAUSE.with(|p| {
            if let Some(hook) = p.borrow().as_ref() {
                hook(self);
            }
        });
        let mut recent = self.recent.lock().unwrap();
        let bucket = recent.entry((rid.node, rid.incarnation)).or_default();
        let entry = bucket
            .entry(rid.seq)
            .or_insert_with(|| (now_ms, Vec::new()));
        entry.1.extend(records.iter().cloned());
        self.recent_pos.admit(rid, row);
        // ADR-88 (DF0): the cap evicts only outcomes whose rid is dead (at
        // or below its requester's floor and not pinned, as seen on its
        // forwards): an outcome a copy of the rid may still dedup to is
        // never evicted for room. With none to evict the bucket grows past
        // the cap (bounded by the requester's work in flight and its pins),
        // counted.
        if bucket.len() > MAX_RECENT_PER_INCARNATION {
            let fp = self
                .floors
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&(rid.node, rid.incarnation))
                .cloned();
            if let Some(fp) = fp {
                let excess = bucket.len() - MAX_RECENT_PER_INCARNATION;
                let evict: Vec<u64> = bucket
                    .range(..=fp.floor)
                    .map(|(seq, _)| *seq)
                    .filter(|seq| fp.kills(*seq))
                    .take(excess)
                    .collect();
                for seq in evict {
                    bucket.remove(&seq);
                    self.recent_pos.forget(crate::rid::Rid { seq, ..rid });
                }
            }
            if bucket.len() > MAX_RECENT_PER_INCARNATION {
                self.recent_over_cap.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// How many outcomes were kept past [`MAX_RECENT_PER_INCARNATION`] for
    /// want of a dead one to evict, since the last call (ADR-88, DF0).
    pub fn take_recent_over_cap(&self) -> u64 {
        self.recent_over_cap.swap(0, Ordering::Relaxed)
    }

    /// Forget the holder's answer for `rid` (plan 30 §M3b): its
    /// transaction was stranded and rolled back, so a retry must not be
    /// told it took effect. Called from inside the stranding transaction;
    /// if that transaction then fails to commit, the only cost is one
    /// retry answered from `completed` instead of from here.
    pub(crate) fn forget_recent(&self, rid: crate::rid::Rid) {
        let mut recent = self.recent.lock().unwrap();
        let key = (rid.node, rid.incarnation);
        let now_empty = match recent.get_mut(&key) {
            Some(bucket) => {
                bucket.remove(&rid.seq);
                self.recent_pos.forget(rid);
                bucket.is_empty()
            }
            None => false,
        };
        if now_empty {
            recent.remove(&key);
        }
    }

    /// Drop every `recent` entry, across every requester, whose recorded
    /// time is older than `retention_ms` — the age-based half of
    /// [`Self::remember_outcome`]'s size cap, for a requester that never
    /// sends another op (so `acked_through` never arrives) or crashes
    /// outright. Meant to run on a periodic timer (like
    /// [`Self::prune_completed`]), not per request: it walks every
    /// bucket, which `forget_dead_recent`'s per-request, single-bucket
    /// range deliberately does not.
    pub fn prune_recent_older_than(&self, now_ms: i64, retention_ms: i64) -> u64 {
        // ADR-88 (DF0): only an outcome whose rid is dead is dropped; with
        // no floor seen for the requester none is.
        let floors = self
            .floors
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let mut recent = self.recent.lock().unwrap();
        let mut pruned = 0u64;
        recent.retain(|key, bucket| {
            let before = bucket.len();
            if let Some(fp) = floors.get(key) {
                bucket.retain(|seq, (recorded_at, _)| {
                    let keep =
                        now_ms.saturating_sub(*recorded_at) <= retention_ms || !fp.kills(*seq);
                    if !keep {
                        self.recent_pos.forget(crate::rid::Rid {
                            node: key.0,
                            incarnation: key.1,
                            seq: *seq,
                        });
                    }
                    keep
                });
            }
            pruned += (before - bucket.len()) as u64;
            !bucket.is_empty()
        });
        pruned
    }

    /// ADR-88 (DF0): drops the `recent` outcomes of `node`'s incarnation
    /// whose rid `fp` kills: at or below the requester's floor and not
    /// pinned. (Main dropped everything at or below the floor, and a decided
    /// rid's copies could still dedup to it.)
    pub(crate) fn forget_dead_recent(
        &self,
        node: u64,
        incarnation: u32,
        fp: &crate::floor::FloorPins,
    ) {
        let mut recent = self.recent.lock().unwrap();
        let key = (node, incarnation);
        let now_empty = if let Some(bucket) = recent.get_mut(&key) {
            let dead: Vec<u64> = bucket
                .range(..=fp.floor)
                .map(|(seq, _)| *seq)
                .filter(|seq| fp.kills(*seq))
                .collect();
            for seq in dead {
                bucket.remove(&seq);
                self.recent_pos.forget(crate::rid::Rid {
                    node,
                    incarnation,
                    seq,
                });
            }
            bucket.is_empty()
        } else {
            false
        };
        if now_empty {
            recent.remove(&key);
        }
    }

    /// Remove every `completed` row whose value (recorded at apply time)
    /// is older than `retention_ms`. Returns the number of rows removed.
    /// `now_ms` is the caller's clock (unit-testable without sleeping).
    ///
    /// Two phases, so that the store's single writer lock is never held
    /// for a walk of the whole table: every rid the cluster completed in
    /// the retention window, and the tombstones the last vacuum left. That
    /// walk used to run in one write transaction, and every writer of a
    /// root (its FUSE workers, the authority's apply and ack, a backup's
    /// append) queued behind it for as long as the table is long (80 ms at
    /// 270,000 rows: `store::lock_bench`). The candidates are
    /// read from a snapshot, without the lock; they are then removed
    /// [`PRUNE_COMPLETED_BATCH`] at a time, each row read again under the
    /// writer lock and removed only if it is still stale. A row a segment
    /// recorded again since the snapshot (a fresh `recorded_at`) stays, a
    /// row gone meanwhile is not counted, and a row written after the
    /// snapshot is no candidate (the next prune looks at it). The rule that
    /// decides a row is the same as it was, and it is decided where the row
    /// is removed, so the exactly-once window of a rid ends exactly where
    /// it did. A failed batch leaves the batches before it removed and the
    /// rest for the next prune: each row goes on its own, so no prefix of
    /// them is wrong. A row too short to carry a time is never removed, as
    /// before.
    pub fn prune_completed(&self, now_ms: i64, retention_ms: i64) -> Result<u64, MetaError> {
        // ADR-88 (DF0): a row is dropped only when the retention has passed
        // *and* its rid is dead (at or below its requester's floor and not
        // pinned: nothing of it can still run, so nothing can need the row
        // to dedup to). A rid whose requester published no floor is kept (no
        // fact says it is dead), and so is a row of this node's own
        // unshipped journal (a nonzero position past what the log holds).
        let shipped = self.journal_acked_seq()?;
        let candidates: Vec<Vec<u8>> = {
            let r = self.db.read_tx();
            let mut floors = floor::FloorCache::default();
            let mut out = Vec::new();
            for guard in r.iter(&self.completed) {
                let (k, v) = guard.into_inner()?;
                if row_droppable(
                    &r,
                    &self.local,
                    &mut floors,
                    (now_ms, retention_ms, shipped),
                    &k,
                    &v,
                )? {
                    out.push(k.to_vec());
                }
            }
            out
        };
        #[cfg(test)]
        prune_hook::fire(self, prune_hook::At::Candidates);
        let mut n = 0u64;
        for batch in candidates.chunks(PRUNE_COMPLETED_BATCH) {
            let mut tx = self.db.write_tx();
            let held_since = std::time::Instant::now();
            let mut removed = 0u64;
            let mut floors = floor::FloorCache::default();
            let mut trimmed = trims::Trimmed::default();
            for k in batch {
                let Some(v) = tx.get(&self.completed, k.clone())? else {
                    continue;
                };
                if row_droppable(
                    &tx,
                    &self.local,
                    &mut floors,
                    (now_ms, retention_ms, shipped),
                    k,
                    &v,
                )? {
                    let rid = crate::rid::Rid::from_key(k)
                        .ok_or_else(|| MetaError::Invalid("completed key".into()))?;
                    self.note_taken_back_trimmed(rid, &v)?;
                    self.completed.drop_row(&mut tx, rid);
                    trimmed.note(k);
                    removed += 1;
                }
            }
            trimmed.write_tx(&mut tx, &self.local)?;
            #[cfg(test)]
            prune_hook::fire(self, prune_hook::At::Commit(removed));
            if removed > 0 {
                tx.commit()?;
                n += removed;
            } else {
                drop(tx);
            }
            // The writer lock is not handed to the longest waiter: a thread
            // that lets go of it and asks again takes it back before the
            // writers it woke have run (vendor/fjall, `WriterLock`), so
            // batches in a row would be one long hold with gaps nobody can
            // use. Stay away for as long as the batch held it (at least
            // `PRUNE_COMPLETED_PAUSE_MIN`): the writers that queued behind
            // it get their turn, and the prune takes at most half of the
            // lock.
            std::thread::sleep(held_since.elapsed().max(PRUNE_COMPLETED_PAUSE_MIN));
        }
        Ok(n)
    }

    // ---- applied seq ----

    pub fn applied_seq(&self) -> Result<u64, MetaError> {
        read_faults::check("applied_seq")?;
        let r = self.db.read_tx();
        applied_seq_at(&r, &self.local)
    }

    pub fn applied_seq_at(&self, r: &impl Readable) -> Result<u64, MetaError> {
        applied_seq_at(r, &self.local)
    }

    pub fn set_applied_seq(&self, seq: u64) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        note_applied_seq_tx(&mut tx, &self.local, seq, true)?;
        tx.commit()?;
        Ok(())
    }

    /// A log position from which on this replica applied no segment that may
    /// have changed an entry of the namespace: the log's tree at any position
    /// from here to the applied one is the same. Never above the applied
    /// position, and equal to it when nothing better is known.
    pub fn changed_seq_at(&self, r: &impl Readable) -> Result<u64, MetaError> {
        changed_seq_at(r, &self.local)
    }

    /// The journal position the last applied or shipped segment reached
    /// (`KV_APPLIED_POS`), if any was recorded.
    pub fn applied_pos(&self) -> Result<Option<crate::session::JournalPos>, MetaError> {
        let r = self.db.read_tx();
        applied_pos_at(&r, &self.local)
    }

    /// [`note_applied_pos_tx`] on its own, for tests of the position itself.
    #[cfg(test)]
    pub(crate) fn note_applied_pos(
        &self,
        pos: crate::session::JournalPos,
    ) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        note_applied_pos_tx(&mut tx, &self.local, pos)?;
        tx.commit()?;
        Ok(())
    }

    // ---- blob store (local Payload::Spilled bodies) ----

    pub(crate) fn hash_blob(bytes: &[u8]) -> constellation_mtree::record::BlobHash {
        constellation_mtree::record::BlobHash(*blake3::hash(bytes).as_bytes())
    }

    pub(crate) fn put_blob(
        tx: &mut SingleWriterWriteTx,
        blobs: &SingleWriterTxKeyspace,
        body: Vec<u8>,
    ) {
        let hash = Self::hash_blob(&body);
        tx.insert(blobs, hash.0.to_vec(), body);
    }

    pub(crate) fn get_blob(
        r: &impl Readable,
        blobs: &SingleWriterTxKeyspace,
        hash: &constellation_mtree::record::BlobHash,
    ) -> Result<Option<Vec<u8>>, MetaError> {
        Ok(r.get(blobs, hash.0)?.map(|v| v.to_vec()))
    }

    // ---------------------------------------------- dirty tracking (M2)

    /// A `ns::Dirty` handle marking writes against this store's `ns`
    /// keyspace. The one thing every `ns`-mutating call site constructs
    /// to route its writes through the tracked path.
    pub(crate) fn dirty_for_ns(&self) -> ns::Dirty<'_> {
        ns::Dirty::tracked(&self.dirty, &self.local, &self.primaries)
    }

    /// As [`Self::dirty_for_ns`], additionally recording every touched
    /// key's before-image into `capture` (plan 30 §M3a speculation log,
    /// `store::spec`).
    pub(crate) fn dirty_capturing<'a>(&'a self, capture: &'a spec::Capture) -> ns::Dirty<'a> {
        ns::Dirty::capturing(&self.dirty, &self.local, &self.primaries, capture)
    }

    /// Every `(key, counter)` currently in `dirty`, under the caller's
    /// snapshot — the publisher's whole read set (plan 29 M2). `counter`
    /// is the value [`Self::clear_dirty_upto`] must be given back to
    /// retire the entry, so a key re-dirtied after the snapshot was taken
    /// (and therefore holding a higher counter by the time the clear
    /// runs) survives the clear.
    pub fn dirty_snapshot(&self, snap: &Snapshot) -> Result<Vec<(Vec<u8>, u64)>, MetaError> {
        read_dirty(snap, &self.dirty)
    }

    /// Remove each `(key, counter)` from `dirty`, but only if `dirty`
    /// still holds exactly the counter observed — a key whose stored
    /// counter has since moved on was re-dirtied after the snapshot this
    /// publish read, by a write this publish never saw, and must stay
    /// dirty for the next one.
    ///
    /// The keys go in chunks of [`CLEAR_DIRTY_CHUNK`], one write
    /// transaction and one commit each, so the writer lock is held for a
    /// bounded time (one transaction of 25k-52k keys held it 13-226 ms, and
    /// the core's priority write waited that long behind it). Splitting is
    /// safe:
    ///
    /// - each key's clear is an independent conditional delete: the chunks
    ///   do not depend on one another;
    /// - an error or a crash between chunks leaves a superset of the true
    ///   dirty set, which the next publish republishes (the same as when the
    ///   publish's `remember()` and this clear are already two
    ///   transactions, `mtree_publish.rs`);
    /// - a key re-dirtied between two chunks holds a higher counter when its
    ///   chunk runs and survives.
    ///
    /// Stops at the first chunk that fails.
    pub fn clear_dirty_upto(&self, keys: &[(Vec<u8>, u64)]) -> Result<(), MetaError> {
        for chunk in keys.chunks(CLEAR_DIRTY_CHUNK) {
            let mut tx = self.db.write_tx();
            for (key, counter) in chunk {
                if let Some(current) = tx.get(&self.dirty, key.clone())? {
                    let current = u64::from_be_bytes(
                        current
                            .as_ref()
                            .try_into()
                            .map_err(|_| MetaError::Invalid("dirty counter".into()))?,
                    );
                    if current <= *counter {
                        tx.remove(&self.dirty, key.clone());
                    }
                }
            }
            tx.commit()?;
        }
        Ok(())
    }

    /// Non-emptiness probe: whether a publish has anything to do at all,
    /// without paying for a full [`Self::dirty_snapshot`]. It still reads
    /// from the keyspace's start, stepping over every tombstone a publish's
    /// clear left there since the last vacuum ([`Self::vacuum_churn`]): not
    /// free on a busy node ([`Self::dirty_probes`]).
    pub fn has_dirty(&self) -> bool {
        self.dirty_probes.fetch_add(1, Ordering::Relaxed);
        self.dirty.first_key_value().is_some()
    }

    /// Purge the tombstones of this node's churn keyspaces (EC2 campaign
    /// 5: a daemon that has served a while gets slower and slower).
    ///
    /// Several keyspaces hold only a small live set but see an insert
    /// and a delete for nearly every operation: `dirty` (every namespace
    /// write, cleared by each publish), `pending_upload` (every chunk
    /// written, cleared once uploaded), the journal and its transaction
    /// index (every op, deleted when shipped), the speculation rows, the
    /// `completed` retention. An LSM keeps the tombstones until a
    /// compaction reaches the last level, and the hot paths read these
    /// keyspaces from their start — `has_dirty` and `dirty_snapshot` on
    /// every sync round, the pending-upload view behind every stream and
    /// ship plan, the journal scans behind every ship — so each of them
    /// walked every delete since the keyspace was last compacted: a
    /// root at 125% CPU and turns of a git workload ten times slower an
    /// hour in (the `git-under-flock-rounds` harness scenario profile:
    /// `has_dirty` and `releasable_prefix` in skip-list and merge
    /// iteration). A keyspace whose entry count (tombstones included)
    /// has grown past four times what the previous vacuum left, and past
    /// [`VACUUM_MIN_ENTRIES`], has its memtable flushed and is compacted
    /// to its last level, which drops them. Returns the keyspaces vacuumed.
    pub fn vacuum_churn(&self) -> Result<Vec<&'static str>, MetaError> {
        let churn: [(&'static str, &SingleWriterTxKeyspace); 15] = [
            ("dirty", &self.dirty),
            ("pending_upload", &self.pending_upload),
            ("pending_upload_by_ino", &self.pending_upload_by_ino),
            ("journal", &self.journal_ks),
            ("journal_tx", &self.journal_tx),
            ("journal_origin", &self.journal_origin),
            ("spec", &self.spec),
            ("spec_live", &self.spec_live),
            ("pending_replay", &self.pending_replay),
            ("completed", self.completed.keyspace()),
            ("atime_journal", &self.atime_journal),
            ("backup_tail", &self.backup_tail),
            ("orphans", &self.orphans),
            ("chunk_ref_by_ino", &self.chunk_ref_by_ino),
            ("local", &self.local),
        ];
        let mut done = Vec::new();
        let mut baselines = self
            .vacuum_baselines
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        for (name, ks) in churn {
            let ks = ks.inner();
            let len = ks.approximate_len();
            let base = baselines.get(name).copied().unwrap_or(0);
            if len < VACUUM_MIN_ENTRIES || len < base.saturating_mul(4) {
                continue;
            }
            ks.rotate_memtable()
                .map_err(|e| MetaError::Invalid(format!("vacuum {name}: {e}")))?;
            // A compaction only reads what is flushed. Without this wait the deletes
            // stayed, and counted as what the vacuum left: each next one came four
            // times later.
            if !self.wait_flushed(ks) {
                break;
            }
            ks.major_compact()
                .map_err(|e| MetaError::Invalid(format!("vacuum {name}: {e}")))?;
            baselines.insert(name, ks.approximate_len());
            done.push(name);
        }
        Ok(done)
    }

    /// Wait until the sealed memtables of `ks` are flushed. `false`: they are not, and the
    /// store closes, is poisoned, or has had [`VACUUM_FLUSH_WAIT`] for it. (fjall's
    /// `rotate_memtable_and_wait` never returns once the flush worker is gone.)
    fn wait_flushed(&self, ks: &fjall::Keyspace) -> bool {
        let started = std::time::Instant::now();
        while ks.sealed_memtable_count() > 0 {
            let late = started.elapsed() > VACUUM_FLUSH_WAIT;
            if late || self.is_closed() || self.db.inner().is_poisoned() {
                return false;
            }
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        true
    }
}

pub(crate) fn next_dirty_seq_tx(
    tx: &mut SingleWriterWriteTx,
    local: &SingleWriterTxKeyspace,
) -> Result<u64, MetaError> {
    let next = last_dirty_seq(tx, local)? + 1;
    kv_set_tx(tx, local, KV_NEXT_DIRTY_SEQ, &next.to_string());
    Ok(next)
}

/// The counter of the newest dirty mark set so far (0: none ever).
fn last_dirty_seq(r: &impl Readable, local: &SingleWriterTxKeyspace) -> Result<u64, MetaError> {
    Ok(kv_get_u64(r, local, KV_NEXT_DIRTY_SEQ)?.unwrap_or(0))
}

/// The dirty marks (key, counter) set after the counter `after`.
fn dirty_after(
    r: &impl Readable,
    dirty: &SingleWriterTxKeyspace,
    after: u64,
) -> Result<Vec<(Vec<u8>, u64)>, MetaError> {
    let mut out = read_dirty(r, dirty)?;
    out.retain(|(_, counter)| *counter > after);
    Ok(out)
}

/// Every dirty mark: (key, counter).
fn read_dirty(
    r: &impl Readable,
    dirty: &SingleWriterTxKeyspace,
) -> Result<Vec<(Vec<u8>, u64)>, MetaError> {
    let mut out = Vec::new();
    for guard in r.iter(dirty) {
        let (k, v) = guard.into_inner()?;
        let counter = u64::from_be_bytes(
            v.as_ref()
                .try_into()
                .map_err(|_| MetaError::Invalid("dirty counter".into()))?,
        );
        out.push((k.to_vec(), counter));
    }
    Ok(out)
}

// ---------------------------------------------------------- free helpers

/// [`Meta::prune_completed`]'s rule for one `completed` row `(k, v)`, read
/// through `r`: past the retention, its rid dead by the requester's logged
/// floor, and not this node's own unshipped journal row. `(now_ms,
/// retention_ms, shipped)`: the caller's clock, the retention and the
/// journal's acknowledged watermark.
fn row_droppable(
    r: &impl Readable,
    local: &SingleWriterTxKeyspace,
    floors: &mut floor::FloorCache,
    (now_ms, retention_ms, shipped): (i64, i64, u64),
    k: &[u8],
    v: &[u8],
) -> Result<bool, MetaError> {
    let Some(recorded_at) = v
        .get(8..16)
        .and_then(|b| <[u8; 8]>::try_from(b).ok())
        .map(i64::from_be_bytes)
    else {
        // (A row too short to carry a time is never removed.)
        return Ok(false);
    };
    if now_ms.saturating_sub(recorded_at) <= retention_ms {
        return Ok(false);
    }
    let position = v
        .get(0..8)
        .and_then(|b| <[u8; 8]>::try_from(b).ok())
        .map(u64::from_be_bytes)
        .ok_or_else(|| MetaError::Invalid("completed row".into()))?;
    if position != 0 && position > shipped {
        return Ok(false);
    }
    let Some(rid) = crate::rid::Rid::from_key(k) else {
        return Ok(false);
    };
    Ok(floors
        .get(r, local, rid.node, rid.incarnation)?
        .is_some_and(|fp| fp.kills(rid.seq)))
}

pub(crate) fn kv_get_tx(
    r: &impl Readable,
    ks: &SingleWriterTxKeyspace,
    key: &str,
) -> Result<Option<String>, MetaError> {
    Ok(r.get(ks, key.as_bytes())?
        .map(|v| String::from_utf8_lossy(&v).into_owned()))
}

pub(crate) fn kv_set_tx(
    tx: &mut SingleWriterWriteTx,
    ks: &SingleWriterTxKeyspace,
    key: &str,
    value: &str,
) {
    tx.insert(ks, key.as_bytes().to_vec(), value.as_bytes().to_vec());
}

/// The stream rows among `heads` that this node executed itself, as `(gen, idx)`.
fn own_rows(heads: &[(u64, local::JournalTxHead)]) -> std::collections::BTreeSet<(u64, u64)> {
    let own = heads.iter().map(|(_, head)| head);
    own.filter(|head| head.gen != 0 && !head.appended)
        .map(|head| (head.gen, head.idx))
        .collect()
}

/// The generations a session begins with ([`Meta::read_generation_seeds`]).
pub(crate) struct GenerationSeeds {
    max_gen: u64,
    live: std::collections::BTreeSet<u64>,
    gens: std::collections::BTreeSet<u64>,
    of: std::collections::BTreeMap<u64, GenerationSeed>,
}

struct GenerationSeed {
    /// What the log carries, or this node appended as the root.
    idx: u64,
    /// What this store holds: `idx`, and the node's own rows right above it.
    held: u64,
    cut: Option<u64>,
    shipped: u64,
}

/// The number under `key`, `None` when there is none.
///
/// # Errors
/// A value that is not a number: it says something, and not "none".
pub(crate) fn kv_number_tx(
    r: &impl Readable,
    ks: &SingleWriterTxKeyspace,
    key: &str,
) -> Result<Option<u64>, MetaError> {
    kv_get_tx(r, ks, key)?
        .map(|v| {
            v.parse()
                .map_err(|_| MetaError::Invalid(format!("{key} is not a number: {v:?}")))
        })
        .transpose()
}

pub(crate) fn applied_pos_at(
    r: &impl Readable,
    local: &SingleWriterTxKeyspace,
) -> Result<Option<crate::session::JournalPos>, MetaError> {
    read_faults::check("applied position")?;
    let Some(raw) = kv_get_tx(r, local, KV_APPLIED_POS)? else {
        return Ok(None);
    };
    let pos = raw.split_once(':').and_then(|(epoch, jseq)| {
        Some(crate::session::JournalPos {
            epoch: epoch.parse().ok()?,
            jseq: jseq.parse().ok()?,
        })
    });
    pos.map(Some)
        .ok_or_else(|| MetaError::Invalid(format!("{KV_APPLIED_POS} is not a position: {raw:?}")))
}

/// `apply_segment_rows`' share of the above, inside its transaction.
pub(crate) fn note_applied_pos_tx(
    tx: &mut SingleWriterWriteTx,
    local: &SingleWriterTxKeyspace,
    pos: crate::session::JournalPos,
) -> Result<(), MetaError> {
    if applied_pos_at(tx, local)?.is_none_or(|cur| cur < pos) {
        kv_set_tx(
            tx,
            local,
            KV_APPLIED_POS,
            &format!("{}:{}", pos.epoch, pos.jseq),
        );
    }
    Ok(())
}

fn kv_get_u64(
    r: &impl Readable,
    ks: &SingleWriterTxKeyspace,
    key: &str,
) -> Result<Option<u64>, MetaError> {
    match kv_get_tx(r, ks, key)? {
        Some(s) => s
            .parse()
            .map(Some)
            .map_err(|_| MetaError::Invalid(format!("{key} is not a u64"))),
        None => Ok(None),
    }
}

fn prefix_of(r: &impl Readable, local: &SingleWriterTxKeyspace) -> Result<u64, MetaError> {
    Ok(kv_get_u64(r, local, KV_NODE_PREFIX)?.unwrap_or(0))
}

fn applied_seq_at(r: &impl Readable, local: &SingleWriterTxKeyspace) -> Result<u64, MetaError> {
    Ok(kv_get_u64(r, local, KV_APPLIED_SEQ)?.unwrap_or(0))
}

fn changed_seq_at(r: &impl Readable, local: &SingleWriterTxKeyspace) -> Result<u64, MetaError> {
    let applied = applied_seq_at(r, local)?;
    let Some(raw) = kv_get_tx(r, local, KV_CHANGED_SEQ)? else {
        return Ok(applied);
    };
    let (changed, at) = raw
        .split_once(':')
        .and_then(|(changed, at)| Some((changed.parse::<u64>().ok()?, at.parse::<u64>().ok()?)))
        .ok_or_else(|| MetaError::Invalid(format!("{KV_CHANGED_SEQ} is not a pair: {raw:?}")))?;
    Ok(if at == applied {
        changed.min(applied)
    } else {
        applied
    })
}

/// Move the applied position to the segment at `seq`, which may have changed
/// an entry (`changes`) or holds nothing that could.
pub(crate) fn note_applied_seq_tx(
    tx: &mut SingleWriterWriteTx,
    local: &SingleWriterTxKeyspace,
    seq: u64,
    changes: bool,
) -> Result<(), MetaError> {
    // Nothing is known of a segment between the two positions.
    let next = applied_seq_at(&*tx, local)?.checked_add(1) == Some(seq);
    if next && !changes {
        let changed = changed_seq_at(&*tx, local)?;
        kv_set_tx(tx, local, KV_CHANGED_SEQ, &format!("{changed}:{seq}"));
    } else if tx.get(local, KV_CHANGED_SEQ)?.is_some() {
        tx.remove(local, KV_CHANGED_SEQ);
    }
    kv_set_tx(tx, local, KV_APPLIED_SEQ, &seq.to_string());
    Ok(())
}

/// Decode an `ino_alloc` cursor value: `block_start(8 BE) ++ used(4 BE)`.
fn decode_cursor(bytes: &[u8]) -> Result<(u64, u32), MetaError> {
    if bytes.len() != 12 {
        return Err(MetaError::Invalid("ino_alloc cursor".into()));
    }
    let block_start = u64::from_be_bytes(bytes[0..8].try_into().unwrap());
    let used = u32::from_be_bytes(bytes[8..12].try_into().unwrap());
    Ok((block_start, used))
}

fn encode_cursor(block_start: u64, used: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity(12);
    out.extend_from_slice(&block_start.to_be_bytes());
    out.extend_from_slice(&used.to_be_bytes());
    out
}

/// Allocate the next counter value for `dir`'s active ino block,
/// reserving a fresh `INO_BLOCK_SIZE` block from the node's global
/// counter if needed (see [`INO_BLOCK_SIZE`]). Crash-safe by
/// construction: the cursor update and the global counter bump (when a
/// new block is drawn) happen in the same write transaction the caller
/// commits along with the create itself, exactly as the old single
/// `next_ino++` did.
pub(crate) fn alloc_ino_tx(
    tx: &mut SingleWriterWriteTx,
    local: &SingleWriterTxKeyspace,
    ino_alloc: &SingleWriterTxKeyspace,
    dir: constellation_fs_core::Ino,
) -> Result<constellation_fs_core::Ino, MetaError> {
    let dir_key = dir.to_be_bytes();
    let cursor = tx
        .get(ino_alloc, dir_key)?
        .map(|v| decode_cursor(&v))
        .transpose()?;
    let (block_start, used) = match cursor {
        Some((block_start, used)) if used < INO_BLOCK_SIZE as u32 => (block_start, used),
        _ => {
            // No block yet, or `dir`'s block is full: reserve the next
            // free block from the global counter. Rounding the counter
            // up to a block boundary keeps every block aligned, which is
            // what makes `reclaim_ino_counter` below a cheap block-level
            // (not per-ino) operation.
            let next = kv_get_u64(tx, local, KV_NEXT_INO)?
                .ok_or_else(|| MetaError::Invalid("next_ino missing".into()))?;
            let block_start = next.div_ceil(INO_BLOCK_SIZE) * INO_BLOCK_SIZE;
            // A block never crosses the top of the range this mount reserved
            // in the registry: past it another process of this node id may
            // draw (`constellation_store_s3::mount`). Checked before anything
            // is written; no range at all (a store no mount ran on) owns the
            // whole space.
            if let Some(hi) = kv_get_u64(tx, local, KV_INO_RESERVED_HI)? {
                if block_start
                    .checked_add(INO_BLOCK_SIZE)
                    .is_none_or(|end| end > hi)
                {
                    return Err(MetaError::InoReserveExhausted { hi });
                }
            }
            kv_set_tx(
                tx,
                local,
                KV_NEXT_INO,
                &(block_start + INO_BLOCK_SIZE).to_string(),
            );
            (block_start, 0)
        }
    };
    let counter = block_start + used as u64;
    if counter >= 1u64 << INO_PREFIX_SHIFT {
        return Err(MetaError::Invalid(
            "node ino space exhausted (40-bit counter overflow)".into(),
        ));
    }
    tx.insert(
        ino_alloc,
        dir_key.to_vec(),
        encode_cursor(block_start, used + 1),
    );
    let prefix = kv_get_u64(tx, local, KV_NODE_PREFIX)?.unwrap_or(0);
    Ok((prefix << INO_PREFIX_SHIFT) | counter)
}

/// Bump `next_ino` past the whole block containing `ino`, so replaying
/// local history can never let a future block allocation overlap a
/// number this node has already handed out under its own prefix. Blocks
/// are always aligned to `INO_BLOCK_SIZE` (see `alloc_ino_tx`), so
/// "protect this ino" and "protect its block" are the same operation.
/// Mirrors `apply_foreign`'s recompute in the old engine.
pub(crate) fn reclaim_ino_counter(
    tx: &mut SingleWriterWriteTx,
    local: &SingleWriterTxKeyspace,
    ino: u64,
) -> Result<(), MetaError> {
    let prefix = kv_get_u64(tx, local, KV_NODE_PREFIX)?.unwrap_or(0);
    let lo = prefix << INO_PREFIX_SHIFT;
    let hi = (prefix + 1) << INO_PREFIX_SHIFT;
    if ino < lo || ino >= hi {
        return Ok(());
    }
    let counter = ino & ((1u64 << INO_PREFIX_SHIFT) - 1);
    let block_end = (counter / INO_BLOCK_SIZE + 1) * INO_BLOCK_SIZE;
    let next = kv_get_u64(tx, local, KV_NEXT_INO)?.unwrap_or(0);
    if block_end > next {
        kv_set_tx(tx, local, KV_NEXT_INO, &block_end.to_string());
    }
    Ok(())
}

/// Test-only: a hook run on the pruning thread once
/// [`Meta::prune_completed`] has its candidates (outside the writer lock:
/// where another writer's change of one can land) and right before each
/// batch commits (with the writer lock held: it must not write).
#[cfg(test)]
pub(crate) mod prune_hook {
    use super::Meta;
    use std::cell::RefCell;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(crate) enum At {
        Candidates,
        /// A batch about to commit (or be dropped, with nothing to remove),
        /// with how many rows it removes.
        Commit(u64),
    }

    pub(crate) type Hook = Box<dyn FnMut(&Meta, At)>;

    thread_local! {
        static HOOK: RefCell<Option<Hook>> = const { RefCell::new(None) };
    }

    pub(crate) fn set(hook: Option<Hook>) {
        HOOK.with(|h| *h.borrow_mut() = hook);
    }

    pub(crate) fn fire(meta: &Meta, at: At) {
        let hook = HOOK.with(|h| h.borrow_mut().take());
        if let Some(mut hook) = hook {
            hook(meta, at);
            HOOK.with(|h| *h.borrow_mut() = Some(hook));
        }
    }
}

impl Drop for Meta {
    fn drop(&mut self) {
        // Best effort: an orderly close leaves nothing only in OS buffers
        // and flushes the memtables, so the next open replays no journal. A
        // temporary store is deleted anyway.
        if !self.closed.load(Ordering::Acquire) && self.path.is_some() {
            let _ = self.close();
        } else {
            let _ = self.db.persist(fjall::PersistMode::SyncAll);
        }
    }
}

#[cfg(test)]
mod usage_tests {
    use super::UsageTracker;

    /// Two deltas that together exceed the i64 range pin the counter at
    /// the bound instead of wrapping it to a plausible wrong value.
    #[test]
    fn usage_adjust_saturates_instead_of_wrapping() {
        let usage = UsageTracker::new(0, 0);
        usage.adjust(i64::MAX, 1);
        usage.adjust(i64::MAX, 1);
        assert_eq!(usage.load(), (i64::MAX as u64, 2));
        usage.adjust(i64::MIN, -1);
        usage.adjust(i64::MIN, -1);
        assert_eq!(usage.load(), (0, 0), "a negative counter reads as zero");
        usage.adjust(-1, 0);
        assert_eq!(usage.load().0, 0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MetaStore;
    use constellation_fs_core::types::ROOT_INO;

    /// Plan 42 §5.1.5: a pass's rolled-back rows are reported by the
    /// thread that noted them, after its commit; another thread's report
    /// (a foreign apply's, or another pass's) does not take them while the
    /// noting transaction may still be open.
    #[test]
    fn rolled_back_rows_are_reported_by_the_noting_thread_only() {
        let meta = Arc::new(Meta::open_in_memory().unwrap());
        let seen: Arc<std::sync::Mutex<Vec<RolledBack>>> = Arc::default();
        {
            let seen = seen.clone();
            meta.set_rollback_hook(Box::new(move |rows| {
                seen.lock().unwrap().extend_from_slice(rows)
            }));
        }
        let (noted_tx, noted_rx) = std::sync::mpsc::channel();
        let (commit_tx, commit_rx) = std::sync::mpsc::channel::<()>();
        let pass = {
            let meta = meta.clone();
            std::thread::spawn(move || {
                let key = constellation_mtree::keys::inode(7);
                meta.note_rolled_back([key.as_slice()]);
                noted_tx.send(()).unwrap();
                // ... the pass's transaction commits here ...
                commit_rx.recv().unwrap();
                meta.report_rolled_back();
            })
        };
        noted_rx.recv().unwrap();
        meta.note_foreign_applied(&[]);
        meta.report_rolled_back();
        assert!(seen.lock().unwrap().is_empty(), "not before its commit");
        commit_tx.send(()).unwrap();
        pass.join().unwrap();
        assert_eq!(*seen.lock().unwrap(), vec![RolledBack::Inode(7)]);
    }

    /// A truncate cuts the file's content, not just its size: the stored
    /// manifest's `file_len` drops to the new size and the chunks wholly
    /// past it go — on the node that executes the `setattr` and on every
    /// replica that applies its log record — so a later extension (a
    /// size increase, which leaves the manifest alone) cannot bring the
    /// cut bytes back.
    #[test]
    fn a_truncate_cuts_the_manifest_everywhere() {
        use constellation_fs_core::{ChunkInfo, Manifest};
        use replicix_chunkfmt::ChunkHash;
        let chunks = [(0u64, ChunkHash::of(b"a")), (1, ChunkHash::of(b"b"))]
            .into_iter()
            .collect();
        let manifest = Manifest::from_sparse_chunks(16, 30, chunks, 8, ChunkHash::of)
            .0
            .encode();
        let holder = Meta::open_in_memory().unwrap();
        holder.set_node_prefix(1).unwrap();
        let follower = Meta::open_in_memory().unwrap();
        follower.set_node_prefix(2).unwrap();
        let f = holder.create(ROOT_INO, "f", 0o644, 0, 0).unwrap();
        holder.set_manifest(f.ino, &manifest, 30).unwrap();
        holder
            .setattr(f.ino, None, None, None, Some(5), None, None)
            .unwrap();
        holder
            .setattr(f.ino, None, None, None, Some(40), None, None)
            .unwrap();
        let records: Vec<crate::LogRecord> = holder
            .take_journal(usize::MAX)
            .unwrap()
            .into_iter()
            .map(|(_, r)| r)
            .collect();
        follower
            .apply_segment(1, 1, &records, &crate::replay::TouchSet::default())
            .unwrap();
        for (who, m) in [("holder", &holder), ("follower", &follower)] {
            let got = Manifest::decode(&m.manifest(f.ino).unwrap().unwrap()).unwrap();
            assert_eq!(
                got.file_len, 5,
                "{who}: the manifest's content ends at the cut"
            );
            let ChunkInfo::Inline(chunks) = got.chunks else {
                panic!("{who}: inline")
            };
            assert_eq!(chunks.keys().copied().collect::<Vec<_>>(), vec![0], "{who}");
            assert_eq!(
                m.getattr(f.ino).unwrap().unwrap().size,
                40,
                "{who}: the size"
            );
        }
        assert_eq!(crate::replay::clip_manifest(&manifest, 30), None);
    }

    /// The crash-safety invariant every write path relies on: a
    /// namespace change and its journal row must appear together or not
    /// at all. Simulated directly (rather than actually crashing the
    /// process) by opening a write transaction, writing to two
    /// keyspaces, and dropping it without calling `commit()` — fjall's
    /// write transactions are entirely buffered until `commit()`, so a
    /// dropped transaction must leave neither write visible.
    #[test]
    fn an_uncommitted_write_transaction_leaves_no_keyspace_touched() {
        let meta = Meta::open_in_memory().unwrap();
        let ino = 12345u64;
        {
            let mut tx = meta.db.write_tx();
            tx.insert(&meta.ns, keys::inode(ino), b"bogus".to_vec());
            tx.insert(
                &meta.journal_ks,
                999u64.to_be_bytes().to_vec(),
                b"bogus".to_vec(),
            );
            // Dropped, never committed.
        }
        let r = meta.db.read_tx();
        assert!(r.get(&meta.ns, keys::inode(ino)).unwrap().is_none());
        assert!(r
            .get(&meta.journal_ks, 999u64.to_be_bytes())
            .unwrap()
            .is_none());
    }

    /// An ordinary mutation's namespace write and journal append are the
    /// same guarantee exercised through the public API: after `create`
    /// returns, both are present; nothing in between is ever observable.
    #[test]
    fn create_leaves_the_namespace_change_and_journal_row_together() {
        let meta = Meta::open_in_memory().unwrap();
        let before = meta.journal_len().unwrap();
        let f = meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap();
        assert!(meta.getattr(f.ino).unwrap().is_some());
        // (With its outcome.)
        assert_eq!(meta.journal_len().unwrap(), before + 2);
    }

    /// Plan 30 §M2: the incarnation counter is what keeps a rid unique
    /// across a crash — `next_seq` itself (owned by `ForwardState`/
    /// `SyncHandle`, not `Meta`) restarts at 0 every mount, so the
    /// persisted incarnation must strictly increase, never repeat or
    /// reset, across a simulated "kill9-remount" (re-opening the same
    /// on-disk state and adopting again). The registry grants the values
    /// (`constellation_store_s3::mount`); the store refuses one that is not
    /// above its own.
    #[test]
    fn adopt_mount_survives_a_simulated_restart_and_never_repeats() {
        fn adopt(m: &Meta, inc: u32, lo: u64, hi: u64) -> Result<(), MetaError> {
            let nonce = format!("test-{inc}-{lo}");
            m.note_mount_write(&nonce)?;
            m.adopt_mount(inc, lo, hi, &nonce)
        }
        let dir = tempfile::Builder::new()
            .prefix("constellation-meta-incarnation-")
            .tempdir()
            .unwrap();
        let first = {
            let meta = Meta::open(dir.path()).unwrap();
            adopt(&meta, 1, 1024, 1024 + INO_RESERVE).unwrap();
            adopt(&meta, 2, 1024 + INO_RESERVE, 1024 + 2 * INO_RESERVE).unwrap();
            assert!(
                adopt(&meta, 2, 1024 + 2 * INO_RESERVE, 1024 + 3 * INO_RESERVE).is_err(),
                "the incarnation must strictly increase within one process too"
            );
            meta.local_incarnation().unwrap()
        };
        // Simulate a crash + remount: fresh `Meta` handle over the same
        // on-disk state.
        let meta = Meta::open(dir.path()).unwrap();
        assert_eq!(meta.local_incarnation().unwrap(), first);
        adopt(
            &meta,
            first + 1,
            1024 + 2 * INO_RESERVE,
            1024 + 3 * INO_RESERVE,
        )
        .unwrap();
        assert_eq!(meta.local_incarnation().unwrap(), first + 1);
    }

    /// Plan 30 §M2 GC: a `completed` row older than the retention window
    /// is pruned; a fresher one, or one right at the boundary, survives.
    /// (ADR-88: a row is pruned only if its rid is dead by its requester's
    /// floor too, which this test publishes.)
    #[test]
    fn prune_completed_removes_only_rows_past_retention() {
        let meta = Meta::open_in_memory().unwrap();
        meta.journal_requester_floor(
            1,
            1,
            &crate::floor::FloorPins {
                floor: 100,
                pins: Vec::new(),
            },
        )
        .unwrap();
        let old_rid = crate::rid::Rid {
            node: 1,
            incarnation: 1,
            seq: 1,
        };
        let fresh_rid = crate::rid::Rid {
            node: 1,
            incarnation: 1,
            seq: 2,
        };
        let now = 1_000_000i64;
        let retention_ms = 60_000i64;
        {
            let mut tx = meta.db.write_tx();
            meta.completed.put(
                &mut tx,
                old_rid,
                Meta::encode_completed_row(0, now - retention_ms - 1, &meta.local),
            );
            meta.completed.put(
                &mut tx,
                fresh_rid,
                Meta::encode_completed_row(0, now - retention_ms + 1, &meta.local),
            );
            tx.commit().unwrap();
        }
        let pruned = meta.prune_completed(now, retention_ms).unwrap();
        assert_eq!(pruned, 1);
        assert!(meta.completed_position(old_rid).unwrap().is_none());
        assert!(meta.completed_position(fresh_rid).unwrap().is_some());
    }

    /// Plan 30 §M2 coordinator review: `remember_outcome` must bound a
    /// `(node, incarnation)` bucket at `MAX_RECENT_PER_INCARNATION`
    /// *independent of whether anything ever acks it* — a requester that
    /// never sends `acked_through` (crashed, or simply idle) must not
    /// let this grow without bound. Oldest (lowest-seq) entries drop
    /// first. (ADR-88: an entry is evicted only if its rid is dead by the
    /// requester's floor, which this test has seen on a forward; a bucket
    /// with no dead entry grows past the cap, `store::floor`'s tests.)
    #[test]
    fn remember_outcome_caps_a_bucket_that_is_never_acked() {
        let meta = Meta::open_in_memory().unwrap();
        meta.note_requester_floor(
            1,
            1,
            crate::floor::FloorPins {
                floor: u64::MAX / 2,
                pins: Vec::new(),
            },
        );
        let over = MAX_RECENT_PER_INCARNATION as u64 + 10;
        for seq in 0..over {
            let rid = crate::rid::Rid {
                node: 1,
                incarnation: 1,
                seq,
            };
            meta.remember_outcome(
                rid,
                &[crate::record::LogRecord::Unlink {
                    parent: 1,
                    name: format!("f{seq}"),
                    time_ns: 0,
                }],
            );
        }
        // The oldest 10 were dropped to stay at the cap...
        for seq in 0..10 {
            let rid = crate::rid::Rid {
                node: 1,
                incarnation: 1,
                seq,
            };
            assert!(
                meta.recent_outcome(rid).is_none(),
                "seq {seq} should have been evicted"
            );
        }
        // ...but the most recent MAX_RECENT_PER_INCARNATION are intact.
        for seq in (over - MAX_RECENT_PER_INCARNATION as u64)..over {
            let rid = crate::rid::Rid {
                node: 1,
                incarnation: 1,
                seq,
            };
            assert!(
                meta.recent_outcome(rid).is_some(),
                "seq {seq} should still be cached"
            );
        }
    }

    /// A periodic age-based sweep (the other half of the bound) removes
    /// entries older than the retention window across every bucket, not
    /// just the one a request happens to name.
    #[test]
    fn prune_recent_older_than_removes_only_stale_buckets() {
        let meta = Meta::open_in_memory().unwrap();
        let old_rid = crate::rid::Rid {
            node: 1,
            incarnation: 1,
            seq: 1,
        };
        let fresh_rid = crate::rid::Rid {
            node: 2,
            incarnation: 1,
            seq: 1,
        };
        {
            let mut recent = meta.recent.lock().unwrap();
            recent.entry((1, 1)).or_default().insert(
                1,
                (
                    0,
                    vec![crate::record::LogRecord::Unlink {
                        parent: 1,
                        name: "old".into(),
                        time_ns: 0,
                    }],
                ),
            );
            recent.entry((2, 1)).or_default().insert(
                1,
                (
                    100_000,
                    vec![crate::record::LogRecord::Unlink {
                        parent: 1,
                        name: "fresh".into(),
                        time_ns: 0,
                    }],
                ),
            );
        }
        // ADR-88: only an outcome whose rid is dead by its requester's floor
        // is pruned, so both requesters have published one.
        for node in [1, 2] {
            meta.floors.lock().unwrap().insert(
                (node, 1),
                crate::floor::FloorPins {
                    floor: 10,
                    pins: Vec::new(),
                },
            );
        }
        let pruned = meta.prune_recent_older_than(100_000, 60_000);
        assert_eq!(pruned, 1);
        assert!(meta.recent_outcome(old_rid).is_none());
        assert!(meta.recent_outcome(fresh_rid).is_some());
    }
}

/// Plan 29 M3c: `recursive_size` (and readdirplus) read a file's attrs
/// from the §P6 dentry copy, so every mutation, local or replayed, must
/// keep each `0x02` copy equal to its `0x01` inode's attrs. Plan 45: the
/// copy exists only while the inode is a directory or has one name; a name
/// of a hard-linked inode is the remote form. (`tests/hardlink.rs` drives
/// the transitions one by one; this is the long mixed scenario of plan 29.)
#[cfg(test)]
mod dentry_copy_tests {
    use super::*;
    use crate::{MetaStore, SetXattrMode};
    use constellation_fs_core::types::ROOT_INO;
    use constellation_mtree::record::{DentryRecord, InodeRecord};

    fn assert_forms_match(meta: &Meta, label: &str) {
        let r = meta.db.read_tx();
        let range = keys::whole_range(keys::RANGE_DENTRY);
        let mut n = 0;
        for guard in r.range(&meta.ns, ns::key_range_bounds(&range)) {
            let (k, v) = guard.into_inner().unwrap();
            let d = DentryRecord::decode(&v).unwrap();
            let rec: InodeRecord = ns::get_inode_record(&r, &meta.ns, d.ino)
                .unwrap()
                .unwrap_or_else(|| panic!("{label}: dangling dentry {k:?}"));
            let names = ns::links_of(&r, &meta.ns, Some(&meta.primaries), d.ino)
                .unwrap()
                .len();
            let copy = rec.attrs.kind == constellation_mtree::record::Kind::Dir || names == 1;
            if copy {
                assert_eq!(
                    d.attrs,
                    Some(rec.attrs),
                    "{label}: stale or missing dentry copy for ino {}",
                    d.ino
                );
            } else {
                assert_eq!(
                    d.attrs, None,
                    "{label}: a copy under one of {names} names of ino {}",
                    d.ino
                );
                assert_eq!(d.kind, rec.attrs.kind, "{label}: remote kind");
            }
            n += 1;
        }
        assert!(n > 0, "{label}: no dentries checked");
    }

    #[test]
    fn every_mutation_keeps_each_dentry_in_the_right_form_locally_and_on_replay() {
        let a = Meta::open_in_memory().unwrap();
        let d = a.mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap().ino;
        let e = a.mkdir(ROOT_INO, "e", 0o755, 0, 0).unwrap().ino;
        let f = a.create(d, "f", 0o644, 0, 0).unwrap().ino;
        a.set_manifest(f, b"m1", 100).unwrap();
        a.link(f, e, "f-link").unwrap();
        a.set_manifest(f, b"m2", 250).unwrap();
        a.setattr(f, Some(0o600), Some(7), Some(8), Some(10), None, Some(5))
            .unwrap();
        a.set_xattr(f, "user.k", b"v", SetXattrMode::Set).unwrap();
        a.remove_xattr(f, "user.k").unwrap();
        a.set_xattr(d, "user.big", &vec![7u8; 8192], SetXattrMode::Set)
            .unwrap();
        a.rename(d, "f", e, "g").unwrap();
        a.symlink(e, "s", "target", 0, 0).unwrap();
        let g = a.create(e, "h", 0o644, 0, 0).unwrap().ino;
        a.rename(e, "h", e, "g").unwrap(); // replace
        a.setattr(g, None, None, None, Some(3), Some(1), Some(2))
            .unwrap();
        a.rename(ROOT_INO, "d", e, "d2").unwrap(); // move a directory
        assert_forms_match(&a, "local");

        let b = Meta::open_in_memory().unwrap();
        let records: Vec<_> = a
            .take_journal(10_000)
            .unwrap()
            .into_iter()
            .map(|(_, r)| r)
            .collect();
        b.apply_records(&records).unwrap();
        assert_forms_match(&b, "replay");
    }
}

/// Plan 40 R3a: `readdir_after`, one name-ordered page of a directory
/// resumed after a name. The tests are written against the naive
/// implementation (read the whole directory with `readdir_entries` and skip
/// to the name), which gets the order and the removed-name cases right and
/// fails only the cost test.
#[cfg(test)]
mod readdir_after_tests {
    use super::*;
    use crate::{MetaStore, RawDirEntry};
    use constellation_fs_core::types::ROOT_INO;
    use constellation_fs_core::{Ino, InodeKind};

    /// How `crates/vfs/src/name.rs` stores the byte `b` (0x80..=0xFF) of a
    /// name that is not UTF-8: the code point `U+10FF00 + b`. Such a name's
    /// key bytes are `F4 8F BE/BF xx`, past every name made of ordinary
    /// code points, and among themselves in the order of the bytes.
    fn esc(b: u8) -> char {
        assert!(b >= 0x80);
        char::from_u32(0x10_FF00 + u32::from(b)).unwrap()
    }

    /// Names that stress the byte order of the keys: prefixes of one
    /// another (`a`, `a\0`, `ab`), NUL inside, multi-byte code points and
    /// escaped bytes, then random mixtures of them.
    fn tricky_names(n: usize) -> Vec<String> {
        let mut names: Vec<String> = vec![
            "a".into(),
            "a\0".into(),
            "a\0\0".into(),
            "ab".into(),
            "a\u{1}".into(),
            "b".into(),
            "\u{e9}".into(),
            "\u{ffff}".into(),
            "\u{10000}".into(),
            format!("a{}", esc(0xff)),
            format!("a{}b", esc(0x80)),
            format!("{}", esc(0x80)),
            format!("{}", esc(0xfe)),
            format!("{}", esc(0xff)),
            format!("{}{}", esc(0xff), esc(0x80)),
            format!("{}\0", esc(0x80)),
        ];
        let alphabet: Vec<char> = vec![
            'a',
            'b',
            'z',
            '\0',
            '\u{7f}',
            '\u{e9}',
            '\u{20ac}',
            esc(0x80),
            esc(0xc3),
            esc(0xff),
        ];
        let mut x = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        while names.len() < n {
            let len = 1 + (next() % 5) as usize;
            let name: String = (0..len)
                .map(|_| alphabet[(next() % alphabet.len() as u64) as usize])
                .collect();
            if !names.contains(&name) {
                names.push(name);
            }
        }
        names
    }

    /// One page read: `limit` entries after a name, or the first page.
    type Page<'a> = dyn Fn(Option<&[u8]>, usize) -> Vec<RawDirEntry> + 'a;

    /// Every page walk of a directory: `limit` names at a time, each page
    /// resumed after the previous page's last name.
    fn walk(read: &Page<'_>, limit: usize) -> Vec<RawDirEntry> {
        let mut all: Vec<RawDirEntry> = Vec::new();
        loop {
            let after = all.last().map(|e| e.name.clone());
            let page = read(after.as_deref(), limit);
            assert!(page.len() <= limit, "a page is at most the limit");
            if page.is_empty() {
                return all;
            }
            all.extend(page);
        }
    }

    /// The expected listing: `readdir`'s entries, by the bytes of the name.
    fn by_bytes(entries: Vec<crate::DirEntry>) -> Vec<RawDirEntry> {
        let mut v: Vec<RawDirEntry> = entries
            .into_iter()
            .map(|e| RawDirEntry {
                name: e.name.into_bytes(),
                ino: e.ino,
                kind: e.kind,
            })
            .collect();
        v.sort_by(|a, b| a.name.cmp(&b.name));
        v
    }

    fn names_of(v: &[RawDirEntry]) -> Vec<Vec<u8>> {
        v.iter().map(|e| e.name.clone()).collect()
    }

    /// A directory with the names of [`tricky_names`] in both dentry forms
    /// (plan 45: a single-name inode's dentry holds the attribute copy; a
    /// hard-linked inode's names are 9-byte `Remote` entries), and
    /// sub-directories among them.
    fn populated(meta: &Meta, n: usize) -> (Ino, Vec<String>) {
        let dir = meta.mkdir(ROOT_INO, "dir", 0o755, 0, 0).unwrap().ino;
        let other = meta.mkdir(ROOT_INO, "other", 0o755, 0, 0).unwrap().ino;
        let names = tricky_names(n);
        for (i, name) in names.iter().enumerate() {
            match i % 4 {
                0 => {
                    meta.mkdir(dir, name, 0o755, 0, 0).unwrap();
                }
                1 => {
                    // Two names: this one and one in `other` are `Remote`.
                    let ino = meta.create(dir, name, 0o644, 0, 0).unwrap().ino;
                    meta.link(ino, other, &format!("l{i}")).unwrap();
                }
                2 => {
                    meta.symlink(dir, name, "target", 0, 0).unwrap();
                }
                _ => {
                    meta.create(dir, name, 0o644, 0, 0).unwrap();
                }
            }
        }
        (dir, names)
    }

    fn forms_in(meta: &Meta, dir: Ino) -> (usize, usize) {
        let r = meta.db.read_tx();
        let (mut copies, mut remotes) = (0, 0);
        for e in ns::readdir_entries(&r, &meta.ns, dir, &meta.dentries_read).unwrap() {
            let d = ns::get_dentry_record(&r, &meta.ns, dir, &e.name)
                .unwrap()
                .unwrap();
            if d.attrs.is_some() {
                copies += 1;
            } else {
                remotes += 1;
            }
        }
        (copies, remotes)
    }

    #[test]
    fn readdir_after_pages_equal_a_full_scan() {
        let meta = Meta::open_in_memory().unwrap();
        let (dir, names) = populated(&meta, 300);
        let (copies, remotes) = forms_in(&meta, dir);
        assert!(
            copies > 0 && remotes > 0,
            "{copies} copies, {remotes} remotes"
        );

        let expected = by_bytes(meta.readdir(dir).unwrap());
        assert_eq!(expected.len(), names.len());
        // The names came back as the stored bytes, escaped ones included,
        // not as a lossy conversion.
        for n in &names {
            assert!(
                expected.iter().any(|e| e.name == n.as_bytes()),
                "{n:?} is listed under its own bytes"
            );
        }
        assert!(expected.iter().any(|e| e.kind == InodeKind::Dir));
        assert!(expected.iter().any(|e| e.kind == InodeKind::File));
        assert!(expected.iter().any(|e| e.kind == InodeKind::Symlink));
        // `a` < `a\0` < `a\0\0` < `a\x01` < `ab`, and the escaped names are
        // last, in the order of their bytes.
        let pos = |n: &str| {
            expected
                .iter()
                .position(|e| e.name == n.as_bytes())
                .unwrap()
        };
        assert!(pos("a") < pos("a\0") && pos("a\0") < pos("a\0\0"));
        assert!(pos("a\0\0") < pos("a\u{1}") && pos("a\u{1}") < pos("ab"));
        assert!(pos("\u{10000}") < pos(&esc(0x80).to_string()));
        assert!(pos(&esc(0x80).to_string()) < pos(&esc(0xfe).to_string()));
        assert!(pos(&esc(0xfe).to_string()) < pos(&esc(0xff).to_string()));

        for limit in [1, 7, 1000] {
            let got = walk(
                &|after, n| meta.readdir_after(dir, after, n).unwrap(),
                limit,
            );
            assert_eq!(got, expected, "pages of {limit}");
        }
        // The first page, and a page that starts anywhere, agree with the
        // full scan too.
        let first = meta.readdir_after(dir, None, 5).unwrap();
        assert_eq!(first, expected[..5]);
        for (i, e) in expected.iter().enumerate().step_by(11) {
            let page = meta.readdir_after(dir, Some(&e.name), 9).unwrap();
            assert_eq!(page, expected[i + 1..(i + 10).min(expected.len())]);
        }
        assert!(meta.readdir_after(dir, None, 0).unwrap().is_empty());
        // `Some("")` cannot name an entry: the first page.
        assert_eq!(meta.readdir_after(dir, Some(b""), 5).unwrap(), first);
        // A neighbouring directory's entries are not read into the page.
        let other = meta.lookup(ROOT_INO, "other").unwrap().unwrap().ino;
        let o = meta.readdir_after(other, None, 10_000).unwrap();
        assert_eq!(
            names_of(&o).len(),
            names.len() / 4 + (names.len() % 4 > 1) as usize
        );
        assert!(o.iter().all(|e| e.kind == InodeKind::File));
        // A name that is not there resumes at the next one.
        let at = expected
            .iter()
            .position(|e| e.name.as_slice() > &b"a\0\0\0"[..])
            .unwrap();
        let gone = meta.readdir_after(dir, Some(b"a\0\0\0"), 2).unwrap();
        assert_eq!(gone, expected[at..at + 2]);
    }

    #[test]
    fn readdir_after_resumes_after_a_removed_name() {
        let meta = Meta::open_in_memory().unwrap();
        let (dir, _) = populated(&meta, 40);
        let all = by_bytes(meta.readdir(dir).unwrap());
        let page = meta.readdir_after(dir, None, 10).unwrap();
        let last = page.last().unwrap().name.clone();
        let name = String::from_utf8(last.clone()).unwrap();
        if page.last().unwrap().kind == InodeKind::Dir {
            meta.rmdir(dir, &name).unwrap();
        } else {
            meta.unlink(dir, &name).unwrap();
        }
        // The cursor is a name, not an entry: the page continues at what
        // follows, exactly as if the name were still there.
        let rest = meta.readdir_after(dir, Some(&last), 10_000).unwrap();
        assert_eq!(rest, all[10..]);
        // Removing the names after it as well.
        for e in &all[10..14] {
            let n = String::from_utf8(e.name.clone()).unwrap();
            if e.kind == InodeKind::Dir {
                meta.rmdir(dir, &n).unwrap();
            } else {
                meta.unlink(dir, &n).unwrap();
            }
        }
        let rest = meta.readdir_after(dir, Some(&last), 10_000).unwrap();
        assert_eq!(rest, all[14..]);
        // Resuming after the last name, removed or not, is the empty tail.
        let end = &all.last().unwrap().name;
        assert!(meta.readdir_after(dir, Some(end), 10).unwrap().is_empty());

        // The first page of a directory that is not one, or not there, is
        // an error; a resume of a directory removed meanwhile is the empty
        // tail (the view decides what that means).
        let file = String::from_utf8(
            all.iter()
                .find(|e| e.kind == InodeKind::File)
                .unwrap()
                .name
                .clone(),
        )
        .unwrap();
        if let Ok(Some(f)) = meta.lookup(dir, &file) {
            assert!(meta.readdir_after(f.ino, None, 10).is_err());
        }
        assert!(meta.readdir_after(9_999_999, None, 10).is_err());
        let gone = meta.mkdir(ROOT_INO, "gone", 0o755, 0, 0).unwrap().ino;
        meta.create(gone, "x", 0o644, 0, 0).unwrap();
        meta.unlink(gone, "x").unwrap();
        meta.rmdir(ROOT_INO, "gone").unwrap();
        assert!(meta.readdir_after(gone, Some(b"x"), 10).unwrap().is_empty());
        assert!(meta.readdir_after(gone, None, 10).is_err());
    }

    #[test]
    fn readdir_after_reads_only_the_page() {
        let meta = Meta::open_in_memory().unwrap();
        let dir = meta.mkdir(ROOT_INO, "big", 0o755, 0, 0).unwrap().ino;
        let n = 1000;
        for i in 0..n {
            let ino = meta
                .create(dir, &format!("f{i:05}"), 0o644, 0, 0)
                .unwrap()
                .ino;
            if i % 3 == 0 {
                meta.link(ino, ROOT_INO, &format!("l{i}")).unwrap();
            }
        }
        // One page from the middle reads the page, and at most one more.
        let before = meta.dentries_read();
        let page = meta.readdir_after(dir, Some(b"f00500"), 10).unwrap();
        let cost = meta.dentries_read() - before;
        assert_eq!(page.len(), 10);
        assert!(
            (10..=11).contains(&cost),
            "a page of 10 read {cost} dentries"
        );

        // A whole listing by pages reads each dentry once.
        let before = meta.dentries_read();
        let all = walk(&|after, k| meta.readdir_after(dir, after, k).unwrap(), 25);
        let cost = meta.dentries_read() - before;
        assert_eq!(all.len(), n);
        assert!(
            cost <= n as u64 + 1,
            "{cost} dentries read to list {n} (naive: ~n^2/page)"
        );
        // The full read counts too.
        let before = meta.dentries_read();
        meta.readdir(dir).unwrap();
        assert_eq!(meta.dentries_read() - before, n as u64);
    }

    fn scratch_populated(meta: &Meta, parent: Ino, n: usize) -> Vec<String> {
        let names = tricky_names(n);
        for (i, name) in names.iter().enumerate() {
            let ino = 1_000_000 + i as u64;
            if i % 3 == 0 {
                meta.scratch_mkdir(parent, name, ino, 0o755, 0, 0).unwrap();
            } else {
                meta.scratch_create(parent, name, ino, 0o644, 0, 0).unwrap();
            }
        }
        names
    }

    #[test]
    fn scratch_readdir_after_pages_equal_a_full_scan() {
        let meta = Meta::open_in_memory().unwrap();
        let parent = 900_000;
        let names = scratch_populated(&meta, parent, 200);
        let expected = by_bytes(meta.scratch_readdir(parent).unwrap());
        assert_eq!(expected.len(), names.len());
        let sorted: Vec<Vec<u8>> = {
            let mut v: Vec<Vec<u8>> = names.iter().map(|n| n.as_bytes().to_vec()).collect();
            v.sort();
            v
        };
        assert_eq!(names_of(&expected), sorted);
        for limit in [1, 7, 1000] {
            let got = walk(
                &|after, n| meta.scratch_readdir_after(parent, after, n).unwrap(),
                limit,
            );
            assert_eq!(got, expected, "pages of {limit}");
        }
        // No `require_dir`, as `scratch_readdir`: nothing there lists empty.
        assert!(meta.scratch_readdir_after(1, None, 10).unwrap().is_empty());
        assert!(meta
            .scratch_readdir_after(1, Some(b"x"), 10)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn scratch_readdir_after_resumes_after_a_removed_name() {
        let meta = Meta::open_in_memory().unwrap();
        let parent = 900_000;
        scratch_populated(&meta, parent, 40);
        let all = by_bytes(meta.scratch_readdir(parent).unwrap());
        let page = meta.scratch_readdir_after(parent, None, 10).unwrap();
        let last = page.last().unwrap().name.clone();
        meta.scratch_unlink(parent, std::str::from_utf8(&last).unwrap())
            .unwrap();
        let rest = meta
            .scratch_readdir_after(parent, Some(&last), 1000)
            .unwrap();
        assert_eq!(rest, all[10..]);
    }

    #[test]
    fn scratch_readdir_after_reads_only_the_page() {
        let meta = Meta::open_in_memory().unwrap();
        let parent = 900_000;
        let n = 1000;
        for i in 0..n {
            meta.scratch_create(
                parent,
                &format!("f{i:05}"),
                1_000_000 + i as u64,
                0o644,
                0,
                0,
            )
            .unwrap();
        }
        let before = meta.dentries_read();
        let page = meta
            .scratch_readdir_after(parent, Some(b"f00500"), 10)
            .unwrap();
        let cost = meta.dentries_read() - before;
        assert_eq!(page.len(), 10);
        assert!(
            (10..=11).contains(&cost),
            "a page of 10 read {cost} dentries"
        );
        let before = meta.dentries_read();
        let all = walk(
            &|after, k| meta.scratch_readdir_after(parent, after, k).unwrap(),
            25,
        );
        let cost = meta.dentries_read() - before;
        assert_eq!(all.len(), n);
        assert!(cost <= n as u64 + 1, "{cost} dentries read to list {n}");
    }
}

/// Plan 45: the readers of a dentry answer for a `Remote` entry (a name of
/// a hard-linked inode, which holds no attribute copy) from the inode's own
/// record, with `0x01` reads counted and shared per inode. The dentries are
/// written by hand here; `hardlink.rs` drives the real operations.
#[cfg(test)]
mod remote_dentry_reader_tests {
    use super::*;
    use crate::MetaStore;
    use constellation_fs_core::types::ROOT_INO;
    use constellation_mtree::record::{DentryRecord, Kind};

    fn make_remote(meta: &Meta, parent: u64, name: &str, ino: u64) {
        let mut tx = meta.db.write_tx();
        tx.insert(
            &meta.ns,
            keys::dentry(parent, name.as_bytes()),
            DentryRecord::remote(ino, Kind::File).encode(),
        );
        tx.commit().unwrap();
    }

    #[test]
    fn lookup_of_a_remote_dentry_answers_from_the_inode_and_counts_the_read() {
        let meta = Meta::open_in_memory().unwrap();
        let f = meta.create(ROOT_INO, "f", 0o640, 7, 8).unwrap().ino;
        meta.set_manifest(f, b"m", 123).unwrap();
        let single = meta.lookup(ROOT_INO, "f").unwrap().unwrap();
        assert_eq!(meta.inode_reads(), 0, "a copy answers without 0x01");
        make_remote(&meta, ROOT_INO, "f", f);
        let remote = meta.lookup(ROOT_INO, "f").unwrap().unwrap();
        assert_eq!(meta.inode_reads(), 1);
        assert_eq!(remote, single);
        assert_eq!(remote, meta.getattr(f).unwrap().unwrap());
        // A dentry whose inode is gone is an error, not a made-up answer.
        make_remote(&meta, ROOT_INO, "gone", 999_999);
        assert!(meta.lookup(ROOT_INO, "gone").is_err());
    }

    #[test]
    fn recursive_size_reads_each_hard_linked_inode_once() {
        let meta = Meta::open_in_memory().unwrap();
        let d = meta.mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap().ino;
        let a = meta.create(d, "a", 0o644, 0, 0).unwrap().ino;
        meta.set_manifest(a, b"m", 1000).unwrap();
        let b = meta.create(d, "b", 0o644, 0, 0).unwrap().ino;
        meta.set_manifest(b, b"m", 10).unwrap();
        let before = meta.recursive_size(d).unwrap();
        assert_eq!(before, (1010, 2));
        assert_eq!(meta.inode_reads(), 0);
        // Three more names of `a`, all remote: counted once per name.
        for name in ["a1", "a2", "a3"] {
            make_remote(&meta, d, name, a);
        }
        make_remote(&meta, d, "a", a);
        assert_eq!(meta.recursive_size(d).unwrap(), (4 * 1000 + 10, 5));
        assert_eq!(meta.inode_reads(), 1, "one read for the inode, not four");
    }

    #[test]
    fn scratch_lookup_resolves_a_remote_entry_through_the_scratch_inode() {
        let meta = Meta::open_in_memory().unwrap();
        let attr = meta
            .scratch_create(ROOT_INO, "s", 0x77_0000_0001, 0o600, 0, 0)
            .unwrap();
        let mut tx = meta.db.write_tx();
        tx.insert(
            &meta.scratch,
            keys::dentry(ROOT_INO, b"s"),
            DentryRecord::remote(attr.ino, Kind::File).encode(),
        );
        tx.commit().unwrap();
        let found = meta.scratch_lookup(ROOT_INO, "s").unwrap().unwrap();
        assert_eq!(
            (found.ino, found.mode, found.size),
            (attr.ino, attr.mode, attr.size)
        );
    }
}

/// [`UnshippedSeqs`]: a key whose rows' seqs are not known (journaled
/// while the durability gate was off): compare the journal tip.
pub(crate) const UNTRACKED: u64 = u64::MAX;

/// Plan 30 §M9, per row: for the keys of the unshipped set, the highest
/// journal seq (an upper bound) of a row that touched them — per dentry,
/// per inode, and per directory over the dentries in it (a `Dir` read).
/// [`UNTRACKED`] is sticky until the journal ships out.
#[derive(Debug, Default)]
pub(crate) struct UnshippedSeqs {
    pub dentries: std::collections::HashMap<(u64, String), u64>,
    pub inos: std::collections::HashMap<u64, u64>,
    pub dirs: std::collections::HashMap<u64, u64>,
}

impl UnshippedSeqs {
    fn note(&mut self, touched: &crate::replay::TouchSet, seq: u64) {
        fn raise(slot: &mut u64, seq: u64) {
            *slot = (*slot).max(seq);
        }
        for (parent, name) in &touched.dentries {
            raise(
                self.dentries.entry((*parent, name.clone())).or_insert(0),
                seq,
            );
            raise(self.dirs.entry(*parent).or_insert(0), seq);
        }
        for ino in &touched.inos {
            raise(self.inos.entry(*ino).or_insert(0), seq);
        }
    }
}

/// The on-disk format marker: no migration, a store of another format
/// is refused at open with a message that says what to do.
#[cfg(test)]
mod format_tests {
    use super::*;

    fn refusal(dir: &Path) -> String {
        match Meta::open(dir) {
            Ok(_) => panic!("an old-format store opened"),
            Err(MetaError::Invalid(msg)) => msg,
            Err(other) => panic!("not a format refusal: {other}"),
        }
    }

    #[test]
    fn a_new_store_is_marked_and_reopens() {
        let dir = tempfile::tempdir().unwrap();
        drop(Meta::open(dir.path()).unwrap());
        let meta = Meta::open(dir.path()).unwrap();
        assert_eq!(
            meta.kv_get(KV_FORMAT).unwrap(),
            Some(META_FORMAT.to_string())
        );
    }

    /// A store from before the marker (format 1: `spec` hint rows with a
    /// `seq` floor, which this binary cannot decode) is refused at open,
    /// not when `apply_segment_rows` first reads such a row.
    #[test]
    fn a_store_from_before_the_marker_is_refused_at_open() {
        let dir = tempfile::tempdir().unwrap();
        {
            let meta = Meta::open(dir.path()).unwrap();
            meta.local.remove(KV_FORMAT).unwrap();
            meta.sync().unwrap();
        }
        let msg = refusal(dir.path());
        assert!(
            msg.contains("on-disk format 1")
                && msg.contains("Keep this folder")
                && !msg.contains("remove"),
            "{msg}"
        );
    }

    /// The vacuum compacts what its flush wrote: compacting beside a flush
    /// still in its journal sync dropped nothing and kept the tombstones in
    /// the next baseline.
    #[test]
    fn a_vacuum_waits_for_its_flush() {
        use crate::MetaStore;
        let dir = tempfile::tempdir().unwrap();
        let meta = Meta::open(dir.path()).unwrap();
        meta.db.inner().set_journal_sync_hook_for_tests(|| {
            std::thread::sleep(std::time::Duration::from_millis(300));
        });
        for i in 0..VACUUM_MIN_ENTRIES {
            let name = format!("f{i}");
            meta.create(ROOT_INO, &name, 0o644, 0, 0).unwrap();
            meta.unlink(ROOT_INO, &name).unwrap();
            let observed = meta
                .read_consistent(|snap| meta.dirty_snapshot(snap))
                .unwrap();
            meta.clear_dirty_upto(&observed).unwrap();
        }
        assert!(meta.vacuum_churn().unwrap().contains(&"dirty"));
        let base = meta.vacuum_baselines.lock().unwrap()["dirty"];
        assert!(base < VACUUM_MIN_ENTRIES / 4, "tombstones left: {base}");
    }

    #[test]
    fn a_store_of_another_format_is_refused_at_open() {
        let dir = tempfile::tempdir().unwrap();
        {
            let meta = Meta::open(dir.path()).unwrap();
            meta.kv_set(KV_FORMAT, &(META_FORMAT + 1).to_string())
                .unwrap();
            meta.sync().unwrap();
        }
        let msg = refusal(dir.path());
        assert!(
            msg.contains(&format!(
                "on-disk format {}, this version reads only format {META_FORMAT}",
                META_FORMAT + 1
            )),
            "{msg}"
        );
    }
}

#[cfg(test)]
mod vacuum_tests {
    use super::*;
    use crate::MetaStore;
    use constellation_fs_core::types::ROOT_INO;
    use fjall::AbstractTree;
    use replicix_chunkfmt::ChunkHash;

    /// Rows that come and go: the vacuum that is due waits for its flush, and only what it
    /// left then decides when the next one runs. Without a flush it leaves that alone.
    #[test]
    fn a_vacuum_compacts_what_it_flushed() {
        let meta = Meta::open_in_memory().unwrap();
        let ino = meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
        let kept = ChunkHash([0xff; 32]);
        meta.add_pending_upload(&kept, ino).unwrap();
        let ks = meta.pending_upload.inner();
        let baseline = || {
            let baselines = meta.vacuum_baselines.lock().unwrap();
            baselines.get("pending_upload").copied()
        };
        // (`true`: the store is poisoned before the flush.)
        let vacuum = |poison: bool| {
            for i in 0..VACUUM_MIN_ENTRIES as u32 {
                let mut hash = [0; 32];
                hash[..4].copy_from_slice(&i.to_be_bytes());
                meta.add_pending_upload(&ChunkHash(hash), ino).unwrap();
                meta.ack_upload(&ChunkHash(hash), ino).unwrap();
            }
            std::thread::scope(|threads| {
                let flush = ks.tree.get_flush_lock();
                let vacuum = threads.spawn(|| meta.vacuum_churn().unwrap());
                std::thread::sleep(std::time::Duration::from_millis(200));
                let early = vacuum.is_finished();
                if poison {
                    meta.db.inner().poison_for_tests();
                    assert!(!vacuum.join().unwrap().contains(&"pending_upload"));
                    drop(flush);
                } else {
                    drop(flush);
                    assert!(vacuum.join().unwrap().contains(&"pending_upload"));
                }
                assert!(!early, "it did not wait");
            });
        };
        for round in 0..3 {
            vacuum(false);
            let left = ks.approximate_len();
            assert!(left < 100, "round {round}: {left} entries left of one row");
            assert_eq!(baseline(), Some(left));
        }
        assert_eq!(meta.pending_uploads().unwrap(), [(kept, ino)]);
        let before = baseline();
        vacuum(true);
        assert_eq!(baseline(), before);
    }
}

/// Tests only: each journal file's bytes.
#[cfg(any(test, feature = "test-util"))]
fn read_journals(root: &Path) -> std::collections::HashMap<PathBuf, Vec<u8>> {
    journal_files(root)
        .into_iter()
        .filter_map(|f| Some((f.clone(), std::fs::read(&f).ok()?)))
        .collect()
}

/// Tests only: every `.jnl` file under `root`.
#[cfg(any(test, feature = "test-util"))]
fn journal_files(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut todo = vec![root.to_path_buf()];
    while let Some(dir) = todo.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                todo.push(path);
            } else if path.extension().is_some_and(|e| e == "jnl") {
                out.push(path);
            }
        }
    }
    out
}
