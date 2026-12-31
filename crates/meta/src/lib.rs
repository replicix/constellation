//! Metadata plane: local full replica in SQLite behind an engine trait
//! (DECISIONS.md ADR-9), log records and the local journal (DESIGN.md §4).

pub mod delegation;
pub mod error;
pub mod floor;
pub mod hlc;
pub mod locks;
pub mod mutate;
mod owner_table;
pub mod policy_lex;
pub mod prune;
pub mod readdeleg;
pub mod record;
pub mod reintegrate;
pub mod removal;
pub mod replay;
pub mod rid;
pub mod session;
pub mod snapsched;
pub mod store;

pub use constellation_mtree::keys::snapshot_id;
pub use error::{MetaError, OUTCOME_TRIMMED_CODE};
pub use mutate::{
    execute as execute_mutate, execute_admitted, execute_tagged, HoldKind, MutateOp, MutateOutcome,
    OwnChunks, OwnRows, OwnTx, StaleWhy, OWN_ROWS_CAP,
};
#[cfg(any(test, feature = "test-util"))]
pub use mutate::{set_after_write_hook_for_tests, set_before_write_hook_for_tests};
pub use prune::{Policy, PolicyError, PRUNE_XATTR};

/// Tests: the journal rows the emptiness and length questions have stepped
/// over on this thread since the last reset (what a question about the
/// journal costs).
#[cfg(any(test, feature = "test-util"))]
pub fn journal_rows_walked_for_tests() -> u64 {
    store::journal::ROWS_COUNTED.with(std::cell::Cell::get)
}

/// Tests: zero the count [`journal_rows_walked_for_tests`] reads.
#[cfg(any(test, feature = "test-util"))]
pub fn reset_journal_rows_walked_for_tests() {
    store::journal::ROWS_COUNTED.with(|c| c.set(0));
}
pub use floor::{FloorPins, MAX_PINS, MAX_PIN_RANGES};
#[cfg(any(test, feature = "test-util"))]
pub use readdeleg::fail_horizon_writes_on_this_thread_for_tests;
pub use readdeleg::{
    recall_inos, recall_inos_executed, recall_inos_of_op, CtoStats, HeldDelegation,
    ReadDelegations, ReadGrant, RecallNeed,
};
pub use record::{
    from_bytes_exact, CloneNode, LogRecord, NamedManifest, SubtreeGrant, SubtreeKind,
};
pub use reintegrate::{conflict_dentry_name, CONFLICT_DIR};
pub use replay::{NamePrefix, TouchSet};
pub use rid::{Rid, INC_LIMIT, SYSTEM_RID_FLAG};
#[cfg(any(test, feature = "test-util"))]
pub use session::set_durable_wait_hook_for_tests;
pub use session::{
    deps_cap, set_deps_cap_for_sim, DelegDurable, DepsCapForSim, DurableState, DurableWait,
    JournalPos, KeySet, Position, ReadKey, SessionStats, SessionWait, Streams, WideDeps, WideStep,
    STREAMS_CAP,
};
pub use snapsched::{SnapPolicy, SNAPSHOT_POLICY_XATTR};
pub use store::aside::{users_change, KeptAside};
#[cfg(any(test, feature = "test-util"))]
pub use store::backup::{
    append_contiguous_read_faults_on_this_thread_for_tests,
    fail_deleg_backup_reads_on_this_thread_for_tests, fail_journal_writes_on_this_thread_for_tests,
    fail_log_stream_idx_reads_on_this_thread_for_tests,
    fail_store_reads_after_on_this_thread_for_tests,
};
pub use store::backup::{
    rows_in_doubt, BackupRole, BackupTx, GivenAgainNote, NumbersGiven, TailAppend, TailStored,
    TailTrimmed,
};
#[cfg(any(test, feature = "test-util"))]
pub use store::held::{
    fail_drop_applies_on_this_thread_for_tests, fail_drop_plan_reads_on_this_thread_for_tests,
};
pub use store::held::{
    manifest_names, op_manifests_of, DropEnd, DropPreview, DroppedHeld, HeldInode, HeldSummary,
    LiveSessions, NumberReused, TakenOut, WaitingEnd, DROPPED_CODE,
};
pub use store::inbox::{CompletedOutcome, InboxAck, InboxAckArmed, OutcomeRow};
pub use store::inspect::{
    inspect_store, name_losses, HeldForOthers, InspectError, StartMark, StoreSummary,
    StreamedExtent, Unshipped, LEAVE_UNSETTLED,
};
#[cfg(any(test, feature = "test-util"))]
pub use store::journal::write_check_hook;
pub use store::journal::{
    clear_last_journaled, rows_from_session_on_this_thread, take_last_journaled, JournaledRow,
    PendingClass, PendingClassGuard,
};
pub use store::journal::{with_admission, WriteAdmission};
#[cfg(any(test, feature = "test-util"))]
pub use store::local::AuditRow;
#[cfg(any(test, feature = "test-util"))]
pub use store::local::{fail_reclass_on_this_thread_for_tests, set_after_reclass_hook_for_tests};
pub use store::local::{GroupOn, RowCommit};
#[cfg(any(test, feature = "test-util"))]
pub use store::member::allow_control_rows_again_on_this_thread_for_tests;
pub use store::member::{
    tail_identity, Admission, MemberCopyInfo, MemberOutcome, MemberTx, ReadHoldStats,
    DEFAULT_READ_HOLD_SPAN_MS,
};
pub use store::mount::{InoExtender, MountNotes, NoteWrite};
pub use store::power::PowerCut;
pub use store::premise::{AppendGuardScope, CauseRow, StreamPremise};
#[cfg(any(test, feature = "test-util"))]
pub use store::read_faults::{
    armed_read_faults_for_tests, fail_reads_on_this_thread_for_tests,
    run_before_read_on_this_thread_for_tests,
};
pub use store::remote::{PendingFile, RemoteBlockers, RemoteChunk};
pub use store::settle::{NotSettled, StoredChange};
pub use store::spec::Replayable;
pub use store::spec::{
    created_ino_of, AwaitRetry, BeyondGapTx, CopyWithZeros, FwdKind, GivenUp, HintInstall,
    OrphanProof, QueueSnapshot, Refusal, ReplayDestination, ReshipReport, SegmentApplied,
    ShadowInstall, SpecKind, SpeculationCounts, StrandArgs, Stranded, StrandedOp, TailArgs,
    ABANDONED_CODE, LOCAL_REPLAY_FLAG,
};
#[cfg(any(test, feature = "test-util"))]
pub use store::spec::{
    fail_forwarded_awaiting_log_on_this_thread_for_tests,
    fail_next_reship_before_commit_on_this_thread_for_tests,
    fail_next_reship_sync_on_this_thread_for_tests,
    fail_next_strand_after_commit_on_this_thread_for_tests,
    fail_next_strand_appended_on_this_thread_for_tests,
    fail_shadow_installs_on_this_thread_for_tests,
};
pub use store::store_fault::{
    add_before_abort, standing_fault, FaultRow, NoWait, ReadFault, ReadFaultStats, StepWaits,
    StoreFaultStatus,
};
pub use store::{
    fault_caller_scope, gate_totals, priority_writes, FaultCallerScope, GateTotals, PriorityStats,
};
pub use store::{
    BootstrapIndexBuilder, ChangedOutcomes, DelegateTx, ForeignApplyHook, JournalBatch,
    LoadedFacts, LogFacts, LogPrefixView, Meta, PrimaryRun, PublishBasis, RollbackHook, RolledBack,
    ScratchFrozen, ScratchPublish, ScratchStage, SnapshotChangeHook, SCRATCH_NAME_KNOWN,
    SCRATCH_XATTR,
};
pub use store::{INO_BLOCK_SIZE, INO_PREFIX_SHIFT, INO_RESERVE};

use constellation_fs_core::{FileAttr, Ino};

/// A directory entry as returned by `readdir`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirEntry {
    pub name: String,
    pub ino: Ino,
    pub kind: constellation_fs_core::InodeKind,
}

/// A directory entry with its name as the dentry key stores it: the bytes
/// of the stored (UTF-8) form, never lossy-converted. A name resumes a
/// listing by exactly these bytes ([`MetaStore::readdir_after`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawDirEntry {
    pub name: Vec<u8>,
    pub ino: Ino,
    pub kind: constellation_fs_core::InodeKind,
}

/// One child row used by the snapshot builder.  `snapshot_children` performs
/// the dentry/inode join in one indexed query per directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotNode {
    pub name: String,
    pub attr: FileAttr,
    pub target: Option<String>,
    pub manifest: Option<Vec<u8>>,
    pub xattrs: Vec<(String, Vec<u8>)>,
}

/// One inode as plan 28's `mtree` builder needs it: the attrs, the two
/// spillable bodies, and the whole xattr set, fetched together because
/// §P6's `plan_inode` decides the record's shape from all of them at
/// once.
///
/// Shaped like [`SnapshotNode`] minus the name, and not merged with it,
/// because the two answer different questions: a snapshot node is one
/// child of one directory, and this is one inode however many names
/// point at it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TreeInode {
    pub attr: FileAttr,
    pub target: Option<String>,
    pub manifest: Option<Vec<u8>>,
    pub xattrs: Vec<(String, Vec<u8>)>,
}

/// A snapshot as the replica holds it (`0x30 | Snapshot | id`).
///
/// Plan 32 §0.4: everything after `created_unix_ms` is an *optional
/// trailing field* of the row value — a row written before this change
/// decodes with them at their defaults (manual, no policy, not held,
/// unknown creator, no owner, no size).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SnapshotRow {
    pub id: String,
    pub path: String,
    pub name: String,
    pub root_hash: String,
    pub created_unix_ms: i64,
    /// 0 manual, 1 a policy's own (plan 32's scheduler; nothing writes 1
    /// yet). Ownership is metadata, never a name pattern (plan 32 L6).
    pub origin: u8,
    /// The directory inode carrying the policy that owns this snapshot;
    /// 0 when none does.
    pub policy_ino: u64,
    /// A retention hold: a held snapshot is never deleted automatically
    /// and `snapshot.delete` refuses it without `force`.
    pub held: bool,
    /// The node id that took it; 0 = unknown (a pre-plan-32 row).
    pub creator: u64,
    /// The hold's owner namespace: `None`/empty = a plain hold with no
    /// recorded owner, `user:<name>` an operator's, `csi:<uid>` plan 37's
    /// CSI driver's, `policy:<id>` reserved. Display and ownership
    /// metadata only: protection keys on `held` alone.
    pub held_by: Option<String>,
    /// The subtree's logical size at creation (REFER, plan 32 §6.1 and
    /// plan 37 §16's `size_bytes`). `None` when it was not available.
    pub refer_bytes: Option<u64>,
}

impl SnapshotRow {
    /// A manual, unheld snapshot — the pre-plan-32 shape.
    pub fn new(
        id: impl Into<String>,
        path: impl Into<String>,
        name: impl Into<String>,
        root_hash: impl Into<String>,
        created_unix_ms: i64,
    ) -> SnapshotRow {
        SnapshotRow {
            id: id.into(),
            path: path.into(),
            name: name.into(),
            root_hash: root_hash.into(),
            created_unix_ms,
            ..SnapshotRow::default()
        }
    }

    /// The hold's owner, normalized: an empty string is no owner.
    pub fn owner(&self) -> Option<&str> {
        self.held_by.as_deref().filter(|by| !by.is_empty())
    }
}

/// Parent-before-child description consumed by eager clone materialization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloneSpec {
    /// `None` means the clone root; otherwise an index in the preceding
    /// portion of the same vector.
    pub parent_index: Option<usize>,
    pub name: String,
    pub kind: constellation_fs_core::InodeKind,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub size: u64,
    pub mtime_ns: i64,
    pub target: Option<String>,
    pub manifest: Option<Vec<u8>>,
    pub xattrs: Vec<(String, Vec<u8>)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetXattrMode {
    Set,
    Create,
    Replace,
}

/// The metadata engine interface (DESIGN.md §4 "Local store").
///
/// Every mutating call journals the corresponding log record in the same
/// transaction; `take_journal` drains records for flushing to S3.
pub trait MetaStore: Send + Sync {
    // --- namespace reads ---
    fn lookup(&self, parent: Ino, name: &str) -> Result<Option<FileAttr>, MetaError>;
    fn getattr(&self, ino: Ino) -> Result<Option<FileAttr>, MetaError>;
    fn readdir(&self, parent: Ino) -> Result<Vec<DirEntry>, MetaError>;
    /// One page of `parent`'s entries in name order (the byte order of the
    /// stored names): at most `limit` entries strictly after the name
    /// `after`, or from the first when it is `None`. The work is bounded by
    /// the page: the range is read lazily and no dentry beyond it is
    /// decoded, and a single-name and a hard-linked name (plan 45: the copy
    /// form and the `Remote` form) are read alike, as `ino` and `kind` are
    /// all this reads.
    ///
    /// The cursor is a name, so it needs no state, and it survives the
    /// removal of the name it points at: the page then starts at what
    /// follows. `NotDir`/`NoEnt` are checked only for the first page
    /// (`after` is `None`). A resume of a directory removed in the meantime
    /// answers the empty tail, and the caller, which holds the directory,
    /// decides what that means. (Names are never empty, so `Some(b"")`
    /// is the first page too.)
    ///
    /// `Meta::readdir` stays for callers that want every entry as a `String`.
    fn readdir_after(
        &self,
        parent: Ino,
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<RawDirEntry>, MetaError>;
    fn readlink(&self, ino: Ino) -> Result<Option<String>, MetaError>;
    fn manifest(&self, ino: Ino) -> Result<Option<Vec<u8>>, MetaError>;
    fn get_xattr(&self, ino: Ino, name: &str) -> Result<Option<Vec<u8>>, MetaError>;
    fn list_xattrs(&self, ino: Ino) -> Result<Vec<String>, MetaError>;
    fn recursive_size(&self, ino: Ino) -> Result<(u64, u64), MetaError>;
    /// Whole-FS logical usage from the maintained counter: `(bytes, files)`.
    fn usage(&self) -> (u64, u64);
    /// Cluster-wide logical byte cap; `None` = unlimited.
    fn quota(&self) -> Result<Option<u64>, MetaError>;
    /// Journal `SetQuota` on p0 and apply locally.
    fn set_quota(&self, max_logical_bytes: Option<u64>) -> Result<(), MetaError>;

    // --- namespace writes (journaled) ---
    fn mkdir(
        &self,
        parent: Ino,
        name: &str,
        mode: u32,
        uid: u32,
        gid: u32,
    ) -> Result<FileAttr, MetaError>;
    fn create(
        &self,
        parent: Ino,
        name: &str,
        mode: u32,
        uid: u32,
        gid: u32,
    ) -> Result<FileAttr, MetaError>;
    fn symlink(
        &self,
        parent: Ino,
        name: &str,
        target: &str,
        uid: u32,
        gid: u32,
    ) -> Result<FileAttr, MetaError>;
    /// Create a special node (fifo/socket/device). `kind.is_special()`.
    #[allow(clippy::too_many_arguments)]
    fn mknod(
        &self,
        parent: Ino,
        name: &str,
        kind: constellation_fs_core::InodeKind,
        mode: u32,
        uid: u32,
        gid: u32,
        rdev: constellation_types::Rdev,
    ) -> Result<FileAttr, MetaError>;
    /// Hard link `ino` at `parent/name` (files and special nodes only).
    fn link(&self, ino: Ino, parent: Ino, name: &str) -> Result<FileAttr, MetaError>;
    fn unlink(&self, parent: Ino, name: &str) -> Result<(), MetaError>;
    fn rmdir(&self, parent: Ino, name: &str) -> Result<(), MetaError>;
    fn rename(
        &self,
        parent: Ino,
        name: &str,
        new_parent: Ino,
        new_name: &str,
    ) -> Result<(), MetaError>;
    #[allow(clippy::too_many_arguments)]
    fn setattr(
        &self,
        ino: Ino,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        atime_ns: Option<i64>,
        mtime_ns: Option<i64>,
    ) -> Result<FileAttr, MetaError>;
    fn set_manifest(&self, ino: Ino, manifest: &[u8], size: u64) -> Result<(), MetaError>;
    fn set_xattr(
        &self,
        ino: Ino,
        name: &str,
        value: &[u8],
        mode: SetXattrMode,
    ) -> Result<(), MetaError>;
    fn remove_xattr(&self, ino: Ino, name: &str) -> Result<(), MetaError>;

    // --- orphan lifecycle (unlink-while-open, DESIGN.md §3) ---
    /// Remove an orphaned inode (nlink == 0) after the last close.
    fn reap_orphan(&self, ino: Ino) -> Result<(), MetaError>;
    /// Inodes with nlink == 0 (candidates for reap at startup).
    fn orphans(&self) -> Result<Vec<Ino>, MetaError>;

    // --- journal ---
    fn take_journal(&self, max: usize) -> Result<Vec<(u64, LogRecord)>, MetaError>;
    fn ack_journal(&self, upto_seq: u64) -> Result<(), MetaError>;
    /// How many journal rows are unshipped. It walks the whole backlog,
    /// so it costs time proportional to it: ask [`MetaStore::journal_is_empty`]
    /// when only "any left?" matters.
    fn journal_len(&self) -> Result<u64, MetaError>;
    /// Whether no journal row is unshipped. It costs one seek, where
    /// [`MetaStore::journal_len`] walks the backlog: use it on any
    /// per-event path.
    fn journal_is_empty(&self) -> Result<bool, MetaError>;

    // --- read-time atime (plan 20) ---
    /// The one atime merge path: clamp to `now + skew`, guard on
    /// `ctime_ns < time_ns`, max-merge into `inode.atime_ns`. Never
    /// writes ctime, never journals. Each bump carries its own
    /// observation time so the guard is exact across a batch. Returns
    /// `(applied, skew_clamped)` counts. Shared by the local flush and
    /// the `AtimeBatch` handler so a locally applied value can never be
    /// one a replica rejects.
    fn apply_atime(&self, bumps: &[(Ino, i64, i64)]) -> Result<(u64, u64), MetaError>;
    /// Upsert atime bumps into `atime_journal`, coalescing per inode
    /// with max(). One row per inode regardless of read or flush count.
    fn queue_atime(&self, bumps: &[(Ino, i64, i64)]) -> Result<(), MetaError>;
    /// Pending atime rows for a partition (does not count toward
    /// `journal_len`, which must keep meaning real write backlog).
    fn atime_backlog_of(&self, part: &str) -> Result<u64, MetaError>;
    /// The oldest observation time (`time_ns`) among a partition's
    /// pending atime rows, or `None` if it has none. Feeds the standalone
    /// `CONSTELLATION_ATIME_SHIP_MAX_DELAY_S` ceiling: ride-along shipping
    /// and ship-then-release both piggyback on other lease activity, so a
    /// holder that only ever absorbs read-time bumps (never writes, never
    /// idles) needs this to notice its backlog has gone stale.
    fn atime_oldest_pending_ns(&self, part: &str) -> Result<Option<i64>, MetaError>;
    /// Read (without removing) up to `max` pending atime rows for a
    /// partition, as `(ino, atime_ns, time_ns)`. Delete only after the
    /// segment PUT succeeds, via `clear_atime`.
    fn take_atime_of(&self, part: &str, max: usize) -> Result<Vec<(Ino, i64, i64)>, MetaError>;
    /// Delete the named atime rows of a partition after a successful
    /// ship. Safe to lose: a re-ship is absorbed by the max-merge.
    fn clear_atime(&self, part: &str, inos: &[Ino]) -> Result<(), MetaError>;
    /// Drop all pending atime rows for a partition (epoch lost / drop
    /// path). Best effort, no ship.
    fn drop_atime_of(&self, part: &str) -> Result<(), MetaError>;
}
