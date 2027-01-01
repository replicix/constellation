//! Result types carried by the method table (plan 31 §9.2).
//!
//! Everything from `StatusReport` down to `DirectoryEntry` is copied from
//! the retired `crates/api/src/types.rs` (deleted in C5b, so this is the
//! surviving home, not a duplicate) with a `JsonSchema` derive added so the
//! schema document covers it. They keep today's field names.
//!
//! `#[serde(default)]` appears only on request types (`*Params` and what
//! they embed): a client may omit an optional parameter. Reply and event
//! types never carry it, because every daemon writes every field.
//!
//! ## Rules every type in here follows
//!
//! - **Postcard is positional.** The binary encoding is not
//!   self-describing, so no type here uses `skip_serializing_if`,
//!   `flatten`, an internally tagged enum, or a bare `serde_json::Value`
//!   (which needs `deserialize_any`). Free-form JSON goes through
//!   [`JsonValue`], which is inline JSON under the JSON encoding and a JSON
//!   string under postcard.
//! - **Results are objects**, never a bare array, so a method can gain a
//!   field later without a wire break (`pin.list` is `{"pins": [...]}`).
//! - **Secrets are [`Secret`]**, which serializes as a plain string but
//!   prints as `[redacted]` in `Debug`, so a stray `tracing::debug!(?params)`
//!   cannot leak a passphrase.

use crate::proto::{ByteBuf, JsonValue, Secret};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::PathBuf;

/// Mirror of [`constellation_types::Rdev`] for the schema (the `types`
/// crate carries no `schemars` dependency): a portable `(major, minor)`
/// pair.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RdevSchema {
    pub major: u32,
    pub minor: u32,
}

/// Per-view mount options, mirroring today's `mount` CLI flags that are
/// genuinely per-view rather than per-node.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct MountViewOpts {
    #[serde(default)]
    pub allow_other: bool,
    #[serde(default)]
    pub fs_name: Option<String>,
    #[serde(default)]
    pub fuse_threads: Option<usize>,
    #[serde(default)]
    pub rw: bool,
    #[serde(default)]
    pub clone_name: Option<String>,
    #[serde(default)]
    pub ephemeral: bool,
}

/// One mounted view, as exposed by the control API (`MountList`,
/// `StatusReport::mounts`).
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct MountInfo {
    pub id: u64,
    pub subtree: String,
    pub mountpoint: String,
    /// Milliseconds since this view was mounted.
    pub mounted_ms_ago: u64,
    /// Plan 38 §5: the FUSE transport this mount's connection negotiated
    /// — `dev_fuse`, `uring` or `uring_zc` — fixed for the connection's
    /// life. `None` on a host with no FUSE session behind the view (a
    /// control-only embedder, the engine's own fixtures) and in a report
    /// from a daemon older than plan 38 Z1b. The same value as this
    /// mount's [`FuseMountStatus::transport`] in [`StatusReport::fuse`],
    /// which carries the rest of plan 38 §5's per-mount transport state;
    /// kept here too because it describes the mount, and every mount
    /// listing (`view.mount`'s answer included) carries it.
    pub transport: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct DirectoryEntry {
    pub name: String,
    pub path: String,
    pub ino: u64,
    pub kind: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct InspectStatus {
    pub path: String,
    pub ino: u64,
    pub kind: String,
    pub size: u64,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub nlink: u32,
    pub atime_ns: i64,
    pub mtime_ns: i64,
    pub ctime_ns: i64,
    /// Plan 31 §7: the portable `(major, minor)` pair, never an OS's
    /// packed `dev_t`.
    #[schemars(with = "RdevSchema")]
    pub rdev: constellation_types::Rdev,
    pub manifest: Option<ManifestStatus>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct ManifestStatus {
    pub chunk_size: u32,
    pub chunk_count: u64,
    pub spilled: bool,
    /// The manifest's own length (the inode's `size` can differ while a
    /// setattr and a manifest commit are apart).
    pub file_len: u64,
    /// BLAKE3 of the encoded manifest: two nodes serving the same file
    /// version agree on it.
    pub digest: String,
    /// `index:chunk hash` of the first chunks (or the spilled list's
    /// hash), for telling apart what two nodes serve.
    pub chunks: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct DoctorStatus {
    pub create_if_absent: bool,
    pub etag_cas: bool,
    /// Plan 30 §M4: what the provider answered at each CAS edge
    /// (`constellation_store_s3::probe`).
    pub cas_probes: Vec<CasProbeStatus>,
    /// Plan 30 §M4: bucket versioning as seen on a probe PUT
    /// (informational).
    pub versioning: String,
    /// Why `gc/condemned.json` cannot be read, if it cannot.
    pub gc_pointer_error: Option<String>,
}

/// One conditional-write probe (plan 30 §M4).
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct CasProbeStatus {
    pub name: String,
    pub observed: String,
    /// The answer has a meaning the CAS rules know.
    pub known: bool,
    /// The provider did not enforce the precondition atomically.
    pub violation: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct CacheEntryStatus {
    pub hash: String,
    pub size: u64,
    pub state: String,
}

/// One snapshot, as `snapshot.list`/`snapshot.create`/`snapshot.hold`
/// report it. Everything after `created_unix_ms` is plan 32 §0.4's row
/// extension; a snapshot taken before it reports the defaults (`manual`,
/// not held, no owner, no size).
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct SnapshotStatus {
    pub id: String,
    pub path: String,
    pub name: String,
    pub root_hash: String,
    pub created_unix_ms: i64,
    /// `manual` or `auto` (a snapshot policy's own).
    pub origin: String,
    /// The directory inode carrying the owning policy; 0 for none.
    pub policy_ino: u64,
    /// A retention hold: `snapshot.delete` refuses it without `force`,
    /// and plan 32's expiry never considers it.
    pub held: bool,
    /// Who owns the hold: `user:<name>`, `csi:<VolumeSnapshotContent
    /// uid>`; absent for a plain hold with no recorded owner.
    pub held_by: Option<String>,
    /// The node that took it; 0 = unknown.
    pub creator: u64,
    /// REFER: the subtree's logical size when the snapshot was taken —
    /// what restoring it needs (plan 37's CSI `size_bytes`). Absent when
    /// it was not available at creation.
    pub refer_bytes: Option<u64>,
    /// The metadata commit the snapshot froze (its `root_hash`'s seq):
    /// with `created_unix_ms`, the order of a chain (plan 32 §0.2).
    /// Absent when the root does not parse.
    pub seq: Option<u64>,
    /// Plan 32 §6.1's sizes, logical bytes, from this node's accounting
    /// index, all "as of" the commit `as_of_seq` (`as_of_ms` when the
    /// index last caught up): `USED` (chunks nothing else references,
    /// live tree included), `WRITTEN` (new since the chain's previous
    /// snapshot), `REFER` (the distinct chunks it references — exact, so
    /// unlike `refer_bytes` it is deduplicated), `LSIZE` (apparent size).
    /// Present only with `size_state: ok`.
    pub used: Option<u64>,
    pub written: Option<u64>,
    pub refer: Option<u64>,
    pub lsize: Option<u64>,
    pub as_of_seq: Option<u64>,
    pub as_of_ms: Option<u64>,
    /// Whether the sizes above are there: `ok`, `building` (the index
    /// does not match the snapshots yet; never a partial number) or `off`
    /// (`CONSTELLATION_SNAPACCT=off`). Absent when the caller did not ask
    /// for sizes and the index had none ready.
    pub size_state: Option<SizeState>,
    /// With `size_state: building`: the share of snapshot rows applied.
    pub building_pct: Option<u8>,
    /// Plan 32 Step 5's `KEPT BY`, for an unheld auto snapshot of an
    /// *armed* policy root (parseable, not paused, directory present): the
    /// tiers that keep it (`5m`, `1h`, …), then `last`; `["grace"]` while
    /// only a grace window after a policy change keeps it; empty when the
    /// next expiry run deletes it. `null` for every other snapshot (manual,
    /// held — see `held`/`held_by` —, orphaned, paused). Always present.
    pub kept_by: Option<Vec<String>>,
    /// `EXPIRES`: when, if snapshots keep arriving on schedule, nothing
    /// keeps it any more (Unix ms; a forecast for display, never an input
    /// to expiry). `null` when `kept_by` is, when a `*` tier keeps it
    /// forever, or when it is due now (`kept_by` empty). Always present.
    pub expires_unix_ms: Option<i64>,
}

/// Whether a snapshot's sizes are available (plan 32 §6.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SizeState {
    Ok,
    Building,
    Off,
}

/// One offline designation, as exposed by the control API.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct DesignationStatus {
    pub path: String,
    pub designee: u64,
    pub read_only: bool,
}

/// Plan 30 §M11: one live delegation: a subtree grant (the rows of one
/// node's stream share its `node` and `gen`; plan 46 M1.2 step 9: a node holds
/// one stream, [`DelegationStreamStatus`]).
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct DelegationStatus {
    pub dir: u64,
    pub path: String,
    pub node: u64,
    pub gen: u64,
    /// The grant's kind (plan 46 M1.3 step 17): `placed` (the placement's;
    /// the root may take it back), `sticky` (the holder keeps it until it
    /// releases or an operator ends it), or `designated` (an offline
    /// designation, never recalled by TTL or placement; only `online` moves
    /// it).
    pub kind: String,
}

/// Plan 46 M1.3 step 17: one non-stealable (sticky or designated) stream.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct StickyStreamStatus {
    pub node: u64,
    pub gen: u64,
    /// The subtrees the stream holds, by directory and path.
    pub dirs: Vec<u64>,
    pub paths: Vec<String>,
    /// `sticky` or `designated`.
    pub kind: String,
    /// How long it has been granted (the root's view) or installed (the
    /// holder's), ms.
    pub age_ms: u64,
    /// This node holds it.
    pub mine: bool,
    /// This node holds it, and a rebuild of its replica took this row before it
    /// was in the log. The stream is ending: the root takes nothing after the
    /// row, and what this node answered after it runs again after the end.
    #[serde(default)]
    pub lost_row: Option<u64>,
    /// This node holds it, and these nodes take no copy of its rows any more: a
    /// root had asked them for what they had. Another node becomes the backup,
    /// if there is one.
    #[serde(default)]
    pub sealed_backups: Vec<u64>,
    /// This node holds it and runs nothing under it until the root has confirmed
    /// it, because its backup was sealed.
    #[serde(default)]
    pub awaits_root: bool,
    /// This node holds it and confirms its own programs' changes in it once
    /// they are on its own disk: until they are in the bucket no other
    /// machine is sure to have them.
    #[serde(default)]
    pub disk_only: bool,
    /// Set on the lease holder only: another node holds it and the lease
    /// holder does not reach that node. New changes under `paths` are refused. Unset
    /// while a new lease holder does not serve yet.
    #[serde(default)]
    pub blocked: Option<BlockedSubtreeStatus>,
}

/// A subtree whose holder is not reached ([`StickyStreamStatus::blocked`]).
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct BlockedSubtreeStatus {
    /// How long the holder has not been heard from, ms.
    pub unreachable_ms: u64,
    /// Requests of this node that wait for an outcome from the holder, as far as it
    /// is known of them: at least so many.
    pub waiting_requests: u64,
    /// What to do, in words.
    pub todo: String,
}

/// Plan 46 M1.3 step 17: the last non-stealable subtrees to leave their
/// holder.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct StickyEndStatus {
    /// Why (`idle`, `unmount`, `suspend`, `command`, `handover`, `leave`,
    /// `claim`, `cross-own`, `dwell`, `singleton`, `unhonoured`, `abandon`,
    /// `undelegate`, `epoch`, `leave-operator`, `deposed`, `backup`).
    pub reason: String,
    pub gen: u64,
    pub dirs: Vec<u64>,
    /// How long ago, ms.
    pub ago_ms: u64,
}

/// Plan 46 M1.3 step 17: `status.delegation.sticky`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct StickyStatus {
    /// The non-stealable streams this node knows of: every live one it
    /// granted (as the root) and the ones it holds.
    pub streams: Vec<StickyStreamStatus>,
    /// How many times each reason ended a stream part here, every reason
    /// listed (zeros included), in a fixed order.
    pub ended: Vec<(String, u64)>,
    /// The last end, if any.
    pub last_end: Option<StickyEndStatus>,
}

/// Plan 46 M1.2 step 9: one node's stream with the subtrees it holds (a node
/// holds one stream; a later grant to it grows the stream in place).
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct DelegationStreamStatus {
    pub node: u64,
    pub gen: u64,
    /// The subtrees the stream holds, by directory.
    pub dirs: Vec<DelegationStatus>,
}

/// A generation delegated to this node that is not installed yet: an
/// ended generation of this node still has rows in its journal and its end
/// is not applied from the log yet (the strand of those rows comes first).
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct InstallWaitingStatus {
    pub dirs: Vec<u64>,
    pub gen: u64,
    pub waited_ms: u64,
    /// The ended generations it waits for; empty when the journal could
    /// not be read.
    pub ended: Vec<u64>,
}

/// A stream of this node's that stands still (`DelegationReport::standing`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct StreamStandingStatus {
    pub gen: u64,
    /// The change it stands at, and how many wait behind that one.
    pub row: u64,
    pub behind: u64,
    pub for_ms: u64,
    /// The file whose content S3 lacks, if that is the cause, and the node that uploads it. If
    /// that is another node, start it; if it is gone for good, `repair drop-held <fs> <ino>
    /// --remote` gives the write up. If it is this node, its upload has not come through yet.
    pub file: Option<u64>,
    pub path: Option<String>,
    pub node: Option<u64>,
}

/// A grant that waits (`DelegationReport::grants_waiting`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct GrantWaitingStatus {
    pub dir: u64,
    pub path: Option<String>,
    /// The node that is to get it.
    pub node: u64,
    /// Since the grant was first refused. Absent: the grant is journaled, and
    /// stays behind that change.
    pub waited_ms: Option<u64>,
    pub reason: String,
}

/// A delegation generation that cannot end for want of its group's tail
/// (plan 43 C2e).
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct WaitingGenerationStatus {
    pub gen: u64,
    /// The stream's directories (inodes).
    pub dirs: Vec<u64>,
    /// The (silent) delegate.
    pub delegate: u64,
    /// How long the generation has waited, ms.
    pub waited_ms: u64,
    /// When the root last heard from the delegate, ms ago (a renewal, a
    /// stream batch, a recall's answer, or any exchange on its link); `null`:
    /// never.
    pub delegate_heard_ms: Option<u64>,
    /// A member's tail is in hand and not appended to its end (a
    /// dependency of one of its rows is not here yet): the node it came from,
    /// the root's cursor, and where the tail runs to. Such a group is not
    /// lost and is not abandoned.
    pub tail: Option<TailInHandStatus>,
    pub members: Vec<WaitingMemberStatus>,
}

/// See [`WaitingGenerationStatus::tail`].
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct TailInHandStatus {
    pub from: u64,
    pub cursor: u64,
    pub end: u64,
}

/// One member of a waiting generation's group, as the root knows it; the
/// times are ms ago, `null` for never.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct WaitingMemberStatus {
    pub node: u64,
    /// A member of the latest recorded group (the end waits for one of
    /// these); otherwise only an older record named it.
    pub strict: bool,
    /// A previous root of the generation this root seals (plan 46 M1.2 step
    /// 7): the end waits for its tail too (it may hold rows the log lacks).
    pub previous_root: bool,
    pub asked_ms: Option<u64>,
    /// The last time the transport to it failed (down, or cut from the root).
    pub failed_ms: Option<u64>,
    pub answered_ms: Option<u64>,
    /// The last time the root heard from it at all: its seal's answer, or any
    /// exchange on its link.
    pub heard_ms: Option<u64>,
}

/// Plan 46 M1.3 step 9 (ADR-55): counters of the root's own sticky grants
/// (`DelegationReport::root_own`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct RootOwnStatus {
    pub granted: u64,
    pub released_by_dwell: u64,
    /// Ops across a sticky boundary of the root that released the grant,
    /// the root's own client's and forwarded ones (another node's).
    pub released_for_cross_own: u64,
    pub released_for_cross_forwarded: u64,
    /// The root's own client ops its root path answered with an archive wait
    /// (in `/` or in other nodes' subtrees) while it held a grant of its own.
    pub archive_waits_elsewhere: u64,
    pub answers: u64,
    pub holds: u64,
    pub skipped: u64,
    /// Of `skipped`, candidates refused because no peer was evident (only a
    /// lapse, an incomplete registry read or no read said the root might not
    /// be alone).
    pub skipped_no_peer: u64,
    /// Own streams the root released as their holder because it is a
    /// singleton again (they also count in `released_by_dwell`, which counts
    /// every release the root decided itself).
    pub released_singleton: u64,
    /// Of `skipped`, candidates refused because a peer could be the root's
    /// backup (ADR-132).
    #[serde(default)]
    pub skipped_backup: u64,
    /// Releases of an own stream that its holder began because a backup had
    /// come up (one that ran out of time is begun again).
    #[serde(default)]
    pub released_backup: u64,
    pub commit_waits: u64,
    pub commit_wait_ms_max: u64,
    pub resumed_rows: u64,
    pub self_sends: u64,
    /// Inbox-only forwards refused `EROFS` in the root's own stream (fence
    /// C9; ADR-55's revisit rule counts them outside partitions).
    pub inbox_refusals: u64,
}

/// Plan 46 M1.3 step 8 (ADR-56): the handover of sticky grants
/// (`DelegationReport::handovers`). The root's side: requests sent to a
/// holder, grants made after its release row, requests it dropped
/// unanswered, grants it dropped, and the candidates held back by the tenure
/// or because the dominant node could not be given the subtree. The
/// holder's side: requests it waited on, released, ignored (a designated
/// subtree), let expire, and releases that gave up.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct StickyHandoverStatus {
    pub requested: u64,
    pub granted: u64,
    pub expired: u64,
    pub grant_dropped: u64,
    pub held_by_tenure: u64,
    pub ineligible: u64,
    /// Handovers to the root that ended on the root's keys.
    pub root_keys: u64,
    pub holder_waits: u64,
    pub holder_released: u64,
    pub holder_ignored: u64,
    pub holder_expired: u64,
    pub holder_given_up: u64,
}

/// ADR-65: the store reads ownership is decided on (the delegation table and
/// the names and parents behind an op's keys) that failed. One that keeps
/// failing stops the daemon, and the next start says why.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct OwnershipReadStatus {
    /// Failed reads since the daemon opened the store. Not zero: check the
    /// disk of the state directory.
    pub errors: u64,
    /// How long the authority has been waiting for such a read (ms); unset
    /// while it is not.
    pub waiting_ms: Option<u64>,
    /// The last failure: the row and the error.
    pub last_error: Option<String>,
    /// How often such a failure stopped a daemon on this store.
    pub store_faults: u64,
    /// The last of them: the row and the error.
    pub last_store_fault: Option<String>,
    /// When it was (wall clock, ms since the epoch).
    pub last_store_fault_ms: Option<i64>,
    /// Why `table` and `streams` are missing from this answer: the table
    /// could not be read. Unset when they are the table.
    pub table_error: Option<String>,
}

/// Plan 30 §M11: this node's delegation state.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct DelegationReport {
    /// `CONSTELLATION_DELEGATION` is on (and P2P).
    pub enabled: bool,
    /// The live table: one row per subtree grant.
    pub table: Vec<DelegationStatus>,
    /// The same, per node: one entry per stream (plan 46 M1.2 step 9).
    #[serde(default)]
    pub streams: Vec<DelegationStreamStatus>,
    /// The reads ownership is decided on that failed (ADR-65).
    #[serde(default)]
    pub reads: OwnershipReadStatus,
    /// Delegations this node holds, one row per stream: `(dirs, gen, until_ms, stopped,
    /// streamed_through, executed, parked, class)`; `class` is what this
    /// node's own clients' answers wait for (`singleton`, `group`,
    /// `archive_waits`, `final`; plan 43 C2e, plan 46 M1.1 step 7).
    #[allow(clippy::type_complexity)]
    pub mine: Vec<(Vec<u64>, u64, i64, bool, u64, u64, usize, String)>,
    /// As the root, one row per stream: `(dirs, node, gen, cursor, until_ms, recall, ended,
    /// waiting_for_group)`. `waiting_for_group`: the generation cannot end
    /// because its delegate is silent and no member of its recorded backup
    /// group has handed over the tail; `constellation repair abandon
    /// --gen` ends it (rows only that group held are lost).
    #[allow(clippy::type_complexity)]
    pub gens: Vec<(Vec<u64>, u64, u64, u64, i64, String, bool, bool)>,
    /// As the root: the generations that wait for their group's tail (the
    /// `gens` rows with `waiting_for_group`), with what this root knows of
    /// each member it asked to seal. Weigh `constellation repair
    /// abandon --gen` by it: a member heard from lately is not gone.
    #[serde(default)]
    pub waiting: Vec<WaitingGenerationStatus>,
    /// Generations delegated to this node that wait to be installed
    /// (`install_waiting`: an ended generation's rows wait for its end),
    /// with the installs put off so far and how long they waited.
    pub install_waiting: Vec<InstallWaitingStatus>,
    /// This node's streams whose next change the root has not taken for 10 s or more. Without a
    /// backup of the stream, what this node told its own programs was done since then is on its
    /// disk alone (ADR-87).
    #[serde(default)]
    pub standing: Vec<StreamStandingStatus>,
    /// As the root: the directories whose grant to another node waits because
    /// an earlier change under them is held back from the log.
    #[serde(default)]
    pub grants_waiting: Vec<GrantWaitingStatus>,
    pub install_waits: u64,
    pub install_wait_ms: u64,
    pub install_wait_max_ms: u64,
    /// Streams this node released, acknowledged by a root, whose rows the log
    /// does not have yet: `(gen, through, waited_ms)`. The node keeps them,
    /// and its leave waits for them.
    #[serde(default)]
    pub release_waiting: Vec<(u64, u64, u64)>,
    /// Plan 46 M1.3 step 9 (ADR-55): the root's own sticky grants. Streams
    /// this node granted itself as the root (placement), the ops it answered
    /// in them (`final`, local speed), the ops its root path held instead of
    /// refusing them, the releases an op across a boundary asked for, the
    /// longest the first ops waited for the record's archive (ms), the rows
    /// it streamed to a later root after its deposition, and the messages to
    /// itself the core delivered inline. The streams themselves are the rows
    /// of `mine` and `gens` whose node is this one.
    #[serde(default)]
    pub root_own: RootOwnStatus,
    /// Plan 46 M1.3 step 8 (ADR-56): the handover of sticky grants.
    #[serde(default)]
    pub handovers: StickyHandoverStatus,
    /// Plan 46 M1.3 step 17: the non-stealable streams this node knows of,
    /// and why subtrees of that kind have left their holders.
    #[serde(default)]
    pub sticky: StickyStatus,
    pub executed: u64,
    /// Ops the FUSE fast path executed here as the delegate (not
    /// counted in `executed`, which is the core's).
    pub fast_path_executed: u64,
    /// Plan 30 §M12: ops the root's fast path sent through the core
    /// because a live delegation owned their keys.
    pub fast_path_routed: u64,
    /// Ops the delegate's FUSE fast path sent through the core because its
    /// generation ended at this node's takeover gate while the op waited
    /// for the store's writer lock (counted apart from `fast_path_routed`).
    pub fast_path_fenced: u64,
    pub forwarded_to_delegate: u64,
    pub deps_waits: u64,
    pub parked_expired: u64,
    /// Grants this delegate gave up unrenewed past the root's reclaim
    /// horizon (the root dead or cut off).
    pub lapsed: u64,
    pub not_owner: u64,
    pub installed: u64,
    pub streamed_txs: u64,
    pub stream_refused: u64,
    pub renewals: u64,
    pub renewals_refused: u64,
    /// Renewals this delegate's off-core lane sent while its core was
    /// stuck in a step (answered ones count as late answers, from their
    /// own send): each one a grant a stalled core would have lost.
    pub renewals_off_core: u64,
    /// Delegations this node lost (a lapse, or a refusal after the grant ran
    /// out) while its off-core heartbeat thread was frozen across the time
    /// from the renewal's due time to the loss: the whole process did not
    /// run, and nothing in it could renew. Counted apart from `lapsed`; the
    /// length (ms) and generation of the latest.
    #[serde(default)]
    pub lapses_during_freeze: u64,
    #[serde(default)]
    pub last_freeze_ms: u64,
    #[serde(default)]
    pub last_freeze_gen: u64,
    /// Delegations this node lost (a lapse, or the log ending the generation
    /// after its grant ran out) while a renewal it had sent in time to save
    /// them was unanswered: the root did not answer within the grant, its
    /// core being stuck (the root answers renewals from its core).
    #[serde(default)]
    pub lapses_root_silent: u64,
    /// The generation of the latest of those.
    #[serde(default)]
    pub last_silent_gen: u64,
    /// Every delegation this node lost (a lapse, a refusal after the grant
    /// ran out, the log ending the generation after it ran out): the two
    /// classified counts above are a part of it; the rest is unexplained.
    #[serde(default)]
    pub grants_lost: u64,
    pub recalls_received: u64,
    pub delegated: u64,
    pub appended_txs: u64,
    pub stream_refusals: u64,
    /// Batches the root refused for lacking their deps: legitimate only
    /// at a root that was deposed without knowing it.
    pub deps_refused: u64,
    pub cross_subtree: u64,
    pub recalls_sent: u64,
    pub recalls_drained: u64,
    pub recalls_expired: u64,
    pub reclaimed: u64,
    pub ended: u64,
    pub deps_overflow_holds: u64,
    /// Stream entries a lock floor (`frontier`, a stranded op's rows)
    /// still left out after what the applied log carries was, since the
    /// process began (ADR-69).
    pub floor_truncated: u64,
    /// The same for the joins of two floors (`floor_join`).
    pub floor_join_truncated: u64,
    pub exec_parked: u64,
    /// Delegate rows stranded here by a recall (rolled back, replayed).
    pub stranded: u64,
    // ---- phase 2b ----
    /// As the root: `(gen, kind, backup)` per generation (kind: Manual,
    /// Placed, Designated).
    pub kinds: Vec<(u64, String, u64)>,
    /// As a delegate: `(gen, backup, backup_acked)`.
    pub backups: Vec<(u64, u64, u64)>,
    /// The placement's busiest subtrees, `(dir, node, node_ops,
    /// subtree_ops)` over the window (M12's input).
    pub placement: Vec<(u64, u64, u64, u64)>,
    pub inherited: u64,
    /// As the root: syncs that left another node's released stream
    /// unended because the log holds no row of it (index 0). Should stay 0;
    /// nonzero means a stream no end can cover.
    pub released_no_row: u64,
    pub refused_designated: u64,
    pub designated: u64,
    pub redelegated: u64,
    pub seals_sent: u64,
    pub sealed_drained: u64,
    pub restreams: u64,
    pub backup_appends: u64,
    pub backup_acks: u64,
    /// Backups that take no copy of a delegation's rows any more and were
    /// dropped for it; delegations held for that which the root confirmed;
    /// another backup chosen for one.
    #[serde(default)]
    pub backups_sealed: u64,
    #[serde(default)]
    pub seal_holds_lifted: u64,
    #[serde(default)]
    pub sealed_backups_replaced: u64,
    pub acks_parked: u64,
    /// Generations stopped before a row whose dependency was lost with
    /// another generation; rows the root did not append for such a
    /// dependency (a stream's or a sealed tail's); stops of a sealed
    /// tail's drain at a dependency the root did not hold yet.
    pub lost_deps_stopped: u64,
    pub append_deps_lost: u64,
    /// Records of a delegate's row the root journaled verbatim but could not
    /// apply (must stay 0).
    pub append_skipped: u64,
    /// Appended rows with a rid and no completion for it (must stay 0).
    pub append_uncompleted: u64,
    /// Stream rows not appended because the log refused their rid (must
    /// stay 0): the generation is stopped until `repair abandon`.
    pub append_over_refusal: u64,
    pub drain_deps_waits: u64,
    /// A designee's journal syncs before its stream sends rows (off the
    /// core), and those that failed (the stream waits and asks again).
    pub designee_syncs: u64,
    pub designee_sync_failures: u64,
    pub backup_persisted: u64,
    pub backup_seals: u64,
    pub place_evaluations: u64,
    pub place_delegated: u64,
    pub place_recalled: u64,
    pub place_skipped_cooldown: u64,
    pub place_skipped_unreachable: u64,
    pub place_skipped_designated: u64,
    pub read_index_served: u64,
    pub read_grants: u64,
    // ---- plan 41 R2 (appended) ----
    /// As the root: renewals this node's P2P service answered off its core
    /// while the core was stuck in a step (each a grant a stalled core would
    /// have lost, `lapses_root_silent` in the delegate's report), and the
    /// ones it declined while the core was stuck, by reason (the core
    /// answers those in full when it runs).
    #[serde(default)]
    pub root_answers_off_core: u64,
    #[serde(default)]
    pub root_answers_deferred: Vec<(String, u64)>,
    /// As a delegate: the root's off-core answers applied as extensions of
    /// a grant already served.
    #[serde(default)]
    pub off_core_answers_applied: u64,
    // ---- plan 41 D3 (appended) ----
    /// As the root of a tenure that can be taken over early: the reads of the
    /// lease object the off-core lane made while the core was stuck (one at
    /// most per `backup_takeover_ms`, none without a renewal refused for stale
    /// liveness), those that found the tenure live (a proof as of the read's
    /// send), those that found it taken over (the lane answers nothing more
    /// for the epoch), and the renewals that were refused a read of their own
    /// (one was sent within the window, or the epoch was deposed).
    #[serde(default)]
    pub root_probes: u64,
    #[serde(default)]
    pub root_probes_live: u64,
    #[serde(default)]
    pub root_probes_deposed: u64,
    #[serde(default)]
    pub root_probes_withheld: u64,
}

/// One pinned subtree on this node.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct PinStatus {
    pub path: String,
    /// Logical bytes the subtree's manifests describe.
    pub bytes: u64,
    /// Chunks of the subtree currently resident.
    pub chunks_cached: u64,
    /// Chunks the subtree needs in total.
    pub chunks_total: u64,
}

/// The FUSE request watchdog (`crate::fuse_watch`, EC2 campaign 7
/// B-2): requests in flight, and those unanswered past
/// `CONSTELLATION_FUSE_REQUEST_STALL_S`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct FuseRequestsStatus {
    /// Requests being handled right now.
    pub in_flight: u64,
    /// Of them, reported as stalled (older than the threshold).
    pub stalled: u64,
    /// Requests ever reported as stalled since the daemon started.
    pub stalled_total: u64,
    /// Of those, the ones that did complete eventually.
    pub stalled_completed: u64,
    /// The oldest request in flight, in seconds (blocking locks aside).
    pub oldest_s: u64,
    /// The longest any request has taken since the daemon started (ended,
    /// or still in flight), in ms; blocking locks aside.
    pub slowest_ms: u64,
    pub stall_threshold_s: u64,
    /// The stalled requests (and blocking lock waits past the
    /// threshold, marked `blocking`), oldest first.
    pub stalled_requests: Vec<StalledFuseRequest>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct StalledFuseRequest {
    pub op: String,
    pub ino: u64,
    pub age_s: u64,
    /// What the handler last noted it was waiting on.
    pub stage: String,
    /// The OS thread handling it.
    pub tid: u32,
    /// A blocking lock request: unbounded by design, not a stall.
    pub blocking: bool,
}

/// Plan 31 C4b: in-place upgrades of this daemon (`node.handoff` with
/// [`HandoffTarget::Exec`]).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HandoverStatus {
    /// How many handovers this daemon's process has been through (0: the
    /// image that started it).
    pub generation: u32,
    pub pid: u32,
    /// A handover is under way.
    pub upgrading: bool,
    /// Why the last attempt did not happen, if it did not.
    pub last_error: Option<String>,
}

/// An engine that refuses to start because it has left says one of these as
/// it exits: its store holds nothing the log lacks, or what follows.
pub const LEFT_STORE_EMPTY: &str = "constellation: left the cluster; its store holds nothing";
pub const LEFT_STORE_HOLDS: &str = "constellation: left the cluster; its store still holds ";

/// `node.unshipped`, and in `node.status`: what is not in S3 yet and exists
/// in this node's state dir, there alone or as one of the last copies.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct UnshippedReport {
    /// Journal rows.
    pub journal: u64,
    /// Chunks owed to the bucket.
    pub uploads: u64,
    /// Operations waiting to be run again.
    pub replays: u64,
    /// Transactions held for other nodes.
    pub held_for_others: u64,
    /// Operations another node answered that the log does not show yet.
    pub awaiting_log: u64,
    /// Changes kept on this node that nobody ships (`node.kept_aside`):
    /// deleting its state directory deletes them.
    #[serde(default)]
    pub kept: u64,
    /// Operations that may never have run and that nobody runs again
    /// (`node.status`: `held.set_aside`): deleting the state directory deletes them.
    #[serde(default)]
    pub set_aside: u64,
    /// Files with writes that a close or an `fsync` could not publish: no other
    /// node sees them, and they end with this node's process
    /// (`node.status`: `unpublished`).
    #[serde(default)]
    pub unpublished: u64,
    /// Changes that another node says are in S3 and that this node has not read there
    /// yet (`node.kept_aside`: `not_yet_judged`). It compares each as it reads on.
    #[serde(default)]
    pub not_yet_judged: u64,
}

impl UnshippedReport {
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

/// [`pending_line`] of a node with nothing left to send.
pub const NOTHING_PENDING: &str = "nothing pending";

/// [`StatusReport::pending`]. `None`: the counts could not be read, which is
/// never "nothing". Nor is a list that could not be read (`not_read`:
/// [`HeldStatus::not_read`]).
pub fn pending_line(unshipped: Option<&UnshippedReport>, not_read: &[String]) -> String {
    let unread =
        (!not_read.is_empty()).then(|| format!("could not be read: {}", not_read.join(", ")));
    let Some(held) = unshipped else {
        let counts = "unknown: what is not in S3 yet could not be read".to_string();
        return [counts]
            .into_iter()
            .chain(unread)
            .collect::<Vec<_>>()
            .join("; ");
    };
    let kinds = [
        (held.journal, "journal row(s)"),
        (held.uploads, "chunk(s) not uploaded"),
        (held.replays, "operation(s) to run again"),
        (held.held_for_others, "transaction(s) held for other nodes"),
        (held.awaiting_log, "operation(s) another node answered"),
        (
            held.unpublished,
            "file(s) whose writes could not be published",
        ),
    ];
    let left: Vec<String> = kinds
        .iter()
        .filter(|(count, _)| *count > 0)
        .map(|(count, what)| format!("{count} {what}"))
        .collect();
    let mut lines = lines_nobody_ships(held);
    if !left.is_empty() {
        lines.insert(0, format!("not in S3 yet: {}", left.join(", ")));
    }
    lines.extend(unread);
    if lines.is_empty() {
        return NOTHING_PENDING.into();
    }
    lines.join("; ")
}

/// What is on no way to S3, or on its way already, a line for each kind there is.
fn lines_nobody_ships(held: &UnshippedReport) -> Vec<String> {
    let mut lines = Vec::new();
    if held.kept > 0 {
        lines.push(format!(
            "{} kept change(s), which nobody ships: do not delete the state directory \
             (see `constellation kept-aside`; they cannot be cleared yet)",
            held.kept
        ));
    }
    if held.set_aside > 0 {
        lines.push(format!(
            "{} operation(s) set aside, which may not have run and which nobody runs again: do \
             not delete the state directory before each was compared with the file system \
             (`held.set_aside` in `constellation status` lists them)",
            held.set_aside
        ));
    }
    if held.not_yet_judged > 0 {
        lines.push(format!(
            "{} change(s) that this node has not read in S3 yet: look again shortly",
            held.not_yet_judged
        ));
    }
    lines
}

impl std::fmt::Display for UnshippedReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} journal rows, {} chunks not uploaded, {} operations to run again, {} \
             transactions held for other nodes, {} answered operations not in the log yet, {} files \
             whose writes could not be published",
            self.journal,
            self.uploads,
            self.replays,
            self.held_for_others,
            self.awaiting_log,
            self.unpublished
        )?;
        for line in lines_nobody_ships(self) {
            write!(f, ", {line}")?;
        }
        Ok(())
    }
}

/// A file with writes that this node could not publish
/// ([`StatusReport::unpublished`]).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct UnpublishedFile {
    /// Its path in the file system (not below the mounted directory).
    pub path: String,
    /// The file's length with these writes.
    pub size: u64,
    /// When publishing them first failed (Unix time in seconds).
    pub since_unix_s: i64,
    /// Why the last try failed.
    pub error: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct StatusReport {
    /// Plan 31 C4b. First, as it was in the retired `crates/api` report:
    /// `constellation status` prints this struct, field order included.
    pub handover: HandoverStatus,
    pub fs_uuid: String,
    pub backend: String,
    /// Every view this daemon currently has mounted (plan 21, step 1).
    /// Was a single `mountpoint: String` field; a daemon serves exactly
    /// one view in every release before this one, so old single-view
    /// clients should read `mounts[0].mountpoint` if they need the
    /// scalar back, but the struct field itself is gone — multi-view is
    /// the whole point of this change and there is no sane single value
    /// to keep reporting once more than one view is live.
    pub mounts: Vec<MountInfo>,
    /// This node's cluster-unique id (scopes ino allocation, marks log
    /// segment origin).
    pub node_id: u64,
    /// Running binary version (`git describe` / package version).
    pub version: String,
    /// Whether this node's registry record is present and not retired.
    /// False after a successful `leave`, or when an admin retired us.
    /// `null`: whether it left could not be read (`held.not_read` has the error).
    pub enrolled: Option<bool>,
    /// A leave of this node that is under way, or whose outcome is unknown
    /// until S3 answers.
    pub leave: Option<String>,
    /// A leave of this node waits until the copies it holds for other nodes
    /// are in the log. Absent: it does not.
    #[serde(default)]
    pub leave_waits_for_held: bool,
    pub uptime_s: u64,
    /// What is not in S3 yet and would be lost with this node's state
    /// directory, in one line: `nothing pending`, what and how many, or that it
    /// is unknown. Look at it on every node before one is stopped for good or
    /// removed, or its state directory deleted.
    #[serde(default)]
    pub pending: String,
    /// The counts behind `pending`. `null`: they could not be read.
    #[serde(default)]
    pub unshipped: Option<UnshippedReport>,
    /// The files behind `unshipped.unpublished`, at most 100 of them. The writer was told
    /// (its close or `fsync` failed), or is still waiting. The writes exist in this node's
    /// process only: a crash loses them. They go out with the next `fsync` of the file, a
    /// later writer's close, or the unmount.
    #[serde(default)]
    pub unpublished: Vec<UnpublishedFile>,
    /// Of `unshipped.held_for_others`: how many rows of an earlier lease holder this node
    /// keeps, by lease epoch, until the log has them. Such a copy goes by itself with the
    /// upload of the node that took the rows over, or with a later takeover. If one
    /// stays, report it with the `status` of every node, and keep all state directories.
    /// `null`: it could not be read.
    #[serde(default)]
    pub held_epochs: Option<BTreeMap<u64, u64>>,
    /// The other nodes that stopped with changes only their disk had, one line
    /// each, until S3 has them. A node that crashed, or that stopped while S3 was
    /// away, may have such changes and is not in the list. Changes kept aside on a
    /// stopped node are named too; nobody sends those.
    #[serde(default)]
    pub unsent_nodes: Vec<String>,
    pub spool: SpoolStatus,
    pub cache: CacheStatus,
    /// Write authority for the one metadata stream (`p0`).
    pub lease: LeaseStatus,
    /// P2P fast path (M3.3). `enabled: false` on daemons without it, or
    /// when `CONSTELLATION_P2P=off`.
    pub p2p: P2pStatus,
    /// Locally pinned subtrees (phase 4a). Node-local, not replicated.
    pub pins: Vec<PinStatus>,
    /// Live offline designations visible to this node (phase 4a,
    /// DESIGN.md §5.2). Replicated via S3, so every node's view should
    /// agree modulo the periodic refresh lag.
    pub designations: Vec<DesignationStatus>,
    /// Designation objects that cannot be parsed, one line each: the object,
    /// its path and its node where they can be told, and the way out.
    pub damaged_designations: Vec<String>,
    /// Plan 30 §M11.
    pub delegation: DelegationReport,
    /// Continuation epoch (phase 4b, DESIGN.md §5.3).
    pub epoch: EpochStatus,
    /// Stranded-journal reintegration (phase 4b).
    pub reintegration: ReintegrationStatus,
    /// Plan 30 §M3a speculation log and stranded-op recovery.
    pub speculation: SpeculationStatus,
    /// ADR-173: files that hold what could not be published here.
    pub conflict_copies: ConflictCopiesStatus,
    /// Plan 46 M1.2 step 5 (c3-spec §4.2): the takeover's re-ship of the
    /// predecessor's sealed tail.
    pub reship: ReshipStatus,
    /// Plan 30 §M4: journal records held back behind unrecoverable
    /// pending chunks (everything else keeps shipping).
    pub held: HeldStatus,
    /// Plan 30 §M6: the session wait on local reads (read-your-writes,
    /// monotonic reads) and its latency distribution.
    pub session: SessionStatus,
    /// Plan 30 §M8: `cto=strict` and read delegations.
    pub cto: CtoStatus,
    /// Plan 30 §M14: `--locks` and cross-node lock grants.
    pub locks: LockStatus,
    /// Plan 30 §M9: acknowledgement policy, backups, seals.
    pub ack: AckStatus,
    /// ADR-50: what this node's roster object knows of the other nodes, and
    /// why it is or is not a singleton.
    pub roster: RosterStatus,
    /// Cooperative cache (phase 5, DESIGN.md §7).
    pub coop: CoopStatus,
    /// Adaptive sequential and directory readahead.
    pub prefetch: PrefetchStatus,
    /// Phase 5b write-back queue and adaptive upload policy.
    pub writeback: WritebackStatus,
    /// Plan 39: `fsync`s waiting out an unreachable S3, and how they ended.
    pub fsync: FsyncStatus,
    pub forwarded_ok: u64,
    pub forwarded_err: u64,
    pub forward_p50_ms: Option<u64>,
    /// Plan 30 §M7: the direct log stream (this node's subscription to
    /// the holder, or the subscribers it serves as the holder).
    pub log_stream: LogStreamStatus,
    /// Plan 30 §M2: forwarded requests the holder answered from
    /// `recent`/`completed` instead of re-executing (a retried rid).
    pub forward_dedup_hits: u64,
    /// Plan 30 §M2: same-rid forward retries this node's requester side
    /// made (same holder, or a redirected one) before falling back to
    /// the lease-acquisition path.
    pub forward_retries: u64,
    /// Plan 30 §M2: in-doubt ops the lease-path resolved against
    /// `completed` instead of re-executing (a genuine takeover finding
    /// the op already happened).
    pub forward_indoubt_resolved: u64,
    /// Checks of this node's client ops held behind its own stranded
    /// replays (an op is held only for the replays queued ahead of its
    /// own entry): small per deposition, never running on for the client
    /// deadline.
    pub deps_lost_holds: u64,
    /// Replay-drain ticks that stopped at the head of the replay queue
    /// because its rid is in flight as a client op (a fast-path row a
    /// deposition stranded, resubmitted through the core): a handful per
    /// episode.
    pub replays_waiting_on_client: u64,
    /// EC2 campaign 8 A-1: this node's own S3 path, and what its ops did
    /// without it.
    pub own_s3: OwnS3Status,
    /// Plan 30 §M13: the S3 inbox (forwarding without P2P).
    pub inbox: InboxStatus,
    pub placement_reason: Option<String>,
    /// Optional cluster-wide logical byte cap and current used bytes.
    /// `null`: it could not be read (`held.not_read` has the error).
    pub quota: Option<QuotaStatus>,
    /// What bucket GC may not delete, and what waits for it (ADR-95).
    pub gc: GcStatus,
    /// Read-time atime (plan 20). Default (`off`) leaves every counter
    /// zero and `mode` "off".
    pub atime: AtimeStatus,
    /// Retention pruning (plan 22). Default (no marked roots) leaves
    /// every counter zero.
    pub prune: PruneStatus,
    /// Automatic snapshot schedules (plan 32 Step 9). Every counter the
    /// plan names is present from M2 on; they stay zero until the
    /// scheduler (M3) and expiry (M4) run.
    pub snapsched: SnapSchedStatus,
    /// Plan 32 §6.3/Step 9: the space-accounting index. Default (`auto`,
    /// never asked) leaves everything zero and `maintaining` false.
    pub snapacct: SnapAcctStatus,
    /// The FUSE request watchdog (EC2 campaign 7 B-2).
    pub fuse_requests: FuseRequestsStatus,
    /// Plan 31 C8: the engine profile and the host's lifecycle.
    pub lifecycle: LifecycleStatus,
    /// Object-store requests this daemon has issued since it started
    /// (every filesystem it serves), by kind and by key area.
    pub s3: S3RequestStatus,
    /// The unified op metrics (plan 31 §6.10) `/metrics` exports as
    /// `constellation_vfs_ops_total` and `constellation_vfs_op_seconds`.
    pub vfs_ops: VfsOpsStatus,
    /// Plan 38 §5: the FUSE read-path transport, per mount and
    /// process-wide.
    pub fuse: FuseStatus,
    /// Plan 30 §M12: the hybrid logical clock inode times come from, and
    /// the stamps of other nodes' clocks it refused to follow.
    pub clock: ClockStatus,
    /// Plan 44: the daemon's log writer. Logging never blocks a daemon
    /// thread; what the log sink could not keep up with is counted here.
    pub log: LogStatus,
    /// Plan 40 §4.11: the directory listing path (cookies, the hint cache
    /// and the pins of open directories). Node-wide: every view of the node
    /// shares one cache.
    pub readdir: ReaddirStatus,
    /// Plan 30 §M7: the kernel cache invalidations this node writes.
    pub kernel_inval: KernelInvalStatus,
    /// Kept changes: not in the shared log, held on this node: see
    /// `kept-aside`.
    #[serde(default)]
    pub kept_aside: Option<KeptAsideStatus>,
    /// Set once this node may show old file contents. No restart clears it.
    #[serde(default)]
    pub old_contents: Option<OldContentsStatus>,
    /// Set while this node cannot get past a segment of its own that its journal does not
    /// match: what to tell the user.
    #[serde(default)]
    pub cannot_follow_log: Option<String>,
}

/// What the node's kernel cache invalidator did since start.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct KernelInvalStatus {
    /// Notifications written to the views.
    pub sent: u64,
    /// Decision rounds that left a notification waiting for a request in
    /// flight on its inode.
    pub deferred: u64,
    /// Notifications dropped because a request stayed in flight on the inode
    /// past the bound (entries and attributes: the kernel's TTL covers them;
    /// pages: the frontend was told). Each can leave the kernel cache staler
    /// than the replica for up to a TTL (DESIGN invariant 1); non-zero is
    /// worth a look.
    pub dropped: u64,
}

/// The daemon's log writer (plan 44): one queue between every logging
/// thread and the log's sink (`daemon.log`, a container's pipe), drained by
/// a writer thread. A thread that logs never waits for the sink; when the
/// queue is full the incoming line is dropped and counted, and the log
/// itself says where lines are missing (a `log lines dropped` line).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct LogStatus {
    /// `queue` (the default for a daemon), or `sync`: the writer thread is
    /// not running, a slow log sink stalls the threads that log
    /// (`CONSTELLATION_LOG_QUEUE_BYTES=0`, for measurements only).
    pub mode: String,
    /// The queue's bound in bytes (0 in `sync` mode).
    pub limit_bytes: u64,
    /// Bytes waiting for the sink or in a write to it now, counted with
    /// their per-line overhead against `limit_bytes`. Near the limit: the
    /// sink is behind and lines are about to be, or are being, dropped.
    pub queued_bytes: u64,
    /// The most `queued_bytes` has been. A value near `limit_bytes` means
    /// the sink fell far behind at some point.
    pub queued_bytes_max: u64,
    /// Lines waiting for the sink or in a write to it now.
    pub queued_lines: u64,
    /// Lines the writer is done with (written, or failed: see
    /// `sink_errors`).
    pub written_lines: u64,
    /// Lines dropped because the queue was full. Nonzero: the log is
    /// missing lines (the ring `node.logs.tail` reads still has the recent
    /// ones), and the disk or pipe under the log stalled for longer than
    /// the queue holds. The daemon itself was not slowed.
    pub dropped_lines: u64,
    /// The bytes of those lines.
    pub dropped_bytes: u64,
    /// Separate runs of drops; each ends with one `log lines dropped` line
    /// in the log.
    pub drop_episodes: u64,
    /// The longest single write to the sink since the daemon started, in
    /// milliseconds. Seconds here mean the disk under the log stalled at
    /// some point, whether or not lines were dropped.
    pub longest_write_ms: u64,
    /// How long the write to the sink in progress has been running, in
    /// milliseconds; 0 when none is. Growing without end: the sink is
    /// wedged.
    pub writing_for_ms: u64,
    /// Writes to the sink that failed (`ENOSPC`, `EIO`, a closed pipe);
    /// their lines are lost.
    pub sink_errors: u64,
    /// Lines the previous image had not written when it handed this daemon
    /// over (its log sink was stalled at the `exec`) and carried across in a
    /// memfd: this image wrote them first, in order. 0 normally.
    pub carried_at_previous_exec: u64,
    /// Lines the previous image could not carry (no memfd, or more than its
    /// queue's bound): counted in `dropped_lines`; 0 normally.
    pub lost_at_previous_exec: u64,
}

/// `node.logs.flush`: wait until every line logged before the call has been
/// written to the log's sink, up to `within_ms` (capped at 10 000).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct LogFlushParams {
    #[serde(default)]
    pub within_ms: u64,
}

/// `node.logs.flush`'s result.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct LogFlushReport {
    /// Every line logged before the call is in the sink.
    pub complete: bool,
    /// Lines still waiting when the call gave up.
    pub unwritten_lines: u64,
    /// The daemon's `log.dropped_lines` at that moment.
    pub dropped_lines: u64,
}

/// The clocks of this node: the hybrid logical clock every inode time comes
/// from (plan 30 §M12, `constellation_meta::hlc`), and the protocol clocks
/// every lease, grant and delegation window is measured on (plan 43 C7-H1,
/// `constellation_types::clock`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ClockStatus {
    /// The last stamp this node issued or observed (ns since the epoch);
    /// above the wall clock by at most the tolerance below.
    pub hlc_last_ns: i64,
    /// How far ahead of this node's wall clock another node's stamp may
    /// be and still be followed (`CONSTELLATION_HLC_SKEW_TOLERANCE_S`).
    pub skew_tolerance_s: i64,
    /// Stamps further ahead than that, not followed: a replayed record's
    /// (a sequencer's or delegate's clock) or a forwarded close's (any
    /// client's). Not zero: some node's clock is that far ahead (the
    /// daemon log's one warning names the stamp); fix its clock.
    pub rejected_stamps: u64,
    /// Plan 43 C7-H1: forward steps of this node's wall clock the protocol
    /// clock saw since the daemon started (an NTP or operator step, a VM
    /// restore). Counted, never acted on: the honour clock follows a
    /// forward step (a window a holder honours ends that much early) and
    /// the wait clock ignores it.
    pub steps_forward: u64,
    /// Backward steps: neither the honour nor the wait clock moves.
    pub steps_backward: u64,
    /// The sum of the steps' sizes (ms).
    pub stepped_ms_total: u64,
    /// The last step, signed (ms); 0 when none was seen.
    pub last_step_ms: i64,
    /// Plan 43 C7b: suspends of this host the protocol clock detected since
    /// the daemon started (the kernel's sleep accounting grew by more than a
    /// few ms between two readings). The honour clock adds a second for
    /// each: the kernel may count a suspend short by up to that (the x86
    /// RTC path). Counted at the first reading after the resume.
    pub suspends: u64,
    /// How far the honour clock runs ahead of the wall clock (ms): what
    /// forward steps and wall slewing added, and the rate budget (plan 43
    /// C7a: the honour clock runs fast by `rate_budget_ppm` of the uptime,
    /// 86 s a day at 1 000 ppm). Never negative.
    pub honour_ahead_ms: i64,
    /// How far the wait clock runs behind the wall clock (ms; negative if
    /// it is ahead): what steps and wall slewing left between them, and the
    /// rate budget (the wait clock runs slow by `rate_budget_ppm` of the
    /// uptime).
    pub wait_behind_ms: i64,
    /// Plan 43 C7a: the bound on this node's oscillator rate error the
    /// protocol clocks budget, in ppm: 1 000 on Linux, Android, macOS and
    /// iOS (an unslewed rate source), 2 000 elsewhere
    /// (`CONSTELLATION_CLOCK_RATE_BUDGET_PPM` overrides it, for testing).
    pub rate_budget_ppm: u32,
}

/// Plan 40 §4.11: what the listing path of this node has done, from
/// `Listing::stats` (`constellation_readdir_*`). A resume from a
/// remembered page is a hint hit; one that had to scan the directory is a
/// cold scan (a hint miss).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ReaddirStatus {
    /// Pages resumed from a remembered page: `O(page)` reads.
    pub hint_hits: u64,
    /// Pages resumed by scanning the directory from its start (a cookie no
    /// remembered page covers: a `seekdir`, an evicted hint, a restart).
    pub cold_scans: u64,
    /// Directory entries those scans read.
    pub cold_scan_entries: u64,
    /// Cold resumes whose cookie's name had been removed meanwhile: the
    /// `ENOENT` case (a `seekdir` back into a region the pin bounds gave
    /// up, or a handle that was never open here).
    pub lost_cookies: u64,
    /// Equal cookies of different names seen (two names of one 62-bit hash,
    /// or of a 31-bit one under `CONSTELLATION_READDIR_COOKIE_BITS=31`).
    pub cookie_collisions: u64,
    /// Bytes the ordinary hints hold (`CONSTELLATION_READDIR_HINT_BYTES`
    /// bounds it).
    pub hint_bytes: u64,
    /// Directory streams (`opendir` handles with a listing under way)
    /// open now.
    pub open_streams: u64,
    /// Directories with at least one stream open.
    pub pinned_dirs: u64,
    /// Bytes of pages pinned for open directories (bounded by
    /// `CONSTELLATION_READDIR_PIN_BYTES_PER_DIR` and
    /// `CONSTELLATION_READDIR_PIN_BYTES`).
    pub pinned_bytes: u64,
    /// Bytes of open streams' last pages kept past those bounds: the
    /// listing in progress is never given up for them.
    pub exempt_bytes: u64,
    /// Times a pin bound unpinned pages: only a `seekdir` back into that
    /// region can then meet a cold scan, or `ENOENT` if its name is gone.
    pub pin_overflows: u64,
}

/// Plan 38 §5's `fuse` section: what each FUSE mount's connection is
/// served over and what of the read path's fast lanes it uses, plus the
/// process-wide counters behind `constellation_fuse_*`.
///
/// `cache_verify` (`admit`/`always`, plan 38 §2.3), which decides whether
/// passthrough and zero-copy may be used at all, is node-wide and is
/// reported once, as [`CacheStatus::cache_verify`]; it is deliberately not
/// repeated here.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FuseStatus {
    /// One entry per mount with a FUSE session behind it, by mount id.
    pub mounts: Vec<FuseMountStatus>,
    /// Every transport fallback this process took, by (from, to, reason):
    /// `constellation_fuse_transport_fallbacks_total`. Process-wide, so
    /// it survives the unmount of the mount that took one.
    pub transport_fallbacks: Vec<FuseFallbackCount>,
    /// Reads served zero-copy by every session of this process
    /// (`constellation_fuse_zero_copy_reads_total`, plan 38 Z4b).
    pub zero_copy_reads_total: u64,
    /// Blocking lock requests (`F_SETLKW`, blocking `flock`) every ring
    /// session of this process served as non-blocking because their ring
    /// queue's lock-wait budget (`depth - 1` waiters) was spent — answered
    /// `ENOLCK` where the lock was contended
    /// (`constellation_fuse_lock_wait_downgrades_total`, plan 38 Z2c).
    pub lock_wait_downgrades_total: u64,
}

/// One mount of [`FuseStatus`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FuseMountStatus {
    /// The mount's id ([`MountInfo::id`]).
    pub id: u64,
    pub mountpoint: String,
    /// What the connection negotiated: `dev_fuse`, `uring` or `uring_zc`,
    /// fixed for the connection's life.
    pub transport: String,
    /// Ring entries per kernel queue; 0 on `dev_fuse` (no ring queues).
    pub uring_queue_depth: u32,
    pub passthrough: FusePassthroughStatus,
    /// Reads this mount served zero-copy: one `READ_FIXED` from a chunk
    /// file into the reader's pages (plan 38 Z4b; only on `uring_zc`).
    pub zero_copy_reads: u64,
    /// The transport fallback this mount's handshake took, if it took
    /// one (plan 38 §2.4: logged once, and visible here).
    pub last_fallback: Option<FuseFallback>,
    /// Blocking lock requests this mount's ring served as non-blocking
    /// (see [`FuseStatus::lock_wait_downgrades_total`]); always 0 on
    /// `dev_fuse`.
    pub lock_wait_downgrades: u64,
    /// Replies this mount's ring threads found queued with no wake-up and
    /// flushed only because their wait for the kernel is bounded (1 s): each
    /// one a lost wake-up that, before the bound, left its caller waiting in
    /// the kernel while the daemon had nothing in flight. Logged (at most
    /// once a minute per ring); always 0 on `dev_fuse`.
    pub ring_stranded_commits: u64,
    /// Ring entries this mount's userspace has held -- fetched from the
    /// kernel, not yet answered back -- for longer than the FUSE request
    /// stall threshold (`CONSTELLATION_FUSE_REQUEST_STALL_S`), blocking lock
    /// requests aside, as of the ring watchdog's last pass. Unlike
    /// `fuse_requests` this includes requests still queued for a worker,
    /// which the view has not been handed yet. Always 0 on `dev_fuse`.
    pub ring_entries_held_long: u64,
    /// Inodes the kernel holds at least one lookup of, as the session
    /// counts them (plan 40 R2: `constellation_fuse_kernel_refs`).
    pub kernel_refs: u64,
    /// `FORGET`s that gave back an inode's last lookup: the view was told
    /// the kernel let go of it.
    pub forgets_final: u64,
    /// `FORGET`s of some of an inode's lookups while the kernel still
    /// held it (a dentry revalidation that found another inode under the
    /// name): kept from the view, which would otherwise reap an unlinked
    /// file the kernel still references.
    pub forgets_partial: u64,
    /// `FORGET`s of inodes the session never counted. The root's are told
    /// to the view (where they do nothing); any other means a reply's
    /// count was lost, and the inode is kept from the view (logged).
    pub forgets_unknown: u64,
    /// `FORGET`s of more lookups than the session counted (a reply's count
    /// was lost): the inode is kept from the view (logged).
    pub forgets_underflow: u64,
    /// Orphans this mount's view keeps for the kernel's lookups of files
    /// it unlinked, until their `FORGET` (plan 40 D11; the view's
    /// `unlinked_refs`). Each holds an inode's data until the kernel lets
    /// go, so a count that only grows is a lookup the kernel never gives
    /// back.
    pub unlinked_refs: u64,
    /// `READDIRPLUS` as `FUSE_INIT` agreed it (plan 40 §4.1): `off`,
    /// `auto` or `always`; empty on a mount with no session. A resumed
    /// session reports its connection's, not the new image's knob.
    pub readdirplus: String,
    /// `READDIRPLUS` pages this mount answered.
    pub readdirplus_pages: u64,
    /// Entries those pages handed with attributes: each a kernel lookup
    /// reference, saving the `LOOKUP` of its name
    /// (`constellation_fuse_readdirplus_entries_total{kind="attr"}`).
    pub readdirplus_entries: u64,
    /// Entries handed name-only, the sum of `readdirplus_name_only_why`
    /// (`kind="name_only"`).
    pub readdirplus_name_only: u64,
    /// Name-only entries by why: `knob_off` (this image's
    /// `CONSTELLATION_FUSE_READDIRPLUS=off` on a connection that still asks
    /// for plus), `dots` (`.` and `..`), `view` (the view could not vouch
    /// for the attributes: a strict mount, or a change between the name
    /// batch and the attribute read), `watch_full` (the attribute
    /// reply-mark table is full: a pid-0 lister of a huge directory) and
    /// `held` (the kernel already holds the name's dentry, leading to the
    /// listed inode, from a lookup within its TTL: a listing right after
    /// the names were looked up).
    pub readdirplus_name_only_why: std::collections::BTreeMap<String, u64>,
    /// Plan 42: the Linux FUSE kernel-race workarounds' counters.
    pub kernel_cache: FuseKernelCacheStatus,
    /// Plan 42 §5.4: their settings, and what the kernel carries.
    pub kernel_workarounds: FuseKernelWorkarounds,
}

/// Plan 42 §5.4: one mount's kernel-race workarounds — each setting as
/// configured (`auto`, `on`/`off`, `zero`/`entry`) and whether it is in
/// effect now — and the kernel's verdict on each fix.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FuseKernelWorkarounds {
    /// `CONSTELLATION_FUSE_KEEP_CACHE` (W1).
    pub keep_cache: String,
    /// `CONSTELLATION_FUSE_WRITE_REPAIR` (W2), and whether it repairs.
    pub write_repair: String,
    pub write_repair_on: bool,
    /// `CONSTELLATION_FUSE_DIR_ATTR_TTL` (W3a), and whether directories'
    /// attributes get no kernel lifetime.
    pub dir_attr_ttl: String,
    pub dir_attr_ttl_zero: bool,
    /// `CONSTELLATION_FUSE_DIR_CHANGE_NOTIFY` (W3b), and whether it writes.
    pub dir_change_notify: String,
    pub dir_change_notify_on: bool,
    /// Whether the changed directories' notices are written: off on a
    /// kernel with 0003, while the moved inodes' stay on (F16), so
    /// `dir_change_notify_on` can be true with this false.
    pub dir_change_notify_dirs_on: bool,
    /// By fix (`write_through_writeback`, `attrs_valid_after_store`,
    /// `dir_change_bumps_version`).
    pub verdicts: std::collections::BTreeMap<String, FuseKernelVerdict>,
}

/// Whether the kernel carries one fix, and how that was decided.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FuseKernelVerdict {
    /// `fixed`, `not_fixed` or `unknown`.
    pub verdict: String,
    /// `probe`, `table` or `override`.
    pub source: String,
}

/// Plan 42 §5.7: what one mount's kernel-race workarounds did.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FuseKernelCacheStatus {
    /// Opens answered `FOPEN_KEEP_CACHE`: the kernel kept the file's
    /// pages, known current (W1).
    pub keep_cache_opens: u64,
    /// Opens that dropped the pages, by reason: `no_stamp` (the engine
    /// answered none: strict, invalidation off, not a regular file, a
    /// notification on its way), `stamp_changed`, `suspect` (a mark below),
    /// `no_entry` (nothing known of the inode's pages), `trunc` (a
    /// truncating create), `off` (`CONSTELLATION_FUSE_KEEP_CACHE=off`),
    /// `drop_in_flight` (an earlier open's drop not known complete),
    /// `passthrough`.
    pub dropping_opens: std::collections::BTreeMap<String, u64>,
    /// Marks that a file's pages may be stale, by mark: `s1` (a data
    /// invalidation written), `s2` (one not delivered), `s3` (a write
    /// answered with an error or a short count), `s4` (a direct-I/O open),
    /// `s5` (the write-race bookkeeping could not rule a stale page out).
    pub suspect_marks: std::collections::BTreeMap<String, u64>,
    /// Writes whose reply waited for a write-race repair (W2), and the
    /// pages those repairs invalidated.
    pub repairs: u64,
    pub repair_pages: u64,
    /// Repairs that came after their write had been answered at the
    /// bound, or could not be made (the handover gate was closed): each
    /// marks the file `s5`. Nonzero on a kernel without the race-1 fix
    /// means a notification blocked on the writer's own folio; with the
    /// fix, a forced `CONSTELLATION_FUSE_WRITE_REPAIR=on`.
    pub repairs_late: u64,
    /// Repairs whose write was answered early because the repair blocked
    /// on the write's own last page with nothing else of the file in
    /// flight (the page the writer keeps locked until its reply, which no
    /// read can have made stale); marked `s5` all the same.
    pub repairs_released: u64,
    /// How long repaired writes' replies waited, in all and at most (ms).
    pub repair_wait_ms: u64,
    pub repair_wait_max_ms: u64,
    /// Write claims with an ambiguous hit (a read since the last claim with
    /// no drop known): marked `s5` instead of repaired.
    pub ambiguous_writes: u64,
    /// Claims while another write-through write of the file was pending
    /// (not expected; logged once).
    pub concurrent_writes: u64,
    /// Attribute-only notifications written for changed directories and
    /// moved inodes (W3b).
    pub dir_attr_notices: u64,
    /// Changed inodes the narrowed W3b trigger found no reply in flight
    /// for, so wrote no notice for (plan 42 F21).
    pub dir_attr_notices_skipped: u64,
}

/// Passthrough opens on one mount (plan 38 §3(c)): the kernel reading a
/// single-chunk file's cached chunk directly.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FusePassthroughStatus {
    /// Eligible opens are offered a backing file.
    pub enabled: bool,
    /// Opens currently backed by a chunk file
    /// (`constellation_fuse_passthrough_opens`).
    pub opens: u64,
    /// Why `enabled` is false; `None` when it is true: `writable_mount`
    /// (the default for a writable mount: only read-only mounts use it
    /// unless `CONSTELLATION_FUSE_PASSTHROUGH=1`), `disabled`,
    /// `cache_verify_always`, `no_cap_sys_admin`, `kernel`, `backing_open`
    /// (the kernel refused the session's probe registration: a user
    /// namespace, a cache on overlayfs) or `platform` (plan 38 Z3b).
    pub unavailable_reason: Option<String>,
    /// Read-write opens refused (`ETXTBSY`) because the file was open in
    /// passthrough mode (plan 38 §3(c), Z3b).
    pub refused_opens: u64,
    /// Opens answered with a backing file since the session started (a
    /// lane can tell from it that passthrough actually served something).
    pub opens_total: u64,
}

/// One transport downgrade (plan 38 §2.4).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FuseFallback {
    /// What was asked for (`uring`).
    pub from: String,
    /// What the connection got (`dev_fuse`).
    pub to: String,
    /// The rung that refused, a fixed name: `no_io_uring_feature`,
    /// `kernel_not_offered`, `handover_capable`, `ring_setup_failed`.
    pub reason: String,
    /// What refused, as precisely as the daemon knows.
    pub detail: String,
    /// When the handshake recorded it, Unix milliseconds.
    pub at_unix_ms: u64,
}

/// One (from, to, reason) of [`FuseStatus::transport_fallbacks`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FuseFallbackCount {
    pub from: String,
    pub to: String,
    pub reason: String,
    pub count: u64,
}

/// Every frontend op counted so far, per (frontend, view, transport, op):
/// the numbers behind
/// `constellation_vfs_ops_total{frontend,view,op,outcome,transport}` and the
/// `constellation_vfs_op_seconds{frontend,view,op,transport}` histogram. Only series
/// with something counted are present; `view` is the allowlisted metric
/// label of a view (plan 31 §9.10), never its full label map.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct VfsOpsStatus {
    /// The histogram's bucket upper bounds, seconds, ascending; each
    /// series' last bucket is `+Inf`.
    pub bucket_bounds_s: Vec<f64>,
    pub series: Vec<VfsOpSeries>,
}

/// One (frontend, view, transport, op) of [`VfsOpsStatus`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct VfsOpSeries {
    pub frontend: String,
    /// The view's allowlisted metric label; absent for a view with none.
    pub view: Option<String>,
    /// Plan 38 §5: the kernel transport that carried the ops — `dev_fuse`,
    /// `uring` or `uring_zc` for the FUSE frontend, `n/a` for any other.
    pub transport: String,
    pub op: String,
    /// Ops per outcome: `ok`, or a `Code` name (`NotFound`, ...).
    pub outcomes: BTreeMap<String, u64>,
    /// Ops per latency bucket (not cumulative): one more than
    /// `bucket_bounds_s`, the last being `+Inf`.
    pub buckets: Vec<u64>,
    /// The latencies' sum, nanoseconds.
    pub sum_ns: u64,
}

/// Object-store requests by kind (one per call the daemon makes; a
/// request's own retries inside the S3 client are not counted again),
/// and by `<KIND> <area>`, the area being the key's first segment under
/// the filesystem prefix (`log`, `leases`, `nodes`, `chunks`, …).
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct S3RequestStatus {
    pub get: u64,
    pub head: u64,
    pub put: u64,
    pub list: u64,
    pub delete: u64,
    pub copy: u64,
    pub by_area: std::collections::BTreeMap<String, u64>,
    /// Requests that failed other than as an error of the request itself
    /// (see `last_answered_unix_ms`): a transport error or timeout after
    /// the client's own retries, a 5xx, a refusal.
    pub unanswered: u64,
    /// When S3 last answered a request (unix ms; 0: never) — a success,
    /// or an error of the request itself (not found, a failed
    /// precondition), which proves the path works as well.
    pub last_answered_unix_ms: i64,
    /// When a request last went unanswered (unix ms; 0: never), and why
    /// (a request its caller gave up before an answer counts).
    pub last_unanswered_unix_ms: i64,
    pub last_unanswered_error: Option<String>,
    /// Requests waiting on S3 now, and how long the oldest has waited.
    pub outstanding: u64,
    pub oldest_outstanding_ms: Option<u64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct AtimeStatus {
    /// "off", "relatime", or "lazy".
    pub mode: String,
    pub queued: u64,
    pub coalesced: u64,
    pub applied: u64,
    pub dropped_cap: u64,
    pub forward_ok: u64,
    pub forward_err: u64,
    pub local_only: u64,
    pub skew_clamped: u64,
}

/// Retention-pruning counters (plan 22), surfaced in `constellation
/// status`, on the web UI, and in `/metrics`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct PruneStatus {
    pub runs: u64,
    pub roots: u64,
    pub armed_roots: u64,
    pub unparseable_roots: u64,
    pub inert_roots: u64,
    pub entries_examined: u64,
    pub selected: u64,
    pub deleted: u64,
    pub bytes_deleted: u64,
    pub bytes_freed: u64,
    pub skipped_reverify: u64,
    pub skipped_forward_err: u64,
    pub skipped_hardlink: u64,
    pub skipped_repartition: u64,
    pub leases_acquired: u64,
    pub refused_lag: u64,
    pub last_run_unix_ms: u64,
    /// Last setxattr policy rejection: `(expression, byte_offset, message)`.
    pub last_parse_error: Option<(String, usize, String)>,
}

/// How long after a refused scheduler tick the silent-failure warning stays up.
pub const SNAPSCHED_REFUSAL_WARN_MS: u64 = 10 * 60 * 1000;

impl SnapSchedStatus {
    /// A tick was refused within [`SNAPSCHED_REFUSAL_WARN_MS`] of `now_unix_ms`
    /// (a standing refusal gate refuses every tick, so it keeps this true).
    pub fn refusing_recently(&self) -> bool {
        self.last_refused_unix_ms > 0
            && self.now_unix_ms.saturating_sub(self.last_refused_unix_ms)
                < SNAPSCHED_REFUSAL_WARN_MS
    }
}

/// Snapshot-schedule counters (plan 32 Step 9), surfaced in
/// `constellation status`, on the web UI, and in `/metrics`.
///
/// `unparseable_roots`, `capped_roots` above zero, or a recent refusal
/// (`refusing_recently`), mean snapshots are silently not being taken; `create_failed` climbing while
/// `expired` stays at zero is the healthy outage signature (expiry
/// anchors on the newest snapshot, so an outage freezes it).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapSchedStatus {
    /// Scheduler ticks run on this node.
    pub ticks: u64,
    /// This node holds the scheduler's singleton lease.
    pub leader: bool,
    /// Policy roots at the last tick, and of them the paused, the
    /// unparseable (skipped: nothing created, nothing expired) and the
    /// capped ones (too many live auto snapshots to create more).
    pub roots: u64,
    pub paused_roots: u64,
    pub unparseable_roots: u64,
    pub capped_roots: u64,
    /// Auto snapshots whose root carries no parseable policy any more:
    /// kept, never expired automatically.
    pub orphaned_snapshots: u64,
    pub created: u64,
    pub skipped_empty: u64,
    pub create_failed: u64,
    pub expired: u64,
    /// Expiry victims whose row changed before the delete (now held,
    /// gone, or re-owned), and so were not deleted.
    pub skipped_reverify: u64,
    /// Expiry victims kept by the grace window after a policy change.
    pub skipped_grace: u64,
    pub budget_expired: u64,
    pub budget_stale: u64,
    pub refused_lag: u64,
    pub refused_state: u64,
    /// When the scheduler last refused a tick (0 = never), and this node's
    /// clock when the status was read. `refused_*` are cumulative; the
    /// silent-failure warning keys on this being recent instead.
    pub last_refused_unix_ms: u64,
    pub now_unix_ms: u64,
    pub last_create_unix_ms: u64,
    /// When this node's scheduler last ticked (Unix ms; 0 = never), and how
    /// late against its schedule that tick and the latest of them woke
    /// (ms): a node whose runtime is held up ticks late or not at all.
    #[serde(default)]
    pub last_tick_unix_ms: u64,
    #[serde(default)]
    pub tick_late_ms: u64,
    #[serde(default)]
    pub tick_late_max_ms: u64,
    pub last_error: Option<String>,
    /// The last policy a setxattr refused: `(expression, byte_offset,
    /// message)`.
    pub last_parse_error: Option<(String, usize, String)>,
    /// The `_snapsched` lease epoch this node last took or renewed (0 =
    /// never). Two nodes reporting `leader` with the same epoch would be
    /// two leaders; a lower epoch is a predecessor that has not yet seen
    /// it was replaced.
    pub lease_epoch: u64,
    /// While `leader`: when the lease lapses by this node's last renewal
    /// (Unix ms; `leader` turns false at it, a stalled leader included);
    /// 0 otherwise.
    pub lease_until_unix_ms: u64,
}

/// Plan 32 Step 9's `SnapAcctStats`: the node-local space-accounting
/// index (advisory; never published, never consulted by GC).
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct SnapAcctStatus {
    /// `CONSTELLATION_SNAPACCT`: "auto", "on" or "off".
    pub mode: String,
    /// Whether the background task is keeping the index current now.
    pub maintaining: bool,
    /// The index does not match the snapshot rows (its first build, a
    /// pass cut short by its budget, or a stalled chain): queries answer
    /// "building", never partial numbers.
    pub building: bool,
    pub build_progress_pct: u64,
    /// Chunks held by at least one snapshot.
    pub indexed_chunks: u64,
    /// The index's on-disk tables.
    pub index_bytes: u64,
    /// The commit every number is "as of".
    pub as_of_seq: u64,
    /// The last live-tree refresh's duration.
    pub refresh_ms_last: u64,
    /// The last `--verify`'s mismatch count.
    pub verify_mismatches: u64,
    /// Chains the last pass could not apply (an operation failed twice);
    /// above zero, queries answer "building" until they can be.
    pub stalled_chains: u64,
    /// Live refreshes that found a newer commit this replica had not
    /// applied yet, and so kept the flags at the older one.
    pub refreshes_deferred: u64,
    /// Chunks whose live flags the next settled refresh reads again.
    pub live_rechecks: u64,
    /// A full recompute of the live flags is pending a settled moment:
    /// the space figures are an estimate until it runs.
    pub live_recheck_full: bool,
    pub passes: u64,
    pub errors: u64,
    pub last_error: Option<String>,
}

/// One marked prune root, for `constellation prune ls`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct PruneRootStatus {
    pub path: String,
    pub policy: String,
    pub armed: bool,
    pub valid: bool,
    /// A note when the policy is unparseable or inert.
    pub note: Option<String>,
}

/// Objects past the GC horizon that a round kept because deletion of their
/// class is switched off.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct GcWaiting {
    pub objects: u64,
    pub bytes: u64,
}

/// Bucket GC's deletion switch and, as of the last round this node ran,
/// what it keeps waiting.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct GcStatus {
    /// The operator's sentence; empty when no class is switched off.
    pub deletion: String,
    /// The classes GC deletes nothing of.
    pub switched_off: Vec<String>,
    /// `gc/condemned.json` was missing when this node last read it.
    pub condemned_pointer_lost: bool,
    /// Chunks of this node's unpublished files (open for writing, scratch)
    /// that neither its cache nor S3 has.
    pub unpublished_chunks_lost: u64,
    /// More of them that could not be checked in S3 at the last try.
    pub unpublished_chunks_unchecked: u64,
    /// When the counts were taken; 0 = this node has run no round.
    pub last_round_unix_ms: i64,
    pub chunks: GcWaiting,
    pub blobs: GcWaiting,
    /// Dead packs, partially dead ones and old bodies without an index;
    /// bytes are the dead bytes.
    pub packs: GcWaiting,
    /// Snapshot objects without a row.
    pub snapshot_objects: GcWaiting,
    /// Log segments past retention.
    pub log_segments: GcWaiting,
    /// Commits past retention.
    pub commits: GcWaiting,
    /// Pack indexes in the bucket, every one of which a mount reads.
    #[serde(default)]
    pub pack_indexes: u64,
    /// DELETEs and overwrites this process's object store refused; anything
    /// but 0 is a bug.
    #[serde(default)]
    pub refused_writes: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct QuotaStatus {
    /// `None` = unlimited.
    pub max_bytes: Option<u64>,
    pub used_bytes: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct PrefetchStatus {
    pub inflight: u64,
    pub queued: u64,
    pub streams: u64,
    pub window_bytes: u64,
    pub stalls: u64,
    pub gate_target: u32,
    pub scan_ahead_files: u64,
    pub scan_ahead_bytes: u64,
    /// Times a stream's queued readahead was cancelled because the reader
    /// stopped consuming it (DESIGN.md §7 "abandoned reader").
    pub abandoned: u64,
    /// Chunks dropped from queues by those cancellations — GETs saved from
    /// readers that never came back for them.
    pub abandoned_chunks: u64,
}

/// Plan 39: the `fsync` policy (`hard` by default; `soft` with
/// `--fsync-timeout`) and the waits it caused.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct FsyncStatus {
    /// `hard` (wait until durable) or `soft` (`--fsync-timeout`).
    pub mode: String,
    /// The soft timeout in ms (0: none).
    pub timeout_ms: u64,
    /// The cap the kernel's FUSE request timeout imposes, in ms (0: none).
    pub kernel_cap_ms: u64,
    /// `fsync`s waiting now after a failed attempt.
    pub waiting: u64,
    /// How long the oldest of them has waited, in ms (0: none).
    pub longest_wait_ms: u64,
    /// The longest any `fsync` has waited since the node started, in ms.
    pub max_wait_ms: u64,
    /// `fsync`s that retried at least once.
    pub waited: u64,
    /// Attempts retried after a transient failure.
    pub retries: u64,
    /// `fsync`s answered `EIO` because the soft timeout (or the kernel cap)
    /// elapsed.
    pub timeouts: u64,
    /// `fsync`s answered `EIO` for a failure waiting does not fix.
    pub permanent_errors: u64,
    /// `fsync`s answered `EINTR`.
    pub interrupted: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct WritebackStatus {
    pub mode: String,
    pub dirty_bytes: u64,
    /// `null`: it could not be read (`held.not_read` has the error).
    pub pending_uploads: Option<u64>,
    pub upload_concurrency: u32,
    pub remote_probe_enabled: bool,
    pub remote_probe_hit_rate: f64,
    pub existence_bloom_hits: u64,
    pub existence_chunk_ref_hits: u64,
    pub existence_misses: u64,
    pub existence_peer_hints: u64,
    /// Pending rows for chunks other nodes forwarded in a manifest while
    /// they were still uploading there (`--write-mode back` on a
    /// non-owner): what this node's ship waits for their reports on.
    /// `None`: they could not be read (`held.not_read` has the error).
    pub remote_chunks_awaited: Option<u64>,
    /// The oldest of them, in seconds (0: none; `None`: as above).
    pub remote_chunks_oldest_s: Option<u64>,
    /// EC2 finding 1: drains that handed their chunks to a peer because
    /// this node's own uploads made no progress (this node's S3 path
    /// was down), how many succeeded, and the chunks they covered.
    pub handoffs_sent: u64,
    pub handoffs_ok: u64,
    pub handoff_chunks: u64,
    /// Chunks this node fetched from a peer and uploaded for it.
    pub handoff_chunks_accepted: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct CoopStatus {
    pub peer_hits: u64,
    /// Soft negatives: every peer decline (busy, absent, recently
    /// removed); see `peer_false_positives` / `peer_stale_misses`.
    pub peer_misses: u64,
    /// Hard negatives: transport / hash failures against a peer.
    pub peer_errors: u64,
    pub s3_fetches: u64,
    /// Chunks fetched from another member of an open continuation epoch.
    pub epoch_member_fetches: u64,
    pub hedges_fired: u64,
    pub bytes_served_to_peers: u64,
    pub stale_digests_pruned: u64,
    pub digest_rebuilds: u64,
    pub digest_capacity_exceeded: bool,
    pub per_source: Vec<SourceStatus>,
    /// Plan 30 §M15: `exact` (mirrors + reconciliation) or `bloom`.
    pub digest_mode: String,
    /// Peer declined with `Absent` a chunk our digest said it held.
    pub peer_false_positives: u64,
    /// Peer had dropped the chunk within its recent-removal window.
    pub peer_stale_misses: u64,
    /// Readahead fetches dropped because their peer was too busy to ask
    /// (our request window full, or the holder's budget): they never go to S3
    /// for it. A prefetch the selector sends to S3 itself is not counted.
    pub prefetch_dropped: u64,
    /// Requests that gave up waiting for our own request window to a peer
    /// (hedges, epoch-member and handoff fetches): not a miss of the peer.
    pub peer_window_timeouts: u64,
    /// Chunk lanes: dials that failed, lanes dropped as dead (closed under a
    /// fetch, or silent to their probe), lanes closed idle, and fetches that
    /// fell back from a lane to the control connection.
    pub lane_dials_failed: u64,
    pub lane_dropped_dead: u64,
    pub lane_idle_closed: u64,
    pub lane_fallbacks_to_control: u64,
    /// Chunk requests that had to queue for a request slot to a peer, by
    /// class: a fetch with no S3 alternative, a demand read, readahead.
    pub peer_slot_waits_no_alternative: u64,
    pub peer_slot_waits_demand: u64,
    pub peer_slot_waits_prefetch: u64,
    /// Fetches of a chunk no mirror listed yet from the node that wrote
    /// the manifest naming it (a file another node just wrote): served,
    /// and declined (the fetch then went on to S3).
    pub fresh_hint_hits: u64,
    pub fresh_hint_misses: u64,
    /// Digest-plane traffic (summaries, deltas, rounds, or blooms).
    pub digest_bytes_sent: u64,
    pub digest_bytes_received: u64,
    pub digest_messages: u64,
    /// Microseconds spent building, applying and answering digests.
    pub digest_cpu_us: u64,
    pub reconcile_sessions: u64,
    pub reconcile_rounds: u64,
    pub reconcile_failures: u64,
    /// Plan 47 P3: repairs finished by replaying the owner's delta log,
    /// repairs that tried it and fell back to a session, wire bytes of
    /// replay requests and replies, and the bytes this node's own log
    /// holds for its peers.
    pub replay_hits: u64,
    pub replay_misses: u64,
    pub replay_bytes: u64,
    pub replay_log_bytes: u64,
    /// Part of `digest_cpu_us` spent on reconciliation rounds.
    pub reconcile_cpu_us: u64,
    /// Keys in this node's published servable set.
    pub local_set_entries: u64,
    /// Entries held about peers' caches (mirror keys or bloom inserts).
    pub peer_set_entries: u64,
    pub peer_set_bytes: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct SourceStatus {
    pub id: String,
    /// First-byte EWMA from successful transfers only.
    pub ttfb_ms_ewma: Option<f64>,
    /// Goodput EWMA from successful transfers only (per-stream body rate).
    pub goodput_mbps_ewma: Option<f64>,
    /// Aggregate path throughput across concurrent streams (wall-clock).
    /// Prefer this over `goodput_mbps_ewma` when displaying "S3 BW" to operators.
    pub aggregate_mbps_ewma: Option<f64>,
    /// Successful fetches (EWMA complementary to miss/err).
    pub hit_rate: f64,
    /// Soft negatives (declines). Previously folded into `err_rate`.
    pub miss_rate: f64,
    /// Hard negatives (transport/hash failures).
    pub err_rate: f64,
    /// Successful transfers contributing to lat/BW EWMAs.
    pub ok_samples: u64,
    pub transport_rtt_ms: Option<f64>,
    pub path: String,
}

/// Live continuation-epoch snapshot.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct EpochStatus {
    pub active: bool,
    pub epoch_id: Option<String>,
    pub members: Vec<u64>,
    /// Plan 30 §M10: `f` (the filesystem's `epoch_slack`).
    pub epoch_slack: u32,
    /// Plan 30 §M10: the node whose lease the current (or last) epoch
    /// carried.
    pub carrier: Option<u64>,
    /// Plan 30 §M10: this node's last issued heartbeat promise (unix ms;
    /// 0: none).
    pub promise_until_ms: i64,
    /// EC2 follow-up 3c: this node's S3 is failing while a live member's
    /// works — its own outage, not the bucket's: it proposes no epoch.
    pub own_s3_outage: bool,
    /// ADR-99: this node acked an epoch and does not know whether it was
    /// activated; it takes no lease over until one of these nodes, or all
    /// of them if the epoch's proposer was retired, has answered.
    pub waits_for: Vec<u64>,
    /// ADR-99: what an operator can do about it.
    pub unblock: Option<String>,
    /// ADR-99: why this node takes no part in epochs until it is restarted
    /// (a row of them could not be written).
    pub fault: Option<String>,
    /// S3 is back, but this epoch, which carries this node's lease, stays open. Read
    /// the status of each of its members: one with `writes_stopped` is the cause. It
    /// may not end by itself then; every node and its data folder must be kept.
    pub close_waits_for: Option<u64>,
    /// Why this node takes no write, e.g. a release in doubt until S3 is back, or an
    /// epoch that no node holds.
    pub writes_stopped: Option<String>,
    /// Proposals this node made (sent to its members).
    pub proposals: u64,
    /// Plan 30 §M10 counters (the core's): promises persisted and PUT;
    /// promise requests answered and refused; TTL-takeover promise checks
    /// run, takeovers refused for too few promises, flush re-claims
    /// exempt; activations that found this node's claim stale.
    pub promise_puts: u64,
    pub promise_requests_answered: u64,
    pub promise_requests_refused: u64,
    pub promise_checks: u64,
    pub takeovers_refused_promises: u64,
    pub promise_flush_exempt: u64,
    pub stale_claims: u64,
    /// Members keep following the hold owner's log stream during an
    /// epoch: journal transactions the hold owner streamed ahead, those
    /// this member installed, and this member's forwards the stream
    /// answered.
    pub streamed_ahead: u64,
    pub streamed_installed: u64,
    pub forwards_streamed: u64,
    /// Epoch hold transfers declined because the requester had not
    /// applied the holder's whole log.
    pub handoffs_behind: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct ReintegrationStatus {
    /// `null`: it could not be read (`held.not_read` has the error).
    pub stranded_records: Option<u64>,
    pub conflicts_materialized: u64,
    pub in_progress: bool,
}

/// Plan 46 M1.2 step 5 (c3-spec D3, §4.2): the takeover's re-ship of the
/// predecessor's sealed tail, one store transaction with the strand, since
/// start.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct ReshipStatus {
    /// Committed requester/subscriber entries the re-applied tail
    /// superseded.
    pub superseded: u64,
    /// Tail transactions journaled verbatim.
    pub tail_applied: u64,
    /// Tail transactions skipped because their rid already had an outcome
    /// here. Must stay 0.
    pub tail_rid_done: u64,
    /// This node's own appends of delegates' rows journaled again, behind the rows
    /// they followed.
    pub appends_moved: u64,
    /// Of those appends, the ones no backup had confirmed and that no longer applied:
    /// they went back to their stream, and its delegate sends them again.
    pub appends_returned: u64,
    /// Positions of a delegate's stream of which two copies had different rows. Must
    /// stay 0.
    pub stream_other_content: u64,
    /// Changes of this node that a takeover could not keep in order. Must stay 0.
    pub rows_left_ahead: u64,
    /// Tails read again by the tenure that had carried them over: left out. Must stay 0.
    pub tails_read_again: u64,
    /// Passes of a takeover gate held closed by a tail that does not apply
    /// (`TailDiverged`). Must stay 0; non-zero: the node holds the lease
    /// with its gate closed until an operator stops it (another claimant
    /// then fetches the tail) or abandons the group.
    pub tail_diverged: u64,
    /// Why this node's takeover stays shut now, so that it answers no change: the tail's
    /// epoch, its journal rows and what does not fit. Keep the state directory and stop
    /// the node, so that another one takes over. `null`: nothing.
    pub gate_shut: Option<String>,
    /// The longest one takeover's re-ship held the store's writer lock
    /// (ms).
    pub duration_ms_max: u64,
    /// The sync after a re-ship's commit failed (the re-ship stood).
    pub sync_failed: u64,
}

/// Files under `.constellation-conflict/` that hold what this node could not publish
/// into the file it was written to.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct ConflictCopiesStatus {
    /// Made since start.
    pub made: u64,
    /// The last 20 of them, the newest at the end.
    pub last: Vec<ConflictCopy>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct ConflictCopy {
    /// Its path in the file system.
    pub path: String,
}

/// Plan 30 §M3a: this node's speculation log (`constellation_meta::
/// store::spec`) — effects applied ahead of the durable log, and the
/// stranded ops being replayed by rid.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct SpeculationStatus {
    /// Outstanding shadows (accepted forwarded ops) and `Exists` hints not
    /// yet confirmed by the log. While non-zero this node does not publish
    /// commits. `null`, as `pending_replay` and `local`: it could not be read
    /// (`held.not_read` has the error).
    pub outstanding: Option<u64>,
    /// Changes that a takeover took back and that wait to run again.
    pub pending_replay: Option<u64>,
    /// Speculative entries rolled back because a later epoch stranded
    /// them, since start.
    pub rolled_back: u64,
    /// Stranded ops replayed by rid and accepted, since start.
    pub stranded_replayed: u64,
    /// Stranded ops whose replay was refused and materialized as a
    /// `.constellation-conflict/` copy, since start.
    pub replay_conflicts: u64,
    /// Plan 30 §M3b: this node's own journaled transactions captured as
    /// speculation and not yet shipped (a holder's unshipped journal).
    /// Unlike `outstanding`, these do not stop a publish: the publisher
    /// substitutes their before-images.
    pub local: Option<u64>,
    /// Plan 30 §M3b: this node's own unshipped transactions rolled back
    /// because it was deposed (and queued for replay by rid), since start.
    pub local_rolled_back: u64,
    /// Plan 30 §M3b: deposition recoveries run (rollback plus replay, and a
    /// rebuild from the log for the rows the rollback leaves), since start.
    pub depositions: u64,
    /// Plan 30 §M3b: epoch-marker segments this node shipped right after a
    /// takeover, since start.
    pub epoch_markers: u64,
    /// Plan 30 §M3b: this node holds the lease but its takeover gate has
    /// not completed (a marker or a local replay failed); new mutations are
    /// refused until a sync round completes it.
    pub gate_pending: bool,
    /// Plan 30 §M4: refused replays whose `.constellation-conflict/` copy
    /// could not be made yet (retried with backoff; later ops are not held
    /// up), and those failing for at least 10 s — a stall worth looking
    /// at (the node then also asks for the lease to make them locally).
    pub copies_pending: u64,
    pub copies_stalled: u64,
    /// Plan 46 M0.2 follow-up: refused entries of `repair drop-held` that
    /// wait for their request id to be settled through the sequencer in
    /// force before their conflict copy is made (no sequencer reachable, or
    /// its answer not in the log here yet; retried with backoff), and those
    /// waiting for at least 10 s.
    #[serde(default)]
    pub refused_settles_pending: u64,
    #[serde(default)]
    pub refused_settles_stalled: u64,
    /// Plan 43 C1-4: committed entries (answered or streamed as held by the
    /// group or the archive) rolled back and replayed, since start. Only an
    /// operator's `repair abandon` may raise it.
    pub committed_rolled_back: u64,
    /// Plan 43 C1-4: this node's committed unshipped transactions moved to a
    /// member copy instead of replayed, since start.
    pub member_copied: u64,
    /// Plan 43 C1-4: committed requester/subscriber entries a takeover's
    /// re-applied tail superseded, since start.
    pub committed_superseded: u64,
    /// Plan 43 C2: a delegate's uncommitted rows (their clients were never
    /// answered) dropped at the end of their generation instead of replayed,
    /// since start.
    pub deleg_dropped: u64,
    /// Changes given up at a takeover that no program had been told were saved, since
    /// start. The program that asked for one still waits for its answer: its node asks again.
    /// It can be too high: a change counted here may still turn up in the log, with a late
    /// upload of the node that had it first.
    pub archive_dropped: u64,
    /// Changes that are gone although a program had been told that they were saved, or may
    /// have been: a takeover took them back, and this node does not run them again. Such a
    /// change had been taken back once before and ran again here, and the lease ended before
    /// its upload. Counted only if this node itself takes the lease next, not if another
    /// node does: 0 does not prove that nothing was lost. Since start; the log names each
    /// one counted, with its paths.
    pub answered_lost: u64,
}

/// Plan 30 §M13: the S3 inbox — a non-holder's forwarded mutations
/// when it has no P2P path to the holder, and the holder's polling of
/// them. Requester-side counters (`submitted_*`, `resubmitted_ops`,
/// `unavailable`, `pending_ops`, `next_n`) and holder-side ones
/// (`executed_ops`, `refused_ops`, `deduped_ops`, `drained_*`, `polls`,
/// `poll_hits`, `gc_deleted`, `tracked_requesters`) are both reported by
/// every node; whichever role it plays moves.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct InboxStatus {
    pub enabled: bool,
    pub submitted_batches: u64,
    pub submitted_ops: u64,
    /// Ops re-submitted by rid: under a newer epoch because a takeover
    /// stranded their batch, or in a new batch because one they shared
    /// was withdrawn.
    pub resubmitted_ops: u64,
    /// Requester: batches this node withdrew (overwrote with a tombstone)
    /// before forwarding their op over P2P or holding it back.
    pub withdrawn_ops: u64,
    /// Holder: withdrawn batches its polls read and stepped past.
    pub tombstones_read: u64,
    /// Forwards the inbox could not take (no live holder to leave them
    /// with, S3 refused the batch, or the in-doubt deadline passed); they
    /// took the lease path.
    pub unavailable: u64,
    /// Submitted ops still waiting for their outcome in the log.
    pub pending_ops: u64,
    /// This node's next batch number under its current epoch.
    pub next_n: u64,
    pub executed_ops: u64,
    pub refused_ops: u64,
    /// Batch positions answered without executing (rid already had an
    /// outcome, or the position was below the watermark).
    pub deduped_ops: u64,
    pub drained_batches: u64,
    pub drained_ops: u64,
    pub polls: u64,
    pub poll_hits: u64,
    pub gc_deleted: u64,
    pub tracked_requesters: u64,
    /// The write-eligible roster this node's authority core last read
    /// (the registry, refreshed periodically and at a holder's inbox
    /// tenure start): who a holder polls with P2P off. A bench waits for
    /// it to name every node before timing.
    pub roster: Vec<u64>,
    /// Round-2 instrumentation, requester side: mean time from queueing
    /// an op to its batch being durable, from durable to its outcome
    /// applied from the log, and their sum.
    pub avg_queue_wait_ms: f64,
    pub avg_outcome_wait_ms: f64,
    pub avg_round_trip_ms: f64,
    /// Holder side: mean time from a batch's submission stamp to its
    /// poll hit (requester and holder clocks), and per-hit execute time.
    pub avg_pickup_ms: f64,
    pub avg_execute_ms: f64,
    /// Requester side: ops per batch, mean and maximum.
    pub avg_batch_ops: f64,
    pub largest_batch_ops: u64,
    /// Plan 30 M13 round 3b (the hybrid): whether this node's inbox
    /// demand is currently sustained enough that it is asking for the
    /// lease; how many times it started asking; the lease requests it
    /// sent for that; ops it forwarded through the inbox vs. ops it
    /// executed locally as holder.
    pub escalated: bool,
    pub escalations: u64,
    pub lease_requests: u64,
    /// EC2 finding 2: rounds in which this node, holding the lease,
    /// kept it from wanters across a P2P partition from the nodes using
    /// it.
    pub leases_kept_for_p2p_side: u64,
    pub inbox_ops: u64,
    pub local_ops: u64,
}

/// P2P fast-path state. Purely observational: the filesystem is correct
/// with `enabled: false` and every peer disconnected, just slower.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct P2pStatus {
    pub enabled: bool,
    /// This node's dialable address, as published to the registry.
    pub node_addr: Option<String>,
    /// Active relay policy: `disabled`, `default`, or a custom URL label.
    pub relay: String,
    /// Every P2P dial has timed out for longer than twice the dial
    /// timeout (`constellation_p2p_dial_stalled`): this node's endpoint
    /// is likely stuck, not its peers.
    pub dial_stalled: bool,
    pub peers: Vec<PeerStatus>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct PeerStatus {
    pub node_id: u64,
    pub connected: bool,
    pub rtt_ms: Option<u64>,
    /// Milliseconds since this peer was last observed live.
    pub last_seen_ms: Option<u64>,
    pub hostname: Option<String>,
    /// Peer binary version from the registry (`git describe` / package).
    pub version: Option<String>,
    pub pubkey: Option<String>,
    pub endpoint_id: Option<String>,
    pub addrs: Vec<String>,
    pub created_unix: Option<i64>,
    pub p2p_updated_unix: Option<i64>,
    pub ro: bool,
    /// Whether this peer is a member of the active continuation epoch.
    pub epoch_member: bool,
    /// Offline designations this peer currently holds (paths).
    pub designations: Vec<String>,
    /// Cooperative-cache source stats for this peer, when available.
    pub coop: Option<SourceStatus>,
    /// Synthetic S3 backend row (`node_id` 0). Always listed first among
    /// [`P2pStatus::peers`] so the UI can compare lat/BW/hit% with peers.
    pub s3: bool,
    /// Connectivity path: `direct`, `relay`, `unknown`, or empty for S3.
    pub path: String,
    /// Plan 30 §M4: every open QUIC path to this peer right now.
    pub paths: PeerPathsStatus,
    /// Whether the authority core sees this peer connected: the link it
    /// routes forwards and redirects on. It follows `connected` within
    /// one step of the driver (`startup-link-lag`).
    pub core_connected: bool,
    /// Whether this node hears the peer but gets no answer to its requests:
    /// the network between them may work in one direction only, and
    /// operations may fail.
    pub heard_unanswering: bool,
}

/// Plan 30 §M4: the open network paths of the pooled connection to one
/// peer (iroh 1.x on noq keeps several open at once: typically the relay
/// path and, once holepunching succeeds, a direct one).
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct PeerPathsStatus {
    /// Kind of the path application data currently uses: `direct`,
    /// `relay`, or empty when no connection is pooled.
    pub selected: String,
    /// Open direct (IP) paths.
    pub direct: u32,
    /// Open relay paths.
    pub relay: u32,
    /// More than one path is open, so a failure of the selected one can
    /// fail over without a new handshake.
    pub multipath: bool,
    /// Round-trip estimate of each open path, `kind:ms`, selected first.
    pub rtts: Vec<String>,
}

/// Plan 30 §M6: the session wait FUSE reads go through
/// (`constellation_meta::session`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct SessionStatus {
    /// `CONSTELLATION_SESSION_WAIT_MS` (0: disabled).
    pub budget_ms: u64,
    /// Reads checked, and how each ended: at once on the applied
    /// position, at once on covering speculation, after a wait, or
    /// degraded after the whole budget.
    pub reads: u64,
    pub fast: u64,
    pub covered: u64,
    pub waited: u64,
    pub timeouts: u64,
    /// Timeouts while M4 held-back rows existed (a held row stalls the
    /// shipped-through position).
    pub degraded_held: u64,
    /// Reads that waited for a queued replay of this node's own write.
    pub replay_blocked: u64,
    /// Waits by log2 milliseconds: `[0]` < 1 ms, `[i]` < 2^i ms.
    pub waits_ms: Vec<u64>,
    pub wait_ms_total: u64,
    /// Times the `observed` watermark rose (replies whose effects were
    /// not installed here).
    pub raised: u64,
    /// `CONSTELLATION_SESSION_WATERMARK_TTL_MS` (0: never dropped).
    pub watermark_ttl_ms: u64,
    /// Watermarks dropped after staying unreached for the TTL, and
    /// stream dependencies voided because the delegation table showed
    /// their generation ended before this incarnation (EC2 campaign 7
    /// B-2: either one left every read on the node degraded for good).
    pub abandoned: u64,
    pub voided_ended: u64,
}

/// Plan 30 §M8: `cto=strict` reads, read delegations and recalls.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct CtoStatus {
    /// This mount is `--cto strict`.
    pub strict: bool,
    /// This node, as sequencer, grants read delegations.
    pub grants_enabled: bool,
    // ---- reader side ----
    /// Strict opens, lookups and listings, and how each was answered: by
    /// this node as the sequencer, under a read delegation, after a
    /// ReadIndex round trip, by tailing S3 (no live sequencer, or no
    /// P2P), or degraded (no answer in the budget).
    pub strict_reads: u64,
    pub holder_local: u64,
    pub delegation_local: u64,
    pub read_index: u64,
    pub s3_tail: u64,
    pub degraded: u64,
    /// Strict reads refused `EIO` (Q-ABANDON-STALE-READ): this node's own
    /// non-stealable stream owns the keys, its read window ran out and the
    /// root did not answer within the budget.
    pub unserved: u64,
    /// ReadIndex round trip plus the wait for its position, total ms and
    /// log2 histogram (`[0]` < 1 ms, `[i]` < 2^i ms).
    pub read_index_ms_total: u64,
    pub read_index_ms: Vec<u64>,
    pub renewals: u64,
    pub delegations_installed: u64,
    /// Grants not installed because a recall overtook their reply.
    pub delegations_raced: u64,
    /// Delegations held right now, and recalls received.
    pub delegations_held: u64,
    pub recalled: u64,
    // ---- sequencer side ----
    pub read_index_served: u64,
    pub read_index_refused: u64,
    pub grants: u64,
    pub live_grants: u64,
    /// Recalls sent, acked, and outwaited (TTL + margin: the delegate was
    /// unreachable).
    pub recalls_sent: u64,
    pub recalls_acked: u64,
    pub recalls_expired: u64,
    /// Acknowledgements that waited for recalls, and the total wait (ms).
    pub recall_waits: u64,
    pub recall_wait_ms_total: u64,
    /// Forwarded replies answered `Held` (and, as requester, retried).
    pub held_replies: u64,
    pub held_retries: u64,
    /// This node's own FUSE writes that waited for recalls, and how long.
    pub fuse_writes_recalled: u64,
    pub fuse_recall_wait_ms_total: u64,
    /// Parked acknowledgements and recalls in flight right now.
    pub parked_acks: u64,
    pub recalls_in_flight: u64,
}

/// Plan 30 §M14: `--locks cluster` — lock grants leased from the
/// owning sequencer.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct LockStatus {
    /// `cluster` or `local`.
    pub mode: String,
    // ---- this node as a lock holder ----
    /// Grants this node holds now (cached across unlocks).
    pub grants_held: u64,
    /// Local lock requests, answered under a held grant, refused by
    /// another local owner, granted by the sequencer, refused
    /// (`EAGAIN`), or unavailable (`ENOLCK`).
    pub requests: u64,
    pub local_hits: u64,
    pub local_conflicts: u64,
    pub granted: u64,
    pub would_block: u64,
    pub unavailable: u64,
    /// Grant round trips: total ms and log2 histogram (`[0]` < 1 ms).
    pub grant_ms_total: u64,
    pub grant_ms: Vec<u64>,
    pub renewals: u64,
    /// Grants the sequencer no longer knew (I/O under them is fenced).
    pub lost: u64,
    /// Recalls received (and how many found local locks), releases sent.
    pub recalled: u64,
    pub recalled_busy: u64,
    pub released: u64,
    /// I/O refused with `EIO` under a lapsed grant.
    pub fenced_io: u64,
    /// Lock owners fenced on this node (their grant lapsed under their
    /// local lock), and the ops of theirs refused with `EIO` for it, on
    /// any file.
    pub owners_fenced: u64,
    pub owner_fenced_ops: u64,
    /// Recalled grants given up before their first local lock (the
    /// requester gave up, or the first-use budget ran out).
    pub first_use_abandoned: u64,
    /// The lock owners fenced on this node now, with when each was fenced
    /// (this node's clock, unix ms): what a harness compares with when
    /// another node got the lock.
    pub fenced_owners: Vec<FencedOwnerStatus>,
    /// The bounded clock-skew margin the lease and lock machinery assume
    /// (ms): a grant's holder honours it `margin` less than its owner
    /// records it, and a fence that came `2 × margin` before another
    /// node's grant came first.
    pub margin_ms: u64,
    /// The grants this node holds now, `[minter, seq]` each (a harness
    /// matches them with the executors' log of tagged operations).
    pub held_grants: Vec<(u64, u64)>,
    /// Plan 30 §M14 phase 2 (the fencing token): mutations issued here
    /// tagged with their owner's grants, and recalled grants whose
    /// release waited for such a mutation to be answered.
    pub tagged_ops: u64,
    pub release_waits: u64,
    /// A new local lock that waited for what an earlier turn under the
    /// same grant counts as done (a close still publishing the file, or a
    /// mutation in doubt inside its window) before it was taken.
    pub predecessor_waits: u64,
    /// Owner side: grant and renewal answers that waited for the restart
    /// horizon's durable write (run off the authority core), and those
    /// writes.
    pub horizon_held: u64,
    pub horizon_writes: u64,
    /// Lock requests that waited for this replica to reach their grant's
    /// position, how long those waits took in all, and the waits longer than
    /// the session budget (the request went on waiting).
    pub grants_waited: u64,
    pub grant_wait_ms_total: u64,
    pub grants_degraded: u64,
    /// Lock requests refused (`ENOLCK`, `EAGAIN` for a non-blocking one)
    /// because this node could not make its copy of the file current in time:
    /// the replica did not reach the grant's position, or the kernel did not
    /// drop the file's pages. Logged at WARN too.
    pub grants_not_ready: u64,
    /// The nodes whose changes the last of those requests still waits for: this
    /// node has not got them yet, and the lock's previous holders may have seen
    /// them. Only nodes that hold directories also while they are away. Empty once
    /// this node has the changes.
    #[serde(default)]
    pub awaited_holders: Vec<AwaitedHolder>,
    /// Plan 43 F-b: non-blocking requests that waited for an owner that
    /// could not grant yet (a grace after a takeover or a restart, the
    /// tenure's floor, a barrier, a delegate's short authority) instead of
    /// failing `EAGAIN`, the milliseconds those waits took in all, and the
    /// ones that gave up with `EAGAIN` after `lock_owner_wait_max_ms` (a
    /// load campaign expects none).
    pub grace_waits: u64,
    pub grace_wait_ms_total: u64,
    pub grace_wait_gave_up: u64,
    /// Waits refused at their start and answered `EAGAIN` as before F-b:
    /// the ring queue's lock-wait budget was spent, or no `lock-wait`
    /// thread could be started (a campaign expects none).
    pub grace_wait_refused_ring: u64,
    pub grace_wait_refused_pool: u64,
    // ---- this node as a sequencer ----
    /// Live grants in this node's table.
    pub grants_table: u64,
    pub grants_made: u64,
    pub recalls_sent: u64,
    pub recalls_released: u64,
    pub recalls_expired: u64,
    pub reclaimed: u64,
    pub waiters_parked: u64,
    /// Held requests this owner answered "wait, re-send in `retry_ms`" (the
    /// hold's end): a parked waiter has then been told its re-send time.
    pub waiting_replies: u64,
    pub grace_refusals: u64,
    /// Plan 43 F-b, as the owner: non-blocking requests answered "wait"
    /// for a grace, and for a tenure floor, a barrier or a delegate's
    /// short authority; grace ends that served parked waiters.
    pub grace_wait_answers: u64,
    pub not_yet_answers: u64,
    /// ... and for an owner that may not grant at all yet (no fresh S3
    /// liveness, a lease not marked as granting), which answered `Busy`
    /// before.
    pub stale_owner_answers: u64,
    /// Non-blocking requests of this node told to wait because their
    /// owner could not be reached (a failover in progress: `ENOLCK`
    /// before).
    pub unreachable_owner_waits: u64,
    /// Lease reads made for lock requests that need to know who holds the
    /// root (a stale or unreachable owner, an unknown one), and the
    /// requests that shared one in flight or the result of one answered a
    /// moment before: with hundreds of requests waiting for a dead owner,
    /// the first stays near one a quarter second.
    pub holder_reads: u64,
    pub holder_reads_shared: u64,
    pub holder_reads_cached: u64,
    /// Grants of a delegate's recall answer that an earlier copy of it had
    /// handed back already, dropped (the root installs each once).
    pub recall_answer_duplicates: u64,
    /// Lock answers that grant and extend nothing and went ahead of a held
    /// answer to the same peer, and answers that waited for the order of
    /// the answers to their peer alone.
    pub answers_order_bypassed: u64,
    pub answers_order_held: u64,
    pub grace_end_serves: u64,
    /// Plan 43 "ask again": waiters whose turn came with a request too
    /// old for a pushed grant to reach them before its first renewal was
    /// due, which this owner asked to send another; those that did not
    /// within two request cycles and were passed over until their next
    /// request; requests refused for a turn held for an asked waiter
    /// (parked, or `EAGAIN`); and, as a requester, asks answered by a
    /// re-sent request.
    pub asked_again: u64,
    pub ask_again_passed_over: u64,
    pub reserved_waits: u64,
    pub asks_answered: u64,
    /// Ask again, the node's side: ops woken by a grant installed for
    /// another op of the node on the inode, and `LockCancel`s sent for the
    /// waiters they and ghost waiters left; the owner's: waiters dropped by
    /// one.
    pub covered_woken: u64,
    pub cancels_sent: u64,
    pub cancelled: u64,
    /// Plan 30 §M14 phase 2: tagged mutations this node refused as their
    /// executor because a grant they named was no longer live (`EIO` to
    /// their issuer; nothing journaled).
    pub token_rejections: u64,
    /// F1: of those, the ones only the check under the store's writer
    /// lock refused (the op had passed the check before it waited for
    /// the lock).
    pub token_rejections_at_write: u64,
    /// F1: positions this node reported as covering what it executed (a
    /// grant's floor, an outwait's cut, a delegate's stream head) that
    /// first waited for a tagged write still in its transaction, under a
    /// grant ended here or whose token's window was over.
    pub settle_waits: u64,
    /// F1: recalled grants this node left to their owner's outwait
    /// instead of releasing them (a mutation tagged with them ended in
    /// doubt and was not resolved yet).
    pub doubt_lapses: u64,
    /// ADR-92: whole-file kernel launders delivered (a lock release's or a quarantine clear's).
    pub kernel_launders: u64,
    /// ADR-92: launders not delivered.
    pub kernel_launder_failed: u64,
    /// ADR-92: quarantines set (a grant ended without its release, a release whose launder was not delivered, a handover).
    pub kq_set: u64,
    /// ADR-92: quarantines cleared by a delivered whole-file invalidation.
    pub kq_cleared: u64,
    /// ADR-92: page writebacks of a quarantined file refused (`EIO`).
    pub writeback_refused: u64,
    /// ADR-92: of those, the ones of a node holding a grant on the file.
    pub kq_holder_refusals: u64,
    /// ADR-92: writebacks discarded because the quarantine changed while they were staged.
    pub kq_race_discards: u64,
    /// ADR-92: releases whose launder was redone after a local turn began.
    pub release_relaunders: u64,
    /// ADR-92: releases ended with their launder not delivered (published under the grant, file quarantined).
    pub release_unlaundered: u64,
    /// Plan 43 C7-F F-c, node side: grants whose window ended while they
    /// pinned local locks or writes (the I/O they fence waited instead of
    /// failing), and how those parks ended: renewed late by the owner
    /// (`resumed`: nothing was lost), refused (`refused`: `EIO`, as
    /// before), or past `lock_owner_wait_max_ms` with no answer
    /// (`gave_up`). The longest park (ms), and the ops that waited for one
    /// (`parked_ops`; `interrupted`: ended by their caller's signal,
    /// `EINTR`; `refused_ring`/`refused_pool`: could not be held, `EIO`).
    pub lapse_parks: u64,
    pub lapse_parks_resumed: u64,
    pub lapse_parks_refused: u64,
    pub lapse_park_gave_up: u64,
    pub lapse_park_ms_max: u64,
    pub lapse_parked_ops: u64,
    pub lapse_park_interrupted: u64,
    pub lapse_park_refused_ring: u64,
    pub lapse_park_refused_pool: u64,
    /// Plan 43 C7-F lock-wait follow-ups: ops that found a lapsing grant
    /// at a fence after their park gate had let them pass, and the ones
    /// handed to the wait pool then; the ones that waited on their own
    /// thread (and for how long, in all); those ended by their caller's
    /// signal; those refused the wait because the thread is a ring's
    /// (`EIO`; a campaign expects none).
    pub lapse_late_parks: u64,
    pub lapse_inline_waits: u64,
    pub lapse_inline_wait_ms_total: u64,
    pub lapse_inline_interrupted: u64,
    pub lapse_inline_refused_thread: u64,
    /// Plan 43 C7-F F-c, owner side: late renewals admitted (a settled
    /// record or its lapsed memory proved no conflicting grant was issued
    /// since) and refused.
    pub late_admitted: u64,
    pub late_refused: u64,
    /// Plan 43 C7-F F-c: the old root's final lock mirrors sent, and as a
    /// successor, the fast takeovers whose mirror was the final one of the
    /// lease replaced (its records installed settled) and those whose
    /// final mirror named another lease.
    pub mirror_final_sent: u64,
    pub mirror_final_installed: u64,
    pub mirror_final_mismatch: u64,
    /// Waiters re-parked at their old queue position after a grant to
    /// them went unused, and releases that named a grant id this owner
    /// had replaced (both ended a grant that was otherwise outwaited).
    pub requeued_in_place: u64,
    pub released_superseded: u64,
    /// Peers this owner took for unreachable (a recall undeliverable, or
    /// pushed grants unused twice in a row; granted only over their own
    /// requests until one acknowledges a recall), and waiters of theirs
    /// passed over meanwhile (silent past a short wait for their next
    /// request).
    pub peers_unreachable: u64,
    pub unreachable_passed_over: u64,
    /// Waiters dropped because their node asked again under a new
    /// incarnation, and requests from an older incarnation than one
    /// already seen (answered, not served).
    pub incarnation_waiters_dropped: u64,
    pub stale_incarnation_requests: u64,
    /// Right now: requests in flight, parked waiters, recalls in flight.
    pub requests_in_flight: u64,
    pub waiters: u64,
    pub recalls_in_flight: u64,
    /// Grants a delegation move installed here carrying what was left of
    /// their record instead of a restamp (every moved grant does).
    pub moved_carried: u64,
    /// Plan 41: the renewal lane beside the authority core.
    #[serde(default)]
    pub lane: LockLaneStatus,
}

/// Plan 41 L3/L4: the lock renewal lane (`LockStatus::lane`). It renews
/// this node's own grants and the ones it holds at an owner from the
/// certificate its authority core publishes, while the core is busy or
/// stuck (a metadata write behind a slow journal write).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct LockLaneStatus {
    /// The lane runs (`CONSTELLATION_LOCK_LANE`, default on).
    pub enabled: bool,
    /// This node's own grants it extended at its own owner table.
    pub own_renewals: u64,
    /// Renewals of held grants it sent to their owner, and the granted ones
    /// it applied (the answer's `Ok`; `late_ok` after it had given up on
    /// the request).
    pub remote_sent: u64,
    pub remote_ok: u64,
    pub late_ok: u64,
    /// Due renewals it left to the core (no owner known), and ones it did
    /// not send because the driver had been stuck past
    /// `CONSTELLATION_LOCK_LANE_MAX_STALL_MS`.
    pub deferred: u64,
    pub stall_stops: u64,
    /// Ticks that found grants held, those of them at which the core was
    /// stuck in a step, and due own grants the core's certificate did not
    /// cover.
    pub ticks: u64,
    pub stuck_ticks: u64,
    pub uncovered: u64,
    /// The longest the core had been stuck at a tick (ms).
    pub max_stuck_ms: u64,
    /// Requests waiting for an answer now.
    pub in_flight: u64,
    /// Plan 41 D3: reads of the lease object the lane asked for, for the own
    /// grants of a tenure that can be taken over early whose core was stuck
    /// (at most one per `backup_takeover_ms`).
    #[serde(default)]
    pub probes: u64,
    /// Plan 41 item 7: due remote renewals left for a later look because
    /// the lane's last request to their owner was still out (one request
    /// in flight per owner), and the times the lane's thread woke (it
    /// sleeps until the next renewal point, and with no grant held until a
    /// grant is installed).
    #[serde(default)]
    pub owner_busy: u64,
    #[serde(default)]
    pub wakes: u64,
}

/// A node whose changes a lock waits for (`LockStatus::awaited_holders`). While
/// that node runs they come by themselves; if they don't, look at its connection
/// to the store and at this node's. If it is off, start it with its data
/// directory. Only if it is gone for good: `constellation repair abandon --node N`,
/// which gives up for good what it had not uploaded.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AwaitedHolder {
    pub node: u64,
    /// This node has a connection to it now: it runs.
    pub connected: bool,
    /// The directories it holds.
    pub dirs: Vec<String>,
}

/// One lock owner fenced on this node (`LockStatus::fenced_owners`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FencedOwnerStatus {
    /// The kernel's lock owner id.
    pub owner: u64,
    /// The process that took the lock (0: unknown).
    pub pid: u32,
    /// When it was fenced (unix ms, this node's clock).
    pub since_ms: i64,
    /// The grant whose end fenced it, `[minter, seq]`, when known: every
    /// op the owner issued under that lock carried it as its fencing
    /// token (an executor logs each one it lets through, target
    /// `constellation::token_exec`).
    pub grant: Option<(u64, u64)>,
}

/// EC2 campaign 8 A-1: this node's own S3 path. While it is stalled (no
/// S3 request of this node completed for `CONSTELLATION_S3_STALL_MS`,
/// default 6 s, while one of them waited that long) client ops keep forwarding over P2P rather than waiting
/// on a lease acquisition that needs S3, and one not answered within
/// `CONSTELLATION_S3_LESS_OP_DEADLINE_MS` (default 20 s) fails with `EIO`
/// (in doubt) — unless the peers report that none of them reaches S3
/// either (a bucket outage, served by the continuation epoch).
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct OwnS3Status {
    pub stalled: bool,
    /// While stalled: some live peer reaches S3 (`true`), none does
    /// (`false`), or nobody answered (`null`).
    pub peers_reach_s3: Option<bool>,
    /// How long the stall has lasted, as far as the core knows.
    pub stalled_for_ms: Option<u64>,
    /// Forward retries past the ordinary budget, made instead of the
    /// lease path.
    pub retries: u64,
    /// Ops on the lease path forwarded again.
    pub forwards: u64,
    /// Ops that failed at the bound.
    pub deadlines: u64,
    /// Forwards this node answered `Held` while re-adopting the lease a
    /// previous incarnation of it left behind.
    pub readopted_for_forward: u64,
    /// Ticks of the own-S3 watch that came 3 s or more late: the daemon
    /// itself was held up (finding 14), which is not counted as S3's.
    pub late_ticks: u64,
}

/// Plan 30 §M7: the direct log stream.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct LogStreamStatus {
    /// `CONSTELLATION_LOG_STREAMS` (and P2P) on.
    pub enabled: bool,
    /// The holder this node is subscribed to (0: none), whether a frame
    /// has arrived on the subscription, and segments waiting in its
    /// reorder buffer for a sequence S3 must supply.
    pub upstream: u64,
    pub live: bool,
    pub buffered: u64,
    /// Segments applied from the stream (no S3 GET), and rounds that
    /// skipped their S3 tail because the stream covered it.
    pub applied: u64,
    pub tail_skips: u64,
    /// Subscriptions made, and how they ended: refused (not the holder),
    /// ended by the holder (it let the lease go), a frame gap, lost at the
    /// transport, silent past the timeout, or a full reorder buffer.
    pub subscribes: u64,
    pub refused: u64,
    pub ended: u64,
    pub gaps: u64,
    pub lost: u64,
    pub timeouts: u64,
    pub overflows: u64,
    pub duplicates: u64,
    /// As the holder: subscribers served now, subscriptions accepted and
    /// declined, frames sent, and subscribers dropped for falling behind
    /// (their bounded buffer overflowed) or going away.
    pub serving: u64,
    pub served: u64,
    pub declined: u64,
    pub frames_sent: u64,
    pub subscribers_dropped: u64,
    /// ADR-88 (stamps before the first forward): stamps this node kept from
    /// a log frame's own stamp, from a carrier sent to it (a subscription, a
    /// delegate's renewal or stream batch, a backup's acknowledgement), and
    /// from a frame's relayed list; and, as the holder, stamps it relayed.
    pub stamps_from_frames: u64,
    pub stamps_from_carriers: u64,
    pub stamps_relayed_in: u64,
    pub stamps_relayed_out: u64,
}

/// A delegation whose end, or whose release of directories, waits to reach the log
/// (`HeldStatus::waiting_ends`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct WaitingEndStatus {
    /// The delegation's generation, as `delegations` shows it.
    pub gen: String,
    /// The node that held it.
    pub node: u64,
    /// The directories that this takes from it.
    pub dirs: Vec<HeldFileStatus>,
    /// The files whose chunks it waits for.
    pub files: Vec<HeldFileStatus>,
    /// The nodes that said they still have to upload chunks of these files. Empty:
    /// none is known, and it is normally `node` (unless `uploaders_error`).
    pub uploaders: Vec<u64>,
    /// Why `uploaders` could not be read; it is empty then.
    #[serde(default)]
    pub uploaders_error: Option<String>,
    /// For how long it has waited here.
    pub age_s: u64,
}

/// A file or directory of a [`WaitingEndStatus`].
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct HeldFileStatus {
    pub ino: u64,
    /// If it has one.
    pub path: Option<String>,
}

/// Inbox ops of `node` (`HeldStatus::behind_inbox`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct BehindInboxStatus {
    pub node: u64,
    /// How many of `transactions` and `deferred` nothing else keeps back.
    pub transactions: u64,
}

/// Plan 30 §M4: records held back behind unrecoverable pending chunks.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct HeldStatus {
    /// Open write sessions (and flushes in flight) naming a lost chunk that
    /// `repair drop-held` could not discard, since start: the file's
    /// operation lock was busy, or a flush had the session detached. Their
    /// chunks stay held (nothing is lost; the manifest they commit is held
    /// as a seed): run the drop again.
    #[serde(default)]
    pub drop_sessions_deferred: u64,
    /// The metadata publish waits for a `repair drop-held` whose record has
    /// not shipped yet: until it does, no new commit is made.
    #[serde(default)]
    pub publish_waits_drop: bool,
    /// This node does not know everything the log said of requests before its
    /// position (it started from a commit of an older version), and its
    /// commits say so.
    #[serde(default)]
    pub log_facts_unknown: bool,
    /// Rows of what the log said that this node cannot decode. The commits go
    /// without them and say that they are not whole.
    #[serde(default)]
    pub log_facts_unreadable: u64,
    /// Rows without a request (a grant, its end, a leave) that the log has had a second time since
    /// the daemon started. More than 0: report it, with the logs of all nodes.
    #[serde(default)]
    pub control_rows_again: u64,
    /// Journaled transactions held back (the seeds and everything that
    /// depends on them).
    pub transactions: u64,
    pub records: u64,
    /// The oldest held journal seq.
    pub oldest_seq: Option<u64>,
    /// An uncaptured transaction (one without before-images) was held, so every
    /// transaction after it is held too.
    pub opaque: bool,
    /// Plan 30 §M7: transactions deferred (not held) because a chunk their
    /// manifest names is still uploading; they ship once it is up.
    pub deferred: u64,
    /// Requesters whose S3 inbox ops wait behind an earlier one that is held
    /// or deferred: the log records a requester's inbox positions in order.
    #[serde(default)]
    pub behind_inbox: Vec<BehindInboxStatus>,
    /// Delegations that ended and whose end waits for a chunk that a change
    /// made under them needs. The node that made the change has the chunk and
    /// uploads it by itself once it runs; only if it is gone for good does this need
    /// `constellation repair drop-held <ino>`. While there is one, new delegations
    /// are paused, of any directory: the main node orders the work itself. A
    /// directory that another node gives back meanwhile waits too, and so does the
    /// work there. Locks and the delegations that live go on.
    #[serde(default)]
    pub waiting_ends: Vec<WaitingEndStatus>,
    /// Each inode with unrecoverable chunks: `constellation repair
    /// drop-held <ino>` discards its held records.
    pub inodes: Vec<HeldInodeStatus>,
    /// Pending chunks another node forwarded as still uploading there
    /// (`--write-mode back`, or any write inside a continuation epoch):
    /// the transactions naming them are deferred (counted in
    /// `deferred`) until that node uploads them, or the sequencer finds
    /// them in S3. If the node is gone for good, `constellation repair
    /// drop-held <ino> --remote` drops them.
    pub remote: Vec<RemoteChunkStatus>,
    /// Plan 46 M0.2: rows of other nodes that `repair drop-held` rolled back
    /// whose answer was never given: each keeps its place in this node's
    /// replay queue as a placeholder, waiting for its requester's retry
    /// (which executes it again in the dropped row's place) and holding
    /// what depends on it behind it. After `drop_held_await_ms` (default
    /// the client deadline minus two settle windows, 60 s at the default
    /// TTL) the sequencer in force settles the rid as
    /// abandoned (`ack.await_retry_settled`).
    #[serde(default)]
    pub awaiting: Vec<AwaitingRetryStatus>,
    /// ADR-88: acknowledged operations of this node that may have run before
    /// and whose outcome is no longer kept: never run again, kept here whole.
    /// They hold no other operation back.
    #[serde(default)]
    pub set_aside: Vec<SetAsideStatus>,
    /// Private files in scratch directories that still have the inode number of
    /// the file their rename published, or may yet publish. They can be read
    /// and take no change (`EIO`) until they have a number of their own, which
    /// every use tries to give them.
    #[serde(default)]
    pub scratch_in_doubt: Vec<ScratchFileStatus>,
    /// Why `set_aside` could not be read; it is empty then.
    #[serde(default)]
    pub set_aside_error: Option<String>,
    /// What this report could not read, each as its name and the error: lists of this
    /// section, and numbers of others, which are `null` then. An empty list named here
    /// does not say that there is nothing.
    #[serde(default)]
    pub not_read: Vec<String>,
    /// The conflict copies `repair drop-held` made on this node that have zeros
    /// where content is gone, for as long as they exist. Other nodes do not
    /// list them.
    #[serde(default)]
    pub copies_with_zeros: Vec<CopyWithZerosStatus>,
    /// Changes in this node's journal that never go into the log: `repair drop-held`
    /// dropped their number, for another change or one that nobody can tell from it. Must
    /// be empty. Otherwise keep the state directory and report it.
    #[serde(default)]
    pub numbers_reused: Vec<NumberReusedStatus>,
    /// ADR-59: acknowledged operations `repair drop-held` rolled back for
    /// good on this node since it was created (a seed's own acknowledged
    /// write and the later writes that needed its bytes): the double fault of
    /// a lost chunk plus an acknowledged operation that needs it. The command
    /// lists each (`acked_lost`) and the node warns once per request id.
    #[serde(default)]
    pub acked_lost_total: u64,
    /// Files whose rows wait because S3 has not lately confirmed the chunks
    /// they name (an outage or a suspend since the upload, or rows of
    /// another node): the next upload pass asks again, and uploads what is
    /// gone. A file that stays here is one S3 cannot be asked about, or one
    /// of `inodes`: a chunk that neither S3 nor the cache has.
    #[serde(default)]
    pub unconfirmed: Vec<UnconfirmedFileStatus>,
    /// Large files this node took over from another one and whose chunk lists
    /// the last upload pass could not read. Until then it cannot say which of their chunks S3
    /// lacks: their rows wait, an `fsync` of the file waits too, and the cache
    /// evicts nothing that may be the last copy. The upload pass tries again.
    #[serde(default)]
    pub unread_lists: Vec<UnreadListStatus>,
    /// Operations that wait here until an earlier change is in the log
    /// (ADR-101). `None`: none does.
    #[serde(default)]
    pub waiting: Option<WaitingOpsStatus>,
}

/// Operations in a directory this node orders itself that wait until an earlier
/// change is in the log. One that waits past its deadline fails with `EIO`, not
/// executed.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct WaitingOpsStatus {
    pub ops: u64,
    /// Milliseconds the oldest of them has waited.
    pub oldest_ms: u64,
    /// The oldest change that is not in the log: its journal seq.
    pub row: Option<u64>,
    /// The node whose program made it.
    pub node: Option<u64>,
    /// Its request id, `node.incarnation.seq`.
    pub rid: Option<String>,
    /// What it changed (inode numbers, for those with no path now).
    pub paths: Vec<String>,
    /// What to do about it.
    pub repair: String,
}

/// A file whose rows wait until S3 confirms their chunks.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct UnconfirmedFileStatus {
    pub ino: u64,
    pub path: Option<String>,
    /// Chunks asked about again since a row of the file last left.
    pub chunks: u64,
    /// Seconds since the first of them.
    pub age_s: u64,
}

/// A file whose chunk list this node has not read yet.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct UnreadListStatus {
    pub ino: u64,
    pub path: Option<String>,
    /// The list's object in S3 is damaged: waiting does not help, an `fsync` of
    /// the file fails, and `error` says what to keep.
    pub damaged: bool,
    /// The list's object in the bucket, and why the last try to read it failed.
    pub error: String,
}

/// One private file in a scratch directory.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct ScratchFileStatus {
    pub ino: u64,
    /// Its directory's inode, and its name there.
    pub parent: u64,
    pub name: String,
}

/// One operation kept aside because it may have run before.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct SetAsideStatus {
    /// The op's request id, `node.incarnation.seq`.
    pub rid: String,
    /// The operation, as text.
    pub op: String,
    pub reason: String,
    /// Seconds since it was set aside.
    pub age_s: u64,
}

/// One dropped row of another node, waiting for its requester's retry.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct AwaitingRetryStatus {
    /// The requester (the node the dropped op came from).
    pub node: u64,
    /// The op's request id, `node.incarnation.seq`.
    pub rid: String,
    /// Seconds since the row was dropped.
    pub age_s: u64,
    /// Dentries and inodes the dropped row touched: what its dependents
    /// wait behind.
    pub keys: u64,
}

/// One chunk the sequencer waits for another node to upload.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct RemoteChunkStatus {
    pub ino: u64,
    pub path: Option<String>,
    /// The node expected to upload it.
    pub node: u64,
    /// Hex hash.
    pub chunk: String,
    /// Seconds since it was enrolled.
    pub age_s: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct HeldInodeStatus {
    pub ino: u64,
    pub path: Option<String>,
    /// Hex hashes of the pending chunks gone from the local cache.
    pub missing_chunks: Vec<String>,
    /// Held transactions whose manifest names them.
    pub seeds: u64,
    /// The nodes that wrote them. One that is away may still have the chunks:
    /// started again with its state directory, it uploads them.
    #[serde(default)]
    pub written_by: Vec<u64>,
}

/// A seal this node made as a backup: the holder and epoch it sealed, the
/// plain silence (ms), the silence it counted (not across its own runtime
/// lapses), the window it waited, and when (unix ms).
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct SealStatus {
    pub holder: u64,
    pub epoch: u64,
    pub silent_ms: i64,
    pub attentive_ms: i64,
    pub window_ms: i64,
    pub at_unix_ms: i64,
}

/// ADR-50: the node's roster object.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct RosterStatus {
    /// The number of the registry read installed (the last complete one);
    /// 0 before the first.
    pub seq: u64,
    /// A complete read is installed and no incomplete one is newer: who the
    /// peers are is known.
    pub complete: bool,
    /// The write-eligible nodes known (this node included when registered).
    pub write_eligible: Vec<u64>,
    /// Nodes that messaged this node and the installed read does not list.
    pub heard: Vec<u64>,
    /// No write-eligible node but this one is known, and nothing contradicts
    /// it: the node answers its own clients from its disk alone.
    pub singleton: bool,
}

/// Plan 30 §M9: the acknowledgement policy, backups and seals.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct AckStatus {
    /// A backup is to be removed from the lease and stays in it for now;
    /// `null` otherwise.
    #[serde(default)]
    pub removal_waits: Option<RemovalWaitStatus>,
    /// This mount asks for `ack=s3`.
    pub ack_s3: bool,
    /// The policy of the lease this node holds: "local", "backup", "s3",
    /// or "-" when it holds none.
    pub policy: String,
    pub backups: Vec<u64>,
    pub candidate: Option<u64>,
    pub config_version: u64,
    /// The durable journal seq (min over the backups' acks, or the
    /// shipped-through seq under `s3`); `u64::MAX` when nothing gates.
    pub durable: u64,
    /// Acknowledgements parked for durability right now.
    pub parked_acks: u64,
    /// The fast path is closed (local writes go through the core).
    pub gated: bool,
    // ---- this node as a backup ----
    pub backing_holder: u64,
    pub backing_epoch: u64,
    pub backing_acked: u64,
    pub sealed_epoch: u64,
    /// How many member copies of sealed epochs this node keeps (plan 43
    /// C1-3).
    #[serde(default)]
    pub member_copies: u64,
    /// The persisted backup seal could not be read since the start: the
    /// sealed epoch is unknown, and this node acknowledges and answers
    /// nothing as a backup until it reads.
    #[serde(default)]
    pub sealed_unread: bool,
    /// The persisted backup role could not be read since the start: this
    /// node may hold changes for another node's lease. It keeps them, and
    /// acknowledges and claims nothing as a backup until the role reads.
    #[serde(default)]
    pub role_unread: bool,
    /// This node answers its own clients as a lone sequencer (no peer in
    /// the RTT budget): the root lease's, or a delegation's it holds. Other
    /// nodes' requests are then answered once in the log (plan 43 C2).
    /// This does not cover a folder's own (sticky or designated) grant held
    /// here: see `delegation.sticky.streams[].disk_only` for that.
    #[serde(default)]
    pub lone: bool,
    /// Shadows and hints installed for an answer its sequencer did not say
    /// is committed, the sequencer not a non-stealable one (plan 43 C2: a
    /// lone root answers other nodes from the log; must stay 0).
    #[serde(default)]
    pub ungated_shadows: u64,
    /// The same for a non-stealable sequencer's answers (a continuation
    /// epoch's hold owner, a designee): uncommitted by design.
    #[serde(default)]
    pub ungated_shadows_non_stealable: u64,
    /// FUSE fast-path writes whose durability wait found the gate off on a
    /// node that is neither lone nor holding a continuation epoch (a
    /// release or a handoff after the write): resubmitted in doubt (plan 43
    /// C2).
    #[serde(default)]
    pub ungated_unexpected: u64,
    /// Journal rows about to ship whose origin is a delegate row this node
    /// assigned under a generation the table does not list and that has no
    /// void cut: the log never granted it (plan 46 M0.4; must stay 0).
    #[serde(default)]
    pub unjustified_ships: u64,
    /// Tail answers a claim found not contiguous (a gap below the tip): each
    /// attempt that saw one ended and left the tail untouched. Must stay 0;
    /// a rise stalls the claim until an operator abandons the group.
    #[serde(default)]
    pub tail_answer_gaps: u64,
    /// Reads held now: acknowledged rows this node rolled back while the log
    /// lacks them (ADR-57); a read of their keys waits for the re-ship.
    #[serde(default)]
    pub read_holds: u64,
    /// The age of the oldest read hold, ms.
    #[serde(default)]
    pub read_holds_oldest_ms: u64,
    /// Reads refused with `EIO` because a hold outlasted the read hold span
    /// (no successor re-shipped the row).
    #[serde(default)]
    pub read_holds_refused: u64,
    /// Holds an operator's abandon released (the rows are lost by decision).
    #[serde(default)]
    pub read_holds_abandoned: u64,
    /// Client mutations answered `EIO` as settled: refused for good by the
    /// sequencer in force at their deadline, never executed (plan 43 C2).
    #[serde(default)]
    pub settled_eio: u64,
    /// This node's client ops settled at their deadline (plan 43 C2): the
    /// settles sent, answered `Abandoned` (the op never ran), answered with
    /// the op's own late outcome, settled locally (the op never left this
    /// node), and the unsettled `EIO`s — no sequencer answered within the
    /// settle window (an isolated requester; must be 0 otherwise).
    #[serde(default)]
    pub settles_sent: u64,
    #[serde(default)]
    pub settled_abandoned: u64,
    #[serde(default)]
    pub settled_late_success: u64,
    #[serde(default)]
    pub settled_local: u64,
    #[serde(default)]
    pub client_unsettled_eio: u64,
    /// Placeholders of rows `repair drop-held` rolled back (another node's
    /// unanswered ops, awaiting their requester's retry) that the bound
    /// settled as abandoned (`drop_held_await_ms`; plan 46 M0.2).
    #[serde(default)]
    pub await_retry_settled: u64,
    /// Inbox batches halted at an op behind the replay queue (the ops
    /// behind it in the batch wait with it: a batch runs in order).
    #[serde(default)]
    pub inbox_halted: u64,
    /// ADR-88 (DF0): the floor this node last published on a forward: the
    /// seqs it has allocated above it (`floor_lag`), and the seqs its pins
    /// cover (`floor_pins`: decided rids a copy of which may still run).
    #[serde(default)]
    pub floor_lag: u64,
    #[serde(default)]
    pub floor_pins: u64,
    /// The latest seal this node made, as its watch measured the holder's
    /// silence.
    #[serde(default)]
    pub last_seal: Option<SealStatus>,
    /// The authority core's longest step since the mount (ms) and its
    /// event's kind, and the longest within the last minute or two: a
    /// holder whose driver is held in one step past
    /// `CONSTELLATION_HOLDER_STALL_MS` stops its heartbeat and is sealed,
    /// so this is the tail that bound must stay above.
    #[serde(default)]
    pub longest_step_ms: u64,
    #[serde(default)]
    pub longest_step_kind: String,
    #[serde(default)]
    pub recent_longest_step_ms: u64,
    // ---- counters ----
    pub backups_added: u64,
    pub backups_removed: u64,
    pub reconfig_cas: u64,
    /// The part of `reconfig_cas` that only moved the singleton flag (the
    /// backup set unchanged; ADR-50).
    pub singleton_bumps: u64,
    /// Roster re-reads backup selection asked for: a linked peer the roster
    /// does not list yet.
    pub backup_roster_rereads: u64,
    /// Registry reads asked for at once after a lapse of this node's own
    /// that alone kept it from being a singleton (ADR-50).
    #[serde(default)]
    pub lapse_rereads: u64,
    pub backup_appends: u64,
    pub backup_acks: u64,
    pub backup_ack_timeouts: u64,
    pub acks_waited: u64,
    pub ack_wait_ms_total: u64,
    /// Plan 46 M1.4: as an epoch hold's owner, the members' acknowledgements
    /// of the stream-ahead recorded, and the summed wait for them (per
    /// batch, sent to acknowledged).
    #[serde(default)]
    pub hold_acks: u64,
    #[serde(default)]
    pub hold_ack_wait_ms: u64,
    pub acks_aborted: u64,
    pub streamed_ahead: u64,
    pub streamed_installed: u64,
    pub streamed_dropped: u64,
    /// Accepted forwards of this node that could not install as a
    /// shadow (the holder ran unshipped work on their keys before them)
    /// and waited for their transaction, and of those, the ones the
    /// pre-S3 stream answered before the log did.
    pub awaited_log: u64,
    pub awaited_log_streamed: u64,
    /// Of `awaited_log_streamed`, a delegate's replies (answered from
    /// the root's stream of its append of the delegate's transaction).
    pub awaited_log_streamed_deleg: u64,
    /// Uploads of this node's pending chunks for its own forwarded `back`
    /// close, despite the upload hold, because the close waited for
    /// records only those chunks release: once when the sequencer answered
    /// that only this upload brings them back, and once per
    /// `CONSTELLATION_OWN_RECORD_WAIT_MS` the close then still waited, or
    /// waited past a stream the sequencer said would carry them.
    pub own_record_uploads: u64,
    /// Forward replies whose position this node observed less rows of its
    /// own whose effects it already carries (a `back` close's, deferred on
    /// the sequencer behind its held chunks): no wait and no upload for
    /// them.
    pub own_rows_excused: u64,
    /// As sequencer: forwarded replies answered `Held` at once because
    /// the acknowledgement waits for chunks only the requester can upload
    /// (it is asked to upload them).
    pub held_for_upload: u64,
    pub backup_persisted: u64,
    pub seals: u64,
    pub backup_takeovers: u64,
    pub backup_tail_applied: u64,
    pub s3_fast_takeovers: u64,
    /// Root takeovers started because an op this node waits on (accepted,
    /// waiting for the log) needed a root whose lease had run out.
    pub dead_root_acquires: u64,
    pub ack_floor_waits: u64,
    /// Plan 43 C7-F F-a: floors the predecessor's heartbeat shortened,
    /// the milliseconds that saved in all, and takeovers that needed no
    /// floor because the cap had passed.
    pub ack_floor_capped: u64,
    pub ack_floor_capped_out: u64,
    pub ack_floor_cap_saved_ms: u64,
    pub stale_liveness_refusals: u64,
    /// Plan 30 §M10's claim rule: continuation-epoch activations that
    /// did not carry this node's lease (an `ack=s3` lease, or a backup
    /// outside the epoch).
    pub epoch_carry_refused: u64,
    /// Plan 30 §M9: definitive refusals of forwarded ops journaled as
    /// outcomes, and refused replays of never-acknowledged ops.
    pub refusals_journaled: u64,
    pub unacked_replays_refused: u64,
    /// Holder-local reads that waited for durability of the unshipped
    /// rows they would have observed.
    pub reads_durability_blocked: u64,
    // ---- the store's writer lock and syncs (since the process started) ----
    // Process-wide counters of the store gate, not per node: tests and
    // simulations that run several nodes in one process mix their numbers.
    /// The authority core's own metadata writes (its step runs them with
    /// priority over every other writer): how many took the store's
    /// single writer lock, the time they waited for it in total and the
    /// longest wait (µs). A core step that took seconds with these small
    /// spent them elsewhere (syncs, the runtime).
    #[serde(default)]
    pub store_priority_lock_waits: u64,
    #[serde(default)]
    pub store_priority_lock_wait_us: u64,
    #[serde(default)]
    pub store_priority_lock_wait_max_us: u64,
    /// The core's syncs of the store to stable storage, and their time in
    /// total (µs).
    #[serde(default)]
    pub store_priority_syncs: u64,
    #[serde(default)]
    pub store_priority_sync_us: u64,
    /// The same waits for the writer lock of every ordinary writer (FUSE
    /// workers, background passes): a lock held through a stalled disk
    /// shows here and in the core's.
    #[serde(default)]
    pub store_writer_lock_waits: u64,
    #[serde(default)]
    pub store_writer_lock_wait_us: u64,
    #[serde(default)]
    pub store_writer_lock_wait_max_us: u64,
    /// Plan 43 C2a, plan 46 M1.1 step 7: the definitive answers this node
    /// gave as a sequencer, by the rule of the configuration they waited
    /// for: `(name, count)` for `group` (a configuration with members),
    /// `final`, `singleton` and `archive_waits` (a configuration with none:
    /// the archive carries the row). `archive_waits` is disjoint from
    /// `group`.
    #[serde(default)]
    pub classes: Vec<(String, u64)>,
}

/// `status.ack.removal_waits`: these backups no longer answer, but the lease
/// keeps naming them, because they may hold answered changes that are not in
/// the log yet. New changes wait meanwhile. It ends once the changes are
/// uploaded, or when the backup answers again.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RemovalWaitStatus {
    pub backups: Vec<u64>,
    /// The last answered journal row.
    pub through: u64,
    /// How long the removal has waited (ms).
    pub waited_ms: u64,
}

/// Partition lease state (DESIGN.md §4). `held` is this node's own
/// authority; `holder`/`epoch` also describe the *foreign* holder once
/// this node has been deposed, which is what `lost` reports.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct LeaseStatus {
    pub held: bool,
    pub holder: u64,
    pub epoch: u64,
    pub expires_in_ms: i64,
    /// This node was deposed: it refuses to ship and its unshipped
    /// journal is stranded pending reintegration.
    pub lost: bool,
    /// The last claim of the lease this node made waits for the tail of an
    /// old group (plan 43 C1-3), or ended waiting; `null` otherwise.
    #[serde(default)]
    pub waiting_for_group: Option<WaitingForGroupStatus>,
}

/// `status.lease.waiting_for_group`: the claim waits for the tail of
/// `epoch`'s group.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct WaitingForGroupStatus {
    /// The epoch of the lease whose group's tail is awaited.
    pub epoch: u64,
    /// How long this claim has waited (ms).
    pub waited_ms: u64,
    /// The members asked that have not answered yet.
    pub sources: Vec<u64>,
    /// The nodes that refused in this wait and have not handed their rows
    /// over since: they may hold some.
    pub refused_by: Vec<u64>,
    /// What to do about the wait.
    pub advice: String,
    /// Whether something on this node still needs the lease. `false`: this is
    /// what its last claim ended with.
    pub asking: bool,
    /// How long ago the last attempt was (ms).
    pub asked_ms_ago: u64,
}

/// Spool observability (DESIGN.md §12): outstanding unflushed metadata.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct SpoolStatus {
    /// Journal records not yet shipped to S3. `null`: it could not be read
    /// (`held.not_read` has the error).
    pub journal_backlog: Option<u64>,
    /// Highest log segment sequence shipped or applied so far.
    pub head_seq: u64,
    /// Foreign records skipped because a pending local op won (phase 2
    /// leaseless conflict detection).
    pub conflicts: u64,
    /// Last sync error, if the most recent round failed (S3 outage), or the log
    /// segment that this node cannot read.
    pub last_ship_error: Option<String>,
    /// `run_managed_sync_round` invocations that ran to completion (plan
    /// 30 M2b measurement counter — see `shipper::SpoolInfo`'s doc).
    pub ship_rounds_completed: u64,
    /// Rounds dropped mid-flight for a request that still cancels one
    /// (plan 30 M2b: `Mutate`/`Forward` no longer do — see
    /// `shipper::SpoolInfo`'s doc).
    pub ship_rounds_cancelled: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct CacheStatus {
    pub used_bytes: u64,
    pub budget_bytes: u64,
    pub chunks: u64,
    /// Bytes protected from eviction by local pins.
    pub pinned_bytes: u64,
    /// In-flight (unflushed) write bytes staged to local disk, bounded
    /// independently of the chunk cache (plan 07). Zero on daemons
    /// with no open dirty inode.
    pub staging_bytes: u64,
    pub staging_budget_bytes: u64,
    /// Files with staged bytes the local disk lost since the daemon started.
    /// Where these were written and not yet uploaded, `fsync` and close
    /// answered `EIO`; nothing damaged was uploaded.
    pub staging_damaged_files: u64,
    /// The latest of these files, oldest first, at most 16: path and inode.
    pub staging_damaged_latest: Vec<String>,
    /// What to do about it, when `staging_damaged_files` is not zero.
    pub staging_warning: Option<String>,
    /// The chunk memory cache: verified chunk contents kept in RAM so a
    /// cached read neither re-reads nor re-hashes the disk copy
    /// (`CONSTELLATION_CHUNK_MEMCACHE_BYTES`). Budget `0`: off.
    pub memory_budget_bytes: u64,
    pub memory_used_bytes: u64,
    /// Chunks resident in the memory cache.
    pub memory_chunks: u64,
    /// Of `memory_used_bytes`, the protected (reused) segment.
    pub memory_protected_bytes: u64,
    /// Chunk reads served from memory.
    pub memory_hits: u64,
    /// Chunk reads that loaded and verified the disk copy.
    pub memory_misses: u64,
    /// Reads that waited for a concurrent load of the same chunk.
    pub memory_coalesced: u64,
    pub memory_evictions: u64,
    /// When a disk-cache read re-hashes the chunk file it read
    /// (`--cache-verify`, `CONSTELLATION_CACHE_VERIFY`; plan 38 §2.3):
    /// `"admit"` verifies a chunk once — in flight on the fetch, or on
    /// the first read of a file a restart found on disk — and trusts it
    /// afterwards; `"always"` re-hashes every disk read. Empty when it
    /// came from a daemon older than the knob — which behaved as
    /// `"always"`, but says so by the absence, not by the value.
    pub cache_verify: String,
    /// Holders of a chunk kept un-evictable for an open passthrough
    /// handle (plan 38 §3(c)'s pin-while-open), summed over chunks: equal
    /// to the mounts' `fuse.passthrough.opens` when every such handle sits
    /// on the chunk the engine offered it.
    pub open_pins: u64,
}

// ---------------------------------------------------------------------------
// Parameters and results of the method table (plan 31 §9.2).
//
// Everything above this line is a copy of the retired API's report types;
// everything below is new: the request parameters that used to be `Request`
// variant fields, and the results that used to be `String` messages or
// `Response` variants.
// ---------------------------------------------------------------------------

/// A method's `Ok` result when the only news is a human-readable summary
/// (the old `Response::Ok { detail }`). Methods whose outcome has an
/// obvious structure return that instead.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Ack {
    pub detail: String,
}

impl Ack {
    pub fn new(detail: impl Into<String>) -> Ack {
        Ack {
            detail: detail.into(),
        }
    }
}

/// `node.ping`'s answer.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Pong {}

/// Parameters of the many methods that name one path.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PathParams {
    pub path: String,
}

/// `designation.offline`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct OfflineParams {
    pub path: String,
    #[serde(default)]
    pub read_only: bool,
}

/// `designation.delegate` (plan 30 §M11).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct DelegateParams {
    pub path: String,
    pub node: u64,
    /// A sticky grant (plan 46 M1.3 step 4): never taken back by the TTL or
    /// the placement; it ends by the holder's release or an operator action.
    #[serde(default)]
    pub sticky: bool,
}

/// `sticky.release` (plan 46 M1.3 step 6).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct StickyReleaseParams {
    /// The sticky subtrees to release; empty: every one this node holds.
    #[serde(default)]
    pub paths: Vec<String>,
    /// Answer once the root's acknowledgement covers the release row (the
    /// holder has drained and the root has appended it), within the core's
    /// bound; an error says why not. Without it the answer is immediate.
    #[serde(default)]
    pub wait: bool,
}

/// `node.leave`. `node_id: None` retires this node; `Some(id)` is admin
/// removal of a different node via a still-mounted peer.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct LeaveParams {
    #[serde(default)]
    pub node_id: Option<u64>,
    #[serde(default)]
    pub force: bool,
}

/// `node.set_write_mode`. `mode` is the CLI's spelling (`"through"`,
/// `"back"`); C5b may replace it with an enum once the engine owns the
/// type.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SetWriteModeParams {
    pub mode: String,
}

/// `prune.run`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PruneRunParams {
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub dry_run: bool,
}

/// `gc.run`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct GcRunParams {
    #[serde(default)]
    pub verify_only: bool,
}

/// `fsck.run`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FsckRunParams {
    #[serde(default)]
    pub repair: bool,
}

/// The result of `gc.run`: `cli::gc::GcReport` as JSON. Opaque **for now**:
/// C5b may replace it with the engine's own type; JSON clients see the same
/// object either way.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct GcReport {
    pub report: JsonValue,
}

/// The result of `fsck.run`: `cli::fsck::FsckReport` as JSON (opaque for
/// now, like [`GcReport`]).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct FsckReport {
    pub report: JsonValue,
}

/// `snapshot.create`'s `hold` (plans 32/37), which has two spellings
/// because two plans wrote it down differently and both must work:
///
/// - `"hold": true` — take it held, with `held_by` naming the owner (or
///   nobody). The spelling the CLI's `--hold [--by ...]` sends.
/// - `"hold": "csi:<content-uid>"` — hold it, owned by that string. Plan
///   31 L1208 and plan 37 §5's `Controller.CreateSnapshot` row spell the
///   driver's call exactly this way, so it deserializes verbatim.
///
/// Hand-written codecs rather than a serde enum representation: the only
/// one that produces a bare `true`/`"owner"` is the tagless one, and
/// postcard — not self-describing — cannot read it back at all (see
/// `no_postcard_hostile_serde_attributes`). So the self-describing
/// encoding gets both spellings and a positional one carries the resolved
/// `(held, owner)` pair, which is lossless either way.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Hold {
    /// Whether a hold was asked for at all.
    pub held: bool,
    /// The owner, when the `"hold": "<owner>"` spelling named one.
    pub owner: Option<String>,
}

impl Hold {
    /// `"hold": true|false`.
    pub fn flag(held: bool) -> Hold {
        Hold { held, owner: None }
    }

    /// `"hold": "<owner>"` — plan 37's shorthand.
    pub fn owned_by(owner: impl Into<String>) -> Hold {
        Hold {
            held: true,
            owner: Some(owner.into()),
        }
    }
}

impl Serialize for Hold {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match (&self.owner, serializer.is_human_readable()) {
            (Some(owner), true) => serializer.serialize_str(owner),
            (None, true) => serializer.serialize_bool(self.held),
            (_, false) => {
                use serde::ser::SerializeTuple;
                let mut tuple = serializer.serialize_tuple(2)?;
                tuple.serialize_element(&self.held)?;
                tuple.serialize_element(&self.owner)?;
                tuple.end()
            }
        }
    }
}

impl<'de> Deserialize<'de> for Hold {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Hold, D::Error> {
        struct Either;
        impl serde::de::Visitor<'_> for Either {
            type Value = Hold;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a boolean, or the hold owner as a string")
            }

            fn visit_bool<E: serde::de::Error>(self, held: bool) -> Result<Hold, E> {
                Ok(Hold::flag(held))
            }

            fn visit_str<E: serde::de::Error>(self, owner: &str) -> Result<Hold, E> {
                // An empty string is "no owner named", not an owner whose
                // name is empty — same normalization as `held_by`.
                Ok(match owner.is_empty() {
                    true => Hold::flag(true),
                    false => Hold::owned_by(owner),
                })
            }
        }
        if deserializer.is_human_readable() {
            return deserializer.deserialize_any(Either);
        }
        let (held, owner) = <(bool, Option<String>)>::deserialize(deserializer)?;
        Ok(Hold { held, owner })
    }
}

impl JsonSchema for Hold {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "Hold".into()
    }

    fn json_schema(_generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "anyOf": [
                {"type": "boolean"},
                {"type": "string"}
            ],
            "description": "true/false, or the hold owner as a string (`csi:<uid>`), which implies a hold"
        })
    }
}

/// `snapshot.create`. `hold` (plans 32/37) takes the snapshot already
/// held, so it is never briefly exposed to pruning; `held_by` records who
/// owns that hold (`user:<name>`, `csi:<VolumeSnapshotContent uid>`;
/// `policy:` is reserved and refused). A `held_by` on its own implies
/// `hold`, so plan 37's driver can say only who it is.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapshotCreateParams {
    pub selector: String,
    #[serde(default)]
    pub hold: Hold,
    #[serde(default)]
    pub held_by: Option<String>,
}

impl SnapshotCreateParams {
    /// The two spellings resolved into `(held, owner)`. Naming an owner at
    /// all asks for the hold, so plan 37's driver can pass `held_by` alone
    /// or `hold: "csi:<uid>"` alone. Both spellings naming *different*
    /// owners is a client bug, not something to pick a winner for.
    pub fn hold_request(&self) -> Result<(bool, Option<&str>), String> {
        let explicit = self.held_by.as_deref().filter(|by| !by.is_empty());
        let shorthand = self.hold.owner.as_deref().filter(|by| !by.is_empty());
        let owner = match (explicit, shorthand) {
            (Some(a), Some(b)) if a != b => {
                return Err(format!(
                    "hold names the owner {b:?} but held_by names {a:?}; pass one of them"
                ))
            }
            (Some(by), _) | (None, Some(by)) => Some(by),
            (None, None) => None,
        };
        Ok((self.hold.held || owner.is_some(), owner))
    }
}

/// `snapshot.hold`: set (`held: true`) or release (`held: false`) a
/// snapshot's retention hold.
///
/// `id` is a snapshot id (`snapshot.list`'s `id`) or a `path@name`
/// selector. `by` is the owner namespace: releasing a hold recorded under
/// an owner requires naming that same owner, and taking over another
/// owner's hold is refused — `force` (admin only) overrides both.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapshotHoldParams {
    pub id: String,
    pub held: bool,
    #[serde(default)]
    pub by: Option<String>,
    #[serde(default)]
    pub force: bool,
}

/// `snapshot.list`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapshotListParams {
    #[serde(default)]
    pub path: Option<String>,
    /// Ask for every snapshot's sizes (plan 32 §6.3): under
    /// `CONSTELLATION_SNAPACCT=auto` this is the request that builds the
    /// accounting index, answering `size_state: building` meanwhile.
    /// Without it the sizes are filled only when the index is already
    /// current, and the listing causes no accounting work.
    #[serde(default)]
    pub sizes: bool,
}

/// `snapshot.delete`. A held snapshot is refused (the message names the
/// owner) unless `force`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapshotDeleteParams {
    pub selector: String,
    #[serde(default)]
    pub force: bool,
}

/// `snapshot.resolve`: plan 32 Step 5's selectors — `path@name`,
/// `path@a%b` (the chain of `path@a` from `a` to `b` inclusive),
/// `path@prefix*` (a single trailing glob), or a bare snapshot id.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapshotResolveParams {
    pub selectors: Vec<String>,
}

/// `snapshot.reclaim`: what deleting exactly the snapshots `selectors`
/// name (as `snapshot.resolve` resolves them) would give back.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapshotReclaimParams {
    pub selectors: Vec<String>,
    /// A test aid: also return the hashes of the chunks the estimate
    /// counts (`ReclaimEstimate::chunk_hashes`), so a test can compare the
    /// estimate with what GC deletes afterwards. Needs the operator role;
    /// refused when the estimate counts more than 100,000 chunks (one
    /// 64-character string each, inside one reply frame).
    #[serde(default)]
    pub list_chunks: bool,
}

/// `snapshot.space`: the breakdown for the whole filesystem, or for the
/// snapshots of directories at or under `path`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapshotSpaceParams {
    #[serde(default)]
    pub path: Option<String>,
}

/// `snapshot.delete_many`: resolve `selectors` (as `snapshot.resolve`
/// does) and delete them all in one batch at the lease holder. A held
/// snapshot is refused per item, naming its owner, unless `force`.
/// `dry_run` resolves and reports what would be refused, and deletes
/// nothing.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapshotDeleteManyParams {
    pub selectors: Vec<String>,
    #[serde(default)]
    pub dry_run: bool,
    #[serde(default)]
    pub force: bool,
}

/// `clone.create`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct CloneParams {
    pub selector: String,
    pub destination: String,
}

/// A policy root (plan 32 Step 3.1) as `snapshot.policy.list/show/pause`
/// report it: a directory carrying `user.constellation.snapshots`, or an
/// orphaned stream — auto snapshots whose `policy_ino` carries no
/// parseable policy (removed, or the directory is gone), which are never
/// expired automatically (Step 4.2).
///
/// `ino` is the root's identity (a rename changes `path`, nothing else).
/// `path` is where it is now, absent when the inode is no longer linked.
/// `expr` is the xattr exactly as stored (empty for a removed policy),
/// `canonical` its canonical form when it parses, `error` where it does
/// not. `auto_snapshots` counts every row with `origin=auto` and this
/// `policy_ino`, held ones included; `orphaned` is set when there are
/// some and no parseable policy owns them.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapPolicyRoot {
    pub ino: u64,
    pub path: Option<String>,
    pub expr: String,
    pub canonical: Option<String>,
    pub paused: bool,
    pub error: Option<PolicyErrorInfo>,
    pub auto_snapshots: u32,
    pub orphaned: bool,
}

/// `snapshot.policy.list`: every policy root, then every orphaned
/// stream whose directory carries no policy at all, each ascending by
/// inode.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapPolicyListing {
    pub roots: Vec<SnapPolicyRoot>,
}

/// `snapshot.policy.show`: the root, and — when its policy parses — the
/// policy evaluated over the directory's real snapshots (the same shape
/// `snapshot.policy.check {against}` returns). A paused policy is still
/// evaluated: the verdicts are what it does once resumed.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapPolicyShown {
    pub root: SnapPolicyRoot,
    pub verdicts: Option<SnapPolicyAgainst>,
}

/// `snapshot.policy.set`: bind `expr` to the directory `path`.
///
/// The new policy is evaluated over the directory's real snapshots
/// first. When it would expire any, the daemon writes only if
/// `confirm_expiring` equals that count — the previewed delta, so a
/// stale client cannot confirm a different one. `dry_run` never writes.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapPolicySetParams {
    pub path: String,
    pub expr: String,
    #[serde(default)]
    pub confirm_expiring: Option<u32>,
    #[serde(default)]
    pub dry_run: bool,
}

/// `snapshot.policy.set`'s delta (plan 32 Step 5). Also the `details` of
/// the `conflict` refusal when an expiring change was not confirmed.
///
/// `canonical` is what is (or would be) stored. `previous` is the
/// directory's expression before, if it had one. `creates_every` is the
/// finest tier's interval (absent for a paused policy, which creates
/// nothing). `would_expire`/`would_expire_ids` are the snapshots the new
/// policy's verdict expires, oldest first. `grace_note` says when that
/// would happen. `written` is whether the xattr was written.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapPolicyDelta {
    pub path: String,
    pub ino: u64,
    pub canonical: String,
    pub previous: Option<String>,
    pub creates_every: Option<String>,
    pub would_expire: u32,
    pub would_expire_ids: Vec<String>,
    pub grace_note: String,
    pub warnings: Vec<String>,
    pub written: bool,
}

/// `snapshot.policy.remove`: unbind the directory's policy. Without
/// `expire` its auto snapshots become orphaned and are kept. With
/// `expire`, its unheld auto snapshots are deleted together with the
/// policy (plan 32 Step 4.2), and the call writes only when
/// `confirm_expiring` is exactly the count it would delete (the same
/// guard as `set`); `dry_run` previews that count and writes nothing.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapPolicyRemoveParams {
    pub path: String,
    #[serde(default)]
    pub expire: bool,
    #[serde(default)]
    pub confirm_expiring: Option<u32>,
    #[serde(default)]
    pub dry_run: bool,
}

/// `snapshot.policy.remove`'s answer. `root` is the directory as it is
/// now. `would_expire`/`would_expire_ids` are the root's unheld auto
/// snapshots (what `expire` deletes; 0 without `expire`), oldest first.
/// `expired` are the ones deleted; `skipped` the ones that changed under
/// the call (held or gone meanwhile) and were kept; `error` is why the
/// deletion stopped early, if it did (the policy is removed regardless).
/// Also the `details` of the `conflict` refusal when `expire` was not
/// confirmed with the right count.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapPolicyRemoved {
    pub root: SnapPolicyRoot,
    pub would_expire: u32,
    pub would_expire_ids: Vec<String>,
    pub expired: Vec<String>,
    pub skipped: Vec<SnapPolicySkipped>,
    pub error: Option<String>,
    pub written: bool,
}

/// A snapshot `snapshot.policy.remove {expire}` kept after all, and why.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapPolicySkipped {
    pub id: String,
    pub reason: String,
}

/// `snapshot.policy.pause`: set (`paused: true`) or clear the policy's
/// `paused` flag.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapPolicyPauseParams {
    pub path: String,
    pub paused: bool,
}

/// `snapshot.sched.status`: this node's scheduler (plan 32 Step 3.2) —
/// its counters, its knobs, and every policy root as this node's replica
/// sees it now.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapSchedReport {
    pub node_id: u64,
    /// `CONSTELLATION_SNAPSCHED`: whether this node may lead at all.
    pub enabled: bool,
    pub tick_ms: u64,
    pub max_per_root: u64,
    pub stats: SnapSchedStatus,
    /// Ascending by inode.
    pub roots: Vec<SnapSchedRootState>,
}

/// One policy root in `snapshot.sched.status`.
///
/// `due`: no auto snapshot of the root (held or not) was created inside
/// the current finest bucket, and the root is armed (parseable, not
/// paused, under the cap, its directory still there). `next_due_unix_ms`
/// is when it is (or became) due: the start of the current bucket when it
/// is due now, the start of the next one otherwise; absent when it never
/// will be (paused, unparseable, gone). `error` is why the root is not
/// armed, or the last creation failure the scheduler saw for it on this
/// node.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapSchedRootState {
    pub ino: u64,
    /// `None` when the directory is gone.
    pub path: Option<String>,
    /// The xattr as stored.
    pub expr: String,
    /// `None` when the policy does not parse.
    pub canonical: Option<String>,
    pub paused: bool,
    pub due: bool,
    pub next_due_unix_ms: Option<i64>,
    /// The name the current bucket's snapshot has (or would have).
    pub bucket_name: Option<String>,
    /// Live auto snapshots of this root (held ones included).
    pub auto_snapshots: u64,
    pub last_created_unix_ms: Option<i64>,
    pub capped: bool,
    pub error: Option<String>,
    /// Σ `USED` of every snapshot of this directory (auto and manual),
    /// from the space-accounting index; `None` while the index is not
    /// current or accounting is off (a peek: asking never starts a build).
    /// Not what deleting them returns: `USED` does not sum.
    pub used_bytes: Option<u64>,
    /// The policy's `budget=` (plan 32 Step 8), logical bytes; `None`
    /// without one (or unparseable).
    pub budget_bytes: Option<u64>,
    /// What the budget measures — `reclaim` of the root's unheld auto
    /// snapshots the tier rule keeps, logical bytes — as this node's
    /// scheduler last measured it, less what that run's budget victims
    /// were to return: the figure it expects after the run (a victim a
    /// hold saved meanwhile is not added back). Never a scan of its own:
    /// `None` on a node that does not lead, before its first measuring
    /// run, after a run that could not measure (see `budget_note`), and
    /// without a budget. Physical bytes ≈ this × `snapshot.space`'s
    /// `physical_ratio` (stored bytes per logical byte).
    pub budget_used_bytes: Option<u64>,
    /// The budget step's last word on this root from this node's
    /// scheduler, when it could not do what the budget asks: over budget
    /// with only the `last` floor and held snapshots left (unmeetable,
    /// reported, not an error), the accounting index stale or building
    /// (`budget_stale`), a grace window holding it back, or the run's
    /// delete cap reached. `None` once a run finds the root within budget,
    /// and on a node that does not lead (cleared when leadership ends).
    pub budget_note: Option<String>,
}

/// `snapshot.sched.run`: run one scheduler tick now, on this node.
/// Without `dry_run` it takes the `_snapsched` lease if it is free (a
/// tick on a node another one leads is refused, with the reason), creates
/// what is due and runs expiry for the roots due one (plan 32 Step 4);
/// `dry_run` takes nothing, creates and deletes nothing, and reports what
/// a tick would create and expire from this node's replica.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapSchedRunParams {
    #[serde(default)]
    pub dry_run: bool,
}

/// What one `snapshot.sched.run` tick did. `refused`: why it did nothing
/// (more) at all (a refusal gate, another leader, the scheduler disabled
/// here, fenced mid-run). `error`: the creation batch failed as a whole
/// (the holder unreachable, S3 down; nothing was created), or the expiry
/// run stopped (the grace state unreadable or its CAS lost: nothing
/// deleted; a delete batch failed); the next tick retries.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapSchedRunResult {
    pub dry_run: bool,
    pub leader: bool,
    pub refused: Option<String>,
    pub error: Option<String>,
    /// The roots the tick asked a snapshot of, ascending by inode.
    pub roots: Vec<SnapSchedRunRoot>,
}

/// One due root, or one snapshot the expiry run handled, in a
/// `snapshot.sched.run` result. For a creation `outcome` is
/// `would_create` (dry run), `created`, `skipped_empty` (nothing under
/// the root changed since its newest snapshot), `already_exists` (the
/// bucket's name was taken already — by an earlier leader, typically;
/// success), or `failed` (with `error`). For expiry (`name` and `id` the
/// snapshot's) it is `would_expire` (dry run), `expired`, or
/// `skipped_reverify` (with why in `error`: held or gone meanwhile);
/// for the space budget (plan 32 Step 8) `would_budget_expire` (dry run)
/// or `budget_expired`, and in a dry run `budget_note` (no `name`/`id`;
/// `error` says why the budget decides nothing or is not met).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapSchedRunRoot {
    pub ino: u64,
    pub path: String,
    pub name: String,
    pub outcome: String,
    pub id: Option<String>,
    pub error: Option<String>,
}

/// `snapshot.refs`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapRefsParams {
    pub id: String,
}

/// `locks.force_release`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ForceReleaseParams {
    pub part: String,
}

/// `locks.drop_held` (plan 30 §M4). `remote`: the chunks are ones another
/// node forwarded as pending and never uploaded; they are declared
/// unrecoverable first.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct DropHeldParams {
    pub ino: u64,
    #[serde(default)]
    pub remote: bool,
    /// `DropHeldPreview::at_unix`: the copies then get the names that the
    /// preview gave. The time of the drop without it.
    #[serde(default)]
    pub at_unix: Option<i64>,
    /// `DropHeldPreview::file`: who asks has seen which file loses content.
    /// The drop is refused without it.
    #[serde(default)]
    pub confirm: Option<String>,
    /// Nodes that wrote the content and are gone for good, though registered.
    #[serde(default)]
    pub writers_gone: Vec<u64>,
    /// The caller has read `DropHeldPreview::risks`. The drop is refused without it.
    #[serde(default)]
    pub may_lose_other_changes: bool,
}

/// `locks.drop_held_preview`: what `locks.drop_held` would do now.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct DropHeldPreview {
    /// The file that loses content: its path, or `inode N` without a name.
    pub file: String,
    /// The other nodes that wrote it: they may still have the content.
    pub writers: Vec<DropHeldWriter>,
    pub at_unix: i64,
    /// The conflict copies it would make.
    pub copies: Vec<CopyWithZerosStatus>,
    /// Every change it would take out or apply again.
    pub changes: Vec<DropHeldChange>,
    /// Why other changes than these can be lost, as this node sees it now.
    pub risks: Vec<String>,
    /// What this node cannot tell of such risks.
    pub not_known: Vec<String>,
    /// Why it would drop nothing now.
    pub refused: Option<String>,
}

/// A change that a drop takes out or applies again.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct DropHeldChange {
    /// The request that made it, where it has one.
    pub rid: Option<String>,
    /// What it does, operation and path.
    pub changes: Vec<String>,
    pub end: DropHeldEnd,
    /// The other node whose request it is. If it had no answer yet, only that node runs the
    /// change again, when it asks again.
    pub asker: Option<u64>,
}

/// What a drop does with a change.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DropHeldEnd {
    /// It has the lost content: it goes to a conflict copy.
    #[default]
    GivenUp,
    /// It builds on the lost content: taken out and tried again. It can fail then: it is lost,
    /// or ends as a conflict copy.
    TriedAgain,
    /// It does not need the lost content: applied again in its place.
    Stays,
}

/// A node that wrote the content a drop gives up.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct DropHeldWriter {
    pub node: u64,
    pub registered: bool,
    /// To the node that was asked.
    pub connected: bool,
    /// By that node, else when the writer's record in S3 was written.
    pub last_seen_unix: Option<i64>,
}

/// `status.held.numbers_reused`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct NumberReusedStatus {
    /// Its number in the journal.
    pub row: u64,
    /// Its request, where it has one.
    pub rid: Option<String>,
    /// What it does, operation and path.
    pub changes: Vec<String>,
}

/// A conflict copy with content that is gone.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct CopyWithZerosStatus {
    pub path: String,
    /// What reads as zeros.
    pub zeros: Vec<ByteRange>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct ByteRange {
    pub offset: u64,
    pub len: u64,
}

/// `repair.abandon` (plan 46 M1.3 step 13): exactly one of `epoch`, `gen`,
/// `node` (`node` may come with `gen`). `epoch`: the lease claim that waits
/// for the tail of that epoch's backup group goes on without it. `gen`: the
/// root ends that delegation generation (one that waits for its group's
/// tail, or a sticky or designated stream whose holder is gone) at its
/// cursor. `node`: the root ends every such stream of that node (only `gen`
/// of them with `gen`). Rows only the group or the holder held may be lost to
/// the log; the log records the decision.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AbandonParams {
    #[serde(default)]
    pub epoch: Option<u64>,
    #[serde(default)]
    pub gen: Option<u64>,
    #[serde(default)]
    pub node: Option<u64>,
    /// Even though the root heard from the holder, its delegate or a strict
    /// member within `delegation_ttl_ms` (refused otherwise: such a node may
    /// be alive and cut from the root only). The operator confirms from
    /// elsewhere that it is down; a live holder cut off from the root may
    /// still answer readers that did not get the void request.
    #[serde(default)]
    pub force: bool,
}

/// `node.logs.tail`: the most recent `lines` log lines, then (with
/// `follow`) new ones as they are logged until cancelled. Delivered as
/// newline-terminated UTF-8 in `Chunk` frames.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct LogTailParams {
    pub lines: usize,
    #[serde(default)]
    pub follow: bool,
}

/// `cache.prune`: drop clean LRU chunks until used bytes are at most
/// `target_bytes` (0: every clean chunk). Pinned and dirty chunks stay.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct CachePruneParams {
    #[serde(default)]
    pub target_bytes: u64,
}

/// `cache.prune`'s result.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct CachePruneResult {
    pub freed_bytes: u64,
    pub remaining_bytes: u64,
    pub detail: String,
}

/// `quota.set`. `None` clears the cap (unlimited).
///
/// Without `subtree` the cap is the filesystem-wide logical byte cap. With
/// one (an absolute path naming a directory, plan 37's
/// `quota.set{subtree, bytes}`) it caps that directory's subtree instead:
/// the bytes under it, enforced by every view mounted at it. `"/"` is the
/// filesystem-wide cap, spelled out.
///
/// A subtree `quota.set` returns the new cap with `used_bytes: 0`: the
/// bytes under a subtree cost a walk of all of it, which a cap change
/// (`DeleteVolume`'s release, an expansion) must not pay; `quota.get`
/// reports them.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SetQuotaParams {
    pub max_bytes: Option<u64>,
    #[serde(default)]
    pub subtree: Option<String>,
}

/// `quota.get`: the filesystem-wide cap and usage, or (with `subtree`) one
/// directory subtree's cap and the logical bytes under it — `NotFound`
/// when no such directory exists.
///
/// A subtree's `used_bytes` is a walk of every entry under it (O(entries));
/// `cap_only` skips the walk and reports `used_bytes: 0`, for callers that
/// only need the cap or the directory's existence. The filesystem-wide
/// usage is a maintained counter and always reported.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct QuotaGetParams {
    #[serde(default)]
    pub subtree: Option<String>,
    #[serde(default)]
    pub cap_only: bool,
}

/// Per-view QoS (plan 31 §9.10). Over-limit ops defer and, past their
/// deadline, fail `EAGAIN`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ViewQos {
    #[serde(default)]
    pub max_inflight_ops: Option<u32>,
    #[serde(default)]
    pub max_staging_bytes: Option<u64>,
}

/// Where a new view's FUSE session comes from (plan 31 §6.11).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub enum MountSource {
    /// Mount at `mountpoint` with `mount(2)`, as today.
    Path {
        mountpoint: PathBuf,
        #[serde(default)]
        opts: MountViewOpts,
    },
    /// An already-mounted `/dev/fuse` descriptor (from the CSI node plugin
    /// or a previous process) that arrives **attached to this request**
    /// over fd passing. On a transport that cannot pass descriptors the
    /// call fails `NotSupported` immediately.
    PreopenedFd {
        /// Where the sender mounted it, as the sender sees it (plan 37's
        /// staging path): the name `view.list`/`view.stats`/`view.unmount`
        /// know the view by. It may not exist in this process's mount
        /// namespace, and this daemon never unmounts it — `view.unmount`
        /// ends the session and closes the connection, and whoever made
        /// the mount unmounts it. `None`: the view is known as `fd:<n>`.
        #[serde(default)]
        mountpoint: Option<PathBuf>,
        /// How the session serves it: `allow_other` (fuser admits every
        /// uid, which a mount other processes use needs), `fs_name`,
        /// `fuse_threads`, and the view options. The kernel's half of the
        /// mount options was fixed by whoever called `mount(2)`.
        #[serde(default)]
        opts: MountViewOpts,
    },
}

/// `view.mount`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ViewMountParams {
    /// Root, subtree or `@snapshot` selector to expose.
    pub subtree: String,
    pub source: MountSource,
    /// Free-form `{pv, pvc, namespace}`-style labels (plan 31 §9.10);
    /// filterable in `view.list`, never promoted wholesale to metrics.
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    #[serde(default)]
    pub qos: ViewQos,
    /// `link()` across the view's subtree root fails `EXDEV` (§6.12).
    #[serde(default)]
    pub confine_links: bool,
}

/// `view.unmount`: identified by where it was mounted, not by subtree (the
/// same subtree may be mounted at two places).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ViewUnmountParams {
    pub mountpoint: PathBuf,
    /// Which of the views there: one that is still in use after its unmount
    /// ([`ViewInfo::closing`]) can have been followed by another. Without it,
    /// the last one mounted that is not closing, else the last one.
    #[serde(default)]
    pub id: Option<u64>,
    /// Unmount also when writes would be lost: the files whose writes the node
    /// cannot publish. Without it such a view stays mounted, and the call is
    /// refused with their names (`Conflict`).
    #[serde(default)]
    pub force: bool,
    /// Only look whether an unmount would be refused for that; nothing is
    /// unmounted. The writes that can be published are.
    #[serde(default)]
    pub check: bool,
}

/// `view.list`: with `labels`, only views carrying every listed label.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ViewListParams {
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
}

/// One mounted view with its labels (`view.list` rows). The old
/// `MountInfo` plus the §9.10 additions.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ViewInfo {
    pub id: u64,
    pub subtree: String,
    pub mountpoint: String,
    pub mounted_ms_ago: u64,
    pub labels: BTreeMap<String, String>,
    pub qos: ViewQos,
    pub confine_links: bool,
    /// Unmounted, but not ended yet: in use, or publishing its last writes.
    #[serde(default)]
    pub closing: bool,
}

/// `view.stats`: name the view by id or by mountpoint (exactly one).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ViewStatsParams {
    #[serde(default)]
    pub id: Option<u64>,
    #[serde(default)]
    pub mountpoint: Option<PathBuf>,
}

/// One view's numbers (CSI `NodeGetVolumeStats`): `statfs` plus the
/// recursive size/count of the view's subtree.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ViewStatsReport {
    pub id: u64,
    pub block_size: u32,
    pub total_bytes: u64,
    pub used_bytes: u64,
    pub available_bytes: u64,
    pub inodes_total: u64,
    pub inodes_used: u64,
    /// Recursive logical bytes under the view's root.
    pub rsize: u64,
    /// Recursive entry count under the view's root.
    pub rcount: u64,
}

/// `browse.readdir`'s result.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct DirectoryListing {
    pub path: String,
    pub entries: Vec<DirectoryEntry>,
}

/// `browse.stat`: `getattr` for one path.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct FileStat {
    pub path: String,
    pub ino: u64,
    pub kind: String,
    pub size: u64,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub nlink: u32,
    pub atime_ns: i64,
    pub mtime_ns: i64,
    pub ctime_ns: i64,
    #[schemars(with = "RdevSchema")]
    pub rdev: constellation_types::Rdev,
}

/// `browse.read`: `length: None` reads to end of file. The bytes arrive as
/// `Chunk` frames.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct BrowseReadParams {
    pub path: String,
    #[serde(default)]
    pub offset: u64,
    #[serde(default)]
    pub length: Option<u64>,
}

/// What [`OldContentsStatus::warning`] says.
pub const OLD_CONTENTS_WARNING: &str = "this node may show OLD file contents: the main node probably \
     lost changes in a power cut that this node already had. Do not open, change or save files on this \
     node; keep its state folder. See `constellation kept-aside`.";

/// `status.old_contents`: the node that took the writes gave numbers of its journal again after
/// a power cut, over changes that this node held. Kept for good in the state directory. That it
/// is absent is no proof that a node's contents are current.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct OldContentsStatus {
    /// What to tell the user.
    pub warning: String,
    /// The main node's epoch, the first time it was found.
    pub epoch: u64,
    /// The first journal number with another change, the first time.
    pub first_number: u64,
    /// When it was first found, in milliseconds since 1970.
    pub found_unix_ms: i64,
    /// How often it was found.
    pub times: u64,
    /// The changes held here that were then kept aside, all times together.
    pub kept_changes: u64,
    /// The note could not be read: the numbers above say nothing.
    #[serde(default)]
    pub error: Option<String>,
}

/// `status.kept_aside`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct KeptAsideStatus {
    pub count: u64,
    /// Changes the holder says it shipped that this node has not read in the
    /// log yet: not judged, so neither listed nor known to be there.
    #[serde(default)]
    pub not_yet_judged: u64,
    /// What those take of the state directory's disk: it grows while the node
    /// does not keep up with the log.
    #[serde(default)]
    pub not_yet_judged_bytes: u64,
    /// What the entries take of the state directory's disk.
    pub bytes: u64,
    /// How often, since this daemon started, a holder that had lost the end of its
    /// journal gave numbers again for other changes (the old ones are among the entries,
    /// unless the log has them).
    #[serde(default)]
    pub numbers_given_again: u64,
    /// The first of them, as `node:epoch:first-last operation path`.
    pub changes: Vec<String>,
    /// What could not be read; the counts are then not complete.
    #[serde(default)]
    pub error: Option<String>,
}

/// One kept change (`node.kept_aside`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct KeptAsideEntry {
    /// Names the entry to the export.
    pub id: String,
    /// The node that keeps it.
    pub kept_on: u64,
    /// The node whose program made the change, where the entry says.
    #[serde(default)]
    pub origin: Option<u64>,
    /// What the entry takes on the keeping node's disk.
    pub size: u64,
    /// The lease epoch and the journal seqs the change had; 0 where this
    /// node does not know them.
    pub epoch: u64,
    pub first: u64,
    pub last: u64,
    pub at_ms: i64,
    /// The log refused the request since.
    pub refused: bool,
    /// Operation and path, such as `create /a` or `rename /a -> /b`.
    pub changes: Vec<String>,
    /// Whether the bytes of the files the change wrote are in the bucket, asked
    /// at this listing: `in S3`; `not in S3, on this node's disk`; `not in S3`
    /// (the node that wrote them may still have them on its disk); `not
    /// checked` (the bucket did not answer); or empty (it wrote no content).
    /// The entry itself holds names and records only.
    #[serde(default)]
    pub contents: String,
    /// Of the entry as it is stored: another one as soon as it changes.
    #[serde(default)]
    pub fingerprint: String,
}

/// A kept change as the caller saw it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct KeptAsideSaved {
    /// [`KeptAsideEntry::id`].
    pub id: String,
    /// [`KeptAsideEntry::fingerprint`].
    pub fingerprint: String,
}

/// `node.kept_aside_save`, and `node.kept_aside_settle` once what that gave is
/// safe in a file.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct KeptAsideSettleParams {
    pub changes: Vec<KeptAsideSaved>,
    /// The caller knows that some of the content is in no file of the file
    /// system.
    #[serde(default)]
    pub only_copy: bool,
}

/// `node.kept_aside`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct KeptAsideList {
    pub entries: Vec<KeptAsideEntry>,
    /// As in `status.kept_aside`.
    #[serde(default)]
    pub not_yet_judged: u64,
}

/// `node.kept_aside_export`: the bytes of one file as the change wrote it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct KeptAsideExportParams {
    pub id: String,
    /// Which file, where the change wrote more than one.
    #[serde(default)]
    pub ino: Option<u64>,
}

/// `browse.write`: write `data` at `offset`. One bounded call per slice
/// (uploads are not streamed in this protocol version), so `data` plus
/// envelope must fit the 8 MiB frame limit.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct BrowseWriteParams {
    pub path: String,
    #[serde(default)]
    pub offset: u64,
    pub data: ByteBuf,
    /// Create the file if absent (mode from `create_mode`, else 0644).
    #[serde(default)]
    pub create: bool,
    #[serde(default)]
    pub create_mode: Option<u32>,
    /// Truncate to `offset + data.len()` after writing.
    #[serde(default)]
    pub truncate: bool,
}

/// `browse.write`'s result.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct WriteResult {
    pub written: u64,
    /// The file's size afterwards.
    pub size: u64,
}

/// `browse.mkdir`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct MkdirParams {
    pub path: String,
    #[serde(default)]
    pub mode: Option<u32>,
    /// Create missing parents too (`mkdir -p`).
    #[serde(default)]
    pub parents: bool,
}

/// `browse.rename`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RenameParams {
    pub from: String,
    pub to: String,
    /// Replace an existing target (`rename(2)` semantics); otherwise an
    /// existing target fails `EEXIST`.
    #[serde(default)]
    pub overwrite: bool,
}

/// `browse.delete`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct DeleteParams {
    pub path: String,
    /// Remove a directory and everything under it.
    #[serde(default)]
    pub recursive: bool,
}

/// What `browse.xattr` does. One method for all four because they share the
/// path and the plans that use it (34/35/36 scratch, prune and EA controls)
/// treat them as one surface.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub enum XattrOp {
    Get { name: String },
    List,
    Set { name: String, value: ByteBuf },
    Remove { name: String },
}

/// `browse.xattr`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct XattrParams {
    pub path: String,
    pub op: XattrOp,
}

/// `browse.xattr`'s result: `value` for `Get`, `names` for `List`, both
/// empty for `Set`/`Remove`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct XattrResult {
    pub value: Option<ByteBuf>,
    pub names: Vec<String>,
}

/// `peers.list`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct PeerListing {
    pub peers: Vec<PeerStatus>,
}

/// `pin.list`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct PinListing {
    pub pins: Vec<PinStatus>,
}

/// `designation.list`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct DesignationListing {
    pub designations: Vec<DesignationStatus>,
}

/// `designation.list_delegations`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct DelegationListing {
    pub delegations: Vec<DelegationStatus>,
}

/// `prune.list`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct PruneRootListing {
    pub roots: Vec<PruneRootStatus>,
}

/// `snapshot.create`'s result: the new snapshot's record, and the summary
/// `constellation snapshot create` prints.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct SnapshotCreated {
    pub detail: String,
    pub snapshot: SnapshotStatus,
}

/// `snapshot.list`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct SnapshotListing {
    pub snapshots: Vec<SnapshotStatus>,
}

/// One snapshot `snapshot.delete_many` did not delete, and why.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapshotRefusal {
    pub id: String,
    pub reason: String,
}

/// What deleting a set of snapshots would give back once GC has run (plan
/// 32 §6.1 `reclaim(D)`): the logical bytes and chunks no other snapshot
/// and not the live tree reference, as of the accounting index's commit
/// `as_of_seq`. While the index does not match the snapshots yet,
/// `building` is set (with `building_pct`) and `bytes`/`chunks` are 0 and
/// mean nothing: never a partial number.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ReclaimEstimate {
    pub bytes: u64,
    pub chunks: u64,
    pub as_of_seq: u64,
    pub as_of_ms: u64,
    pub building: bool,
    pub building_pct: u8,
    /// With `snapshot.reclaim`'s `list_chunks` (a test aid), the counted
    /// chunks' hashes (lowercase hex, sorted); `null` otherwise and while
    /// building.
    pub chunk_hashes: Option<Vec<String>>,
}

/// Logical bytes and the distinct chunks they are in.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SpaceAmount {
    pub bytes: u64,
    pub chunks: u64,
}

/// `snapshot.space` (plan 32 Step 5, ZFS's `usedby*`), logical bytes.
/// While the index does not match the snapshots yet, `building` is set
/// and every number is 0 and means nothing.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SpaceBreakdown {
    /// The path asked about; absent for the whole filesystem.
    pub path: Option<String>,
    pub building: bool,
    pub building_pct: u8,
    /// Apparent size of the live tree (or of the subtree).
    pub live_logical: u64,
    /// `usedbysnapshots`: what deleting every snapshot in scope returns.
    pub snapshots_total: SpaceAmount,
    /// Σ `USED`: chunks exactly one snapshot holds. Not the total: chunks
    /// two or more snapshots share are in nobody's `USED`.
    pub unique: SpaceAmount,
    /// Not live, held by two or more snapshots.
    pub shared_snapshots_only: SpaceAmount,
    /// In a snapshot and in the live tree: costs nothing extra.
    pub shared_with_live: SpaceAmount,
    /// Freed by snapshot deletion and presumed not yet collected
    /// (filesystem-wide even with a path).
    pub awaiting_gc: SpaceAmount,
    /// How long GC keeps freed chunks (`CONSTELLATION_GC_HORIZON_S`):
    /// what "awaiting GC" waits for.
    pub gc_horizon_ms: u64,
    /// **Estimate**: stored bytes per logical byte (e.g. 0.61), from the
    /// last GC round's census of `chunks/`; absent before any round wrote
    /// one. Show physical figures derived from it with `≈`.
    pub physical_ratio: Option<f64>,
    /// **Estimate**: `snapshots_total` in stored bytes (logical ×
    /// `physical_ratio`).
    pub physical_estimate: Option<u64>,
    pub as_of_seq: u64,
    pub as_of_ms: u64,
    /// A recheck of the live flags is pending a settled moment (the
    /// replica never was at one commit's state): the "shared with live"
    /// and "reclaimable" figures are an estimate until it runs.
    pub estimate_pending: bool,
}

/// `snapshot.space.verify`: the accounting index against a brute-force
/// walk of every snapshot (plan 32 §6.3).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SpaceVerified {
    /// Numbers that differ; 0 means the index is exact.
    pub mismatches: u64,
    /// One line per mismatch (the first 200).
    pub details: Vec<String>,
    pub snapshots: u64,
    /// Distinct chunks the snapshots reference.
    pub chunks: u64,
    pub as_of_seq: u64,
}

/// `snapshot.delete_many`'s result. `resolved` is every snapshot the
/// selectors named, in chain order; `deleted` the ids actually deleted
/// (always empty for a dry run); `refused` the ones that were not, with
/// the reason. `reclaim` is filled for a dry run (over the snapshots it
/// would delete, not the refused ones) and `None` otherwise, or when
/// accounting is off.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct SnapshotsDeleted {
    pub resolved: Vec<SnapshotStatus>,
    pub deleted: Vec<String>,
    pub refused: Vec<SnapshotRefusal>,
    pub reclaim: Option<ReclaimEstimate>,
}

/// `snapshot.hold`'s result: the summary line, and the snapshot as it now
/// stands.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct SnapshotHeld {
    pub detail: String,
    pub snapshot: SnapshotStatus,
}

/// `snapshot.policy.check` (plan 32 Step 5): parse a snapshot-schedule
/// expression and say what it means, without writing it anywhere.
///
/// `against` is a directory path: the policy is evaluated over that
/// directory's real snapshot rows, as if it were the directory's policy
/// (`policy_ino` = the path's current inode). `simulate_ms` is the
/// simulation horizon; absent, the daemon simulates until the policy's
/// count settles (`constellation_meta::snapsched::check`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapPolicyCheckParams {
    pub expr: String,
    #[serde(default)]
    pub against: Option<String>,
    #[serde(default)]
    pub simulate_ms: Option<u64>,
}

/// Where a policy expression fails to parse: the byte offset of the
/// token at fault (for a caret under it) and why.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PolicyErrorInfo {
    pub offset: u64,
    pub message: String,
}

/// Why retention keeps a snapshot, in the uniform four-key shape
/// `constellation_meta::snapsched::Reason` serializes to: `kind` is
/// `tier` (with `every`, e.g. `"1h"`), `last` (with `last`, the `n` of
/// `last=n`), `held` (with `held_by`, the owner if recorded), `grace`, or
/// `not_candidate` (manual, or another root's).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapReason {
    pub kind: String,
    pub every: Option<String>,
    pub last: Option<u32>,
    pub held_by: Option<String>,
}

/// One real snapshot's fate under a checked policy: its identity, the
/// facts retention read (`origin`, `policy_ino`, `held`, `held_by`,
/// `created_unix_ms`), and the verdict. `keep: false` means the policy,
/// were it set on that directory, would expire it; `reasons` is empty
/// exactly then. `expires_unix_ms` is the display forecast (absent when
/// kept forever or already expired).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapVerdict {
    pub id: String,
    pub path: String,
    pub name: String,
    pub created_unix_ms: i64,
    pub origin: String,
    pub policy_ino: u64,
    pub held: bool,
    pub held_by: Option<String>,
    pub keep: bool,
    pub reasons: Vec<SnapReason>,
    pub expires_unix_ms: Option<i64>,
}

/// `snapshot.policy.check`'s `against`: the directory's snapshots, how
/// many the policy would expire, and every verdict, oldest first.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapPolicyAgainst {
    pub path: String,
    pub policy_ino: u64,
    pub snapshots: u32,
    pub would_expire: u32,
    pub verdicts: Vec<SnapVerdict>,
}

/// `snapshot.policy.check`'s result. A parse error is a *result*
/// (`ok: false`, `error` set, everything else empty), not a failed call:
/// checking an expression that turns out invalid is the method working.
///
/// `simulated_count` is the policy's own snapshots alive after
/// `simulate_horizon_ms` of simulated schedule (over the `against`
/// directory's history when given, an empty one otherwise);
/// `simulate_truncated` means the simulation hit its work limits before
/// the horizon (a policy that keeps most of what it creates, or a very
/// fine cadence), and the count is where it stopped:
/// `simulate_reached_ms` after the start, always set alongside
/// `simulated_count`. `steady_state_bound` is the plan's upper bound, absent for a
/// policy with a `*` tier.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapPolicyCheckResult {
    pub ok: bool,
    pub canonical: Option<String>,
    pub error: Option<PolicyErrorInfo>,
    pub warnings: Vec<String>,
    pub steady_state_bound: Option<u64>,
    pub simulated_count: Option<u64>,
    pub simulate_horizon_ms: Option<u64>,
    pub simulate_truncated: bool,
    pub simulate_reached_ms: Option<u64>,
    pub against: Option<SnapPolicyAgainst>,
}

/// `snapshot.policy.simulate` (plan 32 Step 2 "Simulation", Step 7.4):
/// run `expr` forward for `horizon_ms` from the daemon's clock, over the
/// snapshots of `path` (as that directory's policy) or over nothing.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapPolicySimulateParams {
    #[serde(default)]
    pub path: Option<String>,
    pub expr: String,
    pub horizon_ms: u64,
}

/// `snapshot.policy.simulate`'s result: `constellation_meta::snapsched::
/// Timeline`, field for field (its docs are the reference). The daemon's
/// clock only places the synthetic future ticks; `now_unix_ms` says
/// which instant that was.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapTimeline {
    pub policy: String,
    pub policy_ino: u64,
    pub paused: bool,
    pub now_unix_ms: i64,
    pub horizon_unix_ms: i64,
    pub cadence: Option<String>,
    pub snapshots: Vec<SnapTimelineEntry>,
    pub counts: Vec<SnapCountPoint>,
    pub created: u32,
    pub expired: u32,
    pub final_count: u32,
    pub steady_state_bound: Option<u64>,
    pub truncated: bool,
}

/// One snapshot of a [`SnapTimeline`]: an existing one, or one the
/// simulation invented (`synthetic`, named as the scheduler would name
/// it).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapTimelineEntry {
    pub id: String,
    pub created_unix_ms: i64,
    pub synthetic: bool,
    pub candidate: bool,
    pub held: bool,
    pub held_by: Option<String>,
    pub keep: bool,
    pub reasons: Vec<SnapReason>,
    pub expires_unix_ms: Option<i64>,
    pub expired_unix_ms: Option<i64>,
}

/// One step of a [`SnapTimeline`]'s count-over-time series: every live
/// snapshot (`total`) and the policy's own (`candidates`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnapCountPoint {
    pub at_unix_ms: i64,
    pub total: u32,
    pub candidates: u32,
}

/// `snapshot.refs`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RefHashes {
    pub hashes: Vec<String>,
}

/// `cache.list`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct CacheEntryListing {
    pub entries: Vec<CacheEntryStatus>,
}

/// `view.list`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ViewListing {
    pub views: Vec<ViewInfo>,
    /// The daemon shuts down (drains and exits) once its last view is
    /// gone; `false` for one that keeps serving with none (`constellation
    /// serve`). A `umount` waits for the exit only when this is set.
    #[serde(default)]
    pub exits_when_empty: bool,
    /// By view id, what views that have ended lost as they closed: writes that
    /// could not be published. A `umount` that waited for its view's end learns
    /// it here.
    #[serde(default)]
    pub lost: BTreeMap<u64, String>,
    /// Another at each start of the daemon, an in-place upgrade included: a
    /// view id of one start says nothing about the views of the next.
    #[serde(default)]
    pub incarnation: u32,
    /// A handover is under way: it takes views out of the listing that have not
    /// ended and go on in the next daemon.
    #[serde(default)]
    pub upgrading: bool,
}

/// `node.ops` (plan 31 §6.10): the operation watchdog's registry.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct OpsParams {
    /// Only operations at least this old.
    #[serde(default)]
    pub min_age_s: Option<u64>,
    /// Only this view's operations (by id, as `view.list` shows it).
    #[serde(default)]
    pub view: Option<u64>,
}

/// `node.ops`'s result: the operations in flight (at least `min_age_s`
/// old, of `view` if named), oldest first, and the same per view.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct OpsReport {
    /// Operations in flight (after the filters).
    pub in_flight: u64,
    /// Of them, reported as stalled (older than `stall_threshold_s`).
    pub stalled: u64,
    /// The age of the oldest non-blocking one.
    pub oldest_s: u64,
    pub stall_threshold_s: u64,
    /// The operations, oldest first, at most `OPS_LIST_MAX` of them
    /// (`truncated` says whether there were more).
    pub ops: Vec<OpEntry>,
    pub truncated: bool,
    /// Per view (by id), with its labels; operations of no view are under
    /// `view: null`. Counts cover all matching operations, not only the
    /// listed ones.
    pub views: Vec<ViewOps>,
}

/// The most operations `node.ops` lists (the counts are never capped).
pub const OPS_LIST_MAX: usize = 1000;

/// One operation in flight, as `node.ops` lists it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct OpEntry {
    pub op: String,
    /// The inode it is about (0: a view-wide operation).
    pub ino: u64,
    pub age_s: u64,
    /// What the handler last noted it was waiting on.
    pub stage: String,
    /// The OS thread handling it.
    pub tid: u32,
    /// A blocking lock request: unbounded by design, not a stall.
    pub blocking: bool,
    /// The watchdog has reported it as stalled.
    pub stalled: bool,
    /// The view (by id) it belongs to.
    pub view: Option<u64>,
}

/// One view's share of `node.ops`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ViewOps {
    pub view: Option<u64>,
    /// The view's full label map (`view.list`'s).
    pub labels: BTreeMap<String, String>,
    pub in_flight: u64,
    pub stalled: u64,
    pub oldest_s: u64,
}

/// The host lifecycle events of plan 31 §10, as a wire type
/// (`Suspending`'s deadline is relative: an `Instant` does not cross
/// processes).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub enum LifecycleEventSpec {
    Foreground,
    Background,
    Suspending { deadline_in_ms: u64 },
    Resumed,
    NetworkChanged { reachable: bool, metered: bool },
    LowPower,
}

/// `node.lifecycle`: inject a host lifecycle event (harness / desktop).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct LifecycleParams {
    pub event: LifecycleEventSpec,
}

/// Plan 31 C8: the engine's lifecycle, as `node.status` reports it and
/// `node.lifecycle` answers: the profile it runs, what the host last said,
/// and what is in force because of both.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct LifecycleStatus {
    /// The engine profile's modes: `p2p` (`listen`/`dial-only`/`off`),
    /// `leases` (`hold`/`forward-only`), `uploads`
    /// (`always`/`unmetered-only`), `background`
    /// (`continuous`/`on-demand`).
    pub profile: BTreeMap<String, String>,
    /// `foreground`, `background`, `suspending` or `suspended`.
    pub state: String,
    /// The host asked for reduced background work (until the next
    /// `Foreground` or `Resumed`).
    pub low_power: bool,
    /// The last `NetworkChanged` (reachable and unmetered until one says
    /// otherwise).
    pub network_reachable: bool,
    pub network_metered: bool,
    /// In force: the authority core never takes the lease from a live
    /// holder (the profile's `forward-only`, or a suspension).
    pub forward_only: bool,
    /// In force: the core takes no lease at all (a suspension).
    pub suspended: bool,
    /// In force: opportunistic chunk uploads hold (`unmetered-only` on a
    /// metered network), and how often the hold deferred one.
    pub uploads_held: bool,
    pub upload_deferrals: u64,
    /// In force: GC, prune, digests, pin refreshes, registry and
    /// designation polls are paused.
    pub background_paused: bool,
    /// The P2P endpoint admits inbound connections / takes part in
    /// gossip (both false without P2P; a suspension refuses both, and
    /// only this node's own requests dial out).
    pub p2p_accepts_inbound: bool,
    pub p2p_gossip: bool,
    /// Lifecycle events applied since the engine started, and the last.
    pub events: u64,
    pub last_event: Option<String>,
    pub last_suspend: Option<SuspendReport>,
    pub last_resume: Option<ResumeReport>,
}

/// What a `Suspending` achieved by its deadline.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SuspendReport {
    pub deadline_ms: u64,
    pub elapsed_ms: u64,
    /// Every step finished before the deadline.
    pub within_deadline: bool,
    /// Views open, and published by their `sync_view` barrier; one line
    /// per view that failed or did not finish in time.
    pub views: u64,
    pub views_synced: u64,
    pub view_errors: Vec<String>,
    /// The flush — every pending chunk up, the journal shipped, the lease
    /// released — finished; why not, when it did not.
    pub flushed: bool,
    pub flush_error: Option<String>,
    /// This node held no lease once the steps ran.
    pub lease_released: bool,
    /// What is left for after the resume (0 and 0 after a clean flush).
    pub journal_backlog: u64,
    pub pending_uploads: u64,
    /// P2P connections closed by the quiesce.
    pub p2p_connections_closed: u64,
}

/// What a `Resumed` did.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ResumeReport {
    pub elapsed_ms: u64,
    /// The engine was suspended (a `Resumed` without one changes nothing).
    pub was_suspended: bool,
    /// The P2P endpoint admits connections again and re-dialed its peers.
    pub p2p_resumed: bool,
}

/// `node.lifecycle`'s answer: the event, applied, and the lifecycle it
/// left (with the suspension's or resumption's own report).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct LifecycleReport {
    pub event: LifecycleEventSpec,
    /// The engine applied it before this answer (false: still applying
    /// well past a suspension's deadline). Lifecycle events are the
    /// host's, so an `EngineHost` delivers each to all its engines.
    pub applied: bool,
    pub status: LifecycleStatus,
}

/// Where `node.handoff` sends the FUSE sessions (plan 31 §6.11).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub enum HandoffTarget {
    /// The in-place upgrade of plan 31 C4b (`constellation daemon
    /// --upgrade`): the daemon `exec`s `binary` (default: the executable it
    /// was started from, as it is on disk now) with every session, its
    /// lock and its control listener inherited, under the same pid. Needs
    /// no descriptor; every mounted view goes (`views` must be empty) and
    /// the handover's own bounded drain applies (`drain_timeout_ms` must be
    /// absent).
    Exec {
        #[serde(default)]
        binary: Option<PathBuf>,
    },
    /// Plan 37 §8: hand the sessions of `views` (all when empty) to
    /// another process — a CSI engine pod's replacement — in the phases of
    /// [`HandoffPhase`], driven step by step by the node plugin. The sender
    /// is the serving daemon (`Prepare`, `Transfer`, `Commit`, `Abort`);
    /// the receiver a standby `constellation serve --handoff-socket`
    /// (`Receive`, `Seal`, `Status`). `Transfer` and `Receive` carry a
    /// descriptor (see [`HandoffPhase`]).
    Socket,
}

impl Default for HandoffTarget {
    fn default() -> Self {
        HandoffTarget::Exec { binary: None }
    }
}

/// The steps of a [`HandoffTarget::Socket`] handoff (plan 37 §8). Every
/// sender step before `Commit` is undone by `Abort`; the state dir's lock
/// decides which process serves, so the two never serve at once (the
/// receiver serves only once it holds the lock, the sender gives it up
/// only by exiting after `Commit`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum HandoffPhase {
    /// Sender, §8 steps 1-3: stop reading every session, drain what was
    /// accepted (bounded by `drain_timeout_ms`), publish pending writes and
    /// export the handle tables. Nothing leaves the process; until
    /// `deadline_ms` passes without a `Commit` (then the sender aborts on
    /// its own: a plugin that died must not leave the mounts stalled).
    Prepare,
    /// Sender, §8 step 4: write one record per prepared view, each with its
    /// `/dev/fuse` descriptor, onto the unix stream socket attached to the
    /// request (`crate::handoff_wire`), then an end mark. The sender keeps
    /// its own copies until `Commit` or `Abort`.
    Transfer,
    /// Sender, §8 step 6: mark the state dir committed, close the views,
    /// stop the engine without draining it (the receiver is the same node
    /// on the same state dir: it ships the journal and the pending uploads
    /// and re-adopts the lease) and exit, which frees the state dir for the
    /// receiver. Refused once `Prepare`'s `deadline_ms` has passed. The
    /// point of no return.
    Commit,
    /// Sender: serve every prepared session again, in place. A no-op when
    /// nothing is prepared.
    Abort,
    /// Receiver: read records and their descriptors, exactly as a
    /// `Transfer` wrote them, from the unix stream socket attached to the
    /// request (`crate::handoff_wire`), and hold them without serving them.
    Receive,
    /// Receiver: every record is in; take the state dir as soon as the
    /// sender has freed it, start the node and resume every view (§8 step
    /// 5). Answered at once; `Status` follows it. Past `deadline_ms` with no
    /// commit by the sender, the receiver gives up; once the sender has
    /// committed it waits for the state dir without a bound.
    Seal,
    /// Receiver: where the adoption stands ([`HandoffReport::state`]).
    Status,
    /// Either side, before `Prepare` (37-k6a): the credentials an engine
    /// pod got through `fs.unlock` (plan 37 §9) cross to its standby, which
    /// has no other way to get them — nothing is in its pod spec or
    /// environment, and the node plugin may have restarted since it last
    /// held them. The sender writes them as one frame onto the unix stream
    /// socket attached to the request (`crate::handoff_wire::write_secret`;
    /// an empty frame when it holds none), the receiver reads that frame
    /// from the socket attached to its own request, checks the credentials
    /// against the bucket and pre-opens its backend with them. Nothing
    /// pauses: no session stops for it. A standby started `--await-unlock`
    /// refuses `Receive` until it has them.
    Credentials,
}

/// `node.handoff` (plan 31 §6.11). With [`HandoffTarget::Socket`] every
/// request names its [`HandoffPhase`], and `Transfer`/`Receive` carry a
/// descriptor and need a transport with fd passing; [`HandoffTarget::Exec`]
/// (the default) takes no phase and no descriptor.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HandoffParams {
    #[serde(default)]
    pub target: HandoffTarget,
    #[serde(default)]
    pub views: Vec<u64>,
    /// How long to wait for in-flight operations to drain.
    #[serde(default)]
    pub drain_timeout_ms: Option<u64>,
    /// `Socket` only: which step this request is.
    #[serde(default)]
    pub phase: Option<HandoffPhase>,
    /// `Prepare`: how long the sender stays prepared without a `Commit`
    /// before it aborts on its own (and after which it refuses one).
    /// `Seal`: how long the receiver waits for the sender to commit before
    /// it gives up (dropping what it received).
    #[serde(default)]
    pub deadline_ms: Option<u64>,
}

/// Where a [`HandoffTarget::Socket`] handoff stands, on either side.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum HandoffState {
    /// Sender: serving, nothing prepared (also after an `Abort`).
    Serving,
    /// Sender: sessions stopped and exported, still held here.
    Prepared,
    /// Sender: records written; its copies still held.
    Transferred,
    /// Sender: committed, exiting.
    Committed,
    /// Receiver: waiting for records (`received` so far).
    Standby { received: u64 },
    /// Receiver: sealed, waiting for the state dir or starting the node.
    Sealed,
    /// Receiver: serving the views it resumed (failed ones listed in
    /// `failed`: their sessions ended).
    Resumed { failed: Vec<String> },
    /// Receiver: gave up (aborted, or the deadline passed); it exits.
    Failed { reason: String },
}

/// One session handed over.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HandedOffView {
    pub id: u64,
    pub mountpoint: String,
    /// Open handles exported with it.
    pub handles: u64,
    /// The transport its connection is served over (`dev_fuse`: the only
    /// one that can be handed over, plan 38 §3(e)).
    pub transport: String,
}

/// `node.handoff`'s result: answered once the sessions are detached; the
/// receiving image then serves them (for `Exec`, `node.status` reports
/// `handover.generation` one higher).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HandoffReport {
    /// A human-readable summary (the old `Upgrade` answer).
    pub detail: String,
    pub views: Vec<HandedOffView>,
    /// `Socket` only: the state the step left.
    pub state: Option<HandoffState>,
    /// How long the step took.
    pub elapsed_ms: u64,
}

/// One sample of `stats.subscribe`: named counters (monotonic) and gauges
/// (instantaneous), the same names `/metrics` exports.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct StatsSample {
    pub unix_ms: u64,
    pub counters: BTreeMap<String, u64>,
    pub gauges: BTreeMap<String, f64>,
}

/// `stats.subscribe`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct StatsSubscribeParams {
    /// Sampling period; the server clamps it to at least 100 ms.
    #[serde(default = "default_interval_ms")]
    pub interval_ms: u64,
}

fn default_interval_ms() -> u64 {
    1000
}

impl Default for StatsSubscribeParams {
    fn default() -> Self {
        StatsSubscribeParams {
            interval_ms: default_interval_ms(),
        }
    }
}

/// `events.subscribe`: which topics to receive (empty: all). Topic names are
/// dotted, e.g. `view.mounted`, `peer.connected`, `lease.acquired`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct EventsSubscribeParams {
    #[serde(default)]
    pub topics: Vec<String>,
}

/// One item of `events.subscribe`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ControlEvent {
    pub unix_ms: u64,
    pub topic: String,
    pub data: JsonValue,
}

// --- fs.* : the filesystem registry (`Manager`'s API) -----------------------

/// One registered filesystem.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FsInfo {
    pub uuid: String,
    pub name: Option<String>,
    pub bucket: String,
    pub prefix: String,
    pub chunk_size: u32,
    pub compression: String,
    pub e2e: bool,
    pub write_mode: String,
    /// Whether this daemon has the credentials to open it (`fs.unlock`).
    pub unlocked: bool,
    /// The daemon's own filesystem only (0 elsewhere): how many times
    /// `fs.unlock` has set the S3 credentials its engine signs with (0:
    /// it signs with the environment's AWS chain), and the newest of those
    /// generations a signed S3 request has used. The two are equal once a
    /// rotation has reached the running S3 clients (plan 37 K6a).
    pub credentials_generation: u64,
    pub credentials_in_use: u64,
}

/// `fs.list`'s result.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FsListing {
    pub filesystems: Vec<FsInfo>,
}

/// `fs.create`, **idempotent** by `(bucket, prefix)`: matching parameters
/// return the existing uuid; different parameters for an existing
/// `(bucket, prefix)` fail with a `Code` (`EEXIST`/`EINVAL`), never silently
/// reuse or change the filesystem.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FsCreateParams {
    #[serde(default)]
    pub name: Option<String>,
    pub bucket: String,
    #[serde(default)]
    pub prefix: String,
    #[serde(default)]
    pub endpoint: Option<String>,
    #[serde(default)]
    pub region: Option<String>,
    #[serde(default)]
    pub chunk_size: Option<u32>,
    #[serde(default)]
    pub compression: Option<String>,
    #[serde(default)]
    pub e2e: bool,
    #[serde(default)]
    pub write_mode: Option<String>,
}

/// `fs.create`'s result.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FsCreated {
    pub uuid: String,
    /// False when the call matched an existing filesystem.
    pub created: bool,
}

/// `fs.import`: register a filesystem from a document `fs.export` made.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FsImportParams {
    pub document: String,
    /// Register under this name instead of the document's.
    #[serde(default)]
    pub name: Option<String>,
}

/// `fs.export`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FsExportParams {
    /// A registered name or a uuid.
    pub fs: String,
}

/// `fs.export`'s result: a self-contained registry document (TOML text).
/// Admin-only because it may name credentials sources.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FsExportDocument {
    pub document: String,
}

/// `fs.passwd`: change an end-to-end passphrase.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FsPasswdParams {
    pub fs: String,
    pub old_passphrase: Secret,
    pub new_passphrase: Secret,
}

/// `fs.doctor`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FsDoctorParams {
    /// One filesystem, or all registered when absent.
    #[serde(default)]
    pub fs: Option<String>,
}

/// One registry consistency check.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FsDoctorCheck {
    pub fs: String,
    pub check: String,
    pub ok: bool,
    pub detail: String,
}

/// `fs.doctor`'s result.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FsDoctorReport {
    pub checks: Vec<FsDoctorCheck>,
}

/// Runtime credentials for `fs.unlock` (plan 31 §9.8). Every field is a
/// [`Secret`]; the daemon holds them in memory only.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct UnlockCredentials {
    #[serde(default)]
    pub access_key_id: Option<Secret>,
    #[serde(default)]
    pub secret_access_key: Option<Secret>,
    #[serde(default)]
    pub session_token: Option<Secret>,
    #[serde(default)]
    pub e2e_passphrase: Option<Secret>,
}

/// `fs.unlock`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FsUnlockParams {
    pub fs: String,
    pub credentials: UnlockCredentials,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::{Blob, Encoding};

    /// Any one count is enough for a node not to say `nothing pending`.
    #[test]
    fn every_unshipped_count_shows_as_pending() {
        type Set = fn(&mut UnshippedReport);
        let kinds: [(Set, &str); 6] = [
            (|u| u.journal = 7, "7 journal row(s)"),
            (|u| u.uploads = 7, "7 chunk(s) not uploaded"),
            (|u| u.replays = 7, "7 operation(s) to run again"),
            (
                |u| u.held_for_others = 7,
                "7 transaction(s) held for other nodes",
            ),
            (
                |u| u.awaiting_log = 7,
                "7 operation(s) another node answered",
            ),
            (
                |u| u.unpublished = 7,
                "7 file(s) whose writes could not be published",
            ),
        ];
        let mut all = UnshippedReport::default();
        assert_eq!(pending_line(Some(&all), &[]), "nothing pending");
        for (set, what) in kinds {
            let mut one = UnshippedReport::default();
            set(&mut one);
            set(&mut all);
            assert_eq!(
                pending_line(Some(&one), &[]),
                format!("not in S3 yet: {what}")
            );
            assert!(pending_line(Some(&all), &[]).ends_with(what));
        }
        // An operation set aside is on its way nowhere: it has a sentence of its own.
        let one = UnshippedReport {
            set_aside: 7,
            ..Default::default()
        };
        let what = "7 operation(s) set aside";
        assert!(pending_line(Some(&one), &[]).starts_with(what));
        assert!(one.to_string().contains(what), "{one}");
        let one = UnshippedReport {
            not_yet_judged: 7,
            ..Default::default()
        };
        let line = pending_line(Some(&one), &[]);
        assert!(line.starts_with("7 change(s) that this node has not read in S3 yet"));
        assert!(!line.contains("do not delete"), "{line}");
        all.set_aside = 7;
        assert!(pending_line(Some(&all), &[]).contains(&format!("; {what}")));
        assert!(pending_line(None, &[]).starts_with("unknown"));
        // (Nor is it nothing if a list could not be read.)
        let not_read = ["remote: damaged".to_string()];
        let line = pending_line(Some(&UnshippedReport::default()), &not_read);
        assert_eq!(line, "could not be read: remote: damaged");
        assert!(pending_line(Some(&all), &not_read).ends_with(&line));
        let unknown = pending_line(None, &not_read);
        assert!(unknown.starts_with("unknown") && unknown.ends_with(&line));
        // (Counts that a report leaves out were not read.)
        let mut report = serde_json::to_value(StatusReport::default()).unwrap();
        report.as_object_mut().unwrap().remove("unshipped");
        let report: StatusReport = serde_json::from_value(report).unwrap();
        assert!(pending_line(report.unshipped.as_ref(), &[]).starts_with("unknown"));
    }

    fn round_trip<T>(value: &T)
    where
        T: Serialize + serde::de::DeserializeOwned + std::fmt::Debug,
    {
        for enc in crate::proto::SUPPORTED_ENCODINGS {
            let blob = Blob::encode(enc, value).unwrap();
            let back: T = blob.decode().unwrap();
            // Compare through JSON: some result types have no PartialEq.
            assert_eq!(
                serde_json::to_value(value).unwrap(),
                serde_json::to_value(&back).unwrap(),
                "{enc:?}"
            );
        }
    }

    #[test]
    fn rich_types_survive_both_encodings() {
        round_trip(&ViewMountParams {
            subtree: "/a".into(),
            source: MountSource::Path {
                mountpoint: "/mnt/x".into(),
                opts: MountViewOpts::default(),
            },
            labels: [("pv".to_string(), "pvc-1".to_string())].into(),
            qos: ViewQos {
                max_inflight_ops: Some(8),
                max_staging_bytes: None,
            },
            confine_links: true,
        });
        round_trip(&ViewMountParams {
            subtree: "/".into(),
            source: MountSource::PreopenedFd {
                mountpoint: Some("/var/lib/kubelet/plugins/x/globalmount".into()),
                opts: MountViewOpts {
                    allow_other: true,
                    ..Default::default()
                },
            },
            labels: Default::default(),
            qos: Default::default(),
            confine_links: false,
        });
        round_trip(&BrowseWriteParams {
            path: "/f".into(),
            offset: 3,
            data: vec![0, 1, 2, 255].into(),
            create: true,
            create_mode: Some(0o600),
            truncate: false,
        });
        round_trip(&XattrParams {
            path: "/f".into(),
            op: XattrOp::Set {
                name: "user.x".into(),
                value: vec![9].into(),
            },
        });
        round_trip(&GcReport {
            report: JsonValue(serde_json::json!({"chunks": {"deleted": 3}, "ok": true})),
        });
        round_trip(&LifecycleParams {
            event: LifecycleEventSpec::NetworkChanged {
                reachable: true,
                metered: false,
            },
        });
        round_trip(&FsUnlockParams {
            fs: "f".into(),
            credentials: UnlockCredentials {
                access_key_id: Some(Secret::new("AKIA")),
                ..Default::default()
            },
        });
        round_trip(&ControlEvent {
            unix_ms: 1,
            topic: "view.mounted".into(),
            data: JsonValue(serde_json::json!({"id": 1})),
        });
    }

    /// A report from an engine without the field is a no, never a yes.
    #[test]
    fn a_status_that_does_not_say_that_the_leave_waits_means_it_does_not() {
        let mut said = serde_json::to_value(StatusReport {
            leave_waits_for_held: true,
            ..Default::default()
        })
        .unwrap();
        said.as_object_mut()
            .unwrap()
            .remove("leave_waits_for_held")
            .unwrap();
        let read: StatusReport = serde_json::from_value(said).unwrap();
        assert!(!read.leave_waits_for_held);
    }

    /// An answer without the field is refused, not read as "no fault".
    #[test]
    fn a_peer_status_must_say_whether_the_peer_is_unanswering() {
        let mut said = serde_json::to_value(PeerStatus::default()).unwrap();
        said.as_object_mut()
            .unwrap()
            .remove("heard_unanswering")
            .unwrap();
        assert!(serde_json::from_value::<PeerStatus>(said).is_err());
    }

    #[test]
    fn status_report_survives_postcard() {
        // The largest type, with a peer carrying a cooperative-cache source:
        // the shape that once carried `skip_serializing_if`, which postcard
        // cannot read back.
        let mut report = StatusReport {
            fs_uuid: "u".into(),
            backend: "s3".into(),
            ..Default::default()
        };
        report.spool.head_seq = 4;
        report.reship.tail_diverged = 3;
        report.reship.duration_ms_max = 280;
        report.p2p.peers.push(PeerStatus {
            node_id: 3,
            coop: Some(SourceStatus {
                id: "s3".into(),
                ..Default::default()
            }),
            ..Default::default()
        });
        let blob = Blob::encode(Encoding::Postcard, &report).unwrap();
        let back: StatusReport = blob.decode().unwrap();
        assert_eq!(back.fs_uuid, "u");
        assert_eq!(back.spool.head_seq, 4);
        assert_eq!(
            (back.reship.tail_diverged, back.reship.duration_ms_max),
            (3, 280)
        );
        let peer = &back.p2p.peers[0];
        assert_eq!(peer.node_id, 3);
        assert_eq!(peer.coop.as_ref().unwrap().id, "s3");
        let d = DelegationReport::default();
        let blob = Blob::encode(Encoding::Postcard, &d).unwrap();
        let _: DelegationReport = blob.decode().unwrap();
    }

    /// Postcard is positional: an attribute that changes which fields are
    /// written or how a variant is tagged corrupts the binary encoding.
    #[test]
    fn no_postcard_hostile_serde_attributes() {
        let source = include_str!("types.rs");
        let source = source.split("#[cfg(test)]").next().unwrap();
        for (n, line) in source.lines().enumerate() {
            let code = line.trim_start();
            if code.starts_with("//") {
                continue;
            }
            for bad in [
                "skip_serializing_if",
                "flatten",
                "serde(tag",
                "untagged",
                "serde(skip",
            ] {
                assert!(
                    !code.contains(bad),
                    "types.rs:{}: `{bad}` breaks postcard",
                    n + 1
                );
            }
        }
    }

    /// Plan 31 L1208 and plan 37 §5 spell `snapshot.create`'s hold as the
    /// owner string; the CLI spells it as a flag plus `held_by`. Both
    /// decode, resolve to the same `(held, owner)`, and survive postcard.
    #[test]
    fn both_spellings_of_hold_decode_to_the_same_request() {
        let shorthand: SnapshotCreateParams = serde_json::from_value(serde_json::json!({
            "selector": "/vol@pvc-1", "hold": "csi:content-uid"
        }))
        .unwrap();
        assert_eq!(
            shorthand.hold_request().unwrap(),
            (true, Some("csi:content-uid"))
        );
        let spelled_out: SnapshotCreateParams = serde_json::from_value(serde_json::json!({
            "selector": "/vol@pvc-1", "hold": true, "held_by": "csi:content-uid"
        }))
        .unwrap();
        assert_eq!(
            spelled_out.hold_request().unwrap(),
            shorthand.hold_request().unwrap()
        );
        // `held_by` alone is still a hold, and so is nothing at all not.
        let owner_only: SnapshotCreateParams = serde_json::from_value(serde_json::json!({
            "selector": "/vol@pvc-1", "held_by": "user:alicia"
        }))
        .unwrap();
        assert_eq!(
            owner_only.hold_request().unwrap(),
            (true, Some("user:alicia"))
        );
        let plain: SnapshotCreateParams =
            serde_json::from_value(serde_json::json!({"selector": "/vol@pvc-1"})).unwrap();
        assert_eq!(plain.hold_request().unwrap(), (false, None));
        let flag: SnapshotCreateParams =
            serde_json::from_value(serde_json::json!({"selector": "/v@s", "hold": true})).unwrap();
        assert_eq!(flag.hold_request().unwrap(), (true, None));
        // Two owners that disagree is a client bug, not a coin flip.
        let conflict: SnapshotCreateParams = serde_json::from_value(serde_json::json!({
            "selector": "/v@s", "hold": "csi:a", "held_by": "user:b"
        }))
        .unwrap();
        assert!(conflict.hold_request().is_err());
        // The JSON spelling is what plan 37 documents, and the positional
        // encoding carries the same pair losslessly.
        assert_eq!(
            serde_json::to_value(&shorthand).unwrap()["hold"],
            serde_json::json!("csi:content-uid")
        );
        assert_eq!(
            serde_json::to_value(&flag).unwrap()["hold"],
            serde_json::json!(true)
        );
        round_trip(&shorthand);
        round_trip(&spelled_out);
        round_trip(&plain);
    }

    #[test]
    fn json_defaults_let_short_requests_through() {
        let p: ViewMountParams = serde_json::from_value(serde_json::json!({
            "subtree": "/", "source": {"PreopenedFd": {}}
        }))
        .unwrap();
        assert!(!p.confine_links && p.labels.is_empty());
        let s: StatsSubscribeParams = serde_json::from_value(serde_json::json!({})).unwrap();
        assert_eq!(s.interval_ms, 1000);
    }
}
