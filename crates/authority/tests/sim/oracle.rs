//! Plan 43 C0: the commit-rule oracles' plumbing (the invariants I1, I2, I4
//! and I5 of the plan's §4), judged by the simulation and the models only —
//! the core carries no assert (C0 changes no behaviour).
//!
//! * I1 `acked_implies_committed`: every definitive answer is classified,
//!   **at the answering sequencer's emission**, by reading every node's
//!   store and the bucket's lease and log at that instant, independently of
//!   what the core claims ([`committed_at_answer`]). What a transaction
//!   carries must be the answer's own outcome (a completion for an
//!   acceptance, a refusal of that code for a refusal), and a requester's
//!   reply passed on is not judged but verified at the end of the run
//!   against the answer it passes on (plan 43 C2a).
//! * I2 `one_identity_per_op`: (b) no rid queued for execution on two nodes
//!   at once ([`IdentityLedger`]); (c) verbatim, at the end of the run
//!   (`run.rs`).
//! * I4 `unacked_fails_never_lands_late` and I5 `speculation_only_lone`: at
//!   the end of the run, from the logs this module keeps.
//!
//! Each oracle always counts; its strict flag (`SimConfig::strict_*`) only
//! decides whether a count fails the run.

use super::bus::Bus;
use super::clock::Clock;
use super::node::Shared;
use super::store::Bucket;
use constellation_authority::segment::{self, Segment};
use constellation_authority::{Event, NodeId, Replica, S3Result, Seq};
use constellation_meta::RowCommit;
use constellation_meta::{BackupTx, LogRecord, Meta, MutateOutcome, Rid};
use constellation_store_s3::LogStore;
use constellation_types::Code;
use replicix_objcas::{AckPolicy, Lease};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// `epoch -> (members other than the holder, through)` of a same-epoch
/// re-adoption's inherited tail (`Oracles::epoch_tails`).
pub type EpochTails = BTreeMap<u64, (Vec<NodeId>, u64)>;

/// `(epoch, backups, epoch hold)` of the tenure that appended a delegate's row.
pub type AppendTenure = (u64, Vec<NodeId>, bool);

/// The oracle's own copy of the roster install rule (ADR-50, S10-I1/I2):
/// what a node's core was told about its peers, from the registry reads it
/// was handed and the messages it received. Separate code from
/// `core/roster.rs`; `told_table` checks the two against the same cases.
#[derive(Debug, Default, Clone)]
pub struct Told {
    /// The restart this belongs to.
    pub incarnation: u32,
    installed: Option<u64>,
    listed: BTreeSet<NodeId>,
    read_only: BTreeSet<NodeId>,
    added: BTreeSet<NodeId>,
    incomplete: Option<u64>,
    heard: BTreeMap<NodeId, i64>,
    /// The first peer the core was told of since it last had none, and the
    /// node's journal tip when it was.
    pub flipped: Option<(NodeId, u64)>,
}

impl Told {
    /// A registry read, as the product installs it: an older (or the same)
    /// one is ignored, a complete one replaces the lists and drops a node
    /// heard from only if the read was issued after its message, an
    /// incomplete one only adds.
    pub fn read(
        &mut self,
        seq: u64,
        write_eligible: &[NodeId],
        read_only: &[NodeId],
        complete: bool,
        issued: i64,
    ) {
        if self.installed.is_some_and(|i| seq <= i) {
            return;
        }
        if complete {
            self.installed = Some(seq);
            self.listed = write_eligible.iter().copied().collect();
            self.read_only = read_only.iter().copied().collect();
            if self.incomplete.is_some_and(|i| i < seq) {
                self.incomplete = None;
                self.added.clear();
            }
            let listed = &self.listed;
            let added = &self.added;
            self.heard
                .retain(|n, at| listed.contains(n) || added.contains(n) || issued <= *at);
        } else {
            if self.incomplete.is_some_and(|i| seq <= i) {
                return;
            }
            self.incomplete = Some(seq);
            self.added.extend(write_eligible.iter().copied());
        }
    }

    /// A message from `from`: evidence of a writer unless the read lists it
    /// as read-only.
    pub fn hear(&mut self, from: NodeId, at: i64) {
        if !self.read_only.contains(&from) {
            self.heard.insert(from, at);
        }
    }

    /// Some peer of `me` the core was told of, if any.
    pub fn peer(&self, me: NodeId) -> Option<NodeId> {
        self.listed
            .iter()
            .chain(self.added.iter())
            .chain(self.heard.keys())
            .copied()
            .find(|n| *n != me)
    }

    fn flip(&mut self, me: NodeId, tip: u64) {
        match (self.peer(me), self.flipped) {
            (Some(p), None) => self.flipped = Some((p, tip)),
            (None, Some(_)) => self.flipped = None,
            _ => {}
        }
    }
}

/// An answer RootGroup committed by the group of the answerer's own epoch
/// (`Oracles::root_group_by_epoch`): the archive must carry `rid` as `want`
/// by the end of the run, unless an operator abandoned the group of `epoch`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EpochGroupAnswer {
    pub answerer: NodeId,
    pub rid: Rid,
    pub want: Option<Code>,
    pub epoch: u64,
    pub backups: Vec<NodeId>,
    /// How many of `backups` were judged to hold the row by their member
    /// copy of `epoch` alone (not by the acknowledged tail): the arm of the
    /// rule that `backup-two` seed 1152 used to pin.
    pub by_member_copy: usize,
}

/// One kept delegation table: `(at_ms, lease holder, table)`.
type TableAt = (
    u64,
    NodeId,
    Arc<constellation_meta::delegation::DelegationTable>,
);

/// Everything the oracles share in one run (`NodeEnv::oracles`).
/// `Oracles::own_stream_rows`'s value: `(epoch, node, journal seq)`.
pub type OwnStreamRow = (u64, NodeId, u64);

/// ADR-88: what the echo audit saw in a run (`Node::audit_echo_bounds`).
#[derive(Debug)]
pub struct EchoAudit {
    /// Forwards bound at an executor whose requester's promise is known.
    pub checked: u64,
    /// Bound forwards with no own-client promise (replays, best effort).
    pub unmatched: u64,
    /// The least slack seen: the requester's promise in true time less the
    /// executor's `run_by` in true time, ms (the margin when exact).
    pub min_slack_ms: i64,
    pub violations: Vec<String>,
}

impl Default for EchoAudit {
    fn default() -> Self {
        EchoAudit {
            checked: 0,
            unmatched: 0,
            min_slack_ms: i64::MAX,
            violations: Vec::new(),
        }
    }
}

/// `(run ms, (boot id, node wait ms), node, event)`.
pub type HandRecord = (u64, (u64, i64), u64, constellation_authority::HandEvent);

pub struct Oracles {
    pub bucket: Arc<Bucket>,
    /// Node id -> the node's current `Meta`, updated by every
    /// `NodeHandle::start_with` (a restart, with or without its journal).
    pub stores: Mutex<BTreeMap<NodeId, Arc<Meta>>>,
    /// ADR-50, `singleton_after_peer_known`: what each node's core was
    /// told about its peers (registry reads and the nodes it heard from),
    /// by the oracle's own copy of the install rule ([`Told`]), kept apart
    /// from `core/roster.rs`.
    pub told: Mutex<BTreeMap<NodeId, Told>>,
    /// ADR-50, `singleton_lag` (truth-based): when each node registered
    /// (the wait clock, ms), and the lag of every `Singleton` answer given
    /// while another node was registered: `(answerer, rid, lag_ms)`.
    pub joined_at: Mutex<BTreeMap<NodeId, tokio::time::Instant>>,
    pub singleton_lags: Mutex<Vec<(NodeId, Rid, i64)>>,
    /// Every answer, in emission order (the `AckLog`).
    pub acks: Mutex<Vec<AckEntry>>,
    pub identity: Mutex<IdentityLedger>,
    /// The first submission of each rid, with its tick.
    pub invokes: Mutex<Vec<(Rid, u64)>>,
    /// ADR-59: the rows a `repair drop-held` redid in place (they stood:
    /// the drop undid only what needed the lost content), each with the log
    /// head at its drop. A row the drop held back lands when the operator
    /// acts, like a replay it queued: I4's late-landing exemption.
    pub redone_heads: Mutex<BTreeMap<Rid, u64>>,
    invoked: Mutex<HashSet<Rid>>,
    /// One global, strictly increasing event counter: every emission
    /// judged, every in-doubt answer and every client invocation takes the
    /// next value, so "after" is exact on the single-threaded runtime.
    pub tick: AtomicU64,
    /// Answers whose requester-side mapping `(sequencer, req) -> rid` was
    /// missing (must be 0).
    pub acks_unmapped: AtomicU64,
    /// Per node: journal rows `Driver::note_journaled_refusals` read, and
    /// journal rows appended (the journal tip's growth). The first is
    /// what the second costs: linear when the refusal set is kept
    /// incrementally.
    pub journal_scan: Mutex<BTreeMap<NodeId, (u64, u64)>>,
    /// The transactions seen in the journals.
    pub journaled: Mutex<Journaled>,
    /// Whether every change of a node's refusal set is checked against a
    /// read of the whole journal (`SimConfig::refusal_crosscheck`).
    pub refusal_crosscheck: AtomicBool,
    /// Descriptions of I1 violations, in order (judged at emission, failed
    /// at the end of the run).
    pub i1_violations: Mutex<Vec<String>>,
    /// Over the segments that landed: see [`older_rows`].
    pub older_rows: Mutex<OlderRows>,
    /// Plan 43 §4, RootGroup by the epoch's configuration (maintainer,
    /// 2026-11-14): every answer committed by the group of the answerer's
    /// own epoch after the lease moved past it (`root_group_by_epoch`), in
    /// emission order. Each is an obligation the end of the run checks: the
    /// archive carries the rid with the answer's outcome, unless an
    /// operator's `GroupAbandoned` names the epoch.
    pub root_group_by_epoch: Mutex<Vec<EpochGroupAnswer>>,
    /// The changes a lease holder confirmed while its lease listed a backup.
    pub beside_backup: Mutex<Vec<BesideBackup>>,
    /// ADR-47, check 1: the root's refusals of ops under a non-stealable
    /// grant, the executions of non-stealable generations and every client
    /// submission, each with the tick it happened at.
    pub fence_audit: Mutex<FenceAudit>,
    /// Plan 43 C1-2: answers whose claim of a commit the judgement or the
    /// answering row's own class does not bear out (`check_claim`).
    pub claim_violations: Mutex<Vec<String>>,
    /// Outcomes the core answered a client with that no sequencer decided
    /// (`AnswerSource::None`: a node's own error): not judged.
    pub acks_unsourced: AtomicU64,
    /// Plan 43 C7b, I6: the lease-claim oracle (see [`LeaseClaims`]).
    pub leases: Arc<LeaseClaims>,
    /// Plan 46 M1.1: the tenure each delegate row `(gen, idx)` was appended
    /// in at a root, `(epoch, backups, epoch hold in force)`, recorded when
    /// the root appended it (the latest append wins: a successor's re-append
    /// of an unretired row is its own tenure's). A row off a delegate's
    /// stream or drained from a sealed tail is the appending tenure's; a row
    /// journaled by any other event is a re-journal and keeps its record.
    pub appended: Mutex<HashMap<(u64, u64), AppendTenure>>,
    /// The latest lease configuration landed in each epoch (`epoch ->
    /// backups`): a lone root that adds a backup later in its epoch commits
    /// the rows it appended by that backup's copy (the core counts the
    /// configuration as it is, not as it was at the append).
    pub epoch_backups: Arc<Mutex<BTreeMap<u64, Vec<NodeId>>>>,
    /// The group a same-epoch re-adoption's lease still names (`epoch ->
    /// (members other than the holder, through)`, from an inherited tail of
    /// the lease's own epoch, `Core::own_group_tail`): a restarted holder
    /// keeps its epoch and lists no backup, and the tail names the members
    /// whose copies of the epoch's journal through `through` a claimant
    /// collects. Dropped by a lease of the epoch that names no such tail.
    pub epoch_tails: Arc<Mutex<EpochTails>>,
    /// Plan 46 M1.1 step 5: the backup set of every lease version that
    /// landed (`config_version -> backups`; a version names one landing:
    /// every tenure starts above its predecessor's). A row keeps the rule of
    /// the configuration it was journaled in, so a `Group{Root}` row is
    /// judged by the set of its own version, whatever the lease lists now.
    pub version_backups: Arc<Mutex<BTreeMap<u64, Vec<NodeId>>>>,
    /// Nodes whose core holds a continuation epoch right now: a delegate's
    /// row their journal holds counts once a member holds it (plan 46 M1.4).
    pub epoch_holds: Mutex<BTreeSet<NodeId>>,
    /// Plan 46 M1.4 step 3: the highest journal seq of a continuation epoch
    /// each node's store has held as streamed speculation, ever seen: a
    /// member's copy that committed a delegate's row stays what committed it
    /// after the epoch ended and the copy was retired or stranded.
    pub streamed_seen: Mutex<BTreeMap<(NodeId, u64), u64>>,
    /// Plan 46 M1.4 step 4: the members of each continuation epoch's hold,
    /// as its owner's core named them (`Core::hold_roster`: the epoch's
    /// members and the nodes that acknowledged its journal). Only a member's
    /// store is a copy of the hold (the group is the owner and a member).
    pub hold_members: Mutex<BTreeMap<u64, BTreeSet<NodeId>>>,
    /// Plan 46 M1.1 step 3: the row-version oracle (see [`RowVersions`]).
    pub row_versions: Arc<Mutex<RowVersions>>,
    /// ADR-55/59 (lcres ruling B): the rows of a stream each node minted for
    /// itself as the root, as it journaled them while it held the lease:
    /// `(gen, idx) -> (epoch, node, journal seq)`, the first seen. A deposed
    /// root resumes such a stream to its successor, whose segment then
    /// carries the row (`history::check_session_order`'s resumed rows).
    pub own_stream_rows: Mutex<HashMap<(u64, u64), OwnStreamRow>>,
    /// Plan 46 M0.3: the run's reachability history (see `reach.rs`), the
    /// op each rid submitted (to find the delegate of its keys), and every
    /// unsettled `EIO` with what the history says of it.
    pub reach: Arc<super::reach::Reach>,
    pub ops: Mutex<HashMap<Rid, constellation_meta::MutateOp>>,
    pub unsettled: Mutex<Vec<Unsettled>>,
    /// Late-landing U1(a): rids whose in-doubt answer followed a failed
    /// tombstone with S3 cut at the requester over the withdraw window; a
    /// landing of one is `isolated-from-s3`, not an I4 violation.
    pub isolated_from_s3_rids: Mutex<BTreeSet<Rid>>,
    /// The holder's release after its drain, judged from the root's side
    /// (`Oracles::note_release_rows`), independent of the core's own counter.
    pub release_drain: Mutex<ReleaseDrain>,
    /// The causal cut (plan 30 M11): a delegate waited for an op's deps
    /// before executing, so a root refuses a stream batch for lacking them
    /// only when it was deposed without knowing it. Each refusal at the
    /// *current* root (the one holding the highest lease epoch written) is
    /// a delegate that executed ahead of its cause.
    pub causal_cut: Mutex<Vec<String>>,
    /// Plan 46 M1.3 step 4: the generations whose holder sent the root a
    /// release (a note on its stream: a row, or the cut a rowless release
    /// ends at; the latter leaves nothing in the log).
    pub sticky_released: Mutex<BTreeMap<u64, super::sticky::SentRelease>>,
    /// F1: the generations a delegate's release note reached the root for
    /// (or the root's own holder made one) before the end of the generation
    /// was applied there: such an end may be a cut the delegate reported
    /// (`LockGhost::check_landings`).
    pub released_before_end: Mutex<BTreeSet<u64>>,
    /// Handover requests that met a held row at the holder.
    pub handovers_over_held: AtomicU64,
    /// ADR-88 (stamps before the first forward): the promise of each own
    /// client op (its node's clock and the WAIT instant it may answer in
    /// doubt from), and the audit of every forward an echo bound
    /// (`echo_bound_true_time`).
    pub echo_promises: Mutex<BTreeMap<Rid, (Clock, constellation_authority::WaitMs)>>,
    pub echo_audit: Mutex<EchoAudit>,
    /// Plan 46 M1.3 step 15a (S4): the spans in which a holder's release
    /// waited on read-delegation recalls, per `(node, gen)`. Diagnostic only
    /// (`Unsettled::release_read_recall`).
    pub held_releases: Mutex<HeldReleases>,
    /// Plan 46 M1.3 step 15b (ADR-64): the spans in which a holder's cut
    /// waited for the read delegations under its subtrees
    /// (`Core::deleg_releases_cut`), the settles the roots answered at a cut
    /// (`Stats::settles_answered_at_cut`), the releases that held their note
    /// without a row (RC-1, `deleg_release_rowless_held`) and the executions
    /// a store fence refused under a cut (`deleg_exec_in_cut`, must be 0),
    /// over every incarnation.
    pub cut_releases: Mutex<HeldReleases>,
    /// W6: the sealed-tail gates' counters over every incarnation, the
    /// holders' released high-water and the rows the gates dropped as
    /// unacked (`check::gate_verdict`).
    pub gate: super::check::GateOracle,
    /// The longest time (wait clock, ms) each node held the lease with no
    /// backup listed although a peer could be one
    /// (`Core::backup_wanted_unlisted`), for `SimConfig::keeps_backups`.
    pub backup_gap_ms: Mutex<BTreeMap<NodeId, i64>>,
    pub answered_at_cut: std::sync::atomic::AtomicU64,
    pub rowless_held: std::sync::atomic::AtomicU64,
    pub exec_in_cut: std::sync::atomic::AtomicU64,
    /// The rest of ADR-64's counters (`deleg_cut_rowless_after`,
    /// `deleg_cut_left_to_claim`, `deleg_cut_repeated`, `deleg_cut_absorbed`).
    pub cut_rowless_after: std::sync::atomic::AtomicU64,
    pub cut_left_to_claim: std::sync::atomic::AtomicU64,
    pub cut_repeated: std::sync::atomic::AtomicU64,
    pub cut_absorbed: std::sync::atomic::AtomicU64,
    /// ADR-56: the root's handover requests and grants, stamped with the
    /// run's clock and with the stamping node's own wait clock
    /// (`Core::take_hand_events`): `handover_tenure` and `one_off_no_handover`
    /// judge them by the run's, `handover_inflight` by the node's wait clock
    /// (the one the core times an op's flight on), which starts again at a
    /// boot.
    pub hand_events: Mutex<Vec<HandRecord>>,
    /// The delegation table as the lease holder had it, each time it changed
    /// (`(at_ms, holder, table)`): the generation history (install, recall,
    /// end) that decides who owns an op's keys at each instant.
    pub tables: Mutex<
        Vec<(
            u64,
            NodeId,
            Arc<constellation_meta::delegation::DelegationTable>,
        )>,
    >,
    /// The nodes whose journal or replay queue rolled a rid back (ADR-55,
    /// I5 on the root's own stream: the row's rollback is the holder's, not
    /// a requester's shadow of its answer).
    pub rolled_back_nodes: Mutex<BTreeMap<Rid, BTreeSet<NodeId>>>,
    /// The numbers (epoch, first) that a takeover's claim named and a drop had taken out
    /// (`Core::take_claim_drops`): each has to be listed by a node that runs.
    pub claim_drops: Mutex<BTreeSet<(u64, u64)>>,
    /// R2 (`FaultKind::DarkOnAnswer`): what the probe saw.
    pub r2: Mutex<R2Probe>,
    /// R2X (ADR-75, `check::r2_dark_holder`): every run of a peer's forward
    /// by its executor, by rid (`Driver::note_peer_runs`).
    pub peer_execs: Mutex<BTreeMap<Rid, Vec<PeerExec>>>,
    /// ADR-87: the peer answers judged by I1r, the positions delivered and the
    /// forwards' answers seen by their requesters (`ackfix.rs`).
    pub ackfix: super::ackfix::Ledger,
    /// R2X (iv): when each node other than the executor first held a
    /// watched rid's outcome (reach ms).
    pub outcome_seen: Mutex<BTreeMap<Rid, BTreeMap<NodeId, u64>>>,
    /// R2X (iv): the rids whose stores are watched, with the executor, the
    /// reach ms the watch began, and whether it still runs (it ends once
    /// every other store has an entry; the record stays for (iv)).
    pub r2_watch: Mutex<BTreeMap<Rid, (NodeId, u64, bool)>>,
    /// ADR-81: every rid whose client heard an unsettled `EIO`, watched for
    /// a run after it (`check::no_late_execution`).
    pub eio_watch: Mutex<BTreeMap<Rid, EioWatch>>,
}

/// ADR-81: a rid whose client heard an unsettled `EIO` (its first), and the
/// first run of it by a store after that.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EioWatch {
    /// The requester and the `EIO`'s tick and instant (reach ms).
    pub node: NodeId,
    pub tick: u64,
    pub at_ms: u64,
    /// A store held the rid's run or a copy of it, or the archive a
    /// completion of it, at the `EIO`: a row that ran before it may still
    /// land (plan 43's ordering judges that).
    pub held_at_eio: bool,
    /// The first fresh run after the `EIO`: `(node, tick, reach ms)`.
    pub ran: Option<(NodeId, u64, u64)>,
    /// The first run after the `EIO` excused only by a copy (every holder
    /// held a copy, none the run): `(node, tick, reach ms)`. Counted, not
    /// judged.
    pub behind_copy: Option<(NodeId, u64, u64)>,
    /// The stores that hold the rid's run or a copy of it now, and which.
    holders: BTreeMap<NodeId, Hold>,
    /// Still watched: ends at the first fresh run (the verdict is fixed)
    /// or once the archive holds a completion of the rid (a later run is
    /// then a second execution, which exactly-once judges). A refusal ends
    /// nothing.
    on: bool,
}

/// ADR-81: what a holder of a watched rid holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Hold {
    Run,
    Copy,
}

/// ADR-81: whether `recs` carry the completion of `rid` (a refusal is no
/// run and no copy of one).
fn completes(recs: &[LogRecord], rid: Rid) -> bool {
    recs.iter()
        .any(|rec| matches!(rec, LogRecord::Completed { rid: c } if *c == rid))
}

/// ADR-81: whether `meta` holds a copy of a run of `rid` that is not its own
/// execution: a completion in a member copy, the holder's backup tail of any
/// epoch, or a delegate backup tail of any generation (a deposed root's row
/// rolled back from its journal survives there, and its successor re-ships
/// it). A read error counts as no copy (the stricter side).
pub fn holds_copy(meta: &Meta, rid: Rid) -> bool {
    meta.member_copy_completes(rid).unwrap_or(false)
        || meta
            .backup_tail_all()
            .is_ok_and(|tail| tail.iter().any(|t| completes(&t.records, rid)))
        || meta
            .deleg_backup_tail_all()
            .is_ok_and(|tail| tail.iter().any(|(_, t)| completes(&t.records, rid)))
}

/// ADR-81: whether `meta` holds a run of `rid` (its execution journaled or
/// applied, or a same-tenure execution; a refusal is none). `None`: the
/// store could not say.
pub fn holds_run(meta: &Meta, rid: Rid) -> Option<bool> {
    match meta.completed_outcome(rid) {
        Ok(Some(constellation_meta::CompletedOutcome::Executed { .. })) => Some(true),
        Ok(Some(constellation_meta::CompletedOutcome::Refused { .. }) | None) => {
            Some(meta.recent_outcome(rid).is_some())
        }
        Err(_) => None,
    }
}

/// R2X: whether `meta` holds `rid`'s outcome, executed or refused
/// (journaled or applied, `completed_outcome`), or a same-tenure execution.
/// A store that cannot say counts as holding it. Fail-closed in every
/// caller: a forward that arrives at a store holding it is no run, and for
/// (iv) an earlier sight (a refusal a root journaled while the holder was
/// dark included) is the stricter one.
pub fn holds_outcome(meta: &Meta, rid: Rid) -> bool {
    match meta.completed_outcome(rid) {
        Ok(Some(_)) | Err(_) => true,
        Ok(None) => meta.recent_outcome(rid).is_some(),
    }
}

/// R2X: a node ran a peer's forward: `holder` executed rid `rid` for
/// `from`'s non-settle forward routed by `routed_gen`, in the step at
/// `at_ms` (reach ms). Recorded only for a run in this node's own tenure
/// (`recent_outcome`, not from the log) of a forward its store had no
/// outcome of when it arrived.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerExec {
    pub holder: NodeId,
    pub from: NodeId,
    pub rid: Rid,
    pub routed_gen: u64,
    pub at_ms: u64,
}

/// R2 (`FaultKind::DarkOnAnswer`): a holder ran a peer's forward, its answer
/// was lost and the holder went dark. The run's times (ms) of what followed;
/// the end of the run fills `landed` and `late`. Diagnostic: no oracle reads
/// it.
#[derive(Debug, Default, Clone)]
pub struct R2Probe {
    pub holder: NodeId,
    pub fire: Option<super::node::DarkFire>,
    pub fired_at_ms: u64,
    /// When the peer told its client the rid's `EIO` (an in-doubt answer).
    pub eio_at_ms: Option<u64>,
    /// The peer's later op (`run::r2_later_op`): its rid, invoked and
    /// answered at (ms).
    pub later_op: Option<(Rid, u64, u64)>,
    /// When each node's store first held the rid's outcome, and whether
    /// from an applied log segment (`outcome_from_log`) then.
    pub visible_ms: BTreeMap<NodeId, (u64, bool)>,
    /// The rid's completion in the log at the end of the run (segment,
    /// record).
    pub landed: Option<(u64, usize)>,
    /// I4 named the rid (a late landing).
    pub late: bool,
    /// Late by the order check without the unrelated-op exemption.
    pub late_no_overtake: bool,
    /// R2X classified the rid `r2-dark-holder` (and whether only by the F
    /// tail), or why not (when its `EIO` was the non-stealable-holder class).
    pub classified: bool,
    pub f_tail: bool,
    pub miss: Option<String>,
}

/// The note a violation's description carries when `release_read_recall`.
pub const S4_MARK: &str = "release waited on read recalls";

/// Plan 46 M1.3 step 15a (S4): per `(node, gen)`, the spans `[start, end)` in
/// ms in which the node's release of the generation was held on read recalls
/// (`Core::deleg_releases_held`); a span still open has no end yet.
/// One span of a held release: its start and end (`None`: still open), in ms.
type Span = (u64, Option<u64>);

#[derive(Default, Debug)]
pub struct HeldReleases {
    /// Per `(node, gen, subtree)`; a held release is one span of the whole
    /// stream (`WHOLE`), a cut one span per subtree it covers.
    spans: BTreeMap<(NodeId, u64, u64), Vec<Span>>,
    /// The settles requesters sent: when, and how long they last at least.
    settles: Vec<(u64, u64)>,
}

/// The subtree key of a span that covers the whole stream.
const WHOLE: u64 = 0;

impl HeldReleases {
    /// `node` holds the releases of `held` at `now_ms`: spans open for the
    /// new ones and close for those that are no longer held.
    pub fn note(&mut self, node: NodeId, held: &[u64], now_ms: u64) {
        let keys: Vec<(u64, u64)> = held.iter().map(|&g| (g, WHOLE)).collect();
        self.note_keys(node, &keys, now_ms);
    }

    /// The same per subtree: `node` holds cuts over the `(gen, dir)` pairs of
    /// `open` at `now_ms`.
    pub fn note_keys(&mut self, node: NodeId, open: &[(u64, u64)], now_ms: u64) {
        for (&(n, gen, dir), spans) in self.spans.iter_mut() {
            if n == node && !open.contains(&(gen, dir)) {
                if let Some(last) = spans.last_mut().filter(|s| s.1.is_none()) {
                    last.1 = Some(now_ms);
                }
            }
        }
        for &(gen, dir) in open {
            let spans = self.spans.entry((node, gen, dir)).or_default();
            if spans.last().is_none_or(|s| s.1.is_some()) {
                spans.push((now_ms, None));
            }
        }
    }

    /// `n` settles were sent just now, each lasting at least `window_ms`.
    pub fn note_settles(&mut self, n: u64, now_ms: u64, window_ms: u64) {
        for _ in 0..n {
            self.settles.push((now_ms, window_ms));
        }
    }

    /// `(sent, those whose window overlapped a held release of any node)`:
    /// the sweep's check that the S4 window is reached at all.
    pub fn settle_counts(&self) -> (u64, u64) {
        let in_hold = self
            .settles
            .iter()
            .filter(|&&(at, w)| {
                self.spans
                    .values()
                    .flatten()
                    .any(|&(s, e)| s <= at + w && e.is_none_or(|e| e > at))
            })
            .count();
        (self.settles.len() as u64, in_hold as u64)
    }

    /// The longest closed span, in ms.
    pub fn longest_span_ms(&self) -> u64 {
        self.spans
            .values()
            .flatten()
            .filter_map(|&(s, e)| e.map(|e| e - s))
            .max()
            .unwrap_or(0)
    }

    /// How many spans were seen (the instrument's own check: a sweep that
    /// tells no S4 EIO says whether any release waited at all).
    pub fn spans(&self) -> usize {
        self.spans.values().map(Vec::len).sum()
    }

    /// Whether a held span of a generation the question rests on overlaps
    /// its window (`Unsettled::release_read_recall`).
    pub fn tags(&self, question: &super::reach::Question) -> bool {
        self.overlaps(&question_gens(question), question.from_ms, question.to_ms)
    }

    /// Whether a span of any of `gens` (on any node) overlaps
    /// `[from_ms, to_ms]`.
    pub fn overlaps(&self, gens: &BTreeSet<u64>, from_ms: u64, to_ms: u64) -> bool {
        self.first_overlap(from_ms, to_ms, |gen, _| gens.contains(&gen))
            .is_some()
    }

    /// Whether a cut span of one of the `(gen, subtree)` pairs the op's keys
    /// resolved to overlaps `[from_ms, to_ms]` (MUST-2: the strict S4 tag on
    /// the arm whose releases are never held).
    pub fn overlaps_subtrees(
        &self,
        subtrees: &BTreeSet<(u64, u64)>,
        from_ms: u64,
        to_ms: u64,
    ) -> bool {
        self.first_subtree_overlap(subtrees, from_ms, to_ms)
            .is_some()
    }

    /// The earliest overlapping span of one of `subtrees`, as `(its start,
    /// the node that holds it)`.
    pub fn first_subtree_overlap(
        &self,
        subtrees: &BTreeSet<(u64, u64)>,
        from_ms: u64,
        to_ms: u64,
    ) -> Option<(u64, NodeId, u64, u64)> {
        self.first_overlap(from_ms, to_ms, |gen, dir| subtrees.contains(&(gen, dir)))
    }

    /// The earliest overlapping span of any of `gens`, as `(its start, the
    /// node that holds it)`.
    pub fn first_gens_overlap(
        &self,
        gens: &BTreeSet<u64>,
        from_ms: u64,
        to_ms: u64,
    ) -> Option<(u64, NodeId, u64, u64)> {
        self.first_overlap(from_ms, to_ms, |gen, _| gens.contains(&gen))
    }

    fn first_overlap(
        &self,
        from_ms: u64,
        to_ms: u64,
        want: impl Fn(u64, u64) -> bool,
    ) -> Option<(u64, NodeId, u64, u64)> {
        self.spans
            .iter()
            .filter(|((_, gen, dir), _)| want(*gen, *dir))
            .flat_map(|((node, gen, dir), spans)| {
                spans
                    .iter()
                    .filter(move |&&(s, e)| s <= to_ms && e.is_none_or(|e| e > from_ms))
                    .map(move |&(s, _)| (s, *node, *gen, *dir))
            })
            .min()
    }
}

/// The generations a question's answer rests on: its owners' (a delegate's,
/// or each of a blocked set's) and those it awaits.
pub fn question_gens(question: &super::reach::Question) -> BTreeSet<u64> {
    let mut gens: BTreeSet<u64> = question.awaiting.iter().map(|&(_, g)| g).collect();
    for (_, owner) in &question.owners {
        match owner {
            super::reach::Owner::Delegate { gen, .. } => {
                gens.insert(*gen);
            }
            super::reach::Owner::Blocked(involved) => {
                gens.extend(involved.iter().map(|&(_, g)| g));
            }
            super::reach::Owner::Root => {}
        }
    }
    gens
}

/// The holder's release rows seen, and those journaled before the root had
/// appended the rows before them (`Oracles::note_release_rows`).
#[derive(Default)]
pub struct ReleaseDrain {
    pub checked: BTreeMap<(NodeId, u64), u64>,
    pub rows: u64,
    pub violations: Vec<String>,
}

/// Round 6 (review MUST-1): the strict S4 tag, one predicate on both arms. A
/// span of a release held on read recalls (the control) or of a cut waiting
/// for them (the fix) overlapped the `EIO`'s window, and the tag fires when
///  - `root_blocked`: the requester, asked of the root alone over
///    `[max(from, span start), at]`, was not `allowed` (a sequencer
///    reachable: the root that answers at the cut, or the control's own
///    failing to), and
///  - not `unshippable` (the named excuse, cut spans only): the holder
///    itself had no usable root from the span's start to the `EIO`, so the
///    cut row could not leave it.
#[derive(Debug, Clone)]
pub struct S4Span {
    pub start: u64,
    pub holder: NodeId,
    /// A cut span (the fix arm); else a held-release span (the control).
    pub cut: bool,
    pub root_blocked: bool,
    pub unshippable: bool,
    /// When a root appended the span's row (the cut row, or the held
    /// release's row), if it did by the `EIO`.
    pub appended: Option<u64>,
    /// The holder's first run with a root to ship to (itself, or one round
    /// trip of P2P), if any.
    pub holder_root: Option<(u64, u64)>,
}

impl S4Span {
    pub fn fires(&self) -> bool {
        self.root_blocked && !self.unshippable
    }

    /// The text of the per-EIO print.
    pub fn describe(&self) -> String {
        format!(
            "{} span of node {} from {} ms: the root judged for the requester over the span: {}; \
             row unshippable: {} (appended by a root: {:?}; the holder's root run: {:?})",
            if self.cut { "cut" } else { "held-release" },
            self.holder,
            self.start,
            if self.root_blocked {
                "blocked"
            } else {
                "allowed"
            },
            self.unshippable,
            self.appended,
            self.holder_root
        )
    }
}

/// An unsettled `EIO` (the client was told in doubt after its settle went
/// unanswered), and whether its requester was isolated (plan 46 M0.3).
#[derive(Debug, Clone)]
pub struct Unsettled {
    /// Main's verdict (before ADR-58's in-doubt amendment) was allowed: the
    /// excuses isolated-from-S3 and held-behind-lost-chunk read this.
    pub main_allowed: bool,
    /// How main's judgement (before the in-doubt fence) found a sequencer
    /// reachable, `None` when it found none: a `Root` here with a final
    /// `LeasePath` is a root the fence took out of the judgement.
    pub main_via: Option<super::reach::Via>,
    pub node: NodeId,
    pub rid: Rid,
    /// The tick of the in-doubt answer this `EIO` is (`Driver`'s
    /// `in_doubt` entry): R2X matches I4's first in-doubt answer by it.
    pub tick: u64,
    pub at_ms: u64,
    pub window_ms: u64,
    pub verdict: super::reach::Verdict,
    /// A non-stealable holder's refusal was held back for the op (it may
    /// have run there): I4's exception for an unreachable non-stealable
    /// holder, counted apart from the reachability classes and never a
    /// violation (`Stats::unsettled_nonstealable_holder`).
    pub designation_held: bool,
    /// Sync-on-silence C1: for an EIO of a generation tail the root could
    /// not reach, whether a strict member was silent before the delegate
    /// went down (`Reach::silence_class`).
    pub silence: Option<String>,
    /// Late-landing U1(a), `isolated-from-s3`: the settle could not write a
    /// tombstone over the op's inbox batch, and the requester's path to S3
    /// was cut over the whole withdraw window. The op may land after the
    /// `EIO`: allowed, counted apart from every reachability class.
    pub isolated_from_s3: bool,
    /// ADR-58 C3, `held-behind-lost-chunk`: the requester's settle was told the
    /// op's row waits behind a lost chunk (its word only; `count_unsettled`
    /// checks it against global truth).
    pub lost_chunk_label: bool,
    /// Global truth at the `EIO`: the sim's chunk ledger has a chunk that
    /// exists nowhere (lost from a disk, or dirty only on a node gone for
    /// good and in no bucket).
    pub chunk_lost: bool,
    /// Some node's ship plan held the rid's transaction (a poisoned chunk), or
    /// deferred it behind another node's pending upload, at the `EIO`; one
    /// that waits for the node's own upload does not count.
    pub plan_held: bool,
    /// Plan 46 M1.3 step 15a, S4 (diagnostic; no verdict reads it): a
    /// holder's release of a generation the question rests on waited on
    /// read-delegation recalls during `[from_ms, at]`.
    pub release_read_recall: bool,
    /// The earliest held or cut span of the owning stream (or of a subtree
    /// under the op's keys) overlapping the `EIO`'s window, and how the one
    /// predicate judged it (the same on both arms, `S4Span`).
    pub s4_span: Option<S4Span>,
    /// When the `EIO` was told (`tokio` time, as the drops' and the log's).
    pub at: tokio::time::Instant,
}

impl Unsettled {
    /// ADR-58 C3, `held-behind-lost-chunk`, judged at the run's end against
    /// global truth. The `EIO` of a rid whose sequencer was reachable (a
    /// would-be violation) is the class only if a chunk was lost at the
    /// `EIO` and either
    ///  - an operator's `repair drop-held` rolled the rid back at or after
    ///    the `EIO` (a drop before it ran when a sequencer could already
    ///    settle the rid), or
    ///  - the requester said so, some ship plan held the rid's transaction
    ///    (or deferred it behind another node's pending upload) at the `EIO`,
    ///    and the rid's outcome reached the log only after the first drop at
    ///    or after the `EIO`, or never:
    ///    a row that shipped by itself, with no drop, was not behind a lost
    ///    chunk.
    ///
    /// Nothing the run did elsewhere (a drop of another inode, an unrelated
    /// lost chunk, a landing before the first drop) converts anything.
    pub fn held_lost_chunk(
        &self,
        world: &super::chunks::ChunkWorld,
        archive: &ArchiveIndex,
    ) -> bool {
        // The negative control's other half (`AUTHORITY_SIM_LOST_CHUNK_TRUST_LABEL`,
        // with `AUTHORITY_SIM_LOST_CHUNK_LABEL_ALWAYS`): an oracle that takes
        // the requester's word. The sweeps must then show fewer violations
        // than the real oracle's: the checks below are what holds the line.
        if std::env::var_os("AUTHORITY_SIM_LOST_CHUNK_TRUST_LABEL").is_some() {
            return !self.main_allowed && self.lost_chunk_label;
        }
        if self.main_allowed || !self.chunk_lost {
            return false;
        }
        if world.rolled_back_from(self.rid, self.at) {
            return true;
        }
        self.lost_chunk_label
            && self.plan_held
            && match (
                archive.first_outcome_arrived(self.rid),
                world.first_drop_from(self.at),
            ) {
                (None, _) => true,
                (Some(landed), Some(drop)) => landed >= drop,
                (Some(_), None) => false,
            }
    }

    /// A key for counting the causes: `isolated`, or how a sequencer was
    /// reachable and what its core was busy with.
    pub fn cause(&self) -> String {
        if self.isolated_from_s3 {
            return "isolated-from-s3".into();
        }
        match &self.verdict {
            super::reach::Verdict::Isolated { why } if why.starts_with("requester") => {
                "isolated/requester stopped".into()
            }
            super::reach::Verdict::Isolated { .. } => "isolated".into(),
            super::reach::Verdict::NoSequencerInTime { why } => {
                use super::reach::{
                    CAUSE_HOLDER_IN_DOUBT, CAUSE_HOLDER_NOT_USABLE, CAUSE_NO_LEASE_READ_RETRY,
                    CAUSE_UNDER_ASK_CYCLE, CAUSE_UNDER_SETTLE_COMMIT, WHY_HOLDER_IN_DOUBT,
                    WHY_HOLDER_NOT_USABLE, WHY_NO_LEASE_READ_RETRY, WHY_UNDER_ASK_CYCLE,
                    WHY_UNDER_SETTLE_COMMIT,
                };
                if why.contains(WHY_HOLDER_IN_DOUBT) {
                    CAUSE_HOLDER_IN_DOUBT.into()
                } else if why.contains(WHY_HOLDER_NOT_USABLE) {
                    CAUSE_HOLDER_NOT_USABLE.into()
                } else if why.contains(WHY_UNDER_ASK_CYCLE) {
                    CAUSE_UNDER_ASK_CYCLE.into()
                } else if why.contains(WHY_UNDER_SETTLE_COMMIT) {
                    CAUSE_UNDER_SETTLE_COMMIT.into()
                } else if why.contains(WHY_NO_LEASE_READ_RETRY) {
                    CAUSE_NO_LEASE_READ_RETRY.into()
                } else if why.contains("holds nothing") {
                    "no-sequencer-in-time/lease of a holder with nothing".into()
                } else if why.contains("no member") {
                    "no-sequencer-in-time/group tail".into()
                } else if why.contains("keys across generations") {
                    "no-sequencer-in-time/generation outwait, keys across generations".into()
                } else if why.contains("ends the generation") {
                    "no-sequencer-in-time/generation outwait".into()
                } else {
                    "no-sequencer-in-time/claim".into()
                }
            }
            super::reach::Verdict::GenerationTailUnreachable { .. } => {
                "generation-tail-unreachable".into()
            }
            super::reach::Verdict::Reachable { via, busy, .. } => {
                let via = match via {
                    super::reach::Via::Itself => "itself",
                    super::reach::Via::Root(_) => "root",
                    super::reach::Via::Delegate(_) => "delegate",
                    super::reach::Via::LeasePath => "lease-path",
                };
                format!("{via}/{busy}")
            }
        }
    }

    pub fn describe(&self) -> String {
        let text = self.describe_verdict();
        if self.release_read_recall {
            let span = self.s4_span.as_ref().map(S4Span::describe);
            format!("{text} [{S4_MARK}; {}]", span.unwrap_or_default())
        } else {
            text
        }
    }

    /// The verdict's text with no S4 note (the per-`EIO` print's).
    pub fn describe_verdict_text(&self) -> String {
        self.describe_verdict()
    }

    fn describe_verdict(&self) -> String {
        let span = format!(
            "[{}, {}] ms",
            self.at_ms.saturating_sub(self.window_ms),
            self.at_ms
        );
        match &self.verdict {
            super::reach::Verdict::Isolated { why } => format!(
                "I4: rid {:?} told EIO unsettled by node {} at t={} ms; isolated over {span} ({why})",
                self.rid, self.node, self.at_ms
            ),
            super::reach::Verdict::NoSequencerInTime { why } => format!(
                "I4: rid {:?} told EIO unsettled by node {} at t={} ms; no sequencer in time over {span} ({why})",
                self.rid, self.node, self.at_ms
            ),
            super::reach::Verdict::GenerationTailUnreachable { why } => format!(
                "I4: rid {:?} told EIO unsettled by node {} at t={} ms; the root could not end the generation over {span} ({why})",
                self.rid, self.node, self.at_ms
            ),
            super::reach::Verdict::Reachable {
                via,
                from_ms,
                to_ms,
                busy,
                ever,
            } => format!(
                "I4: rid {:?} told EIO unsettled by node {} at t={} ms although a sequencer was \
                 reachable over {span}: {via:?} during [{from_ms}, {to_ms}] ms (its core at the \
                 end: {busy}; ever: {ever}; main's judgement: {:?})",
                self.rid, self.node, self.at_ms, self.main_via
            ),
        }
    }
}

impl Oracles {
    /// `node` refused delegate batches for lacking their deps (the rise of
    /// `Stats::deleg_deps_refused` over one step), holding lease epoch
    /// `epoch` (`None`: no lease). A violation when that is the highest
    /// epoch written; a deposed root's refusal is not.
    pub fn note_deps_refused(&self, node: NodeId, epoch: Option<u64>, refused: u64, now_ms: i64) {
        let highest = self.leases.max_epoch.load(Ordering::SeqCst);
        if refused > 0 && epoch.is_some_and(|e| e == highest) {
            self.causal_cut.lock().unwrap().push(format!(
                "node {node}, the current root (lease epoch {highest}), refused {refused} delegate \
                 batch(es) for lacking their deps at {now_ms} ms: a delegate executed ahead of its cause"
            ));
        }
    }

    pub fn new(bucket: Arc<Bucket>) -> Arc<Self> {
        let leases = Arc::new(LeaseClaims::default());
        let reach = bucket.reach();
        let epoch_backups: Arc<Mutex<BTreeMap<u64, Vec<NodeId>>>> = Arc::default();
        let epoch_backups_hook = epoch_backups.clone();
        let epoch_tails: Arc<Mutex<EpochTails>> = Arc::default();
        let epoch_tails_hook = epoch_tails.clone();
        let version_backups: Arc<Mutex<BTreeMap<u64, Vec<NodeId>>>> = Arc::default();
        let version_backups_hook = version_backups.clone();
        let row_versions: Arc<Mutex<RowVersions>> = Arc::default();
        {
            let row_versions = row_versions.clone();
            let leases = leases.clone();
            let reach = reach.clone();
            bucket.set_lease_hook(Arc::new(move |node, prev, new| {
                {
                    let mut tails = epoch_tails_hook.lock().unwrap();
                    match new.inherited_tail.as_ref().filter(|t| t.epoch == new.epoch) {
                        Some(t) => {
                            let members: Vec<NodeId> = t
                                .members
                                .iter()
                                .copied()
                                .filter(|m| *m != new.holder)
                                .collect();
                            tails.insert(new.epoch, (members, t.through));
                        }
                        None => {
                            tails.remove(&new.epoch);
                        }
                    }
                }
                epoch_backups_hook
                    .lock()
                    .unwrap()
                    .insert(new.epoch, new.backups.clone());
                version_backups_hook
                    .lock()
                    .unwrap()
                    .insert(new.config_version, new.backups.clone());
                row_versions
                    .lock()
                    .unwrap()
                    .lease_landed(new.epoch, new.config_version);
                reach.lease_landed(
                    new.holder,
                    new.released,
                    new.backups.clone(),
                    new.inherited_tail
                        .as_ref()
                        .map(|t| t.members.clone())
                        .unwrap_or_default(),
                    new.epoch,
                    new.inherited_tail.as_ref().map_or(0, |t| t.epoch),
                );
                leases.landed(node, prev, new)
            }));
        }
        Arc::new(Self {
            leases,
            reach,
            ops: Mutex::new(HashMap::new()),
            unsettled: Mutex::new(Vec::new()),
            isolated_from_s3_rids: Mutex::new(BTreeSet::new()),
            release_drain: Mutex::new(ReleaseDrain::default()),
            causal_cut: Mutex::new(Vec::new()),
            sticky_released: Mutex::new(BTreeMap::new()),
            released_before_end: Mutex::new(BTreeSet::new()),
            handovers_over_held: AtomicU64::new(0),
            echo_promises: Mutex::new(BTreeMap::new()),
            echo_audit: Mutex::new(EchoAudit::default()),
            held_releases: Mutex::new(HeldReleases::default()),
            cut_releases: Mutex::new(HeldReleases::default()),
            gate: Default::default(),
            backup_gap_ms: Default::default(),
            answered_at_cut: Default::default(),
            rowless_held: Default::default(),
            exec_in_cut: Default::default(),
            cut_rowless_after: Default::default(),
            cut_left_to_claim: Default::default(),
            cut_repeated: Default::default(),
            cut_absorbed: Default::default(),
            hand_events: Mutex::new(Vec::new()),
            tables: Mutex::new(Vec::new()),
            rolled_back_nodes: Mutex::new(BTreeMap::new()),
            claim_drops: Mutex::new(BTreeSet::new()),
            bucket,
            stores: Mutex::new(BTreeMap::new()),
            told: Mutex::new(BTreeMap::new()),
            joined_at: Mutex::new(BTreeMap::new()),
            singleton_lags: Mutex::new(Vec::new()),
            acks: Mutex::new(Vec::new()),
            identity: Mutex::new(IdentityLedger::default()),
            invokes: Mutex::new(Vec::new()),
            redone_heads: Mutex::new(BTreeMap::new()),
            invoked: Mutex::new(HashSet::new()),
            tick: AtomicU64::new(1),
            acks_unmapped: AtomicU64::new(0),
            journal_scan: Mutex::new(BTreeMap::new()),
            journaled: Mutex::default(),
            refusal_crosscheck: AtomicBool::new(false),
            i1_violations: Mutex::new(Vec::new()),
            older_rows: Default::default(),
            root_group_by_epoch: Mutex::new(Vec::new()),
            beside_backup: Mutex::new(Vec::new()),
            fence_audit: Mutex::new(FenceAudit::default()),
            claim_violations: Mutex::new(Vec::new()),
            appended: Mutex::new(HashMap::new()),
            epoch_backups,
            epoch_tails,
            version_backups,
            epoch_holds: Mutex::new(BTreeSet::new()),
            streamed_seen: Mutex::new(BTreeMap::new()),
            hold_members: Mutex::new(BTreeMap::new()),
            row_versions,
            own_stream_rows: Mutex::new(HashMap::new()),
            acks_unsourced: AtomicU64::new(0),
            r2: Mutex::new(R2Probe::default()),
            peer_execs: Mutex::new(BTreeMap::new()),
            ackfix: Default::default(),
            outcome_seen: Mutex::new(BTreeMap::new()),
            r2_watch: Mutex::new(BTreeMap::new()),
            eio_watch: Mutex::new(BTreeMap::new()),
        })
    }

    /// R2X (2.2): `holder` ran `from`'s forward of `rid` (routed by
    /// `routed_gen`) in the step that ends now. Starts the watch of every
    /// other store (2.3): one that already holds the rid's outcome, a down
    /// node's included, is stamped now.
    pub fn note_peer_exec(&self, holder: NodeId, from: NodeId, rid: Rid, routed_gen: u64) {
        let at_ms = self.reach.now_ms();
        self.peer_execs
            .lock()
            .unwrap()
            .entry(rid)
            .or_default()
            .push(PeerExec {
                holder,
                from,
                rid,
                routed_gen,
                at_ms,
            });
        // (A second run keeps the first watch: R2X fails on two records.)
        self.r2_watch
            .lock()
            .unwrap()
            .entry(rid)
            .or_insert((holder, at_ms, true));
        let stores = self.stores.lock().unwrap().clone();
        for (id, meta) in stores {
            if id != holder {
                self.r2_note_one(id, &meta, rid, at_ms);
            }
        }
    }

    /// R2X (2.3): `node`'s store after a change (a core step, a rebuild's
    /// replace, a restart's open): stamp each watched rid it now holds the
    /// outcome of, for a node other than the rid's executor. A rid leaves
    /// the watch once every node with a store other than the executor has
    /// an entry. Every change of a store is one of those three, each
    /// followed by this call (`Driver::core_handle`, `rebuild_from_log`,
    /// `Oracles::register`), so the stamp is the change's instant. The same
    /// calls feed ADR-81's watch (`eio_note_store`).
    pub fn r2_note_store(&self, node: NodeId, meta: &Meta) {
        self.eio_note_store(node, meta);
        let watched: Vec<(Rid, NodeId)> = {
            let w = self.r2_watch.lock().unwrap();
            if w.is_empty() {
                return;
            }
            w.iter()
                .filter(|(_, (_, _, on))| *on)
                .map(|(r, (h, _, _))| (*r, *h))
                .collect()
        };
        let now = self.reach.now_ms();
        let others: Vec<NodeId> = self.stores.lock().unwrap().keys().copied().collect();
        for (rid, holder) in watched {
            if node == holder {
                continue;
            }
            self.r2_note_one(node, meta, rid, now);
            let seen = self.outcome_seen.lock().unwrap();
            let all = seen
                .get(&rid)
                .is_some_and(|m| others.iter().all(|n| *n == holder || m.contains_key(n)));
            drop(seen);
            if all {
                if let Some(w) = self.r2_watch.lock().unwrap().get_mut(&rid) {
                    w.2 = false;
                }
            }
        }
    }

    /// ADR-81: rid `rid`'s first unsettled `EIO`, told by `node` at `tick`:
    /// start its watch with the stores that hold its run or a copy of it
    /// now. A store that cannot say counts as not holding it (the stricter
    /// side).
    fn eio_watch_start(&self, node: NodeId, rid: Rid, tick: u64, at_ms: u64) {
        if self.eio_watch.lock().unwrap().contains_key(&rid) {
            return;
        }
        let stores = self.stores.lock().unwrap().clone();
        let holders: BTreeMap<NodeId, Hold> = stores
            .iter()
            .filter_map(|(id, m)| {
                if holds_run(m, rid) == Some(true) {
                    Some((*id, Hold::Run))
                } else {
                    holds_copy(m, rid).then_some((*id, Hold::Copy))
                }
            })
            .collect();
        let archived = self.archived_completion(rid);
        self.eio_watch
            .lock()
            .unwrap()
            .entry(rid)
            .or_insert(EioWatch {
                node,
                tick,
                at_ms,
                held_at_eio: archived || !holders.is_empty(),
                ran: None,
                behind_copy: None,
                holders,
                on: !archived,
            });
    }

    /// ADR-81: whether the archive's applied prefix completes `rid` (a
    /// refusal there is no run).
    fn archived_completion(&self, rid: Rid) -> bool {
        matches!(self.bucket.archive.outcome_code(rid), Some((_, None)))
    }

    /// ADR-81: `node`'s store after a change. A store that starts to hold a
    /// watched rid's run while no store holds the run or a copy of it and
    /// the archive has no completion of it ran it now; a store that applies
    /// a row the archive holds, re-ships a copy or replays its journal at a
    /// restart finds a holder or the archive. While any store holds the run
    /// or a copy, a store that gains a copy joins the holders (a backup's
    /// streamed copy outlives the root's rollback); a copy that first
    /// appears while nobody holds anything joins nothing. A store leaves
    /// the holders when it holds neither. A read error changes nothing.
    fn eio_note_store(&self, node: NodeId, meta: &Meta) {
        // (One guard for the loop: the store reads call nothing back here.)
        let mut w = self.eio_watch.lock().unwrap();
        for (rid, e) in w.iter_mut().filter(|(_, e)| e.on) {
            let held = match holds_run(meta, *rid) {
                Some(true) => Some(Some(Hold::Run)),
                Some(false) if !e.holders.is_empty() => {
                    Some(holds_copy(meta, *rid).then_some(Hold::Copy))
                }
                Some(false) => Some(None),
                None => None,
            };
            let archived = self.archived_completion(*rid);
            match held {
                Some(Some(Hold::Run)) => {
                    let was_run = e.holders.get(&node) == Some(&Hold::Run);
                    if !was_run && !archived {
                        if e.holders.is_empty() {
                            e.ran = Some((node, self.next_tick(), self.reach.now_ms()));
                            e.on = false;
                        } else if e.behind_copy.is_none()
                            && e.holders.values().all(|h| *h == Hold::Copy)
                        {
                            e.behind_copy = Some((node, self.next_tick(), self.reach.now_ms()));
                        }
                    }
                    e.holders.insert(node, Hold::Run);
                }
                Some(Some(Hold::Copy)) => {
                    e.holders.insert(node, Hold::Copy);
                }
                Some(None) => {
                    e.holders.remove(&node);
                }
                None => {}
            }
            if archived {
                e.on = false;
            }
        }
    }

    /// R2X (iv): rid `r`'s watch, `(executor, from)`.
    pub fn r2_watch_from(&self, r: Rid) -> Option<(NodeId, u64)> {
        self.r2_watch
            .lock()
            .unwrap()
            .get(&r)
            .map(|(h, from, _)| (*h, *from))
    }

    fn r2_note_one(&self, node: NodeId, meta: &Meta, rid: Rid, at: u64) {
        if !holds_outcome(meta, rid) {
            return;
        }
        self.outcome_seen
            .lock()
            .unwrap()
            .entry(rid)
            .or_default()
            .entry(node)
            .or_insert(at);
    }

    pub fn next_tick(&self) -> u64 {
        self.tick.fetch_add(1, Ordering::SeqCst)
    }

    /// ADR-47: the core's audit of one step (`Core::take_final_nonholder_refusals`,
    /// `Core::take_nonstealable_executions`), stamped with the step's tick.
    pub fn note_fence_audit(
        &self,
        node: NodeId,
        refusals: Vec<(Rid, Code, bool)>,
        execs: Vec<(Rid, u64)>,
    ) {
        if refusals.is_empty() && execs.is_empty() {
            return;
        }
        let tick = self.next_tick();
        let mut a = self.fence_audit.lock().unwrap();
        a.refusals
            .extend(refusals.into_iter().map(|(r, c, d)| (r, c, d, tick, node)));
        a.execs
            .extend(execs.into_iter().map(|(r, g)| (r, g, tick, node)));
    }

    /// ADR-47: a client submitted `rid` (the first time or again).
    pub fn note_submit(&self, rid: Rid) {
        let tick = self.next_tick();
        self.fence_audit.lock().unwrap().submits.push((rid, tick));
    }

    /// A client's first submission of `rid` (a resubmission adds nothing).
    pub fn note_invoke(&self, rid: Rid) {
        if self.invoked.lock().unwrap().insert(rid) {
            let t = self.next_tick();
            self.invokes.lock().unwrap().push((rid, t));
        }
    }

    /// The op a client submitted under `rid` (plan 46 M0.3: its keys name
    /// the delegate that would settle it).
    pub fn note_op(&self, rid: Rid, op: &constellation_meta::MutateOp) {
        self.ops.lock().unwrap().insert(rid, op.clone());
    }

    /// A lease holder's delegation table, as of now: kept when it differs
    /// from the last one kept (an empty one counts as none).
    pub fn note_table(
        &self,
        holder: NodeId,
        table: constellation_meta::delegation::DelegationTable,
    ) {
        self.note_table_at(self.reach.now_ms(), holder, table);
    }

    fn note_table_at(
        &self,
        at: u64,
        holder: NodeId,
        table: constellation_meta::delegation::DelegationTable,
    ) {
        let mut t = self.tables.lock().unwrap();
        if t.last()
            .map_or(table.is_empty(), |(_, _, last)| **last == table)
        {
            return;
        }
        t.push((at, holder, Arc::new(table)));
    }

    /// `node` rolled `rid` back (its replay queue named it, or its journaled
    /// refusal is gone).
    pub fn note_rolled_back_at(&self, node: NodeId, rid: Rid) {
        self.rolled_back_nodes
            .lock()
            .unwrap()
            .entry(rid)
            .or_default()
            .insert(node);
    }

    /// The non-stealable generations (sticky grants, designations) the root's
    /// table ever named for `node`: the generations whose rows are `Final`
    /// whether or not the stream still stands (a released stream's rows keep
    /// the rule they were journaled by; ADR-55: the root's own too).
    ///
    /// The answer-time classifier (`AnswererState::non_stealable_gens`) takes
    /// these for every node, not only the root: a released stream's retried
    /// rows are `Final` whoever held it. It is read for a transaction of
    /// origin `(gen, idx)` with `gen != 0` only (`judge`'s non-stealable
    /// branch and `expected_class` are both under `g != 0`, and a generation
    /// is never 0), so a root row (`origin.0 == 0`) cannot reach `Final`
    /// through it.
    pub fn ever_non_stealable(&self, node: NodeId) -> BTreeSet<u64> {
        self.tables
            .lock()
            .unwrap()
            .iter()
            .flat_map(|(_, _, table)| {
                table
                    .iter()
                    .filter(|d| d.node == node && d.non_stealable())
                    .map(|d| d.gen)
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    /// Whether the last table kept names a delegation.
    pub fn tables_nonempty(&self) -> bool {
        self.tables
            .lock()
            .unwrap()
            .last()
            .is_some_and(|(_, _, t)| !t.is_empty())
    }

    /// Who owned `rid`'s keys at each instant of `[from, to]`: the holder's
    /// table at that instant resolved over the op's keys (the generation
    /// history decides, not the table at the `EIO`), and when each generation
    /// of the history first showed in a table (the start of the root's window
    /// of a generation its delegate never installed).
    fn owner_timeline(
        &self,
        node: NodeId,
        rid: Rid,
        from: u64,
        to: u64,
    ) -> (Vec<(u64, super::reach::Owner)>, BTreeMap<u64, u64>) {
        use super::reach::Owner;
        let root = vec![(0, Owner::Root)];
        let Some(op) = self.ops.lock().unwrap().get(&rid).cloned() else {
            return (root, BTreeMap::new());
        };
        let Some(meta) = self.store(node) else {
            return (root, BTreeMap::new());
        };
        let keys = constellation_meta::TouchSet::from_op_in_names(
            &op,
            &|p, n| Replica::lookup_ino(&*meta, p, n),
            &|i, limit| Replica::names_of_ino(&*meta, i, limit),
        );
        let tables = self.tables.lock().unwrap().clone();
        let mut born: BTreeMap<u64, u64> = BTreeMap::new();
        for (at, _, table) in &tables {
            for d in table.iter() {
                born.entry(d.gen).or_insert(*at);
            }
        }
        let mut instants = vec![from];
        instants.extend(tables.iter().map(|t| t.0).filter(|t| *t > from && *t <= to));
        let mut out: Vec<(u64, Owner)> = Vec::new();
        for t in instants {
            let table = self.table_in_force(&tables, t);
            let owner = match table {
                None => Owner::Root,
                Some((_, _, tb)) => match tb.resolve(&*meta, &keys) {
                    constellation_meta::delegation::Ownership::Root => Owner::Root,
                    // ADR-64 (R1): from the root's append of the cut row the
                    // root answers for a cut subtree, not its stopped holder.
                    constellation_meta::delegation::Ownership::Delegated(d)
                        if tb.cut_of(d.dir).is_some() =>
                    {
                        Owner::Root
                    }
                    constellation_meta::delegation::Ownership::Delegated(d) => Owner::Delegate {
                        node: d.node,
                        gen: d.gen,
                    },
                    constellation_meta::delegation::Ownership::CrossSubtree {
                        involved, ..
                    } => {
                        let live: Vec<_> = involved
                            .iter()
                            .filter(|d| tb.cut_of(d.dir).is_none())
                            .map(|d| (d.node, d.gen))
                            .collect();
                        if live.is_empty() {
                            Owner::Root
                        } else {
                            Owner::Blocked(live)
                        }
                    }
                },
            };
            if out.last().map(|(_, o)| o) != Some(&owner) {
                out.push((t, owner));
            }
        }
        (out, born)
    }

    /// The table in force at `t`: the latest one the lease holder at `t`
    /// kept by then, else the latest one kept by then.
    fn table_in_force<'a>(&self, tables: &'a [TableAt], t: u64) -> Option<&'a TableAt> {
        let holder = self.reach.holder_at(t);
        tables
            .iter()
            .rev()
            .filter(|(at, _, _)| *at <= t)
            .find(|(_, h, _)| Some(*h) == holder)
            .or_else(|| tables.iter().rev().find(|(at, _, _)| *at <= t))
    }

    /// R2X (i.c, review M3): who owned `rid`'s keys, as `node` names them,
    /// at `from` and at every table change and lease landing in `(from,
    /// to]` (the table in force follows the lease holder, as in
    /// [`Self::owner_timeline`], which samples table changes only), with
    /// each delegation's non-stealability in that table. `Err`: no op,
    /// store or table to say. The keys are resolved in `node`'s namespace at
    /// the end of the run, as `owner_timeline` does: a parent moved under
    /// the subtree after the run would make the root's keys look delegated
    /// (the R2 labels move no directory).
    pub fn r2_owners(
        &self,
        node: NodeId,
        rid: Rid,
        from: u64,
        to: u64,
    ) -> Result<Vec<(u64, super::check::R2Owner)>, String> {
        use super::check::R2Owner;
        use constellation_meta::delegation::Ownership;
        let op = self
            .ops
            .lock()
            .unwrap()
            .get(&rid)
            .cloned()
            .ok_or("no op recorded for the rid")?;
        let meta = self.store(node).ok_or("no store of the requester")?;
        let keys = constellation_meta::TouchSet::from_op_in_names(
            &op,
            &|p, n| Replica::lookup_ino(&*meta, p, n),
            &|i, limit| Replica::names_of_ino(&*meta, i, limit),
        );
        let tables = self.tables.lock().unwrap().clone();
        let mut instants = vec![from];
        instants.extend(tables.iter().map(|t| t.0).filter(|t| *t > from && *t <= to));
        instants.extend(self.reach.lease_marks(from, to));
        instants.sort_unstable();
        instants.dedup();
        Ok(instants
            .into_iter()
            .map(|t| {
                let owner = match self.table_in_force(&tables, t) {
                    None => R2Owner::NoTable,
                    Some((_, _, tb)) => match tb.resolve(&*meta, &keys) {
                        Ownership::Root => R2Owner::Root,
                        Ownership::Delegated(d) if tb.cut_of(d.dir).is_some() => R2Owner::Root,
                        Ownership::Delegated(d) => R2Owner::Delegate {
                            node: d.node,
                            gen: d.gen,
                            non_stealable: d.non_stealable(),
                        },
                        Ownership::CrossSubtree { .. } => R2Owner::Blocked,
                    },
                };
                (t, owner)
            })
            .collect())
    }

    /// R2X: judge rid `r`, whose first in-doubt answer is `first`, by
    /// [`super::check::r2_dark_holder`] on what the run recorded
    /// (`unsettled`: the run's unsettled `EIO`s, read once by the caller).
    pub fn r2_classify(
        &self,
        r: Rid,
        first: (NodeId, u64),
        unsettled: &[Unsettled],
        log: &super::check::Oracle,
    ) -> Result<super::check::R2Class, super::check::R2Miss> {
        let execs = self
            .peer_execs
            .lock()
            .unwrap()
            .get(&r)
            .cloned()
            .unwrap_or_default();
        let seen = self.outcome_seen.lock().unwrap().get(&r).cloned();
        let watch = self.r2_watch_from(r);
        let owners = |from: u64, to: u64| self.r2_owners(first.0, r, from, to);
        super::check::r2_dark_holder(
            r,
            first,
            &super::check::R2Inputs {
                reach: &self.reach,
                unsettled,
                execs: &execs,
                seen: seen.as_ref(),
                watch,
                archived_ms: self
                    .bucket
                    .archive
                    .first_outcome_arrived(r)
                    .map(|at| self.reach.ms_of(at)),
                landed_origin: super::check::completion_origin(log, r),
                owners: &owners,
            },
        )
    }

    /// Whether `r`'s outcome had reached its requester `req` by `t_eio`:
    /// an answer (ADR-75 clause v), or, for an op a peer ran, the row in the
    /// requester's own store. Seen are only the answers of the peer links and
    /// the stores of such a rid.
    fn outcome_reached(&self, req: NodeId, r: Rid, t_eio: u64) -> bool {
        let execs = self
            .peer_execs
            .lock()
            .unwrap()
            .get(&r)
            .cloned()
            .unwrap_or_default();
        let seen = self.outcome_seen.lock().unwrap().get(&r).cloned();
        let ran = |from| execs.iter().any(|e| e.holder == from);
        let told = super::check::outcome_told(&self.reach, req, r, t_eio, ran, seen.as_ref());
        let held = !execs.is_empty()
            && seen
                .as_ref()
                .and_then(|s| s.get(&req))
                .is_some_and(|at| *at <= t_eio);
        told.is_some() || held
    }

    /// Round 9: when a lease holder's table first shows the span's row over
    /// `[from, to]`: the subtree `dir` of `gen` cut (a cut span), or `gen`
    /// gone after that holder had it (the release row; a held span's `dir`
    /// is the whole stream).
    fn span_row_appended(&self, gen: u64, dir: u64, from: u64, to: u64) -> Option<u64> {
        let tables = self.tables.lock().unwrap();
        let mut had: BTreeSet<NodeId> = BTreeSet::new();
        for (at, h, tb) in tables.iter().filter(|t| t.0 <= to) {
            let live = tb
                .iter()
                .any(|d| d.gen == gen && (dir == 0 || d.dir == dir));
            let cut = dir != 0 && tb.cut_of(dir).is_some_and(|(_, g)| g == gen);
            let shown = cut || (!live && had.contains(h));
            if live && !cut {
                had.insert(*h);
            }
            if shown && *at >= from {
                return Some(*at);
            }
        }
        None
    }

    /// The `(gen, subtree)` pairs the op's keys resolved to in the holder's
    /// table at any instant of `[from, to]` (the subtrees a cut span must
    /// lie under to tag the op's `EIO`, `HeldReleases::overlaps_subtrees`).
    fn op_subtrees(&self, node: NodeId, rid: Rid, from: u64, to: u64) -> BTreeSet<(u64, u64)> {
        let mut out = BTreeSet::new();
        let Some(op) = self.ops.lock().unwrap().get(&rid).cloned() else {
            return out;
        };
        let Some(meta) = self.store(node) else {
            return out;
        };
        let keys = constellation_meta::TouchSet::from_op_in_names(
            &op,
            &|p, n| Replica::lookup_ino(&*meta, p, n),
            &|i, limit| Replica::names_of_ino(&*meta, i, limit),
        );
        let tables = self.tables.lock().unwrap().clone();
        for (at, _, tb) in tables.iter().filter(|t| t.0 <= to) {
            // (A table that changed before the window still holds in it: the
            // last one at or before `from` and every later one count.)
            let later = tables.iter().any(|t| t.0 > *at && t.0 <= from);
            if later {
                continue;
            }
            match tb.resolve(&*meta, &keys) {
                constellation_meta::delegation::Ownership::Root => {}
                constellation_meta::delegation::Ownership::Delegated(d) => {
                    out.insert((d.gen, d.dir));
                }
                constellation_meta::delegation::Ownership::CrossSubtree { involved, .. } => {
                    out.extend(involved.iter().map(|d| (d.gen, d.dir)));
                }
            }
        }
        out
    }

    /// Plan 46 M0.3: `node`'s core told a client `EIO`, in doubt, at the
    /// end of its settle window (`window_ms`, the core's `settle_window`).
    /// Classified from the reachability history, never from a node's log:
    /// isolated (no sequencer reachable in the whole window) or not.
    #[allow(clippy::too_many_arguments)]
    pub fn note_unsettled(
        &self,
        node: NodeId,
        rid: Rid,
        tick: u64,
        window_ms: u64,
        started: Option<u64>,
        designation_held: bool,
        accepted_by_delegate: bool,
        withdraw_failed: bool,
        lost_chunk_label: bool,
        chunk_lost: bool,
    ) {
        let at = self.reach.now_ms();
        self.eio_watch_start(node, rid, tick, at);
        // ADR-47 (§8.3): the requester's label is its own word. It counts as
        // I4's exception only if global truth agrees: some non-stealable
        // generation owned the op's keys at the root while the op lived.
        // Otherwise the `EIO` is judged by reachability like any other (a
        // hold with no grant behind it would mask a stall).
        let designation_held = designation_held && {
            let non_stealable: std::collections::BTreeSet<u64> = self
                .tables
                .lock()
                .unwrap()
                .iter()
                .flat_map(|(_, _, table)| table.iter().filter(|d| d.non_stealable()).map(|d| d.gen))
                .collect();
            let (history, _) = self.owner_timeline(node, rid, 0, at);
            history.iter().any(|(_, owner)| match owner {
                super::reach::Owner::Delegate { gen, .. } => non_stealable.contains(gen),
                super::reach::Owner::Blocked(involved) => {
                    involved.iter().any(|(_, gen)| non_stealable.contains(gen))
                }
                super::reach::Owner::Root => false,
            })
        };
        // (A settle lasts at least a window; one whose deadline was extended
        // lasts from the arming of its second deadline.)
        let from_ms = started.unwrap_or(at).min(at.saturating_sub(window_ms));
        let mut awaiting: Vec<(NodeId, u64)> = Vec::new();
        let (owners, born) = if accepted_by_delegate {
            // A delegate executed the op and answered it: what the requester
            // still lacked was the commit of that delegate's rows (it awaited
            // the log), which only a root gives. The sequencer to reach is a
            // root (or a claimant the lease path yields), not the delegate it
            // had heard: a restarted root that holds nothing until its lease
            // runs out leaves none (`sticky-ttl` with slow lease reads, seed
            // 907).
            // (Its rows are those of the generation that owned the op's keys
            // last: the root commits them only with a holder of that tail
            // it reaches, as it ends any generation, `Question::awaiting`.)
            let (history, _) = self.owner_timeline(node, rid, 0, at);
            awaiting = super::reach::Question::awaiting_of(&history);
            (vec![(0, super::reach::Owner::Root)], Default::default())
        } else {
            self.owner_timeline(node, rid, from_ms, at)
        };
        let question = super::reach::Question {
            requester: node,
            from_ms,
            to_ms: at,
            owners,
            born,
            awaiting,
        };
        // The strict S4 tag (round 6, review MUST-1): a held span of the
        // owning stream (the control arm, whose release waits held) or a cut
        // span over a subtree the op's keys lie under (the fix arm) that
        // overlaps the window, and the requester judged against the root over
        // the span: `Question::new` has the keys the root's all along, so it is
        // `allowed` exactly when the requester had no usable root (no cut's to
        // prevent), whatever the oracle's owner timeline says. The one named
        // excuse, a cut row the holder could not ship, is counted apart.
        let held_span = self
            .held_releases
            .lock()
            .unwrap()
            .first_gens_overlap(&question_gens(&question), from_ms, at)
            .map(|(start, holder, gen, dir)| (start, holder, gen, dir, false));
        let cut_span = self
            .cut_releases
            .lock()
            .unwrap()
            .first_subtree_overlap(&self.op_subtrees(node, rid, from_ms, at), from_ms, at)
            .map(|(start, holder, gen, dir)| (start, holder, gen, dir, true));
        let s4_span = held_span
            .into_iter()
            .chain(cut_span)
            .min_by_key(|&(start, ..)| start)
            .map(|(start, holder, gen, dir, cut)| {
                // Round 9 (review 3, MUST-2): the excuse is a fact, the same on
                // both arms: no root appended the span's row (the cut row, or
                // the held release's row) by the `EIO`, and the holder had no
                // root to ship it to for one round trip over the span.
                let appended = self.span_row_appended(gen, dir, start, at);
                let holder_root = self.reach.root_run_for_a_row(holder, start, at);
                S4Span {
                    start,
                    holder,
                    cut,
                    root_blocked: !self
                        .reach
                        .classify(super::reach::Question::new(node, from_ms.max(start), at))
                        .allowed(),
                    unshippable: appended.is_none() && holder_root.is_none(),
                    appended,
                    holder_root,
                }
            });
        let release_read_recall = s4_span.as_ref().is_some_and(S4Span::fires);
        let (verdict, main_allowed) = self.reach.classify_unsettled(question.clone());
        let main_via = match self.reach.classify(question.clone()) {
            super::reach::Verdict::Reachable { via, .. } => Some(via),
            _ => None,
        };
        let silence = self.reach.silence_class(&question, &verdict);
        // Late-landing U1(a): a settle that could not write its tombstones
        // for a whole window (`w` before it went on without the inbox) was
        // cut from S3 over that window, or the label does not apply and the
        // verdict stands.
        let s3_cut = withdraw_failed && {
            let end = started.unwrap_or(at);
            self.reach
                .s3_cut_throughout(node, end.saturating_sub(window_ms), end)
        };
        let isolated_from_s3 = s3_cut && !main_allowed;
        // ADR-58 C3: what the requester said, what the ledger says now and
        // what the ship plans hold now are all noted; `count_unsettled`
        // decides at the run's end, with the rest of global truth (the drops
        // and the landings), whether the `EIO` is `held-behind-lost-chunk`.
        let plan_held = self
            .stores
            .lock()
            .unwrap()
            .values()
            .any(|m| m.rid_behind_lost_chunk(rid));
        if s3_cut {
            // (Whatever the verdict, a landing of the op is U1(a)'s.)
            self.isolated_from_s3_rids.lock().unwrap().insert(rid);
        }
        self.unsettled.lock().unwrap().push(Unsettled {
            main_allowed,
            main_via,
            isolated_from_s3,
            node,
            rid,
            tick,
            at_ms: at,
            window_ms: window_ms.max(at.saturating_sub(started.unwrap_or(at))),
            verdict,
            designation_held,
            silence,
            lost_chunk_label,
            chunk_lost,
            plan_held,
            release_read_recall,
            s4_span,
            at: tokio::time::Instant::now(),
        });
    }

    /// Plan 46 M1.3 step 5: a holder journals the release row of a sticky
    /// subtree by its own command (`judge`: this step journaled one) only once the root has appended every row of the stream
    /// before it (the drain), or an acknowledged op of the subtree would be
    /// unstreamed when the root takes the subtree back. Judged from the
    /// stores, after each event of `node`: a new `SubtreeReleased` /
    /// `StreamReleased` row of one of its streams at index `R` while no
    /// store holds the stream appended through `R - 1` from the log is a
    /// finding. Independent of the core's counter of the same defect
    /// (`Stats::deleg_sticky_release_undrained`, which only the knob's own
    /// branch increments).
    pub fn note_release_rows(&self, node: NodeId, meta: &Meta, judge: bool) {
        let table = meta.delegation_table();
        let gens: Vec<u64> = table
            .streams()
            .filter(|s| s.node == node)
            .map(|s| s.gen)
            .collect();
        for gen in gens {
            let top = Replica::delegate_idx(meta, gen);
            let from = {
                let seen = self.release_drain.lock().unwrap();
                seen.checked.get(&(node, gen)).copied().unwrap_or(0)
            };
            if top <= from {
                continue;
            }
            let mut releases = Vec::new();
            for tx in Replica::delegate_txs_from(meta, gen, from + 1, usize::MAX) {
                if tx.records.iter().any(|r| {
                    matches!(
                        r,
                        LogRecord::SubtreeReleased { node: n, .. }
                            | LogRecord::StreamReleased { node: n, .. } if *n == node
                    )
                }) {
                    releases.push(tx.idx);
                }
            }
            let appended = self
                .stores
                .lock()
                .unwrap()
                .values()
                .map(|m| Replica::log_stream_idx(&**m, gen))
                .max()
                .unwrap_or(0);
            // ADR-55: the node that holds the lease and the stream is the
            // root of its own stream: its rows are in the journal the root
            // appends to, before the release row and in order, so what the
            // "root" has appended is what this node journaled of the stream
            // (the log's index of it rises only when a segment lands). The
            // rule is the same check, judged against that: it holds for a
            // root that journals the stream, and fails if the release row
            // ever outruns the rows before it.
            let own_root = self
                .bucket
                .peek_lease()
                .is_some_and(|l| l.holder == node && !l.released);
            let through = if own_root {
                top.max(appended)
            } else {
                appended
            };
            let mut seen = self.release_drain.lock().unwrap();
            seen.checked.insert((node, gen), top);
            for idx in releases.into_iter().filter(|_| judge) {
                seen.rows += 1;
                if through + 1 < idx {
                    seen.violations.push(format!(
                        "node {node} journaled the release row {idx} of stream {gen} while the \
                         root had appended it only through {through}"
                    ));
                }
            }
        }
    }

    pub fn register(&self, id: NodeId, meta: Arc<Meta>) {
        self.stores.lock().unwrap().insert(id, meta.clone());
        // (A restart's store, with what its journal replayed.)
        self.r2_note_store(id, &meta);
    }

    /// `node`'s store after an event: note the tip of each continuation
    /// epoch it holds as streamed speculation (`streamed_seen`).
    pub fn note_streamed(&self, node: NodeId, meta: &Meta) {
        self.note_streamed_to(node, meta, self.reach.max_epoch());
    }

    fn note_streamed_to(&self, node: NodeId, meta: &Meta, max_epoch: u64) {
        let mut seen = self.streamed_seen.lock().unwrap();
        for epoch in 1..=max_epoch {
            if let Ok(Some(tip)) = Replica::streamed_tip(meta, epoch) {
                let t = seen.entry((node, epoch)).or_insert(0);
                *t = (*t).max(tip);
            }
        }
    }

    /// The members of the hold `epoch`'s owner reports (`hold_members`).
    pub fn note_hold_members(&self, epoch: u64, members: &[NodeId]) {
        self.hold_members
            .lock()
            .unwrap()
            .entry(epoch)
            .or_default()
            .extend(members.iter().copied());
    }

    /// A node's core is about to handle `event` (ADR-50): the oracle's own
    /// copy of the roster install rule hears the registry reads and the
    /// peers' messages, and notes the journal tip at which the core was
    /// first told of a peer (`tip`). `incarnation` resets it at a restart.
    pub fn note_told(
        &self,
        node: NodeId,
        incarnation: u32,
        event: &Event,
        now_wait: i64,
        tip: u64,
    ) {
        let mut all = self.told.lock().unwrap();
        let told = all.entry(node).or_default();
        if told.incarnation != incarnation {
            *told = Told {
                incarnation,
                ..Told::default()
            };
        }
        match event {
            Event::Roster {
                seq,
                write_eligible,
                read_only,
                complete,
                issued,
                ..
            } => told.read(*seq, write_eligible, read_only, *complete, issued.0),
            Event::Peer { from, .. } if *from != node && *from != 0 => told.hear(*from, now_wait),
            // The inbox is a second door: the core counts the requester of
            // every batch it executes (`Core::execute_inbox_batch`).
            Event::S3 {
                result: S3Result::InboxRun(Ok(batches)) | S3Result::InboxDrain(Ok(batches)),
                ..
            } => {
                for b in batches.iter().filter(|b| b.node != node && b.node != 0) {
                    told.hear(b.node, now_wait);
                }
            }
            _ => return,
        }
        told.flip(node, tip);
    }

    /// Why a `Singleton` answer for the row at journal seq `jseq` of
    /// `node`'s journal is wrong, if it is: the node's core had been told of
    /// a peer before the row was journaled.
    pub fn told_peer_before(&self, node: NodeId, jseq: u64) -> Option<String> {
        let all = self.told.lock().unwrap();
        let t = all.get(&node)?;
        let (peer, tip) = t.flipped?;
        (jseq > tip).then(|| {
            format!(
                "roster: node {node}'s core was told of peer {peer} at journal tip {tip}, \
                 and the row at {jseq} was journaled after"
            )
        })
    }

    /// Whether `node`'s core has been told of a peer now.
    pub fn told_has_peer(&self, node: NodeId) -> bool {
        self.told
            .lock()
            .unwrap()
            .get(&node)
            .is_some_and(|t| t.flipped.is_some())
    }

    /// `node` registered (now, on the run's one simulated clock).
    pub fn note_joined(&self, node: NodeId) {
        self.joined_at
            .lock()
            .unwrap()
            .entry(node)
            .or_insert_with(tokio::time::Instant::now);
    }

    /// `node` is no longer registered (its process died: the sim's roster
    /// lists the attached nodes), so it is no peer a `Singleton` answer is
    /// late to see. A restart registers it again ([`Self::note_joined`]).
    pub fn note_left(&self, node: NodeId) {
        self.joined_at.lock().unwrap().remove(&node);
    }

    /// A `Singleton` answer to `rid` by `node` at `at`: how long another
    /// registered node had been there (`singleton_lag`).
    pub fn note_singleton_answer(&self, node: NodeId, rid: Rid) {
        let joined = self.joined_at.lock().unwrap();
        let now = tokio::time::Instant::now();
        let lag = joined
            .iter()
            .filter(|(n, _)| **n != node)
            .map(|(_, j)| now.saturating_duration_since(*j).as_millis() as i64)
            .max();
        if let Some(lag) = lag.filter(|l| *l > 0) {
            drop(joined);
            self.singleton_lags.lock().unwrap().push((node, rid, lag));
        }
    }

    fn store(&self, id: NodeId) -> Option<Arc<Meta>> {
        self.stores.lock().unwrap().get(&id).cloned()
    }
}

// ---------------------------------------------------------------------
// The archive index.
// ---------------------------------------------------------------------

/// A rid with both a completion and a refusal in the log: the rid, then the
/// first outcome's and the contradicting one's segment and code.
type Conflict = (Rid, (Seq, Option<Code>), (Seq, Option<Code>));

/// What the bucket's log carries, kept synchronously: `Bucket` notes each
/// segment as it lands (`NodeStore::put_opts`), and the index answers over
/// the contiguous prefix from 1 with epoch fencing exactly as
/// `check::replay_log` applies it (a segment with `0 < epoch < max_epoch
/// so far` is fenced and carries nothing).
pub struct ArchiveIndex {
    log: LogStore,
    inner: Mutex<ArchiveInner>,
}

#[derive(Default)]
struct ArchiveInner {
    segments: BTreeMap<Seq, Arc<Segment>>,
    /// The contiguous prefix from 1 that has been judged.
    prefix: Seq,
    max_epoch: u64,
    fenced: BTreeSet<Seq>,
    /// The first outcome (`Completed` or `Refused`) of each rid in an
    /// applied, unfenced segment: (seq, record index, the outcome's code:
    /// `None` for `Completed`, `Some(code)` for `Refused`).
    outcomes: HashMap<Rid, (Seq, usize, Option<Code>)>,
    /// Rids that have both a `Completed` and a `Refused` in applied, unfenced
    /// segments: (rid, the first outcome's seq and code, the contradicting
    /// one's seq and code).
    conflicts: Vec<Conflict>,
    /// How many segments landed, their decompressed bytes and their bytes as
    /// stored (each seq once): the size of the log the run wrote, for the
    /// sweeps' comparison of two builds (`SWEEP-SEGMENTS`).
    landed: (u64, u64, u64),
    /// When each segment first arrived (ADR-58 C3: when a rid's outcome
    /// reached the log, for the end-of-run half of `held-behind-lost-chunk`).
    arrived: HashMap<Seq, tokio::time::Instant>,
    /// ADR-55 (M3, `stream_log_contiguous`): the highest index of each
    /// delegation stream in the applied, unfenced prefix, and the segments
    /// that carried an index past the next one (a hole the successor's cursor
    /// skips for good).
    stream_top: HashMap<u64, u64>,
    stream_holes: Vec<String>,
    /// The stream positions the log's `DropHeld` records fill.
    stream_fills: BTreeSet<(u64, u64)>,
    /// ADR-88 O7 (inbox): the journal replays (`InboxOp::from_journal`,
    /// not settles) the requesters put into inbox batches, by position
    /// `(epoch, node, n, i)`.
    batched_replays: HashMap<(u64, u64, u64, u32), Rid>,
    /// ADR-88 O7 (inbox): every `InboxAck` position in an applied, unfenced
    /// segment, with the segment.
    inbox_acks: Vec<((u64, u64, u64, u32), Seq)>,
    /// ADR-88: every `Unvouched` in an applied, unfenced segment.
    unvouched: Vec<(Rid, Seq)>,
}

/// `top` raised over the consecutive fills of `gen` right above it.
fn past_fills(fills: &BTreeSet<(u64, u64)>, gen: u64, top: u64) -> u64 {
    let mut at = top;
    while fills.contains(&(gen, at + 1)) {
        at += 1;
    }
    at
}

impl Default for ArchiveIndex {
    fn default() -> Self {
        Self {
            log: LogStore::new(Arc::new(object_store::memory::InMemory::new())),
            inner: Mutex::new(ArchiveInner::default()),
        }
    }
}

impl ArchiveIndex {
    /// Segment `seq` landed with this (sealed, compressed) body.
    pub fn note(&self, seq: Seq, body: &[u8]) {
        let Ok(plain) = self.log.open_segment(seq, body) else {
            return;
        };
        let Ok(seg) = segment::decode(&plain) else {
            return;
        };
        {
            let mut g = self.inner.lock().unwrap();
            if !g.segments.contains_key(&seq) {
                g.landed.0 += 1;
                g.landed.1 += plain.len() as u64;
                g.landed.2 += body.len() as u64;
            }
        }
        self.note_segment(seq, seg);
    }

    /// The segments that landed, their decompressed bytes and their bytes
    /// as stored.
    pub fn landed(&self) -> (u64, u64, u64) {
        self.inner.lock().unwrap().landed
    }

    /// As [`Self::note`], for a decoded segment (the unit tests').
    pub fn note_segment(&self, seq: Seq, seg: Segment) {
        let mut g = self.inner.lock().unwrap();
        g.arrived
            .entry(seq)
            .or_insert_with(tokio::time::Instant::now);
        g.segments.entry(seq).or_insert_with(|| Arc::new(seg));
        // Tolerate out-of-order arrival: only extend the prefix while the
        // next segment is here.
        while let Some(seg) = g.segments.get(&(g.prefix + 1)).cloned() {
            let seq = g.prefix + 1;
            if seg.epoch > 0 && seg.epoch < g.max_epoch {
                g.fenced.insert(seq);
            } else {
                for (i, rec) in seg.records.iter().enumerate() {
                    if let LogRecord::InboxAck {
                        epoch,
                        node,
                        n,
                        i: at,
                    } = rec
                    {
                        g.inbox_acks.push(((*epoch, *node, *n, *at), seq));
                    }
                    if let LogRecord::Unvouched { rid } = rec {
                        g.unvouched.push((*rid, seq));
                    }
                    if let Some((rid, code)) = record_outcome(rec) {
                        match g.outcomes.get(&rid).copied() {
                            None => {
                                g.outcomes.insert(rid, (seq, i, code));
                            }
                            Some((s0, _, c0)) if c0.is_some() != code.is_some() => {
                                if !g.conflicts.iter().any(|(r, _, _)| *r == rid) {
                                    g.conflicts.push((rid, (s0, c0), (seq, code)));
                                }
                            }
                            Some(_) => {}
                        }
                    }
                }
                // ADR-59 part B (drop contiguity): a `DropHeld` is the log's
                // no-op row at each stream position it fills, at its place in
                // the stream's order (the rows the drop redid below it land
                // after the record): it counts once the stream reaches it.
                for (gen, idx) in seg
                    .records
                    .iter()
                    .flat_map(|rec| rec.stream_fills().iter().copied())
                {
                    g.stream_fills.insert((gen, idx));
                    let top = g.stream_top.get(&gen).copied().unwrap_or(0);
                    if top + 1 >= idx {
                        let top = past_fills(&g.stream_fills, gen, top.max(idx));
                        g.stream_top.insert(gen, top);
                    }
                }
                for (gen, idx) in seg.origins.iter().copied() {
                    if gen == 0 {
                        continue;
                    }
                    let top = g.stream_top.get(&gen).copied().unwrap_or(0);
                    if idx > top + 1 {
                        g.stream_holes.push(format!(
                            "stream_log_contiguous: stream {gen:#x} index {idx} is in segment {seq} but the log carries it only through {top}"
                        ));
                    }
                    let top = past_fills(&g.stream_fills, gen, top.max(idx));
                    g.stream_top.insert(gen, top);
                }
                g.max_epoch = g.max_epoch.max(seg.epoch);
            }
            g.prefix = seq;
        }
    }

    /// Rids the applied log carries both a refusal and a completion of
    /// (plan 46 M1.3 step 5: a refusal journaled for an op the sticky holder
    /// ran): one description each.
    pub fn conflicting_outcomes(&self) -> Vec<String> {
        self.inner
            .lock()
            .unwrap()
            .conflicts
            .iter()
            .map(|(rid, (s0, c0), (s1, c1))| {
                format!(
                    "refused_and_completed: rid {rid:?} has both a refusal and a completion in the log: {} in segment {s0}, then {} in segment {s1}",
                    c0.map_or("Completed".to_string(), |c| format!("Refused({c:?})")),
                    c1.map_or("Completed".to_string(), |c| format!("Refused({c:?})")),
                )
            })
            .collect()
    }

    /// ADR-88 O7 (inbox): the journal replays a requester put into the
    /// inbox batch `batch` (each by its position), noted when it is PUT.
    pub fn note_inbox_batch(&self, batch: &constellation_store_s3::inbox::InboxBatch) {
        let mut g = self.inner.lock().unwrap();
        for (i, op) in batch.ops.iter().enumerate() {
            let Ok(i) = u32::try_from(i) else {
                continue;
            };
            if op.from_journal && !op.settle {
                let rid = Rid {
                    node: op.rid.node,
                    incarnation: op.rid.incarnation,
                    seq: op.rid.seq,
                };
                g.batched_replays
                    .insert((batch.epoch, batch.node, batch.n, i), rid);
            }
        }
    }

    /// ADR-88 O7 (inbox): a journal replay whose batch position the log
    /// acknowledges (an `InboxAck`: the drain answered the position) while
    /// the log carries no outcome of its rid: the drain skipped it, so a row
    /// that executed and may have been acknowledged never landed. One
    /// description per rid.
    pub fn skipped_journal_replays(&self) -> Vec<String> {
        let g = self.inner.lock().unwrap();
        let mut seen = HashSet::new();
        g.inbox_acks
            .iter()
            .filter_map(|(at, seq)| {
                let rid = *g.batched_replays.get(at)?;
                (!g.outcomes.contains_key(&rid) && seen.insert(rid)).then(|| {
                    format!(
                        "O7 journal_replay_skipped: the inbox position {at:?} of the journal replay of \
                         rid {rid:?} is acknowledged in segment {seq}, but the log carries no outcome \
                         of the rid: a replay of a row that executed is never skipped"
                    )
                })
            })
            // (Its requester pinned the rid: the exception is for floors of
            // older versions, and the simulation has none.)
            .chain(g.unvouched.iter().map(|(rid, seq)| {
                format!("O7 replay_refused_as_trimmed: rid {rid:?} in segment {seq}")
            }))
            .collect()
    }

    /// ADR-55 (M3): the delegation streams whose rows reached the log with an
    /// index missing before them, one description each.
    pub fn stream_holes(&self) -> Vec<String> {
        self.inner.lock().unwrap().stream_holes.clone()
    }

    /// Where the rid's outcome (`Completed { rid }` or `Refused { rid, .. }`)
    /// is in the applied unfenced prefix: (seq, record index, the segment).
    pub fn outcome_of(&self, rid: Rid) -> Option<(Seq, usize, Arc<Segment>)> {
        let g = self.inner.lock().unwrap();
        let (seq, i, _) = *g.outcomes.get(&rid)?;
        Some((seq, i, g.segments.get(&seq)?.clone()))
    }

    /// [`Self::outcome_of`] when the outcome is `want` (`None`: a
    /// completion; `Some(code)`: a refusal of that code).
    pub fn outcome_as(&self, rid: Rid, want: Option<Code>) -> Option<(Seq, usize, Arc<Segment>)> {
        let g = self.inner.lock().unwrap();
        let (seq, i, code) = *g.outcomes.get(&rid)?;
        (code == want).then_some(())?;
        Some((seq, i, g.segments.get(&seq)?.clone()))
    }

    /// ADR-87 (`positions_name_log_rows`): the rid whose outcome the applied
    /// unfenced log carries as the row `(gen, idx)` of a delegation stream
    /// (`None`: the log has no row of that origin, or none with an outcome).
    pub fn rid_at_origin(&self, gen: u64, idx: u64) -> Option<Rid> {
        let g = self.inner.lock().unwrap();
        g.segments
            .iter()
            .filter(|(seq, _)| **seq <= g.prefix && !g.fenced.contains(seq))
            .find_map(|(_, seg)| {
                let mut row = 0;
                seg.records
                    .iter()
                    .filter(|rec| !matches!(rec, LogRecord::Atime { .. }))
                    .find_map(|rec| {
                        let origin = seg.origins.get(row).copied();
                        row += 1;
                        if origin != Some((gen, idx)) {
                            return None;
                        }
                        record_outcome(rec).map(|(rid, _)| rid)
                    })
            })
    }

    /// When the segment carrying `rid`'s first outcome arrived in the
    /// bucket (`None`: no outcome of the rid is in the applied log).
    pub fn first_outcome_arrived(&self, rid: Rid) -> Option<tokio::time::Instant> {
        let g = self.inner.lock().unwrap();
        let (seq, _, _) = *g.outcomes.get(&rid)?;
        g.arrived.get(&seq).copied()
    }

    /// The archive's first outcome of `rid`: its segment and code (`None`:
    /// a completion).
    pub fn outcome_code(&self, rid: Rid) -> Option<(Seq, Option<Code>)> {
        let g = self.inner.lock().unwrap();
        g.outcomes.get(&rid).map(|(seq, _, code)| (*seq, *code))
    }

    /// Whether segment `seq` is in the applied prefix and was fenced.
    pub fn is_fenced(&self, seq: Seq) -> bool {
        self.inner.lock().unwrap().fenced.contains(&seq)
    }
}

/// A record that is a rid's outcome: its rid, and `None` for a completion or
/// `Some(code)` for a refusal.
fn record_outcome(rec: &LogRecord) -> Option<(Rid, Option<Code>)> {
    match rec {
        LogRecord::Completed { rid } => Some((*rid, None)),
        LogRecord::Refused { rid, code } => Some((*rid, Some(*code))),
        _ => None,
    }
}

/// Whether `records` carry `rid`'s outcome as `want` (`None`: completed;
/// `Some(code)`: refused with that code).
fn carries_as(records: &[LogRecord], rid: Rid, want: Option<Code>) -> bool {
    records
        .iter()
        .any(|r| record_outcome(r) == Some((rid, want)))
}

/// The first outcome of `rid` in `records` that is not `want`, if any.
fn carries_other(records: &[LogRecord], rid: Rid, want: Option<Code>) -> Option<Option<Code>> {
    records
        .iter()
        .filter_map(record_outcome)
        .find(|(r, code)| *r == rid && *code != want)
        .map(|(_, code)| code)
}

/// How an outcome in the log reads in a violation's text.
pub(super) fn describe_code(code: Option<Code>) -> String {
    match code {
        None => "a completion".into(),
        Some(c) => format!("a refusal ({})", c.posix_name()),
    }
}

// ---------------------------------------------------------------------
// I1.
// ---------------------------------------------------------------------

/// Plan 46 M1.1 step 7: the rule of the configuration an answer's commit
/// point belongs to, as the oracle finds it from the cluster's own state
/// (the archive, the lease object, the journals, the delegation table): the
/// core's claim (`RowCommit`) is compared with it, never taken from it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Judged {
    /// A configuration with members: the holder and each of them hold the
    /// transaction.
    Group,
    /// A configuration with no member: an applied, unfenced log segment
    /// carries it.
    Archive,
    /// A non-stealable configuration (a designee, an epoch's hold owner).
    Final,
    /// A singleton: its own disk.
    Singleton,
}

impl Judged {
    pub fn name(&self) -> &'static str {
        match self {
            Judged::Group => "group",
            Judged::Archive => "archive_waits",
            Judged::Final => "final",
            Judged::Singleton => "singleton",
        }
    }
}

/// What an answer's judgement expected, from the answerer's state (plan §5.1's
/// table), for the per-rule counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Expected {
    Class(Judged),
    /// No transaction of the rid anywhere (a refusal that journaled no
    /// `Refused`, or an acceptance with nothing behind it).
    Unjournaled,
}

impl Expected {
    pub fn name(&self) -> &'static str {
        match self {
            Expected::Class(c) => c.name(),
            Expected::Unjournaled => "unjournaled",
        }
    }
}

/// The transaction `T` carrying the rid's outcome.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxRef {
    pub node: NodeId,
    pub first: u64,
    pub last: u64,
    pub origin: (u64, u64),
    pub epoch: u64,
    pub records: Vec<LogRecord>,
}

#[derive(Debug, Clone)]
pub struct Judgement {
    /// The first class that holds.
    pub class: Option<Judged>,
    pub expected: Expected,
    pub tx: Option<TxRef>,
    /// What each class check saw (for failures).
    pub detail: String,
    /// Plan 43 C2a: a transaction (the archive's, the answerer's journal,
    /// the lease holder's journal) carries the rid with another outcome
    /// than the answer's — judged whether or not a class holds.
    pub mismatch: Option<String>,
}

/// What the answering node's core says about itself at the answer: the
/// parts of the judgement that are the answerer's own state.
#[derive(Debug, Clone, Default)]
pub struct AnswererState {
    /// The lease epoch the answerer holds (an epoch hold's included).
    pub epoch: Option<u64>,
    /// A continuation epoch's hold is in force.
    pub epoch_held: bool,
    /// Per generation this node holds as a delegate: the backups its own
    /// store's table records for it (`DelegateNodeGroup`, plan 43 C2; empty: no
    /// record, the group is the delegate and the root). Read from the
    /// answerer's store, not from the core — the delegate counts a backup
    /// only once its own table names it, and the oracle must not take the
    /// core's word for it.
    pub deleg_groups: Vec<(u64, Vec<NodeId>)>,
    /// The generations this node holds as a delegate.
    pub holds_gens: Vec<u64>,
    /// The generations of the delegation table that are non-stealable
    /// (sticky grants and designations) of this node: never stolen by the
    /// root.
    pub non_stealable_gens: Vec<u64>,
}

impl AnswererState {
    pub fn of(core: &constellation_authority::Core, meta: &Meta, id: NodeId) -> Self {
        let view = core.deleg_view();
        Self {
            epoch: core.lease().epoch(),
            epoch_held: core.lease().epoch_held(),
            deleg_groups: recorded_groups(meta, view.mine.iter().map(|m| m.1)),
            holds_gens: view.mine.iter().map(|m| m.1).collect(),
            non_stealable_gens: meta
                .delegation_table()
                .iter()
                .filter(|d| d.node == id && d.non_stealable())
                .map(|d| d.gen)
                .collect(),
        }
    }
}

/// The groups `meta`'s table records for generations `gens` (plan 43 C2).
pub fn recorded_groups(meta: &Meta, gens: impl Iterator<Item = u64>) -> Vec<(u64, Vec<NodeId>)> {
    gens.map(|g| {
        let backups = meta
            .deleg_group(g)
            .ok()
            .flatten()
            .map(|r| r.backups)
            .unwrap_or_default();
        (g, backups)
    })
    .collect()
}

/// How an answer reads in the report: `ok`, `refused:<code>`, `exists`, ….
pub fn outcome_kind(outcome: &MutateOutcome) -> Option<OutcomeKind> {
    match outcome {
        MutateOutcome::Accepted { .. } => Some(OutcomeKind::Ok),
        MutateOutcome::Errno(c) => Some(OutcomeKind::Refused(*c)),
        MutateOutcome::Exists { .. } => Some(OutcomeKind::Exists),
        MutateOutcome::Conflict { .. } => Some(OutcomeKind::Conflict),
        MutateOutcome::LockLapsed => Some(OutcomeKind::LockLapsed),
        MutateOutcome::Abandoned => Some(OutcomeKind::Abandoned),
        // `Busy`, `NotHolder`, `Held`: not an answer.
        _ => None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutcomeKind {
    Ok,
    Refused(Code),
    Exists,
    Conflict,
    LockLapsed,
    /// Plan 43 C2 (§5.3 item 5): settled — refused for good
    /// (`Refused { rid, ABANDONED_CODE }`); the client hears `EIO`.
    Abandoned,
}

impl OutcomeKind {
    pub fn name(&self) -> String {
        match self {
            OutcomeKind::Ok => "ok".into(),
            OutcomeKind::Refused(c) => format!("refused:{}", c.posix_name()),
            OutcomeKind::Exists => "exists".into(),
            OutcomeKind::Conflict => "conflict".into(),
            OutcomeKind::LockLapsed => "lock-lapsed".into(),
            OutcomeKind::Abandoned => "abandoned".into(),
        }
    }

    /// The outcome record the sequencer journals for this answer: `None`
    /// for a completion (`Completed`), `Some(code)` for a refusal
    /// (`Refused { code }`; an `Exists` hint is `EEXIST`, a conflict
    /// `ESTALE`, a lapsed grant `ENOLCK`: `core::client::LAPSED_CODE`, a
    /// settled op `ECANCELED`: `ABANDONED_CODE`).
    pub fn record_code(&self) -> Option<Code> {
        match self {
            OutcomeKind::Ok => None,
            OutcomeKind::Refused(c) => Some(*c),
            OutcomeKind::Exists => Some(Code::Exists),
            OutcomeKind::Conflict => Some(Code::Stale),
            OutcomeKind::LockLapsed => Some(Code::NoLock),
            OutcomeKind::Abandoned => Some(constellation_authority::ABANDONED_CODE),
        }
    }

    /// A refusal journals a `Refused` row, or none (D6).
    pub fn is_refusal(&self) -> bool {
        !matches!(self, OutcomeKind::Ok)
    }

    /// The code a refusal is counted under (`unjournaled_refusals`).
    pub fn refusal_name(&self) -> String {
        match self {
            OutcomeKind::Ok => "ok".into(),
            OutcomeKind::Refused(c) => c.posix_name().to_string(),
            OutcomeKind::Exists => "exists-hint".into(),
            OutcomeKind::Conflict => "conflict".into(),
            OutcomeKind::LockLapsed => "lock-lapsed".into(),
            OutcomeKind::Abandoned => "abandoned".into(),
        }
    }
}

/// How an answer's source is treated by the oracle (plan 43 C2a): a
/// sequencer's answer (a `MutateReply`, which carries no source, or an
/// `AnswerSource::Sequenced`) is judged; a relay is verified at the end of
/// the run; a node's own error is neither.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Treatment {
    pub judge: bool,
    pub relay_from: Option<NodeId>,
    pub claimed: Option<RowCommit>,
    pub unsourced: bool,
}

pub fn answer_treatment(source: Option<constellation_authority::AnswerSource>) -> Treatment {
    use constellation_authority::AnswerSource;
    let (judge, relay_from, claimed, unsourced) = match source {
        None => (true, None, None, false),
        Some(AnswerSource::Sequenced(class)) => (true, None, Some(class), false),
        Some(AnswerSource::Relayed { from }) => (false, Some(from), None, false),
        Some(AnswerSource::None) => (false, None, None, true),
    };
    Treatment {
        judge,
        relay_from,
        claimed,
        unsourced,
    }
}

/// Plan 43 C1-2: an answer that says it waited for a group or the archive
/// (`claim`: the class the core named, or `committed` on a forward's reply)
/// must be met by a class that holds (`Lone`, or an epoch hold's
/// non-stealability, does not meet it), and the answering row, still in the
/// answerer's journal, must carry the class the answer names (a gated row
/// answered with the gate off was re-tagged `Lone` and is answered `Lone`:
/// the core says so, D4). `rows`: the classes of the answerer's unshipped
/// transactions of the rid; `delegated`: the row is a delegate's or the
/// root's copy of one (`Lone` until C2/C3 move them: not compared).
/// Whether the row's rule is the answer class `c`'s (the version aside).
fn row_is_class(row: constellation_meta::RowCommit, c: RowCommit) -> bool {
    use constellation_authority::core::GroupOn;
    match c {
        RowCommit::Singleton { .. } => row.is_singleton(),
        RowCommit::Group {
            on: GroupOn::Archive,
            ..
        } => row.is_archive(),
        RowCommit::Group {
            on: GroupOn::Root, ..
        } => matches!(
            row,
            RowCommit::Group {
                on: GroupOn::Root,
                ..
            }
        ),
        RowCommit::Group {
            on: GroupOn::Delegate,
            ..
        } => matches!(
            row,
            RowCommit::Group {
                on: GroupOn::Delegate,
                ..
            }
        ),
        RowCommit::Group {
            on: GroupOn::Hold, ..
        } => row.is_hold(),
        RowCommit::Final => row.is_final(),
    }
}

pub fn check_claim(
    claim: Option<RowCommit>,
    committed: Option<bool>,
    judged: Option<Judged>,
    rows: &[constellation_meta::RowCommit],
    delegated: bool,
    unjournaled_refusal: bool,
) -> Option<String> {
    use constellation_authority::core::{commit_name, GroupOn};
    // A refusal no journal carries (a designation's `EROFS`/`EXDEV`, a
    // frozen epoch's `EROFS`, a fast path's `LockLapsed` at the write) is no
    // row's answer: its claim is the nominal rule of nothing journaled
    // (version 0, plan 46 M1.1 step 7), and `Singleton` judges it only
    // vacuously (a lone answerer's disk "holds" a row that is not there).
    // I1 exempts it the same way (`uncommitted`); whether it should have
    // been journaled is I4's (`unjournaled_then_landed`).
    if unjournaled_refusal {
        return None;
    }
    let gated = match (claim, committed) {
        (Some(c), _) => c.gated(),
        (None, Some(c)) => c,
        (None, None) => return None,
    };
    if gated && matches!(judged, Some(Judged::Singleton) | Some(Judged::Final)) {
        return Some(format!(
            "the answer claims a commit ({}) but only {} judges it",
            claim.map_or("committed", commit_name),
            judged.map_or("none", |c| c.name())
        ));
    }
    if rows.is_empty() || delegated {
        return None;
    }
    let ok = match claim {
        Some(RowCommit::Group {
            on: GroupOn::Delegate,
            ..
        }) => true,
        Some(c) => rows.iter().any(|r| row_is_class(*r, c)),
        None => rows.iter().any(|r| r.gated() == gated),
    };
    (!ok).then(|| {
        format!(
            "the answer says {} but the journal row of the rid is tagged {:?}",
            claim.map_or(if gated { "committed" } else { "uncommitted" }, commit_name),
            rows
        )
    })
}

#[derive(Debug, Clone)]
pub struct AckEntry {
    pub node: NodeId,
    pub rid: Rid,
    pub tick: u64,
    pub at_ms: u64,
    pub kind: OutcomeKind,
    /// The answer left the node as a `MutateReply` to a requester (the
    /// sequencer's answer), as opposed to its own client's reply.
    pub reply: bool,
    /// The requester passing on the answer of this sequencer (the core
    /// said so: `AnswerSource::Relayed`): not judged, verified at the end
    /// of the run against the sequencer's own judged answer.
    pub relay_from: Option<NodeId>,
    /// The class the core said the answer waited for
    /// (`AnswerSource::Sequenced`; none for a `MutateReply`, which carries
    /// no source).
    pub claimed: Option<RowCommit>,
    pub judged: Option<Judgement>,
}

/// A change the lease holder `node` confirmed while the lease object listed
/// `backups`, whatever class the answer claimed or was judged.
#[derive(Debug, Clone)]
pub struct BesideBackup {
    pub node: NodeId,
    pub rid: Rid,
    pub at_ms: u64,
    pub backups: Vec<NodeId>,
    pub judged: Option<Judged>,
}

/// Of the confirmed changes `acks`, those of a node that is gone for good
/// while a backup listed at the answer is up: how many there are, and the
/// ones not `kept` (in the log or on a node that is up). The backup was there
/// to survive exactly this.
pub fn gone_with_the_root(
    acks: &[BesideBackup],
    up: impl Fn(NodeId) -> bool,
    returned_ok: impl Fn(Rid) -> bool,
    kept: impl Fn(Rid) -> bool,
) -> (usize, Vec<BesideBackup>) {
    let judged: BTreeMap<Rid, &BesideBackup> = acks
        .iter()
        .filter(|a| !up(a.node) && a.backups.iter().any(|b| up(*b)))
        .filter(|a| returned_ok(a.rid))
        .map(|a| (a.rid, a))
        .collect();
    let lost = judged
        .values()
        .filter(|a| !kept(a.rid))
        .map(|a| (*a).clone())
        .collect();
    (judged.len(), lost)
}

#[cfg(test)]
mod gone_with_the_root_tests {
    use super::*;

    /// Only a change of a node that is gone, beside a backup that is not,
    /// which its client heard, is judged; and it is lost if nothing keeps it.
    #[test]
    fn a_change_kept_nowhere_is_lost_with_its_root() {
        let ack = |seq, node, backup| BesideBackup {
            node,
            rid: Rid {
                node,
                incarnation: 1,
                seq,
            },
            at_ms: 0,
            backups: vec![backup],
            judged: Some(Judged::Final),
        };
        // Nodes 1 and 4 are gone. (3: a root that is up; 4: the backup is
        // gone too; 5: not heard.)
        let acks = [
            ack(1, 1, 2),
            ack(2, 1, 2),
            ack(3, 2, 3),
            ack(4, 1, 4),
            ack(5, 1, 2),
        ];
        let (judged, lost) =
            gone_with_the_root(&acks, |n| n == 2 || n == 3, |r| r.seq != 5, |r| r.seq == 2);
        assert_eq!(judged, 2);
        assert_eq!(lost.iter().map(|a| a.rid.seq).collect::<Vec<_>>(), [1]);
    }
}

impl AckEntry {
    pub fn is_relay(&self) -> bool {
        self.relay_from.is_some()
    }
}

/// Plan 43 C1-3, the C1-2/C1-3 review: the rids whose rollback the strict
/// durability check excuses — those the oracle itself judged answered as a
/// lone node's ([`committed_at_answer`]: no stronger class held, the
/// answerer's group was itself by the lease object it saw, no peer within
/// its budget), every judged answer of the rid that gave the outcome its
/// client heard. What the core *claims* is not consulted: a core that
/// wrongly claims `Lone` (the class-claim check judges that claim) must
/// not also hide the loss of a committed op.
///
/// An answer of another outcome is not the one rolled back: the rid run
/// again after the rollback, by rid, against a namespace without its
/// effect (`long-backup` seed 1063: a lone root's acknowledged unlink,
/// rolled back by the takeover of its successor, which refused the replay
/// `ENOENT`, the name gone meanwhile — a committed refusal the client
/// never heard). Without a client's answer (it gave up), every judged
/// answer counts.
pub fn lone_answered(acks: &[AckEntry]) -> HashSet<Rid> {
    let mut heard: BTreeMap<Rid, Vec<OutcomeKind>> = BTreeMap::new();
    for a in acks.iter().filter(|a| !a.reply) {
        heard.entry(a.rid).or_default().push(a.kind);
    }
    let mut lone: BTreeMap<Rid, bool> = BTreeMap::new();
    for a in acks.iter().filter(|a| !a.is_relay()) {
        let Some(j) = &a.judged else { continue };
        if heard.get(&a.rid).is_some_and(|k| !k.contains(&a.kind)) {
            continue;
        }
        *lone.entry(a.rid).or_insert(true) &= j.class == Some(Judged::Singleton);
    }
    lone.into_iter()
        .filter(|(_, l)| *l)
        .map(|(r, _)| r)
        .collect()
}

/// ADR-55 R-H: the rids a root answered `Final` from a row of its *own*
/// stream (the judged transaction's origin generation is one the answering
/// node minted for itself as root, `Oracles::own_stream_rows`), by an answer
/// whose kind the client heard (the filter of [`lone_answered`]). Such an
/// answer rests on log rows plus the stream alone, so one that only a
/// rolled-back effect explains is a violation, not the L2 window of a holder
/// that had acknowledged a Local/Lone effect and then died.
pub fn own_stream_answered(
    acks: &[AckEntry],
    own_stream_rows: &HashMap<(u64, u64), OwnStreamRow>,
) -> HashSet<Rid> {
    let mut heard: BTreeMap<Rid, Vec<OutcomeKind>> = BTreeMap::new();
    for a in acks.iter().filter(|a| !a.reply) {
        heard.entry(a.rid).or_default().push(a.kind);
    }
    acks.iter()
        .filter(|a| !a.is_relay())
        .filter(|a| heard.get(&a.rid).is_none_or(|k| k.contains(&a.kind)))
        .filter(|a| {
            let Some(j) = a.judged.as_ref() else {
                return false;
            };
            let Some(tx) = j.tx.as_ref() else {
                return false;
            };
            let gen = tx.origin.0;
            j.class == Some(Judged::Final)
                && gen != 0
                && own_stream_rows
                    .iter()
                    .any(|((g, _), row)| *g == gen && row.1 == a.node)
        })
        .map(|a| a.rid)
        .collect()
}

/// The transaction in `txs` carrying `rid`'s outcome as `want`.
fn find_tx(txs: &[BackupTx], rid: Rid, want: Option<Code>) -> Option<&BackupTx> {
    txs.iter().find(|t| carries_as(&t.records, rid, want))
}

fn journal_of(meta: &Meta) -> Vec<BackupTx> {
    Replica::journal_txs_from(meta, 0, usize::MAX)
}

/// The class an answer by `answerer` (in state `st`) of `rid`'s `outcome`
/// belongs to, judged against every node's store, the bucket's lease and
/// log **as they are now**, independently of the core's claim.
pub fn committed_at_answer(
    o: &Oracles,
    answerer: NodeId,
    st: &AnswererState,
    rid: Rid,
    outcome: &MutateOutcome,
) -> Judgement {
    // What the transaction must carry: the answer's own outcome (a
    // completion for an acceptance, a refusal of the answer's code for a
    // refusal). Whatever else carries the rid is a mismatch.
    let want = outcome_kind(outcome).and_then(|k| k.record_code());
    let mut detail: Vec<String> = Vec::new();
    let lease = o.bucket.peek_lease();
    let own = o.store(answerer);
    let own_txs = own.as_deref().map(journal_of).unwrap_or_default();
    // The lease holder's journal (a successor that re-shipped the row, or
    // the root that appended a delegate's row).
    let holder = lease.as_ref().map(|l| l.holder).filter(|h| *h != 0);
    let holder_txs: Vec<BackupTx> = match holder {
        Some(h) if h == answerer => own_txs.clone(),
        Some(h) => o.store(h).as_deref().map(journal_of).unwrap_or_default(),
        None => Vec::new(),
    };
    // T: the answerer's own transaction, else the holder's.
    let tx: Option<TxRef> = if let Some(t) = find_tx(&own_txs, rid, want) {
        Some(TxRef {
            node: answerer,
            first: t.first,
            last: t.last,
            origin: t.origin,
            epoch: st.epoch.unwrap_or(0),
            records: t.records.clone(),
        })
    } else {
        find_tx(&holder_txs, rid, want).map(|t| TxRef {
            node: holder.unwrap_or(0),
            first: t.first,
            last: t.last,
            origin: t.origin,
            epoch: lease.as_ref().map_or(0, |l| l.epoch),
            records: t.records.clone(),
        })
    };

    // Plan 46 M1.1 step 5: the group a root row commits by is the one of
    // the version it was journaled in.
    let row_backups = {
        let version_of = |node: NodeId| -> Option<u64> {
            o.store(node)?
                .journal_classes_of_rid(rid)
                .ok()?
                .into_iter()
                .find_map(|c| match c {
                    constellation_meta::RowCommit::Group {
                        config_version,
                        on: constellation_meta::GroupOn::Root,
                    } => Some(config_version),
                    _ => None,
                })
        };
        version_of(answerer)
            .or_else(|| holder.and_then(version_of))
            .and_then(|v| o.version_backups.lock().unwrap().get(&v).cloned())
    };
    let class = classify(
        o,
        answerer,
        st,
        (rid, want),
        lease.as_ref(),
        row_backups.as_deref(),
        tx.as_ref(),
        &own_txs,
        &holder_txs,
        &mut detail,
    );
    // The same rid carried with another outcome anywhere an answer's
    // commit is read from.
    let mut others: Vec<String> = Vec::new();
    if let Some((seq, code)) = o.bucket.archive.outcome_code(rid) {
        if code != want {
            others.push(format!(
                "the archive (segment {seq}) carries {}",
                describe_code(code)
            ));
        }
    }
    let other_in = |txs: &[BackupTx]| {
        txs.iter()
            .find_map(|t| carries_other(&t.records, rid, want))
    };
    if let Some(code) = other_in(&own_txs) {
        others.push(format!(
            "the answerer's journal carries {}",
            describe_code(code)
        ));
    }
    if holder.is_some_and(|h| h != answerer) {
        if let Some(code) = other_in(&holder_txs) {
            others.push(format!(
                "the lease holder {}'s journal carries {}",
                holder.unwrap_or(0),
                describe_code(code)
            ));
        }
    }
    let mismatch = (!others.is_empty()).then(|| others.join(" and "));
    let expected = if tx.is_none() && class.is_none() {
        Expected::Unjournaled
    } else {
        expected_class(o, answerer, st, rid, lease.as_ref(), tx.as_ref())
    };
    Judgement {
        class,
        expected,
        tx,
        detail: detail.join("; "),
        mismatch,
    }
}

#[allow(clippy::too_many_arguments)]
fn classify(
    o: &Oracles,
    answerer: NodeId,
    st: &AnswererState,
    (rid, want): (Rid, Option<Code>),
    lease: Option<&Lease>,
    row_backups: Option<&[NodeId]>,
    tx: Option<&TxRef>,
    own_txs: &[BackupTx],
    holder_txs: &[BackupTx],
    detail: &mut Vec<String>,
) -> Option<Judged> {
    // 1. Archive.
    if let Some((seq, _, _)) = o.bucket.archive.outcome_as(rid, want) {
        detail.push(format!("archive: in applied segment {seq}"));
        return Some(Judged::Archive);
    }
    detail.push("archive: not in an applied unfenced segment".into());

    // 2. RootGroup: the lease object's holder and every listed backup.
    // (A version that lists nobody is the configuration of a row stamped for
    // a listing that was out when it was journaled: the set the lease lists
    // now is the group it rests on.)
    let group = row_backups
        .filter(|g| !g.is_empty())
        .or(lease.map(|l| l.backups.as_slice()));
    match (lease, tx) {
        (Some(l), Some(t))
            if t.origin == (0, 0) && group.is_some_and(|g| !g.is_empty()) =>
        {
            match root_group(o, l, group.unwrap_or(&[]), (rid, want), holder_txs) {
                Ok(()) => {
                    detail.push("root-group: holder and every listed backup hold it".into());
                    return Some(Judged::Group);
                }
                Err(why) => detail.push(format!("root-group: {why}")),
            }
        }
        (Some(l), Some(t)) if t.origin == (0, 0) => detail.push(format!(
            "root-group: the lease at epoch {} (holder {}) lists no backup (the row's version lists {row_backups:?})",
            l.epoch, l.holder
        )),
        (None, _) => detail.push("root-group: no lease object".into()),
        (_, None) => detail.push("root-group: no transaction of the rid".into()),
        _ => detail.push("root-group: not a root row".into()),
    }
    // 2b. RootGroup by the answerer's own epoch's configuration (plan 43
    // §4: the holder of epoch `e` and every backup listed at its last
    // version), once the lease moved past `e`.
    match root_group_by_epoch(o, answerer, st, (rid, want), lease, own_txs) {
        Ok(EpochGroupJudged::Committed(a)) => {
            detail.push(format!(
                "root-group-epoch: every backup {:?} of epoch {} holds it",
                a.backups, a.epoch
            ));
            o.root_group_by_epoch.lock().unwrap().push(a);
            return Some(Judged::Group);
        }
        Ok(EpochGroupJudged::NotApplicable) => {}
        Err(why) => detail.push(format!("root-group-epoch: {why}")),
    }

    // 3. DelegateNodeGroup.
    if let Some(t) = tx {
        let (g, i) = t.origin;
        if g != 0 {
            match deleg_group(o, answerer, st, (rid, want), g, i, t, lease, holder_txs) {
                Ok(why) => {
                    detail.push(format!("deleg-group: {why}"));
                    return Some(Judged::Group);
                }
                Err(why) => detail.push(format!("deleg-group: {why}")),
            }
        }
    }

    // 4. NonStealable: a designee, or an epoch's hold owner on a root row.
    if let Some(t) = tx {
        let (g, _) = t.origin;
        if g != 0 && st.non_stealable_gens.contains(&g) {
            detail.push(format!("non-stealable: holder of generation {g}"));
            return Some(Judged::Final);
        }
        if g == 0 && st.epoch_held {
            // Plan 46 M1.4 step 2: the hold is a group of the owner and a
            // member: committed once a member's store holds the row (as
            // streamed speculation of the hold's epoch, through the row's
            // last seq), not on the owner's disk alone.
            let epoch = st.epoch.unwrap_or(0);
            let member = o.stores.lock().unwrap().iter().find_map(|(n, m)| {
                (*n != answerer
                    && Replica::streamed_tip(&**m, epoch)
                        .ok()
                        .flatten()
                        .is_some_and(|tip| tip >= t.last))
                .then_some(*n)
            });
            if let Some(n) = member {
                detail.push(format!(
                    "hold-group: node {n}'s store holds the hold's journal through {}",
                    t.last
                ));
                return Some(Judged::Group);
            }
            detail.push("non-stealable: epoch hold owner, no member holds it".into());
            return Some(Judged::Final);
        }
    }

    // 5. Lone.
    if rid.node != answerer {
        detail.push(format!(
            "lone: rid is node {}'s, not the answerer's",
            rid.node
        ));
        return None;
    }
    let group_is_itself = match tx {
        // Plan 46 M1.2 step 13: no delegate is a singleton. The holder of the
        // generation has the root in its group at least; the singleton is
        // a lone root's alone (answering its own node's client for a row of
        // a delegate's stream it holds).
        Some(t) if t.origin.0 != 0 => {
            let holder = st.deleg_groups.iter().any(|(g, _)| *g == t.origin.0);
            if holder {
                detail.push(format!(
                    "lone: this node holds generation {} as its delegate; its group is never itself",
                    t.origin.0
                ));
            }
            !holder
        }
        Some(_) | None => match lease {
            Some(l) if l.holder == answerer && l.backups.is_empty() => true,
            Some(l) => {
                detail.push(format!(
                    "lone: lease holder {} lists backups {:?}",
                    l.holder, l.backups
                ));
                false
            }
            None => {
                detail.push("lone: no lease object".into());
                false
            }
        },
    };
    if !group_is_itself {
        return None;
    }
    // ADR-50 (S10-I1): a singleton answer for a row journaled after the
    // node's core was told of a peer is wrong, near or far, linked or not.
    if let Some(why) = o.told_peer_before(answerer, tx.map_or(u64::MAX, |t| t.last)) {
        detail.push(format!("lone: {why}"));
        return None;
    }
    // (`own_txs` only feeds T; a Lone answer needs no copy elsewhere.)
    let _ = own_txs;
    detail.push("lone: its group is itself and its core was told of no peer".into());
    Some(Judged::Singleton)
}

/// The answers of `answers` whose rid the archive does not carry with the
/// answer's outcome, the epoch's group not abandoned by an operator
/// (`GroupAbandoned { epoch, gen: 0 }` in an applied segment). A run that
/// did not reach quiescence (`converged` false) may not have shipped it
/// yet: there the rid must still be held somewhere with the answer's
/// outcome (a node's journal, backup tail or member copy).
fn epoch_group_unarchived(
    o: &Oracles,
    log: &super::check::Oracle,
    answers: &[EpochGroupAnswer],
    converged: bool,
) -> Vec<String> {
    let abandoned: BTreeSet<u64> = log
        .unfenced
        .values()
        .flat_map(|s| s.records.iter())
        .filter_map(|r| match r {
            LogRecord::GroupAbandoned { epoch, gen: 0, .. } => Some(*epoch),
            _ => None,
        })
        .collect();
    let mut seen: HashSet<(Rid, Option<Code>)> = HashSet::new();
    answers
        .iter()
        .filter(|a| !abandoned.contains(&a.epoch))
        .filter(|a| seen.insert((a.rid, a.want)))
        .filter(|a| o.bucket.archive.outcome_as(a.rid, a.want).is_none())
        .filter(|a| converged || !held_anywhere(o, a.rid, a.want))
        .map(|a| {
            let carried = o.bucket.archive.outcome_code(a.rid).map_or_else(
                || "nothing".to_string(),
                |(seq, code)| format!("{} (segment {seq})", describe_code(code)),
            );
            format!(
                "root_group_by_epoch_archived: node {} answered rid {:?} ({}) committed by \
                 epoch {}'s group {:?}, but at the end of the run the archive carries {carried} \
                 {}and no GroupAbandoned names epoch {}",
                a.answerer,
                a.rid,
                describe_code(a.want),
                a.epoch,
                a.backups,
                if converged {
                    ""
                } else {
                    "(the run did not converge, and no journal, tail or member copy holds it) "
                },
                a.epoch
            )
        })
        .collect()
}

/// How often a run comes near the fault that [`older_rows`] looks for.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct OlderRows {
    /// Markers in the log that name an epoch.
    pub markers: usize,
    /// Rows of an older epoch in another node's copy of an epoch that such a marker carries
    /// as far as their place, by copy, if the log does not have them yet.
    pub carried: usize,
    /// Those of which the marker says something else under their own epoch, or gives up a
    /// group: going by that alone, the node drops the row or runs it again.
    pub denied: usize,
}

impl std::ops::AddAssign for OlderRows {
    fn add_assign(&mut self, other: Self) {
        self.markers += other.markers;
        self.carried += other.carried;
        self.denied += other.denied;
    }
}

/// What the segment `payload`, if node `by` puts it into the log now, says of the older rows
/// in the copies of the others: a journal may begin with rows that its holder had taken over
/// from an older epoch (`TailOf`), and a claim that carries the journal so far carries them.
/// It judges nothing. (Not counted: a row that a later segment meets through a stored floor.)
pub(super) fn older_rows(o: &Oracles, by: NodeId, payload: &[u8]) -> OlderRows {
    let mut found = OlderRows::default();
    let Ok(seg) = segment::decode(payload) else {
        return found;
    };
    let mut through: BTreeMap<u64, u64> = BTreeMap::new();
    let mut given_up: BTreeMap<u64, u64> = BTreeMap::new();
    for rec in &seg.records {
        match rec {
            LogRecord::TailFollowsThrough {
                prev_epoch,
                through: end,
            } => {
                through.insert(*prev_epoch, *end);
            }
            LogRecord::GroupAbandoned {
                epoch,
                gen: 0,
                through_known,
            } => {
                given_up.insert(*epoch, *through_known);
            }
            _ => {}
        }
    }
    let named: BTreeSet<u64> = through.keys().chain(given_up.keys()).copied().collect();
    if named.is_empty() {
        return found;
    }
    found.markers = 1;
    let stores = o.stores.lock().unwrap().clone();
    for (_, meta) in stores.iter().filter(|(node, _)| **node != by) {
        for epoch in &named {
            let end = through.get(epoch).max(given_up.get(epoch)).copied();
            let end = end.unwrap_or(0);
            // (A read fault reads as no copy: this only counts.)
            let mut copy = meta
                .member_copy(*epoch)
                .ok()
                .flatten()
                .map_or(vec![], |c| c.1);
            copy.extend(meta.backup_tail(*epoch).unwrap_or_default());
            let streamed = stores
                .keys()
                .filter_map(|s| meta.kept_streamed(*epoch, *s).ok());
            let streamed: Vec<BackupTx> = streamed.flatten().collect();
            let copy = copy.iter().map(|t| (t, false));
            for (tx, streamed) in copy.chain(streamed.iter().map(|t| (t, true))) {
                let Some(LogRecord::TailOf {
                    epoch: own, jseq, ..
                }) = tx.records.first()
                else {
                    continue;
                };
                if tx.last > end || meta.log_names_seq(*own, *jseq).unwrap_or(true) {
                    continue;
                }
                found.carried += 1;
                let denied = if streamed {
                    given_up.keys().any(|e| e >= epoch)
                } else {
                    given_up.contains_key(epoch) || through.get(own).is_some_and(|t| jseq > t)
                };
                found.denied += usize::from(denied);
            }
        }
    }
    found
}

/// Whether any node's journal, backup tail (of any epoch a lease landed in)
/// or member copy holds a transaction carrying `rid` as `want`.
pub(super) fn held_anywhere(o: &Oracles, rid: Rid, want: Option<Code>) -> bool {
    let epochs: Vec<u64> = o.epoch_backups.lock().unwrap().keys().copied().collect();
    let stores: Vec<Arc<Meta>> = o.stores.lock().unwrap().values().cloned().collect();
    let carries = |txs: &[BackupTx]| txs.iter().any(|t| carries_as(&t.records, rid, want));
    stores.iter().any(|m| {
        carries(&journal_of(m))
            || epochs
                .iter()
                .any(|e| m.backup_tail(*e).is_ok_and(|t| carries(&t)))
            // (A read fault reads as no member copy: the check stays strict.)
            || m.member_copy_epochs().unwrap_or_default().iter().any(|e| {
                m.member_copy(*e)
                    .ok()
                    .flatten()
                    .is_some_and(|(_, t)| carries(&t))
            })
    })
}

/// RootGroup: the lease object's holder's journal and every listed
/// backup's tail hold the transaction (`Ok`), or why not.
fn root_group(
    o: &Oracles,
    l: &Lease,
    backups: &[NodeId],
    (rid, want): (Rid, Option<Code>),
    holder_txs: &[BackupTx],
) -> Result<(), String> {
    let Some(ht) = find_tx(holder_txs, rid, want) else {
        return Err(format!(
            "the lease holder {} (epoch {}) has no journal row of the rid",
            l.holder, l.epoch
        ));
    };
    backups_hold(o, l.epoch, backups, ht, Some((l.holder, holder_txs)))
}

/// What [`root_group_by_epoch`] found when it judged nothing wrong.
enum EpochGroupJudged {
    /// The rule's preconditions do not hold (no root row of the answerer's
    /// epoch, or the lease still at that epoch): another class judges.
    NotApplicable,
    Committed(EpochGroupAnswer),
}

/// RootGroup by the answerer's epoch (plan 43 §4, maintainer 2026-11-14):
/// the answerer's journal holds the rid's root row `T` (the answer's
/// outcome) whose audit row is of its epoch `e` with class
/// `Group{on: Root}`; the lease is past `e`; the last configuration that
/// landed in `e` lists at least one backup; and every one of them holds
/// `T`'s records at `T`'s position as a copy of `e`: in its tail of `e` at
/// or below its contiguous acknowledgement, in its member copy of `e`, or
/// re-shipped into its own journal under a later epoch. Neither the row's
/// own version nor the epoch a backup's role names is read. A configuration
/// that lists nobody is not this rule's: the answer falls through to the
/// other classes.
fn root_group_by_epoch(
    o: &Oracles,
    answerer: NodeId,
    st: &AnswererState,
    (rid, want): (Rid, Option<Code>),
    lease: Option<&Lease>,
    own_txs: &[BackupTx],
) -> Result<EpochGroupJudged, String> {
    use EpochGroupJudged::NotApplicable;
    let (Some(e), Some(l)) = (st.epoch, lease) else {
        return Ok(NotApplicable);
    };
    if l.epoch <= e {
        return Ok(NotApplicable);
    }
    let Some(store) = o.store(answerer) else {
        return Ok(NotApplicable);
    };
    // T: the transaction of the rid whose own audit row (by its first seq)
    // was journaled in epoch `e` as a root group's row.
    // (A read fault reads as no audit row: the rule judges nothing.)
    let audit = store.journal_rows_for_audit().unwrap_or_default();
    let Some(t) = own_txs.iter().find(|t| {
        t.origin == (0, 0)
            && carries_as(&t.records, rid, want)
            && audit.iter().any(|a| {
                a.first == t.first
                    && a.epoch == e
                    && matches!(
                        a.class,
                        RowCommit::Group {
                            on: constellation_meta::GroupOn::Root,
                            ..
                        }
                    )
            })
    }) else {
        return Ok(NotApplicable);
    };
    // (No configuration recorded for `e`: nobody listed, as for an empty one.)
    let backups = o
        .epoch_backups
        .lock()
        .unwrap()
        .get(&e)
        .cloned()
        .unwrap_or_default();
    if backups.is_empty() {
        return Err(format!(
            "the last configuration of epoch {e} lists nobody: not this rule's"
        ));
    }
    let mut by_member_copy = 0;
    for b in &backups {
        let Some(store) = o.store(*b) else {
            return Err(format!("backup {b} of epoch {e} has no registered store"));
        };
        let Some(arm) = holds_as_copy_of(&store, e, t) else {
            return Err(format!(
                "backup {b} of epoch {e} holds journal {}..={} neither in its acknowledged \
                 tail, nor in its member copy, nor re-shipped",
                t.first, t.last
            ));
        };
        by_member_copy += usize::from(arm == CopyArm::MemberCopy);
    }
    Ok(EpochGroupJudged::Committed(EpochGroupAnswer {
        answerer,
        rid,
        want,
        epoch: e,
        backups,
        by_member_copy,
    }))
}

/// Whether `store` holds `t` (journal row of epoch `e`) as a copy of `e`:
/// at `t`'s position in its tail of `e` at or below `backup_acked(e)`, or in
/// its member copy of `e`; or in its own journal as the re-ship, a row of a
/// later epoch.
fn holds_as_copy_of(store: &Meta, e: u64, t: &BackupTx) -> Option<CopyArm> {
    let same = |x: &BackupTx| x.first == t.first && x.last == t.last && x.records == t.records;
    // (A read fault reads as nothing held: the answer is not judged by it.)
    let acked = store.backup_acked(e).unwrap_or(0);
    let in_tail = store
        .backup_tail(e)
        .is_ok_and(|tail| tail.iter().any(|x| x.last <= acked && same(x)));
    if in_tail {
        return Some(CopyArm::Tail);
    }
    let in_member_copy = store
        .member_copy(e)
        .ok()
        .flatten()
        .is_some_and(|(_, txs)| txs.iter().any(same));
    if in_member_copy {
        return Some(CopyArm::MemberCopy);
    }
    // (A read fault reads as no audit row: no re-ship is counted.)
    let audit = store.journal_rows_for_audit().unwrap_or_default();
    journal_of(store)
        .iter()
        .any(|x| {
            audit
                .iter()
                .any(|a| a.first == x.first && is_reship_of(x, a.epoch, e, t))
        })
        .then_some(CopyArm::Reship)
}

/// Which of `holds_as_copy_of`'s arms held the row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CopyArm {
    Tail,
    MemberCopy,
    Reship,
}

/// Whether `x`, a journal row of epoch `x_epoch`, is the re-ship of journal
/// row `t` of epoch `e`: journaled in a later epoch, its records `t`'s
/// behind the identity `TailOf { e, t.first }`, or `t`'s verbatim when `t`
/// already carried one (a re-ship keeps the first journal's identity).
fn is_reship_of(x: &BackupTx, x_epoch: u64, e: u64, t: &BackupTx) -> bool {
    if x_epoch <= e {
        return false;
    }
    if matches!(t.records.first(), Some(LogRecord::TailOf { .. })) {
        return x.records == t.records;
    }
    match x.records.split_first() {
        Some((LogRecord::TailOf { epoch, jseq, .. }, rest)) => {
            *epoch == e && *jseq == t.first && rest == t.records.as_slice()
        }
        _ => false,
    }
}

/// Every backup in `backups` holds `ht` in its tail of `epoch` (or of the
/// epoch it now serves), or, being the lease holder, in its journal.
fn backups_hold(
    o: &Oracles,
    epoch: u64,
    backups: &[NodeId],
    ht: &BackupTx,
    holder: Option<(NodeId, &[BackupTx])>,
) -> Result<(), String> {
    for b in backups {
        if let Some((h, txs)) = holder {
            if h == *b && txs.iter().any(|t| t.records == ht.records) {
                continue;
            }
        }
        let Some(store) = o.store(*b) else {
            return Err(format!("listed backup {b} has no registered store"));
        };
        let mut epochs = vec![epoch];
        if let Ok(Some(role)) = store.backup_role() {
            if role.epoch != epoch {
                epochs.insert(0, role.epoch);
            }
        }
        let held = epochs.iter().any(|e| {
            store
                .backup_tail(*e)
                .map(|tail| tail.iter().any(|t| t.records == ht.records))
                .unwrap_or(false)
        });
        if !held {
            return Err(format!(
                "listed backup {b}'s tail (epochs {epochs:?}) lacks the row"
            ));
        }
    }
    Ok(())
}

/// A member (other than the hold's owner) of the hold of one of `epochs`
/// whose store held the hold's journal (its streamed copy) through `last` at
/// some event (`Oracles::note_streamed`). A node outside the hold's epoch
/// that streamed from the owner (a subscriber) is no member of its group.
fn hold_member_streamed(
    o: &Oracles,
    holder: Option<NodeId>,
    epochs: &[u64],
    last: u64,
) -> Option<NodeId> {
    let members = o.hold_members.lock().unwrap();
    o.streamed_seen
        .lock()
        .unwrap()
        .iter()
        .find_map(|((n, ep), tip)| {
            (Some(*n) != holder
                && epochs.contains(ep)
                && *tip >= last
                && members.get(ep).is_some_and(|m| m.contains(n)))
            .then_some(*n)
        })
}

/// A delegate's row the root appended, committed by the root's group: the
/// root's journal holds it, and so does every backup the root listed when it
/// appended it (at least one; a backup listed later does not count).
fn root_listed_hold(
    o: &Oracles,
    (rid, want): (Rid, Option<Code>),
    (g, i): (u64, u64),
    lease: Option<&Lease>,
    holder_txs: &[BackupTx],
) -> Result<String, String> {
    let Some(ht) = holder_txs
        .iter()
        .find(|x| x.origin == (g, i) && carries_as(&x.records, rid, want))
    else {
        return Err(format!("the root journal lacks ({g},{i})"));
    };
    let Some((e, at_append, _)) = o.appended.lock().unwrap().get(&(g, i)).cloned() else {
        return Err(format!("no append of ({g},{i}) was recorded"));
    };
    if at_append.is_empty() {
        return Err(format!(
            "the root of epoch {e} listed no backup at the append"
        ));
    }
    backups_hold(o, e, &at_append, ht, lease.map(|l| (l.holder, holder_txs)))?;
    Ok(format!(
        "the root journal and every backup {at_append:?} it listed at the append of epoch {e} hold ({g},{i})"
    ))
}

/// DelegateNodeGroup: the delegate holds `(g, i)`; each recorded backup's delegate
/// tail holds it (or, for a row the root appended, the root and every backup
/// it listed then hold it), or, with none recorded, the root's journal does and the
/// root's own configuration committed that copy: every backup the lease
/// object lists holds it (plan 46 §11, "M1.0 answers": a lone root's
/// journal is no second copy; with no backup the root commits by the
/// archive, judged before this).
/// No longer seen: a delegate's answer whose row a recorded delegate backup
/// lacks, when the root and every backup it listed at the append hold it.
#[allow(clippy::too_many_arguments)]
fn deleg_group(
    o: &Oracles,
    answerer: NodeId,
    st: &AnswererState,
    (rid, want): (Rid, Option<Code>),
    g: u64,
    i: u64,
    t: &TxRef,
    lease: Option<&Lease>,
    holder_txs: &[BackupTx],
) -> Result<String, String> {
    // The delegate's journal holds it — or the root appended it and the
    // delegate retired its row by that (`t` was found at the root then).
    let root_has = holder_txs
        .iter()
        .any(|x| x.origin == (g, i) && carries_as(&x.records, rid, want));
    if t.node != answerer && !root_has {
        return Err(format!("the row ({g},{i}) is not the answerer's"));
    }
    if t.node == answerer && !st.holds_gens.contains(&g) && !root_has {
        return Err(format!("the answerer holds no generation {g}"));
    }
    let backups: Vec<NodeId> = st
        .deleg_groups
        .iter()
        .filter(|(gen, _)| *gen == g)
        .flat_map(|(_, b)| b.iter().copied())
        .collect();
    if !backups.is_empty() {
        for b in &backups {
            let Some(store) = o.store(*b) else {
                return Err(format!("recorded backup {b} has no registered store"));
            };
            let held = store
                .deleg_backup_tail(g)
                .map(|tail| {
                    tail.iter()
                        .any(|d| d.idx == i && carries_as(&d.records, rid, want))
                })
                .unwrap_or(false);
            if !held {
                let own = format!(
                    "recorded backup {b}'s delegate tail of generation {g} lacks index {i}"
                );
                return root_listed_hold(o, (rid, want), (g, i), lease, holder_txs)
                    .map_err(|why| format!("{own}; by the root's group: {why}"));
            }
        }
        return Ok(format!("every recorded backup {backups:?} holds ({g},{i})"));
    }
    if root_has {
        // The root's copy counts when the TENURE THAT APPENDED the row
        // committed it, not by the lease at answer time: a row committed
        // under epoch 1's root and backup stays committed after a successor
        // sealed and re-shipped it (its lease may list no backup).
        let ht = holder_txs
            .iter()
            .find(|x| x.origin == (g, i) && carries_as(&x.records, rid, want))
            .expect("root_has");
        // Judge the tenure that appended the row, as recorded then.
        let Some((e, at_append, held)) = o.appended.lock().unwrap().get(&(g, i)).cloned() else {
            return Err(format!(
                "no backup recorded; the root journal holds ({g},{i}) but no append of it \
                 was recorded"
            ));
        };
        // The configuration the appending epoch ended with (or has now): a
        // backup added later in the epoch commits the row by its copy.
        let bs = o
            .epoch_backups
            .lock()
            .unwrap()
            .get(&e)
            .cloned()
            .unwrap_or_else(|| at_append.clone());
        // Plan 46 M1.4 step 3: an epoch hold is a group of the owner and a
        // member, so the root's copy counts in a hold once a member's store
        // holds the row: as streamed speculation of the hold's epoch through
        // the row's last seq (the member-acked seq the core counts by,
        // `Core::config_committed_jseq`), or, for the delegate that is the
        // member, as its own journal row (the stream delivers it back and
        // the member's store already holds it). The owner's journal alone
        // does not count. The core counts by the acks while the hold is in
        // force when it computes the ack, so a hold that began after the
        // append counts too.
        let hold_now = lease.is_some_and(|l| o.epoch_holds.lock().unwrap().contains(&l.holder));
        let holder = lease.map(|l| l.holder);
        let mut epochs = vec![e];
        if let Some(le) = lease.map(|l| l.epoch).filter(|le| *le != e) {
            epochs.push(le);
        }
        // (Streamed speculation exists only in a hold: no gate on the
        // tenure's record, which may be noted after the hold ended.)
        if let Some(n) = hold_member_streamed(o, holder, &epochs, ht.last) {
            return Ok(format!(
                "no backup recorded; the root journal holds ({g},{i}) in an epoch hold \
                 and node {n}'s store held the hold's journal through {}",
                ht.last
            ));
        }
        // (The group of a hold is the owner and one member: two copies. The
        // delegate's own journal is the second one only if it is a member of
        // the hold's epoch; any other delegate's row is the root's alone.)
        let delegate_member = {
            let members = o.hold_members.lock().unwrap();
            epochs
                .iter()
                .any(|ep| members.get(ep).is_some_and(|m| m.contains(&answerer)))
        };
        if (held || hold_now) && t.node == answerer && Some(answerer) != holder && delegate_member {
            return Ok(format!(
                "no backup recorded; the root journal holds ({g},{i}) in an epoch hold \
                 and the delegate {answerer}, a member, holds the row in its own journal"
            ));
        }
        // The same copy when the hold's owner answers its own node's client:
        // the delegate, a member of the hold's epoch, holds the row in its
        // own journal under its origin, which is what the member's
        // `StreamAheadAck` counts (the delivered-back batch installs nothing
        // there, so no streamed speculation shows). `locks-blips-tight-delegated`
        // seed 1175.
        if held || hold_now {
            let members = o.hold_members.lock().unwrap();
            let member_holds = |n: &NodeId| -> bool {
                *n != answerer
                    && Some(*n) != holder
                    && o.store(*n).is_some_and(|m| {
                        Replica::journal_txs_from(&*m, 0, usize::MAX)
                            .iter()
                            .any(|x| x.origin == (g, i) && carries_as(&x.records, rid, want))
                    })
            };
            if let Some(n) = epochs
                .iter()
                .filter_map(|ep| members.get(ep))
                .flat_map(|m| m.iter())
                .find(|n| member_holds(n))
            {
                return Ok(format!(
                    "no backup recorded; the root journal holds ({g},{i}) in an epoch hold \
                     and the delegate {n}, a member, holds the row in its own journal"
                ));
            }
        }
        // A restarted holder re-adopts its own lease at the same epoch and
        // lists no backup (`LeaseKeeper::granted_lease`: the same tenure goes
        // on); its lease names the epoch's group in an inherited tail of that
        // epoch, which a claimant collects (`Core::own_group_tail`). A row
        // the tail covers is committed by the copies of those members, judged
        // as a listed backup's are (`long-delegated-late-answers` seed 5005:
        // the backup-acked rows of epoch 1, answered after the root's restart
        // re-adopted epoch 1 with no backup and a tail naming node 3, which
        // held them).
        // (Safe because `backups_hold` requires every member to hold the exact
        // records; `through` is the journal tip at the re-adoption, so it
        // covers never-acked rows as well. Once the re-adopted holder clears
        // the tail the rows are in the archive, which the archive branch
        // above credits first. The group the row was appended under must be
        // among the tail's members, so a group named later does not credit a
        // row appended under an earlier one.)
        let tail = o.epoch_tails.lock().unwrap().get(&e).cloned();
        if let Some((members, _)) = tail.filter(|(m, t)| {
            bs.is_empty()
                && !m.is_empty()
                && ht.last <= *t
                && at_append
                    .iter()
                    .all(|b| Some(*b) == lease.map(|l| l.holder) || m.contains(b))
        }) {
            return match backups_hold(o, e, &members, ht, lease.map(|l| (l.holder, holder_txs))) {
                Ok(()) => Ok(format!(
                    "no backup recorded; the root journal holds ({g},{i}) and the epoch {e} \
                     group its re-adoption's tail names holds it: every member {members:?}"
                )),
                Err(w) => Err(format!(
                    "no backup recorded; the root journal holds ({g},{i}) but the epoch {e} \
                     group its re-adoption's tail names does not: {w}"
                )),
            };
        }
        if bs.is_empty() {
            return Err(format!(
                "no backup recorded; the root journal holds ({g},{i}) but the tenure of \
                 epoch {e} that appended it listed no backup (only the archive commits a lone \
                 root's copy; a lone root's journal is no second copy)"
            ));
        }
        // The holder's own journal stands in only for a listed backup that
        // inherited the row by sealing; the appending tenure's backups must
        // hold it.
        match backups_hold(o, e, &bs, ht, lease.map(|l| (l.holder, holder_txs))) {
            Ok(()) => Ok(format!(
                "no backup recorded; the root journal holds ({g},{i}) and the tenure of \
                 epoch {e} committed it: every backup {bs:?} holds it"
            )),
            Err(w) => Err(format!(
                "no backup recorded; the root journal holds ({g},{i}) but the tenure of \
                 epoch {e} did not commit it: {w}"
            )),
        }
    } else {
        Err(format!(
            "no backup recorded and the root's journal lacks the appended row ({g},{i})"
        ))
    }
}

/// Plan 46 M1.1 steps 3 and 4: `row_version_matches_config`, the sim's form
/// of the model property. A journal row carries the version of the
/// configuration in force where it was journaled, and which configuration
/// that is follows from the rule (`Core::root_rule`, `Core::deleg_rule`), so
/// the oracle judges each row against the newest version of the namespace its
/// rule is stamped from:
///
/// - `Group{on: Delegate}`: the generation's `DelegateNodeGroup` configuration as
///   the journaling node's replica has applied it (`DelegateState::
///   group_version`; 0 while no record is applied).
/// - `Group{on: Root}`: the root's lease configuration (`config_version` of
///   the lease object) of the row's epoch. A row journaled while no lease is
///   held (epoch 0) carries the version of the lease the node last held, 0
///   if it never held one, "no configuration yet"
///   (`Core::root_config_version`). A takeover's re-journaled tail of the
///   predecessor carries the successor's configuration (the one in force in
///   the journal the rows are in: `Core::apply_backup_tail`), and so does a
///   fast-path row journaled in the window after `clear_holder_epoch` (the
///   version last published): no version-0 placeholder is accepted under a
///   lease.
/// - `Final` carries no version and is not judged.
/// - `Group{on: Archive}` and `Singleton`: both namespaces stamp them (the
///   root's rule: the lease's; a delegate's: its group's, and an archive row
///   of a delegate that has no group (`ack=s3`, or the generation ended) is
///   version 0, "no group"). A row of a delegation stream executed on a node
///   that held no lease (epoch 0) is the delegate's: its group's. A
///   root-journal row (no stream) is the lease's. A stream row journaled
///   under a lease (a delegate that is also the root, or the root's append)
///   may be either: a violation only when neither holds.
///
/// "In force" is the configuration the journaling node has applied: the lease
/// its core holds (a landing the holder has not read yet is not in force for
/// it: add-then-record journals the old version until the holder learns the
/// change, and the record commits under both), the `DelegateNodeGroup` record its
/// replica has applied. A delegate's group is judged by journal position
/// (`Meta::deleg_group_at`: the version applied when the row was journaled,
/// exactly); the lease's version by event (below; the lease has no per-position history to judge by,
/// and the event's lag is exactly the fast path's: it stamps the rule the core published at the
/// end of its previous event, so a root row's version is the lease's at that event or at this one). The version the node had applied at its previous
/// event is as good as the one at this event (a published rule the fast path
/// stamped, a record the store applied after the core's last read, which the
/// fast path refuses). An older version, one that existed but was
/// superseded before the previous event, is a violation: the row would wait
/// for a rule no longer in force. A row stamped from anything else (the
/// `per_row_class` control) is in neither.
#[derive(Debug, Default)]
pub struct RowVersions {
    /// The newest `config_version` a lease object carried, per epoch, as the
    /// bucket saw them land.
    lease_top: BTreeMap<u64, u64>,
    /// The lease version each node's core had applied at its previous event
    /// (`tick`).
    lease_seen: BTreeMap<NodeId, u64>,
    /// The `DelegateNodeGroup` version each node's replica had applied at its
    /// previous event, per generation it has a row of.
    group_seen: BTreeMap<(NodeId, u64), u64>,
    /// The highest `DelegateNodeGroup` version any store has held of a generation:
    /// the one in force when the generation ended within an event (its
    /// group row goes with it), which a row journaled before the end carries.
    group_top: BTreeMap<u64, u64>,
    /// The highest journal seq judged per node.
    judged_to: BTreeMap<NodeId, u64>,
    /// The rule each judged row (node, first seq) carried when it was
    /// judged: a row seen again under another rule was re-tagged.
    judged_class: BTreeMap<(NodeId, u64), constellation_meta::RowCommit>,
    /// Re-tags judged (plan 46 M1.1 review, SHOULD-1).
    pub retags: usize,
    /// Plan 46 M1.4 step 2: the continuation epochs a node's core has held
    /// as a hold. A hold's rows carry the epoch's number as their version
    /// (the epoch is the configuration; no lease CAS moves a hold's
    /// membership), so the hold's configuration is "an epoch some node held".
    hold_epochs: std::collections::BTreeSet<u64>,
    pub checked: usize,
    pub unstamped: usize,
    pub violations: Vec<String>,
}

impl RowVersions {
    /// `node`'s core holds the hold of continuation epoch `epoch`.
    pub fn hold_held(&mut self, epoch: u64) {
        self.hold_epochs.insert(epoch);
    }

    pub fn lease_landed(&mut self, epoch: u64, version: u64) {
        self.lease_top.insert(epoch, version);
    }

    /// `node`'s journal was wiped: its seqs start again.
    pub fn forget(&mut self, node: NodeId) {
        self.judged_to.remove(&node);
        self.judged_class.retain(|(n, _), _| *n != node);
    }

    /// An event of `node` is over: what its core can have read by now is the
    /// lag the next event's rows are judged with.
    pub fn tick(&mut self, node: NodeId, lease_now: u64, group_now: &dyn Fn(u64) -> u64) {
        self.lease_seen.insert(node, lease_now);
        let gens: Vec<(NodeId, u64)> = self
            .group_seen
            .keys()
            .filter(|(n, _)| *n == node)
            .copied()
            .collect();
        for (n, g) in gens {
            self.group_seen.insert((n, g), group_now(g));
        }
    }

    /// Judge the rows of `node`'s journal that are new since the last call
    /// (`rows`: `Meta::journal_rows_for_audit`), `group_now(gen)` being the
    /// `DelegateNodeGroup` version `node`'s replica has applied for `gen`.
    pub fn judge(
        &mut self,
        node: NodeId,
        rows: &[constellation_meta::AuditRow],
        lease_now: u64,
        group_now: &dyn Fn(u64) -> u64,
        group_max: &dyn Fn(u64) -> u64,
        group_at: &dyn Fn(u64, u64) -> Option<u64>,
    ) {
        let from = self.judged_to.get(&node).copied().unwrap_or(0);
        let lease_prev = self.lease_seen.get(&node).copied();
        // The group versions the node had applied at its previous event,
        // read once for the whole call: a generation's first row seeds its
        // entry below with the version applied *now*, which is no previous
        // event's for the rows of the same event after it (two rows of a new
        // generation journaled before its first `DelegateNodeGroup` record was
        // installed in that event: the second was judged against the record,
        // long-delegated-backup seed 634).
        let group_before: BTreeMap<u64, u64> = self
            .group_seen
            .iter()
            .filter(|((n, _), _)| *n == node)
            .map(|((_, g), v)| (*g, *v))
            .collect();
        // A row judged before and carrying another rule now was re-tagged
        // (`Meta::reclass_journal_tx`): the configuration it was journaled
        // in does not change with the re-tag, so it keeps its version (never
        // the placeholder 0); one that had none (`Final`) is judged as a new
        // row. Never judged again would let a re-tag drop the version
        // unseen (plan 46 M1.1 review, SHOULD-1).
        let mut rejudge: Vec<u64> = Vec::new();
        for row in rows.iter().filter(|r| r.first <= from) {
            let Some(before) = self.judged_class.get(&(node, row.first)).copied() else {
                continue;
            };
            if before == row.class {
                continue;
            }
            self.retags += 1;
            self.judged_class.insert((node, row.first), row.class);
            match (before.config_version(), row.class.config_version()) {
                // Plan 46 M1.4 step 2: a row answered in a hold is re-tagged
                // the hold's (an older configuration's row answered by the
                // hold's rule), and a hold's row answered after it ended is
                // re-tagged by the node's rule then: the hold's epoch is a
                // configuration of its own.
                (Some(_), Some(_)) if before.is_hold() => {}
                (Some(_), Some(_)) if row.class.is_hold() => rejudge.push(row.first),
                (None, _) => rejudge.push(row.first),
                (Some(was), Some(now)) if was == now => {}
                (Some(_), None) => {}
                (Some(was), Some(now)) => self.violations.push(format!(
                    "row_version_matches_config: node {node} journal seq {} was re-tagged \
                     {before:?} -> {:?}: a re-tag keeps the row's version ({was}), not {now}",
                    row.first, row.class
                )),
            }
        }
        let present: std::collections::BTreeSet<u64> = rows.iter().map(|r| r.first).collect();
        self.judged_class
            .retain(|(n, s), _| *n != node || present.contains(s));
        for row in rows
            .iter()
            .filter(|r| r.first > from || rejudge.contains(&r.first))
        {
            let (seq, epoch, gen, idx, class) = (row.first, row.epoch, row.gen, row.idx, row.class);
            if seq > from {
                self.judged_to.insert(node, seq);
            }
            self.judged_class.insert((node, seq), class);
            if gen != 0 {
                let top = self.group_top.entry(gen).or_default();
                *top = (*top).max(group_max(gen));
            }
            let Some(v) = class.config_version() else {
                // `Final`: no configuration to carry.
                self.unstamped += 1;
                continue;
            };
            self.checked += 1;
            // The lease the core holds, else the one it last held
            // (`Core::root_config_version`), whatever the row's epoch: a row
            // journaled at epoch 0 after the lease was lost (the window after
            // `clear_holder_epoch`, an inbox drain after a deposition) belongs
            // to the last tenure's configuration, and a node that never held
            // one has version 0, "no configuration yet".
            let in_lease = v == lease_now || Some(v) == lease_prev;
            let group_prev = group_before.get(&gen).copied().unwrap_or(0);
            // The version the node's replica had applied at the row's journal
            // position (`Meta::deleg_group_at`), exactly: a stamp one record
            // behind is caught even when the record was applied in the same
            // event. Without a recorded history (a replica rebuilt from the
            // log) the node's applied version now or at its previous event.
            let ended = group_now(gen) == 0 && v == self.group_top.get(&gen).copied().unwrap_or(0);
            let in_group = gen != 0
                && match group_at(gen, seq) {
                    Some(in_force) => v == in_force,
                    None => v == group_now(gen) || v == group_prev || ended,
                };
            let ok = match class {
                constellation_meta::RowCommit::Group {
                    on: constellation_meta::GroupOn::Delegate,
                    ..
                } => in_group,
                constellation_meta::RowCommit::Group {
                    on: constellation_meta::GroupOn::Root,
                    ..
                } => in_lease,
                // The hold's configuration is its epoch's number.
                constellation_meta::RowCommit::Group {
                    on: constellation_meta::GroupOn::Hold,
                    ..
                } => self.hold_epochs.contains(&v),
                // A delegate's archive row with no group: version 0.
                constellation_meta::RowCommit::Group {
                    on: constellation_meta::GroupOn::Archive,
                    ..
                } if gen != 0 && v == 0 => true,
                _ if gen == 0 => in_lease,
                _ if epoch == 0 => in_group,
                _ => in_lease || in_group,
            };
            if gen != 0 {
                self.group_seen.entry((node, gen)).or_insert(group_now(gen));
            }
            if !ok {
                self.violations.push(format!(
                    "row_version_matches_config: node {node} journal seq {seq} (epoch {epoch}, \
                     stream ({gen},{idx})) {class:?}: version {v} is not the configuration in \
                     force (the node's lease: {lease_now}, at its previous event {lease_prev:?}, \
                     the newest landed in the epoch {:?}; the generation's group on this node: \
                     {}, before {group_prev})",
                    self.lease_top.get(&epoch),
                    group_now(gen)
                ));
            }
        }
    }
}

/// The class the core would be expected to give the answer (plan §5.1's
/// table), from the answerer's state.
fn expected_class(
    o: &Oracles,
    answerer: NodeId,
    st: &AnswererState,
    rid: Rid,
    lease: Option<&Lease>,
    tx: Option<&TxRef>,
) -> Expected {
    let g = tx.map_or(0, |t| t.origin.0);
    if g != 0 {
        // Plan 46 M1.2 step 13: no delegate answers from its disk alone;
        // every answer waits for the group (the root's append, when no
        // backup is recorded), a designation's or sticky grant's is final.
        let holder = st.deleg_groups.iter().any(|(gen, _)| *gen == g);
        return Expected::Class(if st.non_stealable_gens.contains(&g) {
            Judged::Final
        } else if !holder && rid.node == answerer && !o.told_has_peer(answerer) {
            // (A lone root answering its own node's client for a row of a
            // delegate's stream it holds.)
            Judged::Singleton
        } else {
            Judged::Group
        });
    }
    if st.epoch_held {
        return Expected::Class(Judged::Final);
    }
    let Some(l) = lease else {
        return Expected::Class(Judged::Archive);
    };
    if l.ack_policy == AckPolicy::S3 {
        return Expected::Class(Judged::Archive);
    }
    if !l.backups.is_empty() {
        return Expected::Class(Judged::Group);
    }
    if o.told_has_peer(answerer) {
        // ADR-50: with a peer on the roster, the archive.
        return Expected::Class(Judged::Archive);
    }
    if rid.node == answerer {
        Expected::Class(Judged::Singleton)
    } else {
        // Plan 43 C2's rule: a lone root answers another node's forward
        // from the archive (today such an answer is a violation).
        Expected::Class(Judged::Archive)
    }
}

// ---------------------------------------------------------------------
// I2 (b): one copy of a rid in the cluster.
// ---------------------------------------------------------------------

#[derive(Debug, Default, Clone)]
pub struct NodeCopies {
    pub queued: BTreeSet<Rid>,
    /// The queued rids whose entry stands for a committed answer (plan 43
    /// C1-4: the class is gated).
    pub queued_gated: BTreeSet<Rid>,
    pub executing: BTreeSet<Rid>,
}

/// Where each rid is queued for execution, per node, and the rids that were
/// ever queued on two nodes at once.
#[derive(Debug, Default)]
pub struct IdentityLedger {
    per_node: BTreeMap<NodeId, NodeCopies>,
    /// Plan 43 C1-4: a rid queued for execution on two nodes at once where a
    /// queued copy stands for a committed answer (what I2 (b) judges from C1).
    pub violations: BTreeMap<Rid, String>,
    /// The same pairs where no copy stands for a committed answer: the lone
    /// branch's and the delegations' (C2/C3 close them); counted, not judged.
    pub ungated: BTreeMap<Rid, String>,
    /// Plan 46 M0.2 review: rids `repair drop-held` rolled back and left
    /// queued with their op (a row of the group classes whose answer may
    /// have left: the entry is the only copy that keeps an acknowledged
    /// effect). Its requester, whose answer may never have arrived, retries
    /// by rid: gated behind the entry where it is queued, or answered from
    /// the entry's execution by the rid's outcome anywhere else — one
    /// execution either way, which the exactly-once check of the log
    /// judges (the requester's own queue, if its shadow was rolled back
    /// too, replays by the same rid). So a pair that includes such a rid is
    /// counted with the ungated ones, not judged.
    pub kept: BTreeSet<Rid>,
    /// L2: rids another node queued for execution with a gated class (a
    /// committed answer's entry), once each, with where and when. Counted,
    /// never judged: a deposed root's rebuild used to queue the gated copy
    /// of a delegate's row it had appended, which no oracle pair caught
    /// where no re-ask overlapped it.
    pub foreign_gated: BTreeMap<Rid, String>,
}

impl IdentityLedger {
    /// Node `node`'s replay queue and executing set after an event.
    pub fn update(
        &mut self,
        node: NodeId,
        queued: BTreeSet<Rid>,
        queued_gated: BTreeSet<Rid>,
        executing: BTreeSet<Rid>,
        tick: u64,
    ) {
        let copies = self.per_node.entry(node).or_default();
        if copies.queued == queued
            && copies.queued_gated == queued_gated
            && copies.executing == executing
        {
            return;
        }
        copies.queued = queued;
        copies.queued_gated = queued_gated;
        copies.executing = executing;
        let mine = copies.clone();
        for rid in &mine.queued_gated {
            if rid.node != node && !self.kept.contains(rid) {
                self.foreign_gated.entry(*rid).or_insert_with(|| {
                    format!("rid {rid:?} queued gated on {node} at tick {tick}")
                });
            }
        }
        let rids: BTreeSet<Rid> = mine.queued.union(&mine.executing).copied().collect();
        for rid in rids {
            if self.violations.contains_key(&rid) {
                continue;
            }
            for (other, c) in &self.per_node {
                if *other == node || !(c.queued.contains(&rid) || c.executing.contains(&rid)) {
                    continue;
                }
                let kinds = |c: &NodeCopies| {
                    let mut k = Vec::new();
                    if c.queued.contains(&rid) {
                        k.push("queued");
                    }
                    if c.executing.contains(&rid) {
                        k.push("executing");
                    }
                    k.join("+")
                };
                let text = format!(
                    "I2 one_identity_per_op: rid {rid:?} queued on {node} ({}) and {other} ({}) at tick {tick}",
                    kinds(&mine),
                    kinds(c)
                );
                if self.kept.contains(&rid) {
                    // (Counted, not judged: see `kept`.)
                    self.ungated.entry(rid).or_insert(text);
                } else if mine.queued_gated.contains(&rid) || c.queued_gated.contains(&rid) {
                    self.violations.insert(rid, text);
                } else {
                    self.ungated.entry(rid).or_insert(text);
                }
                break;
            }
        }
    }

    /// The operator's drop kept `rids` queued with their op ([`Self::kept`]).
    /// The ledger saw the queue change before the drop's answer reached the
    /// operator: whatever it judged of these rids in between is counted
    /// instead.
    pub fn keep(&mut self, rids: impl IntoIterator<Item = Rid>) {
        for rid in rids {
            self.kept.insert(rid);
            if let Some(text) = self.violations.remove(&rid) {
                self.ungated.entry(rid).or_insert(text);
            }
        }
    }

    /// The process died: what it was executing is gone; its persisted
    /// queue runs again at restart.
    pub fn crash(&mut self, node: NodeId) {
        if let Some(c) = self.per_node.get_mut(&node) {
            c.executing.clear();
        }
    }

    /// A restart without the journal: nothing is kept.
    pub fn wipe(&mut self, node: NodeId) {
        self.per_node.remove(&node);
    }
}

// ---------------------------------------------------------------------
// The end of a run: what the oracles counted.
// ---------------------------------------------------------------------

/// What the oracles found in one run (the strict flags decide which of
/// them fail it).
#[derive(Debug, Default)]
pub struct Findings {
    /// Late-landing U1(a): I4 landings of rids labelled `isolated-from-s3`
    /// (allowed, counted apart).
    pub i4_isolated_from_s3: usize,
    /// ADR-81: rids of unsettled `EIO`s that ran after it while only a copy
    /// of an earlier run was held (a backup tail, a member copy): excused
    /// as a run before the `EIO`, counted.
    pub i4_runs_behind_copy: usize,
    /// R2X (ADR-75): I4 landings of rids classified `r2-dark-holder`
    /// (counted apart), and of those the ones classified only because the
    /// window ends one ask cycle before the `EIO` (the F tail).
    /// The late landings of `i4`'s order check as it judges without the
    /// unrelated-op exemption (no violation by itself).
    pub i4_no_overtake: Vec<String>,
    pub i4_r2_dark_holder: usize,
    pub i4_r2_f_tail: usize,
    /// R2X: each classified rid's class, landed late or not.
    pub r2_classes: BTreeMap<Rid, super::check::R2Class>,
    /// R2X: the classified rids that landed late (those
    /// `i4_r2_dark_holder` counts).
    pub r2_late: BTreeSet<Rid>,
    /// R2X: the miss of each in-doubt rid whose unsettled `EIO` was labelled
    /// the non-stealable-holder class and that R2X did not classify.
    pub r2_misses: BTreeMap<Rid, String>,
    pub acks_by_class: BTreeMap<String, usize>,
    pub uncommitted_acks: BTreeMap<String, usize>,
    /// I2 (c) answers the operator's `abandon-group` gave up on purpose (the
    /// rid is in the operator-lost set): counted here, not judged.
    pub i2c_operator_lost: usize,
    /// Rids the operator's abandon gave up that a dead requester's inbox
    /// then re-ran by rid as a new row of the root (maintainer decision
    /// 2026-11-15; see `abandon_rerun_rids`).
    pub i2c_abandon_rerun: usize,
    pub unjournaled_refusals: BTreeMap<String, usize>,
    /// Plan 43 C2a, I1: answers whose rid a transaction carries with
    /// another outcome (by answer kind), and relays with no judged answer
    /// of the sequencer they name behind them.
    pub mismatched_acks: BTreeMap<String, usize>,
    pub unverified_relays: usize,
    /// Plan 43 C2a, D6 of C0: an unjournaled refusal answered to a client
    /// whose rid the log later completes (a failure under `strict_settle`).
    pub unjournaled_landed: Vec<String>,
    /// ADR-88 O2: a final refusal a requester was sent (a forward's reply)
    /// with no row of its rid in the answerer's journal before it left: one
    /// description each. Counted by [`Self::unjournaled_refusals`] too; this
    /// is the failing subset (a frozen epoch's `EROFS`, which the requester
    /// holds back and retries, is not).
    pub o2: Vec<String>,
    /// I1: the descriptions, in emission order.
    pub i1: Vec<String>,
    /// Answers RootGroup committed by the answerer's epoch's configuration
    /// (`Oracles::root_group_by_epoch`), and those whose rid the archive
    /// does not carry with the answer's outcome at the end of the run while
    /// no operator's `GroupAbandoned` names the epoch (strict on every
    /// configuration).
    pub root_group_by_epoch: usize,
    /// Backups of those answers judged by their member copy alone.
    pub root_group_by_epoch_member_copy: usize,
    pub root_group_by_epoch_unarchived: Vec<String>,
    /// Plan 43 C1-2: answers whose class claim is not borne out
    /// (`strict_commit` fails the run on one).
    pub class_claim: Vec<String>,
    /// Plan 46 M1.1 step 3: rows whose version is not their configuration's
    /// (`strict_commit` fails the run on one).
    pub row_version: Vec<String>,
    /// I2 (b): one description per rid queued on two nodes (a copy standing
    /// for a committed answer).
    pub i2: Vec<String>,
    /// I2 (b) where no copy stands for a committed answer (counted).
    pub i2_ungated: Vec<String>,
    /// L2: another node's rid queued with a gated class (counted).
    pub i2_foreign_gated: Vec<String>,
    /// I2 (c): one description per rid not completed verbatim.
    pub i2c: Vec<String>,
    pub i4: Vec<String>,
    pub i5: Vec<String>,
    /// Plan 46 M1.3 step 13: I5's operator branch. A rolled-back row of a
    /// stream the operator abandoned, past the cut the log gave it: the cost
    /// the abandon says it has (counted, not a violation).
    pub i5_operator: Vec<String>,
    /// ADR-47, check 1 (`nonholder_refused_a_designee_ran`): a rid the root
    /// refused for good under a non-stealable grant that a non-stealable
    /// generation executed and the log completes, with no client submission
    /// of it after the refusal.
    pub fence: Vec<String>,
    /// The same rows when their answer was given after the abandon was
    /// answered (a holder that came back and had not learned the end): not
    /// the cost the operator accepted, counted apart from `i5_operator` (the
    /// holder's `Final` rows are queued for replay by rid, never dropped).
    pub i5_after_end: Vec<String>,
    /// ADR-59 part B: rolled-back acknowledged rids I5 accepted because an
    /// unfenced `DropHeld` of the log names them (the operator's decision,
    /// counted and printed per seed, not judged).
    pub i5_drop_named: BTreeSet<Rid>,
    /// I6 (plan 43 C7b): TTL claims of a live lease.
    pub i6: Vec<String>,
    /// ADR-88 `echo_bound_true_time`: a bound forward that could run, in true
    /// time, after its requester may answer the rid in doubt, less the margin.
    pub echo_bound: Vec<String>,
    /// Plan 46 M1.2 step 3, `acked_at_or_below_cut` (`cut.rs`): answers for a
    /// row past its stream's cut; the rows judged and the abandon-excused.
    pub cut: Vec<String>,
    pub cut_judged: usize,
    pub cut_abandoned: usize,
    pub cut_refusals: usize,
    /// Plan 46 M1.3 step 4, `sticky_ends_only_by_holder_or_operator`
    /// (`sticky.rs`): sticky streams that ended otherwise, and the counts.
    pub sticky: Vec<String>,
    pub sticky_granted: usize,
    pub sticky_released: usize,
    pub sticky_abandoned: usize,
}

impl Findings {
    /// The first five violations of each oracle.
    pub fn examples(&self) -> Vec<String> {
        [
            &self.i1,
            &self.class_claim,
            &self.row_version,
            &self.i2,
            &self.i2c,
            &self.i4,
            &self.unjournaled_landed,
            &self.o2,
            &self.i5,
            &self.i6,
            &self.echo_bound,
            &self.cut,
            &self.sticky,
        ]
        .into_iter()
        .flat_map(|v| v.iter().take(5).cloned())
        .collect()
    }
}

/// The rids of `dropped` (those `repair drop-held` rolled back) whose effect
/// survives: the log has an outcome of the rid — it completes it, or carries
/// its refusal, the drop's own (`Io`, the dropped write, whose conflict copy
/// keeps what it wrote) or its replay's (the state it was replayed on no
/// longer admits it: replays refused are the existing contract, and a
/// content-bearing one makes a conflict copy). A dropped rid the log has no
/// outcome of is an acknowledged effect lost, and is judged as before.
pub fn survivors_of_drop(log: &super::check::Oracle, dropped: &BTreeSet<Rid>) -> BTreeSet<Rid> {
    let refused: HashSet<Rid> = log
        .unfenced
        .values()
        .flat_map(|seg| seg.records.iter())
        .filter_map(|rec| match rec {
            LogRecord::Refused { rid, .. } => Some(*rid),
            _ => None,
        })
        .collect();
    dropped
        .iter()
        .filter(|rid| log.completed_at.contains_key(rid) || refused.contains(rid))
        .copied()
        .collect()
}

/// ADR-59 part B: the rids the unfenced `DropHeld` records of the log name in
/// `rolled_back` and `queued`. The decision that caused a rollback is the artifact: durable,
/// operator-visible and written before the loss takes effect. What a node said
/// afterwards (`acked_lost`) is no source of it: a dropper that stays dead
/// reports nothing.
pub fn drop_named_rids(log: &super::check::Oracle) -> BTreeSet<Rid> {
    log.unfenced
        .values()
        .flat_map(|seg| seg.records.iter())
        .flat_map(|rec| match rec {
            // (And the queued replays it refuses: no transaction, a rid.)
            LogRecord::DropHeld {
                rolled_back,
                queued,
                ..
            } => rolled_back
                .iter()
                .filter_map(|(_, rid)| *rid)
                .chain(queued.iter().copied())
                .collect::<Vec<_>>(),
            _ => Vec::new(),
        })
        .collect()
}

/// ADR-59 part B: [`drop_named_rids`] with the identities the records name
/// each rid's row by (`(epoch, jseq)`, or the `TailOf` pair of a re-shipped one).
pub fn drop_named_idents(log: &super::check::Oracle) -> BTreeMap<Rid, BTreeSet<(u64, u64)>> {
    let mut out: BTreeMap<Rid, BTreeSet<(u64, u64)>> = BTreeMap::new();
    for rec in log.unfenced.values().flat_map(|seg| seg.records.iter()) {
        if let LogRecord::DropHeld { rolled_back, .. } = rec {
            for (ident, rid) in rolled_back {
                if let Some(rid) = rid {
                    out.entry(*rid).or_default().insert(*ident);
                }
            }
        }
    }
    out
}

/// Judges the claimed numbers that a takeover did not find and passed over because a drop in the
/// log names them (`Core::take_claim_drops`). Each is excused only if every change that a drop
/// names for it is in `listed`, what the nodes that run list; one named without a request never
/// is. `None`: the run did not come to rest, or a takeover was pending. Nothing is excused then.
pub fn claim_drops_verdict(
    log: &super::check::Oracle,
    claim_drops: &BTreeSet<(u64, u64)>,
    listed: Option<&HashSet<Rid>>,
) -> Result<(), String> {
    for number in claim_drops {
        let of = (log.unfenced.values().flat_map(|seg| seg.records.iter()))
            .filter_map(|rec| match rec {
                LogRecord::DropHeld { rolled_back, .. } => Some(rolled_back),
                _ => None,
            })
            .flatten();
        let named: Vec<_> = (of.filter(|(at, _)| at == number).map(|(_, rid)| *rid)).collect();
        let Some(listed) = listed else {
            return Err(format!(
                "tail_claim_short: a claim names {number:?}, neither the store nor the log has it, \
                 and the run ended not at rest (requests {named:?})"
            ));
        };
        let there = |rid: &Option<Rid>| rid.is_some_and(|rid| listed.contains(&rid));
        if named.is_empty() || !named.iter().all(there) {
            let there: Vec<_> = named.iter().map(there).collect();
            return Err(format!(
                "tail_claim_short: a claim names {number:?}, neither the store nor the log has it, \
                 and no node that runs lists every change dropped there (requests {named:?}, \
                 listed {there:?})"
            ));
        }
    }
    Ok(())
}

/// The numbers of the transactions that the simulator saw in the nodes' journals, as each
/// node first wrote them, read apart from what a node says of its drops.
#[derive(Debug, Default)]
pub struct Journaled {
    /// A transaction's first number, with each request that it completes and with `None`,
    /// to the last numbers it was seen with (another epoch gives a number again).
    last: HashMap<(u64, Option<Rid>), BTreeSet<u64>>,
}

impl Journaled {
    pub fn note(&mut self, tx: &BackupTx) {
        if tx.records.len() as u64 != tx.last + 1 - tx.first {
            return; // (Rows of it shipped already: seen before.)
        }
        let (first, last) = match tx.records.first() {
            Some(LogRecord::TailOf { jseq, last, .. }) => (*jseq, *last),
            _ => (tx.first, tx.last),
        };
        let rids = tx.records.iter().filter_map(|rec| match rec {
            LogRecord::Completed { rid } => Some(*rid),
            _ => None,
        });
        for rid in rids.map(Some).chain([None]) {
            self.last.entry((first, rid)).or_default().insert(last);
        }
    }

    /// What is wrong with how the segment `records` says which numbers its drops took out:
    /// `DropHeldSpans` stands right behind each `DropHeld` that names a transaction of more
    /// than one number, and nowhere else, and has exactly those, each with the last number
    /// that the transaction had in the journal. (`rows`: the records' numbers.)
    pub fn wrong_spans(&self, rows: &[u64], records: &[LogRecord]) -> Option<String> {
        for (i, rec) in records.iter().enumerate() {
            let before = i.checked_sub(1).map(|i| &records[i]);
            if matches!(rec, LogRecord::DropHeldSpans { .. })
                && !matches!(before, Some(LogRecord::DropHeld { .. }))
            {
                return Some(format!("record {i}: spans that no drop stands before"));
            }
            let LogRecord::DropHeld { rolled_back, .. } = rec else {
                continue;
            };
            let said: BTreeMap<(u64, u64), u64> = match records.get(i + 1) {
                Some(LogRecord::DropHeldSpans { spans }) => {
                    if rows.get(i + 1).copied() != rows.get(i).map(|row| row + 1) {
                        return Some(format!("record {i}: the spans are not of its transaction"));
                    }
                    let said: BTreeMap<_, _> = spans.iter().copied().collect();
                    if spans.is_empty() || said.len() != spans.len() {
                        return Some(format!("record {i}: no spans, or one twice: {spans:?}"));
                    }
                    said
                }
                _ => BTreeMap::new(),
            };
            if let Some(ident) = said
                .keys()
                .find(|i| !rolled_back.iter().any(|r| r.0 == **i))
            {
                return Some(format!(
                    "record {i}: a span of {ident:?}, which it did not drop"
                ));
            }
            for (ident, rid) in rolled_back {
                // (A row of a stream has one index.)
                let stream = ident.0 >= 1 << 62;
                let last = said.get(ident).copied().unwrap_or(ident.1);
                let seen = self.last.get(&(ident.1, *rid));
                let right = match seen {
                    _ if stream => !said.contains_key(ident),
                    Some(seen) => {
                        seen.contains(&last) && (last > ident.1) == said.contains_key(ident)
                    }
                    None => false,
                };
                if !right {
                    return Some(format!(
                        "record {i}: {ident:?} of {rid:?} is dropped up to {last}, and the \
                         journal had it up to {seen:?}"
                    ));
                }
            }
        }
        None
    }
}

/// Whether `ack` answered the very row a `DropHeld` of the log names (the
/// judged transaction is one of `named`'s identities for the rid). A later
/// retry of a named rid is another row: its rollback is judged as any.
pub fn acks_the_named_row(named: &BTreeMap<Rid, BTreeSet<(u64, u64)>>, ack: &AckEntry) -> bool {
    let (Some(idents), Some(t)) = (
        named.get(&ack.rid),
        ack.judged.as_ref().and_then(|j| j.tx.as_ref()),
    ) else {
        return false;
    };
    let ident = constellation_meta::tail_identity(&t.records).unwrap_or((t.epoch, t.first));
    idents.contains(&ident)
}

/// ADR-59 part B: of [`drop_named_rids`], those the log ends with neither a
/// `Refused` nor a `Completed` of: a decision whose effect no one applied (its
/// dropper died with the record in the log). A node that runs has to list each, or to run
/// it again (`dropped_and_not_listed`), with its content if one had a copy
/// (`dropped_content_not_listed`).
pub fn drop_decided_unapplied(log: &super::check::Oracle) -> BTreeSet<Rid> {
    let refused: HashSet<Rid> = log
        .unfenced
        .values()
        .flat_map(|seg| seg.records.iter())
        .filter_map(|rec| match rec {
            LogRecord::Refused { rid, .. } => Some(*rid),
            _ => None,
        })
        .collect();
    drop_named_rids(log)
        .into_iter()
        .filter(|rid| !log.completed_at.contains_key(rid) && !refused.contains(rid))
        .collect()
}

/// What the end-of-run check of a run's `repair drop-held` rolled-back rids
/// looks at (ADR-59, [`drop_ack_findings`]).
pub struct DropAcks<'a> {
    /// Every rid a drop rolled back.
    pub dropped: &'a BTreeSet<Rid>,
    /// The namespace ops the sim saw return `Ok`.
    pub acked_ns: &'a BTreeSet<Rid>,
    /// Every rid answered `Ok` to a client (the sim's history or an answer
    /// of the cluster a client was given): content ops too.
    pub acked: &'a BTreeSet<Rid>,
    /// Whether the log completes the rid.
    pub completed: &'a dyn Fn(&Rid) -> bool,
    /// The rids the log's `DropHeld` records name ([`drop_named_rids`]): the
    /// losses the operator took, judged by what the operator decided.
    pub lost: &'a BTreeSet<Rid>,
    /// The rids the drops reported as acknowledged and lost (`acked_lost`): a
    /// node-local report, which must be a subset of `lost`.
    pub reported: &'a BTreeSet<Rid>,
}

/// ADR-59 (part A): the first check a run's drops fail, with the rids.
///
/// 1. `drop_rolled_back_independent_acked`: a drop rolls back no
///    acknowledged namespace op (none carries content); no excuse.
/// 2. `drop_acked_loss_unrecorded`: a rid the drops reported lost that no
///    `DropHeld` of the log names (the report is no source of a loss).
/// 3. `drop_acked_loss_invisible`: every acknowledged rid a drop rolled back
///    that the log does not complete (a content op's commit, a refusal of the
///    replay) is named by a `DropHeld` of the log (`lost`); and every rid
///    reported lost was rolled back.
pub fn drop_ack_findings(d: &DropAcks) -> Option<(&'static str, Vec<Rid>)> {
    let independent: Vec<Rid> = d
        .acked_ns
        .iter()
        .filter(|rid| d.dropped.contains(rid))
        .copied()
        .collect();
    if !independent.is_empty() {
        return Some(("drop_rolled_back_independent_acked", independent));
    }
    let unrecorded: Vec<Rid> = d
        .reported
        .iter()
        .filter(|rid| !d.lost.contains(rid))
        .copied()
        .collect();
    if !unrecorded.is_empty() {
        return Some(("drop_acked_loss_unrecorded", unrecorded));
    }
    let invisible: Vec<Rid> = d
        .dropped
        .iter()
        .filter(|rid| d.acked.contains(rid) && !(d.completed)(rid) && !d.lost.contains(rid))
        .copied()
        .collect();
    if !invisible.is_empty() {
        return Some(("drop_acked_loss_invisible", invisible));
    }
    let unrolled: Vec<Rid> = d
        .reported
        .iter()
        .filter(|rid| !d.dropped.contains(rid))
        .copied()
        .collect();
    if !unrolled.is_empty() {
        return Some(("drop_acked_loss_invisible", unrolled));
    }
    None
}

/// The rids a run's operator abandon gave up beyond those a client saw
/// return: OK answers under a group class whose transaction is a delegate's
/// stream row (`origin` other than the holder's own `(0, 0)`) that the log
/// never completed. Only a dead delegate group held such a row; a row a
/// live group committed is in the log, and the holder's own rows are never
/// in this set.
pub fn unlogged_delegate_rows(o: &Oracles, log: &super::check::Oracle) -> BTreeSet<Rid> {
    o.acks
        .lock()
        .unwrap()
        .iter()
        .filter(|a| a.kind == OutcomeKind::Ok && !a.is_relay())
        .filter(|a| {
            a.judged.as_ref().is_some_and(|j| {
                j.class == Some(Judged::Group) && j.tx.as_ref().is_some_and(|t| t.origin.0 != 0)
            })
        })
        .filter(|a| !log.completed_at.contains_key(&a.rid))
        .map(|a| a.rid)
        .collect()
}

/// Whether the answer `a` is one the operator's abandon gave up: an OK
/// non-relay answer for a row `(g, idx)` of a generation the log shows
/// abandoned, `idx` past the cut of its end. `Final` is the holder's own
/// disk; `Group` counts only when the operator confirmed every node of the
/// group gone (the group the root listed at the abandon, ADR-61).
pub fn ack_given_up(
    a: &AckEntry,
    cuts: &super::cut::StreamCuts,
    confirmed: &BTreeSet<u64>,
) -> bool {
    a.kind == OutcomeKind::Ok
        && !a.is_relay()
        && a.judged.as_ref().is_some_and(|j| {
            j.tx.as_ref().is_some_and(|t| {
                let (g, idx) = t.origin;
                let class_ok = match j.class {
                    Some(Judged::Final) => true,
                    Some(Judged::Group) => confirmed.contains(&g),
                    _ => false,
                };
                class_ok
                    && g != 0
                    && cuts.abandoned.contains(&g)
                    && cuts.cut.get(&g).is_some_and(|cut| idx > *cut)
            })
        })
}

/// The origins `(g, idx)` of the non-relay answers of `rid` that were judged
/// `class`, with a transaction.
fn answer_origins(acks: &[AckEntry], rid: &Rid, class: Judged, ok_only: bool) -> Vec<(u64, u64)> {
    acks.iter()
        .filter(|a| a.rid == *rid && !a.is_relay())
        .filter(|a| !ok_only || a.kind == OutcomeKind::Ok)
        .filter_map(|a| {
            let j = a.judged.as_ref()?;
            (j.class == Some(class)).then_some(())?;
            Some(j.tx.as_ref()?.origin)
        })
        .collect()
}

/// ADR-55 D3's accepted cost: whether `explainer` (a tentative op) is one the
/// operator's `repair abandon --force` gave up that may explain the refusal
/// `observer` saw on the root's own stream. All must hold: every `Final`
/// answer of `observer` is a row `(g, idx)` of a generation the log shows
/// abandoned with `idx` past the cut of its end; `explainer` is in
/// `operator_lost`; and every `Final` OK answer of `explainer` (it needs one)
/// is a row of the same `g` with a lower index than the observer's. Aligns an abandon's
/// refusals with [`ack_given_up`], which moves only OK answers.
pub fn own_observed_operator_cost(
    acks: &[AckEntry],
    cuts: &super::cut::StreamCuts,
    operator_lost: &BTreeSet<Rid>,
    observer: &Rid,
    explainer: &Rid,
) -> bool {
    let seen = answer_origins(acks, observer, Judged::Final, false);
    let said = answer_origins(acks, explainer, Judged::Final, true);
    let past_cut = |(g, idx): &(u64, u64)| {
        *g != 0 && cuts.abandoned.contains(g) && cuts.cut.get(g).is_some_and(|cut| idx > cut)
    };
    operator_lost.contains(explainer)
        && !seen.is_empty()
        && !said.is_empty()
        && seen.iter().all(past_cut)
        && seen
            .iter()
            .all(|(g, idx)| said.iter().all(|(g2, idx2)| g2 == g && idx2 < idx))
}

/// The Group answers (rid and the origin of the abandoned row) of an abandon
/// that the log nevertheless completes (the maintainer decided this
/// allowance on 2026-11-15, I2 (c)): the op was
/// still in a dead requester's inbox, so after the abandon the root ran it
/// by rid as a new row of its own. All must hold: the answer passes
/// [`ack_given_up`] (Group class: every node confirmed gone, generation
/// abandoned, `idx` past the cut); the log completes the rid in a segment
/// after the one holding `GroupAbandoned` of the generation, whose origins
/// are only the root's own `(0, 0)`; and the rid was never returned to a
/// client (`returned`).
pub fn abandon_rerun_rids(
    o: &Oracles,
    log: &super::check::Oracle,
    cuts: &super::cut::StreamCuts,
    confirmed: &BTreeSet<u64>,
    returned: &BTreeSet<Rid>,
) -> BTreeSet<(Rid, (u64, u64))> {
    use constellation_meta::LogRecord;
    // (A `GroupAbandoned` only in a fenced segment finds nothing: the
    // allowance then does not apply, which fails safe.)
    let abandon_seq = |g: u64| {
        log.unfenced
            .iter()
            .find(|(_, s)| {
                s.records
                    .iter()
                    .any(|r| matches!(r, LogRecord::GroupAbandoned { gen, .. } if *gen == g))
            })
            .map(|(seq, _)| *seq)
    };
    o.acks
        .lock()
        .unwrap()
        .iter()
        .filter(|a| {
            a.judged
                .as_ref()
                .is_some_and(|j| j.class == Some(Judged::Group))
        })
        .filter(|a| ack_given_up(a, cuts, confirmed))
        .filter(|a| !returned.contains(&a.rid))
        .filter(|a| {
            let Some(g) = a
                .judged
                .as_ref()
                .and_then(|j| j.tx.as_ref())
                .map(|t| t.origin.0)
            else {
                return false;
            };
            let (Some(from), Some((seq, _))) = (abandon_seq(g), log.completed_at.get(&a.rid))
            else {
                return false;
            };
            *seq > from
                && log.unfenced.get(seq).is_some_and(|s| {
                    !s.origins.is_empty() && s.origins.iter().all(|x| *x == (0, 0))
                })
        })
        .filter_map(|a| {
            let t = a.judged.as_ref()?.tx.as_ref()?;
            Some((a.rid, t.origin))
        })
        .collect()
}

/// Tally the run's answers and run the end-of-run oracles: I2 (c) over the
/// answers' transactions and the log, I4 over the in-doubt answers and the
/// invocations, I5 over the rolled-back set (each rid with the tick of its
/// latest rollback: only an answer given before it was rolled back).
/// `operator_lost`: the rids the operator's `abandon-group` gave up (exempt
/// from I2 (c), counted in `i2c_operator_lost`).
/// `abandon_rerun`: the (rid, origin) of the Group answers
/// [`abandon_rerun_rids`] found (exempt from I2 (c), counted in
/// `i2c_abandon_rerun`).
/// `converged`: the run reached quiescence, so a group-answered rid the log
/// never completed is absent for good.
#[allow(clippy::too_many_arguments)]
pub fn end_of_run(
    o: &Oracles,
    log: &super::check::Oracle,
    in_doubt: &[(NodeId, Rid, u64, u64)],
    rolled_back: &HashMap<Rid, u64>,
    dropped: &BTreeMap<Rid, Seq>,
    operator_lost: &BTreeSet<Rid>,
    abandon_rerun: &BTreeSet<(Rid, (u64, u64))>,
    abandoned_at: &BTreeMap<u64, u64>,
    converged: bool,
) -> Findings {
    // `repair drop-held` is the operator's action: it rolls back what
    // depended on a lost write and replays it by rid after the write's
    // conflict copy, so a dropped rid is neither verbatim (I2c) nor
    // spared a rollback (I5) — but only if its effect survives
    // ([`survivors_of_drop`]).
    let survivors = survivors_of_drop(log, &dropped.keys().copied().collect());
    let survives = |rid: &Rid| survivors.contains(rid);
    let mut f = Findings {
        i1: o.i1_violations.lock().unwrap().clone(),
        class_claim: o.claim_violations.lock().unwrap().clone(),
        row_version: o.row_versions.lock().unwrap().violations.clone(),
        i6: o.leases.violations.lock().unwrap().clone(),
        echo_bound: o.echo_audit.lock().unwrap().violations.clone(),
        ..Findings::default()
    };
    {
        let answers = o.root_group_by_epoch.lock().unwrap();
        f.root_group_by_epoch = answers.len();
        f.root_group_by_epoch_member_copy = answers.iter().map(|a| a.by_member_copy).sum();
        f.root_group_by_epoch_unarchived = epoch_group_unarchived(o, log, &answers, converged);
    }
    {
        // (One guard: two in the literal above would deadlock.)
        let ledger = o.identity.lock().unwrap();
        f.i2 = ledger.violations.values().cloned().collect();
        f.i2_ungated = ledger.ungated.values().cloned().collect();
        f.i2_foreign_gated = ledger.foreign_gated.values().cloned().collect();
    }
    let drop_named_i2c = drop_named_idents(log);
    let acks = o.acks.lock().unwrap();
    let audit = o.fence_audit.lock().unwrap();
    f.fence = fence_findings(&audit, &acks, log);
    // Each rid's first OK answer judged other than `Lone` (its tick).
    let mut non_lone_ok: BTreeMap<Rid, u64> = BTreeMap::new();
    let mut verbatim: BTreeMap<Rid, String> = BTreeMap::new();
    let mut verbatim_seen: HashSet<Rid> = HashSet::new();
    for a in acks.iter().filter(|a| !a.is_relay()) {
        let Some(j) = &a.judged else { continue };
        let class = j.class.map_or("none", |c| c.name());
        *f.acks_by_class.entry(class.to_string()).or_default() += 1;
        if j.mismatch.is_some() {
            *f.mismatched_acks.entry(a.kind.name()).or_default() += 1;
        }
        if j.class.is_none() {
            if j.expected == Expected::Unjournaled && a.kind.is_refusal() {
                *f.unjournaled_refusals
                    .entry(a.kind.refusal_name())
                    .or_default() += 1;
                // ADR-88 O2: a final refusal that left a node as a forward's
                // reply (a requester hears it, or relays it) has the decider's
                // row before it goes: this one had none. (`EROFS` of a frozen
                // epoch is no final answer: its requester holds it and asks
                // again.)
                if a.reply && a.kind != OutcomeKind::Refused(Code::ReadOnly) {
                    f.o2.push(format!(
                        "O2 refusal_without_a_row: node {} answered rid {:?} ({}) at t={} ms \
                         (tick {}) as a forward's reply with no row of the rid in its journal \
                         (what the judgement saw: {})",
                        a.node,
                        a.rid,
                        a.kind.name(),
                        a.at_ms,
                        a.tick,
                        j.detail
                    ));
                }
                // `EROFS` (a frozen epoch's refusal) is not final: the
                // caller retries the op, the sim's client under the same
                // rid, and the op then runs.
                // (ADR-47: a designation's refusal that reached the client
                // is final, unless the client submitted the rid again; a
                // forward's reply the requester may hold back is not.)
                let retried = a.kind == OutcomeKind::Refused(Code::ReadOnly)
                    && (a.reply
                        || !audit.refusals.iter().any(|r| r.0 == a.rid && !r.2)
                        || audit.submits.iter().any(|s| s.0 == a.rid && s.1 > a.tick));
                if let Some((seq, i)) = log.completed_at.get(&a.rid).filter(|_| !retried) {
                    f.unjournaled_landed.push(format!(
                        "I4 unjournaled_then_landed: rid {:?} was refused ({}) by node {} at t={} ms \
                         (tick {}) with no refusal in any journal, and the log completes it at \
                         segment {seq} record {i} (answered {}; what the judgement saw: {})",
                        a.rid,
                        a.kind.name(),
                        a.node,
                        a.at_ms,
                        a.tick,
                        if a.reply {
                            "as a forward's reply"
                        } else {
                            "to its own client"
                        },
                        j.detail
                    ));
                }
            } else {
                *f.uncommitted_acks
                    .entry(format!("{}/{}", j.expected.name(), a.kind.name()))
                    .or_default() += 1;
            }
        }
        if a.kind == OutcomeKind::Ok && j.class != Some(Judged::Singleton) {
            let t = non_lone_ok.entry(a.rid).or_insert(a.tick);
            *t = (*t).min(a.tick);
        }
        // I2 (c): an OK answered under a group class names a transaction
        // the log must carry as it was committed.
        if a.kind == OutcomeKind::Ok && j.class == Some(Judged::Group) {
            if let Some(t) = &j.tx {
                if operator_lost.contains(&a.rid) || acks_the_named_row(&drop_named_i2c, a) {
                    // Given up on purpose by the operator's `abandon-group`
                    // (only that group held the row): exactly these rids; or
                    // the row a `DropHeld` of the log names.
                    if verbatim_seen.insert(a.rid) {
                        f.i2c_operator_lost += 1;
                    }
                } else if abandon_rerun.contains(&(a.rid, t.origin)) {
                    // The abandon gave the row up and the dead requester's
                    // inbox ran the op again by rid as the root's own row.
                    if verbatim_seen.insert(a.rid) {
                        f.i2c_abandon_rerun += 1;
                    }
                } else if let Some(why) =
                    not_verbatim(log, a.rid, t, converged).filter(|_| !survives(&a.rid))
                {
                    verbatim.entry(a.rid).or_insert_with(|| {
                        format!(
                            "I2c verbatim: rid {:?} answered OK by node {} at t={} ms (tick {}) \
                             under {} (T = node {} epoch {} rows {}..={} origin {:?}): {why}",
                            a.rid,
                            a.node,
                            a.at_ms,
                            a.tick,
                            class,
                            t.node,
                            t.epoch,
                            t.first,
                            t.last,
                            t.origin
                        )
                    });
                }
            }
        }
    }
    f.i2c = verbatim.into_values().collect();
    // Relays (plan 43 C2a): a requester passing an answer on must have a
    // sequencer's judged answer of the same outcome behind it, emitted
    // earlier — else the client heard an answer nobody gave.
    for a in acks.iter().filter(|a| a.is_relay()) {
        let from = a.relay_from.unwrap_or(0);
        let behind = acks.iter().any(|e| {
            e.node == from
                && e.rid == a.rid
                && e.reply
                && e.tick < a.tick
                && e.judged.is_some()
                && e.kind.record_code() == a.kind.record_code()
        });
        if !behind {
            f.unverified_relays += 1;
            let others: Vec<String> = acks
                .iter()
                .filter(|e| e.rid == a.rid)
                .map(|e| {
                    format!(
                        "node {} tick {} {} reply={} relay_from={:?} judged={}",
                        e.node,
                        e.tick,
                        e.kind.name(),
                        e.reply,
                        e.relay_from,
                        e.judged.is_some()
                    )
                })
                .collect();
            f.i1.push(format!(
                "I1 acked_implies_committed: relay of rid {:?} ({}) from node {from} by node {} \
                 at t={} ms (tick {}) with no judged answer of node {from} behind it \
                 (every answer of the rid: {})",
                a.rid,
                a.kind.name(),
                a.node,
                a.at_ms,
                a.tick,
                others.join("; ")
            ));
        }
    }
    // I4.
    let invokes = o.invokes.lock().unwrap().clone();
    // (Late-landing U1(a): the in-doubt answers that followed a failed
    // tombstone with S3 cut are judged apart, `isolated-from-s3`.)
    let labelled = o.isolated_from_s3_rids.lock().unwrap().clone();
    let (labelled_in_doubt, in_doubt): (Vec<_>, Vec<_>) = in_doubt
        .iter()
        .cloned()
        .partition(|(_, rid, _, _)| labelled.contains(rid));
    // The dropped rids that survive, each with the log head at its (latest)
    // drop: only a completion past it is the operator's replay.
    let mut replayed_after: BTreeMap<Rid, Seq> = survivors
        .iter()
        .map(|r| (*r, dropped.get(r).copied().unwrap_or(0)))
        .collect();
    // (A row the drop redid in place and shipped afterwards lands late the
    // same way; only I4 treats it so, I2c and I5 judge it as any row.)
    for (rid, head) in o.redone_heads.lock().unwrap().iter() {
        replayed_after.entry(*rid).or_insert(*head);
    }
    // R2X (ADR-75, `r2-dark-holder`): of the rest, the rids the predicate
    // classifies are judged apart, by rid (every in-doubt answer of a
    // classified rid moves); every other rid stays strict.
    {
        let unsettled = o.unsettled.lock().unwrap().clone();
        let held: BTreeSet<Rid> = unsettled
            .iter()
            .filter(|u| u.designation_held)
            .map(|u| u.rid)
            .collect();
        for (r, first) in super::check::first_in_doubt(&in_doubt) {
            match o.r2_classify(r, first, &unsettled, log) {
                Ok(class) => {
                    f.r2_classes.insert(r, class);
                }
                Err(miss) if held.contains(&r) => {
                    f.r2_misses.insert(r, miss.0);
                }
                Err(_) => {}
            }
        }
    }
    let (r2x_in_doubt, in_doubt): (Vec<_>, Vec<_>) = in_doubt
        .into_iter()
        .partition(|(_, rid, _, _)| f.r2_classes.contains_key(rid));
    // An op that ran before its answer may land behind a later op that names
    // nothing of it (a deferred row, `Meta::ship_plan`), unless its outcome
    // had reached the requester by then. The classes counted apart below, and
    // `i4_no_overtake`, keep the check without that.
    let landed = super::check::LandedKeys::of(log);
    let eio_watch = o.eio_watch.lock().unwrap().clone();
    let overtakes = |r: &Rid, r2: &Rid| {
        landed.may_overtake(&eio_watch, r, r2)
            && eio_watch
                .get(r)
                .is_some_and(|w| !o.outcome_reached(w.node, *r, w.at_ms))
    };
    let none = |_: &Rid, _: &Rid| false;
    f.i4 = super::check::no_late_landing(
        &in_doubt,
        &invokes,
        &audit.submits,
        &replayed_after,
        log,
        &overtakes,
    )
    .1;
    f.i4_no_overtake = super::check::no_late_landing(
        &in_doubt,
        &invokes,
        &audit.submits,
        &replayed_after,
        log,
        &none,
    )
    .1;
    for m in f.i4.iter_mut().chain(&mut f.i4_no_overtake) {
        let named = f
            .r2_misses
            .iter()
            .find(|(r, _)| m.contains(&format!("rid {r:?} answered in doubt")));
        if let Some((_, miss)) = named {
            m.push_str(&format!(" (not r2-dark-holder: {miss})"));
        }
    }
    let (n_r2, r2_late) = super::check::no_late_landing(
        &r2x_in_doubt,
        &invokes,
        &audit.submits,
        &replayed_after,
        log,
        &none,
    );
    f.i4_r2_dark_holder = n_r2;
    f.r2_late = f
        .r2_classes
        .keys()
        .filter(|r| {
            r2_late
                .iter()
                .any(|m| m.contains(&format!("rid {r:?} answered in doubt")))
        })
        .copied()
        .collect();
    let f_tail: Vec<_> = r2x_in_doubt
        .iter()
        .filter(|(_, rid, _, _)| f.r2_classes.get(rid).is_some_and(|c| c.f_tail))
        .cloned()
        .collect();
    f.i4_r2_f_tail = super::check::no_late_landing(
        &f_tail,
        &invokes,
        &audit.submits,
        &replayed_after,
        log,
        &none,
    )
    .0;
    let (_, labelled_late) = super::check::no_late_landing(
        &labelled_in_doubt,
        &invokes,
        &audit.submits,
        &replayed_after,
        log,
        &none,
    );
    // Plan 43 C2 (§7.1 item 6): a settled answer promises the op never
    // takes effect: no completion of the rid in the log, wherever it lands.
    f.i4.extend(super::check::no_settled_landing(&acks, log));
    // ADR-81 (ADR-49's rule): a rid whose client heard an unsettled `EIO`
    // never runs after it, whatever the requester did next. One description
    // per rid: a rid the ordering check named already is not named again.
    // The same partitions as above: U1(a)'s labelled rids are counted with
    // their landings, and R2X's classified ones ran before their `EIO`.
    {
        let watch = o.eio_watch.lock().unwrap().clone();
        let rids = |v: &[(NodeId, Rid, u64, u64)]| -> BTreeSet<Rid> {
            v.iter().map(|(_, r, _, _)| *r).collect()
        };
        let named = |msgs: &[String], r: &Rid| {
            msgs.iter()
                .any(|m| m.contains(&format!("rid {r:?} answered in doubt")))
        };
        // (Every rid the operator dropped or redid, not only the survivors:
        // its replay may not have landed by the end of the run.)
        let mut drop_heads = replayed_after.clone();
        for (r, head) in dropped {
            drop_heads.entry(*r).or_insert(*head);
        }
        let runs = |judged: &BTreeSet<Rid>| {
            super::check::no_late_execution(&watch, judged, &audit.submits, &drop_heads, log)
        };
        let strict = rids(&in_doubt);
        for (r, m) in runs(&strict) {
            if !named(&f.i4, &r) {
                f.i4.push(m);
            }
        }
        let labelled = rids(&labelled_in_doubt);
        let labelled_runs = runs(&labelled);
        f.i4_isolated_from_s3 = labelled_late.len()
            + labelled_runs
                .keys()
                .filter(|r| !named(&labelled_late, r))
                .count();
        f.i4_runs_behind_copy = watch
            .iter()
            .filter(|(r, w)| {
                (strict.contains(r) || labelled.contains(r))
                    && w.ran.is_none()
                    && w.behind_copy.is_some()
            })
            .count();
    }
    // I5: acknowledged OK, not as a Lone answer, and rolled back after.
    // (A rollback before the answer is not of it: a lone node's row rolled
    // back by its deposition, then its replay answered by the group.)
    let cuts = super::cut::StreamCuts::of_log(log);
    let refused_rids: HashSet<Rid> = log
        .unfenced
        .values()
        .flat_map(|seg| seg.records.iter())
        .filter_map(|rec| match rec {
            LogRecord::Refused { rid, .. } => Some(*rid),
            _ => None,
        })
        .collect();
    // ADR-59 part B: a rollback an unfenced `DropHeld` of the log names is the
    // operator's cost, judged by the decision (never by a node's report).
    let drop_named = drop_named_idents(log);
    let non_stealable_gens: BTreeSet<u64> = o
        .tables
        .lock()
        .unwrap()
        .iter()
        .flat_map(|(_, _, table)| table.iter().filter(|d| d.non_stealable()).map(|d| d.gen))
        .collect();
    // ADR-55 (R-I5): the generations the root held as its own (the root's
    // table named the node it was published by as the holder), and the nodes
    // that rolled each rid back.
    let own_root_gens: BTreeMap<u64, NodeId> = o
        .tables
        .lock()
        .unwrap()
        .iter()
        .flat_map(|(_, root, table)| {
            table
                .iter()
                .filter(|d| d.non_stealable() && d.node == *root)
                .map(|d| (d.gen, d.node))
                .collect::<Vec<_>>()
        })
        .collect();
    let rolled_by = o.rolled_back_nodes.lock().unwrap().clone();
    for (rid, at) in rolled_back {
        if non_lone_ok.get(rid).is_some_and(|t| t < at) {
            let Some(a) = acks.iter().rev().find(|a| {
                a.rid == *rid
                    && a.tick < *at
                    && !a.is_relay()
                    && a.kind == OutcomeKind::Ok
                    && a.judged
                        .as_ref()
                        .is_some_and(|j| j.class != Some(Judged::Singleton))
            }) else {
                continue;
            };
            if survives(rid) {
                continue;
            }
            if acks_the_named_row(&drop_named, a) {
                f.i5_drop_named.insert(*rid);
                continue;
            }
            // Plan 46 M1.3 step 13 (the operator's I5): a row of a stream
            // the operator abandoned, past the cut the log gave it, is what
            // the abandon costs; its holder's replay may be refused (a
            // conflict copy). Counted, not judged.
            if let Some((gen, idx)) = a
                .judged
                .as_ref()
                .and_then(|j| j.tx.as_ref())
                .map(|t| t.origin)
            {
                if gen != 0
                    && cuts.abandoned.contains(&gen)
                    && cuts.cut.get(&gen).is_some_and(|c| idx > *c)
                {
                    if abandoned_at.get(&gen).is_some_and(|t0| a.at_ms > *t0) {
                        // A returned holder's row the log completed by its
                        // rid was replayed, as the contract says: not lost.
                        if a.judged
                            .as_ref()
                            .is_some_and(|j| j.class == Some(Judged::Final))
                            && log.completed_at.contains_key(rid)
                        {
                            continue;
                        }
                        // No record of the rid at all: the row vanished,
                        // neither replayed nor refused.
                        if !log.completed_at.contains_key(rid) && !refused_rids.contains(rid) {
                            f.i5.push(format!(
                                "I5 after the end: rid {rid:?} (row {idx} of abandoned generation {gen}, past its cut) \
                                 answered at t={} ms, after the abandon was answered at t={} ms, rolled back, \
                                 and the log has neither its completion nor a refusal of it",
                                a.at_ms, abandoned_at[&gen]
                            ));
                            continue;
                        }
                        f.i5_after_end.push(format!(
                            "I5 after the end: rid {rid:?} (row {idx} of abandoned generation {gen}, past its cut) \
                             answered at t={} ms, after the abandon was answered at t={} ms, rolled back",
                            a.at_ms, abandoned_at[&gen]
                        ));
                        continue;
                    }
                    f.i5_operator.push(format!(
                        "I5 operator: rid {rid:?} (row {idx} of abandoned generation {gen}, past its cut) \
                         rolled back"
                    ));
                    continue;
                }
            }
            // Plan 46 M0.2 (R7), narrowed by M1.4 step 5: a designee's or a
            // sticky holder's OK (a non-stealable generation's row) is
            // uncommitted by design, and its owner's queue is the rid's one
            // copy: the requester's shadow of it is rolled back when the
            // owner's replay lands and retires it, not lost. The rollback is
            // a violation only if the log never completes the rid. A root
            // row judged `Final` (a one-member hold, the knob) is no longer
            // excused.
            // ADR-55 (R-I5): not the root's own stream. A `Final` row of a
            // stream the root holds for itself survives a deposition (it is
            // a holder row, streamed to the next root): one rolled back is
            // a rollback of an acknowledged final row, whether or not its
            // replay by rid completes it again. Keyed by the row's origin
            // `(gen, idx)`.
            if let Some((gen, idx)) = a
                .judged
                .as_ref()
                .filter(|j| j.class == Some(Judged::Final))
                .and_then(|j| j.tx.as_ref())
                .map(|t| t.origin)
                // (The holder's rollback of the row: a requester's shadow of
                // its answer rolled back is the shadow's, and the holder's
                // row stands.)
                .filter(|(g, _)| {
                    own_root_gens
                        .get(g)
                        .is_some_and(|n| rolled_by.get(rid).is_some_and(|s| s.contains(n)))
                })
            {
                f.i5.push(format!(
                    "I5 deposed_root_strands_own_stream: rid {rid:?} (row {idx} of generation \
                     {gen}, the root's own stream) was acknowledged `Final` by node {} at \
                     t={} ms (tick {}) and rolled back",
                    a.node, a.at_ms, a.tick
                ));
                continue;
            }
            if a.judged.as_ref().is_some_and(|j| {
                j.class == Some(Judged::Final)
                    && j.tx.as_ref().is_some_and(|t| {
                        t.origin.0 != 0 && non_stealable_gens.contains(&t.origin.0)
                    })
            }) && log.completed_at.contains_key(rid)
            {
                continue;
            }
            let class = a
                .judged
                .as_ref()
                .map_or("none", |j| j.class.map_or("none", |c| c.name()));
            f.i5.push(format!(
                "I5 speculation_only_lone: rid {rid:?} was acknowledged by node {} at t={} ms \
                 (tick {}, {}; class {class}) and rolled back",
                a.node,
                a.at_ms,
                a.tick,
                if a.reply {
                    "a forward's reply"
                } else {
                    "its own client's"
                },
            ));
        }
    }
    f.i5.sort();
    f.i5_operator.sort();
    f.i5_after_end.sort();
    // Plan 46 M1.2 step 3: `acked_at_or_below_cut`.
    let cut = super::cut::judge(&acks, &cuts);
    f.cut = cut.past_cut;
    f.cut_judged = cut.judged;
    f.cut_abandoned = cut.abandoned;
    f.cut_refusals = cut.refusals;
    let sticky = super::sticky::StickyEnds::of_log(log).judge(&o.sticky_released.lock().unwrap());
    f.sticky_granted = sticky.granted;
    f.sticky_released = sticky.ended_released;
    f.sticky_abandoned = sticky.ended_abandoned;
    f.sticky = sticky.violations;
    f
}

/// The rids of replay-queue entries `queue` (`(rid, queue_seq)`) that were
/// not queued when the queue was last read (`seen`, which becomes `queue`):
/// the rollbacks I5 dates now. Keyed by the entry, not the rid: a rid whose
/// replay left the queue and that was queued again (a new entry) between two
/// reads is rolled back again.
pub fn newly_queued(seen: &mut BTreeSet<(Rid, u64)>, queue: &[(Rid, u64)]) -> Vec<Rid> {
    let new: Vec<Rid> = queue
        .iter()
        .filter(|e| !seen.contains(e))
        .map(|(rid, _)| *rid)
        .collect();
    *seen = queue.iter().copied().collect();
    new
}

/// Why the log does not carry `t` as it was committed (`None`: it does).
///
/// Plan 43 C1-4 (D9): a transaction a takeover re-ships carries its identity
/// as its first record (`TailOf { epoch, jseq, .. }`: the journal that first held
/// it, kept through any number of re-ships). The transaction `t` is judged by
/// that identity — its own `TailOf` if it is a re-shipped one, else its place
/// in its epoch's journal — against the log's completing transaction's, and
/// its records must be the log's, ignoring the `TailOf` records of either.
fn not_verbatim(
    log: &super::check::Oracle,
    rid: Rid,
    t: &TxRef,
    converged: bool,
) -> Option<String> {
    use constellation_meta::LogRecord;
    let Some((seq, i)) = log.completed_at.get(&rid).copied() else {
        return converged.then(|| "absent: the log never completed it".to_string());
    };
    let seg = log.unfenced.get(&seq)?;
    let plain = |r: &&LogRecord| !matches!(r, LogRecord::TailOf { .. });
    let want: Vec<&LogRecord> = t.records.iter().filter(plain).collect();
    // The run of the log's records that is the completing transaction:
    // ends at the completing record, carries `want` (ignoring `TailOf`), and
    // may begin with the `TailOf` that names it.
    let mut run: Option<(usize, usize)> = None;
    if !want.is_empty() {
        // (The completion is not always the transaction's last record: an
        // inbox position's acknowledgement rides after it.)
        'search: for st in (0..=i).rev() {
            if !plain(&&seg.records[st]) {
                continue;
            }
            for end in i..seg.records.len() {
                let got: Vec<&LogRecord> = seg.records[st..=end].iter().filter(plain).collect();
                if got.len() > want.len() {
                    break;
                }
                if got == want {
                    run = Some((st, end));
                    break 'search;
                }
            }
            if seg.records[st..=i].iter().filter(plain).count() > want.len() {
                break;
            }
        }
    }
    let log_ident = run.and_then(|(st, _)| match st.checked_sub(1).map(|p| &seg.records[p]) {
        Some(LogRecord::TailOf { epoch, jseq, .. }) => Some((*epoch, *jseq)),
        _ => None,
    });
    let t_ident = constellation_meta::tail_identity(&t.records).unwrap_or((t.epoch, t.first));
    let identity = if t.origin.0 == 0 {
        match log_ident {
            Some(id) => id == t_ident,
            None => {
                seg.epoch == t.epoch
                    && seg.node == t.node
                    && seg.rows.contains(&t.first)
                    && t_ident == (t.epoch, t.first)
            }
        }
    } else {
        seg.origins.contains(&t.origin)
    };
    if !identity {
        return Some(format!(
            "its completion is in segment {seq} (epoch {}, node {}, rows {:?}, origins {:?}, \
             identity {log_ident:?}): not under the identity it was committed with {t_ident:?}",
            seg.epoch, seg.node, seg.rows, seg.origins
        ));
    }
    if !want.is_empty() && run.is_none() {
        let from = i.saturating_sub(want.len() + 1);
        return Some(format!(
            "its completion is in segment {seq} at record {i}, which does not carry the \
             {} record(s) it was committed with as one run (committed with {:?}; the log's \
             records {from}..={i}: {:?})",
            want.len(),
            t.records,
            &seg.records[from..=i]
        ));
    }
    None
}

// ---------------------------------------------------------------------
// I6 (plan 43 C7b): no TTL claim of a live lease.
// ---------------------------------------------------------------------

/// A claimant's `takeover_permit`: the epoch and holder it may take over.
type Permit = Option<(u64, NodeId)>;

/// What one node's latest incarnation lets the lease-claim oracle see.
struct ClaimNode {
    clock: Clock,
    shared: Arc<Shared>,
    /// The node's `expiry_margin_ms`: its holder honours its lease only
    /// until `holder_expires_ms - margin`.
    margin_ms: u64,
    /// The node's `backup_takeover_ms`: a seal of a holder that heard from
    /// the sealing backup within it is a seal of a live holder.
    window_ms: u64,
}

/// The direct two-lease-holders oracle (plan 43 C7b, commit 1; invariant
/// I6): at every lease CAS the bucket accepts that replaces another node's
/// unreleased, unfenced lease **without a permit** (a seal or an `ack=s3`
/// takeover, which fence the old holder by another route), the
/// predecessor's own honour end for that body is looked up on the
/// predecessor's honour clock (`Lease::holder_expires_ms` on the clock
/// `holder_clock` names, less its margin: the window in which its holder
/// admits work under the body) and compared with the predecessor's honour
/// reading *now* (`ProtocolClock::peek_honour`, which moves no clock). A
/// claim before that end is a violation: two nodes may act as the holder.
///
/// It reads true state only the harness has (the predecessor's clock), and
/// judges nothing the core claims. A predecessor that is dead, or that has
/// restarted since (another `holder_clock`), honours nothing: not judged.
///
/// Counted always, in every configuration; a count fails the run only under
/// `SimConfig::strict_lease_claims`.
#[derive(Default)]
pub struct LeaseClaims {
    nodes: Mutex<BTreeMap<NodeId, ClaimNode>>,
    bus: Mutex<Option<Arc<Bus>>>,
    /// `(claimant, epoch it writes)` -> the claimant's `takeover_permit`
    /// when it sent the CAS (the epoch and holder it holds a permit for).
    intents: Mutex<HashMap<(NodeId, u64), Permit>>,
    /// Claims of another node's unreleased, unfenced lease with no permit.
    pub ttl_claims: AtomicU64,
    /// Of those, the ones that landed inside the predecessor's honour
    /// window: the violations.
    pub live_claims: AtomicU64,
    /// Permitted claims of a `Backup`-policy lease (a seal's takeover)
    /// whose holder still honoured its lease and had heard from the sealing
    /// backup within the takeover window: count only, not a violation (the
    /// seal fences the holder by the segment epoch).
    pub seals_of_a_live_holder: AtomicU64,
    /// All permitted claims of an unreleased foreign lease.
    pub permitted_claims: AtomicU64,
    pub violations: Mutex<Vec<String>>,
    /// The highest lease epoch any CAS has written so far: a node whose
    /// core holds this epoch is the current root, any other one is deposed
    /// (or never was).
    pub max_epoch: AtomicU64,
}

impl LeaseClaims {
    /// `node`'s current incarnation (its clock, liveness and margin).
    pub fn register(
        &self,
        node: NodeId,
        clock: Clock,
        shared: Arc<Shared>,
        margin_ms: u64,
        window_ms: u64,
    ) {
        self.nodes.lock().unwrap().insert(
            node,
            ClaimNode {
                clock,
                shared,
                margin_ms,
                window_ms,
            },
        );
    }

    /// The run's bus (what the holder heard from whom, and when).
    pub fn set_bus(&self, bus: Arc<Bus>) {
        *self.bus.lock().unwrap() = Some(bus);
    }

    /// `node` is about to send a lease CAS writing `epoch`, holding this
    /// takeover permit.
    pub fn note_attempt(&self, node: NodeId, epoch: u64, permit: Option<(u64, NodeId)>) {
        self.intents.lock().unwrap().insert((node, epoch), permit);
    }

    /// A lease CAS landed in the bucket (called with the body it replaced).
    pub fn landed(&self, node: NodeId, prev: Option<Lease>, new: Lease) {
        self.max_epoch.fetch_max(new.epoch, Ordering::SeqCst);
        let Some(prev) = prev else { return };
        // A claim: another node, the next epoch, on a lease that was held
        // and neither released nor fenced.
        if new.holder != node
            || prev.holder == 0
            || prev.holder == node
            || prev.released
            || new.epoch != prev.epoch + 1
            || prev.retired.contains(&prev.holder)
        {
            return;
        }
        let permit = self
            .intents
            .lock()
            .unwrap()
            .get(&(node, new.epoch))
            .copied()
            .flatten();
        let permitted = permit == Some((prev.epoch, prev.holder))
            && match prev.ack_policy {
                AckPolicy::Backup => prev.backups.contains(&node),
                AckPolicy::S3 => true,
                AckPolicy::Local => false,
            };
        let nodes = self.nodes.lock().unwrap();
        // How much longer the predecessor's own process honours the body,
        // if it does at all.
        let honoured = nodes.get(&prev.holder).and_then(|n| {
            if !n.shared.alive.load(Ordering::SeqCst)
                || prev.holder_clock == 0
                || prev.holder_clock != n.clock.id()
                || prev.holder_expires_ms == 0
            {
                return None;
            }
            let end = prev.holder_expires_ms - n.margin_ms as i64;
            let left = end - n.clock.peek_honour().0;
            (left > 0).then_some((left, n.clock.elapsed_ms()))
        });
        if permitted {
            self.permitted_claims.fetch_add(1, Ordering::Relaxed);
            // A seal of a live holder: its own process still honours the
            // lease and has heard from the sealing backup within the
            // takeover window (a holder cut off from its backup is what a
            // seal is for).
            let heard = nodes.get(&prev.holder).is_some_and(|h| {
                self.bus
                    .lock()
                    .unwrap()
                    .as_ref()
                    .and_then(|b| b.since_delivery(node, prev.holder))
                    .is_some_and(|d| d.as_millis() as u64 <= h.window_ms)
            });
            if prev.ack_policy == AckPolicy::Backup && honoured.is_some() && heard {
                self.seals_of_a_live_holder.fetch_add(1, Ordering::Relaxed);
            }
            return;
        }
        self.ttl_claims.fetch_add(1, Ordering::Relaxed);
        if let Some((left, at_ms)) = honoured {
            self.live_claims.fetch_add(1, Ordering::Relaxed);
            self.violations.lock().unwrap().push(format!(
                "TTL claim of a live lease: node {node} took epoch {} of node {} at true {at_ms} ms, \
                 which honours it for another {left} ms",
                new.epoch, prev.holder
            ));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use constellation_fs_core::types::ROOT_INO;

    /// Round 6: the predicate, one for both arms. An `S4Span` fires when the
    /// requester asked of the root alone was not allowed, and not when the
    /// holder could not ship the cut row (the named excuse).
    #[test]
    fn the_s4_predicate_fires_on_a_blocked_requester_unless_the_cut_row_was_unshippable() {
        let span = |root_blocked, unshippable| S4Span {
            start: 1_000,
            holder: 2,
            cut: true,
            root_blocked,
            unshippable,
            appended: None,
            holder_root: None,
        };
        assert!(span(true, false).fires());
        assert!(
            !span(false, false).fires(),
            "no usable root: no cut's to prevent"
        );
        assert!(!span(true, true).fires(), "the cut row could not ship");
    }

    /// MUST-2: a cut span tags an EIO per subtree. The held spans of the
    /// knob-on arm are gone on the fix arm, which waits in a cut.
    #[test]
    fn an_unsettled_eio_is_tagged_while_a_cut_covers_its_subtree() {
        let mut c = HeldReleases::default();
        c.note_keys(2, &[(5, 40), (5, 41)], 1_000);
        c.note_keys(2, &[(5, 41)], 3_000);
        c.note_keys(2, &[], 4_000);
        let under = |gen: u64, dir: u64| BTreeSet::from([(gen, dir)]);
        // The window [2_500, 3_500] overlaps the cut of 40 (until 3_000) and
        // of 41 (until 4_000).
        assert!(c.overlaps_subtrees(&under(5, 40), 2_500, 3_500));
        assert!(c.overlaps_subtrees(&under(5, 41), 2_500, 3_500));
        // The earliest overlapping span says where it started and whose it is
        // (round 6: the predicate judges the requester from there).
        let both = BTreeSet::from([(5, 40), (5, 41)]);
        assert_eq!(
            c.first_subtree_overlap(&both, 2_500, 3_500),
            Some((1_000, 2, 5, 40))
        );
        assert_eq!(c.first_subtree_overlap(&both, 4_000, 5_000), None);
        // After the cut of 40 ended only 41's counts.
        assert!(!c.overlaps_subtrees(&under(5, 40), 3_100, 3_500));
        assert!(c.overlaps_subtrees(&under(5, 41), 3_100, 3_500));
        // Another subtree or generation of the stream is not covered.
        assert!(!c.overlaps_subtrees(&under(5, 42), 2_500, 3_500));
        assert!(!c.overlaps_subtrees(&under(6, 40), 2_500, 3_500));
        // The cut spans never tag by stream alone.
        assert!(!c.overlaps(&BTreeSet::from([7]), 2_500, 3_500));
    }

    /// Plan 46 M1.3 step 15a (S4): the tag of an unsettled EIO whose owning
    /// stream's release waited on read recalls, on a hand-built history.
    #[test]
    fn an_unsettled_eio_is_tagged_while_its_streams_release_waits_on_recalls() {
        use super::super::reach::{Owner, Question};
        let mut h = HeldReleases::default();
        h.note(2, &[5], 1_000);
        h.note(2, &[], 3_000);
        let ask = |at: u64, owner: Owner| {
            let mut q = Question::new(1, at - 1_000, at);
            q.owners = vec![(0, owner)];
            q
        };
        let d = |gen| Owner::Delegate { node: 2, gen };
        // Inside the span.
        assert!(h.tags(&ask(2_500, d(5))));
        // A window that starts after the span ended.
        assert!(!h.tags(&ask(4_500, d(5))));
        // Another generation's stream.
        assert!(!h.tags(&ask(2_500, d(6))));
        // The root's keys, nothing awaited.
        assert!(!h.tags(&ask(2_500, Owner::Root)));
        // A blocked set naming the generation, or an awaited one.
        assert!(h.tags(&ask(2_500, Owner::Blocked(vec![(3, 7), (2, 5)]))));
        assert!(h.tags(&ask(2_500, Owner::Root).awaiting(2, 5)));
        // A window that reaches into the span from after it.
        assert!(h.tags(&ask(3_500, d(5))));
        // A span still open overlaps every later window.
        h.note(3, &[8], 5_000);
        assert!(h.tags(&ask(9_000, d(8))));
        assert!(!h.tags(&ask(4_000, d(8))));
        // A held release that ended and began again keeps its first span.
        h.note(3, &[], 6_000);
        h.note(3, &[8], 7_000);
        assert!(h.tags(&ask(5_500, d(8))));
    }
    use constellation_meta::{DelegateTx, MutateOp, Position};
    use constellation_types::clock::Now;
    use replicix_objcas::{LeaseMode, LeaseStore};

    /// ADR-59 (parts A and B): the end-of-run check of what a drop rolled
    /// back: no acknowledged namespace op, however it depends on the damaged
    /// inode (part B redoes those in place instead of undoing them).
    #[test]
    fn a_drop_rolls_back_no_acknowledged_op_that_is_independent_of_the_damaged_inode() {
        let set = |v: &[u64]| -> BTreeSet<Rid> { v.iter().map(|s| rid(1, *s)).collect() };
        let none = set(&[]);
        let check = |dropped: &BTreeSet<Rid>,
                     acked_ns: &BTreeSet<Rid>,
                     acked: &BTreeSet<Rid>,
                     completed: &BTreeSet<Rid>,
                     lost: &BTreeSet<Rid>| {
            drop_ack_findings(&DropAcks {
                dropped,
                acked_ns,
                acked,
                completed: &|r| completed.contains(r),
                lost,
                reported: lost,
            })
            .map(|(c, _)| c)
        };
        let d = set(&[1]);
        // A sibling the sequencer's drop rolled back: the defect, even if
        // the replay landed (no excuse: only the sequencer in force drops).
        assert_eq!(
            check(&d, &d, &d, &d, &none),
            Some("drop_rolled_back_independent_acked")
        );
        // A rid no drop rolled back, or never acknowledged: not judged.
        assert_eq!(check(&none, &d, &d, &none, &none), None);
        assert_eq!(check(&d, &none, &none, &none, &none), None);
        // An acknowledged content op the drop rolled back and the log never
        // completed must be listed as lost; listed, it passes.
        assert_eq!(
            check(&d, &none, &d, &none, &none),
            Some("drop_acked_loss_invisible")
        );
        assert_eq!(check(&d, &none, &d, &none, &d), None);
        // A rid listed lost that no drop rolled back is a reporting bug.
        assert_eq!(
            check(&none, &none, &none, &none, &d),
            Some("drop_acked_loss_invisible")
        );
        // An unacknowledged rolled-back rid (a seed never answered) is
        // nothing to list.
        assert_eq!(check(&d, &none, &none, &none, &none), None);
    }

    /// Plan 43 §4 (maintainer, 2026-11-14): a backup's re-ship of a root row
    /// of epoch `e` is the row's records behind `TailOf { e, first }`, or the
    /// row verbatim when it already carried an identity; nothing else is.
    #[test]
    fn a_reship_of_a_root_row_is_its_records_behind_its_identity() {
        let records = vec![LogRecord::Completed { rid: rid(1, 7) }];
        let t = BackupTx {
            first: 40,
            last: 41,
            records: records.clone(),
            origin: (0, 0),
        };
        let with = |head: Option<LogRecord>| BackupTx {
            first: 3,
            last: 4,
            records: head.into_iter().chain(records.iter().cloned()).collect(),
            origin: (0, 0),
        };
        let tail_of = |epoch, jseq| {
            Some(LogRecord::TailOf {
                epoch,
                jseq,
                last: jseq,
            })
        };
        // A row of epoch 3 re-shipping epoch 2's row 40.
        assert!(is_reship_of(&with(tail_of(2, 40)), 3, 2, &t));
        // Journaled in epoch 2 itself or earlier: no re-ship of it.
        assert!(!is_reship_of(&with(tail_of(2, 40)), 2, 2, &t));
        assert!(!is_reship_of(&with(tail_of(2, 40)), 1, 2, &t));
        // Another epoch's or journal seq's identity, or none: not this row's.
        assert!(!is_reship_of(&with(tail_of(1, 40)), 3, 2, &t));
        assert!(!is_reship_of(&with(tail_of(2, 39)), 3, 2, &t));
        assert!(!is_reship_of(&with(None), 3, 2, &t));
        // A row that carries the first journal's identity keeps it, and only
        // a later epoch's row re-ships it: not the row itself.
        let again = with(tail_of(1, 9));
        assert!(is_reship_of(&again, 3, 2, &again));
        assert!(!is_reship_of(&again, 2, 2, &again));
        assert!(!is_reship_of(&with(tail_of(2, 3)), 3, 2, &again));
    }

    /// The spans of a drop are right, and each way in which they can be wrong is seen.
    #[test]
    fn the_numbers_that_a_drop_took_out_are_checked_against_the_journal() {
        let mut seen = Journaled::default();
        let done = |seq| LogRecord::Completed { rid: rid(1, seq) };
        let tx = |first, records: Vec<LogRecord>| BackupTx {
            first,
            last: first + records.len() as u64 - 1,
            records,
            origin: (0, 0),
        };
        let name = |n: &str| rec_create(1, n, 30);
        seen.note(&tx(4, vec![name("a"), name("b"), done(7)]));
        seen.note(&tx(7, vec![name("c")]));
        let drop = LogRecord::DropHeld {
            ino: 9,
            chunks: Vec::new(),
            rolled_back: vec![((1, 4), Some(rid(1, 7))), ((1, 7), None)],
            fills: Vec::new(),
            queued: Vec::new(),
        };
        let spans = |spans: &[((u64, u64), u64)]| LogRecord::DropHeldSpans {
            spans: spans.to_vec(),
        };
        let right = spans(&[((1, 4), 6)]);
        let wrong = |records: &[LogRecord]| {
            let rows: Vec<u64> = (20..).take(records.len()).collect();
            seen.wrong_spans(&rows, records).is_some()
        };
        assert!(!wrong(&[name("x"), drop.clone(), right.clone(), name("y")]));
        for (what, records) in [
            ("missing", vec![drop.clone(), name("y")]),
            ("twice", vec![drop.clone(), right.clone(), right.clone()]),
            ("alone", vec![name("x"), right.clone()]),
            (
                "not right behind",
                vec![drop.clone(), name("x"), right.clone()],
            ),
            ("too short", vec![drop.clone(), spans(&[((1, 4), 5)])]),
            ("too long", vec![drop.clone(), spans(&[((1, 4), 7)])]),
            (
                "of one number",
                vec![drop.clone(), spans(&[((1, 4), 6), ((1, 7), 7)])],
            ),
            (
                "of another",
                vec![drop.clone(), spans(&[((1, 4), 6), ((1, 9), 10)])],
            ),
            (
                "one twice",
                vec![drop.clone(), spans(&[((1, 4), 6), ((1, 4), 6)])],
            ),
        ] {
            assert!(wrong(&records), "{what}");
        }
        // Another transaction that happens to come right behind it.
        let apart = seen.wrong_spans(&[20, 22], &[drop, right]);
        assert!(apart.is_some());
    }

    /// ADR-59 part B, ruling on 1547: a loss is judged by the `DropHeld` the
    /// log carries, never by what a node reported. A rid the record names is
    /// accepted (and counted); one it does not name is a failure; a rid the
    /// reports list that no record names is `drop_acked_loss_unrecorded`.
    #[test]
    fn a_loss_is_judged_by_the_drop_held_of_the_log_not_by_the_report() {
        let set = |v: &[u64]| -> BTreeSet<Rid> { v.iter().map(|s| rid(1, *s)).collect() };
        let none = set(&[]);
        let d = set(&[1]);
        let check = |dropped: &BTreeSet<Rid>,
                     acked: &BTreeSet<Rid>,
                     lost: &BTreeSet<Rid>,
                     reported: &BTreeSet<Rid>| {
            drop_ack_findings(&DropAcks {
                dropped,
                acked_ns: &none,
                acked,
                completed: &|_| false,
                lost,
                reported,
            })
            .map(|(c, _)| c)
        };
        // Named by the log, reported or not (a dropper that never came back
        // reports nothing): accepted.
        assert_eq!(check(&d, &d, &d, &d), None);
        assert_eq!(check(&d, &d, &d, &none), None);
        assert_eq!(check(&none, &d, &d, &none), None);
        // Acknowledged, rolled back, named by no record: a failure, however
        // it was reported.
        assert_eq!(
            check(&d, &d, &none, &none),
            Some("drop_acked_loss_invisible")
        );
        // Reported lost, named by no record of the log.
        assert_eq!(check(&d, &d, &none, &d), Some("drop_acked_loss_unrecorded"));
    }

    fn drop_held_of(r: Rid) -> LogRecord {
        LogRecord::DropHeld {
            ino: 9,
            chunks: Vec::new(),
            rolled_back: vec![((1, 3), Some(r))],
            fills: Vec::new(),
            queued: Vec::new(),
        }
    }

    /// ADR-59 part B, ruling on 1547 (I5): a rollback of an acknowledged rid
    /// is accepted, and counted, exactly when an unfenced `DropHeld` of the
    /// log names the rid; with no such record it is the same failure as
    /// before. The seed's decision with no `Refused` and no `Completed` is
    /// `drop_decided_unapplied`, with the rid.
    #[test]
    fn i5_accepts_a_rollback_only_when_a_drop_held_of_the_log_names_the_rid() {
        let r = rid(1, 9);
        let tx_at = |first: u64| TxRef {
            node: 1,
            first,
            last: first,
            origin: (0, 0),
            epoch: 1,
            records: Vec::new(),
        };
        let run_tx = |first: u64, records: Vec<LogRecord>, completed: &[(Rid, (u64, usize))]| {
            let o = Oracles::new(Bucket::new(1, (0, 0)));
            *o.acks.lock().unwrap() = vec![AckEntry {
                judged: Some(Judgement {
                    class: Some(Judged::Group),
                    expected: Expected::Class(Judged::Group),
                    tx: Some(tx_at(first)),
                    detail: String::new(),
                    mismatch: None,
                }),
                ..ack(1, r, 5, OutcomeKind::Ok, false)
            }];
            let mut s = seg(1, &[]);
            s.records = records;
            let log = log_with(s, completed);
            let f = end_of_run(
                &o,
                &log,
                &[],
                &HashMap::from([(r, 6)]),
                &BTreeMap::new(),
                &BTreeSet::new(),
                &BTreeSet::new(),
                &BTreeMap::new(),
                true,
            );
            (f, drop_decided_unapplied(&log))
        };
        // (The named row is the one the record's identity (1, 3) says.)
        let run = |records: Vec<LogRecord>, completed: &[(Rid, (u64, usize))]| {
            run_tx(3, records, completed)
        };
        // Named: accepted, counted, and the decision is unapplied (no
        // refusal, no completion of the rid in the log).
        let (f, unapplied) = run(vec![drop_held_of(r)], &[]);
        assert!(f.i5.is_empty(), "{:?}", f.i5);
        assert_eq!(f.i5_drop_named, BTreeSet::from([r]));
        assert_eq!(unapplied, BTreeSet::from([r]));
        // Named, and the log completes the rid (its retry by rid): accepted
        // and not unapplied.
        let (f, unapplied) = run(vec![drop_held_of(r)], &[(r, (1, 0))]);
        assert!(f.i5.is_empty(), "{:?}", f.i5);
        assert!(unapplied.is_empty());
        // Named by the record of a refusal: applied.
        let (_, unapplied) = run(
            vec![
                drop_held_of(r),
                LogRecord::Refused {
                    rid: r,
                    code: Code::Io,
                },
            ],
            &[],
        );
        assert!(unapplied.is_empty());
        // A later retry of the named rid, another row (1, 9), acknowledged and
        // rolled back: not excused by the record of the first.
        let (f, _) = run_tx(9, vec![drop_held_of(r)], &[]);
        assert_eq!(f.i5.len(), 1, "{:?}", f.i5);
        assert!(f.i5_drop_named.is_empty());
        // Named by no record: the failure.
        let (f, unapplied) = run(Vec::new(), &[]);
        assert_eq!(f.i5.len(), 1, "{:?}", f.i5);
        assert!(f.i5_drop_named.is_empty() && unapplied.is_empty());
    }

    fn rid(n: u64, seq: u64) -> Rid {
        Rid {
            node: n,
            incarnation: 1,
            seq,
        }
    }

    /// A refusal for lacking deps is a violation at the root that holds the
    /// highest lease epoch written, and none at a deposed one (seed 4947).
    #[test]
    fn a_deps_refusal_is_judged_only_at_the_current_root() {
        let o = Oracles::new(Bucket::new(1, (0, 0)));
        o.leases.max_epoch.store(5, Ordering::SeqCst);
        // Deposed (epoch 4 of 5), no lease, no refusal: not judged.
        o.note_deps_refused(1, Some(4), 2, 100);
        o.note_deps_refused(2, None, 2, 100);
        o.note_deps_refused(3, Some(5), 0, 100);
        assert!(o.causal_cut.lock().unwrap().is_empty());
        // The current root: judged.
        o.note_deps_refused(3, Some(5), 1, 200);
        assert_eq!(o.causal_cut.lock().unwrap().len(), 1);
    }

    /// W2 round 1: the member-copy arm of the RootGroup-by-epoch rule, which
    /// `backup-two` seed 1152 was the only sim pin of (no seed of the by-epoch
    /// labels reaches it now: `find4.out`, kept with the finder). A backup that
    /// holds the row only in its member copy of the epoch is judged by that
    /// arm (`CopyArm::MemberCopy`, counted per answer in
    /// `EpochGroupAnswer::by_member_copy`); one that holds nothing is not.
    #[test]
    fn a_row_held_only_in_a_member_copy_is_judged_by_the_member_copy_arm() {
        let t = BackupTx {
            first: 3,
            last: 4,
            records: vec![LogRecord::Completed {
                rid: Rid {
                    node: 1,
                    incarnation: 1,
                    seq: 9,
                },
            }],
            origin: (0, 0),
        };
        let store = Meta::open_in_memory().unwrap();
        assert_eq!(holds_as_copy_of(&store, 5, &t), None, "nothing held");
        store
            .member_copy_put(5, 1, std::slice::from_ref(&t))
            .unwrap();
        assert_eq!(holds_as_copy_of(&store, 5, &t), Some(CopyArm::MemberCopy));
        assert_eq!(
            holds_as_copy_of(&store, 6, &t),
            None,
            "a member copy of another epoch is no copy of this one"
        );
        // The same row at another position is another row.
        let moved = BackupTx {
            first: 5,
            last: 6,
            ..t
        };
        assert_eq!(holds_as_copy_of(&store, 5, &moved), None);
    }

    fn seg(epoch: u64, rids: &[Rid]) -> Segment {
        Segment {
            node: 1,
            epoch,
            records: rids
                .iter()
                .map(|r| LogRecord::Completed { rid: *r })
                .collect(),
            through: 0,
            rows: Vec::new(),
            origins: Vec::new(),
        }
    }

    fn refused_seg(epoch: u64, rid: Rid, code: Code) -> Segment {
        Segment {
            records: vec![LogRecord::Refused { rid, code }],
            ..seg(epoch, &[])
        }
    }

    /// A small world: stores for nodes 1..=3 (all with a 50 ms budget and
    /// no stability window), an empty bus and bucket.
    struct World {
        o: Arc<Oracles>,
        metas: BTreeMap<NodeId, Arc<Meta>>,
    }

    fn world() -> World {
        let o = Oracles::new(Bucket::new(1, (0, 0)));
        let mut metas = BTreeMap::new();
        for id in 1..=3u64 {
            let m = Meta::open_in_memory().expect("meta");
            m.set_node_prefix(id).expect("prefix");
            let m = Arc::new(m);
            o.register(id, m.clone());
            metas.insert(id, m);
        }
        World { o, metas }
    }

    impl World {
        fn lease(&self, holder: u64, epoch: u64, backups: &[u64]) {
            let l = Lease::granted("p0", holder, epoch, 60_000)
                .reconfigured(backups.to_vec(), AckPolicy::Backup);
            let leases = LeaseStore::new(self.o.bucket.raw(), "p0", LeaseMode::Cas);
            futures::executor::block_on(leases.try_create(&l)).expect("lease");
        }

        /// `node` executes a create of `name` under `rid` into its journal.
        fn create(&self, node: u64, rid: Rid, name: &str) -> BackupTx {
            let m = &self.metas[&node];
            let ino = m.allocate_ino(ROOT_INO).expect("ino");
            let op = MutateOp::Create {
                parent: ROOT_INO,
                name: name.into(),
                ino,
                mode: 0o644,
                uid: 0,
                gid: 0,
            };
            constellation_meta::execute_mutate(m, &op, Some(rid)).expect("execute");
            Replica::journal_txs_from(&**m, 0, usize::MAX)
                .into_iter()
                .find(|t| carries_as(&t.records, rid, None))
                .expect("journaled")
        }

        fn judge(&self, answerer: u64, st: &AnswererState, rid: Rid) -> Judgement {
            let outcome = MutateOutcome::Accepted {
                epoch: 1,
                records: Vec::new(),
            };
            self.judge_as(answerer, st, rid, &outcome)
        }

        fn judge_as(
            &self,
            answerer: u64,
            st: &AnswererState,
            rid: Rid,
            outcome: &MutateOutcome,
        ) -> Judgement {
            committed_at_answer(&self.o, answerer, st, rid, outcome)
        }
    }

    fn table(rows: &[(u64, u64, u64)]) -> constellation_meta::delegation::DelegationTable {
        use constellation_meta::delegation::DelegationRecord;
        let mut t = constellation_meta::delegation::DelegationTable::default();
        for (dir, node, gen) in rows {
            t.apply(DelegationRecord::DelegateNode {
                node: *node,
                gen: *gen,
                dirs: vec![constellation_meta::SubtreeGrant {
                    dir: *dir,
                    kind: constellation_meta::SubtreeKind::Placed,
                }],
            });
        }
        t
    }

    /// `rows` as [`table`], then the cut of each `(node, gen, dir)` of `cuts`.
    fn table_cut(
        rows: &[(u64, u64, u64)],
        cuts: &[(u64, u64, u64)],
    ) -> constellation_meta::delegation::DelegationTable {
        use constellation_meta::delegation::DelegationRecord;
        let mut t = table(rows);
        for &(node, gen, dir) in cuts {
            t.apply(DelegationRecord::ReleaseCut {
                node,
                gen,
                dirs: vec![dir],
            });
        }
        t
    }

    /// Round 9 (review 3, MUST-3): "a root appended the span's row" is read
    /// from the lease holder's table history: a cut snapshot of the subtree
    /// (a cut span), or the generation gone after that same holder's table
    /// had it live (the release row; a held span, whose `dir` is `WHOLE`),
    /// not from a table that never had it.
    #[test]
    fn a_span_row_is_appended_when_a_roots_table_shows_the_cut_or_the_release() {
        let w = world();
        // Cut spans: the subtree 100 of generation 7 is live at 1 000, cut at
        // 2 000 and released (gone) at 3 000.
        w.o.note_table_at(1_000, 1, table(&[(100, 2, 7), (200, 2, 7)]));
        w.o.note_table_at(
            2_000,
            1,
            table_cut(&[(100, 2, 7), (200, 2, 7)], &[(2, 7, 100)]),
        );
        w.o.note_table_at(3_000, 1, table(&[(200, 2, 7)]));
        assert_eq!(w.o.span_row_appended(7, 100, 1_500, 4_000), Some(2_000));
        // Not by an EIO before the row, and only from the span's start.
        assert_eq!(w.o.span_row_appended(7, 100, 1_500, 1_999), None);
        assert_eq!(w.o.span_row_appended(7, 100, 2_500, 4_000), Some(3_000));
        // The other subtree of the stream shows no row of its own.
        assert_eq!(w.o.span_row_appended(7, 200, 1_500, 4_000), None);
        // A held span (the whole stream): gone only when no subtree is left.
        assert_eq!(w.o.span_row_appended(7, 0, 1_500, 4_000), None);
        w.o.note_table_at(3_500, 1, table(&[]));
        assert_eq!(w.o.span_row_appended(7, 0, 1_500, 4_000), Some(3_500));
        // A holder whose table never had the generation (a restarted root's
        // empty or other table) appends nothing.
        let w = world();
        w.o.note_table_at(1_000, 4, table(&[(300, 5, 9)]));
        assert_eq!(w.o.span_row_appended(7, 100, 500, 4_000), None);
        assert_eq!(w.o.span_row_appended(7, 0, 500, 4_000), None);
    }

    #[test]
    fn a_span_row_is_not_appended_by_a_holder_that_never_had_the_generation() {
        let w = world();
        // Node 1's table had generation 7 live; node 4's (a successor's, from
        // a restart) never did, and shows it gone.
        w.o.note_table_at(1_000, 1, table(&[(100, 2, 7)]));
        w.o.note_table_at(2_000, 4, table(&[(300, 5, 9)]));
        assert_eq!(w.o.span_row_appended(7, 100, 500, 4_000), None);
        // Node 1's own later table, without it, is the release.
        w.o.note_table_at(3_000, 1, table(&[]));
        assert_eq!(w.o.span_row_appended(7, 100, 500, 4_000), Some(3_000));
    }

    #[test]
    fn the_owner_timeline_follows_the_holders_table_history() {
        use super::super::reach::Owner;
        let w = world();
        // Node 1 holds the lease from 0; node 2 held another's, in the past.
        w.o.reach.lease_landed_at(0, 1, 1_000_000, false);
        let op = MutateOp::Create {
            parent: ROOT_INO,
            name: "a".into(),
            ino: 4_000,
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        let r1 = rid(1, 1);
        w.o.note_op(r1, &op);
        // The root directory is delegated to node 2 (generation 7) at 1 000,
        // ended at 3 000 (an empty table), delegated to node 3 (generation 8)
        // at 5 000; a table the holder's, from 100, with no delegation, is
        // none.
        w.o.note_table_at(1_000, 1, table(&[(ROOT_INO, 2, 7)]));
        w.o.note_table_at(3_000, 1, table(&[]));
        w.o.note_table_at(5_000, 1, table(&[(ROOT_INO, 3, 8)]));
        let (owners, born) = w.o.owner_timeline(1, r1, 500, 6_000);
        assert_eq!(
            owners,
            vec![
                (500, Owner::Root),
                (1_000, Owner::Delegate { node: 2, gen: 7 }),
                (3_000, Owner::Root),
                (5_000, Owner::Delegate { node: 3, gen: 8 }),
            ]
        );
        // The generations' births are the first table that lists them, also
        // the ones before the window.
        assert_eq!(born, BTreeMap::from([(7, 1_000), (8, 5_000)]));
        // A window that begins inside a generation starts with its owner.
        let (owners, _) = w.o.owner_timeline(1, r1, 2_000, 4_000);
        assert_eq!(
            owners,
            vec![
                (2_000, Owner::Delegate { node: 2, gen: 7 }),
                (3_000, Owner::Root),
            ]
        );
        // An op unknown to the oracle is the root's.
        let (owners, born) = w.o.owner_timeline(1, rid(1, 9), 500, 6_000);
        assert_eq!(owners, vec![(0, Owner::Root)]);
        assert!(born.is_empty());
        // Keys under two generations are blocked on both.
        let w = world();
        w.o.reach.lease_landed_at(0, 1, 1_000_000, false);
        let rename = MutateOp::Rename {
            parent: 100,
            name: "a".into(),
            new_parent: 200,
            new_name: "b".into(),
            noreplace: false,
        };
        let r2 = rid(1, 2);
        w.o.note_op(r2, &rename);
        w.o.note_table_at(1_000, 1, table(&[(100, 2, 7), (200, 3, 8)]));
        let (owners, _) = w.o.owner_timeline(1, r2, 1_500, 2_000);
        assert_eq!(owners.len(), 1);
        let Owner::Blocked(mut involved) = owners[0].1.clone() else {
            panic!("{owners:?}")
        };
        involved.sort_unstable();
        assert_eq!(involved, vec![(2, 7), (3, 8)]);
        // A table of a node that is not the holder is used only when the
        // holder has none: node 2's table is ignored while node 1's counts.
        w.o.note_table_at(1_800, 2, table(&[]));
        let (owners, _) = w.o.owner_timeline(1, r2, 1_500, 2_000);
        assert!(matches!(owners[0].1, Owner::Blocked(_)), "{owners:?}");
    }

    fn holder_state(epoch: u64) -> AnswererState {
        AnswererState {
            epoch: Some(epoch),
            ..Default::default()
        }
    }

    #[test]
    fn i1_an_ok_answer_with_a_refusal_in_the_log_is_a_violation() {
        let w = world();
        let r = rid(3, 1);
        w.lease(1, 1, &[]);
        // The archive carries the rid *refused*; the answer said OK. The
        // C0 oracle took "some outcome of the rid is archived" for a
        // commit of what was answered.
        w.o.bucket
            .archive
            .note_segment(1, refused_seg(1, r, Code::Exists));
        let st = holder_state(1);
        let j = w.judge(1, &st, r);
        assert_eq!(j.class, None, "{}", j.detail);
        let m = j.mismatch.expect("the archive carries another outcome");
        assert!(
            m.contains("the archive (segment 1) carries a refusal (EEXIST)"),
            "{m}"
        );
        // The same answer kind as the log's: committed, no mismatch.
        let j = w.judge_as(1, &st, r, &MutateOutcome::Errno(Code::Exists));
        assert_eq!(j.class, Some(Judged::Archive), "{}", j.detail);
        assert_eq!(j.mismatch, None);
        // A refusal of another code is another outcome too.
        let j = w.judge_as(1, &st, r, &MutateOutcome::Errno(Code::NotFound));
        assert_eq!(j.class, None, "{}", j.detail);
        assert!(j.mismatch.is_some());
        // An `Exists` hint and a conflict are refusals of EEXIST / ESTALE.
        let j = w.judge_as(
            1,
            &st,
            r,
            &MutateOutcome::Exists {
                records: Vec::new(),
                epoch: 1,
            },
        );
        assert_eq!(j.class, Some(Judged::Archive), "{}", j.detail);
        let j = w.judge_as(1, &st, r, &MutateOutcome::Conflict { manifest: None });
        assert!(j.mismatch.is_some(), "{}", j.detail);
    }

    #[test]
    fn i1_a_refusal_answer_with_a_completion_in_the_journal_is_a_violation() {
        let w = world();
        let r = rid(1, 1);
        // The answerer's journal completed the rid (it executed it).
        w.create(1, r, "a");
        w.lease(1, 1, &[]);
        let st = holder_state(1);
        let j = w.judge(1, &st, r);
        assert_eq!(j.class, Some(Judged::Singleton), "{}", j.detail);
        assert_eq!(j.mismatch, None);
        // Answered refused: no transaction carries a refusal, a completion
        // does. (A lone node's answer to its own client needs no
        // transaction, so a class still holds: the mismatch is judged
        // whether or not one does.)
        let refused = MutateOutcome::Errno(Code::Exists);
        let j = w.judge_as(1, &st, r, &refused);
        assert!(j.tx.is_none(), "no transaction carries the refusal");
        assert_eq!(
            j.mismatch.as_deref(),
            Some("the answerer's journal carries a completion")
        );
        // The lease holder's journal is read too (a delegate's answer, the
        // root's row).
        let w2 = world();
        let r2 = rid(3, 1);
        w2.create(1, r2, "b");
        w2.lease(1, 1, &[]);
        let j = w2.judge_as(2, &holder_state(1), r2, &refused);
        assert_eq!(
            j.mismatch.as_deref(),
            Some("the lease holder 1's journal carries a completion"),
            "{}",
            j.detail
        );
    }

    /// The `Findings` of `acks` over a log that completes `completed`.
    fn findings(acks: Vec<AckEntry>, completed: &[(Rid, (u64, usize))]) -> Findings {
        findings_rolled_back(acks, completed, &HashMap::new())
    }

    /// The same, with `rolled_back` (each rid's latest rollback's tick).
    fn findings_rolled_back(
        acks: Vec<AckEntry>,
        completed: &[(Rid, (u64, usize))],
        rolled_back: &HashMap<Rid, u64>,
    ) -> Findings {
        findings_dropped(acks, completed, rolled_back, &BTreeMap::new())
    }

    /// The same, with the rids `repair drop-held` rolled back.
    fn findings_dropped(
        acks: Vec<AckEntry>,
        completed: &[(Rid, (u64, usize))],
        rolled_back: &HashMap<Rid, u64>,
        dropped: &BTreeMap<Rid, Seq>,
    ) -> Findings {
        let o = Oracles::new(Bucket::new(1, (0, 0)));
        *o.acks.lock().unwrap() = acks;
        end_of_run(
            &o,
            &log_with(seg(1, &[]), completed),
            &[],
            rolled_back,
            dropped,
            &BTreeSet::new(),
            &BTreeSet::new(),
            &BTreeMap::new(),
            true,
        )
    }

    /// ADR-47 (§8.3): a requester's designation label counts as I4's
    /// exception only if a non-stealable generation owned the op's keys at
    /// the root. With none in the run, the `EIO` is judged by reachability
    /// like any other.
    #[test]
    fn an_unbacked_designation_label_is_dropped() {
        let o = Oracles::new(Bucket::new(1, (0, 0)));
        o.note_unsettled(
            3,
            rid(3, 1),
            0,
            1_000,
            None,
            true,
            false,
            false,
            false,
            false,
        );
        let u = o.unsettled.lock().unwrap();
        assert_eq!(u.len(), 1);
        assert!(!u[0].designation_held, "{:?}", u[0]);
    }

    /// [`older_rows`] counts: node 2 has a copy of epoch 3 that begins with a row of epoch 1.
    #[test]
    fn an_older_row_that_a_marker_denies_is_counted() {
        let o = Oracles::new(Bucket::new(1, (0, 0)));
        let copies = [1, 2, 3].map(|n| {
            let meta = Arc::new(Meta::open_in_memory().unwrap());
            o.stores.lock().unwrap().insert(n, meta.clone());
            meta
        });
        let older = LogRecord::TailOf {
            epoch: 1,
            jseq: 1,
            last: 1,
        };
        let tx = |first: u64, of: Option<LogRecord>| {
            let done = LogRecord::Completed { rid: rid(9, first) };
            BackupTx {
                first,
                last: first,
                records: of.into_iter().chain([done]).collect(),
                origin: (0, 0),
            }
        };
        let copy = [tx(1, Some(older.clone())), tx(2, None)];
        copies[1].member_copy_put(3, 1, &copy).unwrap();
        let first = &copy[0];
        copies[2]
            .install_streamed_committed(3, 1, 1, 1, &first.records, true, (0, 0))
            .unwrap();
        let carries = |prev_epoch, through| LogRecord::TailFollowsThrough {
            prev_epoch,
            through,
        };
        let given_up = |epoch, through_known| LogRecord::GroupAbandoned {
            epoch,
            gen: 0,
            through_known,
        };
        let count = |by: NodeId, records: &[LogRecord]| {
            let payload = segment::encode(by, 5, 0, &[], &[], records).unwrap();
            let found = older_rows(&o, by, &payload);
            (found.markers, found.carried, found.denied)
        };
        // Its own epoch at 0: node 2 drops the row.
        assert_eq!(count(1, &[carries(1, 0), carries(3, 2)]), (1, 2, 1));
        // Its group given up: both run it again. A later group: only the streamed one.
        assert_eq!(count(1, &[given_up(3, 2)]), (1, 2, 2));
        assert_eq!(count(1, &[carries(3, 2), given_up(4, 0)]), (1, 2, 1));
        // Said of both epochs, or of none but the copy's: nothing is denied.
        assert_eq!(count(1, &[carries(1, 1), carries(3, 2)]), (1, 2, 0));
        assert_eq!(count(1, &[carries(3, 2)]), (1, 2, 0));
        // Not carried, no marker, and the claimant's own copy.
        assert_eq!(count(1, &[carries(1, 0), carries(3, 0)]), (1, 0, 0));
        assert_eq!(count(1, &copy[1].records), (0, 0, 0));
        assert_eq!(count(2, &[carries(1, 0), carries(3, 2)]), (1, 1, 0));
        // The log has the row.
        let read = [older, copy[1].records[0].clone()];
        for meta in &copies {
            meta.apply_segment_rows(1, 4, 0, &[], &[], &read, &Default::default())
                .unwrap();
        }
        assert_eq!(count(1, &[carries(1, 0), carries(3, 2)]), (1, 0, 0));
    }

    /// ADR-58 C3: the ship plan's word. The `held-behind-lost-chunk` label
    /// needs a plan that *holds* the rid's transaction: a row that is merely
    /// deferred (its chunk is still uploading, it ships by itself) is not
    /// behind a lost chunk, and the knob that labels every `Held` cannot make
    /// it one (review M1, S6).
    #[test]
    fn a_deferred_row_is_not_plan_held_but_a_held_one_is() {
        use constellation_fs_core::{ChunkInfo, Manifest};
        use constellation_meta::MetaStore;
        use replicix_chunkfmt::{ChunkHash, ChunkLayout};
        let o = Oracles::new(Bucket::new(1, (0, 0)));
        let meta = Arc::new(Meta::open_in_memory().unwrap());
        meta.set_holder_epoch(1);
        o.stores.lock().unwrap().insert(1, meta.clone());
        let f0 = meta.create(ROOT_INO, "f0", 0o644, 0, 0).unwrap().ino;
        meta.take_journal_grouped(usize::MAX).unwrap();
        let hash = ChunkHash::of(b"slow");
        let manifest = Manifest {
            layout: ChunkLayout::new(4096),
            file_len: 4,
            chunks: ChunkInfo::Inline(BTreeMap::from([(0u64, hash)])),
        }
        .encode();
        meta.set_manifest_dirty(f0, None, &manifest, 4, None, None, &[hash])
            .unwrap();
        let op = MutateOp::Link {
            ino: f0,
            parent: ROOT_INO,
            name: "f0".into(),
        };
        let r = rid(9, 1);
        meta.journal_refusal(r, Code::Exists, Some(&op)).unwrap();
        // Still uploading: deferred.
        meta.take_journal_grouped(usize::MAX).unwrap();
        // (Requester says so, and a chunk is lost elsewhere in the run.)
        o.note_unsettled(3, r, 0, 1_000, None, false, false, false, true, true);
        assert!(!o.unsettled.lock().unwrap()[0].plan_held);
        // Lost: held.
        meta.note_unrecoverable_chunks(&[(hash, f0)], false)
            .unwrap();
        meta.take_journal_grouped(usize::MAX).unwrap();
        o.note_unsettled(3, r, 0, 1_000, None, false, false, false, true, true);
        assert!(o.unsettled.lock().unwrap()[1].plan_held);
    }

    /// ADR-58's in-doubt amendment (code review M2): an `EIO` whose requester
    /// was cut from S3 throughout its window, blamed on main on a root that
    /// was fenced in release doubt, stays excused as isolated from S3 (it was
    /// no violation on main); the verdict is relabelled all the same.
    #[test]
    fn an_eio_isolated_from_s3_stays_excused_when_the_fence_relabels_its_verdict() {
        use super::super::reach::{Held, ReachConfig, Verdict, WHY_HOLDER_IN_DOUBT};
        let o = Oracles::new(Bucket::new(1, (0, 0)));
        let reach = &o.reach;
        assert_eq!(reach.now_ms(), 0, "the reach clock's anchor");
        let core = super::super::run::sim_core_config(1, 1);
        reach.configure(ReachConfig {
            dl: constellation_authority::deadlines::Deadlines::new(&core),
            p2p_delay_hi_ms: 15,
            s3_latency_hi_ms: 40,
            lease_read_extra_ms: 0,
            s3_latency_lo_ms: 0,
            lease_read_extra_lo_ms: 0,
            settle_retry_ms: core.acquire_retry_min_ms,
            promise_slack: 0,
            release_reread_retry_cap_ms: super::super::reach::release_reread_retry_cap_ms(&core),
        });
        for n in 1..=3 {
            reach.attached_at(0, n, true);
        }
        reach.lease_landed_at(0, 1, 1_000_000, false);
        reach.note_view_doubt_at(0, 1, Held::Lease, vec![], vec![], 0, true);
        reach.s3_cut_at(0, 1, true);
        reach.s3_cut_at(0, 3, true);
        // (Real time: the reach clock reads the tokio clock, unpaused here.)
        std::thread::sleep(std::time::Duration::from_millis(1_500));
        let t = reach.now_ms();
        // Node 1's path heals 300 ms before the EIO: a root on main for more
        // than the ask-cycle floor (230 ms), fenced for the allowance (560 ms).
        reach.s3_cut_at(t - 300, 1, false);
        o.note_unsettled(
            3,
            rid(3, 1),
            0,
            1_000,
            None,
            false,
            false,
            true,
            false,
            false,
        );
        let u = o.unsettled.lock().unwrap()[0].clone();
        assert!(
            !u.main_allowed,
            "main blamed a reachable root: {:?}",
            u.verdict
        );
        assert!(u.isolated_from_s3, "{:?}", u.verdict);
        match &u.verdict {
            Verdict::NoSequencerInTime { why } if why.contains(WHY_HOLDER_IN_DOUBT) => {}
            v => panic!("the fence did not relabel the verdict (vacuous): {v:?}"),
        }
    }

    /// ADR-58 C3, the end-of-run half (review M1): the class needs a lost
    /// chunk at the `EIO`, a drop that comes at or after it, and a rid that
    /// reaches the log only after that drop (or never).
    #[test]
    fn the_end_of_run_half_of_the_lost_chunk_class() {
        use super::super::chunks::ChunkWorld;
        let reachable = super::super::reach::Verdict::Reachable {
            via: super::super::reach::Via::LeasePath,
            from_ms: 0,
            to_ms: 1,
            busy: "idle".into(),
            ever: "idle".into(),
        };
        let r = rid(9, 1);
        let mk = |label: bool, chunk_lost: bool, plan_held: bool| {
            let o = Oracles::new(Bucket::new(1, (0, 0)));
            let mut u = {
                o.note_unsettled(3, r, 0, 1_000, None, false, false, false, label, chunk_lost);
                o.unsettled.lock().unwrap()[0].clone()
            };
            u.verdict = reachable.clone();
            u.main_allowed = false;
            u.plan_held = plan_held;
            u
        };
        let tick = |ms: u64| {
            // (Paused time is the sim's; here only the order matters.)
            std::thread::sleep(std::time::Duration::from_millis(ms));
        };
        let world = ChunkWorld::new();
        let archive = ArchiveIndex::default();
        // No drop at all: the row never landed: the class (held, labelled).
        let u = mk(true, true, true);
        assert!(u.held_lost_chunk(&world, &archive));
        // ADR-58's in-doubt amendment (code review M2): the class reads main's
        // verdict, not one the fence relabelled as allowed.
        let mut relabelled = mk(true, true, true);
        relabelled.verdict = super::super::reach::Verdict::NoSequencerInTime {
            why: super::super::reach::WHY_HOLDER_IN_DOUBT.into(),
        };
        assert!(relabelled.held_lost_chunk(&world, &archive));
        // A label without a held plan, or without a lost chunk: no.
        assert!(!mk(true, true, false).held_lost_chunk(&world, &archive));
        assert!(!mk(true, false, true).held_lost_chunk(&world, &archive));
        assert!(!mk(false, true, true).held_lost_chunk(&world, &archive));
        // The row landed by itself, with no drop after the `EIO`: not the
        // class. Nor if a drop comes later than the landing.
        tick(2);
        archive.note_segment(1, seg(1, &[r]));
        assert!(!u.held_lost_chunk(&world, &archive));
        tick(2);
        world.note_drop([]);
        assert!(
            !u.held_lost_chunk(&world, &archive),
            "landed before the first drop"
        );
        // A later drop, and a rid that landed after it: the class.
        let world2 = ChunkWorld::new();
        let archive2 = ArchiveIndex::default();
        let u3 = mk(true, true, true);
        tick(2);
        world2.note_drop([]);
        tick(2);
        archive2.note_segment(1, seg(1, &[r]));
        assert!(u3.held_lost_chunk(&world2, &archive2));
        // A rid rolled back by a drop at or after the `EIO` is the class on
        // its own; one rolled back before it is not.
        let u4 = mk(false, true, false);
        let world3 = ChunkWorld::new();
        assert!(!u4.held_lost_chunk(&world3, &archive));
        tick(2);
        world3.note_drop([r]);
        assert!(u4.held_lost_chunk(&world3, &archive));
        let world4 = ChunkWorld::new();
        world4.note_drop([r]);
        tick(2);
        let u5 = mk(false, true, false);
        assert!(!u5.held_lost_chunk(&world4, &archive));
    }

    /// Late-landing U1(a): an in-doubt answer after a failed tombstone, with
    /// the requester's S3 cut over the withdraw window, is `isolated-from-s3`:
    /// its landing is counted apart, not an I4 violation. With S3 up it stays
    /// one.
    #[test]
    fn a_landing_after_a_failed_tombstone_is_isolated_from_s3_only_if_s3_was_cut() {
        let (r1, r2) = (rid(3, 1), rid(3, 2));
        let landing = |cut: bool| {
            let o = Oracles::new(Bucket::new(1, (0, 0)));
            if cut {
                o.reach.s3_cut_at(0, 3, true);
            }
            o.note_unsettled(3, r1, 0, 1_000, None, false, false, true, false, false);
            *o.invokes.lock().unwrap() = vec![(r1, 5), (r2, 11)];
            let in_doubt = [(3u64, r1, 0u64, 10u64)];
            end_of_run(
                &o,
                &log_with(seg(1, &[]), &[(r1, (5, 0)), (r2, (3, 0))]),
                &in_doubt,
                &HashMap::new(),
                &BTreeMap::new(),
                &BTreeSet::new(),
                &BTreeSet::new(),
                &BTreeMap::new(),
                true,
            )
        };
        let f = landing(true);
        assert!(f.i4.is_empty(), "{:?}", f.i4);
        assert_eq!(f.i4_isolated_from_s3, 1);
        let f = landing(false);
        assert_eq!(f.i4.len(), 1, "{:?}", f.i4);
        assert_eq!(f.i4_isolated_from_s3, 0);
    }

    /// ADR-47, check 1: findings of an audit over a log that completes `r`.
    fn fence_of(audit: FenceAudit, acks: Vec<AckEntry>, r: Rid) -> Vec<String> {
        let o = Oracles::new(Bucket::new(1, (0, 0)));
        *o.acks.lock().unwrap() = acks;
        *o.fence_audit.lock().unwrap() = audit;
        end_of_run(
            &o,
            &log_with(seg(1, &[]), &[(r, (1, 0))]),
            &[],
            &HashMap::new(),
            &BTreeMap::new(),
            &BTreeSet::new(),
            &BTreeSet::new(),
            &BTreeMap::new(),
            true,
        )
        .fence
    }

    /// A rid the designee ran before the root's refusal reached the client
    /// is I1; one the client submitted again after hearing the refusal, or
    /// whose refusal the requester held back, is not.
    #[test]
    fn check_1_judges_a_refusal_of_an_op_a_designee_ran() {
        let r = rid(3, 1);
        let refused = |tick| ack(3, r, tick, OutcomeKind::Refused(Code::ReadOnly), false);
        let audit = |exec_tick: u64, submits: &[u64]| FenceAudit {
            refusals: vec![(r, Code::ReadOnly, false, 5, 2)],
            execs: vec![(r, 7, exec_tick, 1)],
            submits: submits.iter().map(|t| (r, *t)).collect(),
        };
        // The designee ran it first.
        let f = fence_of(audit(3, &[1]), vec![refused(6)], r);
        assert_eq!(f.len(), 1, "{f:?}");
        assert!(f[0].contains("nonholder_refused_a_designee_ran"), "{f:?}");
        // It ran after the refusal with no new submission: still I1.
        assert_eq!(fence_of(audit(9, &[1]), vec![refused(6)], r).len(), 1);
        // The client submitted again after hearing the refusal.
        assert!(fence_of(audit(9, &[1, 8]), vec![refused(6)], r).is_empty());
        // The requester held the root's refusal back: no client heard it.
        let reply = ack(2, r, 6, OutcomeKind::Refused(Code::ReadOnly), true);
        assert!(fence_of(audit(3, &[1]), vec![reply], r).is_empty());
        // The requester passed the root's refusal on to its client (the
        // stale-route shape): the client heard it.
        let passed_on = relay(3, 2, r, 7, OutcomeKind::Refused(Code::ReadOnly));
        assert_eq!(fence_of(audit(3, &[1]), vec![passed_on], r).len(), 1);
    }

    /// A rollback is dated by the queue entry: a rid queued, answered, gone
    /// from the queue unread (no rollback counter moved) and queued again as
    /// a new entry is a new rollback. (Keyed by the rid, as before, the third
    /// read found nothing new: the second rollback kept the first one's tick,
    /// and the answer between them was never judged.)
    #[test]
    fn i5_dates_a_second_rollback_of_a_rid_by_its_new_entry() {
        let r = rid(1, 1);
        let mut seen = BTreeSet::new();
        assert_eq!(newly_queued(&mut seen, &[(r, 3)]), vec![r]);
        assert!(
            newly_queued(&mut seen, &[(r, 3)]).is_empty(),
            "the same entry"
        );
        assert_eq!(newly_queued(&mut seen, &[(r, 9)]), vec![r], "a new entry");
        assert!(newly_queued(&mut seen, &[]).is_empty());
    }

    /// I5 judges the answers given before the rollback (placement-hot seed
    /// 68): a lone root answered its own client, its deposition rolled the
    /// row back and queued it, and the replay was answered by the next
    /// root's group. That answer came after the rollback; nothing it
    /// acknowledged was rolled back. A group answer before the rollback is
    /// still a violation. (The parent's rule judged every OK answer of a
    /// rolled-back rid: the first case was a violation.)
    #[test]
    fn i5_judges_only_the_answers_before_the_rollback() {
        let group = |a: AckEntry| AckEntry {
            judged: Some(Judgement {
                class: Some(Judged::Group),
                expected: Expected::Class(Judged::Group),
                tx: None,
                detail: String::new(),
                mismatch: None,
            }),
            ..a
        };
        let r = rid(1, 1);
        let acks = vec![
            ack(1, r, 1, OutcomeKind::Ok, false),
            group(ack(2, r, 5, OutcomeKind::Ok, true)),
        ];
        let f = findings_rolled_back(acks.clone(), &[], &HashMap::from([(r, 3)]));
        assert!(f.i5.is_empty(), "{:?}", f.i5);
        // Rolled back again after the group's answer: a violation.
        let f = findings_rolled_back(acks.clone(), &[], &HashMap::from([(r, 6)]));
        assert_eq!(f.i5.len(), 1, "{:?}", f.i5);
        assert!(f.i5[0].contains("by node 2"), "{:?}", f.i5);
        // A rid whose rollback the queue never dated is judged against
        // every answer.
        let f = findings_rolled_back(acks, &[], &HashMap::from([(r, u64::MAX)]));
        assert_eq!(f.i5.len(), 1, "{:?}", f.i5);
    }

    /// Plan 46 M1.3 step 13: a rolled-back row of an abandoned stream past
    /// its cut is the operator's I5 (counted), not a violation; the same row
    /// at or below the cut, or of a stream nobody abandoned, still is one.
    #[test]
    fn i5_counts_a_rollback_past_an_abandoned_streams_cut_as_the_operators() {
        let r = rid(1, 1);
        let row_of = |idx: u64, class: Judged| AckEntry {
            judged: Some(Judgement {
                class: Some(class),
                expected: Expected::Class(class),
                tx: Some(TxRef {
                    node: 2,
                    first: idx,
                    last: idx,
                    origin: (7, idx),
                    epoch: 1,
                    records: Vec::new(),
                }),
                detail: String::new(),
                mismatch: None,
            }),
            ..ack(2, r, 5, OutcomeKind::Ok, true)
        };
        let row = |idx: u64| row_of(idx, Judged::Group);
        let o = |records: Vec<LogRecord>| {
            let mut s = seg(1, &[]);
            s.records = records;
            let oracles = Oracles::new(Bucket::new(1, (0, 0)));
            (oracles, s)
        };
        let ended = LogRecord::DelegateNodeEnded {
            node: 2,
            gen: 7,
            through: 3,
        };
        let abandoned = LogRecord::GroupAbandoned {
            epoch: 0,
            gen: 7,
            through_known: 3,
        };
        let run = |records: Vec<LogRecord>, idx: u64, at: BTreeMap<u64, u64>| {
            let (oracles, s) = o(records);
            *oracles.acks.lock().unwrap() = vec![row(idx)];
            end_of_run(
                &oracles,
                &log_with(s, &[]),
                &[],
                &HashMap::from([(r, 6)]),
                &BTreeMap::new(),
                &BTreeSet::new(),
                &BTreeSet::new(),
                &at,
                true,
            )
        };
        // Past the cut of an abandoned stream: the operator's.
        let f = run(vec![ended.clone(), abandoned.clone()], 4, BTreeMap::new());
        assert!(f.i5.is_empty(), "{:?}", f.i5);
        assert_eq!(f.i5_operator.len(), 1, "{:?}", f.i5_operator);
        // At the cut: a violation.
        let f = run(vec![ended.clone(), abandoned.clone()], 3, BTreeMap::new());
        assert_eq!(f.i5.len(), 1, "{:?}", f.i5);
        assert!(f.i5_operator.is_empty());
        // The stream ended but nobody abandoned it: a violation.
        let f = run(vec![ended.clone()], 4, BTreeMap::new());
        assert_eq!(f.i5.len(), 1, "{:?}", f.i5);
        assert!(f.i5_operator.is_empty());
        // A row answered after the abandon was answered (the row is acked at
        // t=5): not the cost the operator accepted, counted apart. One
        // answered at the same instant or before is the operator's.
        let refusal = LogRecord::Refused {
            rid: r,
            code: constellation_authority::ABANDONED_CODE,
        };
        let f = run(
            vec![ended.clone(), abandoned.clone(), refusal],
            4,
            BTreeMap::from([(7, 4)]),
        );
        assert!(f.i5.is_empty() && f.i5_operator.is_empty(), "{:?}", f.i5);
        assert_eq!(f.i5_after_end.len(), 1, "{:?}", f.i5_after_end);
        // A returned holder's row the log completed by its rid (class
        // Final) was replayed: counted nowhere.
        let (oracles, s) = o(vec![ended.clone(), abandoned.clone()]);
        *oracles.acks.lock().unwrap() = vec![row_of(4, Judged::Final)];
        let f = end_of_run(
            &oracles,
            &log_with(s, &[(r, (1, 0))]),
            &[],
            &HashMap::from([(r, 6)]),
            &BTreeMap::new(),
            &BTreeSet::new(),
            &BTreeSet::new(),
            &BTreeMap::from([(7, 4)]),
            true,
        );
        assert!(
            f.i5.is_empty() && f.i5_after_end.is_empty() && f.i5_operator.is_empty(),
            "{:?}",
            f.i5
        );
        // No record of the rid at all: the row vanished, a violation.
        let f = run(
            vec![ended.clone(), abandoned.clone()],
            4,
            BTreeMap::from([(7, 4)]),
        );
        assert_eq!(f.i5.len(), 1, "{:?}", f.i5);
        assert!(f.i5_after_end.is_empty() && f.i5_operator.is_empty());
        let f = run(vec![ended, abandoned], 4, BTreeMap::from([(7, 5)]));
        assert_eq!(f.i5_operator.len(), 1);
        assert!(f.i5_after_end.is_empty());
    }

    /// Plan 46 M0.2 (R7), M1.4 step 5: a designee's or sticky holder's OK
    /// (a non-stealable generation's row) that is rolled back is a
    /// violation only if the log never completes the rid: its owner's replay
    /// landing is what retires the requester's shadow. A root row judged
    /// `Final` (a hold) is not excused; a group's OK is a violation either
    /// way.
    #[test]
    fn i5_excuses_only_a_designees_non_stealable_ok_whose_rid_the_log_completes() {
        let r = rid(1, 1);
        let acks = |class, origin: (u64, u64)| {
            vec![AckEntry {
                judged: Some(Judgement {
                    class: Some(class),
                    expected: Expected::Class(class),
                    tx: Some(TxRef {
                        node: 2,
                        first: 1,
                        last: 1,
                        origin,
                        epoch: 1,
                        records: Vec::new(),
                    }),
                    detail: String::new(),
                    mismatch: None,
                }),
                ..ack(2, r, 5, OutcomeKind::Ok, true)
            }]
        };
        let rolled = HashMap::from([(r, 6)]);
        let run = |acks: Vec<AckEntry>, completed: &[(Rid, (u64, usize))]| {
            let o = Oracles::new(Bucket::new(1, (0, 0)));
            *o.acks.lock().unwrap() = acks;
            let mut t = constellation_meta::delegation::DelegationTable::default();
            t.apply(
                constellation_meta::delegation::DelegationRecord::DelegateNode {
                    node: 2,
                    gen: 7,
                    dirs: vec![constellation_meta::SubtreeGrant {
                        dir: 100,
                        kind: constellation_meta::SubtreeKind::Designated,
                    }],
                },
            );
            o.note_table_at(1_000, 1, t);
            end_of_run(
                &o,
                &log_with(seg(1, &[]), completed),
                &[],
                &rolled,
                &BTreeMap::new(),
                &BTreeSet::new(),
                &BTreeSet::new(),
                &BTreeMap::new(),
                true,
            )
        };
        // A designee's row never completed in the log: a violation.
        let f = run(acks(Judged::Final, (7, 1)), &[]);
        assert_eq!(f.i5.len(), 1, "{:?}", f.i5);
        // Completed by the designee's replay: excused.
        let f = run(acks(Judged::Final, (7, 1)), &[(r, (3, 0))]);
        assert!(f.i5.is_empty(), "{:?}", f.i5);
        // A root row judged `Final` (a hold, generation 0): a violation
        // although the log completes it.
        let f = run(acks(Judged::Final, (0, 1)), &[(r, (3, 0))]);
        assert_eq!(f.i5.len(), 1, "{:?}", f.i5);
        // A generation no table names non-stealable: a violation.
        let f = run(acks(Judged::Final, (8, 1)), &[(r, (3, 0))]);
        assert_eq!(f.i5.len(), 1, "{:?}", f.i5);
        // A group's OK is a violation whatever the log says.
        let f = run(acks(Judged::Group, (7, 1)), &[(r, (3, 0))]);
        assert_eq!(f.i5.len(), 1, "{:?}", f.i5);
    }

    /// Plan 46 M0.2 review: a rid `repair drop-held` rolled back is the
    /// operator's action, excused from I5 only if its effect survives (the
    /// log completes the rid: a completion, or the refusal that carries
    /// its conflict copy). The same rid not dropped, or dropped and never
    /// completed, is a rolled-back acknowledgement as before.
    #[test]
    fn i5_excuses_a_dropped_rid_only_if_its_effect_survives() {
        let judged = Some(Judgement {
            class: Some(Judged::Group),
            expected: Expected::Class(Judged::Group),
            tx: None,
            detail: String::new(),
            mismatch: None,
        });
        let (r, other) = (rid(1, 1), rid(1, 2));
        let acks = vec![
            AckEntry {
                judged: judged.clone(),
                ..ack(2, r, 5, OutcomeKind::Ok, true)
            },
            AckEntry {
                judged,
                ..ack(2, other, 5, OutcomeKind::Ok, true)
            },
        ];
        let rolled = HashMap::from([(r, 6), (other, 6)]);
        let dropped = BTreeMap::from([(r, 0)]);
        let log = [(r, (3, 0)), (other, (3, 1))];
        // The dropped rid, completed in the log: excused; the other, not
        // dropped: still a violation.
        let f = findings_dropped(acks.clone(), &log, &rolled, &dropped);
        assert_eq!(f.i5.len(), 1, "{:?}", f.i5);
        assert!(f.i5[0].contains(&format!("{other:?}")), "{:?}", f.i5);
        // Dropped but never completed: its acknowledged effect is lost.
        let f = findings_dropped(acks.clone(), &[(other, (3, 1))], &rolled, &dropped);
        assert_eq!(f.i5.len(), 2, "{:?}", f.i5);
        // Dropped and refused by the drop (the conflict copy keeps the
        // write): survives.
        let o = Oracles::new(Bucket::new(1, (0, 0)));
        *o.acks.lock().unwrap() = acks;
        let log = log_with(refused_seg(1, r, Code::Io), &[(other, (3, 1))]);
        let f = end_of_run(
            &o,
            &log,
            &[],
            &rolled,
            &dropped,
            &BTreeSet::new(),
            &BTreeSet::new(),
            &BTreeMap::new(),
            true,
        );
        assert_eq!(f.i5.len(), 1, "{:?}", f.i5);
        // Its replay refused: the outcome is the log's.
        let log = log_with(refused_seg(1, r, Code::NotFound), &[(other, (3, 1))]);
        let f = end_of_run(
            &o,
            &log,
            &[],
            &rolled,
            &dropped,
            &BTreeSet::new(),
            &BTreeSet::new(),
            &BTreeMap::new(),
            true,
        );
        assert_eq!(f.i5.len(), 1, "{:?}", f.i5);
        // A refusal of a rid the drop did not roll back excuses nothing.
        let log = log_with(refused_seg(1, other, Code::NotFound), &[(r, (3, 0))]);
        let f = end_of_run(
            &o,
            &log,
            &[],
            &rolled,
            &dropped,
            &BTreeSet::new(),
            &BTreeSet::new(),
            &BTreeMap::new(),
            true,
        );
        assert_eq!(f.i5.len(), 1, "{:?}", f.i5);
        assert!(f.i5[0].contains(&format!("{other:?}")), "{:?}", f.i5);
    }

    fn ack(node: u64, r: Rid, tick: u64, kind: OutcomeKind, reply: bool) -> AckEntry {
        AckEntry {
            node,
            rid: r,
            tick,
            at_ms: tick,
            kind,
            reply,
            relay_from: None,
            claimed: None,
            judged: Some(Judgement {
                class: Some(Judged::Singleton),
                expected: Expected::Class(Judged::Singleton),
                tx: None,
                detail: String::new(),
                mismatch: None,
            }),
        }
    }

    fn relay(node: u64, from: u64, r: Rid, tick: u64, kind: OutcomeKind) -> AckEntry {
        AckEntry {
            relay_from: Some(from),
            judged: None,
            ..ack(node, r, tick, kind, false)
        }
    }

    /// The strict durability check excuses the rollback of an answer the
    /// oracle judged `Lone`, not of one the core claimed `Lone`: a core
    /// that claims `Lone` for a committed answer would hide its loss.
    /// Fails on the parent (the claim decided it).
    #[test]
    fn only_a_rid_judged_lone_is_excused() {
        let judged = |class: Option<Judged>| Judgement {
            class,
            expected: Expected::Class(Judged::Group),
            tx: None,
            detail: String::new(),
            mismatch: None,
        };
        let (a, b, c, d) = (rid(1, 1), rid(1, 2), rid(1, 3), rid(1, 4));
        let (e, f, g) = (rid(1, 5), rid(1, 6), rid(1, 7));
        let acks = vec![
            // Claimed and judged `Lone`: excused.
            AckEntry {
                claimed: Some(RowCommit::LONE),
                ..ack(1, a, 1, OutcomeKind::Ok, false)
            },
            // Claimed `Lone`, judged a group's: not excused.
            AckEntry {
                claimed: Some(RowCommit::LONE),
                judged: Some(judged(Some(Judged::Group))),
                ..ack(1, b, 2, OutcomeKind::Ok, false)
            },
            // Claimed `Lone`, no class held: not excused.
            AckEntry {
                claimed: Some(RowCommit::LONE),
                judged: Some(judged(None)),
                ..ack(1, c, 3, OutcomeKind::Ok, false)
            },
            // Judged `Lone` once, a group's at a second answer: not excused.
            AckEntry {
                claimed: Some(RowCommit::LONE),
                ..ack(1, d, 4, OutcomeKind::Ok, false)
            },
            AckEntry {
                claimed: Some(RowCommit::LONE),
                judged: Some(judged(Some(Judged::Group))),
                ..ack(1, d, 5, OutcomeKind::Ok, false)
            },
            // Judged `Lone` at its client's answer; the replay after the
            // rollback refused by the next root, a committed refusal its
            // client never heard (long-backup seed 1063): excused.
            AckEntry {
                claimed: Some(RowCommit::LONE),
                ..ack(1, e, 6, OutcomeKind::Ok, false)
            },
            AckEntry {
                judged: Some(judged(Some(Judged::Group))),
                ..ack(3, e, 7, OutcomeKind::Refused(Code::NotFound), true)
            },
            // The same, the second answer of the outcome its client heard:
            // not excused.
            AckEntry {
                claimed: Some(RowCommit::LONE),
                ..ack(1, f, 8, OutcomeKind::Ok, false)
            },
            AckEntry {
                judged: Some(judged(Some(Judged::Group))),
                ..ack(3, f, 9, OutcomeKind::Ok, true)
            },
            // A relayed answer: judged at the sequencer's reply of the
            // outcome relayed, not at another reply of the rid.
            AckEntry {
                judged: Some(judged(Some(Judged::Group))),
                ..ack(3, g, 10, OutcomeKind::Ok, true)
            },
            relay(1, 3, g, 11, OutcomeKind::Ok),
            ack(3, g, 12, OutcomeKind::Refused(Code::Exists), true),
        ];
        assert_eq!(lone_answered(&acks), HashSet::from([a, e]));
    }

    #[test]
    fn i1_a_relay_without_a_judged_answer_is_a_violation() {
        let r = rid(3, 1);
        // Node 3 passes on node 2's OK, which node 2 emitted (judged) first.
        let f = findings(
            vec![
                ack(2, r, 1, OutcomeKind::Ok, true),
                relay(3, 2, r, 2, OutcomeKind::Ok),
            ],
            &[],
        );
        assert_eq!(f.unverified_relays, 0, "{:?}", f.i1);
        // The sequencer's answer is of another kind, is not a reply, is
        // later, or is another node's: the client heard an answer nobody
        // gave.
        for acks in [
            vec![
                ack(2, r, 1, OutcomeKind::Refused(Code::Exists), true),
                relay(3, 2, r, 2, OutcomeKind::Ok),
            ],
            vec![
                ack(2, r, 1, OutcomeKind::Ok, false),
                relay(3, 2, r, 2, OutcomeKind::Ok),
            ],
            vec![
                relay(3, 2, r, 1, OutcomeKind::Ok),
                ack(2, r, 2, OutcomeKind::Ok, true),
            ],
            vec![
                ack(1, r, 1, OutcomeKind::Ok, true),
                relay(3, 2, r, 2, OutcomeKind::Ok),
            ],
            vec![relay(3, 2, r, 2, OutcomeKind::Ok)],
        ] {
            let f = findings(acks, &[]);
            assert_eq!(f.unverified_relays, 1, "{:?}", f.i1);
            assert!(
                f.i1[0].contains("relay of rid") && f.i1[0].contains("from node 2"),
                "{:?}",
                f.i1
            );
        }
        // An unjudged sequencer answer (no store: not judged) does not
        // back a relay.
        let mut unjudged = ack(2, r, 1, OutcomeKind::Ok, true);
        unjudged.judged = None;
        let f = findings(vec![unjudged, relay(3, 2, r, 2, OutcomeKind::Ok)], &[]);
        assert_eq!(f.unverified_relays, 1);
    }

    #[test]
    fn i1_a_requester_that_re_executes_as_holder_is_judged() {
        // Node 2 replied OK to node 3's forward; node 3 then took the lease
        // and answered the same rid OK to its own client by executing it
        // (`Sequenced`). The C0 oracle took that for a relay of node 2's
        // reply (same rid, same kind, another node) and never judged it.
        use constellation_authority::AnswerSource;
        let treat = |s| super::answer_treatment(s);
        let t = treat(Some(AnswerSource::Sequenced(RowCommit::LONE)));
        assert!(t.judge && t.relay_from.is_none());
        assert_eq!(t.claimed, Some(RowCommit::LONE));
        // A `MutateReply` (no source) is a sequencer's answer: judged.
        let t = treat(None);
        assert!(t.judge && t.relay_from.is_none() && t.claimed.is_none());
        // Only an explicit relay is not judged, and it names its sender.
        let t = treat(Some(AnswerSource::Relayed { from: 2 }));
        assert!(!t.judge);
        assert_eq!(t.relay_from, Some(2));
        // A node's own error is not a sequencer's answer: not judged, not a
        // relay, counted apart.
        let t = treat(Some(AnswerSource::None));
        assert!(!t.judge && t.relay_from.is_none() && t.unsourced);
    }

    #[test]
    fn i4_an_unjournaled_refusal_whose_rid_completes_is_reported() {
        let r = rid(1, 1);
        let mut a = ack(1, r, 1, OutcomeKind::Refused(Code::Again), false);
        if let Some(j) = a.judged.as_mut() {
            j.class = None;
            j.expected = Expected::Unjournaled;
        }
        let f = findings(vec![a.clone()], &[]);
        assert!(f.unjournaled_landed.is_empty());
        assert_eq!(f.unjournaled_refusals.values().sum::<usize>(), 1);
        let f = findings(vec![a.clone()], &[(r, (1, 0))]);
        assert_eq!(f.unjournaled_landed.len(), 1, "{:?}", f.unjournaled_landed);
        assert!(f.unjournaled_landed[0].contains("unjournaled_then_landed"));
        // `EROFS` is not a final answer (the caller retries the op, and it
        // runs): not a refusal that landed.
        a.kind = OutcomeKind::Refused(Code::ReadOnly);
        let f = findings(vec![a], &[(r, (1, 0))]);
        assert!(
            f.unjournaled_landed.is_empty(),
            "{:?}",
            f.unjournaled_landed
        );
    }

    /// ADR-88 O2: a final refusal that left a node as a forward's reply with
    /// no row of its rid in the journal is a violation, whether or not the rid
    /// lands; an own client's answer, a frozen epoch's `EROFS` and a refusal
    /// a row backs are not.
    #[test]
    fn o2_a_forward_replys_refusal_with_no_row_is_reported() {
        let r = rid(1, 1);
        let mut a = ack(1, r, 1, OutcomeKind::Refused(Code::CrossDevice), true);
        if let Some(j) = a.judged.as_mut() {
            j.class = None;
            j.expected = Expected::Unjournaled;
        }
        let f = findings(vec![a.clone()], &[]);
        assert_eq!(f.o2.len(), 1, "{:?}", f.o2);
        assert!(f.o2[0].contains("O2 refusal_without_a_row"));
        let mut own = a.clone();
        own.reply = false;
        assert!(
            findings(vec![own], &[]).o2.is_empty(),
            "an own client's answer"
        );
        let mut frozen = a.clone();
        frozen.kind = OutcomeKind::Refused(Code::ReadOnly);
        assert!(
            findings(vec![frozen], &[]).o2.is_empty(),
            "a frozen epoch's EROFS"
        );
        let backed = ack(1, r, 1, OutcomeKind::Refused(Code::CrossDevice), true);
        assert!(
            findings(vec![backed], &[]).o2.is_empty(),
            "a refusal a row backs"
        );
    }

    /// lki1 triage (`delegated-designated+commit` seed 69000): a lone root's
    /// `EROFS` under an unreachable designation journals nothing; its claim
    /// (the nominal rule of nothing journaled) is not compared with the
    /// vacuous `Singleton` judgement. A journaled refusal still is.
    #[test]
    fn an_unjournaled_refusals_claim_is_not_judged() {
        let archive = Some(RowCommit::ARCHIVE);
        let lone = Some(Judged::Singleton);
        assert!(check_claim(archive, None, lone, &[], false, false).is_some());
        assert_eq!(check_claim(archive, None, lone, &[], false, true), None);
        let rows = [RowCommit::ARCHIVE];
        assert!(check_claim(archive, None, lone, &rows, false, false).is_some());
    }

    #[test]
    fn archive_index_fences_a_superseded_epoch() {
        let a = ArchiveIndex::default();
        a.note_segment(1, seg(2, &[rid(1, 1)]));
        // A lower-epoch segment after a higher one is fenced: not archived.
        a.note_segment(2, seg(1, &[rid(1, 2)]));
        a.note_segment(3, seg(2, &[rid(1, 3)]));
        assert!(a.outcome_of(rid(1, 1)).is_some());
        assert!(
            a.outcome_of(rid(1, 2)).is_none(),
            "a fenced segment carries nothing"
        );
        assert!(a.is_fenced(2));
        assert_eq!(a.outcome_of(rid(1, 3)).map(|(s, _, _)| s), Some(3));
    }

    /// ADR-88 O7 (inbox; mutation m53): a journal replay whose batch
    /// position the log acknowledges with no outcome of its rid was skipped
    /// by the drain: reported. One with its outcome, a client op of the
    /// batch, and a replay whose position is not acknowledged are not.
    #[test]
    fn o7_an_acknowledged_inbox_replay_with_no_outcome_is_reported() {
        use constellation_store_s3::inbox::{InboxBatch, InboxOp, InboxRid};
        let op = |seq: u64, from_journal: bool| InboxOp {
            rid: InboxRid {
                node: 2,
                incarnation: 1,
                seq,
            },
            op: Vec::new(),
            deps: Vec::new(),
            lock_tag: Vec::new(),
            settle: false,
            touched_gen: 0,
            from_journal,
        };
        let a = ArchiveIndex::default();
        a.note_inbox_batch(&InboxBatch {
            epoch: 1,
            node: 2,
            incarnation: 1,
            n: 0,
            submitted_unix_ms: 0,
            ops: vec![op(3, true), op(4, true), op(5, false), op(6, true)],
            wants_lease: false,
        });
        let ack = |i: u32| LogRecord::InboxAck {
            epoch: 1,
            node: 2,
            n: 0,
            i,
        };
        let mut s = seg(1, &[rid(2, 4)]);
        s.records.extend([ack(0), ack(1), ack(2)]);
        a.note_segment(1, s);
        let found = a.skipped_journal_replays();
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(found[0].contains("seq: 3"), "{found:?}");
        let mut s = seg(1, &[]);
        s.records.push(LogRecord::Unvouched { rid: rid(2, 4) });
        a.note_segment(2, s);
        assert_eq!(a.skipped_journal_replays().len(), 2, "a refused replay");
    }

    #[test]
    fn archive_index_waits_for_a_gap() {
        let a = ArchiveIndex::default();
        a.note_segment(2, seg(1, &[rid(1, 2)]));
        assert!(
            a.outcome_of(rid(1, 2)).is_none(),
            "past a gap the prefix has not reached it"
        );
        a.note_segment(1, seg(1, &[rid(1, 1)]));
        assert!(a.outcome_of(rid(1, 2)).is_some());
    }

    #[test]
    fn i1_root_group_needs_every_listed_backup() {
        let w = world();
        let r = rid(3, 1);
        let tx = w.create(1, r, "a");
        w.lease(1, 1, &[2]);
        let st = holder_state(1);
        // The holder's journal holds it, the listed backup's tail does not.
        let j = w.judge(1, &st, r);
        assert_eq!(j.class, None, "{}", j.detail);
        assert!(j.detail.contains("listed backup 2"), "{}", j.detail);
        assert_eq!(j.expected, Expected::Class(Judged::Group));
        // The backup holds it (as the row was shipped to it).
        w.metas[&2]
            .backup_append(1, std::slice::from_ref(&tx))
            .unwrap();
        let j = w.judge(1, &st, r);
        assert_eq!(j.class, Some(Judged::Group), "{}", j.detail);
        // Records that differ are not the same row.
        let other = BackupTx {
            records: vec![LogRecord::Completed { rid: r }],
            ..tx.clone()
        };
        w.metas[&2].backup_trim(1, u64::MAX, &[]).unwrap();
        w.metas[&2].backup_append(1, &[other]).unwrap();
        assert_eq!(w.judge(1, &st, r).class, None);
        // The tail is trimmed once the segment lands: the archive holds it.
        w.metas[&2].backup_trim(1, u64::MAX, &[]).unwrap();
        w.o.bucket.archive.note_segment(1, seg(1, &[r]));
        assert_eq!(w.judge(1, &st, r).class, Some(Judged::Archive));
    }

    /// Plan 46 M1.1: with no delegate backup recorded, the root's appended
    /// copy counts once the root's own configuration committed it: every
    /// backup the lease lists holds the append.
    #[test]
    fn i1_deleg_group_counts_the_root_append_once_the_roots_backups_hold_it() {
        let w = world();
        let r = rid(3, 1);
        let m = &w.metas[&2];
        let ino = m.allocate_ino(ROOT_INO).unwrap();
        let op = MutateOp::Create {
            parent: ROOT_INO,
            name: "x".into(),
            ino,
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        let (records, _) = m
            .delegate_execute(
                &op,
                Some(r),
                1,
                Position::ZERO,
                &constellation_meta::locks::LockTag::NONE,
                Now::same(0),
            )
            .unwrap();
        w.lease(1, 1, &[3]);
        let st = AnswererState {
            holds_gens: vec![1],
            ..Default::default()
        };
        w.metas[&1]
            .apply_delegate_tx(&records, Some(r), 1, 1, Position::ZERO)
            .unwrap();
        w.o.appended
            .lock()
            .unwrap()
            .insert((1, 1), (1, vec![3], false));
        let j = w.judge(2, &st, r);
        assert_eq!(j.class, None, "{}", j.detail);
        assert!(j.detail.contains("listed backup 3"), "{}", j.detail);
        // The root's backup holds the append: the root's configuration
        // committed its copy.
        let txs = Replica::journal_txs_from(&*w.metas[&1], 0, usize::MAX);
        w.metas[&3].backup_append(1, &txs).unwrap();
        let j = w.judge(2, &st, r);
        assert_eq!(j.class, Some(Judged::Group), "{}", j.detail);
    }

    /// A delegate's row (I1) that its own recorded backup (3) lacks counts by
    /// the root's group only with every backup the root listed at the append:
    /// not any of them, not one listed later, not one that lost its tail.
    #[test]
    fn i1_deleg_row_by_the_roots_group_needs_every_backup_listed_at_the_append() {
        let w = world();
        let r = rid(3, 1);
        let txs = root_appended_row(&w);
        w.lease(1, 1, &[2, 3]);
        let st = AnswererState {
            holds_gens: vec![1],
            deleg_groups: vec![(1, vec![3])],
            ..Default::default()
        };
        let appended = |backups: Vec<NodeId>| {
            w.o.appended
                .lock()
                .unwrap()
                .insert((1, 1), (1, backups, false));
        };
        let not = |why: &str| {
            let j = w.judge(2, &st, r);
            assert_eq!(j.class, None, "{}", j.detail);
            assert!(j.detail.contains(why), "{}", j.detail);
        };
        appended(vec![2, 3]);
        w.metas[&2].backup_append(1, &txs).unwrap();
        not("listed backup 3's tail");
        w.metas[&3].backup_append(1, &txs).unwrap();
        let j = w.judge(2, &st, r);
        assert_eq!(j.class, Some(Judged::Group), "{}", j.detail);
        // Backup 3 lost its tail.
        w.metas[&3].backup_trim(1, u64::MAX, &[]).unwrap();
        not("listed backup 3's tail");
        // None listed at the append; 2 and 3 are listed only later.
        w.metas[&3].backup_append(1, &txs).unwrap();
        w.o.epoch_backups.lock().unwrap().insert(1, vec![2, 3]);
        appended(Vec::new());
        not("listed no backup at the append");
    }

    /// Node 2's delegate row `(1, 1)` of rid `(3, 1)`, appended to node 1's
    /// (the root's) journal; returns the root's journal.
    fn root_appended_row(w: &World) -> Vec<BackupTx> {
        let r = rid(3, 1);
        let m = &w.metas[&2];
        let ino = m.allocate_ino(ROOT_INO).unwrap();
        let op = MutateOp::Create {
            parent: ROOT_INO,
            name: "x".into(),
            ino,
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        let (records, _) = m
            .delegate_execute(
                &op,
                Some(r),
                1,
                Position::ZERO,
                &constellation_meta::locks::LockTag::NONE,
                Now::same(0),
            )
            .unwrap();
        w.metas[&1]
            .apply_delegate_tx(&records, Some(r), 1, 1, Position::ZERO)
            .unwrap();
        Replica::journal_txs_from(&*w.metas[&1], 0, usize::MAX)
    }

    /// Plan 46 M1.1 review: the root's copy counts against the tenure that
    /// appended the row. Epoch 1's root (1) and backup (3) committed it; a
    /// successor's lease (epoch 2) lists no backup, and the row is still
    /// committed.
    #[test]
    fn i1_deleg_group_counts_a_row_committed_under_an_earlier_tenure() {
        let w = world();
        let r = rid(3, 1);
        let st = AnswererState {
            holds_gens: vec![1],
            ..Default::default()
        };
        let txs = root_appended_row(&w);
        w.lease(1, 2, &[]);
        let j = w.judge(2, &st, r);
        assert_eq!(j.class, None, "{}", j.detail);
        assert!(j.detail.contains("no append"), "{}", j.detail);
        // Appended in epoch 1, which listed backup 3 (it lacks the row).
        w.o.appended
            .lock()
            .unwrap()
            .insert((1, 1), (1, vec![3], false));
        let j = w.judge(2, &st, r);
        assert_eq!(j.class, None, "{}", j.detail);
        assert!(j.detail.contains("epoch 1"), "{}", j.detail);
        w.metas[&3].backup_append(1, &txs).unwrap();
        let j = w.judge(2, &st, r);
        assert_eq!(j.class, Some(Judged::Group), "{}", j.detail);
        assert!(j.detail.contains("tenure of epoch 1"), "{}", j.detail);
    }

    /// Plan 46 M1.1 review probe: node 1 was epoch 1's backup, sealed, and
    /// holds epoch 2 alone (no backup). Delegate 2's row is appended in
    /// epoch 2 to node 1's journal only: nothing but the archive commits
    /// it, and node 1's old backup role does not.
    #[test]
    fn i1_deleg_group_lone_successor_row_is_not_committed_by_its_old_backup_role() {
        let w = world();
        let r = rid(3, 1);
        let st = AnswererState {
            holds_gens: vec![1],
            ..Default::default()
        };
        root_appended_row(&w);
        w.lease(1, 2, &[]);
        w.o.appended
            .lock()
            .unwrap()
            .insert((1, 1), (2, vec![], false));
        let j = w.judge(2, &st, r);
        assert_eq!(j.class, None, "{}", j.detail);
        assert!(j.detail.contains("no backup"), "{}", j.detail);
    }

    /// Plan 46 M1.1 steps 3 and 4: a row's version must be the configuration
    /// in force, in the namespace its rule is stamped from: the lease's newest
    /// version for a root row, the node's applied `DelegateNodeGroup` version for a
    /// `Group{Delegate}` row, with the lag of the node's previous event. A
    /// version that existed but was superseded (before that event), a
    /// version-0 placeholder under a lease, and the other namespace's version
    /// are violations.
    #[test]
    fn row_versions_must_be_the_configuration_in_force() {
        use constellation_meta::{GroupOn, RowCommit};
        let mut rv = RowVersions::default();
        let group = std::cell::Cell::new(1u64);
        let group_now = |gen: u64| if gen == 7 { group.get() } else { 0 };
        // The node's previous event had applied lease version 5 and the
        // group at 1.
        rv.group_seen.insert((1, 7), 1);
        rv.tick(1, 5, &group_now);
        // Then it applies lease version 6 and group version 2.
        group.set(2);
        let row = |first, epoch, gen, idx, class| constellation_meta::AuditRow {
            first,
            epoch,
            gen,
            idx,
            class,
        };
        let rows = vec![
            // ok: the newest lease version / the one the node had read.
            row(1, 3, 0, 0, RowCommit::group(6, GroupOn::Root)),
            row(2, 3, 0, 0, RowCommit::Singleton { config_version: 5 }),
            // ok: a delegate row at the applied group / the one before it.
            row(3, 0, 7, 1, RowCommit::group(2, GroupOn::Delegate)),
            row(4, 0, 7, 2, RowCommit::group(1, GroupOn::Delegate)),
            // ok: a root row at epoch 0 (no lease held now) carrying the
            // lease the node holds or last held, and a delegate archive row
            // with no group.
            row(5, 0, 0, 0, RowCommit::Singleton { config_version: 6 }),
            row(6, 0, 7, 3, RowCommit::ARCHIVE),
            // ok: Final is not judged.
            row(7, 0, 7, 4, RowCommit::Final),
            // 8: version 0 under a lease: the adopted-tail placeholder.
            row(8, 3, 0, 0, RowCommit::group(0, GroupOn::Root)),
            // 9: the archive row journaled after `clear_holder_epoch` at 0.
            row(9, 3, 0, 0, RowCommit::ARCHIVE),
            // 10: a group version 3 nobody has applied; 11: a lease version
            // on a delegate-group row.
            row(10, 0, 7, 5, RowCommit::group(3, GroupOn::Delegate)),
            row(11, 0, 7, 6, RowCommit::group(5, GroupOn::Delegate)),
            // 12: a delegate-group version on a root-group row.
            row(12, 3, 0, 0, RowCommit::group(2, GroupOn::Root)),
        ];
        rv.judge(1, &rows, 6, &group_now, &|g| group_now(g), &|_, _| None);
        let seqs: Vec<_> = rv
            .violations
            .iter()
            .map(|v| v.split("seq ").nth(1).unwrap().split(' ').next().unwrap())
            .collect();
        assert_eq!(seqs, ["8", "9", "10", "11", "12"], "{:?}", rv.violations);
        assert_eq!((rv.checked, rv.unstamped), (11, 1));
        rv.judge(1, &rows, 6, &group_now, &|g| group_now(g), &|_, _| None);
        assert_eq!(rv.violations.len(), 5, "judged once");
    }

    /// Plan 46 M1.1 review (SHOULD-1): a row judged once and seen again
    /// under another rule was re-tagged, and the re-tag is judged: it keeps
    /// the version the row was journaled in (a placeholder 0 is a
    /// violation, the same version under another rule is not), and a
    /// `Final` row that gets a rule is judged as a new row. Fails on the
    /// parent: a judged seq was never looked at again.
    #[test]
    fn a_retag_is_judged_again() {
        use constellation_meta::{GroupOn, RowCommit};
        let mut rv = RowVersions::default();
        let group_now = |_: u64| 0;
        rv.tick(1, 6, &group_now);
        let row = |first, class| constellation_meta::AuditRow {
            first,
            epoch: 3,
            gen: 0,
            idx: 0,
            class,
        };
        let judge = |rv: &mut RowVersions, rows: &[constellation_meta::AuditRow]| {
            rv.judge(1, rows, 6, &group_now, &|g| group_now(g), &|_, _| None)
        };
        let journaled = vec![
            row(1, RowCommit::group(6, GroupOn::Root)),
            row(2, RowCommit::group(6, GroupOn::Root)),
            row(3, RowCommit::Final),
            row(4, RowCommit::Final),
        ];
        judge(&mut rv, &journaled);
        assert!(rv.violations.is_empty(), "{:?}", rv.violations);
        let retagged = vec![
            // Same version, another rule: fine.
            row(1, RowCommit::Singleton { config_version: 6 }),
            // The placeholder version: a violation.
            row(2, RowCommit::LONE),
            // A Final row given the configuration in force: fine; one given
            // a version that is not in force: a violation.
            row(3, RowCommit::Singleton { config_version: 6 }),
            row(4, RowCommit::Singleton { config_version: 2 }),
        ];
        judge(&mut rv, &retagged);
        let seqs: Vec<_> = rv
            .violations
            .iter()
            .map(|v| v.split("seq ").nth(1).unwrap().split(' ').next().unwrap())
            .collect();
        assert_eq!(seqs, ["2", "4"], "{:?}", rv.violations);
        assert_eq!(rv.retags, 4);
        judge(&mut rv, &retagged);
        assert_eq!(rv.violations.len(), 2, "judged once");
    }

    /// Step 4: a version that existed but was superseded before the node's
    /// previous event is caught, which step 3's "in some history" let by
    /// (the negative control `per_row_class` stamps one in no history; this
    /// is the stale one: a row journaled by a path that does not follow the
    /// configuration).
    #[test]
    fn a_stale_but_existing_version_is_caught() {
        use constellation_meta::{GroupOn, RowCommit};
        let mut rv = RowVersions::default();
        // The node applied 6, then 7 at its previous event, and 8 now.
        rv.tick(1, 6, &|_| 0);
        rv.tick(1, 7, &|_| 0);
        let rows = vec![constellation_meta::AuditRow {
            first: 1,
            epoch: 3,
            gen: 0,
            idx: 0,
            class: RowCommit::group(6, GroupOn::Root),
        }];
        rv.judge(1, &rows, 8, &|_| 0, &|_| 0, &|_, _| None);
        assert_eq!(rv.violations.len(), 1, "{:?}", rv.violations);
        // The delegate's group: applied at 3 two events ago, now 5.
        let mut rv = RowVersions::default();
        rv.group_seen.insert((1, 7), 4);
        let rows = vec![constellation_meta::AuditRow {
            first: 1,
            epoch: 0,
            gen: 7,
            idx: 1,
            class: RowCommit::group(3, GroupOn::Delegate),
        }];
        rv.judge(1, &rows, 0, &|_| 5, &|_| 5, &|_, _| None);
        // By journal position: version 1 was applied while the journal's
        // next seq was 1, version 2 at 5 (both in this one event): a row at
        // seq 7 carrying 1 is one record behind and is caught, though the
        // node's previous event had applied 1; the row at seq 3 carrying 1
        // was journaled before version 2 and is right.
        let mut rv = RowVersions::default();
        rv.group_seen.insert((1, 7), 1);
        let row = |first, v| constellation_meta::AuditRow {
            first,
            epoch: 0,
            gen: 7,
            idx: first,
            class: RowCommit::group(v, GroupOn::Delegate),
        };
        let at = |_gen: u64, first: u64| Some(if first >= 5 { 2 } else { 1 });
        rv.judge(1, &[row(3, 1), row(7, 1)], 0, &|_| 2, &|_| 2, &at);
        assert_eq!(rv.violations.len(), 1, "{:?}", rv.violations);
        assert!(rv.violations[0].contains("seq 7"), "{:?}", rv.violations);
        rv.judge(1, &[row(9, 2)], 0, &|_| 2, &|_| 2, &at);
        assert_eq!(rv.violations.len(), 1, "{:?}", rv.violations);
        assert_eq!(rv.violations.len(), 1, "{:?}", rv.violations);
    }

    /// Plan 46 M1.1 step 5 triage (long-delegated-backup seed 634): two rows
    /// of a generation new to the oracle, journaled in one event before the
    /// generation's first `DelegateNodeGroup` record was installed (later in that
    /// event: no recorded version at or below their position), both carry
    /// version 0. The first row seeds the generation's "previous event"
    /// entry with the version applied by the end of the event; the second
    /// is judged against the same previous event as the first, not that.
    #[test]
    fn rows_of_a_new_generation_in_one_event_share_its_previous_event() {
        use constellation_meta::{GroupOn, RowCommit};
        let mut rv = RowVersions::default();
        let row = |first, idx| constellation_meta::AuditRow {
            first,
            epoch: 0,
            gen: 7,
            idx,
            class: RowCommit::group(0, GroupOn::Delegate),
        };
        rv.judge(1, &[row(17, 1), row(18, 2)], 0, &|_| 1, &|_| 1, &|_, _| {
            None
        });
        assert!(rv.violations.is_empty(), "{:?}", rv.violations);
        // The record is in force from the next event on: a row stamped 0
        // two events later is one behind.
        rv.tick(1, 0, &|_| 1);
        rv.tick(1, 0, &|_| 1);
        rv.judge(1, &[row(19, 3)], 0, &|_| 1, &|_| 1, &|_, _| None);
        assert_eq!(rv.violations.len(), 1, "{:?}", rv.violations);
    }

    /// A root row journaled at epoch 0 carries the lease the node last held
    /// (`Core::root_config_version`; `long-delegated-late-answers` seed 1793
    /// under slow lease reads: a deposed holder drained its inbox at epoch 0
    /// and stamped the archive rows with its tenure's version 4, which the
    /// oracle's "epoch 0 is version 0" called a violation), 0 when it never
    /// held one; and a delegate's group row journaled before the generation's
    /// first `DelegateNodeGroup` record is version 0 by position (`Meta::
    /// deleg_group_at` is `Some(0)`; seed 1938 of `long-delegated-backup`).
    #[test]
    fn an_epoch_0_row_carries_the_last_held_lease() {
        use constellation_meta::{GroupOn, RowCommit};
        let row = |first, gen, class| constellation_meta::AuditRow {
            first,
            epoch: 0,
            gen,
            idx: first,
            class,
        };
        // The node last held a lease of version 4.
        let mut rv = RowVersions::default();
        rv.tick(1, 4, &|_| 0);
        let rows = [
            row(1, 0, RowCommit::group(4, GroupOn::Archive)),
            // Version 0 after a tenure: a placeholder, not the configuration.
            row(2, 0, RowCommit::group(0, GroupOn::Archive)),
            row(3, 0, RowCommit::group(3, GroupOn::Archive)),
        ];
        rv.judge(1, &rows, 4, &|_| 0, &|_| 0, &|_, _| None);
        let seqs: Vec<_> = rv
            .violations
            .iter()
            .map(|v| v.split("seq ").nth(1).unwrap().split(' ').next().unwrap())
            .collect();
        assert_eq!(seqs, ["2", "3"], "{:?}", rv.violations);
        // A node that never held a lease: version 0.
        let mut rv = RowVersions::default();
        rv.judge(
            2,
            &[row(1, 0, RowCommit::LONE)],
            0,
            &|_| 0,
            &|_| 0,
            &|_, _| None,
        );
        assert!(rv.violations.is_empty(), "{:?}", rv.violations);
        // A delegate row before the first record, judged after the record
        // was applied in the same event: version 0 by position.
        let mut rv = RowVersions::default();
        let at = |_gen: u64, first: u64| Some(if first >= 5 { 1 } else { 0 });
        let rows = [
            row(3, 7, RowCommit::group(0, GroupOn::Delegate)),
            row(6, 7, RowCommit::group(1, GroupOn::Delegate)),
            row(7, 7, RowCommit::group(0, GroupOn::Delegate)),
        ];
        rv.judge(3, &rows, 0, &|_| 1, &|_| 1, &at);
        assert_eq!(rv.violations.len(), 1, "{:?}", rv.violations);
        assert!(rv.violations[0].contains("seq 7"), "{:?}", rv.violations);
    }

    /// Plan 46 M1.4 step 3: an epoch hold's journal counts as the root's
    /// copy once a member's store holds the row (`Core::config_committed_jseq`
    /// counts by the member-acked seq): the delegate's own journal row, or a
    /// streamed copy of the hold's epoch through the row. The owner's
    /// journal alone does not count, and a lone root's does not either.
    #[test]
    fn i1_deleg_group_counts_a_hold_by_a_member_not_the_owners_journal() {
        let w = world();
        let r = rid(3, 1);
        let st = AnswererState {
            holds_gens: vec![1],
            ..Default::default()
        };
        let txs = root_appended_row(&w);
        w.lease(1, 1, &[]);
        w.o.appended
            .lock()
            .unwrap()
            .insert((1, 1), (1, vec![], false));
        let j = w.judge(2, &st, r);
        assert_eq!(j.class, None, "{}", j.detail);
        assert!(j.detail.contains("lone root's"), "{}", j.detail);
        // Appended in a hold: the delegate that is a member holds its own
        // row (owner + member: two copies); one that is no member of the
        // hold's epoch does not.
        w.o.appended
            .lock()
            .unwrap()
            .insert((1, 1), (1, vec![], true));
        w.o.note_hold_members(1, &[1, 3]);
        let j = w.judge(2, &st, r);
        assert_eq!(j.class, None, "a non-member delegate: {}", j.detail);
        w.o.note_hold_members(1, &[2]);
        let j = w.judge(2, &st, r);
        assert_eq!(j.class, Some(Judged::Group), "{}", j.detail);
        assert!(j.detail.contains("own journal"), "{}", j.detail);
        w.o.hold_members.lock().unwrap().clear();
        // The owner's journal alone is no member's copy, a streamed copy of
        // another epoch is none either, one of the hold's epoch through the
        // row is.
        let t = txs.iter().find(|t| t.origin == (1, 1)).expect("row");
        assert_eq!(hold_member_streamed(&w.o, Some(1), &[1], t.last), None);
        w.metas[&3]
            .install_streamed(9, 1, t.first, t.last, &t.records)
            .unwrap();
        w.o.note_streamed_to(3, &w.metas[&3], 9);
        assert_eq!(hold_member_streamed(&w.o, Some(1), &[1], t.last), None);
        w.metas[&3]
            .install_streamed(1, 1, t.first, t.last, &t.records)
            .unwrap();
        w.o.note_streamed_to(3, &w.metas[&3], 9);
        // A subscriber of the owner's stream that is no member of the hold
        // is not a copy of the group.
        assert_eq!(hold_member_streamed(&w.o, Some(1), &[1], t.last), None);
        w.o.note_hold_members(1, &[1, 3]);
        assert_eq!(hold_member_streamed(&w.o, Some(1), &[1], t.last), Some(3));
        assert_eq!(hold_member_streamed(&w.o, Some(3), &[1], t.last), None);
        // A hold that began after the append counts as well.
        w.o.appended
            .lock()
            .unwrap()
            .insert((1, 1), (1, vec![], false));
        w.o.epoch_holds.lock().unwrap().insert(1);
        let j = w.judge(2, &st, r);
        assert_eq!(j.class, Some(Judged::Group), "{}", j.detail);
    }

    /// `locks-blips-tight-delegated` seed 1175: the hold's owner answers its
    /// own node's client for the row of a delegate that is a member of the
    /// hold. The member's `StreamAheadAck` counts the row in its own journal
    /// (the delivered-back batch installs no streamed speculation), so that
    /// copy is the group's second one for the owner's answer too; a delegate
    /// that is no member of the hold's epoch is not.
    #[test]
    fn i1_deleg_group_counts_a_member_delegate_for_the_owner_answer() {
        let w = world();
        let r = rid(3, 1);
        let st = AnswererState::default();
        root_appended_row(&w);
        w.lease(1, 1, &[]);
        w.o.appended
            .lock()
            .unwrap()
            .insert((1, 1), (1, vec![], true));
        w.o.note_hold_members(1, &[1, 3]);
        let j = w.judge(1, &st, r);
        assert_eq!(j.class, None, "a non-member delegate: {}", j.detail);
        w.o.note_hold_members(1, &[2]);
        let j = w.judge(1, &st, r);
        assert_eq!(j.class, Some(Judged::Group), "{}", j.detail);
        assert!(j.detail.contains("own journal"), "{}", j.detail);
    }

    #[test]
    fn i1_deleg_group_needs_the_root_append_when_no_backup() {
        let w = world();
        let r = rid(3, 1);
        // Node 2 is the delegate of generation 1: its own journal row (1, 1).
        let m = &w.metas[&2];
        let ino = m.allocate_ino(ROOT_INO).unwrap();
        let op = MutateOp::Create {
            parent: ROOT_INO,
            name: "x".into(),
            ino,
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        let (records, idx) = m
            .delegate_execute(
                &op,
                Some(r),
                1,
                Position::ZERO,
                &constellation_meta::locks::LockTag::NONE,
                Now::same(0),
            )
            .unwrap();
        assert_eq!(idx, 1);
        w.lease(1, 1, &[]);
        let st = AnswererState {
            holds_gens: vec![1],
            ..Default::default()
        };
        let j = w.judge(2, &st, r);
        assert_eq!(j.tx.as_ref().map(|t| t.origin), Some((1, 1)));
        assert_eq!(j.class, None, "{}", j.detail);
        assert_eq!(j.expected, Expected::Class(Judged::Group));
        // The root appends the row (origin (1, 1)) to its journal. A lone
        // root's journal is no second copy (plan 46 M1.1): with no backup
        // listed only the archive commits the root's copy.
        w.metas[&1]
            .apply_delegate_tx(&records, Some(r), 1, 1, Position::ZERO)
            .unwrap();
        w.o.appended
            .lock()
            .unwrap()
            .insert((1, 1), (1, vec![], false));
        let j = w.judge(2, &st, r);
        assert_eq!(j.class, None, "{}", j.detail);
        assert!(j.detail.contains("no backup"), "{}", j.detail);
        // With a recorded backup it is the backup's tail that must hold it.
        let st = AnswererState {
            holds_gens: vec![1],
            deleg_groups: vec![(1, vec![3])],
            ..Default::default()
        };
        let j = w.judge(2, &st, r);
        assert_eq!(j.class, None, "{}", j.detail);
        let dtx = DelegateTx {
            idx: 1,
            rid: Some(r),
            records,
            deps: Position::ZERO,
        };
        w.metas[&3].deleg_backup_append(1, 0, &[dtx]).unwrap();
        let j = w.judge(2, &st, r);
        assert_eq!(j.class, Some(Judged::Group), "{}", j.detail);
    }

    /// Plan 43 C2 (§7.1 item 3): the delegate's group is the record its own
    /// table holds, not the backup the delegate appends to. A backup that
    /// holds the row but is in no applied record is not the group: the
    /// root's journal must (D4: a configuration counts once its master has
    /// it durably). Once the delegate's table records the backup, the
    /// backup's tail is the check.
    #[test]
    fn i1_deleg_group_reads_the_record_not_the_append_target() {
        let w = world();
        let r = rid(3, 1);
        let m = &w.metas[&2];
        let ino = m.allocate_ino(ROOT_INO).unwrap();
        let op = MutateOp::Create {
            parent: ROOT_INO,
            name: "x".into(),
            ino,
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        let (records, _) = m
            .delegate_execute(
                &op,
                Some(r),
                1,
                Position::ZERO,
                &constellation_meta::locks::LockTag::NONE,
                Now::same(0),
            )
            .unwrap();
        w.lease(1, 1, &[]);
        // Node 3 holds the row (the delegate appended to it) ...
        let dtx = DelegateTx {
            idx: 1,
            rid: Some(r),
            records,
            deps: Position::ZERO,
        };
        w.metas[&3].deleg_backup_append(1, 0, &[dtx]).unwrap();
        // ... but the delegate's table records no group: not committed.
        let st = AnswererState {
            holds_gens: vec![1],
            deleg_groups: recorded_groups(&w.metas[&2], [1].into_iter()),
            ..Default::default()
        };
        assert_eq!(st.deleg_groups, vec![(1, vec![])]);
        let j = w.judge(2, &st, r);
        assert_eq!(j.class, None, "{}", j.detail);
        // The record reaches the delegate's table: the backup is the group.
        w.metas[&2]
            .apply_segment(
                2,
                1,
                &[LogRecord::DelegateNodeGroup {
                    node: 3,
                    gen: 1,
                    version: 1,
                    backups: vec![3],
                }],
                &Default::default(),
            )
            .unwrap();
        let st = AnswererState {
            holds_gens: vec![1],
            deleg_groups: recorded_groups(&w.metas[&2], [1].into_iter()),
            ..Default::default()
        };
        assert_eq!(st.deleg_groups, vec![(1, vec![3])]);
        let j = w.judge(2, &st, r);
        assert_eq!(j.class, Some(Judged::Group), "{}", j.detail);
    }

    /// ADR-50: a `Singleton` answer is judged against what the answerer's
    /// core was told of its peers (the oracle's own copy of the install
    /// rule), not against the links or the RTT budget: a row journaled after
    /// the core was told of a peer, near or far, linked or not, is no
    /// singleton's.
    #[test]
    fn i1_lone_needs_an_empty_group_and_no_peer_told() {
        let w = world();
        let told = |seq: u64, nodes: &[u64], complete: bool, tip: u64| {
            w.o.note_told(
                1,
                1,
                &Event::Roster {
                    seq,
                    write_eligible: nodes.to_vec(),
                    read_only: Vec::new(),
                    replaced: Vec::new(),
                    complete,
                    lapses: 0,
                    issued: constellation_authority::WaitMs(0),
                },
                0,
                tip,
            )
        };
        let own = rid(1, 1);
        let a = w.create(1, own, "a");
        w.lease(1, 1, &[]);
        let st = holder_state(1);
        told(1, &[1], true, a.last);
        // Its own client, a group of itself, nobody told of: Lone.
        let j = w.judge(1, &st, own);
        assert_eq!(j.class, Some(Judged::Singleton), "{}", j.detail);
        // Another node's client is not answered Lone.
        let remote = rid(3, 1);
        w.create(1, remote, "b");
        let j = w.judge(1, &st, remote);
        assert_eq!(j.class, None, "{}", j.detail);
        assert_eq!(j.expected, Expected::Class(Judged::Archive));
        // The core is told of a peer at the tip of row `a`: `a` was journaled
        // before and stays a singleton's; a row after it is not, however far
        // the peer is and whether or not it is linked at all.
        told(2, &[1, 2], true, a.last);
        assert_eq!(w.judge(1, &st, own).class, Some(Judged::Singleton));
        let own2 = rid(1, 2);
        w.create(1, own2, "c");
        let j = w.judge(1, &st, own2);
        assert_eq!(j.class, None, "{}", j.detail);
        assert!(j.detail.contains("told of peer 2"), "{}", j.detail);
        // A peer that left (a newer complete read) makes it a singleton again.
        told(3, &[1], true, a.last + 5);
        assert_eq!(w.judge(1, &st, own2).class, Some(Judged::Singleton));
        // A listed backup (even one nobody can reach) makes it a group of two.
        let w2 = world();
        w2.create(1, own, "a");
        w2.lease(1, 1, &[2]);
        let j = w2.judge(1, &st, own);
        assert_eq!(j.class, None, "{}", j.detail);
        assert!(j.detail.contains("listed backup 2"), "{}", j.detail);
    }

    /// The oracle's copy of the install rule against the cases of
    /// `core/roster.rs`'s unit tests (same inputs, same answers).
    #[test]
    fn told_table() {
        // (steps, expected peer of node 1 after them)
        enum S {
            Read(u64, &'static [u64], bool, i64),
            Hear(u64, i64),
            ReadOnly(u64, &'static [u64], &'static [u64], i64),
        }
        use S::*;
        let cases: Vec<(&str, Vec<S>, Option<u64>)> = vec![
            ("nothing told", vec![], None),
            ("alone", vec![Read(2, &[1], true, 2)], None),
            ("a peer listed", vec![Read(2, &[1, 2], true, 2)], Some(2)),
            (
                "an older read is stale",
                vec![Read(10, &[1, 2, 3], true, 10), Read(9, &[1], true, 9)],
                Some(2),
            ),
            (
                "the same read twice",
                vec![Read(10, &[1], true, 10), Read(10, &[1, 2], true, 10)],
                None,
            ),
            (
                "an incomplete read only adds",
                vec![Read(2, &[1, 2], true, 2), Read(3, &[1, 3], false, 3)],
                Some(2),
            ),
            (
                "a complete read newer than it replaces",
                vec![
                    Read(2, &[1, 2], true, 2),
                    Read(3, &[1, 3], false, 3),
                    Read(5, &[1], true, 5),
                ],
                None,
            ),
            (
                "a node heard from",
                vec![Read(2, &[1], true, 2), Hear(7, 20)],
                Some(7),
            ),
            (
                "a read issued before its message does not drop it",
                vec![Hear(7, 20), Read(1, &[1], true, 1)],
                Some(7),
            ),
            (
                "a read issued after its message drops it",
                vec![Hear(7, 20), Read(22, &[1], true, 22)],
                None,
            ),
            (
                "a read-only node is no evidence",
                vec![ReadOnly(2, &[1], &[5], 2), Hear(5, 30)],
                None,
            ),
        ];
        for (what, steps, want) in cases {
            let mut t = Told::default();
            for s in steps {
                match s {
                    Read(seq, nodes, complete, issued) => t.read(seq, nodes, &[], complete, issued),
                    Hear(n, at) => t.hear(n, at),
                    ReadOnly(seq, nodes, ro, issued) => t.read(seq, nodes, ro, true, issued),
                }
            }
            assert_eq!(t.peer(1), want, "{what}");
        }
    }

    #[test]
    fn i1_non_stealable_is_a_designee_or_an_epoch_hold() {
        let w = world();
        let r = rid(3, 1);
        w.create(1, r, "a");
        w.lease(2, 3, &[]);
        let hold = AnswererState {
            epoch: Some(3),
            epoch_held: true,
            ..Default::default()
        };
        let j = w.judge(1, &hold, r);
        assert_eq!(j.class, Some(Judged::Final), "{}", j.detail);
    }

    /// A claimed number that a drop took out is excused only in a run at rest, and only if all of
    /// its changes are listed. Fails before: one of two was enough, and a run that ended not at
    /// rest was not judged.
    #[test]
    fn a_dropped_number_is_excused_only_at_rest_and_if_all_its_changes_are_listed() {
        let (a, b) = (rid(1, 1), rid(2, 1));
        let drop = |at: (u64, u64), rid| LogRecord::DropHeld {
            ino: 5,
            chunks: Vec::new(),
            rolled_back: vec![(at, rid)],
            fills: Vec::new(),
            queued: Vec::new(),
        };
        let judge = |records: Vec<LogRecord>, numbers: &[(u64, u64)], listed: Option<&[Rid]>| {
            let mut s = seg(1, &[]);
            s.records = records;
            let numbers = numbers.iter().copied().collect();
            let listed = listed.map(|of| of.iter().copied().collect::<HashSet<_>>());
            claim_drops_verdict(&log_with(s, &[]), &numbers, listed.as_ref()).is_ok()
        };
        let one = [(1, 7)];
        let two = || vec![drop((1, 7), Some(a)), drop((1, 7), Some(b))];
        assert!(judge(two(), &one, Some(&[a, b])));
        assert!(!judge(two(), &one, Some(&[a])));
        assert!(!judge(two(), &one, Some(&[b])));
        assert!(!judge(two(), &one, None), "not at rest");
        assert!(judge(two(), &[], None), "nothing was passed over");
        let unknown = vec![drop((1, 7), Some(a)), drop((1, 7), None)];
        assert!(!judge(unknown, &one, Some(&[a])), "one without a request");
        assert!(
            !judge(vec![drop((1, 8), Some(a))], &one, Some(&[a])),
            "another number"
        );
        assert!(!judge(Vec::new(), &one, Some(&[a])), "no drop");
        let next = vec![drop((1, 7), Some(a)), drop((1, 8), Some(b))];
        assert!(
            !judge(next, &[(1, 7), (1, 8)], Some(&[a])),
            "the second number"
        );
    }

    /// A log with one applied segment whose completion of `r` is at record
    /// `i`, for the verbatim and late-landing checks.
    fn log_with(seg: Segment, completed: &[(Rid, (u64, usize))]) -> super::super::check::Oracle {
        let mut unfenced = BTreeMap::new();
        unfenced.insert(1, Arc::new(seg));
        super::super::check::Oracle {
            head: 1,
            final_dump: Vec::new(),
            at: BTreeMap::new(),
            completed: completed.iter().map(|(r, _)| (*r, 1)).collect(),
            completed_at: completed.iter().copied().collect(),
            refused_at: HashMap::new(),
            segments: 1,
            fenced: 0,
            unfenced,
            describe: Vec::new(),
        }
    }

    /// The operator's `abandon-group` gives up the rows only the dead group
    /// held: an OK answered under a group class whose rid the log never
    /// completed is exempt from I2 (c) exactly when it is in the
    /// operator-lost set (counted, not silently dropped); the same lost row
    /// outside the set still fails.
    #[test]
    fn i2c_exempts_exactly_the_operator_lost_rids() {
        let (r, other) = (rid(1, 1), rid(1, 2));
        let tx = |first: u64| TxRef {
            node: 1,
            first,
            last: first,
            origin: (0, 0),
            epoch: 1,
            records: vec![LogRecord::Completed { rid: r }],
        };
        let judged = |first: u64| {
            Some(Judgement {
                class: Some(Judged::Group),
                expected: Expected::Class(Judged::Group),
                tx: Some(tx(first)),
                detail: String::new(),
                mismatch: None,
            })
        };
        let acks = vec![
            AckEntry {
                judged: judged(5),
                ..ack(2, r, 5, OutcomeKind::Ok, true)
            },
            AckEntry {
                judged: judged(6),
                ..ack(2, other, 5, OutcomeKind::Ok, true)
            },
        ];
        let run = |lost: &BTreeSet<Rid>| {
            let o = Oracles::new(Bucket::new(1, (0, 0)));
            *o.acks.lock().unwrap() = acks.clone();
            let log = log_with(seg(1, &[]), &[]);
            end_of_run(
                &o,
                &log,
                &[],
                &HashMap::new(),
                &BTreeMap::new(),
                lost,
                &BTreeSet::new(),
                &BTreeMap::new(),
                true,
            )
        };
        // Neither is in the set: both are absent.
        let f = run(&BTreeSet::new());
        assert_eq!(f.i2c.len(), 2, "{:?}", f.i2c);
        assert_eq!(f.i2c_operator_lost, 0);
        // Only `r` was given up: `other` (a lost row the operator did not
        // abandon) still fails.
        let f = run(&BTreeSet::from([r]));
        assert_eq!(f.i2c.len(), 1, "{:?}", f.i2c);
        assert!(f.i2c[0].contains(&format!("{other:?}")), "{:?}", f.i2c);
        assert_eq!(f.i2c_operator_lost, 1);
        // The unlogged-delegate-row set: the holder's own row `(0, 0)` and a
        // completed delegate row are not in it.
        let mut acks = acks;
        for a in &mut acks {
            a.judged.as_mut().unwrap().tx.as_mut().unwrap().origin =
                if a.rid == r { (2, 7) } else { (0, 0) };
        }
        let o = Oracles::new(Bucket::new(1, (0, 0)));
        *o.acks.lock().unwrap() = acks;
        let lost = unlogged_delegate_rows(&o, &log_with(seg(1, &[]), &[]));
        assert_eq!(lost, BTreeSet::from([r]));
        let lost = unlogged_delegate_rows(&o, &log_with(seg(1, &[]), &[(r, (1, 0))]));
        assert!(lost.is_empty(), "{lost:?}");
    }

    /// An answer of rid `r` judged `class` for the row `(g, idx)`.
    fn row_ack(r: Rid, kind: OutcomeKind, class: Judged, g: u64, idx: u64) -> AckEntry {
        AckEntry {
            judged: Some(Judgement {
                class: Some(class),
                expected: Expected::Class(class),
                tx: Some(TxRef {
                    node: 1,
                    first: idx,
                    last: idx,
                    origin: (g, idx),
                    epoch: 1,
                    records: Vec::new(),
                }),
                detail: String::new(),
                mismatch: None,
            }),
            ..ack(1, r, idx, kind, false)
        }
    }

    /// ADR-55 D3, an abandon's refusals (aligned with `ack_given_up`): the
    /// excuse of a refusal on the root's own stream holds exactly when every
    /// condition does; each twin breaks one and keeps counting.
    #[test]
    fn own_observed_operator_cost_needs_every_condition() {
        use super::super::cut::StreamCuts;
        const G: u64 = 9;
        let (obs, op) = (rid(1, 2), rid(1, 1));
        let cuts = StreamCuts {
            cut: BTreeMap::from([(G, 3), (G + 1, 3)]),
            abandoned: BTreeSet::from([G]),
        };
        let lost = BTreeSet::from([op]);
        let acks = |op_g: u64, op_idx: u64, obs_g: u64, obs_idx: u64| {
            vec![
                row_ack(op, OutcomeKind::Ok, Judged::Final, op_g, op_idx),
                row_ack(obs, OutcomeKind::Exists, Judged::Final, obs_g, obs_idx),
            ]
        };
        let excused = |a: &[AckEntry], c: &StreamCuts, l: &BTreeSet<Rid>| {
            own_observed_operator_cost(a, c, l, &obs, &op)
        };
        // Positive: same generation, abandoned, both rows past the cut, the
        // explaining op lower and operator-lost.
        assert!(excused(&acks(G, 4, G, 5), &cuts, &lost));
        // Different generation for the explaining op.
        assert!(!excused(&acks(G + 1, 4, G, 5), &cuts, &lost));
        // The observer's row at the cut, not past it.
        assert!(!excused(&acks(G, 2, G, 3), &cuts, &lost));
        // The generation not abandoned.
        let kept = StreamCuts {
            abandoned: BTreeSet::new(),
            ..cuts.clone()
        };
        assert!(!excused(&acks(G, 4, G, 5), &kept, &lost));
        // The explaining op not operator-lost.
        assert!(!excused(&acks(G, 4, G, 5), &cuts, &BTreeSet::new()));
        // The explaining op at a higher (or the same) index than the observer.
        assert!(!excused(&acks(G, 6, G, 5), &cuts, &lost));
        assert!(!excused(&acks(G, 5, G, 5), &cuts, &lost));
        // A non-Final observer answer is not the holder's own disk.
        let mut weak = acks(G, 4, G, 5);
        weak[1] = row_ack(obs, OutcomeKind::Exists, Judged::Group, G, 5);
        assert!(!excused(&weak, &cuts, &lost));
        // No answer of the observer or explainer: nothing to excuse.
        assert!(!excused(&[], &cuts, &lost));
        // Two Final answers of the observer, one of them at the cut.
        let mut two_seen = acks(G, 4, G, 5);
        two_seen.push(row_ack(obs, OutcomeKind::Exists, Judged::Final, G, 3));
        assert!(!excused(&two_seen, &cuts, &lost));
        // The same, with the explainer below both rows: only the observer's
        // row at the cut keeps it counting (every Final answer must be past it).
        let mut at_cut = acks(G, 2, G, 5);
        at_cut.push(row_ack(obs, OutcomeKind::Exists, Judged::Final, G, 3));
        assert!(!excused(&at_cut, &cuts, &lost));
        assert!(excused(&acks(G, 2, G, 5), &cuts, &lost));
        // Two Final OK answers of the explainer, one of another generation.
        let mut two_said = acks(G, 4, G, 5);
        two_said.push(row_ack(op, OutcomeKind::Ok, Judged::Final, G + 1, 4));
        assert!(!excused(&two_said, &cuts, &lost));
        // A refusal of the explainer is no OK answer: it cannot be the cost.
        let mut refused = acks(G, 4, G, 5);
        refused[0] = row_ack(op, OutcomeKind::Exists, Judged::Final, G, 4);
        assert!(!excused(&refused, &cuts, &lost));
    }

    /// Plan 46 M1.3, maintainer decision 2026-11-15: an op the abandon gave
    /// up that a dead requester's inbox then ran by rid as a new row of the
    /// root is counted in `i2c_abandon_rerun`, not as I2 (c). Each negative
    /// control keeps counting.
    #[test]
    fn i2c_abandon_rerun_is_exempt_only_when_every_condition_holds() {
        const G: u64 = 4_294_967_297;
        const CUT: u64 = 20;
        let r = rid(3, 1);
        struct Case {
            idx: u64,
            confirmed: bool,
            /// The completing segment's seq (the abandon's is 5).
            done_seq: u64,
            origins: Vec<(u64, u64)>,
            returned: bool,
            /// A second Group answer of the rid under this other origin.
            second: Option<(u64, u64)>,
        }
        let ok = || Case {
            idx: CUT + 1,
            confirmed: true,
            done_seq: 7,
            origins: vec![(0, 0)],
            returned: false,
            second: None,
        };
        // (exempt rerun count, i2c count)
        let run = |c: Case| {
            let tx = TxRef {
                node: 1,
                first: 9,
                last: 9,
                origin: (G, c.idx),
                epoch: 1,
                records: vec![LogRecord::Completed { rid: r }],
            };
            let o = Oracles::new(Bucket::new(1, (0, 0)));
            let answer = |tx: TxRef, tick: u64| AckEntry {
                judged: Some(Judgement {
                    class: Some(Judged::Group),
                    expected: Expected::Class(Judged::Group),
                    tx: Some(tx),
                    detail: String::new(),
                    mismatch: None,
                }),
                ..ack(2, r, tick, OutcomeKind::Ok, true)
            };
            let mut acks = vec![answer(tx.clone(), 5)];
            if let Some(origin) = c.second {
                acks.push(answer(TxRef { origin, ..tx }, 6));
            }
            *o.acks.lock().unwrap() = acks;
            let mut log = log_with(seg(1, &[]), &[(r, (c.done_seq, 0))]);
            log.unfenced.clear();
            log.unfenced.insert(
                5,
                Arc::new(Segment {
                    records: vec![
                        LogRecord::DelegateNodeEnded {
                            node: 2,
                            gen: G,
                            through: CUT,
                        },
                        LogRecord::GroupAbandoned {
                            epoch: 1,
                            gen: G,
                            through_known: CUT,
                        },
                    ],
                    origins: vec![(0, 0)],
                    ..seg(1, &[])
                }),
            );
            log.unfenced.insert(
                c.done_seq,
                Arc::new(Segment {
                    origins: c.origins.clone(),
                    ..seg(1, &[r])
                }),
            );
            let cuts = super::super::cut::StreamCuts::of_log(&log);
            let confirmed = if c.confirmed {
                BTreeSet::from([G])
            } else {
                BTreeSet::new()
            };
            let returned = if c.returned {
                BTreeSet::from([r])
            } else {
                BTreeSet::new()
            };
            let rerun = abandon_rerun_rids(&o, &log, &cuts, &confirmed, &returned);
            let f = end_of_run(
                &o,
                &log,
                &[],
                &HashMap::new(),
                &BTreeMap::new(),
                &BTreeSet::new(),
                &rerun,
                &BTreeMap::new(),
                true,
            );
            (f.i2c_abandon_rerun, f.i2c.len())
        };
        assert_eq!(run(ok()), (1, 0));
        assert_eq!(run(Case { idx: CUT, ..ok() }), (0, 1), "idx <= cut");
        assert_eq!(
            run(Case {
                confirmed: false,
                ..ok()
            }),
            (0, 1),
            "group not confirmed gone"
        );
        assert_eq!(
            run(Case {
                done_seq: 3,
                ..ok()
            }),
            (0, 1),
            "completion before the abandon"
        );
        assert_eq!(
            run(Case {
                origins: vec![(0, 0), (G + 1, 3)],
                ..ok()
            }),
            (0, 1),
            "delegate origin"
        );
        assert_eq!(
            run(Case {
                returned: true,
                ..ok()
            }),
            (0, 1),
            "returned to a client"
        );
        assert_eq!(
            run(Case {
                origins: vec![],
                ..ok()
            }),
            (0, 1),
            "no origins"
        );
        // A second Group answer of the same rid under another origin (here
        // a row at the cut) is not exempt: only the abandoned row's is.
        assert_eq!(
            run(Case {
                second: Some((G, CUT)),
                ..ok()
            }),
            (1, 1),
            "second origin"
        );
    }

    #[test]
    fn i2c_an_adopted_tail_is_not_verbatim() {
        let r = rid(1, 1);
        let rec = vec![LogRecord::Completed { rid: r }];
        let committed = TxRef {
            node: 1,
            first: 5,
            last: 5,
            origin: (0, 0),
            epoch: 1,
            records: rec.clone(),
        };
        let shipped = |epoch: u64, node: u64, rows: Vec<u64>| Segment {
            node,
            epoch,
            records: rec.clone(),
            through: 5,
            rows,
            origins: vec![(0, 0)],
        };
        let log = log_with(shipped(1, 1, vec![5]), &[(r, (1, 0))]);
        assert_eq!(not_verbatim(&log, r, &committed, true), None);
        // The successor re-journaled it under its own epoch (and jseq).
        let log = log_with(shipped(2, 2, vec![1]), &[(r, (1, 0))]);
        let why = not_verbatim(&log, r, &committed, true).expect("not verbatim");
        assert!(why.contains("not under the identity"), "{why}");
        // Never completed while the run converged: absent.
        let log = log_with(shipped(1, 1, vec![5]), &[]);
        assert!(not_verbatim(&log, r, &committed, true)
            .unwrap()
            .contains("absent"));
        assert_eq!(not_verbatim(&log, r, &committed, false), None);
        // A delegate's row is verbatim by its origin.
        let deleg = TxRef {
            origin: (2, 7),
            ..committed.clone()
        };
        let mut s = shipped(1, 1, vec![5]);
        s.origins = vec![(2, 7)];
        let log = log_with(s, &[(r, (1, 0))]);
        assert_eq!(not_verbatim(&log, r, &deleg, true), None);
        let mut s = shipped(1, 1, vec![5]);
        s.origins = vec![(2, 8)];
        let log = log_with(s, &[(r, (1, 0))]);
        assert!(not_verbatim(&log, r, &deleg, true).is_some());
    }

    #[test]
    fn i4_an_in_doubt_rid_landing_after_a_later_op_is_late() {
        let (r1, r2) = (rid(1, 1), rid(1, 2));
        let in_doubt = [(1u64, r1, 0u64, 10u64), (1, r1, 0, 30)];
        let invokes = [(r1, 5u64), (r2, 11)];
        // r1 (answered in doubt at tick 10) lands at (5, 0); r2, invoked
        // afterwards by the same node, landed first at (3, 0): late.
        let log = log_with(seg(1, &[]), &[(r1, (5, 0)), (r2, (3, 0))]);
        let (n, why) = super::super::check::no_late_landing(
            &in_doubt,
            &invokes,
            &[],
            &BTreeMap::new(),
            &log,
            &|_, _| false,
        );
        assert_eq!(n, 1, "{why:?}");
        assert!(
            why[0].contains("I4 unacked_fails_never_lands_late"),
            "{why:?}"
        );
        // The same, r1 rolled back by `repair drop-held` and replayed by
        // the operator: it lands when the operator acts; exempt.
        let log = log_with(seg(1, &[]), &[(r1, (5, 0)), (r2, (3, 0))]);
        let dropped = BTreeMap::from([(r1, 2)]);
        assert_eq!(
            super::super::check::no_late_landing(
                &in_doubt,
                &invokes,
                &[],
                &dropped,
                &log,
                &|_, _| false
            )
            .0,
            0
        );
        // Completed at or before the log head when the drop ran, it is the
        // protocol's (a successor completing it from the tail): judged.
        let dropped = BTreeMap::from([(r1, 5)]);
        assert_eq!(
            super::super::check::no_late_landing(
                &in_doubt,
                &invokes,
                &[],
                &dropped,
                &log,
                &|_, _| false
            )
            .0,
            1
        );
        // r1 landing before the later op is clean.
        let log = log_with(seg(1, &[]), &[(r1, (2, 0)), (r2, (3, 0))]);
        assert_eq!(
            super::super::check::no_late_landing(
                &in_doubt,
                &invokes,
                &[],
                &BTreeMap::new(),
                &log,
                &|_, _| false
            )
            .0,
            0
        );
        // An op another node invoked is not this node's client's.
        let invokes = [(r1, 5u64), (rid(2, 1), 11)];
        let log = log_with(seg(1, &[]), &[(r1, (5, 0)), (rid(2, 1), (3, 0))]);
        assert_eq!(
            super::super::check::no_late_landing(
                &in_doubt,
                &invokes,
                &[],
                &BTreeMap::new(),
                &log,
                &|_, _| false
            )
            .0,
            0
        );
    }

    /// An op that ran once, before its client heard the `EIO` (tick 10).
    fn ran_once() -> EioWatch {
        EioWatch {
            node: 1,
            tick: 10,
            at_ms: 0,
            held_at_eio: true,
            ran: None,
            behind_copy: None,
            holders: BTreeMap::new(),
            on: true,
        }
    }

    fn rec_create(parent: u64, name: &str, ino: u64) -> LogRecord {
        LogRecord::Create {
            parent,
            name: name.into(),
            ino,
            mode: 0,
            uid: 0,
            gid: 0,
            time_ns: 0,
        }
    }

    fn rec_mkdir(parent: u64, name: &str, ino: u64) -> LogRecord {
        LogRecord::Mkdir {
            parent,
            name: name.into(),
            ino,
            mode: 0,
            uid: 0,
            gid: 0,
            time_ns: 0,
        }
    }

    fn rec_unlink(parent: u64, name: &str) -> LogRecord {
        LogRecord::Unlink {
            parent,
            name: name.into(),
            time_ns: 0,
        }
    }

    fn rec_rename(parent: u64, name: &str, new_parent: u64, new_name: &str) -> LogRecord {
        LogRecord::Rename {
            parent,
            name: name.into(),
            new_parent,
            new_name: new_name.into(),
            time_ns: 0,
        }
    }

    fn rec_write(ino: u64) -> LogRecord {
        LogRecord::SetXattr {
            ino,
            name: "x".into(),
            value: Vec::new(),
            time_ns: 0,
        }
    }

    /// The op in doubt (`doubted`) ran before its answer and lands behind a
    /// later op of its node (`later`), after `before`: is it late?
    fn late_behind(
        before: &[LogRecord],
        later: &[LogRecord],
        doubted: &[LogRecord],
        w: EioWatch,
    ) -> bool {
        let (r0, r1, r2) = (rid(9, 1), rid(1, 1), rid(1, 2));
        let mut records = Vec::new();
        let mut at = Vec::new();
        for (r, ops) in [(r0, before), (r2, later), (r1, doubted)] {
            records.extend_from_slice(ops);
            at.push((r, (1u64, records.len())));
            records.push(LogRecord::Completed { rid: r });
        }
        let log = log_with(
            Segment {
                records,
                ..seg(1, &[])
            },
            &at,
        );
        let watch = BTreeMap::from([(r1, w)]);
        let keys = super::super::check::LandedKeys::of(&log);
        super::super::check::no_late_landing(
            &[(1, r1, 0, 10)],
            &[(r1, 5), (r2, 11)],
            &[],
            &BTreeMap::new(),
            &log,
            &|r, r2| keys.may_overtake(&watch, r, r2),
        )
        .0 == 1
    }

    /// An op in doubt that ran once, before its answer, may land behind a
    /// later op it shares nothing with; behind one on the same name, the same
    /// inode or a directory above it that either changes it is late, and so
    /// is one that ran again, that nobody saw run, or whose keys the log does
    /// not give.
    #[test]
    fn i4_only_an_op_that_shares_nothing_may_overtake_one_in_doubt() {
        // /f 10, /g 11, /d 20, /d/e 21, /d/e/h 22, /k 23 (empty directory).
        let before = [
            rec_create(1, "f", 10),
            rec_create(1, "g", 11),
            rec_mkdir(1, "d", 20),
            rec_mkdir(20, "e", 21),
            rec_create(21, "h", 22),
            rec_mkdir(1, "k", 23),
        ];
        let late = |later: &[LogRecord], doubted: &[LogRecord]| {
            late_behind(&before, later, doubted, ran_once())
        };

        // Nothing shared: seed 1066's pair (a rename, a write of another file).
        assert!(!late(&[rec_write(11)], &[rec_rename(1, "f", 1, "f0")]));
        assert!(!late(
            &[rec_create(1, "new", 30)],
            &[rec_rename(1, "f", 1, "f0")]
        ));
        assert!(!late(&[rec_unlink(21, "h")], &[rec_write(10)]));
        // The same name, the same inode.
        assert!(late(
            &[rec_create(1, "f0", 30)],
            &[rec_rename(1, "f", 1, "f0")]
        ));
        assert!(late(&[rec_write(10)], &[rec_rename(1, "f", 1, "f0")]));
        assert!(late(&[rec_write(11)], &[rec_unlink(1, "g")]));
        assert!(late(&[rec_unlink(1, "f")], &[rec_create(1, "f", 30)]));
        // A directory above it, moved or removed.
        assert!(late(&[rec_rename(1, "d", 1, "d2")], &[rec_write(22)]));
        assert!(late(&[rec_write(22)], &[rec_rename(1, "d", 1, "d2")]));
        assert!(late(
            &[rec_create(21, "n", 30)],
            &[rec_rename(1, "d", 1, "d2")]
        ));
        // Ran again, or nobody saw it run before the answer.
        let pair = (&[rec_write(11)][..], &[rec_rename(1, "f", 1, "f0")][..]);
        let ran = EioWatch {
            ran: Some((2, 12, 0)),
            ..ran_once()
        };
        assert!(late_behind(&before, pair.0, pair.1, ran));
        let copy = EioWatch {
            behind_copy: Some((2, 12, 0)),
            ..ran_once()
        };
        assert!(late_behind(&before, pair.0, pair.1, copy));
        let unseen = EioWatch {
            held_at_eio: false,
            ..ran_once()
        };
        assert!(late_behind(&before, pair.0, pair.1, unseen));
        // Keys the log does not give: no record, a record that names no key.
        assert!(late(&[], &[rec_rename(1, "f", 1, "f0")]));
        assert!(late(&[rec_write(11)], &[]));
        assert!(late(
            &[LogRecord::SetQuota {
                max_logical_bytes: None
            }],
            &[rec_write(10)]
        ));
        assert!(late(&[rec_write(11)], &[rec_unlink(1, "unknown")]));
    }

    /// An op whose keys the log does not give (here: a record that names no key is
    /// among its own) still moves and removes names. What lands after it is judged
    /// by the files that are there then, and is excused no more often for it.
    #[test]
    fn i4_an_op_of_unknown_keys_still_changes_the_names() {
        let link = |ino, name: &str| LogRecord::Link {
            ino,
            parent: 1,
            name: name.into(),
            time_ns: 0,
        };
        let late = |changes: &[LogRecord], later: LogRecord, doubted: LogRecord| {
            // /f and /f2 10, /g and /g2 11, /d 20, /d/h 22, /k 23 (an empty
            // directory). The second names keep the two files known.
            let mut before = vec![
                rec_create(1, "f", 10),
                rec_create(1, "g", 11),
                rec_mkdir(1, "d", 20),
                rec_create(20, "h", 22),
                rec_mkdir(1, "k", 23),
                link(10, "f2"),
                link(11, "g2"),
                LogRecord::Completed { rid: rid(9, 2) },
                LogRecord::SetQuota {
                    max_logical_bytes: None,
                },
            ];
            before.extend_from_slice(changes);
            late_behind(&before, &[later], &[doubted], ran_once())
        };
        let swap = [LogRecord::Exchange {
            parent: 1,
            name: "f".into(),
            new_parent: 1,
            new_name: "g".into(),
            time_ns: 0,
            ino: 10,
            new_ino: 11,
        }];

        // Shares an inode that only the unknown op put at the name.
        assert!(late(&swap, rec_write(11), rec_unlink(1, "f")));
        assert!(late(&swap, rec_unlink(1, "f"), rec_write(11)));
        assert!(late(&swap, rec_write(10), rec_unlink(1, "g")));
        // As replay does it: a second time changes nothing, nor does a swap with
        // a name that is gone, and what the names hold is what is swapped.
        let twice = [swap[0].clone(), swap[0].clone()];
        assert!(late(&twice, rec_write(11), rec_unlink(1, "f")));
        let one_gone = [rec_unlink(1, "f"), swap[0].clone()];
        assert!(!late(&one_gone, rec_write(10), rec_unlink(1, "g")));
        let other = [link(22, "h2"), rec_rename(20, "h", 1, "f"), swap[0].clone()];
        assert!(late(&other, rec_write(22), rec_unlink(1, "g")));
        let replaced = [rec_rename(1, "f", 1, "g")];
        assert!(late(&replaced, rec_write(10), rec_unlink(1, "g")));
        let linked = [rec_unlink(1, "f"), link(11, "f")];
        assert!(late(&linked, rec_write(11), rec_unlink(1, "f")));
        // Below a directory that only the unknown op put above it.
        let moved = [rec_rename(1, "d", 23, "d")];
        assert!(late(&moved, rec_rename(1, "k", 1, "k2"), rec_write(22)));
        assert!(late(&moved, rec_write(22), rec_rename(1, "k", 1, "k2")));
        // By a second name there, though the first is still known.
        let linked_below = [LogRecord::Link {
            ino: 22,
            parent: 23,
            name: "x".into(),
            time_ns: 0,
        }];
        assert!(late(
            &linked_below,
            rec_rename(1, "k", 1, "k2"),
            rec_write(22)
        ));
        // Below the directory a clone went to, by a cloned file with a second name.
        let node = |parent, name: &str, ino, kind| constellation_meta::CloneNode {
            parent,
            name: name.into(),
            ino,
            kind,
            mode: 0,
            uid: 0,
            gid: 0,
            size: 0,
            mtime_ns: 0,
            rdev: Default::default(),
            target: None,
            manifest: None,
            xattrs: Vec::new(),
        };
        let cloned = [
            LogRecord::Clone {
                source_path: "/d".into(),
                snapshot: "s".into(),
                root_hash: String::new(),
                nodes: vec![node(23, "c", 40, 1), node(40, "h", 41, 0)],
            },
            LogRecord::Completed { rid: rid(9, 3) },
            link(41, "l"),
        ];
        assert!(late(&cloned, rec_rename(1, "k", 1, "k2"), rec_write(41)));

        // What the unknown op made gives nobody an excuse.
        let made = [rec_create(1, "new", 30)];
        assert!(late(&made, rec_write(11), rec_write(30)));
        assert!(late(&made, rec_write(30), rec_write(11)));
        // Ops that it did not touch, and that share nothing, keep theirs.
        assert!(!late(&swap, rec_write(22), rec_unlink(1, "k")));
        assert!(!late(&moved, rec_write(10), rec_unlink(1, "g")));
    }

    /// The record of a `repair drop-held` between two ops is neither's: the op
    /// behind it is judged by its own keys (`flex-crash` seed 4130: an unlink
    /// held until the drop, a create of another file ahead of it). An op that
    /// shares something is late there as anywhere else.
    #[test]
    fn i4_the_record_of_a_drop_held_belongs_to_no_op() {
        use std::slice::from_ref;
        let drop = || LogRecord::DropHeld {
            ino: 12,
            chunks: Vec::new(),
            rolled_back: vec![((1, 58), Some(rid(2, 16)))],
            fills: Vec::new(),
            queued: Vec::new(),
        };
        // /f 10, /g 11, /lost 12, /d 20, /d/h 22.
        let before = [
            rec_create(1, "f", 10),
            rec_create(1, "g", 11),
            rec_create(1, "lost", 12),
            rec_mkdir(1, "d", 20),
            rec_create(20, "h", 22),
        ];
        let late = |later: &[LogRecord], doubted: &[LogRecord]| {
            late_behind(&before, later, doubted, ran_once())
        };
        let (new, gone) = (rec_create(1, "new", 30), rec_unlink(1, "f"));

        // Nothing shared, with the drop before the op in doubt, before the
        // later one, and before both.
        assert!(!late(from_ref(&new), &[drop(), gone.clone()]));
        assert!(!late(&[drop(), new.clone()], from_ref(&gone)));
        assert!(!late(&[drop(), new.clone()], &[drop(), gone.clone()]));

        // Really late: with the drop at any of these places, and without it.
        let shared = [
            (
                "the name",
                rec_create(1, "f0", 30),
                rec_rename(1, "f", 1, "f0"),
            ),
            (
                "the name given up",
                rec_create(1, "f", 30),
                rec_rename(1, "f", 1, "f0"),
            ),
            (
                "the name used again",
                rec_unlink(1, "f"),
                rec_create(1, "f", 31),
            ),
            ("the inode", rec_write(10), rec_rename(1, "f", 1, "f0")),
            ("the inode removed", rec_write(11), rec_unlink(1, "g")),
            (
                "a directory moved ahead",
                rec_rename(1, "d", 1, "d2"),
                rec_write(22),
            ),
            (
                "a directory moved behind",
                rec_write(22),
                rec_rename(1, "d", 1, "d2"),
            ),
            (
                "a file moved across",
                rec_write(10),
                rec_rename(1, "f", 20, "f"),
            ),
            (
                "a name in a moved directory",
                rec_create(20, "n", 30),
                rec_rename(1, "d", 1, "d2"),
            ),
            (
                "the file that lost data",
                rec_write(12),
                rec_unlink(1, "lost"),
            ),
        ];
        for (what, later, doubted) in shared {
            let (later, doubted) = ([drop(), later], [drop(), doubted]);
            for (a, b) in [(0, 0), (0, 1), (1, 0), (1, 1)] {
                assert!(late(&later[a..], &doubted[b..]), "{what}, drop at {a} {b}");
            }
        }

        // The drop gives no op keys: one that ran again, that nobody saw run,
        // that has no record of its own or one that names no key is late.
        for w in [
            EioWatch {
                ran: Some((2, 12, 0)),
                ..ran_once()
            },
            EioWatch {
                held_at_eio: false,
                ..ran_once()
            },
        ] {
            assert!(late_behind(
                &before,
                from_ref(&new),
                &[drop(), gone.clone()],
                w
            ));
        }
        assert!(late(from_ref(&new), &[drop()]));
        assert!(late(&[drop()], from_ref(&gone)));
        assert!(late(from_ref(&new), &[drop(), rec_unlink(1, "unknown")]));
        // Within an op's records it does not say all the op touches.
        assert!(late(from_ref(&new), &[gone.clone(), drop(), rec_write(11)]));
        assert!(late(from_ref(&new), &[gone, drop()]));
        assert!(late(&[new, drop()], &[rec_unlink(1, "f")]));
    }

    /// The sim's same-rid resubmission after an `InDoubt` answer (the I2(b)
    /// dedup probe) is the client's own retry: its landing is no late
    /// landing of the original. Without the exemption the landing is flagged.
    #[test]
    fn a_resubmitted_rid_landing_is_not_late() {
        let (r1, r2) = (rid(1, 1), rid(1, 2));
        let in_doubt = [(1u64, r1, 0u64, 10u64)];
        let invokes = [(r1, 5u64), (r2, 11)];
        let log = log_with(seg(1, &[]), &[(r1, (5, 0)), (r2, (3, 0))]);
        let check = |a: &[(u64, Rid, u64, u64)],
                     b: &[(Rid, u64)],
                     c: &[(Rid, u64)],
                     d: &BTreeMap<Rid, u64>,
                     log: &super::super::check::Oracle| {
            super::super::check::no_late_landing(a, b, c, d, log, &|_, _| false)
        };
        // Submitted at 5 (before the answer) and 12 (after it).
        assert_eq!(
            check(
                &in_doubt,
                &invokes,
                &[(r1, 5), (r1, 12)],
                &BTreeMap::new(),
                &log
            )
            .0,
            0
        );
        // Only the first submission, before the in-doubt answer: late.
        assert_eq!(
            check(&in_doubt, &invokes, &[(r1, 5)], &BTreeMap::new(), &log).0,
            1
        );
        // Another rid's resubmission exempts nothing.
        assert_eq!(
            check(
                &in_doubt,
                &invokes,
                &[(r1, 5), (r2, 12)],
                &BTreeMap::new(),
                &log
            )
            .0,
            1
        );
    }

    /// One step of an I4 history below, of node 1's rid `r` (each store
    /// change is noted, as the driver does after a step, unless said).
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Step {
        /// Node 1's client hears the unsettled `EIO`.
        Eio,
        /// Node `n`'s store runs `r`.
        Run(u64),
        /// The same, with no store change noted.
        RunUnseen(u64),
        /// Node `n`'s store holds `r` only as a same-tenure execution.
        RunRecent(u64),
        /// Node `n`'s store is replaced by an empty one (a restart without
        /// its journal, or a rollback).
        Lose(u64),
        /// The client submits `r` again (the sim's probe).
        Resubmit,
        /// Node `n`'s backup tail holds `r`'s completion.
        BackupCopy(u64),
        /// Node `n`'s member copy holds `r`'s completion, or (`true`) only a
        /// refusal of it.
        MemberCopy(u64, bool),
        /// Node `n`'s delegate backup tail holds `r`'s row with its
        /// completion, or (`true`) only a refusal.
        DelegCopy(u64, bool),
        /// The archive's applied prefix holds `r`'s completion, or (`true`)
        /// a refusal of it.
        Archived(bool),
    }

    /// An I4 history of node 1's rid `r` over three in-memory stores.
    #[derive(Debug, Clone, Default)]
    struct Hist {
        steps: Vec<Step>,
        /// The log completes `r` (at (5, 0)).
        lands: bool,
        /// The `EIO` followed a failed tombstone with S3 cut (U1(a)).
        labelled: bool,
        /// `repair drop-held` rolled `r` back with this log head.
        dropped: Option<u64>,
        /// Node 1 invokes `r2` after the `EIO`, and the log completes it
        /// first (at (3, 0)): plan 43's ordering flags `r` too.
        later_op_first: bool,
    }

    fn hist(steps: &[Step]) -> Hist {
        Hist {
            steps: steps.to_vec(),
            lands: true,
            ..Hist::default()
        }
    }

    impl Hist {
        fn run(&self) -> Findings {
            use constellation_meta::{DelegateTx, MutateOp, Position};
            let o = Oracles::new(Bucket::new(1, (0, 0)));
            if self.labelled {
                o.reach.s3_cut_at(0, 1, true);
            }
            let fresh = |id: u64| {
                let m = Meta::open_in_memory().expect("meta");
                m.set_node_prefix(id).expect("prefix");
                let m = Arc::new(m);
                o.register(id, m.clone());
                m
            };
            let mut metas: Vec<Arc<Meta>> = (1..=3u64).map(fresh).collect();
            let idx = |n: u64| usize::try_from(n - 1).expect("node index");
            let (r, r2) = (rid(1, 1), rid(1, 2));
            o.note_invoke(r);
            o.note_submit(r);
            let rec = |refused: bool| {
                if refused {
                    LogRecord::Refused {
                        rid: r,
                        code: Code::Exists,
                    }
                } else {
                    LogRecord::Completed { rid: r }
                }
            };
            let tx = |refused: bool| BackupTx {
                first: 3,
                last: 3,
                records: vec![rec(refused)],
                origin: (0, 0),
            };
            let mut eio = None;
            for step in &self.steps {
                let noted = match *step {
                    Step::Eio => {
                        let tick = o.next_tick();
                        o.note_unsettled(
                            1,
                            r,
                            tick,
                            1_000,
                            None,
                            false,
                            false,
                            self.labelled,
                            false,
                            false,
                        );
                        eio = Some(tick);
                        if self.later_op_first {
                            o.note_invoke(r2);
                        }
                        None
                    }
                    Step::Run(n) | Step::RunUnseen(n) => {
                        let m = &metas[idx(n)];
                        let op = MutateOp::Create {
                            parent: ROOT_INO,
                            name: "f3".into(),
                            ino: m.allocate_ino(ROOT_INO).expect("ino"),
                            mode: 0o644,
                            uid: 0,
                            gid: 0,
                        };
                        constellation_meta::execute_mutate(m, &op, Some(r)).expect("execute");
                        (*step == Step::Run(n)).then_some(n)
                    }
                    Step::RunRecent(n) => {
                        metas[idx(n)].remember_outcome(r, &[]);
                        Some(n)
                    }
                    Step::Lose(n) => {
                        metas[idx(n)] = fresh(n);
                        None
                    }
                    Step::Resubmit => {
                        o.note_submit(r);
                        None
                    }
                    Step::BackupCopy(n) => {
                        metas[idx(n)]
                            .backup_append(1, &[tx(false)])
                            .expect("backup");
                        Some(n)
                    }
                    Step::MemberCopy(n, refused) => {
                        metas[idx(n)]
                            .member_copy_put(5, 1, &[tx(refused)])
                            .expect("member copy");
                        Some(n)
                    }
                    Step::DelegCopy(n, refused) => {
                        let dtx = DelegateTx {
                            idx: 1,
                            rid: Some(r),
                            records: vec![rec(refused)],
                            deps: Position::ZERO,
                        };
                        metas[idx(n)]
                            .deleg_backup_append(7, 0, &[dtx])
                            .expect("delegate tail");
                        Some(n)
                    }
                    Step::Archived(refused) => {
                        o.bucket.archive.note_segment(
                            1,
                            Segment {
                                records: vec![rec(refused)],
                                ..seg(1, &[])
                            },
                        );
                        None
                    }
                };
                if let Some(n) = noted {
                    o.r2_note_store(n, &metas[idx(n)]);
                }
            }
            let tick = eio.expect("the history has an EIO");
            let mut completed = Vec::new();
            if self.lands {
                completed.push((r, (5, 0)));
            }
            if self.later_op_first {
                completed.push((r2, (3, 0)));
            }
            let dropped: BTreeMap<Rid, Seq> = self.dropped.map(|h| (r, h)).into_iter().collect();
            end_of_run(
                &o,
                &log_with(seg(1, &[]), &completed),
                &[(1, r, 0, tick)],
                &HashMap::new(),
                &dropped,
                &BTreeSet::new(),
                &BTreeSet::new(),
                &BTreeMap::new(),
                true,
            )
        }
    }

    /// The one ADR-81 description of `f`, by node `by`.
    fn ran_late(f: &Findings, by: &str) -> bool {
        f.i4.len() == 1
            && f.i4[0].starts_with("I4 unsettled_eio_never_executes_later: ")
            && f.i4[0].contains(by)
    }

    /// ADR-49: an op whose client heard an unsettled `EIO` never executes
    /// later. A run after the `EIO` is a violation with no later op of the
    /// requester landing before it (the C0 check needed one: seed 113 of
    /// `flex-tight-late-applied-all` at lr on a575a7d8 went unflagged),
    /// whether or not its row reaches the log, and whatever store kind
    /// shows it.
    #[test]
    fn i4_an_unsettled_eio_executed_later_with_no_later_op_is_late() {
        use Step::*;
        for lands in [true, false] {
            let f = Hist {
                lands,
                ..hist(&[Eio, Run(3)])
            }
            .run();
            assert!(
                ran_late(&f, "executed by node 3"),
                "lands {lands}: {:?}",
                f.i4
            );
        }
        // A run only in the same-tenure record.
        let f = hist(&[Eio, RunRecent(3)]).run();
        assert!(ran_late(&f, "executed by node 3"), "{:?}", f.i4);
        // A run before the `EIO` that no store keeps does not cover a new
        // run after it.
        let f = hist(&[Run(3), Lose(3), Eio, Run(2)]).run();
        assert!(ran_late(&f, "executed by node 2"), "{:?}", f.i4);
        let f = hist(&[Run(3), Eio, Lose(3), Run(2)]).run();
        assert!(ran_late(&f, "executed by node 2"), "{:?}", f.i4);
        // Run, lost, resubmitted, run again: the first run is judged.
        let f = hist(&[Eio, Run(3), Lose(3), Resubmit, Run(2)]).run();
        assert!(ran_late(&f, "executed by node 3"), "{:?}", f.i4);
    }

    /// The fail-closed clause: no store held the rid's run at the `EIO`, no
    /// store change showed one after it, and the log completes it.
    #[test]
    fn i4_an_unsettled_eio_whose_rid_lands_with_no_run_seen_is_late() {
        use Step::*;
        let f = hist(&[Eio, RunUnseen(3)]).run();
        assert!(ran_late(&f, "no run seen"), "{:?}", f.i4);
        // Not in the log either: nothing to judge.
        let f = Hist {
            lands: false,
            ..hist(&[Eio, RunUnseen(3)])
        }
        .run();
        assert!(f.i4.is_empty(), "{:?}", f.i4);
        // The client's resubmission after the `EIO` may be what landed.
        assert!(hist(&[Eio, Resubmit, RunUnseen(3)]).run().i4.is_empty());
    }

    /// The sim's resubmission excuses only a run that follows it.
    #[test]
    fn i4_a_run_between_the_eio_and_a_resubmission_is_late() {
        use Step::*;
        let f = hist(&[Eio, Run(3), Resubmit]).run();
        assert!(ran_late(&f, "executed by node 3"), "{:?}", f.i4);
        assert!(hist(&[Eio, Resubmit, Run(3)]).run().i4.is_empty());
    }

    /// A refusal is no run and no copy of one: in a member copy, a delegate
    /// backup tail or the archive at the `EIO` it excuses nothing.
    #[test]
    fn i4_a_refusal_held_at_the_eio_excuses_no_later_run() {
        use Step::*;
        for held in [MemberCopy(2, true), DelegCopy(2, true), Archived(true)] {
            let f = hist(&[held, Eio, Run(3)]).run();
            assert!(ran_late(&f, "executed by node 3"), "{held:?}: {:?}", f.i4);
        }
    }

    /// A copy of a run from before the `EIO` (a deposed root's row its
    /// backup keeps and the successor re-ships: `flex-tight+unsettled` seed
    /// 170 at lr) excuses a later run, counted apart; so does a streamed
    /// copy that reached a backup after the `EIO` while the root still held
    /// the run. A copy that first appears while nobody holds anything
    /// excuses nothing.
    #[test]
    fn i4_a_copy_of_a_run_before_the_eio_excuses_a_later_run_counted() {
        use Step::*;
        for copy in [BackupCopy(2), MemberCopy(2, false), DelegCopy(2, false)] {
            let f = hist(&[copy, Eio, Run(3)]).run();
            assert!(f.i4.is_empty(), "{copy:?}: {:?}", f.i4);
            assert_eq!(f.i4_runs_behind_copy, 1, "{copy:?}");
        }
        let f = hist(&[Run(1), Eio, BackupCopy(2), Lose(1), Run(3)]).run();
        assert!(f.i4.is_empty(), "{:?}", f.i4);
        assert_eq!(f.i4_runs_behind_copy, 1);
        // The backup re-ships its own copy.
        let f = hist(&[BackupCopy(2), Eio, Run(2)]).run();
        assert!(f.i4.is_empty(), "{:?}", f.i4);
        assert_eq!(f.i4_runs_behind_copy, 1);
        let f = hist(&[Eio, BackupCopy(2), Run(3)]).run();
        assert!(ran_late(&f, "executed by node 3"), "{:?}", f.i4);
    }

    /// Controls: a run before the `EIO` whose row lands after it is the
    /// "maybe happened" plan 43 orders (and ADR-49 lists), not a late run,
    /// and neither is another store's copy of it or a store applying a row
    /// the archive holds (here named only by the fail-closed clause: no
    /// store ran it); U1(a)'s labelled rid is counted apart.
    #[test]
    fn i4_a_run_before_the_eio_or_a_labelled_one_is_no_violation() {
        use Step::*;
        assert!(hist(&[Run(3), Eio]).run().i4.is_empty());
        let f = hist(&[Run(3), Eio, Run(2)]).run();
        assert!(f.i4.is_empty(), "{:?}", f.i4);
        assert_eq!(f.i4_runs_behind_copy, 0, "a run held, not a copy");
        assert!(hist(&[Archived(false), Eio, Run(3)]).run().i4.is_empty());
        let f = hist(&[Eio, Archived(false), Run(3)]).run();
        assert!(ran_late(&f, "no run seen"), "{:?}", f.i4);
        let f = Hist {
            labelled: true,
            ..hist(&[Eio, Run(3)])
        }
        .run();
        assert!(f.i4.is_empty(), "{:?}", f.i4);
        assert_eq!(f.i4_isolated_from_s3, 1);
    }

    /// `repair drop-held`'s replay is the operator's: exempt when the log
    /// completes the rid past the drop's head, or not at all by the end of
    /// the run; a completion at or below the head is the protocol's.
    #[test]
    fn i4_a_dropped_rids_replay_is_exempt_only_past_the_head() {
        use Step::*;
        for (head, lands, late) in [(2, true, false), (2, false, false), (5, true, true)] {
            let f = Hist {
                dropped: Some(head),
                lands,
                ..hist(&[Eio, Run(3)])
            }
            .run();
            assert_eq!(
                f.i4.len(),
                usize::from(late),
                "head {head} lands {lands}: {:?}",
                f.i4
            );
        }
    }

    /// A rid late by plan 43's ordering and by its run is named once, and
    /// counted once when labelled.
    #[test]
    fn i4_a_rid_late_by_both_rules_is_named_once() {
        use Step::*;
        let both = Hist {
            later_op_first: true,
            ..hist(&[Eio, Run(3)])
        };
        let f = both.clone().run();
        assert_eq!(f.i4.len(), 1, "{:?}", f.i4);
        assert!(
            f.i4[0].starts_with("I4 unacked_fails_never_lands_late"),
            "{:?}",
            f.i4
        );
        let f = Hist {
            labelled: true,
            ..both
        }
        .run();
        assert!(f.i4.is_empty(), "{:?}", f.i4);
        assert_eq!(f.i4_isolated_from_s3, 1);
    }

    /// Plan 43 C2 (§7.1 item 6): a settled answer (`Abandoned`, to a client)
    /// whose rid the log completes — anywhere, not just after a later op —
    /// is an I4 violation; a sequencer's `Abandoned` reply to a requester is
    /// not the client's answer. Fails on the C0 oracle: no such check.
    #[test]
    fn i4_a_settled_eio_whose_rid_completes_is_a_violation() {
        let (r1, r2) = (rid(1, 1), rid(1, 2));
        let entry = |rid: Rid, reply: bool| AckEntry {
            node: 1,
            rid,
            tick: 3,
            at_ms: 9_000,
            kind: OutcomeKind::Abandoned,
            reply,
            relay_from: None,
            claimed: None,
            judged: None,
        };
        let acks = vec![entry(r1, false), entry(r2, true)];
        let log = log_with(seg(1, &[]), &[(r1, (5, 0)), (r2, (3, 0))]);
        let why = super::super::check::no_settled_landing(&acks, &log);
        assert_eq!(why.len(), 1, "{why:?}");
        assert!(
            why[0].contains("I4: rid") && why[0].contains("answered Abandoned"),
            "{why:?}"
        );
        // Not in the log: settled indeed.
        let log = log_with(seg(1, &[]), &[(r2, (3, 0))]);
        assert!(super::super::check::no_settled_landing(&acks, &log).is_empty());
    }

    #[test]
    fn i2_two_nodes_queue_one_rid() {
        let mut l = IdentityLedger::default();
        let r = rid(2, 5);
        l.update(1, [r].into(), [r].into(), BTreeSet::new(), 1);
        assert!(l.violations.is_empty(), "one copy is fine");
        // The same node holding the rid queued and executing is one copy
        // (the client's retry merged with its queue entry).
        l.update(1, [r].into(), [r].into(), [r].into(), 2);
        assert!(l.violations.is_empty());
        l.update(2, BTreeSet::new(), BTreeSet::new(), [r].into(), 3);
        assert_eq!(l.violations.len(), 1, "{:?}", l.violations);
        let text = &l.violations[&r];
        assert!(text.contains("queued on 2 (executing) and 1"), "{text}");
        // A crash drops the executing copy but keeps the queue.
        let mut l = IdentityLedger::default();
        l.update(2, BTreeSet::new(), BTreeSet::new(), [r].into(), 1);
        l.crash(2);
        l.update(1, [r].into(), [r].into(), BTreeSet::new(), 2);
        assert!(l.violations.is_empty());
        let mut l = IdentityLedger::default();
        l.update(1, [r].into(), [r].into(), BTreeSet::new(), 1);
        l.crash(1);
        l.update(2, BTreeSet::new(), BTreeSet::new(), [r].into(), 2);
        assert_eq!(l.violations.len(), 1, "the queue survives a crash");
        let mut l = IdentityLedger::default();
        l.update(1, [r].into(), [r].into(), BTreeSet::new(), 1);
        l.wipe(1);
        l.update(2, BTreeSet::new(), BTreeSet::new(), [r].into(), 2);
        assert!(l.violations.is_empty(), "a restart without the journal");
        // Plan 43 C1-4: a pair none of whose queued copies stands for a
        // committed answer is the lone branch's: counted apart.
        let mut l = IdentityLedger::default();
        l.update(1, [r].into(), BTreeSet::new(), BTreeSet::new(), 1);
        l.update(2, BTreeSet::new(), BTreeSet::new(), [r].into(), 2);
        assert!(l.violations.is_empty());
        assert_eq!(l.ungated.len(), 1);
    }

    /// Plan 46 M0.2 review: a rid the operator's drop kept queued with its
    /// op is counted with the ungated pairs (a requester still waiting, the
    /// requester's own queue), not judged; the same pairs for a rid the
    /// drop did not keep are still violations.
    #[test]
    fn i2_a_rid_the_drop_kept_is_counted_not_judged() {
        let (r, other) = (rid(1, 1), rid(1, 2));
        let mut l = IdentityLedger::default();
        l.update(1, [r, other].into(), [r, other].into(), BTreeSet::new(), 1);
        l.update(2, BTreeSet::new(), BTreeSet::new(), [r, other].into(), 2);
        assert_eq!(l.violations.len(), 2, "{:?}", l.violations);
        // The drop's answer reaches the operator after the queue changed.
        l.keep([r]);
        assert_eq!(l.violations.len(), 1, "{:?}", l.violations);
        assert!(l.violations.contains_key(&other));
        assert!(l.ungated.contains_key(&r), "counted");
        l.update(3, [r].into(), [r].into(), BTreeSet::new(), 3);
        assert!(!l.violations.contains_key(&r), "the requester's own queue");
    }
}

/// ADR-47's audit: what the root decided to refuse for good under a
/// non-stealable grant, what its generations executed, and the clients'
/// submissions, with ticks.
#[derive(Default)]
pub struct FenceAudit {
    /// `(rid, code, by the inbox drain, tick, node)`.
    pub refusals: Vec<(Rid, Code, bool, u64, NodeId)>,
    /// `(rid, generation, tick, node)`.
    pub execs: Vec<(Rid, u64, u64, NodeId)>,
    /// `(rid, tick)`.
    pub submits: Vec<(Rid, u64)>,
}

/// Check 1, `nonholder_refused_a_designee_ran` (I1, non-stealable arm): a
/// rid the root decided to refuse for good and a non-stealable generation
/// executed, whose `Completed` the log carries. The refusal is final when a
/// client heard it (an `EROFS`/`EXDEV` answered to a client, the requester's
/// relay of the root's included: that is the stale-route shape; not a
/// forward's reply, which the requester may hold) or
/// the inbox drain journaled it; a root's refusal the requester held back
/// is not. A client that submitted the rid again after the refusal may run
/// it legitimately.
fn fence_findings(
    audit: &FenceAudit,
    acks: &[AckEntry],
    log: &super::check::Oracle,
) -> Vec<String> {
    let mut out = Vec::new();
    for &(rid, code, drain, t_label, node) in &audit.refusals {
        let heard = acks
            .iter()
            .filter(|a| {
                !a.reply
                    && a.rid == rid
                    && matches!(
                        a.kind,
                        OutcomeKind::Refused(Code::ReadOnly | Code::CrossDevice)
                    )
            })
            .map(|a| a.tick)
            .min();
        let Some(t_ref) = heard.or(drain.then_some(t_label)) else {
            continue;
        };
        if !log.completed_at.contains_key(&rid) {
            continue;
        }
        for &(r, gen, t_exec, exec_node) in audit.execs.iter().filter(|e| e.0 == rid) {
            let resubmitted = audit
                .submits
                .iter()
                .any(|&(s, t)| s == rid && t > t_ref && t < t_exec);
            if t_exec < t_ref || !resubmitted {
                out.push(format!(
                    "nonholder_refused_a_designee_ran: rid {r:?} was refused for good ({code:?}, \
                     {}) by node {node} at tick {t_ref}, and node {exec_node} executed it under \
                     non-stealable generation {gen} at tick {t_exec}; the log completes it \
                     (the client submitted it at ticks {:?}; answers at {:?})",
                    if drain { "the inbox drain" } else { "the root" },
                    audit
                        .submits
                        .iter()
                        .filter(|s| s.0 == rid)
                        .map(|s| s.1)
                        .collect::<Vec<_>>(),
                    acks.iter()
                        .filter(|a| !a.is_relay() && a.rid == rid)
                        .map(|a| (a.tick, a.kind.name()))
                        .collect::<Vec<_>>(),
                ));
            }
        }
    }
    out
}

/// R2X (ADR-75): `check::r2_dark_holder` judged through `end_of_run` on a
/// synthetic history (spec 4.2). The base world classifies; each test
/// changes one thing and names the clause that must then miss.
#[cfg(test)]
mod r2x_tests {
    use super::super::check::{self, R2Class};
    use super::super::reach::Held;
    use super::*;
    use constellation_fs_core::types::ROOT_INO;
    use constellation_meta::delegation::{DelegationRecord, DelegationTable};
    use constellation_meta::{MetaStore, MutateOp, SubtreeGrant, SubtreeKind};

    const G: u64 = 7;

    /// A grant of `d2` in a table: `(node, gen, kind)`.
    type Grant = (NodeId, u64, SubtreeKind);
    const EIO: u64 = 13_860;
    const EXEC: u64 = 1_000;
    /// The window's end, `EIO - F` (F = 230 ms in the sim's configuration).
    const END: u64 = EIO - 230;

    fn rid(n: u64, seq: u64) -> Rid {
        Rid {
            node: n,
            incarnation: 1,
            seq,
        }
    }

    /// The base world (spec 4.2): node 1 the root and lease holder, node 2
    /// the holder H of sticky `d2` (generation `G`, in the table from 0),
    /// node 3 the requester R. H ran R's forward of `r` at 1 000, was cut
    /// from both peers from 1 000 to 16 850; R's unsettled `EIO` (tick 10)
    /// at 13 860; the root and R held the outcome at 16 900 and 16 980; R's
    /// later op `r2` (tick 11) completed at segment 125, `r` at 132 under
    /// `G`.
    struct W {
        r: Rid,
        r2: Rid,
        /// `(node, from, routed_gen, at)` of each run.
        execs: Vec<(NodeId, NodeId, u64, u64)>,
        watch_from: Option<u64>,
        seen: Vec<(NodeId, u64)>,
        /// `(at, from, to, outcome)` answers delivered about `r`: with the
        /// outcome, or only "it ran" (a `Held`).
        replies_said: Vec<(u64, NodeId, NodeId, bool)>,
        /// `(a, b, at, cut)` link changes beyond the base world's.
        links: Vec<(NodeId, NodeId, u64, bool)>,
        /// The cut of H's links at `EXEC`, and their heal.
        cut_from: u64,
        heal: Option<u64>,
        /// Node 4: attached at this instant, never cut from H.
        fourth: Option<u64>,
        /// `(node, from, to)` stop spans.
        stopped: Vec<(NodeId, u64, u64)>,
        /// The table at 0: `(node, gen, kind)` of `d2`'s grant (`None`:
        /// none kept at all); and later tables `(at, grant or none)`.
        grant: Option<Grant>,
        later_tables: Vec<(u64, Option<Grant>)>,
        /// `(at, holder)`: an empty table kept by `holder` at `at`, and a
        /// lease of `holder` landing at `at + 7 000` (no table then).
        moves: Vec<(u64, NodeId)>,
        /// The op's parent is `d2` (else the root directory).
        under_d2: bool,
        /// Force the unsettled `EIO`'s label (else the real check).
        designation: Option<bool>,
        isolated_s3_label: bool,
        unsettled_ticks: Vec<u64>,
        in_doubt_ticks: Vec<u64>,
        /// A lease of H over `[from, to)`.
        h_root: Option<(u64, u64)>,
        replies: Vec<(u64, NodeId, NodeId)>,
        archived_at: Option<u64>,
        landed_origin: (u64, u64),
        r_lands: bool,
        abandoned_ack: bool,
        isolated_from_s3_rid: bool,
    }

    fn base() -> W {
        W {
            r: rid(3, 22),
            r2: rid(3, 58),
            execs: vec![(2, 3, G, EXEC)],
            watch_from: Some(EXEC),
            seen: vec![(1, 16_900), (3, 16_980)],
            links: Vec::new(),
            cut_from: EXEC,
            heal: Some(16_850),
            fourth: None,
            stopped: Vec::new(),
            grant: Some((2, G, SubtreeKind::Sticky)),
            later_tables: Vec::new(),
            moves: Vec::new(),
            under_d2: true,
            designation: None,
            isolated_s3_label: false,
            unsettled_ticks: vec![10],
            in_doubt_ticks: vec![10],
            h_root: None,
            replies: Vec::new(),
            replies_said: Vec::new(),
            archived_at: None,
            landed_origin: (G, 1),
            r_lands: true,
            abandoned_ack: false,
            isolated_from_s3_rid: false,
        }
    }

    fn table(grant: Option<Grant>, d2: u64) -> DelegationTable {
        let mut t = DelegationTable::default();
        if let Some((node, gen, kind)) = grant {
            t.apply(DelegationRecord::DelegateNode {
                node,
                gen,
                dirs: vec![SubtreeGrant { dir: d2, kind }],
            });
        }
        t
    }

    fn seg_of(r: Rid, origin: (u64, u64)) -> Arc<Segment> {
        Arc::new(Segment {
            node: 1,
            epoch: 1,
            records: vec![LogRecord::Completed { rid: r }],
            through: 0,
            rows: vec![1],
            origins: vec![origin],
        })
    }

    impl W {
        /// `end_of_run` over the world, in a paused runtime (reach ms are
        /// its virtual ms from 0).
        fn judge(&self) -> Findings {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .expect("runtime");
            rt.block_on(self.judge_in())
        }

        async fn judge_in(&self) -> Findings {
            let o = Oracles::new(Bucket::new(1, (0, 0)));
            let reach = &o.reach;
            assert_eq!(reach.now_ms(), 0, "the reach clock's anchor");
            let core = super::super::run::sim_core_config(1, 1);
            reach.configure(super::super::reach::ReachConfig {
                dl: constellation_authority::deadlines::Deadlines::new(&core),
                p2p_delay_hi_ms: 15,
                s3_latency_hi_ms: 40,
                lease_read_extra_ms: 0,
                s3_latency_lo_ms: 0,
                lease_read_extra_lo_ms: 0,
                settle_retry_ms: core.acquire_retry_min_ms,
                promise_slack: 0,
                release_reread_retry_cap_ms: super::super::reach::release_reread_retry_cap_ms(
                    &core,
                ),
            });
            assert_eq!((reach.p2p_hi_ms(), reach.root_floor_ms()), (15, 230));
            for n in 1..=3 {
                reach.attached_at(0, n, true);
            }
            reach.lease_landed_at(0, 1, 1_000_000, false);
            reach.note_view_at(0, 1, Held::Lease, vec![], vec![], 0);
            if let Some((from, to)) = self.h_root {
                reach.lease_landed_at(from, 2, 1_000_000, false);
                reach.note_view_at(from, 2, Held::Lease, vec![], vec![], 0);
                reach.lease_landed_at(to, 1, 1_000_000, false);
                reach.note_view_at(to, 2, Held::No, vec![], vec![], 0);
            }
            for n in [1, 3] {
                reach.partition_at(self.cut_from, 2, n, true);
                if let Some(at) = self.heal {
                    reach.partition_at(at, 2, n, false);
                }
            }
            if let Some(at) = self.fourth {
                reach.attached_at(at, 4, true);
            }
            for &(a, b, at, cut) in &self.links {
                reach.partition_at(at, a, b, cut);
            }
            for &(n, from, to) in &self.stopped {
                reach.stopped_at(n, from, to);
            }
            for &(at, from, to) in &self.replies {
                reach.outcome_reply_at(at, from, to, self.r, true);
            }
            for &(at, from, to, outcome) in &self.replies_said {
                reach.outcome_reply_at(at, from, to, self.r, outcome);
            }
            // The requester's store names `d2`; the op creates `f` in it.
            let meta = Arc::new(Meta::open_in_memory().expect("meta"));
            meta.set_node_prefix(3).expect("prefix");
            let d2 = meta.mkdir(ROOT_INO, "d2", 0o755, 0, 0).expect("d2").ino;
            o.stores.lock().unwrap().insert(3, meta.clone());
            let parent = if self.under_d2 { d2 } else { ROOT_INO };
            o.ops.lock().unwrap().insert(
                self.r,
                MutateOp::Create {
                    parent,
                    name: "f".into(),
                    ino: 0x77,
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                },
            );
            if self.grant.is_some() {
                o.note_table_at(0, 1, table(self.grant, d2));
            }
            for &(at, grant) in &self.later_tables {
                o.note_table_at(at, 1, table(grant, d2));
            }
            for &(at, holder) in &self.moves {
                o.note_table_at(at, holder, table(None, d2));
                reach.lease_landed_at(at + 7_000, holder, 1_000_000, false);
            }
            for &tick in &self.unsettled_ticks {
                o.note_unsettled(
                    3, self.r, tick, 3_000, None, true, false, false, false, false,
                );
            }
            for u in o.unsettled.lock().unwrap().iter_mut() {
                u.at_ms = EIO;
                if let Some(d) = self.designation {
                    u.designation_held = d;
                }
                u.isolated_from_s3 = self.isolated_s3_label;
            }
            for &(holder, from, routed_gen, at_ms) in &self.execs {
                o.peer_execs
                    .lock()
                    .unwrap()
                    .entry(self.r)
                    .or_default()
                    .push(PeerExec {
                        holder,
                        from,
                        rid: self.r,
                        routed_gen,
                        at_ms,
                    });
            }
            if let Some(from) = self.watch_from {
                o.r2_watch.lock().unwrap().insert(self.r, (2, from, false));
            }
            for &(n, at) in &self.seen {
                o.outcome_seen
                    .lock()
                    .unwrap()
                    .entry(self.r)
                    .or_default()
                    .insert(n, at);
            }
            if let Some(at) = self.archived_at {
                // (Reach ms are the paused runtime's: the arrival is now.)
                tokio::time::advance(std::time::Duration::from_millis(at)).await;
                o.bucket
                    .archive
                    .note_segment(1, (*seg_of(self.r, (G, 1))).clone());
                assert_eq!(
                    o.bucket
                        .archive
                        .first_outcome_arrived(self.r)
                        .map(|i| reach.ms_of(i)),
                    Some(at)
                );
            }
            if self.isolated_from_s3_rid {
                o.isolated_from_s3_rids.lock().unwrap().insert(self.r);
            }
            if self.abandoned_ack {
                o.acks.lock().unwrap().push(AckEntry {
                    node: 3,
                    rid: self.r,
                    tick: 9,
                    at_ms: 13_000,
                    kind: OutcomeKind::Abandoned,
                    reply: false,
                    relay_from: None,
                    claimed: None,
                    judged: None,
                });
            }
            *o.invokes.lock().unwrap() = vec![(self.r, 5), (self.r2, 11)];
            let mut unfenced = BTreeMap::new();
            unfenced.insert(125, seg_of(self.r2, (0, 0)));
            let mut completed_at = HashMap::from([(self.r2, (125, 0))]);
            if self.r_lands {
                unfenced.insert(132, seg_of(self.r, self.landed_origin));
                completed_at.insert(self.r, (132, 0));
            }
            let log = check::Oracle {
                head: 132,
                final_dump: Vec::new(),
                at: BTreeMap::new(),
                completed: completed_at.keys().map(|r| (*r, 1)).collect(),
                completed_at,
                refused_at: HashMap::new(),
                segments: 2,
                fenced: 0,
                unfenced,
                describe: Vec::new(),
            };
            let in_doubt: Vec<_> = self
                .in_doubt_ticks
                .iter()
                .map(|t| (3u64, self.r, 0u64, *t))
                .collect();
            end_of_run(
                &o,
                &log,
                &in_doubt,
                &HashMap::new(),
                &BTreeMap::new(),
                &BTreeSet::new(),
                &BTreeSet::new(),
                &BTreeMap::new(),
                true,
            )
        }
    }

    /// ADR-75's unrelated-op exemption ends where the outcome had reached
    /// the requester by its `EIO`: by an answer, or, for a peer-run op, in
    /// the requester's own store.
    #[test]
    fn an_outcome_reaches_the_requester_by_an_answer_or_its_store() {
        let r = rid(3, 1);
        let world = || Oracles::new(Bucket::new(1, (0, 0)));
        let exec = PeerExec {
            holder: 2,
            from: 3,
            rid: r,
            routed_gen: G,
            at_ms: 10,
        };
        let o = world();
        assert!(!o.outcome_reached(3, r, 100));
        o.reach.outcome_reply_at(100, 2, 3, r, true);
        assert!(o.outcome_reached(3, r, 100));
        assert!(!o.outcome_reached(3, r, 99));
        let o = world();
        o.outcome_seen
            .lock()
            .unwrap()
            .entry(r)
            .or_default()
            .insert(3, 100);
        // No peer ran it: the store may be the requester's own run.
        assert!(!o.outcome_reached(3, r, 100));
        o.peer_execs
            .lock()
            .unwrap()
            .entry(r)
            .or_default()
            .push(exec);
        assert!(o.outcome_reached(3, r, 100));
        assert!(!o.outcome_reached(3, r, 99));
    }

    /// The world classifies: the class, and no I4 violation.
    fn classified(w: W) -> R2Class {
        let f = w.judge();
        assert!(f.i4.is_empty(), "{:?} misses {:?}", f.i4, f.r2_misses);
        assert_eq!(f.i4_r2_dark_holder, 1, "{:?}", f.r2_classes);
        assert!(f.r2_misses.is_empty(), "{:?}", f.r2_misses);
        let c = *f.r2_classes.get(&w.r).expect("classified");
        assert_eq!(f.i4_r2_f_tail, usize::from(c.f_tail));
        c
    }

    /// The world does not classify: one I4 violation that names the miss,
    /// which starts with `clause`; nothing counted apart.
    fn misses(w: W, clause: &str) {
        let f = w.judge();
        assert_eq!(f.i4.len(), 1, "{:?}", f.i4);
        assert_eq!((f.i4_r2_dark_holder, f.i4_r2_f_tail), (0, 0));
        assert!(f.r2_classes.is_empty(), "{:?}", f.r2_classes);
        let miss = f.r2_misses.get(&w.r).expect("a miss");
        assert!(
            miss.starts_with(clause),
            "miss {miss:?}, not clause {clause:?}"
        );
        assert!(
            f.i4[0].starts_with("I4 unacked_fails_never_lands_late: ")
                && f.i4[0].ends_with(&format!(" (not r2-dark-holder: {miss})")),
            "{}",
            f.i4[0]
        );
    }

    #[test]
    fn r2x_base_world_classifies() {
        let c = classified(base());
        assert_eq!(
            c,
            R2Class {
                holder: 2,
                t_exec: EXEC,
                t_eio: EIO,
                dark_end: 16_850,
                t_back: 16_850,
                f_tail: false
            }
        );
    }

    #[test]
    fn r2x_root_linked_to_holder_in_window() {
        let mut w = base();
        w.links = vec![(2, 1, 5_000, false), (2, 1, 5_001, true)];
        misses(w, "iii: H=2 linked to node 1 at 5000");
    }

    #[test]
    fn r2x_requester_only_cut() {
        let mut w = base();
        w.links = vec![(2, 1, EXEC, false)];
        misses(w, "iii: H=2 linked to node 1 at 1015");
    }

    #[test]
    fn r2x_third_node_linked() {
        let mut w = base();
        w.fourth = Some(0);
        misses(w, "iii: H=2 linked to node 4 at 1015");
    }

    #[test]
    fn r2x_node_attaching_mid_window() {
        let mut w = base();
        w.fourth = Some(5_000);
        misses(w, "iii: H=2 linked to node 4 at 5000");
    }

    /// Review S3 (narrow): the holder up and linked to the root while the
    /// root is stopped past the deadline is not dark to it.
    #[test]
    fn r2x_peer_stopped_holder_up() {
        let mut w = base();
        w.links = vec![(2, 1, EXEC, false)];
        w.stopped = vec![(1, EXEC, 16_850)];
        misses(w, "iii: H=2 linked to node 1 at 1015");
    }

    /// The window's end is `EIO - F` (option F, review M4): back at the end
    /// is not dark through it; one ms later is, the F tail; back at the
    /// `EIO` is still the F tail, one ms after it is not.
    #[test]
    fn r2x_holder_back_at_the_window_end() {
        let mut w = base();
        w.heal = Some(END);
        misses(w, &format!("iii: H=2 linked to node 1 at {END}"));
        let mut w = base();
        w.heal = Some(END + 1);
        assert!(classified(w).f_tail);
        let mut w = base();
        w.heal = Some(EIO);
        assert!(classified(w).f_tail);
        let mut w = base();
        w.heal = Some(EIO + 1);
        assert!(!classified(w).f_tail);
    }

    /// Review M6: `t_back` is the end of the darkness, not a mark after the
    /// `EIO`: an F-tail holder back at 13 700 whose row the root holds at
    /// 13 750 is classified.
    #[test]
    fn r2x_f_tail_back_is_the_heal() {
        let mut w = base();
        w.heal = Some(13_700);
        w.seen = vec![(1, 13_750), (3, 13_800)];
        let c = classified(w);
        assert_eq!((c.t_back, c.dark_end, c.f_tail), (13_700, 13_700, true));
    }

    #[test]
    fn r2x_holder_back_before_eio() {
        let mut w = base();
        w.heal = Some(13_400);
        misses(w, "iii: H=2 linked to node 1 at 13400");
    }

    #[test]
    fn r2x_dark_starts_late() {
        let mut w = base();
        w.cut_from = EXEC + 15 + 1;
        misses(w, "iii: H=2 linked to node 1 at 1015");
        // One ship step of slack: a cut at `EXEC + eps` is in time.
        let mut w = base();
        w.cut_from = EXEC + 15;
        classified(w);
    }

    #[test]
    fn r2x_no_exec_before_eio() {
        let mut w = base();
        w.execs = vec![(2, 3, G, 13_900)];
        misses(w, "i.b: run at 13900, not before");
        let mut w = base();
        w.execs = vec![(2, 3, G, EIO)];
        misses(w, "i.b: run at 13860, not before");
    }

    /// Review M2: a run whose ship step reaches past `EIO - F` leaves no
    /// window; one that just fits does.
    #[test]
    fn r2x_exec_within_eps_of_eio() {
        let mut w = base();
        w.execs = vec![(2, 3, G, END - 15 + 1)];
        misses(w, "i.b: run at 13616 leaves no window");
        let mut w = base();
        w.execs = vec![(2, 3, G, END - 15)];
        classified(w);
    }

    #[test]
    fn r2x_no_exec_record() {
        let mut w = base();
        w.execs.clear();
        misses(w, "i: 0 runs");
    }

    #[test]
    fn r2x_two_exec_records() {
        let mut w = base();
        w.execs.push((1, 3, 0, 1_200));
        misses(w, "i: 2 runs");
    }

    #[test]
    fn r2x_exec_of_another_requester() {
        let mut w = base();
        w.execs = vec![(2, 1, G, EXEC)];
        misses(w, "i.a: node 2 ran node 1's forward");
    }

    /// (i.a) `r.node == R`: a rid of node 1 answered in doubt on node 3.
    #[test]
    fn r2x_rid_of_another_node() {
        let mut w = base();
        w.r = rid(1, 22);
        misses_rid_of_another_node(w);
    }

    fn misses_rid_of_another_node(w: W) {
        let f = w.judge();
        // (I4 compares with node 3's later op: still late.)
        assert_eq!(f.i4.len(), 1, "{:?}", f.i4);
        assert_eq!(f.i4_r2_dark_holder, 0);
        let miss = f.r2_misses.get(&w.r).expect("a miss");
        assert!(miss.starts_with("i.a: a rid of node 1"), "{miss}");
    }

    #[test]
    fn r2x_stealable_holder() {
        let mut w = base();
        w.grant = Some((2, G, SubtreeKind::Placed));
        // (The label held by another non-stealable generation of the run.)
        w.designation = Some(true);
        misses(
            w,
            "i.c: at 1000 the keys were Delegate { node: 2, gen: 7, non_stealable: false }",
        );
    }

    #[test]
    fn r2x_routed_gen_zero() {
        let mut w = base();
        w.execs = vec![(2, 3, 0, EXEC)];
        misses(w, "i.c: the forward was routed by generation 0");
    }

    /// Review M3: the keys must be H's generation `g` over `[t_exec,
    /// t_vis]`.
    #[test]
    fn r2x_keys_not_under_gen() {
        let mut w = base();
        w.under_d2 = false;
        w.designation = Some(true);
        misses(w, "i.c: at 1000 the keys were Root");
    }

    #[test]
    fn r2x_gen_ended_in_window() {
        let mut w = base();
        w.later_tables = vec![(8_000, None)];
        misses(w, "i.c: at 8000 the keys were Root");
    }

    /// Code review SHOULD-4: the lease moves to node 5 at 8 000 with no
    /// new table then; node 5's table (kept at 1 000) has no grant of `d2`.
    #[test]
    fn r2x_owner_change_at_a_lease_move() {
        let mut w = base();
        w.moves = vec![(1_000, 5)];
        misses(w, "i.c: at 8000 the keys were Root");
    }

    #[test]
    fn r2x_gen_of_another_node() {
        let mut w = base();
        w.grant = Some((1, G, SubtreeKind::Sticky));
        misses(w, "i.c: at 1000 the keys were Delegate { node: 1");
    }

    #[test]
    fn r2x_gen_granted_after_exec() {
        let mut w = base();
        w.grant = Some((2, 5, SubtreeKind::Sticky));
        w.later_tables = vec![(1_200, Some((2, G, SubtreeKind::Sticky)))];
        misses(w, "i.c: at 1000 the keys were Delegate { node: 2, gen: 5");
    }

    #[test]
    fn r2x_no_table() {
        let mut w = base();
        w.grant = None;
        w.designation = Some(true);
        misses(w, "i.c: at 1000 the keys were NoTable");
    }

    /// (i.d), a root only mid-window.
    #[test]
    fn r2x_holder_was_root() {
        let mut w = base();
        w.h_root = Some((5_000, 6_000));
        misses(w, "i.d: H=2 a root at 5000");
    }

    #[test]
    fn r2x_eio_outside_class() {
        let mut w = base();
        w.designation = Some(false);
        let f = w.judge();
        assert_eq!(f.i4.len(), 1, "{:?}", f.i4);
        assert_eq!(f.i4_r2_dark_holder, 0);
        // (Not the class: no miss is kept for it.)
        assert!(f.r2_misses.is_empty() && f.r2_classes.is_empty());
        assert!(!f.i4[0].contains("r2-dark-holder"), "{}", f.i4[0]);
    }

    /// Review N1: the label is checked, even though `end_of_run` judges an
    /// `isolated-from-s3` rid first.
    #[test]
    fn r2x_eio_isolated_from_s3_label() {
        let mut w = base();
        w.isolated_s3_label = true;
        misses(w, "ii: the EIO is isolated-from-s3");
    }

    #[test]
    fn r2x_first_in_doubt_not_the_unsettled_one() {
        let mut w = base();
        w.in_doubt_ticks = vec![8, 10];
        misses(w, "ii: 0 unsettled EIO(s) of the rid on node 3 at tick 8");
    }

    /// Review N3: two unsettled `EIO`s at the one tick.
    #[test]
    fn r2x_two_matching_unsettled() {
        let mut w = base();
        w.unsettled_ticks = vec![10, 10];
        misses(w, "ii: 2 unsettled EIO(s)");
    }

    #[test]
    fn r2x_visible_elsewhere_before_back() {
        let mut w = base();
        w.seen = vec![(1, 9_000), (3, 16_980)];
        misses(
            w,
            "iv: node 1 had the outcome at 9000, before H=2 was back at 16850",
        );
        // Seen at the instant H is back: classified (review N3).
        let mut w = base();
        w.seen = vec![(1, 16_850)];
        classified(w);
    }

    #[test]
    fn r2x_in_log_before_back() {
        let mut w = base();
        w.seen.clear();
        w.archived_at = Some(9_000);
        misses(w, "iv: the log had the outcome at 9000");
    }

    #[test]
    fn r2x_never_back() {
        let mut w = base();
        w.heal = None;
        misses(w, "iv: H=2 never back");
    }

    #[test]
    fn r2x_unwatched() {
        let mut w = base();
        w.watch_from = Some(EXEC + 1);
        misses(w, "iv: the rid's watch");
        let mut w = base();
        w.watch_from = None;
        misses(w, "iv: the rid's watch None");
    }

    /// Review S6: the landed row is H's generation's.
    #[test]
    fn r2x_landed_under_another_gen() {
        let mut w = base();
        w.landed_origin = (0, 0);
        misses(w, "iv: the landed row's origin Some((0, 0))");
    }

    /// Review M1, clause (v): an answer with the outcome reached R inside
    /// `[t_exec, t_eio]` (both ends); one after the `EIO` does not count.
    #[test]
    fn r2x_answer_delivered() {
        let mut w = base();
        w.replies = vec![(5_000, 2, 3)];
        misses(
            w,
            "v: node 2's answer with the outcome reached node 3 at 5000",
        );
        let mut w = base();
        w.replies = vec![(EIO, 2, 3)];
        misses(
            w,
            "v: node 2's answer with the outcome reached node 3 at 13860",
        );
        let mut w = base();
        w.replies = vec![(EIO + 1, 2, 3), (6_000, 2, 1)];
        classified(w);
        // H's `Held` (it ran the op) counts; the root's `Held` of the
        // settle does not.
        let mut w = base();
        w.replies_said = vec![(7_000, 2, 3, false)];
        misses(
            w,
            "v: node 2's answer with the outcome reached node 3 at 7000",
        );
        let mut w = base();
        w.replies_said = vec![(7_000, 1, 3, false)];
        classified(w);
        // Code review SHOULD-1: in the F tail the root holds the row before
        // the `EIO`; its `Held` ("it ran") then counts, before it does not.
        let mut w = base();
        w.heal = Some(13_700);
        w.seen = vec![(1, 13_750), (3, 13_800)];
        w.replies_said = vec![(13_800, 1, 3, false)];
        misses(
            w,
            "v: node 1's answer with the outcome reached node 3 at 13800",
        );
        let mut w = base();
        w.heal = Some(13_700);
        w.seen = vec![(1, 13_750), (3, 13_800)];
        w.replies_said = vec![(13_740, 1, 3, false)];
        classified(w);
        // Code review SHOULD-3: the window starts at 0, not at the run.
        let mut w = base();
        w.replies = vec![(EXEC - 1, 2, 3)];
        misses(
            w,
            "v: node 2's answer with the outcome reached node 3 at 999",
        );
    }

    /// The split moves I4's late landing only: a settled (`Abandoned`)
    /// answer of the rid that lands stays a violation.
    #[test]
    fn r2x_settled_landing_stays_a_violation() {
        let mut w = base();
        w.abandoned_ack = true;
        let f = w.judge();
        assert_eq!(f.i4.len(), 1, "{:?}", f.i4);
        assert!(f.i4[0].starts_with("I4: rid "), "{}", f.i4[0]);
        assert_eq!(f.i4_r2_dark_holder, 1);
    }

    /// Review N3: a classified rid that never lands counts nothing (and is
    /// not classified: no landed row of `g`); one that is also
    /// `isolated-from-s3` is counted there, once.
    #[test]
    fn r2x_unlanded_and_isolated_from_s3_count_once() {
        let mut w = base();
        w.r_lands = false;
        let f = w.judge();
        assert!(f.i4.is_empty(), "{:?}", f.i4);
        assert_eq!(f.i4_r2_dark_holder, 0);
        let mut w = base();
        w.isolated_from_s3_rid = true;
        let f = w.judge();
        assert!(f.i4.is_empty(), "{:?}", f.i4);
        assert_eq!((f.i4_isolated_from_s3, f.i4_r2_dark_holder), (1, 0));
    }

    /// R2X (2.2, 2.3, review M5): a run starts the watch and stamps every
    /// other store that already holds the outcome, a down node's included;
    /// a later store change is stamped when it is seen; the executor's own
    /// store never is; the watch stops (its record stays) once every other
    /// store has an entry.
    #[test]
    fn r2x_watch_stamps_the_stores_that_hold_the_row() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .expect("runtime");
        rt.block_on(async {
            let o = Oracles::new(Bucket::new(1, (0, 0)));
            assert_eq!(o.reach.now_ms(), 0);
            let metas: Vec<Arc<Meta>> = (1..=3u64)
                .map(|id| {
                    let m = Meta::open_in_memory().expect("meta");
                    m.set_node_prefix(id).expect("prefix");
                    let m = Arc::new(m);
                    o.register(id, m.clone());
                    m
                })
                .collect();
            let r = rid(3, 22);
            let run = |m: &Meta, name: &str| {
                let op = MutateOp::Create {
                    parent: ROOT_INO,
                    name: name.into(),
                    ino: m.allocate_ino(ROOT_INO).expect("ino"),
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                };
                constellation_meta::execute_mutate(m, &op, Some(r)).expect("execute");
            };
            // Node 1 (down or not: its store is scanned) holds it already.
            run(&metas[0], "a");
            tokio::time::advance(std::time::Duration::from_millis(1_000)).await;
            run(&metas[1], "b");
            o.note_peer_exec(2, 3, r, G);
            let exec = PeerExec {
                holder: 2,
                from: 3,
                rid: r,
                routed_gen: G,
                at_ms: 1_000,
            };
            assert_eq!(o.peer_execs.lock().unwrap().get(&r), Some(&vec![exec]));
            let seen = |o: &Oracles| o.outcome_seen.lock().unwrap().get(&r).cloned();
            assert_eq!(seen(&o), Some(BTreeMap::from([(1, 1_000)])));
            assert_eq!(o.r2_watch.lock().unwrap().get(&r), Some(&(2, 1_000, true)));
            tokio::time::advance(std::time::Duration::from_millis(500)).await;
            o.r2_note_store(2, &metas[1]);
            o.r2_note_store(3, &metas[2]);
            assert_eq!(seen(&o), Some(BTreeMap::from([(1, 1_000)])), "not yet");
            run(&metas[2], "c");
            o.r2_note_store(3, &metas[2]);
            assert_eq!(
                seen(&o),
                Some(BTreeMap::from([(1, 1_000), (3, 1_500)])),
                "the holder's store is never stamped"
            );
            assert_eq!(o.r2_watch.lock().unwrap().get(&r), Some(&(2, 1_000, false)));
            assert_eq!(o.r2_watch_from(r), Some((2, 1_000)));
            // Code review MUST-1: a store holding a refusal of the rid (a
            // root that decided it while H was dark, unshipped) holds its
            // outcome: stamped at the run, and no run is noted for a
            // forward that reaches such a store.
            let refused = rid(3, 23);
            metas[0]
                .journal_refusal(refused, Code::Exists, None)
                .expect("refusal");
            assert!(holds_outcome(&metas[0], refused));
            assert!(!holds_outcome(&metas[2], refused));
            o.note_peer_exec(2, 3, refused, G);
            assert_eq!(
                o.outcome_seen.lock().unwrap().get(&refused).cloned(),
                Some(BTreeMap::from([(1, 1_500)]))
            );
        });
    }

    /// The predicate reads no fault flag or probe (spec 4.4, last row).
    #[test]
    fn r2x_reads_no_fault_flag() {
        let check = include_str!("check.rs");
        let start = check.find("pub fn r2_dark_holder").expect("the predicate");
        let body = &check[start..];
        let body = &body[..body.find("\n}\n").expect("its end")];
        for word in ["dark_fired", "DarkArm", "R2Probe", "FaultKind", "DarkFire"] {
            assert!(!body.contains(word), "r2_dark_holder reads {word}");
        }
    }
}
