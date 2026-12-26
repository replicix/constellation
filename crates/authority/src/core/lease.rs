//! The lease view and keeper state, as pure data with pure decisions
//! (`cli::lease::LeaseView` + `LeaseKeeper` minus their S3 calls, which
//! the job machine in `jobs.rs` issues as actions).
//!
//! Time is an input everywhere: expiry, the dwell and grace clocks and the
//! handoff pause compare against the `now` the core was handed, never a
//! wall clock. `Lease` objects are built here with that same `now`, so the
//! simulation's paused clock governs expiry end to end.

use super::Config;
use crate::ids::{Epoch, HonourMs, NodeId, Now, OpId, WaitMs};
use replicix_objcas::lease::LEASE_VERSION;
use replicix_objcas::{AckPolicy, Lease, LeaseTag, RenewalKey};

/// Plan 30 §M3b: a won lease whose takeover gate has not completed. While
/// pending the view is closed to every new mutation and nothing ships.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PendingGate {
    pub epoch: Epoch,
    /// The lease came from another node (or is re-adopted after a restart,
    /// M4): strand what the epoch supersedes before replaying.
    pub takeover: bool,
    /// The epoch marker is durable (or none is needed).
    pub marker_shipped: bool,
    /// M13: every older epoch's inbox batch has been executed and deleted
    /// (or the inbox is off).
    pub drained: bool,
    /// Plan 30 §M9: this tenure took its lease over by permit (a sealed
    /// backup's or an `ack=s3` fast takeover), whatever this node's clock
    /// says of the old expiry (plan 43 C7-H2: that is a stamp of another
    /// node's clock and is not kept).
    pub fast_prev: bool,
    /// Plan 30 §M9: this node backed the predecessor at this epoch and
    /// must apply what is left of its backup tail before its view opens
    /// (`None` once applied, or when it backed nobody).
    pub backup_tail_epoch: Option<Epoch>,
    /// Plan 30 §M9: the gate's journal work is done — the marker landed,
    /// the backup tail and the stranded replays are journaled — and only
    /// the read-delegation quarantine or the kernel drain keeps the view
    /// closed. What is journaled ships meanwhile (`ship_epoch`): the
    /// re-shipped tail is what makes the predecessor's acknowledgements
    /// durable again, and a successor that crashed during a multi-second
    /// horizon wait lost it (backup-strict seed 1328).
    pub shippable: bool,
    /// Brehold: a gate that only fences. A tenure whose takeover gate was
    /// still pending when its epoch closed (or restarted) is held again
    /// with this one: the gate's journal work (marker, strand, tail) cannot
    /// run inside an epoch, and the re-claim after the epoch's close redoes
    /// it all through a fresh gate (`Plan::Claim` takeover). Nothing in the
    /// gate machinery drives it (`complete_gate` waits, no marker is issued,
    /// no drain is read); only a close, a loss or the re-claim ends it.
    pub fence_only: bool,
}

impl PendingGate {
    /// The gate a node holds again with while its takeover gate of `epoch`
    /// is owed ([`Self::fence_only`]).
    pub fn fence_only(epoch: Epoch) -> Self {
        Self {
            epoch,
            takeover: true,
            marker_shipped: false,
            drained: false,
            fast_prev: false,
            backup_tail_epoch: None,
            shippable: false,
            fence_only: true,
        }
    }
}

/// Plan 43 C7b: this node's observation of the lease object's renewal key:
/// the key, the wait-clock instant it was first seen (the handling time of
/// the first read that showed it: never a GET's send time, a renewal can
/// land between the send and S3 serving the read), and the latest body and
/// tag read with it.
#[derive(Clone, Debug)]
pub struct LeaseObs {
    pub key: RenewalKey,
    pub since: WaitMs,
    /// The latest read (or own CAS answer) that showed this key.
    pub read_at: WaitMs,
    pub body: Lease,
    pub tag: Option<LeaseTag>,
}

/// What the lease object allows this node to do (`LeaseKeeper::classify`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Plan {
    /// Already ours and still valid.
    Held,
    /// No lease object: create-if-absent.
    Create,
    /// Claimable. `takeover`: the CAS must be preceded by a tail to head
    /// and followed by the gate (a genuine change of hands, or M4's
    /// re-adoption of our own live lease after a restart). `marker`: the
    /// previous holder did not release, so the new tenure opens with an
    /// epoch-marker segment.
    Claim {
        prev: Lease,
        tag: LeaseTag,
        takeover: bool,
        marker: bool,
    },
    /// Plan 43 C1-3: the lease may be claimed, but its group may hold rows
    /// it acknowledged that nobody has shipped (listed backups, or a tail
    /// its tenure re-ships: `Lease::inherited_tail`), and this node holds
    /// none of them: the claim first fetches the sealed tail from one
    /// member (`SealTail`, a `(node, epoch, config_version)` each) and waits
    /// while none answers (G4). The claim that follows is `Claim { prev,
    /// tag, takeover: true, marker: true }` on the tag read here.
    FetchTail {
        prev: Lease,
        tag: LeaseTag,
        sources: Vec<(NodeId, Epoch, u64)>,
    },
    /// A live foreign holder.
    Busy {
        holder: NodeId,
        epoch: Epoch,
        prev: Lease,
        tag: LeaseTag,
        /// Plan 43 C7b: when this node's own observation of the lease lets
        /// it claim it (or lets its permit stand), on the wait clock: the
        /// next read is worth making then, not before (`None`: nothing to
        /// wait for, or no way to know).
        retry_at: Option<WaitMs>,
    },
    /// Deposed, or takeover impossible in single-writer mode: nothing to
    /// do but wait.
    Refused(&'static str),
}

/// What this node's own CASes may still make of the lease object
/// ([`LeaseState::reach`]).
#[derive(Debug, Clone)]
struct Reach {
    /// The wall end of the object the last of them replaces (`None`: it
    /// creates one).
    over: Option<i64>,
    epoch: Epoch,
    /// The latest wall end sent at `epoch`.
    end: i64,
    /// The last of them.
    op: OpId,
}

#[derive(Debug, Clone, Default)]
pub struct LeaseState {
    /// The lease we believe we hold, with the tag to swap it.
    pub held: Option<(Lease, LeaseTag)>,
    /// The CASes sent that move the lease on: a renewal, a claim
    /// ([`Self::reach`]). It outlives `held`: what was sent may land after an
    /// epoch's close let the lease go.
    sent: Option<Reach>,
    /// `sent` without the last of them.
    sent_before: Option<Reach>,
    /// Plan 46 M1.1 step 4: the `config_version` of the lease this node last
    /// held or was granted (0: never). A row journaled while the replica
    /// still has the holder's epoch but `held` is not set (a claim being
    /// adopted, a lease lost before the replica let go) belongs to that
    /// tenure's configuration, not to version 0.
    pub last_config_version: u64,
    pub held_since: Option<WaitMs>,
    pub wanted: Vec<NodeId>,
    pub wanted_since: Option<WaitMs>,
    /// The wanters an inbox batch named (`note_wanted`), with when each
    /// last did. Unlike a name in the lease body, which stays until its
    /// owner withdraws it, a batch is a live signal: it ends when the
    /// batches stop (`expire_noted`).
    pub wanted_noted: Vec<(NodeId, WaitMs)>,
    /// Plan 46 M1.2 step 7 (c3-spec D6): the holder of the lease this node's
    /// last claim took over (`None`: a create, or a claim of its own lease).
    /// A generation this root inherits with no recorded backup seals it.
    pub prev_holder: Option<NodeId>,
    /// Deposed: never ship under the old epoch again until recovered.
    pub lost: bool,
    /// After a deposition, the epoch below which own unshipped work is
    /// stranded (`u64::MAX` when unknown: a persisted deposition).
    pub lost_floor: Epoch,
    /// `Core::begin_handoff_pause`: new local mutations and acquisitions closed until here (wait
    /// clock); shipping under a held lease is not.
    pub pause_until: WaitMs,
    /// A release/handoff is in its final flush + CAS section.
    pub releasing: bool,
    pub gate: Option<PendingGate>,
    /// Plan 43 C1-3: the highest epoch this node sealed (set by the core
    /// before it classifies: `BackupState::sealed`). A node that sealed its
    /// own epoch (a holder asked for its tail by a claimant) never revives
    /// it: it claims its own lease as a takeover, at the next epoch: at once
    /// when the lease has moved off every key a sealer read (that claim can
    /// no longer land, `sealer_doomed`), otherwise once it can be claimed
    /// like another node's, by TTL (D7).
    pub sealed_own: Epoch,
    /// ADR-51: the claim in hand lands above this epoch (an epoch a hold
    /// journaled under the tenure it takes over): set by the claim before it
    /// grants itself a lease, 0 otherwise.
    pub claim_floor: Epoch,
    /// The lease of this node a continuation epoch carried: its epoch and the
    /// latest wall end carried ([`Self::wall_end`]). `(0, _)`: none.
    pub carried_end: (Epoch, i64),
    /// The renewal keys the claimants that sealed this node's own epoch
    /// read (`BackupState::sealer_keys`, set with `sealed_own`); empty after
    /// a restart.
    pub sealer_keys: Vec<RenewalKey>,
    /// When (this node's wait clock) it last answered such a seal
    /// (`BackupState::sealer_at`).
    pub sealer_at: WaitMs,
    /// b677: `BackupState::deposed_mark`, set with `sealed_own`.
    pub deposed_mark: Epoch,
    /// Plan 43 C1-3: the group's tails this node holds a copy of, as
    /// `(holder, epoch)`: its backup role's, and `(this node, epoch)` for
    /// each member copy it keeps (set by the core before it classifies). A
    /// listed backup that holds the tail of the lease it claims, and a
    /// self-sealed holder with its own copy, need no fetch.
    pub tail_held: Vec<(NodeId, Epoch)>,
    pub last_write: WaitMs,
    /// `ForwardState::cached_holder` (from `NotHolder` redirects and
    /// lease reads).
    pub cached_holder: Option<NodeId>,
    /// The instant the evidence behind `cached_holder` was taken: the send
    /// time of the lease read that named it, or the time a holder signal
    /// ([`Self::name_holder`]) was heard. A lease read sent before it is
    /// older than what this node knows and does not replace the holder.
    pub cached_at: Option<HonourMs>,
    /// The send time of the lease read being handled ([`Core::on_s3`] sets
    /// it for the one handler it dispatches to), which `note_object` dates
    /// its evidence with.
    pub reading_sent: Option<HonourMs>,
    /// Whether the lease read being handled left the lease claimable on this
    /// node's observation (released, fenced, run out): [`Core::on_s3`] sets
    /// it with `reading_sent`. Such a body confirms no holder.
    pub reading_claimable: bool,
    /// The holder the last landed lease read named, with its send time.
    pub read_named: Option<(NodeId, HonourMs)>,
    /// Lease reads the stale-read guard dropped: a body of an older epoch
    /// than the last seen (rule a), and a read sent before the cached
    /// holder's evidence that named another holder (rule b).
    pub guard_drops_epoch: u64,
    pub guard_drops_sent: u64,
    /// Lease reads of an older renewal of the tenure last seen (rule c): the
    /// last seen body was kept.
    pub guard_keeps_renewal: u64,
    /// The last lease object read from S3, for `AcquireProgress`-style
    /// progress detection and the cached holder (what `obs.body` holds,
    /// plus whatever `note_object` cached without an observation).
    pub last_seen: Option<Lease>,
    /// Plan 43 C7b: this node's observation of the lease's renewal key (see
    /// [`LeaseState::observe`]). The only basis on which a claimant judges
    /// a foreign lease live or run out: never the holder's wall expiry
    /// against this node's clock. A restart starts with none (a new process
    /// is a cold claimant: one TTL after its first read).
    pub obs: Option<LeaseObs>,
    /// Continuation-epoch local authority (DESIGN.md §5.3): no S3 lease
    /// object, writes journal locally, nothing ships until the epoch
    /// closes.
    epoch_hold: Option<Epoch>,
    /// Plan 30 §M9: this node may take over the live lease `(epoch,
    /// holder)` before it expires — it sealed that epoch as a listed
    /// backup, or the tenure's `ack_policy` is `S3` and the holder has
    /// gone silent. Checked against the lease object at classification
    /// (the object is the truth; this is only the permit to try).
    pub takeover_permit: Option<(Epoch, NodeId)>,
    /// Plan 30 §M9: a takeover CAS whose outcome is unknown (the request
    /// failed: it may have applied — S3's "applied, then timed out"):
    /// the epoch it claimed and the lease it replaced. A later
    /// acquisition that finds this node's own lease at that epoch is the
    /// same takeover landing, and the replaced lease stays its
    /// predecessor (backup-crash-slow seed 603631: re-adopted as a plain
    /// own-lease claim, the tenure skipped the sealed backup's tail).
    pub ambiguous_claim: Option<(Epoch, Lease)>,
    /// Plan 31 C8: a forward-only (or suspended) node gives the lease back
    /// once idle, whether or not anyone asked for it (`wants_handoff`).
    pub release_when_idle: bool,
    /// The held lease is this node's own pre-cut lease, re-claimed after a
    /// continuation epoch's close (`Core::epoch_tenure_resumed`). The
    /// epoch's flush keeps such a lease when nobody wants it, instead of
    /// giving it away: the next cut would form an epoch with no lease and
    /// refuse every write `EROFS` (`stress-ng-fs-faults`). False whenever
    /// `held` is cleared or another lease is adopted.
    pub resumed_tenure: bool,
    /// Plan 43 C7-F F-a0 L3: reconfiguration CASes that failed with their
    /// outcome unknown (an answer lost: each may have landed) while this
    /// version was held: S3 may hold one of them instead. Until a version
    /// is next adopted from S3 (`renewed`: a renewal, a re-read, a mark
    /// CAS; `adopt`), which settles the question. A read of the held version
    /// itself does not, whatever its `wanted_by` and its tag: the CAS may
    /// land later.
    pub reconfig_doubt: Option<ReconfigDoubt>,
    /// Counts every change of the held body (adoption, renewal, release,
    /// loss): a lease read issued at one count and answered at the same one
    /// was sent after the held body was taken, so S3 held it (or a newer one)
    /// when the read was served (`Self::older_read`).
    held_gen: u64,
}

/// What the reconfigurations in doubt (`LeaseState::reconfig_doubt`) may
/// have put in S3, summed over every one since the held version was
/// adopted (a retry conditioned on the same version may land instead of
/// an earlier one).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReconfigDoubt {
    /// One of them makes the tenure sealable without marking it: the
    /// tenure counts as unmarked (`Core::reconfig_in_doubt`).
    pub unmarked_sealable: bool,
    /// Every node one of them lists as a backup: any of them may seal
    /// this tenure with its tail, so an acknowledgement rests on each as
    /// on a committed backup (`Core::durable_jseq`).
    pub backups: Vec<NodeId>,
    /// Plan 43 C1-1: the backup set of every one of them, an empty one
    /// (a removal of the last backup) included, each a constraint of its
    /// own on what an acknowledgement rests on
    /// (`Core::ack_constraint_sets`). `backups` is who may seal.
    pub sets: Vec<Vec<NodeId>>,
}

/// Whether the two lease bodies differ in the nodes they name as waiting
/// (`wanted_by`) or retired at most. A waiter withdraws and brings the earlier
/// body back, tag and all: a write over that body may still land then, also
/// one answered with a conflict (the store's client sends a request again, and
/// the answer is the last one's). No other change is ever undone: a renewal
/// or a claim has a new [`Lease::renewal_key`], a release ends the tenure, and
/// the rest has a new `config_version`.
pub(super) fn same_but_for_names(a: &Lease, b: &Lease) -> bool {
    a.renewal_key() == b.renewal_key() && a.config_version == b.config_version
}

/// Whether `read` is `body`, or `body` after changes that are no renewal, claim
/// or release: names ([`same_but_for_names`]), and the holder's own, which raise
/// `config_version` (no other node does).
pub(super) fn not_renewed_since(read: &Lease, body: &Lease) -> bool {
    read.renewal_key() == body.renewal_key() && read.config_version >= body.config_version
}

impl LeaseState {
    /// `sent`, a change of the held lease with a new `config_version` (a
    /// reconfiguration, a mark's clear), may still land: the held version is
    /// the one it replaces.
    pub(crate) fn change_may_land(&self, sent: &Lease) -> bool {
        self.held.as_ref().is_some_and(|(held, _)| {
            held.renewal_key() == sent.renewal_key() && held.config_version < sent.config_version
        })
    }

    pub fn epoch(&self) -> Option<Epoch> {
        self.epoch_hold
            .or_else(|| self.held.as_ref().map(|(l, _)| l.epoch))
    }

    /// The epoch of the S3 lease this node holds, `None` without one or
    /// under a continuation-epoch hold (whose epoch is adopted without a
    /// CAS, not a lease some holder won): what a generation number is
    /// minted in (ADR-43), one holder per lease epoch.
    pub fn held_epoch(&self) -> Option<Epoch> {
        if self.epoch_hold.is_some() {
            return None;
        }
        self.held.as_ref().map(|(l, _)| l.epoch)
    }

    /// The continuation-epoch hold's epoch, if one is in force.
    pub fn epoch_hold(&self) -> Option<Epoch> {
        self.epoch_hold
    }

    /// Continuation-epoch local authority is in force.
    pub fn epoch_held(&self) -> bool {
        self.epoch_hold.is_some()
    }

    /// `LeaseKeeper::adopt_epoch_hold`: epoch-local authority without an
    /// S3 CAS.
    pub fn adopt_epoch_hold(&mut self, now: Now, epoch: Epoch) {
        self.lost = false;
        self.lost_floor = 0;
        self.epoch_hold = Some(epoch.max(1));
        self.cached_holder = None;
        self.last_write = now.wait;
    }

    /// `LeaseKeeper::release_local`: the epoch closed; whatever S3 lease
    /// this node had is forgotten locally (re-adopted through the gate
    /// by the next acquisition, M4).
    pub fn release_local(&mut self) {
        self.epoch_hold = None;
        self.held = None;
        self.resumed_tenure = false;
        self.held_gen += 1;
        self.held_since = None;
        self.gate = None;
        self.releasing = false;
    }

    /// Plan 43 C7-H1 (R6): the end of this node's own lease on its
    /// **honour** clock, from the body it holds (`Lease::holder_expires_ms`).
    /// `Some` only for a body this process wrote (`holder == node_id`,
    /// `holder_clock == cfg.clock_id`, an end set): the anchor travels in the
    /// body, so every adoption of one needs no bookkeeping. A body of an
    /// earlier incarnation of this node, or another node's, carries another
    /// clock's reading and means nothing here: `None` is "not usable" and
    /// "renew now" until this node's next own CAS writes fresh fields (a
    /// restarted holder re-adopts through a claim CAS, which does). Every
    /// decision on the lease's own window (`usable`, `holds_unexpired`,
    /// `renew_due`, the grant and lock caps) reads this, never
    /// `expires_unix_ms`: a backward wall step must not extend what the
    /// holder honours, and a forward one ends it with the honour clock.
    pub fn honour_until(&self, cfg: &Config) -> Option<HonourMs> {
        let (lease, _) = self.held.as_ref()?;
        honour_end_of(lease, cfg)
    }

    /// Plan 43 C7-H1 (R7): the end of this node's own lease on its **wait**
    /// clock, from the body it holds (`Lease::holder_wait_ms`; the same
    /// conditions as [`Self::honour_until`]): what its heartbeats name, so
    /// that a successor that seals it places the lease's end by a
    /// difference on a clock no wall step moves. Never used to judge what
    /// this holder honours (that is the honour end).
    pub fn wait_until(&self, cfg: &Config) -> Option<WaitMs> {
        let (lease, _) = self.held.as_ref()?;
        wait_end_of(lease, cfg)
    }

    /// What is left of the held lease on the honour clock (`None`: no
    /// honour end, see [`Self::honour_until`]; negative: lapsed).
    pub fn honour_left_ms(&self, now: Now, cfg: &Config) -> Option<i64> {
        self.honour_until(cfg).map(|h| h.since(now.honour))
    }

    /// `LeaseView::usable`: held, not lost, and enough margin left.
    pub fn usable(&self, now: Now, cfg: &Config) -> bool {
        if self.lost {
            return false;
        }
        if self.epoch_hold.is_some() {
            return true;
        }
        self.honour_left_ms(now, cfg)
            .is_some_and(|left| left > cfg.expiry_margin_ms as i64)
    }

    /// EC2 follow-up 3a: this node holds the lease and it has not
    /// expired — though it may be inside its expiry margin (a renewal in
    /// flight on a slow S3), where nothing new is admitted. Its backups
    /// keep hearing from it meanwhile.
    pub fn holds_unexpired(&self, now: Now, cfg: &Config) -> bool {
        !self.lost
            && self.epoch_hold.is_none()
            && self.honour_left_ms(now, cfg).is_some_and(|left| left > 0)
    }

    /// `LeaseView::fenced`: a release in its final section, or the
    /// takeover gate pending. A peer's forwarded op is answered `Busy`.
    pub fn fenced(&self) -> bool {
        self.releasing || self.gate.is_some()
    }

    /// `LeaseView::open_for_new_mutation`.
    pub fn open_for_new_mutation(&self, now: Now, cfg: &Config) -> bool {
        if self.fenced() {
            return false;
        }
        if self.epoch_hold.is_some() {
            return self.usable(now, cfg);
        }
        now.wait >= self.pause_until && self.usable(now, cfg)
    }

    /// `LeaseView::new_mutation_epoch`: the epoch a new local mutation
    /// admitted right now executes under.
    pub fn new_mutation_epoch(&self, now: Now, cfg: &Config) -> Option<Epoch> {
        self.open_for_new_mutation(now, cfg)
            .then(|| self.epoch())
            .flatten()
    }

    /// `LeaseKeeper::ship_epoch`: the epoch to stamp into a segment, or
    /// none when this node may not ship (no lease, expired, deposed, gate
    /// pending). Deliberately blind to the handoff pause and the releasing
    /// flag: the drain those exist for must still ship.
    pub fn ship_epoch(&self, now: Now, cfg: &Config) -> Option<Epoch> {
        if self.lost || self.gate.is_some() {
            return None;
        }
        self.usable(now, cfg).then(|| self.epoch()).flatten()
    }

    /// Plan 30 §M9: `ship_epoch` for the shipper alone — also while a
    /// gate whose journal work is done waits out the read-delegation
    /// quarantine (`PendingGate::shippable`). Nothing else (forwards,
    /// handoffs, the inbox, backups, streams) opens before the gate.
    pub fn journal_ship_epoch(&self, now: Now, cfg: &Config) -> Option<Epoch> {
        if self.lost || self.gate.as_ref().is_some_and(|g| !g.shippable) {
            return None;
        }
        self.usable(now, cfg).then(|| self.epoch()).flatten()
    }

    pub fn is_paused_for_handoff(&self, now: Now) -> bool {
        self.pause_until > now.wait
    }

    pub fn touch(&mut self, now: Now) {
        self.last_write = now.wait;
    }

    /// `LeaseKeeper::wants_handoff`: dwell and wanted timers alone justify
    /// handing the lease back.
    ///
    /// Plan 31 C8: a forward-only node needs nobody to ask — it hands the
    /// lease back once it has held it for the dwell and written nothing
    /// for as long (`release_when_idle`).
    pub fn wants_handoff(&self, now: Now, cfg: &Config) -> bool {
        let dwelt = self
            .held_since
            .is_some_and(|since| now.wait.since(since) >= cfg.dwell_ms as i64);
        if self.epoch_hold.is_some() || self.held.is_none() || !dwelt {
            return false;
        }
        if self.release_when_idle && now.wait.since(self.last_write) >= cfg.dwell_ms as i64 {
            return true;
        }
        // Single-writer mode: no wanter can claim the lease once it is
        // released (`classify` refuses a takeover of another node's lease,
        // released or not), so handing it over to one left nobody holding
        // it — the wanter's writes, which reached this node through the
        // inbox until then, waited for the lease until their deadline.
        // Sustained inbox demand under load was enough to ask for it.
        !cfg.single_writer
            && !self.wanted.is_empty()
            && (now.wait.since(self.last_write) >= cfg.idle_release_ms as i64
                || self
                    .wanted_since
                    .is_some_and(|since| now.wait.since(since) >= cfg.wanted_grace_ms as i64))
    }

    /// `LeaseKeeper::idle_release_due`.
    pub fn idle_release_due(&self, now: Now, cfg: &Config, drained: bool, held_back: u64) -> bool {
        drained && !(cfg.keep_lease_while_held && held_back > 0) && self.wants_handoff(now, cfg)
    }

    /// Plan 30 §M9: whether the permit lets this node claim `prev` now.
    /// A sealed backup may claim the epoch it sealed while it is still
    /// listed; under `ack_policy = S3` any peer may claim once the holder
    /// has not renewed for `backup_takeover_ms` (a renewal within that
    /// window is proof of S3 liveness, and a merely P2P-partitioned
    /// holder keeps its lease).
    fn permit_allows(&self, now: Now, cfg: &Config, prev: &Lease, sealed_epoch: Epoch) -> bool {
        let Some((epoch, holder)) = self.takeover_permit else {
            return false;
        };
        if prev.epoch != epoch || prev.holder != holder || holder == cfg.node_id {
            return false;
        }
        match prev.ack_policy {
            AckPolicy::Backup => prev.backups.contains(&cfg.node_id) && sealed_epoch >= prev.epoch,
            // Plan 43 C7b: "no renewal for `backup_takeover_ms`" on this
            // node's own observation of the key (liveness only: the
            // log-slot CAS fences the old holder whatever this says).
            AckPolicy::S3 => self.obs_waited_for(prev, now, cfg.backup_takeover_ms),
            AckPolicy::Local => false,
        }
    }

    /// The nodes that may hold the tail of `prev`'s group, with the epoch and
    /// the configuration version to ask each for.
    pub(crate) fn tail_sources(prev: &Lease, sealed_own: bool) -> Vec<(NodeId, Epoch, u64)> {
        let mut sources = vec![(prev.holder, prev.epoch, prev.config_version)];
        // (This node has no row of the epoch that it sealed. Its "no row" is
        // no answer for the older tail that its lease names.)
        if sealed_own
            && prev.backups.is_empty()
            && prev
                .inherited_tail
                .as_ref()
                .is_some_and(|t| t.epoch < prev.epoch)
        {
            sources.clear();
        }
        match &prev.inherited_tail {
            Some(t) if prev.backups.is_empty() => {
                // A tail of the lease's own epoch (a restart re-adoption,
                // `Core::own_group_tail`): the holder may have brought its
                // members up again since, at that epoch, and a member answers
                // only a version at or above the one it backs (D8). Asked at
                // the version this read saw, which is at least that.
                let cv = if t.epoch == prev.epoch {
                    prev.config_version.max(t.config_version)
                } else {
                    t.config_version
                };
                sources.extend(t.members.iter().map(|m| (*m, t.epoch, cv)));
            }
            _ => {
                let backup = |b: &NodeId| (*b, prev.epoch, prev.config_version);
                sources.extend(prev.backups.iter().map(backup));
            }
        }
        sources.dedup();
        sources
    }

    /// `LeaseKeeper::classify` over an already-read lease object.
    /// `sealed_epoch`: the highest epoch this node sealed as a backup
    /// (plan 30 §M9), 0 when none.
    pub fn classify(
        &self,
        now: Now,
        cfg: &Config,
        object: Option<(Lease, LeaseTag)>,
        sealed_epoch: Epoch,
    ) -> Plan {
        if self.lost {
            return Plan::Refused("deposed; refusing to reacquire before recovery");
        }
        let Some((prev, tag)) = object else {
            return Plan::Create;
        };
        if prev.retired.contains(&cfg.node_id) {
            // Plan 30 §M10: an admin `leave --node-id` fenced this lease
            // against this node; it never holds it again.
            return Plan::Refused("retired by an admin leave (the lease is fenced against us)");
        }
        // Plan 43 C1-3 (D7): this node's own lease whose epoch this node
        // sealed (it was asked for its tail and gave it): the epoch is
        // never revived; the lease is claimed like another node's, once it
        // can be (or at once, `sealer_doomed`), as a takeover at the next
        // epoch.
        let sealed_own = prev.holder == cfg.node_id && self.sealed_own >= prev.epoch;
        // Amends D7 (plan 43 Q13, ADR-33): a self-sealed holder whose lease
        // moved off every key a sealer read claims at once.
        let sealer_doomed = self.sealer_doomed(&prev, cfg)
            || self.sealer_overdue(&prev, now, cfg)
            || self.deposition_doomed(&prev, cfg);
        if prev.holder == cfg.node_id && !prev.released && !sealed_own {
            // Plan 43 C7b: the own body's end is on this node's honour
            // clock (a mixed compare of the body's wall stamp is gone).
            if self.held.is_some() && honour_end_of(&prev, cfg).is_some_and(|h| now.honour < h) {
                return Plan::Held;
            }
            if self.held.is_none() {
                // Our own lease that we do not track: a restart, or a CAS
                // whose reply was lost. M4: gated like a takeover (the
                // tail to head, the epoch marker, the strand and replay),
                // **whatever the wall clock says of its expiry** (plan 43
                // C7a: plan 30's rule had no expiry condition; the port
                // narrowed it to a lease the wall read as live, and a
                // forward step of the wall, or a restart after the expiry,
                // re-claimed without the gate).
                return Plan::Claim {
                    prev,
                    tag,
                    takeover: true,
                    marker: true,
                };
            }
        }
        let permitted = self.permit_allows(now, cfg, &prev, sealed_epoch);
        // Plan 43 C7b: the observation rule. This node never compares the
        // holder's wall expiry with its own clock: it claims by TTL once a
        // read at `t1` still shows the key it first saw at `t0` and `t1 >=
        // t0 + ttl` on its WAIT clock (the holder's own TTL, from the body),
        // CAS-ing on that read's tag. Why that is safe for any offset: the
        // holder honours key K only until `honour(send_K) + ttl`, which by
        // the readings' P3 is no later than true `T(send_K) + ttl`; `t0` is
        // after K landed, so after `send_K`; by P2 `t1 >= t0 + ttl` on WAIT
        // is at least `ttl` of true time; so K's window is over. A renewal
        // that lands before the CAS changes the tag and fails it; one that
        // lands after fails itself. No margin is added: transit is covered
        // by causality and the oscillator by the readings (which carry the
        // rate budget; the plan's `ttl (1 + 2 rho)` predates that). A
        // released lease, a fenced one and one nobody ever held are
        // claimable at once; one this node has not watched (a cold
        // claimant) is not, until it has.
        let own = prev.holder == cfg.node_id && !sealed_own;
        let claimable = own
            || sealer_doomed
            || prev.holder == 0
            || prev.released
            || prev.is_fenced()
            || self.obs_passed_for(&prev, now, cfg, 0);
        if !claimable && !permitted {
            let retry_at = self.retry_at_for(&prev, cfg);
            return Plan::Busy {
                holder: prev.holder,
                epoch: prev.epoch,
                prev,
                tag,
                retry_at,
            };
        }
        // Plan 30 §M9: the listed backups of a `Backup` lease hold the
        // acknowledged rows its holder has not shipped; only a backup's
        // claim re-ships them (its sealed tail). Anyone else waits
        // `backup_claim_grace_ms` past the expiry, which is time for a
        // backup to hear the lapsed holder fall silent, seal and claim
        // (long-backup seed 802943: the holder, cut from S3, could not
        // renew; a non-backup claimed at the expiry while the backup
        // still held an acknowledged create, which came back later only
        // as the deposed holder's replay — after ops invoked once it had
        // been acknowledged). The grace orders that race and nothing more:
        // past it a claim by anyone else carries the group's tail too
        // (plan 43 C1-3: `Plan::FetchTail` below, or the wait for it).
        if prev.ack_policy == AckPolicy::Backup
            && !prev.released
            && prev.holder != 0
            && prev.holder != cfg.node_id
            && !prev.backups.is_empty()
            && !prev.backups.contains(&cfg.node_id)
            && !permitted
            && !self.obs_passed_for(&prev, now, cfg, backup_claim_grace_ms(cfg) as u64)
        {
            let retry_at = self.obs_for(&prev).map(|o| {
                o.since
                    .plus(Self::ttl_of(&o.body, cfg) + backup_claim_grace_ms(cfg) as u64)
            });
            return Plan::Busy {
                holder: prev.holder,
                epoch: prev.epoch,
                prev,
                tag,
                retry_at,
            };
        }
        let takeover = prev.holder != 0 && (prev.holder != cfg.node_id || sealed_own);
        if takeover && cfg.single_writer {
            return Plan::Refused("no If-Match support: takeover cannot be made safe");
        }
        let marker = takeover && !prev.released;
        // Plan 43 C1-3: a claim that is not a sealer's (permitted) of a
        // tenure whose group may hold acknowledged rows nobody shipped
        // carries that group's tail, or waits for it: a listed backup that
        // holds the tail claims it (and seals it first, `acquire_cas`'s
        // caller); a self-sealed holder re-ships its own member copy;
        // everyone else fetches it from one member (`SealTail`). Any one
        // member has every committed row (write-all), and a claim that
        // skipped them would lose rows the group acknowledged.
        let group_may_hold = !prev.released
            && prev.holder != 0
            && !permitted
            && ((prev.ack_policy == AckPolicy::Backup && !prev.backups.is_empty())
                // ADR-51: a union of kept rows is collected by the kept phase
                // from every member it names, not from one `held` member.
                || prev
                    .inherited_tail
                    .as_ref()
                    .is_some_and(|t| cfg.kept_fetch_skipped || !t.kept));
        if group_may_hold {
            let has_own = if sealed_own {
                self.tail_held.contains(&(cfg.node_id, prev.epoch))
            } else {
                prev.backups.contains(&cfg.node_id)
                    && self.tail_held.contains(&(prev.holder, prev.epoch))
            };
            if !has_own {
                let sources = Self::tail_sources(&prev, sealed_own);
                return Plan::FetchTail { prev, tag, sources };
            }
        }
        Plan::Claim {
            prev,
            tag,
            takeover,
            marker,
        }
    }

    /// Amends D7 (plan 43 Q13, ADR-33): `prev` is this node's own lease at
    /// an epoch this node sealed for a claimant, and its renewal key is none
    /// that a sealer read. Every sealer's claim CAS is conditioned on the tag
    /// of the key it read, so a lease at another key was written after those
    /// reads: every CAS of a sealer this holder answered fails. Any other
    /// claimant races on the same tag and S3 (If-Match) decides; nobody
    /// else may claim it for a whole TTL. The holder, fenced by its own seal, claims it at once (at
    /// the next epoch, as a takeover from its member copy: the sealed epoch
    /// is never revived). Without a recorded sealer key (a restart) the TTL
    /// rule stands.
    pub fn sealer_doomed(&self, prev: &Lease, cfg: &Config) -> bool {
        prev.holder == cfg.node_id
            && !prev.released
            && self.sealed_own >= prev.epoch
            && self
                .sealer_keys
                .iter()
                .any(|k| k.epoch == prev.epoch && k.holder == cfg.node_id)
            && !self.sealer_keys.contains(&prev.renewal_key())
    }

    /// b677 (review S2): `prev` is this node's own lease at the epoch its own
    /// deposition sealed (the strand kept the tenure's committed rows as the
    /// member copy and persisted the mark with the seal), and no claimant's
    /// seal was answered for it. Nobody else may claim the lease before its
    /// TTL has been observed, and any claim of a sealer that did read it
    /// races this node's on the same tag, which S3 (If-Match) decides; this
    /// node, fenced by its own seal and serving nothing, claims at once, at
    /// the next epoch, as a takeover from its member copy (the argument of
    /// `sealer_doomed`; its grants are covered by the early-own floor in
    /// process, and after a restart by the restart and deposal quarantines).
    pub fn deposition_doomed(&self, prev: &Lease, cfg: &Config) -> bool {
        prev.holder == cfg.node_id
            && !prev.released
            && self.sealed_own >= prev.epoch
            && self.deposed_mark == prev.epoch
            && !self.sealer_keys.iter().any(|k| k.epoch == prev.epoch)
    }

    /// Amends D7 (plan 43 Q13, ADR-33): `prev` is this node's own lease at
    /// an epoch it sealed, still at a key a sealer read, and the last seal
    /// it answered is [`backup_claim_grace_ms`] old (twice the backups'
    /// silence window: a sealer that was answered claims within a pull of
    /// the tail and one CAS). The sealer that read the current key and never
    /// claimed (it crashed, or lost S3) cost the holder a whole TTL; now it
    /// costs this. A sealer that is merely slow still has its CAS: the
    /// claim of either lands, S3 decides, and the loser re-reads. No
    /// recorded sealer key (a restart): the TTL rule. (Counted from the
    /// seal, not from this node's first sight of the key: it wrote that key
    /// itself, long before.)
    pub fn sealer_overdue(&self, prev: &Lease, now: Now, cfg: &Config) -> bool {
        prev.holder == cfg.node_id
            && !prev.released
            && self.sealed_own >= prev.epoch
            && self.sealer_keys.contains(&prev.renewal_key())
            && now.wait >= self.sealer_at.plus(backup_claim_grace_ms(cfg) as u64)
    }

    /// The lease object a `Plan::Create`/`Plan::Claim` CAS writes
    /// (`LeaseKeeper::commit_cas`'s epoch rule: same holder re-adopting
    /// keeps the epoch, a real handover bumps it). Plan 30 §M9: a new
    /// tenure starts with no backups (`Local`, or `S3` when this mount
    /// asks for `ack=s3`) and a `config_version` above the predecessor's.
    /// Re-adopting its own lease, the holder keeps the granting mark
    /// (`ensure_granting_marked`): the same tenure goes on, its grants
    /// with it, and its successor still waits their horizon out. Dropped,
    /// a re-claim that S3 cut again could not mark the lease, and every
    /// lock request was answered `Busy` (then `ENOLCK`) until S3 returned.
    ///
    /// Plan 43 C7-F F-a0: `inherits_duty` marks the lease from its first
    /// CAS too. A tenure that waits out its predecessor's grants (a
    /// takeover inside a floor, or a lock grace after a released lease) is
    /// one its own successor must wait out: it may be sealed before it
    /// grants anything itself, and a lease still unmarked then would arm no
    /// floor at that successor (`note_fast_takeover`), leaving the grants
    /// this tenure's floor protected open to conflicting ones.
    pub fn granted_lease(
        &self,
        now: Now,
        cfg: &Config,
        prev: Option<&Lease>,
        inherits_duty: bool,
        singleton: bool,
    ) -> Lease {
        let own =
            prev.filter(|p| p.holder == cfg.node_id && !p.released && self.sealed_own < p.epoch);
        let epoch = match prev {
            None => 1,
            Some(prev) if own.is_some() => prev.epoch.max(1),
            // ADR-51: above every epoch a hold journaled under the tenure it
            // ends (a hold handed to a transferee journals under the epoch
            // above): the successor's identities `(epoch, seq)` must not
            // collide with the rows the members keep of them.
            //
            // b677 (review M6): and above every epoch this node sealed: a
            // node's own seal can lie above the lease it takes over (a hold
            // transferee journals under the carried epoch + 1, and its
            // deposition seals that epoch; a refused stream seals the
            // streaming tenure's). A lease at or below its own seal would be
            // deposed as stale by its own claim view, and a segment of it
            // would pass the member copy it holds.
            Some(prev) => prev.epoch.max(self.claim_floor).max(self.sealed_own) + 1,
        };
        Lease {
            v: LEASE_VERSION,
            partition: cfg.partition.clone(),
            holder: cfg.node_id,
            epoch,
            // Plan 43 C7-H1 (R5): the wall end for everyone else, the
            // honour end for this node alone, both from the send's reading.
            expires_unix_ms: self.wall_end(now, cfg, epoch, own),
            holder_expires_ms: now.honour.plus(cfg.ttl_ms).0,
            holder_clock: cfg.clock_id,
            holder_wait_ms: now.wait.plus(cfg.ttl_ms).0,
            ttl_ms: cfg.ttl_ms,
            released: false,
            wanted_by: Vec::new(),
            backups: Vec::new(),
            config_version: prev.map(|p| p.config_version + 1).unwrap_or(1),
            ack_policy: if cfg.ack_s3 {
                AckPolicy::S3
            } else {
                AckPolicy::Local
            },
            granted_delegations: cfg.strict_mounts
                || inherits_duty
                || own.is_some_and(|p| p.granted_delegations),
            retired: prev.map(|p| p.retired.clone()).unwrap_or_default(),
            inherited_tail: None,
            // Plan 46 M1.1 step 5: a tenure is born a singleton's when its
            // claimant's event-time test says so (no ack=s3); otherwise a
            // peer's, and a bump moves it.
            singleton: singleton && !cfg.ack_s3,
        }
    }

    /// Plan 30 §M9: the acknowledgement policy of the lease this node
    /// holds (`Local` when it holds none, or holds through a continuation
    /// epoch: nothing ships, nothing is backed).
    pub fn ack_policy(&self) -> AckPolicy {
        match &self.held {
            Some((lease, _)) if !self.lost && self.epoch_hold.is_none() => lease.ack_policy,
            _ => AckPolicy::Local,
        }
    }

    /// Plan 30 §M9: the committed backup set (empty unless holding under
    /// `Backup`).
    pub fn backups(&self) -> &[NodeId] {
        match &self.held {
            // Plan 30 §M10: a continuation epoch's hold backs nothing (it
            // acknowledges locally; see `ack_policy`).
            Some((lease, _))
                if !self.lost
                    && self.epoch_hold.is_none()
                    && lease.ack_policy == AckPolicy::Backup =>
            {
                &lease.backups
            }
            _ => &[],
        }
    }

    /// The wall end this node's next lease of `epoch` names, `mine` being the
    /// lease of that epoch it replaces: the clock's, but past the lease a
    /// continuation epoch of this node carried. The epoch's members tell the
    /// holder's later leases from the carried one by the end alone
    /// (`Core::epoch_carrier_checked`), so after a backward step of the wall
    /// they took each later lease for an earlier one and never closed. They
    /// close after the holder does, once the lease has moved, so the floor
    /// stays for the lease epoch. Under it each end is also past the last
    /// lease's: two leases of one end read as one (`renew_early_of`).
    ///
    /// Nothing else raises it: whoever compares it with its own wall clock
    /// (the snapshot batch, `leave`, GC, `fsck`) would take a dead holder for a
    /// live one until an end left behind by a forward step.
    fn wall_end(&self, now: Now, cfg: &Config, epoch: Epoch, mine: Option<&Lease>) -> i64 {
        let end = now.wall.plus(cfg.ttl_ms).0;
        let (carried_epoch, floor) = self.carried_end;
        if carried_epoch != epoch || end > floor {
            return end;
        }
        mine.map_or(floor, |l| l.expires_unix_ms.max(floor))
            .saturating_add(1)
    }

    /// A continuation epoch carries this node's lease of `epoch` with this wall
    /// end ([`Self::wall_end`]).
    pub(crate) fn note_carried_end(&mut self, epoch: Epoch, end: i64) {
        self.carried_end = self.carried_end.max((epoch, end));
    }

    pub fn renewed_lease(&self, now: Now, cfg: &Config, mine: &Lease) -> Lease {
        Lease {
            expires_unix_ms: self.wall_end(now, cfg, mine.epoch, Some(mine)),
            holder_expires_ms: now.honour.plus(cfg.ttl_ms).0,
            holder_clock: cfg.clock_id,
            holder_wait_ms: now.wait.plus(cfg.ttl_ms).0,
            ttl_ms: cfg.ttl_ms,
            released: false,
            ..mine.clone()
        }
    }

    /// `op` writes `lease` over the object `over`: it moves the lease on.
    pub(crate) fn cas_sent(&mut self, op: OpId, lease: &Lease, over: Option<&Lease>) {
        self.sent_before = self.sent.take();
        let earlier = self.sent_before.as_ref();
        let earlier = earlier.filter(|r| r.epoch == lease.epoch).map(|r| r.end);
        self.sent = Some(Reach {
            over: over.map(|l| l.expires_unix_ms),
            epoch: lease.epoch,
            end: lease.expires_unix_ms.max(earlier.unwrap_or(i64::MIN)),
            op,
        });
    }

    /// `op` is the last CAS that moves the lease on.
    pub(crate) fn is_last_cas(&self, op: OpId) -> bool {
        self.sent.as_ref().is_some_and(|r| r.op == op)
    }

    /// `op` was not sent after all.
    pub(crate) fn cas_not_sent(&mut self, op: OpId) {
        if self.is_last_cas(op) {
            self.sent = self.sent_before.take();
        }
    }

    /// The object has the wall end `end`: a CAS sent over one with another end
    /// can no longer land. (What it sent does not count on: after a forward
    /// step of the wall it is later than any end this node writes for long.)
    ///
    /// Another tag alone does not tell: the tag is a hash of the body, and a
    /// waiter that registers in `wanted_by` and withdraws brings the replaced
    /// body back. Another end does: only a CAS that moves the lease on
    /// changes it (`Core::issue_moving_cas`), and that one writes the wait
    /// clock's time too, so no later body is the replaced one, even at its
    /// end after a step of the wall. All others (a release, a registration, a
    /// withdrawal, a reconfiguration, a mark) copy both from the body read.
    fn object_has(&mut self, end: i64) {
        for sent in [&mut self.sent, &mut self.sent_before] {
            sent.take_if(|r| r.over != Some(end));
        }
    }

    /// The latest wall end this node's lease object of `epoch` may have: that
    /// of the lease held, or of a CAS sent that is still out, or got no
    /// answer.
    pub(crate) fn reach(&self, epoch: Epoch) -> Option<i64> {
        let held = self
            .held
            .as_ref()
            .map(|(l, _)| (l.epoch, l.expires_unix_ms));
        let sent = self.sent.as_ref().map(|r| (r.epoch, r.end));
        let ends = held.into_iter().chain(sent);
        ends.filter(|(e, _)| *e == epoch).map(|(_, end)| end).max()
    }

    /// A requester's inbox batch said it wants the lease (M13, M5): the
    /// same as finding it in `wanted_by` at a renewal, learned at the
    /// next poll instead of the next half-TTL.
    ///
    /// Names whose batches stopped `ttl_ms` ago are forgotten first
    /// (`expire_noted`), so a note that comes after a gap starts a fresh
    /// grace instead of inheriting the one the lapsed note started.
    pub fn note_wanted(&mut self, now: Now, node: NodeId, ttl_ms: u64) {
        if node == 0 || self.held.is_none() {
            return;
        }
        self.expire_noted(now, ttl_ms);
        match self.wanted_noted.iter_mut().find(|(n, _)| *n == node) {
            Some((_, at)) => *at = now.wait,
            None => self.wanted_noted.push((node, now.wait)),
        }
        if !self.wanted.contains(&node) {
            self.wanted.push(node);
            self.wanted.sort_unstable();
        }
        if self.wanted_since.is_none() {
            self.wanted_since = Some(now.wait);
        }
    }

    /// Forget the batch-named wanters that have not named themselves for
    /// `ttl_ms` (a requester whose demand ended sends no more batches),
    /// and so the grace they started (`rebuild_wanted` restarts it when
    /// nobody is left; the grace is of the set, not of a name). A name the
    /// held lease body lists stays: only its owner's withdrawal
    /// (`Core::withdraw_wanted`) removes it.
    pub fn expire_noted(&mut self, now: Now, ttl_ms: u64) {
        let before = self.wanted_noted.len();
        let ttl = i64::try_from(ttl_ms).unwrap_or(i64::MAX);
        self.wanted_noted
            .retain(|(_, at)| now.wait.since(*at) <= ttl);
        if self.wanted_noted.len() != before {
            self.rebuild_wanted(now);
        }
    }

    /// `wanted` is what the held body lists plus the live batch-named
    /// wanters; the grace restarts when it empties.
    fn rebuild_wanted(&mut self, now: Now) {
        let mut wanted: Vec<NodeId> = Vec::new();
        if let Some((held, _)) = &self.held {
            wanted.extend(held.wanted_by.iter().copied());
        }
        wanted.extend(self.noted_names());
        wanted.sort_unstable();
        wanted.dedup();
        self.wanted = wanted;
        if self.wanted.is_empty() {
            self.wanted_since = None;
        } else if self.wanted_since.is_none() {
            self.wanted_since = Some(now.wait);
        }
    }

    fn noted_names(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.wanted_noted.iter().map(|(n, _)| *n)
    }

    /// `LeaseKeeper::open_won`: take ownership of a won lease.
    pub fn adopt(&mut self, now: Now, lease: Lease, tag: LeaseTag, gate: Option<PendingGate>) {
        self.gate = gate;
        self.resumed_tenure = false;
        self.wanted.clear();
        self.wanted_noted.clear();
        self.wanted_since = None;
        self.held_since = Some(now.wait);
        self.last_write = now.wait;
        self.last_seen = Some(lease.clone());
        self.observe_own(now, &lease, &tag);
        self.cached_holder = Some(lease.holder);
        self.last_config_version = lease.config_version;
        self.object_has(lease.expires_unix_ms);
        self.held = Some((lease, tag));
        self.held_gen += 1;
        self.reconfig_doubt = None;
    }

    /// `LeaseKeeper::apply_renew`'s `Renewed` arm, and the adoption of a
    /// lease read of this tenure (a re-read after a CAS that lost).
    ///
    /// A body of this tenure at an older `config_version` than the one
    /// held is a read served before a CAS of ours landed and answered
    /// after it (two of the holder's CASes may be out at once: a renewal
    /// and a reconfiguration). It is not adopted: the held body and its
    /// tag are the newer, and S3 holds no older version than they are
    /// (versions only grow). Adopted, it set the backup set back to what
    /// the landed reconfiguration replaced: acknowledgements rested on a
    /// set S3 no longer listed (none: this disk alone) while a backup the
    /// landed version lists sealed the tenure and took over without them
    /// (`locks-core-stall-backup-long-slow-lease` seed 458). The rule of
    /// plan 43 C1-1 on the holder's side (`observe_body`, `on_takeover_get`
    /// hold it for the observation and the backup role).
    pub fn renewed(&mut self, now: Now, lease: Lease, tag: LeaseTag) {
        if self.is_older_than_held(&lease) {
            return;
        }
        self.renewed_unchecked(now, lease, tag);
    }

    fn renewed_unchecked(&mut self, now: Now, lease: Lease, tag: LeaseTag) {
        // The body's names, with what inbox batches already told us (M5: a
        // renewal object that predates a batch's flag must not forget it).
        // A name the body no longer lists was withdrawn by its owner
        // (`Core::withdraw_wanted`): it is not carried over.
        let mut wanted = lease.wanted_by.clone();
        wanted.extend(self.noted_names());
        wanted.sort_unstable();
        wanted.dedup();
        self.wanted = wanted;
        if self.wanted.is_empty() {
            self.wanted_since = None;
        } else if self.wanted_since.is_none() {
            self.wanted_since = Some(now.wait);
        }
        self.last_seen = Some(lease.clone());
        self.observe_own(now, &lease, &tag);
        // If a reconfiguration CAS of ours was answered lost, a read of the
        // body it replaces may have been served before it landed, and says
        // nothing of it. Nor does that body with other names in `wanted_by`,
        // under another tag: once they are withdrawn it is back, tag and all.
        let same_version = self
            .held
            .as_ref()
            .is_some_and(|(held, _)| same_but_for_names(held, &lease));
        self.last_config_version = lease.config_version;
        self.object_has(lease.expires_unix_ms);
        self.held = Some((lease, tag));
        self.held_gen += 1;
        if !same_version {
            self.reconfig_doubt = None;
        }
    }

    /// The count of changes of the held body (see the field).
    pub fn held_gen(&self) -> u64 {
        self.held_gen
    }

    /// A lease read of this tenure that is not the held version and cannot
    /// be told newer than it, answered for a read issued at `issued_gen` of
    /// [`Self::held_gen`]: `true` when it is a read served before a CAS of
    /// ours that landed, to be asked for again (see [`Self::renewed`]).
    ///
    /// - An older `config_version` than the held one is such a read, if it
    ///   was issued before the held body was taken.
    /// - So is the held `config_version` under another tag: a renewal of
    ///   ours (same version, its own tag) may have landed since, and the read
    ///   shows the object as it was before it. Adopted, it would set the
    ///   held tag back to a version S3 no longer has, and settle a
    ///   reconfiguration in doubt (`LeaseState::reconfig_doubt`) on a
    ///   sighting that predates the CAS in doubt. Only a read sent after
    ///   the held body was taken shows that the object moved on from it.
    ///
    /// A read issued at the current count was sent after the held body was
    /// taken: S3 held that version (or a newer one) when it was served, so
    /// an older body proves the held one is not a version S3 ever had (an
    /// answer applied to a body it was not sent with). It is adopted then,
    /// as the read of the object, and `false` is returned: asking again
    /// would never end.
    pub fn older_read(&mut self, now: Now, lease: &Lease, tag: &LeaseTag, issued_gen: u64) -> bool {
        if !self.is_older_than_held(lease) {
            return issued_gen != self.held_gen && self.is_sibling_of_held(lease, tag);
        }
        if issued_gen != self.held_gen {
            return true;
        }
        tracing::warn!(
            held = self.held.as_ref().map(|(h, _)| h.config_version),
            read = lease.config_version,
            "a lease read sent after the held body is older than it: the held body was not S3's; adopting the read"
        );
        self.renewed_unchecked(now, lease.clone(), tag.clone());
        false
    }

    /// Whether `lease` is of the held tenure and version under another tag
    /// than the held one: a renewal of the held version, or the held version
    /// before one (which of the two a read shows is not told by its body).
    fn is_sibling_of_held(&self, lease: &Lease, tag: &LeaseTag) -> bool {
        self.held.as_ref().is_some_and(|(h, t)| {
            h.holder == lease.holder
                && h.epoch == lease.epoch
                && h.config_version == lease.config_version
                && t != tag
        })
    }

    /// Whether `lease` is a body of the held tenure older than the held one
    /// (see [`Self::renewed`]).
    pub fn is_older_than_held(&self, lease: &Lease) -> bool {
        self.held.as_ref().is_some_and(|(h, _)| {
            h.holder == lease.holder
                && h.epoch == lease.epoch
                && lease.config_version < h.config_version
        })
    }

    /// Whether `lease` is a body of the held tenure newer than the held one:
    /// what the answer of a CAS of ours adopts only while that is so (the
    /// held body may be a newer one by then).
    pub fn advances_held(&self, lease: &Lease) -> bool {
        self.held.as_ref().is_some_and(|(h, _)| {
            h.holder == lease.holder
                && h.epoch == lease.epoch
                && lease.config_version > h.config_version
        })
    }

    /// `LeaseKeeper::mark_lost`.
    pub fn mark_lost(&mut self, holder: NodeId, epoch: Epoch, my_epoch: Epoch) {
        self.held = None;
        self.resumed_tenure = false;
        self.held_gen += 1;
        self.epoch_hold = None;
        self.gate = None;
        self.releasing = false;
        self.lost = true;
        self.cached_holder = (holder != 0).then_some(holder);
        self.lost_floor = epoch.max(my_epoch.saturating_add(1));
    }

    pub fn force_lost(&mut self) {
        self.held = None;
        self.resumed_tenure = false;
        self.held_gen += 1;
        self.epoch_hold = None;
        self.gate = None;
        self.releasing = false;
        self.lost = true;
        self.lost_floor = u64::MAX;
    }

    pub fn clear_lost(&mut self) {
        self.lost = false;
        self.lost_floor = 0;
    }

    /// `LeaseKeeper::release`'s success arm.
    pub fn released(&mut self) {
        self.wanted.clear();
        self.wanted_noted.clear();
        self.wanted_since = None;
        self.held_since = None;
        self.held = None;
        self.resumed_tenure = false;
        self.held_gen += 1;
        self.gate = None;
        self.releasing = false;
        self.epoch_hold = None;
    }

    /// Remember what a lease read said about who holds it (the cache only:
    /// the observation of its key is [`Self::observe`]'s). A read is the
    /// object as it was when S3 served it, which can be before a successor
    /// took it and long before the answer is handled, so two rules keep it
    /// from setting the node's knowledge back: (a) a body of an older
    /// `(epoch, config_version)` than the last one seen is ignored; (b) a
    /// read sent before the evidence behind the cached holder
    /// ([`Self::cached_at`], a holder signal carries no epoch) does not
    /// replace that holder. A read sent after it always wins, so a stale
    /// redirect is corrected by the next read; (c) an older renewal of the
    /// body last seen does not replace it.
    ///
    /// Returns whether the body passed the epoch guard: `false` for one
    /// older than the last seen (it is dropped, and no caller may route by
    /// it).
    pub fn note_object(&mut self, lease: &Lease) -> bool {
        if self.last_seen.as_ref().is_some_and(|seen| {
            (lease.epoch, lease.config_version) < (seen.epoch, seen.config_version)
        }) {
            self.guard_drops_epoch += 1;
            return false;
        }
        if lease.holder != 0 {
            let older = match (self.reading_sent, self.cached_at) {
                (Some(sent), Some(at)) => sent < at,
                _ => false,
            };
            if older && self.cached_holder.is_some_and(|h| h != lease.holder) {
                self.guard_drops_sent += 1;
            } else {
                self.cached_holder = Some(lease.holder);
                if let Some(sent) = self.reading_sent {
                    // (Never back: an older read naming the same holder
                    // does not make its evidence older.)
                    self.cached_at = self.cached_at.max(Some(sent));
                    self.confirm_read(lease, sent);
                }
            }
        }
        // (c) An older renewal of the tenure last seen (its holder's wait
        // clock is behind) is a read served before that renewal landed: the
        // holder it names stands, but it does not replace the body. Its
        // expiry says nothing of its age (a holder's wall clock may step
        // back between renewals). Taken as the last seen, it set the
        // knowledge back, and a carrier that had just closed its epoch read
        // its own unmoved lease as moved and settled the re-claim it owed
        // (`delegated-epoch` seeds 340, 610 and 1532 under slow lease reads).
        // A release is never older than the unreleased body it ends.
        let older_renewal = !lease.released
            && self.last_seen.as_ref().is_some_and(|seen| {
                seen.holder == lease.holder
                    && seen.epoch == lease.epoch
                    && seen.holder_clock == lease.holder_clock
                    && seen.config_version == lease.config_version
                    && lease.holder_wait_ms < seen.holder_wait_ms
            });
        if older_renewal {
            self.guard_keeps_renewal += 1;
        } else {
            self.last_seen = Some(lease.clone());
        }
        true
    }

    /// What a read that passed the guard confirms (`read_named`): a holder
    /// the lease names live, dated by the read's send time. A read sent
    /// later that names it released or claimable ends the confirmation; one
    /// that names another holder replaces it.
    fn confirm_read(&mut self, lease: &Lease, sent: HonourMs) {
        let live = !lease.released && !self.reading_claimable;
        match self.read_named {
            Some((n, at)) if n == lease.holder => {
                if live {
                    self.read_named = Some((n, at.max(sent)));
                } else if sent >= at {
                    self.read_named = None;
                }
            }
            Some((_, at)) if sent >= at => {
                self.read_named = live.then_some((lease.holder, sent));
            }
            // A read older than the one confirming another holder.
            Some(_) => {}
            None => self.read_named = live.then_some((lease.holder, sent)),
        }
    }

    /// A holder signal other than a lease object named `holder` (a stream
    /// frame, a reply or redirect of the holder, a deposition's successor),
    /// heard at `at`. Only a signal that changes the cached holder is
    /// evidence of its own; the periodic ones (frames, heartbeats, appends)
    /// of the holder already cached would otherwise date it later and later
    /// and shut out every read in flight.
    pub fn name_holder(&mut self, holder: NodeId, at: HonourMs) {
        if self.cached_holder != Some(holder) {
            self.cached_holder = Some(holder);
            self.cached_at = self.cached_at.max(Some(at));
        }
    }

    // ---- plan 43 C7b: the observation rule ----

    /// Record a lease read handled at `now` (every `S3Result::LeaseGet(Ok)`,
    /// whatever asked for it; `core/mod.rs`'s dispatch calls this once,
    /// before any handler). `None` (no object) clears the observation. A
    /// body whose renewal key is the stored one keeps `since` and replaces
    /// the body and tag; another key restarts the watch at `now.wait`.
    /// Returns whether the key changed.
    pub fn observe(&mut self, now: Now, object: Option<&(Lease, LeaseTag)>) -> bool {
        match object {
            None => {
                self.obs = None;
                false
            }
            Some((lease, tag)) => self.observe_body(now, lease, Some(tag.clone())),
        }
    }

    /// The body this node itself wrote (a CAS result): observed as of the
    /// answer, which is conservative.
    fn observe_own(&mut self, now: Now, lease: &Lease, tag: &LeaseTag) {
        self.observe_body(now, lease, Some(tag.clone()));
    }

    fn observe_body(&mut self, now: Now, lease: &Lease, tag: Option<LeaseTag>) -> bool {
        let key = lease.renewal_key();
        match &mut self.obs {
            // Plan 43 C1-1 composes with the rule here: a read of the same
            // key at an older `config_version` than the body already held
            // was answered by S3 before a reconfiguration CAS landed and
            // reached this node after a read of it (versions only grow).
            // It keeps the observation's start (the key is the same: the
            // holder's window did not move) and must not set the body back:
            // the newer backup set, and its tag, stand (`on_takeover_get`
            // ignores such a read for the backup role likewise).
            //
            // An older epoch is the same case with another key: a read
            // served before a successor's acquisition (or reconfiguration)
            // landed and delivered after one of its beats or appends told
            // this node the newer pair. It must not replace the newer
            // observation and restart its `since` either (which feeds the
            // backup watch's `known_end`); liveness only.
            Some(o)
                if (lease.epoch, lease.config_version) < (o.body.epoch, o.body.config_version) =>
            {
                false
            }
            Some(o) if o.key == key => {
                o.body = lease.clone();
                o.tag = tag;
                o.read_at = now.wait;
                false
            }
            _ => {
                self.obs = Some(LeaseObs {
                    key,
                    since: now.wait,
                    read_at: now.wait,
                    body: lease.clone(),
                    tag,
                });
                true
            }
        }
    }

    /// The TTL a claimant waits for `body`: the holder's, from its body.
    /// A body without one (an older build's, or a singleton's) is judged by
    /// this node's own, and by the wall compare as well (`obs_passed_for`).
    pub(crate) fn ttl_of(body: &Lease, cfg: &Config) -> u64 {
        if body.ttl_ms > 0 {
            body.ttl_ms
        } else {
            cfg.ttl_ms
        }
    }

    /// The observation, if it is of `prev`'s key.
    /// ADR-51: the wait-clock instant this node first saw `prev`'s renewal
    /// key (`None`: it has not watched it).
    pub fn observed_since(&self, prev: &Lease) -> Option<WaitMs> {
        self.obs_for(prev).map(|o| o.since)
    }

    fn obs_for(&self, prev: &Lease) -> Option<&LeaseObs> {
        let key = prev.renewal_key();
        self.obs.as_ref().filter(|o| o.key == key)
    }

    /// This node has watched `prev`'s key for its holder's TTL plus
    /// `extra_ms` on its wait clock. (A body with no TTL also needs the
    /// wall compare, the rule before C7b: no worse than before.)
    pub fn obs_passed_for(&self, prev: &Lease, now: Now, cfg: &Config, extra_ms: u64) -> bool {
        self.obs_for(prev).is_some_and(|o| {
            let ttl = Self::ttl_of(&o.body, cfg);
            now.wait >= o.since.plus(ttl + extra_ms)
                && (o.body.ttl_ms > 0 || o.body.is_expired(now.wall.0))
        })
    }

    /// The wait-clock instant this node first saw the (released) key of
    /// `prev` (`None`: it has not watched it: a cold taker).
    pub fn released_since(&self, prev: &Lease) -> Option<WaitMs> {
        self.obs_for(prev).map(|o| o.since)
    }

    /// This node has watched `prev`'s key for `ms` on its wait clock (the
    /// `ack=s3` permit's "no renewal for `backup_takeover_ms`").
    pub fn obs_waited_for(&self, prev: &Lease, now: Now, ms: u64) -> bool {
        self.obs_for(prev)
            .is_some_and(|o| now.wait >= o.since.plus(ms))
    }

    /// The TTL has run out on this node's observation of the current key
    /// (extra: more to wait, e.g. the backups' claim grace).
    pub fn obs_passed(&self, now: Now, cfg: &Config, extra_ms: u64) -> bool {
        self.obs
            .as_ref()
            .is_some_and(|o| self.obs_passed_for(&o.body, now, cfg, extra_ms))
    }

    /// Claimable by anyone, on this node's observation: never held,
    /// released, fenced, or `obs_passed`. Nothing observed: not (a cold
    /// reader treats the holder as live until it has watched it).
    pub fn claimable_observed(&self, now: Now, cfg: &Config) -> bool {
        self.obs.as_ref().is_some_and(|o| {
            o.body.holder == 0
                || o.body.released
                || o.body.is_fenced()
                || self.obs_passed_for(&o.body, now, cfg, 0)
        })
    }

    /// The holder and epoch of the lease this node last observed, while it
    /// is live (not claimable) on that observation.
    pub fn live_holder_seen(&self, now: Now, cfg: &Config) -> Option<(NodeId, Epoch)> {
        self.obs
            .as_ref()
            .filter(|o| o.body.holder != 0 && !self.claimable_observed(now, cfg))
            .map(|o| (o.body.holder, o.body.epoch))
    }

    /// When to read again: the instant this node's observation lets it
    /// claim (`since + ttl + extra_ms` on the wait clock), `None` when it
    /// is claimable now or nothing is observed.
    pub fn claimable_at(&self, now: Now, cfg: &Config, extra_ms: u64) -> Option<WaitMs> {
        let o = self.obs.as_ref()?;
        if self.claimable_observed(now, cfg) {
            return None;
        }
        Some(o.since.plus(Self::ttl_of(&o.body, cfg) + extra_ms))
    }

    /// When this node's own observation lets it claim the lease it last
    /// read by TTL: one holder's TTL after its first sight of the key, plus
    /// the backups' claim grace for a non-backup of a `Backup` lease. `None`:
    /// nothing observed, or a lease that waits for no TTL (never held, its
    /// own, released, fenced).
    pub fn claim_due(&self, cfg: &Config) -> Option<WaitMs> {
        let o = self.obs.as_ref()?;
        let b = &o.body;
        if b.holder == 0 || b.holder == cfg.node_id || b.released || b.is_fenced() {
            return None;
        }
        Some(
            o.since
                .plus(Self::ttl_of(b, cfg) + Self::claim_grace_ms(b, cfg)),
        )
    }

    /// How long past its TTL a foreign lease body is not this node's to
    /// claim: the backups' claim grace of a `Backup` lease this node is not
    /// a listed backup of (`classify`'s second `Busy`), nothing otherwise.
    fn claim_grace_ms(b: &Lease, cfg: &Config) -> u64 {
        if b.ack_policy == AckPolicy::Backup
            && !b.backups.is_empty()
            && !b.backups.contains(&cfg.node_id)
        {
            backup_claim_grace_ms(cfg) as u64
        } else {
            0
        }
    }

    /// The earliest instant a `Busy` classification of `prev` may change by
    /// this node's own clock alone: its TTL claim (past the backups' claim
    /// grace, for a node that is not one of a `Backup` lease's), or the
    /// `ack=s3` permit's window (when this node holds the permit).
    fn retry_at_for(&self, prev: &Lease, cfg: &Config) -> Option<WaitMs> {
        let o = self.obs_for(prev)?;
        let mut ttl_at = o
            .since
            .plus(Self::ttl_of(&o.body, cfg) + Self::claim_grace_ms(&o.body, cfg));
        // A self-sealed holder at a sealer's key claims after the grace.
        if prev.holder == cfg.node_id
            && self.sealed_own >= prev.epoch
            && self.sealer_keys.contains(&prev.renewal_key())
        {
            ttl_at = ttl_at.min(self.sealer_at.plus(backup_claim_grace_ms(cfg) as u64));
        }
        let permit_at = self
            .takeover_permit
            .filter(|(epoch, holder)| {
                prev.ack_policy == AckPolicy::S3 && *epoch == prev.epoch && *holder == prev.holder
            })
            .map(|_| o.since.plus(cfg.backup_takeover_ms));
        Some(permit_at.map_or(ttl_at, |p| p.min(ttl_at)))
    }
}

/// Plan 43 C7-H1 (R6): `lease`'s end on this node's honour clock when this
/// process wrote it (see [`LeaseState::honour_until`]); `None` for any other
/// body (another holder, another incarnation, a fenced or foreign one).
pub(crate) fn honour_end_of(lease: &Lease, cfg: &Config) -> Option<HonourMs> {
    (lease.holder == cfg.node_id
        && lease.holder_clock == cfg.clock_id
        && lease.holder_expires_ms != 0)
        .then_some(HonourMs(lease.holder_expires_ms))
}

/// Plan 43 C7-H1 (R7): `lease`'s end on this node's wait clock when this
/// process wrote it (see [`LeaseState::wait_until`]).
pub(crate) fn wait_end_of(lease: &Lease, cfg: &Config) -> Option<WaitMs> {
    (lease.holder == cfg.node_id && lease.holder_clock == cfg.clock_id && lease.holder_wait_ms != 0)
        .then_some(WaitMs(lease.holder_wait_ms))
}

/// Plan 30 §M9: how long past a `Backup` lease's expiry a node that is not
/// one of its listed backups waits before claiming it (see
/// `LeaseState::classify`): twice the backups' silence window.
pub fn backup_claim_grace_ms(cfg: &Config) -> i64 {
    crate::deadlines::Deadlines::new(cfg).claim_grace as i64
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::Ms;

    fn cfg() -> Config {
        let mut c = Config::defaults(7, 1);
        c.ttl_ms = 10_000;
        c
    }

    /// The tag of the second version of an object: `tag()` is its first.
    fn tag2() -> LeaseTag {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        rt.block_on(async {
            let store = std::sync::Arc::new(object_store::memory::InMemory::new());
            let leases =
                replicix_objcas::LeaseStore::new(store, "p0", replicix_objcas::LeaseMode::Cas);
            let first = Lease::granted("p0", 1, 1, 1000);
            let t = leases.try_create(&first).await.unwrap();
            leases.try_swap(&first, &t).await.unwrap()
        })
    }

    fn tag() -> LeaseTag {
        // Built through the store so the private field stays private: a
        // create on an in-memory store yields a tag.
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        rt.block_on(async {
            let store = std::sync::Arc::new(object_store::memory::InMemory::new());
            let leases =
                replicix_objcas::LeaseStore::new(store, "p0", replicix_objcas::LeaseMode::Cas);
            leases
                .try_create(&Lease::granted("p0", 1, 1, 1000))
                .await
                .unwrap()
        })
    }

    /// A read of the held tenure older than the held body (served before
    /// a reconfiguration of ours landed) is not adopted; a newer one is.
    #[test]
    fn an_older_read_of_the_tenure_does_not_set_the_held_body_back() {
        let cfg = cfg();
        let now = Now::same(1_000_000);
        let mut st = LeaseState::default();
        let v4 = st.granted_lease(now, &cfg, None, false, false);
        let v5 = v4.reconfigured(vec![2], AckPolicy::Backup);
        assert!(v5.config_version > v4.config_version);
        st.adopt(now, v5.clone(), tag(), None);
        assert!(st.is_older_than_held(&v4));
        st.renewed(now, v4.clone(), tag());
        assert_eq!(st.backups(), &[2], "the older read set the backups back");
        assert_eq!(
            st.held.as_ref().unwrap().0.config_version,
            v5.config_version
        );
        // Another tenure's body is not "older": it is the caller's to judge.
        let theirs = Lease {
            epoch: v4.epoch + 1,
            ..v4.clone()
        };
        assert!(!st.is_older_than_held(&theirs));
        let v6 = v5.reconfigured(vec![], AckPolicy::Local);
        st.renewed(now, v6.clone(), tag());
        assert!(st.backups().is_empty());
    }

    /// A read that carries the held tag does not settle a reconfiguration
    /// CAS whose answer was lost (it may have been served before that CAS
    /// landed); a version other than the held one does.
    #[test]
    fn a_read_with_the_held_tag_does_not_settle_a_reconfig_doubt() {
        let cfg = cfg();
        let now = Now::same(1_000_000);
        let mut st = LeaseState::default();
        let v4 = st.granted_lease(now, &cfg, None, false, false);
        st.adopt(now, v4.clone(), tag(), None);
        st.reconfig_doubt = Some(ReconfigDoubt::default());
        st.renewed(now, v4.clone(), tag());
        assert!(st.reconfig_doubt.is_some(), "the held version, read again");
        let v5 = v4.reconfigured(vec![2], AckPolicy::Backup);
        st.renewed(now, v5, tag2());
        assert!(st.reconfig_doubt.is_none(), "another version settles it");
    }

    /// A read sent after the held body was taken that is older than it
    /// proves the held body was not S3's: it is adopted. One sent before the
    /// body was last taken is asked for again.
    #[test]
    fn an_older_read_is_asked_again_once_and_adopted_if_sent_after_the_held_body() {
        let cfg = cfg();
        let now = Now::same(1_000_000);
        let mut st = LeaseState::default();
        let v4 = st.granted_lease(now, &cfg, None, false, false);
        st.adopt(now, v4.clone(), tag(), None);
        let sent_at = st.held_gen();
        let v5 = v4.reconfigured(vec![2], AckPolicy::Backup);
        st.renewed(now, v5.clone(), tag2());
        // Sent before v5 was taken: served before it landed, perhaps.
        assert!(st.older_read(now, &v4, &tag(), sent_at));
        assert_eq!(
            st.held.as_ref().unwrap().0.config_version,
            v5.config_version
        );
        // Sent after: S3 cannot have held less than the held body.
        let again = st.held_gen();
        assert!(!st.older_read(now, &v4, &tag(), again));
        assert_eq!(
            st.held.as_ref().unwrap().0.config_version,
            v4.config_version
        );
        // A body that is not older is never "older".
        assert!(!st.older_read(now, &v5, &tag2(), st.held_gen()));
    }

    /// A read of the held version (the same `config_version`) under another
    /// tag that was sent before the held body was taken was perhaps served
    /// before a renewal of ours landed: it is asked for again, not adopted,
    /// and it settles no reconfiguration in doubt. One sent after the held
    /// body was taken shows a version S3 has moved on to, and settles it.
    #[test]
    fn a_stale_read_of_the_held_version_under_another_tag_settles_nothing() {
        let cfg = cfg();
        let now = Now::same(1_000_000);
        let mut st = LeaseState::default();
        let v4 = st.granted_lease(now, &cfg, None, false, false);
        st.adopt(now, v4.clone(), tag(), None);
        // A read goes out; then a renewal of ours lands (same version, its
        // own tag), and a reconfiguration CAS conditioned on that tag is lost.
        let sent_at = st.held_gen();
        let mut renewed = v4.clone();
        renewed.holder_wait_ms += 1_000;
        st.renewed(now, renewed.clone(), tag2());
        st.reconfig_doubt = Some(ReconfigDoubt::default());
        // The read comes back with the object as it was before the renewal.
        assert!(
            st.older_read(now, &v4, &tag(), sent_at),
            "a read sent before the held body was taken is asked for again"
        );
        assert_eq!(st.held.as_ref().unwrap().1, tag2(), "the held tag stands");
        assert_eq!(st.held.as_ref().unwrap().0, renewed);
        assert!(st.reconfig_doubt.is_some(), "the doubt stands");
        // Asked again after the held body was taken: another tag settles.
        assert!(!st.older_read(now, &v4, &tag(), st.held_gen()));
        st.renewed(now, v4.clone(), tag());
        assert!(st.reconfig_doubt.is_none());
        // The held tag itself is never "stale".
        let mut st = LeaseState::default();
        st.adopt(now, v4.clone(), tag(), None);
        let sent_at = st.held_gen();
        st.renewed(now, v4.clone(), tag2());
        assert!(!st.older_read(now, &v4, &tag2(), sent_at));
    }

    #[test]
    fn classify_mirrors_the_keeper() {
        let cfg = cfg();
        let st = LeaseState::default();
        let now = Now::same(1_000_000);
        assert_eq!(st.classify(now, &cfg, None, 0), Plan::Create);
        // A live foreign holder is busy.
        let mut foreign = st.granted_lease(now, &cfg, None, false, false);
        foreign.holder = 3;
        match st.classify(now, &cfg, Some((foreign.clone(), tag())), 0) {
            Plan::Busy { holder: 3, .. } => {}
            other => panic!("{other:?}"),
        }
        // Unreleased and watched for its holder's whole TTL (plan 43 C7b:
        // by this node's own clock, not by the body's expiry): a takeover
        // with a marker.
        let expired = Lease {
            ttl_ms: cfg.ttl_ms,
            ..foreign.clone()
        };
        let mut watching = st.clone();
        let then = Now {
            wait: WaitMs(now.wait.0 - cfg.ttl_ms as i64),
            ..now
        };
        watching.observe(then, Some(&(expired.clone(), tag())));
        match watching.classify(now, &cfg, Some((expired, tag())), 0) {
            Plan::Claim {
                takeover: true,
                marker: true,
                ..
            } => {}
            other => panic!("{other:?}"),
        }
        // Released: a takeover without a marker.
        let released = foreign.released();
        match st.classify(now, &cfg, Some((released, tag())), 0) {
            Plan::Claim {
                takeover: true,
                marker: false,
                ..
            } => {}
            other => panic!("{other:?}"),
        }
        // Our own live lease we do not track: re-adopted through the gate
        // (M4); tracked: held.
        let mine = st.granted_lease(now, &cfg, None, false, false);
        match st.classify(now, &cfg, Some((mine.clone(), tag())), 0) {
            Plan::Claim {
                takeover: true,
                marker: true,
                ..
            } => {}
            other => panic!("{other:?}"),
        }
        let mut holding = st.clone();
        holding.adopt(now, mine.clone(), tag(), None);
        assert_eq!(
            holding.classify(now, &cfg, Some((mine, tag())), 0),
            Plan::Held
        );
        // Deposed: refused until recovered.
        let mut lost = st.clone();
        lost.mark_lost(3, 5, 4);
        assert!(matches!(
            lost.classify(now, &cfg, None, 0),
            Plan::Refused(_)
        ));
        assert_eq!(lost.lost_floor, 5);
    }

    // ---- plan 43 C7b: the observation rule ----

    /// A foreign (node 3) lease body written by a holder whose clocks have
    /// nothing to do with the claimant's, stamping `ttl_ms`.
    fn foreign(cfg: &Config, at: Now, ttl_ms: u64) -> Lease {
        let mut l = LeaseState::default().granted_lease(at, cfg, None, false, false);
        l.holder = 3;
        l.holder_clock = 33;
        l.ttl_ms = ttl_ms;
        l
    }

    fn busy_retry(plan: Plan) -> Option<WaitMs> {
        match plan {
            Plan::Busy { retry_at, .. } => retry_at,
            other => panic!("expected Busy, got {other:?}"),
        }
    }

    fn is_claim(plan: &Plan) -> bool {
        matches!(
            plan,
            Plan::Claim {
                takeover: true,
                marker: true,
                ..
            }
        )
    }

    /// The claimant never compares the holder's wall expiry with its own
    /// clock: a body whose expiry is far in the past, first read now, is
    /// busy until one of the holder's TTLs has passed on the claimant's wait
    /// clock, and a claim after. (Fails on the parent: the wall compare
    /// claims at once.)
    #[test]
    fn a_ttl_claim_waits_its_own_observation_whatever_the_expiry_says() {
        let cfg = cfg();
        let mut st = LeaseState::default();
        let t0 = Now::same(1_000_000);
        let mut body = foreign(&cfg, t0, 10_000);
        body.expires_unix_ms = t0.wall.0 - 1_000_000;
        let obj = (body, tag());
        assert!(st.observe(t0, Some(&obj)));
        let plan = st.classify(t0, &cfg, Some(obj.clone()), 0);
        assert_eq!(busy_retry(plan), Some(t0.wait.plus(10_000)));
        let almost = t0.plus(9_999);
        assert!(
            !st.observe(almost, Some(&obj)),
            "the same key keeps its start"
        );
        assert!(matches!(
            st.classify(almost, &cfg, Some(obj.clone()), 0),
            Plan::Busy { .. }
        ));
        let due = t0.plus(10_000);
        st.observe(due, Some(&obj));
        assert!(is_claim(&st.classify(due, &cfg, Some(obj), 0)));
    }

    /// A cold claimant (nothing observed) is busy whatever the body says,
    /// and so is one that classifies a body it has not watched.
    #[test]
    fn an_unobserved_body_is_live() {
        let cfg = cfg();
        let st = LeaseState::default();
        let t0 = Now::same(1_000_000);
        let mut body = foreign(&cfg, t0, 10_000);
        body.expires_unix_ms = 0;
        let plan = st.classify(t0.plus(1_000_000), &cfg, Some((body, tag())), 0);
        assert!(matches!(plan, Plan::Busy { retry_at: None, .. }));
    }

    /// A renewal (the holder stamps a new wait end) is a new key: the watch
    /// restarts, the claim waits another TTL from it.
    #[test]
    fn a_renewal_restarts_the_observation() {
        let cfg = cfg();
        let mut st = LeaseState::default();
        let t0 = Now::same(1_000_000);
        let first = foreign(&cfg, t0, 10_000);
        st.observe(t0, Some(&(first.clone(), tag())));
        let t1 = t0.plus(8_000);
        let renewed = Lease {
            holder_wait_ms: first.holder_wait_ms + 8_000,
            ..first
        };
        assert!(st.observe(t1, Some(&(renewed.clone(), tag()))));
        let t2 = t0.plus(10_000);
        st.observe(t2, Some(&(renewed.clone(), tag())));
        assert!(
            matches!(
                st.classify(t2, &cfg, Some((renewed.clone(), tag())), 0),
                Plan::Busy { .. }
            ),
            "a TTL after the first sight of the old key is not a TTL after the renewal"
        );
        let t3 = t1.plus(10_000);
        st.observe(t3, Some(&(renewed.clone(), tag())));
        assert!(is_claim(&st.classify(t3, &cfg, Some((renewed, tag())), 0)));
    }

    /// Another claimant's `wanted_by` edit, a backup-set change and a mark
    /// copy the renewal key's five fields: they must not restart the watch
    /// (an ETag-based rule would let waiters starve each other), though the
    /// claim names the newest tag read.
    #[test]
    fn a_wanted_by_edit_a_mark_or_a_reconfiguration_does_not_restart_it() {
        let cfg = cfg();
        let mut st = LeaseState::default();
        let t0 = Now::same(1_000_000);
        let body = foreign(&cfg, t0, 10_000);
        st.observe(t0, Some(&(body.clone(), tag())));
        for (k, edited) in [
            body.wanting(9),
            body.with_granted_delegations(),
            body.reconfigured(vec![4], AckPolicy::Backup),
        ]
        .into_iter()
        .enumerate()
        {
            let at = t0.plus(1_000 * (k as u64 + 1));
            assert!(!st.observe(at, Some(&(edited, tag()))), "edit {k}");
        }
        let due = t0.plus(10_000);
        let last = body.wanting(9).wanting(10);
        assert!(!st.observe(due, Some(&(last.clone(), tag()))));
        assert!(is_claim(&st.classify(due, &cfg, Some((last, tag())), 0)));
    }

    /// Plan 43 C1-1 with the rule: a late read of the same key at an older
    /// configuration version (answered before a reconfiguration landed)
    /// keeps the observation's start and does not set its body back; a read
    /// of the same version (a `wanted_by` edit, a mark) still replaces it.
    #[test]
    fn a_stale_reconfiguration_read_of_the_same_key_keeps_the_newer_body() {
        let cfg = cfg();
        let t0 = Now::same(1_000_000);
        let mut v1 = foreign(&cfg, t0, 10_000);
        v1.config_version = 1;
        let v2 = v1.reconfigured(vec![4], AckPolicy::Backup);
        assert!(v2.config_version > v1.config_version);
        assert_eq!(v2.renewal_key(), v1.renewal_key());
        let mut st = LeaseState::default();
        assert!(st.observe(t0, Some(&(v2.clone(), tag()))));
        assert!(!st.observe(t0.plus(100), Some(&(v1.clone(), tag()))));
        let o = st.obs.as_ref().expect("observed");
        assert_eq!(o.since, t0.wait, "the same key keeps its start");
        assert_eq!(o.body.config_version, v2.config_version, "set back");
        assert_eq!(o.body.backups, vec![4]);
        assert_eq!(o.read_at, t0.wait, "a stale read is not a fresh one");
        let edited = v2.wanting(9);
        st.observe(t0.plus(200), Some(&(edited, tag())));
        let o = st.obs.as_ref().expect("observed");
        assert_eq!(o.body.wanted_by, vec![9]);
        assert_eq!(o.since, t0.wait);
    }

    /// Released, fenced and never-held leases are claimable at once.
    #[test]
    fn a_released_or_fenced_lease_is_claimable_at_once() {
        let cfg = cfg();
        let t0 = Now::same(1_000_000);
        let body = foreign(&cfg, t0, 10_000);
        let st = LeaseState::default();
        assert!(matches!(
            st.classify(t0, &cfg, Some((body.released(), tag())), 0),
            Plan::Claim {
                takeover: true,
                marker: false,
                ..
            }
        ));
        let fenced = body.fenced_for_retirement(3, t0.wall.0);
        assert!(is_claim(&st.classify(
            t0,
            &cfg,
            Some((fenced.clone(), tag())),
            0
        )));
        let mut seen = LeaseState::default();
        seen.observe(t0, Some(&(fenced, tag())));
        assert!(seen.claimable_observed(t0, &cfg));
        let mut none = LeaseState::default();
        none.observe(t0, Some(&(body.released(), tag())));
        assert!(none.claimable_observed(t0, &cfg));
        assert_eq!(none.claimable_at(t0, &cfg, 0), None);
    }

    /// A claimant waits the *holder's* TTL, from the body, never its own:
    /// a holder with a 90 s TTL is not claimed at 60 s by a claimant that
    /// runs 60 s.
    #[test]
    fn the_holders_ttl_not_mine() {
        let mut cfg = cfg();
        cfg.ttl_ms = 60_000;
        let mut st = LeaseState::default();
        let t0 = Now::same(1_000_000);
        let body = foreign(&cfg, t0, 90_000);
        let obj = (body, tag());
        st.observe(t0, Some(&obj));
        let at_mine = t0.plus(60_000);
        st.observe(at_mine, Some(&obj));
        assert!(matches!(
            st.classify(at_mine, &cfg, Some(obj.clone()), 0),
            Plan::Busy { .. }
        ));
        let at_theirs = t0.plus(90_000);
        st.observe(at_theirs, Some(&obj));
        assert!(is_claim(&st.classify(at_theirs, &cfg, Some(obj), 0)));
    }

    /// A body without a TTL (an older build's, a singleton's) is judged by
    /// this node's TTL on its observation **and** the wall compare: neither
    /// alone claims it.
    #[test]
    fn a_body_without_a_ttl_is_judged_by_both_rules() {
        let cfg = cfg();
        let t0 = Now::same(1_000_000);
        let mut body = foreign(&cfg, t0, 0);
        let mut st = LeaseState::default();
        // Expired on the wall, not watched long enough.
        body.expires_unix_ms = t0.wall.0 - 1;
        st.observe(t0, Some(&(body.clone(), tag())));
        assert!(matches!(
            st.classify(t0, &cfg, Some((body.clone(), tag())), 0),
            Plan::Busy { .. }
        ));
        // Watched long enough, not expired on the wall.
        let due = t0.plus(cfg.ttl_ms);
        body.expires_unix_ms = due.wall.0 + 1;
        st.observe(due, Some(&(body.clone(), tag())));
        assert!(matches!(
            st.classify(due, &cfg, Some((body.clone(), tag())), 0),
            Plan::Busy { .. }
        ));
        // Both.
        body.expires_unix_ms = due.wall.0;
        st.observe(due, Some(&(body.clone(), tag())));
        assert!(is_claim(&st.classify(due, &cfg, Some((body, tag())), 0)));
    }

    /// A non-backup waits the backups' claim grace past the TTL of its own
    /// observation (a listed backup seals on silence well within that).
    #[test]
    fn the_backup_grace_counts_from_the_observation() {
        let cfg = cfg();
        let t0 = Now::same(1_000_000);
        let mut body = foreign(&cfg, t0, 10_000);
        body.ack_policy = AckPolicy::Backup;
        body.backups = vec![4];
        let mut st = LeaseState::default();
        let obj = (body, tag());
        st.observe(t0, Some(&obj));
        let grace = backup_claim_grace_ms(&cfg) as u64;
        let past_ttl = t0.plus(10_000);
        st.observe(past_ttl, Some(&obj));
        let plan = st.classify(past_ttl, &cfg, Some(obj.clone()), 0);
        assert_eq!(
            busy_retry(plan),
            Some(t0.wait.plus(10_000 + grace)),
            "a TTL alone is not enough for a non-backup"
        );
        let due = t0.plus(10_000 + grace);
        st.observe(due, Some(&obj));
        // Plan 43 C1-3: past the grace the claim is by TTL, and carries the
        // group's tail: this node holds none, so it fetches it first.
        assert!(matches!(
            st.classify(due, &cfg, Some(obj.clone()), 0),
            Plan::FetchTail { .. }
        ));
    }

    /// The first `Busy` of a non-backup's look at a `Backup` lease names the
    /// instant its claim can first be made: the TTL and the backups' grace
    /// (not the TTL alone, at which the retry would find the lease `Busy`
    /// again and cost another read and ask). A listed backup claims at the
    /// TTL.
    #[test]
    fn a_non_backups_first_busy_retries_when_the_grace_is_over() {
        let cfg = cfg();
        let t0 = Now::same(1_000_000);
        let mut body = foreign(&cfg, t0, 10_000);
        body.ack_policy = AckPolicy::Backup;
        body.backups = vec![4];
        let obj = (body.clone(), tag());
        let mut st = LeaseState::default();
        st.observe(t0, Some(&obj));
        let grace = backup_claim_grace_ms(&cfg) as u64;
        let soon = t0.plus(1);
        assert_eq!(
            busy_retry(st.classify(soon, &cfg, Some(obj.clone()), 0)),
            Some(t0.wait.plus(10_000 + grace)),
            "a non-backup's claim is due after the grace"
        );
        assert_eq!(
            st.claim_due(&cfg),
            Some(t0.wait.plus(10_000 + grace)),
            "the same instant `claim_due` names"
        );
        // This node is a listed backup: no grace.
        body.backups = vec![cfg.node_id];
        let obj = (body, tag());
        let mut st = LeaseState::default();
        st.observe(t0, Some(&obj));
        assert_eq!(
            busy_retry(st.classify(soon, &cfg, Some(obj), 0)),
            Some(t0.wait.plus(10_000))
        );
    }

    /// Under `ack=s3` the permit's "no renewal for `backup_takeover_ms`" is
    /// this node's own observation of the key: a renewal restarts it.
    #[test]
    fn the_s3_permit_counts_from_the_observation() {
        let cfg = cfg();
        let t0 = Now::same(1_000_000);
        let mut body = foreign(&cfg, t0, 10_000);
        body.ack_policy = AckPolicy::S3;
        let mut st = LeaseState {
            takeover_permit: Some((body.epoch, body.holder)),
            ..LeaseState::default()
        };
        let obj = (body.clone(), tag());
        st.observe(t0, Some(&obj));
        let window = cfg.backup_takeover_ms;
        let early = t0.plus(window - 1);
        assert!(matches!(
            st.classify(early, &cfg, Some(obj.clone()), 0),
            Plan::Busy { retry_at: Some(at), .. } if at == t0.wait.plus(window)
        ));
        let due = t0.plus(window);
        assert!(is_claim(&st.classify(due, &cfg, Some(obj), 0)));
        // A renewal in between: the window starts again.
        let renewed = Lease {
            holder_wait_ms: body.holder_wait_ms + 1_000,
            ..body
        };
        st.observe(early, Some(&(renewed.clone(), tag())));
        assert!(matches!(
            st.classify(due, &cfg, Some((renewed, tag())), 0),
            Plan::Busy { .. }
        ));
    }

    /// The claim names the latest read: the observation keeps the newest
    /// body and tag with the unchanged key, and the first sight's start.
    #[test]
    fn the_observation_keeps_the_latest_body() {
        let cfg = cfg();
        let t0 = Now::same(1_000_000);
        let body = foreign(&cfg, t0, 10_000);
        let mut st = LeaseState::default();
        st.observe(t0, Some(&(body.clone(), tag())));
        st.observe(t0.plus(5), Some(&(body.wanting(9), tag())));
        let o = st.obs.as_ref().expect("observed");
        assert_eq!(o.since, t0.wait);
        assert!(o.tag.is_some());
        assert_eq!(
            o.body.wanted_by,
            vec![9],
            "the newest body, the first sight"
        );
    }

    /// Plan 43 C7a (M4's own-lease arm): an own unreleased lease this node
    /// does not track is re-adopted through the gate (tail to head, epoch
    /// marker, strand and replay) **whatever its wall clock says of the
    /// lease's expiry**: plan 30's rule had no expiry condition, the sans-IO
    /// port narrowed it to a lease the wall read as live, and a forward step
    /// of the wall (or a restart after the expiry) re-claimed it without the
    /// gate. A tracked lease is `Held` while live, as before; one the wall
    /// reads as expired while tracked takes the generic path, as before.
    /// Fails before: `takeover: false, marker: false` for the expired one.
    #[test]
    fn a_restarted_holder_readopts_its_own_lease_through_the_gate_whatever_its_wall_clock_says() {
        let cfg = cfg();
        let st = LeaseState::default();
        let t0 = Now::same(1_000_000);
        let mine = st.granted_lease(t0, &cfg, None, false, false);
        for step in [-3_600_000i64, 0, 5_000, cfg.ttl_ms as i64 + 1, 3_600_000] {
            // The wall now: `step` from the grant (past `expires_unix_ms`
            // for the larger ones); the three clocks otherwise agree.
            let now = Now::same(t0.wall.0 + step);
            match st.classify(now, &cfg, Some((mine.clone(), tag())), 0) {
                Plan::Claim {
                    takeover: true,
                    marker: true,
                    ..
                } => {}
                other => panic!("step {step}: {other:?}"),
            }
        }
        // Released: nothing to be gated by (a takeover without a marker for a
        // foreign release; an own released lease is the generic claim).
        let released = mine.clone().released();
        let now = Now::same(t0.wall.0 + 3_600_000);
        assert!(matches!(
            st.classify(now, &cfg, Some((released, tag())), 0),
            Plan::Claim { marker: false, .. }
        ));
        // Tracked: held while live; once the wall reads it as expired the
        // generic path (a plain claim) is what it always was.
        let mut holding = st.clone();
        holding.adopt(t0, mine.clone(), tag(), None);
        assert_eq!(
            holding.classify(t0, &cfg, Some((mine.clone(), tag())), 0),
            Plan::Held
        );
        let late = Now::same(t0.wall.0 + cfg.ttl_ms as i64 + 1);
        assert!(matches!(
            holding.classify(late, &cfg, Some((mine, tag())), 0),
            Plan::Claim {
                takeover: false,
                marker: false,
                ..
            }
        ));
    }

    #[test]
    fn the_view_gates_match_lease_view() {
        let cfg = cfg();
        let now = Now::same(5_000_000);
        let mut st = LeaseState::default();
        assert_eq!(st.new_mutation_epoch(now, &cfg), None);
        let lease = st.granted_lease(now, &cfg, None, false, false);
        st.adopt(
            now,
            lease,
            tag(),
            Some(PendingGate {
                epoch: 1,
                takeover: true,
                marker_shipped: false,
                drained: true,
                fast_prev: false,
                backup_tail_epoch: None,
                shippable: false,
                fence_only: false,
            }),
        );
        // Gate pending: closed to everything, nothing ships.
        assert!(st.fenced());
        assert_eq!(st.new_mutation_epoch(now, &cfg), None);
        assert_eq!(st.ship_epoch(now, &cfg), None);
        st.gate = None;
        assert_eq!(st.new_mutation_epoch(now, &cfg), Some(1));
        assert_eq!(st.ship_epoch(now, &cfg), Some(1));
        // The handoff pause closes new mutations but not shipping.
        st.pause_until = now.wait.plus(cfg.handoff_pause_ms);
        assert_eq!(st.new_mutation_epoch(now, &cfg), None);
        assert_eq!(st.ship_epoch(now, &cfg), Some(1));
        let later = now.plus(cfg.handoff_pause_ms);
        assert_eq!(st.new_mutation_epoch(later, &cfg), Some(1));
        // Releasing closes new mutations, and shipping still drains.
        st.releasing = true;
        assert_eq!(st.new_mutation_epoch(later, &cfg), None);
        assert_eq!(st.ship_epoch(later, &cfg), Some(1));
        st.releasing = false;
        // Past the margin: unusable.
        let near_expiry = Now::same(st.held.as_ref().unwrap().0.expires_unix_ms - 500);
        assert_eq!(st.ship_epoch(near_expiry, &cfg), None);
    }

    #[test]
    fn a_forward_only_holder_releases_once_idle_unasked() {
        let mut cfg = cfg();
        cfg.dwell_ms = 1_000;
        cfg.idle_release_ms = 30_000;
        let t0 = Now::same(1_000_000);
        let mut st = LeaseState {
            release_when_idle: true,
            ..LeaseState::default()
        };
        let lease = st.granted_lease(t0, &cfg, None, false, false);
        st.adopt(t0, lease, tag(), None);
        assert!(!st.wants_handoff(t0.plus(900), &cfg), "dwell not met");
        st.touch(t0.plus(800));
        assert!(!st.wants_handoff(t0.plus(1_500), &cfg), "written just now");
        assert!(st.wants_handoff(t0.plus(1_900), &cfg), "idle for the dwell");
        assert!(
            !st.idle_release_due(t0.plus(1_900), &cfg, false, 0),
            "backlog"
        );
        assert!(st.idle_release_due(t0.plus(1_900), &cfg, true, 0));
        st.release_when_idle = false;
        assert!(
            !st.wants_handoff(t0.plus(9_000), &cfg),
            "hold: nobody asked"
        );
    }

    /// Plan 43 C7-H1 (4/4): the idle release counts on the wait clock. A
    /// forward wall step does not make a lease that was just written look
    /// idle (a release the workload then pays for), and a backward one does
    /// not hold an idle lease past its dwell. Fails on the parent: the
    /// stamps were wall.
    #[test]
    fn a_forward_step_does_not_release_an_idle_lease_early() {
        let mut cfg = cfg();
        cfg.dwell_ms = 1_000;
        cfg.idle_release_ms = 30_000;
        let t0 = Now::same(1_000_000);
        let mut st = LeaseState {
            release_when_idle: true,
            ..LeaseState::default()
        };
        let lease = st.granted_lease(t0, &cfg, None, false, false);
        st.adopt(t0, lease, tag(), None);
        st.touch(t0.plus(800));
        // 700 ms later on every clock but the wall clock, which stepped
        // 60 s forward (and the honour clock with it).
        let stepped = |wall_step: i64, honour_step: i64, ms: u64| Now {
            wall: Ms(t0.wall.0 + wall_step + ms as i64),
            honour: HonourMs(t0.honour.0 + honour_step + ms as i64),
            wait: WaitMs(t0.wait.0 + ms as i64),
            boot: t0.boot,
        };
        assert!(
            !st.wants_handoff(stepped(60_000, 60_000, 1_500), &cfg),
            "written 700 ms ago: a forward step is not idle time"
        );
        // A backward step: the wall clock reads 60 s behind, the idle time
        // is the elapsed time.
        assert!(
            st.wants_handoff(stepped(-60_000, 0, 1_900), &cfg),
            "idle for the dwell, whatever the wall clock says"
        );
    }

    #[test]
    fn handoff_wants_dwell_then_idle_or_grace() {
        let mut cfg = cfg();
        cfg.dwell_ms = 1_000;
        cfg.idle_release_ms = 5_000;
        cfg.wanted_grace_ms = 2_000;
        let t0 = Now::same(1_000_000);
        let mut st = LeaseState::default();
        let lease = st.granted_lease(t0, &cfg, None, false, false);
        st.adopt(t0, lease.clone(), tag(), None);
        assert!(!st.wants_handoff(t0.plus(9_000), &cfg), "nobody waiting");
        st.renewed(t0.plus(500), lease.wanting(9), tag());
        assert!(!st.wants_handoff(t0.plus(900), &cfg), "dwell not met");
        assert!(
            !st.wants_handoff(t0.plus(1_500), &cfg),
            "neither idle nor grace"
        );
        assert!(st.wants_handoff(t0.plus(2_600), &cfg), "grace elapsed");
        st.touch(t0.plus(2_600));
        assert!(
            st.wants_handoff(t0.plus(2_700), &cfg),
            "grace still elapsed"
        );
        assert!(
            !st.idle_release_due(t0.plus(2_700), &cfg, false, 0),
            "backlog"
        );
        assert!(st.idle_release_due(t0.plus(2_700), &cfg, true, 0));
        assert!(
            !st.idle_release_due(t0.plus(2_700), &cfg, true, 1),
            "M4 held records keep it"
        );
    }

    /// A requester that withdrew its registration (the body read at the
    /// next renewal no longer lists it) is not carried over from the last
    /// body: the holder keeps the lease past the grace.
    #[test]
    fn a_withdrawn_wanted_by_name_is_forgotten_at_the_next_read() {
        let mut cfg = cfg();
        cfg.dwell_ms = 1_000;
        cfg.idle_release_ms = 600_000;
        cfg.wanted_grace_ms = 2_000;
        let t0 = Now::same(1_000_000);
        let mut st = LeaseState::default();
        let lease = st.granted_lease(t0, &cfg, None, false, false);
        st.adopt(t0, lease.clone(), tag(), None);
        st.renewed(t0.plus(500), lease.wanting(9), tag());
        assert_eq!(st.wanted, vec![9]);
        // The owner took its name out; the renewal's re-read shows it.
        st.renewed(t0.plus(1_000), lease.clone(), tag());
        assert!(st.wanted.is_empty(), "{:?}", st.wanted);
        assert!(st.wanted_since.is_none());
        assert!(!st.wants_handoff(t0.plus(9_000), &cfg), "nobody waiting");
    }

    /// Batch-named wanters expire when their batches stop, and keep the
    /// grace running while they continue.
    #[test]
    fn a_batch_named_wanter_lasts_only_while_its_batches_continue() {
        let mut cfg = cfg();
        cfg.dwell_ms = 1_000;
        cfg.idle_release_ms = 600_000;
        cfg.wanted_grace_ms = 4_000;
        let ttl = 2_000;
        let t0 = Now::same(1_000_000);
        let mut st = LeaseState::default();
        let lease = st.granted_lease(t0, &cfg, None, false, false);
        st.adopt(t0, lease.clone(), tag(), None);
        // Sustained demand: a batch every second keeps it, and the grace
        // runs from the first.
        for k in 0..20u64 {
            let at = t0.plus(1_000 * k);
            st.note_wanted(at, 9, ttl);
            st.expire_noted(at, ttl);
            st.renewed(at, lease.clone(), tag());
        }
        assert_eq!(st.wanted, vec![9]);
        assert!(st.wants_handoff(t0.plus(19_500), &cfg), "grace elapsed");
        // The batches stop: the name goes with the ttl, and the grace with
        // it.
        let stop = t0.plus(19_000);
        st.expire_noted(stop.plus(ttl), ttl);
        assert_eq!(st.wanted, vec![9], "inside the ttl");
        st.expire_noted(stop.plus(ttl + 1), ttl);
        assert!(st.wanted.is_empty(), "{:?}", st.wanted);
        assert!(!st.wants_handoff(stop.plus(ttl + 5_000), &cfg));
        // A name the body lists is not a batch's to expire.
        st.renewed(stop.plus(ttl + 6_000), lease.wanting(9), tag());
        st.expire_noted(stop.plus(ttl + 7_000), ttl);
        assert_eq!(st.wanted, vec![9]);
    }

    /// A detour that sent one batch (and withdrew its registration) must
    /// not move the lease one grace after the batch: the name lapses at
    /// half the grace (`Core::noted_ttl`), with the grace it started, and
    /// a later note starts a fresh one.
    #[test]
    fn one_batch_does_not_hand_the_lease_over_a_grace_later() {
        let mut cfg = cfg();
        cfg.dwell_ms = 1_000;
        cfg.idle_release_ms = 600_000;
        cfg.wanted_grace_ms = 4_000;
        let ttl = cfg.wanted_grace_ms / 2;
        let t0 = Now::same(1_000_000);
        let mut st = LeaseState::default();
        let lease = st.granted_lease(t0, &cfg, None, false, false);
        st.adopt(t0, lease.clone(), tag(), None);
        let first = t0.plus(1_500);
        st.note_wanted(first, 9, ttl);
        // The round's order: expire, then ask.
        for after in [ttl + 1, cfg.wanted_grace_ms + 1, 60_000] {
            let at = first.plus(after);
            st.expire_noted(at, ttl);
            assert!(!st.wants_handoff(at, &cfg), "{after} ms after the batch");
        }
        assert!(st.wanted.is_empty() && st.wanted_since.is_none());
        // The name came back alone (a new detour) long after: the grace is
        // its own, not the lapsed note's.
        let again = first.plus(60_000);
        st.note_wanted(again, 9, ttl);
        st.expire_noted(again.plus(cfg.wanted_grace_ms - 1), ttl);
        assert!(!st.wants_handoff(again.plus(cfg.wanted_grace_ms - 1), &cfg));
        // A note that finds its predecessor lapsed without a round having
        // expired it starts afresh too.
        let mut st = LeaseState::default();
        st.adopt(t0, lease, tag(), None);
        st.note_wanted(first, 9, ttl);
        let late = first.plus(ttl + 5);
        st.note_wanted(late, 9, ttl);
        assert_eq!(st.wanted_since, Some(late.wait));
    }

    /// The body registration is the durable signal: a batch note that lapses
    /// while the body lists the name leaves the grace running, and the
    /// holder hands over once it elapsed; when the owner's withdrawal
    /// removes the name from the body, nobody waits.
    #[test]
    fn a_lapsed_note_keeps_the_grace_start_while_the_body_lists_the_name() {
        let mut cfg = cfg();
        cfg.dwell_ms = 1_000;
        cfg.idle_release_ms = 600_000;
        cfg.wanted_grace_ms = 4_000;
        let ttl = cfg.wanted_grace_ms / 2;
        let t0 = Now::same(1_000_000);
        let mut st = LeaseState::default();
        let lease = st.granted_lease(t0, &cfg, None, false, false);
        st.adopt(t0, lease.clone(), tag(), None);
        st.renewed(t0.plus(500), lease.wanting(9), tag());
        let since = st.wanted_since;
        assert!(since.is_some(), "the body's name starts the grace");
        st.note_wanted(t0.plus(600), 9, ttl);
        // The note lapses; the body still lists the name.
        let lapsed = t0.plus(600 + ttl + 1);
        st.expire_noted(lapsed, ttl);
        assert_eq!(st.wanted, vec![9]);
        assert_eq!(st.wanted_since, since, "the grace start is kept");
        assert!(st.wants_handoff(t0.plus(500 + cfg.wanted_grace_ms + 1), &cfg));
        // The owner withdrew: the body without the name, nobody waits.
        st.renewed(t0.plus(500 + cfg.wanted_grace_ms), lease, tag());
        assert!(st.wanted.is_empty() && st.wanted_since.is_none());
        assert!(!st.wants_handoff(t0.plus(60_000), &cfg));
    }
    /// b677 (review M6): a takeover lands above every epoch this node sealed,
    /// not only above the lease it takes over (a hold transferee's
    /// deposition seals the epoch above the carried lease's).
    #[test]
    fn a_takeover_lands_above_the_nodes_own_seal() {
        let cfg = cfg();
        let t0 = Now::same(1_000_000);
        let mut prev = foreign(&cfg, t0, 10_000);
        prev.epoch = 3;
        let epoch_with = |sealed_own: Epoch, prev: &Lease| {
            let st = LeaseState {
                sealed_own,
                ..LeaseState::default()
            };
            st.granted_lease(t0, &cfg, Some(prev), false, false).epoch
        };
        assert_eq!(epoch_with(0, &prev), 4, "no seal: the next epoch");
        assert_eq!(epoch_with(3, &prev), 4);
        assert_eq!(
            epoch_with(4, &prev),
            5,
            "sealed the epoch above the lease's"
        );
        // Its own sealed lease: above the seal as well.
        let mut own = prev.clone();
        own.holder = cfg.node_id;
        assert_eq!(epoch_with(3, &own), 4);
        assert_eq!(epoch_with(5, &own), 6);
    }

    /// b677 (review S2): the mark makes the own claim of the deposition's
    /// sealed epoch go at once, and only for that epoch, that holder, an
    /// unreleased lease and a node that sealed it.
    #[test]
    fn a_deposition_mark_makes_the_own_claim_of_that_epoch_immediate() {
        let cfg = cfg();
        let t0 = Now::same(1_000_000);
        let mut own = foreign(&cfg, t0, 10_000);
        own.holder = cfg.node_id;
        own.epoch = 3;
        let mut st = LeaseState {
            sealed_own: 3,
            deposed_mark: 3,
            ..LeaseState::default()
        };
        assert!(st.deposition_doomed(&own, &cfg));
        let obj = (own.clone(), tag());
        assert!(is_claim(&st.classify(t0, &cfg, Some(obj.clone()), 3)));
        st.deposed_mark = 0;
        assert!(!st.deposition_doomed(&own, &cfg), "no mark");
        assert!(
            !is_claim(&st.classify(t0, &cfg, Some(obj), 3)),
            "the TTL rule"
        );
        st.deposed_mark = 3;
        st.sealer_keys.push(own.renewal_key());
        assert!(!st.deposition_doomed(&own, &cfg), "a sealer was answered");
        st.sealer_keys.clear();
        st.sealed_own = 5;
        let mut other = own.clone();
        other.epoch = 4;
        assert!(!st.deposition_doomed(&other, &cfg), "another epoch");
        other.epoch = 3;
        other.holder = 3;
        assert!(!st.deposition_doomed(&other, &cfg), "another holder");
        other.holder = cfg.node_id;
        other.released = true;
        assert!(!st.deposition_doomed(&other, &cfg), "released");
    }
}
