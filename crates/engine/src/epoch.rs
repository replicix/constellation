//! Continuation-epoch coordinator for the mount daemon (DESIGN.md §5.3).
//!
//! Wraps [`constellation_net::EpochMachine`] with SQLite persistence and
//! the P2P propose/ack/activate exchange. FUSE threads only read the
//! three atomics (`active`, `frozen`, `blocks_takeover`).
//!
//! Plan 30 §M10 (flexible quorums): with `epoch_slack = f`, an epoch
//! needs `N − f` members of the write-eligible roster
//! ([`constellation_net::component_quorum`]; all of it at `f = 0`), and a
//! node proposes or joins only once its own last issued heartbeat promise
//! has expired — checked and gated in one replica transaction
//! (`Meta::promise_join_begin`), so no promise can be issued between the
//! check and the join. Each ack carries the member's lease claim and the
//! highest epoch it knows of; the proposer resolves them
//! ([`constellation_authority::resolve_epoch_claims`]) into the lease the epoch
//! carries and the epoch below which a member's claim is stale, and the
//! activation carries both to every member's core. With `f > 0` a node
//! forms or joins only after a heartbeat advertising `f` has landed
//! (a taker honours the largest slack advertised). When the carrier's
//! node is retired (admin `leave --node-id`, which fences its lease), the
//! members that do not own the hold abandon the epoch: the flush it was
//! waiting for will never come.

use anyhow::Result;
use constellation_authority::{EpochClaimView, LeaseClaim};
use constellation_meta::store::{EpochEnd, EpochFate};
use constellation_meta::{FaultRow, Meta};
use constellation_net::{
    component_quorum, new_epoch_id, proposer_of, resolve_promise, EpochActivation, EpochCarrier,
    EpochClaim, EpochMachine, EpochOpen, EpochOver, EpochPromise, EpochResolved, EpochState,
    EpochVerdict, Payload,
};
use constellation_types::LeaseBody;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

/// The protocol clock (`lease::now_unix_ms`, which a load campaign may
/// offset): promise windows are compared across nodes.
fn now_ms() -> i64 {
    replicix_objcas::lease::now_unix_ms()
}

/// `local` key of the current (or last) epoch's resolution.
const CARRIER_KEY: &str = "epoch_carrier";

/// How often the log repeats that a promised epoch waits for other nodes.
const WAIT_LOG_EVERY: std::time::Duration = std::time::Duration::from_secs(60);

#[cfg(test)]
pub(crate) type OnClaim = Box<dyn FnMut(&EpochManager, &EpochClaimView) + Send>;

pub struct EpochManager {
    node_id: u64,
    meta: Arc<Meta>,
    peers: constellation_net::Peers,
    machine: Mutex<EpochMachine>,
    roster: Mutex<Vec<u64>>,
    s3_failure_since: Mutex<Option<std::time::Instant>>,
    /// EC2 follow-up 3c: at this node's last proposal attempt a live
    /// member said its S3 works (see `maybe_propose`); cleared by this
    /// node's next successful round or a proposal attempt that found none.
    peers_reach_s3: std::sync::atomic::AtomicBool,
    /// Proposals made (`status.epoch.proposals`).
    proposals: std::sync::atomic::AtomicU64,
    /// How long S3 must have been failing before a proposal (the sync
    /// interval at least: one full round's worth of failures, not a
    /// blip inside one).
    propose_grace: Mutex<std::time::Duration>,
    pub active: Arc<AtomicBool>,
    pub frozen: Arc<AtomicBool>,
    /// The FUSE write gate (`EROFS`): the epoch is frozen, or it is active
    /// but carries no lease — nobody in it holds authority, so no write
    /// can execute until S3 returns and the epoch closes (the
    /// `epoch-member-lost` fix: such writes used to wait out the acquire
    /// deadline and answer `EIO`).
    pub writes_refused: Arc<AtomicBool>,
    /// The members of the active (or frozen) epoch, else empty: they
    /// serve one another the chunks their epoch writes named, which
    /// nothing can upload before the close (`Coop::set_epoch_members`).
    pub members_open: Arc<Mutex<Vec<u64>>>,
    pub blocks_takeover: Arc<AtomicBool>,
    flushing: AtomicBool,
    /// Plan 30 §M10: `f`.
    slack: AtomicU32,
    /// The core's claim, mirrored by the driver after every step.
    claim: Mutex<EpochClaimView>,
    /// Tests: runs right after the driver has published a claim.
    #[cfg(test)]
    pub(crate) on_claim: Mutex<Option<OnClaim>>,
    /// The current (or last) epoch's `(carrier, stale_below)`.
    carrier: Mutex<(Option<EpochCarrier>, u64)>,
    /// No new proposal before this (a declined one backs off).
    propose_after: Mutex<Option<std::time::Instant>>,
    /// ADR-99: the nodes whose answer the promised epoch waits for.
    waits_for: Mutex<Vec<u64>>,
    /// When that wait was last logged, and for which nodes.
    wait_logged: Mutex<Option<(std::time::Instant, Vec<u64>)>>,
    /// ADR-99: nodes an operator gave up here while this node waited for
    /// them (`leave --node-id`, their leases fenced): as good as retired
    /// for this one promise.
    given_up: Mutex<BTreeSet<u64>>,
    /// ADR-99: nodes a registry read showed retired. A node that is merely
    /// missing from the roster may have been enrolled since it was read.
    retired: Mutex<BTreeSet<u64>>,
    /// ADR-99: epochs whose proposer has lost its record of them: it is as
    /// good as retired for them.
    forgotten: Mutex<BTreeSet<String>>,
    /// ADR-99: this node may have left epochs without knowing what became of
    /// them ([`Self::resolve_left`]); where the next questions start.
    left: AtomicBool,
    left_from: std::sync::atomic::AtomicUsize,
    /// ADR-99: a row of this node's epochs could not be written, so what is
    /// on disk is not known: until a restart it promises nothing, leaves
    /// nothing and answers nothing about them. (One that cannot be read at
    /// start stops the process: a store fault, ADR-65.)
    fault: Mutex<Option<String>>,
    /// The leaves of this node under way ([`Leaving`]). Changed, and read
    /// before an epoch is promised, under the machine lock.
    leaving: AtomicU32,
}

/// While this is held the node, which leaves, enters no epoch: a member
/// acknowledges the hold owner's rows, and no claimant asks a retired node
/// for them.
pub struct Leaving(Arc<EpochManager>);

impl Drop for Leaving {
    fn drop(&mut self) {
        self.0.leaving.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A member's question about the epoch it is promised to
/// (`Payload::EpochQuery`).
struct PromiseQuery {
    epoch_id: String,
    /// Its proposer was retired, or has lost its record of it.
    retired: bool,
    asked: Vec<u64>,
}

/// A member's ack: its claim, and the highest lease epoch it knows of.
type Ack = constellation_authority::EpochAckClaim;

/// A proposal whose acks this process collects.
struct Proposal {
    epoch_id: String,
    members: Vec<u64>,
    base: BTreeMap<String, u64>,
    /// ADR-98: the epoch this node closed last, for a member still in it.
    last_closed: Option<EpochOver>,
}

/// A member's [`Payload::EpochAck`] as the resolution takes it.
fn ack_of(node: u64, claim: Option<EpochClaim>, known: u64, sealed: Vec<(u64, LeaseBody)>) -> Ack {
    Ack {
        node,
        claim: claim.map(|c| LeaseClaim {
            body: c.body,
            expires_unix_ms: c.expires_unix_ms,
            may_carry: c.may_carry,
        }),
        known,
        sealed,
    }
}

/// How long a proposer waits after a declined proposal before the next.
const PROPOSE_BACKOFF: std::time::Duration = std::time::Duration::from_secs(5);

/// After a live member answered that it reaches S3 (`PingS3`): the next
/// proposal attempt waits this long (every attempt makes each member probe
/// S3; a bucket outage beginning meanwhile costs at most this much).
const REACHES_S3_BACKOFF: std::time::Duration = std::time::Duration::from_secs(1);

/// How long a proposer waits for each member's answer. A member probes
/// S3 before it answers (`handle_propose_checked`, bounded by the
/// daemon's 300 ms probe), so the P2P default (500 ms) would leave too
/// little room: a member that accepted just after the proposer gave up
/// would keep a promise nobody activates.
const PROPOSE_REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

impl EpochManager {
    pub fn new(node_id: u64, meta: Arc<Meta>, peers: constellation_net::Peers) -> Self {
        // The promise of an epoch, and its carrier, bind this node across a
        // restart: started without them it could help elect a second holder.
        let loaded = meta
            .must_open_epoch()
            .map(|(id, members, base, at, state)| {
                let mut p = EpochPromise::new(id, members, base, at);
                p.state = match state.as_str() {
                    "active" => constellation_net::EpochState::Active,
                    "frozen" => constellation_net::EpochState::Frozen,
                    "closed" => constellation_net::EpochState::Closed,
                    _ => constellation_net::EpochState::Promised,
                };
                p
            });
        let machine = loaded.map(EpochMachine::from_promise).unwrap_or_default();
        let recorded = meta.must_kv_decode(CARRIER_KEY, decode_carrier);
        if let Some(p) = machine.current().filter(|_| machine.promised().is_none()) {
            // They are written together. This node tells other members what
            // the epoch carries, and they settle their own rows with it.
            let row = FaultRow::Other {
                what: format!("the carrier of epoch {}, recorded twice", p.epoch_id),
            };
            meta.must_read_as(&row, || {
                let of_row = meta.epoch_carrier(&p.epoch_id)?;
                let of_key = recorded.and_then(|(c, _)| c).map(|c| (c.node, c.epoch));
                if of_row == of_key {
                    return Ok(());
                }
                Err(constellation_meta::MetaError::Invalid(format!(
                    "its row says {of_row:?}, {CARRIER_KEY:?} says {of_key:?}"
                )))
            });
        }
        let carrier = recorded.unwrap_or((None, 0));
        let unresolved = meta.must_read_as(&FaultRow::OpenEpoch, || meta.unresolved_epochs());
        let mgr = Self {
            node_id,
            meta,
            peers,
            machine: Mutex::new(machine),
            roster: Mutex::new(Vec::new()),
            s3_failure_since: Mutex::new(None),
            peers_reach_s3: std::sync::atomic::AtomicBool::new(false),
            proposals: std::sync::atomic::AtomicU64::new(0),
            propose_grace: Mutex::new(std::time::Duration::from_millis(500)),
            active: Arc::new(AtomicBool::new(false)),
            frozen: Arc::new(AtomicBool::new(false)),
            writes_refused: Arc::new(AtomicBool::new(false)),
            members_open: Arc::new(Mutex::new(Vec::new())),
            blocks_takeover: Arc::new(AtomicBool::new(false)),
            flushing: AtomicBool::new(false),
            slack: AtomicU32::new(0),
            claim: Mutex::new(EpochClaimView::default()),
            #[cfg(test)]
            on_claim: Mutex::new(None),
            carrier: Mutex::new(carrier),
            propose_after: Mutex::new(None),
            waits_for: Mutex::new(Vec::new()),
            wait_logged: Mutex::new(None),
            given_up: Mutex::new(BTreeSet::new()),
            retired: Mutex::new(BTreeSet::new()),
            forgotten: Mutex::new(BTreeSet::new()),
            left: AtomicBool::new(!unresolved.is_empty()),
            left_from: Default::default(),
            fault: Mutex::new(None),
            leaving: AtomicU32::new(0),
        };
        for (id, _) in unresolved {
            if proposer_of(&id) == Some(node_id) {
                // A proposer always knew what its epoch carried: a row that
                // an older build closed without a carrier had none.
                let ended = mgr.meta.end_epoch(&id, EpochEnd::Over(None));
                let _ = mgr.wrote("what an epoch carried", ended);
            }
        }
        // This node's own proposal, not activated before the restart: the
        // acks are gone, so it never will be.
        mgr.drop_own_promise();
        mgr.publish(&mgr.machine.lock().unwrap());
        mgr
    }

    /// Why this node takes no step in its epochs any more.
    pub fn fault(&self) -> Option<String> {
        self.fault.lock().unwrap().clone()
    }

    fn faulted(&self) -> bool {
        self.fault.lock().unwrap().is_some()
    }

    /// The outcome of writing an epoch row. After a storage error the row may
    /// or may not survive a restart, so no later step may rest on it. (A
    /// refusal, `Invalid`, wrote nothing.)
    fn wrote<T>(
        &self,
        what: &str,
        r: Result<T, constellation_meta::MetaError>,
    ) -> Result<T, constellation_meta::MetaError> {
        if let Err(error) = &r {
            tracing::error!(%error, "cannot record {what}");
            if !matches!(error, constellation_meta::MetaError::Invalid(_)) {
                self.fault
                    .lock()
                    .unwrap()
                    .get_or_insert_with(|| format!("cannot record {what}: {error}"));
            }
        }
        r
    }

    /// This node begins to leave. `None`: it is in an epoch.
    pub fn begin_leave(self: &Arc<Self>) -> Option<Leaving> {
        let m = self.machine.lock().unwrap();
        if m.is_open() || self.is_open() {
            return None;
        }
        self.leaving.fetch_add(1, Ordering::SeqCst);
        Some(Leaving(self.clone()))
    }

    fn is_leaving(&self) -> bool {
        self.leaving.load(Ordering::SeqCst) > 0
    }

    /// Set the flags the data path reads from the machine, under its lock.
    /// The step that moved the machine is on disk by then (ADR-99).
    fn publish(&self, m: &EpochMachine) {
        self.active.store(m.is_active(), Ordering::Relaxed);
        self.frozen.store(m.is_frozen(), Ordering::Relaxed);
        let carrierless = m.is_active() && self.carrier.lock().unwrap().0.is_none();
        self.writes_refused
            .store(m.is_frozen() || carrierless, Ordering::Relaxed);
        *self.members_open.lock().unwrap() = match m.current() {
            Some(p) if m.is_active() || m.is_frozen() => p.members.clone(),
            _ => Vec::new(),
        };
        self.blocks_takeover
            .store(m.blocks_s3_takeover(), Ordering::Relaxed);
        if m.promised().is_none() {
            self.waits_for.lock().unwrap().clear();
            *self.wait_logged.lock().unwrap() = None;
            self.given_up.lock().unwrap().clear();
        }
        if !m.is_open() {
            // Plan 30 §M10: in no open epoch, promises may be issued again.
            let _ = self.meta.promise_join_end();
        }
    }

    /// End this node's part in the open epoch `epoch_id`: the row first,
    /// then the machine. Returns whether it left; it stays when the row
    /// cannot be written.
    fn leave_epoch(&self, m: &mut EpochMachine, epoch_id: &str, end: EpochEnd) -> bool {
        if self.faulted() || !m.is_open() || m.current().is_none_or(|p| p.epoch_id != epoch_id) {
            return false;
        }
        let ended = self.meta.end_epoch(epoch_id, end);
        if self.wrote("an epoch's end", ended).is_err() {
            return false;
        }
        m.close();
        self.publish(m);
        true
    }

    /// Drop this node's own promise once nobody collects its acks: only its
    /// proposer activates an epoch.
    fn drop_own_promise(&self) -> bool {
        let mut m = self.machine.lock().unwrap();
        let Some(id) = m.promised().map(|p| p.epoch_id.clone()) else {
            return false;
        };
        proposer_of(&id) == Some(self.node_id)
            && !m.collects(&id)
            && self.leave_epoch(&mut m, &id, EpochEnd::Void)
    }

    /// Plan 30 §M10: `meta.json`'s `epoch_slack`.
    pub fn set_slack(&self, epoch_slack: u32) {
        self.slack.store(epoch_slack, Ordering::Relaxed);
    }

    pub fn slack(&self) -> u32 {
        self.slack.load(Ordering::Relaxed)
    }

    /// The driver mirrors the core's claim here after every step.
    pub fn set_claim_view(&self, view: EpochClaimView) {
        #[cfg(test)]
        let published = view.clone();
        *self.claim.lock().unwrap() = view;
        #[cfg(test)]
        if let Some(on_claim) = self.on_claim.lock().unwrap().as_mut() {
            on_claim(self, &published);
        }
    }

    /// The current (or last) epoch's carried lease and stale floor.
    pub fn carrier(&self) -> (Option<EpochCarrier>, u64) {
        *self.carrier.lock().unwrap()
    }

    /// Record the activation of the promised current epoch, then take it.
    /// The carrier and the row come first, in one transaction: a node acts in
    /// an epoch only when a restart brings it back into it (ADR-99).
    /// `false`: not taken.
    fn activate(
        &self,
        m: &mut EpochMachine,
        epoch_id: &str,
        carrier: Option<EpochCarrier>,
        stale_below: u64,
    ) -> bool {
        if self.faulted() || m.promised().is_none_or(|p| p.epoch_id != epoch_id) {
            return false;
        }
        let recorded = self.meta.activate_epoch(
            epoch_id,
            carrier.map(|c| (c.node, c.epoch)),
            (CARRIER_KEY, &encode_carrier(carrier, stale_below)),
        );
        if self.wrote("an epoch's activation", recorded).is_err() {
            return false;
        }
        // (Lock order: machine, then carrier, as `publish`.)
        *self.carrier.lock().unwrap() = (carrier, stale_below);
        let taken = m.activate(epoch_id).is_ok();
        self.publish(m);
        taken
    }

    /// This node's ack for an epoch of `members`. Read only
    /// once the epoch shows as open (`publish`): the driver sends nothing
    /// from then on that moves the lease on, and what it sent before is in the
    /// claim (`Core::withholds`). So with the seals (ADR-118): the join gate is
    /// closed, and from then on this node seals no tenure that the epoch may
    /// carry (`Meta::seal_tenure`). `None`: they could not be read.
    fn my_ack(&self, members: &[u64]) -> Option<Ack> {
        let sealed = match self.meta.sealed_bodies() {
            Ok(sealed) => sealed,
            Err(error) => {
                tracing::warn!(node = self.node_id, %error, "cannot read what this node sealed: no epoch");
                return None;
            }
        };
        let view = self.claim.lock().unwrap();
        tracing::debug!(node = self.node_id, ?view, ?sealed, "epoch claim");
        Some(Ack {
            node: self.node_id,
            claim: view.claim(members),
            known: view.known,
            sealed: sealed
                .into_iter()
                .filter(|(holder, _)| members.contains(holder))
                .collect(),
        })
    }

    /// Whether this node may take part in an epoch under its own slack:
    /// `members` is at least `N − f` of the roster and contains this
    /// node, and with `f > 0` a heartbeat advertising `f` has landed.
    fn quorum_ok(&self, members: &[u64]) -> bool {
        let roster = self.roster();
        let f = self.slack();
        if roster.is_empty() || !members.contains(&self.node_id) {
            return false;
        }
        if !members.iter().all(|m| roster.contains(m)) {
            return false;
        }
        let Some(quorum) = constellation_store_s3::heartbeat::epoch_quorum(roster.len(), f) else {
            return false;
        };
        if members.len() < quorum {
            return false;
        }
        f == 0 || self.claim.lock().unwrap().advertised_slack == Some(f)
    }

    pub fn status(&self) -> constellation_control::proto::types::EpochStatus {
        let m = self.machine.lock().unwrap();
        let (active, epoch_id, members) = m.status();
        let waits_for = self.waits_for.lock().unwrap().clone();
        constellation_control::proto::types::EpochStatus {
            active,
            epoch_id,
            members,
            epoch_slack: self.slack(),
            carrier: self.carrier().0.map(|c| c.node),
            promise_until_ms: self.meta.promise_issued().unwrap_or(0),
            own_s3_outage: self.peers_reach_s3(),
            proposals: self.proposals.load(Ordering::Relaxed),
            fault: self.fault(),
            unblock: m
                .promised()
                .filter(|_| !waits_for.is_empty())
                .map(|p| wait_advice(&p.epoch_id, &waits_for, &self.roster())),
            waits_for,
            ..Default::default()
        }
    }

    pub fn writes_ok(&self) -> bool {
        self.active.load(Ordering::Relaxed) && !self.frozen.load(Ordering::Relaxed)
    }

    pub fn is_frozen(&self) -> bool {
        self.frozen.load(Ordering::Relaxed)
    }

    pub fn is_active(&self) -> bool {
        self.active.load(Ordering::Relaxed)
    }

    pub fn is_open(&self) -> bool {
        self.blocks_takeover.load(Ordering::Relaxed)
    }

    pub fn is_flushing(&self) -> bool {
        self.flushing.load(Ordering::Relaxed)
    }

    pub fn finish_flushing(&self) {
        self.flushing.store(false, Ordering::Relaxed);
    }

    /// Whether this node's own last S3 round failed (and none has
    /// succeeded since): it is in the outage itself, and joins a proposal
    /// without probing.
    pub fn s3_failing(&self) -> bool {
        self.s3_failure_since.lock().unwrap().is_some()
    }

    pub fn note_s3_success(&self) {
        *self.s3_failure_since.lock().unwrap() = None;
        self.peers_reach_s3.store(false, Ordering::Relaxed);
    }

    /// EC2 follow-up 3c: a live member answered that its S3 works, so this
    /// node's S3 failure is its own, not a bucket outage (for `status`
    /// and tests).
    pub fn peers_reach_s3(&self) -> bool {
        self.peers_reach_s3.load(Ordering::Relaxed)
    }

    /// See `propose_grace`: never below 500 ms.
    pub fn set_propose_grace(&self, grace: std::time::Duration) {
        *self.propose_grace.lock().unwrap() = grace.max(std::time::Duration::from_millis(500));
    }

    pub fn set_roster(&self, ids: Vec<u64>) {
        self.abandon_if_carrier_retired(&ids);
        *self.roster.lock().unwrap() = ids;
    }

    /// Remember the nodes whose record in the registry says retired.
    pub fn note_retired(&self, scan: &constellation_store_s3::RegistryScan) {
        let retired = scan.records.iter().filter_map(|(_, read)| match read {
            constellation_store_s3::nodes::RecordRead::Info(n) if n.retired => Some(n.node_id),
            _ => None,
        });
        self.retired.lock().unwrap().extend(retired);
    }

    pub fn roster(&self) -> Vec<u64> {
        self.roster.lock().unwrap().clone()
    }

    /// Persist a promise (BEFORE any ack is sent) then reply. Plan 30
    /// §M10: only under this node's own quorum rule, and only once its
    /// own last issued heartbeat promise has expired (the join gate).
    /// (The daemon calls [`Self::handle_propose_checked`] with its S3
    /// probe; this is the tests' form, S3 unreachable.)
    #[cfg(test)]
    pub fn handle_propose(
        &self,
        epoch_id: String,
        members: Vec<u64>,
        base: Vec<(String, u64)>,
        proposer: u64,
        proposer_slack: u32,
    ) -> Payload {
        self.handle_propose_checked(
            epoch_id,
            members,
            base,
            proposer,
            proposer_slack,
            false,
            None,
        )
    }

    /// [`Self::handle_propose`] with the member's own S3 reachability
    /// (probed by the caller just before): a member that reaches S3
    /// declines. A continuation epoch is for a bucket outage; a proposer
    /// cut from S3 on its own is not one. Joining would be harmful, not
    /// just pointless: a member of an open epoch runs no seal watch and
    /// no S3 acquisition (M10's rule (b), which keeps fast takeovers away
    /// from epochs), so if the proposer — typically the holder, whose
    /// lease the epoch carries — then died, this member would stay
    /// frozen (`EROFS`) with S3 reachable, until the holder came back.
    /// Declined, the proposer keeps acknowledging through its M9 backup
    /// (if any) until its lease runs out, and a dead holder is replaced by
    /// a seal (M9) or the TTL takeover (M10's promise check). Declining
    /// is always safe: an epoch that does not form claims nothing. The
    /// simulation's epoch coordinator has always formed epochs among the
    /// S3-cut nodes only (`tests/sim/epochs.rs`).
    ///
    /// `closed`: the epoch the proposer says it has closed, the only one
    /// this proposal may replace here (ADR-98). A refusal for an open epoch
    /// names it, so that a proposer that has closed it can ask again.
    #[allow(clippy::too_many_arguments)] // the proposal's fields
    pub fn handle_propose_checked(
        &self,
        epoch_id: String,
        members: Vec<u64>,
        base: Vec<(String, u64)>,
        proposer: u64,
        proposer_slack: u32,
        member_reaches_s3: bool,
        closed: Option<&EpochOver>,
    ) -> Payload {
        let refuse = |why: &str| {
            tracing::info!(
                epoch_id,
                proposer,
                proposer_slack,
                why,
                "declined an epoch proposal"
            );
            Payload::EpochAck {
                epoch_id: epoch_id.clone(),
                member: self.node_id,
                accepted: false,
                claim: None,
                known: 0,
                sealed: Vec::new(),
                open: None,
            }
        };
        // The proposer applied the quorum rule to its roster. Re-check it
        // here only when the proposer runs with a larger slack than this
        // node does (a change of `f` in flight): then this node's stricter
        // rule decides. Otherwise the proposer's view — as fresh as ours,
        // or fresher (a leave this node has not read yet) — stands, as it
        // always did.
        if proposer_of(&epoch_id) != Some(proposer) {
            return refuse("not its proposer's id");
        }
        if self.faulted() {
            return refuse("this node's record of its epochs failed");
        }
        if member_reaches_s3 {
            return refuse("this member reaches S3: not a bucket outage");
        }
        // (An unreadable store is not a member in good standing either.)
        if self.meta.may_be_retired().unwrap_or(true) {
            return refuse("this node may be retired: a leave's outcome is unknown");
        }
        if self.is_leaving() {
            return refuse("this node is leaving");
        }
        let own = self.slack();
        if proposer_slack > own && !self.quorum_ok(&members) {
            return refuse("not a quorum under this node's slack");
        }
        if !members.contains(&self.node_id) {
            return refuse("not a member");
        }
        if own > 0 && self.claim.lock().unwrap().advertised_slack != Some(own) {
            return refuse("this node's slack is not advertised yet");
        }
        let base: BTreeMap<String, u64> = base.into_iter().collect();
        let p = EpochPromise::new(epoch_id.clone(), members.clone(), base, now_ms());
        // Chunk epoch-liveness-gap: the open epoch's carrier, closed (it
        // proposes) and cut from S3 again before its re-claim landed,
        // proposes a fresh epoch, and this member (not the hold's owner)
        // takes it in place of the open one
        // (`EpochMachine::persist_promise_proposed`). The carrier and the
        // hold are read under the machine lock, which `handle_activate`
        // also holds while it sets the carrier with the activation: the
        // carrier read is always the open epoch's own, never the previous
        // epoch's beside a just-activated one.
        let (accepted, open) = {
            let mut m = self.machine.lock().unwrap();
            // (Asked again: a leave may have begun since.)
            if self.is_leaving() {
                return refuse("this node is leaving");
            }
            // The join gate is taken under the machine lock, as `publish`
            // gives it back: a close that ran between the gate and the
            // promise would leave this node promised with the gate open.
            match self
                .meta
                .promise_join_begin(constellation_platform::clock::protocol().now())
            {
                Ok(true) => {}
                Ok(false) => return refuse("this node's own promise has not expired"),
                Err(_) => return refuse("join gate failed"),
            }
            let carrier = self.carrier().0.map(|c| c.node);
            let holds = self.claim.lock().unwrap().epoch_held;
            let current = m.current().filter(|_| m.is_open()).cloned();
            let open = current
                .as_ref()
                .filter(|c| c.epoch_id != epoch_id)
                .map(|c| EpochOpen {
                    epoch_id: c.epoch_id.clone(),
                    active: c.state != EpochState::Promised,
                });
            let mut next = m.clone();
            let id = closed.map(|c| c.epoch_id.as_str());
            let accepted = next
                .persist_promise_proposed(p.clone(), proposer, carrier, holds, id)
                .is_ok()
                && {
                    // How the epoch this one replaces ended.
                    let replaced = open.as_ref().map(|o| {
                        let end = match closed.filter(|c| c.epoch_id == o.epoch_id) {
                            _ if o.active => EpochEnd::Closed,
                            Some(EpochOver {
                                activated: Some(carrier),
                                ..
                            }) => EpochEnd::Over(*carrier),
                            // Its proposer never activated it, or it is
                            // this node's own proposal.
                            _ => EpochEnd::Void,
                        };
                        (o.epoch_id.as_str(), end)
                    });
                    // The ack is a promise only once it is on disk.
                    let joined = self.meta.join_epoch(
                        &p.epoch_id,
                        &p.members,
                        &p.base,
                        p.promised_at,
                        replaced,
                    );
                    self.wrote("an epoch's promise", joined).is_ok()
                };
            if accepted {
                *m = next;
                // (Another epoch than the one they were for.)
                self.waits_for.lock().unwrap().clear();
                *self.wait_logged.lock().unwrap() = None;
            }
            self.publish(&m);
            (accepted, open)
        };
        if !accepted {
            tracing::info!(
                epoch_id,
                proposer,
                ?closed,
                ?open,
                "declined an epoch proposal: this node keeps its own epoch"
            );
        } else if let Some(replaced) = &open {
            tracing::info!(
                epoch_id,
                replaced = replaced.epoch_id,
                proposer,
                "joined a proposal in place of the open epoch"
            );
        }
        if !accepted {
            return Payload::EpochAck {
                epoch_id,
                member: self.node_id,
                accepted,
                claim: None,
                known: self.claim.lock().unwrap().known,
                sealed: Vec::new(),
                open,
            };
        }
        let Some(ack) = self.my_ack(&members) else {
            // (Promised: the proposer gives it up, and this node hears so when it asks.)
            return refuse("what this node sealed cannot be read");
        };
        let claim = ack.claim.map(|c| EpochClaim {
            body: c.body,
            expires_unix_ms: c.expires_unix_ms,
            may_carry: c.may_carry,
        });
        Payload::EpochAck {
            epoch_id,
            member: self.node_id,
            accepted,
            claim,
            known: ack.known,
            sealed: ack.sealed,
            open: None,
        }
    }

    /// The proposer's activation. Not taken for an epoch this node bars
    /// ([`Self::handle_query`]): then only another member's word counts.
    pub fn handle_activate(&self, activation: EpochActivation) {
        self.take_activation(&activation, false);
    }

    /// `member`: the word of a member that is in the epoch.
    fn take_activation(&self, a: &EpochActivation, member: bool) -> bool {
        // The carrier is set under the machine lock that activates: a
        // proposal handled meanwhile (`handle_propose_checked`) sees either
        // the promised epoch or the active one with its own carrier.
        let mut m = self.machine.lock().unwrap();
        let taken = match self.meta.epoch_fate(&a.epoch_id) {
            _ if self.faulted() => false,
            Ok(EpochFate::Promised { barred, .. }) if barred && !member => false,
            Ok(EpochFate::Promised { open: true, .. }) => {
                self.activate(&mut m, &a.epoch_id, a.carrier, a.stale_below)
            }
            Ok(EpochFate::Promised { open: false, .. }) => {
                // Left unresolved: now this node knows what it carried.
                let carrier = a.carrier.map(|c| (c.node, c.epoch));
                let ended = self.meta.end_epoch(&a.epoch_id, EpochEnd::Over(carrier));
                let _ = self.wrote("what an epoch carried", ended);
                false
            }
            _ => false,
        };
        tracing::info!(
            epoch_id = a.epoch_id,
            carrier = ?a.carrier,
            stale_below = a.stale_below,
            member,
            taken,
            "continuation epoch activation"
        );
        taken
    }

    /// ADR-99: another member asks what became of `epoch_id`. `retired`:
    /// its proposer was retired or lost its store, so its activation may be the one
    /// nobody heard; this node then takes none from it any more, or its
    /// "not heard" would be worth nothing a moment later.
    pub fn handle_query(&self, epoch_id: &str, retired: bool) -> EpochVerdict {
        let m = self.machine.lock().unwrap();
        if self.faulted() {
            return EpochVerdict::Unknown;
        }
        let mine = proposer_of(epoch_id) == Some(self.node_id);
        let fate = if retired && !mine {
            self.wrote("a barred epoch", self.meta.bar_epoch(epoch_id))
        } else {
            self.meta.epoch_fate(epoch_id)
        };
        match fate {
            Ok(EpochFate::Over { carrier }) => EpochVerdict::Over { carrier },
            Ok(EpochFate::Void) => EpochVerdict::Never,
            Ok(EpochFate::Active) => match m
                .current()
                .filter(|p| p.epoch_id == epoch_id && p.state != EpochState::Promised)
            {
                Some(p) => {
                    let (carrier, stale_below) = self.carrier();
                    EpochVerdict::Active {
                        members: p.members.clone(),
                        base: p.base.clone().into_iter().collect(),
                        carrier,
                        stale_below,
                    }
                }
                None => EpochVerdict::Unknown,
            },
            Ok(EpochFate::Promised { .. }) if mine => {
                if m.collects(epoch_id) {
                    EpochVerdict::Unknown
                } else {
                    EpochVerdict::Never
                }
            }
            Ok(EpochFate::Promised { barred, .. }) => EpochVerdict::Unheard { barred },
            // A proposer records its epoch before it asks anyone to join.
            Ok(EpochFate::Unknown | EpochFate::Refused) if mine => EpochVerdict::Forgotten,
            // Not "never": this node may have lost an earlier store too.
            Ok(EpochFate::Refused) => EpochVerdict::Unheard { barred: true },
            Ok(EpochFate::Unknown) => EpochVerdict::Unknown,
            Err(error) => {
                tracing::warn!(epoch_id, %error, "cannot tell what became of the epoch");
                EpochVerdict::Unknown
            }
        }
    }

    /// ADR-99: this node acked an epoch and heard neither its activation
    /// nor its end. It may be active, with a holder that acknowledges in it,
    /// so this node leaves only on an answer:
    /// - a member is in it: this node takes the activation from there;
    /// - a member was in it and left, or it was never activated;
    /// - its proposer was retired, and every member still in the roster has
    ///   heard nothing and bars it. This node does so before it asks.
    ///
    /// Otherwise it waits, and `status` says for whom.
    async fn resolve_promised(&self) {
        if let Some(q) = self.promise_query() {
            self.settle_promise(&q, self.ask(&q).await);
        }
    }

    /// ADR-99: go on asking about the epochs this node left without knowing
    /// what became of them. Until it knows, they are evidence for every
    /// tenure of a member, and a claim waits for all their members.
    pub async fn resolve_left(&self) {
        /// Questions under way at once.
        const AT_ONCE: usize = 16;
        if self.faulted() || !self.left.swap(false, Ordering::Relaxed) {
            return;
        }
        let mut rows = match self.meta.unresolved_epochs() {
            Ok(rows) => rows,
            Err(error) => {
                tracing::warn!(%error, "cannot read the epochs this node left");
                self.left.store(true, Ordering::Relaxed);
                return;
            }
        };
        if rows.is_empty() {
            return;
        }
        self.left.store(true, Ordering::Relaxed);
        let from = self.left_from.fetch_add(AT_ONCE, Ordering::Relaxed);
        let len = rows.len();
        rows.rotate_left(from % len);
        let queries: Vec<_> = rows
            .into_iter()
            .take(AT_ONCE)
            .filter_map(|(id, members)| self.query_for(id, &members))
            .collect();
        let answers = futures::future::join_all(queries.iter().map(|q| self.ask(q))).await;
        for (q, answers) in queries.iter().zip(answers) {
            self.settle_promise(q, answers);
        }
    }

    async fn ask(&self, q: &PromiseQuery) -> Vec<(u64, Option<EpochVerdict>)> {
        let query = Payload::EpochQuery {
            epoch_id: q.epoch_id.clone(),
            retired: q.retired,
        };
        futures::future::join_all(q.asked.iter().map(|n| async {
            let answer = self
                .peers
                .request_to_node_timeout(*n, &query, PROPOSE_REQUEST_TIMEOUT)
                .await;
            match answer {
                Ok(Payload::EpochVerdict { epoch_id, verdict }) if epoch_id == q.epoch_id => {
                    (*n, Some(verdict))
                }
                _ => (*n, None),
            }
        }))
        .await
    }

    /// The question about the epoch this node is promised to, if it has one
    /// to ask. Its own promise nobody collects acks for is dropped at once.
    fn promise_query(&self) -> Option<PromiseQuery> {
        if self.drop_own_promise() {
            return None;
        }
        let p = self.machine.lock().unwrap().promised().cloned()?;
        self.query_for(p.epoch_id, &p.members)
    }

    fn query_for(&self, epoch_id: String, members: &[u64]) -> Option<PromiseQuery> {
        let proposer = proposer_of(&epoch_id).filter(|n| *n != self.node_id)?;
        let mut gone = self.retired.lock().unwrap().clone();
        gone.extend(self.given_up.lock().unwrap().iter());
        if self.forgotten.lock().unwrap().contains(&epoch_id) {
            // It has nothing more to say about this one.
            gone.insert(proposer);
        }
        let retired = gone.contains(&proposer);
        if retired {
            let barred = self.meta.bar_epoch(&epoch_id);
            self.wrote("a barred epoch", barred).ok()?;
        }
        let asked = members
            .iter()
            .copied()
            .filter(|n| *n != self.node_id && !gone.contains(n))
            .collect();
        Some(PromiseQuery {
            epoch_id,
            retired,
            asked,
        })
    }

    /// Whether to log the wait for `nodes` now: when it begins, when the
    /// nodes change, and once every [`WAIT_LOG_EVERY`].
    fn wait_log_due(&self, nodes: &[u64], now: std::time::Instant) -> bool {
        let mut logged = self.wait_logged.lock().unwrap();
        let due = logged.as_ref().is_none_or(|(at, of)| {
            of != nodes || now.saturating_duration_since(*at) >= WAIT_LOG_EVERY
        });
        if due {
            *logged = Some((now, nodes.to_vec()));
        }
        due
    }

    /// Whether the epoch this node is promised to waits for `node`'s answer.
    pub fn awaits(&self, node: u64) -> bool {
        self.waits_for.lock().unwrap().contains(&node)
    }

    /// `node`, whose answer this node waits for, was fenced (`leave
    /// --node-id` here: with this node in the epoch there may be no root to
    /// retire it). `false`: it is not waited for any more.
    pub fn give_up(&self, node: u64) -> bool {
        let m = self.machine.lock().unwrap();
        let waits = m.promised().is_some() && self.awaits(node);
        if waits {
            self.given_up.lock().unwrap().insert(node);
        }
        waits
    }

    fn settle_promise(&self, q: &PromiseQuery, answers: Vec<(u64, Option<EpochVerdict>)>) {
        let id = q.epoch_id.as_str();
        let proposer = proposer_of(id);
        if answers
            .iter()
            .any(|(n, v)| Some(*n) == proposer && *v == Some(EpochVerdict::Forgotten))
        {
            // The next question goes out as for a retired proposer.
            self.forgotten.lock().unwrap().insert(id.to_string());
        }
        let end = match resolve_promise(id, q.retired, answers) {
            EpochResolved::Active(a) => {
                self.take_activation(&a, true);
                return;
            }
            EpochResolved::Over(carrier) => EpochEnd::Over(carrier),
            EpochResolved::Never => EpochEnd::Void,
            EpochResolved::Wait(nodes) => {
                let m = self.machine.lock().unwrap();
                if m.promised().is_some_and(|p| p.epoch_id == id) {
                    if self.wait_log_due(&nodes, std::time::Instant::now()) {
                        tracing::warn!("{}", wait_advice(id, &nodes, &self.roster()));
                    }
                    *self.waits_for.lock().unwrap() = nodes;
                }
                return;
            }
        };
        let mut m = self.machine.lock().unwrap();
        // Still only promised: its activation may have come in meanwhile.
        let settled = if m.promised().is_some_and(|p| p.epoch_id == id) {
            self.leave_epoch(&mut m, id, end)
        } else if !self.faulted()
            && matches!(
                self.meta.epoch_fate(id),
                Ok(EpochFate::Promised { open: false, .. })
            )
        {
            let ended = self.meta.end_epoch(id, end);
            self.wrote("what became of an epoch", ended).is_ok()
        } else {
            false
        };
        if settled {
            self.forgotten.lock().unwrap().remove(id);
            tracing::info!(epoch_id = id, ?end, "a promised epoch is over");
        }
    }

    pub async fn check_liveness(&self) {
        if !self.is_open() {
            return;
        }
        if self.machine.lock().unwrap().promised().is_some() {
            return self.resolve_promised().await;
        }
        let members = self
            .machine
            .lock()
            .unwrap()
            .current()
            .map(|p| p.members.clone())
            .unwrap_or_default();
        let mut live = vec![self.node_id];
        for id in members.iter().copied().filter(|id| *id != self.node_id) {
            if self.peers.ping_node(id).await {
                live.push(id);
            }
        }
        {
            let mut m = self.machine.lock().unwrap();
            let before = m.current().map(|p| p.state);
            m.note_live_members(&live);
            if let Some(p) = m.current().filter(|p| before != Some(p.state)) {
                // A restart checks again: a row that is behind does no harm.
                let state = if m.is_frozen() { "frozen" } else { "active" };
                let _ = self.meta.persist_epoch(
                    &p.epoch_id,
                    &p.members,
                    &p.base,
                    p.promised_at,
                    state,
                    None,
                );
            }
            self.publish(&m);
        }
        if self.is_frozen() {
            tracing::error!(
                missing = ?members.iter().filter(|m| !live.contains(m)).collect::<Vec<_>>(),
                "continuation epoch frozen: lost contact with a member (EROFS)"
            );
        }
    }

    /// If S3 is down and the live component covers the roster, propose.
    pub async fn maybe_propose(&self, base: BTreeMap<String, u64>) -> Result<bool> {
        if self.is_open() {
            return Ok(self.is_active());
        }
        // (The proposer counts itself as a member.)
        if self.faulted() || self.meta.may_be_retired()? || self.is_leaving() {
            return Ok(false);
        }
        if self
            .propose_after
            .lock()
            .unwrap()
            .is_some_and(|t| std::time::Instant::now() < t)
        {
            return Ok(false);
        }
        {
            let now = std::time::Instant::now();
            let mut since = self.s3_failure_since.lock().unwrap();
            match *since {
                None => {
                    *since = Some(now);
                    return Ok(false);
                }
                Some(first) if now.duration_since(first) < *self.propose_grace.lock().unwrap() => {
                    return Ok(false);
                }
                Some(_) => {}
            }
        }
        let roster = self.roster();
        if roster.is_empty() {
            return Ok(false);
        }
        // A single-node roster covers itself even with P2P disabled.
        // Multi-node needs successful current pings; cached status is
        // deliberately insufficient for this safety decision.
        let mut live = vec![self.node_id];
        if roster.len() > 1 {
            // Plan 30 §M10: in parallel — a missing node's ping runs to its
            // timeout, and with `f > 0` the epoch must still form while
            // the holder's lease is usable.
            let others: Vec<u64> = roster
                .iter()
                .copied()
                .filter(|id| *id != self.node_id)
                .collect();
            let answers =
                futures::future::join_all(others.iter().map(|id| self.peers.ping_node_s3(*id)))
                    .await;
            // EC2 follow-up 3c: a live member whose S3 probe just
            // succeeded (`PingS3`) says this is not a bucket outage — only this node lost S3.
            // Such a proposal is declined anyway (a member that reaches S3
            // declines), and meanwhile this node's promise holds its epoch
            // open: no S3 acquisition, rounds that only probe — its
            // closes stalled. So no proposal this time (each attempt asks
            // again: in a real bucket outage the members' probes fail,
            // within `EPOCH_MEMBER_S3_PROBE`, and the epoch forms).
            if let Some(reaching) = others
                .iter()
                .zip(&answers)
                .find(|(_, a)| **a == Some(true))
                .map(|(id, _)| *id)
            {
                self.peers_reach_s3.store(true, Ordering::Relaxed);
                // Each attempt costs every member an S3 probe: ask again
                // in a second, not every failed round.
                *self.propose_after.lock().unwrap() =
                    Some(std::time::Instant::now() + REACHES_S3_BACKOFF);
                tracing::info!(
                    member = reaching,
                    "not proposing a continuation epoch: a live member reaches S3 (only this node's S3 is away)"
                );
                return Ok(false);
            }
            self.peers_reach_s3.store(false, Ordering::Relaxed);
            live.extend(
                others
                    .iter()
                    .zip(answers)
                    .filter(|(_, up)| up.is_some())
                    .map(|(id, _)| *id),
            );
        }
        let f = self.slack();
        let Some(members) = component_quorum(self.node_id, &live, &roster, f) else {
            return Ok(false);
        };
        if !self.quorum_ok(&members) {
            return Ok(false);
        }
        let Some(proposal) = self.begin_proposal(members, base)? else {
            return Ok(false);
        };
        let Proposal {
            epoch_id,
            members,
            base,
            last_closed,
        } = &proposal;
        let base_vec: Vec<(String, u64)> = base.clone().into_iter().collect();
        let Some(own) = self.my_ack(members) else {
            self.withdraw_own_proposal(epoch_id, &[], false).await;
            return Ok(false);
        };
        let mut acks = vec![own];
        for id in members.iter().copied().filter(|id| *id != self.node_id) {
            let ask = |closed: Option<EpochOver>| {
                let payload = Payload::EpochPropose {
                    epoch_id: epoch_id.clone(),
                    members: members.clone(),
                    base: base_vec.clone(),
                    proposer: self.node_id,
                    epoch_slack: f,
                    closed,
                };
                async move {
                    self.peers
                        .request_to_node_timeout(id, &payload, PROPOSE_REQUEST_TIMEOUT)
                        .await
                }
            };
            let mut answer = ask(last_closed.clone()).await;
            if let Some(open) = self.closed_since(&answer, last_closed.as_ref()) {
                // The member is in an epoch this node closed before its last
                // one (or before a restart): name that one, once.
                answer = ask(Some(open)).await;
            }
            match answer {
                Ok(Payload::EpochAck {
                    accepted: true,
                    member,
                    claim,
                    known,
                    sealed,
                    ..
                }) if member == id => {
                    acks.push(ack_of(member, claim, known, sealed));
                    if !self.machine.lock().unwrap().collects(epoch_id) {
                        // Given up for a smaller one meanwhile: the other
                        // members need not promise it any more.
                        break;
                    }
                }
                other => {
                    tracing::warn!(peer = id, ?other, "epoch propose not acked");
                    // The member waits for a proposal with a larger id. Its
                    // proposer needs this node's ack too and is refused, or
                    // gives way: this node goes first, and soon.
                    let first = matches!(
                        &other,
                        Ok(Payload::EpochAck { open: Some(open), .. })
                            if !open.active && open.epoch_id > *epoch_id
                    );
                    self.withdraw_own_proposal(epoch_id, members, first).await;
                    return Ok(false);
                }
            }
        }
        let Some(activation) = self.finish_proposal(&proposal, &acks) else {
            // This node gave its proposal up for a smaller one meanwhile, or
            // could not record the activation: it does not act in it. The
            // members keep the promise they acked until they hear so.
            tracing::info!(epoch_id, "epoch proposal not activated");
            self.withdraw_own_proposal(epoch_id, members, false).await;
            return Ok(false);
        };
        self.peers.announce_epoch_activate(&activation).await;
        tracing::info!(
            epoch_id,
            ?members,
            slack = f,
            ?acks,
            carrier = ?activation.carrier,
            stale_below = activation.stale_below,
            "continuation epoch active"
        );
        Ok(true)
    }

    /// Promise a new epoch of `members` as its proposer. `None`: not now.
    fn begin_proposal(
        &self,
        members: Vec<u64>,
        base: BTreeMap<String, u64>,
    ) -> Result<Option<Proposal>> {
        if self.faulted() {
            return Ok(None);
        }
        // Ids grow, whatever the clock does; `new_epoch_id` keeps one from
        // coming back.
        let last = self
            .meta
            .last_epoch_stamp(self.node_id)
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        let stamp = now_ms().max(last + 1);
        let epoch_id = new_epoch_id(self.node_id, stamp);
        let p = EpochPromise::new(epoch_id.clone(), members.clone(), base.clone(), now_ms());
        let last_closed = {
            let mut m = self.machine.lock().unwrap();
            // (Asked again: a leave may have begun during the pings.)
            if self.is_leaving() {
                return Ok(None);
            }
            // (Under the lock: see `handle_propose_checked`.)
            if !self
                .meta
                .promise_join_begin(constellation_platform::clock::protocol().now())
                .map_err(|e| anyhow::anyhow!("{e}"))?
            {
                tracing::debug!("not proposing an epoch: this node's promise has not expired");
                return Ok(None);
            }
            let last = m.current().map(|p| p.epoch_id.clone());
            let mut next = m.clone();
            if let Err(why) = next.propose(p.clone()) {
                // It acked another proposal while it pinged.
                tracing::debug!(why, "not proposing an epoch");
                return Ok(None);
            }
            let joined = self
                .meta
                .join_epoch(&epoch_id, &p.members, &p.base, p.promised_at, None);
            if joined.is_ok() {
                *m = next;
            }
            self.publish(&m);
            self.wrote("this node's own proposal", joined)
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            last.and_then(|id| self.over_here(&id))
        };
        self.proposals.fetch_add(1, Ordering::Relaxed);
        Ok(Some(Proposal {
            epoch_id,
            members,
            base,
            last_closed,
        }))
    }

    /// Every member acked: resolve what the epoch carries and activate it
    /// here. `None`: this node gave the proposal up, or cannot record it.
    fn finish_proposal(&self, p: &Proposal, acks: &[Ack]) -> Option<EpochActivation> {
        let (carrier, stale_below) = constellation_authority::resolve_epoch_claims(acks);
        let carrier = carrier.map(|c| EpochCarrier {
            node: c.node,
            epoch: c.epoch,
            expires_unix_ms: c.expires_unix_ms,
        });
        let mut m = self.machine.lock().unwrap();
        if !m.collects(&p.epoch_id) || !self.activate(&mut m, &p.epoch_id, carrier, stale_below) {
            return None;
        }
        Some(EpochActivation {
            epoch_id: p.epoch_id.clone(),
            members: p.members.clone(),
            base: p.base.clone().into_iter().collect(),
            carrier,
            stale_below,
        })
    }

    /// The epoch `epoch_id`, if it is over on this node's disk (ADR-98). A
    /// record that cannot be read is none.
    fn over_here(&self, epoch_id: &str) -> Option<EpochOver> {
        if self.faulted() {
            return None;
        }
        let activated = match self.meta.epoch_fate(epoch_id) {
            Ok(EpochFate::Over { carrier }) => Some(carrier),
            Ok(EpochFate::Void) => None,
            Ok(_) => return None,
            Err(error) => {
                tracing::warn!(epoch_id, %error, "cannot tell whether the epoch is over");
                return None;
            }
        };
        Some(EpochOver {
            epoch_id: epoch_id.to_string(),
            activated,
        })
    }

    /// ADR-98: `answer` refuses a proposal for an open epoch that is over
    /// here, and that the proposal did not name (it named `named`).
    fn closed_since(
        &self,
        answer: &Result<Payload>,
        named: Option<&EpochOver>,
    ) -> Option<EpochOver> {
        let Ok(Payload::EpochAck {
            accepted: false,
            open: Some(open),
            ..
        }) = answer
        else {
            return None;
        };
        if named.is_some_and(|n| n.epoch_id == open.epoch_id) {
            return None;
        }
        self.over_here(&open.epoch_id)
    }

    /// Give this node's own proposal up, here and then at every member: the
    /// ones that acked, and the one whose answer was lost or late, may hold
    /// a promise nobody will activate (best effort; one that misses the
    /// abort keeps its promise). `soon`: propose again after
    /// [`REACHES_S3_BACKOFF`] rather than [`PROPOSE_BACKOFF`].
    async fn withdraw_own_proposal(&self, epoch_id: &str, members: &[u64], soon: bool) {
        if !self.abandon_own_proposal(epoch_id, soon) {
            // A restart may bring this node back into it, activated.
            tracing::warn!(epoch_id, "the proposal's end is not on disk: no abort sent");
            return;
        }
        let abort = Payload::EpochAbort {
            epoch_id: epoch_id.to_string(),
            proposer: self.node_id,
        };
        for member in members.iter().filter(|m| **m != self.node_id) {
            let _ = self
                .peers
                .request_to_node_timeout(*member, &abort, PROPOSE_REQUEST_TIMEOUT)
                .await;
        }
    }

    /// A proposal this node made was declined (or not answered): drop its
    /// own promise, which nobody can have activated — only the proposer
    /// activates, and only once every member acked. Proposals then back off
    /// for [`PROPOSE_BACKOFF`], so a member that keeps declining is not
    /// asked (and does not probe S3) every round. A member that acked and
    /// misses the abort asks (`resolve_promised`). Returns whether its end is
    /// on disk, so that the members may hear of it.
    fn abandon_own_proposal(&self, epoch_id: &str, soon: bool) -> bool {
        let mut m = self.machine.lock().unwrap();
        if m.collects(epoch_id) {
            // It is not activated from here on, whether or not its end can
            // be recorded now (`drop_own_promise` tries again).
            m.stop_collecting();
            self.leave_epoch(&mut m, epoch_id, EpochEnd::Void);
        }
        let backoff = if soon {
            REACHES_S3_BACKOFF
        } else {
            PROPOSE_BACKOFF
        };
        *self.propose_after.lock().unwrap() = Some(std::time::Instant::now() + backoff);
        self.over_here(epoch_id).is_some()
    }

    /// A proposer abandoned `epoch_id` (`Payload::EpochAbort`): drop this
    /// member's promise for it — if it is still only `Promised`. The
    /// proposer activates only after every member acked, and it sends
    /// the abort only after giving its own promise up for good, so no
    /// activation of this id exists or will; an `Active` (or already
    /// replaced) epoch is left alone. Returns whether it dropped one.
    pub fn handle_abort(&self, epoch_id: &str, proposer: u64) -> bool {
        if proposer_of(epoch_id) != Some(proposer) {
            return false;
        }
        let mut m = self.machine.lock().unwrap();
        if self.faulted() {
            return false;
        }
        if m.promised().is_none_or(|p| p.epoch_id != epoch_id) {
            // It came before its proposal, which is then refused; or this
            // node left the epoch without knowing.
            let ended = match self.meta.epoch_fate(epoch_id) {
                Ok(EpochFate::Unknown | EpochFate::Refused) => self.meta.void_epoch(epoch_id),
                Ok(EpochFate::Promised { open: false, .. }) => {
                    self.meta.end_epoch(epoch_id, EpochEnd::Void)
                }
                _ => Ok(()),
            };
            let _ = self.wrote("an epoch's abort", ended);
            return false;
        }
        if !self.leave_epoch(&mut m, epoch_id, EpochEnd::Void) {
            return false;
        }
        tracing::info!(
            epoch_id,
            proposer,
            "epoch proposal aborted by its proposer; promise dropped"
        );
        true
    }

    /// Plan 30 §M10: the epoch's carrier was retired (admin `leave
    /// --node-id`, which fenced its lease): a member that does not own
    /// the hold abandons the epoch — the flush it waits for will never
    /// come, and the fence makes the carried lease unclaimable by anyone
    /// still holding it. The hold's owner (a handoff successor) keeps its
    /// epoch until its own flush, whose re-claim CAS the fence fails.
    /// Returns whether it abandoned.
    pub fn abandon_if_carrier_retired(&self, roster: &[u64]) -> bool {
        // (While promised, the carrier is the previous epoch's.)
        if roster.is_empty() || !(self.is_active() || self.is_frozen()) {
            return false;
        }
        let (carrier, _) = self.carrier();
        let Some(carrier) = carrier else {
            return false;
        };
        if roster.contains(&carrier.node) || carrier.node == self.node_id {
            return false;
        }
        self.abandon_open_epoch(carrier.node, "its carrier was retired (admin leave)")
    }

    /// The carrier of this node's open, frozen epoch, when this node is a
    /// member that does not own the hold (`None` otherwise): no takeover
    /// can pass while it is open (ADR-22), so the carrier is fenced from
    /// here.
    pub fn frozen_carrier(&self) -> Option<u64> {
        if !self.is_open() || !self.is_frozen() || self.claim.lock().unwrap().epoch_held {
            return None;
        }
        self.carrier()
            .0
            .map(|c| c.node)
            .filter(|n| *n != self.node_id)
    }

    /// This node fenced the carrier's leases (`leave --node-id` on a
    /// member): it leaves the epoch now and may promise, so a takeover
    /// can pass. Returns whether it abandoned.
    pub fn abandon_for_fenced_carrier(&self, carrier: u64) -> bool {
        if self.frozen_carrier() != Some(carrier) {
            return false;
        }
        self.abandon_open_epoch(carrier, "its carrier's leases were fenced (admin leave)")
    }

    /// The shared body: a member that does not own the hold closes its
    /// open epoch.
    fn abandon_open_epoch(&self, carrier: u64, why: &'static str) -> bool {
        if self.claim.lock().unwrap().epoch_held {
            return false;
        }
        {
            let mut m = self.machine.lock().unwrap();
            let Some(id) = m.current().map(|p| p.epoch_id.clone()) else {
                return false;
            };
            if m.promised().is_some() || !self.leave_epoch(&mut m, &id, EpochEnd::Closed) {
                return false;
            }
        }
        tracing::warn!(
            carrier,
            "continuation epoch abandoned: {why}; its unflushed journal is lost"
        );
        true
    }

    /// The core closes `epoch_id` (`Action::EpochClose`): no other, which
    /// may have replaced it since the core decided, and only in the state it
    /// decided for: `unresolved` for a merely promised one, which stays
    /// evidence ([`EpochEnd::Unresolved`]). Returns whether it closed.
    pub fn close(&self, epoch_id: &str, unresolved: bool) -> bool {
        let mut m = self.machine.lock().unwrap();
        if !m.is_open() || m.promised().is_some() != unresolved {
            return false;
        }
        let end = match (unresolved, proposer_of(epoch_id) == Some(self.node_id)) {
            (false, _) => EpochEnd::Closed,
            // Nobody else activates it, and this node does not from here on.
            (true, true) => EpochEnd::Void,
            (true, false) => EpochEnd::Unresolved,
        };
        if !self.leave_epoch(&mut m, epoch_id, end) {
            return false;
        }
        // (An epoch this node was only promised to has no journal here.)
        self.flushing.fetch_or(!unresolved, Ordering::Relaxed);
        self.left
            .fetch_or(end == EpochEnd::Unresolved, Ordering::Relaxed);
        tracing::info!(epoch_id, ?end, "continuation epoch closed");
        true
    }
}

/// Why this node, promised to `epoch_id`, waits for `nodes`, and what an
/// operator can do about it (the log line and `status.epoch.unblock`). A
/// node that is not in the roster cannot be retired, only started.
fn wait_advice(epoch_id: &str, nodes: &[u64], roster: &[u64]) -> String {
    let names: Vec<String> = nodes.iter().map(u64::to_string).collect();
    let leaves: Vec<String> = nodes
        .iter()
        .filter(|n| roster.is_empty() || roster.contains(n))
        .map(|n| format!("constellation leave --node-id {n}"))
        .collect();
    let mut advice = format!(
        "epoch {epoch_id} may be active, so this node takes no lease over until it has an \
         answer from node(s) {}: start them first, and any other member that is down, as each may \
         know the answer. One that runs needs its connection back, or a look at its \
         status.epoch.fault, not a leave",
        names.join(", ")
    );
    if !leaves.is_empty() {
        advice += &format!(
            "; only if the disk of one is really lost, and the others are up: read \"A node whose disk is lost\" in docs/how-to-guides/operations/stuck-changes.md \
             first, then run {} (changes only that node had are lost, also acknowledged ones)",
            leaves.join(" or ")
        );
    }
    advice
}

/// Refresh the epoch coordinator's write-eligible roster from one LIST of
/// the registry, and hand back the scan so that the authority core's roster
/// object is fed from the same read (ADR-50); `None` when the registry was
/// unreachable.
///
/// Fail-closed where it matters: a registry that answers but cannot be
/// fully parsed clears the roster (an empty roster never satisfies a
/// quorum, so no epoch activates on a registry we could not fully read).
/// Plan 30 §M10: an S3 *outage* (the read fails at the transport) keeps
/// the last complete roster instead — clearing it there made every
/// continuation epoch race the next 5 s refresh after the outage began,
/// since the outage is exactly when an epoch forms. The kept roster is
/// as stale as it would be between two refreshes; a node enrolled during
/// the outage is plan 30 §M10's known gap (see PROGRESS.md). The core's
/// roster is not the epochs': it keeps the nodes the scan did read and
/// treats the peer set as unknown, never as empty.
pub async fn poll_registry(
    epochs: &EpochManager,
    store: Arc<dyn object_store::ObjectStore>,
) -> Option<constellation_store_s3::RegistryScan> {
    let scan = constellation_store_s3::registry_scan(store.as_ref()).await;
    if let Ok(scan) = &scan {
        epochs.note_retired(scan);
    }
    apply_roster(
        epochs,
        match &scan {
            Ok(scan) => scan.roster(),
            Err(e) => Err(constellation_store_s3::StoreError::Registry(format!(
                "registry unreachable: {e}"
            ))),
        },
        scan.is_err(),
    );
    epochs.resolve_left().await;
    scan.ok()
}

/// Install a roster read: a complete one is the roster; an incomplete
/// registry (a record that vanished or does not parse) empties it
/// (continuation epochs stay unavailable: fail closed); an unreachable
/// one (`unreachable`) keeps the last complete roster.
pub fn apply_roster(
    epochs: &EpochManager,
    roster: Result<Vec<u64>, constellation_store_s3::StoreError>,
    unreachable: bool,
) -> Option<Vec<u64>> {
    match roster {
        Err(e) if unreachable => {
            tracing::warn!(
                error = %e,
                "registry unreachable; keeping the last complete write-eligible roster"
            );
            None
        }
        Ok(roster) => {
            epochs.set_roster(roster.clone());
            Some(roster)
        }
        Err(e @ constellation_store_s3::StoreError::Registry(_)) => {
            tracing::error!(
                error = %e,
                "cannot determine the write-eligible roster; continuation epochs stay unavailable"
            );
            epochs.set_roster(Vec::new());
            None
        }
        Err(e) => {
            tracing::warn!(
                error = %e,
                "registry unreachable; keeping the last complete write-eligible roster"
            );
            None
        }
    }
}

fn encode_carrier(carrier: Option<EpochCarrier>, stale_below: u64) -> String {
    match carrier {
        Some(c) => format!("{}:{}:{}:{stale_below}", c.node, c.epoch, c.expires_unix_ms),
        None => format!("-:-:-:{stale_below}"),
    }
}

fn decode_carrier(v: &str) -> Option<(Option<EpochCarrier>, u64)> {
    let parts: Vec<&str> = v.split(':').collect();
    let [node, epoch, expires, stale] = parts.as_slice() else {
        return None;
    };
    let stale_below = stale.parse().ok()?;
    if *node == "-" {
        return Some((None, stale_below));
    }
    Some((
        Some(EpochCarrier {
            node: node.parse().ok()?,
            epoch: epoch.parse().ok()?,
            expires_unix_ms: expires.parse().ok()?,
        }),
        stale_below,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn manager(node: u64, slack: u32) -> (EpochManager, Arc<Meta>) {
        let meta = Arc::new(Meta::open_in_memory().unwrap());
        let m = EpochManager::new(node, meta.clone(), constellation_net::Peers::disabled());
        m.set_roster(vec![1, 2, 3]);
        m.set_slack(slack);
        m.set_claim_view(EpochClaimView {
            advertised_slack: (slack > 0).then_some(slack),
            known: 1,
            ..Default::default()
        });
        (m, meta)
    }

    fn accepted(p: &Payload) -> bool {
        matches!(p, Payload::EpochAck { accepted: true, .. })
    }

    /// The epoch this node promised to, and its carrier, survive a start whose
    /// first read of them fails. Fails before: the manager started unbound,
    /// and could promise another epoch beside it.
    #[test]
    fn a_start_does_not_forget_the_open_epoch() {
        let (m, meta) = manager(2, 0);
        assert!(accepted(&propose(&m, "1-1", 1, None)));
        m.handle_activate(activation("1-1", Some(1)));
        for read in ["open epoch", "kv_get"] {
            constellation_meta::fail_reads_on_this_thread_for_tests(read, 0, 1);
            let peers = constellation_net::Peers::disabled();
            let again = EpochManager::new(2, meta.clone(), peers);
            assert_eq!(constellation_meta::armed_read_faults_for_tests(read), 0);
            assert!(again.is_active(), "{read}");
            assert_eq!(again.carrier(), m.carrier(), "{read}");
        }
    }

    /// Plan 30 §M10: a member acks an epoch of `N − f` under its own
    /// slack, only once its own promise has expired, and holds the join
    /// gate (no promise is issued) while the epoch is open.
    #[test]
    fn a_member_joins_a_flexible_quorum_only_past_its_own_promise() {
        // A proposer running a larger slack than this node's f = 0: two
        // of three is not a quorum here.
        let (m, _) = manager(1, 0);
        assert!(!accepted(&m.handle_propose(
            "2-1".into(),
            vec![1, 2],
            vec![],
            2,
            1
        )));
        // f = 1 but this node's promise is still out.
        let (m, meta) = manager(1, 1);
        assert!(meta
            .promise_issue(60_000, constellation_platform::clock::protocol().now())
            .unwrap());
        assert!(!accepted(&m.handle_propose(
            "2-1".into(),
            vec![1, 2],
            vec![],
            2,
            1
        )));
        // Expired: joins, and no promise can be issued while open.
        let (m, meta) = manager(1, 1);
        assert!(meta
            .promise_issue(0, constellation_platform::clock::protocol().now())
            .unwrap());
        assert!(accepted(&m.handle_propose(
            "2-1".into(),
            vec![1, 2],
            vec![],
            2,
            1
        )));
        assert!(m.is_open());
        assert!(
            !meta
                .promise_issue(60_000, constellation_platform::clock::protocol().now())
                .unwrap(),
            "gated"
        );
        // A leave whose outcome is unknown: this node may be no member.
        let (m, meta) = manager(1, 1);
        meta.kv_set(constellation_meta::LEAVE_UNSETTLED, "1")
            .unwrap();
        let propose = || m.handle_propose("2-1".into(), vec![1, 2], vec![], 2, 1);
        assert!(!accepted(&propose()) && !m.is_open());
        meta.kv_del(constellation_meta::LEAVE_UNSETTLED).unwrap();
        assert!(accepted(&propose()));
        // Not advertised yet: refused.
        let (m, _) = manager(1, 1);
        m.set_claim_view(EpochClaimView::default());
        assert!(!accepted(&m.handle_propose(
            "2-1".into(),
            vec![1, 2],
            vec![],
            2,
            1
        )));
    }

    /// A node that may be retired proposes no epoch: it would count itself as
    /// a member.
    #[tokio::test]
    async fn a_node_that_may_be_retired_proposes_no_epoch() {
        let (m, meta) = manager(1, 0);
        m.set_roster(vec![1]);
        m.set_propose_grace(std::time::Duration::ZERO);
        // S3 has failed for longer than the grace.
        let grace = *m.propose_grace.lock().unwrap();
        *m.s3_failure_since.lock().unwrap() = std::time::Instant::now().checked_sub(grace);
        meta.kv_set(constellation_meta::LEAVE_UNSETTLED, "1")
            .unwrap();
        assert!(!m.maybe_propose(BTreeMap::new()).await.unwrap());
        meta.kv_del(constellation_meta::LEAVE_UNSETTLED).unwrap();
        assert!(m.maybe_propose(BTreeMap::new()).await.unwrap());
        assert!(m.is_open());
    }

    /// A node that leaves enters no epoch, asked or by itself, until every
    /// leave under way is over; and one in an epoch does not begin to leave.
    #[tokio::test]
    async fn a_node_that_leaves_enters_no_epoch() {
        let (m, meta) = manager(1, 0);
        let m = Arc::new(m);
        m.set_roster(vec![1]);
        m.set_propose_grace(std::time::Duration::ZERO);
        *m.s3_failure_since.lock().unwrap() = Some(std::time::Instant::now());
        let join = || accepted(&m.handle_propose("1-1".into(), vec![1], vec![], 1, 0));
        let leaves = [m.begin_leave().unwrap(), m.begin_leave().unwrap()];
        for leaving in leaves {
            assert!(!join());
            assert!(!m.maybe_propose(BTreeMap::new()).await.unwrap());
            assert!(!m.is_open());
            // (The join gate was not left shut.)
            let now = constellation_platform::clock::protocol().now();
            assert!(meta.promise_issue(0, now).unwrap());
            drop(leaving);
        }
        assert!(join() && m.is_open());
        assert!(m.begin_leave().is_none());
    }

    /// A node that promised an epoch and never heard of it again does not begin
    /// to leave: the epoch may be active, with it as a member. The refusal
    /// says what ends the wait, and the leave can begin once the proposer is
    /// given up and nobody else has heard of the epoch.
    #[test]
    fn a_leave_begins_once_a_promise_is_settled() {
        let (two, _) = manager(2, 0);
        let two = Arc::new(two);
        let (three, _) = manager(3, 0);
        assert!(accepted(&propose(&two, "1-1", 1, None)));
        two.set_roster(vec![1, 2, 3]);
        ask(&two, &[(1, None), (3, Some(&three))]);
        assert!(two.begin_leave().is_none());
        assert_eq!(two.status().waits_for, [1]);
        let refusal = crate::leave::LeaveError::OpenEpoch.to_string();
        assert!(refusal.contains("whose answer"), "{refusal}");
        assert!(refusal.contains("`leave --node-id`"), "{refusal}");
        assert!(two.give_up(1));
        ask(&two, &[(3, None)]);
        assert!(two.begin_leave().is_none(), "node 3 may be in it");
        ask(&two, &[(3, Some(&three))]);
        assert!(two.begin_leave().is_some());
    }

    /// Plan 30 §M10: the members of an epoch whose carrier was retired
    /// (admin leave fenced its lease) abandon it — unless they own the
    /// hold, which flushes (its re-claim fails on the fence) — and may
    /// promise again.
    #[test]
    fn members_abandon_an_epoch_whose_carrier_was_retired() {
        let (m, meta) = manager(1, 1);
        assert!(accepted(&m.handle_propose(
            "2-1".into(),
            vec![1, 2],
            vec![],
            2,
            1
        )));
        m.handle_activate(EpochActivation {
            epoch_id: "2-1".into(),
            members: vec![1, 2],
            base: vec![],
            carrier: Some(EpochCarrier {
                node: 2,
                epoch: 1,
                expires_unix_ms: 5,
            }),
            stale_below: 1,
        });
        assert!(m.is_active());
        assert_eq!(m.carrier().0.map(|c| c.node), Some(2));
        // The carrier stays in the roster: nothing happens.
        m.set_roster(vec![1, 2, 3]);
        assert!(m.is_open());
        // A hold owner does not abandon.
        m.set_claim_view(EpochClaimView {
            epoch_held: true,
            ..Default::default()
        });
        m.set_roster(vec![1, 3]);
        assert!(m.is_open());
        m.set_claim_view(EpochClaimView::default());
        m.set_roster(vec![1, 3]);
        assert!(!m.is_open(), "abandoned");
        assert!(
            meta.promise_issue(1_000, constellation_platform::clock::protocol().now())
                .unwrap(),
            "promises again"
        );
        // The carrier survives a restart of the coordinator.
        let again = EpochManager::new(1, meta, constellation_net::Peers::disabled());
        assert_eq!(again.carrier().0.map(|c| c.node), Some(2));
    }

    /// A member of a frozen epoch whose carrier is dead fences it from
    /// here (`leave --node-id`) and leaves the epoch: only a frozen
    /// epoch, only the carrier, never the hold's owner.
    #[tokio::test]
    async fn a_member_leaves_an_epoch_whose_frozen_carrier_it_fenced() {
        let (m, meta) = manager(1, 1);
        assert!(accepted(&m.handle_propose(
            "2-1".into(),
            vec![1, 2],
            vec![],
            2,
            1
        )));
        m.handle_activate(EpochActivation {
            epoch_id: "2-1".into(),
            members: vec![1, 2],
            base: vec![],
            carrier: Some(EpochCarrier {
                node: 2,
                epoch: 1,
                expires_unix_ms: 5,
            }),
            stale_below: 1,
        });
        assert!(m.is_active());
        assert_eq!(m.frozen_carrier(), None, "active: not frozen");
        assert!(!m.abandon_for_fenced_carrier(2));
        assert!(m.is_open());
        // Peers are unreachable: the epoch freezes.
        m.check_liveness().await;
        assert!(m.is_frozen());
        assert_eq!(m.frozen_carrier(), Some(2));
        // Not the carrier: nothing happens.
        assert!(!m.abandon_for_fenced_carrier(3));
        assert!(m.is_open());
        // The hold's owner keeps its epoch.
        m.set_claim_view(EpochClaimView {
            epoch_held: true,
            ..Default::default()
        });
        assert_eq!(m.frozen_carrier(), None);
        assert!(!m.abandon_for_fenced_carrier(2));
        assert!(m.is_open());
        m.set_claim_view(EpochClaimView::default());
        assert!(m.abandon_for_fenced_carrier(2));
        assert!(!m.is_open() && !m.is_frozen());
        assert_eq!(m.frozen_carrier(), None);
        assert!(
            meta.promise_issue(1_000, constellation_platform::clock::protocol().now())
                .unwrap(),
            "promises again"
        );
    }

    /// A member that reaches S3 declines a proposal and persists no
    /// promise; the same member cut from S3 joins.
    #[test]
    fn a_member_that_reaches_s3_declines_an_epoch() {
        let (mgr, _meta) = manager(2, 0);
        mgr.set_roster(vec![1, 2]);
        let declined =
            mgr.handle_propose_checked("1-1".into(), vec![1, 2], vec![], 1, 0, true, None);
        assert!(!accepted(&declined), "{declined:?}");
        assert!(!mgr.is_open(), "no promise persisted");
        let joined =
            mgr.handle_propose_checked("1-2".into(), vec![1, 2], vec![], 1, 0, false, None);
        assert!(accepted(&joined), "{joined:?}");
        assert!(mgr.is_open());
    }

    /// A member that acked a proposal the proposer then abandoned drops
    /// its promise on the abort; an active epoch, or another proposal's
    /// promise, is not touched.
    #[test]
    fn an_abort_drops_only_the_named_promised_epoch() {
        let (mgr, _meta) = manager(2, 0);
        mgr.set_roster(vec![1, 2, 3]);
        let ack =
            mgr.handle_propose_checked("1-7".into(), vec![1, 2, 3], vec![], 1, 0, false, None);
        assert!(accepted(&ack), "{ack:?}");
        assert!(mgr.is_open());
        assert!(!mgr.handle_abort("1-6", 1), "another id");
        assert!(mgr.is_open());
        assert!(mgr.handle_abort("1-7", 1));
        assert!(!mgr.is_open(), "the promise is dropped");
        // Active: an abort (which no proposer sends after activating) is
        // ignored.
        let ack =
            mgr.handle_propose_checked("1-8".into(), vec![1, 2, 3], vec![], 1, 0, false, None);
        assert!(accepted(&ack), "{ack:?}");
        mgr.handle_activate(constellation_net::EpochActivation {
            epoch_id: "1-8".into(),
            members: vec![1, 2, 3],
            base: vec![],
            carrier: None,
            stale_below: 0,
        });
        assert!(!mgr.handle_abort("1-8", 1));
        assert!(mgr.is_active());
    }

    /// `epoch-member-lost`: an active epoch that carries no lease has no
    /// authority anywhere; its writes are refused at once (`EROFS`), as a
    /// frozen epoch's are, instead of waiting out the acquire deadline.
    /// One carrying a lease writes.
    #[test]
    fn an_epoch_carrying_no_lease_refuses_writes() {
        for (id, carrier) in [
            ("1-1", None),
            (
                "1-2",
                Some(EpochCarrier {
                    node: 1,
                    epoch: 1,
                    expires_unix_ms: 1,
                }),
            ),
        ] {
            let (mgr, _meta) = manager(2, 0);
            mgr.set_roster(vec![1, 2]);
            let ack = mgr.handle_propose_checked(id.into(), vec![1, 2], vec![], 1, 0, false, None);
            assert!(accepted(&ack), "{ack:?}");
            assert!(!mgr.writes_refused.load(Ordering::Relaxed), "promised only");
            mgr.handle_activate(constellation_net::EpochActivation {
                epoch_id: id.into(),
                members: vec![1, 2],
                base: vec![],
                carrier,
                stale_below: 0,
            });
            assert!(mgr.is_active());
            assert_eq!(
                mgr.writes_refused.load(Ordering::Relaxed),
                carrier.is_none(),
                "{carrier:?}"
            );
        }
    }

    /// Chunk epoch-liveness-gap: a member of an active epoch carrying
    /// node 1's lease takes node 1's fresh proposal in place of it (node 1
    /// closed that epoch and was cut from S3 again before its re-claim
    /// landed), and stays open throughout (no promise in between). Another
    /// proposer is refused, and so is node 1 at a member owning the hold.
    #[test]
    fn a_member_takes_the_carriers_fresh_epoch_in_place_of_the_open_one() {
        let carried = |node| {
            Some(EpochCarrier {
                node,
                epoch: 1,
                expires_unix_ms: 5,
            })
        };
        let activated = |carrier| {
            let (mgr, meta) = manager(2, 0);
            let ack =
                mgr.handle_propose_checked("1-1".into(), vec![1, 2, 3], vec![], 1, 0, false, None);
            assert!(accepted(&ack), "{ack:?}");
            mgr.handle_activate(EpochActivation {
                epoch_id: "1-1".into(),
                members: vec![1, 2, 3],
                base: vec![],
                carrier,
                stale_below: 1,
            });
            assert!(mgr.is_active());
            (mgr, meta)
        };
        let (mgr, meta) = activated(carried(1));
        let ack = mgr.handle_propose_checked(
            "3-2".into(),
            vec![1, 2, 3],
            vec![],
            3,
            0,
            false,
            Some(&over("1-1")),
        );
        assert!(!accepted(&ack), "another proposer: {ack:?}");
        assert!(mgr.is_active());
        let ack = mgr.handle_propose_checked(
            "1-2".into(),
            vec![1, 2, 3],
            vec![],
            1,
            0,
            false,
            Some(&over("1-1")),
        );
        assert!(accepted(&ack), "{ack:?}");
        assert!(mgr.is_open() && !mgr.is_active(), "promised to the new one");
        assert_eq!(mgr.status().epoch_id.as_deref(), Some("1-2"));
        assert!(
            !meta
                .promise_issue(60_000, constellation_platform::clock::protocol().now())
                .unwrap(),
            "the join gate stayed held"
        );
        mgr.handle_activate(EpochActivation {
            epoch_id: "1-2".into(),
            members: vec![1, 2, 3],
            base: vec![],
            carrier: carried(1),
            stale_below: 1,
        });
        assert!(mgr.is_active());
        // The hold's owner (handed the hold by node 1 in the epoch) never
        // takes it: node 1 cannot have closed while it holds, and a second
        // hold would stand beside its own.
        let (mgr, _meta) = activated(carried(1));
        mgr.set_claim_view(EpochClaimView {
            epoch_held: true,
            known: 1,
            ..Default::default()
        });
        let ack = mgr.handle_propose_checked(
            "1-2".into(),
            vec![1, 2, 3],
            vec![],
            1,
            0,
            false,
            Some(&over("1-1")),
        );
        assert!(!accepted(&ack), "the hold owner: {ack:?}");
        assert_eq!(mgr.status().epoch_id.as_deref(), Some("1-1"));
        // An epoch carrying no lease (or another node's) is not node 1's.
        for carrier in [None, carried(3)] {
            let (mgr, _meta) = activated(carrier);
            let ack = mgr.handle_propose_checked(
                "1-2".into(),
                vec![1, 2, 3],
                vec![],
                1,
                0,
                false,
                Some(&over("1-1")),
            );
            assert!(!accepted(&ack), "carrier {carrier:?}: {ack:?}");
        }
    }

    fn activation(id: &str, carrier: Option<u64>) -> EpochActivation {
        EpochActivation {
            epoch_id: id.into(),
            members: vec![1, 2, 3],
            base: vec![],
            carrier: carrier.map(|node| EpochCarrier {
                node,
                epoch: 1,
                expires_unix_ms: 5,
            }),
            stale_below: 1,
        }
    }

    /// `id` was activated once, carrying node 1's lease, and is over.
    fn over(id: &str) -> EpochOver {
        EpochOver {
            epoch_id: id.into(),
            activated: Some(Some((1, 1))),
        }
    }

    fn propose(mgr: &EpochManager, id: &str, from: u64, closed: Option<&str>) -> Payload {
        let closed = closed.map(over);
        let all = vec![1, 2, 3];
        mgr.handle_propose_checked(id.into(), all, vec![], from, 0, false, closed.as_ref())
    }

    /// The driver publishes the claim with a renewal's end in it, then looks
    /// whether an epoch is open; a proposal shows it as open, then reads the
    /// claim. In whichever order they meet, a renewal that is sent is in the
    /// ack.
    #[test]
    fn a_renewal_that_is_sent_is_in_the_ack() {
        let claim = |expires_unix_ms| EpochClaimView {
            held: Some(replicix_objcas::Lease {
                expires_unix_ms,
                ..replicix_objcas::Lease::granted("p0", 2, 1, 1_000)
            }),
            known: 1,
            ..Default::default()
        };
        let (mut sent, mut held_back) = (0, 0);
        for i in 0..2_000u32 {
            let (m, _meta) = manager(2, 0);
            m.set_claim_view(claim(1_000));
            let start = std::sync::Barrier::new(2);
            let (ack, sends) = std::thread::scope(|s| {
                let ack = s.spawn(|| {
                    start.wait();
                    propose(&m, "1-1", 1, None)
                });
                start.wait();
                // (The ack takes a while to get there.)
                for _ in 0..i * 8 {
                    std::hint::spin_loop();
                }
                m.set_claim_view(claim(2_000));
                let sends = !m.is_open();
                (ack.join().unwrap(), sends)
            });
            let Payload::EpochAck {
                accepted: true,
                claim: Some(acked),
                ..
            } = ack
            else {
                panic!("{ack:?}");
            };
            if sends {
                sent += 1;
                assert_eq!(acked.expires_unix_ms, 2_000, "sent, and not in the ack");
            } else {
                held_back += 1;
            }
        }
        assert!(sent > 0 && held_back > 0, "{sent} sent, {held_back} not");
    }

    /// ADR-118: this node seals node 1's lease for a claimant while it acks an epoch with
    /// node 1. In whichever order they meet, a seal that is made is in the ack.
    #[test]
    fn a_seal_that_is_made_is_in_the_ack() {
        let body = LeaseBody {
            epoch: 4,
            config_version: 2,
            holder_wait_ms: 9,
        };
        let (mut made, mut refused) = (0, 0);
        // (Longer on a loaded machine, until both orders were seen.)
        for i in 0..50_000u32 {
            if i >= 2_000 && made > 0 && refused > 0 {
                break;
            }
            let (m, meta) = manager(2, 0);
            let start = std::sync::Barrier::new(2);
            let (ack, seals) = std::thread::scope(|s| {
                let ack = s.spawn(|| {
                    start.wait();
                    propose(&m, "1-1", 1, None)
                });
                start.wait();
                for _ in 0..i % 2_000 * 8 {
                    std::hint::spin_loop();
                }
                let seals = meta.seal_tenure(1, body, false).unwrap();
                (ack.join().unwrap(), seals)
            });
            let Payload::EpochAck {
                accepted: true,
                sealed,
                ..
            } = ack
            else {
                panic!("{ack:?}");
            };
            if seals {
                made += 1;
                assert_eq!(sealed, [(1, body)], "made, and not in the ack");
            } else {
                refused += 1;
            }
        }
        assert!(made > 0 && refused > 0, "{made} made, {refused} not");
    }

    /// ADR-118: a node that cannot read what it sealed joins no epoch and proposes none.
    /// The seals of leases that no member holds are not in its ack.
    #[test]
    fn an_ack_names_what_this_node_sealed() {
        let body = |epoch| LeaseBody {
            epoch,
            config_version: 1,
            holder_wait_ms: 1,
        };
        let (m, meta) = manager(2, 0);
        for holder in [1, 9] {
            assert!(meta.seal_tenure(holder, body(3), false).unwrap());
        }
        let Payload::EpochAck { sealed, .. } = propose(&m, "1-1", 1, None) else {
            panic!("no ack");
        };
        assert_eq!(sealed, [(1, body(3))]);
        let (m, meta) = manager(2, 0);
        meta.kv_set("sealed_tenures", "damaged").unwrap();
        assert!(!accepted(&propose(&m, "1-1", 1, None)));
        assert!(m.my_ack(&[1, 2, 3]).is_none());
    }

    /// A member that keeps its own epoch says which one that is, so that a proposer that
    /// has closed it can name it (ADR-98). That needs nothing of what the member sealed.
    #[test]
    fn a_refusal_names_the_open_epoch_when_the_seals_cannot_be_read() {
        let (m, meta) = manager(2, 0);
        assert!(accepted(&propose(&m, "1-1", 1, None)));
        meta.kv_set("sealed_tenures", "damaged").unwrap();
        let Payload::EpochAck { accepted, open, .. } = propose(&m, "1-2", 1, None) else {
            panic!("no ack");
        };
        assert!(!accepted);
        assert_eq!(open.expect("the open epoch").epoch_id, "1-1");
    }

    /// A node that acked an epoch, and then another in its place, is in the
    /// later one, and shows an epoch as open all the time, after a restart too:
    /// the driver sends nothing that moves the lease on. The activation of the
    /// first is not taken any more.
    #[test]
    fn the_epoch_acked_last_is_the_open_one_across_a_restart() {
        let (m, meta) = manager(2, 0);
        let open = |m: &EpochManager| m.is_open().then(|| m.status().epoch_id).flatten();
        assert!(accepted(&propose(&m, "1-1", 1, None)));
        assert_eq!(open(&m).as_deref(), Some("1-1"));
        let given_up = EpochOver {
            epoch_id: "1-1".into(),
            activated: None,
        };
        let all = vec![1, 2, 3];
        let ack = m.handle_propose_checked("1-2".into(), all, vec![], 1, 0, false, Some(&given_up));
        assert!(accepted(&ack), "{ack:?}");
        assert_eq!(open(&m).as_deref(), Some("1-2"));
        let again = EpochManager::new(2, meta.clone(), constellation_net::Peers::disabled());
        for m in [&m, &again] {
            m.handle_activate(activation("1-1", Some(1)));
            assert!(!m.is_active());
            assert_eq!(open(m).as_deref(), Some("1-2"));
        }
        again.handle_activate(activation("1-2", Some(1)));
        assert!(again.is_active());
        assert_eq!(open(&again).as_deref(), Some("1-2"));
    }

    /// ADR-98: node 1 closed "1-1", gave up on "1-2" while this member was
    /// slow, and formed "1-3". "1-2" and its abort come in only now, before
    /// or after the activation of "1-3": this member stays in "1-3", under
    /// which node 1 acknowledges past its lease. It used to go to "1-2" and,
    /// on the abort, out of every epoch.
    #[test]
    fn a_late_proposal_and_its_abort_leave_the_later_epoch_alone() {
        for (activated_first, closed) in [
            (false, None),
            (false, Some("1-1")),
            (true, None),
            (true, Some("1-1")),
        ] {
            let (mgr, meta) = manager(2, 0);
            assert!(accepted(&propose(&mgr, "1-3", 1, Some("1-1"))));
            if activated_first {
                mgr.handle_activate(activation("1-3", Some(1)));
            }
            let late = propose(&mgr, "1-2", 1, closed);
            let Payload::EpochAck {
                accepted: false,
                open: Some(open),
                claim: None,
                ..
            } = &late
            else {
                panic!("{late:?}");
            };
            assert_eq!(open.epoch_id, "1-3", "the refusal names the open epoch");
            assert_eq!(open.active, activated_first);
            assert!(!mgr.handle_abort("1-2", 1));
            mgr.handle_activate(activation("1-2", None));
            if !activated_first {
                mgr.handle_activate(activation("1-3", Some(1)));
            }
            assert!(mgr.is_active());
            assert_eq!(mgr.status().epoch_id.as_deref(), Some("1-3"));
            assert_eq!(mgr.carrier().0.map(|c| c.node), Some(1));
            assert!(
                !meta
                    .promise_issue(60_000, constellation_platform::clock::protocol().now())
                    .unwrap(),
                "the join gate stayed held"
            );
        }
    }

    /// ADR-98: a refusal names an epoch this node closed before its last one
    /// (its fresh proposal was aborted, or it restarted): the record says
    /// so, also after a restart, and the proposer names that epoch. Not one
    /// it is in, does not know, or has named already.
    #[test]
    fn a_proposer_names_a_closed_epoch_a_member_is_still_in() {
        let (mgr, meta) = manager(1, 0);
        for id in ["1-1", "1-2"] {
            assert!(accepted(&propose(&mgr, id, 1, None)));
            mgr.handle_activate(activation(id, Some(1)));
            assert!(!mgr.close("1-0", false), "another epoch");
            assert!(mgr.close(id, false));
        }
        assert!(accepted(&propose(&mgr, "2-9", 2, None)));
        let again = EpochManager::new(1, meta, constellation_net::Peers::disabled());
        let refusal = |open: &str| {
            Ok(Payload::EpochAck {
                epoch_id: "1-5".into(),
                member: 3,
                accepted: false,
                claim: None,
                known: 0,
                sealed: Vec::new(),
                open: Some(EpochOpen {
                    epoch_id: open.into(),
                    active: true,
                }),
            })
        };
        for m in [&mgr, &again] {
            let named = m.closed_since(&refusal("1-1"), Some(&over("1-2")));
            assert_eq!(named, Some(over("1-1")));
            assert_eq!(m.closed_since(&refusal("1-1"), Some(&over("1-1"))), None);
            assert_eq!(m.closed_since(&refusal("2-9"), None), None, "open");
            assert_eq!(m.closed_since(&refusal("3-4"), None), None, "unknown");
        }
        assert_eq!(mgr.closed_since(&Err(anyhow::anyhow!("lost")), None), None);
    }

    /// Node 1 and node 2 over real endpoints, each serving the epoch
    /// messages of its manager as the daemon's bridge does.
    async fn two_nodes(name: &str) -> [(Arc<EpochManager>, Arc<Meta>); 2] {
        two_nodes_with_rival(name, None).await
    }

    /// [`two_nodes`], and node 1 acks `rival`, another node's proposal,
    /// while node 2 handles node 1's own.
    async fn two_nodes_with_rival(
        name: &str,
        rival: Option<&'static str>,
    ) -> [(Arc<EpochManager>, Arc<Meta>); 2] {
        struct Serve(Arc<EpochManager>, Option<(Arc<EpochManager>, &'static str)>);
        impl constellation_net::PeerService for Serve {
            fn segment_published(&self, _part: &str, _seq: u64, _epoch: u64) {}
            fn lease_requested(
                &self,
                _part: String,
                _requester: u64,
                _epoch_applied: Option<u64>,
            ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Payload> + Send + '_>>
            {
                Box::pin(async { Payload::Ok { req_id: 0 } })
            }
            fn node_id(&self) -> u64 {
                self.0.node_id
            }
            fn epoch_proposed(
                &self,
                epoch_id: String,
                members: Vec<u64>,
                base: Vec<(String, u64)>,
                proposer: u64,
                epoch_slack: u32,
                closed: Option<EpochOver>,
            ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Payload> + Send + '_>>
            {
                Box::pin(async move {
                    if let Some((one, rival)) = &self.1 {
                        let ack = one.handle_propose((*rival).into(), vec![1, 2], vec![], 0, 0);
                        assert!(accepted(&ack), "{ack:?}");
                    }
                    self.0.handle_propose_checked(
                        epoch_id,
                        members,
                        base,
                        proposer,
                        epoch_slack,
                        false,
                        closed.as_ref(),
                    )
                })
            }
            fn epoch_activated(&self, activation: EpochActivation) {
                self.0.handle_activate(activation);
            }
            fn epoch_queried(&self, epoch_id: &str, retired: bool) -> EpochVerdict {
                self.0.handle_query(epoch_id, retired)
            }
            fn epoch_aborted(&self, epoch_id: String, proposer: u64) {
                self.0.handle_abort(&epoch_id, proposer);
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let topic = constellation_net::topic_for(Some(&[43u8; 32]), name);
        let mut p2ps = Vec::new();
        for f in ["a.key", "b.key"] {
            let (key, _) = constellation_net::load_or_create(&dir.path().join(f)).unwrap();
            p2ps.push(constellation_net::P2p::spawn(key, topic).await.unwrap());
        }
        // As a daemon publishes them. With every address of a host that has
        // many, a connection can lose its last path and stay silent.
        let mut registry = Vec::new();
        for (id, p) in (1u64..).zip(&p2ps) {
            let addr = serde_json::to_value(p.advertised_addr().await).unwrap();
            registry.push((id, p.pubkey_hex(), addr));
        }
        let mut nodes = Vec::new();
        for (id, p2p) in (1u64..).zip(p2ps) {
            let peers = constellation_net::Peers::new(p2p, id);
            peers.refresh_registry(registry.clone());
            let meta = Arc::new(Meta::open_in_memory().unwrap());
            let mgr = Arc::new(EpochManager::new(id, meta.clone(), peers.clone()));
            mgr.set_roster(vec![1, 2]);
            // An outage as old as this node's grace.
            *mgr.s3_failure_since.lock().unwrap() =
                std::time::Instant::now().checked_sub(std::time::Duration::from_secs(5));
            let first = nodes
                .first()
                .map(|(one, _): &(Arc<EpochManager>, _)| one.clone());
            let service = Arc::new(Serve(mgr.clone(), first.zip(rival)));
            tokio::spawn(async move { peers.serve(service).await });
            nodes.push((mgr, meta));
        }
        for (mgr, other) in [(&nodes[0].0, 2), (&nodes[1].0, 1)] {
            for _ in 0..100 {
                if mgr.peers.ping_node(other).await {
                    break;
                }
            }
            assert!(mgr.peers.ping_node(other).await, "no link");
        }
        nodes.try_into().ok().expect("two nodes")
    }

    /// The whole exchange: node 2 is still in an epoch that node 1 closed
    /// before its last one, and that epoch carries node 1's lease. Node 1's
    /// proposal names the last one, is refused, names the open one, and the
    /// epoch forms in that same attempt. A restarted node 1, which names
    /// none at first, too.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_carrier_gets_its_member_back_in_one_attempt() {
        for restarted in [false, true] {
            let [(one, _), (two, _)] = two_nodes("epoch-asks-again").await;
            let act = |id: &str| EpochActivation {
                members: vec![1, 2],
                ..activation(id, Some(1))
            };
            let join = |m: &EpochManager, id: &str| {
                let ack = m.handle_propose(id.into(), vec![1, 2], vec![], 1, 0);
                assert!(accepted(&ack), "{ack:?}");
                m.handle_activate(act(id));
            };
            join(&two, "1-1");
            join(&one, "1-1");
            assert!(one.close("1-1", false));
            if restarted {
                *one.machine.lock().unwrap() = EpochMachine::new();
            } else {
                join(&one, "1-2");
                assert!(one.close("1-2", false));
            }
            assert!(one.maybe_propose(BTreeMap::new()).await.unwrap());
            assert!(one.is_active() && two.is_active());
            assert_eq!(one.status().epoch_id, two.status().epoch_id);
            assert_ne!(two.status().epoch_id.as_deref(), Some("1-1"));
        }
    }

    /// Out of whatever epoch `m` is in.
    fn leave(m: &EpochManager) {
        let mut machine = m.machine.lock().unwrap();
        if let Some(id) = machine.current().map(|p| p.epoch_id.clone()) {
            m.leave_epoch(&mut machine, &id, EpochEnd::Closed);
        }
    }

    /// Two nodes that propose at once end up in one epoch or in none, never
    /// one active without the other: node 1 used to displace the promise it
    /// had acked while it pinged with its own proposal, whose id is smaller.
    /// And one epoch does form, soon.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_proposers_never_leave_an_acked_epoch() {
        let [(one, _), (two, _)] = two_nodes("epoch-concurrent").await;
        let mut formed = 0;
        for round in 0..100u64 {
            for m in [&one, &two] {
                leave(m);
                *m.propose_after.lock().unwrap() = None;
            }
            let delay = std::time::Duration::from_micros(round * 20);
            let (a, b) = (one.clone(), two.clone());
            let first = tokio::spawn(async move { b.maybe_propose(BTreeMap::new()).await });
            tokio::time::sleep(delay).await;
            let second = tokio::spawn(async move { a.maybe_propose(BTreeMap::new()).await });
            let _ = (first.await.unwrap(), second.await.unwrap());
            let (s1, s2) = (one.status(), two.status());
            assert_eq!(
                (s1.active, &s1.epoch_id),
                (s2.active, &s2.epoch_id),
                "round {round}"
            );
            formed += u64::from(s1.active);
        }
        assert!(formed > 0, "no epoch ever formed");
    }

    /// A proposer refused for a proposal with a larger id asks again soon:
    /// that one's proposer needs its ack too and gives way. For a smaller
    /// one it is the side that waits, or both would keep colliding. The
    /// member's promise stands either way.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_smaller_of_two_colliding_proposers_asks_again_first() {
        for (held, soon) in [("2-1", true), ("0-1", false)] {
            let [(one, _), (two, _)] = two_nodes("epoch-collide").await;
            let ack = {
                let from = proposer_of(held).unwrap();
                two.handle_propose(held.into(), vec![1, 2], vec![], from, 0)
            };
            assert!(accepted(&ack), "{ack:?}");
            let before = std::time::Instant::now();
            assert!(!one.maybe_propose(BTreeMap::new()).await.unwrap());
            let after = std::time::Instant::now();
            assert!(!one.is_open());
            assert_eq!(two.status().epoch_id.as_deref(), Some(held));
            let next = one.propose_after.lock().unwrap().unwrap();
            if soon {
                assert!(next <= after + REACHES_S3_BACKOFF, "waits too long");
            } else {
                assert!(next >= before + PROPOSE_BACKOFF, "asks too soon");
            }
        }
    }

    /// Node 1 gives its own proposal up for a smaller one while node 2 acks
    /// it: it cannot activate it any more, and node 2 is told so. Node 2
    /// would else stay promised to an epoch nobody activates.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_overtaken_proposal_is_withdrawn_at_the_members() {
        let [(one, _), (two, _)] = two_nodes_with_rival("epoch-overtaken", Some("0-1")).await;
        assert!(!one.maybe_propose(BTreeMap::new()).await.unwrap());
        assert_eq!(one.status().epoch_id.as_deref(), Some("0-1"));
        assert!(one.is_open() && !one.is_active(), "its ack stands");
        assert!(!two.is_open(), "node 2 kept a promise to a dead epoch");
    }

    /// Review of chunk epoch-liveness-gap: the carrier aborts its fresh
    /// proposal (another member refused it) after this member took it in
    /// place of the open epoch. The member closes without the carried
    /// lease having moved, and is then any closed node: the join gate is
    /// released (a promise may be issued) and another proposer's epoch is
    /// taken. Safe: the carrier closed the old epoch, so no hold of it
    /// remains, and its closed claim ends at the closed lease's expiry.
    #[test]
    fn an_abort_after_a_replacement_closes_the_member() {
        let carried = Some(EpochCarrier {
            node: 1,
            epoch: 1,
            expires_unix_ms: 5,
        });
        let (mgr, meta) = manager(2, 0);
        let ack =
            mgr.handle_propose_checked("1-1".into(), vec![1, 2, 3], vec![], 1, 0, false, None);
        assert!(accepted(&ack), "{ack:?}");
        mgr.handle_activate(EpochActivation {
            epoch_id: "1-1".into(),
            members: vec![1, 2, 3],
            base: vec![],
            carrier: carried,
            stale_below: 1,
        });
        let ack = mgr.handle_propose_checked(
            "1-2".into(),
            vec![1, 2, 3],
            vec![],
            1,
            0,
            false,
            Some(&over("1-1")),
        );
        assert!(accepted(&ack), "replaced: {ack:?}");
        assert!(!mgr.handle_abort("1-1", 1), "the replaced epoch's id");
        assert!(mgr.is_open());
        assert!(mgr.handle_abort("1-2", 1));
        assert!(!mgr.is_open() && !mgr.is_active() && !mgr.is_frozen());
        assert_eq!(mgr.status().epoch_id, None);
        // Neither epoch is open on disk: a restart stays closed (the
        // replaced epoch's row was closed at the replacement).
        assert!(meta.load_open_epoch().unwrap().is_none());
        assert!(
            !EpochManager::new(2, meta.clone(), constellation_net::Peers::disabled()).is_open()
        );
        // The last activated epoch's carrier is kept (as at any close).
        assert_eq!(mgr.carrier(), (carried, 1));
        assert!(!mgr.writes_refused.load(Ordering::Relaxed));
        assert!(mgr.members_open.lock().unwrap().is_empty());
        // The join gate is released: a promise is issued (one already
        // expired, so the next join is not held back by it).
        assert!(meta
            .promise_issue(0, constellation_platform::clock::protocol().now())
            .unwrap());
        // Closed: another proposer's epoch is taken like any node's.
        let ack =
            mgr.handle_propose_checked("3-3".into(), vec![1, 2, 3], vec![], 3, 0, false, None);
        assert!(accepted(&ack), "{ack:?}");
        assert_eq!(mgr.status().epoch_id.as_deref(), Some("3-3"));
    }

    /// Review of chunk epoch-liveness-gap: an activation and a proposal
    /// handled at once. The member closed node 3's epoch and promised node
    /// 1's, whose activation carries node 1's lease; node 3 proposes
    /// meanwhile. Node 3 is not the carrier of any epoch the member is
    /// active in, so it is refused whichever runs first: the carrier is
    /// set under the lock that activates, never read stale beside it.
    #[test]
    fn a_proposal_racing_an_activation_never_sees_the_previous_carrier() {
        let carried = |node| {
            Some(EpochCarrier {
                node,
                epoch: 1,
                expires_unix_ms: 5,
            })
        };
        for round in 0..200 {
            let (mgr, _meta) = manager(2, 0);
            let ack =
                mgr.handle_propose_checked("3-1".into(), vec![1, 2, 3], vec![], 3, 0, false, None);
            assert!(accepted(&ack), "{ack:?}");
            mgr.handle_activate(EpochActivation {
                epoch_id: "3-1".into(),
                members: vec![1, 2, 3],
                base: vec![],
                carrier: carried(3),
                stale_below: 1,
            });
            assert!(mgr.close("3-1", false));
            let ack =
                mgr.handle_propose_checked("1-5".into(), vec![1, 2, 3], vec![], 1, 0, false, None);
            assert!(accepted(&ack), "{ack:?}");
            let gate = std::sync::Barrier::new(2);
            let ack = std::thread::scope(|s| {
                s.spawn(|| {
                    gate.wait();
                    mgr.handle_activate(EpochActivation {
                        epoch_id: "1-5".into(),
                        members: vec![1, 2, 3],
                        base: vec![],
                        carrier: carried(1),
                        stale_below: 1,
                    });
                });
                let proposal = s.spawn(|| {
                    gate.wait();
                    // A larger id than the promised one: only the carrier
                    // rule could take it.
                    mgr.handle_propose_checked(
                        "3-9".into(),
                        vec![1, 2, 3],
                        vec![],
                        3,
                        0,
                        false,
                        None,
                    )
                });
                proposal.join().unwrap()
            });
            assert!(!accepted(&ack), "round {round}: {ack:?}");
            assert!(mgr.is_active());
            assert_eq!(mgr.status().epoch_id.as_deref(), Some("1-5"));
            assert_eq!(mgr.carrier().0.map(|c| c.node), Some(1));
        }
    }

    /// `m` asks about the epoch it is promised to; `others` answer, `None`
    /// being a node that is down.
    fn ask(m: &EpochManager, others: &[(u64, Option<&EpochManager>)]) {
        let Some(q) = m.promise_query() else {
            return;
        };
        let answers = q
            .asked
            .iter()
            .map(|n| {
                let to = others.iter().find(|(id, _)| id == n).and_then(|(_, m)| *m);
                (*n, to.map(|to| to.handle_query(&q.epoch_id, q.retired)))
            })
            .collect();
        m.settle_promise(&q, answers);
    }

    fn may_promise(meta: &Meta) -> bool {
        let now = constellation_platform::clock::protocol().now();
        meta.promise_issue(0, now).unwrap()
    }

    /// ADR-99: node 2 acked node 1's epoch and never heard its activation. It
    /// stays in it, also over a restart, until a member that knows tells it;
    /// its core cannot close it, except for a holder outside the epoch, and
    /// `status` says for whom it waits. It used to leave once S3 was back,
    /// with node 1 still acknowledging in the epoch.
    #[test]
    fn a_member_that_heard_no_activation_waits_for_an_answer() {
        let (three, _) = manager(3, 0);
        assert!(accepted(&propose(&three, "1-1", 1, None)));
        let (two, meta) = manager(2, 0);
        assert!(accepted(&propose(&two, "1-1", 1, None)));
        let two = EpochManager::new(2, meta.clone(), constellation_net::Peers::disabled());
        two.set_roster(vec![1, 2, 3]);
        assert_eq!(two.status().unblock, None, "nobody was asked yet");
        ask(&two, &[(1, None), (3, Some(&three))]);
        assert!(!two.close("1-1", false), "the core has no say");
        assert!(two.is_open() && !two.is_active() && !may_promise(&meta));
        let status = two.status();
        assert_eq!(status.waits_for, [1]);
        let hint = status.unblock.expect("a hint");
        assert!(hint.contains("epoch 1-1 "), "{hint}");
        let (first, last) = hint
            .split_once("only if")
            .expect("the leave is the last resort");
        assert!(first.contains("node(s) 1: start them first"), "{hint}");
        assert!(first.contains("any other member that is down"), "{hint}");
        assert!(first.contains("status.epoch.fault"), "{hint}");
        assert!(last.contains("leave --node-id 1"), "{hint}");
        assert!(last.contains("lost, also acknowledged ones"), "{hint}");
        assert!(!hint.contains("--force"), "{hint}");
        // Node 3 has heard it by now: its word is as good as node 1's.
        three.handle_activate(activation("1-1", Some(1)));
        ask(&two, &[(1, None), (3, Some(&three))]);
        assert!(two.is_active());
        assert_eq!(two.carrier().0.map(|c| c.node), Some(1));
        assert_eq!(meta.epoch_fate("1-1").unwrap(), EpochFate::Active);
        assert_eq!(two.status().waits_for, [0u64; 0]);
        assert_eq!(two.status().unblock, None);
    }

    /// The nodes that a replaced epoch waited for say nothing about the new one:
    /// their leave would end no wait.
    #[test]
    fn a_replaced_epoch_leaves_no_wait_behind() {
        let (two, _) = manager(2, 0);
        assert!(accepted(&propose(&two, "1-1", 1, None)));
        ask(&two, &[]);
        assert!(two.awaits(1) && two.wait_logged.lock().unwrap().is_some());
        assert!(accepted(&propose(&two, "1-2", 1, Some("1-1"))));
        assert_eq!(two.status().waits_for, [0u64; 0]);
        assert_eq!(two.status().unblock, None);
        assert!(!two.awaits(1) && two.wait_logged.lock().unwrap().is_none());
    }

    /// The question goes out every round; the log does not repeat with it.
    #[test]
    fn the_wait_for_an_answer_is_logged_once_a_minute() {
        let (two, _) = manager(2, 0);
        assert!(accepted(&propose(&two, "1-1", 1, None)));
        let t = std::time::Instant::now();
        let sec = std::time::Duration::from_secs;
        assert!(two.wait_log_due(&[1], t), "it begins");
        assert!(!two.wait_log_due(&[1], t + sec(59)));
        assert!(two.wait_log_due(&[1], t + sec(60)));
        assert!(!two.wait_log_due(&[1], t + sec(61)));
        assert!(two.wait_log_due(&[3], t + sec(62)), "other nodes");
        // The next promise is a wait of its own.
        two.handle_activate(activation("1-1", Some(1)));
        assert!(two.wait_log_due(&[3], t + sec(63)));
    }

    /// A node this one does not find in the roster may be newer than it, or
    /// be retired already: no leave is offered for it.
    #[test]
    fn a_node_outside_the_roster_is_only_to_be_started() {
        let advice = wait_advice("1-1", &[1, 3], &[2, 3]);
        assert!(
            advice.contains("node(s) 1, 3: start them first"),
            "{advice}"
        );
        assert!(advice.contains("leave --node-id 3"), "{advice}");
        assert!(!advice.contains("leave --node-id 1"), "{advice}");
        let advice = wait_advice("1-1", &[1], &[2, 3]);
        assert!(!advice.contains("leave --node-id"), "{advice}");
    }

    /// What node 2 does on each answer of node 1, its epoch's proposer.
    #[test]
    fn a_promised_member_leaves_an_epoch_that_is_over() {
        for activated in [None, Some(None), Some(Some((1, 1)))] {
            let (one, one_meta) = manager(1, 0);
            let p = one.begin_proposal(vec![1, 2, 3], BTreeMap::new()).unwrap();
            let id = p.expect("proposed").epoch_id;
            let (two, meta) = manager(2, 0);
            assert!(accepted(&propose(&two, &id, 1, None)));
            // Node 1 still collects the acks: no answer yet.
            ask(&two, &[(1, Some(&one))]);
            assert!(two.is_open());
            if let Some(carrier) = activated {
                one_meta
                    .persist_epoch(&id, &[1, 2, 3], &BTreeMap::new(), 0, "active", carrier)
                    .unwrap();
                one_meta.end_epoch(&id, EpochEnd::Closed).unwrap();
            }
            // It restarts: whatever it had not activated it never will.
            let one = EpochManager::new(1, one_meta, constellation_net::Peers::disabled());
            assert!(!one.is_open());
            ask(&two, &[(1, Some(&one))]);
            assert!(!two.is_open() && may_promise(&meta), "{activated:?}");
            let fate = activated.map_or(EpochFate::Void, |carrier| EpochFate::Over { carrier });
            assert_eq!(meta.epoch_fate(&id).unwrap(), fate);
            // Neither the late activation nor the proposal again takes it back.
            two.handle_activate(activation(&id, Some(1)));
            assert!(!accepted(&propose(&two, &id, 1, None)));
            assert!(!two.is_open());
        }
    }

    /// The proposer of the epoch was retired, dead or not. Node 2 leaves it
    /// once node 3 as well has heard nothing and hears nothing more; it does
    /// not while node 3 is down, and `status` names node 3. If node 3 is in
    /// the epoch, so is node 2.
    #[test]
    fn a_retired_proposers_epoch_is_settled_by_the_members_left() {
        for (heard, acked) in [(true, true), (false, true), (false, false)] {
            let (two, meta) = manager(2, 0);
            let (three, three_meta) = manager(3, 0);
            assert!(accepted(&propose(&two, "1-1", 1, None)));
            if acked {
                assert!(accepted(&propose(&three, "1-1", 1, None)));
            }
            if heard {
                three.handle_activate(activation("1-1", Some(3)));
            }
            // Missing from the roster is not retired: it may be newer.
            two.set_roster(vec![2, 3]);
            ask(&two, &[(3, None)]);
            assert_eq!(two.status().waits_for, [1]);
            two.retired.lock().unwrap().insert(1);
            ask(&two, &[(3, None)]);
            assert!(two.is_open());
            assert_eq!(two.status().waits_for, [3]);
            // Asked, node 2 takes no word from node 1 itself any more.
            two.handle_activate(activation("1-1", Some(1)));
            assert!(!two.is_active());
            ask(&two, &[(3, Some(&three))]);
            assert_eq!((two.is_open(), two.is_active()), (heard, heard));
            assert_eq!(may_promise(&meta), !heard);
            // Nor does node 3, also after a restart, and a proposal that
            // comes in only now is refused.
            let three = EpochManager::new(3, three_meta, constellation_net::Peers::disabled());
            three.handle_activate(activation("1-1", Some(1)));
            assert_eq!(three.is_active(), heard);
            assert_eq!(accepted(&propose(&three, "1-1", 1, None)), acked);
        }
    }

    /// The same without a root to retire node 1: the operator gives it up on
    /// node 2 itself, for this promise only.
    #[test]
    fn a_node_given_up_here_is_waited_for_no_more() {
        let (two, _) = manager(2, 0);
        let (three, _) = manager(3, 0);
        assert!(!two.give_up(1), "nothing waits");
        for m in [&two, &three] {
            assert!(accepted(&propose(m, "1-1", 1, None)));
        }
        ask(&two, &[(3, Some(&three))]);
        assert!(two.is_open() && two.awaits(1) && !two.awaits(3));
        assert!(!two.give_up(3) && two.give_up(1));
        ask(&two, &[(3, None)]);
        assert!(two.is_open() && two.awaits(3), "node 3 may be in it");
        ask(&two, &[(3, Some(&three))]);
        assert!(!two.is_open());
        assert!(accepted(&propose(&two, "1-2", 1, None)));
        ask(&two, &[(3, Some(&three))]);
        assert!(two.awaits(1), "given up for one promise");
    }

    /// The core leaves a promised epoch for a holder outside it only: it
    /// stays evidence for every tenure, as a member that acked after this
    /// node may have brought a later one, and an activation heard later
    /// settles it. What was decided for a promised epoch does not close an
    /// active one, nor the reverse; this node's own it knows to be void.
    #[test]
    fn an_epoch_left_for_an_outside_holder_stays_evidence() {
        let (two, meta) = manager(2, 0);
        assert!(accepted(&propose(&two, "1-1", 1, None)));
        assert!(two.close("1-1", true));
        assert!(!two.is_open() && may_promise(&meta));
        let evidence = |n, e| !meta.epochs_possibly_carrying(n, e).unwrap().is_empty();
        assert!(evidence(1, 4) && evidence(3, 1) && evidence(1, 5));
        assert!(!two.is_flushing(), "it has no journal of it");
        two.handle_activate(activation("1-1", Some(1)));
        assert!(!two.is_open(), "it left");
        assert!(evidence(1, 1) && !evidence(1, 4) && !evidence(3, 1));

        let (two, _) = manager(2, 0);
        assert!(accepted(&propose(&two, "1-1", 1, None)));
        assert!(!two.close("1-1", false));
        two.handle_activate(activation("1-1", Some(1)));
        assert!(!two.close("1-1", true), "decided before the activation");
        assert!(two.is_active() && two.close("1-1", false) && two.is_flushing());

        let (one, meta) = manager(1, 0);
        let p = one.begin_proposal(vec![1, 2, 3], BTreeMap::new());
        let id = p.unwrap().expect("proposed").epoch_id;
        assert!(one.close(&id, true));
        assert_eq!(meta.epoch_fate(&id).unwrap(), EpochFate::Void);
    }

    /// An epoch left unresolved is asked about until its members say what it
    /// was, also after a restart; so is one an older build closed. Nobody
    /// has to be promised for that.
    #[test]
    fn a_left_epoch_is_asked_about_until_it_is_settled() {
        let ask_left = |m: &EpochManager, meta: &Meta, to: &EpochManager| {
            for (id, members) in meta.unresolved_epochs().unwrap() {
                let q = m.query_for(id, &members).expect("another's epoch");
                let asked = q.asked.iter();
                let answers = asked
                    .map(|n| {
                        (
                            *n,
                            (*n == 1).then(|| to.handle_query(&q.epoch_id, q.retired)),
                        )
                    })
                    .collect();
                m.settle_promise(&q, answers);
            }
        };
        let (two, meta) = manager(2, 0);
        assert!(accepted(&propose(&two, "1-1", 1, None)));
        assert!(two.close("1-1", true));
        let two = EpochManager::new(2, meta.clone(), constellation_net::Peers::disabled());
        assert!(two.left.load(Ordering::Relaxed) && !two.is_open());
        let (one, one_meta) = manager(1, 0);
        for state in ["active", "closed"] {
            // (Active: node 1 is in it, and node 2 stays out.)
            if state == "active" {
                let carrier = Some((1, 7));
                let all = [1, 2, 3];
                one_meta
                    .persist_epoch("1-1", &all, &BTreeMap::new(), 0, state, carrier)
                    .unwrap();
                ask_left(&two, &meta, &one);
                assert!(!meta.unresolved_epochs().unwrap().is_empty(), "not loaded");
            } else {
                one_meta.end_epoch("1-1", EpochEnd::Closed).unwrap();
                ask_left(&two, &meta, &one);
            }
        }
        assert!(meta.unresolved_epochs().unwrap().is_empty() && !two.is_open());
        let carries = |e| !meta.epochs_possibly_carrying(1, e).unwrap().is_empty();
        assert!(carries(7) && !carries(8));

        // Its proposer needs no answer: an older build closed it without a
        // carrier, so it had none.
        let (_, meta) = manager(1, 0);
        meta.join_epoch("1-1", &[1, 2], &Default::default(), 0, None)
            .unwrap();
        meta.end_epoch("1-1", EpochEnd::Unresolved).unwrap();
        EpochManager::new(1, meta.clone(), constellation_net::Peers::disabled());
        assert!(meta.unresolved_epochs().unwrap().is_empty());
        assert!(meta.epochs_possibly_carrying(1, 7).unwrap().is_empty());
    }

    /// Node 1 lost its store and says so. Node 2, promised to an epoch of
    /// it, treats it as retired for that epoch: node 3's word decides.
    #[test]
    fn a_proposer_that_lost_its_store_is_not_waited_for() {
        for heard in [true, false] {
            let (one, _) = manager(1, 0);
            assert_eq!(one.handle_query("1-1", false), EpochVerdict::Forgotten);
            let (two, _) = manager(2, 0);
            let (three, _) = manager(3, 0);
            for m in [&two, &three] {
                assert!(accepted(&propose(m, "1-1", 1, None)));
            }
            ask(&two, &[(1, Some(&one)), (3, None)]);
            if heard {
                three.handle_activate(activation("1-1", Some(3)));
            }
            ask(&two, &[(1, Some(&one)), (3, None)]);
            assert_eq!(two.status().waits_for, [3], "it may be in it");
            ask(&two, &[(1, Some(&one)), (3, Some(&three))]);
            assert_eq!((two.is_open(), two.is_active()), (heard, heard));
        }
        // A member without a record of it says nothing about it for sure.
        let (three, _) = manager(3, 0);
        let barred = EpochVerdict::Unheard { barred: true };
        assert_eq!(three.handle_query("1-1", true), barred);
        assert_eq!(three.handle_query("1-1", true), barred);
    }

    /// A registry read names the retired nodes, and only those are gone.
    #[tokio::test]
    async fn only_a_retirement_record_retires_a_node() {
        use constellation_store_s3::nodes::{claim_node_id, leave_node};
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let mut ids = Vec::new();
        for _ in 0..3 {
            ids.push(claim_node_id(store.clone()).await.unwrap());
        }
        leave_node(store.clone(), ids[2]).await.unwrap();
        let (m, _) = manager(ids[0], 0);
        poll_registry(&m, store).await.expect("read");
        assert_eq!(m.roster(), ids[..2]);
        assert_eq!(*m.retired.lock().unwrap(), BTreeSet::from([ids[2]]));
    }

    /// The store fails between the commit and the sync: the row may be there
    /// after a restart, and may not. Nothing rests on it: the step is not
    /// taken, no member hears of an end that may not hold, no question is
    /// answered, `status` says so, and a restart sorts it out.
    #[test]
    fn a_failed_sync_stops_every_later_step() {
        use constellation_meta::store::fail_next_epoch_sync_on_this_thread_for_tests as fail;
        let all = || vec![1, 2, 3];
        let (one, meta) = manager(1, 0);
        let p = one.begin_proposal(all(), BTreeMap::new()).unwrap().unwrap();
        let (two, two_meta) = manager(2, 0);
        assert!(accepted(&propose(&two, &p.epoch_id, 1, None)));
        fail();
        assert!(one
            .finish_proposal(&p, &[ack_of(1, None, 0, Vec::new())])
            .is_none());
        assert!(!one.is_active());
        assert!(!one.abandon_own_proposal(&p.epoch_id, false), "no abort");
        assert!(one.fault().is_some() && one.status().fault == one.fault());
        ask(&two, &[(1, Some(&one)), (3, None)]);
        assert!(two.is_open(), "node 1 may be active in it after a restart");
        assert!(!accepted(&propose(&one, "2-1", 2, None)));
        let one = EpochManager::new(1, meta, constellation_net::Peers::disabled());
        assert!(one.is_active() && one.fault().is_none());
        ask(&two, &[(1, Some(&one)), (3, None)]);
        assert!(two.is_active());

        // A member: it takes the activation again after a restart only.
        fail();
        assert!(!two.close("no", false) && two.close(&p.epoch_id, false) == two.fault().is_none());
        assert!(
            two.is_active() && two.fault().is_some(),
            "its end is not on disk"
        );
        assert_eq!(two.handle_query(&p.epoch_id, false), EpochVerdict::Unknown);
        let two = EpochManager::new(2, two_meta, constellation_net::Peers::disabled());
        assert!(!two.is_open() && two.fault().is_none());
    }

    /// What the store says of the open epoch does not decode, or its two
    /// records of the carrier disagree: the node does not start with it. It
    /// used to start in no epoch, free to promise, or in one that "carried
    /// nothing", and told the other members so.
    #[test]
    fn a_start_on_a_broken_epoch_record_is_a_store_fault() {
        let start = |broken: &dyn Fn(&Meta)| {
            let (two, meta) = manager(2, 0);
            assert!(accepted(&propose(&two, "1-1", 1, None)));
            two.handle_activate(activation("1-1", Some(1)));
            broken(&meta);
            meta.panic_on_store_fault_for_tests();
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                EpochManager::new(2, meta, constellation_net::Peers::disabled()).is_active()
            }))
            .map_err(|why| *why.downcast::<String>().expect("a message"))
        };
        let key = |v: &'static str| move |m: &Meta| m.kv_set(CARRIER_KEY, v).unwrap();
        assert_eq!(start(&|_| {}), Ok(true));
        assert_eq!(start(&key("1:1:9:0")), Ok(true), "the same tenure");
        for (what, r) in [
            (
                "a row",
                start(&|m| m.put_raw_epoch_row_for_tests("1-0", b"\x03")),
            ),
            ("the key", start(&key("garbage"))),
            ("another tenure", start(&key("1:2:5:1"))),
            ("no carrier", start(&key("-:-:-:1"))),
            ("no key", start(&key(""))),
        ] {
            let why = r.expect_err(what);
            assert!(why.contains("store fault"), "{what}: {why}");
        }
        // In no epoch the key alone is read, and still has to decode.
        let (_, meta) = manager(2, 0);
        meta.kv_set(CARRIER_KEY, "garbage").unwrap();
        meta.panic_on_store_fault_for_tests();
        let start = || EpochManager::new(2, meta, constellation_net::Peers::disabled());
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(start)).is_err());
        // A promised epoch has no carrier yet: the key is the last one's.
        let (two, meta) = manager(2, 0);
        meta.panic_on_store_fault_for_tests();
        meta.kv_set(CARRIER_KEY, "3:9:5:1").unwrap();
        assert!(accepted(&propose(&two, "1-1", 1, None)));
        let two = EpochManager::new(2, meta, constellation_net::Peers::disabled());
        assert!(two.is_open() && !two.is_active());
    }

    /// A step that cannot be recorded is not taken: no ack without its row,
    /// no activation, no epoch active in memory alone.
    #[test]
    fn what_cannot_be_recorded_does_not_happen() {
        let (two, meta) = manager(2, 0);
        // (A row that has ended refuses every later write.)
        meta.bar_epoch("1-1").unwrap();
        assert!(!accepted(&propose(&two, "1-1", 1, None)));
        assert!(!two.is_open() && may_promise(&meta));
        let (one, meta) = manager(1, 0);
        let all = vec![1, 2, 3];
        let p = one.begin_proposal(all, BTreeMap::new()).unwrap().unwrap();
        meta.end_epoch(&p.epoch_id, EpochEnd::Void).unwrap();
        assert!(one
            .finish_proposal(&p, &[ack_of(1, None, 0, Vec::new())])
            .is_none());
        assert!(!one.is_active() && !one.writes_ok());
        assert!(one.fault().is_none(), "a refusal writes nothing");
        one.abandon_own_proposal(&p.epoch_id, false);
        assert!(!one.is_open());
    }

    /// An epoch id is used once, also when the clock steps back or the store
    /// is lost; an abort counts only from the epoch's proposer, and also when
    /// it comes in before the proposal.
    #[test]
    fn epoch_ids_are_not_reused_and_aborts_are_checked() {
        let (one, meta) = manager(1, 0);
        let late = now_ms() + 3_600_000;
        meta.bar_epoch(&format!("1-{late}")).unwrap();
        let p = one.begin_proposal(vec![1, 2, 3], BTreeMap::new());
        let id = p.unwrap().unwrap().epoch_id;
        assert!(id.starts_with(&format!("1-{}-", late + 1)), "{id}");
        assert_eq!(proposer_of(&id), Some(1));
        assert_ne!(new_epoch_id(1, late), new_epoch_id(1, late));
        let (two, _) = manager(2, 0);
        assert!(!accepted(&propose(&two, "1-1", 3, None)), "not node 3's id");
        assert!(accepted(&propose(&two, "1-1", 1, None)));
        assert!(!two.handle_abort("1-1", 3));
        assert!(two.is_open());
        assert!(two.handle_abort("1-1", 1));
        assert!(!two.handle_abort("1-2", 1), "nothing to drop");
        assert!(!accepted(&propose(&two, "1-2", 1, None)), "aborted");
        assert!(accepted(&propose(&two, "1-3", 1, None)));
    }

    enum Msg {
        Propose(String, Option<EpochOver>),
        Ack(Box<Payload>),
        Activate(EpochActivation),
        Abort(String),
        Query(String, bool),
        Verdict(String, EpochVerdict),
    }

    /// Three real managers over a network that delays, reorders, repeats and
    /// drops their messages, with restarts anywhere, and in some runs a node
    /// retired while its messages are still under way, one that loses its
    /// store, or syncs that fail.
    struct Net {
        rng: u64,
        nodes: Vec<(EpochManager, Arc<Meta>)>,
        proposals: Vec<Option<(Proposal, BTreeMap<u64, Ack>)>>,
        queries: Vec<Option<(PromiseQuery, BTreeMap<u64, EpochVerdict>)>>,
        bag: Vec<(u64, u64, Msg)>,
        retired: Option<u64>,
        /// It lost its store, and with it what it promised.
        lost: Option<u64>,
        syncs_fail: bool,
    }

    impl Net {
        fn draw(&mut self, n: u64) -> u64 {
            // splitmix64
            self.rng = self.rng.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.rng;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            (z ^ (z >> 31)) % n
        }

        fn at(&self, n: u64) -> &EpochManager {
            &self.nodes[n as usize - 1].0
        }

        /// Node 1 holds the lease: every epoch carries it.
        fn boot(n: u64, meta: Arc<Meta>, retired: Option<u64>) -> EpochManager {
            let m = EpochManager::new(n, meta, constellation_net::Peers::disabled());
            m.set_roster((1..=3).filter(|r| Some(*r) != retired).collect());
            m.retired.lock().unwrap().extend(retired);
            let held = (n == 1).then(|| {
                serde_json::from_value(serde_json::json!({
                    "v": 1, "partition": "root", "holder": 1, "epoch": 1,
                    "expires_unix_ms": 5, "released": false, "ack_policy": "Local", "wanted_by": [], "backups": [], "config_version": 0, "granted_delegations": false,
                }))
                .expect("a lease")
            });
            m.set_claim_view(EpochClaimView {
                held,
                known: 1,
                ..Default::default()
            });
            m
        }

        fn new(seed: u64) -> Self {
            let node = |n| {
                let meta = Arc::new(Meta::open_in_memory().unwrap());
                (Self::boot(n, meta.clone(), None), meta)
            };
            Self {
                rng: seed,
                nodes: (1..=3).map(node).collect(),
                proposals: vec![None, None, None],
                queries: vec![None, None, None],
                bag: Vec::new(),
                retired: None,
                lost: None,
                syncs_fail: false,
            }
        }

        fn send(&mut self, from: u64, to: u64, msg: Msg) {
            self.bag.push((from, to, msg));
        }

        fn others(n: u64) -> impl Iterator<Item = u64> {
            (1..=3).filter(move |o| *o != n)
        }

        fn withdraw(&mut self, n: u64) {
            if let Some((p, _)) = self.proposals[n as usize - 1].take() {
                if !self.at(n).abandon_own_proposal(&p.epoch_id, false) {
                    return;
                }
                for o in Self::others(n) {
                    self.send(n, o, Msg::Abort(p.epoch_id.clone()));
                }
            }
        }

        fn propose(&mut self, n: u64) {
            if self.at(n).is_open() || self.proposals[n as usize - 1].is_some() {
                return;
            }
            let all = vec![1, 2, 3];
            let Ok(Some(p)) = self.at(n).begin_proposal(all, BTreeMap::new()) else {
                return;
            };
            for o in Self::others(n) {
                let msg = Msg::Propose(p.epoch_id.clone(), p.last_closed.clone());
                self.send(n, o, msg);
            }
            self.proposals[n as usize - 1] = Some((p, BTreeMap::new()));
        }

        fn ask(&mut self, n: u64) {
            let i = n as usize - 1;
            if let Some((q, mut got)) = self.queries[i].take() {
                // Time is up for the last round of questions.
                let answers = q.asked.iter().map(|a| (*a, got.remove(a))).collect();
                self.at(n).settle_promise(&q, answers);
                return;
            }
            if let Some(q) = self.at(n).promise_query() {
                for o in q.asked.clone() {
                    self.send(n, o, Msg::Query(q.epoch_id.clone(), q.retired));
                }
                self.queries[i] = Some((q, BTreeMap::new()));
            }
        }

        fn deliver(&mut self, from: u64, to: u64, msg: &Msg) {
            let i = to as usize - 1;
            match msg {
                Msg::Propose(id, closed) => {
                    let all = vec![1, 2, 3];
                    let ack = self.at(to).handle_propose_checked(
                        id.clone(),
                        all,
                        vec![],
                        from,
                        0,
                        false,
                        closed.as_ref(),
                    );
                    self.send(to, from, Msg::Ack(Box::new(ack)));
                }
                Msg::Ack(ack) => {
                    let Payload::EpochAck {
                        epoch_id,
                        accepted,
                        claim,
                        known,
                        sealed,
                        ..
                    } = &**ack
                    else {
                        unreachable!()
                    };
                    let Some((p, acks)) = &mut self.proposals[i] else {
                        return;
                    };
                    if p.epoch_id != *epoch_id {
                        return;
                    }
                    if !accepted {
                        let named = p.last_closed.clone();
                        let answer = Ok((**ack).clone());
                        match self.at(to).closed_since(&answer, named.as_ref()) {
                            Some(over) => {
                                self.send(to, from, Msg::Propose(epoch_id.clone(), Some(over)));
                            }
                            None => self.withdraw(to),
                        }
                        return;
                    }
                    acks.insert(from, ack_of(from, *claim, *known, sealed.clone()));
                    if acks.len() < 2 {
                        return;
                    }
                    let (p, acks) = self.proposals[i].take().expect("collecting");
                    let me = self.at(to);
                    let own = me.my_ack(&p.members).expect("the store reads");
                    let all: Vec<Ack> =
                        std::iter::once(own).chain(acks.values().cloned()).collect();
                    match me.finish_proposal(&p, &all) {
                        Some(a) => {
                            for o in Self::others(to) {
                                self.send(to, o, Msg::Activate(a.clone()));
                            }
                        }
                        None => {
                            self.proposals[i] = Some((p, acks));
                            self.withdraw(to);
                        }
                    }
                }
                Msg::Activate(a) => self.at(to).handle_activate(a.clone()),
                Msg::Abort(id) => {
                    self.at(to).handle_abort(id, from);
                }
                Msg::Query(id, retired) => {
                    let verdict = self.at(to).handle_query(id, *retired);
                    self.send(to, from, Msg::Verdict(id.clone(), verdict));
                }
                Msg::Verdict(id, verdict) => {
                    if let Some((q, got)) = &mut self.queries[i] {
                        if q.epoch_id == *id {
                            got.insert(from, verdict.clone());
                        }
                    }
                }
            }
        }

        fn restart(&mut self, n: u64) {
            let i = n as usize - 1;
            let meta = self.nodes[i].1.clone();
            self.nodes[i].0 = Self::boot(n, meta, self.retired);
            self.proposals[i] = None;
            self.queries[i] = None;
        }

        /// Node 1, in an epoch it is the holder of, acknowledges: no other
        /// node may be out of that epoch, where it could promise the lease
        /// away. (A retired node's lease epochs are fenced.)
        fn check(&self, what: &str) {
            let one = self.at(1).status();
            let (true, Some(id)) = (one.active || self.at(1).is_frozen(), one.epoch_id) else {
                return;
            };
            let gone = [self.retired, self.lost];
            for n in Self::others(1).filter(|n| !gone.contains(&Some(*n))) {
                let there = self.at(n).status().epoch_id;
                assert_eq!(there.as_deref(), Some(id.as_str()), "{what}: node {n} left");
            }
        }

        fn step(&mut self, faults: bool) {
            let live: Vec<u64> = (1..=3).filter(|n| Some(*n) != self.retired).collect();
            let n = live[self.draw(live.len() as u64) as usize];
            if faults && self.syncs_fail && self.draw(50) == 0 {
                constellation_meta::store::fail_next_epoch_sync_on_this_thread_for_tests();
            }
            match self.draw(100) {
                0..=59 if !self.bag.is_empty() => {
                    let i = self.draw(self.bag.len() as u64) as usize;
                    let (from, to, msg) = self.bag.swap_remove(i);
                    let fate = if faults { self.draw(10) } else { 9 };
                    if fate > 0 && Some(to) != self.retired {
                        self.deliver(from, to, &msg);
                    }
                    if fate == 1 || fate == 2 {
                        self.bag.push((from, to, msg));
                    }
                }
                60..=74 => self.propose(n),
                75..=89 => self.ask(n),
                90..=94 if faults => self.restart(n),
                95 if faults => self.withdraw(n),
                // S3 is back for the holder: it closes. The others follow
                // once the lease has moved.
                96 | 97 if self.at(1).is_active() => {
                    let id = self.at(1).status().epoch_id.expect("active");
                    let closed = self.at(1).close(&id, false);
                    assert!(closed || self.at(1).fault().is_some());
                }
                _ => {}
            }
        }
    }

    /// ADR-98, ADR-99: whatever is late, repeated, lost or restarted, no node
    /// is out of an epoch in which the holder acknowledges. And once messages
    /// get through again nobody stays promised to an epoch that is over. The
    /// decision for a promise is the managers' own, message by message.
    #[test]
    fn no_member_is_out_of_an_epoch_its_holder_is_in() {
        let (mut formed, mut left) = (0, 0);
        for seed in 0..400 {
            let mut net = Net::new(seed);
            let retire = (seed % 4 == 0).then(|| 2 + net.draw(2));
            net.syncs_fail = seed % 4 == 2;
            for step in 0..400 {
                if step == 200 && seed % 4 == 1 {
                    let n = 2 + net.draw(2);
                    net.lost = Some(n);
                    net.nodes[n as usize - 1].1 = Arc::new(Meta::open_in_memory().unwrap());
                    net.restart(n);
                }
                if step == 200 && retire.is_some() {
                    net.retired = retire;
                    for n in (1..=3).filter(|n| Some(*n) != retire) {
                        let roster = (1..=3).filter(|r| Some(*r) != retire).collect();
                        net.at(n).set_roster(roster);
                        net.at(n).retired.lock().unwrap().extend(retire);
                    }
                }
                let before = net.at(1).is_active();
                net.step(true);
                formed += u32::from(!before && net.at(1).is_active());
                net.check(&format!("seed {seed} step {step}"));
            }
            // The network is well again and nobody proposes any more.
            for n in 1..=3 {
                net.withdraw(n);
            }
            for round in 0..200 {
                for n in 1..=3 {
                    if net.at(n).fault().is_some() {
                        net.restart(n);
                    }
                }
                while let Some((from, to, msg)) = net.bag.pop() {
                    if Some(to) != net.retired {
                        net.deliver(from, to, &msg);
                    }
                    net.check(&format!("seed {seed} end {round}"));
                }
                for n in (1..=3).filter(|n| Some(*n) != retire) {
                    net.ask(n);
                }
            }
            for n in (1..=3).filter(|n| Some(*n) != retire) {
                let m = net.at(n);
                assert!(!m.is_open() || m.is_active(), "seed {seed}: node {n} waits");
                left += u32::from(!m.is_open());
            }
        }
        assert!(formed > 400 && left > 0, "{formed} formed, {left} left");
    }

    #[test]
    fn carrier_roundtrips_through_the_kv_encoding() {
        let c = EpochCarrier {
            node: 3,
            epoch: 7,
            expires_unix_ms: -5,
        };
        assert_eq!(
            decode_carrier(&encode_carrier(Some(c), 9)),
            Some((Some(c), 9))
        );
        assert_eq!(decode_carrier(&encode_carrier(None, 2)), Some((None, 2)));
        assert_eq!(decode_carrier("garbage"), None);
    }
}
