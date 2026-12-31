//! Plan 30 §M10: heartbeat promises and the TTL takeover's promise check
//! (flexible-quorum continuation epochs; the rule is checked by the
//! Stateright model `constellation_model::flex`), anchored to the claimed
//! lease key by plan 43 C7b.
//!
//! With `epoch_slack = f > 0` a continuation epoch may form with up to
//! `f` write-eligible nodes missing, and a missing node may still reach
//! S3. A *promise* is a node's persisted word that it is in no open epoch
//! and joins none for a while (a duration on its own wait clock), made for
//! one lease [`RenewalKey`](replicix_objcas::RenewalKey); an S3
//! takeover of a lease someone else held proceeds only when at least `f`
//! other roster nodes offer evidence for the key being claimed
//! (`store_s3::heartbeat::takeover_check`). An epoch needs `N − f`
//! members, so a taker's `f` promisers and an epoch's `N − f` members share
//! a node, which would have to be in no open epoch at an instant after the
//! key's lease had ended, and yet a member of an epoch that formed before
//! it. No clock is compared across nodes: the taker claims a key only once
//! its own observation of it has run out (a TTL on its own wait clock,
//! `LeaseState::obs_passed_for`), and the evidence is produced after that
//! (a P2P answer to a request the taker sent after it; a heartbeat the
//! promiser wrote when its own observation of the key ran out, or in answer
//! to such a request).
//!
//! # Cadence: on demand
//!
//! Nothing is published on a timer. A node promises when:
//! - a would-be taker asks for one over P2P ([`PeerMsg::PromiseRequest`],
//!   naming the key);
//! - with P2P unavailable (nobody can ask), its own observation of a foreign
//!   unreleased lease key ran out (`LeaseState::obs_passed`) and it has not
//!   promised for that key yet;
//! - its slack changed (the heartbeat advertises the slack it runs with,
//!   and a taker honours the largest one any roster node advertises).
//!
//! Every promise is persisted through the replica *before* its PUT
//! (`Replica::issue_promise`: the gate, `receipt + promise_ttl` on the
//! promiser's wait clock), and the replica refuses while a
//! continuation-epoch join holds the gate: a member publishes nothing.
//! With P2P unavailable a would-be taker cannot ask, so a node with
//! `f > 0` and no P2P link re-reads the lease every `promise_watch_ms`
//! (GETs, not PUTs) to watch it.
//!
//! # The takeover check
//!
//! In the acquisition job (`jobs.rs`), a `Plan::Claim { takeover: true }`
//! on an *expired*, unreleased lease another node held — not M9's permit
//! paths, which the claim rule keeps apart from epochs — reads
//! `heartbeat/` and asks every roster peer for a promise for the key, then
//! counts the heartbeats that name it and the grants answered. The request
//! goes out only once this node's observation of the key has run out (always
//! after `classify`; not for a fenced lease, which is claimable at once: its
//! check waits for the heartbeats and the next attempt). The heartbeat read
//! always completes first: it is where a larger advertised slack would
//! show. Exempt: the flush re-claim of exactly the lease object a
//! continuation epoch this node was a member of carried (the register
//! unchanged since formation — no other epoch can hold it, and the members
//! stay silent until the flush, so the check would deadlock).

use super::hold::{Adopt, HoldRecState};
use super::{Core, HoldRecord, Reclaim, S3For, Timer};
use crate::action::{Action, S3Op};
use crate::event::{Carrier, PeerMsg, S3Result};
use crate::ids::{Epoch, HonourMs, NodeId, Now, OpId, TimerId, WaitMs};
use crate::replica::{GateFact, Replica};
use constellation_store_s3::heartbeat::{
    effective_slack, takeover_check, Evidence, Promise, PromiseConfig, NO_TAKEOVER_DOCS,
    PROMISE_TTL_LEASE_DIVISOR,
};
use constellation_types::LeaseBody;
use replicix_objcas::RenewalKey;
use replicix_objcas::{AckPolicy, Lease, LeaseTag};
use std::collections::{BTreeMap, BTreeSet};

/// Whether a continuation epoch of `members` may carry `lease` (plan 30
/// §M10's claim rule, enforced since M9): an acknowledgement policy
/// nobody outside the epoch can take over from — `Local`, or `Backup`
/// with every listed backup a member and no reconfiguration in flight;
/// never `S3`.
pub fn lease_may_carry(lease: &Lease, members: &[NodeId], reconfig_busy: bool) -> bool {
    match lease.ack_policy {
        AckPolicy::Local => true,
        AckPolicy::Backup => lease.backups.iter().all(|b| members.contains(b)) && !reconfig_busy,
        AckPolicy::S3 => false,
    }
}

/// What this node would claim in a continuation-epoch proposal: the
/// driver's epoch coordinator reads it (it runs outside the core) when it
/// proposes or acks.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EpochClaimView {
    /// The lease this node holds usably, as the object read.
    pub held: Option<Lease>,
    /// A backup-set reconfiguration CAS is in flight or wanted.
    pub reconfig_busy: bool,
    /// The highest lease epoch this node knows exists: its own tenure, a
    /// marker or segment it applied, the successor of an epoch it sealed.
    pub known: Epoch,
    /// The slack of the last heartbeat that landed (`None`: none yet). A
    /// node forms or joins an epoch under `f > 0` only once it has
    /// advertised `f`.
    pub advertised_slack: Option<u32>,
    /// This node holds a continuation-epoch hold now.
    pub epoch_held: bool,
    /// `held` is the lease an epoch's close let go, and an acquisition
    /// CAS of this node's replacing it is out, or wrote another lease
    /// epoch: the S3 object may become one the claim does not cover
    /// (`Core::epoch_closed_claim_in_doubt`).
    pub in_doubt: bool,
}

impl EpochClaimView {
    /// The claim for an epoch of `members`.
    ///
    /// A claim in doubt (`in_doubt`) may be carried only by an epoch of
    /// this node alone (chunk epoch-liveness-gap). The other members of
    /// an epoch close once the lease object in S3 has moved past the
    /// carried one (`jobs::epoch_carrier_checked`), and a CAS still out
    /// may land after the activation and move it while this node holds
    /// the epoch: closed, they promise and may take the object over at
    /// its expiry, beside a hold that has none (`locks-blips-tight-faults`
    /// seed 409: the hold owner crashed holding, and re-adopted its
    /// persisted hold at its restart, after a member had taken the lease
    /// over). Not carried, the epoch carries no lease (the claim is the
    /// highest, `resolve_epoch_claims`), no hold is adopted, and the
    /// re-claim after S3's return settles which object stands. A CAS
    /// answered in doubt is no such case: the claim covers the object it
    /// may have written (`Core::epoch_closed_claim`).
    pub fn claim(&self, members: &[NodeId]) -> Option<LeaseClaim> {
        self.held.as_ref().map(|l| {
            let alone = members.iter().all(|m| *m == l.holder);
            LeaseClaim {
                body: LeaseBody {
                    epoch: l.epoch,
                    config_version: l.config_version,
                    holder_wait_ms: l.holder_wait_ms,
                },
                expires_unix_ms: l.expires_unix_ms,
                may_carry: lease_may_carry(l, members, self.reconfig_busy)
                    && (!self.in_doubt || alone),
            }
        })
    }
}

/// The lease that a node claims for an epoch ([`EpochClaimView::claim`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseClaim {
    /// As S3 confirmed it, never one of a write without an answer.
    pub body: LeaseBody,
    /// The latest end that a write of this node may still give the lease.
    pub expires_unix_ms: i64,
    /// Whether an epoch of these members may carry it.
    pub may_carry: bool,
}

/// One member's ack for [`resolve_epoch_claims`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EpochAckClaim {
    pub node: NodeId,
    pub claim: Option<LeaseClaim>,
    /// The highest lease epoch it knows of.
    pub known: Epoch,
    /// ADR-118: whose lease it sealed for a claimant, and the last body it did that for.
    pub sealed: Vec<(NodeId, LeaseBody)>,
}

/// Plan 30 §M10's claim resolution over a proposal's acks: the epoch
/// carries the claim at the highest lease epoch, provided no member knows a later epoch and the claim rule lets these
/// members carry it; every claim below `max(highest claim, highest
/// known)` is stale (its member was taken over and has not heard yet).
/// Returns `(carrier, stale_below)`.
pub fn resolve_epoch_claims(acks: &[EpochAckClaim]) -> (Option<Carrier>, Epoch) {
    let known = acks.iter().map(|a| a.known).max().unwrap_or(0);
    let best = acks
        .iter()
        .filter_map(|a| a.claim.map(|c| (a.node, c)))
        .max_by_key(|(node, c)| (c.body.epoch, *node));
    let top = best.map_or(0, |(_, c)| c.body.epoch);
    let stale_below = known.max(top);
    let carrier = best.and_then(|(node, c)| {
        (top >= known && c.may_carry).then_some(Carrier {
            node,
            epoch: top,
            expires_unix_ms: c.expires_unix_ms,
        })
    });
    (carrier, stale_below)
}

/// Where the durable record of a release stands (`Core::record_release`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub(crate) enum ReleaseRecord {
    /// On disk (as far as this process knows), and no later write of the
    /// key is queued: the release CAS may go out.
    Durable,
    /// The write is requested or in flight: the CAS waits for its event.
    Pending,
    /// The write failed (reported by the event handler only): the release
    /// must not go out.
    Failed,
}

#[derive(Debug, Default)]
pub(crate) struct PromiseState {
    /// Where the last promise issued (persisted) ends on this node's wait
    /// clock (0: none), mirrored from the replica: the join gate.
    pub issued: WaitMs,
    /// Plan 43 C7b: the renewal key the last heartbeat this node wrote
    /// names (not persisted: a restarted node promises once more, which
    /// costs one PUT). A slack advertisement carries it again, so that
    /// re-publishing the heartbeat does not take the evidence back.
    pub promised_key: Option<RenewalKey>,
    /// The slack of the last heartbeat that landed.
    pub advertised: Option<u32>,
    /// A PUT advertising this slack is in flight.
    pub advertising: Option<u32>,
    /// The lease the current (or last) continuation epoch carried.
    pub carried: Option<Carrier>,
    /// The id of the epoch last reported.
    pub(crate) epoch_id: Option<String>,
    /// ADR-99: the promised epoch this round leaves, as the lease is held
    /// outside it.
    pub(crate) epoch_left: Option<String>,
    /// The members of the epoch last reported (`Control::Epoch`).
    pub epoch_members: Vec<NodeId>,
    /// S3 answered and still shows the lease `carried` that this node's epoch waits
    /// for (`epoch_close_waits`).
    pub(super) close_waits: Option<super::hold::CarriedSeen>,
    /// Admin `leave --node-id` retired this node.
    pub retired: bool,
    /// The running takeover check.
    pub check: Option<Check>,
    /// ADR-51: the effective slack `f` the last passed check computed, for
    /// the kept fetch that follows it (taken by it), and when it passed.
    pub check_slack: Option<u32>,
    pub check_passed_at: Option<WaitMs>,
    pub watch_timer: Option<TimerId>,
    /// FX-5: this node's one record of an epoch hold (`hold.rs`), as last
    /// read or written. `Unreadable` (until read, and after a failed read)
    /// blocks every hold transition. The record replaced the epoch hold
    /// and the ended-hold records of earlier versions: the carried lease
    /// whose hold this node let go (flex-crash seeds 166, 2236) is an
    /// `Ended` or `Given` record, and is never re-adopted.
    pub hold_rec: HoldRecState,
    /// The carried lease of the record this process found at its start. Its
    /// hold ran, at least in part, before the start; if that was a power
    /// loss, the journal may lack rows of it that members acknowledged
    /// (`carried_lease_seen_moved`).
    pub hold_before_start: Option<Carrier>,
    /// The last failure to read or roll back the record was logged (until
    /// one succeeds): the log line is once per run of failures, the counter
    /// counts every event blocked.
    pub hold_rec_warned: bool,
    /// The record found `Held` at start (or at the first read) while memory
    /// holds nothing: a restarted hold owner re-adopts it when its epoch is
    /// reported open (`restore_epoch_hold`), and not meanwhile.
    pub restore_pending: bool,
    /// A carrier's adoption of the hold failed to write its record: tried
    /// again at the next round and report, the way it was first tried (a
    /// closed-carried re-hold stays one). Cleared at an activation and when
    /// the epoch is no longer open.
    pub adopt_retry: Option<Adopt>,
    /// The carried lease (epoch, expiry), this node's own, whose epoch
    /// it acked and then did not hold, because it was releasing that
    /// lease (or had released it, `released`) when the activation came
    /// (flex-crash seed 16364): no hold may stand on a lease the release
    /// may have freed, and nobody else holds the epoch. This node owes
    /// its close and the lease's move: it closes once S3 is back
    /// (`epoch_carrier_checked`), and that close owes the re-claim as a
    /// hold owner's does (`Ended { Owed }`). Dropped when this node
    /// holds that epoch after all (the release did not happen:
    /// `adopt_epoch_hold`), when it lets a hold go (`end_epoch_hold`),
    /// and when the epoch closes. Persisted (`local["epoch_owes_move"]`):
    /// a restart must not adopt the hold on it either.
    pub owes_move: Option<(Epoch, i64)>,
    /// The lease (epoch, expiry) this node last released, or gave up
    /// with its release in doubt: an activation carrying it (acked
    /// before the release began, delivered after it ended) owes
    /// the move (`owes_move`) instead of adopting a hold on a lease
    /// anyone may have claimed since without promises. The lease epoch
    /// decides, not the expiry (`epoch_carries_released`). A restart loads
    /// it from the record the release CAS persisted before it went out
    /// (`release_record`): the release may have landed. Cleared when a
    /// lease is acquired (`release_superseded`): this node may hold one
    /// of the same lease epoch again.
    pub released: Option<(Epoch, i64)>,
    /// `local["lease_released"]` as persisted: the lease whose release
    /// CAS this node issued last (written before the CAS goes out,
    /// `issue_release`). Cleared when that release ends with the lease
    /// kept, or a lease is acquired.
    ///
    /// Set only when a write of it reported durable (`on_release_record_persisted`)
    /// and at start-up: "what is on disk as far as this process knows".
    pub release_record: Option<(Epoch, i64)>,
    /// The `local["lease_released"]` write in flight
    /// (`Action::PersistReleaseRecord`), if any: the value it carries.
    pub release_inflight: Option<Option<(Epoch, i64)>>,
    /// The value to write once the one in flight is done (latest wins):
    /// the writes of the key are serialised.
    pub release_next: Option<Option<(Epoch, i64)>>,
    /// When (wait clock) the job's release waited for its record: the
    /// release latency the off-core write adds (`on_release_record_persisted`).
    pub release_asked: Option<WaitMs>,
    /// The lease this node gave up with its release in doubt (the re-read
    /// failed too), or, after a restart, owes the move of: while the open epoch carries it and nobody
    /// holds the epoch, writes are refused (`epoch_refuses_writes`).
    pub given_up: Option<(Epoch, i64)>,
    /// This node closed its epoch while owning the hold, and its journal
    /// has not all reached the log yet: it is still the epoch's
    /// authority, and promises nothing.
    pub flush_pending: bool,
    /// The leases `(holder, epoch, expiry)` this node held when it last
    /// closed a continuation epoch — its own S3 lease, and the carried
    /// lease whose hold it owned — until it next acquires. The close let
    /// them go locally but kept the lock grants made under them
    /// (`epoch_close_release`); the acquisition that CASes exactly one
    /// of these objects continues that tenure, any other ends it
    /// (`epoch_tenure_resumed`). An epoch hold of one of them continues
    /// the tenure too, and keeps the list: the S3 object is still one of
    /// them. Holds the object a re-claim CAS in doubt may have written
    /// (`(me, e, X')` replacing `(me, e, X)`): it is this tenure's if it
    /// landed. Empty whenever the grants were dropped
    /// (`lock_on_lease_gone`).
    pub closed_tenure: Vec<(NodeId, Epoch, i64)>,
    /// Plan 43 C7-H1 (R10): the honour-clock end of each object of
    /// `closed_tenure` that this process wrote (`Lease::holder_expires_ms`
    /// under this node's clock id), by the same key. The key stays the
    /// wall identity; what the tenure may still be honoured for is read
    /// from here (a missing entry has no honour end: expired).
    pub closed_honour: std::collections::BTreeMap<(NodeId, Epoch, i64), HonourMs>,
    /// The S3 lease object (and its tag) this node held at that close,
    /// while it is in `closed_tenure`: what it claims for a continuation
    /// epoch until the re-claim lands (`epoch_claim_view`), and holds
    /// again if one carries it (`on_activation`).
    pub closed_lease: Option<(Lease, LeaseTag)>,
}

#[derive(Debug)]
pub(crate) struct Check {
    /// The renewal key being claimed: what the evidence must name.
    pub key: RenewalKey,
    /// This node's observation of `key` had run out when the check began,
    /// so a request sent now is sent after it (plan 43 C7b): the only kind
    /// that goes out, and the only reply that counts.
    pub fresh: bool,
    /// Outstanding promise requests → the peer asked.
    pub asked: BTreeMap<OpId, NodeId>,
    /// Answers received over P2P: node → (granted, its slack).
    pub replies: BTreeMap<NodeId, (bool, u32)>,
    /// The heartbeat read this check sent. An earlier check's answer may
    /// predate a slack that was raised since.
    pub read: OpId,
    /// The heartbeat read's result (`None` while outstanding).
    pub heartbeats: Option<Result<Vec<(NodeId, Promise)>, String>>,
    pub timer: Option<TimerId>,
    pub timed_out: bool,
    /// Promise requests went out (at `f = 0` only once the heartbeats
    /// show a larger slack).
    pub asked_any: bool,
    /// The peers asked that have not answered (a failed request's too).
    pub silent: BTreeSet<NodeId>,
}

impl Check {
    /// What the operator is told when the claim is refused. Nobody but the
    /// holder of the lease is told to start again if a newer node has its key
    /// (`replaced`, [`super::roster::Roster::replaced`]).
    pub(crate) fn advice(&self, replaced: &BTreeSet<NodeId>) -> String {
        if self.silent.is_empty() && self.replies.is_empty() {
            return "no node was asked for a promise; the claim is tried again".into();
        }
        let mut advice = Vec::new();
        let (barred, silent): (BTreeSet<NodeId>, BTreeSet<NodeId>) = self
            .silent
            .iter()
            .copied()
            .partition(|n| *n != self.key.holder && replaced.contains(n));
        if !silent.is_empty() {
            advice.push(format!(
                "no answer from nodes {silent:?}: start them with their old state directories, or \
                 restore the network to them"
            ));
        }
        if !barred.is_empty() {
            advice.push(format!(
                "no answer from nodes {barred:?}: do NOT start them again, a newer node runs with \
                 the P2P key; keep their state directories and report it"
            ));
        }
        let declined: Vec<NodeId> = self
            .replies
            .iter()
            .filter(|(_, (granted, _))| !granted)
            .map(|(node, _)| *node)
            .collect();
        if !declined.is_empty() {
            advice.push(format!(
                "nodes {declined:?} are alive and gave no promise: read `constellation status` there"
            ));
        }
        advice.push(NO_TAKEOVER_DOCS.into());
        advice.join("; ")
    }
}

impl Core {
    pub(crate) fn promise_start(&mut self, now: Now, replica: &dyn Replica, out: &mut Vec<Action>) {
        // The promise the previous process issued, on this clock, for the
        // join gate (plan 43 C7a).
        self.pr.issued = replica
            .load_promise_issued(now, self.dl_t().promise_span as i64)
            .unwrap_or(WaitMs(0));
        self.pr.hold_rec = HoldRecState::Unreadable;
        self.pr.restore_pending = false;
        self.hold_rec_load(replica);
        self.pr.owes_move = replica.epoch_owes_move();
        // No hold is taken on that lease again: nobody holds the epoch,
        // unless this node gave its hold to another one.
        let hold_given = matches!(self.hold_record(), Some(HoldRecord::Given { key, .. })
            if self.pr.owes_move == Some((key.epoch, key.expires_unix_ms)));
        self.pr.given_up = self.pr.owes_move.filter(|_| !hold_given);
        self.pr.release_record = replica.lease_released();
        if self.pr.release_record.is_some() {
            self.pr.released = self.pr.release_record;
        }
        self.advertise_slack(now, replica, out);
    }

    /// `Event::Slack`: `meta.json`'s `epoch_slack` changed.
    pub(crate) fn on_slack(
        &mut self,
        now: Now,
        epoch_slack: u32,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if epoch_slack != self.cfg.epoch_slack {
            tracing::info!(
                node = self.cfg.node_id,
                from = self.cfg.epoch_slack,
                to = epoch_slack,
                "epoch slack changed"
            );
            self.cfg.epoch_slack = epoch_slack;
        }
        self.clamp_promise_ttl();
        self.advertise_slack(now, replica, out);
    }

    /// Plan 30 §M10's promise-TTL rule (at most lease TTL / 4, positive)
    /// is checked at mount only when `epoch_slack > 0` then; a mount that
    /// started at `f = 0` with a longer `CONSTELLATION_PROMISE_TTL_S` and
    /// is raised at runtime (`fs set epoch-slack`) is checked here. The
    /// TTL is clamped rather than the slack refused: this node must run
    /// with the filesystem's slack (a taker honours the largest one
    /// advertised anyway), and a shorter promise is always safe — the
    /// promises already issued stay persisted and still bind the join.
    pub(crate) fn clamp_promise_ttl(&mut self) {
        if self.cfg.epoch_slack == 0 {
            return;
        }
        let promise = PromiseConfig::new(self.cfg.promise_ttl_ms);
        if let Err(why) = promise.validate(self.cfg.ttl_ms) {
            let clamped = (self.cfg.ttl_ms / PROMISE_TTL_LEASE_DIVISOR).max(1);
            tracing::error!(
                node = self.cfg.node_id,
                epoch_slack = self.cfg.epoch_slack,
                from_ms = self.cfg.promise_ttl_ms,
                to_ms = clamped,
                %why,
                "epoch slack raised at runtime with an invalid promise TTL \
                 (CONSTELLATION_PROMISE_TTL_S); clamping it to lease TTL / 4"
            );
            self.cfg.promise_ttl_ms = clamped;
        }
    }

    /// Plan 30 §M10: the heartbeat carries the slack this node runs with.
    /// Publish it when it differs from what last landed (f > 0, or a
    /// withdrawal after f dropped to 0); f = 0 on a node that never
    /// advertised writes nothing (today's cost).
    fn advertise_slack(&mut self, now: Now, replica: &dyn Replica, out: &mut Vec<Action>) {
        let f = self.cfg.epoch_slack;
        if self.pr.retired || self.pr.advertising.is_some() || self.pr.advertised == Some(f) {
            return;
        }
        if f == 0 && self.pr.advertised.is_none() && self.pr.issued.0 == 0 {
            return;
        }
        // Same promise as last issued: only the slack changes. Nothing to
        // persist first (the promise is not extended).
        let promise = Promise::new(
            self.cfg.node_id,
            self.pr.promised_key,
            self.cfg.promise_ttl_ms,
            f,
            now.wall.0,
        );
        self.pr.advertising = Some(f);
        self.stats.promise_puts += 1;
        self.issue_s3(S3Op::HeartbeatPut { promise }, S3For::HeartbeatPut(f), out);
        let _ = replica;
    }

    pub(crate) fn on_heartbeat_put(&mut self, slack: u32, result: S3Result) {
        if self.pr.advertising == Some(slack) {
            self.pr.advertising = None;
        }
        match result {
            S3Result::HeartbeatPut(Ok(())) => self.pr.advertised = Some(slack),
            S3Result::HeartbeatPut(Err(e)) => {
                tracing::debug!(node = self.cfg.node_id, error = %e.0, "heartbeat PUT failed")
            }
            _ => {}
        }
    }

    /// Persist, then publish, a promise for `key` binding this node to join
    /// no continuation epoch for `promise_ttl` from now on its wait clock
    /// (never shortening one already issued). `false` when refused: in an
    /// open epoch (or joining one), or retired. The heartbeat names `key`:
    /// the evidence a taker of that key counts (plan 43 C7b).
    fn promise_now(
        &mut self,
        now: Now,
        key: RenewalKey,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> bool {
        // An epoch's hold owner stays silent through its flush too (found
        // by the simulation, flex-crash seed 30002): it closed its epoch,
        // but until its journal is in the log it is still the epoch's
        // authority, and a promise from it would let a taker in first.
        if self.refuses_promises() {
            return false;
        }
        let end = now.wait.plus(self.cfg.promise_ttl_ms);
        if end <= self.pr.issued && self.pr.promised_key == Some(key) {
            return true;
        }
        match replica.issue_promise(self.cfg.promise_ttl_ms, now) {
            Ok(true) => {}
            Ok(false) => return false,
            Err(e) => {
                tracing::warn!(node = self.cfg.node_id, error = %e, "persisting a promise failed");
                return false;
            }
        }
        self.pr.issued = self.pr.issued.max(end);
        self.pr.promised_key = Some(key);
        self.stats.promise_puts += 1;
        let f = self.cfg.epoch_slack;
        let promise = Promise::new(
            self.cfg.node_id,
            Some(key),
            self.cfg.promise_ttl_ms,
            f,
            now.wall.0,
        );
        self.issue_s3(S3Op::HeartbeatPut { promise }, S3For::HeartbeatPut(f), out);
        true
    }

    /// After every event: promise when the lease this node last read has
    /// expired unrenewed, and keep the idle watch armed while P2P is
    /// unavailable.
    pub(crate) fn promise_after_event(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        // FX-5: the hold has a record at every moment (a hold is adopted and
        // taken only with its record written first), so what is left here
        // is a hold that went away without a transfer or a close: a
        // deposition, a vanish, a handoff job's release in a frozen epoch
        // (flex-crash seed 2236). Its `Ended` record is written now, and
        // retried at every event until it is (`hold_rec_dirty` gates every
        // transition meanwhile). Not while a restarted owner's record waits
        // to be re-adopted (its epoch not reported yet): a second crash
        // then would lose it.
        self.epoch_reclaim_settle(replica);
        self.hold_rec_load(replica);
        // A sealed epoch is a claimant's: no hold of it stands (none is
        // adopted or restored at or below the seal either), whatever sealed
        // it. The code that seals ends the tenure of a held lease itself; a
        // restored hold has none (`lease.held` is empty).
        if let Some(epoch) = self.lease.epoch_hold().filter(|e| *e <= self.bk.sealed) {
            self.stats.hold_sealed_ended += 1;
            tracing::error!(
                node = self.cfg.node_id,
                epoch,
                sealed = self.bk.sealed,
                "this node sealed the epoch it holds: the hold ends as deposed"
            );
            self.end_sealed_hold(now, epoch, replica, out);
        }
        if self.hold_rec_dirty() {
            self.end_epoch_hold(replica, false);
        }
        debug_assert!(
            !self.lease.epoch_held()
                || matches!(
                    self.pr.hold_rec,
                    HoldRecState::Known(Some(HoldRecord::Held { .. }))
                        | HoldRecState::RollingBack(Some(HoldRecord::Held { .. }))
                ),
            "an epoch hold without its record"
        );
        if self.pr.flush_pending && replica.journal_is_empty().unwrap_or(false) {
            self.pr.flush_pending = false;
        }
        if self.cfg.epoch_slack == 0 || self.pr.retired || self.epoch.open || self.pr.flush_pending
        {
            return;
        }
        // With P2P up a would-be taker asks (`PromiseRequest`); promising
        // on every lease object this node happens to read would cost a PUT
        // per read once its recorded expiry passes, renewed or not. With
        // P2P down nobody can ask: the idle watch below keeps `last_seen`
        // fresh, and an expiry it shows is a real one.
        let p2p_down = !self.cfg.p2p || !self.roster.links().values().any(|l| l.connected);
        // Plan 43 C7b: when this node's observation of a foreign unreleased
        // key has run out (a TTL watched on its own wait clock) and it has
        // not promised for that key yet: the heartbeat names the key, and
        // is written after the observation ran out, which is the evidence
        // a taker of that key counts.
        let observed_out = self.lease.obs.as_ref().filter(|o| {
            p2p_down
                && o.body.holder != 0
                && o.body.holder != self.cfg.node_id
                && !o.body.released
                && self.lease.obs_passed(now, &self.cfg, 0)
                && self.pr.promised_key != Some(o.key)
        });
        if let Some(key) = observed_out.map(|o| o.key) {
            self.promise_now(now, key, replica, out);
        }
        if p2p_down && self.pr.watch_timer.is_none() && !self.lease.usable(now, &self.cfg) {
            let id = self.set_timer_wait(
                now.wait.plus(self.cfg.promise_watch_ms),
                Timer::PromiseWatch,
                out,
            );
            self.pr.watch_timer = Some(id);
        }
    }

    /// The idle watch: re-read the lease (its result lands in
    /// `last_seen`, and `promise_after_event` promises if it expired).
    pub(crate) fn on_promise_watch(&mut self, now: Now, out: &mut Vec<Action>) {
        let p2p_down = !self.cfg.p2p || !self.roster.links().values().any(|l| l.connected);
        if self.cfg.epoch_slack == 0
            || self.pr.retired
            || self.epoch.open
            || !p2p_down
            || self.lease.usable(now, &self.cfg)
        {
            return;
        }
        self.issue_s3(S3Op::LeaseGet, S3For::PromiseWatch, out);
    }

    /// Whether this node answers a taker's promise request with a refusal and
    /// writes no promise: it is retired, in an open epoch, or still flushing
    /// the journal of one it closed. (The sim's oracle reads it: a taker's
    /// promise check can pass only while enough other nodes are not refusing.)
    pub fn refuses_promises(&self) -> bool {
        self.pr.retired || self.epoch.open || self.pr.flush_pending
    }

    pub(crate) fn on_promise_request(
        &mut self,
        now: Now,
        from: NodeId,
        req: OpId,
        key: RenewalKey,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        // A node running with `f = 0` joins only epochs of the whole
        // roster (the taker included): its promise would add nothing, and
        // `f = 0` never touches `heartbeat/`. The gate it persists counts
        // from this receipt on its own wait clock; the request's key is
        // named in the heartbeat and never compared with this node's clock
        // (plan 43 C7b).
        let granted = self.cfg.epoch_slack > 0 && self.promise_now(now, key, replica, out);
        if granted {
            self.stats.promise_requests_answered += 1;
        } else {
            self.stats.promise_requests_refused += 1;
        }
        tracing::debug!(
            node = self.cfg.node_id,
            from,
            ?key,
            granted,
            "answered a promise request"
        );
        out.push(Action::Send {
            to: from,
            msg: PeerMsg::PromiseReply {
                req,
                granted,
                epoch_slack: self.cfg.epoch_slack,
            },
        });
    }

    /// `Control::Retire`: never acquire, promise or acknowledge again.
    pub(crate) fn on_retire(&mut self, now: Now, replica: &dyn Replica, out: &mut Vec<Action>) {
        if self.pr.retired {
            return;
        }
        tracing::error!(
            node = self.cfg.node_id,
            "retired: this node takes no authority again"
        );
        self.pr.retired = true;
        if self.lease.held.is_some() || self.lease.epoch_held() {
            let mine = self.lease.epoch().unwrap_or(0);
            self.deposed(now, 0, mine.saturating_add(1), mine, replica, out);
        }
    }

    pub(crate) fn retired(&self) -> bool {
        self.pr.retired
    }

    // ---- the claim, for the driver's epoch coordinator ----

    pub fn epoch_claim_view(&self, now: Now) -> EpochClaimView {
        // A lease being released is claimed too: the activation then
        // owes the move (`owes_move`) and adopts the hold only if the
        // release ends with the lease kept (`epoch_hold_after_kept_release`).
        // Claiming nothing, an outage that began during a release's flush
        // formed an epoch carrying no lease, which refused every write
        // (`EROFS`) until the heal even when the release failed.
        let mut in_doubt = false;
        let held = if self.lease.usable(now, &self.cfg) && !self.lease.epoch_held() {
            // As the object may be: a renewal that is out, or that got no
            // answer, may land after the activation. With the end held now,
            // the members took the lease for moved when it did and left the
            // epoch, and could take the lease over beside the hold.
            self.lease.held.as_ref().map(|(l, _)| Lease {
                expires_unix_ms: self.lease.reach(l.epoch).unwrap_or(l.expires_unix_ms),
                ..l.clone()
            })
        } else {
            // Between an epoch's close and its re-claim the lease stands
            // in S3, this node's, though let go locally: it claims it as
            // it would hold it. Claiming nothing formed an epoch that
            // carried no lease and refused every write (`EROFS`) for the
            // rest of an outage that began in that window, on the node
            // whose lease stood all along (`stress-ng-fs-faults`); the
            // activation adopts the hold (`on_epoch_state`).
            let closed = self.epoch_closed_claim(now).map(|(l, _)| l);
            in_doubt = closed.is_some() && self.epoch_closed_claim_in_doubt();
            closed
        };
        let mut known = self.ship.max_epoch;
        if self.bk.sealed > 0 {
            known = known.max(self.bk.sealed + 1);
        }
        if let Some((l, _)) = &self.lease.held {
            known = known.max(l.epoch);
        }
        if let Some(l) = &held {
            known = known.max(l.epoch);
        }
        if self.lease.lost && self.lease.lost_floor != u64::MAX {
            known = known.max(self.lease.lost_floor);
        }
        EpochClaimView {
            held,
            reconfig_busy: self.reconfig_busy(),
            known,
            advertised_slack: self.pr.advertised,
            epoch_held: self.lease.epoch_held(),
            in_doubt,
        }
    }

    /// The lease an epoch's close let go here, while its re-claim is
    /// pending and it is usable as a held lease would be (unexpired past
    /// the margin): what this node claims for a continuation epoch
    /// meanwhile ([`Self::epoch_claim_view`]).
    ///
    /// Also while a re-claim CAS is in doubt (S3 cut again while it was
    /// in flight: the usual case): if it landed, the object is
    /// `(me, e, X')` replacing the closed `(me, e, X)`, of this tenure too
    /// (`epoch_tenure_cas_in_doubt`). The claim is then the latest object
    /// of the tenure ([`LeaseState::reach`](super::lease::LeaseState::reach)
    /// of it included), at the lease epoch the close let go: the other
    /// members of an epoch carrying it stay in it while S3 shows that
    /// object or an earlier one of the same holder and lease epoch (the
    /// CAS did not land), and close only once the object has moved past
    /// it (`jobs::epoch_carrier_checked`), which nothing but this node's
    /// re-claim after its own close can do. Claiming the earlier object,
    /// a CAS that landed made the members close beside this node's hold,
    /// and claiming nothing (chunk epoch-liveness-gap, before) formed an
    /// epoch with no lease, whose lock grants lapsed at the closed
    /// lease's expiry (`locks-blips-tight` seed 66). Usable only while the
    /// earliest of those objects is. The tag is the closed object's:
    /// nothing CASes on it under a hold (`renew_due`), and the re-claim
    /// reads the object first.
    pub(crate) fn epoch_closed_claim(&self, now: Now) -> Option<(Lease, LeaseTag)> {
        if !self.epoch_reclaim_pending(now) {
            return None;
        }
        // Usable while the earliest object it may be is: the object in S3
        // is one of them, and a taker outside the epoch waits for its
        // expiry only. Every entry at the lease epoch counts, also one
        // kept through an earlier hold whose object has since been
        // replaced: conservative (the claim may end sooner than the
        // object in S3 does, a liveness cost on a long chain of re-holds),
        // never later than a taker's wait.
        let me = self.cfg.node_id;
        let (l, tag) = self.epoch_closed_latest()?;
        let earliest = self
            .pr
            .closed_tenure
            .iter()
            .filter(|(holder, epoch, _)| *holder == me && *epoch == l.epoch)
            .map(|key| self.closed_honour_end(key))
            .min()?;
        (earliest.since(now.honour) > self.cfg.expiry_margin_ms as i64).then_some((l, tag))
    }

    /// [`Self::epoch_closed_claim`] without its clock: the latest object
    /// of the tenure the close let go, while nothing since has ended the
    /// tenure or held a lease. What an activation carrying it holds
    /// again, whenever it arrives (`epoch_closed_carried`).
    fn epoch_closed_latest(&self) -> Option<(Lease, LeaseTag)> {
        if self.lease.lost || self.lease.held.is_some() || self.lease.epoch_held() {
            return None;
        }
        let me = self.cfg.node_id;
        let (l, tag) = self.pr.closed_lease.as_ref().filter(|(l, _)| {
            l.holder == me
                && !l.released
                && self
                    .pr
                    .closed_tenure
                    .contains(&(l.holder, l.epoch, l.expires_unix_ms))
        })?;
        let mut latest = l.clone();
        for key @ (holder, epoch, expires) in &self.pr.closed_tenure {
            if *holder == me && *epoch == l.epoch {
                latest.expires_unix_ms = latest.expires_unix_ms.max(*expires);
                // The honour end of the merged claim is the latest of the
                // objects it merges, as its wall expiry is (plan 43 C7-H1).
                if let Some(end) = self.pr.closed_honour.get(key) {
                    latest.holder_expires_ms = latest.holder_expires_ms.max(end.0);
                }
            }
        }
        // A CAS sent before the close, or since, whether or not it landed.
        let reach = self.lease.reach(l.epoch);
        latest.expires_unix_ms = latest.expires_unix_ms.max(reach.unwrap_or(i64::MIN));
        Some((latest, tag.clone()))
    }

    /// The lease object `(holder, epoch, end)` is of the closed tenure. A
    /// claim of another node raises the lease epoch, so every object of this
    /// node's at one of the tenure's epochs is; a peer's no later than the one
    /// carried (past it, the peer took its lease back).
    fn of_closed_tenure(&self, (holder, epoch, end): (NodeId, Epoch, i64)) -> bool {
        let me = self.cfg.node_id;
        let mut tenure = self.pr.closed_tenure.iter();
        tenure.any(|t| (t.0, t.1) == (holder, epoch) && (holder == me || end <= t.2))
    }

    /// The object in S3 may become one the closed lease's claim does not
    /// cover: an acquisition CAS of this node's is out
    /// (`acquire_cas_unsettled`; it may land after an activation, a
    /// later object than any claimed), or one in doubt wrote another
    /// lease epoch than the closed lease's. Such a claim is carried, and
    /// held again, only in an epoch of this node alone
    /// (`EpochClaimView::claim`, `on_epoch_state`).
    pub(crate) fn epoch_closed_claim_in_doubt(&self) -> bool {
        let Some((l, _)) = self.epoch_closed_latest() else {
            return false;
        };
        let me = self.cfg.node_id;
        self.acquire_cas_unsettled()
            || self
                .pr
                .closed_tenure
                .iter()
                .any(|t| t.0 == me && t.1 != l.epoch)
    }

    /// A continuation epoch closed (S3 is back): the hold and the S3
    /// lease go locally (the next acquisition re-adopts the lease through
    /// the gate: the flush's re-claim, `epoch_reclaim_due`), the tenure's
    /// delegations with them. Its lock grants stay until that acquisition
    /// decides (`epoch_tenure_resumed`): a node that kept its lease
    /// through an S3 blip keeps its grants, where dropping them failed
    /// every lock holder's I/O with `EIO` (fenced) and its next lock with
    /// `ENOLCK` at every close (`stress-ng-fs-faults`). Safe because the
    /// grants are this lease's to answer for until somebody else holds
    /// it, and nobody can without a CAS on the very object the re-claim
    /// CASes: if the re-claim lands, nobody held it in between.
    pub(crate) fn epoch_close_release(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let me = self.cfg.node_id;
        // The tenure's objects so far: a close reported again (the
        // driver's report of a close this core made itself), or an epoch
        // hold that continued an earlier close's tenure (and a re-claim
        // in doubt meanwhile), adds to them. Empty unless grants are
        // kept, so nothing older than this tenure is in it.
        let mut tenure = std::mem::take(&mut self.pr.closed_tenure);
        let mut object = self.pr.closed_lease.take();
        let before = tenure.len();
        if self.lease.lost {
            tenure.clear();
        } else {
            if let Some((l, _)) = self
                .lease
                .held
                .as_ref()
                .filter(|(l, _)| l.holder == me && !l.released)
            {
                let it = (l.holder, l.epoch, l.expires_unix_ms);
                if !tenure.contains(&it) {
                    tenure.push(it);
                }
                if let Some(end) = super::lease::honour_end_of(l, &self.cfg) {
                    self.pr.closed_honour.insert(it, end);
                }
                object = self.lease.held.clone();
            }
            if self.lease.epoch_held() {
                if let Some(c) = self.pr.carried {
                    let c = (c.node, c.epoch, c.expires_unix_ms);
                    if !tenure.contains(&c) {
                        tenure.push(c);
                    }
                    // The carried lease is the claim of this tenure's objects
                    // (`epoch_closed_latest`: the latest body with the
                    // latest wall expiry among them): its honour end is the
                    // latest of theirs, or that of the held or closed body
                    // it names.
                    if !self.pr.closed_honour.contains_key(&c) {
                        let known = self
                            .pr
                            .closed_honour
                            .iter()
                            .filter(|(k, _)| k.0 == c.0 && k.1 == c.1)
                            .map(|(_, end)| *end)
                            .max();
                        let body = self
                            .lease
                            .held
                            .iter()
                            .chain(self.pr.closed_lease.iter())
                            .filter(|(l, _)| l.holder == c.0 && l.epoch == c.1)
                            .filter_map(|(l, _)| super::lease::honour_end_of(l, &self.cfg))
                            .max();
                        if let Some(end) = known.max(body) {
                            self.pr.closed_honour.insert(c, end);
                        }
                    }
                }
            }
        }
        self.lease.release_local();
        self.pr.closed_lease =
            object.filter(|(l, _)| tenure.contains(&(l.holder, l.epoch, l.expires_unix_ms)));
        let added = tenure.len() > before;
        self.pr.closed_tenure = tenure;
        let kept = &self.pr.closed_tenure;
        self.pr.closed_honour.retain(|key, _| kept.contains(key));
        if !self.pr.closed_tenure.is_empty() {
            let grants = replica.locks().grants_len();
            if grants > 0 && added {
                tracing::info!(
                    node = me,
                    grants,
                    "continuation epoch closed: lock grants kept for the lease's re-claim"
                );
            }
            self.lock_keep_grants_at_close();
        }
        self.deleg_on_lease_gone(now, replica, out);
        self.clear_holder_epoch(replica);
    }

    /// This node holds again — by an acquisition whose CAS replaced
    /// `from` (`hold` false), or a hold of the carried lease `from` —
    /// after an epoch close kept its lock grants: they stand if `from`
    /// is of the tenure the close let go (`of_closed_tenure`), and
    /// are dropped otherwise. A hold keeps the list: the S3 object is
    /// still that one, for the re-claim after the hold's own close.
    ///
    /// Returns whether the lease replaced is this node's own pre-cut lease
    /// (`from` is one of the objects the close let go and names this node):
    /// the epoch's flush then keeps it when nobody wants it. A peer's
    /// carried lease, a plain claim and a hold (`hold`: callers ignore it)
    /// answer false or are not asked.
    pub(crate) fn epoch_tenure_resumed(
        &mut self,
        from: Option<(NodeId, Epoch, i64)>,
        hold: bool,
        replica: &dyn Replica,
    ) -> bool {
        if self.pr.closed_tenure.is_empty() {
            return false;
        }
        if from.is_some_and(|f| self.of_closed_tenure(f)) {
            tracing::debug!(
                node = self.cfg.node_id,
                grants = replica.locks().grants_len(),
                hold,
                "the lease a continuation epoch's close let go is held again: its lock grants stand"
            );
            if !hold {
                self.pr.closed_tenure.clear();
                self.pr.closed_honour.clear();
                self.pr.closed_lease = None;
            }
            return from.is_some_and(|f| f.0 == self.cfg.node_id);
        }
        self.pr.closed_tenure.clear();
        self.pr.closed_honour.clear();
        self.pr.closed_lease = None;
        // Their holders honour them until they lapse (a peer's, and this
        // node's own lockers'): nothing is granted over them meanwhile,
        // should no other tenure have intervened after all.
        let dropped = replica.locks().grants_snapshot();
        let until = dropped.iter().map(|g| g.until).max();
        let n = replica.locks().clear_grants();
        self.lock_records_left(&dropped);
        if let Some(until) = until {
            replica.locks().set_quarantine(until);
        }
        if n > 0 {
            tracing::info!(
                node = self.cfg.node_id,
                grants = n,
                "the lease a continuation epoch's close let go was not re-claimed: lock grants dropped"
            );
        }
        false
    }

    /// A lease CAS replacing `prev` failed in doubt: had it landed, `sent`
    /// is the S3 object now, written by this node over a lease of the
    /// tenure an epoch's close kept the grants of — the same tenure. The
    /// next acquisition then replaces `sent`, and must keep the grants
    /// (a cut that began while the re-claim CAS was in flight dropped
    /// them, and released the lease).
    pub(crate) fn epoch_tenure_cas_in_doubt(&mut self, prev: &Lease, sent: &Lease) {
        let p = (prev.holder, prev.epoch, prev.expires_unix_ms);
        let s = (sent.holder, sent.epoch, sent.expires_unix_ms);
        if !prev.released
            && !sent.released
            && sent.holder == self.cfg.node_id
            && self.of_closed_tenure(p)
            && !self.pr.closed_tenure.contains(&s)
        {
            tracing::debug!(
                node = self.cfg.node_id,
                epoch = sent.epoch,
                "a lease CAS of a kept tenure is in doubt: its object is the tenure's too"
            );
            self.pr.closed_tenure.push(s);
            if let Some(end) = super::lease::honour_end_of(sent, &self.cfg) {
                self.pr.closed_honour.insert(s, end);
            }
        }
    }

    /// The lease object [`Self::epoch_closed_claim`] claims, when the
    /// activation carries it. (Its end may not be the carried one: a CAS the
    /// driver did not send counts until its answer is here.) Whether or not it
    /// is still usable now, as `carries_mine` holds a held lease again: the claim
    /// was usable when acked, and nobody can take the object over while
    /// the epoch is open (its members promise nothing). Checked against
    /// the clock, an activation that reached a paused carrier past the
    /// expiry margin adopted no hold, nobody held the epoch, and it never
    /// closed (chunk epoch-liveness-gap, `flex-tight` seed 1913).
    pub(crate) fn epoch_closed_carried(&self) -> Option<(Lease, LeaseTag)> {
        let c = self.pr.carried?;
        self.epoch_closed_latest()
            .filter(|(l, _)| (c.node, c.epoch) == (l.holder, l.epoch))
    }

    /// This node closed an epoch holding a lease that still stands (as
    /// far as it knows: unexpired past the margin) and has not acquired
    /// since: its re-claim is pending (meanwhile it claims that lease for
    /// a continuation epoch: [`Self::epoch_closed_claim`]).
    pub(crate) fn epoch_reclaim_pending(&self, now: Now) -> bool {
        !self.lease.lost
            && self.lease.held.is_none()
            && !self.lease.epoch_held()
            && self.pr.closed_tenure.iter().any(|key| {
                self.closed_honour_end(key).since(now.honour) > self.cfg.expiry_margin_ms as i64
            })
    }

    /// Plan 43 C7-H1 (R10): the honour-clock end of one object of the
    /// closed tenure; an object with none recorded (not written by this
    /// process, or carried without its body) has already ended.
    fn closed_honour_end(&self, key: &(NodeId, Epoch, i64)) -> HonourMs {
        self.pr
            .closed_honour
            .get(key)
            .copied()
            .unwrap_or(HonourMs(0))
    }

    /// While the re-claim is pending, the end of the authority the close
    /// let go: the earliest expiry among the closed tenure's objects, if
    /// every one is this node's own. The object standing in S3 is one of
    /// them, unchanged since the close (the re-claim is this node's CAS
    /// to make), and nobody takes it over before it expires: a member of
    /// the epoch acquires nothing while it is open, anyone else only
    /// past the expiry. `None` with a hold handed over in the epoch among
    /// them (another node's lease object).
    pub(crate) fn epoch_reclaim_expires(&self, now: Now) -> Option<HonourMs> {
        if !self.epoch_reclaim_pending(now)
            || self
                .pr
                .closed_tenure
                .iter()
                .any(|(holder, _, _)| *holder != self.cfg.node_id)
        {
            return None;
        }
        // The minimum over every entry, although the re-claim is pending
        // while any one is unexpired: an expired one makes the cap
        // negative, which the renewal refuses (`lock_renew_one`: `NotOwner`).
        self.pr
            .closed_tenure
            .iter()
            .map(|key| self.closed_honour_end(key))
            .min()
    }

    /// This node lets its epoch hold go without a transfer: records
    /// `Ended { key, n, reclaim }` (durably, FX-5). `closed`: it closes
    /// the epoch itself (S3 is back) and owes the carried lease's
    /// re-claim (`Reclaim::Owed`, `epoch_reclaim_due`); otherwise the end
    /// is involuntary (a deposition, a vanish, a release in a frozen
    /// epoch: `Settled`). Any move this node owed without a hold
    /// (`owes_move`) is settled by the close only: a hold that merely
    /// vanished (a release given up in doubt wiped it, `owe_given_up_move`)
    /// leaves the move owed.
    ///
    /// `false` when the record could not be written (or read): a close
    /// then does not happen this round (the next probed round retries),
    /// and an involuntary end is retried at every event
    /// (`hold_rec_dirty`). Nothing is recorded in memory ahead of the
    /// store, and a write that failed after reaching it is rolled back
    /// (`persist_hold_rec`).
    ///
    /// A transferee's `Ended { Owed }` never settles (`epoch_reclaim_settle`
    /// is the carrier's only), so a crash after that write leaves no node
    /// holding and none re-claiming. What closes the epoch then: its
    /// members close it once the carried lease has moved
    /// (`epoch_carrier_checked`), and the lease moves by a takeover after
    /// its expiry, which this node's own record exempts from the promise
    /// check (`owner_closed`), as it does the live transferee's.
    pub(crate) fn end_epoch_hold(&mut self, replica: &dyn Replica, closed: bool) -> bool {
        let HoldRecState::Known(rec) = self.pr.hold_rec else {
            return false;
        };
        let reclaim = if closed {
            Reclaim::Owed
        } else {
            Reclaim::Settled
        };
        let ended = match rec {
            // The hold this node has (or had, if involuntarily gone).
            Some(HoldRecord::Held { key, n, .. }) => Some(HoldRecord::Ended { key, n, reclaim }),
            // A close with no hold, the move owed (`owes_move`): the
            // carried lease's re-claim is this node's. An earlier end of
            // the same lease (a vanish) is replaced; a record of a give is
            // not (no close then: that node's hold is another's).
            _ if closed => match (self.pr.carried, rec) {
                (Some(c), Some(HoldRecord::Ended { key, n, reclaim: r })) if key == c => {
                    if r == Reclaim::Owed {
                        None
                    } else {
                        Some(HoldRecord::Ended {
                            key,
                            n,
                            reclaim: Reclaim::Owed,
                        })
                    }
                }
                (Some(c), Some(HoldRecord::Given { key, .. })) if key == c => return false,
                (Some(c), _) => Some(HoldRecord::Ended {
                    key: c,
                    n: rec
                        .filter(|r| r.key() == c)
                        .map_or(crate::event::XferNo(0), |r| r.n()),
                    reclaim: Reclaim::Owed,
                }),
                (None, _) => None,
            },
            // Involuntary, and nothing of this node's hold to end.
            _ => None,
        };
        if let Some(ended) = ended {
            if !self.persist_hold_rec(replica, ended) {
                self.stats.epoch_hold_end_persist_failed += 1;
                return false;
            }
        }
        if closed || self.pr.carried.is_none() {
            self.settle_owed_move(replica);
        }
        true
    }

    /// The activation carries this node's own lease, but the lease is
    /// being released, or was released (or given up in doubt) by this
    /// process: the move is owed (`PromiseState::owes_move`), and no
    /// hold is adopted.
    pub(crate) fn epoch_carries_let_go(&self) -> bool {
        !self.lease.epoch_held()
            && ((self.lease.releasing && self.carries_mine()) || self.epoch_carries_released())
    }

    /// The epoch carries this node's lease of this lease epoch, whatever its
    /// expiry: the claim is the lease as it was at the ack, and a round under
    /// way may have renewed it since. A backward step of the wall can make
    /// the renewed expiry the earlier one, so no order of the two decides.
    pub(crate) fn epoch_carries_mine_of(&self, epoch: Epoch) -> bool {
        self.pr
            .carried
            .is_some_and(|c| (c.node, c.epoch) == (self.cfg.node_id, epoch))
    }

    /// The epoch carries the lease this node released (or gave up in doubt)
    /// and has not acquired again since: anyone may claim it without
    /// promises, so no hold may stand on it.
    pub(crate) fn epoch_carries_released(&self) -> bool {
        self.pr
            .released
            .is_some_and(|(epoch, _)| self.epoch_carries_mine_of(epoch))
    }

    /// A release given up in doubt (`ReleaseReread`, the re-read failed
    /// too) wiped the lease and with it any epoch hold on it. If the open
    /// epoch carries that lease, nobody holds the epoch now and its
    /// members wait for the carried lease to move: this node owes that
    /// move (`owes_move`), as it does for a lease it was releasing at the
    /// activation. Recorded after the wipe; the hold's end in
    /// `promise_after_event` (`end_epoch_hold(.., false)`) leaves it.
    pub(crate) fn owe_given_up_move(&mut self, carried_mine: bool, replica: &dyn Replica) {
        if carried_mine && self.epoch.open {
            self.owe_epoch_move(replica);
        }
    }

    /// Ask for `rec` to be made the durable `local["lease_released"]`
    /// (`Action::PersistReleaseRecord`). One write is in flight at a time;
    /// a request made meanwhile waits in `release_next` (latest wins), so
    /// a clear can never land before an earlier set or the reverse.
    /// `release_record` is not touched here: it follows the events.
    pub(crate) fn write_release_record(
        &mut self,
        rec: Option<(Epoch, i64)>,
        out: &mut Vec<Action>,
    ) {
        match self.pr.release_inflight {
            None => {
                self.pr.release_inflight = Some(rec);
                self.pr.release_next = None;
                out.push(Action::PersistReleaseRecord { record: rec });
            }
            // What is in flight is the latest request after all.
            Some(inflight) if inflight == rec => self.pr.release_next = None,
            Some(_) => self.pr.release_next = Some(rec),
        }
    }

    /// The value the record will have once every write requested so far
    /// has landed.
    fn release_record_requested(&self) -> Option<(Epoch, i64)> {
        self.pr
            .release_next
            .or(self.pr.release_inflight)
            .unwrap_or(self.pr.release_record)
    }

    /// The lease whose release CAS is about to go out must be durable in
    /// `local["lease_released"]` first (`PromiseState::release_record`): a
    /// restart after the CAS landed must not adopt an epoch hold on it.
    /// `Pending`: the write is requested (or in flight), and the release
    /// goes on at its event (`on_release_record_persisted`).
    pub(crate) fn record_release(&mut self, lease: &Lease, out: &mut Vec<Action>) -> ReleaseRecord {
        let it = Some((lease.epoch, lease.expires_unix_ms));
        if self.pr.release_record == it && self.release_record_requested() == it {
            return ReleaseRecord::Durable;
        }
        // (A clear of the same value queued behind it, or in flight, makes
        // the record on disk not stand: it is written again after.)
        self.write_release_record(it, out);
        ReleaseRecord::Pending
    }

    /// The persisted release record is moot: its release ended with the
    /// lease kept (this process neither saw it land nor gave it up), or
    /// `acquired` a lease since. An acquisition clears the in-memory
    /// `released` and `given_up` too; the record on disk went with the
    /// claim's gate fact, unless a write of it was under way (`acquire_won`).
    pub(crate) fn release_superseded(&mut self, acquired: bool, out: &mut Vec<Action>) {
        if acquired {
            self.pr.released = None;
            self.pr.given_up = None;
        } else if self.lease.releasing || self.pr.released == self.pr.release_record {
            return;
        }
        // Nothing on disk, and no set on its way there.
        if self.release_record_requested().is_none() {
            return;
        }
        // A stale record only makes a restart owe the move of an epoch
        // carrying that lease rather than hold it, so a clear that fails
        // (`on_release_record_persisted`) is only warned about.
        self.write_release_record(None, out);
    }

    /// Record that this node owes the carried lease's move
    /// (`PromiseState::owes_move`). Kept in memory even if persisting it
    /// fails: this process then still never adopts that hold, and only
    /// a restart before the close could (the restart's late adoption
    /// of the carried hold, as before the record existed).
    pub(crate) fn owe_epoch_move(&mut self, replica: &dyn Replica) {
        let Some(c) = self.pr.carried else {
            return;
        };
        let owed = Some((c.epoch, c.expires_unix_ms));
        if self.pr.owes_move == owed {
            return;
        }
        tracing::info!(
            node = self.cfg.node_id,
            epoch = c.epoch,
            "the continuation epoch carries the lease this node is releasing (or released): \
             no hold; it owes the epoch's close"
        );
        self.pr.owes_move = owed;
        if let Err(error) = replica.persist_epoch_owes_move(owed) {
            tracing::warn!(node = self.cfg.node_id, %error, "persisting the owed epoch move failed");
        }
    }

    /// The carried lease is the one this node owes the move of.
    pub(crate) fn owes_carried_move(&self) -> bool {
        self.pr
            .carried
            .is_some_and(|c| self.pr.owes_move == Some((c.epoch, c.expires_unix_ms)))
    }

    /// The owed move is settled (or moot): a hold was adopted, let go,
    /// or the epoch closed.
    pub(crate) fn settle_owed_move(&mut self, replica: &dyn Replica) {
        if self.pr.owes_move.is_none() {
            return;
        }
        self.pr.owes_move = None;
        if let Err(error) = replica.persist_epoch_owes_move(None) {
            // A stale record only makes a restart in the same epoch close
            // it (once S3 is back) rather than adopt the carried hold.
            tracing::warn!(node = self.cfg.node_id, %error, "clearing the owed epoch move failed");
        }
    }

    /// The release this node was running ended with its lease kept (a
    /// failed handoff flush, a re-read that found it standing): if the
    /// active epoch carries that lease and this node owes its move, it
    /// is the epoch's holder after all and adopts the hold. Leaving the
    /// obligation, nobody held the epoch, and writes stopped at the
    /// lease's expiry until the heal.
    pub(crate) fn epoch_hold_after_kept_release(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if !self.lease.releasing && self.lease.held.is_some() {
            self.release_superseded(false, out);
        }
        if self.lease.releasing
            || self.lease.lost
            || self.lease.epoch_held()
            || !self.epoch.active
            || !self.owes_carried_move()
            || !self.carries_mine()
            || !self.epoch_may_carry(&self.pr.epoch_members.clone())
        {
            return;
        }
        tracing::info!(
            node = self.cfg.node_id,
            "the release of the carried lease did not happen: adopting the epoch hold"
        );
        let epoch = self.lease.epoch().unwrap_or(1);
        self.adopt_epoch_hold(now, epoch, Adopt::Fresh, replica);
    }

    /// This node closed its epoch as the hold owner and the carried lease
    /// — its own — still stands in S3 as far as it knows: it re-claims it.
    /// Members close only once the carried lease has moved (the rule in
    /// `jobs::epoch_carrier_checked`); a hold owner with nothing to flush
    /// used to leave it standing, expired, and every member waited for
    /// good (flex-crash seed 16755). The re-claim needs no promises (its
    /// own lease), and an idle holder releases it later as usual.
    pub(crate) fn epoch_reclaim_due(&self) -> bool {
        let Some(HoldRecord::Ended {
            key,
            reclaim: Reclaim::Owed,
            ..
        }) = self.hold_record().copied()
        else {
            return false;
        };
        let carried_mine = key.node == self.cfg.node_id && self.pr.carried == Some(key);
        let moved = self.carried_lease_seen_moved(key);
        carried_mine && !moved && !self.lease.lost && !self.epoch.open && self.lease.held.is_none()
    }

    /// The body last seen shows that the lease object has moved past the
    /// carried lease `key`, this node's own. An earlier object is no move:
    /// the carried one may be a lease this node wrote and never read (its CAS
    /// was in doubt), and the body last seen is then the one before it. Taken
    /// for a move, that settled the re-claim owed at the close, and the claim
    /// asked the members, whose epochs wait for that very lease to move
    /// (`flex-tight-late-applied-all+unsettled` seed 6179). At the carried
    /// epoch the end alone tells a later object, as for the members
    /// (`jobs::epoch_carrier_checked`): `LeaseState::wall_end` keeps it past
    /// the carried one.
    ///
    /// Not for a hold from before this process started: a power loss may have
    /// taken rows of it that members have. There any other object counts, as
    /// a claim that then reads the carried lease asks the members. (One that
    /// still reads the object before it asks nobody, under either rule.)
    ///
    /// The key of that hold is enough: no later lease this process carries
    /// rests on the same journal unasked. A restart holds no lease, so the
    /// close of that hold leaves none for the next epoch to carry
    /// (`epoch_closed_latest`) before this node has claimed again.
    fn carried_lease_seen_moved(&self, key: Carrier) -> bool {
        let before_start = self.pr.hold_before_start == Some(key);
        self.lease.last_seen.as_ref().is_some_and(|l| {
            (before_start
                && (l.holder, l.epoch, l.expires_unix_ms)
                    != (key.node, key.epoch, key.expires_unix_ms))
                || l.epoch > key.epoch
                || (l.epoch == key.epoch && (l.released || l.expires_unix_ms > key.expires_unix_ms))
        })
    }

    /// The re-claim `epoch_reclaim_due` asked for is done (or moot): the
    /// lease object is no longer the carried one.
    fn epoch_reclaim_settle(&mut self, replica: &dyn Replica) {
        let Some(HoldRecord::Ended {
            key,
            n,
            reclaim: Reclaim::Owed,
        }) = self.hold_record().copied()
        else {
            return;
        };
        let (epoch, expires) = (key.epoch, key.expires_unix_ms);
        // Only the carrier's own re-claim settles. A transferee that closed
        // the hold never re-claims the carried lease, which is another
        // node's by definition; its closed hold stands until that lease
        // moves (`owner_closed`: the kept seal of its own takeover).
        if !(key.node == self.cfg.node_id && self.pr.carried == Some(key)) {
            return;
        }
        let moved = self.carried_lease_seen_moved(key)
            || self
                .lease
                .held
                .as_ref()
                .is_some_and(|(l, _)| (l.epoch, l.expires_unix_ms) != (epoch, expires));
        if moved {
            // (A failed write is retried at the next event.)
            let _ = self.persist_hold_rec(
                replica,
                HoldRecord::Ended {
                    key,
                    n,
                    reclaim: Reclaim::Settled,
                },
            );
        }
    }

    /// Take the continuation epoch's hold at `epoch`, and capture under
    /// it. The hold owner's journal is speculation like any holder's
    /// (ADR-19): its transactions are captured with their before-images,
    /// so the ship plan after the close skips exactly a transaction that
    /// waits for a member's chunk (and its dependents) instead of
    /// everything journaled after it, the publisher substitutes them,
    /// and a deposed hold owner rolls back and replays by rid instead of
    /// rebuilding from the head commit. Before this, the hold set
    /// `Meta::holder_epoch` to 0 (since M5) and journaled uncaptured:
    /// one member away with the only copy of a chunk stalled the whole
    /// cluster's log at its pre-epoch head (`epoch-member-dies-with-chunk`).
    ///
    /// `epoch` is the epoch the flush will ship under, so nothing of the
    /// hold's journal is stranded by the flush's own acquisition gate
    /// (`strand_for_takeover(gate.epoch)`), and a member's position
    /// `(epoch, jseq)` is reached by the flush's segments and by nothing
    /// earlier: see [`Self::epoch_hold_epoch_for`].
    ///
    /// `false`: refused under `ack=s3`, nothing changed. The callers check
    /// before they write a record; this is the sink's own guard, so no
    /// path adds a hold that skips it.
    pub(crate) fn adopt_epoch_hold_in_memory(
        &mut self,
        now: Now,
        epoch: Epoch,
        replica: &dyn Replica,
    ) -> bool {
        if self.epoch_hold_refused_under_s3(epoch) {
            return false;
        }
        let carried = self
            .pr
            .carried
            .map(|c| (c.node, c.epoch, c.expires_unix_ms));
        self.epoch_tenure_resumed(carried, true, replica);
        self.lock_forget_released_table();
        self.settle_owed_move(replica);
        self.lease.adopt_epoch_hold(now, epoch);
        // Brehold: a hold of a lease whose takeover gate is still owed comes
        // fenced, whichever way it comes (a re-hold after a close, a
        // restart, a late adoption). A gate the lease already carries (the
        // first epoch of the tenure) is kept as it is. (One that only fences,
        // of a re-held closed lease, stood in for this decision.)
        if self.lease.gate.is_none_or(|g| g.fence_only) {
            if let Some(lease_epoch) = self.own_hold_lease_epoch() {
                self.lease.gate = None;
                if self.takeover_gate_owed(lease_epoch, replica) {
                    self.lease.gate = Some(super::lease::PendingGate::fence_only(lease_epoch));
                    self.stats.epoch_holds_fenced += 1;
                    tracing::info!(
                        node = self.cfg.node_id,
                        epoch = lease_epoch,
                        hold = epoch,
                        "holding the epoch fenced: the takeover gate of this node's lease did not complete"
                    );
                }
            }
        }
        replica.set_holder_epoch(self.lease.epoch_hold().unwrap_or(0));
        // Unreachable behind the guard above: a real ceiling-0 counter for
        // the gates, were an adoption under `ack=s3` ever to complete.
        if self.cfg.ack_s3 {
            self.stats.epoch_hold_adopted_under_s3 += 1;
        }
        true
    }

    /// The epoch of this node's own lease that an epoch hold being adopted
    /// stands on: the carried lease's, or (no activation seen yet) the
    /// persisted hold record's key. `None`: the hold is not of this node's
    /// own lease (a transferee's).
    fn own_hold_lease_epoch(&self) -> Option<Epoch> {
        let me = self.cfg.node_id;
        match self.pr.carried {
            Some(c) => (c.node == me).then_some(c.epoch),
            None => self
                .hold_record()
                .map(|r| r.key())
                .filter(|k| k.node == me)
                .map(|k| k.epoch),
        }
    }

    /// Brehold: whether this node's own lease at `lease_epoch` has a takeover
    /// gate that did not complete (the durable fact). An unreadable fact is
    /// owed: fail closed.
    pub(crate) fn takeover_gate_owed(&self, lease_epoch: Epoch, replica: &dyn Replica) -> bool {
        if self.bk.gate_fact_clear_failed == Some(lease_epoch) {
            return false;
        }
        match replica.takeover_gate_pending() {
            Ok(fact) => fact.is_some_and(|f| f.epoch == lease_epoch),
            Err(error) => {
                tracing::warn!(
                    node = self.cfg.node_id,
                    epoch = lease_epoch,
                    %error,
                    "the takeover gate fact is unreadable: the hold is fenced"
                );
                true
            }
        }
    }

    /// Brehold: write (or clear, `None`) the "takeover gate pending" fact and
    /// keep the in-memory view in step. Synced before it returns; a failure
    /// is the caller's to handle and drops the view (the disk may say either).
    pub(crate) fn gate_fact_write(
        &mut self,
        fact: Option<GateFact>,
        replica: &dyn Replica,
    ) -> Result<(), constellation_meta::MetaError> {
        let written = replica.persist_takeover_gate_pending(fact);
        self.gate_fact_noted(fact, written)
    }

    fn gate_fact_noted(
        &mut self,
        fact: Option<GateFact>,
        written: Result<(), constellation_meta::MetaError>,
    ) -> Result<(), constellation_meta::MetaError> {
        self.bk.gate_fact_cache = match written {
            Ok(()) => super::backup::GateFactCache::Known(fact),
            Err(_) => super::backup::GateFactCache::Unknown,
        };
        written
    }

    /// The gate fact of a claim that landed, and in the same write the end of
    /// the release record: the claim replaced the released lease. A record
    /// left behind by a crash would keep this node from holding an epoch that
    /// carries the new lease of the same lease epoch. (A write of the record
    /// under way may land after this one: `release_superseded` clears it
    /// behind that write.)
    pub(crate) fn gate_fact_claimed(
        &mut self,
        fact: GateFact,
        replica: &dyn Replica,
    ) -> Result<(), constellation_meta::MetaError> {
        // (After a failed write too: the sync may have failed behind the
        // commit, and a release then writes its record again.)
        self.pr.release_record = None;
        let written = replica.persist_takeover_gate_claimed(fact);
        self.gate_fact_noted(Some(fact), written)
    }

    /// Brehold: the gate completed: the fact goes. A failed clear leaves it
    /// (a restart holds the lease fenced, the safe side) and is remembered,
    /// so this process, whose gate did complete, neither fences nor fires
    /// the tripwire for it. (Two local syncs per claim, the set and this
    /// clear: claim rate, never a hot path.)
    pub(crate) fn gate_fact_clear(&mut self, epoch: Epoch, replica: &dyn Replica) {
        // (Only this gate's own fact: a transferee's gate of an epoch hold
        // sets none, and another epoch's fact is not this gate's to clear.)
        match replica.takeover_gate_pending() {
            Ok(None) => {
                self.bk.gate_fact_clear_failed = None;
                self.bk.gate_fact_cache = super::backup::GateFactCache::Known(None);
                return;
            }
            Ok(Some(f)) if f.epoch != epoch => return,
            // (Its own, or unreadable: cleared below, or the clear fails.)
            Ok(Some(_)) | Err(_) => {}
        }
        match self.gate_fact_write(None, replica) {
            Ok(()) => self.bk.gate_fact_clear_failed = None,
            Err(error) => {
                self.bk.gate_fact_clear_failed = Some(epoch);
                self.stats.gate_fact_clear_failed += 1;
                tracing::warn!(
                    node = self.cfg.node_id,
                    epoch,
                    %error,
                    "the takeover gate fact could not be cleared; a restart holds the lease fenced"
                );
            }
        }
    }

    /// The cached view of the fact, read from the disk once.
    fn gate_fact_cached(&mut self, replica: &dyn Replica) -> super::backup::GateFactCache {
        use super::backup::GateFactCache;
        if self.bk.gate_fact_cache == GateFactCache::Unknown {
            self.bk.gate_fact_cache = match replica.takeover_gate_pending() {
                Ok(fact) => GateFactCache::Known(fact),
                Err(error) => {
                    tracing::warn!(node = self.cfg.node_id, %error, "the takeover gate fact is unreadable");
                    GateFactCache::Unreadable
                }
            };
        }
        self.bk.gate_fact_cache
    }

    /// Brehold tripwire: a settle or an execution on an epoch hold of a
    /// lease whose takeover gate is owed, with no gate in force. Must stay 0
    /// (`ungated_exec_on_gated_hold`); behaviour is unchanged.
    pub(crate) fn tripwire_ungated_exec(&mut self, replica: &dyn Replica) {
        use super::backup::GateFactCache;
        if !self.lease.epoch_held() || self.lease.gate.is_some() {
            return;
        }
        let Some(lease_epoch) = self.own_hold_lease_epoch() else {
            return;
        };
        if self.bk.gate_fact_clear_failed == Some(lease_epoch) {
            return;
        }
        // (The cached view: this runs per op while an epoch is held.)
        let owed = match self.gate_fact_cached(replica) {
            GateFactCache::Known(fact) => fact.is_some_and(|f| f.epoch == lease_epoch),
            GateFactCache::Unreadable | GateFactCache::Unknown => true,
        };
        if owed {
            self.stats.ungated_exec_on_gated_hold += 1;
            tracing::error!(
                node = self.cfg.node_id,
                epoch = lease_epoch,
                "settled or executed on an epoch hold whose takeover gate is owed"
            );
            debug_assert!(false, "ungated execution on a gated epoch hold");
        }
    }

    /// The epoch a hold this node takes over P2P journals under: the
    /// epoch its flush CAS grants once the epoch closes
    /// (`LeaseState::granted_lease`'s rule on the carried lease object,
    /// which nothing else can touch while the epoch is open — its
    /// members promise nothing, and a taker needs their promises). The
    /// carrier re-adopts its own lease at the same epoch; anyone else
    /// takes it over at the next one. A chain of transfers stays at
    /// that next epoch (the object is still the carrier's). Without the
    /// carrier known (no activation seen), the giver's epoch.
    pub(crate) fn epoch_hold_epoch_for(&self, giver_epoch: Epoch) -> Epoch {
        match self.pr.carried {
            Some(c) if c.node == self.cfg.node_id => c.epoch.max(1),
            Some(c) => c.epoch.max(1) + 1,
            None => giver_epoch.max(1),
        }
    }

    /// A restarted hold owner: its epoch is still open, so it re-adopts
    /// the hold it persisted (it alone journaled under it; the flush its
    /// members wait for is its to do).
    pub(crate) fn restore_epoch_hold(&mut self, now: Now, replica: &dyn Replica) {
        if !self.pr.restore_pending {
            return;
        }
        let HoldRecState::Known(rec) = self.pr.hold_rec else {
            return;
        };
        let Some(HoldRecord::Held { key, at, .. }) = rec else {
            self.pr.restore_pending = false;
            return;
        };
        if !self.epoch.open {
            self.pr.restore_pending = false;
            return;
        }
        if self.lease.epoch_held() {
            // (Taken since, with a record of its own: nothing to restore.)
            self.pr.restore_pending = false;
            return;
        }
        // The seal may be one of this very hold, its rows handed to a
        // claimant: restored only once it is read (`on_poll` tries again).
        if !self.backup_sealed_known(replica) {
            return;
        }
        self.pr.restore_pending = false;
        // Deposed (here, or before the crash): no hold to restore; the
        // record is ended by `promise_after_event`.
        if self.lease.lost {
            return;
        }
        // The record's key must be the carried lease, when the epoch's
        // carrier is known: the record of an earlier epoch's hold stays an
        // earlier epoch's (matching the lease epoch alone dropped this
        // epoch's hold at a restart, so nobody held the epoch and it never
        // closed: chunk epoch-liveness-gap, `flex-tight` seed 138). Such a
        // record is ended by `promise_after_event`.
        if self.pr.carried.is_some_and(|c| c != key) {
            return;
        }
        // A hold lost without an `Ended` record written (a deposition, a
        // vanish, a release in a frozen epoch, whose write failed before
        // the crash) is not restored: each has its own persisted gate,
        // `lease_lost`, `epoch_owes_move` and `lease_released`.
        if replica.lost_persisted() || self.pr.owes_move == Some((key.epoch, key.expires_unix_ms)) {
            return;
        }
        // b677 (review M3): not a hold at or below this node's own seal (the
        // deposition that kept the tenure's committed rows as a member copy
        // ended it; its `Held` record may still stand after a restart).
        if at <= self.bk.sealed {
            self.stats.epoch_hold_sealed_refused += 1;
            tracing::warn!(
                node = self.cfg.node_id,
                epoch = at,
                sealed = self.bk.sealed,
                "the persisted epoch hold is at or below this node's own seal: not restored, the move is owed"
            );
            self.owe_epoch_move(replica);
            return;
        }
        if self.epoch_carries_let_go() {
            // Its lease's release CAS went out before the crash and may
            // have landed (`PromiseState::released`, from the persisted
            // record): the move is owed, no hold restored.
            self.owe_epoch_move(replica);
            return;
        }
        self.skip_ship = true;
        if !self.adopt_epoch_hold_in_memory(now, at, replica) {
            // ADR-87: a hold persisted under another `ack` setting is not
            // restored under `ack=s3`; the move is owed like the other
            // non-restores (the record is ended by `promise_after_event`).
            self.skip_ship = false;
            self.owe_epoch_move(replica);
            return;
        }
        tracing::info!(
            node = self.cfg.node_id,
            epoch = at,
            "re-adopted the persisted epoch hold"
        );
        if self.lease.gate.is_some_and(|g| g.fence_only) {
            self.stats.epoch_restore_fenced += 1;
        }
    }

    /// The activation's resolution says this node's claim is stale.
    pub(crate) fn epoch_claim_stale(&self, stale_below: Epoch) -> bool {
        match &self.lease.held {
            Some((l, _)) if !self.lease.lost => l.epoch < stale_below,
            _ => false,
        }
    }

    /// The activation named this node's lease, as held or as a renewal sent
    /// before the ack makes it, as the one the epoch carries, and no CAS sent
    /// can take the object past it. (Past it, the members leave the epoch: no
    /// hold may stand then.)
    pub(crate) fn carries_mine(&self) -> bool {
        self.carries_held() && !self.may_pass_carried()
    }

    /// The epoch carries the lease held.
    pub(crate) fn carries_held(&self) -> bool {
        let held = self.lease.held.as_ref();
        self.pr
            .carried
            .is_some_and(|c| c.node == self.cfg.node_id && held.is_some_and(|(l, _)| c.covers(l)))
    }

    /// A CAS of this node's may take the lease past the carried one. In an
    /// epoch that is one the driver did not send, before its answer.
    pub(crate) fn may_pass_carried(&self) -> bool {
        let carried = self.pr.carried;
        carried.is_some_and(|c| self.lease.reach(c.epoch) > Some(c.expires_unix_ms))
    }

    /// A CAS was not sent, and the epoch may have been activated before the
    /// answer: the hold not taken then for that CAS (`may_pass_carried`,
    /// `epoch_closed_claim_in_doubt`) is taken now. Left out, nobody held the
    /// epoch, and the writes stopped at the lease's end until S3 was back.
    pub(crate) fn epoch_hold_after_not_sent(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if self.epoch.active && !self.lease.epoch_held() {
            let members = self.pr.epoch_members.clone();
            // (A stale claim was dealt with at the activation.)
            self.on_activation(now, &members, 0, replica, out);
        }
    }

    // ---- the takeover check ----

    /// Whether claiming `prev` needs the promise check.
    pub(crate) fn promise_check_needed(&mut self, now: Now, prev: &Lease) -> bool {
        if !self.cfg.takeover_promise_check {
            return false;
        }
        if prev.holder == 0 || prev.released {
            return false;
        }
        if prev.holder == self.cfg.node_id {
            // b677 (review S1): a self-sealed claim of a lease whose hold this
            // node gave away lands at the epoch a live transferee journals
            // under (`epoch_hold_epoch_for`: carried epoch + 1). Its kept
            // phase would be the only thing to place the claim above that
            // transferee's rows; the claim is checked like any other taker's
            // instead (a transferee that holds the hold still is reached by
            // the members' promises).
            let handed_over = matches!(
                self.hold_record(),
                Some(HoldRecord::Given { key, .. }) if key.covers(prev)
            );
            if self.bk.sealed >= prev.epoch && handed_over {
                self.stats.sealed_own_handed_over_checked += 1;
                return true;
            }
            // (This node's own lease needs no promises. Counted when it is the
            // re-claim of the carried lease by the hold owner that closed the
            // epoch, E1.)
            if self.owner_reclaims(prev) {
                self.stats.promise_flush_exempt += 1;
            }
            return false;
        }
        // Plan 43 C7b: M9's permit paths (a sealed backup, `ack=s3`) made
        // before this node's observation of the lease ran out: the claim
        // rule keeps them apart from epochs. Every other takeover checks.
        let permitted = self.lease.takeover_permit == Some((prev.epoch, prev.holder));
        if permitted && !self.lease.obs_passed_for(prev, now, &self.cfg, 0) {
            return false;
        }
        // (ADR-51, Q6: no exemption for a member claimant of a lease its epoch
        // carried, nor for a transferee that closed the epoch it was handed:
        // each needs the proof that no live epoch still holds the tenure, as
        // any other taker. Only the carrier's own re-claim, above, is exempt.)
        true
    }

    /// ADR-51 (E1): this node is the carrier of the lease `prev`, closed the
    /// epoch that carried it as its hold owner, and owes that lease's move;
    /// its rows are in its journal. The promise check and the kept phase
    /// exempt exactly this re-claim. A transferee that closed the epoch it
    /// was handed (`carried.node` is the carrier, not this node), and a
    /// member that never held the epoch, do not match: they take the
    /// tenure over like any other taker (`epoch_reclaim_due` has the same
    /// rule).
    pub(crate) fn owner_reclaims(&self, prev: &Lease) -> bool {
        prev.holder == self.cfg.node_id && self.owner_closed(prev)
    }

    /// ADR-51: this node held the hold of the epoch that carried the lease
    /// `prev` (the carrier's own, or one handed to it as a transferee) and
    /// closed it. A hold is one node's at a time and ends at its owner's
    /// close or handoff (`end_epoch_hold`), so no hold of the tenure stands
    /// anywhere now: the members' open epochs wait only for this node's
    /// claim to move the lease, and refuse its kept seal for nothing
    /// (`locks-blips` seed 545: every member waited for the lease to move
    /// and the transferee that closed waited for the members, 650 s).
    pub(crate) fn owner_closed(&self, prev: &Lease) -> bool {
        self.pr
            .carried
            .is_some_and(|c| c.covers(prev) && self.hold_ended_is(c, Reclaim::Owed))
    }

    /// Begin the check for `prev` (the job is in `Phase::PromiseCheck`).
    pub(crate) fn promise_check_begin(&mut self, now: Now, prev: &Lease, out: &mut Vec<Action>) {
        self.stats.promise_checks += 1;
        tracing::debug!(
            node = self.cfg.node_id,
            prev_holder = prev.holder,
            prev_epoch = prev.epoch,
            fresh = self.lease.obs_passed_for(prev, now, &self.cfg, 0),
            carried = ?self.pr.carried,
            "takeover needs the promise check"
        );
        let read = self.issue_s3(S3Op::HeartbeatRead, S3For::Heartbeats, out);
        let mut check = Check {
            key: prev.renewal_key(),
            fresh: self.lease.obs_passed_for(prev, now, &self.cfg, 0),
            asked: BTreeMap::new(),
            replies: BTreeMap::new(),
            read,
            heartbeats: None,
            timer: None,
            timed_out: false,
            asked_any: false,
            silent: BTreeSet::new(),
        };
        // At `f = 0` only the heartbeat read (a larger advertised slack
        // would show there); the requests go out only if it does.
        if self.cfg.epoch_slack > 0 {
            self.ask_for_promises(&mut check, out);
        }
        check.timer = Some(self.set_timer_wait(
            now.wait.plus(self.cfg.promise_wait_ms),
            Timer::PromiseWait,
            out,
        ));
        tracing::debug!(
            node = self.cfg.node_id,
            holder = prev.holder,
            epoch = prev.epoch,
            asked = check.asked.len(),
            "takeover: promise check"
        );
        self.pr.check = Some(check);
    }

    fn ask_for_promises(&mut self, check: &mut Check, out: &mut Vec<Action>) {
        check.asked_any = true;
        // Only after this node's observation of the key ran out: an answer
        // to an earlier request would say nothing about the instants after
        // the key's lease ended. (A claim that needed no observation, a
        // fenced lease, relies on the heartbeats alone.)
        if !self.cfg.p2p || !check.fresh {
            return;
        }
        let peers: Vec<NodeId> = self.roster.write_peers(self.cfg.node_id).collect();
        for peer in peers {
            let req = self.op_id();
            check.asked.insert(req, peer);
            check.silent.insert(peer);
            self.stats.promise_requests_sent += 1;
            out.push(Action::Send {
                to: peer,
                msg: PeerMsg::PromiseRequest {
                    req,
                    key: check.key,
                },
            });
        }
    }

    pub(crate) fn on_heartbeats(
        &mut self,
        now: Now,
        op: OpId,
        result: S3Result,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(check) = self.pr.check.as_mut().filter(|c| c.read == op) else {
            return;
        };
        check.heartbeats = Some(match result {
            S3Result::Heartbeats(Ok(v)) => Ok(v),
            S3Result::Heartbeats(Err(e)) => Err(e.0),
            _ => Err("unexpected result".into()),
        });
        self.promise_check_evaluate(now, replica, out);
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn on_promise_reply(
        &mut self,
        now: Now,
        from: NodeId,
        req: OpId,
        granted: bool,
        epoch_slack: u32,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(check) = self.pr.check.as_mut() else {
            return;
        };
        let Some(peer) = check.asked.remove(&req) else {
            return;
        };
        let _ = from;
        // Requests go out only once the observation ran out (plan 43 C7b).
        debug_assert!(
            check.fresh,
            "a promise request went out before its observation ran out"
        );
        // A refusal still tells the slack the peer runs with.
        check.silent.remove(&peer);
        check.replies.insert(peer, (granted, epoch_slack));
        self.promise_check_evaluate(now, replica, out);
    }

    pub(crate) fn on_promise_request_failed(
        &mut self,
        now: Now,
        req: OpId,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> bool {
        let Some(check) = self.pr.check.as_mut() else {
            return false;
        };
        if check.asked.remove(&req).is_none() {
            return false;
        }
        self.promise_check_evaluate(now, replica, out);
        true
    }

    pub(crate) fn on_promise_wait(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(check) = self.pr.check.as_mut() else {
            return;
        };
        check.timer = None;
        check.timed_out = true;
        self.promise_check_evaluate(now, replica, out);
    }

    /// Decide once the heartbeats are read: allowed as soon as enough
    /// promises outlast the expiry; refused once nothing else can arrive
    /// (every request answered or failed, or the wait ran out).
    fn promise_check_evaluate(&mut self, now: Now, replica: &dyn Replica, out: &mut Vec<Action>) {
        let Some(check) = self.pr.check.as_ref() else {
            return;
        };
        let Some(heartbeats) = check.heartbeats.as_ref() else {
            return;
        };
        let hb = match heartbeats {
            Ok(v) => v.clone(),
            Err(e) => {
                tracing::debug!(node = self.cfg.node_id, error = %e, "heartbeat read failed");
                return self.promise_check_finish(now, false, replica, out);
            }
        };
        // Replies count like heartbeats (both are promises given after the
        // observation ran out); a refusal and a stale one count for nothing
        // but the slack it advertises.
        let mut all = hb;
        let mut evidence: Vec<(NodeId, Evidence)> = all
            .iter()
            .map(|(n, p)| (*n, Evidence::Heartbeat(p.clone())))
            .collect();
        for (node, (granted, slack)) in &check.replies {
            all.push((*node, Promise::new(*node, None, 0, *slack, 0)));
            evidence.push((
                *node,
                Evidence::Reply {
                    fresh: *granted && check.fresh,
                },
            ));
        }
        let roster = self.roster.write_eligible();
        let slack = effective_slack(self.cfg.epoch_slack, roster, &all);
        let verdict = takeover_check(slack, self.cfg.node_id, roster, &check.key, &evidence);
        if !verdict.allows() && !check.asked_any {
            // `f = 0` here, but a roster node still advertises more.
            let mut check = self.pr.check.take().expect("checked above");
            self.ask_for_promises(&mut check, out);
            self.pr.check = Some(check);
            return;
        }
        let check = self.pr.check.as_ref().expect("checked above");
        let settled = check.asked.is_empty() || check.timed_out;
        if verdict.allows() {
            self.pr.check_slack = Some(slack);
            self.pr.check_passed_at = Some(now.wait);
            tracing::info!(
                node = self.cfg.node_id,
                slack,
                ?verdict,
                "takeover: promise check passed"
            );
            self.promise_check_finish(now, true, replica, out);
        } else if settled {
            tracing::warn!(
                node = self.cfg.node_id,
                slack,
                ?verdict,
                "takeover refused: too few promises outlast the lease (a continuation \
                 epoch may hold it): {}",
                check.advice(&self.roster.replaced)
            );
            self.stats.takeovers_refused_promises += 1;
            self.promise_check_finish(now, false, replica, out);
        }
    }

    fn promise_check_finish(
        &mut self,
        now: Now,
        allowed: bool,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if let Some(check) = self.pr.check.take() {
            if let Some(id) = check.timer {
                self.cancel_timer(id, out);
            }
        }
        self.promise_check_resolved(now, allowed, replica, out);
    }

    /// The acquisition job left the check (it finished another way).
    pub(crate) fn promise_check_abandon(&mut self, out: &mut Vec<Action>) {
        if let Some(check) = self.pr.check.take() {
            if let Some(id) = check.timer {
                self.cancel_timer(id, out);
            }
        }
    }
}
