//! ADR-51: a takeover carries every kept row of the tenure it ends.
//!
//! An epoch member's `StreamAheadAck` makes its copy of the hold owner's row
//! committed: the owner answered its client on it. When another node takes
//! the tenure over (a TTL takeover by promise check, a retirement fence), the
//! member's copy would be carried only if that member claimed. So every
//! marker takeover runs one more phase, **after its promise check** and
//! before its tail to head: [`Core::begin_kept_fetch`] asks the previous
//! holder and every write-eligible, linked or heard peer for the committed
//! rows they keep of the tenure's hold streams (`SealTail { kept }`, member
//! side [`Core::seal_kept_hold`]), sealing those streams at each member, and
//! completes when
//!
//! - **R1:** every node that any answer names as a member of an epoch that
//!   carried the tenure has answered, and
//! - **R2:** the previous holder answered (it is a member of every epoch
//!   carrying its tenure, so its `members` is the whole evidence), or the
//!   answerers that the roster lists (and this node) number `f + 1`, `f`
//!   being the promise check's effective slack (an epoch carrying the tenure
//!   has at least `N - f` members: the M10 intersection argument), or every
//!   source answered.
//!
//! A member that is down makes the claim wait (the rows were acknowledged):
//! the attempt ends, the ops behind it retry, `waiting_for_group` names the
//! sources. The operator abandons the rest (`repair abandon --epoch`, the
//! claim carries what answered and its marker says so) or retires the member.
//!
//! The union is merged per epoch, by journal seq and identity, **after** the
//! claim read the log to head ([`Core::kept_install`]), written as a sealed
//! backup tail of the tenure, and re-shipped by the takeover gate verbatim,
//! before the claimant's first write. A lease that names the union
//! (`InheritedTail::kept`) is collected the same way by a later claimant,
//! from every member it names.

use super::copies::{is_hole, merge_copies, same_place, Diverged};
use super::lease::Plan;
use super::seal_tail::{FetchedTail, KeptFields, KeptSeal};
use super::{BeyondEnds, Core, LeftOut, LEFT_OUT_SHOWN};
use crate::action::{Action, S3Op};
use crate::event::{PeerMsg, SealRefusal};
use crate::ids::{Epoch, NodeId, Now, OpId, TimerId};
use crate::replica::Replica;
use constellation_meta::{BackupRole, BackupTx, TailAppend};
use replicix_objcas::{AckPolicy, Lease};
use std::collections::{BTreeMap, BTreeSet};

/// One source's answer about one stream epoch, batch by batch.
#[derive(Debug, Default, Clone)]
pub(crate) struct KeptAnswer {
    pub txs: Vec<BackupTx>,
    pub through: u64,
    pub members: Vec<Vec<NodeId>>,
    pub sealed: Vec<(Epoch, NodeId)>,
    /// The last batch is in.
    pub done: bool,
    /// It lost rows of the tail that it stored as the tenure's backup: those it
    /// still has below the gap are in `txs` ([`Core::tail_short`]). The first it lacks.
    pub short: Option<u64>,
    /// The rows that it stored above the gap, and has in no other copy: they count
    /// as far as other copies fill the gap ([`Core::kept_follow`]).
    pub loose: Vec<BackupTx>,
}

impl KeptAnswer {
    /// A batch: `txs`, of which those that begin at `loose` are above the gap.
    fn add(&mut self, txs: Vec<BackupTx>, loose: &[u64]) {
        for t in txs {
            if loose.contains(&t.first) {
                self.loose.push(t);
            } else {
                self.txs.push(t);
            }
        }
    }
}

/// A group of rows a claim must carry: the hold streams of one tenure.
#[derive(Debug, Clone)]
pub(crate) struct Target {
    /// The tenure `(holder, lease epoch)`.
    pub tenure: (NodeId, Epoch),
    /// The union a lease names (`InheritedTail::kept`): its members and
    /// `through`. `None`: the previous holder's own tenure.
    pub union: Option<(Vec<NodeId>, u64)>,
    /// The claimant is the tenure's holder (the carrier re-adopting its own
    /// lease after it handed its hold over): its rows of the tenure's own
    /// epoch are in its journal, only the transferee's streams one epoch up
    /// are collected.
    pub own: bool,
}

impl Target {
    /// The stream epochs collected for the tenure: its own, and the one a
    /// hold handed to a transferee journals under (`epoch_hold_epoch_for`).
    pub(crate) fn epochs(&self) -> Vec<Epoch> {
        if self.own {
            vec![self.tenure.1 + 1]
        } else {
            vec![self.tenure.1, self.tenure.1 + 1]
        }
    }

    /// The epochs a node's answer must cover: the previous holder is asked
    /// for its own journal of the tenure's epoch only.
    fn required(&self, ti: usize, node: NodeId) -> Vec<Epoch> {
        if ti == 0 && node == self.tenure.0 && !self.own {
            vec![self.tenure.1]
        } else {
            self.epochs()
        }
    }
}

/// One attempt of a claim to collect the kept rows.
#[derive(Debug)]
pub(crate) struct KeptFetch {
    pub prev: Lease,
    pub targets: Vec<Target>,
    /// Everyone asked with `kept: true` (not the previous holder, which is
    /// asked plainly; not this node, not a retired one).
    pub sources: BTreeSet<NodeId>,
    /// Requests in flight (a first request or a next batch), by id:
    /// `(target, node, epoch)`.
    pub asked: BTreeMap<OpId, (usize, NodeId, Epoch)>,
    pub answers: BTreeMap<(usize, NodeId, Epoch), KeptAnswer>,
    /// `f`, from the promise check or a heartbeat read of its own (`None`:
    /// not known).
    pub slack: Option<u32>,
    /// The operator abandoned the sources that have not answered: the fetch
    /// completes with what answered, once this node's own copy is in.
    pub abandon: bool,
    /// `--force`: two sources that kept different transactions at one seq
    /// are resolved by the longest.
    pub force: bool,
    pub timer: Option<TimerId>,
}

/// A completed fetch awaiting the log read to head and the merge.
#[derive(Debug)]
pub(crate) struct KeptUnion {
    pub prev: Lease,
    pub targets: Vec<Target>,
    pub answers: BTreeMap<(usize, NodeId, Epoch), KeptAnswer>,
    pub partial: bool,
    pub force: bool,
}

impl KeptUnion {
    /// Whether nobody was answered for what lies above the last row of the tenure that it has.
    /// (Without a backup the holder alone may have rows that it answered for. Not of this node's
    /// own tenure, which it asks others only for a part of; nor if a node was given up, or
    /// retired and not asked.)
    pub(super) fn proves_end(&self) -> bool {
        !self.partial
            && !self.force
            && self.prev.ack_policy == AckPolicy::Backup
            && !self.prev.backups.is_empty()
            && !self.targets[0].own
            && self.prev.retired.is_empty()
    }
}

impl Core {
    /// Whether a marker takeover of `prev` runs the kept phase. Not for the
    /// claim of a lease nobody held or that was released (a release follows
    /// a flush), a node with P2P off (no epoch, hold or stream exists, and no
    /// peer message is sent), the negative control, the re-claim of the hold owner that
    /// closed the epoch, and a union already installed by an earlier pass of
    /// this claim (the promise re-check). This node's own lease (a restart's
    /// re-adoption, the carrier's re-claim) serves from its journal, which
    /// holds every row of the hold it ran itself, but not those of a hold it
    /// handed over: [`Self::carrier_handed_over`] runs the phase for the
    /// transferee's streams. The own exemption also stands on a deposition
    /// that took committed rows out of the journal sealing the tenure in the
    /// same transaction (b677, `Meta::strand_deposed`): such a lease is
    /// claimed as a sealed own claim, a takeover of the member copy at the
    /// next epoch, never as a re-adoption over a journal without its rows. Such
    /// a claim runs the phase for an older union that its lease names and this
    /// node does not have ([`Self::older_tail_missing`]).
    pub(crate) fn kept_needed(&self, prev: &Lease, replica: &dyn Replica) -> bool {
        !self.cfg.kept_fetch_skipped
            && self.cfg.p2p
            && prev.holder != 0
            && (prev.holder != self.cfg.node_id
                || self.carrier_handed_over(prev)
                || (self.older_tail_missing(prev, replica)
                    && prev.inherited_tail.as_ref().is_some_and(|t| t.kept)))
            && !prev.released
            && !self.owner_reclaims(prev)
            && self.bk.kept_ready != Some(prev.renewal_key())
    }

    /// This node sealed its own lease `prev`, which names a tail of an older
    /// epoch, and neither its store nor the log is known to have the rows: the
    /// members that the lease names are asked, as by any other claimant.
    /// (Unreadable: asked.)
    pub(crate) fn older_tail_missing(&self, prev: &Lease, replica: &dyn Replica) -> bool {
        let Some(t) = prev.inherited_tail.as_deref() else {
            return false;
        };
        // Any stored tail that is owed counts, of whatever epoch: the tails of a
        // claim are written before its role, and re-shipped in one transaction.
        // So with only a later epoch stored, its rows contain the older ones
        // that an earlier gate of this node took into its journal.
        let stored = || {
            let role = self.bk.role.filter(|r| r.epoch < prev.epoch);
            role.is_some_and(|r| {
                replica.tail_owed(r.epoch).unwrap_or(false)
                    && replica.backup_acked(r.epoch).is_some_and(|hold| hold > 0)
            }) || self
                .kept_tails_readopted(Some(prev), replica)
                .is_some_and(|tails| !tails.is_empty())
        };
        self.sealed_own_lease(prev)
            && t.epoch < prev.epoch
            && !self.own_copy_has_rows(prev.epoch, replica)
            && !stored()
            && !Self::tail_in_log(t, replica)
    }

    /// This node holds the lease `prev` and let the hold of the epoch that
    /// carried it go without closing (a give to a peer, or an involuntary
    /// end: the record is `Given` or `Ended` and settled): the peer's rows
    /// at the next epoch are on the epoch's members, not in this node's
    /// journal.
    fn carrier_handed_over(&self, prev: &Lease) -> bool {
        prev.holder == self.cfg.node_id
            && match self.hold_record() {
                Some(super::HoldRecord::Given { key: k, .. }) => k.covers(prev),
                Some(super::HoldRecord::Ended {
                    key: k,
                    reclaim: super::Reclaim::Settled,
                    ..
                }) => {
                    // Settled by the sight of this earlier object
                    // (`carried_lease_seen_moved`): the members wait for its
                    // re-claim, and answer nothing before it.
                    let earlier = prev.expires_unix_ms < k.expires_unix_ms;
                    k.covers(prev) && !(earlier && self.pr.hold_before_start == Some(*k))
                }
                _ => false,
            }
    }

    /// The targets of a claim of `prev`: the hold streams of its own tenure
    /// (a fence names the tenure it ended), and the union its lease names.
    fn kept_targets(prev: &Lease, me: NodeId) -> Vec<Target> {
        let mut out = vec![Target {
            tenure: (prev.holder, prev.retired_tenure().unwrap_or(prev.epoch)),
            union: None,
            own: prev.holder == me,
        }];
        if let Some(t) = prev.inherited_tail.as_ref().filter(|t| t.kept) {
            out.push(Target {
                tenure: (t.holder, t.epoch),
                union: Some((t.members.clone(), t.through)),
                own: false,
            });
        }
        out
    }

    /// Begin an attempt to collect the kept rows (the promise check passed,
    /// or none was needed). Ends in the claim's tail to head.
    pub(crate) fn begin_kept_fetch(
        &mut self,
        now: Now,
        prev: Lease,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let me = self.cfg.node_id;
        // The roster must be a complete read issued after this node first
        // saw `prev` at its current key: every member registered before its
        // epoch formed, and the epoch formed before the lease expired or was
        // fenced, so such a read lists every member.
        let seen = match self.lease.observed_since(&prev) {
            Some(at) => at,
            None => match self.bk.kept_seen {
                Some((e, at)) if e == prev.epoch => at,
                _ => {
                    self.bk.kept_seen = Some((prev.epoch, now.wait));
                    now.wait
                }
            },
        };
        if !self.roster.fresh_since(seen) {
            // Ask for a read and wait for it in this attempt (ending it would
            // leave the retry to the claim's own cadence, a whole backup
            // takeover window for a sealing backup): the phase resumes when a
            // read issued after `seen` is installed, or the attempt ends with
            // the window.
            out.push(Action::RefreshRoster);
            self.tail_fetch_phase();
            let round = self.op_id();
            let at = now.wait.plus(self.cfg.backup_takeover_ms.max(1));
            let timer = self.set_timer_wait(at, super::Timer::JobRequestTimeout(round), out);
            self.bk.tf_round = Some(round);
            self.bk.kept_roster_wait = Some((prev, timer));
            return;
        }
        self.bk.whole = None;
        let targets = Self::kept_targets(&prev, me);
        let mut sources: BTreeSet<NodeId> = self.roster.kept_sources(me);
        for t in &targets {
            if let Some((members, _)) = &t.union {
                sources.extend(members.iter().copied());
            }
        }
        sources.retain(|n| *n != me && *n != prev.holder && !prev.retired.contains(n));
        let abandon = self.bk.abandon == Some(prev.renewal_key());
        let force = std::mem::take(&mut self.bk.kept_force);
        let asked = Self::kept_nodes(&prev, me, &sources).collect();
        self.open_group_wait(now, &prev, asked);
        let tenure_epoch = targets[0].tenure.1;
        if let Some(w) = self.bk.group_wait.as_mut() {
            w.kept = Some(tenure_epoch);
        }
        let slack = self.pr.check_slack.take();
        let mut k = KeptFetch {
            prev: prev.clone(),
            targets,
            sources,
            asked: BTreeMap::new(),
            answers: BTreeMap::new(),
            slack,
            abandon,
            force,
            timer: None,
        };
        // This node's own copy, answered in place (it seals the streams).
        let key = prev.renewal_key();
        for (ti, t) in k.targets.iter().enumerate() {
            for e in t.epochs() {
                match self.seal_kept_hold(t.tenure, e, (prev.config_version, &key), false, replica)
                {
                    KeptSeal::Held {
                        txs,
                        through,
                        members,
                        sealed,
                        loose,
                    } => {
                        let mut a = KeptAnswer {
                            through,
                            members,
                            sealed,
                            done: true,
                            short: self.tail_gap_of(t.tenure, e),
                            ..Default::default()
                        };
                        a.add(txs, &loose);
                        k.answers.insert((ti, me, e), a);
                    }
                    KeptSeal::Refused(why) => {
                        match why {
                            SealRefusal::EpochOpen => self.stats.seal_kept_refused_epoch_open += 1,
                            SealRefusal::StaleKey => self.stats.seal_kept_refused_stale_key += 1,
                        }
                        self.bk.seal_unreadable = false;
                        self.end_acquire_attempt(now, replica, out);
                        return;
                    }
                    KeptSeal::Unreadable => {
                        // (This node cannot answer yet; the attempt waits until
                        // its asks fail or its window ends, and asks again.)
                        self.bk.seal_unreadable = false;
                        self.stats.seal_tail_unreadable += 1;
                    }
                }
            }
        }
        self.stats.kept_fetches += 1;
        self.bk.kept = Some(k);
        // Nothing to ask when this node's own rows already satisfy the rules
        // (no epoch ever carried the tenure and `f` is known): no round trip.
        if self.kept_complete(replica) {
            // (The previous holder is still told: its plain seal deposes a
            // live-but-expired holder before the claim's CAS, whatever the
            // rules need of its answer, which is not waited for.)
            if prev.holder != me && !prev.retired.contains(&prev.holder) {
                let epoch = self
                    .bk
                    .kept
                    .as_ref()
                    .map_or(prev.epoch, |k| k.targets[0].tenure.1);
                self.kept_ask(0, prev.holder, epoch, false, 0, out);
            }
            self.kept_finish(now, replica, out);
            return;
        }
        self.kept_rearm(now, out);
        self.stats.tail_fetch_attempts += 1;
        self.tail_fetch_phase();
        let k = self.bk.kept.as_ref().expect("set above");
        let mut asks: Vec<(usize, NodeId, Epoch, bool)> = Vec::new();
        let holder_asked = !prev.retired.contains(&prev.holder) && prev.holder != me;
        for (ti, t) in k.targets.iter().enumerate() {
            if ti == 0 && holder_asked {
                asks.push((ti, prev.holder, t.tenure.1, false));
            }
            let nodes: BTreeSet<NodeId> = match &t.union {
                // The union's members, the previous holder (the claimant that
                // wrote it) among them.
                Some((members, _)) => members
                    .iter()
                    .copied()
                    .filter(|n| *n != me && !prev.retired.contains(n))
                    .collect(),
                None => k.sources.clone(),
            };
            for n in nodes {
                for e in t.epochs() {
                    asks.push((ti, n, e, true));
                }
            }
        }
        let needs_slack = k.slack.is_none() && !self.cfg.kept_fetch_skipped;
        for (ti, node, e, kept) in asks {
            self.kept_ask(ti, node, e, kept, 0, out);
        }
        if needs_slack {
            // No promise check ran: one heartbeat read of its own for `f`.
            self.issue_s3(S3Op::HeartbeatRead, super::S3For::KeptSlack, out);
        }
    }

    /// A roster read was installed: a claim that waits for a read issued
    /// after it first saw the lease goes on once this one is.
    pub(crate) fn kept_roster_arrived(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some((prev, _)) = self.bk.kept_roster_wait.as_ref() else {
            return;
        };
        let live = self.job.is_some()
            && matches!(&self.pending_plan, Some(Plan::Claim { prev: p, .. }) if p.renewal_key() == prev.renewal_key());
        let seen = self
            .bk
            .kept_seen
            .filter(|(e, _)| *e == prev.epoch)
            .map(|(_, at)| at);
        let ready = match (live, seen.or_else(|| self.lease.observed_since(prev))) {
            (true, Some(at)) => self.roster.fresh_since(at),
            _ => false,
        };
        if !ready {
            return;
        }
        let Some((prev, timer)) = self.bk.kept_roster_wait.take() else {
            return;
        };
        self.cancel_timer(timer, out);
        self.bk.tf_round = None;
        self.begin_kept_fetch(now, prev, replica, out);
    }

    /// One request of the fetch. `kept`: a member's (sealing); else the
    /// previous holder's plain seal.
    fn kept_ask(
        &mut self,
        target: usize,
        node: NodeId,
        epoch: Epoch,
        kept: bool,
        from: u64,
        out: &mut Vec<Action>,
    ) {
        let req = self.op_id();
        let closed_hold = kept
            && self
                .bk
                .kept
                .as_ref()
                .is_some_and(|k| self.owner_closed(&k.prev));
        let Some(k) = self.bk.kept.as_mut() else {
            return;
        };
        k.asked.insert(req, (target, node, epoch));
        let tenure = if kept {
            k.targets[target].tenure
        } else {
            (0, 0)
        };
        out.push(Action::Send {
            to: node,
            msg: PeerMsg::SealTail {
                req,
                epoch,
                config_version: k.prev.config_version,
                from,
                key: k.prev.renewal_key(),
                kept,
                tenure,
                closed_hold,
            },
        });
    }

    /// The heartbeat read of a fetch that ran no promise check: the
    /// effective slack `f`.
    pub(crate) fn on_kept_heartbeats(
        &mut self,
        now: Now,
        result: crate::S3Result,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(k) = self.bk.kept.as_mut() else {
            return;
        };
        if let crate::S3Result::Heartbeats(Ok(hb)) = &result {
            k.slack = Some(constellation_store_s3::heartbeat::effective_slack(
                self.cfg.epoch_slack,
                self.roster.write_eligible(),
                hb,
            ));
        }
        self.kept_progress(now, replica, out);
    }

    /// A member's (or the previous holder's) batch of a kept fetch. `true`:
    /// it was one.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn on_kept_sealed_tail(
        &mut self,
        now: Now,
        from: NodeId,
        req: OpId,
        epoch: Epoch,
        (held, empty): (bool, bool),
        (txs, through, next): (Vec<BackupTx>, u64, Option<u64>),
        KeptFields {
            members,
            sealed,
            refused,
            short,
            loose,
        }: KeptFields,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> bool {
        let Some(k) = self.bk.kept.as_mut() else {
            return false;
        };
        let Some((ti, node, e)) = k.asked.remove(&req) else {
            return true;
        };
        if node != from || epoch != e {
            // (Not an answer of the asked node about the asked epoch: it
            // counts for nothing; the window ends the attempt.)
            return true;
        }
        if let Some(why) = refused {
            // A refusal ends the attempt (the member's epoch carries the
            // tenure, or a renewal it saw makes the claim moot); the ops
            // retry and the promise check refuses first while the epoch lives.
            match why {
                SealRefusal::EpochOpen => tracing::warn!(
                    node = self.cfg.node_id,
                    from,
                    "a member's open epoch carries the tenure: the claim ends and retries"
                ),
                SealRefusal::StaleKey => tracing::debug!(
                    node = self.cfg.node_id,
                    from,
                    "a member saw a newer renewal of the lease: the claim ends and retries"
                ),
            }
            self.note_group_refusal(from);
            self.end_tail_fetch_attempt(now, replica, out);
            return true;
        }
        // The previous holder: a node that holds nothing (`empty`) is an
        // answer of no rows, whose members still count as evidence.
        let plain_none = !held && empty && node == k.prev.holder;
        if !held && !plain_none && node == k.prev.holder {
            // The previous holder's plain refusal (a renewal landed after the
            // key this claim read: the CAS cannot land): the attempt ends at
            // once, as the members' refusals do, rather than waiting out its
            // window for a claim that cannot succeed.
            tracing::debug!(
                node = self.cfg.node_id,
                from,
                "the previous holder refused the seal (a newer renewal): the claim ends and retries"
            );
            self.note_group_refusal(from);
            self.end_tail_fetch_attempt(now, replica, out);
            return true;
        }
        if !held && !plain_none {
            return true;
        }
        let a = k.answers.entry((ti, from, e)).or_default();
        a.add(txs, &loose);
        a.through = a.through.max(through);
        if a.members.is_empty() {
            a.members = members;
        }
        a.sealed.extend(sealed);
        a.short = short;
        match next {
            Some(n) if !plain_none => {
                // Each batch of a member that answers gets a window of its
                // own.
                let kept = node != k.prev.holder;
                self.kept_ask(ti, from, epoch, kept, n, out);
                self.kept_rearm(now, out);
            }
            _ => {
                a.done = true;
                self.kept_rearm(now, out);
                self.kept_progress(now, replica, out);
            }
        }
        true
    }

    fn kept_rearm(&mut self, now: Now, out: &mut Vec<Action>) {
        let old = self.bk.kept.as_mut().and_then(|k| k.timer.take());
        if let Some(t) = old {
            self.cancel_timer(t, out);
        }
        let round = self.op_id();
        let at = now.wait.plus(self.cfg.backup_takeover_ms.max(1));
        let timer = self.set_timer_wait(at, super::Timer::JobRequestTimeout(round), out);
        self.bk.tf_round = Some(round);
        if let Some(k) = self.bk.kept.as_mut() {
            k.timer = Some(timer);
        }
    }

    /// The nodes a kept fetch asks: its sources and the previous holder.
    fn kept_nodes<'a>(
        prev: &'a Lease,
        me: NodeId,
        sources: &'a BTreeSet<NodeId>,
    ) -> impl Iterator<Item = NodeId> + 'a {
        let holder = Some(prev.holder).filter(|n| *n != me && !prev.retired.contains(n));
        sources.iter().copied().chain(holder)
    }

    /// The nodes whose answers are all in, for target `ti`.
    fn kept_done(k: &KeptFetch, ti: usize) -> BTreeSet<NodeId> {
        let t = &k.targets[ti];
        let mut nodes: BTreeSet<NodeId> = k.answers.keys().map(|(_, n, _)| *n).collect();
        nodes.retain(|n| {
            t.required(ti, *n)
                .iter()
                .all(|e| k.answers.get(&(ti, *n, *e)).is_some_and(|a| a.done))
        });
        nodes
    }

    /// Whether the fetch holds everything the rules ask for.
    pub(super) fn kept_complete(&self, replica: &dyn Replica) -> bool {
        let Some(k) = self.bk.kept.as_ref() else {
            return false;
        };
        let me = self.cfg.node_id;
        let prev = &k.prev;
        (0..k.targets.len()).all(|ti| {
            let t = &k.targets[ti];
            let done = Self::kept_done(k, ti);
            if !done.contains(&me) {
                return false;
            }
            if let Some((members, through)) = &t.union {
                // The union a lease names: every named member, or this
                // node's own copy through what the lease says it holds.
                let mine = k
                    .answers
                    .get(&(ti, me, t.tenure.1))
                    .map_or(0, |a| a.through);
                let all = members
                    .iter()
                    .filter(|n| **n != me && !prev.retired.contains(n))
                    .all(|n| done.contains(n));
                return (all && !Self::kept_lost(k, ti, replica))
                    || (*through > 0 && mine >= *through);
            }
            // R1: everyone the answers name has answered (but the tenure's
            // holder: a committed row sits on a member that acknowledged it,
            // never only on the holder; its own answer is R2's shortcut).
            let named: BTreeSet<NodeId> = k
                .answers
                .iter()
                .filter(|((i, _, _), _)| *i == ti)
                .flat_map(|(_, a)| a.members.iter().flatten().copied())
                .filter(|n| *n != me && *n != t.tenure.0 && !prev.retired.contains(n))
                .collect();
            if !named.iter().all(|n| done.contains(n)) {
                return false;
            }
            // R2: the carrier answered, or the answerers intersect every
            // possible epoch, or every source answered.
            let holder_in = !prev.retired.contains(&prev.holder) && done.contains(&prev.holder);
            let all_sources = k.sources.iter().all(|n| done.contains(n))
                && (prev.retired.contains(&prev.holder) || done.contains(&prev.holder));
            let q = done
                .iter()
                .filter(|n| self.roster.lists(**n))
                .filter(|n| !prev.retired.contains(n))
                .count();
            // (Whoever answers, the claim does not leave out what a backup may have
            // acknowledged above the change that it lost.)
            !Self::kept_lost(k, ti, replica)
                && (holder_in || all_sources || k.slack.is_some_and(|f| q > f as usize))
        })
    }

    /// Whether a backup that answered for target `ti` lost rows of its tail, and the
    /// answers do not make up for it. Each row that was acknowledged is on the holder and
    /// on every backup its lease lists: the rows of one that lost none are enough, and so
    /// are copies that fill the gaps up to the last row that the others stored. That
    /// all others have nothing is not.
    fn kept_lost(k: &KeptFetch, ti: usize, replica: &dyn Replica) -> bool {
        let t = &k.targets[ti];
        let done = Self::kept_done(k, ti);
        let said = |n: &NodeId| k.answers.get(&(ti, *n, t.tenure.1));
        let whole = |n: &NodeId| {
            done.contains(n) && said(n).is_some_and(|a| a.short.is_none() && !a.txs.is_empty())
        };
        let proven = proven_end(t.tenure.1, replica);
        let mut short = (done.iter().filter_map(said)).filter(|a| a.short.is_some());
        let filled = match &t.union {
            Some((_, through)) if *through > 0 => {
                done.iter().filter_map(said).any(|a| a.through >= *through)
            }
            Some((members, _)) => members.iter().any(whole),
            None => k.prev.backups.iter().chain([&k.prev.holder]).any(whole),
        };
        if filled {
            return false;
        }
        let through = t.union.as_ref().map_or(0, |(_, through)| *through);
        let end = Self::kept_follow(&k.targets, &k.answers, ti, replica);
        short.any(|a| end.is_none_or(|end| end < Self::kept_tip(a).max(through).min(proven)))
    }

    /// The last row that a backup with a gap stored.
    fn kept_tip(a: &KeptAnswer) -> u64 {
        let rows = a.loose.iter().chain(&a.txs).map(|t| t.last);
        rows.max().unwrap_or(0).max(a.short.unwrap_or(0))
    }

    /// How far the rows of target `ti`'s own epoch follow one another from the first that
    /// a backup lost: in the log, in what the nodes that answered have of this very
    /// tenure, or in what the backups stored above their gaps. `None`: none lost any.
    /// (An answer with a stream of this epoch from another node than the tenure's
    /// holder can have rows of the tenure before, whose hold was handed over: none of its
    /// rows fill a gap.)
    fn kept_follow(
        targets: &[Target],
        answers: &BTreeMap<(usize, NodeId, Epoch), KeptAnswer>,
        ti: usize,
        replica: &dyn Replica,
    ) -> Option<u64> {
        let (holder, epoch) = targets[ti].tenure;
        let of = |((i, _, e), a): &(&(usize, NodeId, Epoch), &KeptAnswer)| {
            *i == ti && *e == epoch && a.done
        };
        let own = |a: &KeptAnswer| !a.sealed.iter().any(|(e, s)| *e == epoch && *s != holder);
        let answers = || answers.iter().filter(of).map(|(_, a)| a);
        let short = answers().filter_map(|a| a.short).min()?;
        let mut end = short.saturating_sub(1);
        let mut rows: Vec<(u64, u64)> = answers()
            .flat_map(|a| {
                let filling = a.txs.iter().filter(|_| own(a));
                filling.chain(&a.loose).map(|t| (t.first, t.last))
            })
            .collect();
        rows.sort_unstable();
        for (first, last) in rows {
            while end + 1 < first && replica.row_in_log(epoch, end + 1) {
                end += 1;
            }
            if first > end + 1 {
                break;
            }
            end = end.max(last);
        }
        Some(end)
    }

    /// Those backups, the epoch, and the first change that no answer has.
    pub(super) fn kept_short(k: &KeptFetch, replica: &dyn Replica) -> Vec<(NodeId, Epoch, u64)> {
        let mut out = Vec::new();
        for ti in (0..k.targets.len()).filter(|ti| Self::kept_lost(k, *ti, replica)) {
            let end = Self::kept_follow(&k.targets, &k.answers, ti, replica);
            let epoch = k.targets[ti].tenure.1;
            let short = (k.answers.iter())
                .filter(|((i, _, e), a)| (*i, *e) == (ti, epoch) && a.short.is_some());
            out.extend(short.filter_map(|((_, n, e), _)| Some((*n, *e, end?.saturating_add(1)))));
        }
        out
    }

    /// Ask the members the answers name that this fetch has not asked, and
    /// finish once everything is in.
    pub(super) fn kept_progress(&mut self, now: Now, replica: &dyn Replica, out: &mut Vec<Action>) {
        let me = self.cfg.node_id;
        let Some(k) = self.bk.kept.as_mut() else {
            return;
        };
        // Members the answers name that are not sources yet.
        let more: Vec<(usize, NodeId)> = k
            .answers
            .iter()
            .flat_map(|((ti, _, _), a)| a.members.iter().flatten().map(move |n| (*ti, *n)))
            .filter(|(ti, n)| {
                *n != me
                    && *n != k.prev.holder
                    && !k.prev.retired.contains(n)
                    && k.targets[*ti].union.is_none()
                    && !k.sources.contains(n)
            })
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let epochs: Vec<(usize, Vec<Epoch>)> = k
            .targets
            .iter()
            .enumerate()
            .map(|(i, t)| (i, t.epochs()))
            .collect();
        for (_, n) in &more {
            k.sources.insert(*n);
        }
        // The waiting claim names whom it asked, and who has answered.
        let asked: Vec<NodeId> = Self::kept_nodes(&k.prev, me, &k.sources)
            .filter(|n| {
                let needs = |t: &Target| t.union.as_ref().is_none_or(|(m, _)| m.contains(n));
                k.targets.iter().any(needs)
            })
            .collect();
        let answered: Vec<NodeId> = asked
            .iter()
            .copied()
            .filter(|n| {
                (0..k.targets.len()).all(|ti| {
                    Self::kept_done(k, ti).contains(n)
                        || k.targets[ti]
                            .union
                            .as_ref()
                            .is_some_and(|(m, _)| !m.contains(n))
                })
            })
            .collect();
        let short = k.answers.iter().filter(|(_, a)| a.short.is_some());
        let short: BTreeSet<NodeId> = short.map(|((_, n, _), _)| *n).collect();
        let asked_nodes: BTreeSet<NodeId> = more.iter().map(|(_, n)| *n).collect();
        for n in asked_nodes {
            for (ti, es) in &epochs {
                if self
                    .bk
                    .kept
                    .as_ref()
                    .is_some_and(|k| k.targets[*ti].union.is_none())
                {
                    for e in es {
                        self.kept_ask(*ti, n, *e, true, 0, out);
                    }
                }
            }
        }
        if let Some(w) = self.bk.group_wait.as_mut() {
            w.sources = asked;
            w.refused_by.retain(|n| !answered.contains(n));
            // (Up, and without all its rows: its data folder may be needed.)
            w.refused_by.retain(|n| !short.contains(n));
            w.refused_by.extend(short.iter().filter(|n| **n != me));
            w.answered = answered;
        }
        if self.kept_complete(replica) {
            self.kept_finish(now, replica, out);
        }
    }

    /// Every rule holds (or the operator abandoned the rest): the claim goes
    /// on to read the log to head, and merges after it.
    fn kept_finish(&mut self, now: Now, replica: &dyn Replica, out: &mut Vec<Action>) {
        let Some(k) = self.bk.kept.take() else {
            return;
        };
        if let Some(t) = k.timer {
            self.cancel_timer(t, out);
        }
        self.bk.tf_round = None;
        let partial = k.abandon && {
            let me_done = |ti: usize| Self::kept_done(&k, ti);
            k.sources.iter().any(|n| {
                (0..k.targets.len()).any(|ti| {
                    k.targets[ti]
                        .union
                        .as_ref()
                        .is_none_or(|(m, _)| m.contains(n))
                        && !me_done(ti).contains(n)
                })
            })
        };
        let waited = self
            .bk
            .group_wait
            .as_ref()
            .map_or(0, |w| now.wait.since(w.since).max(0));
        tracing::info!(
            node = self.cfg.node_id,
            tenure = ?k.targets[0].tenure,
            sources = k.sources.len(),
            waited_ms = waited,
            partial,
            "collected the kept rows of the tenure: the claim carries them"
        );
        let _ = replica;
        self.bk.kept_union = Some(KeptUnion {
            prev: k.prev,
            targets: k.targets,
            answers: k.answers,
            partial,
            force: k.force,
        });
        self.kept_to_tail(out);
    }

    /// The operator abandoned the sources still unanswered (`Control::Abandon`
    /// while a kept fetch waits): complete with what answered.
    pub(crate) fn kept_abandon_now(
        &mut self,
        now: Now,
        force: bool,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let me = self.cfg.node_id;
        let Some(k) = self.bk.kept.as_mut() else {
            return;
        };
        k.abandon = true;
        k.force |= force;
        // This node's own copy must be in: it is the one source that cannot
        // be abandoned.
        let mine = (0..k.targets.len()).all(|ti| Self::kept_done(k, ti).contains(&me));
        if mine {
            self.kept_finish(now, replica, out);
        }
    }

    /// The window of the fetch ran out: an abandoned one completes with what
    /// answered; the others end the attempt (the ops behind the claim retry).
    pub(crate) fn on_kept_window_ended(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let me = self.cfg.node_id;
        let Some(k) = self.bk.kept.as_mut() else {
            return;
        };
        k.timer = None;
        let mine = (0..k.targets.len()).all(|ti| Self::kept_done(k, ti).contains(&me));
        if k.abandon && mine {
            self.kept_finish(now, replica, out);
        } else {
            self.end_tail_fetch_attempt(now, replica, out);
        }
    }

    /// No answer from this source: the ask is forgotten. The attempt ends
    /// at the window, or earlier when this was the last ask
    /// ([`Core::on_tail_fetch_failed`]).
    pub(crate) fn on_kept_failed(&mut self, req: OpId) -> bool {
        self.bk
            .kept
            .as_mut()
            .is_some_and(|k| k.asked.remove(&req).is_some())
    }

    /// A re-adoption of this node's own lease that names a kept union
    /// (`inherited_tail.kept`, an epoch below the lease's) with `bk.fetched`
    /// gone: the union's tails from the store, every epoch from `t.epoch` up
    /// to the lease's own that holds a record-bearing tail (a union spans up
    /// to four generations: the previous tenure's two epochs and the named
    /// union's two), each with its contiguous hold (the install stores the
    /// union contiguous to its tip).
    /// `Some(empty)`: nothing to re-adopt. `None`: the store could not be
    /// read; that is not "no tail" and no stand-in (the lease's own `through`)
    /// may take its place, which could re-ship a cut silently: the
    /// acquisition ends (before its CAS, `kept_gate_tails`; after it, as a
    /// re-adoption that is not adopted).
    pub(super) fn kept_tails_readopted(
        &self,
        prev: Option<&Lease>,
        replica: &dyn Replica,
    ) -> Option<Vec<(Epoch, u64)>> {
        let me = self.cfg.node_id;
        let Some((p, t)) = prev.and_then(|p| Some((p, p.inherited_tail.as_deref()?))) else {
            return Some(Vec::new());
        };
        if p.holder != me || p.released || !t.kept || t.epoch >= p.epoch {
            return Some(Vec::new());
        }
        let mut tails = Vec::new();
        for e in t.epoch..p.epoch {
            let Some(tail) = replica.backup_tail(e) else {
                tracing::error!(
                    node = me,
                    epoch = e,
                    "the kept union's stored tail could not be read: the acquisition ends"
                );
                return None;
            };
            if !tail.iter().any(|x| !x.records.is_empty()) {
                continue;
            }
            let Some(hold) = replica.backup_acked(e) else {
                tracing::error!(
                    node = me,
                    epoch = e,
                    "the kept union's hold could not be read: the acquisition ends"
                );
                return None;
            };
            tails.push((e, hold));
        }
        Some(tails)
    }

    /// The tails a claim's gate re-ships from a kept union: the fetch's own
    /// (`bk.fetched`) or, with it gone, the ones this node's lease names
    /// ([`Self::kept_tails_readopted`]). `None`: unreadable, counted
    /// (`kept_readopt_unreadable`); the caller ends the acquisition.
    pub(super) fn kept_gate_tails(
        &mut self,
        prev: Option<&Lease>,
        replica: &dyn Replica,
    ) -> Option<Vec<(Epoch, u64)>> {
        if self.bk.fetched.iter().any(|f| f.kept_owner.is_some()) {
            return Some(
                self.bk
                    .fetched
                    .iter()
                    .map(|f| (f.epoch, f.through))
                    .collect(),
            );
        }
        let tails = self
            .kept_tails_readopted(prev, replica)
            .and_then(|tails| self.up_to_proven_ends(tails, replica));
        if tails.is_none() {
            self.stats.kept_readopt_unreadable += 1;
        }
        tails
    }

    /// Those of `epochs` of which the log proves where they end, and the ends: nothing above
    /// was ever answered for, and no claim carries it. `None`: unreadable, and the claim ends.
    pub(super) fn proven_ends(
        &self,
        epochs: impl Iterator<Item = Epoch>,
        replica: &dyn Replica,
    ) -> Option<BTreeMap<Epoch, u64>> {
        let mut ends = BTreeMap::new();
        for epoch in epochs {
            match replica.log_tail_end(epoch) {
                Ok(Some((end, true))) => {
                    ends.insert(epoch, end);
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::error!(
                        node = self.cfg.node_id,
                        epoch,
                        %error,
                        "how far the log carries an epoch could not be read: the claim ends"
                    );
                    return None;
                }
            }
        }
        Some(ends)
    }

    /// `tails` without what lies above a proven end ([`Self::proven_ends`]).
    pub(super) fn up_to_proven_ends(
        &self,
        tails: Vec<(Epoch, u64)>,
        replica: &dyn Replica,
    ) -> Option<Vec<(Epoch, u64)>> {
        let ends = self.proven_ends(tails.iter().map(|t| t.0), replica)?;
        let cut =
            |(e, through): (Epoch, u64)| (e, ends.get(&e).map_or(through, |end| through.min(*end)));
        Some(tails.into_iter().map(cut).filter(|t| t.1 > 0).collect())
    }

    /// The same for the tails that this claim fetched, before its lease names one of them.
    pub(super) fn cut_fetched_at_proven_ends(&mut self, replica: &dyn Replica) -> bool {
        let epochs = self.bk.fetched.iter().map(|f| f.epoch);
        let Some(ends) = self.proven_ends(epochs, replica) else {
            return false;
        };
        for f in &mut self.bk.fetched {
            f.through = ends
                .get(&f.epoch)
                .map_or(f.through, |end| f.through.min(*end));
        }
        true
    }

    /// A kept row as the merge reads it: a hole if a `DropHeld` of the log retired
    /// it. `None`: that could not be read, and the attempt must end.
    fn kept_row<'a>(
        &mut self,
        epoch: Epoch,
        tx: &'a BackupTx,
        replica: &dyn Replica,
    ) -> Option<std::borrow::Cow<'a, BackupTx>> {
        if tx.records.is_empty() {
            return Some(std::borrow::Cow::Borrowed(tx));
        }
        let ident = constellation_meta::tail_identity(&tx.records).unwrap_or((epoch, tx.first));
        match replica.row_retired(ident.0, ident.1) {
            Ok(false) => Some(std::borrow::Cow::Borrowed(tx)),
            Ok(true) => Some(std::borrow::Cow::Owned(BackupTx {
                first: tx.first,
                last: tx.last,
                records: Vec::new(),
                origin: tx.origin,
            })),
            Err(error) => {
                self.stats.kept_install_unreadable += 1;
                tracing::error!(
                    node = self.cfg.node_id,
                    epoch,
                    first = tx.first,
                    %error,
                    "whether a kept row was rolled back could not be read: the attempt ends"
                );
                None
            }
        }
    }

    /// The epoch whose end the claim of `prev` proves, if its gate carries all that the fetch
    /// found of it.
    pub(super) fn proven_by_claim(&mut self, prev: Option<&Lease>) -> Option<Epoch> {
        let (key, epoch, end) = self.bk.whole.take()?;
        let carried = self.bk.gate_tails.iter().find(|(e, _)| *e == epoch);
        let through = carried.map_or(0, |(_, through)| *through);
        (key == prev?.renewal_key() && through >= end).then_some(epoch)
    }

    /// The claim of `prev` has won: what it left out is counted, and told in the log and in
    /// `status`.
    pub(super) fn tell_beyond_ends(&mut self, prev: &Lease) {
        let Some((key, beyond)) = self.bk.beyond_ends.take() else {
            return;
        };
        if key != prev.renewal_key() {
            return;
        }
        self.stats.rows_past_proven_end += beyond.past_proven;
        self.stats.rows_past_unproven_end += beyond.past_unproven;
        for (place, left_out) in beyond.left_out {
            tracing::warn!(
                node = self.cfg.node_id,
                ?place,
                ?left_out,
                "the takeover left out a change beyond the proven end of its epoch \
                 (epoch, first number, last)"
            );
            let shown = &mut self.ship.left_out;
            if shown.len() < LEFT_OUT_SHOWN || shown.contains_key(&place) {
                shown.insert(place, left_out);
            }
        }
    }

    /// The claim read the log to head: merge the union per epoch, write it as
    /// a sealed backup tail of the tenure, and name it for the gate. `false`:
    /// the attempt ended (two sources kept different transactions at one seq;
    /// the store could not be written).
    pub(crate) fn kept_install(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> bool {
        let Some(u) = self.bk.kept_union.take() else {
            return true;
        };
        let me = self.cfg.node_id;
        // Per epoch: every answer's transactions, by their first seq.
        let mut epochs: BTreeSet<Epoch> = BTreeSet::new();
        for t in &u.targets {
            epochs.extend(t.epochs());
        }
        // What the union an earlier claim inherited carried of its epoch: in
        // the log under the claimant's `TailOf` identity, which the log's
        // native rows do not show, or (a row that still waited for its chunk)
        // in the tail of the claimant's own epoch, which the gate goes by for
        // the order (`reship_epochs_at_takeover`).
        let carried_through = |e: Epoch| -> u64 {
            u.targets
                .iter()
                .filter(|t| t.tenure.1 == e)
                .filter_map(|t| t.union.as_ref().map(|(_, through)| *through))
                .max()
                .unwrap_or(0)
        };
        let mut merged_by_epoch: BTreeMap<Epoch, Vec<BackupTx>> = BTreeMap::new();
        let mut owner_of: BTreeMap<Epoch, NodeId> = BTreeMap::new();
        let mut keepers: BTreeMap<Epoch, BTreeSet<NodeId>> = BTreeMap::new();
        let mut past_gap = 0usize;
        // The first number of each epoch that no answer covers and the log lacks.
        let mut lacking: Vec<(Epoch, u64)> = Vec::new();
        let mut forced = false;
        let ends: Result<BTreeMap<Epoch, (u64, bool)>, _> = (epochs.iter())
            .filter_map(|e| Some(replica.log_tail_end(*e).transpose()?.map(|end| (*e, end))))
            .collect();
        let ends = match ends {
            Ok(ends) => ends,
            Err(error) => {
                self.stats.kept_install_unreadable += 1;
                tracing::error!(node = me, %error, "how far the log carries an epoch could not be read: the attempt ends");
                self.end_tail_fetch_attempt(now, replica, out);
                return false;
            }
        };
        // The changes above the proven end of an epoch, by their place.
        let mut past_end: BTreeMap<(Epoch, u64, u64), (&BackupTx, Vec<NodeId>)> = BTreeMap::new();
        for e in &epochs {
            let proven = ends.get(e).filter(|(_, whole)| *whole).map(|(end, _)| *end);
            let mut copies: Vec<(NodeId, BackupTx)> = Vec::new();
            let mut holes: BTreeSet<u64> = BTreeSet::new();
            // Another node has the change that a backup lost: what that one stored above it
            // counts again, as far as the rows follow one another. These copies were
            // compared by nobody before, so all of the epoch must be the same.
            let follow: Vec<Option<u64>> = (0..u.targets.len())
                .map(|ti| {
                    (u.targets[ti].tenure.1 == *e)
                        .then(|| Self::kept_follow(&u.targets, &u.answers, ti, replica))
                        .flatten()
                })
                .collect();
            let strict = follow.iter().any(Option::is_some);
            for (ti, t) in u.targets.iter().enumerate() {
                if !t.epochs().contains(e) {
                    continue;
                }
                if *e == t.tenure.1 {
                    owner_of.entry(*e).or_insert(t.tenure.0);
                }
                for ((i, node, ae), a) in &u.answers {
                    if *i != ti || ae != e {
                        continue;
                    }
                    if !a.txs.is_empty() {
                        keepers.entry(*e).or_default().insert(*node);
                    }
                    let end = follow[ti].unwrap_or(0);
                    let beyond = |t: &BackupTx| proven.is_some_and(|proven| t.first > proven);
                    let loose = a.loose.iter().filter(|t| t.last <= end || beyond(t));
                    for tx in a.txs.iter().chain(loose) {
                        // (Nobody was answered for it. If it was asked for again, that ran as
                        // another change, which this one must not take the place of.)
                        if proven.is_some_and(|end| tx.first > end) {
                            // (One that the log has is not left out: it was shipped ahead of
                            // one that was held back.)
                            let seqs = (tx.first, tx.last);
                            let logged = tx.records.is_empty()
                                || replica.log_has_row(*e, seqs).unwrap_or_else(|error| {
                                    tracing::error!(node = me, epoch = e, ?seqs, %error, "whether the log has a change could not be read");
                                    false
                                });
                            if !logged {
                                let place = (*e, tx.first, tx.last);
                                past_end
                                    .entry(place)
                                    .or_insert((tx, Vec::new()))
                                    .1
                                    .push(*node);
                            }
                            continue;
                        }
                        // ADR-59 part B (D2): a copy of a transaction a
                        // `DropHeld` of the log retired is a hole, as a member
                        // that applied the record serves it: its span, which a
                        // retired identity of another epoch (`TailOf`) does not
                        // show to the gap rule, is present.
                        let Some(tx) = self.kept_row(*e, tx, replica) else {
                            self.end_tail_fetch_attempt(now, replica, out);
                            return false;
                        };
                        if is_hole(&tx) {
                            holes.insert(tx.first);
                        }
                        copies.push((*node, tx.into_owned()));
                    }
                }
            }
            let same = |a: &BackupTx, b: &BackupTx| {
                same_place(a, b) && (!strict || a.same_change(b) || replica.row_in_log(*e, a.last))
            };
            let all = match merge_copies(copies, same, u.force) {
                Ok(merged) => {
                    forced |= merged.forced > 0;
                    self.stats.kept_forced += merged.forced;
                    merged.txs
                }
                Err(Diverged { first, sources }) => {
                    self.stats.kept_diverged += 1;
                    tracing::error!(
                        node = me,
                        ?sources,
                        epoch = e,
                        first,
                        "two sources kept different transactions at the same journal seq: the \
                         claim does not complete (operator: keep every node and its data \
                         folder, and report it)"
                    );
                    self.bk.kept_force_wanted = Some(u.targets[0].tenure.1);
                    self.end_tail_fetch_attempt(now, replica, out);
                    return false;
                }
            };
            // The rows past the log, from the lowest seq of the epoch the log
            // lacks, in order, up to the first seq no answer covers.
            let mut merged: Vec<BackupTx> = Vec::new();
            let mut next: Option<u64> = None;
            let mut gap = false;
            // The copies above the first seq that no answer covers.
            let mut above: Vec<(u64, u64)> = Vec::new();
            // Seq `s` is present for the gap rule when the log carries it (a
            // retired copy is a record-less span among the copies: it covers
            // its seqs there).
            let present = |s: u64| -> bool { replica.row_in_log(*e, s) };
            for tx in all {
                let first = tx.first;
                if gap {
                    above.push((first, tx.last));
                    continue;
                }
                if replica.row_in_log(*e, tx.last) {
                    let beside = !is_hole(&tx) && holes.contains(&first);
                    self.stats.kept_logged_beside_hole += u64::from(beside);
                    next = Some(tx.last + 1);
                    continue;
                }
                match next {
                    // The first row past the log starts where the log ends:
                    // under an abandon the member that held the prefix may be
                    // the one that is down, and a copy past that gap would
                    // make the marker name a hold the log does not reach.
                    None if first == 1
                        || present(first - 1)
                        || first - 1 <= carried_through(*e) => {}
                    None => {
                        gap = true;
                        // (Below the first copy: the lowest is not known.)
                        lacking.push((*e, first - 1));
                        above.push((first, tx.last));
                        continue;
                    }
                    Some(n) if first <= n => {
                        if first < n {
                            continue;
                        }
                    }
                    // (The log carries the union an earlier claim inherited
                    // through `carried_through` under the `TailOf` identity,
                    // which `row_in_log` does not show either: a seq between
                    // two copies that lies within it is covered, as a first
                    // row's predecessor is.)
                    Some(_)
                        if first > 0
                            && (present(first - 1) || first - 1 <= carried_through(*e)) => {}
                    Some(n) => {
                        gap = true;
                        lacking.push((*e, n));
                        above.push((first, tx.last));
                        continue;
                    }
                }
                next = Some(tx.last + 1);
                merged.push(tx);
            }
            // The group's tail, fetched before, may have stored them here: the claim
            // carries it, as nothing of this union takes its place.
            let carried = merged.is_empty()
                && above.last().is_some_and(|(_, last)| {
                    (self.bk.fetched.iter()).any(|f| f.epoch == *e && f.through >= *last)
                })
                && replica.backup_tail(*e).is_some_and(|stored| {
                    above
                        .iter()
                        .all(|(a, b)| stored.iter().any(|t| t.first <= *a && *b <= t.last))
                });
            if carried {
                lacking.retain(|(epoch, _)| epoch != e);
            } else {
                past_gap += above.len();
            }
            merged_by_epoch.insert(*e, merged);
        }
        let mut beyond = BeyondEnds::default();
        for ((e, first, last), (tx, mut nodes)) in past_end {
            nodes.sort_unstable();
            nodes.dedup();
            let left_out = LeftOut {
                nodes,
                paths: replica.paths_of_records(&tx.records),
            };
            beyond.past_proven += 1;
            beyond.left_out.insert((e, first, last), left_out);
        }
        // (Above an end without a proof a change may have been answered for: it is carried.)
        for (e, (end, _)) in ends.iter().filter(|(_, (_, whole))| !whole) {
            let rows = merged_by_epoch.get(e).into_iter().flatten();
            let above = rows.filter(|t| t.first > *end && !t.records.is_empty());
            beyond.past_unproven += above.count() as u64;
        }
        // The source of a stream with rows owns its epoch's tail (a hold
        // handed to a transferee journaled under the epoch above the
        // tenure's, as the transferee's stream, never the tenure's holder's:
        // the next claimant asks the members for the rows of the node that the
        // lease names); and the claim lands above every epoch a hold journaled
        // under.
        let mut floor = 0;
        for a in u.answers.values() {
            for (e, s) in &a.sealed {
                floor = floor.max(*e);
                if *e != u.targets[0].tenure.1 {
                    let o = owner_of.entry(*e).or_insert(*s);
                    *o = (*o).min(*s);
                }
            }
        }
        // The rows below are judged against the log (`row_in_log`), which
        // knows only the epoch it was last applied to. Once the tail to head
        // has brought in a segment of the epoch this claim would write (or a
        // higher one), another claimant has won the lease since this attempt
        // read it: the tenure's rows read as missing from a log that has
        // moved on, whatever they are, and this claim's CAS can only fail on
        // the lease it read. The attempt ends; the next one reads the new
        // lease. (Not for the carrier re-adopting its own lease, which lands
        // at the epoch it held.)
        let lands = u.prev.epoch.max(floor) + 1;
        if past_gap > 0
            && !u.partial
            && !u.force
            && !u.targets[0].own
            && replica.applied_epoch() >= lands
        {
            self.stats.kept_overtaken += 1;
            tracing::info!(
                node = me,
                prev_epoch = u.prev.epoch,
                lands,
                log_epoch = replica.applied_epoch(),
                rows = past_gap,
                "the log is at the epoch this claim would write: another claimant won the lease \
                 while the kept rows were collected, the attempt ends"
            );
            self.end_tail_fetch_attempt(now, replica, out);
            return false;
        }
        // Rows past a seq that no answer covers were kept by a group that had
        // acknowledged all below them: somebody may have been answered for them.
        // The claim does not go on without them, unless the operator gave rows
        // up. Nothing is written; the next attempt asks again.
        if past_gap > 0 && !u.partial && !u.force {
            self.stats.kept_gap_waits += 1;
            let keepers: BTreeSet<NodeId> = (u.answers.iter())
                .filter(|(_, a)| !a.txs.is_empty())
                .map(|((_, n, _), _)| *n)
                .collect();
            let mut told = false;
            if let Some(w) = self.bk.group_wait.as_mut() {
                told = w.gap.as_ref().is_some_and(|g| g.lacking == lacking);
                let keepers = keepers.iter().copied().collect();
                w.note_gap(me, &u.prev, lacking.clone(), keepers);
            }
            // (Once for each gap; the wait itself is logged as every other one.)
            if !told {
                tracing::error!(
                    node = me,
                    prev_epoch = u.prev.epoch,
                    missing = ?lacking,
                    rows = past_gap,
                    ?keepers,
                    "changes follow one (epoch, number) that no answer has and the log lacks: the \
                     claim waits for a node that has it"
                );
            }
            self.end_tail_fetch_attempt(now, replica, out);
            return false;
        }
        // Write each epoch's tail before any role or seal: the store's own
        // append decides, in its transaction, whether the hold reaches the
        // union's tip (`backup_adopt`: the merge there, not a copy
        // of it here), and writes nothing on a gap, so the attempt ends and
        // retries. (A two-epoch union's lower epoch may already be written
        // when the upper one ends the attempt: no role, no seal, idempotent on
        // the retry, and trimmed by the next higher-epoch segment.) The fillers
        // are the record-less spans over the seqs the log carries between the
        // copies (the merge skipped them).
        for (e, merged) in merged_by_epoch.iter_mut().filter(|(_, m)| !m.is_empty()) {
            let Some(stored) = replica.backup_tail(*e) else {
                self.stats.kept_install_unreadable += 1;
                tracing::error!(
                    node = me,
                    epoch = e,
                    "the kept union's stored tail could not be read: the attempt ends"
                );
                self.end_tail_fetch_attempt(now, replica, out);
                return false;
            };
            let (mut filled, cut) = fill_log_carried(&stored, merged, |s| {
                replica.row_in_log(*e, s) || s <= carried_through(*e)
            });
            // A seq the log does not carry between two copies, with the
            // sources that held it given up (`--force`, an abandon): the union
            // is cut there, as at any other gap past which nothing is carried
            // (the plain case leaves it to the store, which refuses it: the
            // attempt ends below).
            if let Some(c) = cut.filter(|_| u.partial || u.force) {
                let before = merged.len();
                merged.retain(|t| t.last < c);
                filled.retain(|t| t.last < c);
                past_gap += before - merged.len();
                tracing::warn!(
                    node = me,
                    epoch = e,
                    seq = c,
                    "a seq no source covers and the log does not carry: the kept union is cut there"
                );
                if merged.is_empty() {
                    continue;
                }
            }
            match replica.backup_adopt(*e, &filled) {
                Some(TailAppend::Held) => {}
                Some(TailAppend::Gap { acked }) => {
                    self.stats.kept_install_gaps += 1;
                    // The plain claim retries on every attempt and ends each
                    // time here: the operator's lever is the forced abandon.
                    self.bk.kept_force_wanted = Some(u.targets[0].tenure.1);
                    tracing::error!(
                        node = me,
                        epoch = e,
                        hold = acked,
                        tip = merged.last().map_or(0, |t| t.last),
                        "the kept union would be stored with a gap the log does not carry: the \
                         attempt ends"
                    );
                    self.end_tail_fetch_attempt(now, replica, out);
                    return false;
                }
                // (Logged where the replica sees it.)
                None => {
                    self.end_acquire_attempt(now, replica, out);
                    return false;
                }
            }
        }
        self.bk.kept_floor = floor;
        self.bk.gate_tails_from = u.targets.iter().map(|t| t.tenure.1).min().unwrap_or(0);
        if past_gap > 0 {
            self.stats.kept_past_gap += past_gap as u64;
            tracing::warn!(
                node = me,
                rows = past_gap,
                "kept rows lie past a seq no source covers: not carried"
            );
        }
        let proves = u.proves_end() && self.bk.abandoned_claim.is_none();
        let prev = u.prev;
        // One entry per epoch with rows; with none anywhere nothing is
        // installed (the claim goes on as one with no tail to carry: its
        // marker says so, as before the ADR).
        merged_by_epoch.retain(|_, m| !m.is_empty());
        let mut fetched: Vec<FetchedTail> = Vec::new();
        for (e, merged) in &merged_by_epoch {
            let holder = owner_of.get(e).copied().unwrap_or(prev.holder);
            let role = BackupRole {
                holder,
                epoch: *e,
                config_version: prev.config_version,
            };
            if let Err(error) = replica.set_backup_role(role) {
                tracing::error!(node = me, %error, "the kept tail's role could not be persisted: the claim ends");
                self.end_acquire_attempt(now, replica, out);
                return false;
            }
            if !merged.is_empty() {
                if !replica.backup_seal(*e) {
                    self.end_acquire_attempt(now, replica, out);
                    return false;
                }
                self.bk.sealed = self.bk.sealed.max(*e);
            }
            self.bk.role = Some(role);
            self.adopt_hold(*e, replica);
            // Tripwire: the append above committed only on a hold that reached
            // the tip; the store's count after it agrees or it is a bug
            // (counted, fails the sim).
            let tip = merged.last().map_or(0, |t| t.last);
            if self.bk.acked < tip && replica.backup_acked(*e).is_some() {
                self.stats.kept_install_gaps += 1;
                tracing::error!(
                    node = me,
                    epoch = e,
                    hold = self.bk.acked,
                    tip,
                    "the stored kept union is held below its tip after the append"
                );
                debug_assert!(false, "the stored kept union is held below its tip");
            }
            // The union is held by every node that kept a row of it, and by
            // this one from here on; a later claimant asks them all.
            let mut members: Vec<NodeId> = keepers
                .get(e)
                .map(|s| s.iter().copied().collect())
                .unwrap_or_default();
            members.push(me);
            members.sort_unstable();
            members.dedup();
            fetched.push(FetchedTail {
                epoch: *e,
                config_version: prev.config_version,
                members,
                // The end of the merged prefix: the rows the log already
                // carries make the tail contiguous across them, which the
                // store's own count of it (from the oldest row held) is not.
                through: merged.last().map_or(0, |t| t.last),
                kept_owner: Some(holder),
            });
            self.stats.kept_rows_carried += merged.len() as u64;
        }
        if !fetched.is_empty() {
            self.bk.held.clear();
            // An inherited tail of an epoch the union does not cover (a T3
            // non-kept tail below the tenure's epochs) is re-shipped with it.
            let mut all = fetched;
            for old in std::mem::take(&mut self.bk.fetched) {
                if !all.iter().any(|f| f.epoch == old.epoch) {
                    all.push(old);
                }
            }
            all.sort_by_key(|f| f.epoch);
            self.bk.fetched = all;
            self.stats.tail_fetches += 1;
            if prev.inherited_tail.is_some() {
                self.stats.inherited_tail_fetches += 1;
            }
        }
        self.stats.kept_fetches_completed += 1;
        // A row given up under an operator override is an abandon, whether a
        // source stayed silent (`partial`), a divergence was overridden
        // (`forced`) or the union was cut at a seq nothing covers while every
        // source answered (`--force` with `past_gap`): without the record the
        // keepers read the copies past the cut as never committed and drop
        // them, instead of queueing them to replay by rid.
        let gave_up = u.partial || forced || (u.force && past_gap > 0);
        let epoch = u.targets[0].tenure.1;
        let end = self.bk.fetched.iter().find(|f| f.epoch == epoch);
        let end = end.map_or(0, |f| f.through);
        self.bk.whole = proves.then_some((prev.renewal_key(), epoch, end));
        self.bk.beyond_ends = Some((prev.renewal_key(), beyond));
        if gave_up {
            let e = u.targets[0].tenure.1;
            self.stats.kept_abandoned += 1;
            self.stats.groups_abandoned += 1;
            self.bk.abandoned_claim = Some(e);
            // What the claim carries of the abandoned epoch: a copy at or
            // below it retires on carry, the ones past it replay by rid.
            self.bk.abandoned_through = self
                .bk
                .fetched
                .iter()
                .find(|f| f.epoch == e)
                .map_or(0, |f| f.through);
            tracing::warn!(
                node = me,
                epoch = e,
                "the operator abandoned the sources of a kept fetch that had not answered: \
                 the claim carries what answered"
            );
        }
        self.bk.abandon = None;
        self.bk.group_wait = None;
        self.bk.kept_ready = Some(prev.renewal_key());
        true
    }
}

/// The end of `epoch` that the log proves: no claim waits for what lies above. (Unreadable: as if
/// there were none, so the claim waits.)
fn proven_end(epoch: Epoch, replica: &dyn Replica) -> u64 {
    match replica.log_tail_end(epoch) {
        Ok(Some((end, true))) => end,
        Ok(_) => u64::MAX,
        Err(error) => {
            tracing::error!(epoch, %error, "how far the log carries an epoch could not be read");
            u64::MAX
        }
    }
}

/// The record-less spans that make `merged` contiguous with itself and with
/// the epoch's already stored tail `stored`, over the seqs `carried` says the
/// log has (the merge skipped those copies). The seqs a stored span already
/// holds are left to it (a span with rows is never widened over). A run with a
/// seq that is neither carried nor stored is left as a gap, which the store's
/// append then refuses (`TailAppend::Gap`); the second value is the lowest such
/// seq (what a forced or abandoned claim cuts the union at).
pub(super) fn fill_log_carried(
    stored: &[BackupTx],
    merged: &[BackupTx],
    carried: impl Fn(u64) -> bool,
) -> (Vec<BackupTx>, Option<u64>) {
    let in_stored = |s: u64| stored.iter().any(|t| t.first <= s && s <= t.last);
    let mut out: Vec<BackupTx> = Vec::with_capacity(merged.len());
    let mut out_last: Option<u64> = None;
    let mut cut: Option<u64> = None;
    for tx in merged {
        // A copy a span written just before it covers (a hole the merge
        // widened over the copies it spans) is a late copy of rows gone: the
        // store does not keep it either.
        if out_last.is_some_and(|l| tx.last <= l) {
            continue;
        }
        // What already holds the seqs below this copy: the copies written
        // before it, or (the first) the stored tail's highest span below it.
        let below = out_last.or_else(|| {
            stored
                .iter()
                .map(|t| t.last)
                .filter(|l| *l < tx.first)
                .max()
        });
        if let Some(p) = below {
            let mut s = p + 1;
            while s < tx.first {
                if in_stored(s) {
                    s += 1;
                    continue;
                }
                let from = s;
                while s < tx.first && !in_stored(s) && carried(s) {
                    s += 1;
                }
                if from < s {
                    out.push(BackupTx {
                        first: from,
                        last: s - 1,
                        records: Vec::new(),
                        origin: (0, 0),
                    });
                }
                if s < tx.first && !in_stored(s) {
                    // Neither carried nor stored: a gap the log does not have.
                    cut = Some(cut.map_or(s, |c| c.min(s)));
                    break;
                }
            }
        }
        out.push(tx.clone());
        out_last = Some(tx.last);
    }
    (out, cut)
}
