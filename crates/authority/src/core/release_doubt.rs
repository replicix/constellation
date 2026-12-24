//! A release in doubt whose lease re-read failed too stays fenced until a
//! read of the lease resolves it.
//!
//! A release CAS that fails without an answer may have landed (56085d00), so
//! the node re-reads the lease: landed completes the release, ours keeps the
//! lease, another holder's deposes. When that re-read fails as well the node
//! used to give the lease up at once, which left the object naming it,
//! unreleased, with nobody holding it: a continuation epoch that formed in
//! the cut carried a lease no node claimed, and the peers' settles found no
//! sequencer. It now does not give up. It keeps everything a release in
//! flight holds (`releasing`, the claim view, no grant renewed, no hold
//! adopted) and keeps looking, until the first conclusive read:
//!
//! - its own re-read, issued again on a backoff
//!   ([`crate::deadlines::release_reread_retry_ms`]);
//! - a reachable peer's, asked for with [`PeerMsg::LeaseProbe`]. The peer
//!   issues a new `LeaseGet` after the probe arrived.
//!
//! A peer's read ends the wait only when it shows the node's own release
//! landed, or another holder (or nothing): both are final, no late request of
//! this node's can undo them (a landed release is landed; the tag a deposing
//! read shows differs from the one the failed PUT carries). A peer's read that
//! shows the lease standing decides nothing. It says nothing about this node's
//! path to S3, and the failed PUT may still be in flight on it: it would still
//! match the held tag and release the lease under a node that went on as its
//! holder (or adopted an epoch hold on it). The node therefore stays fenced
//! (`releasing`, no admits, no hold adopted) until a CAS of its own lands or
//! the wait ends. The peer's answer informs only the waiting: forwards are
//! answered `Held` (a peer's settle with an outwait of 0, ADR-85) and the
//! node keeps looking.
//!
//! The node's own re-read never lifts the fence by itself, the first one
//! included: it may have been served before the failed PUT committed, and
//! that PUT may still be on its way (a request orphaned in flight can land
//! seconds after a later request of the same node was served). Seeing the
//! lease standing, a release in doubt renews it with a CAS on the tag the read
//! returned (`Phase::ReleaseRenew`), entering the wait first. That write
//! changes the object's version, so the failed PUT can never apply after it,
//! and the fence is lifted only when it lands: only the node's own CAS lifts
//! the fence. Where the node may not wait (a shutdown, an epoch hold, no
//! honour left) it gives the lease up instead of keeping it. First it sends the
//! release again, over the lease read: that changes the object's version just
//! as well as a renewal would. Whichever of the two lands, the lease is
//! released; and no later tenure or renewal has the body the first one names
//! (`Lease::renewal_key`). A shutdown does so only where S3 answered, with a
//! conflict, and not in an epoch: the process waits for the end of this.
//!
//! A release that failed with a conflict is no less in doubt. The store's
//! client sends a request again after a server error, and the conflict answers
//! the last one: an earlier one may still land, once the
//! waiter that changed the tag has withdrawn. Only a lease read with another
//! renewal, or another `config_version`, rules that out
//! (`same_but_for_names`), and keeps the lease on the read alone. A renewal that
//! conflicts reads again, one that gets no answer leaves the wait as it was.
//! In a continuation epoch no renewal may go out; there the node sends the
//! release again, over the object it read, if that is the held one but for
//! the nodes it names. That changes the version just as well, and once it lands
//! the release is over.
//!
//! The decision table is the re-read's ([`Core::resolve_release_doubt`]).
//!
//! The wait is bounded by the held lease's honour end: past it the old
//! give-up runs unchanged ([`Core::give_up_release_in_doubt`]), also when a
//! read arrives late, after that end. A shutdown flush gives up at once, queued
//! before the wait or after it, as does a release that runs under an epoch
//! hold. Forwards are answered `Held` meanwhile (`holder.rs`), never executed;
//! a peer's settle's `Held` holds its deadline while the term lasts (ADR-85).

use super::jobs::JobKind;
use super::lease::same_but_for_names;
use super::{Core, S3For, Timer};
use crate::action::{Action, S3Op};
use crate::event::{PeerMsg, ProbedLease, S3Result};
use crate::ids::{Epoch, HonourMs, NodeId, Now, OpId, TimerId, WaitMs};
use crate::replica::Replica;
use constellation_types::Code;
use replicix_objcas::{Lease, LeaseTag};
use std::collections::BTreeMap;

/// How often a release is sent again: each conflict takes a write of another
/// node, and past this the lease is given up.
const RELEASE_AGAIN_MAX: u32 = 3;

/// `cur` is `held` but for the nodes it names as waiting: a node registered or
/// withdrew, and nothing else happened to the lease.
fn only_names_differ(cur: &Lease, held: &Lease) -> bool {
    let mut cur = cur.clone();
    cur.wanted_by.clone_from(&held.wanted_by);
    cur == *held
}

/// The state of a release in doubt that is waiting for a read to resolve it
/// (`Core::release_unresolved`). The job stays in `Phase::ReleaseReread {
/// in_doubt: true }`: its `op` is the node's own outstanding re-read, if any.
#[derive(Debug)]
pub(crate) struct ReleaseUnresolved {
    /// The lease the release CAS replaced: epoch, `expires_unix_ms` and
    /// `holder_expires_ms`. A peer read shows it kept when it carries these.
    mine: (Epoch, i64, i64),
    /// When the wait began.
    since: WaitMs,
    /// Looks made so far (the backoff's exponent).
    tries: u32,
    timer: Option<TimerId>,
    /// Outstanding probes: the peer and the honour time the probe was sent.
    probes: BTreeMap<OpId, (NodeId, HonourMs)>,
}

/// A read of the lease object offered to the decision table.
#[derive(Debug)]
pub(crate) enum DoubtRead {
    /// This node's own re-read, with the tag it returned. `in_doubt`: the
    /// release CAS it follows got no answer (`false`: a conflict).
    Own {
        object: Option<(Lease, LeaseTag)>,
        in_doubt: bool,
    },
    /// A peer's read.
    Peer { object: Option<Lease> },
}

/// What the table decided.
enum Decision {
    Landed,
    KeptOwn(Box<Lease>, LeaseTag),
    Deposed(NodeId, Epoch),
    Inconclusive,
}

impl Core {
    /// Whether a release in doubt is waiting for a read (fenced,
    /// `release_unresolved`). Read-only: the simulation's reachability
    /// history notes it (ADR-58's in-doubt amendment); no behaviour hangs on
    /// it.
    #[must_use]
    pub fn release_in_doubt(&self) -> bool {
        self.release_unresolved.is_some()
    }

    /// Why this node takes no write: a release in doubt, or an epoch that nobody holds
    /// (`status.epoch.writes_stopped`).
    pub(crate) fn writes_stopped(&self) -> Option<&'static str> {
        if self.release_in_doubt() {
            Some("release in doubt, waiting for S3")
        } else if self.epoch.active && self.epoch_carried_given_up() {
            // (After a restart only the release record tells it from another
            // cause of an owed move.)
            if self.pr.released == self.pr.given_up {
                Some("this node gave its lease up with the release in doubt, so nobody holds the continuation epoch: writes start again once S3 is back")
            } else {
                Some("nobody holds the continuation epoch, which carries this node's lease: writes start again once S3 is back")
            }
        } else if self.epoch_close_waits().is_some_and(|w| w.hold_ended_here) {
            Some("this node let the continuation epoch's hold go and stopped before it closed the epoch, so no node holds it and none can take writes; this may not end by itself: keep every node and its data folder, confirmed changes may be on one of them only")
        } else {
            None
        }
    }

    /// The job tail every exit of the release re-read shares: the release is
    /// over (landed, kept, deposed or given up), the job ends.
    pub(super) fn release_job_tail(
        &mut self,
        now: Now,
        kind: JobKind,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        self.lease.releasing = false;
        self.epoch_hold_after_kept_release(now, replica, out);
        match kind {
            JobKind::Round => self.finish_round(now, None, replica, out),
            _ => self.finish_flush_job(now, false, replica, out),
        }
    }

    /// The `LeaseGet` result of `Phase::ReleaseReread`, the node's own.
    pub(super) fn on_release_reread(
        &mut self,
        now: Now,
        kind: JobKind,
        in_doubt: bool,
        result: Result<Option<(Lease, LeaseTag)>, crate::event::S3Failure>,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some((mine, _)) = self.lease.held.clone() else {
            self.end_release_unresolved(out);
            self.lease.releasing = false;
            self.lease_gone_mid_job(now, kind, replica, out);
            return;
        };
        match result {
            Ok(object) => self.resolve_release_doubt(
                now,
                kind,
                DoubtRead::Own { object, in_doubt },
                replica,
                out,
            ),
            // Waiting already: the timer looks again, nothing gives up here.
            Err(e) if self.release_unresolved.is_some() => {
                tracing::debug!(
                    node = self.cfg.node_id,
                    error = %e.0,
                    "lease re-read failed while a release in doubt is unresolved"
                );
                self.set_release_reread_phase(None);
            }
            Err(e) => {
                if self.may_wait_unresolved(now) {
                    tracing::warn!(
                        node = self.cfg.node_id,
                        error = %e.0,
                        "lease re-read failed after a release in doubt; staying fenced until a read resolves it"
                    );
                    self.enter_release_unresolved(now, &mine, out);
                    return;
                }
                tracing::warn!(
                    node = self.cfg.node_id,
                    error = %e.0,
                    "lease re-read failed after a release in doubt; giving the lease up"
                );
                self.give_up_release_in_doubt(now, &mine, replica, out);
                self.release_job_tail(now, kind, replica, out);
            }
        }
    }

    /// Whether a release in doubt whose re-read failed may wait for a read:
    /// not a shutdown, in the slot or queued behind it (the process ends; the
    /// record on disk keeps a restart conservative), not under an epoch hold,
    /// and with honour left on the held lease.
    fn may_wait_unresolved(&self, now: Now) -> bool {
        !self.job_is_stop_flush()
            && !self.stop_flush_queued()
            && !self.lease.epoch_held()
            && self
                .lease
                .honour_left_ms(now, &self.cfg)
                .is_some_and(|left| left > self.cfg.expiry_margin_ms as i64)
    }

    fn enter_release_unresolved(&mut self, now: Now, mine: &Lease, out: &mut Vec<Action>) {
        self.stats.release_unresolved += 1;
        // The job holds no own read now; `lease.held`, `releasing`, the
        // parks, delegations and the inbox are not touched.
        self.set_release_reread_phase(None);
        self.release_unresolved = Some(ReleaseUnresolved {
            mine: (mine.epoch, mine.expires_unix_ms, mine.holder_expires_ms),
            since: now.wait,
            tries: 0,
            timer: None,
            probes: BTreeMap::new(),
        });
        self.send_release_probes(now, out);
        self.arm_release_reread(now, out);
    }

    /// Drop the unresolved state: its timer, and its probes (a late reply
    /// is then ignored).
    pub(super) fn end_release_unresolved(&mut self, out: &mut Vec<Action>) {
        let Some(st) = self.release_unresolved.take() else {
            return;
        };
        if let Some(id) = st.timer {
            self.cancel_timer(id, out);
        }
    }

    fn arm_release_reread(&mut self, now: Now, out: &mut Vec<Action>) {
        let Some(st) = self.release_unresolved.as_ref() else {
            return;
        };
        let mut delay = crate::deadlines::release_reread_retry_ms(&self.cfg, st.tries);
        // Fire no later than the bound the wait ends at.
        if let Some(left) = self.lease.honour_left_ms(now, &self.cfg) {
            let to_bound = (left - self.cfg.expiry_margin_ms as i64).max(1) as u64;
            delay = delay.min(to_bound);
        }
        let id = self.set_timer_wait(now.wait.plus(delay), Timer::ReleaseReread, out);
        if let Some(st) = self.release_unresolved.as_mut() {
            st.timer = Some(id);
        }
    }

    /// Ask every reachable roster peer that has no probe outstanding to read
    /// the lease. A probe unanswered for a forward timeout is dead (as in
    /// `settle_probe`) and asked again.
    fn send_release_probes(&mut self, now: Now, out: &mut Vec<Action>) {
        let timeout = self.cfg.forward_timeout_ms as i64;
        let me = self.cfg.node_id;
        let Some(st) = self.release_unresolved.as_mut() else {
            return;
        };
        st.probes
            .retain(|_, (_, sent)| now.honour.since(*sent) < timeout);
        let asked: Vec<NodeId> = st.probes.values().map(|(n, _)| *n).collect();
        let peers: Vec<NodeId> = self.roster.links().keys().copied().collect();
        for node in peers {
            if node == me || asked.contains(&node) || !self.reaches(now, node) {
                continue;
            }
            let req = self.op_id();
            if let Some(st) = self.release_unresolved.as_mut() {
                st.probes.insert(req, (node, now.honour));
            }
            out.push(Action::Send {
                to: node,
                msg: PeerMsg::LeaseProbe { req },
            });
        }
    }

    /// A shutdown arrived while the release waited: give the lease up at
    /// once, as a shutdown flush does when its own re-read fails.
    pub(super) fn give_up_unresolved_release(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(kind) = self.job.as_ref().map(|j| j.kind()) else {
            self.end_release_unresolved(out);
            return;
        };
        self.end_release_unresolved(out);
        self.stats.release_unresolved_gave_up += 1;
        match self.lease.held.clone() {
            Some((mine, _)) => {
                self.give_up_release_in_doubt(now, &mine, replica, out);
                self.release_job_tail(now, kind, replica, out);
            }
            None => {
                self.lease.releasing = false;
                self.lease_gone_mid_job(now, kind, replica, out);
            }
        }
    }

    /// `Timer::ReleaseReread`.
    pub(crate) fn on_release_reread_timer(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(st) = self.release_unresolved.as_mut() else {
            return;
        };
        st.timer = None;
        let Some(kind) = self.job.as_ref().map(|j| j.kind()) else {
            self.end_release_unresolved(out);
            return;
        };
        let Some((mine, _)) = self.lease.held.clone() else {
            // Deposed (or the lease dropped) while it waited.
            self.end_release_unresolved(out);
            self.lease.releasing = false;
            self.lease_gone_mid_job(now, kind, replica, out);
            return;
        };
        let honour_left = self.lease.honour_left_ms(now, &self.cfg);
        if honour_left.is_none_or(|left| left <= self.cfg.expiry_margin_ms as i64) {
            // Nothing resolved it by the lease's honour end: the old give-up.
            tracing::warn!(
                node = self.cfg.node_id,
                waited_ms = self.release_unresolved.as_ref().map(|st| now.wait.since(st.since)),
                "no read resolved a release in doubt before the lease's honour ended; giving the lease up"
            );
            self.end_release_unresolved(out);
            self.stats.release_unresolved_gave_up += 1;
            self.give_up_release_in_doubt(now, &mine, replica, out);
            self.release_job_tail(now, kind, replica, out);
            return;
        }
        if self.job_has_no_op() {
            let op = self.issue_s3(S3Op::LeaseGet, S3For::Job, out);
            self.set_release_reread_phase(Some(op));
        }
        self.send_release_probes(now, out);
        if let Some(st) = self.release_unresolved.as_mut() {
            st.tries = st.tries.saturating_add(1);
        }
        self.arm_release_reread(now, out);
    }

    /// A `LeaseProbeReply` from `from`.
    pub(crate) fn on_lease_probe_reply(
        &mut self,
        now: Now,
        from: NodeId,
        req: OpId,
        read: ProbedLease,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(st) = self.release_unresolved.as_mut() else {
            return;
        };
        match st.probes.get(&req) {
            Some((node, _)) if *node == from => {}
            _ => return,
        }
        if st.probes.remove(&req).is_none() {
            return;
        }
        let object = match read {
            ProbedLease::Failed => return,
            ProbedLease::Absent => None,
            ProbedLease::Object(lease) => Some(lease),
        };
        let Some(kind) = self.job.as_ref().map(|j| j.kind()) else {
            self.end_release_unresolved(out);
            return;
        };
        self.resolve_release_doubt(now, kind, DoubtRead::Peer { object }, replica, out);
    }

    /// A probe that could not be sent (or whose answer never came): the next
    /// look asks that peer again.
    pub(crate) fn on_release_probe_failed(&mut self, req: OpId) -> bool {
        self.release_unresolved
            .as_mut()
            .is_some_and(|st| st.probes.remove(&req).is_some())
    }

    /// The decision table for a read of the lease while a release is in
    /// doubt: the node's own re-read (first or retried) and a peer's.
    ///
    /// | read | decision |
    /// |---|---|
    /// | this node, the held epoch, released | the release landed |
    /// | this node, the held epoch, standing, own read | a renewal CAS; kept when it lands ([`Core::on_release_renew`]) |
    /// | the same in a continuation epoch, the held body but for its names | released again; over when that lands |
    /// | the same in a continuation epoch, any other body | still fenced, until the next look |
    /// | the same after a conflict, no wait began, not the body released | kept (`renewed`) |
    /// | the same, no wait began and none allowed, the held body but for its names | released again; in a shutdown only after a conflict outside an epoch |
    /// | the same, a peer's read | inconclusive: still fenced (`release_unresolved_kept_by_peer`) |
    /// | this node, an older epoch, a peer's read | inconclusive |
    /// | another holder, a later epoch, or no object | deposed |
    pub(crate) fn resolve_release_doubt(
        &mut self,
        now: Now,
        kind: JobKind,
        read: DoubtRead,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some((mine, _)) = self.lease.held.clone() else {
            self.end_release_unresolved(out);
            self.lease.releasing = false;
            self.lease_gone_mid_job(now, kind, replica, out);
            return;
        };
        let me = self.cfg.node_id;
        let waited_ms = self
            .release_unresolved
            .as_ref()
            .map(|st| now.wait.since(st.since));
        let held_key = self
            .release_unresolved
            .as_ref()
            .map(|st| st.mine)
            .unwrap_or((mine.epoch, mine.expires_unix_ms, mine.holder_expires_ms));
        let unanswered = matches!(&read, DoubtRead::Own { in_doubt: true, .. });
        let read_in_doubt = match &read {
            DoubtRead::Own {
                object: Some((cur, _)),
                in_doubt,
            } => *in_doubt || same_but_for_names(cur, &mine),
            _ => false,
        };
        let decision = match read {
            DoubtRead::Own {
                object: Some((cur, _)),
                ..
            } if cur.holder == me && cur.epoch == mine.epoch && cur.released => Decision::Landed,
            DoubtRead::Own {
                object: Some((cur, tag)),
                ..
            } if cur.holder == me && cur.epoch == mine.epoch => {
                Decision::KeptOwn(Box::new(cur), tag)
            }
            DoubtRead::Own {
                object: Some((cur, _)),
                ..
            } => Decision::Deposed(cur.holder, cur.epoch),
            DoubtRead::Own { object: None, .. } => Decision::Deposed(0, 0),
            DoubtRead::Peer {
                object: Some(cur), ..
            } if cur.holder == me && cur.epoch == mine.epoch && cur.released => Decision::Landed,
            // Standing, as a peer sees it: it says nothing of the failed PUT
            // on this node's own path. Never lifts the fence.
            DoubtRead::Peer { object: Some(cur) }
                if cur.holder == me && cur.epoch == mine.epoch =>
            {
                if (cur.epoch, cur.expires_unix_ms, cur.holder_expires_ms) == held_key {
                    self.stats.release_unresolved_kept_by_peer += 1;
                } else {
                    self.stats.release_unresolved_inconclusive += 1;
                }
                Decision::Inconclusive
            }
            // An older read proves nothing (`root_probe::judge`).
            DoubtRead::Peer {
                object: Some(cur), ..
            } if cur.holder == me && cur.epoch < mine.epoch => {
                self.stats.release_unresolved_inconclusive += 1;
                Decision::Inconclusive
            }
            DoubtRead::Peer {
                object: Some(cur), ..
            } => Decision::Deposed(cur.holder, cur.epoch),
            DoubtRead::Peer { object: None, .. } => Decision::Deposed(0, 0),
        };
        if matches!(decision, Decision::Inconclusive) {
            return;
        }
        // The node's own re-read of a release in doubt that shows the lease
        // standing never lifts the fence on the read: it goes through the
        // renewal CAS, whether or not the wait began. Enter the wait first
        // (the renewal's outcomes need its timer), or give up where the node
        // may not wait.
        let own_in_doubt_kept =
            matches!((&decision, &read_in_doubt), (Decision::KeptOwn(..), true));
        if own_in_doubt_kept && self.release_unresolved.is_none() {
            if !self.may_wait_unresolved(now) {
                if let Decision::KeptOwn(cur, tag) = &decision {
                    if self.may_release_again(unanswered) && only_names_differ(cur, &mine) {
                        self.release_in_doubt_again(now, cur, tag.clone(), out);
                        return;
                    }
                }
                tracing::warn!(
                    node = self.cfg.node_id,
                    "a re-read showed the lease standing after a release in doubt, and the node may not wait for a renewal; giving the lease up"
                );
                self.stats.release_unresolved_gave_up += 1;
                self.give_up_release_in_doubt(now, &mine, replica, out);
                self.release_job_tail(now, kind, replica, out);
                return;
            }
            self.enter_release_unresolved(now, &mine, out);
        }
        // Conclusive: whatever follows acts on a node that is no longer
        // waiting.
        let was_waiting = self.release_unresolved.is_some();
        // A read handled after the held lease's honour end proves nothing
        // that is still usable: the wait's own give-up, as the timer's.
        let honour_over = self
            .lease
            .honour_left_ms(now, &self.cfg)
            .is_none_or(|left| left <= self.cfg.expiry_margin_ms as i64);
        if was_waiting && honour_over && matches!(decision, Decision::KeptOwn(..)) {
            tracing::warn!(
                node = self.cfg.node_id,
                ?waited_ms,
                "a re-read showed the lease standing only after its honour ended; giving the lease up"
            );
            self.end_release_unresolved(out);
            self.stats.release_unresolved_gave_up += 1;
            self.give_up_release_in_doubt(now, &mine, replica, out);
            self.release_job_tail(now, kind, replica, out);
            return;
        }
        // The failed release PUT may still be in flight on this node's own
        // path and would match the tag this read returned: a read that saw
        // the lease standing does not end it. Only a CAS of this node's own
        // that lands does (its new version kills the late PUT): the fence
        // stays up until it does.
        if was_waiting {
            if let Decision::KeptOwn(cur, tag) = decision {
                if !self.epoch.open {
                    self.renew_in_doubt(now, *cur, tag, out);
                } else if only_names_differ(&cur, &mine) {
                    self.release_in_doubt_again(now, &cur, tag, out);
                } else {
                    // Another change landed (of this node's own, or another
                    // node's leave): the timer looks again.
                    self.set_release_reread_phase(None);
                }
                return;
            }
        }
        self.end_release_unresolved(out);
        match decision {
            Decision::Landed => {
                self.release_landed(now, kind, replica, out);
                return;
            }
            Decision::KeptOwn(cur, tag) => self.lease.renewed(now, *cur, tag),
            Decision::Deposed(holder, epoch) => {
                self.deposed(now, holder, epoch, mine.epoch, replica, out)
            }
            Decision::Inconclusive => return,
        }
        self.release_job_tail(now, kind, replica, out);
    }

    /// For a node that may not wait for a renewal ([`Core::may_wait_unresolved`]):
    /// it holds an epoch, or its lease is within its expiry margin or past its
    /// end, or has no known end. While a shutdown waits for the release's end, only
    /// if S3 answered the last one, and with no epoch open. Another node that
    /// registers in the lease just then is common there, as it may wait for this very
    /// release: given up, the lease would have to run out before anyone holds it, and
    /// a node that unmounts at the same time could not hand its delegation back.
    fn may_release_again(&self, unanswered: bool) -> bool {
        let shutdown = self.job_is_stop_flush() || self.stop_flush_queued();
        self.release_again < RELEASE_AGAIN_MAX
            && !(shutdown && (unanswered || self.epoch.open || self.lease.epoch_held()))
    }

    /// Release the lease read, `cur`: the held one but for the nodes it names
    /// ([`only_names_differ`]). It is held from here on: the next read is
    /// judged against the body this release replaces, not an earlier one's.
    /// The release record on disk covers it, and the mark is the first
    /// release's: the fence is up, so nothing was granted since.
    fn release_in_doubt_again(
        &mut self,
        now: Now,
        cur: &Lease,
        tag: LeaseTag,
        out: &mut Vec<Action>,
    ) {
        self.lease.renewed(now, cur.clone(), tag.clone());
        self.release_again += 1;
        self.stats.release_unresolved_again += 1;
        let lease = cur.released_granting(!self.lk.release_unmarked);
        let op = self.issue_s3(S3Op::LeaseSwap { lease, tag }, S3For::Job, out);
        self.set_phase_release(op);
    }

    /// The node's own re-read shows the lease standing after the wait began:
    /// renew it with a CAS on the returned tag. The fence stays up
    /// (`Phase::ReleaseRenew`, `releasing`, the unresolved state) until the
    /// renewal lands ([`Core::on_release_renew`]).
    fn renew_in_doubt(&mut self, now: Now, cur: Lease, tag: LeaseTag, out: &mut Vec<Action>) {
        let mut renewed = self.lease.renewed_lease(now, &self.cfg, &cur);
        self.clear_covered_tail(&mut renewed);
        self.stats.release_unresolved_renewals += 1;
        let op = self.issue_moving_cas(&renewed, Some((&cur, tag)), out);
        self.set_phase_release_renew(renewed, op);
    }

    /// The result of the renewal CAS of [`Core::renew_in_doubt`].
    pub(super) fn on_release_renew(
        &mut self,
        now: Now,
        kind: JobKind,
        sent: Lease,
        result: Result<LeaseTag, crate::event::CasFailure>,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        use crate::event::CasFailure;
        if self.lease.held.is_none() {
            self.end_release_unresolved(out);
            self.lease.releasing = false;
            self.lease_gone_mid_job(now, kind, replica, out);
            return;
        }
        match result {
            Ok(tag) => {
                // The object moved on by this node's own write: the release
                // PUT that failed can never apply. The lease is kept.
                self.end_release_unresolved(out);
                self.lease.renewed(now, sent, tag);
                self.release_job_tail(now, kind, replica, out);
            }
            Err(CasFailure::Conflict) => {
                // The object is not what the re-read showed (the late PUT
                // landed, or another write): read it again.
                let op = self.issue_s3(S3Op::LeaseGet, S3For::Job, out);
                self.set_release_reread_phase(Some(op));
            }
            Err(CasFailure::NotSent) => {
                // This node is in an epoch: the fence stays until it is over.
                self.set_release_reread_phase(None);
            }
            Err(CasFailure::Failed(e)) => {
                // No answer: the renewal may land too, and the fence stays.
                // The timer looks again (a landed renewal shows as a lease
                // standing with other expiry fields and is renewed again).
                tracing::debug!(
                    node = self.cfg.node_id,
                    error = %e,
                    "the renewal of a release in doubt failed without an answer"
                );
                self.set_release_reread_phase(None);
            }
        }
    }

    /// The release in doubt is given up: it may or may not have landed and
    /// no read said which. Had it not, the object names this node,
    /// unreleased, until it expires; the next acquisition re-adopts it
    /// through the gate.
    pub(super) fn give_up_release_in_doubt(
        &mut self,
        now: Now,
        mine: &Lease,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        // (By the lease epoch: a renewal CAS that was sent may have landed
        // without its answer, and an epoch carrying that lease has no holder
        // either.)
        let carried_mine = self.epoch_carries_mine_of(mine.epoch);
        self.pr.released = Some((mine.epoch, mine.expires_unix_ms));
        self.pr.given_up = self.pr.released;
        self.lease.released();
        self.owe_given_up_move(carried_mine, replica);
        self.drop_unexecuted_parks(now, replica, out);
        self.deleg_on_lease_gone(now, replica, out);
        self.clear_holder_epoch(replica);
        self.inbox.holder = None;
        self.inbox.drained.clear();
        if self.epoch_refuses_writes() {
            // Nobody holds the epoch now: what waits for the lease hears
            // `EROFS` at once, not at its deadline.
            tracing::warn!(
                node = self.cfg.node_id,
                epoch = mine.epoch,
                "nobody holds the continuation epoch: its release is in doubt; no write until S3 is back"
            );
            self.refuse_waiting_for_lease(now, Code::ReadOnly, replica, out);
        }
    }

    /// Peer side of [`PeerMsg::LeaseProbe`]: a new read of the lease object,
    /// issued after the probe arrived. Never answered from `last_seen` or a
    /// read already in flight: the read must be causally after the probing
    /// node's failed CAS.
    pub(crate) fn on_lease_probe(&mut self, from: NodeId, req: OpId, out: &mut Vec<Action>) {
        self.issue_s3(S3Op::LeaseGet, S3For::LeaseProbe { from, req }, out);
    }

    /// The fresh read of a probe: answered to the prober, with no other
    /// effect on this node.
    pub(crate) fn on_lease_probe_read(
        &mut self,
        from: NodeId,
        req: OpId,
        result: S3Result,
        out: &mut Vec<Action>,
    ) {
        self.stats.lease_probes_answered += 1;
        let read = match result {
            S3Result::LeaseGet(Ok(Some((lease, _)))) => ProbedLease::Object(lease),
            S3Result::LeaseGet(Ok(None)) => ProbedLease::Absent,
            _ => ProbedLease::Failed,
        };
        out.push(Action::Send {
            to: from,
            msg: PeerMsg::LeaseProbeReply { req, read },
        });
    }
}
