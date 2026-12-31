//! The holder's side of forwarding and handoff: a peer's
//! `MutateRequest` (what `node_runtime::dispatch_mutate` + `forward::
//! holder_execute` did), a peer's `LeaseRequest` (`SyncRequest::HandOff`),
//! and a pushed segment (`SyncRequest::ApplyPushed`).

use super::client::named_child;
use super::delegate::RecallPhase;
use super::hold::Reoffer;
use super::{Core, HoldRecord, S3For};
use crate::action::{Action, S3Op};
use crate::event::{HandoffAnswer, HoldOffer, OfferKind, PeerMsg};
use crate::ids::{Epoch, HonourMs, NodeId, Now, OpId, Seq, WaitMs};
use crate::replica::Replica;
use constellation_meta::delegation::Ownership;
use constellation_meta::locks::LockTag;
use constellation_meta::{
    LogRecord, MetaError, MutateOp, MutateOutcome, OwnChunks, Position, RemoteBlockers, Rid,
    TouchSet,
};
use constellation_types::Code;
use std::collections::BTreeMap;

/// ADR-47: what a forward carries about the route it was sent by, both
/// numbers computed by its requester from its own send history only.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Fence {
    /// The generation this send was routed by (`0`: to the lease holder).
    pub routed_gen: u64,
    /// The highest non-zero generation the rid was ever sent under or
    /// offered to locally (`0`: never; [`TOUCHED_UNKNOWN`]: cannot know).
    pub touched_gen: u64,
    /// The rid was ever put in the lease holder's inbox: it executes only
    /// through the lease holder (its drain), never at a designee.
    pub inbox_ever: bool,
    /// ADR-76: the requester's echo of this node's latest stamp, as it
    /// arrived. Only the gate of a non-stealable holder reads it.
    pub echo: Option<crate::event::Echo>,
    /// ADR-76: set by that gate once it ran the echo: the last instant on
    /// this node's HONOUR clock at which the forward may still be run. A
    /// park keeps it; `None` on a forward under the rule means "no valid
    /// echo" and is answered `Stale` wherever it is next judged.
    pub run_by: Option<HonourMs>,
    /// ADR-88: the forward is a replay of a journal row, which executed
    /// before and may have been acknowledged: no floor and no echo fences it.
    pub from_journal: bool,
    /// ADR-101: what a peer's op named of a root's journal at its submission
    /// (`ClientOp::rests_on`; this node's own op has it there).
    pub rests_on: Option<constellation_meta::JournalPos>,
}

/// `Fence::touched_gen` of a rid whose send history is not known here (a
/// replay, a fast-path in-doubt resubmission, an evicted record).
pub(crate) const TOUCHED_UNKNOWN: u64 = u64::MAX;

/// The keys `op` reads or writes, before it runs (a refusal touches
/// nothing but is evaluated against them), as the replica's unshipped
/// set keeps them.
/// Whether two touch sets share a dentry or an inode.
pub(crate) fn touch_sets_overlap(a: &TouchSet, b: &TouchSet) -> bool {
    a.overlaps(b)
}

/// The keys `op` reads or writes, before it runs (plan 30 §M12: a
/// dentry plus a *shared* hold on its directory for a create, unlink,
/// link or rename; an *exclusive* hold on an inode whose own attributes
/// change).
pub(crate) fn keys_of_op(op: &MutateOp) -> TouchSet {
    TouchSet::from_op(op)
}

/// [`keys_of_op`] plus the inodes the op takes away or moves, looked up
/// on `replica` (plan 30 §M12: an rmdir or a rename holds the directory
/// it removes or moves *exclusively* — against the creates inside it,
/// and against a delegation of it).
pub(crate) fn keys_of_op_in(op: &MutateOp, replica: &dyn Replica) -> TouchSet {
    TouchSet::from_op_in_names(op, &|p, n| replica.lookup_ino(p, n), &|i, limit| {
        replica.names_of_ino(i, limit)
    })
}

/// The most settles of one requester the hold keeps an entry for (memory
/// bound, not a timing knob).
pub(crate) const OWED_SETTLES_PER_REQUESTER: usize = 256;

/// W2 C4 (ADR-64 R6): a settle a root answered without an outcome (it
/// redirected it to a live delegate's generation, or held it for the
/// generation's recall, or answered it `NotHolder` while its own lease was
/// between renewals), whose requester will ask again after the generation's
/// cut: the root keeps its lease for it (`Core::cut_settles_owed`).
///
/// Every insert and clear site, because an entry that is never cleared would
/// hold the lease:
/// - inserts: `note_owed_settle`, called where a peer's settle gets such an
///   answer (the root path's redirect/park block, the gate's redirect, the
///   not-usable arm); each call refreshes `until`;
/// - cleared by outcome: `rid_has_outcome` (the delegate answered the settle
///   in its stream, or the root journaled its refusal), at every evaluation
///   and prune;
/// - cleared by time: `until`, the settle window from the last such answer
///   (an over-estimate: the requester's own deadline is not known here, and
///   its windows may be extended);
/// - cleared by tenure: an entry of another epoch than the one held is
///   inert and pruned (a release, a deposition, a hold, a later claim;
///   nothing is kept across a restart, only liveness would be).
///
/// The map is bounded by the settles that arrived in one settle window (each
/// requester's client ops are finite); every evaluation prunes it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct OwedSettle {
    /// The requester, whose link must be up for the hold to be of use.
    from: NodeId,
    /// The live generation the settle was sent to.
    gen: u64,
    /// The tenure that answered it.
    epoch: Epoch,
    /// The wait-clock instant the hold ends at the latest.
    until: WaitMs,
}

impl Core {
    /// W2 C4: remember that the settle `rid` of `from` got an answer that
    /// sends it back after the cut of the live generation `gen` (see
    /// [`OwedSettle`]). Only a tenure that holds the lease records it.
    pub(crate) fn note_owed_settle(
        &mut self,
        now: Now,
        rid: Rid,
        from: NodeId,
        gen: u64,
        replica: &dyn Replica,
    ) {
        let Some(epoch) = self
            .lease
            .held
            .as_ref()
            .filter(|_| !self.lease.lost)
            .map(|(l, _)| l.epoch)
        else {
            return;
        };
        if from == self.cfg.node_id || !self.dl.gens.get(&gen).is_some_and(|g| !g.ended) {
            return;
        }
        // No store read here: only the entries that are over by time or
        // tenure go (the outcome is checked at each evaluation).
        self.drop_over_owed_settles(now);
        // A bound on what one requester can pin: past it the root holds for
        // no more of its settles (fail safe: it hands over as it did), and
        // counts it. A settle already listed only refreshes its window.
        if !self.owed_settles.contains_key(&rid)
            && self
                .owed_settles
                .values()
                .filter(|e| e.from == from)
                .count()
                >= OWED_SETTLES_PER_REQUESTER
        {
            self.stats.cut_settles_owed_capped += 1;
            return;
        }
        let until = now.wait.plus(self.dl_t().settle_window);
        let _ = replica;
        self.owed_settles.insert(
            rid,
            OwedSettle {
                from,
                gen,
                epoch,
                until,
            },
        );
    }

    /// W2 C4: drop the entries whose window or tenure is over (no store
    /// read).
    fn drop_over_owed_settles(&mut self, now: Now) {
        let tenure = self
            .lease
            .held
            .as_ref()
            .filter(|_| !self.lease.lost)
            .map(|(l, _)| l.epoch);
        self.owed_settles
            .retain(|_, e| tenure == Some(e.epoch) && e.until > now.wait);
    }

    /// W2 C4: drop the entries that are over, as [`OwedSettle`] lists, and
    /// count the ones whose hold ran out for nothing (the generation ended,
    /// nobody came back with an answer to get).
    fn prune_owed_settles(&mut self, now: Now, replica: &dyn Replica) {
        if self.owed_settles.is_empty() {
            return;
        }
        let tenure = self
            .lease
            .held
            .as_ref()
            .filter(|_| !self.lease.lost)
            .map(|(l, _)| l.epoch);
        let mut expired = 0;
        let mut kept = BTreeMap::new();
        for (rid, e) in std::mem::take(&mut self.owed_settles) {
            // (Unreadable: the hold stays, for its span at most.)
            if tenure != Some(e.epoch) || self.rid_has_outcome(rid, replica).unwrap_or(false) {
                continue;
            }
            if e.until <= now.wait {
                if self.dl.gens.get(&e.gen).is_none_or(|g| g.ended) {
                    expired += 1;
                }
                continue;
            }
            kept.insert(rid, e);
        }
        self.owed_settles = kept;
        self.stats.cut_settle_holds_expired += expired;
    }

    /// W2 C4: `rid`'s settle is one this root sent into a generation that
    /// has ended, inside its window, under the tenure held now.
    fn owed_settle_is_back(&self, now: Now, rid: Rid) -> bool {
        let epoch = self.lease.held.as_ref().map(|(l, _)| l.epoch);
        self.owed_settles.get(&rid).is_some_and(|e| {
            Some(e.epoch) == epoch
                && e.until > now.wait
                && self.dl.gens.get(&e.gen).is_none_or(|g| g.ended)
        })
    }

    /// W2 C4 (ADR-64 R6): whether this root keeps its lease for settles it
    /// sent into a generation that has ended since. The round that ships a
    /// generation's cut and release rows goes on, in the same job, to its
    /// release decision, and the requester can only react to that very
    /// segment (R5b): its settle comes back after the root has idle-released
    /// or served a handoff, and meets a releasing root (`Busy`). The root
    /// keeps the lease for a settle that is still to come: one an entry of
    /// [`OwedSettle`] names, its generation ended, its window open, its rid
    /// with no outcome here (a delegate's answer or the root's own journaled
    /// refusal ends it: any successor answers it by dedup), its requester's
    /// link up, and the root would answer it now (held, not lost, not
    /// releasing, no gate, not sealed, a ship epoch). Level-triggered.
    ///
    /// Consulted at exactly three places: the idle release and the handoff
    /// to a wanter in `round_release`, the S3 handoff request in
    /// `handle_lease_request`, and `begin_handoff` (a request queued behind
    /// the round). Not by the epoch flush's release, leave, flush or
    /// unmount, a seal-tail answer, a deposition, a renewal or a ship: none
    /// of them is a handoff to a wanter, and every one of them ends the
    /// tenure or leaves it as it is. The hold ends by itself at `until`; the
    /// poll (at most a quarter TTL while this node holds) sees it end.
    pub(crate) fn cut_settles_owed(&mut self, now: Now, replica: &dyn Replica) -> bool {
        self.prune_owed_settles(now, replica);
        let Some((lease, _)) = self.lease.held.as_ref() else {
            return false;
        };
        if self.owed_settles.is_empty()
            || self.lease.lost
            || self.lease.releasing
            || self.lease.fenced()
            || self.lease.epoch_held()
            || self.bk.sealed >= lease.epoch
            || self.lease.ship_epoch(now, &self.cfg).is_none()
        {
            return false;
        }
        let epoch = lease.epoch;
        // (Expired entries and the ones whose rid has an outcome were pruned
        // above: each rule is checked in exactly one place.)
        self.owed_settles.values().any(|e| {
            e.epoch == epoch
                && self.dl.gens.get(&e.gen).is_none_or(|g| g.ended)
                && self
                    .roster
                    .links()
                    .get(&e.from)
                    .is_some_and(|l| l.connected)
        })
    }

    /// Whether `rid` has an outcome here: executed or refused already, by
    /// any path (this tenure's `recent`, the journal or the log).
    /// `Err`: unreadable; the op is refused (`Busy`), neither run nor deduped
    /// on a guess.
    pub(crate) fn rid_has_outcome(
        &self,
        rid: Rid,
        replica: &dyn Replica,
    ) -> Result<bool, constellation_meta::MetaError> {
        Ok(replica.recent_outcome(rid).is_some() || replica.completed_outcome(rid)?.is_some())
    }

    /// The answer to a peer's op whose rid's outcome cannot be read: `Busy`,
    /// the op not run. The requester sends it again: with no `req` (a parked
    /// execution whose requester was answered `Held`) it does so on its own.
    fn answer_outcome_unreadable(
        &mut self,
        from: NodeId,
        req: OpId,
        rid: Rid,
        out: &mut Vec<Action>,
    ) {
        tracing::warn!(
            node = self.cfg.node_id,
            ?rid,
            "the rid's outcome could not be read: the forwarded op is not run"
        );
        if req != OpId(0) {
            out.push(Action::Send {
                to: from,
                msg: PeerMsg::MutateReply {
                    req,
                    outcome: MutateOutcome::Busy,
                    base: None,
                    position: Position::ZERO,
                    gen: 0,
                    own_chunks: OwnChunks::None,
                    own_rows: None,
                    committed: false,
                    non_stealable: false,
                    stamp: None,
                },
            });
        }
    }

    /// ADR-87 (2.3.2): whether this node, the owner of a continuation epoch of
    /// one member, runs no op of `from` (another node's): a new op, not a
    /// settle, that has no outcome here yet. Its answer would rest on the
    /// owner's disk alone, and the epoch has no other. A read error counts as
    /// "has an outcome": the op goes on to the dedup path, which waits.
    pub(crate) fn epoch_one_refuses(
        &self,
        from: NodeId,
        settle: bool,
        rid: Rid,
        replica: &dyn Replica,
    ) -> bool {
        self.epoch_one_waits(from != 0 && from != self.cfg.node_id)
            && !settle
            && !(replica.recent_outcome(rid).is_some()
                || !matches!(replica.completed_outcome(rid), Ok(None)))
    }

    /// ADR-87: answers `to`'s request `req` `AwaitingArchive` under `gen` (the
    /// generation this node runs the keys under; 0 for the epoch's hold):
    /// nothing was run, parked or journaled.
    pub(crate) fn send_awaiting_archive(
        &mut self,
        to: NodeId,
        req: Option<OpId>,
        gen: u64,
        out: &mut Vec<Action>,
    ) {
        self.stats.epoch_hold_remote_awaiting += 1;
        self.send_ns_awaiting_archive(to, req, gen, out);
    }

    /// Whether `rid`'s outcome here is a journaled refusal.
    #[cfg(test)]
    pub(crate) fn rid_refused_here(&self, rid: Rid, replica: &dyn Replica) -> bool {
        matches!(self.rid_outcome_kind(rid, replica), Ok((_, true)))
    }

    /// Whether `rid` has an outcome here, and whether it is a journaled
    /// refusal ([`Self::rid_has_outcome`], in one read).
    fn rid_outcome_kind(
        &self,
        rid: Rid,
        replica: &dyn Replica,
    ) -> Result<(bool, bool), constellation_meta::MetaError> {
        let completed = replica.completed_outcome(rid)?;
        let refused = matches!(
            completed,
            Some(constellation_meta::CompletedOutcome::Refused { .. })
        );
        Ok((
            completed.is_some() || replica.recent_outcome(rid).is_some(),
            refused,
        ))
    }

    /// ADR-47 (the root's rule, rows 8-10): whether the root holds a rid
    /// whose keys it must refuse (`code`, a non-stealable grant it does not
    /// reach) instead of refusing it for good: it touched a generation by
    /// its requester's send history (or the history is unknown) and `EROFS`
    /// would then contradict a holder that may have run it. `EXDEV` is
    /// final whatever the history (§4.3).
    pub(crate) fn root_holds_touched(&self, code: Code, touched_gen: u64) -> bool {
        code == Code::ReadOnly && touched_gen != 0 && !self.cfg.root_ignores_touched
    }

    /// ADR-47 rule 2, ADR-88 (DF2): every final refusal of a forward under
    /// a designation, `EROFS` under an unreachable holder and `EXDEV` across
    /// a boundary alike, is journaled (`Refused { rid, code }`, as the
    /// drain's own refusal of it is) and answered once committed: the
    /// refusal is the rid's outcome, and every other copy of the op (a
    /// resend, a delayed forward, a batch still in the bucket that a drain
    /// runs once the generation ends) dedups to it. Unjournaled, it was
    /// final for its requester while a later copy of the same rid executed
    /// (`sticky-leave+settle` seed 438: `EXDEV` answered, then the log
    /// completes the rid; `far-root-writes-shared+lost-chunk` seeds 617,
    /// 1477 for an inbox rid, which main journaled). A touched rid's `EROFS`
    /// is held instead (`root_holds_touched`).
    pub(crate) fn root_journals_refusal(&self, code: Code, touched_gen: u64) -> bool {
        !self.root_holds_touched(code, touched_gen)
    }

    /// A generation `gen` held by `node` that a redirect may go to: not
    /// ended, within its grant (`gen_until`), its holder's link up. The
    /// forward path's test for a live delegate, shared with the root's own
    /// path (`local_redirect_to_live_holder`).
    pub(crate) fn deleg_gen_reachable(&self, now: Now, gen: u64, node: NodeId) -> bool {
        self.dl.gens.get(&gen).is_some_and(|g| !g.ended)
            && now.wait < self.gen_until(gen)
            && self.roster.links().get(&node).is_some_and(|l| l.connected)
    }

    /// Fence C9.3, the root's own path (paused seed 1310): a touched,
    /// inbox-ever, non-settle rid of this node's own whose keys are wholly one
    /// live non-stealable generation of another node goes to that holder, as
    /// `mutate_request` redirects a requester's (`inbox_ever_redirects`): its
    /// stream decides it (answers from the rid's outcome or refuses it
    /// `EROFS` as a row of its stream) and runs nothing. A replay is such a
    /// rid (unknown history, ADR-47 rule 5). Held here it waited for a grant
    /// that never ends, went in doubt and was replayed again, forever. The
    /// holder and the generation to route by, or `None` (the hold stays).
    pub(crate) fn local_redirect_to_live_holder(
        &self,
        now: Now,
        code: Code,
        fence: Fence,
        settle: bool,
        keys: &TouchSet,
        replica: &dyn Replica,
    ) -> Option<(NodeId, u64)> {
        // ADR-77 (`ack=s3`): the root's own settle of an op a non-stealable
        // holder may have run goes to that holder too, inbox or not: its
        // stream decides the rid (the outcome, or a refusal journaled in it
        // that every later run dedups to), and nothing else would ever ask it.
        let held_settle = settle && self.ns_rows_wait_for_root(super::Asker::Remote);
        if (settle && !held_settle)
            || (!held_settle && !fence.inbox_ever)
            || !self.root_holds_touched(code, fence.touched_gen)
        {
            return None;
        }
        let Ownership::Delegated(d) = replica.resolve_ownership(keys) else {
            return None;
        };
        let non_stealable = self.dl.gens.get(&d.gen).is_some_and(|g| g.non_stealable());
        (non_stealable
            && d.node != self.cfg.node_id
            && self.deleg_gen_reachable(now, d.gen, d.node))
        .then_some((d.node, d.gen))
    }

    /// [`Self::root_journals_refusal`]'s row, journaled: the designation's
    /// refusal of `rid`, observing no keys (it is decided by who owns them,
    /// not by their state, as ADR-58 C1's `ABANDONED`: the ship plan never
    /// holds it behind a held row on them, seed 1051's shape), never `Lone`.
    /// Returns whether it was journaled.
    pub(crate) fn journal_inbox_ever_refusal(
        &mut self,
        now: Now,
        rid: Rid,
        code: Code,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> bool {
        if !self.record_refusal(rid, code, None, super::Asker::Remote, replica) {
            return false;
        }
        self.note_final_nonholder_refusal(rid, code, true);
        self.stats.inbox_ever_refusals_journaled += 1;
        self.stats.final_refusals_journaled += 1;
        // Its answer waits for the row's commit: start a round now, not at
        // the idle backoff's next one.
        self.nudge(now, out);
        true
    }

    /// The generation of `keys` a refusal names (informational: the
    /// non-stealable one of a single grant, the first of a cross set).
    fn refused_gen(&self, keys: &TouchSet, replica: &dyn Replica) -> u64 {
        match replica.resolve_ownership(keys) {
            Ownership::Delegated(d) => d.gen,
            Ownership::CrossSubtree { involved, .. } => {
                involved.first().map(|d| d.gen).unwrap_or(0)
            }
            Ownership::Root => 0,
        }
    }
}

impl Core {
    /// `dispatch_mutate`: execute a peer's forwarded op if this node holds
    /// the lease and its view is not fenced; answer `Busy` inside a
    /// release/handoff/gate window, `NotHolder` otherwise.
    ///
    /// Plan 43 C2 (§5.3 item 5): a `settle` of `rid` is routed and gated
    /// exactly like the op it carries — ownership, a live delegation's
    /// redirect or recall, the takeover gate (the view stays fenced until
    /// the sealed tail is re-shipped) — but it never waits for `deps` (a
    /// refusal has no effect to order), and where the op would execute it
    /// answers the rid's outcome, or journals `Refused { rid,
    /// ABANDONED_CODE }` and answers `Abandoned` once that row is committed
    /// (`holder_execute`). An unexecuted park of the rid here (its earlier
    /// attempt, waiting for a recall or its `deps`) is dropped first: its
    /// requester has stopped waiting for it, and left parked it would run
    /// the op after the settle.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn on_mutate_request(
        &mut self,
        now: Now,
        from: NodeId,
        req: OpId,
        rid: Rid,
        op: MutateOp,
        acked_through: u64,
        deps_applied: (Position, Seq),
        tag: LockTag,
        settle: bool,
        fence: Fence,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        self.mutate_request(
            now,
            from,
            req,
            rid,
            op,
            acked_through,
            deps_applied,
            tag,
            settle,
            fence,
            replica,
            out,
        );
        // Plan 46 M0.2 (R2): the retry of a row `repair drop-held` rolled
        // back has an outcome now (executed, refused or settled): its
        // placeholder is done, and what waited behind it may go. (After the
        // reply, not in the middle of it: an op released here executes
        // after this one and is answered by itself.)
        self.rid_executed_here(now, rid, replica, out);
    }

    /// The delegate of a generation asks only what became of its op
    /// (`Core::replay_asks`): nothing is recalled, refused or dropped for that. No other
    /// settle carries a generation of its sender (`Core::send_forward`), and none may: it
    /// would not be decided while the root knows the generation.
    fn delegate_asks(&self, from: NodeId, settle: bool, fence: Fence) -> bool {
        settle
            && from != self.cfg.node_id
            && (self.dl.gens.get(&fence.routed_gen)).is_some_and(|g| g.node == from)
    }

    #[allow(clippy::too_many_arguments)]
    fn mutate_request(
        &mut self,
        now: Now,
        from: NodeId,
        req: OpId,
        rid: Rid,
        op: MutateOp,
        acked_through: u64,
        (deps, applied): (Position, Seq),
        tag: LockTag,
        settle: bool,
        fence: Fence,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        self.note_foreign(now, replica, out);
        if from != self.cfg.node_id {
            self.note_demand(now, from, true);
        }
        if self.cfg.placement && self.cfg.delegation && self.root_usable(now) {
            let dirs = Core::dirs_of_keys(&keys_of_op(&op), replica);
            self.place_note(from, dirs);
        }
        // (A settle the delegate fence turns back leaves the matching
        // attempt's park alone: it is not the attempt's replacement. Nor is
        // a delegate's question, which decides nothing.)
        if settle
            && req != OpId(0)
            && !self.delegate_asks(from, settle, fence)
            && !self.fenced_at_delegate(now, from, &op, (fence, settle), replica)
            && self.drop_unexecuted_park(rid, out)
        {
            self.stats.settle_dropped_parks += 1;
        }
        // Plan 30 §M8: a retry of an op whose reply waits for recalls
        // re-attaches to that wait (its outcome is final; only the
        // acknowledgement is held).
        let retry_run_by = (!settle && from != self.cfg.node_id)
            .then(|| self.echo_run_by(now, fence.echo).ok())
            .flatten();
        if req != OpId(0) && self.reattach_parked(now, from, req, (rid, settle), retry_run_by, out)
        {
            return;
        }
        // ADR-88 (DF0): a copy of a rid at or below its requester's floor
        // and not pinned is dead: the requester decided it and no copy of it
        // can still run, so the row it would dedup to may have aged out. It
        // is discarded, nothing run or journaled (a refusal here could
        // contradict the execution that took place). After the dedup: a rid
        // with a row is answered from it as ever. Not a journal replay (its
        // row executed before and may have been acknowledged), and not a
        // best-effort atime batch (a max-merge no client hears).
        let below_floor = if from != self.cfg.node_id
            && from != 0
            && !fence.from_journal
            && !matches!(op, MutateOp::AtimeBatch { .. })
            && !Self::decided_here(rid, replica)
        {
            match replica.rid_is_dead(rid) {
                Ok(dead) => dead,
                Err(error) => {
                    // A read error is no answer: the logged floor may be what
                    // killed this rid after a prune took its row, and "live"
                    // would run it a second time. Held (the requester asks
                    // again), nothing run or journaled.
                    self.stats.floor_read_held += 1;
                    tracing::warn!(
                        node = self.cfg.node_id,
                        ?rid,
                        from,
                        %error,
                        "the requester's logged floor could not be read: the copy is held, not run"
                    );
                    if req != OpId(0) {
                        out.push(Action::Send {
                            to: from,
                            msg: PeerMsg::MutateReply {
                                req,
                                outcome: MutateOutcome::held(self.cfg.recall_hold_ms.max(50)),
                                base: None,
                                position: Position::ZERO,
                                gen: 0,
                                own_chunks: OwnChunks::None,
                                own_rows: None,
                                committed: false,
                                non_stealable: false,
                                stamp: None,
                            },
                        });
                    }
                    return;
                }
            }
        } else {
            false
        };
        if below_floor {
            if settle {
                // A copy of a client's settle that the network delayed past
                // the op's decision (the requester told it `EIO`, its floor
                // then passed it, and the pins' echo budget ran out): the
                // very copy the floor exists to discard, since run here it
                // would execute a rid its requester has decided (sticky-s4-
                // merge lr seed 948: the ask arrived 2.3 s after the
                // decision). Answered `Held`, never journaled; counted
                // (not an error).
                self.stats.settle_below_floor += 1;
                tracing::warn!(
                    node = self.cfg.node_id,
                    ?rid,
                    from,
                    "a delayed settle for a rid its requester has decided (below its floor): discarded"
                );
            } else {
                self.stats.below_floor_fenced += 1;
            }
            if req != OpId(0) {
                out.push(Action::Send {
                    to: from,
                    msg: PeerMsg::MutateReply {
                        req,
                        outcome: if settle {
                            MutateOutcome::held(self.cfg.recall_hold_ms.max(50))
                        } else {
                            MutateOutcome::Fenced { gen: 0 }
                        },
                        base: None,
                        position: Position::ZERO,
                        gen: 0,
                        own_chunks: OwnChunks::None,
                        own_rows: None,
                        committed: false,
                        non_stealable: false,
                        stamp: None,
                    },
                });
            }
            return;
        }
        // W2 C4: a settle the root sent into a generation that has ended
        // since is back (and the root, holding its lease for it, answers it).
        if settle && req != OpId(0) && self.owed_settle_is_back(now, rid) {
            self.stats.cut_settles_back_under_hold += 1;
        }
        // ADR-87 (2.3.2): a continuation epoch of one member runs no peer's
        // op under its own non-stealable generation either (ADR-55's own
        // stream): nothing is journaled in the hold for it.
        if self.cfg.delegation && self.epoch_one_refuses(from, settle, rid, replica) {
            let keys = keys_of_op_in(&op, replica);
            if let Some(gen) = self.my_generation_for(&keys, replica) {
                if self.dl.mine.get(&gen).is_some_and(|d| d.non_stealable) {
                    self.send_awaiting_archive(from, Some(req), gen, out);
                    return;
                }
            }
        }
        // Plan 30 §M11: a delegate executes what is its own; the root
        // recalls what a live delegation owns before it executes, and
        // redirects what is wholly a delegate's.
        if self.cfg.delegation
            && self.delegate_try_execute(
                now,
                from,
                Some(req),
                rid,
                &op,
                deps,
                acked_through,
                &tag,
                settle,
                fence,
                replica,
                out,
            )
        {
            return;
        }
        // A dependency its generation ended without (see
        // `Replica::deps_lost`): not executed here; the requester re-sends
        // once its own replay of the cause has landed. A retry of an op
        // already done is answered from the dedup below as ever.
        // (Only the root answers so: a `Held` with no generation reads as the
        // root's at the requester, which caches the sender as the holder —
        // plan 43 C2g's review. A node that is not the root goes on to the
        // ordinary answers below: a delegate's own, or `NotHolder`.)
        if self.cfg.delegation
            && !settle
            && self.lease.ship_epoch(now, &self.cfg).is_some()
            && replica.deps_lost(&deps)
        {
            let Ok(done) = self.rid_has_outcome(rid, replica) else {
                return self.answer_outcome_unreadable(from, req, rid, out);
            };
            if !done {
                self.stats.deps_lost_refused += 1;
                tracing::debug!(
                    node = self.cfg.node_id,
                    ?rid,
                    ?deps,
                    "an execution whose deps were lost with their generation is refused"
                );
                if req != OpId(0) {
                    out.push(Action::Send {
                        to: from,
                        msg: PeerMsg::MutateReply {
                            req,
                            outcome: MutateOutcome::held(
                                self.cfg.delegation_stream_tick_ms.max(10),
                            ),
                            base: None,
                            position: Position::ZERO,
                            gen: 0,
                            own_chunks: OwnChunks::None,
                            own_rows: None,
                            committed: false,
                            non_stealable: false,
                            stamp: None,
                        },
                    });
                }
                return;
            }
        }
        // Plan 46 M0.3 (S1): a settle on a key this node's takeover gate owns
        // is answered by the gate (below), not held for a grant that never
        // comes: the gate ends a generation delegated to this node itself.
        let gate_settle = if settle && req != OpId(0) {
            self.gate_settle(now, from, rid, &op, replica)
        } else {
            None
        };
        // Plan 30 §M12: the table names this node the owner (a range or
        // a subtree just delegated) but the grant is not installed yet:
        // the requester retries here in a moment rather than bouncing
        // between the root and this node until its redirects run out.
        if self.cfg.delegation
            && req != OpId(0)
            && gate_settle.is_none()
            && self.lease.ship_epoch(now, &self.cfg).is_none()
        {
            if let Ownership::Delegated(d) = replica.resolve_ownership(&keys_of_op_in(&op, replica))
            {
                if d.node == self.cfg.node_id
                    && !self.dl.mine.get(&d.gen).is_some_and(|m| m.stopped)
                {
                    // ADR-55: a restarted root whose lease object still names
                    // it claims it again on its first forward (it does not
                    // acquire on its own); its own stream waits for the claim.
                    if self.own_claim_pending() {
                        let _ = self.readopt_own_lease_for_forward(now, replica, out);
                    }
                    self.stats.deleg_not_owner += 1;
                    out.push(Action::Send {
                        to: from,
                        msg: PeerMsg::MutateReply {
                            req,
                            outcome: MutateOutcome::held(
                                self.cfg.delegation_stream_tick_ms.max(10),
                            ),
                            base: None,
                            position: Position::ZERO,
                            // A delegate's: it says nothing about the lease
                            // (the requester caches no holder from it).
                            gen: d.gen,
                            own_chunks: OwnChunks::None,
                            own_rows: None,
                            committed: false,
                            non_stealable: false,
                            stamp: None,
                        },
                    });
                    return;
                }
            }
        }
        let mut base = None;
        let mut position = Position::ZERO;
        let mut fresh = None;
        let outcome = if let Some(plan) = gate_settle {
            match plan {
                GateSettle::Held => {
                    // The marker, the tail's apply and the strand are still
                    // running: the requester retries without spending an
                    // attempt (a `Busy` would send it to the lease path).
                    // ADR-79: with the gate's outwait, so its settle waits
                    // for the gate (capped) and names no holder from it.
                    self.stats.gate_settles_held += 1;
                    let retry = self.cfg.recall_hold_ms.max(50);
                    match self.gate_settle_outwait(now, replica) {
                        Some(left) => {
                            self.stats.gate_settles_held_outwait += 1;
                            MutateOutcome::gate_held(retry, left)
                        }
                        None => MutateOutcome::held(retry),
                    }
                }
                GateSettle::Redirect(holder, redirect_gen) => {
                    // Plan 46 M0.3 (S5, ADR-42): the key belongs to a live
                    // generation of another node, which the gate keeps
                    // renewed: its delegate answers the settle (as `Busy`
                    // here sent the requester to the lease path, and the op
                    // outlasted its settle window).
                    self.stats.gate_settles_redirected += 1;
                    self.note_owed_settle(now, rid, from, redirect_gen, replica);
                    out.push(Action::Send {
                        to: from,
                        msg: PeerMsg::MutateReply {
                            req,
                            outcome: MutateOutcome::NotHolder { holder },
                            base: None,
                            position: Position::ZERO,
                            gen: redirect_gen,
                            own_chunks: OwnChunks::None,
                            own_rows: None,
                            committed: false,
                            non_stealable: false,
                            stamp: None,
                        },
                    });
                    return;
                }
                GateSettle::Answer(_) if took_effect_here(replica, rid) => {
                    // An acceptance may not leave before the quarantine (M8:
                    // a predecessor's read delegate may still serve the old
                    // state), and an `Abandoned` never for an op that ran.
                    self.stats.gate_settles_held_executed += 1;
                    MutateOutcome::held(self.cfg.recall_hold_ms.max(50))
                }
                GateSettle::Answer(epoch) => {
                    self.stats.gate_settles_answered += 1;
                    base = self.reply_base(&op, replica);
                    let (outcome, _) = self.holder_execute(
                        now,
                        epoch,
                        rid,
                        &op,
                        &tag,
                        (self.asker_of(from), true),
                        replica,
                        out,
                    );
                    position = Position {
                        seq: self.ship.head_seq,
                        pending: replica.journal_position(epoch),
                        streams: Default::default(),
                    };
                    outcome
                }
            }
        } else if self.lease.fenced() {
            // ADR-44 (amends ADR-42): a gate whose journal work is done
            // recalls, on demand, the generations this op needs ended (as an
            // open root would for it); the op still waits for the open, and
            // a settle is held here until the cut is journaled and the gate
            // answers it as its own (S1, `gate_settle`).
            let recalling = req != OpId(0)
                && !self.lease.releasing
                && self.gate_recall_on_demand(
                    now,
                    Some(from),
                    &keys_of_op_in(&op, replica),
                    replica,
                    out,
                );
            if recalling && settle {
                self.stats.gate_settles_held += 1;
                MutateOutcome::held(self.cfg.recall_hold_ms.max(50))
            } else if !self.lease.releasing && req != OpId(0) && self.readopting() {
                // A-1: the gate of a re-adoption started for a forward;
                // the requester keeps retrying (a `Busy` would spend its
                // retries and send it to a lease path it may not have).
                self.stats.readopt_for_forward += 1;
                MutateOutcome::held(self.cfg.recall_hold_ms.max(50))
            } else if req != OpId(0) && self.release_unresolved.is_some() {
                // A release in doubt waits for a read of the lease
                // (`release_doubt.rs`): this node is still the named
                // holder, fenced, and executes nothing. `Held` keeps the
                // requester asking here (a `Busy` sent it to the lease
                // path, and its settle found no sequencer). ADR-85: a
                // settle's `Held` also holds its deadline (outwait 0, the
                // plain kind) while the term lasts: the doubt runs to the
                // honour end, past the settle's window
                // (`flex-tight-late-applied+unsettled` seed 1547 at lr). The
                // guard is `Core::unresolved_release_holds_settle`.
                self.stats.release_unresolved_held += 1;
                let retry = self.cfg.recall_hold_ms.max(50);
                if settle && self.unresolved_release_holds_settle(now) {
                    self.stats.release_unresolved_settles_held += 1;
                    MutateOutcome::held_outwait(retry, 0)
                } else {
                    MutateOutcome::held(retry)
                }
            } else if let Some(left) = (settle && req != OpId(0))
                .then(|| self.gate_settle_outwait(now, replica))
                .flatten()
            {
                // ADR-79: a settle this gate does not answer (keys under
                // another node's generation it cannot serve yet): held until
                // the gate opens, under the requester's settle cap. A `Busy`
                // spent its attempts and the window ended before the gate
                // (`delegated-designated+unsettled+s3ack` seeds 1808, 644).
                self.stats.gate_settles_held_outwait += 1;
                MutateOutcome::gate_held(self.cfg.recall_hold_ms.max(50), left)
            } else if settle && req != OpId(0) && self.releasing_holds_settle(now) {
                // ADR-83 (Q-RELEASING-BUSY, `sticky-s4-idle+unsettled` seed
                // 917 at lr): a root whose release is in its final section
                // (the CAS and its re-read under slow lease reads) answered a
                // settle `Busy` for the whole release, and the settle's window
                // ended first. It now moves the settle's deadline (outwait 0,
                // capped); the requester still counts it as a `Busy`.
                if self.owed_settles.contains_key(&rid) {
                    // The hold did not keep the root open for this settle.
                    self.stats.cut_settles_busy_releasing += 1;
                }
                self.stats.settles_held_releasing += 1;
                MutateOutcome::releasing_held(self.cfg.recall_hold_ms.max(50))
            } else {
                if settle && self.lease.releasing && self.owed_settles.contains_key(&rid) {
                    // The hold did not keep the root open for this settle.
                    self.stats.cut_settles_busy_releasing += 1;
                }
                if settle && req != OpId(0) && self.lease.gate.is_some() {
                    self.stats.gate_settles_busy += 1;
                }
                MutateOutcome::Busy
            }
        } else if let Some(epoch) = self.lease.ship_epoch(now, &self.cfg) {
            // Deliberately `ship_epoch`, not `new_mutation_epoch`: the
            // handoff pause closes this node's *own* new writes so a
            // waiter can claim, not a peer's forwarded ones.
            //
            // ADR-88 (DF4): the root runs, or refuses and journals, a peer's
            // forward only before the instant its requester's echo allows,
            // as a non-stealable holder always did: a copy delayed past the
            // budget its requester promised is `Stale` here, so no later
            // copy of a rid the requester may have answered in doubt runs or
            // is refused. A settle, a decided rid, a journal replay and a
            // best-effort atime batch are not judged (`echo_gate`).
            let mut fence = fence;
            if !settle && from != self.cfg.node_id {
                let reply_to = (req != OpId(0)).then_some(req);
                match self.echo_gate(now, from, reply_to, (rid, &op), 0, &fence, replica, out) {
                    super::delegate::EchoGate::Refused => return,
                    super::delegate::EchoGate::Bound(run_by) => fence.run_by = Some(run_by),
                    super::delegate::EchoGate::Free => {}
                }
            }
            self.deleg_root_sync_due(now, replica, out);
            // The rid's refusal was journaled just now (`root_journals_refusal`):
            // its answer orders nothing, so it waits for neither `deps` nor the
            // replay queue.
            let mut refused_now = false;
            // ADR-87 (2.3.2): without a delegation to redirect to, a continuation
            // epoch of one member runs no peer's op: the first statement of
            // the branch.
            if !(self.cfg.delegation && self.deleg_known())
                && self.epoch_one_refuses(from, settle, rid, replica)
            {
                self.send_awaiting_archive(from, Some(req), 0, out);
                return;
            }
            if self.cfg.delegation && self.deleg_known() {
                let keys = keys_of_op_in(&op, replica);
                let delegate_asks = self.delegate_asks(from, settle, fence);
                let mut answered_from_outcome = false;
                // ADR-64 (R1): a settle whose keys lie under subtrees a
                // delegate's cut row stopped (and the root's own) is
                // answered from what this node holds, at once: the delegate
                // appends nothing more there, so the dedup or the refusal is
                // final whatever the read recalls that hold its release row
                // back. No redirect (the stopped holder sends it back), no
                // recall, no wait on the generation.
                let cut_settle =
                    settle && !self.cfg.root_ignores_cut && replica.settle_at_cut(&keys);
                if cut_settle {
                    self.stats.settles_answered_at_cut += 1;
                }
                let ownership = if cut_settle {
                    Ownership::Root
                } else {
                    replica.resolve_ownership(&keys)
                };
                if let Ownership::Delegated(d) = ownership {
                    // W2 C4 (ADR-64 R6): whatever this root answers a peer's
                    // settle of keys under a live generation of another node,
                    // short of an outcome (a redirect, a park behind the
                    // generation's recall, `HolderUnreachable`), the settle is
                    // asked again after the generation's cut.
                    if settle && req != OpId(0) && from != d.node && d.node != self.cfg.node_id {
                        self.note_owed_settle(now, rid, from, d.gen, replica);
                    }
                    // Plan 46 M0.3 (S3): not a generation this root is
                    // recalling (its delegate is stopped and would send the
                    // op straight back: the recall is what ends it, and the
                    // op parks behind it below), and not a delegate's own op
                    // once its grant had time to reach it (it has disowned
                    // the generation: recalled now, not outwaited).
                    let live = self
                        .dl
                        .gens
                        .get(&d.gen)
                        .filter(|_| self.deleg_gen_reachable(now, d.gen, d.node));
                    // (A non-stealable grant is never recalled: its designee's own op
                    // is held as it was, and `deleg_recall_plan` refuses.)
                    let non_stealable = self.dl.gens.get(&d.gen).is_some_and(|g| g.non_stealable());
                    // (Nor one whose delegate says that it has it.)
                    let held = delegate_asks && fence.routed_gen == d.gen;
                    let disowned = from == d.node
                        && !held
                        && !non_stealable
                        && !self.grant_in_flight(now, d.gen);
                    if disowned && live.is_some_and(|g| g.recall == RecallPhase::None) {
                        self.stats.deleg_disowned_recalls += 1;
                    }
                    // A *settle* is not redirected to a generation this root
                    // recalls (its stopped delegate sends it straight back;
                    // the cut answers it: dedup or refusal, and a settle
                    // executes nothing, so it can make no second copy). An
                    // execution is still redirected as before: parked here it
                    // would be a second executable copy beside the one the
                    // requester may still have parked at the delegate. A
                    // non-stealable grant is never skipped: `deleg_recall_plan`
                    // refuses it (`EROFS`) while `online` recalls it.
                    // A rid that was ever in an inbox is not sent to a
                    // designee (ADR-47, the inbox rule): it is decided here,
                    // where the drain that may still hold its batch decides
                    // the same way. (Its requester's own generation is
                    // answered `Held` below.) The one exception: a touched
                    // rid whose non-stealable holder is live is sent to it
                    // (fence C9.3), so that the holder's stream decides it:
                    // it answers from the rid's outcome, or refuses it
                    // `EROFS` in its stream, and runs nothing. An untouched
                    // rid is refused here (row 8).
                    // (A settle of an untouched inbox-ever rid under a
                    // non-stealable grant is the root's too: the drain refuses its batch copy here, and the
                    // holder would refuse the settle `ABANDONED` beside it,
                    // the 1206 signature. A touched one's settle goes to the
                    // holder as before.)
                    let inbox_only = fence.inbox_ever
                        && (!settle || (non_stealable && fence.touched_gen == 0))
                        && from != d.node
                        && !(non_stealable && fence.touched_gen != 0);
                    // Nor to a generation this root inherited and has not
                    // heard its delegate on (no renewal, no stream batch since
                    // the takeover): the delegate may have disowned it (a
                    // restart, a lapsed grant it cannot renew), and it would
                    // send the settle back, one bounced round trip per retry
                    // until the settle's cap (`long-delegated+unsettled` 4863,
                    // 4.4 s of `NotHolder` between the root and a silent
                    // delegate). The settle parks behind the generation's
                    // recall below instead and is answered `Held` with the
                    // outwait. (An execution is still redirected.)
                    let unheard_inherited = settle
                        && !held
                        && !non_stealable
                        && self
                            .dl
                            .gens
                            .get(&d.gen)
                            .is_some_and(|g| g.inherited && g.delegate_heard.is_none());
                    let redirects_before = d.node != self.cfg.node_id
                        && live.is_some_and(|g| {
                            g.recall == RecallPhase::None || !settle || non_stealable
                        })
                        && !disowned
                        && !inbox_only;
                    if unheard_inherited && redirects_before {
                        self.stats.settles_not_redirected_unheard += 1;
                    }
                    let redirects = redirects_before && !unheard_inherited;
                    // ADR-47 (row 4): a rid that has its outcome here is
                    // answered from it, not redirected: the requester's
                    // table lags a grant the root's journal already knows,
                    // and the redirect would send a rid the root (or its
                    // drain) refused to the designee to run. Only for a
                    // non-stealable grant: that is where the root or its
                    // drain refuses; a stealable one is recalled, never
                    // refused, and its redirect (answered at once by the
                    // delegate's own dedup) costs less than the root's
                    // answer, which waits for its commit.
                    // A refusal is answered from, whatever the grant's kind:
                    // the delegate may not have applied the root's refusal
                    // row yet, and would run the op.
                    let done = if redirects {
                        self.rid_outcome_kind(rid, replica)
                    } else {
                        Ok((false, false))
                    };
                    let Ok((done, refused)) = done else {
                        return self.answer_outcome_unreadable(from, req, rid, out);
                    };
                    answered_from_outcome = done && (non_stealable || from == d.node || refused);
                    if answered_from_outcome {
                        self.stats.redirect_answered_from_outcome += 1;
                    }
                    if redirects && !answered_from_outcome {
                        // Wholly a live delegate's: the requester's table
                        // was stale; send it there. (Phase 2b: only while
                        // the delegate renews and the root reaches it; a
                        // silent one is recalled — or, for a designation,
                        // the op refused — instead of bouncing the
                        // requester between the two.) The delegate's own
                        // op, sent before its table carried the grant, is
                        // held for a retry instead of a redirect to itself.
                        self.stats.deleg_not_owner += 1;
                        if fence.inbox_ever && !settle && from != d.node {
                            self.stats.inbox_ever_redirects += 1;
                        }
                        let redirect_gen = if from == d.node { 0 } else { d.gen };
                        let outcome = if from == d.node {
                            // ADR-54/55: `yours` only once the root has
                            // checked that it did not run the rid: it has no
                            // outcome here (`answered_from_outcome` above,
                            // for a delegate's own op) and no executed
                            // answer parked for it.
                            MutateOutcome::Held {
                                retry_ms: self.cfg.delegation_stream_tick_ms.max(10),
                                outwait_ms: None,
                                lost_chunk: false,
                                releasing: false,
                                yours: !self.rid_answer_parked(rid),
                                kind: constellation_meta::HoldKind::Plain,
                            }
                        } else {
                            MutateOutcome::NotHolder { holder: d.node }
                        };
                        out.push(Action::Send {
                            to: from,
                            msg: PeerMsg::MutateReply {
                                req,
                                outcome,
                                base: None,
                                position: Position::ZERO,
                                gen: redirect_gen,
                                own_chunks: OwnChunks::None,
                                own_rows: None,
                                committed: false,
                                non_stealable: false,
                                stamp: None,
                            },
                        });
                        return;
                    }
                }
                // ADR-87 (2.3.2): after the redirect (a peer's write under
                // another node's live generation still completes there) and
                // before the refusal of an inbox-ever rid is journaled in the
                // hold: nothing of a peer's op is journaled in an epoch of one
                // member.
                if self.epoch_one_refuses(from, settle, rid, replica) {
                    self.send_awaiting_archive(from, Some(req), 0, out);
                    return;
                }
                // A rid that already has its outcome here (a retry, a forward
                // of an op an inbox drain refused) is answered from it below,
                // once its row commits: nothing runs, so nothing is refused
                // anew for the designation (seed 136 of `delegated-designated`:
                // answered `EXDEV` at once while the drain's journaled copy of
                // the same refusal was unshipped).
                let Ok(has_outcome) = self.rid_has_outcome(rid, replica) else {
                    return self.answer_outcome_unreadable(from, req, rid, out);
                };
                if delegate_asks && !has_outcome {
                    // Its generation ends here or has ended. Once it knows, the op is
                    // late, and it has the root refuse it.
                    if req != OpId(0) {
                        out.push(Action::Send {
                            to: from,
                            msg: PeerMsg::MutateReply {
                                req,
                                outcome: MutateOutcome::held(self.cfg.recall_hold_ms.max(50)),
                                base: None,
                                position: Position::ZERO,
                                gen: 0,
                                own_chunks: OwnChunks::None,
                                own_rows: None,
                                committed: false,
                                non_stealable: false,
                                stamp: None,
                            },
                        });
                    }
                    return;
                }
                let plan = if answered_from_outcome || cut_settle {
                    // (Nothing runs: no recall for the delegation the
                    // requester's table lacked, nor for a settle at a cut.)
                    super::delegate::RecallPlan::None
                } else {
                    self.deleg_recall_plan(now, false, &keys, replica, out)
                };
                // A designation's final refusal is journaled first
                // (`root_journals_refusal`), then answered from it below
                // like a drain's. A journal that fails answers `Busy`.
                let has_outcome = match plan {
                    super::delegate::RecallPlan::Refuse(code)
                        if !has_outcome && self.root_journals_refusal(code, fence.touched_gen) =>
                    {
                        if !self.journal_inbox_ever_refusal(now, rid, code, replica, out) {
                            if req != OpId(0) {
                                out.push(Action::Send {
                                    to: from,
                                    msg: PeerMsg::MutateReply {
                                        req,
                                        outcome: MutateOutcome::Busy,
                                        base: None,
                                        position: Position::ZERO,
                                        gen: 0,
                                        own_chunks: OwnChunks::None,
                                        own_rows: None,
                                        committed: false,
                                        non_stealable: false,
                                        stamp: None,
                                    },
                                });
                            }
                            return;
                        }
                        refused_now = true;
                        true
                    }
                    _ => has_outcome,
                };
                let wait = match plan {
                    super::delegate::RecallPlan::None => Default::default(),
                    super::delegate::RecallPlan::Wait(w) => w,
                    super::delegate::RecallPlan::Refuse(_) if has_outcome => Default::default(),
                    // ADR-55: the root's own stream is not refused, nor run,
                    // by the root's path: the requester asks again.
                    super::delegate::RecallPlan::Hold(gen) => {
                        if req != OpId(0) {
                            out.push(Action::Send {
                                to: from,
                                msg: PeerMsg::MutateReply {
                                    req,
                                    outcome: MutateOutcome::held(
                                        self.cfg.delegation_stream_tick_ms.max(10),
                                    ),
                                    base: None,
                                    position: Position::ZERO,
                                    // A delegate's: no lease holder to cache.
                                    gen,
                                    own_chunks: OwnChunks::None,
                                    own_rows: None,
                                    committed: false,
                                    non_stealable: false,
                                    stamp: None,
                                },
                            });
                        }
                        return;
                    }
                    // The gate recalls nothing (ADR-42): the requester retries.
                    super::delegate::RecallPlan::Gated => {
                        if req != OpId(0) {
                            out.push(Action::Send {
                                to: from,
                                msg: PeerMsg::MutateReply {
                                    req,
                                    outcome: MutateOutcome::Busy,
                                    base: None,
                                    position: Position::ZERO,
                                    gen: 0,
                                    own_chunks: OwnChunks::None,
                                    own_rows: None,
                                    committed: false,
                                    non_stealable: false,
                                    stamp: None,
                                },
                            });
                        }
                        return;
                    }
                    // ADR-47 (row 9): the keys are a non-stealable grant's
                    // and the rid may have run there (the requester's send
                    // history says it was routed or offered by a generation,
                    // or cannot say): not refused for good. Nothing is
                    // journaled; the requester asks again until the holder's
                    // word or its deadlines. `EXDEV` stays final (§4.3).
                    super::delegate::RecallPlan::Refuse(code)
                        if self.root_holds_touched(code, fence.touched_gen) =>
                    {
                        self.stats.root_touched_holds += 1;
                        if req != OpId(0) {
                            out.push(Action::Send {
                                to: from,
                                msg: PeerMsg::MutateReply {
                                    req,
                                    outcome: MutateOutcome::HolderUnreachable {
                                        gen: self.refused_gen(&keys, replica),
                                        retry_ms: self.cfg.forward_timeout_ms.max(10),
                                    },
                                    base: None,
                                    position: Position::ZERO,
                                    gen: 0,
                                    own_chunks: OwnChunks::None,
                                    own_rows: None,
                                    committed: false,
                                    non_stealable: false,
                                    stamp: None,
                                },
                            });
                        }
                        return;
                    }
                    // ADR-88 (DF2): every other final refusal was journaled
                    // above (`root_journals_refusal`) and is answered from its
                    // row; nothing reaches here. Never an unjournaled final
                    // answer (the old row 8): it would be a refusal no later
                    // copy of the rid can dedup to.
                    // (`root_journals_refusal` is `!root_holds_touched`, so
                    // this arm is unreachable; it stays a non-final `Held`,
                    // a debug assertion in tests, not a panic of a running
                    // node.)
                    super::delegate::RecallPlan::Refuse(_) => {
                        debug_assert!(false, "a designation refusal reached the root unjournaled");
                        if req != OpId(0) {
                            out.push(Action::Send {
                                to: from,
                                msg: PeerMsg::MutateReply {
                                    req,
                                    outcome: MutateOutcome::held(
                                        self.cfg.delegation_stream_tick_ms.max(10),
                                    ),
                                    base: None,
                                    position: Position::ZERO,
                                    gen: 0,
                                    own_chunks: OwnChunks::None,
                                    own_rows: None,
                                    committed: false,
                                    non_stealable: false,
                                    stamp: None,
                                },
                            });
                        }
                        return;
                    }
                };
                let deps_wait =
                    (!settle && !refused_now && !replica.reaches_streams(&deps)).then_some(deps);
                if !wait.is_empty() || deps_wait.is_some() {
                    if deps_wait.is_some() {
                        self.stats.deleg_deps_waits += 1;
                    }
                    if req != OpId(0) {
                        self.stats.deleg_exec_parked += 1;
                        self.park_exec_reply(
                            now,
                            (wait, None),
                            deps_wait,
                            from,
                            (req, rid, op, acked_through, tag, settle, fence),
                            false,
                            out,
                        );
                    }
                    return;
                }
            } else if self.cfg.delegation && !settle && !replica.reaches_streams(&deps) {
                self.stats.deleg_deps_waits += 1;
                if req != OpId(0) {
                    self.stats.deleg_exec_parked += 1;
                    self.park_exec_reply(
                        now,
                        Default::default(),
                        Some(deps),
                        from,
                        (req, rid, op, acked_through, tag, settle, fence),
                        false,
                        out,
                    );
                }
                return;
            }
            // Plan 46 M0.2 (R3): behind the replay queue on its keys.
            if !settle && !refused_now && self.queue_gate_blocks(rid, &op, replica) {
                self.stats.ops_parked_behind_queue += 1;
                tracing::debug!(
                    node = self.cfg.node_id,
                    ?rid,
                    "a forwarded op overlaps an entry of the replay queue ahead of it: parked"
                );
                if req != OpId(0) {
                    self.stats.deleg_exec_parked += 1;
                    self.park_exec_reply(
                        now,
                        Default::default(),
                        None,
                        from,
                        (req, rid, op, acked_through, tag, settle, fence),
                        true,
                        out,
                    );
                }
                return;
            }
            // Plan 30 §M8, option (c) of the maintainer's decision
            // (2026-11-05): an op about to take effect here recalls every
            // read delegation that misses it (the requester's own excepted)
            // *before* it executes, as an inbox op does
            // (`recall_before_execute`): its row is not journaled, let alone
            // shipped, while such a grant can still serve reads. Parking only
            // the reply let the row reach the log first; the root then
            // crashed, and the requester answered its retry from the
            // `Completed` row it applied while the grant still served the old
            // state (`strict-reader-ahead` seeds 260, 217244). Not for a
            // settle (it executes nothing) nor a retry the dedup answers (its
            // row is there already: `dedup_acceptance_wait`). Unexecuted, the
            // op parks as a delegation recall's does (`ExecuteReply`): the
            // requester is answered `Held` and re-attaches; a lost lease
            // answers it `Busy`, the op never run.
            let touched = if !settle && self.cfg.recall_before_ack {
                match self.rid_has_outcome(rid, replica) {
                    Ok(false) => replica.recall_inos_of_op(&op),
                    Ok(true) => Vec::new(),
                    Err(_) => return self.answer_outcome_unreadable(from, req, rid, out),
                }
            } else {
                Vec::new()
            };
            if !touched.is_empty() {
                if let Some(wait) =
                    self.recall_before_execute(now, from, &touched, true, replica, out)
                {
                    self.stats.forward_recalls_first += 1;
                    if req != OpId(0) {
                        self.park_exec_reply(
                            now,
                            wait,
                            None,
                            from,
                            (req, rid, op, acked_through, tag, settle, fence),
                            false,
                            out,
                        );
                    }
                    // (A parked execution whose requester was answered
                    // `Held` that must wait again: its retry re-runs it.)
                    return;
                }
            }
            // ADR-76 (review M7), at the root: judged again on a reading
            // taken now, right before the run (the step's `now` can be
            // seconds behind after a long step or a park).
            if let Some(run_by) = fence.run_by {
                if !settle && from != self.cfg.node_id && !Self::decided_here(rid, replica) {
                    if self.fresh_now().honour >= run_by {
                        self.stats.echo_expired += 1;
                        self.send_stale(
                            from,
                            (req != OpId(0)).then_some(req),
                            0,
                            constellation_meta::StaleWhy::Expired,
                            out,
                        );
                        return;
                    }
                    self.stats.echo_bound_root += 1;
                }
            }
            base = self.reply_base(&op, replica);
            let (outcome, executed) = self.holder_execute(
                now,
                epoch,
                rid,
                &op,
                &tag,
                (self.asker_of(from), settle),
                replica,
                out,
            );
            if !touched.is_empty() {
                self.recall_unblock(now, &touched);
            }
            fresh = executed;
            // Plan 30 §M6: the state the op was evaluated against, its
            // own rows included — everything shipped through `head_seq`,
            // plus the unshipped journal through its last row. Read right
            // after the execution; a local write committing in between
            // only makes it larger.
            position = Position {
                seq: self.ship.head_seq,
                pending: replica.journal_position(epoch),
                streams: Default::default(),
            };
            outcome
        } else if self.lease.lost {
            MutateOutcome::Busy
        } else if req != OpId(0) && self.readopt_own_lease_for_forward(now, replica, out) {
            // EC2 campaign 8 A-1: the lease names this node — a previous
            // incarnation's, left behind by a crash — and nobody else will
            // take it before it expires (a TTL) unless a backup seals it.
            // `NotHolder { 0 }` sent the requester down its own lease path
            // (S3, and with its S3 cut, nowhere); this node re-adopts the
            // lease instead and the requester retries by rid meanwhile.
            self.stats.readopt_for_forward += 1;
            MutateOutcome::held(self.cfg.recall_hold_ms.max(50))
        } else {
            // W2 C4 (ADR-64 R6): a root between two renewals (its lease past
            // the usable margin) answers a settle `NotHolder{0}`; the settle
            // asks again when the root is usable, and the generation it was
            // meant for may have ended by then.
            if settle && req != OpId(0) && self.lease.held.is_some() && !self.lease.lost {
                if let Ownership::Delegated(d) =
                    replica.resolve_ownership(&keys_of_op_in(&op, replica))
                {
                    if d.node != self.cfg.node_id {
                        self.note_owed_settle(now, rid, from, d.gen, replica);
                    }
                }
            }
            let holder = self.lease.cached_holder.unwrap_or(0);
            if holder == 0 || holder == self.cfg.node_id {
                self.issue_s3(S3Op::LeaseGet, S3For::RefreshHolder, out);
            }
            MutateOutcome::NotHolder {
                holder: if holder == self.cfg.node_id {
                    0
                } else {
                    holder
                },
            }
        };
        self.holder_reply(
            now, from, req, rid, outcome, base, position, applied, fresh, replica, out,
        );
    }

    /// The answer the root path gives a peer's op it decided here: freshly
    /// executed (`fresh`: the inodes it touched), or from the rid's earlier
    /// outcome (the dedup). It waits for the recalls and for the row's commit
    /// under the asker's rule (`answer_need`, `dedup_answer_need`, the
    /// emission gate's `unsettled_hold_of`), parks with the row's `completed`
    /// snapshot and the requester's own-chunk blockers, or leaves. Shared with
    /// the delegate path's dedup of a root row in this node's own journal
    /// (Q-STALE-ROOT-ANSWER), so the two cannot drift.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn holder_reply(
        &mut self,
        now: Now,
        from: NodeId,
        req: OpId,
        rid: Rid,
        outcome: MutateOutcome,
        base: Option<Seq>,
        position: Position,
        applied: Seq,
        fresh: Option<Vec<u64>>,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        // Plan 30 §M8: the op took effect here just now; its reply may
        // leave only once no other node still honours a read delegation
        // on what it touched. The requester's own delegation is not
        // recalled: its reads of its own write are read-your-writes (M6).
        // Plan 30 §M9: and, accepted or refused, only once the journal
        // position it was evaluated at is durable under the lease's
        // acknowledgement policy.
        let executed = fresh.is_some();
        // Option (c): the recall ran before the execution, and new grants on
        // what it touched were blocked: none that misses the op is live now
        // (else `recall_inos_of_op` missed an inode the execution touched).
        #[cfg(debug_assertions)]
        if let (Some(inos), true) = (&fresh, self.cfg.recall_before_ack) {
            let need = replica
                .read_delegations()
                .touching(inos, Some(from), now.wait);
            debug_assert!(
                need.grants.is_empty(),
                "a forwarded op executed with a live grant on what it touched: {:?}",
                need.grants
            );
        }
        // Plan 41 P41-01: an acceptance from the dedup waits for the
        // read-delegation quarantine (`dedup_acceptance_wait`).
        let wait = match fresh {
            Some(inos) => self.recall_needed(now, &inos, Some(from), replica, out),
            None if matches!(outcome, MutateOutcome::Accepted { .. }) => {
                self.dedup_acceptance_wait(now, rid, replica, out)
            }
            None => None,
        };
        // Plan 43 C2a: what this answer waits for, whether it parks or not;
        // an answer from the dedup is the class of the row it names (C1-2).
        // Plan 43 C2 (§5.1): a lone root answers another node's forward from
        // the archive — the row is journaled `Archive` and the answer waits
        // until the log carries it — and never on its own disk alone.
        let asker = self.asker_of(from);
        let (outcome, class) = if executed {
            (outcome, self.root_commit(asker))
        } else {
            let class = self.journaled_answer_class_for(replica, rid, asker);
            if class.is_err() {
                self.stats.held_unrecorded += 1;
            }
            Self::held_unless_recorded(
                outcome,
                class,
                constellation_meta::RowCommit::LONE,
                self.cfg.recall_hold_ms.max(50),
            )
        };
        let shipped = replica.journal_acked_seq().unwrap_or(0);
        let durable =
            if executed || asker == super::Asker::Own || !super::backup::is_answer(&outcome) {
                self.answer_need(&position, class, asker, shipped)
            } else {
                self.dedup_answer_need(rid, &position, class, shipped, replica)
            };
        // An answer resting on a delegation row (`gen != 0`) its group or the
        // log does not hold waits on the row, whatever the journal's tip
        // says: a dedup answer (the remote asker, and `from == self`, which
        // the transport does not deliver but this code tolerates) decides
        // from the tip, a lone root's `Own` one from its disk. The same
        // test as `Core::answer_need_of`'s, and the emission gate's
        // (`Core::send_answer`) behind it.
        let durable = durable.or_else(|| {
            super::backup::is_answer(&outcome)
                .then(|| self.unsettled_hold_of(rid, replica))
                .flatten()
        });
        if wait.is_some() || durable.is_some() {
            // Only an acknowledgement's wait for durability says now what
            // it waits for (`held_for_upload`); the rest is worked out
            // when the reply leaves.
            let upto = position.pending.map(|p| p.jseq);
            let blockers = (durable.is_some() && req != OpId(0))
                .then(|| self.own_record_blockers(from, rid, &outcome, 0, upto, replica));
            let own_chunks = match &blockers {
                Some(b) => self.own_chunks_given(from, (0, &position), b.clone(), replica),
                None => OwnChunks::None,
            };
            let upload = matches!(own_chunks, OwnChunks::Upload(_));
            self.park_reply(
                now,
                wait.unwrap_or_default(),
                durable,
                from,
                req,
                rid,
                outcome,
                base,
                position,
                0,
                class,
                out,
            );
            if let Some(b) = blockers {
                self.keep_parked_blockers(now, rid, b);
            }
            let parked = durable.is_none() || self.keep_parked_completed(now, rid, replica, out);
            if parked && durable.is_some() && upload && req != OpId(0) {
                self.held_for_upload(rid, own_chunks, out);
            }
            return;
        }
        if req == OpId(0) {
            // A parked execution whose requester was answered `Held`: its
            // retry is answered from the dedup.
            return;
        }
        // Chunk close-stall-followup: a requester that has the reply's
        // base installs an acceptance at once (it neither waits for its
        // own record nor observes the reply's position), so what those
        // wait for goes unread: skip the work. Not a refusal: it is
        // observed whatever the base. Chunk metered-own-rows: and only for
        // a fresh execution. An answer from the dedup (a retry after a
        // lost reply) may find its transaction shipped ahead of a
        // deferred close of the requester's, already applied there: the
        // requester then installs nothing and observes the position, and
        // reads its `own_chunks`.
        let installs = executed
            && matches!(outcome, MutateOutcome::Accepted { .. })
            && base.is_some_and(|b| applied >= b);
        let (own_chunks, own_rows) = if installs {
            (OwnChunks::None, None)
        } else {
            self.own_reply_parts(from, rid, &outcome, (0, &position), replica)
        };
        self.send_answer(
            now,
            rid,
            super::backup::EmissionPath::HolderReply,
            from,
            PeerMsg::MutateReply {
                req,
                outcome,
                base,
                position,
                gen: 0,
                own_chunks,
                own_rows,
                committed: false,
                non_stealable: false,
                stamp: None,
            },
            class,
            replica,
            out,
        );
    }

    /// Plan 43 C2f: what an answer to another node's retry, given from the
    /// rid's earlier execution here (the dedup), waits for: that execution's
    /// own journal row, not the journal's tip. The ship plan sends rows past
    /// a deferred one (`shipped_rows`), so the tip in the log says nothing of
    /// an earlier row still held back (behind a chunk only a dead node had,
    /// `flex-crash`: an `Accepted` left for a rename whose row had not
    /// shipped). A row that left the journal shipped (its `completed` row
    /// stays; a strand takes it and the in-memory `recent` answer with it).
    /// A delegate's row (`gen` != 0) the root appended waits as the tip does.
    fn dedup_answer_need(
        &self,
        rid: Rid,
        position: &Position,
        class: constellation_meta::RowCommit,
        shipped: u64,
        replica: &dyn Replica,
    ) -> Option<u64> {
        if class.is_final() {
            return None;
        }
        match replica.outcome_row(rid) {
            Some(row) if row.gen == 0 => {
                (!self.park_durable(row.jseq, true, shipped)).then_some(row.jseq)
            }
            Some(_) if self.cfg.dedup_deleg_rows_unawaited => None,
            Some(_) => self.answer_need(position, class, super::Asker::Remote, shipped),
            None => None,
        }
    }

    /// EC2 campaign 8 A-1: a peer forwarded an op to this node (or renewed
    /// a delegation with it, `on_deleg_renew`), which does
    /// not hold the lease, while the lease object last read names this
    /// node, unreleased: a lease a previous incarnation held when it
    /// died (a restart with nothing of its own to ship does not acquire
    /// on its own). Re-adopt it — the acquisition claims it only if it
    /// still names this node, unreleased (`jobs::READOPT_REASON`) — and
    /// report whether that is under way. Never after this incarnation
    /// released or handed the lease off (the object says `released`),
    /// never while deposed, releasing, gated or in a continuation epoch,
    /// and not for a TTL after a re-adoption that did not land (then the
    /// requester is answered `NotHolder` and may take the lease itself).
    pub(super) fn readopt_own_lease_for_forward(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> bool {
        if !self.cfg.p2p
            || self.lease.held.is_some()
            || self.lease.gate.is_some()
            || self.lease.releasing
            || self.lease.lost
            || self.lease.epoch_held()
            || self.epoch.open
            || self.retired()
            || self.mode.forwards()
            || now.wait < self.readopt_refused_until
            || self.cfg.readopt_off
        {
            return false;
        }
        let names_us = match &self.lease.last_seen {
            Some(lease) => lease.holder == self.cfg.node_id && !lease.released,
            None => self.lease.cached_holder == Some(self.cfg.node_id),
        };
        if !names_us {
            return false;
        }
        if self.acquiring() {
            return true;
        }
        tracing::info!(
            node = self.cfg.node_id,
            "a peer forwarded an op or renewed a delegation while the lease \
             still names this node (a previous incarnation's): re-adopting it"
        );
        self.enqueue_job(
            now,
            super::jobs::JobReq::Acquire {
                reason: super::jobs::READOPT_REASON,
                ask_handoff: false,
            },
            replica,
            out,
        );
        self.acquiring()
    }

    /// Chunk close-stall-metered: what `rid`'s transaction (`outcome`'s
    /// records, evaluated at `position`) waits for from `to`, the node
    /// that forwarded the op (`OwnChunks`, carried on the reply). Exact as
    /// of now: the chunks `to` forwarded as still pending and has not
    /// reported up that the transaction cannot leave this node before —
    /// its own manifests', and those of every unshipped transaction it
    /// depends on (`Meta::remote_blockers`: a `chmod` right after a `back`
    /// close of the same file waits for the close's chunks too). They
    /// reach `to` before those chunks are in S3 only through this node's
    /// pre-S3 stream, which carries a forwarder's own transactions past
    /// its pending chunks (`Core::stream_ahead`) but streams only rows a
    /// backup holds — a backed root, or a continuation epoch's hold owner
    /// — only to a subscriber, and only up to the first transaction naming
    /// a chunk that subscriber lacks (this node's own write-back, another
    /// node's forwarded close: `Core::stream_reaches`). Otherwise the ship
    /// plan defers them until `to`'s report — under `Local` with no backup
    /// (none in budget, the first seconds of a tenure,
    /// `CONSTELLATION_BACKUPS=0`), under `S3`, or behind a chunk the
    /// stream stops at — and `to`'s upload is one of the things the
    /// segment carrying them waits for: `Upload`. Whatever else it waits
    /// for (this node's own uploads, another forwarder's) comes with that
    /// node's own rounds. A delegate's execution (`gen != 0`) streams and
    /// backs up nothing naming a pending chunk (`Meta::delegate_txs_from`):
    /// only the upload releases it. A later change (a backup lost, or
    /// committed) is the requester's safety timer's to cover
    /// (`Core::await_own_records`).
    pub(crate) fn own_chunks_for(
        &self,
        to: NodeId,
        rid: Rid,
        outcome: &MutateOutcome,
        (gen, position): (u64, &Position),
        replica: &dyn Replica,
    ) -> OwnChunks {
        self.own_reply_parts(to, rid, outcome, (gen, position), replica)
            .0
    }

    /// [`Self::own_chunks_for`], and which of the unshipped transactions
    /// through the reply's position are `to`'s own (chunk
    /// metered-own-rows: `PeerMsg::MutateReply::own_rows`).
    pub(crate) fn own_reply_parts(
        &self,
        to: NodeId,
        rid: Rid,
        outcome: &MutateOutcome,
        (gen, position): (u64, &Position),
        replica: &dyn Replica,
    ) -> (OwnChunks, Option<constellation_meta::OwnRows>) {
        let upto = position.pending.map(|p| p.jseq);
        let mut blockers = self.own_record_blockers(to, rid, outcome, gen, upto, replica);
        let own = blockers.own.take();
        (
            self.own_chunks_given(to, (gen, position), blockers, replica),
            own,
        )
    }

    /// [`Self::own_chunks_for`]'s costly half: what the transaction waits
    /// for from `to` (`Meta::remote_blockers`), through journal seq `upto`
    /// (the reply's position). One point read when `to` has nothing
    /// pending here; otherwise the ship plan's walk of the unshipped
    /// journal, resumed from where the last answer to `to` left it
    /// (`held::blame_walk`), which a reply parked for its acknowledgement
    /// also keeps rather than redoing every hold interval
    /// (`Core::on_held_reply_timer`).
    pub(crate) fn own_record_blockers(
        &self,
        to: NodeId,
        rid: Rid,
        outcome: &MutateOutcome,
        gen: u64,
        upto: Option<u64>,
        replica: &dyn Replica,
    ) -> RemoteBlockers {
        // The outcomes a requester waits on: an acceptance (its
        // transaction, or the position it observes once the log brought
        // it), and a refusal (it observes the position: chunk
        // close-stall-followup).
        let records: &[LogRecord] = match outcome {
            MutateOutcome::Accepted { records, .. } | MutateOutcome::Exists { records, .. } => {
                records
            }
            MutateOutcome::Errno(_) | MutateOutcome::Conflict { .. } => &[],
            _ => return RemoteBlockers::default(),
        };
        if to == self.cfg.node_id {
            return RemoteBlockers::default();
        }
        replica.remote_blockers(rid, gen, records, to, upto)
    }

    /// [`Self::own_chunks_for`] from `blockers`: whether this node's
    /// stream carries the records to `to` past them.
    pub(crate) fn own_chunks_given(
        &self,
        to: NodeId,
        (gen, position): (u64, &Position),
        blockers: RemoteBlockers,
        replica: &dyn Replica,
    ) -> OwnChunks {
        if blockers.inos.is_empty() {
            return OwnChunks::None;
        }
        // Through the op's transaction and the position it was evaluated
        // at (a local write committing in between only makes that later).
        let through = blockers
            .through
            .max(position.pending.map(|p| p.jseq))
            .unwrap_or(0);
        let streams = gen == 0
            && self.cfg.pre_s3_streaming
            && (self.epoch_streams_ahead() || !self.lease.backups().is_empty())
            && self.stream_subscribers().contains(&to)
            && self.stream_reaches(to, through, replica);
        if streams {
            OwnChunks::Streamed(blockers.inos)
        } else {
            OwnChunks::Upload(blockers.inos)
        }
    }

    /// The base a requester needs for this op's reply (see
    /// `PeerMsg::MutateReply::base`): `None` when the unshipped journal
    /// already touched one of the op's keys (only the log can order the
    /// reply); otherwise the last *shipped* position that touched one of
    /// them, or the window's floor when none did within it
    /// (`Core::shipped_touches`) — never the head itself, which under
    /// load every requester trails and which would send every reply to
    /// `AwaitingLog` (M5 round 3: `holder-ships-under-forward-load` at 8×
    /// main's time).
    ///
    /// A name the op takes away from an inode with another name changes
    /// that inode too (plan 45, review of the follow-ups): its keys count.
    /// Without it an unshipped `link a b` was no overlap of a peer's
    /// `unlink a`; the requester, without the link, applied the unlink
    /// as the inode's last name and orphaned it until the stream came.
    /// Only multi-name inodes: a single-name file's own unshipped write
    /// does not change what an unlink or rename of it does.
    pub(crate) fn reply_base(&self, op: &MutateOp, replica: &dyn Replica) -> Option<Seq> {
        let mut keys = keys_of_op(op);
        keys.inos.extend(replica.linked_victims(op));
        if replica.unshipped_overlaps(&keys) {
            return None;
        }
        let touched = self
            .shipped_touches
            .iter()
            .rev()
            .find(|(_, touches)| touch_sets_overlap(touches, &keys))
            .map(|(seq, _)| *seq);
        // Never below the floor, even when an older window entry touched
        // the keys: a delegate's window only records segments applied
        // while it delegates, and its grant raised the floor over the
        // ones applied before (a root's floor is below every entry it
        // holds, so this is its old rule). Long-delegated seed 70162: the
        // segment that renamed `d2/f1` away and granted the new
        // generation was applied between two generations, missing from
        // the window; the create of `d2/f1` answered base 46 (an older
        // touch) instead of 75, and the requester installed it under
        // the rename it had not applied yet.
        Some(touched.unwrap_or(0).max(self.shipped_floor))
    }

    /// `forward::holder_execute`: dedup by `recent`, then by `completed`,
    /// then execute; refusals carry what the requester needs to rebase or
    /// to install the existing entry. The second value is set when the op
    /// executed just now: the inodes its records touched (plan 30 §M8's
    /// recall set).
    ///
    /// `settle` (plan 43 C2, §5.3 item 5): the rid's outcome from the dedup,
    /// or else its settle refusal (`settle_refusal`), never an execution.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn holder_execute(
        &mut self,
        now: Now,
        epoch: Epoch,
        rid: Rid,
        op: &MutateOp,
        tag: &LockTag,
        (asker, settle): (super::Asker, bool),
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> (MutateOutcome, Option<Vec<u64>>) {
        if let Some(records) = replica.recent_outcome(rid) {
            self.stats.forward_dedup_hits += 1;
            return (MutateOutcome::Accepted { epoch, records }, None);
        }
        let completed = match replica.completed_outcome(rid) {
            Ok(completed) => completed,
            Err(error) => {
                // Run on a guess, an op already done would run twice.
                tracing::warn!(
                    node = self.cfg.node_id,
                    ?rid,
                    %error,
                    "the rid's outcome could not be read: not run, answered busy"
                );
                return (MutateOutcome::Busy, None);
            }
        };
        match completed {
            Some(constellation_meta::CompletedOutcome::Executed { .. }) => {
                self.stats.forward_dedup_hits += 1;
                return (
                    MutateOutcome::Accepted {
                        epoch,
                        records: Vec::new(),
                    },
                    None,
                );
            }
            Some(constellation_meta::CompletedOutcome::Refused { code }) => {
                self.stats.forward_dedup_hits += 1;
                return (super::client::refused_as_outcome(code), None);
            }
            None => {}
        }
        if settle {
            let outcome = self.settle_refusal(rid, Some(op), asker, replica);
            self.nudge_for_remote_refusal(now, &outcome, asker, out);
            return (outcome, None);
        }
        self.audit_root_path_execution(op, replica);
        self.tripwire_ungated_exec(replica);
        tracing::debug!(
            node = self.cfg.node_id,
            ?rid,
            rseq = rid.seq,
            "holder: executing a forwarded op"
        );
        let _class = self.journal_class_for(asker);
        let outcome = match constellation_meta::locks::TokenPath::P2p
            .scope(|| replica.execute(op, Some(rid), tag, now))
        {
            Ok(records) => {
                replica.remember_outcome(rid, &records);
                if self.kernel_lacks(rid) {
                    replica.note_foreign_executed(&records);
                }
                self.lease.touch(now);
                self.nudge(now, out);
                // (`_executed`: plus what an unlink or rename changed
                // that its records do not name.)
                let inos = constellation_meta::recall_inos_executed(&records);
                return (MutateOutcome::Accepted { epoch, records }, Some(inos));
            }
            // Nothing ran and nothing was written: no outcome.
            Err(MetaError::NotAdmitted) => return (MutateOutcome::Busy, None),
            // A stale manifest base, or (below) an ended grant, is a
            // definitive answer: a client rebases or reissues under a
            // fresh rid, a replay makes its conflict copy. So it is the
            // rid's outcome, journaled (`Code::Stale`, which a dedup
            // answers as the conflict it was) as the inbox drain journals
            // it: left open, a copy of the op queued by the same rid on
            // another node — a deposed root's append of a delegate's row,
            // a subscriber's streamed row, as `Records` that carry neither
            // the base check nor the token — was executed later and landed
            // over the newer write the refusal had protected.
            Err(MetaError::Conflict) => match op {
                MutateOp::SetManifest { ino, .. } => {
                    self.record_refusal(rid, Code::Stale, Some(op), asker, replica);
                    MutateOutcome::Conflict {
                        manifest: replica.manifest(*ino),
                    }
                }
                // ADR-88 (DF2): journaled like every final refusal, so a
                // later copy of the rid dedups to `EAGAIN` instead of
                // running over the newer state that caused it (the
                // requester never sends the rid again: it reissues under a
                // fresh one).
                _ => {
                    self.record_refusal(rid, Code::Again, Some(op), asker, replica);
                    MutateOutcome::Errno(Code::Again)
                }
            },
            // Plan 30 §M14 phase 2, the fencing token: a grant the op was
            // issued under is no longer live here. Never executed; the
            // refusal is journaled as the rid's outcome (see above).
            Err(MetaError::LockLapsed) => {
                self.stats.lock_lapsed_refusals += 1;
                self.record_refusal(rid, super::client::LAPSED_CODE, Some(op), asker, replica);
                tracing::info!(
                    node = self.cfg.node_id,
                    ?rid,
                    ?tag,
                    "refused a forwarded op: the lock grant it was issued under is no longer live"
                );
                MutateOutcome::LockLapsed
            }
            Err(MetaError::Exists) => {
                self.record_refusal(rid, Code::Exists, Some(op), asker, replica);
                match named_child(op) {
                    Some((parent, name)) => match replica.entry_as_record(parent, name) {
                        Some(record) => MutateOutcome::Exists {
                            records: vec![record],
                            epoch,
                        },
                        None => MutateOutcome::Errno(Code::Exists),
                    },
                    None => MutateOutcome::Errno(Code::Exists),
                }
            }
            Err(MetaError::OutcomeTrimmed) => self.refuse_unvouched(rid, asker, replica),
            Err(e) => {
                let code = e.code();
                self.record_refusal(rid, code, Some(op), asker, replica);
                MutateOutcome::Errno(code)
            }
        };
        self.nudge_for_remote_refusal(now, &outcome, asker, out);
        (outcome, None)
    }

    /// Plan 43 C2f review (SHOULD 5), withdrawn in C2f and restored in C2g:
    /// a lone root's journaled refusal of another node's op starts a round
    /// at once, as an acceptance does (`holder_execute`): its answer waits
    /// for the log, and waited for the idle backoff's next round (up to
    /// `idle_max`, 10 s on an idle root). (A backed root's answer waits for
    /// its group, appended on every event.)
    fn nudge_for_remote_refusal(
        &mut self,
        now: Now,
        outcome: &MutateOutcome,
        asker: super::Asker,
        out: &mut Vec<Action>,
    ) {
        // Plan 46 M1.1 step 5: a forward is a peer's request, so the root
        // is no singleton from it on; the answer waits for the log all the
        // same when nothing is listed to back the row.
        if super::backup::is_answer(outcome)
            && asker == super::Asker::Remote
            && self.lease.held.is_some()
            && !self.lease.lost
            && !self.lease.epoch_held()
            && self.lease.backups().is_empty()
        {
            self.nudge(now, out);
        }
    }

    /// Plan 30 §M9: a definitive refusal of an op executed by rid is an
    /// outcome, journaled as `Refused { rid, code }` so that any second
    /// execution of the rid — the requester's retry after a `Busy` or a
    /// lost reply, the deposed holder's replay by rid, an inbox batch
    /// drained later — dedups to the same code rather than re-evaluating
    /// the op against a state that may have changed meanwhile. (A
    /// transient refusal — `Conflict`/`EAGAIN`, a stale manifest base —
    /// is not an outcome: the requester rebases and retries.) The row is
    /// unshipped journal work like any other: the reply's position
    /// carries it, and under `Backup`/`S3` the acknowledgement waits for
    /// it.
    /// `op`: the refused op, so the row records what it observed
    /// (`JournalTx::observed`) and the ship plan keeps the refusal behind
    /// a deferred transaction that produced that state. `asker`: who the
    /// refusal answers (its row's class, as an execution's).
    pub(crate) fn record_refusal(
        &mut self,
        rid: Rid,
        code: Code,
        op: Option<&MutateOp>,
        asker: super::Asker,
        replica: &dyn Replica,
    ) -> bool {
        let _class = self.journal_class_for(asker);
        if let Err(error) = replica.journal_refusal(rid, code, op) {
            tracing::warn!(node = self.cfg.node_id, ?rid, %code, %error, "could not journal a refusal");
            return false;
        }
        self.stats.refusals_journaled += 1;
        true
    }

    /// ADR-88: nothing here tells whether `rid` ran (`Meta::outcome_trimmed`):
    /// it is not run, and the log says so with a row that is no outcome of it
    /// (`LogRecord::Unvouched`). The log may carry the outcome before that row,
    /// so the answer decides nothing: a replay's requester looks once it has
    /// the row from the log (`Core::drain_tick`). `Busy`: not journaled.
    pub(crate) fn refuse_unvouched(
        &mut self,
        rid: Rid,
        asker: super::Asker,
        replica: &dyn Replica,
    ) -> MutateOutcome {
        let _class = self.journal_class_for(asker);
        self.unvouched(rid, replica.journal_unvouched(rid))
    }

    /// The answer to a rid whose [`constellation_meta::LogRecord::Unvouched`]
    /// was `journaled`.
    pub(crate) fn unvouched(
        &mut self,
        rid: Rid,
        journaled: Result<(), MetaError>,
    ) -> MutateOutcome {
        if let Err(error) = journaled {
            tracing::warn!(node = self.cfg.node_id, ?rid, %error, "could not journal that an operation is not run again");
            return MutateOutcome::Busy;
        }
        self.stats.unvouched_refusals += 1;
        MutateOutcome::Errno(constellation_meta::OUTCOME_TRIMMED_CODE)
    }

    /// Plan 43 C2 (§5.3 item 5): settle `rid` as the root, which has no
    /// outcome for it (the caller's dedup found none): journal `Refused {
    /// rid, ABANDONED_CODE }` under the asker's class, as any refusal of its
    /// op would be (`record_refusal`), and answer `Abandoned` — once that
    /// row is committed, like any refusal (the caller's durability wait).
    /// From then on the refusal is the rid's outcome: every later copy of
    /// the op dedups to it.
    ///
    /// The row's commit is the answer's: answered only once its class's
    /// group (or the log) holds it, so a successor that takes over re-ships
    /// it before anything executes there (the takeover gate), and an
    /// unjournaled settle (the journal write failed) is answered `Busy`
    /// (the requester retries the settle).
    ///
    /// Never `Lone`, whoever asks (plan 43 C2g's review): a settled `EIO`
    /// promises the op never takes effect, which a refusal resting on this
    /// disk alone cannot promise (a deposition rolls it back). The row is
    /// journaled with the class another node's answer would get — a lone
    /// root's is `Archive` — and its answer waits for that commit, also to
    /// this node's own client (`ParkedWhat::to_remote`).
    pub(crate) fn settle_refusal(
        &mut self,
        rid: Rid,
        op: Option<&MutateOp>,
        _asker: super::Asker,
        replica: &dyn Replica,
    ) -> MutateOutcome {
        tracing::debug!(
            node = self.cfg.node_id,
            ?rid,
            "settle: no outcome here; refused for good"
        );
        self.tripwire_ungated_exec(replica);
        let committed = super::Asker::Remote;
        // (`ABANDONED_CODE`, or the dropped code of a settle that
        // `repair drop-held`'s refused entry sends: `client::settle_code`.)
        let code = super::client::settle_code(rid, op);
        if code == super::client::ABANDONED_CODE {
            self.tripwire_settle_with_row_in_tail(rid, replica);
        }
        if !self.record_refusal(rid, code, op, committed, replica) {
            return MutateOutcome::Busy;
        }
        self.stats.settles_refused += 1;
        super::client::refused_as_outcome(code)
    }

    /// `SyncRequest::HandOff`: a peer wants the lease. If this node holds
    /// it (view not fenced, no gate pending), flush and release through
    /// the handoff job; in an active continuation epoch the hold is
    /// simply let go (nothing ships during an epoch); otherwise decline —
    /// the requester waits the lease out through S3, which is always
    /// correct. The two kinds are never crossed: an epoch request
    /// (`epoch_applied: Some`) is answered only by the hold transfer, an
    /// S3 request only by the handoff job.
    pub(crate) fn on_lease_request(
        &mut self,
        now: Now,
        from: NodeId,
        req: OpId,
        epoch_applied: Option<Seq>,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        self.note_foreign(now, replica, out);
        let decline = |core: &mut Self, out: &mut Vec<Action>| {
            core.stats.handoffs_declined += 1;
            out.push(Action::Send {
                to: from,
                msg: PeerMsg::LeaseHandoff {
                    req,
                    answer: HandoffAnswer::Declined {
                        epoch: core.lease.epoch().unwrap_or(0),
                    },
                },
            });
        };
        // FX-5: a node whose record says it gave the epoch hold to this
        // asker, and which holds nothing, offers that transfer again (its
        // answer was lost). Before the `can_serve` check: a giver holds no
        // lease, and `can_serve` needs one.
        if let Some(epoch_applied) = epoch_applied {
            match self.reoffer_epoch_hold(from, epoch_applied, replica) {
                Reoffer::NotApplicable => {}
                Reoffer::Declined => {
                    decline(self, out);
                    return;
                }
                Reoffer::Offer(offer) => {
                    self.stats.epoch_hold_reoffers += 1;
                    out.push(Action::Send {
                        to: from,
                        msg: PeerMsg::LeaseHandoff {
                            req,
                            answer: HandoffAnswer::Hold(offer),
                        },
                    });
                    return;
                }
            }
        }
        // Plan 30 §M11: no handoff while a delegation is live (the root
        // stays; see `round_release`), nor inside the takeover floor (plan
        // 43 C7-H2: the gate covers the read quarantine only with the
        // inbox on, and not the lock grace at all).
        // Single-writer mode: the requester could not claim what this node
        // released (`Config::single_writer`); declining is always correct.
        let can_serve = !self.cfg.single_writer
            && self.lease.ship_epoch(now, &self.cfg).is_some()
            && !self.lease.fenced()
            && self.deleg_live_generations() == 0
            && replica.locks().grants_len() == 0
            && !self.in_takeover_floor(now);
        // W2 C4 (ADR-64 R6): nor to a requester of S3 while a settle this
        // root sent into an ended generation is still to come back. An epoch
        // hold transfer is not held back: in an epoch there is no S3 to fall
        // back on.
        let held_for_cut_settles =
            can_serve && epoch_applied.is_none() && self.cut_settles_owed(now, replica);
        if held_for_cut_settles {
            self.stats.handoffs_declined_for_cut_settles += 1;
        }
        if !can_serve || held_for_cut_settles {
            self.stats.handoffs_declined += 1;
            out.push(Action::Send {
                to: from,
                msg: PeerMsg::LeaseHandoff {
                    req,
                    answer: HandoffAnswer::Declined {
                        epoch: self.lease.epoch().unwrap_or(0),
                    },
                },
            });
            return;
        }
        let epoch_transfer = self.epoch.active && !self.epoch.frozen && self.lease.epoch_held();
        if epoch_transfer != epoch_applied.is_some() {
            // Flex-crash seed 2236: the requester's epoch was active, this
            // node's still frozen; the handoff job flushed and released
            // the S3 lease, the requester adopted a local hold on the
            // strength of the reply, and a third node claimed the freed
            // lease beside it. (And an S3 requester — no member of this
            // epoch — cannot take its hold.)
            decline(self, out);
            return;
        }
        if epoch_transfer {
            self.give_epoch_hold(now, from, req, epoch_applied.unwrap_or(0), replica, out);
            return;
        }
        self.enqueue_job(
            now,
            super::jobs::JobReq::Handoff {
                req,
                from,
                at: now.wait,
            },
            replica,
            out,
        );
    }

    /// The give of the epoch hold (FX-5, rules G1 to G8 of the spec): a
    /// member that has applied this node's whole log asks, and this node
    /// holds the hold with an empty journal. The record `Given { key, n + 1,
    /// to }` is persisted (durably) before this node lets go and before the
    /// answer leaves: a failed write declines and keeps the hold. A
    /// decline is counted by its cause.
    fn give_epoch_hold(
        &mut self,
        now: Now,
        from: NodeId,
        req: OpId,
        applied: Seq,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let decline = |core: &mut Self, out: &mut Vec<Action>| {
            core.stats.handoffs_declined += 1;
            out.push(Action::Send {
                to: from,
                msg: PeerMsg::LeaseHandoff {
                    req,
                    answer: HandoffAnswer::Declined {
                        epoch: core.lease.epoch().unwrap_or(0),
                    },
                },
            });
        };
        // G7: a retired node gives nothing (its hold is the retire's to
        // end), nor does one whose record cannot be trusted.
        if self.pr.retired {
            self.stats.epoch_gives_declined_retired += 1;
            decline(self, out);
            return;
        }
        // G3: the in-memory hold agrees with its record, and the carried
        // lease is the record's key.
        let held = match (self.pr.hold_rec.record(), self.pr.carried) {
            (Some(HoldRecord::Held { key, n, .. }), Some(carried)) if *key == carried => {
                Some((*key, *n))
            }
            _ => None,
        };
        let Some((key, n)) = held else {
            self.stats.epoch_gives_declined_record += 1;
            decline(self, out);
            return;
        };
        // G4: only to a member of the epoch (M3).
        if from == self.cfg.node_id || !self.pr.epoch_members.contains(&from) {
            self.stats.epoch_gives_declined_not_member += 1;
            decline(self, out);
            return;
        }
        // Plan 30 §M10 (found by the M10 simulation's first epoch runs,
        // pre-M10 behaviour): a hold with an unshipped journal is not
        // handed over. Nothing ships during an epoch, so the successor
        // would execute on a replica missing this journal, and the two
        // journals would ship in either order after the epoch
        // (acknowledged effects re-evaluated and reordered). The requester
        // forwards to this node instead; its file writes' manifests go
        // forwarded too, their chunks uploaded when S3 returns
        // (`view::View::commit_manifest_forwarded`).
        // G5, `flex-crash` seed 30702: nor to a requester that has not
        // applied this node's whole log. The successor catches up to
        // `head_seq` from S3 outside an epoch; inside one it cannot, and it
        // would execute against a state missing segments this node shipped
        // before the outage (seq 14-18 there, streamed while the requester
        // was partitioned from this node): an unlink of a file the log had
        // already removed took effect. It forwards to this node instead.
        if applied < self.ship.head_seq {
            self.stats.epoch_handoffs_behind += 1;
            decline(self, out);
            return;
        }
        // G6: an unreadable journal declines (counted apart from a busy one).
        match replica.journal_is_empty() {
            Ok(true) => {}
            Ok(false) => {
                self.stats.epoch_gives_declined_journal += 1;
                decline(self, out);
                return;
            }
            Err(error) => {
                tracing::warn!(node = self.cfg.node_id, %error, "reading the journal for an epoch hold give failed");
                self.stats.epoch_gives_declined_journal_err += 1;
                decline(self, out);
                return;
            }
        }
        // G8: the numbers run out (never in practice): no give.
        let Some(next) = n.next() else {
            self.stats.epoch_gives_declined_exhausted += 1;
            decline(self, out);
            return;
        };
        // The hold leaves for good: persisted before the reply, so no path
        // (the restart adoption above all) takes it back while the
        // successor journals under it. Written before anything changes.
        let given = HoldRecord::Given {
            key,
            n: next,
            to: from,
        };
        // The FUSE fast path writes on threads of its own: a row it adds after
        // the look above would stay here under a hold that is another node's.
        // So the store takes no more of them first, then G6 once more. Only that much
        // changes before the give is certain: should it be declined, a write that gets in
        // again must find the class of this hold, and a read must wait as before.
        replica.set_holder_epoch(0);
        let given_away = match replica.journal_is_empty_for_good() {
            Ok(true) => {
                let at = self.lease.epoch_hold().unwrap_or(0);
                let recorded = (replica.note_hold_moves(at))
                    .inspect_err(|error| tracing::warn!(node = self.cfg.node_id, %error, "an epoch hold's give could not be noted: not given"))
                    .is_ok()
                    && self.persist_hold_rec(replica, given);
                self.stats.epoch_hold_give_persist_failed += u64::from(!recorded);
                recorded
            }
            Ok(false) => {
                self.stats.epoch_gives_declined_journal += 1;
                false
            }
            Err(error) => {
                tracing::warn!(node = self.cfg.node_id, %error, "reading the journal for an epoch hold give failed");
                self.stats.epoch_gives_declined_journal_err += 1;
                false
            }
        };
        if !given_away {
            replica.set_holder_epoch(self.lease.epoch_hold().unwrap_or(0));
            decline(self, out);
            return;
        }
        self.clear_holder_epoch(replica);
        self.lease.release_local();
        // The hold owner now: this node follows its log stream.
        self.lease.name_holder(from, self.clk.honour);
        self.deleg_on_lease_gone(now, replica, out);
        self.stats.handoffs_served += 1;
        self.stats.epoch_hold_gives += 1;
        out.push(Action::Send {
            to: from,
            msg: PeerMsg::LeaseHandoff {
                req,
                answer: HandoffAnswer::Hold(HoldOffer {
                    key,
                    n: next,
                    kind: OfferKind::Transfer,
                }),
            },
        });
    }

    /// The re-offer of a transfer this node gave (FX-5, rules R1 to R9):
    /// the record says `Given { key, n, to }`, this node holds nothing, and
    /// `to` asks. It changes nothing and writes nothing: the same offer is
    /// sent again, and the taker's guard decides.
    fn reoffer_epoch_hold(&mut self, from: NodeId, applied: Seq, replica: &dyn Replica) -> Reoffer {
        // R3, R4, R5: not this node's to re-offer: today's code answers.
        if self.lease.epoch_held() {
            return Reoffer::NotApplicable;
        }
        let Some(HoldRecord::Given { key, n, to }) = self.pr.hold_rec.record().copied() else {
            return Reoffer::NotApplicable;
        };
        if to != from || self.pr.carried != Some(key) {
            return Reoffer::NotApplicable;
        }
        // R2: only in an active, unfrozen epoch.
        if !self.epoch.active || self.epoch.frozen {
            self.stats.epoch_hold_reoffers_declined_state += 1;
            return Reoffer::Declined;
        }
        // R6, R9: a member, and this node not retired.
        if !self.pr.epoch_members.contains(&from) {
            self.stats.epoch_hold_reoffers_declined_not_member += 1;
            return Reoffer::Declined;
        }
        if self.pr.retired {
            self.stats.epoch_hold_reoffers_declined_retired += 1;
            return Reoffer::Declined;
        }
        // R7: the preconditions of the transfer itself (G5, G6), so the
        // successor executes on the state the original give would have
        // given it (seed 30702's rule). One look at the journal is enough here: this
        // store has had no tenure since the give, so no write of one can follow it.
        if applied < self.ship.head_seq {
            self.stats.epoch_hold_reoffers_declined_behind += 1;
            return Reoffer::Declined;
        }
        match replica.journal_is_empty() {
            Ok(true) => {}
            Ok(false) => {
                self.stats.epoch_hold_reoffers_declined_journal += 1;
                return Reoffer::Declined;
            }
            Err(error) => {
                tracing::warn!(node = self.cfg.node_id, %error, "reading the journal for an epoch hold re-offer failed");
                self.stats.epoch_hold_reoffers_declined_journal_err += 1;
                return Reoffer::Declined;
            }
        }
        Reoffer::Offer(HoldOffer {
            key,
            n,
            kind: OfferKind::Reoffer,
        })
    }

    /// A gossiped "segment `seq` landed" hint (plan 30 §M7: hints carry
    /// no payload). The stream this node follows delivers it; otherwise
    /// a round tails it now rather than at the next poll.
    pub(crate) fn on_segment_pushed(
        &mut self,
        now: Now,
        from: NodeId,
        seq: Seq,
        epoch: Epoch,
        out: &mut Vec<Action>,
    ) {
        if from != 0 && epoch >= self.ship.max_epoch {
            self.lease.name_holder(from, self.clk.honour);
        }
        if seq < self.ship.next_seq || self.stream_delivers_from(from) {
            return;
        }
        self.stream_note_hint(seq);
        self.nudge(now, out);
    }
}

/// What a takeover gate does with a settle of a rid on keys it owns
/// ([`Core::gate_settle`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GateSettle {
    /// The gate's journal work is not done: the requester retries.
    Held,
    /// The journal work is done: answered under this epoch (the rid's
    /// outcome, or a settle refusal; never an acceptance).
    Answer(Epoch),
    /// Plan 46 M0.3 (S5, ADR-42): the keys belong to a live generation of
    /// this node it took on (`delegation_sync` at `RootSync::Gated`),
    /// whose delegate this node reaches: the requester settles there.
    Redirect(NodeId, u64),
}

/// Whether `rid` took effect on this replica (a recorded outcome, or an
/// executed completion in the log or the journal): never settled
/// `Abandoned`. An unreadable outcome counts as one: the settle is held.
pub(crate) fn took_effect_here(replica: &dyn Replica, rid: Rid) -> bool {
    replica.recent_outcome(rid).is_some()
        || matches!(
            replica.completed_outcome(rid),
            Err(_) | Ok(Some(constellation_meta::CompletedOutcome::Executed { .. }))
        )
}

impl Core {
    /// ADR-79: whether this node's takeover gate holds a settle it cannot
    /// answer yet, and for how long its known wait still runs (ms): the
    /// read-delegation quarantine `complete_gate` waits for, 0 when that has
    /// passed or the gate waits for its marker, tail or drain (the
    /// requester's hold then rolls one window per answer, capped). An
    /// estimate: a gate created drained waits for no quarantine.
    ///
    /// `None` (the gate answers `Busy` as before) without a gate, for a
    /// fence-only gate (only an epoch's close or a re-claim ends it), without
    /// a held lease (an epoch hold's tenure, a restarted root), for a lost or
    /// releasing lease, and once the lease's term has run out
    /// (`holds_unexpired`): a root deposed without knowing it stops holding
    /// settles by its own term at the latest.
    ///
    /// The one predicate for a peer's settle (`on_forward`) and this node's
    /// own (`client_deadline_until`).
    pub(crate) fn gate_settle_outwait(&self, now: Now, replica: &dyn Replica) -> Option<u64> {
        let gate = self.lease.gate.as_ref()?;
        // (`holds_unexpired` is false without a held lease, for a lost one
        // and for an epoch hold: `honour_until` reads the held body.)
        if gate.fence_only || self.lease.releasing || !self.lease.holds_unexpired(now, &self.cfg) {
            return None;
        }
        // (A quarantine already past leaves 0 ms.)
        let left = replica
            .read_delegations()
            .quarantine_until()
            .since(now.wait)
            .max(0);
        Some(u64::try_from(left).expect("clamped at 0"))
    }

    /// ADR-83: whether this node, releasing its lease (the release's final
    /// section: the CAS, its re-read), holds a peer's settle (`Held` with an
    /// outwait of 0, of the releasing kind) instead of answering `Busy`: it
    /// holds the lease and its term has not run out (`holds_unexpired`: not
    /// lost, no epoch hold). A release in doubt (`release_unresolved`) keeps
    /// its own plain `Held` (ADR-85: with an outwait of 0 for a settle),
    /// which comes first (not this rule).
    pub(crate) fn releasing_holds_settle(&self, now: Now) -> bool {
        self.lease.releasing
            && self.lease.held.is_some()
            && self.lease.holds_unexpired(now, &self.cfg)
    }

    /// ADR-85: whether this node, its release in doubt (`release_unresolved`),
    /// holds a peer's settle's deadline (`Held` of the plain kind with an
    /// outwait of 0): its term has not run out (`holds_unexpired`, which is
    /// also false without a held lease, for a lost one and under an epoch
    /// hold).
    pub(crate) fn unresolved_release_holds_settle(&self, now: Now) -> bool {
        self.release_unresolved.is_some() && self.lease.holds_unexpired(now, &self.cfg)
    }

    /// ADR-82: whether a decided answer parked here only for its commit (its
    /// durability wait: the archive, a delegate's row the log does not hold
    /// yet, the requester's own upload) tells a settling requester to hold
    /// its deadline (`Held` with an outwait of 0). Only while this node's
    /// lease is usable for it: held and inside its term (`holds_unexpired`:
    /// not lost, no epoch hold), not releasing (a releasing root answers new
    /// asks with ADR-83's hold, which sends the requester on to the lease
    /// path; a parked commit wait would keep it asking here), and not a
    /// fence-only gate (it never ships: the park could only end with the
    /// term). A pending or shippable takeover gate is included: its refusal
    /// of a settle is parked for its commit (`sticky-s4-idle+unsettled+s3ack`
    /// seed 691 at lr). Under an S3 outage the root can neither archive nor
    /// renew, so this ends within one lease term.
    pub(crate) fn commit_wait_holds_settle(&self, now: Now) -> bool {
        self.lease.held.is_some()
            && !self.lease.releasing
            && self.lease.holds_unexpired(now, &self.cfg)
            && !self.lease.gate.as_ref().is_some_and(|g| g.fence_only)
    }

    /// Plan 46 M0.3 (S1): what this node's takeover gate does with a settle
    /// of an op on `op`'s keys, or `None` when the settle is not the gate's
    /// to answer (it takes the ordinary route: `Busy` while fenced).
    ///
    /// The gate keeps the view closed for the read quarantine and the drain
    /// (12 to 20 s) long after its journal work is done
    /// ([`PendingGate::shippable`]): the marker landed, the predecessor's
    /// tail is applied, this node's own delegate rows are re-appended and the
    /// stranded replays have run. From then on every copy of an op that
    /// executes nowhere before the gate opens is refused by a refusal that
    /// dedups it (an older epoch's inbox batch, a queued replay, a retry, a
    /// park), so a settle can be answered at once on the keys this node
    /// owns: the root's (`Root`), and its own generations' (`Delegated` to
    /// this node, or a cross-subtree op whose every generation is this
    /// node's: the gate ends such a generation at the cursor with nothing to
    /// wait for, `delegation_sync`). Another node's generation is not
    /// answered here (the gate recalls nothing); once the gate's journal
    /// work is done it has taken the generation on and keeps it renewed
    /// (ADR-42), so a settle from a node other than its delegate is
    /// redirected to it, as an open root does for a live, reachable one
    /// (S3), unless the rid has its outcome here (answered from it). The delegate's own settle, an unreachable or ended or
    /// recalled generation, one outwaited, and a cross-subtree op that
    /// involves another node's generation (which needs a recall) are left
    /// to the ordinary route (`Busy`).
    ///
    /// A usable lease the gate is not releasing: a lost or released one is
    /// no sequencer.
    pub(crate) fn gate_settle(
        &self,
        now: Now,
        from: NodeId,
        rid: Rid,
        op: &MutateOp,
        replica: &dyn Replica,
    ) -> Option<GateSettle> {
        let g = self.lease.gate.as_ref()?;
        if self.lease.held.is_none() || self.lease.lost || self.lease.releasing {
            return None;
        }
        let me = self.cfg.node_id;
        let keys = keys_of_op_in(op, replica);
        // ADR-64 (R3, amends ADR-42/44): a settle on keys a delegate's cut
        // row stopped (the predecessor's tail, applied, carries the row) is
        // answered here like a root key's, not redirected to the stopped
        // holder: under `g.epoch` once the gate's journal work is done.
        if replica.settle_at_cut(&keys) {
            return Some(if g.shippable {
                GateSettle::Answer(g.epoch)
            } else {
                GateSettle::Held
            });
        }
        let ours = match replica.resolve_ownership(&keys) {
            Ownership::Root => true,
            Ownership::Delegated(d) => {
                if d.node != me {
                    // The live test of S3 (`on_forward`): known, not ended,
                    // not recalled (a stopped delegate would send the settle
                    // straight back), within its grant and reachable.
                    let live = g.shippable
                        && from != d.node
                        && self.dl.gens.get(&d.gen).is_some_and(|s| {
                            s.inherited
                                && !s.ended
                                && s.node == d.node
                                && s.recall == RecallPhase::None
                        })
                        && now.wait < self.gen_until(d.gen)
                        && self
                            .roster
                            .links()
                            .get(&d.node)
                            .is_some_and(|l| l.connected);
                    if !live {
                        return None;
                    }
                    // ADR-47 row 4 in the gate: a rid with an outcome here
                    // (the predecessor's committed refusal of an inbox-ever
                    // rid, re-shipped) is answered from it, not sent to a
                    // holder that may not have applied it and would refuse
                    // the settle `ABANDONED` beside it (the 1206 signature).
                    match self.rid_has_outcome(rid, replica) {
                        Ok(true) => return Some(GateSettle::Answer(g.epoch)),
                        Ok(false) => {}
                        Err(_) => return Some(GateSettle::Held),
                    }
                    // Only a delegate this tenure has granted owns the
                    // generation again: one that lapsed while the gate was
                    // not shippable answers `NotHolder { root }` (its copy
                    // is not honoured), and the two would send the settle
                    // back and forth. Held, the requester retries until the
                    // first renewal is granted.
                    return Some(if self.dl.answered_granting.contains(&d.gen) {
                        GateSettle::Redirect(d.node, d.gen)
                    } else {
                        GateSettle::Held
                    });
                }
                true
            }
            Ownership::CrossSubtree { involved, .. } => involved.iter().all(|d| d.node == me),
        };
        ours.then_some(if g.shippable {
            GateSettle::Answer(g.epoch)
        } else {
            GateSettle::Held
        })
    }
}
