//! ADR-87's oracles: what another node is told is final rests on the log.
//!
//! - **I1r `peer_answer_in_bucket`**, judged at the emission of a final
//!   answer to another node (a `MutateReply` with an outcome that rests on a
//!   journaled row) by a sequencer whose own clients are answered from its
//!   journal: a non-stealable holder (sticky grant, designation, the root's
//!   own sticky stream) and a root in a continuation epoch's hold. The row
//!   must be in the bucket's applied log at that instant, or, in a hold of
//!   two or more members, held by the epoch's group.
//! - **`acked_in_log`**, **`acked_never_replayed`** (end of run): those
//!   answers are in the final log, and no replay ran their rid again.
//! - **`no_eio_ran_nowhere`** (end of run): no client op ended in doubt
//!   while every send of it was answered without running, with the last
//!   `AwaitingArchive` sender alive and linked to the requester.
//! - **`positions_name_log_rows`** (end of run): a position of a
//!   non-stealable stream that a reply delivered to another node names the
//!   row the log has at that index.
//! - **`abandon_ends_waits`** (end of run): an op that heard `AwaitingArchive`
//!   from a generation the operator abandoned, and was still pending at the
//!   abandon, ends within one settle window plus `F` of the abandon, counted
//!   from the first instant its node reached a root in force.

use super::oracle::{
    held_anywhere, outcome_kind, AnswererState, Judged, Judgement, Oracles, OutcomeKind,
};
use constellation_authority::{NodeId, OpId};
use constellation_meta::{HoldKind, LogRecord, Meta, MutateOutcome, Position, Rid};
use constellation_types::Code;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

/// A final answer to another node that the rule judges.
#[derive(Debug, Clone)]
pub struct PeerAnswer {
    pub answerer: NodeId,
    pub rid: Rid,
    pub want: Option<Code>,
    pub kind: OutcomeKind,
    /// The row's stream (0: a root row of a hold) and its index there.
    pub origin: (u64, u64),
    /// The epoch of the hold that carried it, when one did.
    pub hold_epoch: Option<u64>,
    pub at_ms: u64,
}

/// A final answer on its way to another node.
#[derive(Debug, Clone, Copy)]
pub struct Emitted<'a> {
    pub answerer: NodeId,
    pub rid: Rid,
    pub outcome: &'a MutateOutcome,
    /// The generation the reply names (0: the root's own rows).
    pub gen: u64,
    /// The members of the epoch hold the answerer owns (`None`: no hold).
    pub members: Option<usize>,
    pub at_ms: u64,
}

/// What the end of the run offers the oracles of the cluster.
pub struct EndOfRun<'a> {
    pub log: &'a super::check::Oracle,
    /// The ops that ended in doubt (`(node, rid, ..)`).
    pub in_doubt: &'a [(NodeId, Rid, u64, u64)],
    /// The rids the operator gave up on purpose.
    pub operator_gave_up: &'a BTreeSet<Rid>,
    pub converged: bool,
    /// When the operator's abandon ended each generation (ms), `w + F` (ms,
    /// the bound on an op's end after it), and the settle window alone.
    pub abandoned_at: &'a BTreeMap<u64, u64>,
    pub abandon_bound_ms: u64,
    /// ADR-90: how much longer the end of a non-stealable stream may wait (the
    /// holder's last read window: the reclaim horizon and a takeover's slack),
    /// and which of the abandoned generations were non-stealable.
    pub abandon_read_window_ms: u64,
    pub abandoned_non_stealable: &'a BTreeSet<u64>,
    /// The shortest run of a reachable root that must hold a probe: two sends,
    /// each of which may wait out a forward timeout and its back-off, and the
    /// round trips.
    pub abandon_run_floor_ms: u64,
    pub alive: &'a dyn Fn(NodeId) -> bool,
    pub linked: &'a dyn Fn(NodeId, NodeId) -> bool,
}

/// A position of a non-stealable stream delivered to another node.
#[derive(Debug, Clone)]
struct PositionRec {
    answerer: NodeId,
    gen: u64,
    idx: u64,
    rid: Rid,
    at_ms: u64,
}

/// What a requester saw of one op it forwarded.
#[derive(Debug, Default, Clone)]
struct Sends {
    sent: u32,
    /// Answers that ran nothing (`AwaitingArchive`, `Stale`, `Fenced`, and
    /// the refusals to run that carry no row: `NotHolder`, `Busy`,
    /// `HolderUnreachable`).
    not_run: u32,
    last_awaiting: Option<NodeId>,
    /// The first `AwaitingArchive` heard (ms) and the generation it named.
    first_awaiting: Option<(u64, u64)>,
    /// The first final answer heard (ms): the wait is over.
    settled_at: Option<u64>,
    /// The request of the latest send: an answer to an older one is late and
    /// starts no wait (spec 2.2.3, S10).
    last_req: Option<OpId>,
    /// When the node waited for (`last_awaiting`) last answered the op, with
    /// anything (ms): a holder that has been silent since is the silence the
    /// settle window ends (ADR-77), not an op ended while its holder answered.
    last_heard_ms: u64,
}

#[derive(Debug, Default)]
pub struct Ledger {
    answers: Mutex<Vec<PeerAnswer>>,
    checked: AtomicU64,
    i1r: Mutex<Vec<String>>,
    positions: Mutex<Vec<PositionRec>>,
    recorded: AtomicU64,
    sends: Mutex<BTreeMap<(NodeId, Rid), Sends>>,
    ops: Mutex<HashMap<(NodeId, OpId), Rid>>,
    barrier: Mutex<Vec<String>>,
    /// When each op ended at its node (ms): any reply to its client.
    ends: Mutex<BTreeMap<(NodeId, Rid), u64>>,
    barriers_checked: AtomicU64,
    barriers_waited: AtomicU64,
    held_archive: AtomicU64,
}

/// What the oracles found in one run.
#[derive(Debug, Default)]
pub struct Findings {
    pub i1r: Vec<String>,
    pub acked_in_log: Vec<String>,
    pub acked_never_replayed: Vec<String>,
    pub no_eio_ran_nowhere: Vec<String>,
    pub positions: Vec<String>,
    /// A forwarded barrier answered while a write its node was answered for
    /// by another sequencer was not in the applied log.
    pub barrier: Vec<String>,
    /// An op that outlasted an abandon of the generation it was waiting on
    /// by more than a settle window plus `F`.
    pub abandon_waits: Vec<String>,
    /// Ops that ended in doubt after a node answered them `AwaitingArchive`
    /// (counted: the holder answered, and the op still ended in an `EIO`).
    pub eio_after_awaiting: usize,
    pub unsettled_eio_landed: usize,
    /// Final answers to another node the rule judged (the floor).
    pub peer_answers_checked: u64,
    /// Positions recorded (the floor).
    pub positions_recorded: u64,
    /// `Held { kind: Archive }` answers sent to another node.
    pub held_archive_answers: u64,
}

impl Ledger {
    /// A sequencer's final answer `outcome` of `rid`, sent to another node
    /// now, judged as `j` (the oracle's own judgement of it). `members`: the
    /// members of the epoch hold the answerer owns now (`None`: no hold).
    /// Returns the violation, if any.
    pub fn judge_peer_answer(
        &self,
        o: &Oracles,
        emitted: &Emitted<'_>,
        j: &Judgement,
        st: &AnswererState,
    ) -> Option<String> {
        let Emitted {
            answerer,
            rid,
            outcome,
            gen,
            members,
            at_ms,
        } = *emitted;
        let kind = outcome_kind(outcome)?;
        // The stream the reply names (`gen`; 0: the root's own rows). The
        // row itself may have left the journals by now (applied from the log),
        // so the scope is the generation's, not the transaction's.
        let non_stealable = gen != 0 && st.non_stealable_gens.contains(&gen);
        let hold = gen == 0 && st.epoch_held;
        if !non_stealable && !hold {
            return None;
        }
        let origin = j.tx.as_ref().map_or((gen, 0), |t| t.origin);
        let want = kind.record_code();
        let in_archive = o.bucket.archive.outcome_as(rid, want).is_some();
        // A hold of two or more members commits by its group (the hold's
        // roster and its acknowledgements): the oracle's class for it.
        let group_hold = st.epoch_held && members.is_some_and(|n| n >= 2);
        let held_by_group = group_hold && j.class == Some(Judged::Group);
        self.checked.fetch_add(1, Ordering::Relaxed);
        self.answers.lock().unwrap().push(PeerAnswer {
            answerer,
            rid,
            want,
            kind,
            origin,
            hold_epoch: (st.epoch_held && !non_stealable)
                .then_some(st.epoch)
                .flatten(),
            at_ms,
        });
        if in_archive || held_by_group {
            return None;
        }
        let text = format!(
            "I1r peer_answer_in_bucket: node {answerer} answered rid {rid:?} ({}) to another node at \
             t={at_ms} ms from {} (row ({},{})), and the bucket's log does not carry it{}: {}",
            kind.name(),
            if non_stealable {
                "a non-stealable stream"
            } else {
                "an epoch hold"
            },
            origin.0,
            origin.1,
            match members {
                Some(n) => format!(" (hold of {n} member(s), judged {:?})", j.class),
                None => String::new(),
            },
            j.detail
        );
        self.i1r.lock().unwrap().push(text.clone());
        Some(text)
    }

    /// A reply to another node carried `position`: the streams of the
    /// answerer's non-stealable generations in it are recorded with the rid
    /// at that index, from the answerer's journal, or the log when the row
    /// has left the journal (shipped).
    pub fn note_position(
        &self,
        o: &Oracles,
        answerer: NodeId,
        meta: &Meta,
        st: &AnswererState,
        position: &Position,
        at_ms: u64,
    ) {
        for (gen, idx) in position.streams.iter() {
            if !st.non_stealable_gens.contains(&gen) || idx == 0 {
                continue;
            }
            let in_journal = meta
                .delegate_rows_for_audit(gen)
                .ok()
                .and_then(|rows| rows.into_iter().find(|(i, ..)| *i == idx))
                .and_then(|(_, _, rid)| rid);
            let Some(rid) = in_journal.or_else(|| o.bucket.archive.rid_at_origin(gen, idx)) else {
                continue;
            };
            let mut seen = self.positions.lock().unwrap();
            if seen
                .iter()
                .any(|p| (p.gen, p.idx, p.rid) == (gen, idx, rid))
            {
                continue;
            }
            self.recorded.fetch_add(1, Ordering::Relaxed);
            seen.push(PositionRec {
                answerer,
                gen,
                idx,
                rid,
                at_ms,
            });
        }
    }

    /// Whether `node` holds an answer another sequencer gave it for a write
    /// (a relay it passed on) that the bucket's applied log does not carry
    /// yet: the moment a forwarded barrier has something to wait for.
    pub fn forwarded_unlogged(&self, o: &Oracles, node: NodeId) -> bool {
        o.acks.lock().unwrap().iter().any(|a| {
            a.node == node
                && !a.reply
                && a.relay_from.is_some()
                && a.kind == OutcomeKind::Ok
                && o.bucket
                    .archive
                    .outcome_as(a.rid, a.kind.record_code())
                    .is_none()
        })
    }

    /// `node`'s forwarded barrier (asked at tick `asked_tick`) was answered
    /// at `done_at` ms: every final answer another sequencer gave the node
    /// before the ask (a relay it passed on) must be in the applied log.
    /// `waited`: the phases of the barrier that waited for the log.
    pub fn check_barrier(
        &self,
        o: &Oracles,
        node: NodeId,
        asked_tick: u64,
        done_at: u64,
        waited: u64,
    ) {
        self.barriers_checked.fetch_add(1, Ordering::Relaxed);
        self.barriers_waited.fetch_add(waited, Ordering::Relaxed);
        let acks = o.acks.lock().unwrap();
        let mut seen: BTreeSet<Rid> = BTreeSet::new();
        for a in acks.iter() {
            if a.node != node || a.reply || a.tick >= asked_tick || a.kind != OutcomeKind::Ok {
                continue;
            }
            let Some(sequencer) = a.relay_from else {
                continue;
            };
            if !seen.insert(a.rid) {
                continue;
            }
            if o.bucket
                .archive
                .outcome_as(a.rid, a.kind.record_code())
                .is_some()
            {
                continue;
            }
            self.barrier.lock().unwrap().push(format!(
                "barrier_forwarded_in_log: node {node}'s forwarded barrier was answered at t={done_at} ms, \
                 and rid {:?}, which node {sequencer} answered ({}) to it at t={} ms, is not in the \
                 bucket's applied log (the barrier waited in {waited} phase(s))",
                a.rid,
                a.kind.name(),
                a.at_ms
            ));
        }
    }

    /// A reply to another node: counted when it is the archive's hold.
    pub fn note_reply_sent(&self, outcome: &MutateOutcome) {
        if matches!(
            outcome,
            MutateOutcome::Held {
                kind: HoldKind::Archive,
                ..
            }
        ) {
            self.held_archive.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// `node` sent a forward of `rid` as request `req`.
    pub fn note_send(&self, node: NodeId, rid: Rid, req: OpId) {
        self.sends
            .lock()
            .unwrap()
            .entry((node, rid))
            .or_default()
            .sent += 1;
        self.sends
            .lock()
            .unwrap()
            .entry((node, rid))
            .or_default()
            .last_req = Some(req);
        self.ops.lock().unwrap().insert((node, req), rid);
    }

    /// `node` answered its client for `rid` at `at_ms` (any reply).
    pub fn note_end(&self, node: NodeId, rid: Rid, at_ms: u64) {
        self.ends
            .lock()
            .unwrap()
            .entry((node, rid))
            .or_insert(at_ms);
    }

    /// `node` heard `outcome` of request `req` from `from`, at `at_ms`.
    pub fn note_reply(
        &self,
        node: NodeId,
        from: NodeId,
        req: OpId,
        outcome: &MutateOutcome,
        at_ms: u64,
        open: bool,
    ) {
        let Some(rid) = self.ops.lock().unwrap().get(&(node, req)).copied() else {
            return;
        };
        let awaiting = matches!(outcome, MutateOutcome::AwaitingArchive { .. });
        let not_run = awaiting
            || matches!(
                outcome,
                MutateOutcome::Stale { .. }
                    | MutateOutcome::Fenced { .. }
                    | MutateOutcome::NotHolder { .. }
                    | MutateOutcome::Busy
                    | MutateOutcome::HolderUnreachable { .. }
            );
        let mut sends = self.sends.lock().unwrap();
        let e = sends.entry((node, rid)).or_default();
        if not_run {
            e.not_run += 1;
        } else {
            // Something that may have run: the shape needs none.
            e.not_run = u32::MAX / 2;
        }
        // (Any final answer ends the wait: also one heard before the first
        // `AwaitingArchive`, which is then a late reply to a superseded send
        // and starts no wait.)
        if outcome_kind(outcome).is_some() {
            e.settled_at.get_or_insert(at_ms);
        }
        // (An `AwaitingArchive` to a request the op has since superseded is a
        // late reply: the core ignores it for the wait, so it is no wait here.)
        if e.last_awaiting == Some(from) {
            e.last_heard_ms = e.last_heard_ms.max(at_ms);
        }
        // (`open`: the core still held the request when the answer came; an
        // answer to a forward it had timed out is dropped, and starts no wait.)
        if awaiting && open && e.last_req == Some(req) {
            e.last_heard_ms = e.last_heard_ms.max(at_ms);
            e.last_awaiting = Some(from);
            if let MutateOutcome::AwaitingArchive { gen, .. } = outcome {
                e.first_awaiting.get_or_insert((at_ms, *gen));
            }
        }
    }

    /// The end of the run. `in_doubt`: the ops that ended in doubt
    /// (`(node, rid, ..)`); `alive` and `linked` read the cluster at the end.
    pub fn findings(&self, o: &Oracles, end: &EndOfRun<'_>) -> Findings {
        let EndOfRun {
            log,
            in_doubt,
            operator_gave_up,
            converged,
            abandoned_at,
            abandon_bound_ms,
            abandon_read_window_ms,
            abandoned_non_stealable,
            abandon_run_floor_ms,
            alive,
            linked,
        } = *end;
        let mut f = Findings {
            i1r: self.i1r.lock().unwrap().clone(),
            barrier: self.barrier.lock().unwrap().clone(),
            peer_answers_checked: self.checked.load(Ordering::Relaxed),
            positions_recorded: self.recorded.load(Ordering::Relaxed),
            held_archive_answers: self.held_archive.load(Ordering::Relaxed),
            ..Findings::default()
        };
        let answers = self.answers.lock().unwrap().clone();
        // acked_in_log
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
        for a in &answers {
            if !seen.insert((a.rid, a.want)) {
                continue;
            }
            // What the operator gave up on purpose (`repair drop-held`, the
            // group's abandon) ends as the drop's refusal in the log, and
            // is neither a loss nor a replay.
            if operator_gave_up.contains(&a.rid) {
                continue;
            }
            if a.hold_epoch.is_some_and(|e| abandoned.contains(&e)) {
                continue;
            }
            if o.bucket.archive.outcome_as(a.rid, a.want).is_some() {
                continue;
            }
            if !converged && held_anywhere(o, a.rid, a.want) {
                continue;
            }
            let carried = o.bucket.archive.outcome_code(a.rid).map_or_else(
                || "nothing".to_string(),
                |(seq, code)| format!("{} (segment {seq})", super::oracle::describe_code(code)),
            );
            f.acked_in_log.push(format!(
                "acked_in_log: node {} answered rid {:?} ({}) to another node at t={} ms (row \
                 ({},{})), and the final log carries {carried}",
                a.answerer,
                a.rid,
                a.kind.name(),
                a.at_ms,
                a.origin.0,
                a.origin.1
            ));
        }
        // acked_never_replayed
        {
            let runs = o.peer_execs.lock().unwrap();
            let rolled = o.rolled_back_nodes.lock().unwrap();
            let mut seen: BTreeSet<Rid> = BTreeSet::new();
            for a in &answers {
                if !seen.insert(a.rid) || operator_gave_up.contains(&a.rid) {
                    continue;
                }
                // (A run before the answer was the one that never answered:
                // a power loss took it, and the op ran again, once.)
                let ran = runs
                    .get(&a.rid)
                    .map_or(0, |v| v.iter().filter(|r| r.at_ms > a.at_ms).count());
                let completions = log.completed.get(&a.rid).copied().unwrap_or(0);
                let queued = rolled.get(&a.rid).is_some_and(|n| !n.is_empty());
                if ran > 0 || completions > 1 || queued {
                    f.acked_never_replayed.push(format!(
                        "acked_never_replayed: rid {:?} was answered ({}) to another node by node {} \
                         at t={} ms, and was run again: {ran} peer run(s) after the answer, {completions} \
                         completion(s) in the log, rolled back or queued for replay at {:?}",
                        a.rid,
                        a.kind.name(),
                        a.answerer,
                        a.at_ms,
                        rolled.get(&a.rid)
                    ));
                }
            }
        }
        // no_eio_ran_nowhere
        {
            let sends = self.sends.lock().unwrap();
            let mut seen: BTreeSet<(NodeId, Rid)> = BTreeSet::new();
            for (node, rid, _, _) in in_doubt {
                if !seen.insert((*node, *rid)) {
                    continue;
                }
                let Some(s) = sends.get(&(*node, *rid)) else {
                    continue;
                };
                let Some(sender) = s.last_awaiting else {
                    continue;
                };
                if s.sent > 0 && s.not_run == s.sent && alive(sender) && linked(*node, sender) {
                    f.no_eio_ran_nowhere.push(format!(
                        "no_eio_ran_nowhere: node {node}'s op {rid:?} ended in doubt (EIO) with all {} \
                         send(s) answered without running, the last by node {sender} with \
                         AwaitingArchive; node {sender} is alive and linked to node {node} at the \
                         end",
                        s.sent
                    ));
                }
            }
        }
        // eio_after_awaiting
        {
            let sends = self.sends.lock().unwrap();
            let mut seen: BTreeSet<(NodeId, Rid)> = BTreeSet::new();
            let ends = self.ends.lock().unwrap();
            // Two narrowings, approved 2026-12-11, the ceiling stays 0:
            // (1) only an `AwaitingArchive` that answers the op's current
            // request counts (seed 131: a late reply to a superseded send
            // started no wait, spec 2.2.3 S10); (2) only an op whose
            // waited-for node answered it within a settle window plus F
            // before its end counts (seed 160: past that silence the end is
            // ADR-77's one-silent-window exit, which doubtfence closes).
            f.eio_after_awaiting = in_doubt
                .iter()
                .filter(|(node, rid, _, _)| {
                    seen.insert((*node, *rid))
                        && sends.get(&(*node, *rid)).is_some_and(|s| {
                            s.first_awaiting.is_some()
                                && ends.get(&(*node, *rid)).is_some_and(|end| {
                                    *end <= s.last_heard_ms.saturating_add(abandon_bound_ms)
                                })
                        })
                })
                .count();
        }
        // unsettled_eio_landed: the rid's COMPLETION is in the final log (a
        // refusal, which the settle's tombstone writes, is the fence holding,
        // not a landing); reported apart (the first renewal window after a
        // cut, handed to doubtfence), never a failure here.
        {
            let mut seen: BTreeSet<(NodeId, Rid)> = BTreeSet::new();
            f.unsettled_eio_landed = in_doubt
                .iter()
                .filter(|(node, rid, _, _)| {
                    seen.insert((*node, *rid))
                        && matches!(o.bucket.archive.outcome_code(*rid), Some((_, None)))
                })
                .count();
        }
        // abandon_ends_waits
        {
            let sends = self.sends.lock().unwrap();
            let ends = self.ends.lock().unwrap();
            for ((node, rid), s) in sends.iter() {
                let Some((first_ms, gen)) = s.first_awaiting else {
                    continue;
                };
                let Some(abandoned) = abandoned_at.get(&gen) else {
                    continue;
                };
                // The wait ends at the first final answer heard, or at the
                // client's reply when none was (an op that ended in doubt).
                let Some(end) = s
                    .settled_at
                    .into_iter()
                    .chain(ends.get(&(*node, *rid)).copied())
                    .min()
                else {
                    continue;
                };
                // (Ended before the abandon: the wait was not the abandon's.)
                if end <= *abandoned {
                    continue;
                }
                let from = first_ms.max(*abandoned);
                // The wait is over before the abandon could matter to it: a
                // late `AwaitingArchive` of a send the op had left behind.
                if end <= from {
                    continue;
                }
                // The bound counts from the first instant of a run in which
                // the requester reached a root in force (`Reach`: linked,
                // running, holding its lease) for a whole probe cycle: a
                // suspended or restarting root answers nothing, and a run
                // shorter than the cycle may fall between two probes. An
                // end with no such run was not a root's answer (`I4` judges
                // the ops that ended in doubt).
                // (A run shorter than the probe cycle is no run for this
                // oracle: the next one counts.)
                let floor = abandon_run_floor_ms;
                let mut at = from;
                let mut root_from = None;
                while at < end {
                    let Some((s, e)) = o.reach.root_run_for_a_row(*node, at, end) else {
                        break;
                    };
                    if e.saturating_sub(s) >= floor {
                        root_from = Some(s);
                        break;
                    }
                    at = e.max(at + 1);
                }
                let Some(root_from) = root_from else {
                    continue;
                };
                let from = from.max(root_from);
                let bound = abandon_bound_ms
                    + if abandoned_non_stealable.contains(&gen) {
                        abandon_read_window_ms
                    } else {
                        0
                    };
                if end > from + bound {
                    f.abandon_waits.push(format!(
                        "abandon_ends_waits: node {node}'s op {rid:?} heard AwaitingArchive of \
                         generation {gen} (first at t={first_ms} ms), the operator abandoned it at \
                         t={abandoned} ms, and its wait ended at t={end} ms: {} ms after \
                         max(first wait, abandon), more than a settle window plus F (plus a non-stealable stream's read window) ({bound} ms)",
                        end - from
                    ));
                }
            }
        }
        // positions_name_log_rows
        {
            let positions = self.positions.lock().unwrap();
            for p in positions.iter() {
                match o.bucket.archive.rid_at_origin(p.gen, p.idx) {
                    Some(rid) if rid == p.rid => {}
                    Some(rid) => f.positions.push(format!(
                        "positions_name_log_rows: node {} delivered the position ({},{}) at t={} ms \
                         when its journal held rid {:?} there, and the log's row at ({},{}) is \
                         rid {rid:?}",
                        p.answerer, p.gen, p.idx, p.at_ms, p.rid, p.gen, p.idx
                    )),
                    None if converged => f.positions.push(format!(
                        "positions_name_log_rows: node {} delivered the position ({},{}) at t={} ms \
                         when its journal held rid {:?} there, and the log has no row at ({},{})",
                        p.answerer, p.gen, p.idx, p.at_ms, p.rid, p.gen, p.idx
                    )),
                    None => {}
                }
            }
        }
        f
    }
}
