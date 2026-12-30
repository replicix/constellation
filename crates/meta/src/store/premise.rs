//! What an execution in a delegation stream rests on (ADR-55).
//!
//! A stream row can be answered as soon as it is journaled here, and it
//! outlives this node's root tenure. A row this node appended as the root for
//! another delegate does not, nor does a row of the root's own outside every
//! stream: a deposition strands them until they are in the log. So no stream
//! row may be journaled on one.

use super::local::{
    decode_journal_origin_key, decode_tx_key, deleg_idx_key, deleg_log_idx_key, get_journal_tx,
    get_journal_tx_head, journal_origin_key, journal_origins_from, journal_records, tx_key,
    JournalTxHead,
};
use super::{journal, kv_get_tx, Meta};
use crate::error::MetaError;
use crate::mutate::MutateOp;
use crate::replay::{NamePrefix, TouchSet};
use crate::rid::Rid;
use crate::session::{JournalPos, Position};
use constellation_fs_core::types::ROOT_INO;
use fjall::Readable;
use std::collections::{BTreeMap, HashSet};

/// Whether a stream row may be journaled now ([`Meta::stream_premise`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamPremise {
    Holds,
    /// It rests on a row of this root's journal no proof covers yet: it waits.
    Unproven,
    /// This replica does not hold what the `deps` name (a strand took it
    /// back, or it has not arrived): it waits.
    Absent,
    /// The `deps` name a row its generation ended without.
    Lost,
}

/// An unshipped row of this root's journal outside the streams held here.
enum Cause<'a> {
    /// A row of another delegate's stream, appended here.
    Append,
    /// A transaction of the root's own journal, outside every stream.
    Root(&'a [(u64, crate::LogRecord)]),
}

/// A transaction of this root's own journal: its first seq and its tenure.
#[derive(Clone, Copy)]
struct RootRow {
    first: u64,
    epoch: u64,
}

/// A change of the root's own that a strand took back
/// ([`Meta::stranded_causes`]).
#[derive(Clone, Copy, Debug)]
pub(crate) struct TakenBack {
    rid: Rid,
    /// The first journal seq after the strand: a row from there on is
    /// journaled on the state without the change (the strand's transaction, or
    /// one after it, holds the row).
    gone_from: u64,
    /// Once the log has its refusal: that row's journal seq in the change's own
    /// tenure ([`Meta::note_shipped_taken_back_tx`]). `u64::MAX`, past every op
    /// of the tenure, for a refusal that is not known to be such a row.
    refused_at: Option<u64>,
}

/// The log refused `rid`, or ran it: noted in the changes of one tenure.
/// `refused_at` gives the refusal's seq in that tenure, if it is known.
fn decide_taken_back(
    rows: &mut BTreeMap<u64, TakenBack>,
    rid: Rid,
    refused: bool,
    refused_at: impl Fn(&TakenBack) -> Option<u64>,
) {
    if !refused {
        rows.retain(|_, change| change.rid != rid || change.refused_at.is_some());
        return;
    }
    for change in rows.values_mut() {
        if change.rid == rid && change.refused_at.is_none() {
            change.refused_at = Some(refused_at(change).unwrap_or(u64::MAX));
        }
    }
}

/// The oldest unshipped row ops of a held stream may wait for
/// ([`Meta::oldest_cause`]), for a person to find.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CauseRow {
    pub seq: u64,
    pub rid: Option<Rid>,
    /// The inodes it changed, and those of the names it changed.
    pub inos: Vec<u64>,
}

/// The one choice of the rows an op of this node's own waits for because its
/// client may have *seen* them (ADR-101). (What an op's `deps` name for another
/// reason, and the rows on its own keys, are waited for whatever this says.)
///
/// Every row that shows a client anything counts, whoever wrote it: a program
/// here can read another node's row before the log has it. Once no read here
/// returns such a row (ADR-102), the rows of this node's own programs are
/// enough, those another delegate ran for them included: the choice is then the
/// row's rid, and the `deps` of an own op must not name the other rows either
/// (`Core::fresh_deps`).
fn may_have_been_seen(cause: Cause<'_>) -> bool {
    match cause {
        Cause::Append => true,
        // (A refusal or a record of the lease's shows no client anything.)
        Cause::Root(rows) => changes_a_name(rows.iter().map(|(_, rec)| rec)),
    }
}

/// How an execution is judged at the store's writer lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AppendGuard {
    /// Any append not in the log refuses it: a thread that is not the core's
    /// may have read a row its `deps` do not name yet.
    Any,
    /// The appends its `deps` name and those its op touches; the group holds
    /// the journal through `group_through`.
    Core { group_through: u64 },
    /// Fault injection for the simulation's negative control.
    #[cfg(any(test, feature = "test-util"))]
    Off,
}

thread_local! {
    static GUARD: std::cell::Cell<Option<AppendGuard>> = const { std::cell::Cell::new(None) };
}

/// How the calls of this thread are judged while it lives.
#[must_use]
pub struct AppendGuardScope {
    prev: Option<AppendGuard>,
}

impl AppendGuardScope {
    /// The core's executions, whose `deps` name every append that was here
    /// when the op was submitted ([`Meta::unshipped_append_tips`]).
    /// `group_through`: the last journal seq the root's group holds under its
    /// own tenure (0: none). Refused, the call returns
    /// [`MetaError::PremiseNotMet`] with the reason.
    pub fn core(group_through: u64) -> Self {
        Self::set(AppendGuard::Core { group_through })
    }

    pub(crate) fn any() -> Self {
        Self::set(AppendGuard::Any)
    }

    /// Fault injection for the simulation's negative control
    /// (`Config::skip_deleg_dep_wait`): nothing is judged. A build without
    /// `test-util` has no such switch: there it is the strict rule.
    pub fn off() -> Self {
        #[cfg(any(test, feature = "test-util"))]
        return Self::set(AppendGuard::Off);
        #[cfg(not(any(test, feature = "test-util")))]
        Self::any()
    }

    fn set(guard: AppendGuard) -> Self {
        AppendGuardScope {
            prev: GUARD.with(|c| c.replace(Some(guard))),
        }
    }
}

impl Drop for AppendGuardScope {
    fn drop(&mut self) {
        GUARD.with(|c| c.set(self.prev));
    }
}

impl Meta {
    /// Whether a row of stream `gen` that depends on `deps`, and that runs
    /// `op`, may be journaled now. The one rule: the core asks it before it
    /// runs or parks an op, and the store again under its writer lock
    /// (`Meta::begin_local`), whoever executes.
    ///
    /// Everything the op rests on must be in the log. A row of another
    /// delegate's stream is *in the log* when this replica's index of the
    /// stream has reached it and no append of it is left unshipped in this
    /// journal: the append itself raises the index, and a strand takes the
    /// row out of the journal and lowers the index in one transaction, so
    /// neither says it alone. (An append this root's group holds counts too:
    /// `group_through`.) The op rests on
    /// - what its `deps` name. They name every append that was here when the
    ///   op was submitted ([`Self::unshipped_append_tips`]): a row is
    ///   readable only once it is applied, so its client can have read those;
    /// - an append `op` touches, however new: a subtree that came back from
    ///   another stream, its last rows not shipped;
    /// - this root's own rows outside every stream through `deps.pending`: a
    ///   deposition takes them back as it does an append. Those of a tenure
    ///   that is over, whatever the op names: no more are added to them, and
    ///   until the strand has run they are as visible as before.
    ///
    /// A newer append it neither names nor touches does not hold it, so a
    /// peer that never stops writing does not either.
    ///
    /// # Errors
    /// A store read that failed; the caller must not execute.
    pub fn stream_premise(
        &self,
        gen: u64,
        deps: &Position,
        op: Option<&MutateOp>,
        group_through: u64,
    ) -> Result<StreamPremise, MetaError> {
        if self.deps_lost_deps(deps) {
            return Ok(StreamPremise::Lost);
        }
        // (A strand lowers the session's index before it commits, under the
        // writer lock: a row it took back is not reached here.)
        if !self.reaches_streams_deps(deps) {
            return Ok(StreamPremise::Absent);
        }
        // (Taken before the snapshot: a row journaled since is a later row.)
        let nothing_pending = !self.causes_pending();
        let r = self.db.read_tx();
        // Under a root tenure the streams of others come by appends only, and
        // the store's own index says which are here: raised by an append or
        // by the log, lowered in the strand's transaction.
        if self.holder_epoch() != 0 {
            for (g, idx) in deps.streams.iter() {
                if g == gen || idx == 0 || self.session().void_cut(g).is_some() {
                    continue;
                }
                let read = |key: String| -> Result<u64, MetaError> {
                    Ok(kv_get_tx(&r, &self.local, &key)?
                        .and_then(|v| v.parse::<u64>().ok())
                        .unwrap_or(0))
                };
                if read(deleg_log_idx_key(g))? < idx && read(deleg_idx_key(g))? < idx {
                    return Ok(StreamPremise::Absent);
                }
            }
        }
        if nothing_pending {
            return Ok(StreamPremise::Holds);
        }
        let acked = journal::acked_watermark(&r, &self.local)?;
        let proven = acked.max(group_through);
        if let Some(row) = self.oldest_root_change(&r, acked, group_through)? {
            let epoch = self.holder_epoch();
            let named = (deps.pending).is_some_and(|at| at.epoch == epoch && row.first <= at.jseq);
            if named || row.epoch != epoch {
                return Ok(StreamPremise::Unproven);
            }
        }
        // (The tip is an upper bound, rebuilt from the journal at open.)
        if self.holder_append_tip() <= proven || self.append_rule_off() {
            return Ok(StreamPremise::Holds);
        }
        let mut keys: Option<TouchSet> = None;
        let mut after = 0;
        while let Some(g) = next_origin_gen(&r, self, after)? {
            after = g;
            if g == gen {
                continue;
            }
            // (One seek past what the applied log carries.)
            let from = self.session().shipped_idx(g).saturating_add(1);
            for row in journal_origins_from(&r, self, g, from)? {
                let (idx, first) = row?;
                let Some(head) = get_journal_tx_head(&r, self, first)?.filter(|h| h.appended)
                else {
                    continue;
                };
                if head.last <= proven {
                    continue;
                }
                if deps.streams.get(g).is_some_and(|named| idx <= named) {
                    return Ok(StreamPremise::Unproven);
                }
                let Some(op) = op else {
                    break;
                };
                let keys = match &mut keys {
                    Some(keys) => keys,
                    none => none.insert(self.touch_set_of_op(&r, op)?),
                };
                let rows = journal_records(&r, self, first, head.last)?;
                if TouchSet::from_records(rows.iter().map(|(_, rec)| rec)).overlaps(keys) {
                    return Ok(StreamPremise::Unproven);
                }
            }
        }
        Ok(StreamPremise::Holds)
    }

    /// The oldest row of the root's own journal, outside every stream, that
    /// changed a name or an inode and that neither the log (`acked`) nor the
    /// root's group (`group_through`) has. (The others, a refusal or a record of
    /// the lease's, show no client anything.)
    fn oldest_root_change(
        &self,
        r: &impl Readable,
        acked: u64,
        group_through: u64,
    ) -> Result<Option<RootRow>, MetaError> {
        use std::sync::atomic::Ordering::Relaxed;
        if self.journal_root_bound() <= acked.max(group_through) || self.root_change_rule_off() {
            return Ok(None);
        }
        // What an earlier look found free of such rows stays free: a committed
        // seq is not used twice. What only the group holds was not looked at,
        // and counts again once the group's proof is gone.
        let clear = acked.max(self.root_changes_clear.load(Relaxed));
        let from = clear.max(group_through);
        let remember = |through: u64| {
            if from == clear {
                self.root_changes_clear.fetch_max(through, Relaxed);
            }
        };
        let tip = journal::max_seq(r, &self.journal_ks, &self.local)?;
        if from >= tip {
            return Ok(None);
        }
        for guard in r.range(&self.journal_tx, tx_key(from + 1)..=tx_key(tip)) {
            let (key, row) = guard.into_inner()?;
            let head: JournalTxHead = postcard::from_bytes(&row)?;
            if head.gen != 0 {
                continue;
            }
            let first = decode_tx_key(&key)?;
            let rows = journal_records(r, self, first, head.last.max(first))?;
            if may_have_been_seen(Cause::Root(&rows)) {
                remember(first - 1);
                let epoch = head.epoch;
                return Ok(Some(RootRow { first, epoch }));
            }
        }
        remember(tip);
        Ok(None)
    }

    /// The journal position an op submitted outside a tenure rests on: this
    /// node's last tenure left rows of its own that are not in the log and are
    /// still visible. `None`: it left none. (One load while nothing is pending.)
    ///
    /// # Errors
    /// A store read that failed.
    pub fn past_tenure_position(&self) -> Result<Option<JournalPos>, MetaError> {
        if !self.causes_pending() {
            return Ok(None);
        }
        super::read_faults::check("past tenure position")?;
        let r = self.db.read_tx();
        let acked = journal::acked_watermark(&r, &self.local)?;
        let jseq = journal::max_seq(&r, &self.journal_ks, &self.local)?;
        let row = self.oldest_root_change(&r, acked, 0)?;
        Ok(row.map(|row| JournalPos {
            epoch: row.epoch,
            jseq,
        }))
    }

    /// Whether a change of this node's own journal that a strand took back has
    /// not returned yet, ahead of the op `rid` if that is one itself. It was
    /// visible before the strand, so whoever submits an op here may have seen it,
    /// on whatever keys. It waits in one of two places, both on disk:
    /// - the replay queue, until it has an outcome (not an entry a live stream
    ///   brings again, nor a refused one, nor the placeholder of another node's
    ///   row an operator dropped);
    /// - the member copy, if its answer was to wait for a commit: until it is back
    ///   as for a read of its keys ([`Self::member_copy_touches`]).
    ///
    /// Two loads while there is none, and one counter more until the next op of a
    /// stream held here is journaled after the last was decided.
    ///
    /// # Errors
    /// A store read that failed.
    pub fn taken_back_ahead(&self, rid: Option<Rid>) -> Result<bool, MetaError> {
        Ok(self.oldest_taken_back(rid)?.is_some())
    }

    fn oldest_taken_back(&self, rid: Option<Rid>) -> Result<Option<CauseRow>, MetaError> {
        use std::sync::atomic::Ordering::SeqCst;
        if self.root_change_rule_off() {
            return Ok(None);
        }
        if let Some((seq, rid, inos)) = self.root_row_held(rid) {
            return Ok(Some(CauseRow { seq, rid, inos }));
        }
        if !self.replays_queued.load(SeqCst) || self.undecided_replays()? == 0 {
            return Ok(None);
        }
        #[cfg(any(test, feature = "test-util"))]
        self.queue_looks.fetch_add(1, SeqCst);
        self.undecided_replay(rid)
    }

    fn undecided_replay(&self, rid: Option<Rid>) -> Result<Option<CauseRow>, MetaError> {
        let snap = self.queue_snapshot()?;
        let own = rid.and_then(|rid| snap.entries.iter().position(|e| e.rid == rid));
        for (i, e) in snap
            .entries
            .iter()
            .enumerate()
            .take(own.unwrap_or(usize::MAX))
        {
            if e.is_undecided_own_change() && self.completed_outcome(e.rid)?.is_none() {
                let keys = snap.keys_of(i, &|_, _| None);
                let mut inos: Vec<u64> = keys.inos.iter().copied().collect();
                inos.sort_unstable();
                return Ok(Some(CauseRow {
                    seq: e.queue_seq,
                    rid: Some(e.rid),
                    inos,
                }));
            }
        }
        Ok(None)
    }

    /// How many changes of this node's own wait in the replay queue: one
    /// counter, not a look at the queue.
    pub(crate) fn undecided_replays(&self) -> Result<u64, MetaError> {
        super::read_faults::check("replay queue count")?;
        super::counter_get(
            &self.db.read_tx(),
            &self.local,
            super::KV_UNDECIDED_REPLAY_COUNT,
        )
    }

    /// No such change waits any more: the next look is one load. Called with the
    /// writer lock held, so none is on its way into the queue.
    fn forget_decided_replays(&self) -> Result<(), MetaError> {
        use std::sync::atomic::Ordering::SeqCst;
        if self.replays_queued.load(SeqCst) && self.undecided_replays()? == 0 {
            self.replays_queued.store(false, SeqCst);
        }
        Ok(())
    }

    /// A strand took back this node's row `rid` at journal seq `first`, outside
    /// every stream and journaled in tenure `epoch`, which the log does not have.
    /// `next`: the journal seq the strand's transaction would hand out now.
    pub(crate) fn note_root_row_stranded(
        &self,
        epoch: u64,
        (first, next): (u64, u64),
        rid: Rid,
        rows: &[crate::LogRecord],
    ) {
        if !changes_a_name(rows.iter()) || self.root_change_rule_off() {
            return;
        }
        let mut stranded = self.root_changes_stranded.lock().unwrap();
        let row = TakenBack {
            rid,
            gone_from: next,
            refused_at: None,
        };
        stranded.entry(epoch).or_default().insert(first, row);
        // (No op waits through as many tenures.)
        while stranded.len() > 8 {
            stranded.pop_first();
        }
        self.root_changes_were_stranded
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// The rows `seqs` are in the log (before they go): what they say of a
    /// change a strand took back in this tenure is decided. Here, not at the next
    /// look at it: only a row still in the journal says which tenure its seq
    /// belongs to. (What was taken back in an earlier tenure is lost to every op
    /// that names it: the next look says so.) One load while no strand took any.
    pub(crate) fn note_shipped_taken_back_tx(
        &self,
        r: &impl Readable,
        seqs: &[u64],
    ) -> Result<(), MetaError> {
        use crate::LogRecord;
        if !self.any_taken_back() {
            return Ok(());
        }
        let epoch = self.holder_epoch();
        let mut stranded = self.root_changes_stranded.lock().unwrap();
        let undecided = |rows: &&mut BTreeMap<u64, TakenBack>| {
            rows.values().any(|change| change.refused_at.is_none())
        };
        let Some(rows) = stranded.get_mut(&epoch).filter(undecided) else {
            return Ok(());
        };
        for seq in seqs {
            crate::store::read_faults::check("taken back outcome")?;
            let Some(v) = r.get(&self.journal_ks, journal::seq_key(*seq))? else {
                continue;
            };
            let (rid, refused) = match LogRecord::from_postcard(&v)? {
                LogRecord::Refused { rid, .. } => (rid, true),
                // (It never runs again: gone for good, as if refused.)
                LogRecord::Unvouched { rid } => (rid, true),
                LogRecord::Completed { rid } => (rid, false),
                _ => continue,
            };
            let tenure = super::local::tx_head_at(r, self, *seq)?.map(|(_, head)| head.epoch);
            decide_taken_back(rows, rid, refused, |change| {
                (tenure == Some(epoch) && *seq >= change.gone_from).then_some(*seq)
            });
        }
        Ok(())
    }

    /// The outcome `row` of `rid`, which the log has, is trimmed: what it says
    /// of a change a strand took back is noted, or an op would wait for it for
    /// good.
    pub(crate) fn note_taken_back_trimmed(&self, rid: Rid, row: &[u8]) -> Result<(), MetaError> {
        use super::inbox::CompletedOutcome;
        if !self.any_taken_back() {
            return Ok(());
        }
        let refused = matches!(
            super::inbox::decode_outcome(row)?,
            CompletedOutcome::Refused { .. }
        );
        for rows in self.root_changes_stranded.lock().unwrap().values_mut() {
            decide_taken_back(rows, rid, refused, |_| None);
        }
        Ok(())
    }

    fn any_taken_back(&self) -> bool {
        self.root_changes_were_stranded
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Whether every change of this root's own that an op submitted at
    /// `rests_on` reaches and that a strand took back is there again: in the
    /// log, by its rid, or in stream `gen` itself. `Absent` until then; `Lost`
    /// once the log refused one, for an op from before the refusal. Every later
    /// op of the tenure names the change too (the position is a watermark), and
    /// rests on the state without it.
    ///
    /// `replay`: the op is that entry of the replay queue. It does not wait for
    /// itself, nor for a change queued behind it: those run after it. It runs even
    /// if a change is `Lost`, so first it waits for the others.
    /// (One load while no strand took any.)
    ///
    /// # Errors
    /// A store read that failed.
    pub fn stranded_causes(
        &self,
        gen: u64,
        rests_on: Option<JournalPos>,
        replay: Option<Rid>,
    ) -> Result<StreamPremise, MetaError> {
        use super::inbox::CompletedOutcome;
        let Some(at) = rests_on.filter(|_| self.any_taken_back()) else {
            return Ok(StreamPremise::Holds);
        };
        // The rids queued at the replay's entry or behind it, and not ahead of it
        // too: one whose row is not committed yet is still at its old place. (Read
        // before the lock below, which a strand takes in its transaction.)
        let mut not_ahead = HashSet::new();
        if replay.is_some() {
            let queue = self.queue_snapshot()?;
            let entries = &queue.entries;
            let own = entries.iter().position(|e| Some(e.rid) == replay);
            let (ahead, rest) = entries.split_at(own.unwrap_or(entries.len()));
            not_ahead.extend(rest.iter().map(|e| e.rid));
            for e in ahead {
                not_ahead.remove(&e.rid);
            }
        }
        let mut stranded = self.root_changes_stranded.lock().unwrap();
        let Some(rows) = stranded.get_mut(&at.epoch) else {
            return Ok(StreamPremise::Holds);
        };
        let mut premise = StreamPremise::Holds;
        let mut lost = false;
        let mut back = Vec::new();
        for (first, row) in rows.range_mut(..=at.jseq) {
            if row.refused_at.is_none() {
                let outcome = self.completed_outcome(row.rid)?;
                // (An outcome whose row is not in this journal is the log's.)
                match (outcome, self.outcome_row(row.rid)?) {
                    (Some(CompletedOutcome::Refused { .. }), None) => {
                        // (Not by a ship of this node's.)
                        row.refused_at = Some(u64::MAX);
                    }
                    (Some(CompletedOutcome::Executed { .. }), None) => back.push(*first),
                    (Some(CompletedOutcome::Executed { .. }), Some(row)) if row.gen == gen => {}
                    _ if not_ahead.contains(&row.rid) => {}
                    _ => premise = StreamPremise::Absent,
                }
            }
            if row.refused_at.is_some_and(|refused| at.jseq < refused) {
                if replay.is_none() {
                    return Ok(StreamPremise::Lost);
                }
                lost = true;
            }
        }
        for first in back {
            rows.remove(&first);
        }
        if lost && premise == StreamPremise::Holds {
            premise = StreamPremise::Lost;
        }
        Ok(premise)
    }

    /// Whether the log has every row of this node's journal that an op of a
    /// stream held here could rest on: the appends, and the root's own changes.
    /// While it has not (or that cannot be read), such an op is not for the fast
    /// path: the core orders it ([`Self::stream_premise`]). An early look; the
    /// store judges again under its writer lock. A change a strand took back
    /// counts until it is back ([`Self::may_have_taken_back`]).
    ///
    /// With nothing pending it costs three loads.
    pub fn stream_causes_shipped(&self) -> bool {
        (!self.causes_pending() || self.look_for_causes().is_ok_and(|left| !left))
            && !self.may_have_taken_back()
    }

    /// The early form of [`Self::taken_back_ahead`], which never looks at the
    /// queue itself: a change that ran again counts until its entry is gone, and
    /// what cannot be read counts.
    fn may_have_taken_back(&self) -> bool {
        !self.root_change_rule_off()
            && (self.root_row_held(None).is_some()
                || self
                    .replays_queued
                    .load(std::sync::atomic::Ordering::SeqCst)
                    && self.undecided_replays().map_or(true, |left| left != 0))
    }

    /// The oldest row that keeps [`Self::stream_causes_shipped`] false (`None`:
    /// there is none). For `status` and a warning: it reads the journal.
    ///
    /// # Errors
    /// A store read that failed.
    pub fn oldest_cause(&self) -> Result<Option<CauseRow>, MetaError> {
        super::read_faults::check("oldest cause")?;
        if let Some(row) = self.oldest_taken_back(None)? {
            return Ok(Some(row));
        }
        if !self.causes_pending() {
            return Ok(None);
        }
        let r = self.db.read_tx();
        let proven = journal::acked_watermark(&r, &self.local)?;
        for guard in r.range(&self.journal_tx, tx_key(proven + 1)..) {
            let (key, row) = guard.into_inner()?;
            let head: JournalTxHead = postcard::from_bytes(&row)?;
            if head.gen != 0 && !head.appended {
                continue;
            }
            let seq = decode_tx_key(&key)?;
            let rows = journal_records(&r, self, seq, head.last.max(seq))?;
            let cause = if head.appended {
                Cause::Append
            } else {
                Cause::Root(&rows)
            };
            if !may_have_been_seen(cause) {
                continue;
            }
            let keys = TouchSet::from_records(rows.iter().map(|(_, rec)| rec));
            let mut inos: Vec<u64> = keys.inos.iter().copied().collect();
            inos.sort_unstable();
            return Ok(Some(CauseRow {
                seq,
                rid: get_journal_tx(&r, self, seq)?.and_then(|row| row.rid),
                inos,
            }));
        }
        Ok(None)
    }

    /// Whether this node's journal may have an unshipped row an op of a stream
    /// held here could rest on: one load.
    fn causes_pending(&self) -> bool {
        self.causes_tip.load(std::sync::atomic::Ordering::SeqCst) != 0
    }

    /// A row that could be such a cause gets journal seq `first`: called with
    /// the writer lock held (or at the open), before the row is committed.
    pub(crate) fn note_possible_cause(&self, first: u64) {
        self.causes_tip
            .fetch_max(first, std::sync::atomic::Ordering::SeqCst);
    }

    /// Whether such a row is left. None: the next look is one load again, until
    /// another is journaled.
    fn look_for_causes(&self) -> Result<bool, MetaError> {
        use std::sync::atomic::Ordering::SeqCst;
        #[cfg(any(test, feature = "test-util"))]
        self.cause_looks.fetch_add(1, SeqCst);
        let tip = self.causes_tip.load(SeqCst);
        let r = self.db.read_tx();
        let proven = journal::acked_watermark(&r, &self.local)?;
        // (Also between two tenures: the rows of the last one are still visible.)
        if self.holder_append_tip() > proven && may_have_been_seen(Cause::Append)
            || self.oldest_root_change(&r, proven, 0)?.is_some()
        {
            return Ok(true);
        }
        // Only if the snapshot has the row the tip was raised for (or its
        // strand): one between its raise and its commit is not in it. A later
        // raise is a higher seq, and the exchange fails.
        if journal::peek_next_seq(&r, &self.local)? > tip {
            let _ = self.causes_tip.compare_exchange(tip, 0, SeqCst, SeqCst);
        }
        Ok(false)
    }

    /// The keys `op` reads or writes, with the inodes it takes away or moves
    /// looked up in the snapshot `r`.
    ///
    /// # Errors
    /// A name that could not be read: the keys are not known.
    fn touch_set_of_op(&self, r: &impl Readable, op: &MutateOp) -> Result<TouchSet, MetaError> {
        let failed = std::cell::Cell::new(None);
        let keys = TouchSet::from_op_in_names(
            op,
            &|parent, name| {
                super::read_faults::check("op keys")
                    .and_then(|()| self.child_ino_at(r, parent, name))
                    .unwrap_or_else(|error| {
                        failed.set(Some(error));
                        None
                    })
            },
            &|ino, limit| {
                if limit == 0 || ino == ROOT_INO || !self.delegations_any() {
                    return NamePrefix::none();
                }
                super::read_faults::check("op keys")
                    .and_then(|()| self.names_prefix_at(r, ino, limit))
                    .unwrap_or_else(|error| {
                        failed.set(Some(error));
                        NamePrefix::none()
                    })
            },
        );
        failed.take().map_or(Ok(keys), Err)
    }

    /// The highest stream index of each generation this node appended as the
    /// root and has not shipped, without those `held` says it executes
    /// itself. An op submitted now depends on them, whatever the session
    /// names: its client can have read each of those rows.
    ///
    /// # Errors
    /// A store read that failed.
    pub fn unshipped_append_tips(
        &self,
        held: &dyn Fn(u64) -> bool,
    ) -> Result<Vec<(u64, u64)>, MetaError> {
        if !self.causes_pending() || self.appends_shipped() {
            return Ok(Vec::new());
        }
        let r = self.db.read_tx();
        let floor = journal::acked_watermark(&r, &self.local)?;
        let mut tips = Vec::new();
        let mut after = 0;
        while let Some(g) = next_origin_gen(&r, self, after)? {
            after = g;
            // (The log ended the stream: a row past its cut is void, as in
            // the session's own `deps`.)
            let cut = self.session().void_cut(g).unwrap_or(u64::MAX);
            if held(g) || cut == 0 {
                continue;
            }
            let rows = journal_origin_key(g, 0, 0)..=journal_origin_key(g, u64::MAX, u64::MAX);
            for guard in r.range(&self.journal_origin, rows).rev() {
                let (_, idx, first) = decode_journal_origin_key(&guard.key()?)?;
                if first <= floor {
                    continue;
                }
                if get_journal_tx_head(&r, self, first)?.is_some_and(|h| h.appended)
                    && may_have_been_seen(Cause::Append)
                {
                    tips.push((g, idx.min(cut)));
                    break;
                }
            }
        }
        Ok(tips)
    }

    /// Fault injection for the simulation's negative control: whether
    /// unproven appends are not looked at.
    #[cfg(any(test, feature = "test-util"))]
    fn append_rule_off(&self) -> bool {
        self.append_rule_off
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(not(any(test, feature = "test-util")))]
    fn append_rule_off(&self) -> bool {
        false
    }

    /// Fault injection for the simulation's negative controls: whether the
    /// root's own unshipped changes are not looked at.
    #[cfg(any(test, feature = "test-util"))]
    fn root_change_rule_off(&self) -> bool {
        self.append_rule_off()
            || self
                .root_change_rule_off
                .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(not(any(test, feature = "test-util")))]
    fn root_change_rule_off(&self) -> bool {
        false
    }

    /// Tests only: the next call of the core's is refused at the write, as if
    /// its premise had changed since the core judged it.
    #[cfg(any(test, feature = "test-util"))]
    pub fn refuse_next_premise_for_tests(&self) {
        self.premise_refused_once
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Tests only: take the rule out of this store.
    #[cfg(any(test, feature = "test-util"))]
    pub fn set_append_rule_off_for_tests(&self) {
        self.append_rule_off
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Tests only: leave the root's own unshipped changes out of the rule.
    #[cfg(any(test, feature = "test-util"))]
    pub fn set_root_change_rule_off_for_tests(&self) {
        self.root_change_rule_off
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// The rule at the journaling, with the writer lock held. Refused
    /// unwritten: a call of the core's with the reason
    /// ([`MetaError::PremiseNotMet`]), any other [`MetaError::NotAdmitted`]
    /// (the core orders the op). A row that comes without its op, and is not
    /// one that runs none (`PendingDelegate::set_without_op`), is refused.
    pub(crate) fn check_stream_premise_at_write(
        &self,
        gen: u64,
        deps: &Position,
        op: Option<&MutateOp>,
    ) -> Result<(), MetaError> {
        self.forget_decided_replays()?;
        // No scope: nobody vouched for the op's `deps`, the strict rule.
        let guard = GUARD.with(|c| c.get()).unwrap_or(AppendGuard::Any);
        let Some(op) = op else {
            return Err(MetaError::NotAdmitted);
        };
        let holds = match guard {
            #[cfg(any(test, feature = "test-util"))]
            AppendGuard::Off => true,
            AppendGuard::Any => {
                (self.append_rule_off() || self.stream_causes_shipped())
                    && self.stream_premise(gen, deps, Some(op), 0)? == StreamPremise::Holds
            }
            #[cfg(any(test, feature = "test-util"))]
            AppendGuard::Core { .. }
                if (self.premise_refused_once)
                    .swap(false, std::sync::atomic::Ordering::Relaxed) =>
            {
                return Err(MetaError::PremiseNotMet(StreamPremise::Unproven));
            }
            AppendGuard::Core { group_through } => {
                // (Evidence that cannot be read is absent, as in the core's own
                // check: the op waits, and no refusal is journaled for it.)
                let premise = self.stream_premise(gen, deps, Some(op), group_through);
                match premise.unwrap_or_else(|error| {
                    tracing::warn!(gen, %error, "an op's premise cannot be read; it waits");
                    StreamPremise::Absent
                }) {
                    StreamPremise::Holds => true,
                    why => return Err(MetaError::PremiseNotMet(why)),
                }
            }
        };
        if holds {
            Ok(())
        } else {
            Err(MetaError::NotAdmitted)
        }
    }
}

/// Whether the transaction `rows` changed a name or an inode.
fn changes_a_name<'a>(rows: impl Iterator<Item = &'a crate::LogRecord>) -> bool {
    let keys = TouchSet::from_records(rows);
    !keys.dentries.is_empty() || !keys.inos.is_empty()
}

/// The lowest delegation generation above `after` with a row in the journal.
fn next_origin_gen(r: &impl Readable, meta: &Meta, after: u64) -> Result<Option<u64>, MetaError> {
    let Some(from) = after.checked_add(1) else {
        return Ok(None);
    };
    match r
        .range(&meta.journal_origin, journal_origin_key(from, 0, 0)..)
        .next()
    {
        Some(guard) => Ok(Some(decode_journal_origin_key(&guard.key()?)?.0)),
        None => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::locks::LockTag;
    use crate::rid::Rid;
    use crate::{LogRecord, MetaStore};
    use constellation_types::clock::Now;
    use constellation_types::Code;

    const OWN: u64 = 5;
    const FAR: u64 = 9;
    const FAR_INO: u64 = (2 << 40) | 1;

    fn deps(gen: u64, idx: u64) -> Position {
        let mut p = Position::ZERO;
        assert!(p.streams.raise(gen, idx));
        p
    }

    fn rid(node: u64, seq: u64) -> Rid {
        Rid {
            node,
            incarnation: 1,
            seq,
        }
    }

    /// The root's append of row 1 of node 2's stream. The session is not
    /// told (`apply_delegate_tx` leaves that to its caller).
    fn append(meta: &Meta) {
        meta.set_holder_epoch(1);
        let far = rid(2, 1);
        let row = [
            LogRecord::Create {
                parent: ROOT_INO,
                name: "far".into(),
                ino: FAR_INO,
                mode: 0o644,
                uid: 0,
                gid: 0,
                time_ns: 5,
            },
            LogRecord::Completed { rid: far },
        ];
        assert!(meta
            .apply_delegate_tx(&row, Some(far), FAR, 1, Position::ZERO)
            .unwrap());
    }

    fn append_at(meta: &Meta, gen: u64, idx: u64) {
        let far = rid(gen, idx);
        let row = [LogRecord::Completed { rid: far }];
        assert!(meta
            .apply_delegate_tx(&row, Some(far), gen, idx, Position::ZERO)
            .unwrap());
    }

    fn create(seq: u64) -> MutateOp {
        MutateOp::Create {
            parent: ROOT_INO,
            name: format!("own-{seq}"),
            ino: (1 << 40) | seq,
            mode: 0o644,
            uid: 0,
            gid: 0,
        }
    }

    fn run(meta: &Meta, op: &MutateOp, seq: u64, deps: Position) -> Result<u64, MetaError> {
        meta.delegate_execute(
            op,
            Some(rid(1, seq)),
            OWN,
            deps,
            &LockTag::NONE,
            Now::same(0),
        )
        .map(|(_, idx)| idx)
    }

    /// A row that is readable before the session names it: an op that does
    /// not name it either is refused at the write, by anyone but the core.
    #[test]
    fn a_row_the_op_does_not_name_refuses_it_at_the_write() {
        let meta = Meta::open_in_memory().unwrap();
        append(&meta);
        let tip = meta.journal_tip().unwrap();
        let early = run(&meta, &create(1), 1, Position::ZERO);
        assert!(matches!(early, Err(MetaError::NotAdmitted)), "{early:?}");
        assert_eq!(meta.journal_tip().unwrap(), tip, "nothing is written");
        assert!(meta.lookup(ROOT_INO, "own-1").unwrap().is_none());
        meta.ack_journal(tip).unwrap();
        assert_eq!(run(&meta, &create(1), 1, Position::ZERO).unwrap(), 1);
    }

    /// The core's calls: an append the op names or touches refuses it, one it
    /// does neither with does not, and one its group holds never does.
    #[test]
    fn the_cores_call_is_judged_by_what_the_op_names_and_touches() {
        let meta = Meta::open_in_memory().unwrap();
        append(&meta);
        meta.session().note_stream(FAR, 1);
        let tip = meta.journal_tip().unwrap();
        let chmod = MutateOp::Setattr {
            ino: FAR_INO,
            mode: Some(0o600),
            uid: None,
            gid: None,
            size: None,
            atime_ns: None,
            mtime_ns: None,
        };
        {
            let _core = AppendGuardScope::core(tip - 1);
            for (op, deps) in [(&create(1), deps(FAR, 1)), (&chmod, Position::ZERO)] {
                let r = run(&meta, op, 1, deps);
                assert!(
                    matches!(r, Err(MetaError::PremiseNotMet(StreamPremise::Unproven))),
                    "{op:?}: {r:?}"
                );
            }
            assert_eq!(run(&meta, &create(2), 2, Position::ZERO).unwrap(), 1);
        }
        let _core = AppendGuardScope::core(tip);
        assert_eq!(run(&meta, &create(1), 1, deps(FAR, 1)).unwrap(), 2);
        assert_eq!(run(&meta, &chmod, 3, Position::ZERO).unwrap(), 3);
    }

    /// The cost where nothing is pending: neither the early look nor the judgement
    /// at the write reads the journal, before the first such row and again once
    /// the last has shipped, however many rows the held stream itself has.
    #[test]
    fn nothing_pending_costs_no_look_at_the_journal() {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(3);
        let looks = || meta.cause_looks.load(std::sync::atomic::Ordering::SeqCst);
        let ops = |from: u64| {
            for seq in from..from + 5 {
                assert!(meta.stream_causes_shipped());
                run(&meta, &create(seq), seq, Position::ZERO).unwrap();
            }
        };
        ops(1);
        assert_eq!(looks(), 0, "nothing was ever pending");
        meta.mkdir(ROOT_INO, "cause", 0o755, 0, 0).unwrap();
        assert!(!meta.stream_causes_shipped(), "premise: it is pending");
        for epoch in [0, 3] {
            meta.set_holder_epoch(epoch);
            assert!(!meta.stream_causes_shipped(), "forgotten at epoch {epoch}");
        }
        let tip = meta.journal_tip().unwrap();
        crate::MetaStore::ack_journal(&meta, tip).unwrap();
        assert!(meta.stream_causes_shipped());
        let after = looks();
        ops(6);
        assert_eq!(looks(), after, "a look for rows that have shipped");
        append(&meta);
        assert!(!meta.stream_causes_shipped(), "a later append is missed");
    }

    /// A row of the root's own journal that changed a name is waited for like an
    /// append, by an op whose `deps` reach it in this tenure's journal, and by
    /// anyone but the core. One that changed none (a refusal) holds nobody.
    #[test]
    fn a_row_outside_every_stream_is_waited_for_when_it_changed_a_name() {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(3);
        let at = |epoch: u64| Position {
            pending: meta.journal_position(epoch),
            ..Position::ZERO
        };
        let premise = |deps: &Position| meta.stream_premise(OWN, deps, None, 0).unwrap();
        meta.journal_refusal(rid(2, 1), Code::TimedOut, None)
            .unwrap();
        assert!(at(3).pending.is_some(), "premise: journaled");
        assert_eq!(premise(&at(3)), StreamPremise::Holds, "a refusal");
        assert_eq!(run(&meta, &create(1), 1, at(3)).unwrap(), 1);
        let before = at(3);
        meta.mkdir(ROOT_INO, "cause", 0o755, 0, 0).unwrap();
        let tip = meta.journal_tip().unwrap();
        assert_eq!(premise(&before), StreamPremise::Holds, "a later row");
        assert_eq!(premise(&at(2)), StreamPremise::Holds, "another tenure's");
        for _ in 0..2 {
            assert_eq!(premise(&at(3)), StreamPremise::Unproven);
        }
        let early = run(&meta, &create(2), 2, Position::ZERO);
        assert!(matches!(early, Err(MetaError::NotAdmitted)), "{early:?}");
        {
            let _core = AppendGuardScope::core(0);
            assert_eq!(run(&meta, &create(2), 2, before).unwrap(), 2);
        }
        let named = at(3);
        meta.ack_journal(tip).unwrap();
        assert_eq!(premise(&named), StreamPremise::Holds, "shipped");
        assert_eq!(run(&meta, &create(3), 3, named).unwrap(), 3);
    }

    /// What only the group vouches for is not remembered as shipped: with the
    /// group's proof gone (its backup dropped, a new lease), the row counts again.
    #[test]
    fn a_row_only_the_group_holds_counts_again_without_the_group() {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(3);
        meta.mkdir(ROOT_INO, "cause", 0o755, 0, 0).unwrap();
        let cause = meta.journal_tip().unwrap();
        meta.journal_refusal(rid(2, 1), Code::TimedOut, None)
            .unwrap();
        let named = Position {
            pending: meta.journal_position(3),
            ..Position::ZERO
        };
        let premise = |group| meta.stream_premise(OWN, &named, None, group).unwrap();
        assert_eq!(premise(cause), StreamPremise::Holds, "the group has it");
        assert_eq!(premise(0), StreamPremise::Unproven, "the proof is gone");
        assert!(!meta.stream_causes_shipped());
        meta.ack_journal(meta.journal_tip().unwrap()).unwrap();
        assert_eq!(premise(0), StreamPremise::Holds, "shipped");
    }

    /// A row an earlier tenure of this node journaled is as visible, and as
    /// uncertain, once that tenure is over: between two tenures and in a later
    /// one it holds every op, also one that names no journal position.
    #[test]
    fn a_root_row_of_a_tenure_that_is_over_holds_every_op() {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(3);
        meta.mkdir(ROOT_INO, "cause", 0o755, 0, 0).unwrap();
        let named = Position {
            pending: meta.journal_position(3),
            ..Position::ZERO
        };
        for epoch in [0, 4] {
            meta.set_holder_epoch(epoch);
            for deps in [Position::ZERO, named] {
                assert_eq!(
                    meta.stream_premise(OWN, &deps, None, 0).unwrap(),
                    StreamPremise::Unproven,
                    "epoch {epoch}, {deps:?}"
                );
            }
            let early = run(&meta, &create(1), 1, Position::ZERO);
            assert!(matches!(early, Err(MetaError::NotAdmitted)), "{early:?}");
        }
        meta.ack_journal(meta.journal_tip().unwrap()).unwrap();
        assert_eq!(run(&meta, &create(1), 1, Position::ZERO).unwrap(), 1);
    }

    /// A row a strand took back waits in the replay queue. Until it has its
    /// outcome the fast path runs nothing in the stream, also after a restart.
    #[test]
    fn a_stranded_root_row_holds_the_fast_path_until_its_replay_is_decided() {
        let dir = tempfile::tempdir().unwrap();
        {
            let meta = Meta::open(dir.path()).unwrap();
            meta.set_holder_epoch(1);
            meta.mkdir(ROOT_INO, "cause", 0o755, 0, 0).unwrap();
            meta.set_holder_epoch(0);
            meta.strand_below_epoch(2).unwrap();
            assert!(meta.lookup(ROOT_INO, "cause").unwrap().is_none());
            assert!(!meta.stream_causes_shipped(), "taken back, not replayed");
            let early = run(&meta, &create(1), 1, Position::ZERO);
            assert!(matches!(early, Err(MetaError::NotAdmitted)), "{early:?}");
        }
        let meta = Meta::open(dir.path()).unwrap();
        assert!(!meta.stream_causes_shipped(), "forgotten in the restart");
        let queued = meta.pending_replays().unwrap();
        assert_eq!(queued.len(), 1, "premise");
        meta.forget_replay(queued[0].queue_seq).unwrap();
        assert_eq!(run(&meta, &create(1), 1, Position::ZERO).unwrap(), 1);
        let looks = meta.queue_looks.load(std::sync::atomic::Ordering::SeqCst);
        for seq in 2..5 {
            assert!(meta.stream_causes_shipped());
            run(&meta, &create(seq), seq, Position::ZERO).unwrap();
        }
        let after = meta.queue_looks.load(std::sync::atomic::Ordering::SeqCst);
        assert_eq!(after, looks, "an empty queue costs a look");
    }

    /// A store in tenure 1 whose `mkdir` (rid 1:1) a strand took back, and the
    /// change's journal seq.
    fn taken_back() -> (Meta, u64) {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        let op = MutateOp::Mkdir {
            parent: ROOT_INO,
            name: "cause".into(),
            ino: (1 << 40) | 99,
            mode: 0o755,
            uid: 0,
            gid: 0,
        };
        crate::mutate::execute(&meta, &op, Some(rid(1, 1))).unwrap();
        let first = meta.root_first(rid(1, 1));
        let head = get_journal_tx_head(&meta.db.read_tx(), &meta, first).unwrap();
        let seqs = head.unwrap().spec_seq.into_iter().collect();
        let mut tx = meta.db.write_tx();
        let staged = crate::store::UsageTracker::staging();
        crate::store::spec::strand_seqs_tx(&mut tx, &meta, &staged, &seqs).unwrap();
        tx.commit().unwrap();
        assert!(meta.lookup(ROOT_INO, "cause").unwrap().is_none(), "premise");
        (meta, first)
    }

    impl Meta {
        fn root_first(&self, rid: Rid) -> u64 {
            self.outcome_row(rid).unwrap().expect("journaled").jseq
        }

        fn judge_at(&self, jseq: u64) -> StreamPremise {
            let at = Some(JournalPos { epoch: 1, jseq });
            self.stranded_causes(OWN, at, None).unwrap()
        }

        /// The rows up to the tip ship, as a ship's ack has it.
        fn ship_all(&self) {
            let tip = self.journal_tip().unwrap();
            let seqs = self.journal_seqs_between(1, tip).unwrap();
            self.ack_journal_rows_at(&seqs, 1).unwrap();
        }
    }

    /// `repair drop-held` takes a change of the root's own back and the log
    /// refuses it, in one tenure. An op whose `deps` are from before the refusal
    /// rests on the change; a later op, which names it as well, does not. (All
    /// of them were lost: the node refused its own changes until the end of the
    /// tenure and held those of the others.) The trim of the outcome changes
    /// nothing, looked at before or not.
    #[test]
    fn a_refused_change_is_lost_to_the_ops_from_before_the_refusal_only() {
        for trimmed in [false, true] {
            let (meta, first) = taken_back();
            assert_eq!(meta.judge_at(first - 1), StreamPremise::Holds, "not named");
            assert_eq!(meta.judge_at(first), StreamPremise::Absent, "undecided");
            meta.mkdir(ROOT_INO, "other", 0o755, 0, 0).unwrap();
            meta.journal_refusal(rid(1, 1), Code::Io, None).unwrap();
            let refused = meta.journal_tip().unwrap();
            assert!(refused > first + 1, "premise");
            assert_eq!(meta.judge_at(refused), StreamPremise::Absent, "not shipped");
            meta.ship_all();
            if trimmed {
                let mut tx = meta.db.write_tx();
                meta.completed.drop_row(&mut tx, rid(1, 1));
                tx.commit().unwrap();
            }
            assert_eq!(
                meta.judge_at(refused - 1),
                StreamPremise::Lost,
                "from before"
            );
            assert_eq!(meta.judge_at(refused), StreamPremise::Holds, "the refusal");
            assert_eq!(meta.judge_at(refused + 9), StreamPremise::Holds, "later");
            assert_eq!(meta.judge_at(refused - 1), StreamPremise::Lost, "still");
        }
    }

    /// Only a refusal journaled in the change's own tenure, after the strand,
    /// has a place among the tenure's `deps`. Any other loses every op that names
    /// the change: one of a later tenure or outside any, one the log brings, and
    /// one journaled while the change was still visible.
    #[test]
    fn a_refusal_without_a_place_in_the_tenure_loses_every_op_that_names_the_change() {
        for case in ["later tenure", "no tenure", "log", "trimmed", "visible"] {
            let (meta, first) = taken_back();
            match case {
                "later tenure" => meta.set_holder_epoch(3),
                "no tenure" => meta.set_holder_epoch(0),
                "visible" => {
                    let mut stranded = meta.root_changes_stranded.lock().unwrap();
                    let change = stranded.get_mut(&1).unwrap().get_mut(&first).unwrap();
                    change.gone_from += 1;
                }
                _ => {}
            }
            if ["log", "trimmed"].contains(&case) {
                let refusal = LogRecord::Refused {
                    rid: rid(1, 1),
                    code: Code::Io,
                };
                brings(&meta, refusal);
                if case == "trimmed" {
                    let row = Meta::encode_refused_row(0, 0, Code::Io, &meta.local);
                    meta.note_taken_back_trimmed(rid(1, 1), &row).unwrap();
                    let mut tx = meta.db.write_tx();
                    meta.completed.drop_row(&mut tx, rid(1, 1));
                    tx.commit().unwrap();
                }
            } else {
                meta.journal_refusal(rid(1, 1), Code::Io, None).unwrap();
                meta.ship_all();
            }
            for jseq in [first, first + 1, first + 100] {
                assert_eq!(meta.judge_at(jseq), StreamPremise::Lost, "{case} {jseq}");
            }
            assert_eq!(meta.judge_at(first - 1), StreamPremise::Holds, "{case}");
        }
    }

    /// The log of a later tenure brings `record`.
    fn brings(meta: &Meta, record: LogRecord) {
        meta.set_holder_epoch(0);
        meta.apply_segment(1, 2, &[record], &TouchSet::default())
            .unwrap();
    }

    /// The real `drop-held`: the write is out of the file and its refusal is
    /// journaled by one commit, so no read finds both, and nothing journaled on
    /// the state with the write comes after the refusal.
    #[test]
    fn a_dropped_write_is_gone_in_the_commit_that_journals_its_refusal() {
        use constellation_fs_core::{ChunkInfo, Manifest};
        use replicix_chunkfmt::ChunkLayout;
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        let file = meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
        meta.ship_all();
        let lost = replicix_chunkfmt::ChunkHash::of(b"lost");
        let write = MutateOp::SetManifest {
            ino: file,
            base_manifest: None,
            manifest: Manifest {
                layout: ChunkLayout::new(4096),
                file_len: 7,
                chunks: ChunkInfo::Inline([(0u64, lost)].into()),
            }
            .encode(),
            size: 7,
            mtime_ns: None,
            ctime_ns: None,
        };
        crate::mutate::execute(&meta, &write, Some(rid(1, 1))).unwrap();
        meta.add_pending_upload(&lost, file).unwrap();
        meta.note_unrecoverable_chunks(&[(lost, file)], false)
            .unwrap();
        let written = meta.root_first(rid(1, 1));
        let size = || {
            let snapshot = meta.db.read_tx();
            let refused = super::super::inbox::outcome_row_tx(&snapshot, &meta, rid(1, 1))
                .unwrap()
                .filter(|(first, _, _)| *first != written);
            (meta.getattr(file).unwrap().unwrap().size, refused.is_some())
        };
        assert_eq!(size(), (7, false), "premise");
        let before = meta.journal_tip().unwrap();
        meta.drop_held(file, 1234).unwrap();
        assert_eq!(size(), (0, true));
        let refused = meta.root_first(rid(1, 1));
        assert!(refused > before);
        {
            let stranded = meta.root_changes_stranded.lock().unwrap();
            let change = stranded[&1][&written];
            assert!(before < change.gone_from && change.gone_from <= refused);
        }
        meta.ship_all();
        assert_eq!(meta.judge_at(before), StreamPremise::Lost, "read the write");
        let tip = meta.journal_acked_seq().unwrap();
        assert_eq!(
            meta.judge_at(tip),
            StreamPremise::Holds,
            "after the refusal"
        );
    }

    /// An ack reads its rows for this only while a change that was taken back in
    /// this tenure is not decided.
    #[test]
    fn an_ack_reads_no_row_again_unless_a_change_is_undecided() {
        use crate::{armed_read_faults_for_tests, fail_reads_on_this_thread_for_tests};
        const READ: &str = "taken back outcome";
        let reads_of_an_ack = |meta: &Meta, name: &str| {
            meta.create(ROOT_INO, name, 0o644, 0, 0).unwrap();
            let tip = meta.journal_tip().unwrap();
            let seqs = meta.journal_seqs_between(1, tip).unwrap();
            fail_reads_on_this_thread_for_tests(READ, 0, 1);
            let acked = meta.ack_journal_rows_at(&seqs, 1).is_ok();
            let left = armed_read_faults_for_tests(READ);
            fail_reads_on_this_thread_for_tests(READ, 0, 0);
            assert_eq!(acked, left == 1);
            1 - left
        };
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        assert_eq!(
            reads_of_an_ack(&meta, "a"),
            0,
            "nothing was ever taken back"
        );

        let (meta, _) = taken_back();
        assert_eq!(reads_of_an_ack(&meta, "a"), 1, "undecided");
        meta.set_holder_epoch(3);
        assert_eq!(reads_of_an_ack(&meta, "b"), 0, "a later tenure");

        let (meta, _) = taken_back();
        let again = MutateOp::Mkdir {
            parent: ROOT_INO,
            name: "cause".into(),
            ino: (1 << 40) | 99,
            mode: 0o755,
            uid: 0,
            gid: 0,
        };
        crate::mutate::execute(&meta, &again, Some(rid(1, 1))).unwrap();
        meta.ship_all();
        assert_eq!(reads_of_an_ack(&meta, "a"), 0, "decided");
    }

    /// The prune that trims the outcome of a change nobody looked at since notes
    /// what the outcome said.
    #[test]
    fn a_change_that_ran_again_does_not_come_back_with_the_trim_of_its_outcome() {
        let (meta, first) = taken_back();
        assert_eq!(meta.judge_at(first), StreamPremise::Absent, "premise");
        brings(&meta, LogRecord::Completed { rid: rid(1, 1) });
        let floor = crate::floor::FloorPins {
            floor: 2,
            pins: Vec::new(),
        };
        meta.journal_requester_floor(1, 1, &floor).unwrap();
        let later = constellation_fs_core::types::now_ns() / 1_000_000 + 10;
        assert_eq!(meta.prune_completed(later, 1).unwrap(), 1, "premise");
        assert_eq!(meta.judge_at(first), StreamPremise::Holds);
    }

    /// A queue drained through a stream held here: the judgement of each write
    /// does not decode the queue, whose entries change with every one of them.
    #[test]
    fn a_drained_queue_is_not_decoded_at_each_write() {
        use std::sync::atomic::Ordering::SeqCst;
        let meta = Meta::open_in_memory().unwrap();
        for seq in 1..=50 {
            meta.queue_replay(rid(1, seq), &create(seq), &LockTag::NONE)
                .unwrap();
        }
        let queue = meta.pending_replays().unwrap();
        assert_eq!(queue.len(), 50, "premise");
        for entry in queue {
            let _core = AppendGuardScope::core(0);
            run(&meta, &entry.op, entry.rid.seq, Position::ZERO).unwrap();
            assert!(!meta.stream_causes_shipped(), "its entry is still there");
            meta.forget_replay(entry.queue_seq).unwrap();
        }
        assert!(meta.stream_causes_shipped());
        assert_eq!(meta.queue_builds.load(SeqCst), 0);
        run(&meta, &create(51), 51, Position::ZERO).unwrap();
        assert!(!meta.replays_queued.load(SeqCst), "one load from here on");
    }

    /// An entry that stays without anything to run (refused, its conflict copy
    /// not made) holds no op and costs none a look at the queue, also after a
    /// restart. One queued behind it holds them again.
    #[test]
    fn an_entry_that_is_decided_but_stays_costs_nothing() {
        use std::sync::atomic::Ordering::SeqCst;
        let dir = tempfile::tempdir().unwrap();
        let refusal = || crate::Refusal {
            reason: "x".into(),
            ts_unix: 1,
        };
        {
            let meta = Meta::open(dir.path()).unwrap();
            meta.queue_replay(rid(1, 1), &create(1), &LockTag::NONE)
                .unwrap();
            assert!(!meta.stream_causes_shipped(), "undecided");
            let queued = meta.pending_replays().unwrap()[0].queue_seq;
            meta.mark_replay_refused(queued, refusal(), false).unwrap();
            assert!(meta.stream_causes_shipped());
            run(&meta, &create(2), 2, Position::ZERO).unwrap();
            assert!(!meta.replays_queued.load(SeqCst));
            // Refused again: it is not counted out twice.
            meta.mark_replay_refused(queued, refusal(), false).unwrap();
        }
        let meta = Meta::open(dir.path()).unwrap();
        assert!(!meta.replays_queued.load(SeqCst));
        meta.queue_replay(rid(1, 3), &create(3), &LockTag::NONE)
            .unwrap();
        assert_eq!(meta.undecided_replays().unwrap(), 1);
        assert!(!meta.stream_causes_shipped());
        assert!(meta.taken_back_ahead(None).unwrap());
        for entry in meta.pending_replays().unwrap() {
            meta.forget_replay(entry.queue_seq).unwrap();
        }
        assert_eq!(meta.undecided_replays().unwrap(), 0);
        assert!(meta.stream_causes_shipped());
    }

    /// A stored count that is wrong, or was never written, is put right at the
    /// open: the queue's own entries say what holds an op.
    #[test]
    fn a_restart_counts_the_undecided_replays_again() {
        let (pending, undecided) = (
            super::super::KV_PENDING_REPLAY_COUNT,
            super::super::KV_UNDECIDED_REPLAY_COUNT,
        );
        let cases = [
            (undecided, None),
            (undecided, Some(0u64)),
            (undecided, Some(7)),
        ];
        // (A count of the whole queue that is too low hid the entries.)
        for (key, stored) in cases
            .into_iter()
            .chain([(pending, None), (pending, Some(0))])
        {
            let dir = tempfile::tempdir().unwrap();
            {
                let meta = Meta::open(dir.path()).unwrap();
                meta.queue_replay(rid(1, 1), &create(1), &LockTag::NONE)
                    .unwrap();
                let mut tx = meta.db.write_tx();
                match stored {
                    None => tx.remove(&meta.local, key),
                    Some(n) => super::super::counter_set_tx(&mut tx, &meta.local, key, n),
                }
                tx.commit().unwrap();
            }
            let meta = Meta::open(dir.path()).unwrap();
            assert_eq!(meta.undecided_replays().unwrap(), 1, "{key} {stored:?}");
            assert!(!meta.stream_causes_shipped(), "{key} {stored:?}");
            let early = run(&meta, &create(2), 2, Position::ZERO);
            assert!(matches!(early, Err(MetaError::NotAdmitted)), "{early:?}");
            meta.forget_replay(meta.pending_replays().unwrap()[0].queue_seq)
                .unwrap();
            assert_eq!(run(&meta, &create(2), 2, Position::ZERO).unwrap(), 1);
        }
    }

    /// A strand empties the journal of the append without the log having it:
    /// the gone row is no proof. The op that names it is refused, before and
    /// after the log ends the generation without it.
    #[test]
    fn a_stranded_append_is_no_proof() {
        let meta = Meta::open_in_memory().unwrap();
        append(&meta);
        meta.session().note_stream(FAR, 1);
        meta.strand_appended_below(2).unwrap();
        for epoch in [0, 3] {
            meta.set_holder_epoch(epoch);
            assert!(meta.appends_shipped(), "premise: the journal has none");
            assert_eq!(
                meta.stream_premise(OWN, &deps(FAR, 1), None, 0).unwrap(),
                StreamPremise::Absent
            );
            let r = run(&meta, &create(1), 1, deps(FAR, 1));
            assert!(matches!(r, Err(MetaError::NotAdmitted)), "{r:?}");
        }
        meta.session().void_stream(FAR, 0);
        assert_eq!(
            meta.stream_premise(OWN, &deps(FAR, 1), None, 0).unwrap(),
            StreamPremise::Lost
        );
        let r = run(&meta, &create(1), 1, deps(FAR, 1));
        assert!(matches!(r, Err(MetaError::NotAdmitted)), "{r:?}");
    }

    /// Under a root tenure the session's word is not enough: the store's own
    /// index of the stream has to reach what the op names.
    #[test]
    fn a_row_only_the_session_names_is_absent() {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        meta.session().note_stream(FAR, 1);
        assert_eq!(
            meta.stream_premise(OWN, &deps(FAR, 1), None, 0).unwrap(),
            StreamPremise::Absent
        );
    }

    /// What an op submitted now depends on beside its session: the newest
    /// unshipped append of each stream this node does not execute.
    #[test]
    fn the_tips_are_the_unshipped_appends_of_the_streams_not_held_here() {
        let meta = Meta::open_in_memory().unwrap();
        append(&meta);
        append_at(&meta, FAR, 2);
        append_at(&meta, FAR + 1, 7);
        let none = |_: u64| false;
        assert_eq!(
            meta.unshipped_append_tips(&none).unwrap(),
            vec![(FAR, 2), (FAR + 1, 7)]
        );
        assert_eq!(
            meta.unshipped_append_tips(&|g| g == FAR).unwrap(),
            vec![(FAR + 1, 7)]
        );
        meta.session().void_stream(FAR, 1);
        meta.session().note_void_cut(FAR, 1);
        assert_eq!(
            meta.unshipped_append_tips(&none).unwrap(),
            vec![(FAR, 1), (FAR + 1, 7)]
        );
        meta.ack_journal(meta.journal_tip().unwrap()).unwrap();
        assert_eq!(meta.unshipped_append_tips(&none).unwrap(), vec![]);
        meta.delegate_refusal(rid(1, 7), Code::TimedOut, OWN, Position::ZERO)
            .unwrap();
        append_at(&meta, FAR + 1, 8);
        assert_eq!(
            meta.unshipped_append_tips(&none).unwrap(),
            vec![(FAR + 1, 8)]
        );
    }

    /// A stream row that comes without its op is refused, unless it says
    /// that it runs none.
    #[test]
    fn a_row_without_its_op_is_refused() {
        let meta = Meta::open_in_memory().unwrap();
        let journal = || meta.journal_refusal(rid(1, 1), Code::TimedOut, None);
        {
            let _d = journal::PendingDelegate::set(OWN, None, Position::ZERO);
            let r = journal();
            assert!(matches!(r, Err(MetaError::NotAdmitted)), "{r:?}");
        }
        let _d = journal::PendingDelegate::set_without_op(OWN, Position::ZERO);
        assert!(journal().is_ok());
    }

    /// The names an op takes away cannot be read: what it touches is not known,
    /// so it does not run beside an append (the row it acts on may be that
    /// one). Each of the reads, failed in turn.
    #[test]
    fn an_op_whose_keys_cannot_be_read_does_not_run() {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        let dir = meta.mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap().ino;
        let grant = LogRecord::delegate_one(2, FAR, dir, crate::SubtreeKind::Sticky);
        meta.apply_records(&[grant]).unwrap();
        assert!(meta.delegations_any(), "premise: names are looked up");
        meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap();
        append_at(&meta, FAR, 1);
        let op = MutateOp::Unlink {
            parent: ROOT_INO,
            name: "f".into(),
        };
        let judge = || meta.stream_premise(OWN, &Position::ZERO, Some(&op), 0);
        assert_eq!(judge().unwrap(), StreamPremise::Holds);
        for read in 0..2 {
            crate::fail_reads_on_this_thread_for_tests("op keys", read, 1);
            let got = judge();
            crate::fail_reads_on_this_thread_for_tests("op keys", 0, 0);
            assert!(matches!(got, Err(MetaError::Io(_))), "read {read}: {got:?}");
            crate::fail_reads_on_this_thread_for_tests("op keys", read, 1);
            let ran = {
                let _core = AppendGuardScope::core(0);
                run(&meta, &op, 1, Position::ZERO)
            };
            crate::fail_reads_on_this_thread_for_tests("op keys", 0, 0);
            assert!(
                matches!(ran, Err(MetaError::PremiseNotMet(StreamPremise::Absent))),
                "read {read}: {ran:?}"
            );
            assert!(meta.lookup(ROOT_INO, "f").unwrap().is_some());
        }
    }

    /// A refusal runs no op and rests on nothing: it is journaled while an
    /// append waits (a settle ends an op without waiting for it).
    #[test]
    fn a_refusal_does_not_wait() {
        let meta = Meta::open_in_memory().unwrap();
        append(&meta);
        let idx = meta
            .delegate_refusal(rid(1, 7), Code::TimedOut, OWN, Position::ZERO)
            .unwrap();
        assert_eq!(idx, 1);
    }

    /// After a restart the append still refuses the op: the tip is read from
    /// the journal at open.
    #[test]
    fn a_restart_keeps_the_unshipped_append() {
        let dir = tempfile::tempdir().unwrap();
        let meta = Meta::open(dir.path()).unwrap();
        append(&meta);
        drop(meta);
        let meta = Meta::open(dir.path()).unwrap();
        assert!(!meta.appends_shipped(), "the append is forgotten");
        let r = run(&meta, &create(1), 1, Position::ZERO);
        assert!(matches!(r, Err(MetaError::NotAdmitted)), "{r:?}");
    }
}
