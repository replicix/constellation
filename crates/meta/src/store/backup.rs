//! Plan 30 §M9: the backup tail — what a synchronous backup holds for
//! the holder it backs, and what a holder reads from its journal to
//! stream to its backups.
//!
//! # The `backup_tail` keyspace
//!
//! `(epoch BE, first journal seq BE) → BackupTx { last, records }`: one
//! row per holder journal transaction the backup has persisted and
//! acknowledged. A backup's acknowledgement means exactly "these rows are
//! committed here", so `backup_append` commits before the core answers.
//! Committed, not fsynced (M16's decision, plan 30 §3's contract): the
//! rows survive a crash of this process and any failure of the holder,
//! not a simultaneous power loss of the holder and every backup — see
//! `docs/reference/features/durability-and-failover.md`.
//! The tail is trimmed by the log itself: every segment a backup applies
//! names the journal seqs it carries (the envelope's `rows`, plan 30
//! §M9) and its `through`, and [`Meta::backup_trim`] deletes what they
//! confirm — a backup is an ordinary log subscriber, so the "shipped
//! notification" the plan asks for is the segment on its stream.
//!
//! At a takeover the backup tails to head first (trimming exactly what
//! the dead holder managed to ship), then applies what is left of the
//! tail, in journal order, into its *own* journal
//! ([`Meta::apply_records_journaled`]) inside its takeover gate, and
//! ships it under the new epoch like any other journal.
//!
//! # The role and the seal
//!
//! `local["backup_role"]` records whom this node backs (`holder:epoch:
//! config_version`) and `local["backup_sealed"]` the highest epoch this
//! node has sealed. Both are persisted before the core acts on them: a
//! sealed epoch stays sealed across a restart (the old holder must never
//! collect an ack from a backup that has sealed, however the backup's
//! process fared), and a restarted backup still knows whose tail it
//! holds. The seal is also fsynced before it is acted on (M16): it must
//! survive a power loss too, since safety, not just durability, rests on
//! it.

use super::dropped::{drop_says_tx, row_goes_tx, DropSays};
use super::journal;
use super::local::{tx_key, JournalTxHead};
use super::{kv_get_tx, kv_set_tx, Meta};
use crate::error::MetaError;
use crate::record::LogRecord;
use constellation_types::LeaseBody;
use fjall::Readable;
use serde::{Deserialize, Serialize};
use std::sync::atomic::Ordering;

const KV_BACKUP_ROLE: &str = "backup_role";
const KV_BACKUP_SEALED: &str = "backup_sealed";
/// b677: the epoch of this node's own tenure that a deposition sealed after
/// moving its committed rows to the member copy (written in the strand's
/// own transaction, with the seal). While the lease still names that epoch
/// and no sealer was answered for it, the node claims the next epoch at once.
const KV_DEPOSED_SEAL: &str = "deposed_seal_mark";
/// ADR-51: the `(epoch, source)` streams this node sealed for a claimant's
/// kept fetch, as `holder:epoch` pairs joined by commas.
const KV_SEALED_TENURES: &str = "sealed_tenures";
/// [`GivenAgainNote`].
const KV_GIVEN_AGAIN: &str = "given_again_note";

/// What an append does about a gap, and about a hole over a row.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Append {
    /// A holder's stream: its holes count, as its journal has those rows no longer.
    Stream,
    /// The same, and nothing is written if a gap would be left.
    StreamWithoutGap,
    /// A holder's stream above everything that its present bring-up has counted, so what
    /// is stored over a row's numbers is from before it ([`Meta::backup_append_above`]).
    Above,
    /// [`Append::Above`], and nothing is written if a gap would be left.
    AboveWithoutGap,
    /// A tail that a claim adopts: without a gap, and a row counts, not a hole.
    Adopt,
}

/// What [`Meta::backup_append_above`] stored.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TailStored {
    /// The stored rows had other changes under numbers of this append: they are gone.
    pub given_again: Option<NumbersGiven>,
}

/// What a trim of the tail ([`Meta::backup_trim`]) did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TailTrimmed {
    /// How many rows went.
    pub gone: usize,
    /// The log has another change under the number of a stored row: the rows above it are gone.
    pub given_again: Option<NumbersGiven>,
}

/// A holder gave numbers of its journal again, for other changes: it lost its end.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NumbersGiven {
    /// The first number with another change.
    pub from: u64,
    /// How many transactions held here went to the kept-aside list.
    pub kept: u64,
}

/// What this node keeps for good once a holder gave numbers again ([`NumbersGiven`]): it may
/// show old contents from then on. Written in the transaction that finds it. Nothing removes
/// it: a rebuild of the replica carries changes of the old tree over, only a new store does not.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GivenAgainNote {
    /// The holder's epoch, the first time.
    pub epoch: u64,
    /// The first number with another change, the first time.
    pub from: u64,
    /// When that was found, in milliseconds since 1970.
    pub found_unix_ms: i64,
    /// How often it was found.
    pub times: u64,
    /// The transactions that went to the kept-aside list, all times together.
    pub kept: u64,
}

/// The outcome of [`Meta::backup_append_contiguous`] and [`Meta::backup_adopt`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use]
pub enum TailAppend {
    /// Committed: the epoch's hold reaches the tip of the batch.
    Held,
    /// Not committed, nothing written: the append would leave the hold
    /// (contiguous from the epoch's oldest span) at `acked`, below the tip.
    Gap { acked: u64 },
}

/// One holder journal transaction as streamed to a backup: its rows
/// `first..=last` and their records, in order. Whole transactions only
/// (plan 30 §M3b: an op's records and its `Completed` never split), so a
/// backup can re-execute one as a unit.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupTx {
    pub first: u64,
    pub last: u64,
    pub records: Vec<LogRecord>,
    /// Plan 30 §M11: the transaction's delegation origin `(gen, idx)`
    /// (`(0, 0)`: the holder's own) — a root's append of a delegate's
    /// stream row. A backup that takes over re-journals the row under
    /// it, so its segment still names the origin: the delegate retires
    /// its row by it, and every replica's (and the successor's own)
    /// per-generation index advances. Without it the re-shipped row
    /// went out as the successor's own, the delegate's row never
    /// retired, and every later segment's insert-before-`Local` redo
    /// re-applied it on top of newer state (delegated-holder-cut seed
    /// 1719: a stale `unlink f0` deleted the re-created `f0`).
    pub origin: (u64, u64),
}

impl BackupTx {
    /// Whether `other` is a copy of the same change. A copy that a node made from the
    /// reply to its own request can lack what that has no list of: the outcome, the inbox
    /// position, access times. So the first may be missing in one copy, though what both
    /// have must not differ, and the other two are not compared.
    pub fn same_change(&self, other: &Self) -> bool {
        let id = |t: &Self| {
            (
                t.first,
                t.last,
                t.origin,
                super::member::tail_identity(&t.records),
            )
        };
        let (ours, theirs) = (self.outcomes(), other.outcomes());
        let (few, many) = match ours.len() <= theirs.len() {
            true => (&ours, &theirs),
            false => (&theirs, &ours),
        };
        let tells = |t: &Self| {
            let rest =
                |r: &LogRecord| !matches!(r, LogRecord::InboxAck { .. } | LogRecord::Atime { .. });
            t.records.iter().filter(|r| rest(r)).count() > t.outcomes().len()
        };
        id(self) == id(other)
            && super::spec::same_effect(&self.records, &other.records)
            && few.iter().all(|r| many.contains(r))
            // (Without any effect, only the outcome says which change it is.)
            && (tells(self) || !few.is_empty() || self.records == other.records)
    }

    /// Whether this copy of a change says more about it than `other` does.
    pub fn tells_more_than(&self, other: &Self) -> bool {
        let told = |t: &Self| (t.outcomes().len(), t.records.len());
        told(self) > told(other)
    }

    fn outcomes(&self) -> Vec<&LogRecord> {
        let outcome =
            |r: &&LogRecord| matches!(r, LogRecord::Completed { .. } | LogRecord::Refused { .. });
        self.records.iter().filter(outcome).collect()
    }
}

/// Plan 46 M0.2 follow-up (defect B): the backup-tail transactions that a
/// `repair drop-held` in the log took out become holes, in the caller's
/// transaction: the same journal seqs and no records, as the holder's own
/// stream steps over rows its journal no longer has, so the tail stays
/// contiguous and a successor applying it re-ships nothing of them. The
/// member copies are in the same keyspace, past
/// [`super::member::MEMBER_COPY_BASE`], and are dealt with by
/// `member::hole_dropped_tx`. The delegates' streams, past them
/// (`DELEG_BACKUP_BASE`), stay: their rows are judged where they go.
pub(crate) fn hole_dropped_tx(
    tx: &mut fjall::SingleWriterWriteTx,
    meta: &Meta,
) -> Result<(), MetaError> {
    let mut doomed = Vec::new();
    for guard in tx.range(
        &meta.backup_tail,
        tail_key(0, 0)..tail_key(super::member::MEMBER_COPY_BASE, 0),
    ) {
        let (k, v) = guard.into_inner()?;
        let t: BackupTx = crate::record::from_bytes_exact(&v)?;
        let (epoch, first) = decode_tail_key(&k)?;
        let says = drop_says_tx(tx, meta, epoch, (first, t.last), None, &t.records)?;
        if says != DropSays::Nothing {
            doomed.push((k.to_vec(), epoch, t, says));
        }
    }
    for (k, epoch, t, says) in doomed {
        let mut row = super::member::MemberTx::from_backup(t);
        row_goes_tx(tx, meta, epoch, &row, says)?;
        row.tx.records.clear();
        tx.insert(&meta.backup_tail, k, postcard::to_allocvec(&row.tx)?);
    }
    Ok(())
}

/// The requests that the rows of the holder's tail complete.
pub(crate) fn tail_completes_tx(
    r: &impl Readable,
    meta: &Meta,
) -> Result<std::collections::HashSet<crate::rid::Rid>, MetaError> {
    let tail = tail_key(0, 0)..tail_key(super::member::MEMBER_COPY_BASE, 0);
    let mut rids = std::collections::HashSet::new();
    for guard in r.range(&meta.backup_tail, tail) {
        let (_, v) = guard.into_inner()?;
        let row: BackupTx = crate::record::from_bytes_exact(&v)?;
        rids.extend(super::spec::completed_rid(&row.records));
    }
    Ok(rids)
}

/// Forget the holder's tail rows, in the caller's transaction, keeping aside
/// what nothing carries on (`aside`). `carried`: at a claimant's gate, the
/// rows (epoch, first seq) it carries on itself: re-journaled, kept in its
/// journal, queued to run again, or retired by the log. The caller resets
/// `backup_tail_floor` once the transaction has committed.
pub(crate) fn backup_clear_tx(
    tx: &mut fjall::SingleWriterWriteTx,
    meta: &Meta,
    carried: &std::collections::HashSet<(u64, u64)>,
) -> Result<(), MetaError> {
    // The holder's tail only: the keys from `MEMBER_COPY_BASE` up are
    // the member copies and, past them, the delegates' streams this
    // node backs (`DELEG_BACKUP_BASE`), which outlive any holder
    // tenure (long-delegated-backup seed 70232: a node that
    // stopped being the holder's backup wiped a delegate's rows too;
    // its acknowledgement fell to 0 for good, the delegate re-sent
    // and was answered short in a loop, and its client's op waited
    // for a segment no holder was left to ship).
    let mut rows: Vec<(Vec<u8>, u64, BackupTx)> = Vec::new();
    for guard in tx.range(
        &meta.backup_tail,
        tail_key(0, 0)..tail_key(super::member::MEMBER_COPY_BASE, 0),
    ) {
        let (k, v) = guard.into_inner()?;
        let (e, _) = decode_tail_key(&k)?;
        rows.push((k.to_vec(), e, crate::record::from_bytes_exact(&v)?));
    }
    for (k, e, t) in rows {
        let why = if carried.contains(&(e, t.first)) {
            super::aside::Why::Queued
        } else {
            super::aside::Why::OldTail
        };
        let row = super::member::MemberTx::from_backup(t);
        super::aside::discard_tx(tx, meta, k, e, &row, why)?;
    }
    // (With the rows go their marks. The caller forgets them after its
    // commit.)
    for (epoch, _) in meta.marks() {
        tx.remove(&meta.local, mark_key(epoch).into_bytes());
    }
    tx.remove(&meta.local, KV_BACKUP_ROLE.as_bytes().to_vec());
    Ok(())
}

/// A test's step between `backup_drop_marked` reading a mark and its
/// transaction.
#[cfg(test)]
pub(crate) type Hook = Box<dyn FnOnce()>;

#[cfg(test)]
thread_local! {
    pub(crate) static BEFORE_DROP_TX: std::cell::RefCell<Option<Hook>> = Default::default();
}

#[cfg(test)]
fn run_before_drop_tx() {
    if let Some(hook) = BEFORE_DROP_TX.with(|h| h.borrow_mut().take()) {
        hook();
    }
}

/// Whom this node backs (persisted).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BackupRole {
    pub holder: u64,
    pub epoch: u64,
    pub config_version: u64,
}

pub(super) fn tail_key(epoch: u64, first: u64) -> Vec<u8> {
    let mut k = Vec::with_capacity(16);
    k.extend_from_slice(&epoch.to_be_bytes());
    k.extend_from_slice(&first.to_be_bytes());
    k
}

pub(super) fn decode_tail_key(k: &[u8]) -> Result<(u64, u64), MetaError> {
    if k.len() != 16 {
        return Err(MetaError::Invalid("backup_tail key".into()));
    }
    let epoch = u64::from_be_bytes(k[..8].try_into().expect("8 bytes"));
    let first = u64::from_be_bytes(k[8..].try_into().expect("8 bytes"));
    Ok((epoch, first))
}

/// Whether a span starting at `first` continues a hold that reached `prev`
/// (`None`: it is the oldest span, which always does): the rule of
/// [`Meta::backup_acked`] and of [`contiguous_hold`].
pub(crate) fn extends_hold(prev: Option<u64>, first: u64) -> bool {
    prev.is_none_or(|p| p.checked_add(1) == Some(first))
}

/// The highest `last` reached contiguously from the oldest of `spans`
/// (`(first, last)`, oldest first; a record-less hole counts like any
/// other): what the takeover's classification of a row past the gate's
/// `through` calls held (`ReshipReport::beyond_gap_live`). It never bridges a
/// gap, nor a seq the log carries instead.
pub(crate) fn contiguous_hold(spans: impl IntoIterator<Item = (u64, u64)>) -> u64 {
    let mut hold = 0;
    let mut prev: Option<u64> = None;
    for (first, last) in spans {
        if !extends_hold(prev, first) {
            break;
        }
        hold = last;
        prev = Some(last);
    }
    hold
}

/// The journal seqs of the rows of `txs` that another span of `txs` lies over: such a
/// tail does not say whether they are rows. (Holes over each other are one hole.)
pub fn rows_in_doubt(txs: &[BackupTx]) -> Vec<(u64, u64)> {
    let mut sorted: Vec<&BackupTx> = txs.iter().collect();
    sorted.sort_by_key(|t| t.first);
    let mut below = None;
    let mut rows = Vec::new();
    for (i, t) in sorted.iter().enumerate() {
        let above = sorted.get(i + 1).map(|n| n.first);
        let over = below.is_some_and(|b| b >= t.first) || above.is_some_and(|a| a <= t.last);
        if over && !t.records.is_empty() {
            rows.push((t.first, t.last));
        }
        below = below.max(Some(t.last));
    }
    rows
}

/// Whether `tx` has no content: at most the name (`TailOf`) under which the log knows the row.
fn is_hole(tx: &BackupTx) -> bool {
    let names = |r: &LogRecord| matches!(r, LogRecord::TailOf { .. });
    tx.records.iter().all(names)
}

/// What is left of `hole` outside of `rows`, spans in ascending order.
fn outside_of(hole: &BackupTx, rows: &[(u64, u64)]) -> Vec<BackupTx> {
    let mut parts = Vec::new();
    let mut from = hole.first;
    for (first, last) in rows {
        if *last < from || *first > hole.last {
            continue;
        }
        if *first > from {
            parts.push((from, first - 1));
        }
        from = last + 1;
    }
    if from <= hole.last {
        parts.push((from, hole.last));
    }
    let part = |(first, last)| BackupTx {
        first,
        last,
        records: Vec::new(),
        origin: hole.origin,
    };
    parts.into_iter().map(part).collect()
}

/// The key of the mark of `epoch`'s tail (`local`).
fn mark_key(epoch: u64) -> String {
    format!("{MARK_PREFIX}{epoch}")
}

const MARK_PREFIX: &str = "backup_mark:";

/// The mark of an epoch's tail, in memory. `from`: the first seq that is not hidden. `low`: no
/// stored key of the epoch is below it (0 after open), so that a scan of the hidden rows does
/// not walk what was removed before.
#[derive(Clone, Copy, Debug)]
pub(crate) struct TailMark {
    from: u64,
    low: u64,
}

impl Meta {
    // ---------------------------------------------------------- holder

    /// The holder's journal transactions starting at journal seq `from`
    /// (a transaction boundary: the seq after an acknowledged `last`),
    /// oldest first, at most `max_rows` rows (a transaction is never
    /// split) — every row, held-back and deferred ones included: a backup
    /// must hold everything the holder journaled, whether or not it is
    /// shippable yet.
    ///
    /// Contiguous from `from`: rows the journal no longer has (shipped
    /// and deleted out of order behind a held-back transaction, or rolled
    /// back) come out as *holes* — a transaction with no records
    /// spanning them — so a backup's contiguous hold and a subscriber's
    /// stream-ahead cursor step over them instead of waiting for rows
    /// that will never come (round 2: a burst's held-back manifest row
    /// kept a candidate backup at its first hole forever). A row outside
    /// any `journal_tx` head is a transaction of its own.
    pub fn journal_txs_from(&self, from: u64, max_rows: usize) -> Result<Vec<BackupTx>, MetaError> {
        super::read_faults::check("journal_txs_from")?;
        let r = self.db.read_tx();
        let mut out: Vec<BackupTx> = Vec::new();
        let mut rows = 0usize;
        let mut expect = from;
        let mut cur: Option<BackupTx> = None;
        for guard in r.range(&self.journal_ks, journal::seq_key(from)..) {
            let (k, v) = guard.into_inner()?;
            let (seq, rec) = journal::decode_row(&k, &v)?;
            if let Some(t) = cur.as_mut() {
                if seq <= t.last {
                    t.records.push(rec);
                    rows += 1;
                    continue;
                }
                let done = cur.take().expect("present");
                expect = done.last + 1;
                out.push(done);
                if rows >= max_rows {
                    return Ok(out);
                }
            }
            if seq > expect {
                out.push(BackupTx {
                    first: expect,
                    last: seq - 1,
                    records: Vec::new(),
                    origin: (0, 0),
                });
            }
            let (last, origin) = match r.get(&self.journal_tx, tx_key(seq))? {
                Some(h) => {
                    let h = postcard::from_bytes::<JournalTxHead>(&h)?;
                    (h.last.max(seq), (h.gen, h.idx))
                }
                None => (seq, (0, 0)),
            };
            rows += 1;
            cur = Some(BackupTx {
                first: seq,
                last,
                records: vec![rec],
                origin,
            });
        }
        if let Some(t) = cur {
            out.push(t);
        }
        Ok(out)
    }

    /// The highest journal seq allocated so far (0: none), for the
    /// holder's "is there anything to stream" check: one counter read.
    pub fn journal_tip(&self) -> Result<u64, MetaError> {
        super::read_faults::check("journal_tip")?;
        let r = self.db.read_tx();
        journal::peek_next_seq(&r, &self.local).map(|n| n.saturating_sub(1))
    }

    /// Whether the journal is empty, and stays so. The caller has ended the tenure first
    /// ([`Self::set_holder_epoch`] of 0): the look is under the writer lock, so a write
    /// that the tenure admitted has its row by then, or is refused. While a tenure is
    /// held, this says no more than `journal_is_empty`.
    pub fn journal_is_empty_for_good(&self) -> Result<bool, MetaError> {
        super::read_faults::check("journal_is_empty")?;
        let tx = self.db.write_tx();
        journal::is_empty(&tx, &self.journal_ks, &self.local)
    }

    // ---------------------------------------------------------- backup

    /// Persist the holder's transactions `txs` for `epoch`. Committed
    /// before returning: the acknowledgement the caller sends means
    /// exactly this.
    pub fn backup_append(&self, epoch: u64, txs: &[BackupTx]) -> Result<(), MetaError> {
        self.backup_append_inner(epoch, txs, Append::Stream)
            .map(|_| ())
    }

    /// Stores rows of the holder's stream that lie above everything its present bring-up
    /// has sent ([`Append::Above`]). A stored row of another change under their numbers
    /// says that the holder lost its journal from there on: every stored row from that
    /// number on goes to the kept-aside list unless the log has it, in the same
    /// transaction. A stored hole under a new row is cut around it. `None`: nothing was
    /// written, as `without_gap` would have left one.
    pub fn backup_append_above(
        &self,
        epoch: u64,
        txs: &[BackupTx],
        without_gap: bool,
    ) -> Result<Option<TailStored>, MetaError> {
        let how = match without_gap {
            false => Append::Above,
            true => Append::AboveWithoutGap,
        };
        let (held, given_again) = self.backup_append_inner(epoch, txs, how)?;
        Ok(match held {
            TailAppend::Held => Some(TailStored { given_again }),
            TailAppend::Gap { .. } => None,
        })
    }

    /// [`Meta::backup_append`] that leaves no gap: the append's own
    /// merge (holes, late copies and all) is run in the write transaction,
    /// and the transaction commits only when the epoch's hold, contiguous
    /// from its oldest span, reaches the tip of `txs`. Else nothing is
    /// written and the hold the merge would have left is reported; so too if a
    /// hole of `txs` lies over a row of `txs`.
    pub fn backup_append_contiguous(
        &self,
        epoch: u64,
        txs: &[BackupTx],
    ) -> Result<TailAppend, MetaError> {
        self.backup_append_inner(epoch, txs, Append::StreamWithoutGap)
            .map(|(held, _)| held)
    }

    /// [`Meta::backup_append_contiguous`] for a tail that a claim adopts: of a row and a hole
    /// the row counts, whichever is stored ([`Self::rows_over_holes_tx`]).
    pub fn backup_adopt(&self, epoch: u64, txs: &[BackupTx]) -> Result<TailAppend, MetaError> {
        self.backup_append_inner(epoch, txs, Append::Adopt)
            .map(|(held, _)| held)
    }

    /// Where a tail that a claim adopts (`txs`) and what is stored have a row in one and a hole
    /// in the other, the row counts: a hole only says that its source had no row there. Cuts
    /// such rows out of the stored holes, and returns `txs` with those cut out of its holes.
    ///
    /// (Not a row that the log has. One that the log took back is stored as a hole anyway. And
    /// a holder's own stream has another rule: its journal had the row, and has it no longer.)
    fn rows_over_holes_tx(
        &self,
        tx: &mut fjall::SingleWriterWriteTx,
        epoch: u64,
        txs: &[BackupTx],
    ) -> Result<Vec<BackupTx>, MetaError> {
        let mut stored: Vec<BackupTx> = Vec::new();
        // (A hidden row counts as gone, as for every reader.)
        for guard in tx.range(
            &self.backup_tail,
            tail_key(epoch, self.tail_from(epoch))..=tail_key(epoch, u64::MAX),
        ) {
            let (_, v) = guard.into_inner()?;
            stored.push(crate::record::from_bytes_exact(&v)?);
        }
        let brought = self.rows_not_in_log_tx(&*tx, epoch, txs)?;
        for hole in stored.iter().filter(|t| is_hole(t)) {
            let parts = outside_of(hole, &brought);
            if parts[..] == [hole.clone()] {
                continue;
            }
            super::aside::drop_hole_tx(tx, self, tail_key(epoch, hole.first))?;
            for part in parts {
                let key = tail_key(epoch, part.first);
                tx.insert(&self.backup_tail, key, postcard::to_allocvec(&part)?);
            }
        }
        let kept = self.rows_not_in_log_tx(&*tx, epoch, &stored)?;
        let mut adopted = Vec::new();
        for t in txs {
            if is_hole(t) {
                adopted.extend(outside_of(t, &kept));
            } else {
                adopted.push(t.clone());
            }
        }
        Ok(adopted)
    }

    /// The spans of the rows among `txs`, of `epoch`'s journal, that the log does not have.
    fn rows_not_in_log_tx(
        &self,
        tx: &impl Readable,
        epoch: u64,
        txs: &[BackupTx],
    ) -> Result<Vec<(u64, u64)>, MetaError> {
        let mut rows = Vec::new();
        for t in txs.iter().filter(|t| !is_hole(t)) {
            if !self.tail_row_in_log(tx, epoch, t)? {
                rows.push((t.first, t.last));
            }
        }
        Ok(rows)
    }

    /// Remove a stored span that an append's hole or transaction covers.
    fn discard_span_tx(
        &self,
        tx: &mut fjall::SingleWriterWriteTx,
        epoch: u64,
        key: Vec<u8>,
        old: BackupTx,
    ) -> Result<(), MetaError> {
        if old.records.is_empty() {
            return super::aside::drop_hole_tx(tx, self, key);
        }
        let why = super::aside::Why::Settled(&Default::default());
        let old = super::member::MemberTx::from_backup(old);
        super::aside::discard_tx(tx, self, key, epoch, &old, why)
    }

    fn backup_append_inner(
        &self,
        epoch: u64,
        txs: &[BackupTx],
        how: Append,
    ) -> Result<(TailAppend, Option<NumbersGiven>), MetaError> {
        if txs.is_empty() {
            return Ok((TailAppend::Held, None));
        }
        let above = matches!(how, Append::Above | Append::AboveWithoutGap);
        let contiguous = !matches!(how, Append::Stream | Append::Above);
        // (Of `txs` as given: a hole at its end may go to a stored row, below which is a gap.)
        let tip = txs.iter().map(|t| t.last).max().unwrap_or(0);
        #[cfg(any(test, feature = "test-util"))]
        if contiguous {
            read_fault::check().inspect_err(|_| read_fault::note_append_hit())?;
        }
        // Every live key of the tail is at or above the floor (`backup_trim`
        // keeps it; a resend lowers it below, after the commit), so the
        // probe for a stored span reaching into a transaction starts there
        // and walks none of the tombstones the trims left below it (Round
        // 2): from the floor of this epoch, or from this batch's lowest key
        // if that is lower; past this epoch, nothing of it is left.
        let lowest = txs.iter().map(|t| t.first).min().unwrap_or(0);
        let _marks = self.mark_writes();
        let probe_from = match *self.backup_tail_floor.lock().unwrap() {
            Some((e, _)) if e > epoch => None,
            Some((e, f)) if e == epoch => Some(f.min(lowest)),
            _ => Some(0),
        };
        let mut top = *self.backup_tail_top.lock().unwrap();
        // A tail whose spans lie over each other says two things of one row, and a
        // merge would drop the row under the hole: it does not hold the row.
        let doubt = if contiguous {
            rows_in_doubt(txs)
        } else {
            Vec::new()
        };
        if let Some((first, _)) = doubt.first() {
            tracing::error!(epoch, rows = ?doubt, "a tail to adopt has spans over its own rows: not held");
            let acked = first.saturating_sub(1);
            return Ok((TailAppend::Gap { acked }, None));
        }
        let mut tx = self.db.write_tx();
        let adopted = if how == Append::Adopt {
            Some(self.rows_over_holes_tx(&mut tx, epoch, txs)?)
        } else {
            None
        };
        let txs = adopted.as_deref().unwrap_or(txs);
        // ADR-59 part B (D2): what a `DropHeld` retired is stored as a hole,
        // where it lands on no stored span (the gate's `tail_retired` rule
        // covers the rest).
        let holed = super::dropped::without_dropped_tx(&mut tx, self, epoch, txs)?;
        let hole_of = |i: usize| holed.as_ref().map(|h| &h[i]);
        // The mark, lowered by what this batch sends again: a probe for a
        // stored span never goes below it.
        let marked = self.tail_from(epoch);
        let mut from = marked;
        let mut given_again = None;
        for (i, t) in txs.iter().enumerate() {
            // Sent again from below the mark: the hidden rows from there on
            // go, as if the trim had removed them, and the batch is stored as
            // into a tail without them.
            if t.first < from {
                let mut hidden: Vec<(Vec<u8>, BackupTx)> = Vec::new();
                for guard in tx.range(
                    &self.backup_tail,
                    tail_key(epoch, t.first)..tail_key(epoch, from),
                ) {
                    let (k, v) = guard.into_inner()?;
                    hidden.push((k.to_vec(), crate::record::from_bytes_exact(&v)?));
                }
                for (k, old) in hidden {
                    // (The very row sent again stays: the batch writes it.
                    // Another one for its number goes, judged like any row
                    // that does.)
                    let again =
                        (txs.iter()).any(|n| n.first == old.first && n.records == old.records);
                    if old.records.is_empty() {
                        super::aside::drop_hole_tx(&mut tx, self, k)?;
                    } else if !again {
                        let why = super::aside::Why::LeftOut(&Default::default());
                        let old = super::member::MemberTx::from_backup(old);
                        super::aside::discard_tx(&mut tx, self, k, epoch, &old, why)?;
                    }
                }
                from = t.first;
                top = None;
            }
            // Past every stored span of the epoch (an append's steady
            // state): nothing to supersede, nothing that spans it.
            if top.is_some_and(|(e, last)| e == epoch && last < t.first) {
                tx.insert(
                    &self.backup_tail,
                    tail_key(epoch, t.first),
                    postcard::to_allocvec(hole_of(i).unwrap_or(t))?,
                );
                top = Some((epoch, t.last));
                continue;
            }
            let new = hole_of(i).unwrap_or(t);
            if above && !new.records.is_empty() {
                let probe = probe_from.map(|p| p.max(from));
                let given = self.make_room_tx(&mut tx, epoch, new, probe)?;
                given_again = given_again.or(given);
                top = None;
            }
            // A resend from a boundary (a holder that restarted, a backup
            // brought up again) streams the rows its journal no longer has
            // as one hole, where an earlier send had their transactions:
            // the hole supersedes every copy it spans, or the copies keyed
            // inside it break the contiguous hold (`backup_acked`, the
            // sealed tail's `through`) at the hole's end, and a successor
            // drops the acknowledged rows past it as never acknowledged
            // (metered-shared+links seed 1479). Rows a journal no longer
            // has never come back under the same seq, so a transaction a
            // stored hole spans is a late copy of rows gone: not kept.
            //
            // Both rest on every span (a transaction, a hole) beginning and
            // ending on transaction boundaries: a stored span keyed inside
            // `t` ends inside it, and none below it reaches into it, except
            // a stored hole over a late copy or over the start of a hole
            // (merged). A producer that breaks that is a bug the debug build
            // stops at, not a hold that shrinks.
            let at = tail_key(epoch, t.first);
            let end = tail_key(epoch, t.last);
            let mut inside: Vec<(Vec<u8>, BackupTx)> = Vec::new();
            for guard in tx.range(&self.backup_tail, at.clone()..=end) {
                let (k, v) = guard.into_inner()?;
                inside.push((k.to_vec(), crate::record::from_bytes_exact(&v)?));
            }
            let below: Option<BackupTx> = match probe_from {
                Some(probe) if probe.max(from) < t.first => {
                    match tx
                        .range(
                            &self.backup_tail,
                            tail_key(epoch, probe.max(from))..at.clone(),
                        )
                        .next_back()
                    {
                        Some(guard) => {
                            let (_, v) = guard.into_inner()?;
                            Some(crate::record::from_bytes_exact(&v)?)
                        }
                        None => None,
                    }
                }
                _ => None,
            };
            let reaches = below.as_ref().filter(|o| o.last >= t.first);
            if !t.records.is_empty()
                && (reaches.is_some_and(|o| o.records.is_empty())
                    || inside.iter().any(|(_, o)| o.records.is_empty()))
            {
                // A late copy of rows a stored hole already spans.
                // (Of a tail that a claim adopts: one that the log has.)
                debug_assert!(
                    reaches.is_none_or(|o| o.records.is_empty() && o.last >= t.last)
                        && inside
                            .iter()
                            .all(|(_, o)| o.records.is_empty() || o.last <= t.last),
                    "a late copy {}..={} of epoch {epoch} straddles a stored span",
                    t.first,
                    t.last
                );
                // (Not stored; but the number may have been given out again,
                // for a change the log does not have.)
                let late = super::member::MemberTx::from_backup(t.clone());
                let why = super::aside::Why::Settled(&Default::default());
                super::aside::judge_tx(&mut tx, self, epoch, &late, why)?;
                continue;
            }
            if t.records.is_empty() {
                // One hole writer (ADR-59 part B): a hole that begins inside a
                // stored one (a resend from a boundary inside a span its
                // journal no longer has), or lies inside a wider one keyed
                // where it begins (a resend of a narrower hole over the wider
                // one that merged it with the rows after it), is one hole over
                // both, keyed where the stored one begins. The wider never
                // shrinks: the late copies it spans stay gone.
                let below_hole = reaches.filter(|o| o.records.is_empty());
                let wider = inside
                    .iter()
                    .map(|(_, o)| o)
                    .filter(|o| o.records.is_empty() && o.last > t.last)
                    .max_by_key(|o| o.last);
                if below_hole.is_some() || wider.is_some() {
                    let starts = below_hole.unwrap_or(t);
                    let merged = BackupTx {
                        first: starts.first,
                        last: t
                            .last
                            .max(below_hole.map_or(0, |o| o.last))
                            .max(wider.map_or(0, |o| o.last)),
                        records: Vec::new(),
                        origin: match (below_hole, wider) {
                            (Some(o), _) => o.origin,
                            (None, Some(w)) if w.first == t.first => w.origin,
                            _ => t.origin,
                        },
                    };
                    debug_assert!(
                        inside.iter().all(|(_, i)| i.last <= merged.last),
                        "a stored span of epoch {epoch} keyed inside {}..={} ends past it",
                        t.first,
                        t.last
                    );
                    for (k, old) in inside {
                        self.discard_span_tx(&mut tx, epoch, k, old)?;
                    }
                    tx.insert(
                        &self.backup_tail,
                        tail_key(epoch, merged.first),
                        postcard::to_allocvec(&merged)?,
                    );
                    top = None;
                    continue;
                }
            }
            debug_assert!(
                reaches.is_none(),
                "a stored span of epoch {epoch} reaches into {}..={} (hole {}): {:?}",
                t.first,
                t.last,
                t.records.is_empty(),
                reaches.map(|o| (o.first, o.last, o.records.len()))
            );
            debug_assert!(
                inside.iter().all(|(_, o)| o.last <= t.last),
                "a stored span of epoch {epoch} keyed inside {}..={} ends past it",
                t.first,
                t.last
            );
            let stored = if inside.is_empty() && reaches.is_none() {
                hole_of(i).unwrap_or(t)
            } else {
                t
            };
            for (k, old) in inside {
                if k != at {
                    self.discard_span_tx(&mut tx, epoch, k, old)?;
                } else if !old.records.is_empty() && old.records != stored.records {
                    // Other records at this seq (or a hole): the old row goes.
                    let why = if stored.records.is_empty() {
                        super::aside::Why::Settled(&Default::default())
                    } else {
                        super::aside::Why::LeftOut(&Default::default())
                    };
                    let old = super::member::MemberTx::from_backup(old);
                    super::aside::judge_tx(&mut tx, self, epoch, &old, why)?;
                }
            }
            tx.insert(&self.backup_tail, at, postcard::to_allocvec(stored)?);
            top = None;
        }
        // Where the epoch's highest stored span ends (spans do not overlap,
        // so the highest key's): one seek, after a batch that probed.
        if top.is_none() {
            if let Some(guard) = tx
                .range(
                    &self.backup_tail,
                    tail_key(epoch, from)..=tail_key(epoch, u64::MAX),
                )
                .next_back()
            {
                let (_, v) = guard.into_inner()?;
                let o: BackupTx = crate::record::from_bytes_exact(&v)?;
                top = Some((epoch, o.last));
            }
        }
        // (A `DropHeld` appended here holes nothing: the drop is decided when
        // the log carries the record, not when the backup is streamed it. A
        // holder deposed before the record ships leaves its tail's rows
        // standing; the log's segment that carries the record holes them,
        // `hole_tail_rolled_back_tx` from the segment apply.)
        if contiguous {
            // The hold the merge left, walked as `backup_acked` does, in the
            // same transaction: a gap drops it (nothing was written).
            let mut acked = 0;
            let mut prev: Option<u64> = None;
            for guard in tx.range(
                &self.backup_tail,
                tail_key(epoch, from)..=tail_key(epoch, u64::MAX),
            ) {
                let (_, v) = guard.into_inner()?;
                let o: BackupTx = crate::record::from_bytes_exact(&v)?;
                if prev.is_some_and(|p| o.first != p + 1) {
                    break;
                }
                acked = o.last;
                prev = Some(o.last);
            }
            if acked < tip {
                return Ok((TailAppend::Gap { acked }, None));
            }
        }
        if from != marked {
            tx.insert(&self.local, mark_key(epoch).into_bytes(), from.to_string());
        }
        if let Some(given) = given_again {
            self.note_given_again_tx(&mut tx, epoch, given)?;
        }
        tx.commit()?;
        if from != marked {
            self.set_tail_from(epoch, from);
        }
        // A resend can land below the floor (from the contiguous
        // acknowledgement, under a batch held ahead of a gap).
        let mut floor = self.backup_tail_floor.lock().unwrap();
        if let Some(f) = *floor {
            *floor = Some(f.min((epoch, lowest)));
        }
        *self.backup_tail_top.lock().unwrap() = top;
        Ok((TailAppend::Held, given_again))
    }

    /// Adds `given` to the [`GivenAgainNote`]: the first time's epoch, number and moment stay.
    fn note_given_again_tx(
        &self,
        tx: &mut fjall::SingleWriterWriteTx,
        epoch: u64,
        given: NumbersGiven,
    ) -> Result<(), MetaError> {
        // (A note that cannot be read is written anew: failing here would stop this node from
        // storing or trimming the tail at all.)
        let old = tx.get(&self.local, KV_GIVEN_AGAIN)?.and_then(|v| {
            crate::record::from_bytes_exact::<GivenAgainNote>(&v)
                .inspect_err(|error| {
                    tracing::error!(%error, "the note of numbers given again cannot be read; \
                                    it is written anew")
                })
                .ok()
        });
        let note = match old {
            Some(first) => GivenAgainNote {
                times: first.times.saturating_add(1),
                kept: first.kept.saturating_add(given.kept),
                ..first
            },
            None => GivenAgainNote {
                epoch,
                from: given.from,
                found_unix_ms: super::aside::now_ms(),
                times: 1,
                kept: given.kept,
            },
        };
        tx.insert(&self.local, KV_GIVEN_AGAIN, postcard::to_allocvec(&note)?);
        Ok(())
    }

    /// The [`GivenAgainNote`], if a holder ever gave numbers again over what this node held.
    pub fn given_again_note(&self) -> Result<Option<GivenAgainNote>, MetaError> {
        let r = self.db.read_tx();
        match r.get(&self.local, KV_GIVEN_AGAIN)? {
            Some(v) => Ok(Some(crate::record::from_bytes_exact(&v)?)),
            None => Ok(None),
        }
    }

    /// Makes room for `new`, a row above everything its bring-up sent, among the stored
    /// spans from an earlier one. A hole under it is cut around it. A row of another
    /// change under its numbers: every span from there on goes, judged against the log.
    /// (The holder lost all of it: left here, a claim would apply old changes on top of
    /// new ones with those between missing.) `probe`: where to look for a span that
    /// begins below `new` and reaches into it (`None`: none can).
    fn make_room_tx(
        &self,
        tx: &mut fjall::SingleWriterWriteTx,
        epoch: u64,
        new: &BackupTx,
        probe: Option<u64>,
    ) -> Result<Option<NumbersGiven>, MetaError> {
        let mut over: Vec<BackupTx> = Vec::new();
        if let Some(probe) = probe.filter(|p| *p < new.first) {
            let below = tail_key(epoch, probe)..tail_key(epoch, new.first);
            if let Some(guard) = tx.range(&self.backup_tail, below).next_back() {
                let below: BackupTx = crate::record::from_bytes_exact(&guard.into_inner()?.1)?;
                if below.last >= new.first {
                    over.push(below);
                }
            }
        }
        let inside = tail_key(epoch, new.first)..=tail_key(epoch, new.last);
        for guard in tx.range(&self.backup_tail, inside) {
            over.push(crate::record::from_bytes_exact(&guard.into_inner()?.1)?);
        }
        let other = |o: &BackupTx| !is_hole(o) && !o.same_change(new);
        if !over.iter().any(other) {
            for hole in over.iter().filter(|o| is_hole(o)) {
                super::aside::drop_hole_tx(tx, self, tail_key(epoch, hole.first))?;
                for part in outside_of(hole, &[(new.first, new.last)]) {
                    let key = tail_key(epoch, part.first);
                    tx.insert(&self.backup_tail, key, postcard::to_allocvec(&part)?);
                }
            }
            return Ok(None);
        }
        let below = over.first().filter(|o| o.first < new.first);
        let moved = self.aside_moved.load(Ordering::Relaxed);
        self.set_aside_from_tx(tx, epoch, below.map_or(new.first, |o| o.first))?;
        // (What a span that begins lower had below `new` stays counted as a hole.)
        if let Some(below) = below {
            let hole = BackupTx {
                first: below.first,
                last: new.first - 1,
                records: Vec::new(),
                origin: below.origin,
            };
            let key = tail_key(epoch, hole.first);
            tx.insert(&self.backup_tail, key, postcard::to_allocvec(&hole)?);
        }
        let kept = (self.aside_moved.load(Ordering::Relaxed)).saturating_sub(moved);
        Ok(Some(NumbersGiven {
            from: new.first,
            kept,
        }))
    }

    /// Removes every stored span of `epoch` keyed at or above `from`; a change that the log does
    /// not have goes to the kept-aside list.
    fn set_aside_from_tx(
        &self,
        tx: &mut fjall::SingleWriterWriteTx,
        epoch: u64,
        from: u64,
    ) -> Result<(), MetaError> {
        let mut doomed: Vec<(Vec<u8>, BackupTx)> = Vec::new();
        for guard in tx.range(
            &self.backup_tail,
            tail_key(epoch, from)..=tail_key(epoch, u64::MAX),
        ) {
            let (k, v) = guard.into_inner()?;
            doomed.push((k.to_vec(), crate::record::from_bytes_exact(&v)?));
        }
        for (key, old) in doomed {
            if is_hole(&old) {
                super::aside::drop_hole_tx(tx, self, key)?;
            } else {
                let why = super::aside::Why::LeftOut(&Default::default());
                let old = super::member::MemberTx::from_backup(old);
                super::aside::discard_tx(tx, self, key, epoch, &old, why)?;
            }
        }
        Ok(())
    }

    /// The highest `last` held for `epoch` (0: nothing).
    pub fn backup_acked(&self, epoch: u64) -> Result<u64, MetaError> {
        #[cfg(any(test, feature = "test-util"))]
        read_fault::check()?;
        // The highest `last` reached *contiguously* from the oldest held
        // transaction: what a restart reports as held must not skip a gap
        // (the holder would never fill it). It cannot see one below the
        // oldest transaction, where rows may have been trimmed: a backup
        // stores no batch ahead of a gap, and checks at a start that its
        // tail continues the log (`prove_hold` in the authority core).
        let r = self.db.read_tx();
        let mut acked = 0;
        let mut prev: Option<u64> = None;
        for guard in r.range(
            &self.backup_tail,
            tail_key(epoch, self.tail_from(epoch))..=tail_key(epoch, u64::MAX),
        ) {
            let (_, v) = guard.into_inner()?;
            let t: BackupTx = crate::record::from_bytes_exact(&v)?;
            // (Stops at the first gap before the next row is decoded: a row
            // past it that cannot be read does not fail the hold.)
            if !extends_hold(prev, t.first) {
                break;
            }
            acked = t.last;
            prev = Some(t.last);
        }
        Ok(acked)
    }

    /// The tail held for `epoch`, oldest first.
    pub fn backup_tail(&self, epoch: u64) -> Result<Vec<BackupTx>, MetaError> {
        #[cfg(any(test, feature = "test-util"))]
        read_fault::check()?;
        let r = self.db.read_tx();
        let mut out = Vec::new();
        for guard in r.range(
            &self.backup_tail,
            tail_key(epoch, self.tail_from(epoch))..=tail_key(epoch, u64::MAX),
        ) {
            let (_, v) = guard.into_inner()?;
            out.push(crate::record::from_bytes_exact(&v)?);
        }
        Ok(out)
    }

    /// Every epoch's held tail, in key order (epoch, then first row): one
    /// scan where a reader would otherwise ask each epoch (the simulation's
    /// oracle looks for a rid's row in any of them). The holder's tail
    /// only: the member copies and the delegates' streams past
    /// [`super::member::MEMBER_COPY_BASE`] are not `BackupTx` rows
    /// ([`Meta::member_copy`], [`Meta::deleg_backup_tail_all`]).
    pub fn backup_tail_all(&self) -> Result<Vec<BackupTx>, MetaError> {
        let r = self.db.read_tx();
        let mut out = Vec::new();
        for guard in r.range(
            &self.backup_tail,
            tail_key(0, 0)..tail_key(super::member::MEMBER_COPY_BASE, 0),
        ) {
            let (k, v) = guard.into_inner()?;
            let (epoch, first) = decode_tail_key(&k)?;
            if first < self.tail_from(epoch) {
                continue;
            }
            out.push(crate::record::from_bytes_exact(&v)?);
        }
        Ok(out)
    }

    /// A segment of `epoch` applied, carrying journal `rows` and shipping
    /// through `through`: delete every transaction of `epoch` it confirms
    /// (its `last` is a row, or at or below `through`), and every
    /// transaction of an older epoch (that tenure is over; what it did
    /// not ship, its successor already re-shipped or stranded).
    ///
    /// If the segment has another change under a number of a stored one (of any length: a
    /// transaction is in one segment, whole), the holder lost its journal from there on and gave
    /// that number again: what is stored from there on goes to the kept-aside list as well, or a
    /// claim would apply it on top of the new change. (Not for a
    /// row hidden before, on the holder's word: what is above that one can be of the holder's
    /// present journal, and acknowledged. Here it can't be: rows are stored above a number only
    /// once the holder has sent that number's row, which replaces the old one, or has said that
    /// it shipped, which hides it.)
    ///
    /// Round 2: a backup is appended to and trimmed once per holder
    /// append, and a scan from the keyspace's start walks every
    /// tombstone the earlier trims left in the memtable (milliseconds,
    /// growing) before it reaches the live tail. The scan starts at the
    /// floor (`backup_tail_floor`) and stops at the first transaction of
    /// `epoch` that begins above everything the caller can trim: a
    /// transaction's `last` is at least its `first`, so nothing beyond
    /// it is doomed. Nothing to remove, nothing committed.
    pub fn backup_trim(
        &self,
        epoch: u64,
        through: u64,
        rows: &[u64],
    ) -> Result<TailTrimmed, MetaError> {
        self.backup_trim_with(epoch, through, rows, false)
    }

    /// [`Self::backup_trim`] for `epoch` alone: the rows of older epochs stay.
    pub fn backup_trim_epoch(
        &self,
        epoch: u64,
        through: u64,
        rows: &[u64],
    ) -> Result<TailTrimmed, MetaError> {
        self.backup_trim_with(epoch, through, rows, true)
    }

    /// Whether the tail may have rows of an epoch before `epoch`: `false` is certain.
    pub fn backup_tail_may_be_older(&self, epoch: u64) -> bool {
        let floor = *self.backup_tail_floor.lock().unwrap();
        floor.is_none_or(|(first, _)| first < epoch)
    }

    fn backup_trim_with(
        &self,
        epoch: u64,
        through: u64,
        rows: &[u64],
        keep_older: bool,
    ) -> Result<TailTrimmed, MetaError> {
        let _marks = self.mark_writes();
        let mut floor = self.backup_tail_floor.lock().unwrap();
        let start = match *floor {
            Some(f) if f <= (epoch, u64::MAX) => tail_key(f.0, f.1),
            Some(_) => return Ok(TailTrimmed::default()),
            None => tail_key(0, 0),
        };
        let stop = rows.iter().copied().max().unwrap_or(0).max(through);
        let row_set: std::collections::BTreeSet<u64> = rows.iter().copied().collect();
        let mut tx = self.db.write_tx();
        // How far the log this replica applied has come: a row that goes
        // before that, on the holder's word, is judged once it is there.
        let passed = super::member::log_passed_through_tx(&tx, self, epoch)?;
        // Rows that go, and rows that stay as holes: judged (`aside`).
        let mut doomed: Vec<(Vec<u8>, u64, BackupTx)> = Vec::new();
        let mut holes: Vec<(Vec<u8>, u64, BackupTx)> = Vec::new();
        // Changes under other numbers of the segment than their last one.
        let mut cut_into: Vec<super::member::MemberTx> = Vec::new();
        let mut survivor: Option<(u64, u64)> = None;
        // Where the rows of `epoch` that stay hidden end, and the older epochs
        // whose rows go.
        let marked = self.tail_from(epoch);
        let mut from = marked;
        // Rows this trim hides: gone for every reader, like those it removes.
        let mut hidden = 0;
        let mut first_hidden = None;
        // An older epoch's tail goes whole, its hidden rows too (they lie
        // below the floor).
        let older: Vec<(u64, u64)> = (self.marks().into_iter())
            .filter(|(e, _)| !keep_older && *e < epoch)
            .collect();
        for (e, _) in &older {
            for guard in tx.range(&self.backup_tail, self.hidden_keys(*e)) {
                let (k, v) = guard.into_inner()?;
                doomed.push((k.to_vec(), *e, crate::record::from_bytes_exact(&v)?));
            }
        }
        // (Counted when they were hidden.)
        let counted = doomed.len();
        for guard in tx.range(&self.backup_tail, start..=tail_key(epoch, u64::MAX)) {
            let (k, v) = guard.into_inner()?;
            let (e, first) = decode_tail_key(&k)?;
            if e < epoch {
                // (The holder's tails only: the copies and the delegates'
                // streams lie above every epoch.)
                match keep_older {
                    true => survivor = Some(survivor.map_or((e, first), |s| s.min((e, first)))),
                    false if first < self.tail_from(e) => {}
                    false => doomed.push((k.to_vec(), e, crate::record::from_bytes_exact(&v)?)),
                }
                continue;
            }
            if first > stop {
                survivor = Some(survivor.map_or((e, first), |s| s.min((e, first))));
                break;
            }
            let t: BackupTx = crate::record::from_bytes_exact(&v)?;
            // Said shipped, and this node has not read the log that far: the
            // row stays, below the mark.
            if t.last <= through && t.last > passed && super::aside::changes_something(&t.records) {
                from = from.max(t.last.saturating_add(1));
                first_hidden.get_or_insert(first);
                hidden += usize::from(first >= marked);
                continue;
            }
            if t.last <= through {
                doomed.push((k.to_vec(), e, t));
            } else if row_set.contains(&t.last) {
                // Shipped ahead of a row still deferred on the holder (above
                // `through`): in the log, so not part of what a successor
                // re-ships — but not a gap in the tail either. Plan 43 C1-4
                // (D6): the contiguous prefix a sealer's hold reaches
                // (`backup_acked`, the `through` of its marker) is counted
                // across it, so the row stays as a hole (the shape a shipped
                // or dropped row has in a holder's stream) until `through`
                // passes it. Trimmed away, the next transactions looked like
                // rows beyond a gap, never acknowledged, and a successor
                // dropped them from its re-ship.
                if !t.records.is_empty() {
                    holes.push((k.to_vec(), e, t));
                }
                survivor = Some(survivor.map_or((e, first), |s| s.min((e, first))));
            } else {
                survivor = Some(survivor.map_or((e, first), |s| s.min((e, first))));
                if !is_hole(&t) && row_set.range(first..=t.last).next().is_some() {
                    cut_into.push(super::member::MemberTx::from_backup(t));
                }
            }
        }
        // Every live key of `epoch` (and of an older one that stays) is at or above
        // the lowest survivor; with none, a later append begins above
        // what the holder shipped through.
        *floor = Some(survivor.unwrap_or((epoch, through.saturating_add(1))));
        let n = doomed.len() + holes.len();
        let judged =
            |rows: Vec<(Vec<u8>, u64, BackupTx)>| -> Vec<(Vec<u8>, u64, super::member::MemberTx)> {
                let row = |(k, e, t)| (k, e, super::member::MemberTx::from_backup(t));
                rows.into_iter().map(row).collect()
            };
        let (doomed, holes) = (judged(doomed), judged(holes));
        let now = self.shipped_now.lock().unwrap();
        let moved = self.aside_moved.load(Ordering::Relaxed);
        // The first change under whose numbers the segment has another one, and where what goes
        // with it begins (one that `last` shows as shipped goes, or becomes a hole, by itself).
        let mut given: Option<(u64, u64)> = None;
        let shipped = (doomed.iter().chain(&holes)).filter(|(_, e, _)| *e == epoch);
        let shipped = shipped.map(|(_, _, row)| (row, row.tx.last.saturating_add(1)));
        for (row, from) in shipped.chain(cut_into.iter().map(|row| (row, row.tx.first))) {
            let (first, last) = (row.tx.first, row.tx.last);
            // (A hidden one, seen here after a restart, is judged by itself.)
            if first >= marked
                && row_set.range(first..=last).next().is_some()
                && given.is_none_or(|(lowest, _)| first < lowest)
                && super::aside::log_lacks_tx(&tx, self, epoch, row, &now)?
            {
                given = Some((first, from));
            }
        }
        for (k, e, row) in doomed {
            let why = if e < epoch {
                super::aside::Why::OldTail
            } else {
                now.why(&row)
            };
            super::aside::discard_tx(&mut tx, self, k, e, &row, why)?;
        }
        for (k, e, row) in holes {
            let (first, last) = (row.tx.first, row.tx.last);
            super::aside::judge_tx(&mut tx, self, e, &row, now.why(&row))?;
            tx.insert(
                &self.backup_tail,
                k,
                postcard::to_allocvec(&BackupTx {
                    first,
                    last,
                    records: Vec::new(),
                    origin: (0, 0),
                })?,
            );
        }
        drop(now);
        if let Some((_, first)) = given {
            self.set_aside_from_tx(&mut tx, epoch, first.max(from))?;
        }
        let moved = (self.aside_moved.load(Ordering::Relaxed)).saturating_sub(moved);
        for (e, _) in &older {
            tx.remove(&self.local, mark_key(*e).into_bytes());
        }
        if from != marked {
            tx.insert(&self.local, mark_key(epoch).into_bytes(), from.to_string());
        }
        if n == 0 && given.is_none() && from == marked && older.is_empty() {
            tx.rollback();
            return Ok(TailTrimmed::default());
        }
        let given_again = given.map(|(from, _)| NumbersGiven { from, kept: moved });
        if let Some(given) = given_again {
            self.note_given_again_tx(&mut tx, epoch, given)?;
        }
        tx.commit()?;
        for (e, _) in older {
            self.set_tail_from(e, 0);
        }
        // (A mark that there was keeps its `low`: what it hid lies below what this trim hid.)
        let new = marked == 0;
        self.set_tail_from(epoch, from);
        if let Some(low) = first_hidden.filter(|_| new) {
            self.set_tail_low(epoch, low);
        }
        Ok(TailTrimmed {
            gone: n + hidden - counted,
            given_again,
        })
    }

    // ------------------------------------------------- the trimmed mark
    //
    // A trim on the holder's word can run ahead of this replica's log: the
    // holder may have lost its journal and given such a number to another
    // change (`aside`). Those rows are not removed then. The mark of their
    // epoch hides them from every reader of the tail, as if they were gone,
    // and they are judged and removed once the log here has passed them.
    // No row is written a second time.

    /// The first seq of `epoch`'s tail that is not hidden (0: none are).
    /// Every reader of a tail starts here.
    pub(crate) fn tail_from(&self, epoch: u64) -> u64 {
        let marks = self.backup_marks.lock().unwrap_or_else(|e| e.into_inner());
        marks.get(&epoch).map_or(0, |m| m.from)
    }

    /// The keys under which `epoch`'s hidden rows are (empty: it has no mark).
    fn hidden_keys(&self, epoch: u64) -> std::ops::Range<Vec<u8>> {
        let marks = self.backup_marks.lock().unwrap_or_else(|e| e.into_inner());
        let mark = marks.get(&epoch).copied();
        let TailMark { from, low } = mark.unwrap_or(TailMark { from: 0, low: 0 });
        tail_key(epoch, low)..tail_key(epoch, from)
    }

    /// No stored key of `epoch` is below `low` any more.
    fn set_tail_low(&self, epoch: u64, low: u64) {
        let mut marks = self.backup_marks.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(mark) = marks.get_mut(&epoch) {
            mark.low = low.min(mark.from);
        }
    }

    fn set_tail_from(&self, epoch: u64, from: u64) {
        let mut marks = self.backup_marks.lock().unwrap_or_else(|e| e.into_inner());
        if from == 0 {
            marks.remove(&epoch);
            return;
        }
        let mark = marks.entry(epoch).or_insert(TailMark { from, low: 0 });
        *mark = TailMark {
            from,
            low: mark.low.min(from),
        };
    }

    fn marks(&self) -> Vec<(u64, u64)> {
        let marks = self.backup_marks.lock().unwrap_or_else(|e| e.into_inner());
        marks.iter().map(|(e, m)| (*e, m.from)).collect()
    }

    /// [`Meta::backup_mark_writes`].
    pub(crate) fn mark_writes(&self) -> std::sync::MutexGuard<'_, ()> {
        (self.backup_mark_writes.lock()).unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn forget_tail_marks(&self) {
        let mut marks = self.backup_marks.lock().unwrap_or_else(|e| e.into_inner());
        marks.clear();
    }

    pub(crate) fn has_tail_marks(&self) -> bool {
        let marks = self.backup_marks.lock().unwrap_or_else(|e| e.into_inner());
        !marks.is_empty()
    }

    /// The marks, at open.
    pub(crate) fn load_tail_marks(&self) -> Result<(), MetaError> {
        let number = |b: &[u8]| {
            std::str::from_utf8(b)
                .ok()
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or_else(|| MetaError::Invalid("a mark of the backup tail".into()))
        };
        for guard in self
            .db
            .read_tx()
            .prefix(&self.local, MARK_PREFIX.as_bytes())
        {
            let (k, v) = guard.into_inner()?;
            let epoch = number(k.get(MARK_PREFIX.len()..).unwrap_or(&[]))?;
            self.set_tail_from(epoch, number(&v)?);
        }
        Ok(())
    }

    /// The log here came further: judge and remove the hidden rows it has
    /// passed.
    pub(crate) fn backup_drop_marked(&self) -> Result<(), MetaError> {
        for (epoch, _) in self.marks() {
            let _marks = self.mark_writes();
            let from = self.tail_from(epoch);
            if from == 0 {
                continue;
            }
            #[cfg(test)]
            run_before_drop_tx();
            let mut tx = self.db.write_tx();
            let passed = super::member::log_passed_through_tx(&tx, self, epoch)?;
            let over = super::applied_pos_at(&tx, &self.local)?.is_some_and(|p| p.epoch > epoch);
            let mut gone: Vec<(Vec<u8>, BackupTx)> = Vec::new();
            let mut left = None;
            let keys = self.hidden_keys(epoch);
            debug_assert!(
                tx.range(&self.backup_tail, tail_key(epoch, 0)..keys.start.clone())
                    .next()
                    .is_none(),
                "a stored row below the mark's low end"
            );
            for guard in tx.range(&self.backup_tail, keys) {
                let (k, v) = guard.into_inner()?;
                let t: BackupTx = crate::record::from_bytes_exact(&v)?;
                if !over && t.last > passed {
                    left = Some(t.first);
                    break;
                }
                gone.push((k.to_vec(), t));
            }
            if let (true, Some(low)) = (gone.is_empty(), left) {
                self.set_tail_low(epoch, low);
                tx.rollback();
                continue;
            }
            let now = self.shipped_now.lock().unwrap_or_else(|e| e.into_inner());
            for (k, t) in gone {
                let row = super::member::MemberTx::from_backup(t);
                let why = if over {
                    super::aside::Why::OldTail
                } else {
                    now.why(&row)
                };
                super::aside::discard_tx(&mut tx, self, k, epoch, &row, why)?;
            }
            drop(now);
            if left.is_none() {
                tx.remove(&self.local, mark_key(epoch).into_bytes());
            }
            tx.commit()?;
            match left {
                Some(low) => self.set_tail_low(epoch, low),
                None => self.set_tail_from(epoch, 0),
            }
        }
        Ok(())
    }

    /// What is known of the tail in memory, as after a restart.
    #[cfg(any(test, feature = "test-util"))]
    pub fn reload_tail_for_tests(&self) {
        *self.backup_tail_floor.lock().unwrap() = None;
        *self.backup_tail_top.lock().unwrap() = None;
        *self.shipped_now.lock().unwrap() = Default::default();
        self.forget_tail_marks();
        self.load_tail_marks().unwrap();
    }

    /// Every row with a change that a mark still hides, and its epoch, whether
    /// or not the log here has passed it.
    #[cfg(any(test, feature = "test-util"))]
    pub fn hidden_tail_rows_for_tests(&self) -> Result<Vec<(u64, BackupTx)>, MetaError> {
        let r = self.db.read_tx();
        let mut rows = Vec::new();
        for (epoch, from) in self.marks() {
            for guard in r.range(&self.backup_tail, tail_key(epoch, 0)..tail_key(epoch, from)) {
                let t: BackupTx = crate::record::from_bytes_exact(&guard.into_inner()?.1)?;
                if super::aside::changes_something(&t.records) {
                    rows.push((epoch, t));
                }
            }
        }
        Ok(rows)
    }

    /// How many rows the holder said were shipped and wait for this node to
    /// apply the log that far: not judged yet, so neither removed, nor listed
    /// as kept, nor known to be in the log.
    pub fn kept_aside_waiting(&self) -> Result<u64, MetaError> {
        Ok(self.kept_aside_waiting_size()?.0)
    }

    /// Their number and the bytes they are stored in: a backup that falls
    /// behind the log holds more of them.
    pub fn kept_aside_waiting_size(&self) -> Result<(u64, u64), MetaError> {
        self.kept_aside_waiting_at(&self.db.read_tx())
    }

    pub(crate) fn kept_aside_waiting_at(&self, r: &impl Readable) -> Result<(u64, u64), MetaError> {
        let (mut n, mut bytes) = (0u64, 0u64);
        self.each_waiting(r, |_, stored| {
            n = n.saturating_add(1);
            bytes = bytes.saturating_add(stored as u64);
        })?;
        Ok((n, bytes))
    }

    /// What the first `limit` of them do, for a person, and how many there are.
    pub(super) fn waiting_named(&self, limit: usize) -> Result<(u64, Vec<String>), MetaError> {
        let (mut n, mut lines) = (0u64, Vec::new());
        self.each_waiting(&self.db.read_tx(), |t, _| {
            n = n.saturating_add(1);
            if lines.len() < limit {
                lines.push(self.records_named(&t.records));
            }
        })?;
        Ok((n, lines))
    }

    /// Each of them, with the bytes it is stored in.
    fn each_waiting(
        &self,
        r: &impl Readable,
        mut see: impl FnMut(&BackupTx, usize),
    ) -> Result<(), MetaError> {
        for (epoch, _) in self.marks() {
            let passed = super::member::log_passed_through_tx(r, self, epoch)?;
            for guard in r.range(&self.backup_tail, self.hidden_keys(epoch)) {
                let v = guard.into_inner()?.1;
                let t: BackupTx = crate::record::from_bytes_exact(&v)?;
                if t.last > passed && super::aside::changes_something(&t.records) {
                    see(&t, v.len());
                }
            }
        }
        Ok(())
    }

    /// Forget the role and its tail (the holder reconfigured this node out, or
    /// the lease moved on). What the log does not show and no member copy has
    /// is kept aside, whoever says that the rows are safe.
    pub fn backup_clear(&self) -> Result<(), MetaError> {
        let _marks = self.mark_writes();
        *self.backup_tail_floor.lock().unwrap() = None;
        *self.backup_tail_top.lock().unwrap() = None;
        let mut tx = self.db.write_tx();
        backup_clear_tx(&mut tx, self, &Default::default())?;
        tx.commit()?;
        self.forget_tail_marks();
        Ok(())
    }

    /// Forget the role and keep the stored rows: a tail with a gap, whose
    /// rows above it nothing else may have.
    pub fn backup_role_clear(&self) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        tx.remove(&self.local, KV_BACKUP_ROLE.as_bytes().to_vec());
        tx.commit()?;
        Ok(())
    }

    pub fn backup_role(&self) -> Result<Option<BackupRole>, MetaError> {
        #[cfg(any(test, feature = "test-util"))]
        read_fault::check()?;
        let r = self.db.read_tx();
        let Some(s) = kv_get_tx(&r, &self.local, KV_BACKUP_ROLE)? else {
            return Ok(None);
        };
        let mut it = s.split(':').map(|x| x.parse::<u64>());
        match (it.next(), it.next(), it.next()) {
            (Some(Ok(holder)), Some(Ok(epoch)), Some(Ok(config_version))) => Ok(Some(BackupRole {
                holder,
                epoch,
                config_version,
            })),
            _ => Ok(None),
        }
    }

    pub fn set_backup_role(&self, role: BackupRole) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        kv_set_tx(
            &mut tx,
            &self.local,
            KV_BACKUP_ROLE,
            &format!("{}:{}:{}", role.holder, role.epoch, role.config_version),
        );
        tx.commit()?;
        Ok(())
    }

    /// The highest epoch this node sealed (0: none). A sealed epoch's
    /// holder gets no acknowledgement from this node, ever again.
    pub fn backup_sealed_epoch(&self) -> Result<u64, MetaError> {
        #[cfg(any(test, feature = "test-util"))]
        read_fault::check()?;
        let r = self.db.read_tx();
        Ok(kv_get_tx(&r, &self.local, KV_BACKUP_SEALED)?
            .and_then(|s| s.parse().ok())
            .unwrap_or(0))
    }

    /// ADR-51: the lease tenures `(holder, lease epoch)` this node sealed for
    /// a claimant's kept fetch, ascending. The refusal is keyed on the
    /// tenure, never on a stream: a successor's own tenure at a later epoch
    /// is not affected (spec §3.5 step 5, amended).
    pub fn sealed_tenures(&self) -> Result<Vec<(u64, u64)>, MetaError> {
        let sealed = self.sealed_bodies()?;
        Ok(sealed.iter().map(|(h, body)| (*h, body.epoch)).collect())
    }

    /// ADR-118: per sealed tenure its holder and the last body of the lease that a
    /// claimant named with its request.
    pub fn sealed_bodies(&self) -> Result<Vec<(u64, LeaseBody)>, MetaError> {
        #[cfg(any(test, feature = "test-util"))]
        read_fault::check()?;
        self.sealed_bodies_in(&self.db.read_tx())
    }

    /// [`Self::sealed_bodies`] as `r` sees them.
    pub(super) fn sealed_bodies_in(
        &self,
        r: &impl Readable,
    ) -> Result<Vec<(u64, LeaseBody)>, MetaError> {
        parse_sealed_bodies(kv_get_tx(r, &self.local, KV_SEALED_TENURES)?.as_deref())
    }

    /// ADR-51: whether the tenure `(holder, epoch)` is sealed here.
    pub fn tenure_sealed(&self, holder: u64, epoch: u64) -> Result<bool, MetaError> {
        Ok(self.sealed_tenures()?.contains(&(holder, epoch)))
    }

    /// ADR-51: seal the tenure `(holder, body.epoch)` for a claimant that read `body`:
    /// persisted and synced before the caller answers it (K4: after the answer, the
    /// tenure's hold streams install nothing here).
    ///
    /// `false`: not sealed, since this node is in an epoch that may carry the tenure, or
    /// about to join one (ADR-118). The engine joins outside the core, so this is asked on
    /// the disk: whoever joins closes the gate first and reads the seals after it, and one
    /// of the two sees the other. `hold_over`: the claimant had the hold and closed it.
    ///
    /// A claimant asks once per page of rows: only the first request syncs.
    pub fn seal_tenure(
        &self,
        holder: u64,
        body: LeaseBody,
        hold_over: bool,
    ) -> Result<bool, MetaError> {
        let mut tx = self.db.write_tx();
        if !hold_over && self.joined_may_carry(&tx, holder, body.epoch)? {
            return Ok(false);
        }
        let mut all =
            parse_sealed_bodies(kv_get_tx(&tx, &self.local, KV_SEALED_TENURES)?.as_deref())?;
        let sealed = all
            .iter_mut()
            .find(|(h, b)| (*h, b.epoch) == (holder, body.epoch));
        match sealed {
            Some((_, last)) if *last >= body => {
                let write = self.seal_writes.load(Ordering::SeqCst);
                drop(tx);
                self.sync_seal_write(write)?;
                return Ok(true);
            }
            Some((_, last)) => *last = body,
            None => all.push((holder, body)),
        }
        let write = self.seal_writes.fetch_add(1, Ordering::SeqCst) + 1;
        kv_set_tx(
            &mut tx,
            &self.local,
            KV_SEALED_TENURES,
            &format_sealed_bodies(all),
        );
        tx.commit()?;
        self.sync_seal_write(write)?;
        Ok(true)
    }

    /// Returns once that write of the sealed tenures, which has committed, is on stable
    /// storage.
    fn sync_seal_write(&self, write: u64) -> Result<(), MetaError> {
        if self.seal_writes_synced.load(Ordering::SeqCst) < write {
            self.sync()?;
            self.seal_writes_synced.fetch_max(write, Ordering::SeqCst);
        }
        Ok(())
    }

    /// Seal `epoch`: persisted before the caller refuses its first append.
    pub fn backup_seal(&self, epoch: u64) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        let raises = raise_seal_tx(&mut tx, self, epoch)?;
        tx.commit()?;
        // M16: on stable storage before the caller acts on it (refuses an
        // append, reads the lease to take over): a seal forgotten on a
        // power loss could let the deposed holder collect an ack.
        if raises {
            self.sync()?;
        }
        Ok(())
    }
}

/// Record, in the caller's transaction, that a deposition sealed `epoch` (the
/// highest such epoch is kept).
pub(super) fn raise_deposed_mark_tx(
    tx: &mut fjall::SingleWriterWriteTx,
    meta: &Meta,
    epoch: u64,
) -> Result<(), MetaError> {
    let current: u64 = kv_get_tx(&*tx, &meta.local, KV_DEPOSED_SEAL)?
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    if epoch > current {
        kv_set_tx(tx, &meta.local, KV_DEPOSED_SEAL, &epoch.to_string());
    }
    Ok(())
}

impl Meta {
    /// The epoch a deposition sealed for the rows it kept (0: none).
    pub fn deposed_seal_mark(&self) -> Result<u64, MetaError> {
        let r = self.db.read_tx();
        Ok(kv_get_tx(&r, &self.local, KV_DEPOSED_SEAL)?
            .and_then(|s| s.parse().ok())
            .unwrap_or(0))
    }

    /// Forget the mark when it is at or below `upto` (the lease moved past
    /// it, or this node's claim above it landed). Not synced: a mark that
    /// survives a power loss is inert once the lease is past its epoch.
    pub fn clear_deposed_seal_mark(&self, upto: u64) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        let current: u64 = kv_get_tx(&tx, &self.local, KV_DEPOSED_SEAL)?
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        if current != 0 && current <= upto {
            tx.remove(&self.local, KV_DEPOSED_SEAL.as_bytes().to_vec());
            tx.commit()?;
        }
        Ok(())
    }
}

/// Raise the persisted backup seal to at least `epoch` in the caller's
/// transaction (never lowers it). Whether it grew: the caller syncs after
/// the commit.
pub(super) fn raise_seal_tx(
    tx: &mut fjall::SingleWriterWriteTx,
    meta: &Meta,
    epoch: u64,
) -> Result<bool, MetaError> {
    let current: u64 = kv_get_tx(&*tx, &meta.local, KV_BACKUP_SEALED)?
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let raises = epoch > current;
    if raises {
        kv_set_tx(tx, &meta.local, KV_BACKUP_SEALED, &epoch.to_string());
    }
    Ok(raises)
}

// ------------------------------------------- plan 30 §M11 phase 2b: delegate backups

fn parse_sealed_bodies(text: Option<&str>) -> Result<Vec<(u64, LeaseBody)>, MetaError> {
    let parse = |entry: &str| {
        let mut parts = entry.split(':');
        let holder = parts.next()?.parse().ok()?;
        let body = LeaseBody {
            epoch: parts.next()?.parse().ok()?,
            config_version: parts.next()?.parse().ok()?,
            holder_wait_ms: parts.next()?.parse().ok()?,
        };
        parts.next().is_none().then_some((holder, body))
    };
    text.unwrap_or("")
        .split(',')
        .filter(|entry| !entry.is_empty())
        .map(|entry| {
            parse(entry).ok_or_else(|| MetaError::Invalid(format!("sealed tenure {entry:?}")))
        })
        .collect()
}

fn format_sealed_bodies(mut sealed: Vec<(u64, LeaseBody)>) -> String {
    sealed.sort_unstable();
    let entry = |(holder, b): &(u64, LeaseBody)| {
        format!(
            "{holder}:{}:{}:{}",
            b.epoch, b.config_version, b.holder_wait_ms
        )
    };
    let entries: Vec<String> = sealed.iter().map(entry).collect();
    entries.join(",")
}

/// The `backup_tail` key space of a delegate's stream: `epoch` slots
/// above this base hold generation `epoch - base` (the M9 tail keys are
/// lease epochs, far below, and the member copies sit at
/// [`super::member::MEMBER_COPY_BASE`]). A generation number carries the
/// epoch of the tenure that minted it (`gen = epoch << 32 | n`, ADR-43), so
/// the slots reach `base + (GEN_MAX_EPOCH << 32 | u32::MAX)`: past the
/// member copies' and below `u64::MAX`, for every epoch that can mint
/// (`deleg_backup_slot_never_meets_a_member_copy_slot`).
pub(super) const DELEG_BACKUP_BASE: u64 = 1 << 62;

pub(crate) fn deleg_epoch(gen: u64) -> u64 {
    DELEG_BACKUP_BASE + gen
}

/// The generation a [`deleg_epoch`] slot is the copy of (`None`: a member
/// copy slot).
pub(crate) fn gen_of_deleg_slot(slot: u64) -> Option<u64> {
    slot.checked_sub(DELEG_BACKUP_BASE)
}

fn deleg_prev_roots_key(gen: u64) -> String {
    format!("deleg_prev_roots:{gen}")
}

fn deleg_sealed_key(gen: u64) -> String {
    format!("deleg_backup_sealed:{gen}")
}

/// Plan 46 M1.2 step 7 (c3-spec §6.1): a deposed root's append of a
/// delegate's row, kept as a member copy of generation `gen`, in the
/// caller's transaction: the key and the bytes [`Meta::deleg_backup_append`]
/// writes, so a node that is also a recorded backup of `gen` shares the slot
/// with the same content.
pub(crate) fn deleg_member_copy_put_tx(
    tx: &mut fjall::SingleWriterWriteTx,
    meta: &Meta,
    gen: u64,
    t: &super::DelegateTx,
) -> Result<(), MetaError> {
    let bytes =
        postcard::to_allocvec(t).map_err(|e| MetaError::Invalid(format!("delegate tx: {e}")))?;
    tx.insert(&meta.backup_tail, tail_key(deleg_epoch(gen), t.idx), bytes);
    Ok(())
}

/// The rows of delegates' streams that this node keeps, each with its generation.
pub(crate) fn deleg_rows_tx(
    r: &impl Readable,
    meta: &Meta,
) -> Result<Vec<(u64, super::DelegateTx)>, MetaError> {
    let mut out = Vec::new();
    for guard in r.range(&meta.backup_tail, tail_key(DELEG_BACKUP_BASE, 0)..) {
        let (k, v) = guard.into_inner()?;
        let (slot, _) = decode_tail_key(&k)?;
        let gen = gen_of_deleg_slot(slot)
            .ok_or_else(|| MetaError::Invalid("delegate backup slot".into()))?;
        out.push((gen, crate::record::from_bytes_exact(&v)?));
    }
    Ok(out)
}

/// `t`, a row of the stream `gen` whose place the log has, becomes a hole.
pub(crate) fn hole_deleg_row_tx(
    tx: &mut fjall::SingleWriterWriteTx,
    meta: &Meta,
    gen: u64,
    t: &super::DelegateTx,
) -> Result<(), MetaError> {
    let hole = super::DelegateTx {
        idx: t.idx,
        rid: None,
        records: Vec::new(),
        deps: t.deps,
    };
    deleg_member_copy_put_tx(tx, meta, gen, &hole)
}

impl Meta {
    /// A delegate's transactions `txs` of generation `gen`, persisted by
    /// its backup (idempotent: a retransmission rewrites the same keys).
    /// Returns [`Meta::deleg_backup_acked`] from `in_log`.
    /// Every generation's delegate backup tail in one scan, as
    /// `(gen, tx)` in key order (the simulation's oracle looks for a rid's
    /// row in any of them).
    pub fn deleg_backup_tail_all(&self) -> Result<Vec<(u64, super::DelegateTx)>, MetaError> {
        let r = self.db.read_tx();
        let mut out = Vec::new();
        for guard in r.range(
            &self.backup_tail,
            tail_key(DELEG_BACKUP_BASE, 0)..=tail_key(u64::MAX, u64::MAX),
        ) {
            let (k, v) = guard.into_inner()?;
            let slot = k
                .get(..8)
                .and_then(|b| <[u8; 8]>::try_from(b).ok())
                .map(u64::from_be_bytes)
                .ok_or_else(|| MetaError::Invalid("delegate backup key".into()))?;
            let gen = slot
                .checked_sub(DELEG_BACKUP_BASE)
                .ok_or_else(|| MetaError::Invalid("delegate backup slot".into()))?;
            let tx = crate::record::from_bytes_exact(&v)
                .map_err(|e| MetaError::Invalid(format!("delegate tx: {e}")))?;
            out.push((gen, tx));
        }
        Ok(out)
    }

    pub fn deleg_backup_append(
        &self,
        gen: u64,
        in_log: u64,
        txs: &[super::DelegateTx],
    ) -> Result<u64, MetaError> {
        #[cfg(any(test, feature = "test-util"))]
        read_fault::check()?;
        let mut tx = self.db.write_tx();
        for t in txs {
            let bytes = postcard::to_allocvec(t)
                .map_err(|e| MetaError::Invalid(format!("delegate tx: {e}")))?;
            let key = tail_key(deleg_epoch(gen), t.idx);
            if let Some(v) = tx.get(&self.backup_tail, &key)? {
                let old: super::DelegateTx = crate::record::from_bytes_exact(&v)?;
                if old.records != t.records {
                    super::aside::judge_delegate_tx(&mut tx, self, gen, &old)?;
                }
            }
            tx.insert(&self.backup_tail, key, bytes);
            // (Sent again, or late: the log had the drop of it before.)
            if super::dropped::stream_row_goes_tx(&mut tx, self, gen, t)? {
                hole_deleg_row_tx(&mut tx, self, gen, t)?;
            }
        }
        tx.commit()?;
        self.deleg_backup_acked(gen, in_log)
    }

    /// The highest index through which every transaction of `gen` is
    /// either in the log as this replica holds it (`in_log`, its
    /// [`Meta::log_stream_idx`]) or held here, contiguously above it.
    ///
    /// Not contiguous from 1: a delegate re-sends only what it has not
    /// seen in the log (what it retired is gone from its journal), so a
    /// backup chosen mid-generation, or one that lost rows, could never
    /// be caught up that way — every answer short, every re-send the same
    /// suffix, the acknowledgements it gates waiting for a segment.
    pub fn deleg_backup_acked(&self, gen: u64, in_log: u64) -> Result<u64, MetaError> {
        let r = self.db.read_tx();
        let e = deleg_epoch(gen);
        let mut acked = in_log;
        let from = in_log.saturating_add(1);
        for guard in r.range(&self.backup_tail, tail_key(e, from)..=tail_key(e, u64::MAX)) {
            let (k, _) = guard.into_inner()?;
            let (_, idx) = decode_tail_key(&k)?;
            if idx == acked + 1 {
                acked = idx;
            } else {
                break;
            }
        }
        Ok(acked)
    }

    /// Whether any transaction of `gen` is held here.
    pub fn deleg_backup_holds_any(&self, gen: u64) -> Result<bool, MetaError> {
        #[cfg(any(test, feature = "test-util"))]
        read_fault::check()?;
        let r = self.db.read_tx();
        let e = deleg_epoch(gen);
        let mut it = r.range(&self.backup_tail, tail_key(e, 0)..=tail_key(e, u64::MAX));
        match it.next() {
            Some(guard) => {
                guard.into_inner()?;
                Ok(true)
            }
            None => Ok(false),
        }
    }

    /// Every transaction held of generation `gen`, in index order.
    pub fn deleg_backup_tail(&self, gen: u64) -> Result<Vec<super::DelegateTx>, MetaError> {
        #[cfg(any(test, feature = "test-util"))]
        read_fault::check()?;
        let r = self.db.read_tx();
        let e = deleg_epoch(gen);
        let mut out = Vec::new();
        for guard in r.range(&self.backup_tail, tail_key(e, 0)..=tail_key(e, u64::MAX)) {
            let (_, v) = guard.into_inner()?;
            out.push(
                crate::record::from_bytes_exact(&v)
                    .map_err(|e| MetaError::Invalid(format!("delegate tx: {e}")))?,
            );
        }
        Ok(out)
    }

    /// Seal generation `gen`: nothing more of it is acknowledged here.
    pub fn deleg_backup_seal(&self, gen: u64) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        kv_set_tx(&mut tx, &self.local, &deleg_sealed_key(gen), "1");
        tx.commit()?;
        // M16: synced before the seal is acknowledged, like `backup_seal`.
        self.sync()
    }

    pub fn deleg_backup_sealed(&self, gen: u64) -> Result<bool, MetaError> {
        #[cfg(any(test, feature = "test-util"))]
        read_fault::check()?;
        let r = self.db.read_tx();
        Ok(kv_get_tx(&r, &self.local, &deleg_sealed_key(gen))?.is_some())
    }

    /// Plan 46 M1.2 step 7 (c3-spec D6): the previous roots the next root of
    /// `gen` still has to seal (node-local, sorted). Empty: none.
    pub fn deleg_prev_roots(&self, gen: u64) -> Result<Vec<u64>, MetaError> {
        super::read_faults::check("deleg_prev_roots")?;
        let r = self.db.read_tx();
        Ok(kv_get_tx(&r, &self.local, &deleg_prev_roots_key(gen))?
            .map(|v| v.split(',').filter_map(|n| n.parse().ok()).collect())
            .unwrap_or_default())
    }

    /// Persist the set [`Self::deleg_prev_roots`] reads (`nodes` empty removes it).
    pub fn set_deleg_prev_roots(&self, gen: u64, nodes: &[u64]) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        let key = deleg_prev_roots_key(gen);
        if nodes.is_empty() {
            tx.remove(&self.local, key.as_bytes().to_vec());
        } else {
            let v: Vec<String> = nodes.iter().map(|n| n.to_string()).collect();
            kv_set_tx(&mut tx, &self.local, &key, &v.join(","));
        }
        tx.commit()?;
        Ok(())
    }

    /// The generation ended (its `DelegateNodeEnded` is in the log): drop its rows.
    pub fn deleg_backup_clear(&self, gen: u64) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        let e = deleg_epoch(gen);
        let rows: Vec<(Vec<u8>, Vec<u8>)> = tx
            .range(&self.backup_tail, tail_key(e, 0)..=tail_key(e, u64::MAX))
            .map(|g| g.into_inner().map(|(k, v)| (k.to_vec(), v.to_vec())))
            .collect::<Result<_, _>>()?;
        for (k, v) in rows {
            super::aside::discard_delegate_tx(&mut tx, self, gen, k, &v)?;
        }
        super::dropped::settle_along_tx(&mut tx, self)?;
        // The rows are in the log: the reads a deposition held for them go.
        self.release_slot_tx(&mut tx, e)?;
        tx.commit()?;
        self.flush_held_releases();
        Ok(())
    }
}

/// Tests only (`test-util`): fail this thread's next `n` reads of a
/// backup's holdings or seal (a delegation backup's: [`Meta::deleg_backup_holds_any`],
/// [`Meta::deleg_backup_tail`], [`Meta::deleg_backup_sealed`],
/// [`Meta::deleg_backup_append`]'s acknowledgement; the root's group:
/// [`Meta::backup_role`], [`Meta::backup_acked`], [`Meta::backup_tail`], [`Meta::backup_sealed_epoch`],
/// [`Meta::journal_has_epoch_rows`]; and [`Meta::deleg_group`]) with an I/O
/// error.
#[cfg(any(test, feature = "test-util"))]
pub fn fail_deleg_backup_reads_on_this_thread_for_tests(n: u32) {
    read_fault::SKIP.with(|c| c.set(0));
    read_fault::LEFT.with(|c| c.set(n));
}

/// [`fail_deleg_backup_reads_on_this_thread_for_tests`] after letting the
/// next `skip` of those reads through.
#[cfg(any(test, feature = "test-util"))]
pub fn fail_store_reads_after_on_this_thread_for_tests(skip: u32, n: u32) {
    read_fault::SKIP.with(|c| c.set(skip));
    read_fault::LEFT.with(|c| c.set(n));
    read_fault::APPEND_HITS.with(|c| c.set(0));
}

/// How many injected read faults, since the last
/// [`fail_store_reads_after_on_this_thread_for_tests`], hit
/// the own read of [`Meta::backup_append_contiguous`] or [`Meta::backup_adopt`] (and no other).
#[cfg(any(test, feature = "test-util"))]
pub fn append_contiguous_read_faults_on_this_thread_for_tests() -> u32 {
    read_fault::APPEND_HITS.with(|c| c.get())
}

/// Fail the next `n` journal writes of the stores on this thread
/// ([`Meta::apply_records_journaled`] and its kin) with an I/O error.
#[cfg(any(test, feature = "test-util"))]
pub fn fail_journal_writes_on_this_thread_for_tests(n: u32) {
    JOURNAL_WRITE_FAULTS.with(|c| c.set(n));
}

#[cfg(any(test, feature = "test-util"))]
thread_local! {
    static JOURNAL_WRITE_FAULTS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

#[cfg(any(test, feature = "test-util"))]
pub(crate) fn injected_journal_fault() -> Result<(), MetaError> {
    JOURNAL_WRITE_FAULTS.with(|c| {
        let n = c.get();
        c.set(n.saturating_sub(1));
        if n > 0 {
            Err(MetaError::Io(std::io::Error::other(
                "injected journal write fault (testing only)",
            )))
        } else {
            Ok(())
        }
    })
}

/// Tests only (`test-util`): fail this thread's next `n` reads of
/// [`Meta::log_stream_idx`] of generation `gen` with an I/O error.
#[cfg(any(test, feature = "test-util"))]
pub fn fail_log_stream_idx_reads_on_this_thread_for_tests(gen: u64, n: u32) {
    LOG_IDX_FAULTS.with(|c| c.set((gen, n)));
}

#[cfg(any(test, feature = "test-util"))]
thread_local! {
    static LOG_IDX_FAULTS: std::cell::Cell<(u64, u32)> = const { std::cell::Cell::new((0, 0)) };
}

#[cfg(any(test, feature = "test-util"))]
pub(crate) fn injected_log_stream_idx_fault(gen: u64) -> Result<(), MetaError> {
    LOG_IDX_FAULTS.with(|c| {
        let (g, n) = c.get();
        if g == gen && n > 0 {
            c.set((g, n - 1));
            Err(MetaError::Io(std::io::Error::other(
                "injected log index read fault (testing only)",
            )))
        } else {
            Ok(())
        }
    })
}

/// The test hook's check, for the store's other reads it covers.
#[cfg(any(test, feature = "test-util"))]
pub(crate) fn injected_read_fault() -> Result<(), MetaError> {
    read_fault::check()
}

#[cfg(any(test, feature = "test-util"))]
pub(crate) mod read_fault {
    use crate::MetaError;

    thread_local! {
        pub(super) static LEFT: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
        pub(super) static SKIP: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
        pub(super) static APPEND_HITS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    }

    pub(super) fn note_append_hit() {
        APPEND_HITS.with(|c| c.set(c.get() + 1));
    }

    pub(in crate::store) fn check() -> Result<(), MetaError> {
        let skipped = SKIP.with(|c| {
            let n = c.get();
            c.set(n.saturating_sub(1));
            n > 0
        });
        if skipped {
            return Ok(());
        }
        LEFT.with(|c| {
            let n = c.get();
            c.set(n.saturating_sub(1));
            if n > 0 {
                Err(MetaError::Io(std::io::Error::other(
                    "injected backup read fault (testing only)",
                )))
            } else {
                Ok(())
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mutate::{execute, MutateOp};
    use crate::Rid;
    use constellation_fs_core::types::ROOT_INO;

    fn create(meta: &Meta, name: &str, seq: u64) {
        let ino = meta.allocate_ino(ROOT_INO).unwrap();
        execute(
            meta,
            &MutateOp::Create {
                parent: ROOT_INO,
                name: name.into(),
                ino,
                mode: 0o644,
                uid: 0,
                gid: 0,
            },
            Some(Rid {
                node: 1,
                incarnation: 1,
                seq,
            }),
        )
        .unwrap();
    }

    /// Two copies are of one change if nothing that both of them tell differs. What a copy
    /// made from a reply lacks is no difference; without any effect, the outcome has to
    /// be there in both.
    #[test]
    fn copies_of_one_change_may_lack_its_outcome() {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        create(&meta, "f", 1);
        create(&meta, "g", 2);
        let [f, g]: [BackupTx; 2] = meta.journal_txs_from(1, 10).unwrap().try_into().unwrap();
        let rid = |seq| Rid {
            node: 1,
            incarnation: 1,
            seq,
        };
        let done = |seq| LogRecord::Completed { rid: rid(seq) };
        let refused = LogRecord::Refused {
            rid: rid(1),
            code: constellation_types::Code::Exists,
        };
        let mut effect = f.records.clone();
        effect.retain(|r| *r != done(1));
        let of = |parts: &[&[LogRecord]]| BackupTx {
            records: parts.concat(),
            ..f.clone()
        };
        let inbox = LogRecord::InboxAck {
            epoch: 1,
            node: 1,
            n: 1,
            i: 0,
        };
        let elsewhere = BackupTx {
            last: f.last + 1,
            ..f.clone()
        };
        let delegated = BackupTx {
            origin: (7, 7),
            ..f.clone()
        };
        let named = LogRecord::TailOf {
            epoch: 1,
            jseq: 9,
            last: 9,
        };
        for (a, b, same) in [
            (&f, &f.clone(), true),
            (&f, &of(&[&effect]), true),
            (&f, &of(&[&effect, std::slice::from_ref(&inbox)]), true),
            (&f, &of(&[&effect, &[done(2)]]), false),
            (&f, &of(&[&effect, std::slice::from_ref(&refused)]), false),
            (&f, &of(&[&g.records]), false),
            (&f, &elsewhere, false),
            (&f, &delegated, false),
            (&f, &of(&[&[named], &f.records]), false),
            (&f, &of(&[]), false),
            (&of(&[&[done(1)]]), &of(&[&[done(1), inbox.clone()]]), true),
            (&of(&[&[done(1)]]), &of(&[&[refused]]), false),
            (&of(&[&[done(1)]]), &of(&[&[inbox]]), false),
            (&of(&[&[done(1)]]), &of(&[]), false),
        ] {
            assert_eq!(a.same_change(b), same, "{a:?} {b:?}");
            assert_eq!(b.same_change(a), same, "{b:?} {a:?}");
        }
        let part = of(&[&effect]);
        assert!(f.tells_more_than(&part) && !part.tells_more_than(&f));
    }

    /// ADR-43: a generation number is `epoch << 32 | n`, so a delegate's tail
    /// slot `DELEG_BACKUP_BASE + gen` runs far past `2^48`: it must never
    /// land on a member copy's slot (`MEMBER_COPY_BASE + epoch`), whichever
    /// epoch minted it, and neither space's clear may reach the other's rows.
    #[test]
    fn deleg_backup_slot_never_meets_a_member_copy_slot() {
        use crate::delegation::{GEN_EPOCH_SHIFT, GEN_MAX_EPOCH};
        // The bounds: the delegates' slots start past every member copy and
        // the highest mintable number still fits.
        let top = (GEN_MAX_EPOCH << GEN_EPOCH_SHIFT) | u64::from(u32::MAX);
        const {
            assert!(DELEG_BACKUP_BASE > 3 << 48, "past every member copy slot");
        }
        assert!(DELEG_BACKUP_BASE
            .checked_add(top)
            .is_some_and(|s| s < u64::MAX));
        // The epoch that, in the old `1 << 48` layout, put its first number on
        // the member copy of epoch 1.
        let gen = (1u64 << 16 << GEN_EPOCH_SHIFT) | 1;
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        create(&meta, "a", 1);
        let txs = meta.journal_txs_from(1, 1000).unwrap();
        meta.member_copy_put(1, 2, &txs).unwrap();
        let dtx = |idx| crate::store::DelegateTx {
            idx,
            rid: None,
            records: Vec::new(),
            deps: Default::default(),
        };
        meta.deleg_backup_append(gen, 0, &[dtx(1), dtx(2)]).unwrap();
        meta.deleg_backup_append(gen + 1, 0, &[dtx(1)]).unwrap();
        // Ending the generation drops its rows only; the member copy stays.
        meta.deleg_backup_clear(gen).unwrap();
        assert!(!meta.deleg_backup_holds_any(gen).unwrap());
        assert!(meta.deleg_backup_holds_any(gen + 1).unwrap());
        assert_eq!(meta.member_copy(1).unwrap().unwrap().1, txs);
        // The holder's tail clear reaches neither.
        meta.backup_clear().unwrap();
        assert!(meta.deleg_backup_holds_any(gen + 1).unwrap());
        assert_eq!(meta.member_copy(1).unwrap().unwrap().1, txs);
        // Dropping the member copy leaves the delegate's rows.
        meta.member_copy_drop(1).unwrap();
        assert!(meta.deleg_backup_holds_any(gen + 1).unwrap());
    }

    /// Of a stored tail and one that a claim adopts, a row of either stays where the other has
    /// a hole, and the rest of a wider hole stays around it. Fails before: a stored hole
    /// swallowed the row that the claim brought, one that it brought replaced a stored row, and
    /// the tail counted as held.
    #[test]
    fn a_row_stays_where_the_other_tail_has_a_hole() {
        let row = |seq| BackupTx {
            first: seq,
            last: seq,
            records: vec![LogRecord::Completed {
                rid: Rid {
                    node: 1,
                    incarnation: 1,
                    seq,
                },
            }],
            origin: (0, 0),
        };
        let one = vec![row(1), hole_tx(2, 2), row(3)];
        let wide = vec![hole_tx(1, 4), row(5)];
        // (A hole may have the name of the row.)
        let mut named = one.clone();
        named[1].records.push(LogRecord::TailOf {
            epoch: 1,
            jseq: 2,
            last: 2,
        });
        let all = vec![row(1), row(2), row(3)];
        let cases = [
            (one, all.clone(), all.clone()),
            (named, all.clone(), all),
            (
                wide,
                vec![row(2), row(3)],
                vec![hole_tx(1, 1), row(2), row(3), hole_tx(4, 4), row(5)],
            ),
        ];
        for (holed, whole, want) in cases {
            for (stored, adopted) in [(&holed, &whole), (&whole, &holed)] {
                let meta = Meta::open_in_memory().unwrap();
                meta.backup_append(1, stored).unwrap();
                let held = meta.backup_adopt(1, adopted).unwrap();
                assert_eq!(held, TailAppend::Held);
                assert_eq!(
                    meta.backup_tail(1).unwrap(),
                    want,
                    "{stored:?} and {adopted:?}"
                );
            }
        }
    }

    /// A stored row above a gap is no hold, also when the tail that comes ends in a hole over
    /// it: nothing is written, whether a claim adopts the tail or a holder streams it. Fails
    /// before: the claim cut the hole away and took the tail for held.
    #[test]
    fn a_hole_over_a_stored_row_above_a_gap_is_not_held() {
        let row = |seq| BackupTx {
            first: seq,
            last: seq,
            records: vec![LogRecord::TailFollows { prev_epoch: seq }],
            origin: (0, 0),
        };
        let hole = hole_tx(3, 3);
        let cases = [
            (vec![row(1), row(3)], vec![hole.clone()]),
            (vec![row(3)], vec![row(1), hole]),
        ];
        for (stored, brought) in cases {
            for append in [Meta::backup_adopt, Meta::backup_append_contiguous] {
                let meta = Meta::open_in_memory().unwrap();
                meta.backup_append(1, &stored).unwrap();
                let got = append(&meta, 1, &brought).unwrap();
                assert_eq!(got, TailAppend::Gap { acked: 1 }, "{brought:?}");
                assert_eq!(meta.backup_tail(1).unwrap(), stored);
            }
        }
    }

    /// The hole of a holder's own stream counts, also where the store takes no gap: the row
    /// left its journal.
    #[test]
    fn a_hole_of_the_holders_stream_replaces_a_stored_row() {
        let holder = Meta::open_in_memory().unwrap();
        holder.set_holder_epoch(1);
        create(&holder, "a", 1);
        let tail = holder.journal_txs_from(1, 1000).unwrap();
        let hole = hole_tx(tail[0].first, tail[0].last);
        let meta = Meta::open_in_memory().unwrap();
        meta.backup_append(1, &tail).unwrap();
        let held = meta.backup_append_contiguous(1, std::slice::from_ref(&hole));
        assert_eq!(held.unwrap(), TailAppend::Held);
        assert_eq!(meta.backup_tail(1).unwrap(), [hole]);
    }

    /// A row that the log has does not come back over a stored hole: a fetched tail may have
    /// rows that shipped.
    #[test]
    fn a_stored_hole_stays_over_a_row_that_the_log_has() {
        let holder = Meta::open_in_memory().unwrap();
        holder.set_holder_epoch(1);
        create(&holder, "a", 1);
        let tail = holder.journal_txs_from(1, 1000).unwrap();
        let hole = hole_tx(tail[0].first, tail[0].last);
        let meta = Meta::open_in_memory().unwrap();
        let seqs: Vec<u64> = (hole.first..=hole.last).collect();
        let places = vec![(0, 0); seqs.len()];
        let records = &tail[0].records;
        meta.apply_segment_rows(1, 1, 0, &seqs, &places, records, &Default::default())
            .unwrap();
        meta.backup_append(1, std::slice::from_ref(&hole)).unwrap();
        let held = meta.backup_adopt(1, &tail).unwrap();
        assert_eq!(held, TailAppend::Held);
        assert_eq!(meta.backup_tail(1).unwrap(), [hole]);
    }

    /// The note of an append that finds numbers given again: kept over a restart, added to
    /// by the next one, and none for a row sent again as it was.
    #[test]
    fn a_number_given_again_at_an_append_leaves_a_note_for_good() {
        let row = |first, seq| BackupTx {
            first,
            last: first,
            records: vec![
                LogRecord::Create {
                    parent: 1,
                    name: format!("f{seq}"),
                    ino: 1000 + seq,
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                    time_ns: 1,
                },
                LogRecord::Completed {
                    rid: Rid {
                        node: 1,
                        incarnation: 1,
                        seq,
                    },
                },
            ],
            origin: (0, 0),
        };
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("m.db");
        let given = |meta: &Meta, t: BackupTx| {
            let stored = meta.backup_append_above(3, &[t], false).unwrap();
            stored.expect("stored").given_again
        };
        let first_kept = {
            let meta = Meta::open(&db).unwrap();
            let rows = [row(1, 1), row(2, 2), row(3, 3)];
            meta.backup_append(3, &rows).unwrap();
            assert_eq!(given(&meta, row(2, 2)), None);
            assert_eq!(meta.given_again_note().unwrap(), None);
            given(&meta, row(2, 12)).expect("found").kept
        };
        assert!(first_kept > 0);
        let meta = Meta::open(&db).unwrap();
        let first = meta.given_again_note().unwrap().expect("noted");
        let want = (3, 2, 1, first_kept);
        assert_eq!((first.epoch, first.from, first.times, first.kept), want);
        assert!(first.found_unix_ms > 0);
        let second_kept = given(&meta, row(1, 11)).expect("found again").kept;
        let want = GivenAgainNote {
            times: 2,
            kept: first_kept + second_kept,
            ..first
        };
        assert_eq!(meta.given_again_note().unwrap(), Some(want));
    }

    /// A note that cannot be read stops neither: the append stores, and the note is new.
    #[test]
    fn a_note_that_cannot_be_read_stops_no_append() {
        let row = |parent| BackupTx {
            first: 1,
            last: 1,
            records: vec![LogRecord::Unlink {
                parent,
                name: "f".into(),
                time_ns: 1,
            }],
            origin: (0, 0),
        };
        let meta = Meta::open_in_memory().unwrap();
        meta.backup_append(3, &[row(1)]).unwrap();
        meta.kv_set(KV_GIVEN_AGAIN, "x").unwrap();
        assert!(meta.given_again_note().is_err(), "premise: damaged");
        let stored = meta.backup_append_above(3, &[row(2)], false).unwrap();
        assert!(stored.expect("stored").given_again.is_some());
        assert_eq!(meta.backup_tail(3).unwrap(), [row(2)]);
        let note = meta.given_again_note().unwrap().expect("written anew");
        assert_eq!((note.epoch, note.from, note.times), (3, 1, 1));
    }

    /// The same of a trim by a segment that has another change under a stored number.
    #[test]
    fn a_number_given_again_at_a_trim_leaves_a_note_for_good() {
        let row = |first| BackupTx {
            first,
            last: first,
            records: vec![
                LogRecord::Create {
                    parent: 1,
                    name: format!("f{first}"),
                    ino: 1000 + first,
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                    time_ns: 1,
                },
                LogRecord::Completed {
                    rid: Rid {
                        node: 1,
                        incarnation: 1,
                        seq: first,
                    },
                },
            ],
            origin: (0, 0),
        };
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("m.db");
        {
            let meta = Meta::open(&db).unwrap();
            meta.backup_append(3, &[row(1), row(2)]).unwrap();
            let trimmed = meta.backup_trim(3, 0, &[1]).unwrap();
            assert!(trimmed.given_again.is_some(), "{trimmed:?}");
        }
        let meta = Meta::open(&db).unwrap();
        let note = meta.given_again_note().unwrap().expect("noted");
        assert_eq!((note.epoch, note.from, note.times), (3, 1, 1));
        assert!(note.kept > 0);
    }

    /// Nor does a row that a `DropHeld` of the log took back, of whichever tail it is.
    #[test]
    fn a_hole_stays_over_a_row_that_was_taken_back() {
        let holder = Meta::open_in_memory().unwrap();
        holder.set_holder_epoch(1);
        create(&holder, "a", 1);
        let tail = holder.journal_txs_from(1, 1000).unwrap();
        let hole = hole_tx(tail[0].first, tail[0].last);
        let holes = std::slice::from_ref(&hole);
        let rid = super::super::spec::completed_rid(&tail[0].records);
        for (stored, adopted) in [(holes, &tail[..]), (&tail[..], holes)] {
            let meta = Meta::open_in_memory().unwrap();
            meta.backup_append(1, stored).unwrap();
            meta.test_drop_number((1, hole.first), rid);
            let held = meta.backup_adopt(1, adopted).unwrap();
            assert_eq!(held, TailAppend::Held);
            assert_eq!(meta.backup_tail(1).unwrap(), holes);
        }
    }

    /// A tail in which a hole lies over a row is not held, whichever begins first and
    /// whatever lies between them, and nothing of it is written. Holes over each
    /// other are one hole. Fails before: the row was dropped as a late copy, and the
    /// tail counted as held.
    #[test]
    fn a_tail_with_a_hole_over_a_row_is_not_held() {
        let span = |first, last, records: Vec<LogRecord>| BackupTx {
            first,
            last,
            records,
            origin: (0, 0),
        };
        let row = |first, last| {
            span(
                first,
                last,
                vec![LogRecord::Completed {
                    rid: Rid {
                        node: 1,
                        incarnation: 1,
                        seq: first,
                    },
                }],
            )
        };
        let hole = |first, last| span(first, last, Vec::new());
        for (txs, held) in [
            (vec![hole(1, 3), row(2, 2), row(4, 4)], false),
            (vec![hole(1, 9), hole(2, 3), row(5, 5)], false),
            (vec![row(1, 3), hole(2, 4)], false),
            (vec![hole(1, 3), hole(2, 4), row(5, 5)], true),
            (vec![hole(1, 1), row(2, 2), hole(3, 3), row(4, 4)], true),
        ] {
            let meta = Meta::open_in_memory().unwrap();
            let got = meta.backup_append_contiguous(1, &txs).unwrap();
            assert_eq!(got == TailAppend::Held, held, "{txs:?}: {got:?}");
            assert_eq!(meta.backup_tail(1).unwrap().is_empty(), !held, "{txs:?}");
        }
        // (A holder's own stream is not refused for it.)
        let meta = Meta::open_in_memory().unwrap();
        meta.backup_append(1, &[hole(1, 3), row(2, 2), row(4, 4)])
            .unwrap();
        let held = meta.backup_tail(1).unwrap();
        assert_eq!(held.last(), Some(&row(4, 4)), "{held:?}");
    }

    /// Plan 43 C1-3: the member copy (a sealed holder's rows) lives apart
    /// from the backup tail — neither a trim nor a clear of the tail reaches
    /// it — survives a restart, and goes only when dropped.
    #[test]
    fn the_member_copy_snapshot_survives_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("m.db");
        let txs = {
            let meta = Meta::open(&db).unwrap();
            meta.set_holder_epoch(1);
            create(&meta, "a", 1);
            create(&meta, "b", 2);
            let txs = meta.journal_txs_from(1, 1000).unwrap();
            meta.member_copy_put(1, 2, &txs).unwrap();
            // A backup's tail of the same epoch number is another thing:
            // trimmed, cleared, it leaves the copy alone.
            meta.backup_append(1, &txs).unwrap();
            meta.backup_trim(1, u64::MAX, &[]).unwrap();
            meta.backup_clear().unwrap();
            assert!(meta.backup_tail(1).unwrap().is_empty());
            assert_eq!(meta.member_copy_epochs().unwrap(), vec![1]);
            meta.close().unwrap();
            txs
        };
        let meta = Meta::open(&db).unwrap();
        let (info, rows) = meta.member_copy(1).unwrap().expect("kept");
        assert_eq!(rows, txs);
        assert_eq!(
            (info.config_version, info.through),
            (2, txs.last().unwrap().last)
        );
        assert_eq!(meta.member_copy(2).unwrap(), None);
        // A second put (the same seal asked again) adds, never loses.
        meta.member_copy_put(1, 2, &txs[1..]).unwrap();
        assert_eq!(meta.member_copy(1).unwrap().unwrap().1, txs);
        meta.member_copy_drop(1).unwrap();
        assert_eq!(meta.member_copy(1).unwrap(), None);
        assert!(meta.member_copy_epochs().unwrap().is_empty());
    }

    #[test]
    fn a_holder_streams_whole_transactions_from_a_boundary() {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        create(&meta, "a", 1);
        create(&meta, "b", 2);
        let txs = meta.journal_txs_from(1, 1000).unwrap();
        assert_eq!(txs.len(), 2);
        assert_eq!(txs[0].first, 1);
        assert_eq!(txs[1].first, txs[0].last + 1);
        assert!(txs[1]
            .records
            .iter()
            .any(|r| matches!(r, LogRecord::Completed { rid } if rid.seq == 2)));
        assert_eq!(meta.journal_tip().unwrap(), txs[1].last);
        // From the second boundary: only the second transaction.
        let rest = meta.journal_txs_from(txs[1].first, 1000).unwrap();
        assert_eq!(rest, vec![txs[1].clone()]);
    }

    /// Plan 30 §M9 round 2: the holder pipelines appends, so a batch can
    /// be persisted ahead of a gap; what a restart reports as held stops
    /// at the gap (the holder would otherwise never fill it).
    #[test]
    fn what_a_backup_holds_is_the_contiguous_prefix() {
        let holder = Meta::open_in_memory().unwrap();
        holder.set_holder_epoch(3);
        for (i, name) in ["a", "b", "c", "d"].iter().enumerate() {
            create(&holder, name, i as u64 + 1);
        }
        let txs = holder.journal_txs_from(1, 1000).unwrap();
        let backup = Meta::open_in_memory().unwrap();
        // The first and the third and fourth transactions, not the second.
        backup.backup_append(3, &txs[0..1]).unwrap();
        backup.backup_append(3, &txs[2..4]).unwrap();
        assert_eq!(backup.backup_acked(3).unwrap(), txs[0].last);
        backup.backup_append(3, &txs[1..2]).unwrap();
        assert_eq!(backup.backup_acked(3).unwrap(), txs[3].last);
    }

    /// ADR-59 part A (metered-shared+links seed 1479): a backup that held a
    /// holder's transactions is sent them again from the first boundary (the
    /// holder restarted) after two of them shipped ahead of a held one: the
    /// resend carries them as one hole. The hole supersedes both copies, so
    /// the hold stays contiguous through the tip, and a late copy of a row
    /// the hole spans is not kept. (Before: the second copy, keyed inside
    /// the hole, ended the hold at the hole, and the takeover dropped the
    /// acknowledged rows past it.)
    #[test]
    fn a_resent_hole_supersedes_the_copies_it_spans() {
        let holder = Meta::open_in_memory().unwrap();
        holder.set_holder_epoch(3);
        for (i, name) in ["a", "b", "c", "d", "e"].iter().enumerate() {
            create(&holder, name, i as u64 + 1);
        }
        let txs = holder.journal_txs_from(1, 1000).unwrap();
        assert_eq!(txs.len(), 5);
        let backup = Meta::open_in_memory().unwrap();
        backup.backup_append(3, &txs).unwrap();
        assert_eq!(backup.backup_acked(3).unwrap(), txs[4].last);
        // The second and third ship ahead and leave the journal.
        let rows: Vec<u64> = (txs[1].first..=txs[2].last).collect();
        holder.ack_journal_rows_at(&rows, 7).unwrap();
        let resent = holder.journal_txs_from(1, 1000).unwrap();
        assert_eq!(resent.len(), 4);
        assert!(resent[1].records.is_empty());
        assert_eq!(
            (resent[1].first, resent[1].last),
            (txs[1].first, txs[2].last)
        );
        backup.backup_append(3, &resent).unwrap();
        assert_eq!(backup.backup_acked(3).unwrap(), txs[4].last);
        assert_eq!(backup.backup_tail(3).unwrap(), resent);
        // A late copy of either spanned transaction changes nothing.
        backup.backup_append(3, &txs[2..3]).unwrap();
        backup.backup_append(3, &txs[1..2]).unwrap();
        assert_eq!(backup.backup_tail(3).unwrap(), resent);
        assert_eq!(backup.backup_acked(3).unwrap(), txs[4].last);
    }

    /// Review 3 (N4): the shape main reaches. The backup already trimmed the
    /// two shipped-ahead transactions into two holes of their own, and the
    /// resend carries them as one: the merged hole supersedes both, and the
    /// hold stays contiguous through the tip.
    #[test]
    fn a_resent_hole_supersedes_the_trim_holes_it_spans() {
        let holder = Meta::open_in_memory().unwrap();
        holder.set_holder_epoch(3);
        for (i, name) in ["a", "b", "c", "d", "e"].iter().enumerate() {
            create(&holder, name, i as u64 + 1);
        }
        let txs = holder.journal_txs_from(1, 1000).unwrap();
        let backup = Meta::open_in_memory().unwrap();
        backup.backup_append(3, &txs).unwrap();
        // The segment shipping the second and third ahead lands here.
        let shipped: Vec<u64> = (txs[1].first..=txs[2].last).collect();
        let records = [txs[1].records.clone(), txs[2].records.clone()].concat();
        let origins = vec![(0, 0); shipped.len()];
        backup
            .apply_segment_rows(1, 3, 0, &shipped, &origins, &records, &Default::default())
            .unwrap();
        backup.backup_trim(3, 0, &shipped).unwrap();
        let tail = backup.backup_tail(3).unwrap();
        assert!(tail[1].records.is_empty() && tail[2].records.is_empty());
        assert_eq!(backup.backup_acked(3).unwrap(), txs[4].last);
        let rows: Vec<u64> = (txs[1].first..=txs[2].last).collect();
        holder.ack_journal_rows_at(&rows, 7).unwrap();
        let resent = holder.journal_txs_from(1, 1000).unwrap();
        assert_eq!(resent.len(), 4);
        backup.backup_append(3, &resent).unwrap();
        assert_eq!(backup.backup_tail(3).unwrap(), resent);
        assert_eq!(backup.backup_acked(3).unwrap(), txs[4].last);
    }

    /// Review 3 (S3): a hole that begins inside a stored one (a resend from a
    /// boundary inside a span the journal no longer has, metered-shared+links
    /// seeds 199 and 229 in a debug build) merges with it, and the hold stays
    /// contiguous past both. Before, it was keyed inside the stored hole and
    /// the hold ended at the stored hole's end.
    #[test]
    fn a_hole_that_begins_inside_a_stored_hole_merges_with_it() {
        let holder = Meta::open_in_memory().unwrap();
        holder.set_holder_epoch(3);
        create(&holder, "a", 1);
        let real = holder.journal_txs_from(1, 1000).unwrap().remove(0);
        let (a, z) = (real.last + 1, real.last + 4);
        let hole = |first, last| BackupTx {
            first,
            last,
            records: Vec::new(),
            origin: (0, 0),
        };
        let mut next = real.clone();
        next.first = z + 3;
        next.last = z + 3;
        let backup = Meta::open_in_memory().unwrap();
        backup
            .backup_append(3, &[real.clone(), hole(a, z)])
            .unwrap();
        backup
            .backup_append(3, &[hole(a + 2, z + 2), next.clone()])
            .unwrap();
        assert_eq!(
            backup.backup_tail(3).unwrap(),
            vec![real, hole(a, z + 2), next.clone()]
        );
        assert_eq!(backup.backup_acked(3).unwrap(), next.last);
    }

    /// The shapes `backup_append_contiguous` is tested on: a real
    /// transaction over `first..=last`, and a hole over the same.
    fn span_tx(real: &BackupTx, first: u64, last: u64) -> BackupTx {
        BackupTx {
            first,
            last,
            ..real.clone()
        }
    }

    fn hole_tx(first: u64, last: u64) -> BackupTx {
        BackupTx {
            first,
            last,
            records: Vec::new(),
            origin: (0, 0),
        }
    }

    fn one_real_tx() -> BackupTx {
        let holder = Meta::open_in_memory().unwrap();
        holder.set_holder_epoch(3);
        create(&holder, "a", 1);
        holder.journal_txs_from(1, 1000).unwrap().remove(0)
    }

    /// After a gap nothing is written and the store's caches agree: the
    /// tail is as it was, and a plain append of the missing rows lands and
    /// leaves the hold contiguous through the tip.
    fn assert_gap_leaves_nothing(meta: &Meta, before: &[BackupTx], missing: BackupTx, tip: u64) {
        assert_eq!(meta.backup_tail(3).unwrap(), before);
        meta.backup_append(3, &[missing]).unwrap();
        assert_eq!(meta.backup_acked(3).unwrap(), tip);
    }

    /// Review 3 (S1): a batch that continues the hold is `Held` and is
    /// written; one that leaves a gap before it is `Gap` with the hold the
    /// merge would have left, and writes nothing.
    #[test]
    fn a_contiguous_append_is_held_and_one_past_a_gap_is_not() {
        let real = one_real_tx();
        let backup = Meta::open_in_memory().unwrap();
        // An empty store: the batch is the whole hold.
        assert_eq!(
            backup
                .backup_append_contiguous(3, &[span_tx(&real, 1, 1)])
                .unwrap(),
            TailAppend::Held
        );
        assert_eq!(
            backup
                .backup_append_contiguous(3, &[span_tx(&real, 2, 2)])
                .unwrap(),
            TailAppend::Held
        );
        assert_eq!(backup.backup_acked(3).unwrap(), 2);
        // Past a gap (3..=4 missing).
        let before = backup.backup_tail(3).unwrap();
        assert_eq!(
            backup
                .backup_append_contiguous(3, &[span_tx(&real, 5, 5)])
                .unwrap(),
            TailAppend::Gap { acked: 2 }
        );
        assert_gap_leaves_nothing(&backup, &before, span_tx(&real, 3, 4), 4);
        // The cache is coherent: the row once refused is now contiguous.
        assert_eq!(
            backup
                .backup_append_contiguous(3, &[span_tx(&real, 5, 5)])
                .unwrap(),
            TailAppend::Held
        );
        assert_eq!(backup.backup_acked(3).unwrap(), 5);
    }

    /// Review 3 (S1, Fable's first case): a batch hole that begins inside a
    /// stored hole merges with it, and the merged hole reaches the tip: no
    /// gap. A walk over the stored rows before the merge (or in a fresh
    /// read transaction) sees a hole 1..=10 and a row keyed at 5 and ends
    /// the hold at 10.
    #[test]
    fn a_hole_merged_with_the_stored_hole_below_is_no_tail_gap() {
        let backup = Meta::open_in_memory().unwrap();
        backup.backup_append(3, &[hole_tx(1, 10)]).unwrap();
        assert_eq!(
            backup
                .backup_append_contiguous(3, &[hole_tx(5, 15)])
                .unwrap(),
            TailAppend::Held
        );
        assert_eq!(backup.backup_tail(3).unwrap(), vec![hole_tx(1, 15)]);
        assert_eq!(backup.backup_acked(3).unwrap(), 15);
    }

    /// Review 3 (S1, Fable's second case): a narrower batch hole inside a
    /// wider stored one keyed at its first row keeps the wider hole, so the
    /// hold reaches past the batch's tip; a real row past the wider hole's
    /// end is still a gap, and the gap is the wider hole's end.
    #[test]
    fn a_wider_stored_hole_decides_the_tail_gap() {
        let real = one_real_tx();
        let backup = Meta::open_in_memory().unwrap();
        backup
            .backup_append(3, &[span_tx(&real, 1, 2), hole_tx(3, 12)])
            .unwrap();
        let before = backup.backup_tail(3).unwrap();
        assert_eq!(
            backup
                .backup_append_contiguous(3, &[hole_tx(3, 8)])
                .unwrap(),
            TailAppend::Held
        );
        assert_eq!(backup.backup_tail(3).unwrap(), before);
        // The same hole with a row past the wider one's end.
        assert_eq!(
            backup
                .backup_append_contiguous(3, &[hole_tx(3, 8), span_tx(&real, 14, 14)])
                .unwrap(),
            TailAppend::Gap { acked: 12 }
        );
        assert_gap_leaves_nothing(&backup, &before, span_tx(&real, 13, 13), 13);
    }

    /// Round 2: rows the journal no longer has stream as holes, and a
    /// row outside any transaction head streams as its own transaction —
    /// what a backup receives is contiguous from the boundary it asked
    /// for.
    #[test]
    fn a_holder_streams_holes_and_headless_rows_contiguously() {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        create(&meta, "a", 1);
        create(&meta, "b", 2);
        create(&meta, "c", 3);
        let txs = meta.journal_txs_from(1, 1000).unwrap();
        assert_eq!(txs.len(), 3);
        // A row appended outside the local-transaction bracket.
        {
            let mut tx = meta.db.write_tx();
            journal::append_tx(
                &mut tx,
                &meta.journal_ks,
                &meta.local,
                &meta.completed,
                &LogRecord::Atime {
                    ino: 1,
                    atime_ns: 1,
                    time_ns: 1,
                },
            )
            .unwrap();
            tx.commit().unwrap();
        }
        let tip = meta.journal_tip().unwrap();
        assert_eq!(tip, txs[2].last + 1);
        // The second transaction's rows ship out of order and go.
        let rows: Vec<u64> = (txs[1].first..=txs[1].last).collect();
        meta.ack_journal_rows_at(&rows, 7).unwrap();
        let streamed = meta.journal_txs_from(1, 1000).unwrap();
        assert_eq!(streamed.len(), 4);
        assert_eq!(streamed[0], txs[0]);
        assert_eq!(
            streamed[1],
            BackupTx {
                first: txs[1].first,
                last: txs[1].last,
                records: Vec::new(),
                origin: (0, 0),
            },
            "the shipped rows are a hole"
        );
        assert_eq!(streamed[2], txs[2]);
        assert_eq!((streamed[3].first, streamed[3].last), (tip, tip));
        assert!(matches!(streamed[3].records[..], [LogRecord::Atime { .. }]));
        // From inside the hole: the hole's remainder first.
        let rest = meta.journal_txs_from(txs[1].last, 1000).unwrap();
        assert_eq!((rest[0].first, rest[0].last), (txs[1].last, txs[1].last));
        assert!(rest[0].records.is_empty());
        assert_eq!(rest[1], txs[2]);
        // The row cap never splits a transaction, and stops at one.
        let capped = meta.journal_txs_from(1, 1).unwrap();
        assert_eq!(capped, vec![txs[0].clone()]);
    }

    #[test]
    fn a_trim_scans_from_the_floor_and_a_resend_lowers_it() {
        let holder = Meta::open_in_memory().unwrap();
        holder.set_holder_epoch(3);
        for (i, n) in ["a", "b", "c", "d"].iter().enumerate() {
            create(&holder, n, i as u64 + 1);
        }
        let txs = holder.journal_txs_from(1, 1000).unwrap();
        let backup = Meta::open_in_memory().unwrap();
        // The later batches land first; a trim below them removes
        // nothing and sets the floor at the lowest live key.
        backup.backup_append(3, &txs[2..4]).unwrap();
        assert_eq!(backup.backup_trim(3, txs[1].last, &[]).unwrap().gone, 0);
        assert_eq!(
            *backup.backup_tail_floor.lock().unwrap(),
            Some((3, txs[2].first))
        );
        // The resend of the earlier batches lands below the floor, and
        // the floor follows: the next trim still finds them.
        backup.backup_append(3, &txs[0..2]).unwrap();
        assert_eq!(
            *backup.backup_tail_floor.lock().unwrap(),
            Some((3, txs[0].first))
        );
        assert_eq!(backup.backup_trim(3, txs[1].last, &[]).unwrap().gone, 2);
        assert_eq!(backup.backup_tail(3).unwrap(), txs[2..4].to_vec());
        assert_eq!(
            *backup.backup_tail_floor.lock().unwrap(),
            Some((3, txs[2].first))
        );
        // A newer epoch's trim clears the older epoch from the floor up.
        assert!(backup.backup_tail_may_be_older(4) && !backup.backup_tail_may_be_older(3));
        assert_eq!(backup.backup_trim_epoch(4, 0, &[]).unwrap().gone, 0);
        assert!(backup.backup_tail_may_be_older(4), "it stays");
        assert_eq!(backup.backup_trim(4, 0, &[]).unwrap().gone, 2);
        assert!(backup.backup_tail(3).unwrap().is_empty());
        assert_eq!(*backup.backup_tail_floor.lock().unwrap(), Some((4, 1)));
        // Nothing live, nothing to scan: a trim of an older epoch than
        // the floor's is a no-op, and a clear forgets the floor.
        assert_eq!(backup.backup_trim(3, u64::MAX, &[]).unwrap().gone, 0);
        backup.backup_clear().unwrap();
        assert_eq!(*backup.backup_tail_floor.lock().unwrap(), None);
    }

    #[test]
    fn a_backup_persists_trims_by_the_log_and_seals() {
        let holder = Meta::open_in_memory().unwrap();
        holder.set_holder_epoch(3);
        create(&holder, "a", 1);
        create(&holder, "b", 2);
        create(&holder, "c", 3);
        let txs = holder.journal_txs_from(1, 1000).unwrap();
        let backup = Meta::open_in_memory().unwrap();
        backup.backup_append(3, &txs).unwrap();
        assert_eq!(backup.backup_acked(3).unwrap(), txs[2].last);
        assert_eq!(backup.backup_tail(3).unwrap(), txs);
        // The segment carrying the first two transactions' rows trims
        // them; the third stays.
        let rows: Vec<u64> = (txs[0].first..=txs[1].last).collect();
        assert_eq!(backup.backup_trim(3, txs[1].last, &rows).unwrap().gone, 2);
        assert_eq!(backup.backup_tail(3).unwrap(), vec![txs[2].clone()]);
        // A segment of a newer epoch trims everything older.
        assert_eq!(backup.backup_trim(4, 0, &[]).unwrap().gone, 1);
        assert!(backup.backup_tail(3).unwrap().is_empty());
        // Role and seal persist.
        backup
            .set_backup_role(BackupRole {
                holder: 7,
                epoch: 3,
                config_version: 2,
            })
            .unwrap();
        assert_eq!(backup.backup_role().unwrap().map(|r| r.holder), Some(7));
        assert_eq!(backup.backup_sealed_epoch().unwrap(), 0);
        backup.backup_seal(3).unwrap();
        backup.backup_seal(2).unwrap();
        assert_eq!(backup.backup_sealed_epoch().unwrap(), 3);
        backup.backup_clear().unwrap();
        assert!(backup.backup_role().unwrap().is_none());
    }

    fn deleg_tx(idx: u64) -> crate::DelegateTx {
        crate::DelegateTx {
            idx,
            rid: None,
            records: Vec::new(),
            deps: Default::default(),
        }
    }

    /// long-delegated-backup seed 70232: a node that stops being the
    /// holder's backup discards the holder's tail, never the delegate
    /// streams it backs.
    #[test]
    fn clearing_the_holder_tail_keeps_a_delegates_backup_rows() {
        let backup = Meta::open_in_memory().unwrap();
        backup
            .backup_append(
                3,
                &[BackupTx {
                    first: 5,
                    last: 6,
                    records: Vec::new(),
                    origin: (0, 0),
                }],
            )
            .unwrap();
        let txs: Vec<_> = (1..=3).map(deleg_tx).collect();
        assert_eq!(backup.deleg_backup_append(9, 0, &txs).unwrap(), 3);
        backup.backup_clear().unwrap();
        assert!(backup.backup_tail(3).unwrap().is_empty());
        assert_eq!(backup.deleg_backup_tail(9).unwrap(), txs);
        assert_eq!(backup.deleg_backup_acked(9, 0).unwrap(), 3);
        assert!(backup.deleg_backup_holds_any(9).unwrap());
        assert!(!backup.deleg_backup_holds_any(8).unwrap());
    }

    /// The seal flag persists, and a read of it that fails is an error, not
    /// "not sealed" (the test hook fails the next read).
    #[test]
    fn a_delegate_backups_seal_flag_read_fails_as_an_error() {
        let backup = Meta::open_in_memory().unwrap();
        backup.deleg_backup_seal(9).unwrap();
        super::fail_deleg_backup_reads_on_this_thread_for_tests(1);
        assert!(backup.deleg_backup_sealed(9).is_err());
        assert!(backup.deleg_backup_sealed(9).unwrap());
        assert!(!backup.deleg_backup_sealed(8).unwrap());
    }

    /// A delegate re-sends only what it has not seen in the log: a backup
    /// that holds a suffix acknowledges it from what the log gives it,
    /// and never skips a gap above that.
    #[test]
    fn a_delegate_backup_acknowledges_from_the_log() {
        let backup = Meta::open_in_memory().unwrap();
        // Rows 1..=12 are in the log here; only 13 is held.
        assert_eq!(
            backup.deleg_backup_append(9, 12, &[deleg_tx(13)]).unwrap(),
            13
        );
        // Behind the log: rows 11 and 12 are neither held nor applied.
        assert_eq!(backup.deleg_backup_acked(9, 10).unwrap(), 10);
        // A gap above the log is never skipped.
        assert_eq!(
            backup.deleg_backup_append(9, 12, &[deleg_tx(15)]).unwrap(),
            13
        );
        assert_eq!(
            backup.deleg_backup_append(9, 12, &[deleg_tx(14)]).unwrap(),
            15
        );
        // The log past everything held.
        assert_eq!(backup.deleg_backup_acked(9, 20).unwrap(), 20);
    }

    /// W6 review MUST-1: the hold stops at the first gap, so a row further
    /// past it that cannot be read does not fail `backup_acked` (a version
    /// that collected every row before walking them did).
    #[test]
    fn the_hold_stops_at_a_gap_and_reads_no_further() {
        let meta = Meta::open_in_memory().unwrap();
        let tx = |first, last| BackupTx {
            first,
            last,
            records: Vec::new(),
            origin: (0, 0),
        };
        meta.backup_append(1, &[tx(1, 2), tx(3, 4), tx(7, 8)])
            .unwrap();
        let mut w = meta.db.write_tx();
        w.insert(
            &meta.backup_tail,
            tail_key(1, 12),
            b"not a backup tx".to_vec(),
        );
        w.commit().unwrap();
        assert_eq!(meta.backup_acked(1).unwrap(), 4);
        assert!(super::extends_hold(Some(4), 5));
        assert!(!super::extends_hold(Some(4), 7));
    }
}

#[cfg(test)]
mod durability_tests {
    use super::KV_SEALED_TENURES;
    use crate::store::{EpochEnd, EpochFate, Meta};
    use constellation_types::clock::{BootNow, HonourMs, Ms, Now, WaitMs};
    use constellation_types::LeaseBody;

    /// M16: every write whose safety rests on being remembered across a
    /// power loss is synced before the caller acts on it — and a no-op
    /// write (nothing raised) costs no fsync.
    #[test]
    fn safety_writes_request_a_sync() {
        let meta = Meta::open_in_memory().unwrap();
        let synced = |before: u64| meta.sync_count() - before;

        let n = meta.sync_count();
        assert!(meta.promise_issue(10_000, Now::same(0)).unwrap());
        assert_eq!(synced(n), 1, "a new promise is synced before its PUT");
        let n = meta.sync_count();
        assert!(meta.promise_issue(5_000, Now::same(0)).unwrap());
        assert_eq!(synced(n), 0, "a promise that extends nothing");

        let n = meta.sync_count();
        assert!(meta.promise_join_begin(Now::same(20_000)).unwrap());
        assert_eq!(synced(n), 1, "the join gate");

        let n = meta.sync_count();
        meta.backup_seal(3).unwrap();
        assert_eq!(synced(n), 1, "a seal");
        let n = meta.sync_count();
        meta.backup_seal(2).unwrap();
        assert_eq!(synced(n), 0, "a lower seal changes nothing");

        let n = meta.sync_count();
        meta.deleg_backup_seal(7).unwrap();
        assert_eq!(synced(n), 1, "a delegate backup's seal");

        let n = meta.sync_count();
        meta.note_grant_horizon(WaitMs(50_000), Now::same(0))
            .unwrap();
        assert_eq!(synced(n), 1, "the read-grant horizon");

        let base = std::collections::BTreeMap::new();
        let n = meta.sync_count();
        meta.persist_epoch("e1", &[1, 2], &base, 7, "promised", None)
            .unwrap();
        assert_eq!(synced(n), 1, "an epoch promise");
        let n = meta.sync_count();
        meta.persist_epoch("e1", &[1, 2], &base, 7, "promised", None)
            .unwrap();
        assert_eq!(synced(n), 0, "an unchanged epoch row");
        meta.persist_epoch("e1", &[1, 2], &base, 7, "active", None)
            .unwrap();
        assert_eq!(synced(n), 1, "an epoch state change");
    }

    /// ADR-51: an epoch row records the carrier its activation resolved,
    /// keeps it through later state changes, and `epochs_possibly_carrying`
    /// selects the rows that contain the holder and carry that tenure.
    #[test]
    fn an_epoch_row_records_its_carrier_and_is_selected_by_it() {
        let meta = Meta::open_in_memory().unwrap();
        let base = std::collections::BTreeMap::new();
        meta.persist_epoch("e1", &[1, 2, 3], &base, 7, "active", Some((1, 5)))
            .unwrap();
        // A later state change does not forget the carrier.
        meta.persist_epoch("e1", &[1, 2, 3], &base, 7, "frozen", None)
            .unwrap();
        meta.end_epoch("e1", EpochEnd::Closed).unwrap();
        assert_eq!(
            meta.epochs_possibly_carrying(1, 5).unwrap(),
            vec![vec![1, 2, 3]]
        );
        assert!(meta.epochs_possibly_carrying(1, 6).unwrap().is_empty());
        assert!(meta.epochs_possibly_carrying(2, 5).unwrap().is_empty());
        // Active, carrying no lease: evidence for none.
        meta.persist_epoch("e2", &[4, 2], &base, 9, "active", None)
            .unwrap();
        assert!(meta.epochs_possibly_carrying(4, 9).unwrap().is_empty());
    }

    /// ADR-99: an epoch whose activation this node did not hear may carry any
    /// tenure of any member, also once it left it unresolved; once it knows,
    /// exactly the one, or none. It used to
    /// be evidence for nothing, and a claimant took its own row alone for the
    /// whole record of the epoch.
    #[test]
    fn an_epoch_not_heard_is_evidence_until_it_is_resolved() {
        let carrying = |ends: &[EpochEnd]| {
            let meta = Meta::open_in_memory().unwrap();
            meta.join_epoch("1-1", &[1, 2, 3], &Default::default(), 7, None)
                .unwrap();
            for end in ends {
                meta.end_epoch("1-1", *end).unwrap();
            }
            let sure = |n, e| !meta.epochs_possibly_carrying(n, e).unwrap().is_empty();
            assert!(!sure(4, 1), "not a member");
            [sure(1, 4), sure(1, 5), sure(1, 6), sure(2, 5)]
        };
        assert_eq!(carrying(&[]), [true; 4]);
        let left = EpochEnd::Unresolved;
        assert_eq!(carrying(&[left]), [true; 4]);
        let over = EpochEnd::Over(Some((1, 5)));
        assert_eq!(carrying(&[over]), [false, true, false, false]);
        assert_eq!(carrying(&[left, over]), [false, true, false, false]);
        assert_eq!(carrying(&[EpochEnd::Over(None)]), [false; 4]);
        assert_eq!(carrying(&[EpochEnd::Void]), [false; 4]);
        assert_eq!(carrying(&[EpochEnd::Void, left]), [false; 4]);
    }

    /// A row as a build before ADR-99 wrote it is read: its activation was
    /// heard if the state or the carrier says so, and is unresolved else. A
    /// row that is neither layout is an error, not an absent one.
    #[test]
    fn an_epoch_row_of_an_older_build_is_read() {
        let old = |state: &str, carrier: Option<(u64, u64)>| {
            let base = std::collections::BTreeMap::from([("root".to_string(), 3u64)]);
            let row = (vec![1u64, 2], base, 7i64, state, carrier);
            postcard::to_allocvec(&row).unwrap()
        };
        let read = |row: Vec<u8>| {
            let meta = Meta::open_in_memory().unwrap();
            meta.epochs.insert(b"1-1", row).unwrap();
            let fate = meta.epoch_fate("1-1").unwrap();
            let open = meta.load_open_epoch().unwrap().map(|r| r.4);
            let left = meta.unresolved_epochs().unwrap().len();
            let any = !meta.epochs_possibly_carrying(2, 9).unwrap().is_empty();
            (fate, open.unwrap_or_default(), left, any)
        };
        let promised = |open| EpochFate::Promised {
            open,
            barred: false,
        };
        let carrier = Some((1, 5));
        let over = EpochFate::Over { carrier };
        let state = String::from;
        assert_eq!(
            read(old("promised", None)),
            (promised(true), state("promised"), 0, true)
        );
        assert_eq!(
            read(old("active", None)),
            (EpochFate::Active, state("active"), 0, false)
        );
        assert_eq!(
            read(old("frozen", carrier)),
            (EpochFate::Active, state("frozen"), 0, false)
        );
        assert_eq!(read(old("closed", carrier)), (over, state(""), 0, false));
        assert_eq!(
            read(old("closed", None)),
            (promised(false), state(""), 1, true)
        );

        let meta = Meta::open_in_memory().unwrap();
        let mut cut = old("active", carrier);
        cut.truncate(5);
        meta.epochs.insert(b"1-1", cut).unwrap();
        assert!(meta.load_open_epoch().is_err() && meta.epoch_fate("1-1").is_err());
        assert!(meta.epochs_possibly_carrying(1, 5).is_err());
    }

    /// ADR-99: an activation, what it carries and the caller's note are one
    /// transaction, for an epoch promised here only. It synced or it is an
    /// error, also when it is repeated.
    #[test]
    fn an_activation_is_one_synced_transaction() {
        let meta = Meta::open_in_memory().unwrap();
        let note = |v| ("note", v);
        assert!(meta.activate_epoch("1-1", None, note("a")).is_err());
        assert_eq!(meta.kv_get("note").unwrap(), None);
        meta.join_epoch("1-1", &[1, 2], &Default::default(), 7, None)
            .unwrap();
        crate::store::fail_next_epoch_sync_on_this_thread_for_tests();
        assert!(meta.activate_epoch("1-1", Some((1, 5)), note("b")).is_err());
        let n = meta.sync_count();
        meta.activate_epoch("1-1", Some((1, 5)), note("b")).unwrap();
        assert_eq!(meta.sync_count(), n + 1);
        assert_eq!(meta.kv_get("note").unwrap().as_deref(), Some("b"));
        assert_eq!(meta.epoch_fate("1-1").unwrap(), EpochFate::Active);
        meta.end_epoch("1-1", EpochEnd::Closed).unwrap();
        assert!(meta.activate_epoch("1-1", None, note("c")).is_err());
        assert_eq!(meta.kv_get("note").unwrap().as_deref(), Some("b"));
    }

    /// ADR-99: an ended epoch is never promised or activated again, nor an id
    /// used twice; the epoch a promise replaces ends with it; a barred one is
    /// refused even where it was never seen.
    #[test]
    fn an_ended_epoch_stays_ended() {
        let meta = Meta::open_in_memory().unwrap();
        let base = std::collections::BTreeMap::new();
        let join = |id: &str, members: &[u64], old| meta.join_epoch(id, members, &base, 7, old);
        join("1-1", &[1, 2], None).unwrap();
        join("1-1", &[1, 2], None).unwrap();
        assert!(join("1-1", &[1, 2, 3], None).is_err(), "another member set");
        join("1-2", &[1, 2], Some(("1-1", EpochEnd::Void))).unwrap();
        assert_eq!(meta.epoch_fate("1-1").unwrap(), EpochFate::Void);
        assert_eq!(meta.load_open_epoch().unwrap().unwrap().0, "1-2");
        assert!(join("1-1", &[1, 2], None).is_err(), "it ended");
        assert!(meta
            .persist_epoch("1-1", &[1, 2], &base, 7, "active", None)
            .is_err());
        assert_eq!(meta.last_epoch_stamp(1).unwrap(), 2);
        meta.bar_epoch("3-9-00c0ffee").unwrap();
        assert_eq!(meta.last_epoch_stamp(3).unwrap(), 9);
        assert_eq!(meta.last_epoch_stamp(2).unwrap(), 0);
        let promised = |open, barred| EpochFate::Promised { open, barred };
        assert_eq!(meta.epoch_fate("1-2").unwrap(), promised(true, false));
        assert_eq!(meta.bar_epoch("1-2").unwrap(), promised(true, true));
        meta.end_epoch("1-2", EpochEnd::Unresolved).unwrap();
        assert_eq!(meta.epoch_fate("1-2").unwrap(), promised(false, true));
        assert!(meta.load_open_epoch().unwrap().is_none());
        assert_eq!(meta.epoch_fate("1-3").unwrap(), EpochFate::Unknown);
        assert_eq!(meta.bar_epoch("1-3").unwrap(), EpochFate::Refused);
        meta.void_epoch("1-4").unwrap();
        assert_eq!(meta.epoch_fate("1-4").unwrap(), EpochFate::Void);
        assert!(join("1-4", &[1, 2], None).is_err());
        assert!(join("1-3", &[1, 2], None).is_err(), "it was barred");
    }

    fn body(epoch: u64, config_version: u64, holder_wait_ms: i64) -> LeaseBody {
        LeaseBody {
            epoch,
            config_version,
            holder_wait_ms,
        }
    }

    /// ADR-118: per tenure the last body that a claimant named stands, whatever the order
    /// of the requests, also after a restart. An entry that does not parse is an error,
    /// not "nothing sealed".
    #[test]
    fn a_sealed_tenure_keeps_the_last_body() {
        let meta = Meta::open_in_memory().unwrap();
        for b in [body(5, 1, 70), body(5, 2, 10), body(5, 1, 90)] {
            assert!(meta.seal_tenure(2, b, false).unwrap());
        }
        assert_eq!(meta.sealed_bodies().unwrap(), vec![(2, body(5, 2, 10))]);
        for damaged in ["2:5", "2:5:1:1:1", "2:5:1:x"] {
            meta.kv_set(KV_SEALED_TENURES, damaged).unwrap();
            assert!(meta.sealed_bodies().is_err(), "{damaged}");
            assert!(meta.seal_tenure(2, body(6, 1, 1), false).is_err());
        }
    }

    /// A claimant asks for the rows it needs in pages, and each request seals. The first
    /// one in a process syncs, also when the seal is an earlier process's; the others don't.
    #[test]
    fn a_repeated_seal_syncs_once() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("meta");
        for sealed_before in [false, true] {
            let meta = Meta::open(&path).unwrap();
            assert_eq!(!meta.sealed_bodies().unwrap().is_empty(), sealed_before);
            let syncs = |b| {
                let before = meta.sync_count();
                assert!(meta.seal_tenure(2, b, false).unwrap());
                meta.sync_count() - before
            };
            assert_eq!(syncs(body(5, 2, 10)), 1);
            assert_eq!([syncs(body(5, 2, 10)), syncs(body(5, 1, 90))], [0, 0]);
        }
        let meta = Meta::open(&path).unwrap();
        assert!(meta.seal_tenure(2, body(5, 2, 10), false).unwrap());
        let before = meta.sync_count();
        assert!(meta.seal_tenure(2, body(5, 2, 11), false).unwrap());
        assert_eq!(meta.sync_count(), before + 1, "a later body is written");
    }

    /// ADR-118: with the join gate closed a tenure is sealed only if no epoch that is open
    /// here may carry it. Between the gate and the epoch's row that is not known.
    #[test]
    fn a_node_that_joins_an_epoch_seals_no_tenure_it_may_carry() {
        let now = constellation_types::clock::Now::same(1);
        let seals = |meta: &Meta, holder| meta.seal_tenure(holder, body(5, 1, 1), false).unwrap();
        let meta = Meta::open_in_memory().unwrap();
        assert!(meta.promise_join_begin(now).unwrap());
        assert!(!seals(&meta, 1), "the epoch is not known yet");
        meta.join_epoch("1-1", &[1, 2], &Default::default(), 1, None)
            .unwrap();
        assert!(!seals(&meta, 1), "promised");
        assert!(seals(&meta, 3), "node 3 is no member");
        assert!(meta.seal_tenure(1, body(4, 1, 1), true).unwrap());
        meta.activate_epoch("1-1", Some((1, 5)), ("k", "v"))
            .unwrap();
        assert!(!seals(&meta, 1), "carried");
        assert!(
            meta.seal_tenure(1, body(3, 1, 1), false).unwrap(),
            "not carried"
        );
        meta.end_epoch("1-1", crate::store::EpochEnd::Closed)
            .unwrap();
        meta.promise_join_end().unwrap();
        assert!(seals(&meta, 1), "the epoch is over");
    }

    /// ADR-51 (K4, keyed on the tenure): a sealed tenure is persisted and
    /// listed; the same holder's next tenure, and another holder's tenure at
    /// the same epoch, are not sealed. Fails on the parent: there is no
    /// tenure seal.
    #[test]
    fn a_sealed_tenure_is_listed_and_the_next_tenure_of_the_same_node_is_not() {
        let meta = Meta::open_in_memory().unwrap();
        assert!(meta.sealed_tenures().unwrap().is_empty());
        for (holder, epoch) in [(2, 5), (3, 6), (2, 5)] {
            assert!(meta.seal_tenure(holder, body(epoch, 1, 1), false).unwrap());
        }
        assert_eq!(meta.sealed_tenures().unwrap(), vec![(2, 5), (3, 6)]);
        assert!(meta.tenure_sealed(2, 5).unwrap());
        assert!(meta.tenure_sealed(3, 6).unwrap());
        assert!(
            !meta.tenure_sealed(2, 6).unwrap(),
            "the next tenure of node 2"
        );
        assert!(!meta.tenure_sealed(3, 5).unwrap(), "another node's epoch 5");
        // The role seal is separate.
        assert_eq!(meta.backup_sealed_epoch().unwrap(), 0);
    }

    /// Plan 43 C7-H1 (R9): a promiser waits its promise out on its wait
    /// clock: a forward wall step does not let it join an epoch early.
    /// Fails on the parent: the gate compared the wall clock with the
    /// persisted wall value.
    #[test]
    fn the_join_gate_waits_the_promise_out_on_the_wait_clock() {
        let meta = Meta::open_in_memory().unwrap();
        let at = |wall: i64, wait: i64| Now {
            wall: Ms(wall),
            honour: HonourMs(wall),
            wait: WaitMs(wait),
            ..Now::same(0)
        };
        // Issued at wall 1_000 / wait 5_000 for 10 s.
        assert!(meta.promise_issue(10_000, at(1_000, 5_000)).unwrap());
        // The wall clock stepped 9 s forward: past the promise on the wall
        // clock, 1 s into it on the wait clock.
        assert!(!meta.promise_join_begin(at(10_000, 6_000)).unwrap());
        assert!(!meta.promise_join_begin(at(10_000, 14_999)).unwrap());
        assert!(meta.promise_join_begin(at(10_000, 15_000)).unwrap());
    }

    /// A reading on `boot`, the raw clock at `raw` ms since boot, the wait
    /// clock at `wait`, the wall at `wall`.
    fn at(boot: u64, raw: i64, wait: i64, wall: i64) -> Now {
        Now {
            wall: Ms(wall),
            honour: HonourMs(wall),
            wait: WaitMs(wait),
            boot: BootNow {
                id: boot,
                raw_ms: raw,
                budget_ppm: 0,
            },
        }
    }

    /// Plan 43 C7a (fail-before: the wall fallback of `promise_join_begin`):
    /// a promiser that restarts on the same boot waits its last promise out
    /// on the raw clock, whatever the wall clock did meanwhile. The promise
    /// is issued at raw 100 000 for 15 s; the process restarts at raw 103 000
    /// with the wall 1 h on: the gate holds for 12 s more, not for nothing.
    /// On the parent a restart read the persisted wall value against the
    /// stepped wall and joined at once.
    #[test]
    fn the_promise_join_waits_its_stamp_after_a_restart_and_a_forward_step() {
        const WALL: i64 = 1_780_000_000_000;
        let dir = tempfile::tempdir().unwrap();
        {
            let meta = Meta::open(dir.path()).unwrap();
            let t0 = at(7, 100_000, 5_000, WALL);
            assert!(meta.promise_issue(15_000, t0).unwrap());
            assert_eq!(meta.promise_issued().unwrap(), WALL + 15_000);
            // The persisted value carries the boot: the wall form first.
            let stored = meta.kv_get("epoch_promise_issued_ms").unwrap().unwrap();
            assert!(
                stored.starts_with(&format!("{} 15000 ", WALL + 15_000)),
                "{stored}"
            );
        }
        let restarted = |boot: u64, raw: i64, wait: i64, wall_step: i64| {
            let meta = Meta::open(dir.path()).unwrap();
            let now = at(boot, raw, wait, WALL + (raw - 100_000) + wall_step);
            // Loaded at start, as the core does.
            meta.load_promise_issued(now, 16_000);
            (meta, now)
        };
        // Same boot, the wall stepped forward 1 h while the node was down.
        let (meta, now) = restarted(7, 103_000, 400, 3_600_000);
        assert_eq!(
            meta.promise_issued().unwrap(),
            WALL + 15_000,
            "token 0 is the wall"
        );
        assert!(
            !meta.promise_join_begin(now).unwrap(),
            "12 s of the promise are left"
        );
        assert!(!meta.promise_join_begin(now.plus(11_999)).unwrap());
        assert!(meta.promise_join_begin(now.plus(12_000)).unwrap());
        drop(meta);
        // Another boot: the whole span from the start, a wall that stepped
        // back or forward changes nothing.
        for step in [-3_600_000, 3_600_000] {
            let dir_check = Meta::open(dir.path()).unwrap();
            dir_check.promise_join_end().unwrap();
            drop(dir_check);
            let (meta, now) = restarted(8, 2_000, 400, step);
            assert!(
                !meta.promise_join_begin(now.plus(14_999)).unwrap(),
                "{step}"
            );
            assert!(meta.promise_join_begin(now.plus(15_000)).unwrap(), "{step}");
            meta.promise_join_end().unwrap();
        }
    }

    /// Expectation: a promise an older build persisted (the wall value
    /// alone) is waited out as the caller's default span from the start,
    /// not as a wall value: here the wall says it is long past.
    #[test]
    fn an_old_format_promise_waits_the_default_span() {
        const WALL: i64 = 1_780_000_000_000;
        let dir = tempfile::tempdir().unwrap();
        {
            let meta = Meta::open(dir.path()).unwrap();
            meta.kv_set("epoch_promise_issued_ms", &(WALL - 3_600_000).to_string())
                .unwrap();
        }
        let meta = Meta::open(dir.path()).unwrap();
        let now = at(7, 100_000, 400, WALL);
        assert_eq!(meta.promise_issued().unwrap(), WALL - 3_600_000);
        assert_eq!(meta.load_promise_issued(now, 16_000), Some(WaitMs(16_400)));
        assert!(!meta.promise_join_begin(now.plus(15_999)).unwrap());
        assert!(meta.promise_join_begin(now.plus(16_000)).unwrap());
    }
}
