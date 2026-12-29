//! Plan 43 C1-3/C1-4: member copies — the rows a node holds as a member of a
//! group it no longer sequences for, kept outside its journal until the
//! archive carries them.
//!
//! # What a member copy is
//!
//! A row a client was told is committed (its group, or the archive, held it)
//! is committed whoever sequenced it. When the node that sequenced it stops
//! (deposed, sealed by a claimant, or a backup whose holder's lease moved
//! on) the row must not be re-executed by that node's replay — its
//! successor re-ships it from the group — and must not be forgotten either:
//! until the log carries it, this node's copy may be the last one. So the
//! rows move here, in the key range `MEMBER_COPY_BASE + epoch` of the
//! `backup_tail` keyspace (apart from the tail this node holds as a backup:
//! [`Meta::backup_trim`] drops every older epoch of that tail and
//! [`Meta::backup_clear`] wipes it, both on events unrelated to a member
//! copy), with `local["member_copy:{epoch}"]` = `config_version:through`.
//! A claimant that seals the epoch (`SealTail`) is answered from here.
//!
//! A row without records is a *hole*: its seqs are gone from the journal it was
//! copied from. That does not say that the log has them: a strand moves committed
//! rows out of the journal into this copy, and queues or drops others. So no two
//! rows of a copy lie over each other: a hole takes only seqs the copy has nothing
//! for, and a row with records takes its seqs from the holes. (A claimant drops
//! what lies under a hole only if the log has it; it does not take a tail in which
//! one lies over a row: [`Meta::backup_adopt`].)
//!
//! # When a row leaves (plan 43 §5.6, the drop rules)
//!
//! All of them are applied where the log reaches this node
//! ([`member_rules_tx`], inside `apply_segment_rows`'s transaction, and for
//! the node's own shipped rows in `ack_rows_tx`):
//!
//! 0. At the claimant's own takeover gate, after its marker landed, an own
//!    `Archive` row of an older epoch the log does not carry is not kept (it
//!    was never committed; rule 4's reason, which the claimant never applies
//!    to its own marker).
//! 1. **Coverage.** A segment that carries `TailOf { epoch, jseq, .. }` — a
//!    re-shipped transaction's identity — retires the row `(epoch, jseq)`;
//!    a segment of the copy's own epoch retires the rows it ships (named by
//!    its `rows`, or at or below its `through`). The same facts are judged
//!    at every segment, at put time and at a rebuild, whenever the log was
//!    applied: a copy whose exact identity the log named earlier
//!    (`member_named`), whose rid the log decided (a `completed` row of
//!    position 0), or whose epoch's own log passed it, is carried. Never by
//!    the highest identity named: a tail is re-journaled in order but
//!    shipped in no order, so a higher identity says nothing of a lower one.
//! 2. `TailFollowsThrough { prev_epoch, through }`: rows past `through` were
//!    never committed (the sealer's contiguous hold did not reach them).
//!    A claim that carries no tail at all (every `TailFollowsThrough` of its
//!    marker says `through: 0`, nothing else follows, no abandon) settles the
//!    older epochs too: the epochs below the ones it names (every row whose
//!    identity epoch, `ident.0`, is lower, not the copy's slot: a row
//!    re-journaled under `k-1` with `TailOf(k-2, j)` is judged by `k-2`) are
//!    rows no claim will carry either (the lease it took over named no tail, and its
//!    predecessor's marker may never have landed), so those rows go as well.
//!    The claimant applies the same rules to its own copies at its gate
//!    ([`super::StrandArgs`]), as it never applies its own marker.
//! 3. `GroupAbandoned { epoch, gen: 0 }`: the operator gave the group up; the
//!    rows that are not the lone branch's go to the replay queue (the only
//!    way a committed row is re-executed).
//! 4. The first segment of a newer epoch that announces neither a tail of
//!    this epoch nor an abandon drops the rows no one acknowledged
//!    (`Archive`, `Lone`); a `RootGroup` row stays until coverage — it may be
//!    the inherited tail of a tenure that has not shipped it yet (D2).
//! 5. The first segment of a newer epoch that names this epoch's tail
//!    drops a row whose records carry a `DropHeld` the log did not retire:
//!    every claimant's gate fences an undecided drop and never re-ships it,
//!    so nothing would ever cover the row, and it would pin the holes below
//!    it (M1.2 D1, `drop-held-chain-backed`).

use super::backup::tail_key;
use super::local::RowCommit;
use super::{journal, kv_get_tx, kv_set_tx, Meta};
use crate::error::MetaError;
use crate::locks::LockTag;
use crate::mutate::MutateOp;
use crate::record::LogRecord;
use crate::rid::Rid;
use crate::BackupTx;
use fjall::{Readable, SingleWriterWriteTx};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// The `backup_tail` key space of the member copies: `epoch` slots above this
/// base hold the copy of lease epoch `epoch - base`.
pub(super) const MEMBER_COPY_BASE: u64 = 2 << 48;

/// The least time between two warnings that a read of a held key was refused.
pub(crate) const READ_HOLD_WARN_EVERY_MS: i64 = 10_000;

/// The span a read waits for a held row to come back when nothing has set
/// one ([`Meta::set_read_hold_span`]): the daemon and the simulation set the
/// derived `read_hold_span` (ADR-48), unit tests keep this.
pub const DEFAULT_READ_HOLD_SPAN_MS: u64 = 60_000;

/// An acknowledged row this node took out of its served state while the log
/// lacks it ([`Meta::member_copy_touches`], ADR-57). Persisted in the strand's
/// own transaction (`read_hold:{slot}:{first}`, [`Meta::hold_row_tx`]) and
/// loaded at open, so a restart inside the re-ship window keeps it. `slot`
/// and `first` are the row's place in `backup_tail` (a member copy slot
/// [`member_epoch`], or a delegate generation's [`super::backup::deleg_epoch`]).
#[derive(Clone, Debug)]
pub(crate) struct HeldCopy {
    pub(crate) slot: u64,
    pub(crate) first: u64,
    pub(crate) keys: crate::KeySet,
    /// The rid of the row: completed here (the log carries it, or this node
    /// ran it again), the row's effect is back ([`Meta::member_copy_touches`]).
    pub(crate) rid: Option<Rid>,
    /// [`Meta::held_copy_now_ms`] when it was held (or loaded at open).
    pub(crate) since_ms: i64,
}

/// What a read of `keys` is admitted as ([`Meta::read_admission`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admission {
    Ready,
    /// A pending acknowledged row touches the keys: not to be answered yet.
    Held,
}

/// [`Meta::read_hold_stats`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReadHoldStats {
    pub holds: u64,
    pub oldest_ms: u64,
    pub refused: u64,
    pub abandoned: u64,
}

/// A hold as the lazy checks carry it: `(slot, first, rid)`.
type HoldRef = (u64, u64, Option<Rid>);

/// A release a transaction staged ([`Meta::flush_held_releases`]).
#[derive(Clone, Copy, Debug)]
pub(crate) enum StagedRelease {
    Row(u64, u64),
    Slot(u64),
    /// Rows of the slot with `first` at or below the bound.
    Through(u64, u64),
}

pub(super) fn read_hold_key(slot: u64, first: u64) -> Vec<u8> {
    format!("read_hold:{slot:020}:{first:020}").into_bytes()
}

/// `(slot, first)` of a `read_hold:` key.
fn parse_read_hold_key(k: &[u8]) -> Option<(u64, u64)> {
    let k = std::str::from_utf8(k).ok()?;
    let mut it = k.strip_prefix("read_hold:")?.split(':');
    Some((it.next()?.parse().ok()?, it.next()?.parse().ok()?))
}

/// Whether a member copy's row is the hole of a rolled back one
/// ([`hole_rolled_back_tx`]).
pub(super) fn is_hole(value: &[u8]) -> Result<bool, MetaError> {
    let row: MemberTx = crate::record::from_bytes_exact(value)?;
    Ok(row.tx.records.is_empty())
}

pub(super) fn member_epoch(epoch: u64) -> u64 {
    MEMBER_COPY_BASE + epoch
}

fn member_info_key(epoch: u64) -> String {
    format!("member_copy:{epoch}")
}

// What the log has told this replica about an epoch's tail, kept apart from
// any member copy so that a copy made *after* the log said it (a deposed
// holder that restarts long after its successor re-shipped, a backup that
// reads the lease of a later epoch behind its log) is judged by it:
// - `member_shipped:{e}`: the journal seq epoch `e`'s own segments shipped
//   through (the last applied position of the epoch, kept when a segment of
//   a later epoch is the first applied);
// - `member_reship:{e}`: the highest journal seq of epoch `e` a re-shipped
//   transaction named (`TailOf`), in the log. A maximum, not a watermark: a
//   tail is re-journaled in order but shipped in no order (a row with a
//   pending upload ships after the rows behind it), so it says nothing of
//   a lower identity; it only bounds [`reship_progress_tx`];
// - `member_through:{e}`: how far the sealer's hold of epoch `e` reached
//   (`TailFollowsThrough`): a row past it was never committed.
fn shipped_key(epoch: u64) -> String {
    format!("member_shipped:{epoch}")
}
fn reship_key(epoch: u64) -> String {
    format!("member_reship:{epoch}")
}
fn through_key(epoch: u64) -> String {
    format!("member_through:{epoch}")
}
// - `member_reshipped:{e}:{j}`: the log carried a re-ship of identity
//   `(e, j)`; the value is the blake3 (hex) of the re-ship's transaction
//   (`tx_end`: through its first outcome record and the inbox
//   acknowledgements behind it): exactly which transaction, not only how far
//   the epoch's re-ships reached (`member_reship`). Written once: a later
//   re-ship of the identity with other records poisons it
//   ([`RESHIP_CONFLICT`], never matched). One key per re-shipped transaction
//   with an outcome, written where a segment of the log is applied, and at the
//   shipper, which applies none of its own, where it is acknowledged
//   ([`note_shipped_tails_tx`]).
fn reshipped_key(epoch: u64, jseq: u64) -> String {
    format!("member_reshipped:{epoch}:{jseq}")
}

// - `member_named:{e}:{j}`: the log carried a transaction that names the
//   identity `(e, j)` (`TailOf`), whatever its records: the exact fact a copy
//   of that row is carried by. Written once per identity (a few bytes per
//   re-shipped transaction, never forgotten, as `retired:`). Unlike
//   `member_reship` (a maximum) it says nothing of any other identity.
//   It ignores the transaction's records, as the edge rule (`tail_ids`) always
//   did: two re-ships of one identity with other records both sit in the log,
//   which carries the identity either way (`member_reshipped` keeps the
//   fingerprint only for the claimant's gate, which must tell which one).
fn named_key(epoch: u64, jseq: u64) -> String {
    format!("member_named:{epoch}:{jseq}")
}

// - `member_extent:{e}:{first:020}` -> `last`: the log carried a re-ship of
//   the transaction `first..=last` of epoch `e`'s journal (`TailOf { epoch,
//   jseq: first, last }`), written in the transaction that applies the
//   record (the same one that writes `member_named`), so a restart never
//   sees one without the other. The seqs the log carries by that identity are
//   exactly `first..=last`, which the claim's coverage check reads
//   (`Meta::log_names_seq`). The first seq is zero-padded to sort numerically.
fn extent_key(epoch: u64, first: u64) -> String {
    format!("member_extent:{epoch}:{first:020}")
}

// - `member_ahead:{e}:{first:020}` -> `last`: the log carried the rows `first..=last` of epoch
//   `e`'s own journal ahead of a lower one that its holder held back. Written in the transaction
//   that applies or ships the segment, and removed once the applied position passes them: what
//   is left of an epoch that ended stays in the log although nothing of the epoch reaches it.
//   The ranges of an epoch neither overlap nor touch.
fn ahead_key(epoch: u64, first: u64) -> String {
    format!("member_ahead:{epoch}:{first:020}")
}

// - `member_ahead_row:{e}:{seq:020}:{blake3 of the record}`: one of those rows. The hash tells it
//   from another one with the same number, which a holder that lost the end of its journal gives
//   out again. For the copies of this node alone ([`row_in_applied_log_tx`]): a takeover does not
//   read it, a commit does not carry it (`facts::CARRIED`), and a store without it keeps the copy.
//   Removed with the range; those of an epoch that ended above its position stay.
fn ahead_row_key(epoch: u64, seq: u64, rec: &LogRecord) -> Result<String, MetaError> {
    Ok(format!(
        "{}:{}",
        ahead_row_from(epoch, seq),
        record_hash(rec)?
    ))
}

fn record_hash(rec: &LogRecord) -> Result<String, MetaError> {
    Ok(blake3::hash(&rec.to_postcard()?).to_hex().to_string())
}

/// Where the [`ahead_row_key`]s of `seq` begin.
fn ahead_row_from(epoch: u64, seq: u64) -> String {
    format!("member_ahead_row:{epoch}:{seq:020}")
}

/// The number and the hash of an [`ahead_row_key`].
fn ahead_row_of(key: &[u8]) -> Result<(u64, String), MetaError> {
    let key = fact_text(key)?;
    let mut parts = key.rsplit(':');
    let hash = parts.next().unwrap_or_default().to_string();
    let seq = parts.next().unwrap_or_default();
    Ok((fact_number("member_ahead_row", seq.as_bytes())?, hash))
}

/// The keys of the [`ahead_row_key`]s of `first..=last`.
fn ahead_rows_tx(
    r: &impl Readable,
    meta: &Meta,
    epoch: u64,
    (first, last): (u64, u64),
) -> Result<Vec<fjall::UserKey>, MetaError> {
    let keys = ahead_row_from(epoch, first)..ahead_row_from(epoch, last.saturating_add(1));
    let keys = r.range(&meta.local, keys).map(fjall::Guard::key);
    Ok(keys.collect::<Result<_, _>>()?)
}

/// The `(first, last)` of a row under a key that ends with the zero-padded `first`.
fn numbers_of(k: &[u8], v: &[u8]) -> Result<(u64, u64), MetaError> {
    let number = |b: &[u8]| std::str::from_utf8(b).ok()?.parse::<u64>().ok();
    let first = k.rsplit(|b| *b == b':').next().and_then(number);
    first
        .zip(number(v))
        .ok_or_else(|| MetaError::Invalid("a range of an epoch's rows in the log".into()))
}

/// The log carried `rows` of `epoch`'s own journal (see [`ahead_key`]) in a segment with
/// `records`: these rows, and behind them any `Atime` that rode along and has no number. After the
/// applied position has been noted.
pub(crate) fn note_ahead_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    epoch: u64,
    rows: &[u64],
    records: &[LogRecord],
) -> Result<(), MetaError> {
    let applied = super::applied_pos_at(&*tx, &meta.local)?;
    let Some(pos) = applied.filter(|p| p.epoch == epoch) else {
        return Ok(());
    };
    let mut passed = Vec::new();
    for guard in tx.range(
        &meta.local,
        ahead_key(epoch, 0).into_bytes()..=ahead_key(epoch, pos.jseq).into_bytes(),
    ) {
        let (k, v) = guard.into_inner()?;
        let (first, last) = numbers_of(&k, &v)?;
        if last <= pos.jseq {
            passed.push((k, first, last));
        }
    }
    for (k, first, last) in passed {
        tx.remove(&meta.local, k);
        for k in ahead_rows_tx(&*tx, meta, epoch, (first, last))? {
            tx.remove(&meta.local, k);
        }
    }
    if rows.iter().all(|row| *row <= pos.jseq) {
        return Ok(());
    }
    let (numbered, rest) = records.split_at(rows.len().min(records.len()));
    if numbered.len() == rows.len() && rest.iter().all(|r| matches!(r, LogRecord::Atime { .. })) {
        for (seq, rec) in rows.iter().zip(numbered) {
            if *seq > pos.jseq {
                kv_set_tx(tx, &meta.local, &ahead_row_key(epoch, *seq, rec)?, "1");
            }
        }
    } else {
        tracing::warn!(
            epoch,
            rows = rows.len(),
            records = records.len(),
            "a segment's rows and their numbers do not match: this node keeps its copies of them"
        );
    }
    let mut ahead: Vec<u64> = rows.iter().copied().filter(|r| *r > pos.jseq).collect();
    ahead.sort_unstable();
    ahead.dedup();
    for run in ahead.chunk_by(|a, b| a + 1 == *b) {
        note_ahead_range_tx(tx, meta, epoch, (run[0], run[run.len() - 1]))?;
    }
    Ok(())
}

/// Join `first..=last` with the ranges it overlaps or touches.
fn note_ahead_range_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    epoch: u64,
    (mut first, mut last): (u64, u64),
) -> Result<(), MetaError> {
    let upto = ahead_key(epoch, last.saturating_add(1)).into_bytes();
    let mut joined = Vec::new();
    for guard in tx
        .range(&meta.local, ahead_key(epoch, 0).into_bytes()..=upto)
        .rev()
    {
        let (k, v) = guard.into_inner()?;
        let (f, l) = numbers_of(&k, &v)?;
        if l.saturating_add(1) < first {
            break;
        }
        (first, last) = (first.min(f), last.max(l));
        joined.push(k);
    }
    for k in joined {
        tx.remove(&meta.local, k);
    }
    kv_set_tx(tx, &meta.local, &ahead_key(epoch, first), &last.to_string());
    Ok(())
}

/// The value of a `member_reshipped` key that two re-ships of one identity
/// with different records left: it matches no fingerprint.
const RESHIP_CONFLICT: &str = "conflict";

/// The end (exclusive) of the transaction `records` begins with: its first
/// outcome record (`Completed`, `Refused`) and the inbox acknowledgements
/// right behind it (plan 30 §M13 journals the `InboxAck` with the
/// transaction). `None`: no outcome, nothing the gate's done check meets.
fn tx_end(records: &[LogRecord]) -> Option<usize> {
    let outcome = records
        .iter()
        .position(|r| matches!(r, LogRecord::Completed { .. } | LogRecord::Refused { .. }))?;
    let acks = records[outcome + 1..]
        .iter()
        .take_while(|r| matches!(r, LogRecord::InboxAck { .. }))
        .count();
    Some(outcome + 1 + acks)
}

/// The fingerprint `member_reshipped` keeps of the transaction `records`
/// begins with (`tx_end`); `None` when it has no outcome.
fn reship_fingerprint(records: &[LogRecord]) -> Result<Option<String>, MetaError> {
    let Some(end) = tx_end(records) else {
        return Ok(None);
    };
    let bytes = postcard::to_allocvec(&records[..end])?;
    Ok(Some(blake3::hash(&bytes).to_hex().to_string()))
}

/// Keep the fingerprint of the re-ship of `ident` the log carried, write
/// once: the same again changes nothing, other records poison the key.
/// Whether the key changed.
fn note_reship_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    ident: (u64, u64),
    records: &[LogRecord],
) -> Result<bool, MetaError> {
    let Some(fingerprint) = reship_fingerprint(records)? else {
        return Ok(false);
    };
    let key = reshipped_key(ident.0, ident.1);
    match kv_get_tx(&*tx, &meta.local, &key)? {
        None => {
            kv_set_tx(tx, &meta.local, &key, &fingerprint);
            Ok(true)
        }
        Some(kept) if kept == fingerprint || kept == RESHIP_CONFLICT => Ok(false),
        Some(_) => {
            tracing::warn!(
                epoch = ident.0,
                jseq = ident.1,
                "the log re-shipped one identity twice with different records; \
                 its rows are judged by their rid's outcome alone"
            );
            kv_set_tx(tx, &meta.local, &key, RESHIP_CONFLICT);
            Ok(true)
        }
    }
}

/// Whether the log carried a re-ship of identity `ident` whose transaction
/// is `body` (the row's own records, without a `TailOf`), whole: `body` ends
/// where its transaction does (`tx_end`) and its fingerprint is the one
/// the log's re-ship left.
pub(crate) fn log_carries_reship_tx(
    r: &impl Readable,
    meta: &Meta,
    ident: (u64, u64),
    body: &[LogRecord],
) -> Result<bool, MetaError> {
    let Some(kept) = kv_get_tx(r, &meta.local, &reshipped_key(ident.0, ident.1))? else {
        return Ok(false);
    };
    if tx_end(body) != Some(body.len()) {
        return Ok(false);
    }
    Ok(reship_fingerprint(body)?.is_some_and(|f| f == kept))
}

fn kv_u64(r: &impl Readable, meta: &Meta, key: &str) -> Result<Option<u64>, MetaError> {
    kv_get_tx(r, &meta.local, key)?
        .map(|s| fact_number(key, s.as_bytes()))
        .transpose()
}

/// A fact of the log that does not decode is no absent one.
fn fact_text(key: &[u8]) -> Result<String, MetaError> {
    String::from_utf8(key.to_vec()).map_err(|_| MetaError::Invalid("a log fact is not text".into()))
}

fn fact_number(key: &str, v: &[u8]) -> Result<u64, MetaError> {
    std::str::from_utf8(v)
        .ok()
        .and_then(|v| v.parse().ok())
        .ok_or_else(|| MetaError::Invalid(format!("{key} is not a number")))
}

/// Raise `key` to `value` when that is more than it holds; whether it did.
fn kv_raise(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    key: &str,
    value: u64,
) -> Result<bool, MetaError> {
    if kv_u64(&*tx, meta, key)?.is_none_or(|old| value > old) {
        kv_set_tx(tx, &meta.local, key, &value.to_string());
        return Ok(true);
    }
    Ok(false)
}

/// `local["member_settled_below"]`: the lowest epoch a marker that carried
/// no tail named ([`no_tail_floor`]). A claim without a tail says that no
/// claim after it carries a row of an epoch below the ones it names, so a
/// row whose identity epoch is below it (and that no marker named with a
/// `through`) is settled whenever this replica meets it, not only when it
/// applies the marker: a copy made after the marker was applied (a namespace
/// rebuilt from a log that carries it) is judged by it too.
fn settled_below_key() -> &'static str {
    "member_settled_below"
}

/// The lowest epoch the marker `records` names when it is the marker of a
/// claim that carries no tail at all: every `TailFollowsThrough` of it says
/// `through: 0`, no plain `TailFollows`, no abandon, no re-shipped identity.
fn no_tail_floor(records: &[LogRecord]) -> Option<u64> {
    let mut lo: Option<u64> = None;
    for rec in records {
        match rec {
            LogRecord::TailFollowsThrough {
                prev_epoch,
                through: 0,
            } => lo = Some(lo.map_or(*prev_epoch, |l| l.min(*prev_epoch))),
            LogRecord::TailFollowsThrough { .. }
            | LogRecord::TailFollows { .. }
            | LogRecord::TailOf { .. }
            | LogRecord::GroupAbandoned { gen: 0, .. } => return None,
            _ => {}
        }
    }
    lo
}

/// The first segment of `epoch` that this node shipped itself: where the log
/// ended for the epoch before, as [`note_log_tail_tx`] keeps it for a segment
/// the log delivered.
pub(crate) fn note_epoch_end_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    epoch: u64,
) -> Result<(), MetaError> {
    let prev = crate::store::applied_pos_at(&*tx, &meta.local)?;
    if let Some(prev) = prev.filter(|p| p.epoch < epoch) {
        kv_raise(tx, meta, &shipped_key(prev.epoch), prev.jseq)?;
    }
    Ok(())
}

/// Remember what a segment the log delivered says of an epoch's tail
/// (module doc, above): `prev_applied` is the journal position this replica
/// had applied before this segment, kept as the end of its epoch when this
/// segment starts a later one.
pub(crate) fn note_log_tail_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    epoch: u64,
    records: &[LogRecord],
    prev_applied: Option<crate::session::JournalPos>,
) -> Result<bool, MetaError> {
    let mut changed = false;
    if let Some(prev) = prev_applied.filter(|p| p.epoch < epoch) {
        changed |= kv_raise(tx, meta, &shipped_key(prev.epoch), prev.jseq)?;
    }
    for (i, rec) in records.iter().enumerate() {
        match rec {
            LogRecord::TailOf { epoch, jseq, last } => {
                changed |= kv_raise(tx, meta, &reship_key(*epoch), *jseq)?;
                let named = named_key(*epoch, *jseq);
                if kv_get_tx(&*tx, &meta.local, &named)?.is_none() {
                    kv_set_tx(tx, &meta.local, &named, "1");
                    changed = true;
                }
                changed |= kv_raise(tx, meta, &extent_key(*epoch, *jseq), *last)?;
                // (Its own records, one per seq: an `InboxAck` past them is of
                // another transaction, one that wrote nothing.)
                let body = &records[i + 1..];
                let extent = usize::try_from(last.saturating_sub(*jseq)).unwrap_or(usize::MAX);
                let body = &body[..body.len().min(extent.saturating_add(1))];
                changed |= note_reship_tx(tx, meta, (*epoch, *jseq), body)?;
            }
            LogRecord::TailFollowsThrough {
                prev_epoch,
                through,
            } => changed |= kv_raise(tx, meta, &through_key(*prev_epoch), *through)?,
            _ => {}
        }
    }
    if let Some(lo) = no_tail_floor(records) {
        changed |= kv_raise(tx, meta, settled_below_key(), lo)?;
    }
    Ok(changed)
}

/// A transaction that the segment `records` carries as a re-ship answers no request (a grant, its
/// end, a leave ...), and the log had it already, or the segment re-ships it twice: it takes effect
/// a second time, after whatever followed the first. It is applied all the same, as at every other
/// node: the log is what holds. No takeover puts such a row there
/// (`Meta::reship_epochs_at_takeover`): another way in is a fault, counted and told.
///
/// `own` are the rows of this node's journal that the segment has. A holder that was replaced may
/// know from them alone that a row is a re-ship: the segment does not say so of each.
///
/// Before anything of the segment is noted: such a holder notes its own rows as it retires them
/// ([`note_shipped_tails_tx`]), and in this segment they are the first copy.
pub(crate) fn look_for_control_rows_again_tx(
    r: &impl Readable,
    meta: &Meta,
    records: &[LogRecord],
    own: &[LogRecord],
) -> Result<(), MetaError> {
    let named = look_for_rows_again_tx(r, meta, records, &BTreeSet::new())?;
    look_for_rows_again_tx(r, meta, own, &named)?;
    Ok(())
}

/// The re-shipped control rows of `records`, less those in `looked_at`: each that the log has
/// again is told. One that the end of the segment cuts off is left out (the shipper ends a segment
/// between two transactions).
fn look_for_rows_again_tx(
    r: &impl Readable,
    meta: &Meta,
    records: &[LogRecord],
    looked_at: &BTreeSet<(u64, u64)>,
) -> Result<BTreeSet<(u64, u64)>, MetaError> {
    let mut seen = BTreeSet::new();
    for (i, rec) in records.iter().enumerate() {
        let LogRecord::TailOf { epoch, jseq, last } = rec else {
            continue;
        };
        let ident = (*epoch, *jseq);
        let extent = usize::try_from(last.saturating_sub(*jseq)).unwrap_or(usize::MAX);
        let Some(body) = records[i + 1..].get(..=extent) else {
            continue;
        };
        if has_outcome(body) || looked_at.contains(&ident) {
            continue;
        }
        let again = !seen.insert(ident)
            || log_named_tx(r, meta, ident)?
            || log_has_row_tx(r, meta, *epoch, (*jseq, *last))?;
        if again {
            tell_control_row_again(meta, (*epoch, *jseq, *last), body);
        }
    }
    Ok(seen)
}

fn tell_control_row_again(meta: &Meta, (epoch, first, last): (u64, u64, u64), body: &[LogRecord]) {
    meta.control_rows_again
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let kinds: Vec<String> = (body.iter().map(|r| format!("{r:?}")))
        .map(|t| t.split([' ', '(', '{']).next().unwrap_or_default().into())
        .collect();
    tracing::warn!(
        epoch,
        number = first,
        last,
        ?kinds,
        "the log has a control row a second time: a grant, a release or a leave that was over may \
         be in force again. Report this, with the logs of all nodes"
    );
    #[cfg(any(test, feature = "test-util"))]
    assert!(
        CONTROL_ROWS_AGAIN_ALLOWED.get(),
        "control row {first} of epoch {epoch} is in the log twice: {body:?}"
    );
}

#[cfg(any(test, feature = "test-util"))]
thread_local! {
    static CONTROL_ROWS_AGAIN_ALLOWED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Lets a test on this thread put a control row into the log twice.
#[cfg(any(test, feature = "test-util"))]
pub fn allow_control_rows_again_on_this_thread_for_tests() {
    CONTROL_ROWS_AGAIN_ALLOWED.set(true);
}

/// Whether a transaction tells the outcome of a request.
pub(crate) fn has_outcome(records: &[LogRecord]) -> bool {
    let outcome =
        |r: &LogRecord| matches!(r, LogRecord::Completed { .. } | LogRecord::Refused { .. });
    records.iter().any(outcome)
}

/// [`note_log_tail_tx`] for the segment that carries this node's rows `seqs`,
/// if one of them begins a re-shipped transaction: the node applies no segment
/// of its own. Before the rows go. All of the segment's rows are read, as at a
/// replica that applies it: what a `TailOf` says is taken from the rows after
/// it, and both are to note the same.
pub(crate) fn note_shipped_tails_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    seqs: &[u64],
) -> Result<(), MetaError> {
    let Some(records) = shipped_tails(tx, meta, seqs)? else {
        return Ok(());
    };
    for seq in seqs {
        tx.remove(&meta.local, journal::tail_unnoted_key(*seq));
    }
    note_log_tail_tx(tx, meta, 0, &records, None)?;
    Ok(())
}

/// The records of this node's rows `seqs`, if one of them begins a re-shipped
/// transaction that is not noted yet.
pub(crate) fn shipped_tails(
    r: &impl Readable,
    meta: &Meta,
    seqs: &[u64],
) -> Result<Option<Vec<LogRecord>>, MetaError> {
    // (By the seqs that ship, not by the marks: a long tail ships in many
    // segments.)
    let mut any = false;
    for seq in seqs {
        any |= r.contains_key(&meta.local, journal::tail_unnoted_key(*seq))?;
    }
    if !any {
        return Ok(None);
    }
    let shipped: BTreeSet<u64> = seqs.iter().copied().collect();
    let mut records = Vec::with_capacity(shipped.len());
    for seq in &shipped {
        if let Some(v) = r.get(&meta.journal_ks, journal::seq_key(*seq))? {
            records.push(LogRecord::from_postcard(&v)?);
        }
    }
    Ok(Some(records))
}

/// Plan 46 M1.4 step 4 (SHOULD-3): how far a re-ship of `epoch`'s own tail
/// stands, as `(announced, reached)`: `TailFollowsThrough` said the sealed
/// prefix reaches journal seq `announced`, and the log carries re-shipped
/// transactions of the epoch through `reached` (the highest named so far). A
/// copy of a transaction at or below `announced` and past `reached` is still
/// to be named: a segment that passes it without naming it is not the last
/// word, the re-ship may span several segments (the
/// shipper cuts them by count and bytes, and a re-journaled transaction sits
/// after the old journal's seqs, so the first segment of the re-ship
/// already passes the old rows). `records` is the segment being applied,
/// whose facts are not in the store yet.
pub(crate) fn reship_progress_tx(
    r: &impl Readable,
    meta: &Meta,
    epoch: u64,
    records: &[LogRecord],
) -> Result<(Option<u64>, Option<u64>), MetaError> {
    let mut announced = kv_u64(r, meta, &through_key(epoch))?;
    let mut reached = kv_u64(r, meta, &reship_key(epoch))?;
    for rec in records {
        match rec {
            LogRecord::TailFollowsThrough {
                prev_epoch,
                through,
            } if *prev_epoch == epoch => {
                announced = Some(announced.map_or(*through, |o| o.max(*through)));
            }
            LogRecord::TailOf { epoch: e, jseq, .. } if *e == epoch => {
                reached = Some(reached.map_or(*jseq, |o| o.max(*jseq)));
            }
            _ => {}
        }
    }
    Ok((announced, reached))
}

/// The record-less span that stands for `row` once the log carries it: the
/// copy stays contiguous to a row with records above it (D6).
fn hole_of(row: &MemberTx) -> MemberTx {
    MemberTx {
        tx: BackupTx {
            first: row.tx.first,
            last: row.tx.last,
            records: Vec::new(),
            origin: row.tx.origin,
        },
        class: row.class,
        rid: None,
        op: None,
        lock_tag: LockTag::NONE,
    }
}

/// Whether the log carries this one row by its exact identity or outcome (a
/// single row, possibly in the middle of the copy), as opposed to a prefix
/// (shipped) or a suffix (past `through`).
fn row_carried_tx(
    r: &impl Readable,
    meta: &Meta,
    epoch: u64,
    row: &MemberTx,
) -> Result<bool, MetaError> {
    if row.tx.records.is_empty() {
        return Ok(false);
    }
    row_in_applied_log_tx(r, meta, epoch, (row.tx.first, row.tx.last), &row.tx.records)
}

/// Whether the log says a row of `epoch`'s tail needs no copy: it is carried
/// (shipped by its own epoch, or named by a re-ship), or it was never
/// committed (past the sealer's hold, or in an epoch a claim without a tail
/// settled, [`settled_below_key`]).
fn log_settled_tx(
    r: &impl Readable,
    meta: &Meta,
    epoch: u64,
    row: &MemberTx,
) -> Result<bool, MetaError> {
    Ok(log_settled_why_tx(r, meta, epoch, row)?.is_some())
}

/// [`log_settled_tx`] with the reason: `Some(true)` when only the settled
/// floor of a claim without a tail settles the row (a gated one is then lost
/// by that rule, not carried), `Some(false)` for the other reasons.
fn log_settled_why_tx(
    r: &impl Readable,
    meta: &Meta,
    epoch: u64,
    row: &MemberTx,
) -> Result<Option<bool>, MetaError> {
    log_settled_backup_tx(r, meta, epoch, &row.tx)
}

/// [`log_settled_why_tx`] of a row as a backup's tail holds it.
fn log_settled_backup_tx(
    r: &impl Readable,
    meta: &Meta,
    epoch: u64,
    row: &BackupTx,
) -> Result<Option<bool>, MetaError> {
    let (first, last) = (row.first, row.last);
    if kv_u64(r, meta, &shipped_key(epoch))?.is_some_and(|s| last <= s) {
        return Ok(Some(false));
    }
    let (ie, ij) = tail_identity(&row.records).unwrap_or((epoch, first));
    let judged = !place_carried_tx(r, meta, epoch, first)?
        && (ie == epoch || end_told_tx(r, meta, epoch, None)?);
    if judged && kv_u64(r, meta, &through_key(ie))?.is_some_and(|t| ij > t) {
        return Ok(Some(false));
    }
    // (A record-less hole is not judged by an identity: it holds nothing, but
    // it keeps the copy contiguous below a row with records that stays, so
    // [`sweep_settled_holes_tx`] retires it once none stays above it.)
    let carried = !row.records.is_empty()
        && row_in_applied_log_tx(r, meta, epoch, (first, last), &row.records)?;
    if carried {
        return Ok(Some(false));
    }
    Ok(below_settled_floor_tx(r, meta, (epoch, first), ie, None)?.then_some(true))
}

/// Whether a claim's marker left the row of identity `(ie, ij)` out of the
/// old tail: past its `through`, or below the floor of a claim without one.
pub(crate) fn left_out_tx(
    r: &impl Readable,
    meta: &Meta,
    place: (u64, u64),
    (ie, ij): (u64, u64),
) -> Result<bool, MetaError> {
    if kv_u64(r, meta, &through_key(ie))?.is_some_and(|t| ij > t) {
        return Ok(true);
    }
    below_settled_floor_tx(r, meta, place, ie, None)
}

/// The journal seq of `epoch` the log this replica applied has passed.
pub(crate) fn log_passed_through_tx(
    r: &impl Readable,
    meta: &Meta,
    epoch: u64,
) -> Result<u64, MetaError> {
    let applied =
        super::applied_pos_at(r, &meta.local)?.map_or(
            0,
            |p| {
                if p.epoch == epoch {
                    p.jseq
                } else {
                    0
                }
            },
        );
    Ok(applied.max(kv_u64(r, meta, &shipped_key(epoch))?.unwrap_or(0)))
}

/// Whether a claim whose marker is in the log carries the journal of `epoch` as far as
/// `place`, whatever it says of the own epoch of the row there ([`CarriedEnds::has`]).
fn place_carried_tx(
    r: &impl Readable,
    meta: &Meta,
    epoch: u64,
    place: u64,
) -> Result<bool, MetaError> {
    Ok(kv_u64(r, meta, &through_key(epoch))?.is_some_and(|t| place <= t))
}

/// Whether the log says how far the tenure of `epoch` got: a marker names it, or a claim
/// without a tail settled it. Until then no word on an older epoch settles a row that the
/// holder of `epoch` had taken over from there: the word may be of the very claim that
/// carries the row, and this tenure's group confirmed it. `also` as in
/// [`below_settled_floor_tx`].
fn end_told_tx(
    r: &impl Readable,
    meta: &Meta,
    epoch: u64,
    also: Option<u64>,
) -> Result<bool, MetaError> {
    let floor = kv_u64(r, meta, settled_below_key())?.max(also);
    Ok(floor.is_some_and(|b| epoch < b) || kv_u64(r, meta, &through_key(epoch))?.is_some())
}

/// Whether the row at `place` of `epoch`'s journal, whose identity is of epoch `ie`, is
/// settled by the floor a claim without a tail set: `ie` is below it, no marker named `ie`
/// with a `through`, none covers `place`, and the log says how far `epoch` got
/// ([`end_told_tx`]). `also` is the floor of the segment being applied, whose facts are not
/// in the store yet.
fn below_settled_floor_tx(
    r: &impl Readable,
    meta: &Meta,
    (epoch, place): (u64, u64),
    ie: u64,
    also: Option<u64>,
) -> Result<bool, MetaError> {
    let floor = kv_u64(r, meta, settled_below_key())?.max(also);
    Ok(floor.is_some_and(|b| ie < b)
        && kv_u64(r, meta, &through_key(ie))?.is_none()
        && !place_carried_tx(r, meta, epoch, place)?
        && (ie == epoch || end_told_tx(r, meta, epoch, also)?))
}

/// Whether the log this replica applied carries the row `records` at `place`
/// (first and last seq) of `epoch`'s tenure: shipped by its own epoch (at or
/// below the applied position of that epoch, or of `member_shipped`), or
/// above that as [`row_in_applied_log_tx`] tells. A
/// committed requester or subscriber entry a namespace rebuild finds is
/// retired by it rather than redone over a namespace that holds it already.
pub(crate) fn log_carries_tx(
    r: &impl Readable,
    meta: &Meta,
    epoch: u64,
    place: (u64, u64),
    records: &[LogRecord],
) -> Result<bool, MetaError> {
    if log_passed_tx(r, meta, epoch, place.1)? {
        return Ok(true);
    }
    row_in_applied_log_tx(r, meta, epoch, place, records)
}

/// Whether the holder of `epoch` shipped the row `first..=last` of its journal: up to its position
/// in the log, or ahead of a row that it held back. Durable: unlike `SessionState::row_in_log` it
/// knows the latter after a restart too.
pub(crate) fn log_has_row_tx(
    r: &impl Readable,
    meta: &Meta,
    epoch: u64,
    (first, last): (u64, u64),
) -> Result<bool, MetaError> {
    super::read_faults::check("log_has_row")?;
    if log_passed_tx(r, meta, epoch, last)? {
        return Ok(true);
    }
    let upto = ahead_key(epoch, first).into_bytes();
    let mut below = r.range(&meta.local, ahead_key(epoch, 0).into_bytes()..=upto);
    let Some(guard) = below.next_back() else {
        return Ok(false);
    };
    let (k, v) = guard.into_inner()?;
    Ok(last <= numbers_of(&k, &v)?.1)
}

/// Whether the log this replica applied passed `last` of `epoch`'s own
/// journal: its applied position, or what its segments shipped
/// (`member_shipped`). Position only; no identity or outcome.
pub(crate) fn log_passed_tx(
    r: &impl Readable,
    meta: &Meta,
    epoch: u64,
    last: u64,
) -> Result<bool, MetaError> {
    if super::applied_pos_at(r, &meta.local)?.is_some_and(|p| p.epoch == epoch && p.jseq >= last) {
        return Ok(true);
    }
    Ok(kv_u64(r, meta, &shipped_key(epoch))?.is_some_and(|s| last <= s))
}

/// Whether the log, or the claim whose `marker` goes into it next, says that the row
/// first held as `ident`, now at `place` of a later epoch's journal, was never committed:
/// no copy that names it stays. Not if either says that the place is carried: the members
/// keep those copies, and know only by the name that the log has the row.
pub(crate) fn ident_ended_tx(
    r: &impl Readable,
    meta: &Meta,
    (epoch, jseq): (u64, u64),
    place: (u64, u64),
    marker: &[LogRecord],
) -> Result<bool, MetaError> {
    if CarriedEnds::of(marker).has(place, (epoch, jseq))
        || place_carried_tx(r, meta, place.0, place.1)?
    {
        return Ok(false);
    }
    // (A member that applies the marker goes by what that says, whatever an earlier one
    // said.)
    let mut said = marker.iter().filter_map(|rec| match rec {
        LogRecord::TailFollowsThrough {
            prev_epoch,
            through,
        } if *prev_epoch == epoch => Some(*through),
        _ => None,
    });
    let first = said.next();
    if first.into_iter().chain(said).any(|through| jseq > through) {
        return Ok(true);
    }
    match kv_u64(r, meta, &through_key(epoch))? {
        Some(through) => Ok(jseq > through),
        None if first.is_some() => Ok(false),
        None => {
            let floor = no_tail_floor(marker);
            below_settled_floor_tx(r, meta, (epoch, jseq), epoch, floor)
        }
    }
}

/// Whether an applied segment of the log named exactly `ident` (`TailOf`).
pub(crate) fn log_named_tx(
    r: &impl Readable,
    meta: &Meta,
    ident: (u64, u64),
) -> Result<bool, MetaError> {
    Ok(kv_get_tx(r, &meta.local, &named_key(ident.0, ident.1))?.is_some())
}

/// Whether a holder shipped the row `records`, `place` (first and last) of `epoch`'s journal, or
/// the place in the journal that first held it (its `TailOf`), ahead of one that it held back: the
/// log has every number of it, and there the records of it ([`ahead_row_key`]). A copy that a node
/// made from the reply to its own request can lack some ([`crate::BackupTx::same_change`]): those
/// it has are to be there in their order, and an inbox position or access time is no sign of a
/// change.
fn shipped_ahead_tx(
    r: &impl Readable,
    meta: &Meta,
    epoch: u64,
    place: (u64, u64),
    records: &[LogRecord],
) -> Result<bool, MetaError> {
    let named = match records {
        [LogRecord::TailOf { epoch, jseq, last }, body @ ..] => {
            Some((*epoch, (*jseq, *last), body))
        }
        _ => None,
    };
    for (epoch, (first, last), records) in std::iter::once((epoch, place, records)).chain(named) {
        let mut rows = Vec::new();
        for key in ahead_rows_tx(r, meta, epoch, (first, last))? {
            rows.push(ahead_row_of(&key)?);
        }
        let numbers = last.saturating_add(1).saturating_sub(first);
        if rows.chunk_by(|a, b| a.0 == b.0).count() as u64 != numbers {
            continue;
        }
        let whole = records.len() as u64 == numbers;
        let tells =
            |r: &LogRecord| !matches!(r, LogRecord::InboxAck { .. } | LogRecord::Atime { .. });
        let (mut from, mut found, mut all) = (first, 0, true);
        for rec in records.iter().filter(|r| whole || tells(r)) {
            let hash = record_hash(rec)?;
            match rows.iter().find(|(seq, h)| *seq >= from && *h == hash) {
                Some((seq, _)) => (from, found) = (seq + 1, found + 1),
                None => all = false,
            }
        }
        if all && found > 0 {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether the log this replica applied carries the transaction `records`, at `place` of
/// `epoch`'s journal, as a re-ship, by an exact test: the log named exactly
/// its identity (`member_named`), or carried this very transaction ahead of a
/// row that was held back ([`shipped_ahead_tx`]: the one proof left once
/// the outcome is trimmed), or has its own outcome for every rid the
/// transaction decides (a `completed` row at position 0, written only by an
/// applied segment, never by this node's own journal or a streamed
/// install; an adopted journal transaction stamps its one rid at its own seq
/// and refuses a second outcome, `Meta::journal_records_tx`): a rid the log
/// decided is never re-shipped by anyone (the claimant's `done` skip), so a
/// copy of it protects nothing. Never by
/// `member_reship`: that is the highest `TailOf` the log named, and a tail
/// is re-journaled in order but shipped in no order (a manifest row whose
/// upload is pending ships after the rows behind it), so a higher identity
/// in the log says nothing of a lower one.
fn row_in_applied_log_tx(
    r: &impl Readable,
    meta: &Meta,
    epoch: u64,
    place: (u64, u64),
    records: &[LogRecord],
) -> Result<bool, MetaError> {
    let body = match records.first() {
        Some(LogRecord::TailOf { .. }) => &records[1..],
        _ => records,
    };
    let ident = tail_identity(records).unwrap_or((epoch, place.0));
    if log_named_tx(r, meta, ident)? || shipped_ahead_tx(r, meta, epoch, place, records)? {
        return Ok(true);
    }
    let mut decided = false;
    for rec in body {
        let rid = match rec {
            LogRecord::Completed { rid } | LogRecord::Refused { rid, .. } => *rid,
            _ => continue,
        };
        let from_log = match r.get(&meta.completed, rid.to_key())? {
            Some(v) => v
                .get(0..8)
                .ok_or_else(|| MetaError::Invalid("completed row".into()))?
                .iter()
                .all(|b| *b == 0),
            None => false,
        };
        if !from_log {
            return Ok(false);
        }
        decided = true;
    }
    Ok(decided)
}

/// The rows of every member copy the log, as this replica now knows it,
/// settles ([`log_settled_tx`]) leave, in the caller's transaction: a
/// namespace rebuilt from the log adopted what that log says of each epoch's
/// tail ([`adopt_log_tail_facts_tx`]) without applying its segments here, so
/// no segment ran the drop rules for the re-ship it carries. A copy a
/// deposed holder made at its seal, whose successor re-shipped it before the
/// rebuild read the log, stayed for good (placement-hot seed 904: two
/// refusals of epoch 1 left at convergence).
pub(crate) fn drop_settled_rows_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
) -> Result<usize, MetaError> {
    if !meta.has_member_copies() {
        return Ok(0);
    }
    let mut dropped = 0usize;
    for e in epochs_in(&*tx, meta)? {
        let mut left = 0usize;
        let mut live_above: Option<u64> = None;
        let mut kept_holes: Vec<u64> = Vec::new();
        for row in rows_in(&*tx, meta, e)? {
            if let Some(by_floor) = log_settled_why_tx(&*tx, meta, e, &row)? {
                // A single row the log carries stays a span while a row with
                // records stays above it (put time's rule).
                if row_carried_tx(&*tx, meta, e, &row)? {
                    tx.insert(
                        &meta.backup_tail,
                        tail_key(member_epoch(e), row.tx.first),
                        postcard::to_allocvec(&hole_of(&row))?,
                    );
                    meta.release_row_tx(tx, member_epoch(e), row.tx.first);
                    kept_holes.push(row.tx.first);
                    continue;
                }
                let why = super::aside::Why::Settled(&Default::default());
                let key = tail_key(member_epoch(e), row.tx.first);
                super::aside::discard_tx(tx, meta, key, e, &row, why)?;
                // (A record-less hole carries no row: nothing is lost.)
                if by_floor && row.class.gated() && !row.tx.records.is_empty() {
                    warn_gated_row_lost(e, &row);
                    meta.release_abandoned_row_tx(tx, member_epoch(e), row.tx.first);
                } else {
                    meta.release_row_tx(tx, member_epoch(e), row.tx.first);
                }
                dropped += 1;
            } else if row.tx.records.is_empty() {
                kept_holes.push(row.tx.first);
            } else {
                live_above = live_above.max(Some(row.tx.first));
                left += 1;
            }
        }
        // A hole stands for a row below one with records: with no such row
        // left above it (the rows it covered left by identity, a foreign
        // `TailOf`), it goes in this pass, as `member_rules_tx` retires it.
        for first in kept_holes {
            if live_above.is_some_and(|live| live > first) {
                left += 1;
                continue;
            }
            super::aside::drop_hole_tx(tx, meta, tail_key(member_epoch(e), first))?;
            meta.release_row_tx(tx, member_epoch(e), first);
            dropped += 1;
        }
        if left == 0 {
            tx.remove(&meta.local, member_info_key(e).into_bytes());
        }
    }
    Ok(dropped)
}

/// A gated (acknowledged) row the settled floor of a claim without a tail
/// dropped: its client was told it is committed and no lease names it any
/// more, so this was the last copy. Counted as an abandoned hold by the
/// caller.
fn warn_gated_row_lost(epoch: u64, row: &MemberTx) {
    tracing::warn!(
        epoch,
        first = row.tx.first,
        last = row.tx.last,
        class = ?row.class,
        rid = ?row.rid,
        "an acknowledged member copy row was dropped by a claim without a tail \
         (no lease names its epoch's tail any more)"
    );
}

/// Take over what the log told `side` of every epoch's tail (module doc's
/// `member_shipped`/`member_reship`/`member_through`/`member_settled_below`,
/// each raised, never lowered, and `member_named` and `member_reshipped`,
/// written once): a namespace rebuilt from `side` is a replica that applied
/// that log.
pub(crate) fn adopt_log_tail_facts_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    side_snap: &impl Readable,
    side: &Meta,
) -> Result<(), MetaError> {
    let mut facts: Vec<(String, u64)> = Vec::new();
    for prefix in [
        "member_shipped:",
        "member_reship:",
        "member_through:",
        "member_settled_below",
    ] {
        for guard in side_snap.prefix(&side.local, prefix.as_bytes()) {
            let (k, v) = guard.into_inner()?;
            let k = fact_text(&k)?;
            let v = fact_number(&k, &v)?;
            facts.push((k, v));
        }
    }
    for (k, v) in facts {
        kv_raise(tx, meta, &k, v)?;
    }
    // The re-ships the log carried, by identity: written once, a different
    // fingerprint of the same identity poisons it, as `note_reship_tx`.
    let mut prints: Vec<(String, String)> = Vec::new();
    for guard in side_snap.prefix(&side.local, b"member_named:") {
        let (k, _) = guard.into_inner()?;
        let k = fact_text(&k)?;
        if kv_get_tx(&*tx, &meta.local, &k)?.is_none() {
            kv_set_tx(tx, &meta.local, &k, "1");
        }
    }
    let mut extents: Vec<(String, u64)> = Vec::new();
    for guard in side_snap.prefix(&side.local, b"member_extent:") {
        let (k, v) = guard.into_inner()?;
        let k = fact_text(&k)?;
        let v = fact_number(&k, &v)?;
        extents.push((k, v));
    }
    for (k, v) in extents {
        kv_raise(tx, meta, &k, v)?;
    }
    let mut ahead = Vec::new();
    for guard in side_snap.prefix(&side.local, b"member_ahead:") {
        let (k, v) = guard.into_inner()?;
        let epoch = fact_text(&k)?
            .split(':')
            .nth(1)
            .and_then(|e| e.parse().ok())
            .ok_or_else(|| MetaError::Invalid("the epoch of a range of rows in the log".into()))?;
        ahead.push((epoch, numbers_of(&k, &v)?));
    }
    for (epoch, range) in ahead {
        note_ahead_range_tx(tx, meta, epoch, range)?;
    }
    for guard in side_snap.prefix(&side.local, b"member_ahead_row:") {
        let (k, v) = guard.into_inner()?;
        tx.insert(&meta.local, k, v);
    }
    for guard in side_snap.prefix(&side.local, b"member_reshipped:") {
        let (k, v) = guard.into_inner()?;
        prints.push((fact_text(&k)?, fact_text(&v)?));
    }
    for (k, v) in prints {
        match kv_get_tx(&*tx, &meta.local, &k)? {
            None => kv_set_tx(tx, &meta.local, &k, &v),
            Some(kept) if kept == v || kept == RESHIP_CONFLICT => {}
            Some(_) => kv_set_tx(tx, &meta.local, &k, RESHIP_CONFLICT),
        }
    }
    Ok(())
}

/// One transaction of a member copy: the journal transaction as the group
/// held it, and what an abandon needs to queue it as the lone branch would.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MemberTx {
    pub tx: BackupTx,
    /// What the row's answer waited for. A transaction that came from a
    /// backup's tail was held by the whole group: `RootGroup`.
    pub class: RowCommit,
    pub rid: Option<Rid>,
    pub op: Option<MutateOp>,
    pub lock_tag: LockTag,
}

impl MemberTx {
    /// A transaction a backup held (the group held it): `RootGroup`.
    pub fn from_backup(tx: BackupTx) -> MemberTx {
        MemberTx {
            tx,
            class: RowCommit::ROOT_GROUP,
            rid: None,
            op: None,
            lock_tag: LockTag::NONE,
        }
    }
}

/// What a member copy records besides its rows: the configuration version
/// the answer was given for and the last journal seq of the copy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemberCopyInfo {
    pub config_version: u64,
    pub through: u64,
}

/// The identity of a re-shipped transaction: the `(epoch, jseq)` of its
/// first record if that is a `TailOf` (plan 43 C1-4).
pub fn tail_identity(records: &[LogRecord]) -> Option<(u64, u64)> {
    match records.first() {
        Some(LogRecord::TailOf { epoch, jseq, .. }) => Some((*epoch, *jseq)),
        _ => None,
    }
}

/// What a segment (or a shipped run of this node's own rows) tells the member
/// copies.
pub(crate) struct Facts<'a> {
    /// The epoch of the tenure that shipped it.
    pub epoch: u64,
    /// Its `through` (the journal position it brings its tenure to).
    pub through: u64,
    /// The journal seqs of the rows it carries, if it names them.
    pub rows: &'a [u64],
    /// Its records.
    pub records: &'a [LogRecord],
    /// The first segment of a newer epoch than this replica had applied:
    /// the epoch's marker, or its first data segment when it needs none.
    pub first_of_epoch: bool,
    /// The segment of this node's own tenure, matched against its journal
    /// (`ack_rows_tx`): only coverage applies.
    pub own: bool,
}

/// What [`member_rules_tx`] did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MemberOutcome {
    /// Rows with records retired by coverage (a hole is not counted).
    pub retired: usize,
    /// Rows dropped as never committed (past a `TailFollowsThrough`'s
    /// `through`, or unacknowledged at a newer epoch's marker), and holes
    /// that left once no row with records stayed above them.
    pub dropped: usize,
    /// Rows an abandon queued for replay.
    pub abandoned: usize,
}

impl std::ops::AddAssign for MemberOutcome {
    fn add_assign(&mut self, other: Self) {
        self.retired += other.retired;
        self.dropped += other.dropped;
        self.abandoned += other.abandoned;
    }
}

impl Meta {
    /// Whether this node holds any member copy (one atomic read: the segment
    /// path asks it on every segment).
    pub(crate) fn has_member_copies(&self) -> bool {
        self.any_member_copy
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(crate) fn note_member_copies(&self, any: bool) {
        self.any_member_copy
            .store(any, std::sync::atomic::Ordering::Relaxed);
    }

    /// Recompute the flag from the store (open, after a drop). No transaction of the
    /// caller's may be open.
    pub(crate) fn refresh_member_copy_flag(&self) -> Result<(), MetaError> {
        if !self.member_copy_epochs()?.is_empty() {
            self.note_member_copies(true);
            return Ok(());
        }
        super::read_faults::check("member copy flag")?;
        // A put raises the flag in its transaction. So it is lowered only where none is
        // open: under the write lock, on what is there then.
        let tx = self.db.write_tx();
        self.note_member_copies(!epochs_in(&tx, self)?.is_empty());
        Ok(())
    }

    /// Plan 43 C1-3: this node's copy of epoch `epoch`'s transactions, as a
    /// member of that epoch's group that was sealed by a claimant's
    /// `SealTail` (a holder: its own journal rows). Persisted and synced
    /// before the caller answers: the answer is what a claimant's claim rests
    /// on, and the copy is what a later claimant of the same lease is told
    /// when this node is asked again. Idempotent: a second put of the same
    /// epoch adds the rows it brings (a row already held keeps its class).
    pub fn member_copy_put(
        &self,
        epoch: u64,
        config_version: u64,
        txs: &[BackupTx],
    ) -> Result<(), MetaError> {
        let rows: Vec<MemberTx> = txs.iter().cloned().map(MemberTx::from_backup).collect();
        self.member_copy_put_rows(epoch, config_version, &rows)
    }

    /// [`Self::member_copy_put`] for rows that carry their class.
    pub fn member_copy_put_rows(
        &self,
        epoch: u64,
        config_version: u64,
        rows: &[MemberTx],
    ) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        let mut holed = Vec::new();
        for row in rows {
            put_row_inner_tx(&mut tx, self, epoch, row, Some(&mut holed))?;
        }
        sweep_settled_holes_tx(&mut tx, self, epoch, &holed)?;
        set_info_tx(&mut tx, epoch, self, Some(config_version), 0)?;
        tx.commit()?;
        self.note_member_copies(true);
        self.sync()
    }

    /// The unshipped journal rows from journal seq `from`, as member rows
    /// (class, rid and op included).
    pub fn journal_member_rows_from(&self, from: u64) -> Result<Vec<MemberTx>, MetaError> {
        let txs = self.journal_txs_from(from, usize::MAX)?;
        let r = self.db.read_tx();
        let mut out = Vec::with_capacity(txs.len());
        for t in txs {
            let row = super::local::get_journal_tx(&r, self, t.first)?;
            out.push(match row {
                Some(row) => MemberTx {
                    class: row.class,
                    rid: row.rid,
                    op: row.op,
                    lock_tag: row.lock_tag,
                    tx: t,
                },
                None => MemberTx {
                    tx: t,
                    class: RowCommit::LONE,
                    rid: None,
                    op: None,
                    lock_tag: LockTag::NONE,
                },
            });
        }
        Ok(out)
    }

    /// The member copy of `epoch`: its info and rows, oldest first.
    pub fn member_copy_rows(
        &self,
        epoch: u64,
    ) -> Result<Option<(MemberCopyInfo, Vec<MemberTx>)>, MetaError> {
        #[cfg(any(test, feature = "test-util"))]
        super::backup::injected_read_fault()?;
        let r = self.db.read_tx();
        let Some(info) = info_in(&r, self, epoch)? else {
            return Ok(None);
        };
        Ok(Some((info, rows_in(&r, self, epoch)?)))
    }

    /// [`Self::member_copy_rows`] as the transactions a claimant is served.
    pub fn member_copy(
        &self,
        epoch: u64,
    ) -> Result<Option<(MemberCopyInfo, Vec<BackupTx>)>, MetaError> {
        Ok(self
            .member_copy_rows(epoch)?
            .map(|(i, rows)| (i, rows.into_iter().map(|m| m.tx).collect())))
    }

    /// Every epoch this node holds a member copy of.
    pub fn member_copy_epochs(&self) -> Result<Vec<u64>, MetaError> {
        super::read_faults::check("member_copy_epochs")?;
        let r = self.db.read_tx();
        epochs_in(&r, self)
    }

    /// How many rows the member copies hold in all.
    pub fn member_copy_rows_total(&self) -> Result<usize, MetaError> {
        let r = self.db.read_tx();
        let mut n = 0;
        for e in epochs_in(&r, self)? {
            n += rows_in(&r, self, e)?.len();
        }
        Ok(n)
    }

    /// Whether a member copy carries a transaction of `rid` (its rid, or its
    /// `Completed` record): the row is held, not lost, and a refusal of it
    /// that is no longer in the journal is not rolled back (the simulation's
    /// oracle asks).
    pub fn member_copy_carries(&self, rid: Rid) -> Result<bool, MetaError> {
        if !self.has_member_copies() {
            return Ok(false);
        }
        let r = self.db.read_tx();
        for e in epochs_in(&r, self)? {
            for row in rows_in(&r, self, e)? {
                if row.rid == Some(rid)
                    || row.tx.records.iter().any(|rec| {
                        matches!(rec, LogRecord::Completed { rid: c } | LogRecord::Refused { rid: c, .. } if c == &rid)
                    })
                {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Whether a member copy carries `rid`'s `Completed` record: a copy of
    /// its run (a refusal is none; the simulation's oracle asks).
    pub fn member_copy_completes(&self, rid: Rid) -> Result<bool, MetaError> {
        if !self.has_member_copies() {
            return Ok(false);
        }
        let r = self.db.read_tx();
        for e in epochs_in(&r, self)? {
            for row in rows_in(&r, self, e)? {
                if row
                    .tx
                    .records
                    .iter()
                    .any(|rec| matches!(rec, LogRecord::Completed { rid: c } if c == &rid))
                {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Whether a pending acknowledged row (a read hold, ADR-57) touches any
    /// of `keys`. A deposed holder's committed rows that a later epoch's
    /// segment strands are rolled back into its member copy, not queued for
    /// replay: the successor re-ships them, and until the log carries them
    /// the namespace lacks them while later rows that depend on them may
    /// stay (a delegate's row this root appended after them); a rebuild
    /// from the log and a takeover gate do the same. A read of their keys
    /// is not answered from this state: it waits for the row's return
    /// ([`Meta::session_wait`]'s hold phase) and is refused after
    /// [`Meta::read_hold_span`] (`long-delegated-late-answers` seed 5839: a
    /// marker visible without its data on the deposed root;
    /// `sticky-root-designee-inbox` seed 745: a node read its own
    /// acknowledged rename's target absent).
    ///
    /// Answered from the in-memory index of the persisted set. One atomic
    /// load when nothing is held.
    pub fn member_copy_touches(&self, keys: &[crate::ReadKey]) -> bool {
        if !self.any_held() {
            return false;
        }
        // The candidates are copied out under `held_copies`, so that no
        // store snapshot is opened while it is locked (the writer takes it
        // after the store's own lock).
        let cands: Vec<HoldRef> = {
            let held = self.held_copies.lock().unwrap();
            held.iter()
                .filter(|h| keys.iter().any(|k| h.keys.touches(k)))
                .map(|h| (h.slot, h.first, h.rid))
                .collect()
        };
        if cands.is_empty() {
            return false;
        }
        let back = self.holds_back(&cands);
        cands.iter().any(|c| !back.contains(&(c.0, c.1)))
    }

    /// The oldest of the root's own rows (not a delegate's) that a strand kept
    /// as a member copy and that is not back, ahead of the row of `rid` if that
    /// is one: its place, its rid and the inodes it changed.
    pub(crate) fn root_row_held(&self, rid: Option<Rid>) -> Option<(u64, Option<Rid>, Vec<u64>)> {
        if !self.any_held() {
            return None;
        }
        let mut cands: Vec<HoldRef> = {
            let held = self.held_copies.lock().unwrap();
            held.iter()
                .filter(|h| super::backup::gen_of_deleg_slot(h.slot).is_none())
                .map(|h| (h.slot, h.first, h.rid))
                .collect()
        };
        cands.sort_unstable();
        if let Some(own) = rid.and_then(|rid| cands.iter().position(|c| c.2 == Some(rid))) {
            cands.truncate(own);
        }
        let back = self.holds_back(&cands);
        let (slot, first, rid) = *cands.iter().find(|c| !back.contains(&(c.0, c.1)))?;
        let held = self.held_copies.lock().unwrap();
        let row = held.iter().find(|h| (h.slot, h.first) == (slot, first))?;
        let mut inos = row.keys.inos.to_vec();
        inos.sort_unstable();
        Some((first, rid, inos))
    }

    /// Which of `cands` are back: the row a hold is for is back when its
    /// rid is completed here, by the log (a re-ship under any identity, or
    /// the client's retry run by the successor) or by this node running it
    /// again as the holder. A strand takes the `completed` row of an
    /// unshipped transaction out with it, so a row that is there after the
    /// strand is the log's or a new execution's
    /// (`locks-unlinked-delegated-dcrash-pause` seeds 651, 1687: the
    /// re-elected holder ran the retry itself and kept the old copy). The
    /// holds found back are reaped ([`Self::reap_completed_holds`]).
    ///
    /// A hold whose transaction has not committed (it is in `staged_holds`
    /// until its thread's flush) is never back: the strand that indexed it
    /// also removes the rid's `completed` row, but the snapshot read here
    /// still has the old one (review MUST-1). The staged set is read before
    /// the snapshot is opened, and a hold is staged before it is indexed
    /// (`hold_row_tx`), so a candidate that is not staged was committed
    /// before the snapshot.
    fn holds_back(&self, cands: &[HoldRef]) -> Vec<(u64, u64)> {
        if cands.iter().all(|c| c.2.is_none()) {
            return Vec::new();
        }
        let staged: Vec<(u64, u64)> = self
            .staged_holds
            .lock()
            .unwrap()
            .iter()
            .map(|(_, s, f)| (*s, *f))
            .collect();
        let snap = self.db.read_tx();
        let back: Vec<(u64, u64)> = cands
            .iter()
            .filter(|(slot, first, rid)| {
                !staged.contains(&(*slot, *first))
                    && rid.is_some_and(|rid| {
                        matches!(snap.get(&self.completed, rid.to_key()), Ok(Some(_)))
                    })
            })
            .map(|c| (c.0, c.1))
            .collect();
        if !back.is_empty() {
            self.reap_needed
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }
        back
    }

    /// Take the holds of rows that are back out of the persisted set and the
    /// index (the lazy check of [`Self::member_copy_touches`] found them).
    /// Each is checked again inside the write transaction: a strand that
    /// committed while this waited for the writer may have held the row anew
    /// (the `completed` row it removed is gone, or the hold key is another
    /// execution's), and that hold stays.
    pub(crate) fn reap_completed_holds(&self) {
        use std::sync::atomic::Ordering::Relaxed;
        if !self.reap_needed.swap(false, Relaxed) {
            return;
        }
        let cands: Vec<HoldRef> = self
            .held_copies
            .lock()
            .unwrap()
            .iter()
            .map(|h| (h.slot, h.first, h.rid))
            .collect();
        let back = self.holds_back(&cands);
        self.reap_needed.store(false, Relaxed);
        if back.is_empty() {
            return;
        }
        #[cfg(any(test, feature = "test-util"))]
        if let Some(hook) = self.reap_hook.get() {
            hook();
        }
        let mut tx = self.db.write_tx();
        let mut reaped: Vec<(u64, u64)> = Vec::new();
        for (slot, first) in &back {
            let Some(rid) = cands
                .iter()
                .find(|c| (c.0, c.1) == (*slot, *first))
                .and_then(|c| c.2)
            else {
                continue;
            };
            let key = read_hold_key(*slot, *first);
            let same_hold = matches!(
                tx.get(&self.local, &key),
                Ok(Some(v)) if crate::KeySet::decode(&v).is_ok_and(|(_, r)| r == Some(rid))
            );
            let completed = matches!(tx.get(&self.completed, rid.to_key()), Ok(Some(_)));
            if same_hold && completed {
                tx.remove(&self.local, key);
                reaped.push((*slot, *first));
            }
        }
        if reaped.is_empty() {
            return;
        }
        if tx.commit().is_err() {
            return;
        }
        let mut held = self.held_copies.lock().unwrap();
        held.retain(|h| !reaped.contains(&(h.slot, h.first)));
        self.any_held_copy.store(!held.is_empty(), Relaxed);
        drop(held);
        self.session.wake();
    }

    /// [`Self::member_copy_touches`] as the admission a read gets
    /// (`Held`: it must not be answered yet).
    pub fn read_admission(&self, keys: &[crate::ReadKey]) -> Admission {
        if self.member_copy_touches(keys) {
            Admission::Held
        } else {
            Admission::Ready
        }
    }

    /// The clock the hold's age is read on, ms: [`Self::wait_clock_ms`].
    pub fn held_copy_now_ms(&self) -> i64 {
        self.wait_clock_ms()
    }

    /// The node's wait clock in ms: the lock table's (the daemon's monotonic
    /// protocol clock, the simulation's virtual one there), or a monotonic
    /// host clock where none is set (unit tests). Every duration a store
    /// reports into the core's statistics reads this clock, never the host's
    /// directly, so a simulated run's numbers do not depend on machine load.
    pub fn wait_clock_ms(&self) -> i64 {
        static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
        match self.locks().clock_now() {
            Some(now) => now.wait.0,
            None => START
                .get_or_init(std::time::Instant::now)
                .elapsed()
                .as_millis() as i64,
        }
    }

    /// How long a read of a held key waits for the row's return before it
    /// is refused (`EIO`): the derived `read_hold_span` (ADR-48), set by the
    /// daemon.
    pub fn read_hold_span(&self) -> std::time::Duration {
        std::time::Duration::from_millis(
            self.read_hold_span_ms
                .load(std::sync::atomic::Ordering::Relaxed),
        )
    }

    /// How long a strict read's session wait may last before it ends `EIO`
    /// (Q-STRICT-READ-EIO): the derived `read_span`, set by the daemon. Zero
    /// (unset): the session wait's own budget.
    pub fn strict_wait_span(&self) -> std::time::Duration {
        std::time::Duration::from_millis(
            self.strict_wait_span_ms
                .load(std::sync::atomic::Ordering::Relaxed),
        )
    }

    pub fn set_strict_wait_span(&self, span: std::time::Duration) {
        self.strict_wait_span_ms.store(
            u64::try_from(span.as_millis()).unwrap_or(u64::MAX),
            std::sync::atomic::Ordering::Relaxed,
        );
    }

    pub fn set_read_hold_span(&self, span: std::time::Duration) {
        self.read_hold_span_ms.store(
            u64::try_from(span.as_millis()).unwrap_or(u64::MAX),
            std::sync::atomic::Ordering::Relaxed,
        );
    }

    /// A read of held `keys` waited `waited` and was refused. Counted
    /// (`status.ack.read_holds_refused`), and warned of at most once per
    /// [`READ_HOLD_WARN_EVERY_MS`] with the oldest hold.
    pub(crate) fn note_read_hold_refused(&self, waited: std::time::Duration) {
        use std::sync::atomic::Ordering::Relaxed;
        self.read_holds_refused.fetch_add(1, Relaxed);
        let now_ms = self.held_copy_now_ms();
        let last = self.held_copy_last_warn_ms.load(Relaxed);
        if last != i64::MIN && now_ms.saturating_sub(last) < READ_HOLD_WARN_EVERY_MS {
            return;
        }
        self.held_copy_last_warn_ms.store(now_ms, Relaxed);
        let oldest = self
            .held_copies
            .lock()
            .unwrap()
            .iter()
            .min_by_key(|h| h.since_ms)
            .map(|h| (h.slot, h.first, now_ms.saturating_sub(h.since_ms)));
        tracing::warn!(
            waited_ms = u64::try_from(waited.as_millis()).unwrap_or(u64::MAX),
            refused = self.read_holds_refused.load(Relaxed),
            oldest_slot = oldest.map(|o| o.0),
            oldest_first = oldest.map(|o| o.1),
            oldest_age_ms = oldest.map(|o| o.2),
            "a read of a key an acknowledged row this node rolled back touches was refused \
             (EIO): no successor re-shipped the row within the read hold span"
        );
    }

    /// The read holds now (ADR-57): how many, the age of the oldest in ms,
    /// reads refused and holds an operator's abandon released, since the
    /// start.
    pub fn read_hold_stats(&self) -> ReadHoldStats {
        use std::sync::atomic::Ordering::Relaxed;
        let now_ms = self.held_copy_now_ms();
        let held = self.held_copies.lock().unwrap();
        ReadHoldStats {
            holds: held.len() as u64,
            oldest_ms: held
                .iter()
                .map(|h| u64::try_from(now_ms.saturating_sub(h.since_ms)).unwrap_or(0))
                .max()
                .unwrap_or(0),
            refused: self.read_holds_refused.load(Relaxed),
            abandoned: self.read_holds_abandoned.load(Relaxed),
        }
    }

    /// Hold the keys of the row `(slot, first)` the caller's transaction
    /// takes out of the served state: the hold is written in that
    /// transaction (atomic with the rollback) and indexed in memory. Indexed
    /// before the commit, so that no reader meets the rolled-back namespace
    /// without it; a hold whose transaction is then dropped has no key behind
    /// it, and [`Self::flush_held_releases`] (this thread's next flush) or
    /// [`Self::reconcile_read_holds`] takes it out of the index again.
    ///
    /// A row of a generation that ended (`deleg_void_cut`, in the
    /// transaction or before it) is not held: the log has the row, or it
    /// never will, and nothing would release the hold (the generation's end
    /// already ran).
    pub(crate) fn hold_row_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        slot: u64,
        first: u64,
        keys: crate::KeySet,
        rid: Option<Rid>,
    ) -> Result<(), MetaError> {
        // A row that changes no name and no inode (an epoch marker) has
        // nothing for a read to miss.
        if keys.dentries.is_empty() && keys.inos.is_empty() {
            return Ok(());
        }
        if let Some(gen) = super::backup::gen_of_deleg_slot(slot) {
            if kv_get_tx(&*tx, &self.local, &super::local::deleg_void_cut_key(gen))?.is_some() {
                return Ok(());
            }
            // The release by the generation's log index
            // ([`super::local::bump_log_idx_tx`]) is exact only while the
            // index is below every row held: the strand that holds `first`
            // took the index back below it in this transaction.
            debug_assert!(
                kv_get_tx(&*tx, &self.local, &super::local::deleg_log_idx_key(gen))?
                    .and_then(|v| v.parse::<u64>().ok())
                    .unwrap_or(0)
                    < first,
                "a delegate row is held while the generation's log index reaches it"
            );
        }
        tx.insert(&self.local, read_hold_key(slot, first), keys.encode(rid)?);
        // Staged before it is indexed: a reader that meets the index entry
        // finds the stage too (`holds_back`).
        self.staged_holds
            .lock()
            .unwrap()
            .push((std::thread::current().id(), slot, first));
        let mut held = self.held_copies.lock().unwrap();
        held.retain(|h| (h.slot, h.first) != (slot, first));
        let since_ms = self.held_copy_now_ms();
        held.push(HeldCopy {
            slot,
            first,
            keys,
            rid,
            since_ms,
        });
        self.any_held_copy
            .store(true, std::sync::atomic::Ordering::Relaxed);
        self.hold_epoch
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        drop(held);
        Ok(())
    }

    /// The hold epoch: a counter bumped whenever a hold is indexed. A read
    /// takes it before its session wait and asks [`Self::hold_raced`] after
    /// it read.
    pub fn hold_epoch(&self) -> u64 {
        self.hold_epoch.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Whether a hold touching `keys` was indexed since `epoch` (taken with
    /// [`Self::hold_epoch`] before the read's session wait): the read passed
    /// the wait before the hold and may have read the rolled-back namespace.
    /// It waits again and reads again (ADR-57, R is absolute).
    pub fn hold_raced(&self, epoch: u64, keys: &[crate::ReadKey]) -> bool {
        self.hold_epoch() != epoch && self.member_copy_touches(keys)
    }

    /// Take every in-memory hold whose key is not in the committed set out of
    /// the index (a transaction that indexed its hold was dropped and no
    /// flush followed). Under the writer lock, so that no transaction is in
    /// flight whose holds are not committed yet. Returns whether any went.
    /// When the committed set cannot be read every hold stays: a read waits
    /// longer, or is refused, and is not served without an acknowledged row.
    pub fn reconcile_read_holds(&self) -> bool {
        if !self.any_held() {
            return false;
        }
        let tx = self.db.write_tx();
        self.staged_holds.lock().unwrap().clear();
        let present = super::read_faults::check("read holds").and_then(|()| {
            tx.prefix(&self.local, b"read_hold:")
                .map(|g| Ok(g.into_inner()?.0))
                .collect::<Result<Vec<_>, MetaError>>()
        });
        let present: std::collections::HashSet<(u64, u64)> = match present {
            Ok(keys) => keys.iter().filter_map(|k| parse_read_hold_key(k)).collect(),
            Err(error) => {
                tracing::warn!(%error, "the committed read holds could not be read: every hold stays");
                return false;
            }
        };
        drop(tx);
        let mut held = self.held_copies.lock().unwrap();
        let before = held.len();
        held.retain(|h| present.contains(&(h.slot, h.first)));
        let gone = held.len() != before;
        self.any_held_copy
            .store(!held.is_empty(), std::sync::atomic::Ordering::Relaxed);
        drop(held);
        if gone {
            self.session.wake();
        }
        gone
    }

    /// A hole over `span` in `epoch`'s copy, whatever lies there: a copy as it could
    /// be stored before a hole took free seqs only.
    #[cfg(any(test, feature = "test-util"))]
    pub fn test_put_hole_over(&self, epoch: u64, span: (u64, u64)) -> Result<(), MetaError> {
        let hole = MemberTx::from_backup(BackupTx {
            first: span.0,
            last: span.1,
            records: Vec::new(),
            origin: (0, 0),
        });
        let mut tx = self.db.write_tx();
        put_part_tx(&mut tx, self, epoch, &hole, span)?;
        tx.commit()?;
        Ok(())
    }

    /// Tests only: index a hold of `(slot, first)` on the dentry `name` of the
    /// root in a transaction that is then dropped (a pass that failed after
    /// its strand).
    #[cfg(any(test, feature = "test-util"))]
    pub fn test_index_hold_in_dropped_tx(
        &self,
        slot: u64,
        first: u64,
        name: &str,
    ) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        self.hold_row_tx(
            &mut tx,
            slot,
            first,
            crate::KeySet {
                dentries: vec![(constellation_fs_core::types::ROOT_INO, name.into())],
                inos: Vec::new(),
            },
            None,
        )?;
        drop(tx);
        Ok(())
    }

    /// Tests only: what a strand does to a held row, with its transaction
    /// open while `during` runs: index a hold of `(slot, first)` on the
    /// dentry `name` of the root for `rid`, and remove `completed[rid]` (the
    /// strand takes the row of an unshipped transaction out with it); then
    /// commit and flush. `completed[rid]` is set before, as the row's first
    /// execution left it.
    #[cfg(any(test, feature = "test-util"))]
    pub fn test_strand_hold_while(
        &self,
        slot: u64,
        first: u64,
        name: &str,
        rid: Rid,
        during: impl FnOnce(),
    ) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        self.completed.put(&mut tx, rid, vec![0u8]);
        tx.commit()?;
        let mut tx = self.db.write_tx();
        self.completed.drop_row(&mut tx, rid);
        self.hold_row_tx(
            &mut tx,
            slot,
            first,
            crate::KeySet {
                dentries: vec![(constellation_fs_core::types::ROOT_INO, name.into())],
                inos: Vec::new(),
            },
            Some(rid),
        )?;
        during();
        tx.commit()?;
        self.flush_held_releases();
        Ok(())
    }

    /// Tests only: a committed hold of `(slot, first)` on the inode `ino`
    /// (a strand's, with no row behind it).
    #[cfg(any(test, feature = "test-util"))]
    pub fn test_hold_ino_committed(
        &self,
        slot: u64,
        first: u64,
        ino: u64,
    ) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        self.hold_row_tx(
            &mut tx,
            slot,
            first,
            crate::KeySet {
                dentries: Vec::new(),
                inos: vec![ino],
            },
            None,
        )?;
        tx.commit()?;
        self.flush_held_releases();
        Ok(())
    }

    /// Tests only: see [`Meta::reap_hook`] field.
    #[cfg(any(test, feature = "test-util"))]
    pub fn set_reap_hook(&self, hook: Box<dyn Fn() + Send + Sync>) {
        let _ = self.reap_hook.set(hook);
    }

    /// Tests only: the lazy reap of holds whose row is back.
    #[cfg(any(test, feature = "test-util"))]
    pub fn reap_completed_holds_for_tests(&self) {
        self.reap_completed_holds();
    }

    /// [`Self::test_index_hold_in_dropped_tx`] on the inode `ino`.
    #[cfg(any(test, feature = "test-util"))]
    pub fn test_index_ino_hold_in_dropped_tx(
        &self,
        slot: u64,
        first: u64,
        ino: u64,
    ) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        self.hold_row_tx(
            &mut tx,
            slot,
            first,
            crate::KeySet {
                dentries: Vec::new(),
                inos: vec![ino],
            },
            None,
        )?;
        drop(tx);
        Ok(())
    }

    /// Tests only: note the age of every hold at its release in `sink`
    /// (strand to release, ms on the node's wait clock).
    #[cfg(any(test, feature = "test-util"))]
    pub fn set_hold_lifetime_sink(&self, sink: std::sync::Arc<std::sync::Mutex<Vec<u64>>>) {
        *self.hold_lifetime_sink.lock().unwrap() = Some(sink);
    }

    /// Tests only: this thread's flush after a commit.
    #[cfg(any(test, feature = "test-util"))]
    pub fn flush_held_releases_for_tests(&self) {
        self.flush_held_releases();
    }

    /// Load the persisted holds into the in-memory index, as of now: the open does, and
    /// a start again once the node's clock is set. A test models a process restart over
    /// the same store with it.
    pub fn reload_read_holds(&self) -> Result<(), MetaError> {
        self.load_read_holds()
    }

    /// Load the persisted holds into the in-memory index (open).
    pub(crate) fn load_read_holds(&self) -> Result<(), MetaError> {
        let r = self.db.read_tx();
        let since_ms = self.held_copy_now_ms();
        let mut held = Vec::new();
        let mut ended: Vec<Vec<u8>> = Vec::new();
        for guard in r.prefix(&self.local, b"read_hold:") {
            let (k, v) = guard.into_inner()?;
            let Some((slot, first)) = parse_read_hold_key(&k) else {
                return Err(MetaError::Invalid("read_hold key".into()));
            };
            // A generation that ended while the hold stayed (a crash between
            // the end and the release, before they shared a transaction)
            // has nothing to release it: the hold goes (and its key, below).
            if super::backup::gen_of_deleg_slot(slot).is_some_and(|gen| {
                matches!(
                    kv_get_tx(&r, &self.local, &super::local::deleg_void_cut_key(gen)),
                    Ok(Some(_))
                )
            }) {
                ended.push(k.to_vec());
                continue;
            }
            let (keys, rid) = crate::KeySet::decode(&v)?;
            held.push(HeldCopy {
                slot,
                first,
                keys,
                rid,
                since_ms,
            });
        }
        drop(r);
        if !ended.is_empty() {
            let mut tx = self.db.write_tx();
            for k in ended {
                tx.remove(&self.local, k);
            }
            tx.commit()?;
        }
        self.any_held_copy
            .store(!held.is_empty(), std::sync::atomic::Ordering::Relaxed);
        *self.held_copies.lock().unwrap() = held;
        Ok(())
    }

    /// The `(slot, first)` of every acknowledged row this node holds reads of
    /// (ADR-57): empty at quiescence.
    pub fn read_holds(&self) -> Vec<(u64, u64)> {
        let cands: Vec<HoldRef> = self
            .held_copies
            .lock()
            .unwrap()
            .iter()
            .map(|h| (h.slot, h.first, h.rid))
            .collect();
        let back = self.holds_back(&cands);
        cands
            .iter()
            .filter(|c| !back.contains(&(c.0, c.1)))
            .map(|c| (c.0, c.1))
            .collect()
    }

    pub(crate) fn any_held(&self) -> bool {
        self.any_held_copy
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The row `(slot, first)` leaves the served-state gap in the caller's
    /// transaction (the log carries it, its holder rolled it back, the
    /// group was abandoned): its hold key goes with the transaction, and the
    /// in-memory hold once that committed ([`Self::flush_held_releases`]),
    /// not now: released inside the transaction, a reader polling before the
    /// commit would be let go and read the pre-commit namespace (the marker
    /// without its data).
    pub(crate) fn release_row_tx(&self, tx: &mut SingleWriterWriteTx, slot: u64, first: u64) {
        if !self.any_held() {
            return;
        }
        tx.remove(&self.local, read_hold_key(slot, first));
        self.stage_release(StagedRelease::Row(slot, first));
    }

    /// The holds of `slot` with `first <= through` leave in the caller's
    /// transaction (the generation's log index reached `through`).
    pub(crate) fn release_through_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        slot: u64,
        through: u64,
    ) -> Result<(), MetaError> {
        if !self.any_held() {
            return Ok(());
        }
        self.release_range_tx(tx, slot, through)?;
        self.stage_release(StagedRelease::Through(slot, through));
        Ok(())
    }

    /// The takeover gate re-journaled the transactions `idents` name (their
    /// identity as [`tail_identity`] gives it): the holds of member copy
    /// rows with one of those identities go, in the caller's transaction
    /// (the strand that set them is in it). A delegate's row goes with the
    /// generation's log index ([`super::local::bump_log_idx_tx`]).
    pub(crate) fn release_reshipped_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        idents: &std::collections::HashSet<(u64, u64)>,
    ) -> Result<(), MetaError> {
        if !self.any_held() || idents.is_empty() {
            return Ok(());
        }
        let member: Vec<(u64, u64)> = self
            .held_copies
            .lock()
            .unwrap()
            .iter()
            .filter(|h| (MEMBER_COPY_BASE..super::backup::deleg_epoch(0)).contains(&h.slot))
            .map(|h| (h.slot, h.first))
            .collect();
        for (slot, first) in member {
            let Some(v) = tx.get(&self.backup_tail, tail_key(slot, first))? else {
                continue;
            };
            let row: MemberTx = postcard::from_bytes(&v)?;
            let ident = tail_identity(&row.tx.records).unwrap_or((slot - MEMBER_COPY_BASE, first));
            if idents.contains(&ident) {
                self.release_row_tx(tx, slot, first);
            }
        }
        Ok(())
    }

    /// The generation `gen` ended in the caller's transaction (its
    /// `DelegateNodeEnded` applied, or an orphan end at a gate or a marker):
    /// the rows of it this node held are final, whatever the log carries.
    pub(crate) fn release_ended_gen_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        gen: u64,
    ) -> Result<(), MetaError> {
        self.release_slot_tx(tx, super::backup::deleg_epoch(gen))
    }

    /// [`Self::release_row_tx`] for a row an operator's abandon gave up: the
    /// row is lost by decision, counted (`status.ack.read_holds_abandoned`).
    pub(crate) fn release_abandoned_row_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        slot: u64,
        first: u64,
    ) {
        if self
            .held_copies
            .lock()
            .unwrap()
            .iter()
            .any(|h| (h.slot, h.first) == (slot, first))
        {
            self.read_holds_abandoned
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        self.release_row_tx(tx, slot, first);
    }

    /// Every hold of `slot` leaves in the caller's transaction.
    pub(crate) fn release_slot_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        slot: u64,
    ) -> Result<(), MetaError> {
        if !self.any_held() {
            return Ok(());
        }
        self.release_range_tx(tx, slot, u64::MAX)?;
        self.stage_release(StagedRelease::Slot(slot));
        Ok(())
    }

    fn release_range_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        slot: u64,
        through: u64,
    ) -> Result<(), MetaError> {
        let keys: Vec<Vec<u8>> = tx
            .range(
                &self.local,
                read_hold_key(slot, 0)..=read_hold_key(slot, through),
            )
            .map(|g| g.into_inner().map(|(k, _)| k.to_vec()))
            .collect::<Result<_, _>>()?;
        for k in keys {
            tx.remove(&self.local, k);
        }
        Ok(())
    }

    fn stage_release(&self, r: StagedRelease) {
        let me = std::thread::current().id();
        self.staged_releases.lock().unwrap().push((me, r));
    }

    /// Apply this thread's staged releases after its transaction committed.
    /// Each is checked against the committed hold key: a hold whose key is
    /// still there stays (the transaction aborted, or the row was held
    /// again), so an abort releases nothing, and a stale staging left by a
    /// failed pass is harmless.
    pub(crate) fn flush_held_releases(&self) {
        let me = std::thread::current().id();
        let mine: Vec<StagedRelease> = {
            let mut all = self.staged_releases.lock().unwrap();
            let (mine, others): (Vec<_>, Vec<_>) = std::mem::take(&mut *all)
                .into_iter()
                .partition(|(t, _)| *t == me);
            *all = others;
            mine.into_iter().map(|(_, r)| r).collect()
        };
        let holds: Vec<(u64, u64)> = {
            let mut all = self.staged_holds.lock().unwrap();
            let (mine, others): (Vec<_>, Vec<_>) = std::mem::take(&mut *all)
                .into_iter()
                .partition(|(t, _, _)| *t == me);
            *all = others;
            mine.into_iter().map(|(_, s, f)| (s, f)).collect()
        };
        if mine.is_empty() && holds.is_empty() {
            return;
        }
        let snap = self.db.read_tx();
        let mut held = self.held_copies.lock().unwrap();
        #[cfg(any(test, feature = "test-util"))]
        let now_ms = self.held_copy_now_ms();
        #[cfg(any(test, feature = "test-util"))]
        let mut ended_ms: Vec<u64> = Vec::new();
        // A hold this thread's transaction indexed before its commit whose
        // key is not in the committed set was dropped with the transaction
        // (a read error keeps it).
        if !holds.is_empty() {
            held.retain(|h| {
                !holds.contains(&(h.slot, h.first))
                    || !matches!(
                        snap.get(&self.local, read_hold_key(h.slot, h.first)),
                        Ok(None)
                    )
            });
        }
        held.retain(|h| {
            let named = mine.iter().any(|r| match r {
                StagedRelease::Row(s, f) => (h.slot, h.first) == (*s, *f),
                StagedRelease::Slot(s) => h.slot == *s,
                StagedRelease::Through(s, t) => h.slot == *s && h.first <= *t,
            });
            if !named {
                return true;
            }
            // Gone from the committed set? (A read error keeps the hold.)
            let kept = !matches!(
                snap.get(&self.local, read_hold_key(h.slot, h.first)),
                Ok(None)
            );
            #[cfg(any(test, feature = "test-util"))]
            if !kept {
                ended_ms.push(u64::try_from(now_ms.saturating_sub(h.since_ms)).unwrap_or(0));
            }
            kept
        });
        #[cfg(any(test, feature = "test-util"))]
        if let Some(sink) = self.hold_lifetime_sink.lock().unwrap().as_ref() {
            sink.lock().unwrap().extend(ended_ms);
        }
        self.any_held_copy
            .store(!held.is_empty(), std::sync::atomic::Ordering::Relaxed);
        drop(held);
        // The readers waiting on a hold look again.
        self.session.wake();
        self.reap_completed_holds();
    }

    /// Forget the member copy of `epoch` (its rows are in the log, or the
    /// group was abandoned).
    pub fn member_copy_drop(&self, epoch: u64) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        drop_epoch_tx(&mut tx, self, epoch)?;
        tx.commit()?;
        self.flush_held_releases();
        self.refresh_member_copy_flag()
    }
}

// ---------------------------------------------------------------- reads

fn info_in(
    r: &impl Readable,
    meta: &Meta,
    epoch: u64,
) -> Result<Option<MemberCopyInfo>, MetaError> {
    let Some(s) = kv_get_tx(r, &meta.local, &member_info_key(epoch))? else {
        return Ok(None);
    };
    let mut it = s.split(':').map(|x| x.parse::<u64>());
    let (Some(Ok(config_version)), Some(Ok(through))) = (it.next(), it.next()) else {
        return Ok(None);
    };
    Ok(Some(MemberCopyInfo {
        config_version,
        through,
    }))
}

fn rows_in(r: &impl Readable, meta: &Meta, epoch: u64) -> Result<Vec<MemberTx>, MetaError> {
    let e = member_epoch(epoch);
    let mut out = Vec::new();
    for guard in r.range(&meta.backup_tail, tail_key(e, 0)..=tail_key(e, u64::MAX)) {
        let (_, v) = guard.into_inner()?;
        out.push(crate::record::from_bytes_exact(&v)?);
    }
    Ok(out)
}

fn epochs_in(r: &impl Readable, meta: &Meta) -> Result<Vec<u64>, MetaError> {
    let mut out = Vec::new();
    for guard in r.prefix(&meta.local, "member_copy:".as_bytes()) {
        let (k, _) = guard.into_inner()?;
        if let Some(e) = std::str::from_utf8(&k)
            .ok()
            .and_then(|k| k.strip_prefix("member_copy:"))
            .and_then(|e| e.parse::<u64>().ok())
        {
            out.push(e);
        }
    }
    Ok(out)
}

// --------------------------------------------------------------- writes

fn set_info_tx(
    tx: &mut SingleWriterWriteTx,
    epoch: u64,
    meta: &Meta,
    config_version: Option<u64>,
    through: u64,
) -> Result<(), MetaError> {
    let old = info_in(&*tx, meta, epoch)?;
    let config_version = match (config_version, old) {
        (Some(v), Some(o)) => v.max(o.config_version),
        (Some(v), None) => v,
        (None, Some(o)) => o.config_version,
        (None, None) => 0,
    };
    let through = through.max(old.map_or(0, |o| o.through));
    kv_set_tx(
        tx,
        &meta.local,
        &member_info_key(epoch),
        &format!("{config_version}:{through}"),
    );
    Ok(())
}

/// [`Meta::member_copy_put`] in the caller's transaction (the takeover
/// keeping the tail it re-journaled, [`Meta::reship_at_takeover`]).
pub(crate) fn put_rows_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    epoch: u64,
    config_version: u64,
    txs: &[BackupTx],
) -> Result<(), MetaError> {
    let mut holed = Vec::new();
    for t in txs {
        put_row_inner_tx(
            tx,
            meta,
            epoch,
            &MemberTx::from_backup(t.clone()),
            Some(&mut holed),
        )?;
    }
    sweep_settled_holes_tx(tx, meta, epoch, &holed)?;
    set_info_tx(tx, epoch, meta, Some(config_version), 0)
}

/// After a batch of puts: a record-less hole the batch made from a row the
/// log carries (`holed`), or whose identity the log's highest re-ship passed,
/// with no row with records above it, is dropped (it stands for nothing and
/// pins no row). One with such a row above stays, so the copy is contiguous
/// to it (D6, `backup_acked`'s `through`).
fn sweep_settled_holes_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    epoch: u64,
    holed: &[u64],
) -> Result<(), MetaError> {
    let rows = rows_in(&*tx, meta, epoch)?;
    let live_above = rows
        .iter()
        .filter(|r| !r.tx.records.is_empty())
        .map(|r| r.tx.first)
        .max();
    let max = kv_u64(&*tx, meta, &reship_key(epoch))?;
    for row in rows.iter().filter(|r| r.tx.records.is_empty()) {
        let first = row.tx.first;
        let passed = max.is_some_and(|m| first <= m) || holed.contains(&first);
        if passed && !live_above.is_some_and(|live| live > first) {
            super::aside::drop_hole_tx(tx, meta, tail_key(member_epoch(epoch), first))?;
            meta.release_row_tx(tx, member_epoch(epoch), first);
        }
    }
    Ok(())
}

/// Put one row of `epoch`'s member copy in the caller's transaction (a
/// deposition's strand, a takeover moving the tail it re-journaled). A row
/// held already keeps its class and op: a snapshot taken at a seal and the
/// strand that follows it describe the same transaction. Whether the row
/// was kept (the log does not settle it).
pub(crate) fn put_row_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    epoch: u64,
    row: &MemberTx,
) -> Result<bool, MetaError> {
    put_row_inner_tx(tx, meta, epoch, row, None)
}

/// [`put_row_tx`]; `holed` collects the rows the log carries by identity or
/// outcome that were stored as record-less spans (not kept as rows), for the
/// batch's [`sweep_settled_holes_tx`].
fn put_row_inner_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    epoch: u64,
    row: &MemberTx,
    holed: Option<&mut Vec<u64>>,
) -> Result<bool, MetaError> {
    if log_settled_tx(&*tx, meta, epoch, row)? {
        let why = super::aside::Why::Settled(&Default::default());
        super::aside::judge_tx(tx, meta, epoch, row, why)?;
        tracing::debug!(
            epoch,
            first = row.tx.first,
            last = row.tx.last,
            "a member copy row the log settles already: not kept"
        );
        // A row in the middle of the copy the log carries is a span, not a
        // gap: a row with records stays above it or the sweep drops it.
        let key = tail_key(member_epoch(epoch), row.tx.first);
        if row_carried_tx(&*tx, meta, epoch, row)? && tx.get(&meta.backup_tail, &key)?.is_none() {
            put_hole_tx(tx, meta, epoch, &hole_of(row))?;
            set_info_tx(tx, epoch, meta, None, row.tx.last)?;
            meta.note_member_copies(true);
            if let Some(holed) = holed {
                holed.push(row.tx.first);
            }
        }
        return Ok(false);
    }
    tracing::debug!(
        epoch,
        first = row.tx.first,
        last = row.tx.last,
        class = ?row.class,
        rid = ?row.rid,
        "member copy row kept"
    );
    // What the row that comes says, before a retired one is made a hole.
    let came = &row.tx.records;
    // D2: a retired transaction is stored as a hole (and not held).
    let hole;
    let (row, retired) =
        match meta.holes_for_retired_tx(&*tx, epoch, std::slice::from_ref(&row.tx))? {
            Some(mut holes) => {
                hole = MemberTx {
                    tx: holes.remove(0),
                    class: row.class,
                    rid: None,
                    op: None,
                    lock_tag: LockTag::NONE,
                };
                (&hole, true)
            }
            None => (row, false),
        };
    let key = tail_key(member_epoch(epoch), row.tx.first);
    let incoming = row;
    let keep = match tx.get(&meta.backup_tail, &key)? {
        Some(v) => Some(crate::record::from_bytes_exact::<MemberTx>(&v)?),
        None => None,
    };
    let held_row = keep.as_ref().is_some_and(|old| !old.tx.records.is_empty());
    let row = match keep.clone() {
        // (A row the strand adds to a copy that holds it already carries
        // more than the snapshot did: the class says what its client was
        // told.)
        // (A row with records always replaces a hole, whatever the class: a
        // filler is stored gated, and a non-gated row's records must not
        // lose to it.)
        Some(old) if old.tx.records.is_empty() || row.tx.records.is_empty() => row.clone(),
        Some(old) if old.class.gated() && !row.class.gated() => old,
        _ => row.clone(),
    };
    // The row with records the copy holds at this seq, where it says something
    // else than the one that comes.
    let held = keep.filter(|old| held_row && old.tx.records != *came);
    if row.tx.records.is_empty() {
        // (A hole that fills a copy's gap never replaces a row it holds with records;
        // a retired row's hole does, D2.)
        if retired && held_row {
            // (Another change under the number is not the one the `DropHeld`
            // gave up.)
            if let Some(old) = &held {
                super::aside::judge_displaced_tx(tx, meta, epoch, old)?;
            }
            super::aside::drop_retired_tx(tx, meta, key)?;
        }
        put_hole_tx(tx, meta, epoch, &row)?;
    } else {
        // Where two rows with records meet at one seq, the one not stored is
        // judged.
        if let Some(old) = held {
            let lost = if row.tx.records == old.tx.records {
                incoming
            } else {
                &old
            };
            if !lost.tx.records.is_empty() {
                let why = super::aside::Why::LeftOut(&Default::default());
                super::aside::judge_tx(tx, meta, epoch, lost, why)?;
            }
        }
        cut_holes_tx(tx, meta, epoch, row.tx.first, row.tx.last)?;
        tx.insert(&meta.backup_tail, key, postcard::to_allocvec(&row)?);
    }
    set_info_tx(tx, epoch, meta, None, row.tx.last)?;
    meta.note_member_copies(true);
    Ok(!retired)
}

/// The rows of `epoch`'s copy that lie over `first..=last`, highest first. (No two
/// rows of a copy lie over each other: [`put_hole_tx`], [`cut_holes_tx`].)
fn rows_over_tx(
    tx: &SingleWriterWriteTx,
    meta: &Meta,
    epoch: u64,
    first: u64,
    last: u64,
) -> Result<Vec<MemberTx>, MetaError> {
    let e = member_epoch(epoch);
    let below = tx.range(&meta.backup_tail, tail_key(e, 0)..=tail_key(e, last));
    let mut over = Vec::new();
    for guard in below.rev() {
        let (_, v) = guard.into_inner()?;
        let row: MemberTx = crate::record::from_bytes_exact(&v)?;
        if row.tx.last < first {
            break;
        }
        over.push(row);
    }
    Ok(over)
}

/// Put `hole` where the copy has nothing yet. A row that is gone from the journal
/// need not be in the log: a deposition's strand moved it into this copy, and a
/// claimant drops what lies under a hole as a late copy.
fn put_hole_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    epoch: u64,
    hole: &MemberTx,
) -> Result<(), MetaError> {
    let mut from = hole.tx.first;
    let mut free = Vec::new();
    let over = rows_over_tx(tx, meta, epoch, from, hole.tx.last)?;
    for row in over.iter().rev() {
        if row.tx.first > from {
            free.push((from, row.tx.first - 1));
        }
        from = from.max(row.tx.last.saturating_add(1));
    }
    if from <= hole.tx.last {
        free.push((from, hole.tx.last));
    }
    for span in free {
        put_part_tx(tx, meta, epoch, hole, span)?;
    }
    Ok(())
}

/// The holes of the copy leave `first..=last` to a row with records.
fn cut_holes_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    epoch: u64,
    first: u64,
    last: u64,
) -> Result<(), MetaError> {
    for hole in rows_over_tx(tx, meta, epoch, first, last)? {
        if !hole.tx.records.is_empty() {
            continue;
        }
        let key = tail_key(member_epoch(epoch), hole.tx.first);
        super::aside::drop_hole_tx(tx, meta, key)?;
        if hole.tx.first < first {
            put_hole_tx(tx, meta, epoch, &part(&hole, hole.tx.first, first - 1))?;
        }
        if hole.tx.last > last {
            put_hole_tx(tx, meta, epoch, &part(&hole, last + 1, hole.tx.last))?;
        }
    }
    Ok(())
}

fn part(hole: &MemberTx, first: u64, last: u64) -> MemberTx {
    let mut part = hole.clone();
    (part.tx.first, part.tx.last) = (first, last);
    part
}

fn put_part_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    epoch: u64,
    hole: &MemberTx,
    (first, last): (u64, u64),
) -> Result<(), MetaError> {
    let row = postcard::to_allocvec(&part(hole, first, last))?;
    tx.insert(&meta.backup_tail, tail_key(member_epoch(epoch), first), row);
    Ok(())
}

/// A deposition's strand (b677): the strand moved only the rows its client
/// was told were committed into `epoch`'s copy, and queued, dropped or kept
/// elsewhere (a generation's copy) the others; the journal seqs they held
/// are record-less spans here, so the copy is contiguous from its oldest row
/// to its tip, as a snapshot of the whole journal is (a claim that takes the
/// copy as its tail ends on a gap). Returns the spans added.
pub(crate) fn fill_gaps_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    epoch: u64,
) -> Result<usize, MetaError> {
    let rows = rows_in(&*tx, meta, epoch)?;
    let mut added = 0;
    let mut prev_last: Option<u64> = None;
    for row in &rows {
        if let Some(p) = prev_last.filter(|p| row.tx.first > p.saturating_add(1)) {
            let (first, last) = (p + 1, row.tx.first - 1);
            // (Unlike the other holes, a span of rows nobody kept has no
            // origin to carry; it holds no records, so nothing reads it.)
            let span = MemberTx {
                tx: BackupTx {
                    first,
                    last,
                    records: Vec::new(),
                    origin: (0, 0),
                },
                class: row.class,
                rid: None,
                op: None,
                lock_tag: LockTag::NONE,
            };
            tx.insert(
                &meta.backup_tail,
                tail_key(member_epoch(epoch), first),
                postcard::to_allocvec(&span)?,
            );
            added += 1;
        }
        prev_last = Some(prev_last.map_or(row.tx.last, |p| p.max(row.tx.last)));
    }
    if added > 0 {
        meta.note_member_copies(true);
    }
    Ok(added)
}

fn drop_epoch_tx(tx: &mut SingleWriterWriteTx, meta: &Meta, epoch: u64) -> Result<(), MetaError> {
    let e = member_epoch(epoch);
    for row in rows_in(&*tx, meta, epoch)? {
        let key = tail_key(e, row.tx.first);
        super::aside::discard_tx(tx, meta, key, epoch, &row, super::aside::Why::Forgotten)?;
    }
    tx.remove(&meta.local, member_info_key(epoch).into_bytes());
    meta.release_slot_tx(tx, member_epoch(epoch))?;
    Ok(())
}

/// How far the claim whose marker is in `records` carries each epoch that the marker names:
/// what it re-ships, or what it had of a group that the operator gave up. The larger counts.
pub(crate) struct CarriedEnds(std::collections::BTreeMap<u64, u64>);

impl CarriedEnds {
    pub(crate) fn of(records: &[LogRecord]) -> Self {
        let mut ends = std::collections::BTreeMap::new();
        for rec in records {
            let (epoch, end) = match rec {
                LogRecord::TailFollowsThrough {
                    prev_epoch,
                    through,
                } => (*prev_epoch, *through),
                LogRecord::GroupAbandoned {
                    epoch,
                    gen: 0,
                    through_known,
                } => (*epoch, *through_known),
                _ => continue,
            };
            let known = ends.entry(epoch).or_default();
            *known = end.max(*known);
        }
        CarriedEnds(ends)
    }

    /// Whether the claim carries the row at `place` of epoch `epoch`'s journal. A row that
    /// the holder of `epoch` had taken over has the identity `ident` of an older epoch, and
    /// the marker may say it of either.
    pub(crate) fn has(&self, (epoch, place): (u64, u64), ident: (u64, u64)) -> bool {
        let within = |(e, seq): (u64, u64)| self.0.get(&e).is_some_and(|end| seq <= *end);
        within((epoch, place)) || within(ident)
    }
}

/// The drop rules (module doc) for one segment the log delivered, or one
/// run of this node's own rows that shipped, in the caller's transaction.
pub(crate) fn member_rules_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    f: &Facts<'_>,
) -> Result<MemberOutcome, MetaError> {
    // (Nothing to judge and nothing open: no map.)
    let now = if meta.has_member_copies() || meta.has_open_kept_aside() {
        super::aside::Now::of(f.records)
    } else {
        Default::default()
    };
    super::aside::note_answered_tx(tx, meta, &now)?;
    let mut out = MemberOutcome::default();
    if !meta.has_member_copies() {
        return Ok(out);
    }
    let mut tail_ids: BTreeSet<(u64, u64)> = BTreeSet::new();
    let mut through_of: std::collections::BTreeMap<u64, u64> = Default::default();
    let mut follows: BTreeSet<u64> = BTreeSet::new();
    let mut abandoned: BTreeSet<u64> = BTreeSet::new();
    for rec in f.records {
        match rec {
            LogRecord::TailOf { epoch, jseq, .. } => {
                tail_ids.insert((*epoch, *jseq));
            }
            LogRecord::TailFollowsThrough {
                prev_epoch,
                through,
            } => {
                through_of.insert(*prev_epoch, *through);
                follows.insert(*prev_epoch);
            }
            LogRecord::TailFollows { prev_epoch } => {
                follows.insert(*prev_epoch);
            }
            LogRecord::GroupAbandoned { epoch, gen: 0, .. } => {
                abandoned.insert(*epoch);
            }
            _ => {}
        }
    }
    // A claim that carries no tail: its marker names only empty tails. The
    // fact it sets ([`settled_below_key`]) is read from the store, where
    // `note_log_tail_tx` put it (and from this segment's records, for a
    // caller that has not noted them yet).
    let floor_here = no_tail_floor(f.records);
    let ends = CarriedEnds::of(f.records);
    for e in epochs_in(&*tx, meta)? {
        let mut left = 0usize;
        // Holes no row with records stays above, and the highest row with
        // records that stays (see the hole rule below).
        let mut retire_holes: Vec<(Vec<u8>, u64)> = Vec::new();
        // Rows this pass retired by coverage, kept as holes while a row with
        // records stays above them (their holds are released already).
        let mut covered_holes: Vec<(Vec<u8>, u64)> = Vec::new();
        let mut live_above: Option<u64> = None;
        for row in rows_in(&*tx, meta, e)? {
            let (first, last) = (row.tx.first, row.tx.last);
            let key = tail_key(member_epoch(e), first);
            let own_epoch = f.epoch == e;
            // A transaction's identity: that of the first journal that held
            // it — its `TailOf` if a takeover re-journaled it, else its own
            // place in this epoch's journal.
            let ident = tail_identity(&row.tx.records).unwrap_or((e, first));
            // (Level, not only this segment: a copy put before the log said
            // it, or whose identity an installed-ahead transaction hid from
            // an earlier segment, is carried all the same. Exact tests only,
            // see `row_in_applied_log_tx`; a row of an epoch the segment
            // abandons keeps the abandon rules below, and a hole has no
            // records to test.)
            let covered = tail_ids.contains(&ident)
                || tail_ids.contains(&(e, first))
                || (own_epoch
                    && (f.rows.contains(&last)
                        || f.rows.contains(&first)
                        || (f.through > 0 && last <= f.through)))
                || (!row.tx.records.is_empty()
                    && !abandoned.contains(&e)
                    && log_carries_tx(&*tx, meta, e, (first, last), &row.tx.records)?);
            if covered {
                // (Covered by its seq or identity: its requests' outcomes
                // say whether the log has this row or another one.)
                super::aside::judge_tx(tx, meta, e, &row, super::aside::Why::Settled(&now))?;
                meta.release_row_tx(tx, member_epoch(e), first);
                // The log carries the row, and a row with records above it
                // may stay (one shipped ahead of a deferred one, confirmed
                // after a self-seal): the copy stays contiguous to that row
                // (D6, as `backup_trim` keeps a row shipped ahead), so a
                // record-less span takes its place until nothing with
                // records stays above it. Removed outright, the copy's
                // contiguous hold (`backup_acked`, a self-claim's `through`)
                // stopped below the gap and the gate dropped the rows past
                // it, answered ones included.
                // (A hole is not a row retired: one the copy kept from an
                // earlier pass is not counted again.)
                if !row.tx.records.is_empty() {
                    out.retired += 1;
                    let hole = MemberTx {
                        tx: crate::BackupTx {
                            first,
                            last,
                            records: Vec::new(),
                            origin: row.tx.origin,
                        },
                        class: row.class,
                        rid: None,
                        op: None,
                        lock_tag: LockTag::NONE,
                    };
                    tx.insert(
                        &meta.backup_tail,
                        key.clone(),
                        postcard::to_allocvec(&hole)?,
                    );
                }
                covered_holes.push((key, first));
                continue;
            }
            if f.own {
                // (A hole of this epoch's copy goes with the rows it lay
                // below: a dropper that is the holder never applies a foreign
                // segment to sweep it.)
                if row.tx.records.is_empty() {
                    retire_holes.push((key, first));
                } else {
                    live_above = live_above.max(Some(first));
                    left += 1;
                }
                continue;
            }
            let carried = ends.has((e, first), ident);
            if abandoned.contains(&e) {
                // ADR-51 (M5): a copy at or below what the claim carried is
                // in the tail the segments that follow name: it stays and
                // retires on carry; only a copy past it replays by rid.
                if carried {
                    // (A hole goes once no row with records stays above it.)
                    if row.tx.records.is_empty() {
                        retire_holes.push((key, first));
                    } else {
                        live_above = live_above.max(Some(first));
                        left += 1;
                    }
                    continue;
                }
                let why = if !row.class.is_singleton()
                    && super::spec::queue_abandoned_tx(tx, meta, &row)?
                {
                    out.abandoned += 1;
                    super::aside::Why::Queued
                } else {
                    super::aside::Why::LeftOut(&now)
                };
                super::aside::discard_tx(tx, meta, key, e, &row, why)?;
                meta.release_abandoned_row_tx(tx, member_epoch(e), first);
                continue;
            }
            // A hole (rows the holder shipped ahead of a held one, streamed
            // as a record-less span so the backup's hold reaches the tip)
            // carries nothing a claim could carry, so nothing retires it on
            // carry: it goes once no row with records stays above it
            // (flex-backup+durability seeds 51, 187, 352, 447, 1566 and
            // 1818: it stayed for good). Below such a row it stays: that
            // row's next claim (this node's own, after the epoch moved on
            // and across a restart) merges the copy, and the hole is what
            // covers the seqs below it that the log carried or a rollback
            // took. Without it the merge asks the log view, which forgets a
            // closed epoch's rows shipped ahead, finds a gap and leaves the
            // acknowledged row out (metered-shared+links seed 1781).
            if row.tx.records.is_empty() {
                retire_holes.push((key, first));
                continue;
            }
            let judged = !carried
                && (ident.0 == e
                    || through_of.contains_key(&e)
                    || (end_told_tx(&*tx, meta, e, floor_here)?
                        && !place_carried_tx(&*tx, meta, e, first)?));
            // (What an earlier claim said of the older epoch counts from the marker on that
            // tells the end of this one, unless that marker carries the row by its place: it
            // stays until the log has it, whatever other rows the log gets first.)
            let end = match through_of.get(&ident.0) {
                Some(through) => Some(*through),
                None if judged && ident.0 != e && !place_carried_tx(&*tx, meta, e, first)? => {
                    kv_u64(&*tx, meta, &through_key(ident.0))?
                }
                None => None,
            };
            if judged && end.is_some_and(|through| ident.1 > through) {
                let why = super::aside::Why::LeftOut(&now);
                super::aside::discard_tx(tx, meta, key, e, &row, why)?;
                meta.release_row_tx(tx, member_epoch(e), first);
                out.dropped += 1;
                continue;
            }
            if !through_of.contains_key(&ident.0)
                && below_settled_floor_tx(&*tx, meta, (e, first), ident.0, floor_here)?
            {
                let why = super::aside::Why::LeftOut(&now);
                super::aside::discard_tx(tx, meta, key, e, &row, why)?;
                if row.class.gated() {
                    warn_gated_row_lost(e, &row);
                    meta.release_abandoned_row_tx(tx, member_epoch(e), first);
                } else {
                    meta.release_row_tx(tx, member_epoch(e), first);
                }
                out.dropped += 1;
                continue;
            }
            if f.first_of_epoch
                && f.epoch > e
                && !follows.contains(&e)
                && (row.class.is_archive() || row.class.is_singleton() || row.class.is_final())
            {
                let why = super::aside::Why::LeftOut(&now);
                super::aside::discard_tx(tx, meta, key, e, &row, why)?;
                meta.release_row_tx(tx, member_epoch(e), first);
                out.dropped += 1;
                continue;
            }
            // (Rule 5 goes together with stage 2's refuse-and-retry: it only
            // exists for the undecided drops that retry leaves behind.)
            // 5. A deposed dropper's undecided `DropHeld` (the log lacks it,
            // or coverage above had retired it): every claimant's gate fences
            // it by class and never re-ships it (`spec.rs`, "the drop never
            // happened"), so once a newer epoch names this epoch's tail no
            // segment will cover it. Kept, it would pin the holes below it
            // for good (`member_copies_drained`, drop-held-chain-backed).
            if f.first_of_epoch
                && f.epoch > e
                && follows.contains(&e)
                && row
                    .tx
                    .records
                    .iter()
                    .any(|r| matches!(r, LogRecord::DropHeld { .. }))
            {
                let why = super::aside::Why::LeftOut(&now);
                super::aside::discard_tx(tx, meta, key, e, &row, why)?;
                meta.release_row_tx(tx, member_epoch(e), first);
                out.dropped += 1;
                continue;
            }
            // 5b. A deposed holder's `RequesterFloor` row (ADR-88), once a
            // newer epoch names this epoch's tail: the new holder ships what
            // its gate carries and never the floor, which the requester's
            // next forward publishes again (a floor a replica lacks keeps
            // rows, it never drops one), so no segment will cover the row and
            // it would outlive the archive (`member_copies_drained`, flex-
            // backup seeds 351, 716, 772, 1464). Not removed outright: a
            // record-less span takes its place until nothing with records
            // stays above it, as for a covered row, or the copy's contiguous
            // hold would stop below the gap and drop the answered rows past
            // it (`tail_answer_gaps`, flex-tight-late-applied seed 1956).
            // (So with an `Unvouched` row: its requester asks again.)
            if f.first_of_epoch
                && f.epoch > e
                && follows.contains(&e)
                && !row.tx.records.is_empty()
                && row.tx.records.iter().all(|r| {
                    matches!(
                        r,
                        LogRecord::RequesterFloor { .. } | LogRecord::Unvouched { .. }
                    )
                })
            {
                meta.release_row_tx(tx, member_epoch(e), first);
                let hole = MemberTx {
                    tx: crate::BackupTx {
                        first,
                        last,
                        records: Vec::new(),
                        origin: row.tx.origin,
                    },
                    class: row.class,
                    rid: None,
                    op: None,
                    lock_tag: LockTag::NONE,
                };
                tx.insert(
                    &meta.backup_tail,
                    key.clone(),
                    postcard::to_allocvec(&hole)?,
                );
                covered_holes.push((key, first));
                out.dropped += 1;
                continue;
            }
            if !row.tx.records.is_empty() {
                live_above = live_above.max(Some(first));
            }
            left += 1;
        }
        for (key, first) in covered_holes {
            if live_above.is_some_and(|live| live > first) {
                left += 1;
                continue;
            }
            super::aside::drop_hole_tx(tx, meta, key)?;
        }
        for (key, first) in retire_holes {
            if live_above.is_some_and(|live| live > first) {
                left += 1;
                continue;
            }
            super::aside::drop_hole_tx(tx, meta, key)?;
            meta.release_row_tx(tx, member_epoch(e), first);
            // (A hole kept by coverage and retired here is counted as
            // dropped, though the row it stands for was carried by the log:
            // `dropped` counts the span leaving, not a lost row.)
            out.dropped += 1;
        }
        if left == 0 {
            tx.remove(&meta.local, member_info_key(e).into_bytes());
        }
    }
    Ok(out)
}

/// The rows of every member copy that have records.
pub(crate) fn rows_with_records(
    r: &impl Readable,
    meta: &Meta,
) -> Result<Vec<MemberTx>, MetaError> {
    let mut out = Vec::new();
    if meta.has_member_copies() {
        for epoch in epochs_in(r, meta)? {
            out.extend(rows_in(r, meta, epoch)?);
        }
        out.retain(|row| !row.tx.records.is_empty());
    }
    Ok(out)
}

/// The identities a record list retracts (`LogRecord::DropHeld`).
pub(crate) fn rolled_back_idents<'a>(
    records: impl IntoIterator<Item = &'a LogRecord>,
) -> BTreeSet<(u64, u64)> {
    records
        .into_iter()
        .filter_map(|rec| match rec {
            LogRecord::DropHeld { rolled_back, .. } => {
                Some(rolled_back.iter().map(|(ident, _)| *ident))
            }
            _ => None,
        })
        .flatten()
        .collect()
}

/// ADR-59 part B (D2): the key of a retired identity.
fn retired_key(epoch: u64, jseq: u64) -> Vec<u8> {
    let mut k = b"retired:".to_vec();
    k.extend_from_slice(&epoch.to_be_bytes());
    k.extend_from_slice(&jseq.to_be_bytes());
    k
}

/// Every retired identity `meta` holds.
pub(crate) fn retired_idents(
    r: &impl Readable,
    meta: &Meta,
) -> Result<BTreeSet<(u64, u64)>, MetaError> {
    let mut out = BTreeSet::new();
    for guard in r.prefix(&meta.local, b"retired:") {
        let k = guard.key()?;
        let ident = k
            .strip_prefix(b"retired:")
            .and_then(|k| k.split_at_checked(8))
            .and_then(|(e, j)| Some((e.try_into().ok()?, j.try_into().ok()?)));
        let (epoch, jseq) = ident.ok_or_else(|| MetaError::Invalid("retired key".into()))?;
        out.insert((u64::from_be_bytes(epoch), u64::from_be_bytes(jseq)));
    }
    Ok(out)
}

impl Meta {
    /// ADR-59 part B (D2): the identities a `DropHeld` applied from the log
    /// (or shipped by this node) retired: no path may put such a row into
    /// the log. Never forgotten (a few bytes per rolled-back transaction).
    pub(crate) fn retire_rolled_back_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        idents: &BTreeSet<(u64, u64)>,
    ) {
        for (epoch, jseq) in idents {
            tx.insert(&self.local, retired_key(*epoch, *jseq), Vec::new());
        }
        if !idents.is_empty() {
            self.any_retired
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// Retire `idents` and hole this node's copies of them (member copies
    /// and backup tail): the one step every path that learns of a `DropHeld`
    /// takes (a segment applied, the committed stream, this node's own ship
    /// of the record; the shipper never applies its own segment).
    pub(crate) fn retire_and_hole_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        idents: &BTreeSet<(u64, u64)>,
    ) -> Result<(), MetaError> {
        self.retire_rolled_back_tx(tx, idents);
        hole_rolled_back_tx(tx, self, idents)?;
        super::backup::hole_tail_rolled_back_tx(tx, self, idents)?;
        Ok(())
    }

    /// Recompute the retired flag from the store (open).
    pub(crate) fn refresh_retired_flag(&self) -> Result<(), MetaError> {
        let r = self.db.read_tx();
        let any = r
            .range(
                &self.local,
                retired_key(0, 0)..=retired_key(u64::MAX, u64::MAX),
            )
            .next()
            .is_some();
        self.any_retired
            .store(any, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }

    /// Whether the transaction `ident` was retired by a `DropHeld`.
    fn is_retired_tx(
        &self,
        tx: &SingleWriterWriteTx,
        ident: (u64, u64),
    ) -> Result<bool, MetaError> {
        Ok(tx
            .get(&self.local, retired_key(ident.0, ident.1))?
            .is_some())
    }

    /// D2: a copy store never keeps what a `DropHeld` retired. `txs`, as
    /// streamed for `epoch`, with each transaction whose identity is retired
    /// replaced by a hole of the same span (the copy stays contiguous);
    /// `None` when none is (or nothing is retired at all: one atomic read).
    pub(crate) fn holes_for_retired_tx(
        &self,
        tx: &SingleWriterWriteTx,
        epoch: u64,
        txs: &[BackupTx],
    ) -> Result<Option<Vec<BackupTx>>, MetaError> {
        if !self.any_retired.load(std::sync::atomic::Ordering::Relaxed) {
            return Ok(None);
        }
        let mut out: Option<Vec<BackupTx>> = None;
        for (i, t) in txs.iter().enumerate() {
            if t.records.is_empty() {
                continue;
            }
            let ident = tail_identity(&t.records).unwrap_or((epoch, t.first));
            if self.is_retired_tx(tx, ident)? {
                let v = out.get_or_insert_with(|| txs.to_vec());
                v[i].records = Vec::new();
            }
        }
        Ok(out)
    }

    /// [`Self::row_retired`] in the caller's transaction.
    pub(crate) fn row_retired_tx(
        &self,
        tx: &impl Readable,
        epoch: u64,
        jseq: u64,
    ) -> Result<bool, MetaError> {
        Ok(tx.get(&self.local, retired_key(epoch, jseq))?.is_some())
    }

    /// Whether the log carries `seq` of `epoch`'s journal as part of a
    /// re-shipped transaction (`TailOf { epoch, jseq: first, last }` with
    /// `first <= seq <= last`, the extent that record named): the one
    /// transaction whose first seq is the highest one at or below `seq`, in
    /// that epoch. Never a maximum over transactions or a neighbouring seq.
    ///
    /// # Errors
    /// The extent cannot be read, or does not decode.
    pub fn log_names_seq(&self, epoch: u64, seq: u64) -> Result<bool, MetaError> {
        super::read_faults::check("log_names_seq")?;
        let r = self.db.read_tx();
        let prefix = format!("member_extent:{epoch}:");
        let Some(guard) = r
            .range(
                &self.local,
                extent_key(epoch, 0).into_bytes()..=extent_key(epoch, seq).into_bytes(),
            )
            .next_back()
        else {
            return Ok(false);
        };
        let (k, v) = guard.into_inner()?;
        let number = |s: Option<&str>| s.and_then(|s| s.parse::<u64>().ok());
        let first = std::str::from_utf8(&k)
            .ok()
            .and_then(|k| k.strip_prefix(prefix.as_str()));
        let (Some(first), Some(last)) = (number(first), number(std::str::from_utf8(&v).ok()))
        else {
            return Err(MetaError::Invalid(format!(
                "a re-shipped extent of epoch {epoch}"
            )));
        };
        Ok(first <= seq && seq <= last)
    }

    /// Whether the log carries every seq of `epoch`'s journal through
    /// `through`: shipped by the epoch itself, or named by a re-ship.
    /// `false` is "not proved": a row the re-ship skipped, because the log
    /// had its rid already, is named by none.
    ///
    /// # Errors
    /// The log's facts cannot be read.
    pub fn log_carries_through(&self, epoch: u64, through: u64) -> Result<bool, MetaError> {
        super::read_faults::check("log_carries_through")?;
        let r = self.db.read_tx();
        let shipped = kv_u64(&r, self, &shipped_key(epoch))?.unwrap_or(0);
        let applied = super::applied_pos_at(&r, &self.local)?
            .filter(|p| p.epoch == epoch)
            .map_or(0, |p| p.jseq);
        let mut reached = shipped.max(applied);
        while reached < through {
            let next = reached + 1;
            let Some(guard) = r
                .range(
                    &self.local,
                    extent_key(epoch, 0).into_bytes()..=extent_key(epoch, next).into_bytes(),
                )
                .next_back()
            else {
                return Ok(false);
            };
            let (_, v) = guard.into_inner()?;
            let last = std::str::from_utf8(&v)
                .ok()
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or_else(|| {
                    MetaError::Invalid(format!("a re-shipped extent of epoch {epoch}"))
                })?;
            if last < next {
                return Ok(false);
            }
            reached = last;
        }
        Ok(true)
    }

    /// Whether the backup tail stored here for `epoch` has a row the log
    /// neither carries nor settled: what this node still owes the log.
    ///
    /// # Errors
    /// The tail or the log's facts cannot be read.
    pub fn tail_owed(&self, epoch: u64) -> Result<bool, MetaError> {
        super::read_faults::check("tail_owed")?;
        let r = self.db.read_tx();
        for guard in r.range(
            &self.backup_tail,
            tail_key(epoch, self.tail_from(epoch))..=tail_key(epoch, u64::MAX),
        ) {
            let (_, v) = guard.into_inner()?;
            let row: BackupTx = crate::record::from_bytes_exact(&v)?;
            if !row.records.is_empty() && log_settled_backup_tx(&r, self, epoch, &row)?.is_none() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether the transaction `(epoch, jseq)` (by the identity a member
    /// keys it by) was retired by a `DropHeld` in the log.
    pub fn row_retired(&self, epoch: u64, jseq: u64) -> Result<bool, MetaError> {
        super::read_faults::check("retired row")?;
        Ok(self
            .db
            .read_tx()
            .get(&self.local, retired_key(epoch, jseq))?
            .is_some())
    }
}

/// Plan 46 M0.2 follow-up (defect B): the member-copy rows of the
/// transactions `idents` names (`LogRecord::DropHeld`: the holder's
/// `repair drop-held` rolled them back) become holes, in the caller's
/// transaction: a hole spans the same journal seqs and carries nothing, so
/// the copy stays contiguous for the claimant that seals it and no
/// successor re-ships a dropped row. A row is kept by its identity as
/// [`member_rules_tx`] keys it. Returns how many rows became holes.
pub(crate) fn hole_rolled_back_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    idents: &BTreeSet<(u64, u64)>,
) -> Result<usize, MetaError> {
    if idents.is_empty() || !meta.has_member_copies() {
        return Ok(0);
    }
    let mut holed = 0;
    for e in epochs_in(&*tx, meta)? {
        for row in rows_in(&*tx, meta, e)? {
            let ident = tail_identity(&row.tx.records).unwrap_or((e, row.tx.first));
            if !idents.contains(&ident) || row.tx.records.is_empty() {
                continue;
            }
            let hole = MemberTx {
                tx: BackupTx {
                    first: row.tx.first,
                    last: row.tx.last,
                    records: Vec::new(),
                    origin: row.tx.origin,
                },
                class: row.class,
                rid: None,
                op: None,
                lock_tag: LockTag::NONE,
            };
            tx.insert(
                &meta.backup_tail,
                tail_key(member_epoch(e), row.tx.first),
                postcard::to_allocvec(&hole)?,
            );
            meta.release_row_tx(tx, member_epoch(e), row.tx.first);
            holed += 1;
        }
    }
    Ok(holed)
}

impl Meta {
    /// [`Self::member_cover_shipped_tx`] for rows of this node's own tenure
    /// `epoch` whose journal rows are gone (a deposition stranded them after
    /// their segment's PUT; the reader met the segment): they cover the copy
    /// rows of the epoch at their seqs.
    pub(crate) fn member_cover_own_rows_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        epoch: u64,
        rows: &[u64],
    ) -> Result<(), MetaError> {
        if !self.has_member_copies() || rows.is_empty() {
            return Ok(());
        }
        member_rules_tx(
            tx,
            self,
            &Facts {
                epoch,
                through: 0,
                rows,
                records: &[],
                first_of_epoch: false,
                own: true,
            },
        )
        .map(|_| ())
    }

    /// The member copies' coverage for this node's own rows that shipped
    /// (`journal_seqs`, a segment of its own tenure, matched against the
    /// journal): a row carrying a `TailOf` retires the copy row it names, and
    /// a row of an epoch retires the copy rows of that epoch at its seq.
    pub(crate) fn member_cover_shipped_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        journal_seqs: &[u64],
    ) -> Result<(), MetaError> {
        if journal_seqs.is_empty() || !(self.has_member_copies() || self.has_open_kept_aside()) {
            return Ok(());
        }
        let mut records: Vec<LogRecord> = Vec::new();
        let mut by_epoch: std::collections::BTreeMap<u64, Vec<u64>> = Default::default();
        for seq in journal_seqs {
            if let Some(v) = tx.get(&self.journal_ks, super::journal::seq_key(*seq))? {
                let rec = LogRecord::from_postcard(&v)?;
                if matches!(
                    rec,
                    LogRecord::TailOf { .. }
                        | LogRecord::Completed { .. }
                        | LogRecord::Refused { .. }
                ) {
                    records.push(rec);
                }
            }
            if let Some(h) = super::local::get_journal_tx_head(&*tx, self, *seq)? {
                by_epoch.entry(h.epoch).or_default().push(*seq);
            }
        }
        if !self.has_member_copies() {
            let now = super::aside::Now::of(&records);
            return super::aside::note_answered_tx(tx, self, &now);
        }
        if by_epoch.is_empty() {
            by_epoch.insert(0, Vec::new());
        }
        for (epoch, rows) in by_epoch {
            member_rules_tx(
                tx,
                self,
                &Facts {
                    epoch,
                    through: 0,
                    rows: &rows,
                    records: &records,
                    first_of_epoch: false,
                    own: true,
                },
            )?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod release_tests {
    use super::*;
    use crate::ReadKey;

    /// A copy comes after the flag's refresh found none and before it is lowered. With
    /// the flag down, no segment would look at the copy.
    #[test]
    fn a_copy_that_comes_while_the_flag_is_refreshed_is_seen() {
        let meta = std::sync::Arc::new(Meta::open_in_memory().unwrap());
        meta.member_copy_put_rows(8, 1, &[row(1)]).unwrap();
        let late = meta.clone();
        crate::run_before_read_on_this_thread_for_tests(
            "member copy flag",
            Box::new(move || late.member_copy_put_rows(9, 1, &[row(1)]).unwrap()),
        );
        meta.member_copy_drop(8).unwrap();
        assert_eq!(meta.member_copy_epochs().unwrap(), [9], "premise");
        assert!(meta.has_member_copies());
        meta.member_copy_drop(9).unwrap();
        assert!(!meta.has_member_copies());
    }

    fn row(first: u64) -> MemberTx {
        MemberTx {
            tx: BackupTx {
                first,
                last: first,
                records: vec![],
                origin: (0, 0),
            },
            class: RowCommit::ROOT_GROUP,
            rid: None,
            op: None,
            lock_tag: Default::default(),
        }
    }

    /// A row's hold ends with the commit that took the row out, not with the
    /// release inside the transaction; a transaction that aborts after the
    /// release leaves the hold, since the row is still in the copy.
    #[test]
    fn a_release_takes_effect_after_the_commit_only() {
        let meta = Meta::open_in_memory().unwrap();
        let key = [ReadKey::Dentry(1, "x".into())];
        let keys = || {
            crate::KeySet::from_records(&[crate::LogRecord::Create {
                parent: 1,
                name: "x".into(),
                ino: 7,
                mode: 0o644,
                uid: 0,
                gid: 0,
                time_ns: 1,
            }])
        };
        let slot = member_epoch(3);
        let mut tx = meta.db.write_tx();
        assert!(put_row_tx(&mut tx, &meta, 3, &row(5)).unwrap());
        meta.hold_row_tx(&mut tx, slot, 5, keys(), None).unwrap();
        tx.commit().unwrap();
        assert!(meta.member_copy_touches(&key));

        // Aborted: released inside, never committed.
        {
            let mut tx = meta.db.write_tx();
            tx.remove(&meta.backup_tail, tail_key(member_epoch(3), 5));
            meta.release_row_tx(&mut tx, slot, 5);
            assert!(
                meta.member_copy_touches(&key),
                "still held inside the transaction, before its commit"
            );
            drop(tx);
        }
        meta.flush_held_releases();
        assert!(meta.member_copy_touches(&key), "an abort releases nothing");

        // Committed: released once it has.
        let mut tx = meta.db.write_tx();
        tx.remove(&meta.backup_tail, tail_key(member_epoch(3), 5));
        meta.release_row_tx(&mut tx, slot, 5);
        assert!(meta.member_copy_touches(&key));
        tx.commit().unwrap();
        assert!(meta.member_copy_touches(&key), "not before the flush");
        meta.flush_held_releases();
        assert!(!meta.member_copy_touches(&key));
    }

    /// No two rows of a copy lie over each other, whoever puts them in which order: a
    /// hole takes only what is free, and a row with records takes its place from the
    /// holes. A copy so built is held by whoever adopts it, with every row in it.
    #[test]
    fn the_rows_of_a_copy_never_lie_over_each_other() {
        // Transactions 1..=2, 3, 4..=6, 7, and holes that begin and end with one.
        let rows = [(1, 2), (3, 3), (4, 6), (7, 7)];
        let holes = [(1, 7), (1, 3), (3, 6), (4, 6), (7, 7)];
        // (Each case in a copy of its own epoch.)
        let meta = Meta::open_in_memory().unwrap();
        let mut epoch = 0;
        let put = |epoch: u64, (first, last): (u64, u64), records: bool| {
            let mut m = row(first);
            m.tx.last = last;
            if records {
                m.tx.records = vec![LogRecord::DelegateNodeEnded {
                    node: 2,
                    gen: 9,
                    through: first,
                }];
            }
            meta.member_copy_put_rows(epoch, 1, &[m]).unwrap();
        };
        // (A hole, a row, another hole and another row, begun at each of them.)
        for a in rows {
            for b in rows {
                for x in holes {
                    for y in holes {
                        let puts = [(x, false), (a, true), (y, false), (b, true)];
                        for turn in 0..puts.len() {
                            epoch += 1;
                            for i in 0..puts.len() {
                                let (span, records) = puts[(i + turn) % puts.len()];
                                put(epoch, span, records);
                            }
                            let case = format!("{puts:?} from {turn}");
                            let (_, txs) = meta.member_copy(epoch).unwrap().unwrap();
                            let apart = |w: &[BackupTx]| w[0].last < w[1].first;
                            assert!(txs.windows(2).all(apart), "{case}: {txs:?}");
                            for at in [a, b] {
                                let there = |t: &BackupTx| (t.first, t.last) == at;
                                let there = txs.iter().find(|t| there(t));
                                let there = there.is_some_and(|t| !t.records.is_empty());
                                assert!(there, "{case}: {at:?} in {txs:?}");
                            }
                            let spans = puts.iter().flat_map(|((f, l), _)| *f..=*l);
                            for seq in spans {
                                let over = |t: &&BackupTx| (t.first..=t.last).contains(&seq);
                                assert_eq!(txs.iter().filter(over).count(), 1, "{case}: {seq}");
                            }
                        }
                    }
                }
            }
        }
    }

    /// A copy from before that rule, a hole over two adjacent rows: a row put into it
    /// takes its own seqs from the hole, and what is left of the hole does not replace
    /// the row beside it.
    #[test]
    fn a_hole_cut_in_an_old_copy_spares_the_rows_beside_it() {
        let put = |meta: &Meta, first| {
            let mut m = row(first);
            m.tx.records = vec![LogRecord::DelegateNodeEnded {
                node: 2,
                gen: 9,
                through: first,
            }];
            meta.member_copy_put_rows(3, 1, &[m]).unwrap();
        };
        for (first, second) in [(2, 3), (3, 2)] {
            let meta = Meta::open_in_memory().unwrap();
            put(&meta, 2);
            put(&meta, 3);
            meta.test_put_hole_over(3, (1, 9)).unwrap();
            put(&meta, first);
            put(&meta, second);
            let (_, txs) = meta.member_copy(3).unwrap().unwrap();
            let rows = txs.iter().filter(|t| !t.records.is_empty());
            let rows: Vec<u64> = rows.map(|t| t.first).collect();
            assert_eq!(rows, [2, 3], "{first} first: {txs:?}");
        }
        // Two holes of an old copy over each other: what is left of them is apart.
        let meta = Meta::open_in_memory().unwrap();
        put(&meta, 7);
        for hole in [(1, 6), (2, 6)] {
            meta.test_put_hole_over(3, hole).unwrap();
        }
        put(&meta, 5);
        let (_, txs) = meta.member_copy(3).unwrap().unwrap();
        let spans: Vec<_> = txs.iter().map(|t| (t.first, t.last)).collect();
        assert_eq!(spans, [(1, 4), (5, 5), (6, 6), (7, 7)]);
    }

    /// A row takes its place from holes only: one with records that lies over it stays.
    #[test]
    fn a_row_does_not_take_the_place_of_another_row() {
        let mut wide = create_row(2);
        wide.tx.last = 3;
        for rows in [[&wide, &create_row(3)], [&create_row(3), &wide]] {
            let meta = Meta::open_in_memory().unwrap();
            for row in rows {
                let row = std::slice::from_ref(row);
                meta.member_copy_put_rows(1, 1, row).unwrap();
            }
            let (_, txs) = meta.member_copy(1).unwrap().unwrap();
            assert!(txs.iter().all(|t| !t.records.is_empty()), "{txs:?}");
            let spans: Vec<_> = txs.iter().map(|t| (t.first, t.last)).collect();
            assert_eq!(spans, [(2, 3), (3, 3)]);
        }
    }

    /// A row retired by a `DropHeld` is put as a hole: the row goes if the copy has it, and
    /// a wider hole that begins with it keeps its rest.
    #[test]
    fn a_retired_row_goes_and_a_wider_hole_stays() {
        let mut wide = row(1);
        wide.tx.last = 7;
        for (had, left) in [(create_row(1), (1, 1)), (wide, (1, 7))] {
            let meta = Meta::open_in_memory().unwrap();
            meta.member_copy_put_rows(1, 1, &[had]).unwrap();
            let mut tx = meta.db.write_tx();
            meta.retire_rolled_back_tx(&mut tx, &BTreeSet::from([(1, 1)]));
            tx.commit().unwrap();
            meta.member_copy_put_rows(1, 1, &[create_row(1)]).unwrap();
            let (_, txs) = meta.member_copy(1).unwrap().unwrap();
            let spans: Vec<_> = txs.iter().map(|t| (t.first, t.last)).collect();
            assert_eq!(spans, [left]);
            assert!(txs[0].records.is_empty(), "{txs:?}");
        }
    }

    /// A retired row's hole takes the place of the row, and nothing from a wider hole
    /// that begins with it.
    #[test]
    fn a_hole_keeps_its_rest_over_a_hole_of_the_same_first_seq() {
        let meta = Meta::open_in_memory().unwrap();
        let mut wide = row(1);
        wide.tx.last = 7;
        for hole in [wide, row(1)] {
            meta.member_copy_put_rows(3, 1, &[hole]).unwrap();
        }
        let (_, txs) = meta.member_copy(3).unwrap().unwrap();
        let spans: Vec<_> = txs.iter().map(|t| (t.first, t.last)).collect();
        assert_eq!(spans, [(1, 7)]);
    }

    /// `drop-held-chain-backed+cut` seeds 810, 1064, 1563: a holder journals a
    /// `DropHeld`, then seals its epoch for a claimant before the record
    /// ships. The claimant's gate fences the record ("the drop never
    /// happened") and names the epoch's tail; the dropper's own copy of the
    /// record must go then, and with it the holes below it.
    #[test]
    fn an_undecided_drop_held_in_a_sealed_copy_goes_at_the_claim() {
        let meta = Meta::open_in_memory().unwrap();
        let drop_row = MemberTx {
            tx: BackupTx {
                first: 4,
                last: 4,
                records: vec![LogRecord::DropHeld {
                    ino: 7,
                    chunks: vec![],
                    rolled_back: vec![((2, 1), None)],
                    fills: vec![],
                    queued: vec![],
                }],
                origin: (0, 0),
            },
            class: RowCommit::ARCHIVE,
            rid: None,
            op: None,
            lock_tag: Default::default(),
        };
        let mut tx = meta.db.write_tx();
        for first in 1..=3 {
            assert!(put_row_tx(&mut tx, &meta, 2, &row(first)).unwrap());
        }
        assert!(put_row_tx(&mut tx, &meta, 2, &drop_row).unwrap());
        tx.commit().unwrap();
        assert_eq!(meta.member_copy_rows_total().unwrap(), 4);

        let records = [LogRecord::TailFollowsThrough {
            prev_epoch: 2,
            through: 4,
        }];
        let mut tx = meta.db.write_tx();
        member_rules_tx(
            &mut tx,
            &meta,
            &Facts {
                epoch: 3,
                through: 0,
                rows: &[],
                records: &records,
                first_of_epoch: true,
                own: false,
            },
        )
        .unwrap();
        tx.commit().unwrap();
        meta.flush_held_releases();
        assert_eq!(
            meta.member_copy_rows_total().unwrap(),
            0,
            "the fenced record and the holes it pinned are gone"
        );
    }

    /// The release guard probes the hold itself, whatever slot it is in: a
    /// release staged for a delegate generation's slot whose hold key is
    /// still committed (nothing removed it) leaves the hold (it used to probe
    /// a member-copy slot that never exists for a delegate row, and always
    /// let go).
    #[test]
    fn a_staged_release_of_a_delegate_slot_keeps_a_hold_whose_key_is_still_there() {
        let meta = Meta::open_in_memory().unwrap();
        let key = [ReadKey::Dentry(1, "x".into())];
        let keys = crate::KeySet::from_records(&[crate::LogRecord::Create {
            parent: 1,
            name: "x".into(),
            ino: 7,
            mode: 0o644,
            uid: 0,
            gid: 0,
            time_ns: 1,
        }]);
        let slot = super::super::backup::deleg_epoch(9);
        let mut tx = meta.db.write_tx();
        meta.hold_row_tx(&mut tx, slot, 4, keys, None).unwrap();
        tx.commit().unwrap();
        assert!(meta.member_copy_touches(&key));
        meta.stage_release(StagedRelease::Slot(slot));
        meta.flush_held_releases();
        assert!(
            meta.member_copy_touches(&key),
            "the hold key is still there"
        );
    }
    fn create_row(first: u64) -> MemberTx {
        MemberTx {
            tx: BackupTx {
                first,
                last: first,
                records: vec![
                    LogRecord::Create {
                        parent: 1,
                        name: format!("f{first}"),
                        ino: 100 + first,
                        mode: 0o644,
                        uid: 0,
                        gid: 0,
                        time_ns: 1,
                    },
                    LogRecord::Completed {
                        rid: Rid {
                            node: 2,
                            incarnation: 1,
                            seq: first,
                        },
                    },
                ],
                origin: (0, 0),
            },
            class: RowCommit::ROOT_GROUP,
            rid: None,
            op: None,
            lock_tag: Default::default(),
        }
    }

    fn firsts(meta: &Meta) -> Vec<u64> {
        meta.member_copy_rows(1)
            .unwrap()
            .map(|(_, rows)| rows.iter().map(|r| r.tx.first).collect())
            .unwrap_or_default()
    }

    /// An own ship (`own: true`, as `member_cover_shipped_tx` runs it) of a
    /// higher identity, `TailOf(1, 3)`, ahead of a deferred lower one keeps
    /// this node's copy of the lower one: nothing names it, the log has not
    /// decided its rid. The same at a claimant's gate (a marker, `own:
    /// false`) over the fact an earlier claimant's re-ship left (chain A, B,
    /// C): the rows the gate just kept survive its pass.
    #[test]
    fn a_higher_identity_shipped_first_keeps_the_copy_of_a_deferred_one() {
        for own in [true, false] {
            let meta = Meta::open_in_memory().unwrap();
            let mut tx = meta.db.write_tx();
            for first in [2, 3] {
                assert!(put_row_tx(&mut tx, &meta, 1, &create_row(first)).unwrap());
            }
            tx.commit().unwrap();
            let named = [LogRecord::TailOf {
                epoch: 1,
                jseq: 3,
                last: 3,
            }];
            let marker = [LogRecord::TailFollowsThrough {
                prev_epoch: 1,
                through: 3,
            }];
            let mut tx = meta.db.write_tx();
            let records: &[LogRecord] = if own {
                &named
            } else {
                note_log_tail_tx(&mut tx, &meta, 2, &named, None).unwrap();
                &marker
            };
            member_rules_tx(
                &mut tx,
                &meta,
                &Facts {
                    epoch: 2,
                    through: 0,
                    rows: &[],
                    records: if own { &named } else { records },
                    first_of_epoch: !own,
                    own,
                },
            )
            .unwrap();
            tx.commit().unwrap();
            assert_eq!(firsts(&meta), [2], "own: {own}");
        }
    }
}
