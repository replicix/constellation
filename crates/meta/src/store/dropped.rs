//! What the log says of the changes that a `repair drop-held` took out
//! (`LogRecord::DropHeld`): which stored rows are theirs, and the writer's side.
//!
//! # Which row was dropped
//!
//! The record names each change by the number of its row and by its request. The number
//! alone does not name it: a root that lost its last writes in a power cut gives their
//! numbers again, and a member may still have the rows of before. So a row is asked for
//! as a whole ([`drop_says_tx`]).
//!
//! # The writer's side
//!
//! An operator drops a held write whose content the dropper cannot find. The writer
//! may be away and still have it. When it is back, its log names the write
//! (`LogRecord::DropHeld`). From then on the write must not run again: the file may
//! have other content by now, or another file its name. But the writer's store is
//! the only place that names the content. So the write goes into the replay queue as
//! refused, and the drain makes the usual conflict copy, once the log refused its rid.
//!
//! The writer can hold the write in several places: its queue, its stream, a member
//! copy, a row that it streamed. [`keep_tx`] is asked at each, and keeps one entry for
//! all of them.
//!
//! The rows that a drop rolls back and that do not name the lost content are the
//! dropper's to run again.

use super::backup::BackupTx;
use super::held::names_any;
use super::inbox::{completed_outcome_tx, CompletedOutcome};
use super::member::{self, MemberTx};
use super::{aside, misc, spec, Meta};
use crate::error::MetaError;
use crate::mutate::MutateOp;
use crate::record::LogRecord;
use crate::rid::Rid;
use constellation_fs_core::{ChunkInfo, Ino, Manifest};
use fjall::{Readable, SingleWriterWriteTx};
use replicix_chunkfmt::ChunkHash;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::sync::atomic::Ordering;

/// The rows below are kept for ever, a few bytes for each dropped change, and a commit
/// carries them (`facts::CARRIED`).
///
/// A number, `(epoch, first journal seq)` of a row -> what drops said of it ([`Numbers`]).
const NUMBER: &[u8] = b"retired:";
/// A request -> the places in the log's order of the drops that took it out.
const REQUEST: &[u8] = b"dropped_rid/";
/// The place of a drop -> what it gave up ([`GaveUp`]).
const DROP: &[u8] = b"dropped_at/";
/// This node's own: the entry for its copy of the request was queued.
const KEPT: &[u8] = b"dropped_kept/";

/// `(epoch, journal seq)`: a row's number, or a drop record's.
pub(crate) type Place = (u64, u64);

fn place_key(prefix: &[u8], (epoch, jseq): Place) -> Vec<u8> {
    [prefix, &epoch.to_be_bytes(), &jseq.to_be_bytes()].concat()
}

fn rid_key(prefix: &[u8], rid: Rid) -> Vec<u8> {
    [prefix, &rid.to_key()[..]].concat()
}

/// What drops said of a number.
#[derive(Serialize, Deserialize)]
struct Numbers {
    /// The last number of the transaction.
    last: u64,
    /// The requests named for it.
    requests: Vec<Option<Rid>>,
}

/// The content of `ino` that a drop gave up.
#[derive(Serialize, Deserialize)]
struct GaveUp {
    ino: Ino,
    lost: BTreeSet<ChunkHash>,
}

impl GaveUp {
    /// Whether `records` surely write what was given up. (A chunk map that is an object of
    /// its own does not tell.)
    fn is_written_by(&self, records: &[LogRecord]) -> bool {
        let writes = records.iter().flat_map(LogRecord::manifests);
        writes.filter(|named| named.ino == self.ino).any(|named| {
            let map = Manifest::decode(named.manifest).map(|m| m.chunks);
            matches!(map, Ok(ChunkInfo::Inline(chunks))
                if chunks.values().any(|chunk| self.lost.contains(chunk)))
        })
    }
}

fn gave_up_at(r: &impl Readable, meta: &Meta, drop: Place) -> Result<GaveUp, MetaError> {
    read(r, meta, &place_key(DROP, drop))?
        .ok_or_else(|| MetaError::Invalid(format!("the drop at {drop:?} says nothing")))
}

/// What the drops in the log say of a stored row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DropSays {
    Nothing,
    /// Its change was dropped.
    Dropped,
    /// Its number was, but for another change, or nobody can tell: the row may hold the
    /// only copy of a change that a program was told of.
    AnotherChange,
}

/// The one question to ask of a row before it goes into the log or stays out of it as
/// dropped. `first..=last`: its numbers in `epoch`'s journal, unless its `TailOf` says others.
/// `rid`: its request, where the store keeps it beside the records.
pub(crate) fn drop_says_tx(
    r: &impl Readable,
    meta: &Meta,
    epoch: u64,
    (first, last): (u64, u64),
    rid: Option<Rid>,
    records: &[LogRecord],
) -> Result<DropSays, MetaError> {
    if records.is_empty() || !meta.any_retired.load(Ordering::Relaxed) {
        return Ok(DropSays::Nothing);
    }
    let at = member::tail_identity(records).unwrap_or((epoch, first));
    let last = spec::named_last(records).map_or(last, |(_, last)| last);
    // (Also a row that only shares some of the numbers: they were given twice.)
    let named = numbers_in(r, meta, at.0, (at.1, last))?.map(|(_, numbers)| numbers.requests);
    if let Some(rid) = rid.or_else(|| spec::completed_rid(records)) {
        if named.iter().flatten().any(|named| *named == Some(rid)) {
            return Ok(DropSays::Dropped);
        }
        // Under another number: a row from before the drop, or the lost write itself. The
        // rest of what a drop takes out the dropper runs again, under the same request, once
        // the log has the drop.
        let drops: Option<Vec<Place>> = read(r, meta, &rid_key(REQUEST, rid))?;
        // (`at <= drop` is the order in time also in an S3 outage, in which the hold can pass
        // from epoch 5 to 6 and back to 5: a node gives it away only with an empty journal,
        // and nothing leaves a journal in an outage. So one that decided a drop keeps the
        // hold, and what comes after it is in its epoch or a later one.)
        for drop in drops.into_iter().flatten() {
            if at <= drop || gave_up_at(r, meta, drop)?.is_written_by(records) {
                return Ok(DropSays::Dropped);
            }
        }
    }
    Ok(match named {
        Some(_) => DropSays::AnotherChange,
        None => DropSays::Nothing,
    })
}

/// [`drop_says_tx`] for a row of a copy of `epoch`'s journal.
pub(crate) fn row_says_tx(
    r: &impl Readable,
    meta: &Meta,
    epoch: u64,
    row: &MemberTx,
) -> Result<DropSays, MetaError> {
    let numbers = (row.tx.first, row.tx.last);
    drop_says_tx(r, meta, epoch, numbers, row.rid, &row.tx.records)
}

/// A copy of `row`, of `epoch`'s journal, goes, or is not taken, because of what a drop
/// says of it: this node's own lost write stays as a conflict copy, another change is
/// kept aside.
pub(crate) fn row_goes_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    epoch: u64,
    row: &MemberTx,
    says: DropSays,
) -> Result<(), MetaError> {
    match says {
        DropSays::Nothing => Ok(()),
        DropSays::Dropped => keep_row_tx(tx, meta, row),
        DropSays::AnotherChange => {
            let why = aside::Why::LeftOut(&Default::default());
            aside::judge_tx(tx, meta, epoch, row, why)
        }
    }
}

/// `txs`, rows of `epoch`'s journal that come in, with a hole of the same span for each
/// that a drop names (the copy stays contiguous). `None`: there is none.
pub(crate) fn without_dropped_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    epoch: u64,
    txs: &[BackupTx],
) -> Result<Option<Vec<BackupTx>>, MetaError> {
    let mut out: Option<Vec<BackupTx>> = None;
    for (i, t) in txs.iter().enumerate() {
        let says = drop_says_tx(&*tx, meta, epoch, (t.first, t.last), None, &t.records)?;
        if says == DropSays::Nothing {
            continue;
        }
        row_goes_tx(tx, meta, epoch, &MemberTx::from_backup(t.clone()), says)?;
        out.get_or_insert_with(|| txs.to_vec())[i].records = Vec::new();
    }
    Ok(out)
}

/// Every copy of a dropped change that this node holds becomes a hole, whatever number it
/// has there.
pub(crate) fn hole_dropped_tx(tx: &mut SingleWriterWriteTx, meta: &Meta) -> Result<(), MetaError> {
    member::hole_dropped_tx(tx, meta)?;
    super::backup::hole_dropped_tx(tx, meta)
}

/// The last dropped transaction with a number in `first..=last`: its first number, and
/// what drops said of it.
///
/// The last one is enough: no dropped range lies inside another. A drop is synced before
/// anybody hears of it, so a power cut takes no number below its own back, and none of these
/// is given a second time in that epoch.
fn numbers_in(
    r: &impl Readable,
    meta: &Meta,
    epoch: u64,
    (first, last): (u64, u64),
) -> Result<Option<(u64, Numbers)>, MetaError> {
    let upto = place_key(NUMBER, (epoch, 0))..=place_key(NUMBER, (epoch, last));
    let Some(guard) = r.range(&meta.local, upto).next_back() else {
        return Ok(None);
    };
    let (k, v) = guard.into_inner()?;
    let (_, dropped) = number_of(&k)?;
    let numbers = numbers_from(dropped, &v)?;
    Ok((first <= numbers.last).then_some((dropped, numbers)))
}

/// The value of the row of the number `first`. One without a value, from before these were
/// kept: nobody can tell the request, and only the first number is known.
fn numbers_from(first: u64, v: &[u8]) -> Result<Numbers, MetaError> {
    if v.is_empty() {
        return Ok(Numbers {
            last: first,
            requests: vec![None],
        });
    }
    Ok(crate::record::from_bytes_exact(v)?)
}

/// The number in a key of [`NUMBER`].
fn number_of(k: &[u8]) -> Result<Place, MetaError> {
    let number = k.strip_prefix(NUMBER).and_then(|k| k.split_at_checked(8));
    let read = |b: &[u8]| Some(u64::from_be_bytes(b.try_into().ok()?));
    number
        .and_then(|(epoch, first)| Some((read(epoch)?, read(first)?)))
        .ok_or_else(|| MetaError::Invalid("the key of a dropped number".into()))
}

fn read<T: serde::de::DeserializeOwned>(
    r: &impl Readable,
    meta: &Meta,
    key: &[u8],
) -> Result<Option<T>, MetaError> {
    match r.get(&meta.local, key)? {
        Some(v) => Ok(Some(crate::record::from_bytes_exact(&v)?)),
        None => Ok(None),
    }
}

/// Drops said `said` of the number `number`.
fn note_number_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    number: Place,
    said: Numbers,
) -> Result<(), MetaError> {
    let key = place_key(NUMBER, number);
    let mut all = match tx.get(&meta.local, &key)? {
        Some(v) => numbers_from(number.1, &v)?,
        None => Numbers {
            last: number.1,
            requests: Vec::new(),
        },
    };
    all.last = all.last.max(said.last);
    for rid in said.requests {
        if !all.requests.contains(&rid) {
            all.requests.push(rid);
        }
    }
    tx.insert(&meta.local, key, postcard::to_allocvec(&all)?);
    Ok(())
}

/// Add `item` to the list at `key`.
fn add_tx<T: Serialize + serde::de::DeserializeOwned + PartialEq>(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    key: Vec<u8>,
    item: T,
) -> Result<(), MetaError> {
    let mut all: Vec<T> = read(&*tx, meta, &key)?.unwrap_or_default();
    if !all.contains(&item) {
        all.push(item);
        tx.insert(&meta.local, key, postcard::to_allocvec(&all)?);
    }
    Ok(())
}

/// A drop in the log.
pub(crate) struct Drop<'a> {
    /// The last number that it had when the dropper wrote it, also in the segment of a later
    /// root.
    at: Place,
    record: &'a LogRecord,
    /// `LogRecord::DropHeldSpans`.
    spans: &'a [(Place, u64)],
}

/// The drops among `records`, whose numbers in `epoch`'s journal are `rows`.
///
/// # Errors
/// A drop without a number: with a guessed one, later rows of the same requests would count
/// as dropped.
pub(crate) fn drops_of<'a>(
    epoch: u64,
    rows: &[u64],
    records: &'a [LogRecord],
) -> Result<Vec<Drop<'a>>, MetaError> {
    let before = |i: usize| i.checked_sub(1).map(|i| &records[i]);
    records
        .iter()
        .enumerate()
        .filter(|(_, rec)| matches!(rec, LogRecord::DropHeld { .. }))
        .map(|(i, record)| {
            let (last, spans): (_, &[_]) = match records.get(i + 1) {
                Some(LogRecord::DropHeldSpans { spans }) => (i + 1, spans),
                _ => (i, &[]),
            };
            let at = match (before(i), rows.get(last)) {
                (Some(LogRecord::TailOf { epoch, last, .. }), _) => (*epoch, *last),
                (_, Some(row)) => (epoch, *row),
                (_, None) => {
                    return Err(MetaError::Invalid(
                        "a segment has a dropped change without the number of its row".into(),
                    ))
                }
            };
            Ok(Drop { at, record, spans })
        })
        .collect()
}

/// `drops` are in the log: from here on [`drop_says_tx`] knows the changes they took out.
pub(crate) fn note_drops_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    drops: &[Drop<'_>],
) -> Result<(), MetaError> {
    for Drop { at, record, spans } in drops {
        let LogRecord::DropHeld {
            ino,
            chunks,
            rolled_back,
            queued,
            ..
        } = record
        else {
            continue;
        };
        let gave_up = GaveUp {
            ino: *ino,
            lost: chunks.iter().copied().collect(),
        };
        let stored = postcard::to_allocvec(&gave_up)?;
        tx.insert(&meta.local, place_key(DROP, *at), stored);
        for (number, rid) in rolled_back {
            let span = spans.iter().find(|(first, _)| first == number);
            let said = Numbers {
                last: span.map_or(number.1, |(_, last)| *last),
                requests: vec![*rid],
            };
            note_number_tx(tx, meta, *number, said)?;
        }
        let rids = rolled_back.iter().filter_map(|(_, rid)| *rid);
        for rid in rids.chain(queued.iter().copied()) {
            add_tx(tx, meta, rid_key(REQUEST, rid), *at)?;
        }
        meta.any_retired.store(true, Ordering::Relaxed);
    }
    Ok(())
}

/// [`note_drops_tx`], and what follows from it for the rows that this node holds.
pub(crate) fn apply_drops_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    drops: &[Drop<'_>],
) -> Result<(), MetaError> {
    note_drops_tx(tx, meta, drops)?;
    keep_what_is_held_tx(tx, meta)?;
    hole_dropped_tx(tx, meta)
}

/// The same for the drops in a log that `side` was rebuilt from.
pub(crate) fn adopt_drops_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    side_snap: &impl Readable,
    side: &Meta,
) -> Result<(), MetaError> {
    for guard in side_snap.prefix(&side.local, DROP) {
        let (k, v) = guard.into_inner()?;
        tx.insert(&meta.local, k.to_vec(), v.to_vec());
    }
    for guard in side_snap.prefix(&side.local, NUMBER) {
        let (k, v) = guard.into_inner()?;
        let number = number_of(&k)?;
        note_number_tx(tx, meta, number, numbers_from(number.1, &v)?)?;
        meta.any_retired.store(true, Ordering::Relaxed);
    }
    for guard in side_snap.prefix(&side.local, REQUEST) {
        let (k, v) = guard.into_inner()?;
        for at in crate::record::from_bytes_exact::<Vec<Place>>(&v)? {
            add_tx(tx, meta, k.to_vec(), at)?;
        }
        meta.any_retired.store(true, Ordering::Relaxed);
    }
    keep_what_is_held_tx(tx, meta)
}

#[cfg(test)]
impl Meta {
    /// The log has a drop of `rid` under `number`, and this node's copies go.
    pub(crate) fn test_drop_number(&self, number: Place, rid: Option<Rid>) {
        self.test_drop_numbers(number, number.1, rid);
    }

    /// The same for a change that had the numbers up to `last`.
    fn test_drop_numbers(&self, number: Place, last: u64, rid: Option<Rid>) {
        let record = LogRecord::DropHeld {
            ino: 1,
            chunks: Vec::new(),
            rolled_back: vec![(number, rid)],
            fills: Vec::new(),
            queued: Vec::new(),
        };
        let mut tx = self.db.write_tx();
        let drop = Drop {
            at: (number.0, number.1 + 1000),
            record: &record,
            spans: &[(number, last)],
        };
        apply_drops_tx(&mut tx, self, &[drop]).unwrap();
        tx.commit().unwrap();
    }
}

impl Meta {
    /// Whether the log holds a drop, from the store (open).
    pub(crate) fn refresh_retired_flag(&self) -> Result<(), MetaError> {
        let r = self.db.read_tx();
        let any = [NUMBER, DROP]
            .iter()
            .any(|prefix| r.prefix(&self.local, prefix).next().is_some());
        self.any_retired.store(any, Ordering::Relaxed);
        Ok(())
    }

    /// Whether the change of `row`, of `epoch`'s journal, was dropped: it never goes into
    /// the log.
    ///
    /// # Errors
    /// What the log said cannot be read.
    pub fn row_dropped(&self, epoch: u64, row: &BackupTx) -> Result<bool, MetaError> {
        super::read_faults::check("retired row")?;
        let r = self.db.read_tx();
        let says = drop_says_tx(&r, self, epoch, (row.first, row.last), None, &row.records)?;
        Ok(says == DropSays::Dropped)
    }

    /// The numbers of the dropped transaction that has the number `seq` of `epoch`'s
    /// journal: nothing of them is missing from the log.
    ///
    /// # Errors
    /// What the log said cannot be read.
    pub fn dropped_span(&self, epoch: u64, seq: u64) -> Result<Option<(u64, u64)>, MetaError> {
        super::read_faults::check("dropped span")?;
        if !self.any_retired.load(Ordering::Relaxed) {
            return Ok(None);
        }
        let there = numbers_in(&self.db.read_tx(), self, epoch, (seq, seq))?;
        Ok(there.map(|(first, numbers)| (first, numbers.last)))
    }

    /// Whether a drop named the number `(epoch, jseq)`, for whatever change.
    #[cfg(any(test, feature = "test-util"))]
    pub fn number_dropped_for_tests(&self, epoch: u64, jseq: u64) -> bool {
        let key = place_key(NUMBER, (epoch, jseq));
        self.db.read_tx().get(&self.local, key).unwrap().is_some()
    }
}

/// [`keep_tx`] for the queue, the member copies, and what a holder streamed back to
/// this node.
pub(crate) fn keep_what_is_held_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
) -> Result<(), MetaError> {
    if !meta.any_retired.load(Ordering::Relaxed) {
        return Ok(());
    }
    for queued in spec::read_queue(&*tx, meta)? {
        if queued.refused.is_none() && !queued.is_await_retry() && queued.source.is_none() {
            keep_tx(tx, meta, Some(queued.queue_seq), queued.rid, &queued.op)?;
        }
    }
    for row in member::rows_with_records(&*tx, meta)? {
        keep_row_tx(tx, meta, &row)?;
    }
    for (origin, rid, op) in spec::own_streamed(&*tx, meta)? {
        keep_tx(tx, meta, Some(origin), rid, &op)?;
    }
    Ok(())
}

/// [`keep_tx`] for a stored row.
fn keep_row_tx(tx: &mut SingleWriterWriteTx, meta: &Meta, row: &MemberTx) -> Result<(), MetaError> {
    let Some(rid) = row.rid.or_else(|| spec::completed_rid(&row.tx.records)) else {
        return Ok(());
    };
    let op = (row.op.clone()).or_else(|| spec::derive_replay_op(&row.tx.records));
    if let Some(op) = op {
        keep_tx(tx, meta, None, rid, &op)?;
    }
    Ok(())
}

/// Whether `op`, a change `rid` of this node that leaves the place where it was held,
/// is a write whose content a drop in the log gave up. Then its refused entry is in
/// the queue, or its copy was made: the caller must not let it run again.
/// `at`: its place in the queue, if it has one.
pub(crate) fn keep_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    at: Option<u64>,
    rid: Rid,
    op: &MutateOp,
) -> Result<bool, MetaError> {
    if !matches!(op, MutateOp::SetManifest { .. } | MutateOp::Publish { .. }) {
        return Ok(false);
    }
    let drops: Option<Vec<Place>> = read(&*tx, meta, &rid_key(REQUEST, rid))?;
    let mut found = None;
    for at in drops.into_iter().flatten() {
        let dropped = gave_up_at(&*tx, meta, at)?;
        let named = op
            .manifests()
            .find(|named| named.ino == dropped.ino && names_any(named.manifest, &dropped.lost));
        if let Some(named) = named {
            found = Some((named.manifest.to_vec(), dropped));
            break;
        }
    }
    let Some((manifest, dropped)) = found else {
        return Ok(false);
    };
    // (The dropper's own writes are refused by the drop itself.)
    if rid.node != super::prefix_of(&*tx, &meta.local)? || meta.drop_plan_names_rid(rid) {
        return Ok(false);
    }
    let kept = rid_key(KEPT, rid);
    if tx.get(&meta.local, &kept)?.is_some() {
        return Ok(true);
    }
    // (A successor had the write, and it is in the log.)
    let outcome = completed_outcome_tx(&*tx, meta, rid)?;
    if matches!(outcome, Some(CompletedOutcome::Executed { position: 0 })) {
        return Ok(false);
    }
    let GaveUp { ino, mut lost } = dropped;
    lost.extend(misc::pending_for_ino_tx(&*tx, meta, ino)?);
    tx.insert(&meta.local, kept, Vec::new());
    let queue = spec::read_queue(&*tx, meta)?;
    let queued = || queue.iter().filter(|queued| queued.rid == rid);
    if queued().any(|queued| queued.refused.is_some()) {
        return Ok(true);
    }
    let at = match at.or_else(|| queued().next().map(|queued| queued.queue_seq)) {
        Some(at) => at,
        None => spec::next_spec_seq_tx(tx, &meta.local)?,
    };
    let refusal = spec::Refusal {
        reason: format!("dropped by `constellation repair drop-held {ino}` on another node"),
        ts_unix: constellation_fs_core::types::now_ns() / 1_000_000_000,
    };
    spec::refuse_queued_tx(tx, meta, at, rid, op.clone(), refusal, true)?;
    let given_up = spec::GivenUp {
        manifest,
        lost: lost.into_iter().collect(),
    };
    spec::put_given_up_tx(tx, meta, at, &given_up)?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::facts::tests::{from_hex, load, publish};

    fn rid(seq: u64) -> Rid {
        Rid {
            node: 1,
            incarnation: 1,
            seq,
        }
    }

    fn row(name: &str, request: Option<u64>) -> Vec<LogRecord> {
        let create = LogRecord::Create {
            parent: 1,
            name: name.into(),
            ino: 100,
            mode: 0o644,
            uid: 0,
            gid: 0,
            time_ns: 1,
        };
        let done = request.map(|seq| LogRecord::Completed { rid: rid(seq) });
        [create].into_iter().chain(done).collect()
    }

    fn says(meta: &Meta, at: Place, records: &[LogRecord]) -> DropSays {
        drop_says_tx(&meta.db.read_tx(), meta, at.0, (at.1, at.1), None, records).unwrap()
    }

    /// 4 to 5 were dropped. A row that shares one of them had its number given twice.
    #[test]
    fn all_numbers_of_a_dropped_change_are_known() {
        let meta = Meta::open_in_memory().unwrap();
        meta.test_drop_numbers((1, 4), 5, Some(rid(7)));
        let loaded = load(0, publish(&meta, None).as_ref());
        for meta in [&meta, &loaded] {
            let span = |seq| meta.dropped_span(1, seq).unwrap();
            assert_eq!(
                [3, 4, 5, 6].map(span),
                [None, Some((4, 5)), Some((4, 5)), None]
            );
            assert_eq!(meta.dropped_span(2, 4).unwrap(), None);
            let r = meta.db.read_tx();
            for (first, last, want) in [
                (2, 3, DropSays::Nothing),
                (3, 4, DropSays::AnotherChange),
                (5, 6, DropSays::AnotherChange),
                (6, 7, DropSays::Nothing),
            ] {
                let b = row("b", Some(8));
                let says = drop_says_tx(&r, meta, 1, (first, last), None, &b).unwrap();
                assert_eq!(says, want, "{first}..={last}");
            }
        }
    }

    /// What the log's drop at 1007 says, here and on a replica that is loaded from a
    /// checkpoint. It named the change 7 under the number 3 of epoch 1, and at number 4 one
    /// whose request it did not know.
    #[test]
    fn a_row_is_known_by_its_request_and_its_place() {
        let meta = Meta::open_in_memory().unwrap();
        meta.test_drop_number((1, 7), Some(rid(7)));
        meta.test_drop_number((1, 4), None);
        let loaded = load(0, publish(&meta, None).as_ref());
        let tail_of = |jseq, records: Vec<LogRecord>| {
            let from = LogRecord::TailOf {
                epoch: 1,
                jseq,
                last: jseq + 1,
            };
            [vec![from], records].concat()
        };
        for meta in [&meta, &loaded] {
            for (at, records, want) in [
                ((1, 7), row("a", Some(7)), DropSays::Dropped),
                // Under another number, that of an earlier process or epoch.
                ((1, 5), row("a", Some(7)), DropSays::Dropped),
                ((1, 1007), row("a", Some(7)), DropSays::Dropped),
                ((2, 9), tail_of(5, row("a", Some(7))), DropSays::Dropped),
                // Run again, once the log had the drop.
                ((1, 1008), row("a", Some(7)), DropSays::Nothing),
                ((2, 1), row("a", Some(7)), DropSays::Nothing),
                ((1, 7), row("b", Some(8)), DropSays::AnotherChange),
                ((1, 7), row("b", None), DropSays::AnotherChange),
                ((1, 4), row("b", Some(8)), DropSays::AnotherChange),
                ((1, 5), row("b", Some(8)), DropSays::Nothing),
                ((2, 7), row("b", Some(8)), DropSays::Nothing),
            ] {
                assert_eq!(says(meta, at, &records), want, "{at:?} {records:?}");
            }
        }
    }

    /// The lost write is known by its content under any number, for it never runs again. The
    /// same content that another request writes to the file is another change.
    #[test]
    fn another_request_may_write_the_content_that_was_dropped() {
        let chunk = ChunkHash::of(b"gone");
        let write = |request| {
            let manifest = Manifest {
                layout: replicix_chunkfmt::ChunkLayout::new(4096),
                file_len: 4,
                chunks: ChunkInfo::Inline([(0, chunk)].into_iter().collect()),
            };
            let write = LogRecord::WriteManifest {
                ino: 1,
                base_manifest: None,
                manifest: manifest.encode(),
                size: 4,
                time_ns: 1,
                mtime_ns: 1,
            };
            vec![write, LogRecord::Completed { rid: rid(request) }]
        };
        let copy = |first, request| BackupTx {
            first,
            last: first + 1,
            records: write(request),
            origin: (0, 0),
        };
        let meta = Meta::open_in_memory().unwrap();
        let rows = [copy(1, 7), copy(3, 7), copy(5, 8)];
        meta.backup_append(1, &rows).unwrap();
        let drop = LogRecord::DropHeld {
            ino: 1,
            chunks: vec![chunk],
            rolled_back: vec![((1, 1), Some(rid(7)))],
            fills: Vec::new(),
            queued: Vec::new(),
        };
        let mut tx = meta.db.write_tx();
        apply_drops_tx(&mut tx, &meta, &drops_of(1, &[2], &[drop]).unwrap()).unwrap();
        tx.commit().unwrap();
        let left = meta.backup_tail(1).unwrap();
        let left: Vec<_> = left
            .iter()
            .map(|t| (t.first, !t.records.is_empty()))
            .collect();
        assert_eq!(left, [(1, false), (3, false), (5, true)]);
        assert_eq!(meta.kept_aside_count().unwrap(), 0);
    }

    /// The stored forms of a number, in a store and in a checkpoint of it: the one from before
    /// the request was kept, a row without a value, and today's, byte for byte.
    #[test]
    fn the_stored_forms_of_a_dropped_number_are_read() {
        let today = [4, 1, 1, 1, 1, 7];
        for (stored, of_7) in [
            (&[][..], DropSays::AnotherChange),
            (&today, DropSays::Dropped),
        ] {
            let dir = tempfile::tempdir().unwrap();
            {
                let meta = Meta::open(dir.path()).unwrap();
                let mut tx = meta.db.write_tx();
                tx.insert(&meta.local, place_key(NUMBER, (1, 4)), stored);
                tx.commit().unwrap();
            }
            let meta = Meta::open(dir.path()).unwrap();
            let loaded = load(0, publish(&meta, None).as_ref());
            for meta in [&meta, &loaded] {
                assert_eq!(says(meta, (1, 4), &row("a", Some(7))), of_7);
                let b = row("b", Some(8));
                assert_eq!(says(meta, (1, 4), &b), DropSays::AnotherChange);
                assert_eq!(says(meta, (1, 5), &b), DropSays::Nothing);
                assert_eq!(meta.dropped_span(1, 4).unwrap(), Some((4, 4)));
                assert_eq!(meta.dropped_span(1, 5).unwrap(), None);
            }
        }
        let meta = Meta::open_in_memory().unwrap();
        meta.test_drop_number((1, 4), Some(rid(7)));
        let written = meta
            .db
            .read_tx()
            .get(&meta.local, place_key(NUMBER, (1, 4)));
        assert_eq!(&written.unwrap().unwrap()[..], today);
    }

    /// Rows that the version before wrote: what its drop of three changes left, and a change
    /// that it had kept aside under a number that a drop had named for another one.
    #[test]
    fn what_the_version_before_stored_is_read() {
        let dir = tempfile::tempdir().unwrap();
        {
            let meta = Meta::open(dir.path()).unwrap();
            let mut tx = meta.db.write_tx();
            for first in ["03", "05", "07"] {
                let key = format!("726574697265643a000000000000000100000000000000{first}");
                tx.insert(&meta.local, from_hex(&key), Vec::new());
            }
            let key = "00000000000000010000000000000003\
                       3df04f372e19f68fba48e0e8feb453689a296e7d0636a6b5afc5221a0c1c54be";
            let entry = "019ef2c4bad86800010303020101016467a403000002110201030000000001000000";
            tx.insert(&meta.kept_aside, from_hex(key), from_hex(entry));
            tx.commit().unwrap();
        }
        let meta = Meta::open(dir.path()).unwrap();
        let loaded = load(0, publish(&meta, None).as_ref());
        for meta in [&meta, &loaded] {
            for first in [3, 5, 7] {
                let says = says(meta, (1, first), &row("a", Some(7)));
                assert_eq!(says, DropSays::AnotherChange, "{first}");
            }
            assert_eq!(says(meta, (1, 9), &row("a", Some(7))), DropSays::Nothing);
        }
        meta.judge_kept_aside().unwrap();
        let kept = meta.kept_aside().unwrap();
        assert_eq!(kept.iter().map(|e| e.first).collect::<Vec<_>>(), [3]);

        // The record of that drop, in the log.
        let record = from_hex(
            "1b8088808080200160cab5f9ced81f5890d6c6daee6ad18f28e5b9388a7241e3dc79b7e9723a98ec\
             030103000105010101070107010101080000",
        );
        let record = LogRecord::from_postcard(&record).unwrap();
        let meta = Meta::open_in_memory().unwrap();
        meta.apply_segment_rows(1, 1, 9, &[9], &[], &[record], &Default::default())
            .unwrap();
        assert_eq!(says(&meta, (1, 5), &row("a", Some(7))), DropSays::Dropped);
        assert_eq!(says(&meta, (1, 3), &row("a", Some(7))), DropSays::Dropped);
        let other = row("b", Some(9));
        assert_eq!(says(&meta, (1, 3), &other), DropSays::AnotherChange);
    }

    /// A stream's number is an index, and the record has the lowest one that it takes out:
    /// only the number and the request count. The log's index passes the rows then.
    #[test]
    fn a_dropped_row_of_a_stream_goes_and_one_that_nobody_can_tell_is_kept() {
        let gen = 5;
        for (dropped, kept) in [(Some(rid(7)), 0), (Some(rid(8)), 1), (None, 1)] {
            let meta = Meta::open_in_memory().unwrap();
            let row = super::super::DelegateTx {
                idx: 2,
                rid: Some(rid(7)),
                records: row("a", None),
                deps: crate::session::Position::ZERO,
            };
            meta.deleg_backup_append(gen, 0, &[row]).unwrap();
            meta.test_drop_number((super::super::backup::deleg_epoch(gen), 2), dropped);
            meta.note_log_idx(gen, 2).unwrap();
            meta.deleg_backup_clear(gen).unwrap();
            assert_eq!(meta.kept_aside_count().unwrap(), kept, "{dropped:?}");
        }
    }

    /// A drop whose row has no number is not guessed at: the segment is not applied.
    #[test]
    fn a_drop_without_a_number_is_an_error() {
        let drop = drop_of(1, ChunkHash::of(b"gone"), (1, 1));
        let segment = [row("a", Some(8)), vec![drop]].concat();
        assert!(drops_of(1, &[1, 2, 3], &segment).is_ok());
        assert!(drops_of(1, &[1, 2], &segment).is_err());
    }

    /// The write `rid(7)` of `chunk` to `ino`.
    fn lost_write(ino: Ino, chunk: ChunkHash) -> Vec<LogRecord> {
        let manifest = Manifest {
            layout: replicix_chunkfmt::ChunkLayout::new(4096),
            file_len: 4,
            chunks: ChunkInfo::Inline([(0, chunk)].into_iter().collect()),
        };
        let write = LogRecord::WriteManifest {
            ino,
            base_manifest: None,
            manifest: manifest.encode(),
            size: 4,
            time_ns: 1,
            mtime_ns: 1,
        };
        vec![write, LogRecord::Completed { rid: rid(7) }]
    }

    /// The drop of `chunk` in `ino`, which names `rid(7)` under `number`.
    fn drop_of(ino: Ino, chunk: ChunkHash, number: Place) -> LogRecord {
        LogRecord::DropHeld {
            ino,
            chunks: vec![chunk],
            rolled_back: vec![(number, Some(rid(7)))],
            fills: Vec::new(),
            queued: Vec::new(),
        }
    }

    fn apply(meta: &Meta, rows: &[u64], log: &[LogRecord]) {
        let mut tx = meta.db.write_tx();
        apply_drops_tx(&mut tx, meta, &drops_of(1, rows, log).unwrap()).unwrap();
        tx.commit().unwrap();
    }

    /// The requests whose content becomes a conflict copy.
    fn copies(meta: &Meta) -> Vec<Rid> {
        let queue = meta.pending_replays().unwrap().into_iter();
        let refused = queue.filter(|queued| queued.refused.is_some());
        refused.map(|queued| queued.rid).collect()
    }

    /// A write is taken along by the drop of another file and run again; then a second drop
    /// takes it for its own content. The writer is back after both. Its copy is made.
    #[test]
    fn the_writer_keeps_its_content_if_the_second_drop_gave_it_up() {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_node_prefix(1).unwrap();
        let (mine, other) = (ChunkHash::of(b"mine"), ChunkHash::of(b"other"));
        let row = BackupTx {
            first: 1,
            last: 2,
            records: lost_write(9, mine),
            origin: (0, 0),
        };
        meta.backup_append(1, &[row]).unwrap();
        let log = [drop_of(8, other, (1, 1)), drop_of(9, mine, (1, 5))];
        apply(&meta, &[4, 7], &log);
        assert_eq!(copies(&meta), [rid(7)]);
    }

    /// The writer's lost write is in its copy of a delegate's stream, and nowhere else on
    /// this node. The copy goes with the stream; the content stays as a conflict copy.
    #[test]
    fn the_writer_keeps_its_content_from_a_delegates_stream() {
        let (meta, gen) = (Meta::open_in_memory().unwrap(), 5);
        meta.set_node_prefix(1).unwrap();
        let gone = ChunkHash::of(b"gone");
        let row = super::super::DelegateTx {
            idx: 2,
            rid: Some(rid(7)),
            records: lost_write(9, gone),
            deps: crate::session::Position::ZERO,
        };
        meta.deleg_backup_append(gen, 0, &[row]).unwrap();
        let number = (super::super::backup::deleg_epoch(gen), 2);
        apply(&meta, &[4], &[drop_of(9, gone, number)]);
        meta.note_log_idx(gen, 2).unwrap();
        meta.deleg_backup_clear(gen).unwrap();
        assert_eq!(copies(&meta), [rid(7)]);
        assert_eq!(meta.kept_aside_count().unwrap(), 0);
    }

    /// A drop in the log names the number of a change that is still in this node's journal,
    /// for another request. The change does not go out, and `status` names it.
    #[test]
    fn an_own_change_under_a_dropped_number_is_named() {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_node_prefix(1).unwrap();
        meta.set_holder_epoch(1);
        let create = MutateOp::Create {
            parent: 1,
            name: "b".into(),
            ino: 100,
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        crate::execute_mutate(&meta, &create, Some(rid(8))).unwrap();
        let first = meta.journal_txs_from(1, 10).unwrap()[0].first;
        assert!(!meta.take_shippable(100).unwrap().is_empty(), "setup");
        meta.test_drop_number((1, first), Some(rid(7)));
        assert!(meta.take_shippable(100).unwrap().is_empty());
        let held = meta.held_summary().numbers_reused;
        assert_eq!(held.len(), 1);
        assert_eq!(held[&first].rid, Some(rid(8)));
        assert_eq!(held[&first].changes, ["create /b"]);
    }
}
