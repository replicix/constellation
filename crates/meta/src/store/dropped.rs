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

use super::backup::{deleg_epoch, gen_of_deleg_slot, BackupTx};
use super::held::names_any;
use super::inbox::{completed_outcome_tx, log_outcome_tx, shipped_outcome_tx, CompletedOutcome};
use super::member::{self, MemberTx};
use super::{aside, local, misc, spec, DelegateTx, Meta};
use crate::error::MetaError;
use crate::mutate::MutateOp;
use crate::record::LogRecord;
use crate::rid::Rid;
use constellation_fs_core::{ChunkInfo, Ino, Manifest};
use fjall::{Readable, SingleWriterWriteTx};
use replicix_chunkfmt::ChunkHash;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap, HashSet};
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
/// A request that a drop named -> what this node knows of its change ([`Along`]), until the
/// log has an outcome of it. Of this node only.
const ALONG: &[u8] = b"dropped_along/";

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

/// A change that a drop took out, and of which the log has no outcome yet.
#[derive(Serialize, Deserialize)]
struct Along {
    /// Of the journal, or the slot of the stream, of the node that is to run it again.
    epoch: u64,
    /// The change, if this node had a copy and it is not the lost write itself.
    row: Option<MemberTx>,
    /// It was kept aside, for the log went on without an outcome.
    named: bool,
}

fn put_along_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    rid: Rid,
    along: &Along,
) -> Result<(), MetaError> {
    let stored = postcard::to_allocvec(along)?;
    tx.insert(&meta.local, rid_key(ALONG, rid), stored);
    Ok(())
}

/// A drop took `rid` out. This node may have no copy of the change: then its request is all
/// that is known of it. `epoch`: as in [`Along`].
fn expect_outcome_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    rid: Rid,
    epoch: u64,
) -> Result<(), MetaError> {
    if tx.get(&meta.local, rid_key(ALONG, rid))?.is_some()
        || log_outcome_tx(&*tx, meta, rid)?.is_some()
        || meta.outcome_trimmed_tx(&*tx, rid)?
    {
        return Ok(());
    }
    let along = Along {
        epoch,
        row: None,
        named: false,
    };
    put_along_tx(tx, meta, rid, &along)
}

/// What a `dropped_along/` row holds, for `heal keep`: the copy of its change,
/// and whether it has been kept aside since.
pub(super) fn copy_along(value: &[u8]) -> Result<(Option<MemberTx>, bool), MetaError> {
    let along: Along = crate::record::from_bytes_exact(value)?;
    Ok((along.row, along.named))
}

#[cfg(any(test, feature = "test-util"))]
impl Meta {
    /// A change that a drop took out and of which this node kept its copy, for the tests of
    /// `heal keep`.
    pub fn keep_along_for_tests(&self, row: crate::BackupTx) -> Result<(), MetaError> {
        let row = MemberTx::from_backup(row);
        let rid = spec::completed_rid(&row.tx.records)
            .ok_or_else(|| MetaError::Invalid("a row that names no request".into()))?;
        let along = Along {
            epoch: 1,
            row: Some(row),
            named: false,
        };
        let mut tx = self.db.write_tx();
        put_along_tx(&mut tx, self, rid, &along)?;
        tx.commit()?;
        Ok(())
    }

    /// The same, of a change of which the node has only the request.
    pub fn keep_request_along_for_tests(&self, rid: Rid, named: bool) -> Result<(), MetaError> {
        let along = Along {
            epoch: 1,
            row: None,
            named,
        };
        let mut tx = self.db.write_tx();
        put_along_tx(&mut tx, self, rid, &along)?;
        tx.commit()?;
        Ok(())
    }
}

/// The changes that a drop took out and that this node still has a copy of, until each has its
/// outcome in the log or is kept aside: [`Along::epoch`] of each.
pub(crate) fn copies_that_wait(r: &impl Readable, meta: &Meta) -> Result<Vec<u64>, MetaError> {
    let mut of = Vec::new();
    if !meta.any_retired.load(Ordering::Relaxed) {
        return Ok(of);
    }
    for guard in r.prefix(&meta.local, ALONG) {
        let along: Along = crate::record::from_bytes_exact(&guard.into_inner()?.1)?;
        of.extend(along.row.map(|_| along.epoch));
    }
    Ok(of)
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
        DropSays::Dropped => {
            keep_row_tx(tx, meta, row)?;
            remember_tx(tx, meta, epoch, row)
        }
        DropSays::AnotherChange => {
            let why = aside::Why::LeftOut(&Default::default());
            aside::judge_tx(tx, meta, epoch, row, why)
        }
    }
}

/// A drop took `row` out. What it took along, the dropper runs again, but it may be gone
/// for good before that. Then this can be the last copy of a confirmed change:
/// [`settle_along_tx`]. `epoch`: as in [`Along`].
fn remember_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    epoch: u64,
    row: &MemberTx,
) -> Result<(), MetaError> {
    let Some(rid) = row.rid.or_else(|| spec::completed_rid(&row.tx.records)) else {
        return Ok(());
    };
    if !aside::could_be_missed(row) || log_outcome_tx(&*tx, meta, rid)?.is_some() {
        return Ok(());
    }
    let drops = drops_of_request(&*tx, meta, rid)?;
    if is_lost_write(&*tx, meta, &drops, &row.tx.records)? {
        return Ok(());
    }
    // (An entry is known by the request among its records.)
    let mut row = row.clone();
    if spec::completed_rid(&row.tx.records).is_none() {
        row.tx.records.push(LogRecord::Completed { rid });
    }
    #[cfg(any(test, feature = "test-util"))]
    meta.had_a_copy.lock().unwrap().insert(rid);
    let along = Along {
        epoch,
        row: Some(row),
        named: false,
    };
    put_along_tx(tx, meta, rid, &along)
}

/// The places of the drops that named `rid`.
fn drops_of_request(r: &impl Readable, meta: &Meta, rid: Rid) -> Result<Vec<Place>, MetaError> {
    Ok(read(r, meta, &rid_key(REQUEST, rid))?.unwrap_or_default())
}

/// Whether `records` surely write what one of `drops` gave up.
fn is_lost_write(
    r: &impl Readable,
    meta: &Meta,
    drops: &[Place],
    records: &[LogRecord],
) -> Result<bool, MetaError> {
    for drop in drops {
        if gave_up_at(r, meta, *drop)?.is_written_by(records) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Another node's change that was confirmed here leaves the replay queue, and nobody runs it.
/// Whether a drop named its request: then it is kept here. The queue has no place of the row, so
/// nobody can tell whether it is from before the drop or a second run that is lost now
/// ([`drop_says_tx`] would take it for the former, and let it go).
pub(crate) fn unplaced_row_goes_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    row: &MemberTx,
) -> Result<bool, MetaError> {
    let Some(rid) = spec::completed_rid(&row.tx.records) else {
        return Ok(false);
    };
    let drops = drops_of_request(&*tx, meta, rid)?;
    let Some(&(last_drop, _)) = drops.iter().max() else {
        return Ok(false);
    };
    // (If the holder of a stream is to run it again, its request waits for that stream.)
    let waits: Option<Along> = read(&*tx, meta, &rid_key(ALONG, rid))?;
    let stream = waits.filter(|along| gen_of_deleg_slot(along.epoch).is_some());
    let epoch = stream.map_or(last_drop, |along| along.epoch);
    if log_outcome_tx(&*tx, meta, rid)?.is_none() && !log_is_past_tx(&*tx, meta, epoch)? {
        remember_tx(tx, meta, epoch, row)?;
    } else if !is_lost_write(&*tx, meta, &drops, &row.tx.records)? {
        aside::keep_along_tx(tx, meta, epoch, row, &Default::default())?;
    }
    Ok(true)
}

/// Whether a drop in the log took out `t`, a row of the stream `gen`: then what it was is
/// remembered, and the caller must not keep it.
pub(crate) fn stream_row_goes_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    gen: u64,
    t: &DelegateTx,
) -> Result<bool, MetaError> {
    if t.records.is_empty() || !meta.any_retired.load(Ordering::Relaxed) {
        return Ok(false);
    }
    // (Before the log has its place, whoever takes over still counts it as a row.)
    let filled = local::is_stream_fill_tx(&*tx, meta, gen, t.idx)?;
    let in_log = super::kv_number_tx(&*tx, &meta.local, &local::deleg_log_idx_key(gen))?;
    if !filled && in_log.is_none_or(|in_log| in_log < t.idx) {
        return Ok(false);
    }
    logged_stream_row_goes_tx(tx, meta, gen, t, filled)
}

/// [`stream_row_goes_tx`] for a row whose place the log has. `filled`: a drop fills it.
///
/// The drop of the stream's holder names the row by its place in the stream. That of the root
/// names it by the number that it had in the root's journal, and says beside it which
/// places of streams it fills.
pub(crate) fn logged_stream_row_goes_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    gen: u64,
    t: &DelegateTx,
    filled: bool,
) -> Result<bool, MetaError> {
    let slot = deleg_epoch(gen);
    let row = MemberTx::from_delegate(t);
    if drop_says_tx(&*tx, meta, slot, (t.idx, t.idx), t.rid, &t.records)? == DropSays::Dropped {
        row_goes_tx(tx, meta, slot, &row, DropSays::Dropped)?;
        return Ok(true);
    }
    let Some(rid) = spec::completed_rid(&row.tx.records) else {
        return Ok(false);
    };
    if !filled {
        return Ok(false);
    }
    let drops: Option<Vec<Place>> = read(&*tx, meta, &rid_key(REQUEST, rid))?;
    let Some((epoch, _)) = drops.into_iter().flatten().max() else {
        return Ok(false);
    };
    row_goes_tx(tx, meta, epoch, &row, DropSays::Dropped)?;
    Ok(true)
}

/// [`stream_row_goes_tx`] for the copies of streams that this node holds. Those that go become
/// holes. (Now, not when the stream ends: by then the log may have trimmed their outcomes. The
/// caller has noted the places that the drops fill.)
pub(crate) fn hole_streamed_tx(tx: &mut SingleWriterWriteTx, meta: &Meta) -> Result<(), MetaError> {
    if !meta.any_retired.load(Ordering::Relaxed) {
        return Ok(());
    }
    for (gen, t) in super::backup::deleg_rows_tx(&*tx, meta)? {
        if stream_row_goes_tx(tx, meta, gen, &t)? {
            super::backup::hole_deleg_row_tx(tx, meta, gen, &t)?;
        }
    }
    Ok(())
}

/// The changes that drops took out ([`Along`]). One that the log says was executed is
/// forgotten; one that a later root refused is kept aside as refused. One that nobody here has
/// again once the log is past the journal it was in (its stream has ended, or a later epoch has
/// begun) is kept aside too, and if this node never had a copy, its request is: whoever takes
/// over after a drop names what it lacks. (It goes from there if it is run again after all.)
///
/// This reads what the store says of the log, not what just came: the caller asks after
/// every step that can bring any of it.
pub(crate) fn settle_along_tx(tx: &mut SingleWriterWriteTx, meta: &Meta) -> Result<(), MetaError> {
    if !meta.any_retired.load(Ordering::Relaxed) {
        return Ok(());
    }
    let mut waiting = Vec::new();
    for guard in tx.prefix(&meta.local, ALONG) {
        let (k, v) = guard.into_inner()?;
        let along: Along = crate::record::from_bytes_exact(&v)?;
        let rid = Rid::from_key(&k[ALONG.len()..])
            .ok_or_else(|| MetaError::Invalid("the key of a change taken along".into()))?;
        waiting.push((k.to_vec(), rid, along));
    }
    // (Read once, and only if a change needs it.)
    let mut again: Option<HashSet<Rid>> = None;
    for (key, rid, mut along) in waiting {
        let epoch = along.epoch;
        match shipped_outcome_tx(&*tx, meta, rid)? {
            Some(CompletedOutcome::Executed { .. }) => {}
            Some(CompletedOutcome::Refused { code }) => {
                if let Some(row) = &along.row {
                    let refusal = [LogRecord::Refused { rid, code }];
                    aside::keep_along_tx(tx, meta, epoch, row, &aside::Now::of(&refusal))?;
                }
            }
            // (An outcome that has not shipped is that of a second run here.)
            None if along.named
                || completed_outcome_tx(&*tx, meta, rid)?.is_some()
                || !log_is_past_tx(&*tx, meta, epoch)? =>
            {
                continue
            }
            None => {
                if again.is_none() {
                    again = Some(run_again_tx(&*tx, meta)?);
                }
                if again.as_ref().is_some_and(|again| again.contains(&rid)) {
                    continue;
                }
                match along.row.take() {
                    Some(row) => aside::keep_along_tx(tx, meta, epoch, &row, &Default::default())?,
                    None => aside::keep_request_tx(tx, meta, epoch, rid)?,
                }
                // (It stays as named: an operator who removed the entry isn't told again.)
                along.named = true;
                put_along_tx(tx, meta, rid, &along)?;
                continue;
            }
        }
        tx.remove(&meta.local, key);
    }
    Ok(())
}

/// Whether the log can bring no more rows of `epoch`'s journal, or of the stream that the
/// number stands for.
fn log_is_past_tx(r: &impl Readable, meta: &Meta, epoch: u64) -> Result<bool, MetaError> {
    if let Some(gen) = gen_of_deleg_slot(epoch) {
        let end = local::deleg_void_cut_key(gen);
        return Ok(super::kv_get_tx(r, &meta.local, &end)?.is_some());
    }
    Ok(super::applied_pos_at(r, &meta.local)?.is_some_and(|pos| epoch < pos.epoch))
}

/// The requests that this node is to run again, or of which it has a copy of a row in which
/// another node did.
fn run_again_tx(r: &impl Readable, meta: &Meta) -> Result<HashSet<Rid>, MetaError> {
    let mut rids = super::backup::tail_completes_tx(r, meta)?;
    rids.extend(spec::read_queue(r, meta)?.iter().map(|queued| queued.rid));
    let copies = member::rows_with_records(r, meta)?;
    rids.extend((copies.iter()).filter_map(|row| spec::completed_rid(&row.tx.records)));
    Ok(rids)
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
        // (The holder of a stream runs its rows again: they wait for its end.)
        let of_streams = rolled_back
            .iter()
            .filter_map(|(number, rid)| Some((number.0, (*rid)?)));
        let of_streams = of_streams.filter(|(epoch, _)| gen_of_deleg_slot(*epoch).is_some());
        let journal = rolled_back
            .iter()
            .filter(|(number, _)| gen_of_deleg_slot(number.0).is_none());
        let journal = journal
            .filter_map(|(_, rid)| *rid)
            .chain(queued.iter().copied());
        for (epoch, rid) in of_streams.chain(journal.map(|rid| (at.0, rid))) {
            expect_outcome_tx(tx, meta, rid, epoch)?;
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
    hole_dropped_tx(tx, meta)?;
    hole_streamed_tx(tx, meta)
}

/// The same for what a checkpoint or another store's log says of drops, whose records are not at
/// hand.
fn expect_outcomes_tx(tx: &mut SingleWriterWriteTx, meta: &Meta) -> Result<(), MetaError> {
    for (rid, epoch) in dropped_requests(&*tx, meta)? {
        expect_outcome_tx(tx, meta, rid, epoch)?;
    }
    Ok(())
}

/// Each request that a drop named, and what [`Along::epoch`] is for it: the slot of the stream
/// that it was a row of, else the epoch of the last drop. (Named for both: the stream while it
/// lives.)
fn dropped_requests(r: &impl Readable, meta: &Meta) -> Result<Vec<(Rid, u64)>, MetaError> {
    let mut out = Vec::new();
    for guard in r.prefix(&meta.local, REQUEST) {
        let (k, v) = guard.into_inner()?;
        let rid = Rid::from_key(&k[REQUEST.len()..])
            .ok_or_else(|| MetaError::Invalid("the key of a dropped request".into()))?;
        let at: Vec<Place> = crate::record::from_bytes_exact(&v)?;
        out.extend(at.into_iter().max().map(|(epoch, _)| (rid, epoch)));
    }
    if out.is_empty() {
        return Ok(out);
    }
    let (mut slots, mut journal) = (HashMap::new(), HashSet::new());
    for guard in r.prefix(&meta.local, NUMBER) {
        let (k, v) = guard.into_inner()?;
        let (epoch, first) = number_of(&k)?;
        let requests = numbers_from(first, &v)?.requests.into_iter().flatten();
        if gen_of_deleg_slot(epoch).is_some() {
            slots.extend(requests.map(|rid| (rid, epoch)));
        } else {
            journal.extend(requests);
        }
    }
    for (rid, epoch) in &mut out {
        match slots.get(rid) {
            Some(slot) if !journal.contains(rid) || !log_is_past_tx(r, meta, *slot)? => {
                *epoch = *slot;
            }
            _ => {}
        }
    }
    Ok(out)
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

    /// The drops of a store that was just opened, loaded from a checkpoint or rebuilt: these
    /// bring them, and not what this node is to remember of them.
    pub(crate) fn expect_outcomes_of_drops(&self) -> Result<(), MetaError> {
        if !self.any_retired.load(Ordering::Relaxed) {
            return Ok(());
        }
        let mut tx = self.db.write_tx();
        expect_outcomes_tx(&mut tx, self)?;
        settle_along_tx(&mut tx, self)?;
        Ok(tx.commit()?)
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

    /// Whether this node has a drop from the log.
    #[cfg(any(test, feature = "test-util"))]
    pub fn knows_a_drop_for_tests(&self) -> Result<bool, MetaError> {
        Ok(self.db.read_tx().prefix(&self.local, DROP).next().is_some())
    }

    /// The changes that a drop took out here, of this node's copies, since it was opened.
    #[cfg(any(test, feature = "test-util"))]
    pub fn dropped_copies_for_tests(&self) -> HashSet<Rid> {
        self.had_a_copy.lock().unwrap().clone()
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
    use crate::Refusal;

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

    /// What a drop took along is remembered. It is kept aside once a later holder's log has
    /// no outcome of it, and only then. What came late to the log takes it back.
    #[test]
    fn a_change_that_a_drop_took_along_waits_for_its_outcome() {
        // (The epoch whose segment has the outcome, and those that come without.)
        for (without, outcome_in) in [(0, 1), (0, 2), (1, 2), (2, 3)] {
            let meta = Meta::open_in_memory().unwrap();
            let sent = BackupTx {
                first: 1,
                last: 2,
                records: row("a", Some(7)),
                origin: (0, 0),
            };
            meta.backup_append(1, &[sent]).unwrap();
            let drop = LogRecord::DropHeld {
                ino: 1,
                chunks: Vec::new(),
                rolled_back: vec![((1, 1), Some(rid(7)))],
                fills: Vec::new(),
                queued: Vec::new(),
            };
            let remembered = || along(&meta).0;
            segment(&meta, 1, 1, &[drop]);
            assert_eq!((remembered(), meta.kept_aside_count().unwrap()), (1, 0));
            for epoch in 1..=without {
                segment(&meta, 1 + epoch, epoch, &row("other", Some(8 + epoch)));
            }
            let named = u64::from(without > 1);
            assert_eq!(remembered() as u64, 1 - named, "{without}");
            assert_eq!(meta.kept_aside_count().unwrap(), named, "{without}");
            segment(&meta, 2 + without, outcome_in, &row("a", Some(7)));
            assert_eq!((remembered(), meta.kept_aside_count().unwrap()), (0, 0));
        }
    }

    /// A copy of a change that a drop took out is what this node holds for others until the
    /// change has its outcome or is kept aside: a node does not leave with it, nor is its store
    /// removed. Fails before: it was counted nowhere.
    #[test]
    fn a_copy_that_waits_for_its_outcome_is_counted() {
        for run_again in [true, false] {
            let meta = Meta::open_in_memory().unwrap();
            let sent = BackupTx {
                first: 1,
                last: 2,
                records: row("a", Some(7)),
                origin: (0, 0),
            };
            meta.backup_append(1, &[sent]).unwrap();
            segment(&meta, 1, 1, &[drop_of_number((1, 1))]);
            let held = meta.held_for_others().unwrap();
            assert_eq!((held.taken_out.clone(), held.total()), ([(1, 1)].into(), 1));
            assert_eq!(meta.unshipped().unwrap().held_for_others, 1);
            assert!(meta.unshipped_work().unwrap().is_some());
            segment(&meta, 2, 2, &row("a", Some(if run_again { 7 } else { 8 })));
            assert_eq!(meta.held_for_others().unwrap().total(), 0);
            let kept = meta.unshipped().unwrap().kept;
            assert_eq!(kept, u64::from(!run_again));
        }
        // (A request alone is no copy.)
        let meta = Meta::open_in_memory().unwrap();
        segment(&meta, 1, 1, &[drop_of_number((1, 1))]);
        assert_eq!(along(&meta), (1, 0));
        assert_eq!(meta.held_for_others().unwrap().total(), 0);
    }

    /// The holder of a stream runs again what its own drop took out, whoever is the root. A node
    /// that has the drop from a checkpoint waits for the end of that stream too. Fails before: it
    /// named the change at the next root.
    #[test]
    fn a_change_of_a_stream_waits_for_its_end_after_a_checkpoint_too() {
        let gen = 5;
        let number = (super::super::backup::deleg_epoch(gen), 2);
        let from = Meta::open_in_memory().unwrap();
        segment(&from, 1, 1, &[drop_of_number(number)]);
        let meta = load(1, publish(&from, None).as_ref());
        segment(&meta, 2, 2, &row("other", Some(8)));
        assert_eq!(along(&meta), (1, 0));
        let end = LogRecord::DelegateNodeEnded {
            node: 2,
            gen,
            through: 2,
        };
        segment(&meta, 3, 2, &[end]);
        assert_eq!(along(&meta), (0, 1));
    }

    /// The same for a node that gets its copy from the replay queue, in the drop's epoch or in a
    /// later one: it waits for that stream, and says so. Fails before: it went by the epoch of the
    /// drop's place in the log, and named a change that the holder may still run again.
    #[test]
    fn a_queued_change_of_a_stream_waits_for_its_end() {
        let gen = 5;
        let number = (super::super::backup::deleg_epoch(gen), 2);
        for later_epoch in [false, true] {
            let meta = Meta::open_in_memory().unwrap();
            segment(&meta, 1, 1, &[drop_of_number(number)]);
            let again = row("a", Some(7));
            meta.install_streamed_committed(1, 2, 5, 6, &again, true, (0, 0))
                .unwrap();
            meta.strand_for_takeover(2, &[], None).unwrap();
            let queued = meta.pending_replays().unwrap();
            assert_eq!((queued.len(), queued[0].rid), (1, rid(7)), "setup");
            if later_epoch {
                segment(&meta, 2, 2, &row("other", Some(8)));
            }
            meta.forget_replay(queued[0].queue_seq).unwrap();
            assert_eq!(along(&meta), (1, 0), "later epoch {later_epoch}");
            let held = meta.held_for_others().unwrap();
            assert_eq!(held.taken_out_of_streams, [(gen, 1)].into());
            assert_eq!(held.total(), 1);

            segment(&meta, 3, 2, &row("more", Some(9)));
            assert_eq!(along(&meta), (1, 0), "later epoch {later_epoch}");
            let end = LogRecord::DelegateNodeEnded {
                node: 2,
                gen,
                through: 2,
            };
            segment(&meta, 4, 2, &[end]);
            assert_eq!(along(&meta), (0, 1), "later epoch {later_epoch}");
            let kept = meta.kept_aside().unwrap();
            let records = meta.kept_aside_records(&kept[0].id).unwrap();
            assert_eq!(records, Some(again));
        }
    }

    /// A row whose request is only beside its records is kept with it, so the outcome takes the
    /// entry off.
    #[test]
    fn a_change_is_remembered_with_its_request() {
        let meta = Meta::open_in_memory().unwrap();
        segment(&meta, 1, 1, &[drop_of_number((1, 1))]);
        let mut held = MemberTx::from_backup(BackupTx {
            first: 1,
            last: 2,
            records: row("a", None),
            origin: (0, 0),
        });
        held.rid = Some(rid(7));
        let mut tx = meta.db.write_tx();
        row_goes_tx(&mut tx, &meta, 1, &held, DropSays::Dropped).unwrap();
        tx.commit().unwrap();
        segment(&meta, 2, 2, &row("other", Some(8)));
        assert_eq!(along(&meta), (0, 1));
        assert!(meta.aside_rids_for_tests().unwrap().contains(&rid(7)));
        segment(&meta, 3, 2, &row("a", Some(7)));
        assert_eq!(along(&meta), (0, 0));
    }

    /// A drop took a change out of which this node has a copy, and the change is in its replay
    /// queue too, and is refused there. It has one line, whichever comes first. The entry of one
    /// that nobody was told of leaves the queue without a line: then the copy has it. Fails
    /// before: two lines.
    ///
    /// A request's number alone does not make two changes one (a node that lost its state folder
    /// gives it out again): each has its line. So has a copy that holds another request too.
    #[test]
    fn a_refused_change_that_a_drop_took_along_has_one_line() {
        let rename = |name: &str| MutateOp::Rename {
            parent: 1,
            name: name.into(),
            new_parent: 1,
            new_name: "b".into(),
            noreplace: true,
        };
        let renamed = |time_ns| LogRecord::Rename {
            parent: 1,
            name: "a".into(),
            new_parent: 1,
            new_name: "b".into(),
            time_ns,
        };
        let create = MutateOp::Create {
            parent: 1,
            name: "a".into(),
            ino: 100,
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        let batch = |records| MutateOp::Records { records };
        let done = |seq| LogRecord::Completed { rid: rid(seq) };
        let kept = vec![renamed(1), done(7)];
        let why = || Refusal {
            reason: "refused".into(),
            ts_unix: 1,
        };
        // (The queue's op and the copy; whether its program was told; whether the log names the
        // refusal; the lines in the two lists.)
        for (op, kept, told, refused, want) in [
            (rename("a"), kept.clone(), true, true, (0, 1)),
            (rename("a"), kept.clone(), true, false, (0, 1)),
            (batch(kept.clone()), kept.clone(), true, true, (0, 1)),
            (rename("a"), kept.clone(), false, true, (1, 0)),
            // (Another change under the number.)
            (rename("c"), kept.clone(), true, true, (1, 1)),
            (rename("c"), kept.clone(), true, false, (1, 1)),
            (batch(vec![renamed(2)]), kept.clone(), true, true, (1, 1)),
            (create.clone(), kept.clone(), true, true, (1, 1)),
            // (Another request beside it.)
            (
                rename("a"),
                [&kept[..], &[done(6)]].concat(),
                true,
                true,
                (1, 1),
            ),
            // (Its rows have what it wrote.)
            (create, row("a", Some(7)), true, true, (1, 1)),
        ] {
            for queue_first in [true, false] {
                // (The log names no refusal: nothing is kept while the queue has the change.)
                if !refused && !queue_first {
                    continue;
                }
                let case = format!("{op:?}, {kept:?}, {told}, {refused}, {queue_first}");
                let meta = Meta::open_in_memory().unwrap();
                // (A line that can't be read stops nothing.)
                meta.kv_set("set_aside:ff", "x").unwrap();
                let sent = BackupTx {
                    first: 1,
                    last: kept.len() as u64,
                    records: kept.clone(),
                    origin: (0, 0),
                };
                meta.backup_append(1, &[sent]).unwrap();
                segment(&meta, 1, 1, &[drop_of_number((1, 1))]);
                assert_eq!(along(&meta), (1, 0), "{case}");
                meta.queue_replay(rid(7), &op, &Default::default()).unwrap();
                let at = meta.pending_replays().unwrap()[0].queue_seq;
                let leaves = || match told {
                    true => meta.set_replay_aside(at, why()).unwrap(),
                    false => {
                        meta.mark_replay_unacked(at).unwrap();
                        meta.forget_replay(at).unwrap();
                    }
                };
                let says = match refused {
                    true => vec![LogRecord::Refused {
                        rid: rid(7),
                        code: constellation_types::Code::NotFound,
                    }],
                    false => row("other", Some(8)),
                };
                if queue_first {
                    leaves();
                }
                segment(&meta, 2, 2, &says);
                if !queue_first {
                    assert_eq!(along(&meta), (0, 1), "{case}");
                    leaves();
                }
                let lines = || (along(&meta).1, meta.set_aside_count().unwrap() - 1);
                assert_eq!(lines(), want, "{case}");
                // (Nor does a later segment bring a second one.)
                segment(&meta, 3, 3, &row("more", Some(9)));
                assert_eq!(lines(), want, "{case}, later");
            }
        }
    }

    /// A drop names a change of which this node has no row, and the change is set aside as an
    /// operation, before the log is past it or after. It has one line: what it did, not its
    /// request alone. Fails before: two lines.
    #[test]
    fn a_change_set_aside_is_not_listed_again_by_its_request_alone() {
        let unlink = MutateOp::Unlink {
            parent: 1,
            name: "a".into(),
        };
        // (One that is not compared with a row.)
        let create = MutateOp::Create {
            parent: 1,
            name: "a".into(),
            ino: 100,
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        for op in [unlink, create] {
            for set_aside_first in [true, false] {
                let case = format!("{op:?}, {set_aside_first}");
                let meta = Meta::open_in_memory().unwrap();
                segment(&meta, 1, 1, &[drop_of_number((1, 1))]);
                let set_aside = || {
                    meta.queue_replay(rid(7), &op, &Default::default()).unwrap();
                    let at = meta.pending_replays().unwrap()[0].queue_seq;
                    let why = Refusal {
                        reason: "refused".into(),
                        ts_unix: 1,
                    };
                    meta.set_replay_aside(at, why).unwrap();
                };
                if set_aside_first {
                    set_aside();
                }
                segment(&meta, 2, 2, &row("other", Some(8)));
                if !set_aside_first {
                    assert_eq!(along(&meta), (0, 1), "{case}: its request alone");
                    set_aside();
                }
                assert_eq!(along(&meta).1, 0, "{case}");
                assert_eq!(meta.set_aside_count().unwrap(), 1, "{case}");
                segment(&meta, 3, 3, &row("more", Some(9)));
                assert_eq!(along(&meta).1, 0, "{case}, later");
            }
        }
    }

    /// (The numbers of its rows are above all those that a test names.)
    fn segment(meta: &Meta, seq: u64, epoch: u64, records: &[LogRecord]) {
        let rows: Vec<u64> = (1_000 * seq..).take(records.len()).collect();
        let none = Default::default();
        meta.apply_segment_rows(seq, epoch, 0, &rows, &[], records, &none)
            .unwrap();
    }

    fn drop_of_number(number: Place) -> LogRecord {
        LogRecord::DropHeld {
            ino: 1,
            chunks: Vec::new(),
            rolled_back: vec![(number, Some(rid(7)))],
            fills: Vec::new(),
            queued: Vec::new(),
        }
    }

    /// How many changes a node still waits for, and how many it has kept aside.
    fn along(meta: &Meta) -> (usize, u64) {
        let r = meta.db.read_tx();
        let rows = r.prefix(&meta.local, ALONG).map(|guard| {
            let (_, v) = guard.into_inner().unwrap();
            crate::record::from_bytes_exact::<Along>(&v).unwrap()
        });
        let waits = rows.filter(|along| !along.named).count();
        (waits, meta.kept_aside_count().unwrap())
    }

    /// Prints what each segment costs while `n` changes that a drop took along wait.
    #[test]
    #[ignore = "a measurement"]
    fn the_cost_of_a_segment_while_changes_wait() {
        for n in [1_000u64, 10_000] {
            let meta = Meta::open_in_memory().unwrap();
            let sent = |first, seq| BackupTx {
                first,
                last: first + 1,
                records: row("a", Some(seq)),
                origin: (0, 0),
            };
            let first: Vec<_> = (0..n).map(|i| sent(1 + 2 * i, i)).collect();
            meta.backup_append(1, &first).unwrap();
            let drop = LogRecord::DropHeld {
                ino: 1,
                chunks: Vec::new(),
                rolled_back: (0..n).map(|i| ((1, 1 + 2 * i), Some(rid(i)))).collect(),
                fills: Vec::new(),
                queued: Vec::new(),
            };
            let time = |what: &str, seq: u64, epoch: u64, records: &[LogRecord]| {
                let from = std::time::Instant::now();
                let rows: Vec<u64> = (100_000 * seq..).take(records.len()).collect();
                let none = Default::default();
                meta.apply_segment_rows(seq, epoch, 0, &rows, &[], records, &none)
                    .unwrap();
                println!("n={n} {what}: {:?}, {:?}", from.elapsed(), along(&meta));
            };
            let other = |i: u64| row("other", Some(1_000_000 + i));
            time("the drop", 1, 1, &[drop]);
            time("same epoch", 2, 1, &other(2));
            // The second half ran again, in the copy of the dropper's journal.
            let again: Vec<_> = (n / 2..n).map(|i| sent(1_000_000 + 2 * i, i)).collect();
            meta.backup_append(1, &again).unwrap();
            time("later epoch, half is named", 3, 2, &other(3));
            time("later epoch, half waits", 4, 2, &other(4));
        }
    }

    /// The backup of a delegate's stream learns of what a drop took along only when the
    /// stream has ended: then it is named.
    #[test]
    fn what_a_drop_took_out_of_an_ended_stream_is_named() {
        let gen = 5;
        let meta = Meta::open_in_memory().unwrap();
        let row = super::super::DelegateTx {
            idx: 2,
            rid: Some(rid(7)),
            records: row("a", None),
            deps: crate::session::Position::ZERO,
        };
        meta.deleg_backup_append(gen, 0, &[row]).unwrap();
        let number = (super::super::backup::deleg_epoch(gen), 2);
        segment(&meta, 1, 1, &[drop_of_number(number)]);
        let end = LogRecord::DelegateNodeEnded {
            node: 2,
            gen,
            through: 2,
        };
        segment(&meta, 2, 1, &[end]);
        meta.deleg_backup_clear(gen).unwrap();
        assert_eq!(along(&meta), (0, 1));
    }

    /// The change ran again and is in the log, and its outcome was trimmed before the stream
    /// ended: its backup does not say that it is missing.
    #[test]
    fn what_ran_again_is_not_named_after_its_outcome_was_trimmed() {
        let gen = 5;
        let meta = Meta::open_in_memory().unwrap();
        let row_of_stream = super::super::DelegateTx {
            idx: 2,
            rid: Some(rid(7)),
            records: row("a", None),
            deps: crate::session::Position::ZERO,
        };
        meta.deleg_backup_append(gen, 0, &[row_of_stream]).unwrap();
        let number = (super::super::backup::deleg_epoch(gen), 2);
        let drop = [drop_of_number(number)];
        meta.apply_segment_rows(1, 1, 0, &[1_000], &[(gen, 2)], &drop, &Default::default())
            .unwrap();
        segment(&meta, 2, 1, &row("a", Some(7)));
        trim(&meta, 3);
        assert!(meta.outcome_trimmed(rid(7)).unwrap(), "setup");
        let end = LogRecord::DelegateNodeEnded {
            node: 2,
            gen,
            through: 2,
        };
        segment(&meta, 4, 2, &[end]);
        meta.deleg_backup_clear(gen).unwrap();
        assert_eq!(along(&meta), (0, 0));
    }

    /// This node has no copy of a change that a drop took out, and takes the log on after the
    /// dropper is gone: it names the request, once, until the log has its outcome.
    #[test]
    fn a_request_is_named_where_nobody_has_a_copy() {
        for loaded in [false, true] {
            for refused in [false, true] {
                let mut meta = Meta::open_in_memory().unwrap();
                segment(&meta, 1, 1, &[drop_of_number((1, 1))]);
                if loaded {
                    meta = load(1, publish(&meta, None).as_ref());
                }
                assert_eq!(along(&meta), (1, 0), "loaded {loaded}");
                segment(&meta, 2, 2, &row("other", Some(8)));
                assert_eq!(along(&meta), (0, 1), "loaded {loaded}");
                let kept = &meta.kept_aside().unwrap()[0];
                assert!(kept.changes[0].contains("request 7 of node 1"), "{kept:?}");
                assert!(meta.aside_rids_for_tests().unwrap().is_empty());
                let outcome = match refused {
                    true => vec![LogRecord::Refused {
                        rid: rid(7),
                        code: constellation_types::Code::Exists,
                    }],
                    false => row("a", Some(7)),
                };
                segment(&meta, 3, 2, &outcome);
                assert_eq!(along(&meta), (0, 0), "refused {refused}");
            }
        }
    }

    /// An operator who removed the entry is not told again, not after a restart either.
    #[test]
    fn a_named_request_that_was_settled_is_not_named_again() {
        let dir = tempfile::tempdir().unwrap();
        {
            let meta = Meta::open(dir.path()).unwrap();
            segment(&meta, 1, 1, &[drop_of_number((1, 1))]);
            segment(&meta, 2, 2, &row("other", Some(8)));
            assert_eq!(along(&meta), (0, 1));
            meta.settle_all_for_tests().unwrap();
            segment(&meta, 3, 2, &row("another", Some(9)));
            assert_eq!(along(&meta), (0, 0));
        }
        let meta = Meta::open(dir.path()).unwrap();
        segment(&meta, 4, 3, &row("a third", Some(10)));
        assert_eq!(along(&meta), (0, 0));
    }

    /// A node comes back with an old copy after the outcome of the second run was trimmed, and
    /// takes the log in by a rebuild. It cannot tell: it keeps its copy, and says that the change
    /// may be in the log. Without a copy it says nothing.
    #[test]
    fn a_node_that_is_back_late_does_not_say_that_a_change_is_missing() {
        for copy in [false, true] {
            let side = Meta::open_in_memory().unwrap();
            segment(&side, 1, 1, &[drop_of_number((1, 1))]);
            segment(&side, 2, 2, &row("a", Some(7)));
            trim(&side, 3);
            let meta = Meta::open_in_memory().unwrap();
            let sent = BackupTx {
                first: 1,
                last: 2,
                records: row("a", Some(7)),
                origin: (0, 0),
            };
            if copy {
                meta.member_copy_put(1, 1, &[sent]).unwrap();
            }
            meta.replace_ns_from_rebuilt(&side, &Default::default())
                .unwrap();
            assert_eq!(along(&meta), (0, u64::from(copy)));
            for kept in meta.kept_aside().unwrap() {
                assert!(kept.changes[1].contains("may have run again"), "{kept:?}");
            }
        }
    }

    /// The requester says that it is done with `rid(7)`, and its outcome is pruned.
    fn trim(meta: &Meta, seq: u64) {
        let floor = LogRecord::RequesterFloor {
            node: 1,
            incarnation: 1,
            floor: 8,
            pins: Vec::new(),
        };
        segment(meta, seq, 2, &[floor]);
        meta.prune_completed(i64::MAX / 2, 0).unwrap();
    }

    /// A later epoch has begun, and the backup's copy of the dropper's journal has the second
    /// run of the change: nothing is missing.
    #[test]
    fn what_ran_again_in_a_copy_of_the_journal_is_not_named() {
        let meta = Meta::open_in_memory().unwrap();
        let sent = |first| BackupTx {
            first,
            last: first + 1,
            records: row("a", Some(7)),
            origin: (0, 0),
        };
        meta.backup_append(1, &[sent(1)]).unwrap();
        segment(&meta, 1, 1, &[drop_of_number((1, 1))]);
        meta.backup_append(1, &[sent(2_000)]).unwrap();
        assert_eq!(along(&meta), (1, 0));
        segment(&meta, 3, 2, &row("other", Some(8)));
        assert_eq!(along(&meta), (1, 0));
    }

    /// A node that takes the log in by a rebuild applies neither the drop nor the later
    /// epoch: what the drop took along is named all the same, and not if the log has it.
    #[test]
    fn what_a_drop_took_along_is_named_after_a_rebuild() {
        for (run_again, want) in [(false, 1), (true, 0)] {
            let side = Meta::open_in_memory().unwrap();
            segment(&side, 1, 1, &[drop_of_number((1, 1))]);
            let request = if run_again { 7 } else { 8 };
            segment(&side, 2, 2, &row("a", Some(request)));
            let meta = Meta::open_in_memory().unwrap();
            let copy = BackupTx {
                first: 1,
                last: 2,
                records: row("a", Some(7)),
                origin: (0, 0),
            };
            meta.member_copy_put(1, 1, &[copy]).unwrap();
            meta.replace_ns_from_rebuilt(&side, &Default::default())
                .unwrap();
            assert_eq!(along(&meta), (0, want), "{run_again}");
        }
    }

    /// The node that runs such a change again itself forgets it once that has shipped, not
    /// before; pruning the outcome then names nothing.
    #[test]
    fn what_a_drop_took_along_is_forgotten_by_the_node_that_ships_it() {
        let meta = Meta::open_in_memory().unwrap();
        let sent = BackupTx {
            first: 1,
            last: 2,
            records: row("a", Some(7)),
            origin: (0, 0),
        };
        meta.backup_append(1, &[sent]).unwrap();
        segment(&meta, 1, 1, &[drop_of_number((1, 1))]);
        assert_eq!(along(&meta), (1, 0));
        meta.set_holder_epoch(2);
        let create = MutateOp::Create {
            parent: 1,
            name: "a".into(),
            ino: 100,
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        crate::mutate::execute(&meta, &create, Some(rid(7))).unwrap();
        let rows = meta.peek_journal_after(0).unwrap();
        let (seqs, records): (Vec<u64>, Vec<LogRecord>) = rows.into_iter().unzip();
        assert_eq!(along(&meta), (1, 0));
        let pos = crate::session::JournalPos {
            epoch: 2,
            jseq: *seqs.last().unwrap(),
        };
        meta.ack_shipped(&seqs, 2, Some((pos, &records))).unwrap();
        assert_eq!(along(&meta), (0, 0));
    }

    /// The later root can refuse what the first one confirmed, e.g. if the name exists by
    /// now: it is kept, as refused.
    #[test]
    fn what_a_drop_took_along_is_kept_if_its_second_run_is_refused() {
        let meta = Meta::open_in_memory().unwrap();
        let sent = BackupTx {
            first: 1,
            last: 2,
            records: row("a", Some(7)),
            origin: (0, 0),
        };
        meta.backup_append(1, &[sent]).unwrap();
        segment(&meta, 1, 1, &[drop_of_number((1, 1))]);
        let refusal = LogRecord::Refused {
            rid: rid(7),
            code: constellation_types::Code::Exists,
        };
        segment(&meta, 2, 2, &[refusal]);
        assert_eq!(along(&meta), (0, 1));
        assert!(meta.kept_aside().unwrap()[0].refused);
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
