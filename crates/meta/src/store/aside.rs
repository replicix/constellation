//! Kept changes: a change that is not in the shared log, that a program may
//! have been told of and that nothing carries on, is not discarded.
//!
//! A claim names where the old tenure's tail ends (`TailFollowsThrough`), or
//! says there is none. A row past that is not re-shipped by anyone. After a
//! power loss of the group the claimant's tail can be short of what was
//! answered, and the row a node is about to discard is the last copy.
//!
//! So every removal of a stored row with records (a member copy's, a backup
//! tail's) goes through [`discard_tx`], which says why ([`Why`]) and moves
//! the row here, in the same transaction, unless the log shows the change.
//! (`every_removal_of_a_stored_row_is_judged` keeps it so.) Nothing applies
//! these entries. One goes when the log shows the change, or when an operator has
//! it in a file and removes it by its id ([`super::settle`]).
//!
//! "May have been answered": a node does not remember that across a restart.
//! An entry can be momentary (an older tail judged before the claim's re-ship
//! arrived).

use super::backup::{tail_key, BackupTx};
use super::dropped::{drop_says_tx, row_goes_tx, row_says_tx, DropSays};
use super::inbox::{log_outcome_tx, CompletedOutcome};
use super::member::{
    left_out_tx, log_carries_reship_tx, log_passed_tx, member_epoch, tail_identity, MemberTx,
};
use super::Meta;
use crate::error::MetaError;
use crate::mutate::MutateOp;
use crate::record::LogRecord;
use crate::Rid;
use constellation_fs_core::types::Ino;
use fjall::{Readable, SingleWriterWriteTx};
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::Ordering;

/// Past this many bytes of entries a warning goes out, once, if the engine set
/// no lower bound (a tenth of the free space of the store's disk).
const WARN_BYTES: u64 = 1 << 30;

/// The outcomes in the records a caller applies or ships, which the store may
/// not hold as the log's yet. Built once per pass.
#[derive(Default)]
pub(crate) struct Now(HashMap<Rid, bool>);

impl Now {
    pub(crate) fn of(records: &[LogRecord]) -> Self {
        let mut refused = HashMap::new();
        for record in records {
            match record {
                LogRecord::Completed { rid } => {
                    refused.entry(*rid).or_insert(false);
                }
                LogRecord::Refused { rid, .. } => {
                    refused.insert(*rid, true);
                }
                _ => {}
            }
        }
        Self(refused)
    }
}

impl Now {
    /// Add what an applied segment says, while rows of a tail are stored.
    /// Bounded: what is forgotten is read from the store again.
    pub(crate) fn note(&mut self, records: &[LogRecord]) {
        if self.0.len() > 8192 {
            self.0.clear();
        }
        self.0.extend(Self::of(records).0);
    }

    /// Why the row of the holder's own tenure that the log has passed goes:
    /// without a read where its requests are at hand, or where it has none.
    pub(crate) fn why(&self, row: &MemberTx) -> Why<'_> {
        if rids(row).all(|rid| self.0.get(&rid) == Some(&false)) {
            Why::Shipped
        } else {
            Why::Settled(self)
        }
    }
}

fn hash(records: &[LogRecord]) -> Result<blake3::Hash, MetaError> {
    Ok(blake3::hash(&postcard::to_allocvec(records)?))
}

/// Whether `records` hold a change a program could have been told of.
pub(crate) fn changes_something(records: &[LogRecord]) -> bool {
    records.iter().any(users_change)
}

/// Why a stored row goes.
#[derive(Clone, Copy)]
pub(crate) enum Why<'a> {
    /// A claim's marker, or a rule of its class, left it out; or other
    /// records take its seq.
    LeftOut(&'a Now),
    /// The log settles or covers it, by its seq or identity.
    Settled(&'a Now),
    /// A row of an older tenure's tail.
    OldTail,
    /// A row of a member copy being forgotten.
    Forgotten,
    /// Its operation is queued to run again.
    Queued,
    /// A segment applied here carries it.
    Shipped,
}

/// Remove the stored row at `key` (of `epoch`'s copy or tail), moving its
/// change here first if the log does not show it.
pub(crate) fn discard_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    key: Vec<u8>,
    epoch: u64,
    row: &MemberTx,
    why: Why<'_>,
) -> Result<(), MetaError> {
    judge_tx(tx, meta, epoch, row, why)?;
    tx.remove(&meta.backup_tail, key);
    Ok(())
}

/// Remove a row whose transaction a `DropHeld` in the log retired: an
/// operator gave it up, so it is not kept.
pub(crate) fn drop_retired_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    key: Vec<u8>,
) -> Result<(), MetaError> {
    tx.remove(&meta.backup_tail, key);
    Ok(())
}

/// Remove a span without records.
pub(crate) fn drop_hole_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    key: Vec<u8>,
) -> Result<(), MetaError> {
    tx.remove(&meta.backup_tail, key);
    Ok(())
}

/// [`discard_tx`] for a row that is not stored, or whose key is written over.
pub(crate) fn judge_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    epoch: u64,
    row: &MemberTx,
    why: Why<'_>,
) -> Result<(), MetaError> {
    let none = Now::default();
    let now = match why {
        Why::Queued | Why::Shipped => return Ok(()),
        Why::Forgotten => &none,
        Why::LeftOut(now) => now,
        Why::Settled(now) => {
            // (Without a request there is nothing to compare: settled is
            // settled, unless a claim left it out.)
            if rids(row).next().is_none()
                && !left_out_tx(&*tx, meta, (epoch, row.tx.first), ident(epoch, row))?
            {
                return Ok(());
            }
            now
        }
        Why::OldTail => {
            // The same row in the member copy is judged when that goes.
            if let Some(v) = tx.get(
                &meta.backup_tail,
                tail_key(member_epoch(epoch), row.tx.first),
            )? {
                let copy: MemberTx = crate::record::from_bytes_exact(&v)?;
                if copy.tx.records == row.tx.records {
                    return Ok(());
                }
            }
            if rids(row).next().is_none()
                && !left_out_tx(&*tx, meta, (epoch, row.tx.first), ident(epoch, row))?
                && log_passed_tx(&*tx, meta, epoch, row.tx.last)?
            {
                return Ok(());
            }
            &none
        }
    };
    keep_tx(tx, meta, epoch, row, now, false)
}

/// Keep `row`, which a drop took along, and which nobody ran again, or whose request was
/// refused then (`now`).
pub(crate) fn keep_along_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    epoch: u64,
    row: &MemberTx,
    now: &Now,
) -> Result<(), MetaError> {
    keep_tx(tx, meta, epoch, row, now, true)
}

/// Keep the request `rid` of a change that a drop took out, of which this node has no copy,
/// and which nobody ran again: all that it can say.
pub(crate) fn keep_request_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    epoch: u64,
    rid: Rid,
) -> Result<(), MetaError> {
    // (0: it has no place. A copy with one takes its place in the list.)
    let row = MemberTx::from_backup(BackupTx {
        first: 0,
        last: 0,
        records: vec![LogRecord::Completed { rid }],
        origin: (0, 0),
    });
    keep_tx(tx, meta, epoch, &row, &Now::default(), true)
}

#[cfg(any(test, feature = "test-util"))]
impl Meta {
    /// [`keep_request_tx`], for the tests of `heal keep`.
    pub fn keep_request_for_tests(&self, epoch: u64, rid: Rid) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        keep_request_tx(&mut tx, self, epoch, rid)?;
        tx.commit()?;
        Ok(())
    }
}

/// Whether `row` is that of [`keep_request_tx`].
fn is_request_only(row: &MemberTx) -> bool {
    row.tx.first == 0 && matches!(row.tx.records[..], [LogRecord::Completed { .. }])
}

/// Whether `row` holds a change of which a client can have been told.
pub(crate) fn could_be_missed(row: &MemberTx) -> bool {
    row.tx.records.iter().any(users_change) && !row.class.is_archive()
}

/// A row of a delegate's stream that goes: kept (`aside`) unless the log has
/// it, by its index in the stream or by its request's outcome.
pub(crate) fn judge_delegate_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    gen: u64,
    t: &super::DelegateTx,
) -> Result<(), MetaError> {
    if super::dropped::stream_row_goes_tx(tx, meta, gen, t)? {
        return Ok(());
    }
    let epoch = super::backup::deleg_epoch(gen);
    let says = drop_says_tx(&*tx, meta, epoch, (t.idx, t.idx), t.rid, &t.records)?;
    if says == DropSays::Nothing
        && t.idx
            <= super::kv_number_tx(&*tx, &meta.local, &super::local::deleg_log_idx_key(gen))?
                .unwrap_or(0)
    {
        return Ok(());
    }
    let row = MemberTx::from_delegate(t);
    // (The log's index also counts a position that a drop fills.)
    if says != DropSays::Nothing {
        return row_goes_tx(tx, meta, epoch, &row, says);
    }
    judge_tx(tx, meta, epoch, &row, Why::Settled(&Now::default()))
}

/// [`discard_tx`] for a row of a delegate's stream.
pub(crate) fn discard_delegate_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    gen: u64,
    key: Vec<u8>,
    value: &[u8],
) -> Result<(), MetaError> {
    judge_delegate_tx(tx, meta, gen, &crate::record::from_bytes_exact(value)?)?;
    tx.remove(&meta.backup_tail, key);
    Ok(())
}

/// One row kept aside.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Entry {
    /// The lease epoch of the copy the row was in.
    epoch: u64,
    pub(super) at_ms: i64,
    /// The log refused a request the row says was executed.
    refused: bool,
    /// A drop in the log names the row's number or request, and that does not settle it.
    despite_drop: bool,
    pub(super) row: MemberTx,
}

impl Entry {
    pub(super) fn into_row(self) -> MemberTx {
        self.row
    }
}

/// What the log says of a row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum InLog {
    Nothing,
    Carried,
    Refused,
}

/// An entry as an operator sees it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeptAside {
    /// Names the entry, where one place (`epoch`, `first`) holds two.
    pub id: String,
    pub epoch: u64,
    /// The journal seqs the row had.
    pub first: u64,
    pub last: u64,
    pub at_ms: i64,
    /// The log refused the request since.
    pub refused: bool,
    /// What the row does, operation and path, as far as this replica can
    /// name them.
    pub changes: Vec<String>,
    /// The node whose program made the change, where the row says.
    pub origin: Option<u64>,
    /// What the entry takes on disk.
    pub size: u64,
}

fn ident(epoch: u64, row: &MemberTx) -> (u64, u64) {
    tail_identity(&row.tx.records).unwrap_or((epoch, row.tx.first))
}

/// The row's identity and what it did: a seq given out again after a power
/// loss is another row.
fn key(epoch: u64, row: &MemberTx) -> Result<Vec<u8>, MetaError> {
    let (ie, ij) = ident(epoch, row);
    let mut k = Vec::with_capacity(48);
    k.extend_from_slice(&ie.to_be_bytes());
    k.extend_from_slice(&ij.to_be_bytes());
    k.extend_from_slice(hash(&row.tx.records)?.as_bytes());
    Ok(k)
}

pub(super) fn id_of(key: &[u8]) -> String {
    key.iter().map(|b| format!("{b:02x}")).collect()
}

/// The key that `id` names, if it is one of [`id_of`].
pub(super) fn key_of(id: &str) -> Option<Vec<u8>> {
    let digits = |pair: &[u8]| {
        let pair = std::str::from_utf8(pair).ok()?;
        u8::from_str_radix(pair, 16).ok()
    };
    let key: Vec<u8> = id.as_bytes().chunks(2).map(digits).collect::<Option<_>>()?;
    (id_of(&key) == id).then_some(key)
}

pub(super) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

/// A time as `touch -d` takes it.
fn at_seconds(ns: i64) -> String {
    let sign = if ns < 0 { "-" } else { "" };
    let ns = ns.unsigned_abs();
    format!("@{sign}{}.{:09}", ns / 1_000_000_000, ns % 1_000_000_000)
}

/// Whether a record is a change a user made. No wildcard: a new kind has to
/// be decided here.
pub fn users_change(record: &LogRecord) -> bool {
    use LogRecord as R;
    match record {
        R::Mkdir { .. }
        | R::Create { .. }
        | R::Symlink { .. }
        | R::Mknod { .. }
        | R::Link { .. }
        | R::Unlink { .. }
        | R::Rmdir { .. }
        | R::Rename { .. }
        | R::Exchange { .. }
        | R::Setattr { .. }
        | R::WriteManifest { .. }
        | R::SetXattr { .. }
        | R::RemoveXattr { .. }
        | R::SetQuota { .. }
        | R::Clone { .. }
        | R::SnapCreate { .. }
        | R::SnapCreate2 { .. }
        | R::SnapDelete { .. }
        | R::SnapHold { .. } => true,
        // Bookkeeping of requests, claims, streams and delegations, and
        // access times.
        R::Atime { .. }
        | R::Completed { .. }
        | R::Refused { .. }
        | R::InboxAck { .. }
        | R::TailOf { .. }
        | R::TailFollows { .. }
        | R::TailFollowsThrough { .. }
        | R::GroupAbandoned { .. }
        | R::DropHeld { .. }
        | R::DropHeldSpans { .. }
        | R::DelegateNode { .. }
        | R::DelegateNodeGroup { .. }
        | R::DelegateNodeEnded { .. }
        | R::SubtreeReleased { .. }
        | R::StreamReleased { .. }
        | R::ReleaseCut { .. }
        | R::NodeLeaving { .. }
        | R::RequesterFloor { .. }
        | R::Unvouched { .. } => false,
    }
}

/// The requests the row says it executed.
pub(super) fn rids(row: &MemberTx) -> impl Iterator<Item = Rid> + '_ {
    row.tx.records.iter().filter_map(|r| match r {
        LogRecord::Completed { rid } => Some(*rid),
        _ => None,
    })
}

/// Whether the log shows the row's change is in it. Only the content decides:
/// a re-ship of this very transaction, or the log's outcome of every request
/// it executed. Never its seq or its identity alone: a holder back from a
/// power loss gives a seq out again, for another change. (A row a `DropHeld`
/// of the log retired is decided too.) In doubt, `Nothing`.
fn in_log_tx(
    r: &impl Readable,
    meta: &Meta,
    epoch: u64,
    row: &MemberTx,
    now: &Now,
    despite_drop: bool,
) -> Result<InLog, MetaError> {
    let (ie, ij) = ident(epoch, row);
    let body = match row.tx.records.first() {
        Some(LogRecord::TailOf { .. }) => &row.tx.records[1..],
        _ => &row.tx.records,
    };
    // (The records at hand first: they spare the reads where they decide.)
    let mut at_hand = rids(row).map(|rid| now.0.get(&rid)).peekable();
    if at_hand.peek().is_some() && at_hand.all(|refused| refused == Some(&false)) {
        return Ok(InLog::Carried);
    }
    if (!despite_drop && row_says_tx(r, meta, epoch, row)? == DropSays::Dropped)
        || log_carries_reship_tx(r, meta, (ie, ij), body)?
    {
        return Ok(InLog::Carried);
    }
    let mut executed = false;
    let mut all = true;
    for rid in rids(row) {
        let refused = match now.0.get(&rid) {
            Some(refused) => Some(*refused),
            None => {
                log_outcome_tx(r, meta, rid)?.map(|o| matches!(o, CompletedOutcome::Refused { .. }))
            }
        };
        match refused {
            Some(true) => return Ok(InLog::Refused),
            Some(false) => executed = true,
            None => all = false,
        }
    }
    Ok(if executed && all {
        InLog::Carried
    } else {
        InLog::Nothing
    })
}

/// Whether the log may have had an outcome of the row's change that is trimmed by now.
fn may_be_in_log_tx(r: &impl Readable, meta: &Meta, row: &MemberTx) -> Result<bool, MetaError> {
    match rids(row).next() {
        Some(rid) => meta.outcome_trimmed_tx(r, rid),
        None => Ok(false),
    }
}

/// Whether the row's change has a request, and the log neither has an outcome of it nor retired
/// the row.
pub(crate) fn log_lacks_tx(
    r: &impl Readable,
    meta: &Meta,
    epoch: u64,
    row: &MemberTx,
    now: &Now,
) -> Result<bool, MetaError> {
    Ok(rids(row).next().is_some() && in_log_tx(r, meta, epoch, row, now, false)? == InLog::Nothing)
}

/// Move `row` here, unless it holds no change, is one no client can have been
/// told of (`Archive`: answered only once archived), or the log shows it. (A
/// `Singleton` row is kept: a lone node answers from its own disk.)
fn keep_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    epoch: u64,
    row: &MemberTx,
    now: &Now,
    along: bool,
) -> Result<(), MetaError> {
    if !could_be_missed(row) && !is_request_only(row) {
        return Ok(());
    }
    let log = in_log_tx(&*tx, meta, epoch, row, now, along)?;
    if log == InLog::Carried {
        return Ok(());
    }
    let key = key(epoch, row)?;
    if let Some(rid) = rids(row).next() {
        if !one_entry_per_request_tx(tx, meta, rid, row)? {
            return Ok(());
        }
    }
    if tx.get(&meta.kept_aside, &key)?.is_some() {
        return Ok(());
    }
    let another = row_says_tx(&*tx, meta, epoch, row)? == DropSays::AnotherChange;
    let entry = Entry {
        epoch,
        at_ms: now_ms(),
        refused: log == InLog::Refused,
        despite_drop: another || along,
        row: row.clone(),
    };
    let stored = postcard::to_allocvec(&entry)?;
    let size = stored.len() as u64;
    if let Some(rid) = rids(row).next() {
        tx.insert(&meta.local, request_key(rid), key.clone());
    }
    tx.insert(&meta.kept_aside, key, stored);
    meta.note_kept_aside(log == InLog::Nothing);
    if log == InLog::Nothing {
        meta.open_aside_rids.lock().unwrap().extend(rids(row));
    }
    meta.note_aside_size(1, size);
    if along {
        let what = meta
            .entry_changes(&entry, &made_by(&row.tx.records))
            .join(", ");
        if may_be_in_log_tx(&*tx, meta, row)? {
            tracing::warn!(
                epoch,
                first = row.tx.first,
                what,
                "`repair drop-held` took this change out. It may have run again since: the log \
                 no longer says. It is kept aside: compare it with the file"
            );
        } else {
            tracing::error!(
                epoch,
                first = row.tx.first,
                what,
                "`repair drop-held` took this change out, and the node that was to run it again, \
                 or to copy what was lost, is gone or has not done so yet. It is listed by \
                 `constellation kept-aside`"
            );
        }
    }
    if another {
        meta.numbers_reused.fetch_add(1, Ordering::Relaxed);
        tracing::error!(
            epoch,
            first = row.tx.first,
            "the number of this change was dropped by `repair drop-held`, for another change or \
             one that nobody can tell from it: the root had given the number twice"
        );
    }
    tracing::warn!(
        node = %super::kv_get_tx(&*tx, &meta.local, "node_id")?.unwrap_or_default(),
        epoch,
        first = row.tx.first,
        last = row.tx.last,
        rids = ?rids(row).collect::<Vec<_>>(),
        changes = ?meta.aside_changes(&row.tx.records, &made_by(&row.tx.records)),
        "a change is not in the shared log and is kept on this node; the program that made it \
         may have been told that it succeeded (see `constellation kept-aside`)"
    );
    Ok(())
}

/// The `local` key under which the key of `rid`'s entry is kept: looked up,
/// never searched for among the entries.
fn request_key(rid: Rid) -> Vec<u8> {
    [REQUEST_PREFIX, &rid.to_key()].concat()
}

const REQUEST_PREFIX: &[u8] = b"aside_request/";

/// One change is listed once, however it came here: from a copy that has its
/// place (`first`), and from the replay queue, which has none. The one with the
/// place stays, and a request alone ([`keep_request_tx`]) gives way to every copy of
/// its change. The same change that the replay queue set aside is listed there
/// (`Meta::set_replay_aside`). `false`: the change to be kept is listed already.
fn one_entry_per_request_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    rid: Rid,
    row: &MemberTx,
) -> Result<bool, MetaError> {
    if meta.is_set_aside_tx(&*tx, rid, row)? {
        return Ok(false);
    }
    let Some(at) = tx.get(&meta.local, request_key(rid))? else {
        return Ok(true);
    };
    let Some(there) = tx.get(&meta.kept_aside, &at)? else {
        return Ok(true);
    };
    meta.aside_entry_reads.fetch_add(1, Ordering::Relaxed);
    let entry: Entry = crate::record::from_bytes_exact(&there)?;
    let gives_way = is_request_only(&entry.row) && !is_request_only(row);
    // (A request alone has nothing to compare: the number is all it says. Of two changes under
    // one number, its notice can be missing.)
    let alone = is_request_only(&entry.row) || is_request_only(row);
    if !alone && !is_same_change(&entry.row.tx.records, &row.tx.records, rid) {
        return Ok(true);
    }
    if row.tx.first == 0 && !gives_way {
        return Ok(false);
    }
    if entry.row.tx.first == 0 {
        remove_entry_tx(tx, meta, &at, &entry, there.len() as u64)?;
    }
    Ok(true)
}

/// The changes in `records`, a row of the request `rid`: `None` if it has none, or another
/// request's too.
fn changes_of(records: &[LogRecord], rid: Rid) -> Option<Vec<&LogRecord>> {
    let another = |r: &LogRecord| matches!(r, LogRecord::Completed { rid: of } if *of != rid);
    if records.iter().any(another) {
        return None;
    }
    let changes: Vec<&LogRecord> = records.iter().filter(|r| users_change(r)).collect();
    (!changes.is_empty()).then_some(changes)
}

/// Whether both are the change of the request `rid`, and nothing else. The number alone does not
/// say so: a node that lost its state folder gives it out again. In doubt they are two, and each
/// has its line, which loses nothing.
fn is_same_change(one: &[LogRecord], other: &[LogRecord], rid: Rid) -> bool {
    changes_of(one, rid).is_some_and(|changes| Some(changes) == changes_of(other, rid))
}

/// Whether `row` is the change that `op` made for the request `rid`, and nothing else. The
/// number alone does not say so: a node that lost its state folder gives it out again. Only of
/// an op that [`MutateOp::leaves_no_copy`]: the rows of another have what it wrote, and stay
/// (a batch has all its rows itself). A request alone has only its number to go by, whatever
/// the op.
pub(super) fn is_change_of(row: &MemberTx, rid: Rid, op: &MutateOp) -> bool {
    use LogRecord as R;
    if is_request_only(row) {
        return rids(row).next() == Some(rid);
    }
    if let MutateOp::Records { records } = op {
        return is_same_change(&row.tx.records, records, rid);
    }
    let changes = changes_of(&row.tx.records, rid);
    let Some([change]) = changes.as_deref() else {
        return false;
    };
    match (op, *change) {
        (
            MutateOp::Unlink { parent, name },
            R::Unlink {
                parent: p, name: n, ..
            },
        )
        | (
            MutateOp::Rmdir { parent, name },
            R::Rmdir {
                parent: p, name: n, ..
            },
        ) => (parent, name) == (p, n),
        (
            MutateOp::Rename {
                parent,
                name,
                new_parent,
                new_name,
                // (The record does not have it.)
                noreplace: _,
            },
            R::Rename {
                parent: p,
                name: n,
                new_parent: np,
                new_name: nn,
                time_ns: _,
            },
        )
        | (
            MutateOp::Exchange {
                parent,
                name,
                new_parent,
                new_name,
            },
            R::Exchange {
                parent: p,
                name: n,
                new_parent: np,
                new_name: nn,
                ..
            },
        ) => (parent, name, new_parent, new_name) == (p, n, np, nn),
        (
            MutateOp::SetXattr {
                ino, name, value, ..
            },
            R::SetXattr {
                ino: i,
                name: n,
                value: v,
                ..
            },
        ) => (ino, name, value) == (i, n, v),
        (
            MutateOp::RemoveXattr { ino, name },
            R::RemoveXattr {
                ino: i, name: n, ..
            },
        ) => (ino, name) == (i, n),
        // (Anything else has two lines, which loses nothing.)
        _ => false,
    }
}

/// Remove the entry of `rid` if it is the change `op`: the caller lists it elsewhere.
pub(super) fn remove_request_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    rid: Rid,
    op: &MutateOp,
) -> Result<(), MetaError> {
    let Some(at) = tx.get(&meta.local, request_key(rid))? else {
        return Ok(());
    };
    let Some(there) = tx.get(&meta.kept_aside, &at)? else {
        return Ok(());
    };
    let entry: Entry = crate::record::from_bytes_exact(&there)?;
    if !is_change_of(&entry.row, rid, op) {
        return Ok(());
    }
    remove_entry_tx(tx, meta, &at, &entry, there.len() as u64)
}

/// Remove the entry at `key`, its request's key with it.
pub(super) fn remove_entry_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    key: &[u8],
    entry: &Entry,
    size: u64,
) -> Result<(), MetaError> {
    for rid in rids(&entry.row) {
        if tx
            .get(&meta.local, request_key(rid))?
            .is_some_and(|at| *at == *key)
        {
            tx.remove(&meta.local, request_key(rid));
        }
    }
    tx.remove(&meta.kept_aside, key.to_vec());
    let less = |a: &std::sync::atomic::AtomicU64, by: u64| {
        let _ = a.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
            Some(v.saturating_sub(by))
        });
    };
    less(&meta.fault.aside.0, 1);
    less(&meta.fault.aside.1, size);
    Ok(())
}

/// A transaction without a request leaves no outcome to know it by. It goes when
/// the log ships it again under its place: `TailOf` of that epoch and number,
/// followed by exactly its records.
pub(crate) fn note_reshipped_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    records: &[LogRecord],
) -> Result<(), MetaError> {
    let shipped = |r: &LogRecord| matches!(r, LogRecord::TailOf { .. });
    if !meta.has_open_kept_aside() || !records.iter().any(shipped) {
        return Ok(());
    }
    let mut gone = Vec::new();
    for guard in tx.iter(&meta.kept_aside) {
        let (k, v) = guard.into_inner()?;
        let entry: Entry = crate::record::from_bytes_exact(&v)?;
        if entry.row.tx.first == 0 || rids(&entry.row).next().is_some() {
            continue;
        }
        let (epoch, jseq) = ident(entry.epoch, &entry.row);
        let body = match entry.row.tx.records.split_first() {
            Some((LogRecord::TailOf { .. }, rest)) => rest,
            _ => &entry.row.tx.records,
        };
        let carried = records.iter().enumerate().any(|(i, r)| {
            matches!(r, LogRecord::TailOf { epoch: e, jseq: j, .. } if (*e, *j) == (epoch, jseq))
                && records
                    .get(i + 1..)
                    .is_some_and(|after| after.starts_with(body))
        });
        if carried {
            gone.push((k.to_vec(), v.len() as u64, entry));
        }
    }
    for (key, size, entry) in gone {
        remove_entry_tx(tx, meta, &key, &entry, size)?;
        meta.aside_gone.fetch_add(1, Ordering::Relaxed);
    }
    Ok(())
}

/// Note what the log has said of the entries since: those it shows go.
pub(crate) fn note_answered_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    now: &Now,
) -> Result<(), MetaError> {
    if !meta.has_open_kept_aside() {
        return Ok(());
    }
    // A segment is read against the entries only if it speaks of one of
    // their requests; with nothing at hand, every entry is read.
    if !now.0.is_empty() {
        let open = meta.open_aside_rids.lock().unwrap();
        if !now.0.keys().any(|rid| open.contains(rid)) {
            return Ok(());
        }
    }
    let mut open = 0;
    let mut gone = Vec::new();
    let mut changed = Vec::new();
    for guard in tx.iter(&meta.kept_aside) {
        let (k, v) = guard.into_inner()?;
        let mut entry: Entry = crate::record::from_bytes_exact(&v)?;
        if entry.refused {
            continue;
        }
        // (Those noted below are counted until a later pass reads them
        // committed: an aborted transaction must not lose one.)
        open += 1;
        match in_log_tx(&*tx, meta, entry.epoch, &entry.row, now, entry.despite_drop)? {
            InLog::Carried => {
                gone.push((k.to_vec(), v.len() as u64, entry));
                continue;
            }
            // (There is nothing to do again from a request alone.)
            InLog::Refused if is_request_only(&entry.row) => {
                gone.push((k.to_vec(), v.len() as u64, entry));
            }
            InLog::Refused => {
                entry.refused = true;
                changed.push((k.to_vec(), entry));
            }
            InLog::Nothing => {}
        }
    }
    meta.set_open_kept_aside(open);
    for (key, size, entry) in gone {
        remove_entry_tx(tx, meta, &key, &entry, size)?;
        meta.aside_gone.fetch_add(1, Ordering::Relaxed);
    }
    for (k, entry) in changed {
        tx.insert(&meta.kept_aside, k, postcard::to_allocvec(&entry)?);
    }
    Ok(())
}

/// Files and folders by the change that makes them: the parent and the name.
pub(super) type Made<'a> = HashMap<Ino, (Ino, &'a str)>;

pub(super) fn made_by<'a>(records: impl IntoIterator<Item = &'a LogRecord>) -> Made<'a> {
    let name = |record: &'a LogRecord| match record {
        LogRecord::Mkdir {
            parent, name, ino, ..
        }
        | LogRecord::Create {
            parent, name, ino, ..
        }
        | LogRecord::Symlink {
            parent, name, ino, ..
        }
        | LogRecord::Mknod {
            parent, name, ino, ..
        } => Some((*ino, (*parent, name.as_str()))),
        _ => None,
    };
    records.into_iter().filter_map(name).collect()
}

fn warn_size(bytes: u64) {
    tracing::warn!(
        bytes,
        "the changes kept aside on this node take much of its disk; one goes by itself \
         only once this node takes its request as done (see `constellation kept-aside`)"
    );
}

impl Meta {
    /// The requests of the rows kept aside. (Not of one that is a request alone: it is named,
    /// but its change is not kept.)
    #[cfg(any(test, feature = "test-util"))]
    pub fn aside_rids_for_tests(&self) -> Result<std::collections::HashSet<Rid>, MetaError> {
        Ok((self.kept_aside_entries()?.iter())
            .filter(|(_, e)| !is_request_only(&e.row))
            .flat_map(|(_, e)| rids(&e.row))
            .collect())
    }

    /// The requests that this node lists as neither executed nor refused, also those of which it
    /// has no more than the request.
    #[cfg(any(test, feature = "test-util"))]
    pub fn named_missing_for_tests(&self) -> Result<std::collections::HashSet<Rid>, MetaError> {
        Ok((self.kept_aside_entries()?.iter())
            .filter(|(_, e)| !e.refused)
            .flat_map(|(_, e)| rids(&e.row))
            .collect())
    }

    /// The requests a row of which is still stored for what it was: in the
    /// journal, in a tail or a copy, or queued to run again.
    #[cfg(any(test, feature = "test-util"))]
    pub fn stored_rids_for_tests(&self) -> Result<std::collections::HashSet<Rid>, MetaError> {
        // (Three kinds of row share the key space, each its own type.)
        let mut records: Vec<LogRecord> = Vec::new();
        let mut delegates: Vec<Rid> = Vec::new();
        for guard in self.db.read_tx().iter(&self.backup_tail) {
            let (k, v) = guard.into_inner()?;
            let (epoch, first) = super::backup::decode_tail_key(&k)?;
            let bad = |what: &str, e: &dyn std::fmt::Display| {
                MetaError::Invalid(format!("stored {what} row {epoch}/{first}: {e}"))
            };
            if epoch >= super::backup::DELEG_BACKUP_BASE {
                let t: super::DelegateTx =
                    crate::record::from_bytes_exact(&v).map_err(|e| bad("delegate", &e))?;
                delegates.extend(t.rid);
                records.extend(t.records);
            } else if epoch >= super::member::MEMBER_COPY_BASE {
                let t: MemberTx =
                    crate::record::from_bytes_exact(&v).map_err(|e| bad("member copy", &e))?;
                records.extend(t.tx.records);
            } else {
                let t: BackupTx =
                    crate::record::from_bytes_exact(&v).map_err(|e| bad("tail", &e))?;
                records.extend(t.records);
            }
        }
        for row in self.journal_txs_from(0, usize::MAX)? {
            records.extend(row.records);
        }
        let mut out: std::collections::HashSet<Rid> = records
            .iter()
            .filter_map(|r| match r {
                LogRecord::Completed { rid } => Some(*rid),
                _ => None,
            })
            .collect();
        out.extend(delegates);
        out.extend(self.pending_replays()?.iter().map(|q| q.rid));
        out.extend(self.replays_set_aside()?.iter().map(|(rid, _, _)| *rid));
        Ok(out)
    }

    /// The requests and records of each entry that counts.
    #[cfg(any(test, feature = "test-util"))]
    #[allow(clippy::type_complexity)]
    pub fn kept_aside_rows_for_tests(&self) -> Result<Vec<(Vec<Rid>, Vec<LogRecord>)>, MetaError> {
        let entries = self.kept_aside_entries()?;
        Ok(entries
            .iter()
            .map(|(_, e)| (rids(&e.row).collect(), e.row.tx.records.clone()))
            .collect())
    }

    /// Trim what waited for the log and note what it has said since.
    pub fn judge_kept_aside(&self) -> Result<(), MetaError> {
        self.backup_drop_marked()?;
        if !self.has_open_kept_aside() {
            return Ok(());
        }
        let mut tx = self.db.write_tx();
        note_answered_tx(&mut tx, self, &Now::default())?;
        tx.commit()?;
        Ok(())
    }

    /// An entry for `row`, as if a claim had left it out.
    #[cfg(any(test, feature = "test-util"))]
    pub fn keep_aside_for_tests(&self, epoch: u64, row: crate::BackupTx) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        let row = MemberTx::from_backup(row);
        judge_tx(&mut tx, self, epoch, &row, Why::LeftOut(&Now::default()))?;
        tx.commit()?;
        Ok(())
    }

    /// One row that the sequencer says it shipped and that this store has not read in
    /// the log yet, for the same tests.
    #[cfg(any(test, feature = "test-util"))]
    pub fn wait_for_the_log_for_tests(&self) -> Result<(), MetaError> {
        let row = crate::BackupTx {
            first: 1,
            last: 1,
            records: vec![LogRecord::Rmdir {
                parent: 1,
                name: "shipped".into(),
                time_ns: 1,
            }],
            origin: (0, 0),
        };
        self.backup_append(1, &[row])?;
        self.backup_trim(1, 1, &[]).map(|_| ())
    }

    /// One kept change (a file created), for the tests of what a store that
    /// holds one refuses.
    #[cfg(any(test, feature = "test-util"))]
    pub fn keep_a_change_for_tests(&self) -> Result<(), MetaError> {
        let rid = Rid {
            node: 1,
            incarnation: 1,
            seq: 1,
        };
        let create = LogRecord::Create {
            parent: 1,
            name: "kept".into(),
            ino: (1 << 40) | 7,
            mode: 0o644,
            uid: 0,
            gid: 0,
            time_ns: 1,
        };
        let row = crate::BackupTx {
            first: 1,
            last: 2,
            records: vec![create, LogRecord::Completed { rid }],
            origin: (0, 0),
        };
        self.keep_aside_for_tests(1, row)
    }

    /// Entries written here and entries gone since the log showed them, since
    /// the store was opened.
    pub fn kept_aside_moves(&self) -> (u64, u64) {
        (
            self.aside_moved.load(Ordering::Relaxed),
            self.aside_gone.load(Ordering::Relaxed),
        )
    }

    /// Entries written here, since the store was opened, whose number a drop in the log
    /// names for another change.
    pub fn aside_numbers_reused(&self) -> u64 {
        self.numbers_reused.load(Ordering::Relaxed)
    }

    fn has_kept_aside(&self) -> bool {
        self.any_kept_aside.load(Ordering::Relaxed)
    }

    fn note_aside_size(&self, entries: u64, size: u64) {
        let f = &self.fault;
        f.aside.0.fetch_add(entries, Ordering::Relaxed);
        let before = f.aside.1.fetch_add(size, Ordering::Relaxed);
        let at = match f.aside_warn_at.load(Ordering::Relaxed) {
            0 => WARN_BYTES,
            at => at,
        };
        if before < at && before.saturating_add(size) >= at {
            warn_size(before.saturating_add(size));
        }
    }

    /// Warn once when the entries pass `bytes`, if that is below the default.
    pub fn set_kept_aside_warn(&self, bytes: u64) {
        let at = bytes.clamp(1, WARN_BYTES);
        self.fault.aside_warn_at.store(at, Ordering::Relaxed);
        // (The engine sets the bound after the open: what is already kept.)
        let held = self.fault.aside.1.load(Ordering::Relaxed);
        if held >= at {
            warn_size(held);
        }
    }

    /// How many entries there are, and their bytes on disk.
    pub fn kept_aside_size(&self) -> (u64, u64) {
        // (Counted, not remembered: a transaction that kept a row and failed
        // left the counters high.)
        if self.has_kept_aside() {
            let (mut n, mut bytes) = (0u64, 0u64);
            let r = self.db.read_tx();
            for guard in r.iter(&self.kept_aside) {
                let Ok((_, v)) = guard.into_inner() else {
                    return self.kept_aside_counters();
                };
                n = n.saturating_add(1);
                bytes = bytes.saturating_add(v.len() as u64);
            }
            self.fault.aside.0.store(n, Ordering::Relaxed);
            self.fault.aside.1.store(bytes, Ordering::Relaxed);
        }
        self.kept_aside_counters()
    }

    fn kept_aside_counters(&self) -> (u64, u64) {
        (
            self.fault.aside.0.load(Ordering::Relaxed),
            self.fault.aside.1.load(Ordering::Relaxed),
        )
    }

    /// Whether an entry may still be waiting for the log's word.
    pub(crate) fn has_open_kept_aside(&self) -> bool {
        self.open_kept_aside.load(Ordering::Relaxed) > 0
    }

    fn set_open_kept_aside(&self, open: u64) {
        self.open_kept_aside.store(open, Ordering::Relaxed);
    }

    fn note_kept_aside(&self, open: bool) {
        self.any_kept_aside.store(true, Ordering::Relaxed);
        self.aside_moved.fetch_add(1, Ordering::Relaxed);
        if open {
            self.open_kept_aside.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// At open: set the flag and the count of those the log may still decide.
    pub(crate) fn load_kept_aside(&self) -> Result<(), MetaError> {
        let r = self.db.read_tx();
        if r.iter(&self.kept_aside).next().is_none() {
            return Ok(());
        }
        self.any_kept_aside.store(true, Ordering::Relaxed);
        for guard in r.iter(&self.kept_aside) {
            self.note_aside_size(1, guard.into_inner()?.1.len() as u64);
        }
        let entries = self.kept_aside_entries()?;
        let open = entries.iter().filter(|(_, e)| !e.refused);
        self.set_open_kept_aside(open.clone().count() as u64);
        let mut index = self.open_aside_rids.lock().unwrap();
        index.extend(open.flat_map(|(_, e)| rids(&e.row)));
        Ok(())
    }

    fn kept_aside_entries(&self) -> Result<Vec<(Vec<u8>, Entry)>, MetaError> {
        let mut out = Vec::new();
        if !self.has_kept_aside() {
            return Ok(out);
        }
        for guard in self.db.read_tx().iter(&self.kept_aside) {
            let (k, v) = guard.into_inner()?;
            out.push((k.to_vec(), crate::record::from_bytes_exact(&v)?));
        }
        Ok(out)
    }

    /// How many entries there are.
    pub(crate) fn kept_aside_count_at(&self, r: &impl Readable) -> Result<u64, MetaError> {
        let mut n = 0u64;
        for guard in r.iter(&self.kept_aside) {
            guard.key()?;
            n = n.saturating_add(1);
        }
        Ok(n)
    }

    pub fn kept_aside_count(&self) -> Result<u64, MetaError> {
        Ok(self.kept_aside_entries()?.len() as u64)
    }

    /// Those of them that have the change itself, not its request alone ([`keep_request_tx`]).
    pub fn kept_changes_count(&self) -> Result<u64, MetaError> {
        let entries = self.kept_aside_entries()?;
        let changes = entries.iter().filter(|(_, e)| !is_request_only(&e.row));
        Ok(changes.count() as u64)
    }

    /// The records of the entry `id` names.
    pub fn kept_aside_records(&self, id: &str) -> Result<Option<Vec<LogRecord>>, MetaError> {
        let entries = self.kept_aside_entries()?;
        let found = entries.into_iter().find(|(k, _)| id_of(k) == id);
        Ok(found.map(|(_, e)| e.row.tx.records))
    }

    /// What `records` do, one line a change, as a kept-aside entry shows it.
    /// `all`: the records among which the files are made that have no name yet.
    pub fn describe_changes(&self, records: &[LogRecord], all: &[LogRecord]) -> Vec<String> {
        self.aside_changes(records, &made_by(all.iter()))
    }

    pub fn kept_aside(&self) -> Result<Vec<KeptAside>, MetaError> {
        self.judge_kept_aside()?;
        let entries = self.kept_aside_entries()?;
        // (The files that only an entry makes have a name nowhere else.)
        let records = entries.iter().flat_map(|(_, e)| &e.row.tx.records);
        let made = made_by(records);
        entries
            .iter()
            .map(|(k, e)| self.shown(k, e, &made))
            .collect()
    }

    /// What `entry` does, for a person.
    pub(super) fn changes_named(&self, entry: &Entry) -> Vec<String> {
        self.entry_changes(entry, &made_by(&entry.row.tx.records))
    }

    fn entry_changes(&self, entry: &Entry, made: &Made) -> Vec<String> {
        let row = &entry.row;
        let mut changes = match row.tx.records[..] {
            [LogRecord::Completed { rid }] if is_request_only(row) => vec![format!(
                "request {} of node {}, taken out by `repair drop-held`: this node has no copy of \
                 the change, another may list it",
                rid.seq, rid.node
            )],
            _ => self.aside_changes(&row.tx.records, made),
        };
        // (Unreadable: said below the list, by whoever reads the log's outcomes.)
        if entry.despite_drop
            && !entry.refused
            && may_be_in_log_tx(&self.db.read_tx(), self, row).unwrap_or(true)
        {
            changes.push("[may have run again since: compare before you repeat it]".into());
        }
        changes
    }

    fn shown(&self, key: &[u8], e: &Entry, made: &Made) -> Result<KeptAside, MetaError> {
        let size = postcard::to_allocvec(e)?.len() as u64;
        Ok(KeptAside {
            id: id_of(key),
            epoch: e.epoch,
            first: e.row.tx.first,
            last: e.row.tx.last,
            at_ms: e.at_ms,
            refused: e.refused,
            changes: self.entry_changes(e, made),
            origin: rids(&e.row).next().map(|rid| rid.node),
            size,
        })
    }

    /// Kept changes for a person, as `(how many there are, the first of them)`: the
    /// id `kept-aside --export` takes and what each does. Judges none.
    pub(super) fn kept_named(&self, limit: usize) -> Result<(u64, Vec<String>), MetaError> {
        let entries = self.kept_aside_entries()?;
        let made = made_by(entries.iter().flat_map(|(_, e)| &e.row.tx.records));
        let lines = entries.iter().take(limit).map(|(k, e)| {
            let changes = self.entry_changes(e, &made);
            format!("{}: {}", id_of(k), changes.join(", "))
        });
        Ok((entries.len() as u64, lines.collect()))
    }

    /// The same of the journal, a line for each transaction, with how many rows the
    /// lines stand for.
    pub(super) fn journal_named(&self, limit: usize) -> Result<(u64, Vec<String>), MetaError> {
        let txs = self.journal_txs_from(0, limit)?;
        // (One without records stands for rows that are gone.)
        let txs = txs.iter().filter(|tx| !tx.records.is_empty());
        let made = made_by(txs.clone().flat_map(|tx| &tx.records));
        let rows = txs.clone().map(|tx| tx.records.len() as u64).sum();
        let lines = txs.map(|tx| self.aside_changes(&tx.records, &made).join(", "));
        Ok((rows, lines.collect()))
    }

    /// What `records` do, on one line.
    pub(super) fn records_named(&self, records: &[LogRecord]) -> String {
        self.aside_changes(records, &made_by(records)).join(", ")
    }

    /// The path of `ino`: from the file system, else from the change in `made`
    /// that makes it (`true`: it may have another name by now). Where no name leads
    /// up to the root, the inode's number.
    fn aside_path(&self, ino: Ino, made: &Made) -> (String, bool) {
        let (mut top, mut below) = (ino, String::new());
        // (`made` can't lead in a circle for longer than it has names.)
        for _ in 0..=made.len() {
            if let Ok(Some(chain)) = self.ancestry(top) {
                let names = chain.iter().skip(1);
                let path: String = names.map(|(_, name)| format!("/{name}")).collect();
                let path = path + &below;
                let path = if path.is_empty() { "/".into() } else { path };
                return (path, !below.is_empty());
            }
            let Some((parent, name)) = made.get(&top) else {
                break;
            };
            below = format!("/{name}{below}");
            top = *parent;
        }
        (format!("inode {top}{below}"), !below.is_empty())
    }

    /// What `records` do, for a person: operation and path.
    pub(crate) fn changes_of(&self, records: &[LogRecord]) -> Vec<String> {
        self.aside_changes(records, &made_by(records))
    }

    /// What `records` do, operation and path, with the values set; where none can
    /// be named, the kinds of the records, so that no entry shows as nothing.
    fn aside_changes(&self, records: &[LogRecord], made: &Made) -> Vec<String> {
        use LogRecord as R;
        let created_as = RefCell::new(BTreeMap::new());
        let of = |ino| {
            let (path, by_kept_change) = self.aside_path(ino, made);
            if by_kept_change {
                created_as.borrow_mut().insert(ino, path.clone());
            }
            path
        };
        let at = |parent, name: &str| format!("{}/{name}", of(parent).trim_end_matches('/'));
        let mut out: Vec<String> = Vec::new();
        for record in records {
            let mut change = match record {
                R::Mkdir { parent, name, .. } => format!("mkdir {}", at(*parent, name)),
                R::Create { parent, name, .. } => format!("create {}", at(*parent, name)),
                R::Symlink { parent, name, .. } => format!("symlink {}", at(*parent, name)),
                R::Mknod { parent, name, .. } => format!("mknod {}", at(*parent, name)),
                R::Link { parent, name, .. } => format!("link {}", at(*parent, name)),
                R::Unlink { parent, name, .. } => format!("delete {}", at(*parent, name)),
                R::Rmdir { parent, name, .. } => format!("rmdir {}", at(*parent, name)),
                R::Rename {
                    parent,
                    name,
                    new_parent,
                    new_name,
                    ..
                } => format!(
                    "rename {} -> {}",
                    at(*parent, name),
                    at(*new_parent, new_name)
                ),
                R::Exchange {
                    parent,
                    name,
                    new_parent,
                    new_name,
                    ..
                } => format!(
                    "exchange {} <-> {}",
                    at(*parent, name),
                    at(*new_parent, new_name)
                ),
                R::WriteManifest {
                    ino,
                    size,
                    mtime_ns,
                    ..
                } => {
                    let mtime = at_seconds(*mtime_ns);
                    format!("write {} (size {size}, mtime {mtime})", of(*ino))
                }
                R::Setattr {
                    ino,
                    mode,
                    uid,
                    gid,
                    size,
                    atime_ns,
                    mtime_ns,
                    ..
                } => {
                    let set = [
                        mode.map(|m| format!("mode {:04o}", m & 0o7777)),
                        uid.map(|u| format!("uid {u}")),
                        gid.map(|g| format!("gid {g}")),
                        size.map(|s| format!("size {s}")),
                        atime_ns.map(|t| format!("atime {}", at_seconds(t))),
                        mtime_ns.map(|t| format!("mtime {}", at_seconds(t))),
                    ];
                    let set: Vec<_> = set.into_iter().flatten().collect();
                    let mut change = format!("set attributes {}", of(*ino));
                    if !set.is_empty() {
                        change += &format!(" ({})", set.join(", "));
                    }
                    change
                }
                R::SetXattr { ino, name, .. } => format!("set xattr {name} {}", of(*ino)),
                R::RemoveXattr { ino, name, .. } => format!("remove xattr {name} {}", of(*ino)),
                _ => continue,
            };
            for (ino, path) in created_as.take() {
                change += &format!(
                    " [inode {ino} was created as {path}, may have been renamed since; compare \
                     before you repeat it]"
                );
            }
            if !out.contains(&change) {
                out.push(change);
            }
        }
        if out.is_empty() {
            let kinds = records.iter().map(|r| {
                let text = format!("{r:?}");
                text.split([' ', '(', '{'])
                    .next()
                    .unwrap_or_default()
                    .to_string()
            });
            out.push(format!(
                "({}: no file name)",
                kinds.collect::<Vec<_>>().join(", ")
            ));
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::super::member::{
        drop_settled_rows_tx, member_rules_tx, note_log_tail_tx, put_row_tx, Facts, MemberTx,
    };
    use super::*;
    use crate::store::local::RowCommit;
    use crate::{BackupTx, MetaStore as _, Rid, TailAppend};

    fn rid(seq: u64) -> Rid {
        Rid {
            node: 2,
            incarnation: 1,
            seq,
        }
    }

    /// A row as taken from a backup's tail: it names no request itself.
    fn row(first: u64, name: &str) -> MemberTx {
        MemberTx::from_backup(BackupTx {
            first,
            last: first,
            records: vec![
                LogRecord::Create {
                    parent: 1,
                    name: name.into(),
                    ino: 100 + first,
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                    time_ns: 1,
                },
                LogRecord::Completed { rid: rid(first) },
            ],
            origin: (0, 0),
        })
    }

    fn put(meta: &Meta, rows: &[MemberTx]) {
        let mut tx = meta.db.write_tx();
        for r in rows {
            put_row_tx(&mut tx, meta, 1, r).unwrap();
        }
        tx.commit().unwrap();
    }

    /// The segment of epoch 2 that names how far epoch 1's tail reached.
    fn claim(meta: &Meta, through: u64) {
        let records = [LogRecord::TailFollowsThrough {
            prev_epoch: 1,
            through,
        }];
        let mut tx = meta.db.write_tx();
        note_log_tail_tx(&mut tx, meta, 2, &records, None).unwrap();
        member_rules_tx(
            &mut tx,
            meta,
            &Facts {
                epoch: 2,
                through: 0,
                rows: &[],
                records: &records,
                first_of_epoch: true,
                own: false,
            },
        )
        .unwrap();
        tx.commit().unwrap();
    }

    fn paths(meta: &Meta) -> Vec<(u64, bool)> {
        let entries = meta.kept_aside().unwrap();
        entries.iter().map(|e| (e.first, e.refused)).collect()
    }

    /// A `DropHeld` retired a number, and the copy holds another change under
    /// it than the retired row that comes: that change is kept, and stays
    /// listed. The retired row itself is not.
    #[test]
    fn another_change_under_a_retired_number_is_kept() {
        let mut other = row(3, "d");
        other.tx.records[1] = LogRecord::Completed { rid: rid(4) };
        for (held, kept) in [(other, vec![(3, false)]), (row(3, "c"), vec![])] {
            let meta = Meta::open_in_memory().unwrap();
            put(&meta, std::slice::from_ref(&held));
            meta.test_drop_number((1, 3), Some(rid(3)));
            put(&meta, &[row(3, "c")]);
            meta.judge_kept_aside().unwrap();
            assert_eq!(paths(&meta), kept, "held {held:?}");
        }
    }

    /// Past the claim's `through`, and under the floor of a claim without a
    /// tail.
    #[test]
    fn a_row_the_claim_leaves_out_is_kept_aside() {
        for (through, kept) in [(2, vec![(3, false)]), (0, vec![(2, false), (3, false)])] {
            let meta = Meta::open_in_memory().unwrap();
            put(&meta, &[row(2, "b"), row(3, "c")]);
            claim(&meta, through);
            assert_eq!(paths(&meta), kept, "through {through}");
            assert_eq!(meta.kept_aside_count().unwrap(), kept.len() as u64);
        }
    }

    /// The log has the request: executed, nothing is kept, even past
    /// `through`; refused, the change is not in and stays counted.
    #[test]
    fn the_logs_outcome_decides_only_if_it_matches() {
        for refused in [false, true] {
            let meta = Meta::open_in_memory().unwrap();
            let outcome = if refused {
                LogRecord::Refused {
                    rid: rid(3),
                    code: crate::store::spec::ABANDONED_CODE,
                }
            } else {
                LogRecord::Completed { rid: rid(3) }
            };
            put(&meta, &[row(3, "c")]);
            meta.apply_records(&[outcome]).unwrap();
            claim(&meta, 0);
            let kept = if refused { vec![(3, true)] } else { vec![] };
            assert_eq!(paths(&meta), kept, "refused: {refused}");
        }
    }

    /// An entry the log answers later no longer counts; one it refuses does.
    #[test]
    fn a_later_outcome_is_noted() {
        for refused in [false, true] {
            let meta = Meta::open_in_memory().unwrap();
            put(&meta, &[row(3, "c")]);
            claim(&meta, 0);
            assert_eq!(meta.kept_aside_count().unwrap(), 1);
            let outcome = if refused {
                LogRecord::Refused {
                    rid: rid(3),
                    code: crate::store::spec::ABANDONED_CODE,
                }
            } else {
                LogRecord::Completed { rid: rid(3) }
            };
            meta.apply_records(&[outcome]).unwrap();
            let mut tx = meta.db.write_tx();
            note_answered_tx(&mut tx, &meta, &Now::default()).unwrap();
            tx.commit().unwrap();
            assert_eq!(meta.kept_aside_count().unwrap(), u64::from(refused));
            assert_eq!(meta.kept_aside_moves(), (1, u64::from(!refused)));
        }
    }

    /// A row that arrives in the copy after the claim (the deposed holder's
    /// strand), and one a rebuild judges without applying a segment.
    #[test]
    fn a_row_put_or_judged_after_the_claim_is_kept_aside() {
        let meta = Meta::open_in_memory().unwrap();
        claim(&meta, 0);
        put(&meta, &[row(3, "c")]);
        assert_eq!(paths(&meta), [(3, false)]);
        assert_eq!(meta.member_copy_rows_total().unwrap(), 0);

        let other = Meta::open_in_memory().unwrap();
        put(&other, &[row(3, "c")]);
        claim(&meta, 0);
        claim(&other, 0);
        let mut tx = other.db.write_tx();
        drop_settled_rows_tx(&mut tx, &other).unwrap();
        tx.commit().unwrap();
        assert_eq!(paths(&other), [(3, false)]);
    }

    /// A seq given out again after a power loss is another row; a row with
    /// no change is none.
    #[test]
    fn entries_are_one_per_change() {
        let meta = Meta::open_in_memory().unwrap();
        claim(&meta, 0);
        put(&meta, &[row(3, "c")]);
        put(&meta, &[row(3, "c")]);
        put(&meta, &[row(3, "d")]);
        let mut nothing = row(4, "e");
        nothing.tx.records.remove(0);
        put(&meta, &[nothing]);
        assert_eq!(paths(&meta), [(3, false), (3, false)]);
    }

    /// Entries stay on disk over a restart.
    #[test]
    fn an_entry_stays_over_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let meta = Meta::open(dir.path()).unwrap();
        claim(&meta, 0);
        put(&meta, &[row(3, "c")]);
        let size = meta.kept_aside_size();
        assert!(size.0 == 1 && size.1 > 0, "{size:?}");
        drop(meta);
        let meta = Meta::open(dir.path()).unwrap();
        assert_eq!(meta.kept_aside_count().unwrap(), 1);
        assert_eq!(meta.kept_aside_size(), size);
        let entry = meta.kept_aside().unwrap().remove(0);
        assert_eq!((entry.epoch, entry.first, entry.last), (1, 3, 3));
        assert!(meta.kept_aside_records(&entry.id).unwrap().is_some());
    }

    /// A lone node answers from its own disk: its row is kept as any other. An
    /// archive row was not answered before the archive had it.
    #[test]
    fn a_lone_nodes_row_is_kept_and_an_archive_row_is_not() {
        for (class, kept) in [(RowCommit::LONE, 1), (RowCommit::ARCHIVE, 0)] {
            let meta = Meta::open_in_memory().unwrap();
            claim(&meta, 0);
            let mut own = row(3, "c");
            own.class = class;
            put(&meta, &[own]);
            assert_eq!(meta.kept_aside_count().unwrap(), kept, "{class:?}");
        }
    }

    /// Two claims of one epoch, the second lower: the rows its marker drops
    /// are kept, whatever the store's highest `through` says.
    #[test]
    fn a_lower_second_marker_keeps_what_it_drops() {
        let meta = Meta::open_in_memory().unwrap();
        claim(&meta, 10);
        put(&meta, &[row(7, "g")]);
        assert_eq!(paths(&meta), []);
        claim(&meta, 5);
        assert_eq!(paths(&meta), [(7, false)]);
        assert_eq!(meta.member_copy_rows_total().unwrap(), 0);
    }

    /// The new holder appends before this replica has applied its segment:
    /// the older tail's row moves here, not due yet, and goes when the log
    /// shows its change.
    #[test]
    fn an_older_tail_is_kept_until_the_log_shows_it() {
        let meta = Meta::open_in_memory().unwrap();
        meta.backup_append(1, &[row(3, "c").tx]).unwrap();
        meta.backup_append(2, &[row(9, "z").tx]).unwrap();
        meta.backup_trim(2, 0, &[]).unwrap();
        assert_eq!(meta.backup_tail(1).unwrap().len(), 0);
        assert_eq!(paths(&meta), [(3, false)]);
        meta.apply_segment(
            1,
            2,
            &[LogRecord::Completed { rid: rid(3) }],
            &Default::default(),
        )
        .unwrap();
        assert_eq!(paths(&meta), []);
        assert_eq!(
            meta.kept_aside_size(),
            (0, 0),
            "an entry gone is not counted"
        );
    }

    /// A row trimmed on the holder's word, ahead of the log: no reader of the
    /// tail sees it, it waits over a restart, and it goes once the log here
    /// has passed it. Nothing stays behind where the log has the change.
    #[test]
    fn a_row_trimmed_ahead_of_the_log_is_hidden_until_the_log_has_it() {
        for (carried, kept) in [(3, vec![]), (7, vec![(3, false)])] {
            for take_over in [true, false] {
                let dir = tempfile::tempdir().unwrap();
                let meta = Meta::open(dir.path()).unwrap();
                meta.backup_append(1, &[row(3, "c").tx]).unwrap();
                meta.backup_trim(1, 3, &[]).unwrap();
                let check = |m: &Meta| {
                    assert!(m.backup_tail(1).unwrap().is_empty());
                    assert!(m.backup_tail_all().unwrap().is_empty());
                    assert_eq!(m.backup_acked(1).unwrap(), 0);
                    let (rows, bytes) = m.kept_aside_waiting_size().unwrap();
                    assert!(rows == 1 && bytes > 0, "{rows} rows, {bytes} bytes");
                    assert_eq!(paths(m), []);
                };
                check(&meta);
                // (The rows are on disk as they were, with the mark beside.)
                drop(meta);
                let meta = Meta::open(dir.path()).unwrap();
                check(&meta);
                if take_over {
                    // (What a claimant's gate and a new role do.)
                    meta.backup_clear().unwrap();
                    assert_eq!(paths(&meta), [(3, false)], "nothing shows it yet");
                } else {
                    let records = [LogRecord::Completed { rid: rid(carried) }];
                    meta.apply_segment_rows(
                        1,
                        1,
                        3,
                        &[3],
                        &[(0, 0)],
                        &records,
                        &Default::default(),
                    )
                    .unwrap();
                    assert_eq!(paths(&meta), kept, "carried {carried}");
                }
                assert_eq!(meta.kept_aside_waiting().unwrap(), 0);
                assert!(!meta.has_tail_marks());
                assert_eq!(meta.db.read_tx().iter(&meta.backup_tail).count(), 0);
            }
        }
    }

    /// A trim that runs between the reading of a mark and the removal of the
    /// rows below it waits for the removal: the mark it sets stands, and the
    /// row it hides stays hidden, over a restart too.
    #[test]
    fn a_trim_during_the_removal_of_hidden_rows_keeps_its_mark() {
        let dir = tempfile::tempdir().unwrap();
        let meta = std::sync::Arc::new(Meta::open(dir.path()).unwrap());
        meta.backup_append(1, &[row(3, "c").tx, row(4, "d").tx])
            .unwrap();
        meta.backup_trim(1, 3, &[]).unwrap();
        assert_eq!(meta.tail_from(1), 4);
        let (started, trim) = std::sync::mpsc::channel();
        let other = meta.clone();
        crate::store::backup::BEFORE_DROP_TX.with(|h| {
            *h.borrow_mut() = Some(Box::new(move || {
                let trim = std::thread::spawn(move || other.backup_trim(1, 4, &[]).unwrap());
                // Ended, or waiting for the removal: bounded either way.
                for _ in 0..30 {
                    if trim.is_finished() {
                        break;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
                started.send(trim).unwrap();
            }));
        });
        meta.apply_segment_rows(
            1,
            1,
            3,
            &[3],
            &[(0, 0)],
            &[LogRecord::Completed { rid: rid(3) }],
            &Default::default(),
        )
        .unwrap();
        trim.try_recv().expect("the hook ran").join().unwrap();
        let check = |m: &Meta| {
            assert_eq!(m.tail_from(1), 5);
            assert!(m.backup_tail(1).unwrap().is_empty());
            assert_eq!(m.backup_acked(1).unwrap(), 0);
            assert_eq!(m.kept_aside_waiting().unwrap(), 1);
        };
        check(&meta);
        drop(meta);
        check(&Meta::open(dir.path()).unwrap());
    }

    /// Rows sent again from at or below the mark are stored as into a tail
    /// without the hidden ones. The very same row is just written; another one
    /// for its number leaves the hidden one to be judged.
    #[test]
    fn an_append_below_the_mark_replaces_the_hidden_rows() {
        for (again, kept) in [("c", 0), ("d", 1)] {
            let meta = Meta::open_in_memory().unwrap();
            meta.backup_append(1, &[row(3, "c").tx]).unwrap();
            meta.backup_trim(1, 3, &[]).unwrap();
            let mut sent = row(3, again).tx;
            if again != "c" {
                sent.records[1] = LogRecord::Completed { rid: rid(8) };
            }
            meta.backup_append(1, std::slice::from_ref(&sent)).unwrap();
            assert_eq!(meta.backup_tail(1).unwrap(), [sent]);
            assert_eq!(meta.backup_acked(1).unwrap(), 3);
            assert_eq!(paths(&meta).len(), kept, "{again}");
        }
    }

    /// A delegate's stream goes like any stored row: what the log does not
    /// have is kept.
    #[test]
    fn a_delegates_rows_are_judged() {
        let deleg = |idx: u64| crate::DelegateTx {
            idx,
            rid: Some(rid(idx)),
            records: row(idx, "c").tx.records,
            deps: Default::default(),
        };
        let meta = Meta::open_in_memory().unwrap();
        meta.deleg_backup_append(5, 0, &[deleg(1), deleg(2), deleg(3)])
            .unwrap();
        let records = [LogRecord::Completed { rid: rid(1) }];
        meta.apply_segment(1, 1, &records, &Default::default())
            .unwrap();
        meta.deleg_backup_clear(5).unwrap();
        assert_eq!(paths(&meta), [(2, false), (3, false)]);
    }

    /// The check's view of what is stored reads each kind of row by its type.
    #[test]
    fn stored_requests_are_read_from_all_three_kinds_of_row() {
        let meta = Meta::open_in_memory().unwrap();
        meta.backup_append(1, &[row(3, "c").tx]).unwrap();
        put(&meta, &[row(5, "d")]);
        let deleg = crate::DelegateTx {
            idx: 7,
            rid: Some(rid(7)),
            records: Vec::new(),
            deps: Default::default(),
        };
        meta.deleg_backup_append(2, 0, &[deleg]).unwrap();
        let held = meta.stored_rids_for_tests().unwrap();
        assert!(
            [3, 5, 7].iter().all(|s| held.contains(&rid(*s))),
            "{held:?}"
        );
    }

    /// A transaction that kept a row and failed leaves no count behind.
    #[test]
    fn an_aborted_keep_is_not_counted() {
        let meta = Meta::open_in_memory().unwrap();
        let mut tx = meta.db.write_tx();
        let now = Now::default();
        let row = row(3, "c");
        judge_tx(&mut tx, &meta, 1, &row, Why::LeftOut(&now)).unwrap();
        tx.rollback();
        assert_eq!(meta.kept_aside_size(), (0, 0));
    }

    /// A segment that speaks of no entry's request reads none of them; the
    /// one that does is noted.
    #[test]
    fn only_a_segment_that_speaks_of_an_entry_reads_them() {
        let meta = Meta::open_in_memory().unwrap();
        claim(&meta, 0);
        put(&meta, &[row(3, "c")]);
        for (carried, left) in [(9, 1), (3, 0)] {
            let mut tx = meta.db.write_tx();
            let now = Now::of(&[LogRecord::Completed { rid: rid(carried) }]);
            note_answered_tx(&mut tx, &meta, &now).unwrap();
            tx.commit().unwrap();
            assert_eq!(meta.kept_aside_count().unwrap(), left);
        }
    }

    /// A re-ship of the own tail that shipped is the log's here too: its row
    /// going later keeps nothing.
    #[test]
    fn a_shipped_re_ship_is_not_kept() {
        use crate::MetaStore as _;
        let meta = Meta::open_in_memory().unwrap();
        let mut tail = row(1, "c").tx;
        // (One seq per record, as a journal gives them.)
        tail.last = 2;
        meta.backup_append(1, std::slice::from_ref(&tail)).unwrap();
        let args = crate::store::spec::TailArgs {
            epoch: 1,
            through: tail.last,
            config_version: 3,
            class: None,
        };
        let report = meta.reship_at_takeover(None, Some(args)).unwrap();
        assert_eq!(report.tail_applied, 1, "setup: {report:?}");
        let journal = meta.take_journal(usize::MAX).unwrap();
        let seqs: Vec<u64> = journal.iter().map(|(seq, _)| *seq).collect();
        meta.ack_journal_rows_at(&seqs, 1).unwrap();
        meta.keep_aside_for_tests(1, tail).unwrap();
        assert_eq!(paths(&meta), []);
    }

    /// A store with a kept change is not an empty one: whoever deletes by
    /// that answer keeps it, and is told why.
    #[test]
    fn a_kept_change_makes_the_store_not_empty() {
        let meta = Meta::open_in_memory().unwrap();
        meta.keep_aside_for_tests(1, row(3, "c").tx).unwrap();
        let held = meta.unshipped().unwrap();
        assert_eq!(held.kept, 1);
        assert!(!held.is_empty());
        assert!(held.to_string().contains("do not delete"), "{held}");
        assert!(held.only_releases(), "an unmount does not wait for it");
    }

    /// An op and a row are one change if all that both say is the same.
    #[test]
    fn a_change_is_known_by_what_it_did() {
        let s = String::from;
        let made = |records: Vec<LogRecord>| {
            MemberTx::from_backup(BackupTx {
                first: 1,
                last: records.len() as u64,
                records,
                origin: (0, 0),
            })
        };
        let time_ns = 5;
        // (Each op and its record for the numbers and names given.)
        type Made = (MutateOp, LogRecord);
        type Making = fn(u64, u64, String, String) -> Made;
        let kinds: [Making; 6] = [
            |a, b, n, m| {
                let (parent, name, _, _) = (a, n, b, m);
                let op = MutateOp::Unlink {
                    parent,
                    name: name.clone(),
                };
                let time_ns = 5;
                (
                    op,
                    LogRecord::Unlink {
                        parent,
                        name,
                        time_ns,
                    },
                )
            },
            |a, b, n, m| {
                let (parent, name, _, _) = (a, n, b, m);
                let op = MutateOp::Rmdir {
                    parent,
                    name: name.clone(),
                };
                let time_ns = 5;
                (
                    op,
                    LogRecord::Rmdir {
                        parent,
                        name,
                        time_ns,
                    },
                )
            },
            |a, b, n, m| {
                let op = MutateOp::Rename {
                    parent: a,
                    name: n.clone(),
                    new_parent: b,
                    new_name: m.clone(),
                    noreplace: false,
                };
                let record = LogRecord::Rename {
                    parent: a,
                    name: n,
                    new_parent: b,
                    new_name: m,
                    time_ns: 5,
                };
                (op, record)
            },
            |a, b, n, m| {
                let op = MutateOp::Exchange {
                    parent: a,
                    name: n.clone(),
                    new_parent: b,
                    new_name: m.clone(),
                };
                let record = LogRecord::Exchange {
                    parent: a,
                    name: n,
                    new_parent: b,
                    new_name: m,
                    time_ns: 5,
                    ino: 8,
                    new_ino: 9,
                };
                (op, record)
            },
            |a, _, n, m| {
                let op = MutateOp::SetXattr {
                    ino: a,
                    name: n.clone(),
                    value: m.clone().into(),
                    mode: 1,
                };
                let record = LogRecord::SetXattr {
                    ino: a,
                    name: n,
                    value: m.into(),
                    time_ns: 5,
                };
                (op, record)
            },
            |a, _, n, _| {
                let op = MutateOp::RemoveXattr {
                    ino: a,
                    name: n.clone(),
                };
                let record = LogRecord::RemoveXattr {
                    ino: a,
                    name: n,
                    time_ns: 5,
                };
                (op, record)
            },
        ];
        let all: Vec<Vec<Made>> = kinds
            .iter()
            .map(|kind| {
                let mut made = vec![
                    kind(1, 2, s("n"), s("m")),
                    kind(3, 2, s("n"), s("m")),
                    kind(1, 3, s("n"), s("m")),
                    kind(1, 2, s("o"), s("m")),
                    kind(1, 2, s("n"), s("o")),
                ];
                // (A kind that has no second number or name makes the first one again.)
                let first = made[0].clone();
                let mut at = 0;
                made.retain(|m| {
                    at += 1;
                    at == 1 || *m != first
                });
                made
            })
            .collect();
        assert_eq!(
            all.iter().map(Vec::len).collect::<Vec<_>>(),
            [3, 3, 5, 5, 4, 3]
        );
        let all: Vec<Made> = all.into_iter().flatten().collect();
        let done = LogRecord::Completed { rid: rid(1) };
        for (i, (op, _)) in all.iter().enumerate() {
            for (j, (_, record)) in all.iter().enumerate() {
                let one = made(vec![record.clone(), done.clone()]);
                assert_eq!(is_change_of(&one, rid(1), op), i == j, "{op:?}, {record:?}");
                // (Two changes are not one, and a batch is all that is in it.)
                let two = vec![record.clone(), record.clone()];
                assert!(!is_change_of(&made(two.clone()), rid(1), op));
                let batch = MutateOp::Records { records: two };
                assert!(!is_change_of(&one, rid(1), &batch));
            }
        }
        let atime = LogRecord::Atime {
            ino: 1,
            atime_ns: 1,
            time_ns,
        };
        let empty = MutateOp::Records {
            records: vec![atime.clone()],
        };
        assert!(!is_change_of(&made(vec![atime, done]), rid(1), &empty));
    }

    /// Every removal of a stored row goes through [`discard_tx`], so that a
    /// new one cannot forget to say why; and every write over one judges the
    /// row that loses. The writes counted here are those that are there today. A new one: see that it cannot lose a
    /// row, then count it here.
    #[test]
    fn every_removal_of_a_stored_row_is_judged() {
        let files = [
            // Two of backup.rs's inserts are in `make_room_tx` and write spans without records:
            // what a cut hole has outside the new row, and what stays of a removed span below
            // it. Each takes a key inside a span that the same transaction has just dropped or
            // judged (stored spans do not lie over each other), so no row is written over.
            ("backup.rs", include_str!("backup.rs"), 0, 10),
            ("member.rs", include_str!("member.rs"), 0, 7),
            ("spec.rs", include_str!("spec.rs"), 0, 0),
            ("local.rs", include_str!("local.rs"), 0, 0),
            ("bootstrap.rs", include_str!("bootstrap.rs"), 0, 0),
        ];
        for (name, source, removals, writes) in files {
            let code = source.split("#[cfg(test)]\nmod ").next().unwrap();
            let code: String = code.split_whitespace().collect();
            let count = |what: &str| {
                code.matches(&format!("{what}(&meta.backup_tail")).count()
                    + code.matches(&format!("{what}(&self.backup_tail")).count()
            };
            assert_eq!(count("remove"), removals, "{name}: use aside::discard_tx");
            assert_eq!(
                count("insert"),
                writes,
                "{name}: judge the row written over"
            );
        }
    }

    /// A hidden row is not a stored row to a tail that a claim adopts: the hole that the claim
    /// brings for its number stands, and the row is judged.
    #[test]
    fn a_hidden_row_is_not_cut_out_of_an_adopted_hole() {
        let meta = Meta::open_in_memory().unwrap();
        meta.backup_append(1, &[row(3, "c").tx]).unwrap();
        meta.backup_trim(1, 3, &[]).unwrap();
        assert_eq!(meta.tail_from(1), 4, "setup: hidden");
        let hole = BackupTx {
            first: 3,
            last: 3,
            records: Vec::new(),
            origin: (0, 0),
        };
        let held = meta.backup_adopt(1, std::slice::from_ref(&hole)).unwrap();
        assert_eq!(held, TailAppend::Held);
        assert_eq!(meta.backup_tail(1).unwrap(), [hole]);
        assert_eq!(paths(&meta), [(3, false)], "the hidden row is kept");
    }

    /// The seq of a covered row given out again with another change: the
    /// outcomes say the log has another row.
    #[test]
    fn a_seq_given_out_again_does_not_count_as_carried() {
        let meta = Meta::open_in_memory().unwrap();
        put(&meta, &[row(3, "c")]);
        let other = [LogRecord::Completed { rid: rid(7) }];
        let mut tx = meta.db.write_tx();
        member_rules_tx(
            &mut tx,
            &meta,
            &Facts {
                epoch: 1,
                through: 3,
                rows: &[3],
                records: &other,
                first_of_epoch: false,
                own: false,
            },
        )
        .unwrap();
        tx.commit().unwrap();
        assert_eq!(meta.member_copy_rows_total().unwrap(), 0);
        assert_eq!(paths(&meta), [(3, false)]);
    }

    /// A retry this node ships itself: its outcomes are in what is shipped.
    #[test]
    fn a_shipped_retry_is_noted() {
        let meta = Meta::open_in_memory().unwrap();
        claim(&meta, 0);
        put(&meta, &[row(3, "c")]);
        let mut tx = meta.db.write_tx();
        let now = Now::of(&[LogRecord::Completed { rid: rid(3) }]);
        note_answered_tx(&mut tx, &meta, &now).unwrap();
        tx.commit().unwrap();
        assert_eq!(meta.kept_aside_count().unwrap(), 0);
    }

    /// An entry whose records name no file still shows as something.
    #[test]
    fn an_entry_without_a_file_name_is_named_by_its_kind() {
        let meta = Meta::open_in_memory().unwrap();
        claim(&meta, 0);
        let mut quota = row(3, "c");
        quota.tx.records[0] = LogRecord::SetXattr {
            ino: 1,
            name: "user.k".into(),
            value: vec![1],
            time_ns: 1,
        };
        put(&meta, &[quota]);
        assert!(!meta.kept_aside().unwrap()[0].changes.is_empty());
    }

    /// A kept change of a file that only kept changes made is named by its path, and what it
    /// set by its value. The path is marked as the one it was created with: another file can have
    /// it by now. A file nothing names is not shown as the root folder.
    #[test]
    fn a_kept_change_shows_its_file_and_the_values() {
        use crate::MetaStore as _;
        let meta = Meta::open_in_memory().unwrap();
        claim(&meta, 0);
        let set = |ino, mode, mtime_ns| LogRecord::Setattr {
            ino,
            mode,
            uid: None,
            gid: Some(7),
            size: None,
            atime_ns: None,
            mtime_ns,
            time_ns: 1,
        };
        let mut dir = row(3, "d");
        dir.tx.records[0] = LogRecord::Mkdir {
            parent: 1,
            name: "d".into(),
            ino: 50,
            mode: 0o755,
            uid: 0,
            gid: 0,
            time_ns: 1,
        };
        let mut file = row(4, "f");
        let LogRecord::Create { parent, ino, .. } = &mut file.tx.records[0] else {
            unreachable!()
        };
        (*parent, *ino) = (50, 51);
        let mut rows = [
            dir,
            file,
            row(5, "x"),
            row(6, "x"),
            row(7, "x"),
            row(8, "x"),
            row(9, "x"),
        ];
        rows[2].tx.records[0] = set(51, Some(0o100_640), None);
        rows[3].tx.records[0] = set(51, None, Some(-1_500_000_000));
        rows[4].tx.records[0] = set(99, Some(0o4711), None);
        rows[5].tx.records[0] = LogRecord::Exchange {
            parent: 50,
            name: "f".into(),
            new_parent: 1,
            new_name: "g".into(),
            time_ns: 1,
            ino: 51,
            new_ino: 98,
        };
        rows[6].tx.records[0] = LogRecord::Setattr {
            ino: 99,
            mode: None,
            uid: None,
            gid: None,
            size: None,
            atime_ns: None,
            mtime_ns: None,
            time_ns: 1,
        };
        put(&meta, &rows);
        // (Another file has the path here: the program ran again.)
        let dir = meta.mkdir(1, "d", 0o755, 0, 0).unwrap().ino;
        let again = meta.create(dir, "f", 0o644, 0, 0).unwrap().ino;
        assert_ne!((dir, again), (50, 51), "setup");
        let mut shown = meta.kept_aside().unwrap();
        shown.sort_by_key(|k| k.first);
        let shown: Vec<_> = shown.into_iter().flat_map(|k| k.changes).collect();
        let created_as = |ino, path| {
            format!(
                "[inode {ino} was created as {path}, may have been renamed since; compare before \
                 you repeat it]"
            )
        };
        let file = created_as(51, "/d/f");
        assert_eq!(
            shown,
            [
                "mkdir /d".to_owned(),
                format!("create /d/f {}", created_as(50, "/d")),
                format!("set attributes /d/f (mode 0640, gid 7) {file}"),
                format!("set attributes /d/f (gid 7, mtime @-1.500000000) {file}"),
                "set attributes inode 99 (mode 4711, gid 7)".to_owned(),
                format!("exchange /d/f <-> /g {}", created_as(50, "/d")),
                "set attributes inode 99".to_owned(),
            ]
        );
    }

    /// The row goes, the pending upload of its chunks stays.
    #[test]
    fn keeping_aside_leaves_a_pending_upload() {
        let meta = Meta::open_in_memory().unwrap();
        let chunk = replicix_chunkfmt::ChunkHash([7; 32]);
        meta.add_pending_upload(&chunk, 103).unwrap();
        claim(&meta, 0);
        put(&meta, &[row(3, "c")]);
        assert_eq!(paths(&meta), [(3, false)]);
        assert_eq!(meta.pending_uploads().unwrap(), [(chunk, 103)]);
    }

    /// A node unlisted in epoch 1 keeps rows 3..=5 that nothing judged; the
    /// log then carries the epoch through 10 and epoch 2 ships. Claiming
    /// epoch 3, it adopts the inherited tail from 11: what it kept must not
    /// stand in the way.
    #[test]
    fn left_over_rows_never_block_a_later_claim() {
        let meta = Meta::open_in_memory().unwrap();
        let old = [row(3, "c").tx, row(4, "d").tx, row(5, "e").tx];
        meta.backup_append(1, &old).unwrap();
        meta.backup_clear().unwrap();
        meta.apply_segment(1, 2, &[], &Default::default()).unwrap();
        let taken = meta
            .backup_append_contiguous(1, &[row(11, "k").tx])
            .unwrap();
        assert_eq!(taken, crate::TailAppend::Held);
    }

    /// Two rows at one place of the copy: the one not stored is judged.
    #[test]
    fn a_row_written_over_in_the_copy_is_kept_aside() {
        let meta = Meta::open_in_memory().unwrap();
        put(&meta, &[row(3, "c")]);
        let mut other = row(3, "d");
        other.tx.records[1] = LogRecord::Completed { rid: rid(7) };
        put(&meta, &[other]);
        assert_eq!(paths(&meta), [(3, false)]);
        assert!(meta.kept_aside().unwrap()[0].changes[0].ends_with('c'));
    }

    /// Bookkeeping records are no change: no entry.
    #[test]
    fn a_row_of_bookkeeping_is_not_kept() {
        let meta = Meta::open_in_memory().unwrap();
        claim(&meta, 0);
        let mut book = row(3, "c");
        book.tx.records[0] = LogRecord::InboxAck {
            epoch: 1,
            node: 2,
            n: 1,
            i: 0,
        };
        put(&meta, &[book]);
        assert_eq!(paths(&meta), []);
    }

    /// A new folder with a new file in it, all of it kept aside: a write to the
    /// file and new attributes name its path, not the root. A file that nothing
    /// names shows its number.
    #[test]
    fn a_file_whose_creation_is_kept_too_shows_its_path() {
        let meta = Meta::open_in_memory().unwrap();
        let there = meta.mkdir(1, "there", 0o755, 0, 0).unwrap().ino;
        let mode = |ino| LogRecord::Setattr {
            ino,
            mode: Some(0o600),
            uid: None,
            gid: None,
            size: None,
            atime_ns: None,
            mtime_ns: None,
            time_ns: 1,
        };
        let folder = LogRecord::Mkdir {
            parent: there,
            name: "new".into(),
            ino: 500,
            mode: 0o755,
            uid: 0,
            gid: 0,
            time_ns: 1,
        };
        let file = LogRecord::Create {
            parent: 500,
            name: "f".into(),
            ino: 501,
            mode: 0o644,
            uid: 0,
            gid: 0,
            time_ns: 1,
        };
        let changes = [folder, file, mode(501), mode(there), mode(1), mode(777)];
        for (first, change) in (3..).zip(changes) {
            let mut kept = row(first, "x").tx;
            kept.records[0] = change;
            meta.keep_aside_for_tests(1, kept).unwrap();
        }
        let shown: Vec<_> = (meta.kept_aside().unwrap().into_iter())
            .flat_map(|e| e.changes)
            .collect();
        assert_eq!(
            shown,
            [
                "mkdir /there/new",
                "create /there/new/f [inode 500 was created as /there/new, may have been \
                 renamed since; compare before you repeat it]",
                "set attributes /there/new/f (mode 0600) [inode 501 was created as \
                 /there/new/f, may have been renamed since; compare before you repeat it]",
                "set attributes /there (mode 0600)",
                "set attributes / (mode 0600)",
                "set attributes inode 777 (mode 0600)",
            ]
        );
    }
}

#[cfg(test)]
mod request_key_tests {
    use super::*;
    use crate::{BackupTx, TouchSet};

    fn rid(seq: u64) -> Rid {
        Rid {
            node: 9,
            incarnation: 1,
            seq,
        }
    }

    fn row(first: u64, seq: u64) -> MemberTx {
        let create = LogRecord::Create {
            parent: 1,
            name: format!("f{seq}"),
            ino: (1u64 << 40) | (100 + seq),
            mode: 0o644,
            uid: 0,
            gid: 0,
            time_ns: 1,
        };
        MemberTx::from_backup(BackupTx {
            first,
            last: first,
            records: vec![create, LogRecord::Completed { rid: rid(seq) }],
            origin: (0, 0),
        })
    }

    fn keep(meta: &Meta, rows: impl Iterator<Item = MemberTx>) {
        let mut tx = meta.db.write_tx();
        for row in rows {
            judge_tx(&mut tx, meta, 1, &row, Why::Forgotten).unwrap();
        }
        tx.commit().unwrap();
    }

    /// A change leaving the replay queue reads the one entry of its request,
    /// however long the list is.
    #[test]
    fn keeping_a_change_reads_its_own_entry_alone() {
        for listed in [1_000, 10_000] {
            let meta = Meta::open_in_memory().unwrap();
            keep(&meta, (1..=listed).map(|n| row(n, n)));
            let before = meta.aside_entry_reads.load(Ordering::Relaxed);
            // One that is listed already, and one that is not.
            keep(&meta, [row(0, 7), row(0, listed + 1)].into_iter());
            let read = meta.aside_entry_reads.load(Ordering::Relaxed) - before;
            assert_eq!(read, 1, "{listed} entries");
            assert_eq!(meta.kept_aside_count().unwrap(), listed + 1);
        }
    }

    /// A change from the replay queue has no place, and is listed once with its copy that has
    /// one, whichever comes first. Another change under the same number (a node that lost its
    /// state folder gives it out again) has its own line, and so has one in a row with another
    /// request. Fails before: the number alone decided, and a change went without a line.
    #[test]
    fn another_change_under_the_same_request_has_its_own_line() {
        let with = |first, change: u64, others: &[u64]| {
            let mut row = row(first, change);
            row.tx.records[1] = LogRecord::Completed { rid: rid(1) };
            let done = |seq: &u64| LogRecord::Completed { rid: rid(*seq) };
            row.tx.records.extend(others.iter().map(done));
            row
        };
        for (one, other, want) in [
            (with(0, 1, &[]), with(0, 1, &[]), 1),
            (with(5, 1, &[]), with(0, 1, &[]), 1),
            (with(0, 1, &[]), with(0, 2, &[]), 2),
            (with(5, 1, &[]), with(0, 2, &[]), 2),
            (with(5, 1, &[8]), with(0, 1, &[]), 2),
            (with(5, 1, &[]), with(0, 1, &[8]), 2),
        ] {
            for rows in [[&one, &other], [&other, &one]] {
                let meta = Meta::open_in_memory().unwrap();
                keep(&meta, rows.into_iter().cloned());
                let listed = meta.kept_aside_count().unwrap();
                assert_eq!(listed, want, "{rows:?}");
            }
        }
    }

    #[test]
    fn an_entry_that_ends_leaves_no_key_behind() {
        let meta = Meta::open_in_memory().unwrap();
        keep(&meta, [row(0, 1), row(2, 2)].into_iter());
        for seq in [1, 2] {
            let records = row(0, seq).tx.records;
            meta.apply_segment(seq, 1, &records, &TouchSet::default())
                .unwrap();
        }
        meta.judge_kept_aside().unwrap();
        assert_eq!(meta.kept_aside_count().unwrap(), 0);
        let r = meta.db.read_tx();
        assert_eq!(r.prefix(&meta.local, REQUEST_PREFIX).count(), 0);
    }
}
