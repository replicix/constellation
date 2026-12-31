//! Plan 30 §M13: what the metadata store keeps for the S3 inbox.
//!
//! An inbox-submitted op has no reply, so its outcome rides the log and
//! lands here on every replica that tails it:
//!
//! - **Refusals are outcomes.** `LogRecord::Refused { rid, code }` writes
//!   a `completed` row tagged refused ([`ROW_TAG_REFUSED`]). From then on
//!   every dedup site — the holder's own executor, a successor's takeover
//!   drain, the requester's in-doubt resolution on the lease path —
//!   answers that rid with the code instead of re-evaluating the op.
//!   This is the one place the inbox path departs from plan 30 §M2's
//!   "refusals are not recorded": there, only the requester ever retried,
//!   and a requester that holds a refusal never retries it; here the
//!   *holder* re-reads batches (a drain) and the requester may re-submit
//!   a rid whose refusal sits in a segment it has not tailed yet. A
//!   re-evaluation of a refused `create(x)` after `x` was unlinked would
//!   execute it — the caller was told `EEXIST` and `x` appears anyway,
//!   which the Stateright model reproduces
//!   (`crates/model/tests/inbox.rs::naive_refusal_without_dedup_creates_phantoms`).
//! - **The position watermark.** `LogRecord::InboxAck { epoch, node, n,
//!   i }` advances a node-local `local` key per `(epoch, node)` to the
//!   highest batch position answered. Unlike `completed` rows, the
//!   watermark is never pruned by retention, so a takeover drain older
//!   than `CONSTELLATION_COMPLETION_RETENTION_S` still skips every
//!   position at or below it — the drain never has to trust a clock. It
//!   is a prefix because the holder executes a requester's batches in
//!   order and acks every position, executed, refused or deduplicated.
//!
//! Both records are appended by the holder in the transaction that
//! decides the outcome ([`journal::PendingInboxAck`] rides with
//! `PendingCompletion` through `append_tx`), and applied by every
//! tailing replica in `replay::apply_one`. The holder itself never
//! replays its own segments, which is why the refusal row is written at
//! journal time as well. The watermark is not: it is what the log says
//! ([`Meta::inbox_ack`]), and the holder's own positions enter it when their
//! rows ship.

use crate::error::MetaError;
use crate::record::LogRecord;
use crate::rid::Rid;
use crate::store::journal::{self, PendingInboxAck, PendingInboxAckGuard};
use crate::store::{kv_get_tx, kv_set_tx, Meta};
use constellation_types::Code;
use fjall::{Readable, SingleWriterWriteTx};

/// The armed state of [`Meta::pending_inbox_ack`]; dropping it disarms.
pub struct InboxAckArmed(#[allow(dead_code)] PendingInboxAckGuard);

/// Outcome tag byte at offset 16 of a `completed` row: a refusal. An
/// executed row carries no tag (16 or 24 bytes; a refused one is 19 or 27).
pub const ROW_TAG_REFUSED: u8 = 1;

/// The `(epoch, node, n, i)` position of one op in one inbox batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct InboxAck {
    pub epoch: u64,
    pub node: u64,
    pub n: u64,
    pub i: u32,
}

impl InboxAck {
    pub fn record(self) -> LogRecord {
        LogRecord::InboxAck {
            epoch: self.epoch,
            node: self.node,
            n: self.n,
            i: self.i,
        }
    }

    fn key(epoch: u64, node: u64) -> String {
        format!("inbox_ack:{epoch:016x}:{node:016x}")
    }

    /// The value of the watermark's `local` row.
    pub(crate) fn value(self) -> String {
        format!("{}:{}", self.n, self.i)
    }

    /// The watermark a `local` row holds.
    pub(crate) fn from_row(k: &[u8], v: &[u8]) -> Result<InboxAck, MetaError> {
        let row = || -> Option<InboxAck> {
            let (epoch, node) = std::str::from_utf8(k)
                .ok()?
                .strip_prefix("inbox_ack:")?
                .split_once(':')?;
            let (n, i) = std::str::from_utf8(v).ok()?.split_once(':')?;
            Some(InboxAck {
                epoch: u64::from_str_radix(epoch, 16).ok()?,
                node: u64::from_str_radix(node, 16).ok()?,
                n: n.parse().ok()?,
                i: i.parse().ok()?,
            })
        };
        row().ok_or_else(|| MetaError::Invalid("inbox_ack row".into()))
    }

    /// Whether `(n, i)` is at or below this watermark.
    pub fn covers(self, n: u64, i: u32) -> bool {
        (n, i) <= (self.n, self.i)
    }
}

/// What the log says about a rid: it executed at `position` (this
/// replica's journal seq for the holder's own row, `0` when tailed), or
/// it was refused with `code`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompletedOutcome {
    Executed { position: u64 },
    Refused { code: Code },
}

/// Plan 43 C2 (D6): the journal transaction behind a `completed` row
/// ([`Meta::outcome_row`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutcomeRow {
    /// The transaction's first journal seq.
    pub jseq: u64,
    /// The delegation stream it belongs to (`gen` 0: the holder's own).
    pub gen: u64,
    pub idx: u64,
    /// The class the row was journaled under.
    pub class: super::local::RowCommit,
}

pub(crate) fn decode_outcome(v: &[u8]) -> Result<CompletedOutcome, MetaError> {
    let position = u64::from_be_bytes(
        v.get(0..8)
            .and_then(|s| s.try_into().ok())
            .ok_or_else(|| MetaError::Invalid("completed row".into()))?,
    );
    // By length (`Meta::encode_completed_row`, `encode_refused_row`): byte 16
    // of an executed row is its `first`'s.
    match (v.len(), v.get(16)) {
        (16 | 24, _) => Ok(CompletedOutcome::Executed { position }),
        (19 | 27, Some(&ROW_TAG_REFUSED)) => {
            let wire = u16::from_be_bytes(
                v.get(17..19)
                    .and_then(|s| s.try_into().ok())
                    .ok_or_else(|| MetaError::Invalid("refused completed row".into()))?,
            );
            Ok(CompletedOutcome::Refused {
                code: Code::from_wire(wire),
            })
        }
        _ => Err(MetaError::Invalid("completed row".into())),
    }
}

/// Advance the `(epoch, node)` watermark to `ack` if it is higher; the
/// watermark only ever moves forward, so a replica tailing an old
/// segment after a newer one (a re-bootstrap) cannot lower it.
pub(crate) fn set_inbox_ack_tx(
    tx: &mut SingleWriterWriteTx,
    local: &fjall::SingleWriterTxKeyspace,
    ack: InboxAck,
) -> Result<(), MetaError> {
    let key = InboxAck::key(ack.epoch, ack.node);
    if let Some((n, i)) = get_inbox_ack_tx(&*tx, local, &key)? {
        if (n, i) >= (ack.n, ack.i) {
            return Ok(());
        }
    }
    kv_set_tx(tx, local, &key, &ack.value());
    Ok(())
}

fn get_inbox_ack_tx(
    r: &impl Readable,
    local: &fjall::SingleWriterTxKeyspace,
    key: &str,
) -> Result<Option<(u64, u32)>, MetaError> {
    let Some(v) = kv_get_tx(r, local, key)? else {
        return Ok(None);
    };
    let (n, i) = v
        .split_once(':')
        .ok_or_else(|| MetaError::Invalid("inbox_ack row".into()))?;
    Ok(Some((
        n.parse()
            .map_err(|_| MetaError::Invalid("inbox_ack n".into()))?,
        i.parse()
            .map_err(|_| MetaError::Invalid("inbox_ack i".into()))?,
    )))
}

/// [`Meta::completed_outcome`] in the caller's transaction.
pub(crate) fn completed_outcome_tx(
    r: &impl Readable,
    meta: &Meta,
    rid: Rid,
) -> Result<Option<CompletedOutcome>, MetaError> {
    match r.get(&meta.completed, rid.to_key())? {
        Some(v) => Ok(Some(decode_outcome(&v)?)),
        None => Ok(None),
    }
}

/// `rid`'s outcome if it is the log's (position 0: written only by an applied
/// segment, never by this node's own journal).
pub(crate) fn log_outcome_tx(
    r: &impl Readable,
    meta: &Meta,
    rid: Rid,
) -> Result<Option<CompletedOutcome>, MetaError> {
    if outcome_position_tx(r, meta, rid)? != Some(0) {
        return Ok(None);
    }
    completed_outcome_tx(r, meta, rid)
}

/// [`log_outcome_tx`], or this node's own that has shipped: its row left the journal. (The
/// outcome of a row that leaves unshipped goes with it: [`Meta::forget_stranded_outcome_tx`].)
pub(crate) fn shipped_outcome_tx(
    r: &impl Readable,
    meta: &Meta,
    rid: Rid,
) -> Result<Option<CompletedOutcome>, MetaError> {
    let Some(position) = outcome_position_tx(r, meta, rid)? else {
        return Ok(None);
    };
    if position != 0
        && r.get(&meta.journal_ks, journal::seq_key(position))?
            .is_some()
    {
        return Ok(None);
    }
    completed_outcome_tx(r, meta, rid)
}

/// The position of `rid`'s `completed` row: this node's journal seq, 0 for an
/// outcome from the log.
fn outcome_position_tx(r: &impl Readable, meta: &Meta, rid: Rid) -> Result<Option<u64>, MetaError> {
    let Some(v) = r.get(&meta.completed, rid.to_key())? else {
        return Ok(None);
    };
    let position = v.get(0..8).and_then(|s| s.try_into().ok());
    let position = position.ok_or_else(|| MetaError::Invalid("completed row".into()))?;
    Ok(Some(u64::from_be_bytes(position)))
}

/// `local`: this, then a journal seq (big endian), to a rid's key: an unshipped
/// `Refused` row of a rid with more than one. The rid's `completed` row names
/// one of them, or the log's. The mark goes with the row.
const REFUSED_AGAIN: &[u8] = b"refused_again:";

pub(crate) fn refused_again_key(seq: u64) -> Vec<u8> {
    [REFUSED_AGAIN, &journal::seq_key(seq)].concat()
}

/// The code of the `Refused` row at `seq` of the journal.
fn refusal_code_tx(r: &impl Readable, meta: &Meta, seq: u64) -> Result<Code, MetaError> {
    let row = r.get(&meta.journal_ks, journal::seq_key(seq))?;
    match row.map(|v| LogRecord::from_postcard(&v)).transpose()? {
        Some(LogRecord::Refused { code, .. }) => Ok(code),
        _ => Err(MetaError::Invalid("no refusal at its journal row".into())),
    }
}

fn refused_again_tx(r: &impl Readable, meta: &Meta) -> Result<Vec<(u64, Rid)>, MetaError> {
    let mut out = Vec::new();
    for guard in r.prefix(&meta.local, REFUSED_AGAIN) {
        let (k, v) = guard.into_inner()?;
        let seq = <[u8; 8]>::try_from(&k[REFUSED_AGAIN.len()..]).ok();
        let (Some(seq), Some(rid)) = (seq, Rid::from_key(&v)) else {
            return Err(MetaError::Invalid("a repeated refusal's row".into()));
        };
        out.push((u64::from_be_bytes(seq), rid));
    }
    Ok(out)
}

/// The journal transaction of this node's own that holds `rid`'s `completed`
/// row, as `(first journal seq, the epoch it was journaled under, last journal seq)`: what
/// [`Meta::outcome_row`] finds, in the caller's transaction. `None`: no
/// `completed` row, one from the log (position 0), or the row left the
/// journal.
pub(crate) fn outcome_row_tx(
    r: &impl Readable,
    meta: &Meta,
    rid: Rid,
) -> Result<Option<(u64, u64, u64)>, MetaError> {
    let Some(v) = r.get(&meta.completed, rid.to_key())? else {
        return Ok(None);
    };
    let position = u64::from_be_bytes(
        v.get(0..8)
            .and_then(|s| s.try_into().ok())
            .ok_or_else(|| MetaError::Invalid("completed row".into()))?,
    );
    if position == 0 {
        return Ok(None);
    }
    Ok(super::local::completed_tx_head(r, meta, &v, position)?
        .map(|(first, head)| (first, head.epoch, head.last)))
}

impl Meta {
    /// [`Self::completed_outcome`] with the row's position, read in one
    /// transaction: 0 means the outcome came from an applied segment, any
    /// other value is this node's own journal seq (or a delegate's batch
    /// it appended as the root), which says nothing of the log until that
    /// seq has shipped (ADR-87, 2.4.3).
    pub fn completed_entry(&self, rid: Rid) -> Result<Option<(CompletedOutcome, u64)>, MetaError> {
        super::read_faults::check("completed_entry")?;
        let r = self.db.read_tx();
        match r.get(&self.completed, rid.to_key())? {
            Some(v) => {
                let position = u64::from_be_bytes(
                    v.get(0..8)
                        .and_then(|s| s.try_into().ok())
                        .ok_or_else(|| MetaError::Invalid("completed row".into()))?,
                );
                Ok(Some((decode_outcome(&v)?, position)))
            }
            None => Ok(None),
        }
    }

    /// Everything the log (or this holder's own unshipped journal) says
    /// about `rid`: executed, refused, or nothing yet.
    pub fn completed_outcome(&self, rid: Rid) -> Result<Option<CompletedOutcome>, MetaError> {
        super::read_faults::check("completed_outcome")?;
        let r = self.db.read_tx();
        match r.get(&self.completed, rid.to_key())? {
            Some(v) => Ok(Some(decode_outcome(&v)?)),
            None => Ok(None),
        }
    }

    /// Whether `rid`'s `completed` row came from the log: an applied
    /// segment's (position 0), not this node's own journal's (its journal
    /// seq). A segment carrying the rid's outcome overwrites a journaled
    /// row, so this is the log's answer even while that journal still
    /// holds the rid's record.
    pub fn outcome_from_log(&self, rid: Rid) -> Result<bool, MetaError> {
        super::read_faults::check("outcome_from_log")?;
        let r = self.db.read_tx();
        let Some(v) = r.get(&self.completed, rid.to_key())? else {
            return Ok(false);
        };
        let position = v
            .get(0..8)
            .ok_or_else(|| MetaError::Invalid("completed row".into()))?;
        Ok(position.iter().all(|b| *b == 0))
    }

    /// Plan 43 C2 (D6): the unshipped journal transaction of this node that
    /// holds `rid`'s outcome — where an answer to a retry of the rid must
    /// wait for the row's commit, as for the first execution. `None`: the
    /// rid has no `completed` row, or it came from the log (position 0), or
    /// the transaction left the journal (shipped, retired, stranded).
    pub fn outcome_row(&self, rid: Rid) -> Result<Option<OutcomeRow>, MetaError> {
        super::read_faults::check("outcome_row")?;
        let r = self.db.read_tx();
        let Some(v) = r.get(&self.completed, rid.to_key())? else {
            return Ok(None);
        };
        let position = u64::from_be_bytes(
            v.get(0..8)
                .and_then(|s| s.try_into().ok())
                .ok_or_else(|| MetaError::Invalid("completed row".into()))?,
        );
        if position == 0 {
            return Ok(None);
        }
        Ok(
            super::local::completed_tx_head(&r, self, &v, position)?.map(|(jseq, head)| {
                OutcomeRow {
                    jseq,
                    gen: head.gen,
                    idx: head.idx,
                    class: head.class,
                }
            }),
        )
    }

    /// The code the log refused `rid` with, if it did.
    pub fn refused_code(&self, rid: Rid) -> Result<Option<Code>, MetaError> {
        Ok(match self.completed_outcome(rid)? {
            Some(CompletedOutcome::Refused { code }) => Some(code),
            _ => None,
        })
    }

    /// The highest inbox position of `(epoch, node)` the log this replica
    /// applied says is answered, if any. A position this node journaled and
    /// has not shipped does not count: its row and the op's outcome can both
    /// be stranded, and a batch skipped by it then would be deleted with its
    /// op run nowhere. Until it ships, the op's outcome (or its requester's
    /// floor) says that it is answered.
    pub fn inbox_ack(&self, epoch: u64, node: u64) -> Result<Option<InboxAck>, MetaError> {
        super::read_faults::check("inbox_ack")?;
        let r = self.db.read_tx();
        Ok(
            get_inbox_ack_tx(&r, &self.local, &InboxAck::key(epoch, node))?
                .map(|(n, i)| InboxAck { epoch, node, n, i }),
        )
    }

    /// Arm the thread for the inbox op about to be executed on it: the
    /// first journaled transaction (`execute`'s) also appends `ack`'s
    /// `InboxAck` and advances the watermark, atomically with the op's
    /// records and `Completed`. Dropping the guard disarms it, so an op
    /// that refuses before writing anything leaves no stray ack behind
    /// (the caller then journals the refusal with
    /// [`Meta::journal_inbox_refusal`]).
    pub fn pending_inbox_ack(&self, ack: InboxAck) -> InboxAckArmed {
        InboxAckArmed(PendingInboxAck::set(ack))
    }

    /// The holder refused an inbox op: journal `Refused { rid, code }`
    /// and the position's `InboxAck` as one transaction with no
    /// namespace writes, write the refused `completed` row, and count it
    /// as this tenure's journaled work (`begin_local`/`finish_local`),
    /// so a deposition rolls the row back with the transaction.
    pub fn journal_inbox_refusal(
        &self,
        rid: Rid,
        code: Code,
        ack: InboxAck,
        op: Option<&crate::mutate::MutateOp>,
    ) -> Result<(), MetaError> {
        let _pending = PendingInboxAck::set(ack);
        self.journal_refusal(rid, code, op)?;
        self.note_ack_journaled(ack);
        Ok(())
    }

    /// Plan 30 §M9: the holder refused a *forwarded* op by rid: the same
    /// `Refused { rid, code }` row and `completed` entry, without an
    /// `InboxAck`. A refusal is an outcome: whoever executes this rid
    /// again — the requester's retry, the deposed holder's replay by
    /// rid, an inbox batch drained later — finds it in `completed` (here
    /// at once, everywhere once the row ships) and answers the same
    /// code instead of re-evaluating the op against a state that may
    /// have changed (the long-backup seeds 50064 and 50126: a refused
    /// unlink / create executed a second time and succeeded, after its
    /// client had been told ENOENT / EEXIST).
    ///
    /// `op`, when known, is the refused op: the names and inodes it looked
    /// at are recorded as the transaction's observed keys
    /// (`JournalTx::observed`), so the ship plan never ships the refusal
    /// ahead of a deferred transaction that produced what it saw
    /// (`journal::PendingObserved`).
    ///
    /// [`ABANDONED_CODE`](super::spec::ABANDONED_CODE) says that the op did not
    /// happen, not what it saw, so its refusal waits for no such transaction
    /// (ADR-58 C1). But in a directory whose stream has ended the holder may have
    /// run the op, and may go on with the stream while the end is not in the log:
    /// there it waits for the end (ADR-109).
    pub fn journal_refusal(
        &self,
        rid: Rid,
        code: Code,
        op: Option<&crate::mutate::MutateOp>,
    ) -> Result<(), MetaError> {
        #[cfg(any(test, feature = "test-util"))]
        super::backup::injected_journal_fault()?;
        let mut tx = self.db.write_tx();
        // (Without the op it is not known what it saw: see `Meta::every_ended_dir`.)
        let observed = match op.map(observed_keys) {
            Some(keys) if code == super::spec::ABANDONED_CODE => {
                Some(self.observe_ended_dirs(&mut tx, &[], &keys, &[])?)
            }
            observed => observed,
        };
        let _observed = observed.map(journal::PendingObserved::set);
        self.journal_refusal_tx(&mut tx, rid, code)?;
        tx.commit()?;
        #[cfg(any(test, feature = "test-util"))]
        crate::mutate::after_write::fire();
        Ok(())
    }

    /// The body of [`Self::journal_refusal`] in the caller's transaction:
    /// the `Refused` row in a `Local` bracket of its own, and the rid's
    /// `completed` entry.
    pub(crate) fn journal_refusal_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        rid: Rid,
        code: Code,
    ) -> Result<(), MetaError> {
        // One outcome per rid, whoever writes the refusal: a rid refused
        // already keeps its first code (apply is last-wins). The row is
        // journaled all the same.
        let code = match completed_outcome_tx(tx, self, rid)? {
            Some(CompletedOutcome::Refused { code: first }) => first,
            Some(CompletedOutcome::Executed { .. }) | None => code,
        };
        let local = self.begin_local(tx)?;
        let position = journal::append_tx(
            tx,
            &self.journal_ks,
            &self.local,
            &self.completed,
            &LogRecord::Refused { rid, code },
        )?;
        self.note_refusal_journaled_tx(tx, rid, code, position)?;
        self.finish_local(tx, local)
    }

    /// The `Refused` row of `rid` was journaled at `seq`: the rid's outcome is
    /// that row's, unless the log has a refusal of it already. The rid can have
    /// a refusal in the journal: the root's own, before the row of a holder's
    /// stream, which is journaled for its index. Either can reach the log and
    /// either can be stranded, so both are marked ([`REFUSED_AGAIN`]). So is
    /// one journaled after the log had a refusal: its code counts if it ships.
    pub(crate) fn note_refusal_journaled_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        rid: Rid,
        code: Code,
        seq: u64,
    ) -> Result<(), MetaError> {
        let mut outcome = (seq, code);
        if let Some(CompletedOutcome::Refused { code: first }) =
            completed_outcome_tx(&*tx, self, rid)?
        {
            let earlier = outcome_position_tx(&*tx, self, rid)?.unwrap_or(0);
            if tx.contains_key(&self.journal_ks, journal::seq_key(earlier))? {
                tx.insert(&self.local, refused_again_key(earlier), rid.to_key());
            } else {
                outcome = (0, first);
            }
            tx.insert(&self.local, refused_again_key(seq), rid.to_key());
        }
        self.put_refusal_tx(tx, rid, outcome);
        Ok(())
    }

    fn put_refusal_tx(&self, tx: &mut SingleWriterWriteTx, rid: Rid, (seq, code): (u64, Code)) {
        let now_ms = constellation_fs_core::types::now_ns() / 1_000_000;
        let row = Meta::encode_refused_row(seq, now_ms, code, &self.local);
        self.completed.put(tx, rid, row);
    }

    /// The rows `seqs` are in the log (before they go): a rid with a marked
    /// refusal among them is refused by the log from here on, whatever becomes
    /// of the other row. A ship while no rid has two (nearly every one) pays
    /// one seek.
    pub(crate) fn note_shipped_refusals_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        seqs: &[u64],
    ) -> Result<(), MetaError> {
        for (seq, rid) in refused_again_tx(&*tx, self)? {
            if seqs.contains(&seq) {
                tx.remove(&self.local, refused_again_key(seq));
                let code = refusal_code_tx(&*tx, self, seq)?;
                self.put_refusal_tx(tx, rid, (0, code));
            }
        }
        Ok(())
    }

    /// The journal rows `rows` were stranded (they are gone): the outcome of
    /// `rid` goes if it was one of theirs. Another refusal of the rid that is
    /// still in the journal stands for it from here on.
    pub(crate) fn forget_stranded_outcome_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        rid: Rid,
        rows: std::ops::RangeInclusive<u64>,
    ) -> Result<(), MetaError> {
        let position = outcome_position_tx(&*tx, self, rid)?;
        if !position.is_some_and(|p| rows.contains(&p)) {
            return Ok(());
        }
        let other = refused_again_tx(&*tx, self)?
            .into_iter()
            .find(|(seq, r)| *r == rid && !rows.contains(seq));
        match other {
            Some((seq, _)) => {
                let code = refusal_code_tx(&*tx, self, seq)?;
                self.put_refusal_tx(tx, rid, (seq, code));
            }
            None => self.completed.drop_row(tx, rid),
        }
        Ok(())
    }

    /// An inbox position whose op was deduplicated (its rid already had
    /// an outcome): journal the `InboxAck` alone so the watermark still
    /// advances past it. Nothing if this process journaled it before: a batch
    /// that halts is read again at every poll.
    ///
    /// `op`: the op at the position, when its outcome can be one that has not
    /// shipped (a forward ran it here): what it looked at is recorded, as for
    /// a refusal ([`Self::journal_refusal`]), so that the position never ships
    /// ahead of the row it stands for while that one is held.
    pub fn journal_inbox_ack(
        &self,
        ack: InboxAck,
        op: Option<&crate::mutate::MutateOp>,
    ) -> Result<(), MetaError> {
        let journaled = self.journaled_acks().get(&(ack.epoch, ack.node)).copied();
        if journaled.is_some_and(|upto| (ack.n, ack.i) <= upto) {
            return Ok(());
        }
        let _observed = op.map(|op| journal::PendingObserved::set(observed_keys(op)));
        let mut tx = self.db.write_tx();
        let local = self.begin_local(&tx)?;
        let seq = journal::next_seq_tx(&mut tx, &self.local)?;
        tx.insert(
            &self.journal_ks,
            journal::seq_key(seq),
            ack.record().to_postcard()?,
        );
        journal::note_ack_journaled_tx(&mut tx, &self.local)?;
        self.finish_local(&mut tx, local)?;
        tx.commit()?;
        self.note_ack_journaled(ack);
        Ok(())
    }

    /// `ack`'s row is in the journal ([`Self::journal_inbox_ack`]).
    pub fn note_ack_journaled(&self, ack: InboxAck) {
        let mut acks = self.journaled_acks();
        let upto = acks.entry((ack.epoch, ack.node)).or_default();
        *upto = (*upto).max((ack.n, ack.i));
    }

    pub(crate) fn journaled_acks(
        &self,
    ) -> std::sync::MutexGuard<'_, std::collections::HashMap<(u64, u64), (u64, u32)>> {
        self.journaled_acks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    /// The rows `seqs` are in the log (before they go): the inbox positions
    /// among them are answered from here on, as at every replica that applies
    /// the segment. This node applies no segment of its own.
    pub(crate) fn note_shipped_inbox_acks_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        seqs: &[u64],
    ) -> Result<(), MetaError> {
        use crate::store::{counter_add_tx, counter_get, KV_INBOX_ACKS_UNSHIPPED};
        if counter_get(&*tx, &self.local, KV_INBOX_ACKS_UNSHIPPED)? == 0 {
            return Ok(());
        }
        let mut shipped = 0;
        for seq in seqs {
            let Some(v) = tx.get(&self.journal_ks, journal::seq_key(*seq))? else {
                continue;
            };
            if let LogRecord::InboxAck { epoch, node, n, i } = LogRecord::from_postcard(&v)? {
                set_inbox_ack_tx(tx, &self.local, InboxAck { epoch, node, n, i })?;
                shipped += 1;
            }
        }
        counter_add_tx(tx, &self.local, KV_INBOX_ACKS_UNSHIPPED, -shipped)
    }

    /// The journal seq the next appended row will get.
    pub fn journal_next_seq(&self) -> Result<u64, MetaError> {
        let r = self.db.read_tx();
        journal::peek_next_seq(&r, &self.local)
    }

    /// The seqs of the journal rows still present in `[from, to]`
    /// (plan 30 §M6's `through` with held-back rows).
    pub fn journal_seqs_between(&self, from: u64, to: u64) -> Result<Vec<u64>, MetaError> {
        let r = self.db.read_tx();
        let mut out = Vec::new();
        if from > to {
            return Ok(out);
        }
        for guard in r.range(
            &self.journal_ks,
            journal::seq_key(from)..=journal::seq_key(to),
        ) {
            let (k, _) = guard.into_inner()?;
            out.push(u64::from_be_bytes(
                k.as_ref()
                    .try_into()
                    .map_err(|_| MetaError::Invalid("journal key".into()))?,
            ));
        }
        Ok(out)
    }

    /// Every journal row at or below this has shipped (plan 30 §M3b's
    /// acked watermark): what the holder's inbox GC compares against.
    pub fn journal_acked_seq(&self) -> Result<u64, MetaError> {
        let r = self.db.read_tx();
        journal::acked_watermark(&r, &self.local)
    }

    /// Whether a journal row at or below `upto` is still unshipped
    /// (`Barrier`'s test: everything journaled before it has shipped once
    /// this is false, however much was journaled since).
    pub fn journal_unshipped_through(&self, upto: u64) -> Result<bool, MetaError> {
        let r = self.db.read_tx();
        journal::any_through(&r, &self.journal_ks, &self.local, upto)
    }

    /// Plan 30 §M13 (coordinator decision): drop `recent` entries whose
    /// execution has shipped at or below journal seq `upto`. Once
    /// shipped, a rid is in `completed`, which every dedup site already
    /// answers from (plan 30 §M3a), so `recent` only needs to cover the
    /// unshipped window — and an inbox-only requester never sends the
    /// `acked_through` that used to be the only thing shrinking it.
    pub fn prune_recent_shipped(&self, upto: u64) -> Result<u64, MetaError> {
        // Only the rids whose row was written at a position `upto` covers
        // (`RecentPositions`), not every entry of `recent`: the walk was
        // one point read per entry, on the critical path of the apply that
        // calls this, and most entries hold the log's row (position 0),
        // which is never dropped on.
        let mut pruned = 0u64;
        let suspects = self.recent_pos.take_suspects();
        for (i, &rid) in suspects.iter().enumerate() {
            if let Err(e) = self.prune_one(rid, upto, &mut pruned) {
                self.recent_pos.restore_suspects(&suspects[i..]);
                return Err(e);
            }
        }
        let candidates = self.recent_pos.take_through(upto);
        for (i, &(_, rid)) in candidates.iter().enumerate() {
            if let Err(e) = self.prune_one(rid, upto, &mut pruned) {
                self.recent_pos.restore(&candidates[i..]);
                return Err(e);
            }
        }
        Ok(pruned)
    }

    /// The old walk's step for one rid of `recent`.
    fn prune_one(&self, rid: Rid, upto: u64, pruned: &mut u64) -> Result<(), MetaError> {
        if !self.recent_pos.is_live(rid) {
            return Ok(());
        }
        match self.completed_outcome(rid)? {
            Some(CompletedOutcome::Executed { position }) if position != 0 => {
                if position <= upto {
                    self.forget_recent(rid);
                    *pruned += 1;
                } else {
                    // The row moved on past `upto` since it was noted.
                    self.recent_pos.note(rid, position);
                }
            }
            Some(CompletedOutcome::Executed { .. })
            | Some(CompletedOutcome::Refused { .. })
            | None => {}
        }
        Ok(())
    }
}

/// The `ns` keys an op reads to decide its outcome: its dentries and the
/// inodes it changes (`TouchSet::from_op`, without the parent
/// directories' shared holds — a refusal's reason never rests on a
/// directory's times or link count).
pub(crate) fn observed_keys(op: &crate::mutate::MutateOp) -> Vec<Vec<u8>> {
    let touched = crate::replay::TouchSet::from_op(op);
    let mut out: Vec<Vec<u8>> = touched
        .dentries
        .iter()
        .map(|(parent, name)| constellation_mtree::keys::dentry(*parent, name.as_bytes()))
        .collect();
    out.extend(
        touched
            .inos
            .iter()
            .map(|ino| constellation_mtree::keys::inode(*ino)),
    );
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mutate::{execute, MutateOp};
    use crate::MetaStore;
    use constellation_fs_core::types::ROOT_INO;

    const EEXIST: Code = Code::Exists;
    const ENOENT: Code = Code::NotFound;

    fn rid(seq: u64) -> Rid {
        Rid {
            node: 7,
            incarnation: 2,
            seq,
        }
    }

    fn ack(n: u64, i: u32) -> InboxAck {
        InboxAck {
            epoch: 3,
            node: 7,
            n,
            i,
        }
    }

    fn create(name: &str) -> MutateOp {
        // A distinct ino per name: two `create` calls with different
        // names in the same `Meta` (e.g. "a" then "b") must not collide
        // on the same inode.
        let ino = name
            .bytes()
            .fold(0u64, |acc, b| acc.wrapping_mul(31) + b as u64);
        MutateOp::Create {
            parent: ROOT_INO,
            name: name.into(),
            ino: (1 << 40) | (ino & 0xff_ffff) | 1,
            mode: 0o644,
            uid: 0,
            gid: 0,
        }
    }

    #[test]
    fn an_executed_inbox_op_journals_its_ack_with_the_completion() {
        let m = Meta::open_in_memory().unwrap();
        let before = m.journal_len().unwrap();
        {
            let _armed = m.pending_inbox_ack(ack(4, 2));
            execute(&m, &create("f"), Some(rid(1))).unwrap();
        }
        let rows = m.peek_journal_after(before).unwrap();
        let kinds: Vec<&str> = rows
            .iter()
            .map(|(_, r)| match r {
                LogRecord::Completed { .. } => "completed",
                LogRecord::InboxAck { .. } => "ack",
                LogRecord::Refused { .. } => "refused",
                _ => "op",
            })
            .collect();
        assert_eq!(kinds, vec!["op", "completed", "ack"]);
        assert!(matches!(
            m.completed_outcome(rid(1)).unwrap(),
            Some(CompletedOutcome::Executed { position }) if position > 0
        ));
        assert!(m.completed_position(rid(1)).unwrap().is_some());
        assert_eq!(m.refused_code(rid(1)).unwrap(), None);
        ship(&m);
        assert_eq!(m.inbox_ack(3, 7).unwrap(), Some(ack(4, 2)));
        assert!(ack(4, 2).covers(4, 2) && ack(4, 2).covers(3, 9) && !ack(4, 2).covers(4, 3));
    }

    /// Everything journaled is in the log.
    fn ship(m: &Meta) {
        let seqs: Vec<u64> = m
            .peek_journal_after(0)
            .unwrap()
            .iter()
            .map(|r| r.0)
            .collect();
        m.ack_journal_rows_at(&seqs, m.applied_seq().unwrap() + 1)
            .unwrap();
    }

    /// Run op `seq` of batch 0 of node 7 as its position `i`.
    fn run(m: &Meta, seq: u64, i: u32) {
        let _armed = m.pending_inbox_ack(ack(0, i));
        execute(m, &create(&format!("f{seq}")), Some(rid(seq))).unwrap();
    }

    /// A position counts as answered once its row is in the log. The rows of a
    /// tenure that ended before they shipped are stranded, with the outcomes
    /// of the ops: were their positions left, the node would skip the ops when
    /// it holds the lease again. Those that shipped stay.
    #[test]
    fn a_stranded_position_does_not_count_and_a_shipped_one_does() {
        let m = Meta::open_in_memory().unwrap();
        m.set_holder_epoch(3);
        run(&m, 1, 0);
        ship(&m);
        run(&m, 2, 1);
        m.journal_inbox_refusal(rid(3), EEXIST, ack(0, 2), None)
            .unwrap();
        m.journal_inbox_ack(ack(0, 3), None).unwrap();
        assert_eq!(m.inbox_ack(3, 7).unwrap(), Some(ack(0, 0)));
        m.strand_below_epoch(4).unwrap();
        assert_eq!(m.inbox_ack(3, 7).unwrap(), Some(ack(0, 0)));
        let known = |seq| m.completed_outcome(rid(seq)).unwrap().is_some();
        assert_eq!([known(1), known(2), known(3)], [true, false, false]);
        // The next tenure runs and ships them.
        m.set_holder_epoch(4);
        m.journal_inbox_ack(ack(0, 3), None).unwrap();
        ship(&m);
        assert_eq!(m.inbox_ack(3, 7).unwrap(), Some(ack(0, 3)));
        // (No row is left to look for at a ship.)
        let r = m.db.read_tx();
        let left = crate::store::counter_get(&r, &m.local, crate::store::KV_INBOX_ACKS_UNSHIPPED);
        assert_eq!(left.unwrap(), 0);
    }

    /// The operator gives up the group (or the archive) that a holder's rows
    /// waited for: what it ran from an inbox and did not ship leaves with no
    /// outcome here, and its position does not count. The row's op goes to the
    /// replay queue. That of a `Final` row, whose client was answered from
    /// this disk, is there since the strand.
    #[test]
    fn an_abandoned_position_does_not_count() {
        use crate::store::local::RowCommit;
        for (class, member) in [
            (RowCommit::ROOT_GROUP, true),
            (RowCommit::ARCHIVE, true),
            (RowCommit::Final, false),
        ] {
            let m = Meta::open_in_memory().unwrap();
            m.set_holder_epoch(3);
            {
                let _class = journal::PendingClass::set(class);
                run(&m, 1, 0);
            }
            m.strand_below_epoch(4).unwrap();
            assert_eq!(m.member_copy_carries(rid(1)).unwrap(), member, "{class:?}");
            let marker = [LogRecord::GroupAbandoned {
                epoch: 3,
                gen: 0,
                through_known: 0,
            }];
            m.apply_segment(1, 4, &marker, &Default::default()).unwrap();
            assert!(!m.member_copy_carries(rid(1)).unwrap(), "{class:?}");
            let replays: Vec<Rid> = m.pending_replays().unwrap().iter().map(|q| q.rid).collect();
            assert_eq!(replays, [rid(1)], "{class:?}");
            assert_eq!(m.completed_outcome(rid(1)).unwrap(), None, "{class:?}");
            assert_eq!(m.inbox_ack(3, 7).unwrap(), None, "{class:?}");
        }
    }

    /// The other ways a position reaches the log's word: a holder that drains
    /// its journal (`ack_journal`), and a segment applied under this node's own
    /// unshipped rows.
    #[test]
    fn a_position_counts_from_a_drained_journal_and_under_speculation() {
        let m = Meta::open_in_memory().unwrap();
        m.set_holder_epoch(3);
        run(&m, 1, 0);
        m.ack_journal(u64::MAX).unwrap();
        assert_eq!(m.inbox_ack(3, 7).unwrap(), Some(ack(0, 0)));
        execute(&m, &create("f2"), Some(rid(2))).unwrap();
        let rows = [LogRecord::Completed { rid: rid(9) }, ack(0, 1).record()];
        m.apply_segment(m.applied_seq().unwrap() + 1, 3, &rows, &Default::default())
            .unwrap();
        assert_eq!(m.inbox_ack(3, 7).unwrap(), Some(ack(0, 1)));
    }

    /// A tail this node re-ships, or a stream's rows it appends, are not in
    /// the log before they ship either.
    #[test]
    fn a_reshipped_position_counts_when_it_ships() {
        let m = Meta::open_in_memory().unwrap();
        m.set_holder_epoch(4);
        let rows = [LogRecord::Completed { rid: rid(1) }, ack(0, 0).record()];
        assert!(m
            .apply_delegate_tx(&rows, Some(rid(1)), 9, 1, Default::default())
            .unwrap());
        assert_eq!(m.inbox_ack(3, 7).unwrap(), None);
        assert!(matches!(
            m.peek_journal_after(0).unwrap().last(),
            Some((_, LogRecord::InboxAck { .. }))
        ));
        ship(&m);
        assert_eq!(m.inbox_ack(3, 7).unwrap(), Some(ack(0, 0)));
    }

    /// Node 7's ops at the positions 0 (a chmod of a file whose chunk is
    /// missing) and 1 (a create): the later one does not ship ahead of the
    /// earlier one, or the log would say that both are answered. Nobody
    /// else's do wait, nor does what node 7 did by another path. The status
    /// says why it waits, and the drop of the file's rows lets it go.
    #[test]
    fn a_later_position_waits_for_a_held_one() {
        for (lost, by_forward) in [(true, false), (false, false), (true, true)] {
            let m = Meta::open_in_memory().unwrap();
            m.set_holder_epoch(3);
            let f0 = m.create(ROOT_INO, "f0", 0o644, 0, 0).unwrap().ino;
            ship(&m);
            let hash = replicix_chunkfmt::ChunkHash::of(b"chunk");
            let manifest = constellation_fs_core::Manifest {
                layout: replicix_chunkfmt::ChunkLayout::new(4096),
                file_len: 5,
                chunks: constellation_fs_core::ChunkInfo::Inline([(0u64, hash)].into()),
            }
            .encode();
            m.set_manifest_dirty(f0, None, &manifest, 5, None, None, &[hash])
                .unwrap();
            if lost {
                m.note_unrecoverable_chunks(&[(hash, f0)], false).unwrap();
            }
            let chmod = MutateOp::Setattr {
                ino: f0,
                mode: Some(0o600),
                uid: None,
                gid: None,
                size: None,
                atime_ns: None,
                mtime_ns: None,
            };
            if by_forward {
                // It ran before its batch was read: the position alone.
                execute(&m, &chmod, Some(rid(1))).unwrap();
                m.journal_inbox_ack(ack(0, 0), Some(&chmod)).unwrap();
            } else {
                let _armed = m.pending_inbox_ack(ack(0, 0));
                execute(&m, &chmod, Some(rid(1))).unwrap();
            }
            run(&m, 2, 1);
            // Not through the inbox; through another node's; of a later epoch.
            execute(&m, &create("f4"), Some(rid(4))).unwrap();
            for (seq, epoch, node) in [(6, 3, 8), (8, 4, 7)] {
                let ack = InboxAck {
                    epoch,
                    node,
                    n: 0,
                    i: 9,
                };
                let _armed = m.pending_inbox_ack(ack);
                execute(&m, &create(&format!("f{seq}")), Some(rid(seq))).unwrap();
            }
            let round = || {
                let rows = m.take_shippable(usize::MAX).unwrap();
                let seqs: Vec<u64> = rows.iter().map(|r| r.0).collect();
                if !seqs.is_empty() {
                    m.ack_journal_rows_at(&seqs, m.applied_seq().unwrap() + 1)
                        .unwrap();
                }
                rows.iter()
                    .filter_map(|(_, r)| match r {
                        LogRecord::Completed { rid } => Some(rid.seq),
                        _ => None,
                    })
                    .collect::<Vec<u64>>()
            };
            assert_eq!(round(), [4, 6, 8], "lost {lost}, by a forward {by_forward}");
            assert_eq!(m.inbox_ack(3, 7).unwrap(), None);
            let held = m.held_summary();
            assert_eq!(held.behind_inbox, [(7, 1)].into(), "{held:?}");
            assert_eq!(m.rid_behind_lost_chunk(rid(2)), lost);
            if lost {
                m.drop_held(f0, 1).unwrap();
            } else {
                // Another node is to upload the chunk, and may never: what
                // waits behind it says so too.
                m.enroll_remote_chunks(f0, &[hash], 5).unwrap();
                assert!(round().is_empty());
                assert!(m.rid_behind_lost_chunk(rid(2)));
                // (Its claim, and the one above.)
                m.cancel_pending_upload(&hash, f0).unwrap();
                m.cancel_pending_upload(&hash, f0).unwrap();
            }
            let shipped = round();
            assert!(shipped.contains(&2), "{shipped:?}");
            assert_eq!(m.inbox_ack(3, 7).unwrap(), Some(ack(0, 1)));
            assert!(m.held_summary().behind_inbox.is_empty());
        }
    }

    #[test]
    fn a_disarmed_guard_leaves_no_ack_behind() {
        let m = Meta::open_in_memory().unwrap();
        {
            let _armed = m.pending_inbox_ack(ack(0, 0));
            // Refused before any write: nothing journaled.
            let unlink = MutateOp::Unlink {
                parent: ROOT_INO,
                name: "nope".into(),
            };
            assert!(execute(&m, &unlink, Some(rid(1))).is_err());
        }
        assert_eq!(m.journal_len().unwrap(), 0);
        // A later, unrelated op is not acked by the stale arming.
        execute(&m, &create("g"), Some(rid(2))).unwrap();
        ship(&m);
        assert_eq!(m.inbox_ack(3, 7).unwrap(), None);
    }

    #[test]
    fn a_refusal_is_a_completed_row_that_completed_position_does_not_report() {
        let m = Meta::open_in_memory().unwrap();
        m.journal_inbox_refusal(rid(5), EEXIST, ack(1, 0), None)
            .unwrap();
        assert_eq!(m.refused_code(rid(5)).unwrap(), Some(EEXIST));
        assert_eq!(m.completed_position(rid(5)).unwrap(), None);
        let rows = m.peek_journal_after(0).unwrap();
        assert!(
            matches!(rows[0].1, LogRecord::Refused { rid: r, code } if r == rid(5) && code == EEXIST)
        );
        assert!(matches!(rows[1].1, LogRecord::InboxAck { n: 1, i: 0, .. }));
        // Retention treats it like any other row (same first 16 bytes), once
        // its rid is dead by the requester's floor and its row has shipped
        // (ADR-88).
        let now = constellation_fs_core::types::now_ns() / 1_000_000;
        m.journal_requester_floor(
            rid(5).node,
            rid(5).incarnation,
            &crate::floor::FloorPins {
                floor: u64::MAX / 2,
                pins: Vec::new(),
            },
        )
        .unwrap();
        m.ack_journal_rows_at(&[1, 2], 0).unwrap();
        assert_eq!(m.inbox_ack(3, 7).unwrap(), Some(ack(1, 0)));
        assert_eq!(m.prune_completed(now + 10, 1).unwrap(), 1);
        assert_eq!(m.refused_code(rid(5)).unwrap(), None);
    }

    /// A folded truncate's no-op replay (`authority::core::replay`'s `as_folded`): an empty
    /// `MutateOp::Records` executed by rid journals the rid's completion and
    /// nothing else — through the inbox too, with the position it answers —
    /// so every other copy of the op queued by that rid dedups to it.
    #[test]
    fn an_empty_records_op_by_rid_completes_its_rid() {
        let noop = MutateOp::Records {
            records: Vec::new(),
        };
        let m = Meta::open_in_memory().unwrap();
        let rows = execute(&m, &noop, Some(rid(4))).unwrap();
        assert!(
            matches!(rows.as_slice(), [LogRecord::Completed { rid: r }] if *r == rid(4)),
            "{rows:?}"
        );
        assert!(m.completed_position(rid(4)).unwrap().is_some());
        // Without a rid there is nothing to journal.
        assert!(execute(&m, &noop, None).unwrap().is_empty());
        assert_eq!(m.journal_len().unwrap(), 1);
        // Through the inbox: the completion, then the position's ack.
        let armed = m.pending_inbox_ack(ack(1, 0));
        execute(&m, &noop, Some(rid(6))).unwrap();
        drop(armed);
        assert!(m.completed_position(rid(6)).unwrap().is_some());
        let rows = m.peek_journal_after(0).unwrap();
        assert!(
            matches!(
                rows.last().map(|r| &r.1),
                Some(LogRecord::InboxAck { n: 1, i: 0, .. })
            ),
            "{rows:?}"
        );
    }

    #[test]
    fn a_deduplicated_position_still_advances_the_watermark() {
        let m = Meta::open_in_memory().unwrap();
        m.journal_inbox_ack(ack(2, 5), None).unwrap();
        // (Not before it ships; read again, the batch journals no second row.)
        assert_eq!(m.inbox_ack(3, 7).unwrap(), None);
        m.journal_inbox_ack(ack(2, 5), None).unwrap();
        assert_eq!(m.journal_len().unwrap(), 1);
        ship(&m);
        assert_eq!(m.inbox_ack(3, 7).unwrap(), Some(ack(2, 5)));
        // Never backwards.
        m.journal_inbox_ack(ack(1, 9), None).unwrap();
        m.apply_segment(9, 3, &[ack(1, 9).record()], &Default::default())
            .unwrap();
        assert_eq!(m.inbox_ack(3, 7).unwrap(), Some(ack(2, 5)));
        m.journal_inbox_ack(ack(2, 6), None).unwrap();
        ship(&m);
        assert_eq!(m.inbox_ack(3, 7).unwrap(), Some(ack(2, 6)));
        // Another (epoch, node) is independent.
        assert_eq!(m.inbox_ack(4, 7).unwrap(), None);
    }

    /// Tailing the records (a follower) lands the same rows the holder
    /// wrote at journal time.
    #[test]
    fn tailed_outcome_records_apply_on_a_follower() {
        let follower = Meta::open_in_memory().unwrap();
        let records = vec![
            LogRecord::Refused {
                rid: rid(8),
                code: ENOENT,
            },
            ack(6, 1).record(),
        ];
        follower
            .apply_segment(1, 3, &records, &Default::default())
            .unwrap();
        assert_eq!(follower.refused_code(rid(8)).unwrap(), Some(ENOENT));
        assert_eq!(follower.completed_position(rid(8)).unwrap(), None);
        assert_eq!(follower.inbox_ack(3, 7).unwrap(), Some(ack(6, 1)));
    }

    #[test]
    fn recent_is_pruned_once_its_rows_shipped() {
        let m = Meta::open_in_memory().unwrap();
        let recs = execute(&m, &create("a"), Some(rid(1))).unwrap();
        m.remember_outcome(rid(1), &recs);
        let recs = execute(&m, &create("b"), Some(rid(2))).unwrap();
        m.remember_outcome(rid(2), &recs);
        assert!(m.recent_outcome(rid(1)).is_some() && m.recent_outcome(rid(2)).is_some());
        let first_position = m.completed_position(rid(1)).unwrap().unwrap();
        assert_eq!(m.prune_recent_shipped(first_position).unwrap(), 1);
        assert!(m.recent_outcome(rid(1)).is_none(), "shipped: gone");
        assert!(m.recent_outcome(rid(2)).is_some(), "unshipped: kept");
        assert_eq!(m.prune_recent_shipped(u64::MAX).unwrap(), 1);
        assert!(m.recent_outcome(rid(2)).is_none());
    }
}
