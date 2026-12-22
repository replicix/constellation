//! What the log says that is not in the namespace, as a commit carries it.
//!
//! A replica that applied the whole log knows, besides the namespace, which
//! requests the log answered (`completed`), how far each requester's inbox
//! was run (`inbox_ack:`), the requesters' floors, the position the log
//! reached, and what it holds of every delegation stream and every epoch's
//! tail. A holder relies on all of it: without the outcomes it runs an
//! answered request again, over newer answered state. So a commit carries
//! them beside the namespace, in a tree of their own, as of the same log
//! position, and a replica loaded from the commit starts with them.
//!
//! **Only what the log says.** The publisher's own unshipped journal is left
//! out ([`Meta::log_facts_at`]): an outcome whose row is still in the
//! journal, the inbox positions, stream indexes and ends journaled there.
//! The floors are the exception: a floor may be ahead of the log. It is not
//! the log's word but its requester's, that it has decided every rid at or
//! below it, which nothing takes back; a holder acts on one it has only seen
//! on a forward ([`Meta::rid_is_dead`]).
//!
//! **Outcomes are kept by the block**: one entry holds the
//! [`BLOCK_LEN`] consecutive seqs of one requester incarnation, a bit for
//! each executed one. A requester numbers its ops in a row, so an entry of
//! about fifty bytes stands for up to 256 outcomes.
//!
//! **What bounds them.** The outcomes a commit carries are exactly those the
//! publisher keeps: `Meta::prune_completed` drops one only when its rid is
//! dead (its requester decided it, ADR-88) and past the retention, so the
//! floors, one row per requester incarnation, say of every dropped rid that
//! it is over. Nothing here trims by itself: a row that is not in the tree
//! was not in the publisher's store.

use crate::error::MetaError;
use crate::record::LogRecord;
use crate::rid::Rid;
use crate::store::inbox::{InboxAck, ROW_TAG_REFUSED};
use crate::store::{journal, kv_get_tx, kv_set_tx, local, Meta, Snapshot, KV_APPLIED_POS};
use fjall::{Keyspace, Readable, SingleWriterTxKeyspace, SingleWriterWriteTx};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

/// Seqs per outcome entry.
const BLOCK_LEN: u64 = 256;
/// An outcome entry's key: this, then node, incarnation and block number.
/// (No key of this tree starts with a byte of the namespace's key ranges:
/// the garbage collector decodes the values of two of those.)
const OUTCOME: u8 = b'o';
/// A `local` row carried as it is: this, then its key.
const LOCAL: u8 = b'k';
/// The entry that says what the tree is: the format and the log position.
const HEADER: &[u8] = b"h";
const FACTS_FORMAT: u32 = 1;
/// The changed blocks remembered before the next publish reads every row
/// instead (a replica that never publishes must not grow the set for ever).
const CHANGED_MAX: usize = 1 << 16;

/// `local`: what this store knows of what the log said up to its applied
/// position. [`WHOLE`]: everything (a new store, to which nothing was said
/// yet, or one loaded from a commit with whole facts). A position: only what
/// it said after that one, the position of a commit without them. Absent: a
/// store from before commits carried the facts. A commit gives it on.
pub(crate) const KV_LOG_FACTS: &str = "log_facts";
pub(crate) const WHOLE: &str = "whole";

/// The `local` rows a commit carries, by key prefix.
const CARRIED: [&[u8]; 14] = [
    b"deleg_fill:",
    b"deleg_log_idx:",
    b"deleg_void_cut:",
    b"inbox_ack:",
    b"log_facts",
    b"member_extent:",
    b"member_named:",
    b"member_reship:",
    b"member_reshipped:",
    b"member_settled_below",
    b"member_shipped:",
    b"member_through:",
    b"req_floor:",
    b"retired:",
];

#[cfg(test)]
#[path = "facts_tests.rs"]
mod tests;

type Block = (u64, u32, u64);

fn block_of(rid: Rid) -> Block {
    (rid.node, rid.incarnation, rid.seq / BLOCK_LEN)
}

fn block_start((node, incarnation, n): Block) -> Rid {
    Rid {
        node,
        incarnation,
        seq: n * BLOCK_LEN,
    }
}

fn outcome_key((node, incarnation, n): Block) -> Vec<u8> {
    let mut k = vec![OUTCOME];
    k.extend_from_slice(&node.to_be_bytes());
    k.extend_from_slice(&incarnation.to_be_bytes());
    k.extend_from_slice(&n.to_be_bytes());
    k
}

fn block_from_key(k: &[u8]) -> Option<Block> {
    if k.len() != 21 || k[0] != OUTCOME {
        return None;
    }
    Some((
        u64::from_be_bytes(k[1..9].try_into().ok()?),
        u32::from_be_bytes(k[9..13].try_into().ok()?),
        u64::from_be_bytes(k[13..21].try_into().ok()?),
    ))
}

/// The outcomes of one block.
#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Outcomes {
    /// The newest time any of them was recorded, which each gets back at a
    /// load: the retention then keeps a row longer than it had to, never
    /// shorter.
    recorded_at_ms: i64,
    executed: [u64; 4],
    /// `(seq in the block, the refusal's wire code)`.
    refused: Vec<(u8, u16)>,
}

impl Outcomes {
    fn is_empty(&self) -> bool {
        self.executed == [0; 4] && self.refused.is_empty()
    }
}

/// The `completed` keyspace. Every write goes through here, which notes the
/// block it touches **before** the transaction commits: a publish reads the
/// blocks changed since the last commit that landed, and one it does not
/// hear of would be missing from the commit. (Reads go to the keyspace; a
/// write past this type does not compile.)
pub(crate) struct Completed {
    ks: SingleWriterTxKeyspace,
    changed: Mutex<Changed>,
}

#[derive(Debug)]
struct Changed {
    /// Raised by every note.
    stamp: u64,
    /// Every row counts as changed, since this stamp: at the open (the set
    /// is not kept across a restart) and after an overflow.
    all: Option<u64>,
    blocks: BTreeMap<Block, u64>,
}

impl AsRef<Keyspace> for Completed {
    fn as_ref(&self) -> &Keyspace {
        self.ks.as_ref()
    }
}

impl Completed {
    pub(crate) fn new(ks: SingleWriterTxKeyspace) -> Completed {
        Completed {
            ks,
            changed: Mutex::new(Changed {
                stamp: 0,
                all: Some(0),
                blocks: BTreeMap::new(),
            }),
        }
    }

    /// For the upkeep of the keyspace itself (compaction), not for writes.
    pub(crate) fn keyspace(&self) -> &SingleWriterTxKeyspace {
        &self.ks
    }

    pub(crate) fn put(&self, tx: &mut SingleWriterWriteTx, rid: Rid, row: Vec<u8>) {
        self.note(block_of(rid));
        tx.insert(&self.ks, rid.to_key(), row);
    }

    pub(crate) fn drop_row(&self, tx: &mut SingleWriterWriteTx, rid: Rid) {
        self.note(block_of(rid));
        tx.remove(&self.ks, rid.to_key());
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Changed> {
        self.changed.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn note(&self, block: Block) {
        let mut c = self.lock();
        c.stamp += 1;
        let stamp = c.stamp;
        if c.blocks.len() >= CHANGED_MAX && !c.blocks.contains_key(&block) {
            c.blocks.clear();
            c.all = Some(stamp);
        }
        c.blocks.insert(block, stamp);
    }

    fn seen(&self) -> ChangedOutcomes {
        let c = self.lock();
        ChangedOutcomes {
            all: c.all,
            blocks: c.blocks.clone(),
        }
    }

    /// A commit with the outcomes of `seen` landed; `waiting` are the
    /// blocks it left a row of out (its journal row had not shipped).
    fn landed(&self, seen: &ChangedOutcomes, waiting: &BTreeSet<Block>) {
        let mut c = self.lock();
        if c.all == seen.all {
            c.all = None;
        }
        for (block, stamp) in &seen.blocks {
            if !waiting.contains(block) && c.blocks.get(block) == Some(stamp) {
                c.blocks.remove(block);
            }
        }
        drop(c);
        for block in waiting {
            self.note(*block);
        }
    }
}

/// The outcome blocks changed since the last commit that landed, as of one
/// snapshot ([`Meta::read_for_publish`]).
#[derive(Debug, Clone)]
pub struct ChangedOutcomes {
    all: Option<u64>,
    blocks: BTreeMap<Block, u64>,
}

/// What the log says, as tree entries ([`Meta::log_facts_at`]).
#[derive(Debug, Default)]
pub struct LogFacts {
    /// The rows that are few enough to read whole at every publish.
    pub small: BTreeMap<Vec<u8>, Vec<u8>>,
    /// The outcome entries that may have changed (`None`: no entry any
    /// more), or all of them, in key order.
    pub outcomes: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    /// `outcomes` holds every entry, not only the changed ones.
    pub whole: bool,
    waiting: BTreeSet<Block>,
}

/// What this node's unshipped journal says of the facts, to be left out.
#[derive(Default)]
struct Unshipped {
    /// The lowest inbox position per `(epoch, node)`.
    acks: BTreeMap<(u64, u64), (u64, u32)>,
    /// The generations it ends.
    ended: BTreeSet<u64>,
    /// The lowest index per generation stream.
    streams: BTreeMap<u64, u64>,
    /// It holds the marker of this node's claim.
    marker: bool,
    /// It holds a `DropHeld`.
    drop: bool,
}

/// The first byte of the postcard form of the records [`Unshipped`] reads:
/// the others (a manifest is the bulk of a backlog) are not decoded.
fn variants_read() -> Result<BTreeSet<u8>, MetaError> {
    let samples = [
        InboxAck {
            epoch: 0,
            node: 0,
            n: 0,
            i: 0,
        }
        .record(),
        LogRecord::DelegateNodeEnded {
            gen: 0,
            node: 0,
            through: 0,
        },
        LogRecord::TailFollows { prev_epoch: 0 },
        LogRecord::TailFollowsThrough {
            prev_epoch: 0,
            through: 0,
        },
        LogRecord::GroupAbandoned {
            epoch: 0,
            gen: 0,
            through_known: 0,
        },
        LogRecord::DropHeld {
            ino: 0,
            chunks: Vec::new(),
            rolled_back: Vec::new(),
            fills: Vec::new(),
            queued: Vec::new(),
        },
    ];
    samples
        .iter()
        .map(|r| Ok(r.to_postcard()?[0]))
        .collect::<Result<_, MetaError>>()
}

impl Unshipped {
    fn read(r: &impl Readable, meta: &Meta) -> Result<Unshipped, MetaError> {
        let mut out = Unshipped::default();
        for (_, head) in local::read_journal_tx_heads(r, meta)? {
            if head.gen != 0 {
                let low = out.streams.entry(head.gen).or_insert(u64::MAX);
                *low = (*low).min(head.idx);
            }
        }
        let read = variants_read()?;
        let from = journal::acked_watermark(r, &meta.local)?.saturating_add(1);
        for guard in r.range(&meta.journal_ks, journal::seq_key(from)..) {
            let (_, v) = guard.into_inner()?;
            if !v.first().is_some_and(|b| read.contains(b)) {
                continue;
            }
            match LogRecord::from_postcard(&v)? {
                LogRecord::InboxAck { epoch, node, n, i } => {
                    let low = out.acks.entry((epoch, node)).or_insert((n, i));
                    *low = (*low).min((n, i));
                }
                LogRecord::DelegateNodeEnded { gen, .. } => {
                    out.ended.insert(gen);
                }
                LogRecord::TailFollows { .. }
                | LogRecord::TailFollowsThrough { .. }
                | LogRecord::GroupAbandoned { .. } => out.marker = true,
                LogRecord::DropHeld { .. } => out.drop = true,
                _ => {}
            }
        }
        Ok(out)
    }
}

fn number(v: &[u8]) -> Result<u64, MetaError> {
    std::str::from_utf8(v)
        .ok()
        .and_then(|v| v.parse().ok())
        .ok_or_else(|| MetaError::Invalid("a log fact is not a number".into()))
}

fn gen_of(key: &[u8], prefix: &str) -> Result<u64, MetaError> {
    number(key.strip_prefix(prefix.as_bytes()).unwrap_or_default())
}

fn local_key(key: &[u8]) -> Vec<u8> {
    let mut k = vec![LOCAL];
    k.extend_from_slice(key);
    k
}

fn header(applied: u64) -> Result<Vec<u8>, MetaError> {
    Ok(postcard::to_allocvec(&(FACTS_FORMAT, applied))?)
}

impl Meta {
    /// [`Meta::read_consistent`] with the outcome blocks changed since the
    /// last commit that landed, both as of one instant: they are taken under
    /// the writer lock, so every row in the snapshot was noted, and no noted
    /// row is still to be committed.
    pub fn read_for_publish<T, E>(
        &self,
        f: impl FnOnce(&Snapshot, &ChangedOutcomes) -> Result<T, E>,
    ) -> Result<T, E>
    where
        E: From<MetaError>,
    {
        let (snap, changed) = {
            let _writer = self.db.write_tx();
            (self.db.read_tx(), self.completed.seen())
        };
        f(&snap, &changed)
    }

    /// What the log says as of `snap`'s applied position. With `whole`,
    /// every outcome is read; else only the blocks of `changed`, if that
    /// names them.
    ///
    /// `None` while this node's claim marker or a `DropHeld` has not shipped:
    /// what the one says of the predecessor's tail, and the stream positions
    /// the other fills, are in this store already and not in the log. The
    /// marker leads the claim's first segment; a publish that waits for a
    /// `DropHeld` is in `status` ([`Meta::publish_waits_for_drop`]).
    ///
    /// # Errors
    /// A store error, or a row that does not decode.
    pub fn log_facts_at(
        &self,
        snap: &Snapshot,
        changed: &ChangedOutcomes,
        whole: bool,
    ) -> Result<Option<LogFacts>, MetaError> {
        let unshipped = Unshipped::read(snap, self)?;
        self.publish_waits_drop
            .store(unshipped.drop, std::sync::atomic::Ordering::Relaxed);
        if unshipped.marker || unshipped.drop {
            return Ok(None);
        }
        let mut out = LogFacts {
            whole: whole || changed.all.is_some(),
            ..LogFacts::default()
        };
        out.small
            .insert(HEADER.to_vec(), header(self.applied_seq_at(snap)?)?);
        if let Some(pos) = snap.get(&self.local, KV_APPLIED_POS)? {
            out.small
                .insert(local_key(KV_APPLIED_POS.as_bytes()), pos.to_vec());
        }
        for prefix in CARRIED {
            for guard in snap.prefix(&self.local, prefix) {
                let (k, v) = guard.into_inner()?;
                if let Some(v) = unshipped.as_logged(&k, &v)? {
                    out.small.insert(local_key(&k), v);
                }
            }
        }
        if out.whole {
            let mut at: Option<(Block, Outcomes)> = None;
            for guard in snap.iter(&self.completed) {
                let (k, v) = guard.into_inner()?;
                let rid =
                    Rid::from_key(&k).ok_or_else(|| MetaError::Invalid("completed key".into()))?;
                let block = block_of(rid);
                if at.as_ref().is_some_and(|(b, _)| *b != block) {
                    out.push(at.take())?;
                }
                let (_, outcomes) = at.get_or_insert_with(|| (block, Outcomes::default()));
                if !self.add_outcome(snap, outcomes, rid, &v)? {
                    out.waiting.insert(block);
                }
            }
            out.push(at.take())?;
        } else {
            for block in changed.blocks.keys() {
                let mut outcomes = Outcomes::default();
                let first = block_start(*block);
                let last = Rid {
                    seq: first.seq + (BLOCK_LEN - 1),
                    ..first
                };
                for guard in snap.range(&self.completed, first.to_key()..=last.to_key()) {
                    let (k, v) = guard.into_inner()?;
                    let rid = Rid::from_key(&k)
                        .ok_or_else(|| MetaError::Invalid("completed key".into()))?;
                    if !self.add_outcome(snap, &mut outcomes, rid, &v)? {
                        out.waiting.insert(*block);
                    }
                }
                let entry = (!outcomes.is_empty())
                    .then(|| postcard::to_allocvec(&outcomes))
                    .transpose()?;
                out.outcomes.push((outcome_key(*block), entry));
            }
        }
        Ok(Some(out))
    }

    /// Adds `rid`'s row to its block, unless its journal row has not
    /// shipped (`false`).
    fn add_outcome(
        &self,
        r: &impl Readable,
        to: &mut Outcomes,
        rid: Rid,
        row: &[u8],
    ) -> Result<bool, MetaError> {
        let bad = || MetaError::Invalid("completed row".into());
        let field = |at: std::ops::Range<usize>| -> Result<[u8; 8], MetaError> {
            row.get(at).and_then(|b| b.try_into().ok()).ok_or_else(bad)
        };
        let position = u64::from_be_bytes(field(0..8)?);
        if position != 0 && r.contains_key(&self.journal_ks, journal::seq_key(position))? {
            return Ok(false);
        }
        to.recorded_at_ms = to.recorded_at_ms.max(i64::from_be_bytes(field(8..16)?));
        let i = (rid.seq % BLOCK_LEN) as u8;
        match row.get(16) {
            Some(&ROW_TAG_REFUSED) => {
                let code = row
                    .get(17..19)
                    .and_then(|b| b.try_into().ok())
                    .ok_or_else(bad)?;
                to.refused.push((i, u16::from_be_bytes(code)));
            }
            Some(_) => return Err(bad()),
            None => to.executed[usize::from(i / 64)] |= 1 << (i % 64),
        }
        Ok(true)
    }

    /// Whether the last publish tried found a `DropHeld` still to ship, and
    /// so made no commit.
    pub fn publish_waits_for_drop(&self) -> bool {
        self.publish_waits_drop
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The commit that carries `facts`, read with `changed`, landed.
    pub fn log_facts_landed(&self, changed: &ChangedOutcomes, facts: &LogFacts) {
        self.completed.landed(changed, &facts.waiting);
    }

    /// Whether this store knows everything the log said up to its applied
    /// position (see [`KV_LOG_FACTS`]).
    ///
    /// # Errors
    /// A store error.
    pub fn log_facts_whole(&self) -> Result<bool, MetaError> {
        Ok(self.kv_get(KV_LOG_FACTS)?.as_deref() == Some(WHOLE))
    }

    /// Give a replica being loaded from a commit ([`Meta::begin_bootstrap`])
    /// what the commit says of the log at `applied`: `entries`, its whole
    /// facts tree. `None`: the commit has none that can be read. Then, and
    /// when the entries do not decode or are of another position
    /// (`Ok(false)`), the store holds no facts and says so: "not known" is
    /// never taken for "never happened".
    ///
    /// # Errors
    /// A store error.
    pub fn load_log_facts(
        &self,
        applied: u64,
        entries: Option<Vec<(Vec<u8>, Vec<u8>)>>,
    ) -> Result<bool, MetaError> {
        let parsed = entries.map(|entries| parse(applied, entries));
        let facts = match parsed {
            Some(Ok(facts)) => facts,
            why => {
                let why = why.and_then(Result::err).map(|e| e.to_string());
                tracing::error!(
                    applied,
                    why = why.as_deref().unwrap_or("it carries none"),
                    "the commit does not say which requests the log answered: this replica \
                     does not know what was answered up to it"
                );
                self.kv_set(KV_LOG_FACTS, &applied.to_string())?;
                return Ok(false);
            }
        };
        let mut tx = self.db.write_tx();
        tx.remove(&self.local, KV_LOG_FACTS);
        for (k, v) in facts.local {
            if k.starts_with(local::DELEG_FILL_PREFIX) {
                // (Read at the open, before these.)
                self.any_stream_fill
                    .store(true, std::sync::atomic::Ordering::Relaxed);
            }
            tx.insert(&self.local, k, v);
        }
        tx.commit()?;
        for page in facts.outcomes.chunks(64) {
            let mut tx = self.db.write_tx();
            for (block, outcomes) in page {
                let first = block_start(*block);
                let at = |i: u64| Rid {
                    seq: first.seq + i,
                    ..first
                };
                for i in 0..BLOCK_LEN {
                    if outcomes.executed[(i / 64) as usize] & (1 << (i % 64)) != 0 {
                        let row = Meta::encode_completed_row(0, outcomes.recorded_at_ms, &self.local);
                        self.completed.put(&mut tx, at(i), row);
                    }
                }
                for (i, code) in &outcomes.refused {
                    let code = constellation_types::Code::from_wire(*code);
                    let row = Meta::encode_refused_row(0, outcomes.recorded_at_ms, code, &self.local);
                    self.completed.put(&mut tx, at(u64::from(*i)), row);
                }
            }
            tx.commit()?;
        }
        Ok(true)
    }
}

impl LogFacts {
    fn push(&mut self, block: Option<(Block, Outcomes)>) -> Result<(), MetaError> {
        if let Some((block, outcomes)) = block.filter(|(_, o)| !o.is_empty()) {
            let entry = postcard::to_allocvec(&outcomes)?;
            self.outcomes.push((outcome_key(block), Some(entry)));
        }
        Ok(())
    }
}

impl Unshipped {
    /// The row `(k, v)` of `local` as the log alone has it; `None`: the log
    /// says nothing of it yet.
    fn as_logged(&self, k: &[u8], v: &[u8]) -> Result<Option<Vec<u8>>, MetaError> {
        if k.starts_with(b"inbox_ack:") {
            let ack = InboxAck::from_row(k, v)?;
            let Some(&(n, i)) = self.acks.get(&(ack.epoch, ack.node)) else {
                return Ok(Some(v.to_vec()));
            };
            // The position before the first unshipped one. A requester's
            // batches land one after the other and a holder reads them in
            // that order, without a hole: once `(n, 0)` is answered, batch
            // `n - 1` is too, or it was withdrawn (a tombstone, which runs
            // nothing and has no ack).
            let before = match (n, i) {
                (0, 0) => return Ok(None),
                (n, 0) => (n - 1, u32::MAX),
                (n, i) => (n, i - 1),
            };
            let (n, i) = before.min((ack.n, ack.i));
            return Ok(Some(InboxAck { n, i, ..ack }.value().into_bytes()));
        }
        if k.starts_with(local::DELEG_LOG_IDX_PREFIX.as_bytes()) {
            let gen = gen_of(k, local::DELEG_LOG_IDX_PREFIX)?;
            if let Some(low) = self.streams.get(&gen) {
                let idx = number(v)?.min(low.saturating_sub(1));
                return Ok(Some(idx.to_string().into_bytes()));
            }
        }
        if k.starts_with(local::DELEG_VOID_CUT_PREFIX.as_bytes())
            && self
                .ended
                .contains(&gen_of(k, local::DELEG_VOID_CUT_PREFIX)?)
        {
            return Ok(None);
        }
        Ok(Some(v.to_vec()))
    }
}

struct Parsed {
    local: Vec<(Vec<u8>, Vec<u8>)>,
    outcomes: Vec<(Block, Outcomes)>,
}

fn parse(applied: u64, entries: Vec<(Vec<u8>, Vec<u8>)>) -> Result<Parsed, MetaError> {
    let bad = |what: &str| MetaError::Invalid(format!("log facts: {what}"));
    let mut out = Parsed {
        local: Vec::new(),
        outcomes: Vec::new(),
    };
    let mut headed = false;
    for (k, v) in entries {
        match k.first() {
            Some(&OUTCOME) => {
                let block = block_from_key(&k).ok_or_else(|| bad("an outcome key"))?;
                out.outcomes
                    .push((block, crate::record::from_bytes_exact(&v)?));
            }
            Some(&LOCAL) => {
                let key = k[1..].to_vec();
                if key != KV_APPLIED_POS.as_bytes() && !CARRIED.iter().any(|p| key.starts_with(p)) {
                    return Err(bad("a row no commit carries"));
                }
                out.local.push((key, v));
            }
            _ if k == HEADER => {
                if v != header(applied)? {
                    return Err(bad("of another format or log position"));
                }
                headed = true;
            }
            _ => return Err(bad("an unknown entry")),
        }
    }
    if !headed {
        return Err(bad("no header"));
    }
    Ok(out)
}

/// A namespace rebuilt from `side` adopts the applied position of the log
/// `side` holds, so the rows below it are never applied here: the inbox
/// positions, the stream positions a `DropHeld` fills and the identities it
/// retired are taken over, as the outcomes, floors and tail facts are
/// ([`Meta::replace_ns_from_rebuilt`]). This store then knows all the log
/// said if `side` does, or if it knew it itself up to where `side` begins to.
pub(crate) fn adopt_rebuilt_facts_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    side_snap: &impl Readable,
    side: &Meta,
) -> Result<(), MetaError> {
    for guard in side_snap.prefix(&side.local, "inbox_ack:") {
        let (k, v) = guard.into_inner()?;
        crate::store::inbox::set_inbox_ack_tx(tx, &meta.local, InboxAck::from_row(&k, &v)?)?;
    }
    for guard in side_snap.prefix(&side.local, local::DELEG_FILL_PREFIX) {
        let (k, _) = guard.into_inner()?;
        let (gen, idx) = local::decode_deleg_fill_key(&k)?;
        local::note_stream_fill_tx(tx, meta, gen, idx)?;
    }
    let retired = crate::store::member::retired_idents(side_snap, side)?;
    if !retired.is_empty() {
        meta.retire_and_hole_tx(tx, &retired)?;
    }
    let theirs = kv_get_tx(side_snap, &side.local, KV_LOG_FACTS)?;
    let mine = kv_get_tx(&*tx, &meta.local, KV_LOG_FACTS)?;
    let applied = meta.applied_seq_at(&*tx)?;
    let joined = mine.as_deref() == Some(WHOLE)
        && theirs
            .as_deref()
            .and_then(|from| from.parse::<u64>().ok())
            .is_some_and(|from| applied >= from);
    match theirs {
        _ if joined => {}
        Some(theirs) => kv_set_tx(tx, &meta.local, KV_LOG_FACTS, &theirs),
        None => tx.remove(&meta.local, KV_LOG_FACTS),
    }
    Ok(())
}
