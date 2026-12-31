//! Poison-record isolation (plan 30 §M4 item 2): one unrecoverable
//! pending chunk holds back only the journal records that need it.
//!
//! # The problem
//!
//! A manifest record may only ship once every chunk it names is in S3 —
//! otherwise every other node would bootstrap a file whose content the
//! bucket never received. `cli::upload_dirty_chunks` uploads the pending
//! chunks before each round ships the journal. When a pending chunk is
//! gone from the local cache (the plan 29 M6 "missing from local cache"
//! condition), it can never be uploaded, and before M4 the whole round
//! failed so that the manifest would not ship — and with it every other
//! record of every other file, forever (plan 30 §1.2, L7).
//!
//! # What is held
//!
//! The upload pass records the unrecoverable `(chunk, ino)` pairs here
//! ([`Meta::note_lost_chunks`], persisted under `local`'s
//! `poisoned/` prefix, so a restart holds them back before its first
//! upload pass). A ship then plans over the whole unshipped journal,
//! transaction by transaction, in journal order ([`plan`]):
//!
//! - a **seed** is a transaction with a `WriteManifest` for a poisoned
//!   inode that names one of its unrecoverable chunks (a spilled or
//!   undecodable manifest is assumed to);
//! - a transaction is **held** if it is a seed, or if it *conflicts* on an
//!   `ns` key with a held transaction — its key set is its captured
//!   before-image keys (`store::spec`), exactly what the M3b capture
//!   recorded, each with the way it was written ([`Mode`]). Held keys
//!   accumulate, so the rule is transitive;
//! - so is one that answers an S3 inbox position behind a held one of the
//!   same `(epoch, node)`: the log's highest position says that every one
//!   below it is answered (`Meta::inbox_ack`), and a later one shipped first
//!   would have the next holder skip the held op and delete its batch. Only
//!   that requester's inbox ops wait, and only for earlier ones, as for a key;
//! - so is a grant of a subtree in which a held one changed something: the
//!   node that gets it executes on what the log says of the subtree, and the
//!   grant itself writes no key there ([`Walk::grant_order`]);
//! - so are the later rows of a delegation stream behind a held one, or behind
//!   the stream's held grant, what names such a row, and the stream's end;
//! - everything else ships, in journal order, skipping the held ones.
//!
//! Two accesses of a key conflict unless both are commutative ([`conflicts`],
//! ADR-59): an exclusive access (a name, an attribute set as is, a removal,
//! a manifest) orders everything on the key; a directory's *merged*
//! attributes (`mtime`/`ctime` = `max`, `nlink` += delta, written because a
//! child came or went) order nothing among themselves and nothing against
//! an observation. So a create, unlink or rename of one name does not wait
//! behind a held operation on another name of the same directory, though
//! both rewrite the directory's record and its name's attribute copy.
//!
//! Only earlier transactions can be depended on, and a shipped
//! transaction conflicts with no held key, so shipping it ahead of the held
//! ones yields the same state as shipping in journal order would once they
//! ship: the two commute. (Where they share a key it is a merge on both
//! sides, and merges commute as values; a merge and an observation
//! commute because no journaled answer reads a merged field. Pairs that
//! conflict keep journal order, by induction over the journal.) An **uncaptured** transaction (journaled
//! without before-images: a holder always captures, so only a write from
//! before this node held the lease) has no known key set: once anything is held, it and everything
//! after it is held — the pre-M4 behaviour, from that point on.
//!
//! # How held work stays speculative and consistent (M3b)
//!
//! Nothing new is needed for a held transaction to stay speculation: it
//! is an ordinary outstanding `Local` row (its `journal_tx` row and
//! before-images stay), so
//! - the **publisher** substitutes its keys' earliest before-images
//!   (`Meta::publish_basis_at`); a transaction that shipped past it becomes
//!   a `Foreign` row (`spec::retire_local_tx`), which the substitution
//!   skips because it conflicts with none of the held keys (a key they
//!   share is a merge on both sides: the substitution applies the shipped
//!   row's merge to the earlier value, `LogPrefixView::merge_shipped`);
//! - a **transaction never splits**: holding is per transaction, and a
//!   ship's byte cut still goes through `Meta::whole_tx_prefix`;
//! - a **deposition** strands it like any unshipped `Local` row (rollback,
//!   replay by rid through the new holder, where it is a seed again);
//! - a **segment inserted before local work** redoes the out-of-order
//!   shipped rows ahead of the inserted segment (`spec::rewind_tx`),
//!   because they precede it in the log;
//! - the journal's acked watermark stops below the oldest held row
//!   (`journal::ack_rows_at`), so every journal scan still sees it.
//!
//! The held journal still counts as backlog, so a holder with held records
//! does not idle-release its lease (nobody else could ship them); other
//! nodes keep writing through it by forwarding.
//!
//! # Dropping
//!
//! `constellation repair drop-held <ino>` ([`Meta::drop_held`]) rolls the
//! inode's seeds and every held transaction depending on them back from
//! their before-images (the deposition machinery, restricted to those
//! rows), queues the dependents for replay by rid, and turns each seed
//! into a refused replay whose conflict copy — the manifest with the
//! unrecoverable chunks as holes — the replay drain materializes under
//! `.constellation-conflict/`. The unrecoverable pending rows go with it.
//! ("Depends" is the ship rule's [`conflicts`].)

//! **A lost chunk an op still names keeps its row.** "No pending row"
//! means *durable* to the ship plan, to the pending list a forward
//! carries, and to the composition of a manifest by a write session that
//! re-flushes the hashes it sealed. The drop removes a row believing every
//! reference to the chunk became a hole — but it can see only the journal
//! and the replay queue, not an op of this node that has not executed yet
//! (a client op behind a handoff pause, a parked forward, a delegate's
//! parked op) or a write session that will commit later. Such a manifest
//! would ship naming a chunk S3 never received: a permanent `EIO` on every
//! node, an acknowledged write silently lost, no conflict copy. So the
//! core (the ops) and the engine (the sessions) name the chunks they
//! still use ([`LiveSessions`], `drop_held_knowing`'s `live_ops`), and the
//! drop keeps those chunks' pending rows and poison marks (the remote
//! mark too). The op that executes later is a seed of the next drop; the
//! engine fails a session naming a dropped chunk (`EIO` once).
//!
//! The queue keeps every rolled-back transaction in journal order, but
//! not every entry is a copy of its op (plan 46 M0.2, the drop-held
//! proposal's option B). An operator's drop re-executes only this node's
//! own rows: another node's row whose answer was never given (it is still
//! parked in the core, and the log has no
//! outcome — [`spec::mark_await_retry_tx`]) belongs to its
//! requester, whose client entry retries it by rid. Queued as well, it
//! would run twice, and its dependents would run without its effect and
//! ahead of the retry. It becomes a *placeholder* (`spec::AwaitRetry`)
//! instead: its place in the queue, its rid and the keys its records
//! touched, no op. The replay drain holds every later entry on those keys
//! behind it; an op arriving on them waits for it; its requester's retry
//! executes in its place; after `drop_held_await_ms` the sequencer
//! settles the rid (`Refused { rid, ABANDONED }`). A row of another node
//! whose answer may have been given (a group's, a hold's) keeps its op:
//! its client is not retrying it, and this queue is its only copy.
//!
//! # Deferred: chunks still uploading (plan 30 §M7)
//!
//! The same planner defers a transaction whose manifest names a chunk
//! that is merely *pending* — not uploaded yet, not lost. Before M7 a
//! round uploaded every pending chunk before shipping anything, so after
//! a write-back burst the whole journal, however unrelated, waited for
//! the burst's upload backlog: a one-byte marker file written next to a
//! 384 MiB burst became visible on other nodes only once the whole burst
//! was in S3 (`visibility-after-burst`). Now a round waits for the
//! upload pass only briefly, and the ship plans around what is still
//! pending exactly as it plans around what is lost: pending seeds and
//! their dependents wait (a *deferred* transaction), everything else
//! ships. Deferred work is not held work — it is not reported under
//! `held` and needs no repair; it ships by itself once the pass acks its
//! chunks. It also closes a window the round's ordering left open: a
//! manifest journaled after the pass took its snapshot of the pending
//! rows used to ship with its chunks still unuploaded.
//!
//! # Cost
//!
//! Nothing when no chunk is poisoned: one counter read
//! (`store::KV_POISONED_COUNT`) per ship round and per full upload pass,
//! none per inode drain, and nothing on the ack (plan 30 §M4 round 2;
//! round 1 prefix-scanned `local` there and computed a conversion
//! boundary on every ack — see `spec::retire_local_tx`). With one, every round re-plans the whole unshipped journal,
//! reading each captured transaction's key set; that grows with what is
//! held, which `status` shows and `drop-held` ends.

use super::dropped::{drop_says_tx, DropSays};
use crate::error::MetaError;
use crate::mutate::MutateOp;
use crate::record::LogRecord;
use crate::store::store_fault::FaultRow;
use crate::store::{
    adjust_usage_tx, counter_add_get_tx, counter_add_tx, counter_get, counter_set_tx, journal,
    local, spec, Meta, UsageTracker, KV_ACKED_LOST_TOTAL, KV_LOCAL_SPEC_COUNT, KV_POISONED_COUNT,
    KV_UNCAPTURED_TX_COUNT,
};
use constellation_fs_core::{ChunkInfo, Ino, Manifest};
use fjall::Readable;
use replicix_chunkfmt::ChunkHash;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::Ordering;

const POISON_PREFIX: &[u8] = b"poisoned/";

/// The code a dropped op's `Refused` record carries (`EIO`): the write
/// was acknowledged and then lost with its chunk. The dropper makes a
/// conflict copy of what it has, and so does the writer if it comes back.
pub const DROPPED_CODE: constellation_types::Code = constellation_types::Code::Io;

/// Plan 30 §M9 × §M4: a spilled manifest adopted from a predecessor's
/// backup tail whose chunk list is not expanded into pending rows yet:
/// `adopted-spill/<ino><blob hash>`. While one exists its inode's
/// manifests are deferral seeds (`read_pending`).
const ADOPTED_SPILL_PREFIX: &[u8] = b"adopted-spill/";

/// How the value of a mark starts that came with an adopted row: nobody has said
/// which of the list's chunks S3 has. The list blob of the version before the
/// row follows, if that has one: its chunks are in S3, or have rows of their
/// own. (Empty: a row that waits for its list only to be judged.)
const NOT_KNOWN_IN_S3: &[u8] = b"?";

fn adopted_spill_key(ino: Ino, blob: &ChunkHash) -> Vec<u8> {
    let mut k = ADOPTED_SPILL_PREFIX.to_vec();
    k.extend_from_slice(&ino.to_be_bytes());
    k.extend_from_slice(&blob.0);
    k
}

/// The list blob of the spilled manifest `bytes`.
fn list_of(bytes: &[u8]) -> Option<ChunkHash> {
    match Manifest::decode(bytes).ok()?.chunks {
        ChunkInfo::Spilled(blob) => Some(blob),
        ChunkInfo::Inline(_) => None,
    }
}

/// Enroll every chunk `manifest` names for `ino` as a pending upload
/// (see `Meta::apply_adopted_records`). An undecodable manifest enrolls
/// nothing it could name; the planner already treats it as naming
/// anything (`names_any`). `before`: the file's manifest here just before the row.
pub(crate) fn enroll_adopted_manifest_tx(
    tx: &mut fjall::SingleWriterWriteTx,
    meta: &Meta,
    ino: Ino,
    before: Option<&[u8]>,
    manifest: &[u8],
) -> Result<(), MetaError> {
    let Ok(m) = Manifest::decode(manifest) else {
        return Ok(());
    };
    match m.chunks {
        ChunkInfo::Inline(chunks) => {
            for hash in chunks.values() {
                crate::store::misc::add_pending_claim_tx(tx, meta, hash, ino)?;
            }
        }
        ChunkInfo::Spilled(blob) => {
            crate::store::misc::add_pending_claim_tx(tx, meta, &blob, ino)?;
            // (Another adopted row that names the list came first: what that one
            // adds is not covered by a later version.)
            let key = adopted_spill_key(ino, &blob);
            let mark = tx.get(&meta.local, &key)?;
            if mark.is_none_or(|mark| mark.is_empty()) {
                let mut mark = NOT_KNOWN_IN_S3.to_vec();
                if let Some(before) = before.and_then(list_of).filter(|list| *list != blob) {
                    mark.extend_from_slice(&before.0);
                }
                tx.insert(&meta.local, key, mark);
            }
        }
    }
    Ok(())
}

/// Whether an adopted manifest of `ino` waits for its chunk list `blob`, which
/// may still turn up: it is not recorded as lost. (A list that a forwarder
/// uploads does not count: that node also said which chunks are pending.)
pub(crate) fn list_is_awaited_tx(
    r: &impl Readable,
    meta: &Meta,
    ino: Ino,
    blob: &ChunkHash,
) -> Result<bool, MetaError> {
    let has = |key: Vec<u8>| Ok::<_, MetaError>(r.get(&meta.local, key)?.is_some());
    Ok(has(adopted_spill_key(ino, blob))?
        && !has(poison_key(blob, ino))?
        && !has(super::remote::remote_key(blob, ino))?)
}

/// Whether the chunk list `blob` of `ino` has not been read yet.
pub(crate) fn list_is_unread_tx(
    r: &impl Readable,
    meta: &Meta,
    ino: Ino,
    blob: &ChunkHash,
) -> Result<bool, MetaError> {
    Ok(r.get(&meta.local, adopted_spill_key(ino, blob))?.is_some())
}

/// Defer `ino`'s manifests until the chunk list `blob` has been read.
/// Returns whether the mark is new.
pub(crate) fn mark_adopted_spill_tx(
    tx: &mut fjall::SingleWriterWriteTx,
    meta: &Meta,
    ino: Ino,
    blob: &ChunkHash,
) -> Result<bool, MetaError> {
    let key = adopted_spill_key(ino, blob);
    if tx.get(&meta.local, &key)?.is_some() {
        return Ok(false);
    }
    tx.insert(&meta.local, key, Vec::new());
    Ok(true)
}

fn read_adopted_spills(r: &impl Readable, meta: &Meta) -> Result<Vec<(Ino, ChunkHash)>, MetaError> {
    read_spills_under(r, meta, ADOPTED_SPILL_PREFIX.to_vec())
}

fn read_spills_of(
    r: &impl Readable,
    meta: &Meta,
    ino: Ino,
) -> Result<Vec<(Ino, ChunkHash)>, MetaError> {
    let mut prefix = ADOPTED_SPILL_PREFIX.to_vec();
    prefix.extend_from_slice(&ino.to_be_bytes());
    read_spills_under(r, meta, prefix)
}

fn read_spills_under(
    r: &impl Readable,
    meta: &Meta,
    prefix: Vec<u8>,
) -> Result<Vec<(Ino, ChunkHash)>, MetaError> {
    let mut out = Vec::new();
    for guard in r.prefix(&meta.local, prefix) {
        let (k, _) = guard.into_inner()?;
        let rest = &k[ADOPTED_SPILL_PREFIX.len()..];
        if rest.len() != 40 {
            return Err(MetaError::Invalid("malformed adopted-spill mark".into()));
        }
        let ino = u64::from_be_bytes(rest[..8].try_into().expect("8 bytes"));
        let blob = ChunkHash(rest[8..].try_into().expect("32 bytes"));
        out.push((ino, blob));
    }
    Ok(out)
}

impl Meta {
    /// Plan 30 §M9 × §M4: the adopted spilled manifests whose chunk lists
    /// still wait to be enrolled, `(ino, list blob)`. The upload pass
    /// reads each blob (cache, else S3) and calls
    /// [`Self::expand_adopted_spill`]; a blob it cannot read stays
    /// pending, and is recorded unrecoverable like any lost chunk.
    pub fn adopted_spills(&self) -> Result<Vec<(Ino, ChunkHash)>, MetaError> {
        let r = self.db.read_tx();
        read_adopted_spills(&r, self)
    }

    /// [`Self::adopted_spills`] of one file: until there is none, its pending
    /// rows do not name all that S3 may lack.
    pub fn adopted_spills_of(&self, ino: Ino) -> Result<Vec<(Ino, ChunkHash)>, MetaError> {
        read_spills_of(&self.db.read_tx(), self, ino)
    }

    /// The chunk list of the version before the adopted row that `blob` came
    /// with: what it names needs no check on that row's account.
    pub fn list_before_adopted(
        &self,
        ino: Ino,
        blob: &ChunkHash,
    ) -> Result<Option<ChunkHash>, MetaError> {
        let r = self.db.read_tx();
        let mark = r.get(&self.local, adopted_spill_key(ino, blob))?;
        let before = mark.and_then(|mark| <[u8; 32]>::try_from(mark.get(1..)?).ok());
        Ok(before.map(ChunkHash))
    }

    /// Enroll `chunks` of the list of an adopted spilled manifest
    /// and clear its mark, in one transaction.
    /// `judged`: the ship gate enrols what a row needs, so nothing is enrolled
    /// here, except for an adopted row: its chunks may be on this node only, and
    /// after a restart nothing but their pending rows says so.
    pub fn expand_adopted_spill(
        &self,
        ino: Ino,
        blob: &ChunkHash,
        chunks: &[ChunkHash],
        judged: bool,
    ) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        let Some(mark) = tx.get(&self.local, adopted_spill_key(ino, blob))? else {
            return Ok(());
        };
        let enrol = !judged || mark.starts_with(NOT_KNOWN_IN_S3);
        let chunks = if enrol { chunks } else { &[] };
        for hash in chunks {
            crate::store::misc::add_pending_claim_tx(&mut tx, self, hash, ino)?;
        }
        tx.remove(&self.local, adopted_spill_key(ino, blob));
        tx.commit()?;
        if let Some(gate) = self.ship_gate().filter(|_| !chunks.is_empty()) {
            // Ask S3 for them before any bytes are sent.
            gate.held_back(&chunks.iter().map(|hash| (ino, *hash)).collect::<Vec<_>>());
        }
        Ok(())
    }
}

fn poison_key(hash: &ChunkHash, ino: Ino) -> Vec<u8> {
    let mut k = POISON_PREFIX.to_vec();
    k.extend_from_slice(&hash.0);
    k.extend_from_slice(&ino.to_be_bytes());
    k
}

/// `(hash, ino)`'s chunk is not known to be lost any more: remove the record.
pub(crate) fn forget_loss_tx(
    tx: &mut fjall::SingleWriterWriteTx,
    meta: &Meta,
    hash: &ChunkHash,
    ino: Ino,
) -> Result<(), MetaError> {
    let key = poison_key(hash, ino);
    if tx.get(&meta.local, &key)?.is_some() {
        tx.remove(&meta.local, key);
        counter_add_tx(tx, &meta.local, KV_POISONED_COUNT, -1)?;
    }
    Ok(())
}

fn pending_key(hash: &ChunkHash, ino: Ino) -> Vec<u8> {
    let mut k = hash.0.to_vec();
    k.extend_from_slice(&ino.to_be_bytes());
    k
}

/// Unrecoverable chunks per inode.
pub(crate) type PoisonMap = BTreeMap<Ino, BTreeSet<ChunkHash>>;

/// The recorded unrecoverable pairs that still have a pending-upload row
/// (a row acked or cancelled since — the chunk turned up after all, or
/// the file was rewritten — no longer poisons anything).
///
/// Plan 30 §M4 round 2: one point read (`KV_POISONED_COUNT`) when nothing
/// is recorded — the ship path's cost with no poison — and only then the
/// prefix scan. A malformed mark is an error, not skipped, so a path that
/// scans when it should not is caught by `local.rs`'s cost tests.
fn read_poisoned(r: &impl Readable, meta: &Meta) -> Result<PoisonMap, MetaError> {
    let mut out = PoisonMap::new();
    if counter_get(r, &meta.local, KV_POISONED_COUNT)? == 0 {
        return Ok(out);
    }
    for guard in r.prefix(&meta.local, POISON_PREFIX) {
        let (k, _) = guard.into_inner()?;
        let rest = &k[POISON_PREFIX.len()..];
        if rest.len() != 40 {
            return Err(MetaError::Invalid(format!(
                "malformed unrecoverable-chunk mark ({} bytes)",
                rest.len()
            )));
        }
        let hash = ChunkHash(rest[..32].try_into().expect("32 bytes"));
        let ino = u64::from_be_bytes(rest[32..].try_into().expect("8 bytes"));
        if r.get(&meta.pending_upload, pending_key(&hash, ino))?
            .is_some()
        {
            out.entry(ino).or_default().insert(hash);
        }
    }
    Ok(out)
}

/// Every pending (not yet uploaded) chunk per inode: the deferral seeds
/// (plan 30 §M7). One seek when nothing is pending — the ship path's cost
/// in write-through steady state. An adopted spilled manifest whose list
/// is not expanded yet counts as pending under its blob (so it waits for
/// the expansion even once the blob itself is acknowledged).
fn read_pending(r: &impl Readable, meta: &Meta) -> Result<PoisonMap, MetaError> {
    super::read_faults::check("pending rows of a ship")?;
    let mut out = PoisonMap::new();
    for (ino, blob) in read_adopted_spills(r, meta)? {
        out.entry(ino).or_default().insert(blob);
    }
    for guard in r.iter(&meta.pending_upload) {
        let (k, _) = guard.into_inner()?;
        if k.len() != 40 {
            return Err(MetaError::Invalid("pending_upload key length".into()));
        }
        let hash = ChunkHash(k[..32].try_into().expect("32 bytes"));
        let ino = u64::from_be_bytes(k[32..].try_into().expect("8 bytes"));
        out.entry(ino).or_default().insert(hash);
    }
    Ok(out)
}

/// What the last ship plan held back (`Meta::held_summary`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HeldSummary {
    pub transactions: u64,
    pub records: u64,
    /// The oldest held journal seq.
    pub oldest_seq: Option<u64>,
    /// Every poisoned inode: its unrecoverable chunks and how many held
    /// transactions are seeds for it.
    pub inodes: BTreeMap<Ino, HeldInode>,
    /// An uncaptured transaction was held, so everything after it is too.
    pub opaque: bool,
    /// Plan 30 §M7: transactions deferred (not held) because a chunk
    /// their manifest names is still uploading.
    pub deferred: u64,
    /// Per requester, those of `transactions` and `deferred` that wait only
    /// because an earlier inbox op of that node is held or deferred.
    pub behind_inbox: BTreeMap<u64, u64>,
    /// The subtrees whose grant is journaled and stays, each with the node that
    /// gets it.
    pub grants: BTreeSet<(Ino, u64)>,
    /// The ends of delegation streams (by generation) that wait for a held or
    /// deferred row of their stream.
    pub ends: BTreeMap<u64, WaitingEnd>,
    /// ADR-58 C3: the rids of the transactions that may be behind a lost
    /// chunk (`Meta::rid_behind_lost_chunk`): the *held* ones (a poisoned
    /// chunk exists nowhere), and the deferred ones that wait for another
    /// node's pending upload (its uploader may never return). A row that
    /// waits for this node's own upload ships by itself and is not here.
    /// Shared, so that cloning the summary (`Meta::held`) costs nothing per
    /// rid.
    pub rids: std::sync::Arc<BTreeSet<crate::rid::Rid>>,
    /// Of `rids`, the deferred ones (none of the held), each with the nodes
    /// still to upload the chunks it waits for: whether such a chunk is lost
    /// is for those nodes' uploaders to say, and only the caller knows which
    /// of them are gone. An empty set: the uploader is not known here.
    pub uploaders: std::sync::Arc<BTreeMap<crate::rid::Rid, BTreeSet<u64>>>,
    /// ADR-58 C5 / FX-3: the rids in `rids` whose hold the apply of a
    /// decided, unapplied drop ends: the drop names their transaction, or
    /// they are held only through transactions it names. As fresh as the
    /// last ship round; a row whose second walk classes it deferred is not
    /// in it (it stays "held").
    pub drop_released: std::sync::Arc<BTreeSet<crate::rid::Rid>>,
    /// Changes of this node's journal, by their first number, that a drop in the log does
    /// not let out: it names the number for another change ([`DropSays::AnotherChange`]).
    pub numbers_reused: BTreeMap<u64, NumberReused>,
    /// ADR-59: acknowledged operations `repair drop-held` rolled back for
    /// good on this node, ever (`DroppedHeld::acked_lost`).
    pub acked_lost_total: u64,
}

/// A change in [`HeldSummary::numbers_reused`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NumberReused {
    pub rid: Option<crate::rid::Rid>,
    /// What it does, operation and path.
    pub changes: Vec<String>,
}

/// The end of a stream, or its release of a directory, that the ship plan keeps back.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WaitingEnd {
    /// The node that held the stream.
    pub node: u64,
    /// The directories that this takes from it, or is about to.
    pub dirs: BTreeSet<Ino>,
    /// The files whose chunks, lost or not uploaded yet, it waits for.
    pub files: BTreeSet<Ino>,
    /// When a ship plan here first kept it back (Unix time in ms).
    pub since_ms: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HeldInode {
    pub missing: Vec<ChunkHash>,
    pub seeds: u64,
    /// The nodes whose operations the seeds are: they wrote the chunks, and
    /// may still have them.
    pub writers: BTreeSet<u64>,
}

/// What `repair drop-held` would lose ([`Meta::drop_held_preview`]). The drop
/// compares the one that was looked at with its own.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DropPreview {
    /// The chunks it gives up.
    pub lost: BTreeSet<ChunkHash>,
    /// The writes it drops, each to a conflict copy: rid and manifest.
    pub copies: Vec<(crate::rid::Rid, Vec<u8>)>,
    /// The nodes that wrote the lost chunks: they may still have them.
    pub writers: BTreeSet<u64>,
}

/// A change that `repair drop-held` would touch ([`Meta::changes_a_drop_takes`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TakenOut {
    pub rid: Option<crate::rid::Rid>,
    /// What it does, operation and path.
    pub changes: Vec<String>,
    pub end: DropEnd,
}

/// What a drop does with a change.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DropEnd {
    /// It has the lost content: a conflict copy, with zeros in it.
    GivenUp,
    /// It builds on the lost content: taken out and queued. It may not run any more: then it
    /// is lost, or ends as a conflict copy ([`DroppedHeld::acked_lost`]).
    TriedAgain,
    /// It does not need the lost content: applied again in its place. (A follow-up drop, which
    /// is not expected, can still take it out.)
    Stays,
}

/// What `repair drop-held` did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DroppedHeld {
    /// The inode the drop was for.
    pub ino: Ino,
    /// Seed transactions dropped into conflict copies.
    pub dropped: usize,
    /// Dependent transactions rolled back and queued for replay by rid.
    pub requeued: usize,
    /// Plan 46 M0.2: of `requeued`, those of another node whose answer
    /// was never given: queued as placeholders awaiting their requester's
    /// retry (`AwaitRetry`), not as copies of their op.
    pub await_retry: usize,
    /// Unrecoverable pending-upload rows removed.
    pub pending_removed: usize,
    /// Queued replays (from an earlier deposition) of this inode's
    /// manifest, turned into conflict copies as well (those the decision
    /// named: ADR-59 part B, D1).
    pub queued_dropped: usize,
    /// Queued replays of this inode's manifest naming a lost chunk that the
    /// drop left alone, warned of one by one: a shadow a delegate accepted
    /// (`gen` other than 0: the delegate's row lands, or the entry replays
    /// here once the generation ends), or an entry queued after the
    /// decision (no record names it). Each keeps the chunk's pending row and
    /// poison mark, so the row it lands as is held at once and a later drop
    /// names it.
    pub queued_kept: usize,
    /// Every rid the drop rolled back or refused: the seeds', the
    /// dependents' and the queued replays' (what the oracle treats as the
    /// operator's action, and what a requester's retry may now meet).
    pub rolled_back: Vec<crate::rid::Rid>,
    /// Of `rolled_back`, the rids queued as placeholders (`await_retry`).
    pub placeholders: Vec<crate::rid::Rid>,
    /// The rids the drop refused (`Refused` rows, conflict copies): the
    /// seeds' and the queued replays of the manifest (ADR-59 part B, D3: a
    /// parked answer of one is settled with the refusal).
    pub refused: Vec<crate::rid::Rid>,
    /// ADR-59: held transactions that depend on a seed but need none of the
    /// lost content (a rename, chmod or unlink of the damaged file, a create
    /// or unlink in its directory): redone in place with their journal rows,
    /// rids and answers, not rolled back.
    pub redone: usize,
    /// The rids of the `redone` rows that have one. A redone row told in
    /// doubt (parked Archive/Group answer, settle window ended) lands when
    /// the operator's drop releases it, as a queued replay lands when the
    /// drain runs it: the sim's late-landing check exempts it. A redone row
    /// without a rid (a placeholder-less remote row) is in `redone` only.
    pub redone_rids: Vec<crate::rid::Rid>,
    /// ADR-59: every dependent was rolled back (the conservative control).
    pub strand_all: bool,
    /// ADR-59: the rows the drop rolled back whose answer may have left (the
    /// I1 loss it cannot avoid: an acknowledged write of bytes that are gone,
    /// or an acknowledged op that needs them), with why. Listed, counted and
    /// warned of, never excused silently.
    pub acked_lost: Vec<(crate::rid::Rid, String)>,
    /// ADR-59 part B: the decision is journaled (`DropHeld` at this journal
    /// seq) and takes effect when the log carries it ([`Meta::drop_held_apply`]);
    /// `None` on the final result.
    pub pending: Option<u64>,
    /// The epoch of the tenure that journaled the `pending` record: its
    /// place in the log is `(pending_epoch, pending)`.
    pub pending_epoch: u64,
    /// ADR-59 part B: follow-up decisions an apply needed (a redone row did
    /// not apply as it did). Expected 0.
    pub follow_ups: usize,
    /// ADR-59 part B (D1): journal transactions the record names that the
    /// apply found still in the journal after the stranding (stranded by
    /// journal row). Expected 0 (`drop_apply_leftovers`).
    pub leftovers: usize,
    /// The apply ran on a node without the lease (a deposed dropper, or one
    /// restarted after its record shipped): no `Refused` row was journaled,
    /// and the refusals are the successor's gate's (`tail_retired`).
    pub deposed: bool,
    /// The log segment this replica had applied when the drop took effect
    /// (the final result only): what lands past it is the drop's replay.
    pub applied_seq: u64,
    /// The inode's unrecoverable chunks when the drop ran.
    pub missing: BTreeSet<ChunkHash>,
    /// Of `missing`, the chunks whose pending row and poison mark the drop
    /// kept because an op or a write session of this node still names them
    /// (the module doc's "Dropping").
    pub kept_pending: Vec<ChunkHash>,
    /// The ops in flight here that keep those chunks held.
    pub kept_for: Vec<crate::rid::Rid>,
    /// Rolled-back transactions that could not be named in the `RolledBack`
    /// record (no journal head): members keep their copies of them.
    pub unidentified: usize,
}

/// The identity a member keys a rolled-back transaction by
/// (`LogRecord::DropHeld`): its `TailOf` pair if it began with one, else
/// `(its tenure's epoch, first journal seq)`. `None` without the journal
/// head that says the epoch.
fn rolled_back_ident(
    head_epoch: Option<u64>,
    first: u64,
    records: &[LogRecord],
) -> Option<(u64, u64)> {
    let epoch = head_epoch?;
    Some(super::member::tail_identity(records).unwrap_or((epoch, first)))
}

/// The identity a member keys `tx` by (as `rolled_back_ident`, but a
/// re-shipped transaction has its `TailOf` pair whether or not it has a
/// `journal_tx` row), given the epoch of that row.
fn tx_ident(tx: &Tx, epoch: Option<u64>) -> Option<(u64, u64)> {
    let (_, first_rec) = tx.rows.first()?;
    super::member::tail_identity(std::slice::from_ref(first_rec))
        .or_else(|| epoch.map(|e| (e, tx.first)))
}

/// ADR-59 part B (D1, D2): the transactions the ship plan holds because of
/// what a drop says of them, whatever else keeps them: those the record of a
/// decided drop names (until its apply strands them) and those whose identity
/// the log retired. Read once per plan, and only when a drop is decided here
/// or something is retired (`Meta::any_retired`).
struct Named {
    /// Identity -> the inode of the decided drop that names it.
    named: HashMap<(u64, u64), Ino>,
    any_retired: bool,
}

impl Named {
    /// `None` when no drop is decided and nothing is retired: the common
    /// case pays one atomic read and one seek.
    fn read(r: &impl Readable, meta: &Meta) -> Result<Option<Named>, MetaError> {
        let any_retired = meta.any_retired.load(Ordering::Relaxed);
        let unshipped = r.prefix(&meta.local, DROP_UNSHIPPED).next().is_some();
        if !any_retired && !unshipped {
            return Ok(None);
        }
        let mut named = HashMap::new();
        if unshipped {
            for guard in r.prefix(&meta.local, DROP_PLAN_PREFIX) {
                let (k, v) = guard.into_inner()?;
                let Ok(ino) =
                    <[u8; 8]>::try_from(&k[DROP_PLAN_PREFIX.len()..]).map(Ino::from_be_bytes)
                else {
                    continue;
                };
                let plan: DropPlan = postcard::from_bytes(&v)?;
                named.extend(plan.idents.iter().map(|i| (*i, ino)));
            }
        }
        Ok(Some(Named { named, any_retired }))
    }

    /// The inode to hold the row `ident`, whose last journal seq is `last`, under: the drop
    /// that names it, else `0` for one that a drop in the log speaks of (no inode of its
    /// own), else `None`.
    fn holds(
        &self,
        r: &impl Readable,
        meta: &Meta,
        ident: (u64, u64),
        last: u64,
        rid: Option<crate::rid::Rid>,
        records: &[LogRecord],
    ) -> Result<Option<Ino>, MetaError> {
        if let Some(ino) = self.named.get(&ident) {
            return Ok(Some(*ino));
        }
        if !self.any_retired {
            return Ok(None);
        }
        let says = drop_says_tx(r, meta, ident.0, (ident.1, last), rid, records)?;
        Ok((says != DropSays::Nothing).then_some(0))
    }
}

/// The write sessions of one inode that are open on this node (the engine
/// knows them, the core does not): `repair drop-held` keeps the lost
/// chunks they name held (`Meta::drop_held_knowing`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LiveSessions {
    /// The chunks the attached sessions have sealed.
    pub hashes: BTreeSet<ChunkHash>,
    /// A session is detached: its flush is composing or committing a
    /// manifest the engine cannot read. Every lost chunk is kept.
    pub in_flight: bool,
}

impl LiveSessions {
    /// Whether a session may name `hash`.
    pub fn names(&self, hash: &ChunkHash) -> bool {
        self.in_flight || self.hashes.contains(hash)
    }
}

/// Whether `manifest` (the bytes of a `SetManifest`, `Publish` or
/// `WriteManifest`) names `hash`; a spilled or undecodable manifest is
/// taken to name every chunk, as the ship plan does.
pub fn manifest_names(manifest: &[u8], hash: &ChunkHash) -> bool {
    names_any(manifest, &BTreeSet::from([*hash]))
}

/// The manifests `op` would write into `ino`.
pub fn op_manifests_of(op: &MutateOp, ino: Ino) -> Vec<&[u8]> {
    op.manifests()
        .filter(|named| named.ino == ino)
        .map(|named| named.manifest)
        .collect()
}

impl DroppedHeld {
    /// The operator's one-line account of the drop (`repair drop-held`).
    pub fn describe(&self) -> String {
        let mut text = format!(
            "inode {}: {} held transaction(s) dropped into a conflict copy under \
             {}/ (lost chunks become holes), {} dependent transaction(s) rolled back and queued \
             for replay ({} of them another node's unanswered row, kept as a placeholder for that \
             node's retry), {} queued replay(s) dropped, {} unrecoverable pending upload(s) removed",
            self.ino,
            self.dropped,
            crate::CONFLICT_DIR,
            self.requeued,
            self.await_retry,
            self.queued_dropped,
            self.pending_removed
        );
        if let Some(jseq) = self.pending {
            text = format!(
                "inode {}: drop decided (journal seq {jseq}): {} held transaction(s) will become a                  conflict copy under {}/ and {} dependent transaction(s) roll back when the log                  carries the decision; {} other held transaction(s) did not need the lost content                  and are kept",
                self.ino,
                self.dropped,
                crate::CONFLICT_DIR,
                self.requeued,
                self.redone
            );
        } else if self.redone > 0 {
            text.push_str(&format!(
                "; {} other held transaction(s) did not need the lost content and were kept \
                 as they were",
                self.redone
            ));
        }
        if self.queued_kept > 0 {
            text.push_str(&format!(
                "; {} queued replay(s) of the file naming a lost chunk were left alone (another \
                 node's accepted write, or queued after the decision): the chunk stays held for \
                 a later drop",
                self.queued_kept
            ));
        }
        if self.deposed {
            text.push_str(
                "; applied on a node that no longer holds the lease: the record is in the log \
                 and this replica followed it, but no refusal was journaled here (the \
                 successor's gate answers the rids from the record)",
            );
        }
        if self.follow_ups > 0 {
            text.push_str(&format!(
                "; {} follow-up decision(s): a transaction kept as it was did not replay as it \
                 had run and was rolled back too",
                self.follow_ups
            ));
        }
        if !self.acked_lost.is_empty() {
            text.push_str(&format!(
                "; {} operation(s) that may have been confirmed to a program were lost with the \
                 data (acked_lost: {})",
                self.acked_lost.len(),
                self.acked_lost
                    .iter()
                    .map(|(rid, why)| format!("{rid:?} {why}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
        if self.unidentified > 0 {
            text.push_str(&format!(
                "; {} rolled-back transaction(s) could not be named to the members, which keep their copies",
                self.unidentified
            ));
        }
        if !self.kept_pending.is_empty() {
            let rids: Vec<String> = self.kept_for.iter().map(|r| format!("{r:?}")).collect();
            text.push_str(&format!(
                "; {} lost chunk(s) are still named by op(s) or write session(s) in flight here \
                 (rids: {}): kept held; run drop-held again once they have journaled",
                self.kept_pending.len(),
                if rids.is_empty() {
                    "none, an open write session".to_string()
                } else {
                    rids.join(", ")
                }
            ));
        }
        text
    }
}

/// One unshipped transaction as the planner sees it.
struct Tx {
    first: u64,
    last: u64,
    spec_seq: Option<u64>,
    rows: Vec<(u64, LogRecord)>,
}

/// The unshipped journal grouped into transactions, in journal order.
/// Rows without a `journal_tx` row are one-row, uncaptured transactions.
fn transactions(r: &impl Readable, meta: &Meta) -> Result<Vec<Tx>, MetaError> {
    transactions_between(r, meta, 0, u64::MAX)
}

/// [`transactions`] for those starting after journal seq `after`, through
/// `upto` (each read whole).
fn transactions_between(
    r: &impl Readable,
    meta: &Meta,
    after: u64,
    upto: u64,
) -> Result<Vec<Tx>, MetaError> {
    let from = journal::acked_watermark(r, &meta.local)?
        .max(after)
        .saturating_add(1);
    if from > upto {
        return Ok(Vec::new());
    }
    let mut heads: BTreeMap<u64, local::JournalTxHead> = BTreeMap::new();
    for guard in r.range(&meta.journal_tx, local::tx_key(from)..=local::tx_key(upto)) {
        let (k, v) = guard.into_inner()?;
        heads.insert(local::decode_tx_key(&k)?, postcard::from_bytes(&v)?);
    }
    let end = heads.values().map(|h| h.last).fold(upto, u64::max);
    let mut out: Vec<Tx> = Vec::new();
    for guard in r.range(
        &meta.journal_ks,
        journal::seq_key(from)..=journal::seq_key(end),
    ) {
        let (k, v) = guard.into_inner()?;
        let (seq, rec) = journal::decode_row(&k, &v)?;
        if let Some(open) = out.last_mut() {
            if seq <= open.last {
                open.rows.push((seq, rec));
                continue;
            }
        }
        if seq > upto {
            break;
        }
        let (last, spec_seq) = match heads.get(&seq) {
            Some(head) => (head.last.max(seq), head.spec_seq),
            None => (seq, None),
        };
        out.push(Tx {
            first: seq,
            last,
            spec_seq,
            rows: vec![(seq, rec)],
        });
    }
    Ok(out)
}

/// Does `manifest` (a `WriteManifest` record's bytes) name any of
/// `missing`? A spilled or undecodable manifest cannot be checked here and
/// is assumed to.
pub(crate) fn names_any(manifest: &[u8], missing: &BTreeSet<ChunkHash>) -> bool {
    match Manifest::decode(manifest) {
        Ok(m) => match m.chunks {
            ChunkInfo::Inline(chunks) => chunks.values().any(|h| missing.contains(h)),
            ChunkInfo::Spilled(_) => true,
        },
        Err(_) => true,
    }
}

/// Add to `into` the chunks of `missing` that `manifest` names (all of them
/// when it cannot tell: a spilled or undecodable manifest, as [`names_any`]).
fn add_named_missing(
    manifest: &[u8],
    missing: &BTreeSet<ChunkHash>,
    into: &mut BTreeSet<ChunkHash>,
) {
    match Manifest::decode(manifest) {
        Ok(Manifest {
            chunks: ChunkInfo::Inline(chunks),
            ..
        }) => into.extend(chunks.values().filter(|h| missing.contains(h))),
        _ => into.extend(missing),
    }
}

/// The last content that `tx` gives `ino`: its manifest and size.
fn content_of(tx: &Tx, ino: Ino) -> Option<(Vec<u8>, u64)> {
    tx.rows.iter().rev().find_map(|(_, rec)| {
        rec.manifests()
            .find(|named| named.ino == ino)
            .map(|named| (named.manifest.to_vec(), named.size))
    })
}

/// The non-refused replays of `ino`'s manifest queued here as the root's
/// own (`gen` 0) that name a chunk of `missing`: `(queue key, rid)`.
fn queued_namers(
    r: &impl Readable,
    meta: &Meta,
    ino: Ino,
    missing: &BTreeSet<ChunkHash>,
) -> Result<Vec<(u64, crate::rid::Rid)>, MetaError> {
    let mut out = Vec::new();
    for queued in spec::read_pending_replays(r, meta)? {
        if queued.refused.is_some() || queued.gen != 0 {
            continue;
        }
        let (m, manifest) = match &queued.op {
            MutateOp::SetManifest {
                ino: m, manifest, ..
            }
            | MutateOp::Publish {
                ino: m, manifest, ..
            } => (*m, manifest),
            _ => continue,
        };
        if m == ino && names_any(manifest, missing) {
            out.push((queued.queue_seq, queued.rid));
        }
    }
    Ok(out)
}

/// The poisoned inodes `tx` is a seed for.
fn seed_inos(tx: &Tx, poisoned: &PoisonMap) -> Vec<Ino> {
    seed_inos_of(tx.rows.iter().map(|(_, rec)| rec), poisoned)
}

/// The inodes of `poisoned` whose chunks `records`' manifests name.
pub(crate) fn seed_inos_of<'a>(
    records: impl IntoIterator<Item = &'a LogRecord>,
    poisoned: &PoisonMap,
) -> Vec<Ino> {
    let mut out = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for named in records.into_iter().flat_map(LogRecord::manifests) {
        if let Some(missing) = poisoned.get(&named.ino) {
            if names_any(named.manifest, missing) && seen.insert(named.ino) {
                out.push(named.ino);
            }
        }
    }
    out
}

/// ADR-59: how a transaction accesses a key. Two accesses conflict unless
/// both are commutative with every other: the one rule of the ship order
/// ([`conflicts`]).
///
/// - `Excl`: a write that does not commute: a dentry's existence or target,
///   an inode attribute set as is (mode, owner, size, manifest, a file's
///   own times, explicit utimes), removal, xattrs, a rename of the inode
///   itself, a directory's subtree change.
/// - `Merge`: a write made only by the commutative merge of a directory
///   (`mtime`/`ctime` = `max(.., t)`, `nlink += delta`): the directory's
///   inode record and the attribute copy its name carries, written because
///   a child came or went in it. A key is `Merge` for a transaction only if
///   every write of it was a merge.
/// - `Obs`: observed without a write: a refusal's `JournalTx::observed`.
///   (The keys a completion-only row, a no-op success, observed are
///   `Excl` as ever: [`tx_keys`].)
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Excl,
    Merge,
    Obs,
}

/// Whether a later access `access` of a key depends on an earlier one,
/// `taint`, that is held or deferred (the table of ADR-59):
///
/// | access \ taint | Excl | Merge | Obs  |
/// |---|---|---|---|
/// | Excl  | dep  | dep  | dep  |
/// | Merge | dep  | none | none |
/// | Obs   | dep  | none | none |
///
/// `max` and `+` commute with each other, and an observation reads no
/// merged field (a directory's times and link count are read by no
/// journaled answer: permission checks read mode, owner and existence;
/// emptiness is a dentry scan), so only an exclusive access on either side
/// orders two transactions. This is the only place the rule is written:
/// [`Walk::step`], the drop's dependency walk and the property test's model
/// all call it.
fn conflicts(access: Mode, taint: Mode) -> bool {
    access == Mode::Excl || taint == Mode::Excl
}

/// A transaction's keys by access mode (see [`Mode`]); the sets are
/// disjoint, an exclusive access winning over a merge. (A refusal's
/// observation is no key of the transaction: [`Walk::step`] takes it apart.)
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct TxKeys {
    excl: Vec<Vec<u8>>,
    merge: Vec<Vec<u8>>,
}

impl TxKeys {
    /// Every key, sorted (what a placeholder holds: [`placeholder_keys`]).
    fn all(&self) -> Vec<Vec<u8>> {
        let mut out: Vec<Vec<u8>> = self.excl.iter().chain(&self.merge).cloned().collect();
        out.sort();
        out.dedup();
        out
    }

    /// The keys it accesses with `mode`.
    #[cfg(test)]
    fn of(&self, mode: Mode) -> &[Vec<u8>] {
        match mode {
            Mode::Excl => &self.excl,
            Mode::Merge => &self.merge,
            Mode::Obs => &[],
        }
    }
}

/// The keys tainted by held (or deferred) transactions, by the strongest
/// way they were reached ([`conflicts`] needs only whether a taint is
/// exclusive).
#[derive(Clone, Debug, Default)]
struct Taint {
    excl: HashSet<Vec<u8>>,
    soft: HashSet<Vec<u8>>,
}

impl Taint {
    /// Whether the access `mode` of `key` conflicts with what reached it.
    fn conflicts(&self, mode: Mode, key: &[u8]) -> bool {
        if self.excl.contains(key) {
            conflicts(mode, Mode::Excl)
        } else if self.soft.contains(key) {
            // (A merge and an observation taint alike: `conflicts` does not
            // tell them apart.)
            conflicts(mode, Mode::Merge)
        } else {
            false
        }
    }

    /// Whether any key `keys` accesses conflicts with a taint. `observed`
    /// is a refusal's observation: an `Obs` access that taints nothing.
    fn hit(&self, keys: &TxKeys, observed: &[Vec<u8>]) -> bool {
        keys.excl.iter().any(|k| self.conflicts(Mode::Excl, k))
            || keys.merge.iter().any(|k| self.conflicts(Mode::Merge, k))
            || observed.iter().any(|k| self.conflicts(Mode::Obs, k))
    }

    fn add(&mut self, keys: &TxKeys) {
        self.excl.extend(keys.excl.iter().cloned());
        self.soft.extend(keys.merge.iter().cloned());
    }

    /// Whether what reached a key is in or below one of `dirs`: the directory of
    /// a name, or an inode by any of its names.
    fn reaches_into(
        &self,
        r: &impl Readable,
        meta: &Meta,
        dirs: &BTreeSet<Ino>,
    ) -> Result<bool, MetaError> {
        use constellation_mtree::keys::{names_of, Key};
        let mut seen: HashSet<Ino> = HashSet::new();
        let mut look: Vec<Ino> = Vec::new();
        for key in self.excl.iter().chain(&self.soft) {
            look.extend(match Key::parse(key) {
                Ok(Key::Dentry { parent_ino, .. }) => Some(parent_ino),
                Ok(Key::Inode { ino } | Key::Xattr { ino, .. } | Key::RDentry { ino, .. }) => {
                    Some(ino)
                }
                _ => None,
            });
            while let Some(ino) = look.pop() {
                if dirs.contains(&ino) {
                    return Ok(true);
                }
                if !seen.insert(ino) {
                    continue;
                }
                let names = names_of(ino);
                for guard in r.range(&meta.ns, super::ns::key_range_bounds(&names)) {
                    if let Key::RDentry { parent_ino, .. } = Key::parse(&guard.key()?)? {
                        look.push(parent_ino);
                    }
                }
            }
        }
        Ok(false)
    }
}

/// A held-back transaction: the transaction, the poisoned inodes it is a
/// seed for (empty for a dependent), and its key set (`None`: uncaptured).
type Held = (Tx, Vec<Ino>, Option<TxKeys>);

/// A ship plan: the transactions to ship (in order), those held back
/// behind lost chunks, and those deferred behind chunks still uploading.
struct Plan {
    ship: Vec<Tx>,
    held: Vec<Held>,
    /// The rid of each held transaction, and of each one deferred behind
    /// another node's pending upload, that has one.
    held_rids: Vec<crate::rid::Rid>,
    /// `HeldSummary::uploaders`.
    uploaders: BTreeMap<crate::rid::Rid, BTreeSet<u64>>,
    /// `HeldInode::writers`.
    writers: BTreeMap<Ino, BTreeSet<u64>>,
    /// With `released_by` ([`plan`]): of `held_rids`, those a decided drop's
    /// apply releases (`HeldSummary::drop_released`).
    drop_released: Vec<crate::rid::Rid>,
    deferred: Vec<Tx>,
    /// `HeldSummary::behind_inbox`.
    behind_inbox: BTreeMap<u64, u64>,
    /// `HeldSummary::grants`.
    grants: BTreeSet<(Ino, u64)>,
    opaque: bool,
    /// With [`Blame`]: the blame of every held or deferred transaction
    /// planned (by its first journal seq; see [`Blame`]).
    blame: BTreeMap<u64, BTreeSet<Ino>>,
    /// With [`Blame::rid`]: that transaction's journal span, the plan
    /// having stopped right after it; `None` when the journal holds no
    /// unshipped transaction of that rid.
    found: Option<(u64, u64)>,
    /// With [`Blame`]: the union of every blame planned (through the
    /// found transaction, or the whole journal).
    blame_through: BTreeSet<Ino>,
}

/// Chunk close-stall-metered: what the plan should also say about one
/// node's remote-pending chunks (`store::remote`). The **blame** of a held
/// or deferred transaction is the set of inodes of `theirs` it waits for:
/// those its own manifests name, plus the blame of every earlier held or
/// deferred transaction it depends on — by a key it touches or observed
/// that that one touched, or, where one of the two is uncaptured (its keys
/// unknown), unconditionally. It is computed by the same pass that decides
/// what is held and deferred, so the two cannot drift apart: a change to
/// the rule changes the blame with it (`deferral_blame`).
#[derive(Clone, Copy)]
struct Blame<'a> {
    theirs: &'a PoisonMap,
    /// Stop after this rid's transaction (the rest cannot change its
    /// blame: only earlier transactions are depended on).
    rid: Option<crate::rid::Rid>,
}

/// The ship rule's state after a prefix of the unshipped journal, in
/// journal order ([`plan`]); [`Walk::step`] classifies the next
/// transaction. Chunk metered-own-rows: kept between calls by the blame
/// cache ([`BlameCache`]), which resumes it where the journal grew.
#[derive(Clone, Default)]
struct Walk {
    tainted: Taint,
    deferred_keys: Taint,
    opaque: bool,
    opaque_deferred: bool,
    any_held: bool,
    any_deferred: bool,
    // ADR-55 (M3): the delegation streams (`gen` != 0) with a held or a
    // deferred transaction. A stream's index order is an exclusive key: its
    // later transactions are held (deferred) with it, whatever keys they
    // touch, so that no index ships ahead of a lower one that does not (a
    // hole in the log's stream is skipped for good by the successor's cursor).
    // By stream, the lowest index held (deferred): a transaction of another
    // stream whose `deps` name that index or a later one goes with it (ADR-55),
    // or the log would carry it without what it rests on.
    held_gens: BTreeMap<u64, u64>,
    deferred_gens: BTreeMap<u64, u64>,
    /// The blame of the held and deferred rows of each stream, for the
    /// transactions whose `deps` name them.
    stream_blame: BTreeMap<u64, BTreeSet<Ino>>,
    // The same for the inbox positions of a requester: `(epoch, node)`. The
    // log's highest one says that all below it are answered (`Meta::inbox_ack`):
    // shipped ahead of a lower one that is held, it would have the next holder
    // skip the held op and delete its batch. The blame of what waits goes on
    // to what waits for its position.
    held_inbox: BTreeSet<(u64, u64)>,
    deferred_inbox: BTreeSet<(u64, u64)>,
    blame_inbox: HashMap<(u64, u64), BTreeSet<Ino>>,
    /// Per requester, the transactions that nothing but this rule keeps back.
    behind_inbox: BTreeMap<u64, u64>,
    // The blame of each key a held or deferred transaction touched, split
    // like the taint (`Taint`): what an exclusive access of the key and a
    // merging or observing one inherit; that of every held or deferred
    // uncaptured transaction (which every later one depends on); that of
    // all of them (which an uncaptured one depends on).
    blame_excl: HashMap<Vec<u8>, BTreeSet<Ino>>,
    blame_soft: HashMap<Vec<u8>, BTreeSet<Ino>>,
    opaque_blame: BTreeSet<Ino>,
    all_blame: BTreeSet<Ino>,
}

/// Where a transaction stands among the delegation streams.
#[derive(Clone, Copy, Debug)]
struct Place {
    /// Its own stream (`0`: none) and its index there.
    gen: u64,
    idx: u64,
    /// The rows of other streams it rests on.
    deps: crate::session::Streams,
    /// The inode of the decided drop that names it, or `0` if the log retired
    /// its identity (see [`Named`]).
    named: Option<Ino>,
    /// It grants a subtree in which a held (a deferred) transaction changed
    /// something ([`Walk::grant_order`]).
    over_held: bool,
    over_deferred: bool,
    /// The stream it grants or grows.
    grants: Option<u64>,
    /// The stream position that a record of the root about a stream rests on.
    /// The stream's grant is at index 0, ahead of its rows.
    about: Option<(u64, u64)>,
}

impl Place {
    fn new(tx: &Tx, row: Option<&local::JournalTx>, named: Option<Ino>) -> Self {
        Self {
            grants: tx.rows.iter().find_map(|(_, rec)| match rec {
                LogRecord::DelegateNode { gen, .. } => Some(*gen),
                _ => None,
            }),
            about: tx.rows.iter().find_map(|(_, rec)| match rec {
                LogRecord::DelegateNode { gen, .. } | LogRecord::DelegateNodeGroup { gen, .. } => {
                    Some((*gen, 0))
                }
                // Every replica that applies the end counts the stream's rows
                // up to the cut as present, and gives up its copies of them:
                // it rests on them all.
                LogRecord::DelegateNodeEnded { gen, .. } => Some((*gen, u64::MAX)),
                _ => None,
            }),
            gen: row.map_or(0, |row| row.gen),
            idx: row.map_or(0, |row| row.idx),
            deps: row.map_or(crate::session::Streams::NONE, |row| row.deps.streams),
            named,
            over_held: false,
            over_deferred: false,
        }
    }

    /// The streams of `back` (the lowest index of each that stays) that it stays for:
    /// its own, one of which its `deps` name a row that stays, or its own record is
    /// about one.
    fn rests_on<'a>(&'a self, back: &'a BTreeMap<u64, u64>) -> impl Iterator<Item = u64> + 'a {
        self.deps
            .iter()
            .chain((self.gen != 0).then_some((self.gen, u64::MAX)))
            .chain(self.about)
            .filter(|(gen, idx)| back.get(gen).is_some_and(|first| idx >= first))
            .map(|(gen, _)| gen)
    }

    /// The stream it is a row of and the one it grants.
    fn streams(&self) -> impl Iterator<Item = u64> {
        let own = (self.gen != 0).then_some(self.gen);
        own.into_iter().chain(self.grants)
    }

    /// Whether it stays because of the streams' rows in `back`.
    fn stays(&self, back: &BTreeMap<u64, u64>) -> bool {
        self.rests_on(back).next().is_some()
    }
}

/// Whether it ends a delegation or releases a directory, or is the cut that a
/// release follows. A grant after it waits for it in the ship plan, as both write
/// the delegation table.
fn ends_delegation(tx: &Tx) -> bool {
    tx.rows.iter().any(|(_, rec)| {
        matches!(
            rec,
            LogRecord::DelegateNodeEnded { .. }
                | LogRecord::StreamReleased { .. }
                | LogRecord::SubtreeReleased { .. }
                | LogRecord::ReleaseCut { .. }
        )
    })
}

/// The transaction at `place` stays: `back` has the lowest index of its stream,
/// and of the one it grants.
/// (A drop's fill may be journaled after a higher index.)
fn lower(back: &mut BTreeMap<u64, u64>, place: Place) {
    let row = (place.gen != 0).then_some((place.gen, place.idx));
    let grant = place.grants.map(|gen| (gen, 0));
    for (gen, idx) in row.into_iter().chain(grant) {
        let first = back.entry(gen).or_insert(idx);
        *first = (*first).min(idx);
    }
}

/// What [`Walk::step`] made of a transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Class {
    Ship,
    Held,
    Deferred,
}

impl Walk {
    /// `place` of `tx`, with the order of a grant: the node that gets a subtree
    /// executes on what the log says of it up to the grant, so the grant stays
    /// behind every row that stays and changed something in the subtree, of
    /// whatever stream. No key says so: the grant writes only the table. A grant
    /// to this node itself does not wait: it has the rows, and those of its
    /// stream that need one that stays wait by their keys.
    fn grant_order(
        &self,
        r: &impl Readable,
        meta: &Meta,
        tx: &Tx,
        mut place: Place,
    ) -> Result<Place, MetaError> {
        if self.any_held || self.any_deferred {
            let dirs = granted(r, meta, tx)?
                .into_iter()
                .map(|(dir, _)| dir)
                .collect();
            place.over_held = self.tainted.reaches_into(r, meta, &dirs)?;
            place.over_deferred = self.deferred_keys.reaches_into(r, meta, &dirs)?;
        }
        Ok(place)
    }

    /// See the module doc's "What is held" and "Deferred". A transaction
    /// is *held* if it is a poisoned seed or depends on a held one;
    /// otherwise *deferred* if it is a pending seed or depends on anything
    /// held or deferred; otherwise it ships. Taint accumulates per kind,
    /// so a transaction behind both is reported as held. With `theirs`,
    /// also a held or deferred transaction's blame ([`Blame`]). Returns its
    /// class, the poisoned inodes it is a seed for, and its blame.
    ///
    /// "Depends" is [`conflicts`] on the keys the two access, not the
    /// bare overlap of their key sets (ADR-59), or the order of the streams
    /// ([`Place::stays`]).
    fn step(
        &mut self,
        tx: &Tx,
        keys: Option<&TxKeys>,
        observed: &[Vec<u8>],
        (poisoned, pending): (&PoisonMap, &PoisonMap),
        theirs: Option<&PoisonMap>,
        place: Place,
    ) -> (Class, Vec<Ino>, Option<BTreeSet<Ino>>) {
        let mut seeds = seed_inos(tx, poisoned);
        // ADR-59 part B (D1, D2): a transaction a decided drop names, or
        // whose identity the log retired, is held whatever else holds it (a
        // clean upload pass clears the marks that held it; the apply strands
        // it). Its dependents follow by the taint rule. The inode is the
        // drop's (`0`: the identity is retired, no drop of this node's).
        if let Some(ino) = place.named {
            if !seeds.contains(&ino) {
                seeds.push(ino);
            }
        }
        // What the transaction observed without writing (a refusal's op:
        // `JournalTx::observed`): a dependency like an observation of a
        // written key, but it taints nothing after it. A refusal shipped
        // ahead of the deferred transaction it was refused because of put a
        // refusal in the log that the log's own prefix could not explain
        // (flex-crash seed 481).
        let own_held = self.opaque
            || !seeds.is_empty()
            || place.over_held
            || place.stays(&self.held_gens)
            || match keys {
                Some(keys) => self.tainted.hit(keys, observed),
                // Unknown keys: held once anything is.
                None => self.any_held,
            };
        let inbox = tx_inboxes(tx);
        let held = own_held || inbox.iter().any(|k| self.held_inbox.contains(k));
        let own_deferred = !held
            && (self.opaque_deferred
                || place.over_deferred
                || place.stays(&self.deferred_gens)
                || !seed_inos(tx, pending).is_empty()
                || match keys {
                    Some(keys) => self.deferred_keys.hit(keys, observed),
                    None => self.any_deferred,
                });
        let deferred =
            own_deferred || (!held && inbox.iter().any(|k| self.deferred_inbox.contains(k)));
        if (held || deferred) && !own_held && !own_deferred {
            for (_, node) in &inbox {
                *self.behind_inbox.entry(*node).or_default() += 1;
            }
        }
        let mut blame = None;
        if let (Some(theirs), true) = (theirs, held || deferred) {
            let mut mine: BTreeSet<Ino> = seed_inos(tx, theirs).into_iter().collect();
            for k in &inbox {
                mine.extend(self.blame_inbox.get(k).into_iter().flatten());
            }
            if place.over_held || place.over_deferred {
                mine.extend(&self.all_blame);
            }
            for back in [&self.held_gens, &self.deferred_gens] {
                for gen in place.rests_on(back) {
                    mine.extend(self.stream_blame.get(&gen).into_iter().flatten());
                }
            }
            match keys {
                Some(keys) => {
                    // The blame flows only across a conflicting pair
                    // (`conflicts`): an access inherits that of the
                    // exclusive taints of its key, and, if it conflicts
                    // with a merge, that of the merging ones.
                    let accesses = keys
                        .excl
                        .iter()
                        .map(|k| (Mode::Excl, k))
                        .chain(keys.merge.iter().map(|k| (Mode::Merge, k)))
                        .chain(observed.iter().map(|k| (Mode::Obs, k)));
                    for (mode, k) in accesses {
                        if conflicts(mode, Mode::Excl) {
                            mine.extend(self.blame_excl.get(k).into_iter().flatten());
                        }
                        if conflicts(mode, Mode::Merge) {
                            mine.extend(self.blame_soft.get(k).into_iter().flatten());
                        }
                    }
                    mine.extend(&self.opaque_blame);
                    for k in &keys.excl {
                        self.blame_excl.entry(k.clone()).or_default().extend(&mine);
                    }
                    for k in &keys.merge {
                        self.blame_soft.entry(k.clone()).or_default().extend(&mine);
                    }
                }
                None => {
                    mine.extend(&self.all_blame);
                    self.opaque_blame.extend(&mine);
                }
            }
            for k in &inbox {
                self.blame_inbox.entry(*k).or_default().extend(&mine);
            }
            for gen in place.streams() {
                self.stream_blame.entry(gen).or_default().extend(&mine);
            }
            self.all_blame.extend(&mine);
            blame = Some(mine);
        }
        let class = if held {
            match keys {
                Some(keys) => self.tainted.add(keys),
                None => self.opaque = true,
            }
            self.any_held = true;
            lower(&mut self.held_gens, place);
            self.held_inbox.extend(inbox);
            Class::Held
        } else if deferred {
            match keys {
                Some(keys) => self.deferred_keys.add(keys),
                None => self.opaque_deferred = true,
            }
            self.any_deferred = true;
            lower(&mut self.deferred_gens, place);
            self.deferred_inbox.extend(inbox);
            Class::Deferred
        } else {
            Class::Ship
        };
        (class, seeds, blame)
    }
}

/// The subtrees `tx` grants to other nodes, each with the node that gets it.
fn granted(r: &impl Readable, meta: &Meta, tx: &Tx) -> Result<BTreeSet<(Ino, u64)>, MetaError> {
    let me = super::prefix_of(r, &meta.local)?;
    Ok(tx
        .rows
        .iter()
        .filter_map(|(_, rec)| match rec {
            LogRecord::DelegateNode { node, dirs, .. } if *node != me => {
                Some(dirs.iter().map(|g| (g.dir, *node)))
            }
            _ => None,
        })
        .flatten()
        .collect())
}

/// The inbox positions `tx` answers, by what they are counted in.
fn tx_inboxes(tx: &Tx) -> Vec<(u64, u64)> {
    tx.rows
        .iter()
        .filter_map(|(_, rec)| match rec {
            LogRecord::InboxAck { epoch, node, .. } => Some((*epoch, *node)),
            _ => None,
        })
        .collect()
}

/// A transaction's key set (`None`: uncaptured) and its `journal_tx` row.
type KeysAndRow = (Option<TxKeys>, Option<local::JournalTx>);

/// [`KeysAndRow`] of `tx`.
fn tx_keys_and_row(r: &impl Readable, meta: &Meta, tx: &Tx) -> Result<KeysAndRow, MetaError> {
    let captured = match tx.spec_seq {
        Some(seq) => spec::row_keys_and_origin(r, meta, seq)?.map(|row| (row.keys, row.merge)),
        None => None,
    };
    let row = local::get_journal_tx(r, meta, tx.first)?;
    let mut keys = tx_keys(tx, captured, row.as_ref());
    if meta.parent_taint_conservative.load(Ordering::Relaxed) {
        if let Some(keys) = keys.as_mut() {
            keys.excl.append(&mut keys.merge);
            keys.excl.sort();
            keys.excl.dedup();
        }
    }
    Ok((keys, row))
}

/// The keys a placeholder of `tx` holds (`AwaitRetry::keys`): what the
/// planner held it on (`keys`: what the transaction wrote, what its rows
/// name, what a completion alone observed — [`tx_keys`]) as dentries and
/// inodes, not only what its records name ([`TouchSet::from_records`]): the
/// inode an unlink takes away or a rename moves is written without being
/// named, and a no-op completion (a rename onto another name of the same
/// inode) names nothing at all. A directory the transaction names as a
/// parent stays *shared* (its attributes change by a commutative merge); any
/// other inode it wrote is exclusive.
fn placeholder_keys(tx: &Tx, keys: &TxKeys) -> crate::replay::TouchSet {
    use constellation_mtree::keys::Key;
    let mut out = crate::replay::TouchSet::from_records(tx.rows.iter().map(|(_, rec)| rec));
    for key in &keys.all() {
        match Key::parse(key) {
            Ok(Key::Inode { ino }) if !out.shared.contains(&ino) => {
                out.inos.insert(ino);
            }
            Ok(Key::Dentry { parent_ino, name }) => {
                out.dentries
                    .insert((parent_ino, String::from_utf8_lossy(name).into_owned()));
            }
            _ => {}
        }
    }
    out
}

/// What the capture says a transaction wrote: its keys, and the sorted
/// subset of them it wrote only by a directory's merge.
type WrittenKeys = (Vec<Vec<u8>>, Vec<Vec<u8>>);

/// A captured transaction's keys for the ship rule, by access mode
/// ([`Mode`]): what it wrote (the keys it wrote only by a directory's merge
/// are `Merge`, every other one `Excl`), plus what its rows name, plus for
/// a completion alone what it observed. `captured`: its before-image keys
/// and the sorted subset of them it wrote only by merge.
///
/// Plan 45 follow-up, the rows: a record that applied as a no-op writes
/// nothing (a replayed `unlink f1` of a stranded op, after `rename f1 f0`
/// had taken the name), yet the log replays it by name wherever it ships.
/// Shipped ahead of the deferred rename (the authority sim's
/// `metered-shared+links` seed 449), every replica unlinked `f1` and
/// skipped the rename, while the holder kept the renamed file. So the
/// names its records carry are `Excl`, written or not; the directory a
/// record names as a parent (`TouchSet::shared`) is `Merge`, unless the
/// transaction wrote it exclusively as well.
///
/// The observed keys: an op that executed and changed nothing (a rename
/// onto another name of the same inode: `writes::complete_noop_tx`) is a
/// `Completed` row and the keys it observed. Its `Ok` is a success the log
/// orders like any other, so it is ordered as a write of what it observed:
/// deferred behind what wrote it, and every later transaction of those
/// keys behind it, a create in the directory it named included (`flex+links`
/// seeds 191 and 335: a create invoked after the rename returned shipped
/// ahead of its completion). These keys stay exclusive, as ever: the spec's
/// weaker taint for them would let that create ship ahead again. (A
/// refusal's observed keys taint nothing: it is no success, and its
/// observation of a directory's merged fields orders nothing.)
fn tx_keys(
    tx: &Tx,
    captured: Option<WrittenKeys>,
    row: Option<&local::JournalTx>,
) -> Option<TxKeys> {
    let (written, merged) = captured?;
    let merged: HashSet<Vec<u8>> = merged.into_iter().collect();
    let mut excl: BTreeSet<Vec<u8>> = BTreeSet::new();
    let mut merge: BTreeSet<Vec<u8>> = BTreeSet::new();
    for key in written {
        if merged.contains(&key) {
            merge.insert(key);
        } else {
            excl.insert(key);
        }
    }
    let named = crate::replay::TouchSet::from_records(tx.rows.iter().map(|(_, rec)| rec));
    excl.extend(
        named
            .dentries
            .iter()
            .map(|(parent, name)| constellation_mtree::keys::dentry(*parent, name.as_bytes())),
    );
    excl.extend(
        named
            .inos
            .iter()
            .map(|ino| constellation_mtree::keys::inode(*ino)),
    );
    merge.extend(
        named
            .shared
            .iter()
            .map(|ino| constellation_mtree::keys::inode(*ino)),
    );
    merge.retain(|k| !excl.contains(k));
    let completion_only = tx
        .rows
        .iter()
        .any(|(_, rec)| matches!(rec, LogRecord::Completed { .. }))
        && tx.rows.iter().all(|(_, rec)| {
            matches!(
                rec,
                LogRecord::Completed { .. } | LogRecord::InboxAck { .. }
            )
        });
    if let (true, Some(row)) = (completion_only, row) {
        excl.extend(row.observed.iter().cloned());
        merge.retain(|k| !excl.contains(k));
    }
    Some(TxKeys {
        excl: excl.into_iter().collect(),
        merge: merge.into_iter().collect(),
    })
}

/// The identities the records of every decided, unapplied drop name, shipped
/// or not (the plan key lives from the decision until the apply or a cancel;
/// [`Named`] reads the unshipped ones only). `None` when no plan is stored
/// (a round pays one atomic read once the `maybe` bit is clear; it starts set
/// and only `drop_plan_names_rid` clears it, so until then one empty prefix
/// seek), and when a plan cannot be read: the safe side of this word is "not
/// released", and a latency hint must not stop the ship round.
fn decided_drop_idents(
    r: &impl Readable,
    meta: &Meta,
) -> Result<Option<HashSet<(u64, u64)>>, MetaError> {
    if meta.drop_plans_state.load(Ordering::Acquire) & 1 == 0 {
        return Ok(None);
    }
    let mut idents = HashSet::new();
    for guard in r.prefix(&meta.local, DROP_PLAN_PREFIX) {
        let plan = guard
            .into_inner()
            .map_err(MetaError::from)
            .and_then(|(_, v)| postcard::from_bytes::<DropPlan>(&v).map_err(MetaError::from));
        match plan {
            Ok(plan) => idents.extend(plan.idents.iter().copied()),
            Err(error) => {
                if !meta.drop_plan_read_warned.swap(true, Ordering::Relaxed) {
                    tracing::warn!(
                        %error,
                        "a drop plan could not be read: no row is reported released by a decided drop"
                    );
                }
                return Ok(None);
            }
        }
    }
    Ok((!idents.is_empty()).then_some(idents))
}

/// The ship rule over the whole unshipped journal ([`Walk::step`]). With
/// `blame`, also each held or deferred transaction's blame ([`Blame`]).
/// With `released_by` (the identities every decided drop names,
/// [`decided_drop_idents`]; only the ship round passes it), a second walk
/// without those transactions (the apply strands them) tells which held
/// rows the apply releases: a named one, or one that ships in the second
/// walk (`Plan::drop_released`). Blame is not needed there, and the
/// second walk keeps the [`Place`], so a retired identity stays held.
fn plan(
    r: &impl Readable,
    meta: &Meta,
    poisoned: &PoisonMap,
    pending: &PoisonMap,
    blame: Option<Blame<'_>>,
    released_by: Option<&HashSet<(u64, u64)>>,
) -> Result<Plan, MetaError> {
    let mut walk = Walk::default();
    let mut after = released_by.map(|_| Walk::default());
    let named = Named::read(r, meta)?;
    let mut out = Plan {
        ship: Vec::new(),
        held: Vec::new(),
        held_rids: Vec::new(),
        uploaders: BTreeMap::new(),
        writers: BTreeMap::new(),
        drop_released: Vec::new(),
        deferred: Vec::new(),
        behind_inbox: BTreeMap::new(),
        grants: BTreeSet::new(),
        opaque: false,
        blame: BTreeMap::new(),
        found: None,
        blame_through: BTreeSet::new(),
    };
    // Read once, and only if some row waits for another node's upload.
    let mut uploading: Option<BTreeMap<Ino, BTreeSet<u64>>> = None;
    for tx in transactions(r, meta)? {
        let (keys, row) = tx_keys_and_row(r, meta, &tx)?;
        let found = blame
            .and_then(|b| b.rid)
            .is_some_and(|rid| tx_rid(&tx, row.as_ref()) == Some(rid));
        let rid = tx_rid(&tx, row.as_ref());
        let ident = tx_ident(&tx, row.as_ref().map(|t| t.epoch));
        let hold = match (&named, ident) {
            (Some(n), Some(ident)) => {
                let records = records_of(&tx);
                n.holds(r, meta, ident, tx.last, rid, &records)?
            }
            _ => None,
        };
        let place = Place::new(&tx, row.as_ref(), hold);
        let observed: Vec<Vec<u8>> = row.map(|row| row.observed).unwrap_or_default();
        let (class, seeds, mine) = walk.step(
            &tx,
            keys.as_ref(),
            &observed,
            (poisoned, pending),
            blame.map(|b| b.theirs),
            walk.grant_order(r, meta, &tx, place)?,
        );
        if class != Class::Ship {
            out.grants.extend(granted(r, meta, &tx)?);
        }
        if let Some(mine) = mine {
            out.blame.insert(tx.first, mine);
        }
        // (A transaction a decided drop names is not stepped: the apply
        // strands it, and it taints nothing after it.)
        let released = match (released_by, after.as_mut()) {
            (Some(decided), Some(after)) => {
                let place = after.grant_order(r, meta, &tx, place)?;
                ident.is_some_and(|i| decided.contains(&i))
                    || after
                        .step(
                            &tx,
                            keys.as_ref(),
                            &observed,
                            (poisoned, pending),
                            None,
                            place,
                        )
                        .0
                        == Class::Ship
            }
            _ => false,
        };
        if found {
            out.found = Some((tx.first, tx.last));
        }
        match class {
            Class::Held => {
                out.held_rids.extend(rid);
                if released {
                    out.drop_released.extend(rid);
                }
                for ino in &seeds {
                    let writers = out.writers.entry(*ino).or_default();
                    writers.extend(rid.map(|rid| rid.node));
                }
                out.held.push((tx, seeds, keys))
            }
            Class::Deferred => {
                // (Deferred for another node's pending upload: the blame on
                // the remote-pending rows is not empty. One that waits for
                // this node's own upload ships by itself and is not counted.)
                if out.blame.get(&tx.first).is_some_and(|b| !b.is_empty()) {
                    out.held_rids.extend(rid);
                    if let Some(rid) = rid {
                        if uploading.is_none() {
                            uploading = Some(super::remote::remote_uploaders_tx(r, meta)?);
                        }
                        let nodes = out.blame[&tx.first]
                            .iter()
                            .filter_map(|ino| uploading.as_ref()?.get(ino))
                            .flatten()
                            .copied()
                            .collect();
                        out.uploaders.insert(rid, nodes);
                    }
                    if released {
                        out.drop_released.extend(rid);
                    }
                }
                out.deferred.push(tx)
            }
            Class::Ship => out.ship.push(tx),
        }
        if found {
            break;
        }
    }
    out.opaque = walk.opaque;
    out.behind_inbox = walk.behind_inbox;
    out.blame_through = walk.all_blame;
    Ok(out)
}

/// [`deferral_blame`]'s answer.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct DeferralBlame {
    /// The rid's unshipped transaction: its last journal seq and its
    /// blame (empty when it ships as it is). `None`: no unshipped
    /// transaction of the rid (shipped, or never journaled here).
    pub(crate) tx: Option<(u64, BTreeSet<Ino>)>,
    /// The blame of every held or deferred transaction through the rid's
    /// (the whole unshipped journal when it has none): what a node that
    /// observed this journal's position, right after the rid's
    /// transaction, waits for before its log reaches that position.
    pub(crate) through: BTreeSet<Ino>,
}

/// Chunk close-stall-metered: whether the ship plan holds or defers
/// `rid`'s unshipped transaction, and if so its blame on `theirs` — one
/// node's remote-pending chunks (`store::remote`): the inodes whose
/// upload it waits for ([`Blame`]), and that of everything through it
/// ([`DeferralBlame`]). A thin wrapper over [`plan`], so the answer
/// follows the ship rule exactly. Chunk metered-own-rows: the holder asks
/// [`blame_walk`] (the same rule, resumed); this is the property test's
/// statement of it.
#[cfg(test)]
pub(crate) fn deferral_blame(
    r: &impl Readable,
    meta: &Meta,
    rid: crate::rid::Rid,
    theirs: &PoisonMap,
) -> Result<DeferralBlame, MetaError> {
    let poisoned = read_poisoned(r, meta)?;
    let pending = read_pending(r, meta)?;
    let mut plan = plan(
        r,
        meta,
        &poisoned,
        &pending,
        Some(Blame {
            theirs,
            rid: Some(rid),
        }),
        None,
    )?;
    Ok(DeferralBlame {
        tx: plan
            .found
            .map(|(first, last)| (last, plan.blame.remove(&first).unwrap_or_default())),
        through: plan.blame_through,
    })
}

/// Chunk metered-own-rows: one unshipped transaction as
/// [`blame_walk`] reports it about one node: every held or deferred one,
/// and every one of that node's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Kept {
    pub(crate) first: u64,
    pub(crate) last: u64,
    spec_seq: Option<u64>,
    pub(crate) rid: Option<crate::rid::Rid>,
    /// Whether its rows change anything a read sees: a refusal's
    /// `Refused`, a `Completed` and an inbox acknowledgement only feed the
    /// dedup.
    pub(crate) effect: bool,
    /// Its blame ([`Blame`]) when it is held or deferred; `None` when it
    /// ships.
    pub(crate) waits: Option<BTreeSet<Ino>>,
}

impl Kept {
    /// Whether the journal still holds it as it was walked: its
    /// `journal_tx` row with the same capture (a rewind re-captures a
    /// rolled-back transaction under a fresh `spec_seq`), or, uncaptured,
    /// its row.
    fn still_there(&self, r: &impl Readable, meta: &Meta) -> Result<bool, MetaError> {
        Ok(match local::get_journal_tx_head(r, meta, self.first)? {
            Some(head) => head.spec_seq == self.spec_seq && head.last == self.last,
            None => {
                self.spec_seq.is_none()
                    && r.get(&meta.journal_ks, journal::seq_key(self.first))?
                        .is_some()
            }
        })
    }
}

/// Chunk metered-own-rows (the follow-up review's refusal cost): the
/// ship rule's walk for one node's blame, kept between the holder's
/// answers to that node and resumed where the journal grew. A refusal of
/// a node with chunks pending here walked the whole unshipped journal
/// inside the core step (24.8 ms at 10,000 transactions), and the walk
/// cannot start later: what the first deferred transaction taints decides
/// every one after it.
///
/// Valid while nothing it was computed from changed:
/// - the pending, poisoned and node's remote rows are the same (an ack,
///   an enrolment, a poisoning, a holder's own write-back: re-walked);
/// - every held or deferred transaction it walked is still in the journal,
///   captured the same way (a ship of one, a deposition's strand, a
///   rewind's re-capture, a `drop-held`: re-walked). A transaction that
///   ships taints nothing and blames nothing, so one leaving changes
///   nothing for those after it; only the node's own are dropped from the
///   list then;
/// - journal seqs only grow, so nothing appears before what was walked.
pub(crate) struct BlameCache {
    poisoned: PoisonMap,
    pending: PoisonMap,
    theirs: PoisonMap,
    walk: Walk,
    /// The last journal seq walked.
    through: u64,
    kept: Vec<Kept>,
}

/// Whether `rec` changes anything a read sees (see [`Kept::effect`]).
fn has_effect(rec: &LogRecord) -> bool {
    !matches!(
        rec,
        LogRecord::Completed { .. } | LogRecord::Refused { .. } | LogRecord::InboxAck { .. }
    )
}

fn records_of(tx: &Tx) -> Vec<LogRecord> {
    tx.rows.iter().map(|(_, rec)| rec.clone()).collect()
}

/// The rid a transaction ran under: its `journal_tx` row's, or, for a
/// journaled refusal (which records none there), its `Refused` row's.
fn tx_rid(tx: &Tx, row: Option<&local::JournalTx>) -> Option<crate::rid::Rid> {
    row.and_then(|t| t.rid).or_else(|| {
        tx.rows.iter().find_map(|(_, rec)| match rec {
            LogRecord::Refused { rid, .. } => Some(*rid),
            _ => None,
        })
    })
}

/// Chunk metered-own-rows: [`Kept`] for every unshipped transaction
/// through journal seq `upto` that is held, deferred or `node`'s, with
/// its blame on `theirs` (`node`'s live remote rows). Exactly what
/// [`plan`] with [`Blame`] says, from the node's [`BlameCache`] when it
/// is still valid.
pub(crate) fn blame_walk(
    r: &impl Readable,
    meta: &Meta,
    node: u64,
    theirs: &PoisonMap,
    upto: u64,
) -> Result<Vec<Kept>, MetaError> {
    let poisoned = read_poisoned(r, meta)?;
    let pending = read_pending(r, meta)?;
    let mut caches = meta.blame_cache.lock().unwrap();
    let mut cache = match caches.remove(&node) {
        Some(c) if c.poisoned == poisoned && c.pending == pending && &c.theirs == theirs => {
            let mut valid = true;
            let mut kept = Vec::with_capacity(c.kept.len());
            for k in c.kept {
                if k.still_there(r, meta)? {
                    kept.push(k);
                } else if k.waits.is_some() {
                    valid = false;
                    break;
                }
            }
            valid.then_some(BlameCache { kept, ..c })
        }
        _ => None,
    };
    let mut c = match cache.take() {
        Some(c) => c,
        None => BlameCache {
            poisoned,
            pending,
            theirs: theirs.clone(),
            walk: Walk::default(),
            through: 0,
            kept: Vec::new(),
        },
    };
    for tx in transactions_between(r, meta, c.through, upto)? {
        let (keys, row) = tx_keys_and_row(r, meta, &tx)?;
        let rid = tx_rid(&tx, row.as_ref());
        // (The metered blame is of chunks another node's upload waits for; a
        // named or retired transaction is held by the plan, which this walk
        // does not model.)
        let place = Place::new(&tx, row.as_ref(), None);
        let observed = row.map(|row| row.observed).unwrap_or_default();
        let (class, _, waits) = c.walk.step(
            &tx,
            keys.as_ref(),
            &observed,
            (&c.poisoned, &c.pending),
            Some(&c.theirs),
            c.walk.grant_order(r, meta, &tx, place)?,
        );
        c.through = c.through.max(tx.last);
        if class != Class::Ship || rid.is_some_and(|rid| rid.node == node) {
            c.kept.push(Kept {
                first: tx.first,
                last: tx.last,
                spec_seq: tx.spec_seq,
                rid,
                effect: tx.rows.iter().any(|(_, rec)| has_effect(rec)),
                waits,
            });
        }
    }
    let out = c.kept.iter().filter(|k| k.first <= upto).cloned().collect();
    caches.insert(node, c);
    Ok(out)
}

/// `HeldSummary::ends` of the plan `made`. It is made once more to trace each
/// end and release back to the files, but only while one waits.
fn waiting_ends(
    r: &impl Readable,
    meta: &Meta,
    made: &Plan,
    poisoned: &PoisonMap,
    pending: &PoisonMap,
) -> Result<BTreeMap<u64, WaitingEnd>, MetaError> {
    let mut ends: BTreeMap<u64, WaitingEnd> = BTreeMap::new();
    let mut rows = Vec::new();
    let took = meta.ended_by(r)?;
    let now_ms = constellation_fs_core::types::now_ns() / 1_000_000;
    let known = meta.held.lock().unwrap().ends.clone();
    let back = made.held.iter().map(|(tx, ..)| tx).chain(&made.deferred);
    for tx in back.filter(|tx| ends_delegation(tx)) {
        let mut streams = tx
            .rows
            .iter()
            .filter_map(|(_, rec)| rec.delegation_stream());
        let Some((node, gen)) = streams.next() else {
            continue;
        };
        let end = ends.entry(gen).or_insert_with(|| WaitingEnd {
            node,
            since_ms: known.get(&gen).map_or(now_ms, |end| end.since_ms),
            ..WaitingEnd::default()
        });
        end.dirs.extend(took.get(&tx.first).into_iter().flatten());
        for (_, rec) in &tx.rows {
            if let LogRecord::ReleaseCut { dirs, .. } = rec {
                end.dirs.extend(dirs);
            }
        }
        rows.push((tx.first, gen));
    }
    if ends.is_empty() {
        return Ok(BTreeMap::new());
    }
    let mut missing = poisoned.clone();
    for (ino, chunks) in pending {
        missing.entry(*ino).or_default().extend(chunks);
    }
    let blame = Blame {
        theirs: &missing,
        rid: None,
    };
    let mut traced = plan(r, meta, poisoned, pending, Some(blame), None)?;
    for (first, gen) in rows {
        let files = traced.blame.remove(&first).unwrap_or_default();
        ends.entry(gen).or_default().files.extend(files);
    }
    Ok(ends)
}

/// [`HeldSummary::numbers_reused`].
fn numbers_reused(
    r: &impl Readable,
    meta: &Meta,
    plan: &Plan,
) -> Result<BTreeMap<u64, NumberReused>, MetaError> {
    let mut out = BTreeMap::new();
    // (Only such a row, and one whose own change was dropped, has the seed 0.)
    for (tx, _, _) in plan.held.iter().filter(|(_, seeds, _)| seeds.contains(&0)) {
        let row = local::get_journal_tx(r, meta, tx.first)?;
        let (rid, records) = (tx_rid(tx, row.as_ref()), records_of(tx));
        let Some(epoch) = row.map(|row| row.epoch) else {
            continue;
        };
        let says = drop_says_tx(r, meta, epoch, (tx.first, tx.last), rid, &records)?;
        if says == DropSays::AnotherChange {
            let changes = meta.changes_of(&records);
            out.insert(tx.first, NumberReused { rid, changes });
        }
    }
    Ok(out)
}

fn summarize(plan: &Plan, poisoned: &PoisonMap) -> HeldSummary {
    let mut inodes: BTreeMap<Ino, HeldInode> = poisoned
        .iter()
        .map(|(ino, missing)| {
            (
                *ino,
                HeldInode {
                    missing: missing.iter().copied().collect(),
                    seeds: 0,
                    writers: plan.writers.get(ino).cloned().unwrap_or_default(),
                },
            )
        })
        .collect();
    for (_, seeds, _) in &plan.held {
        for ino in seeds {
            if let Some(entry) = inodes.get_mut(ino) {
                entry.seeds += 1;
            }
        }
    }
    HeldSummary {
        ends: BTreeMap::new(),
        transactions: plan.held.len() as u64,
        records: plan.held.iter().map(|(t, _, _)| t.rows.len() as u64).sum(),
        oldest_seq: plan.held.first().map(|(t, _, _)| t.first),
        inodes,
        opaque: plan.opaque,
        deferred: plan.deferred.len() as u64,
        behind_inbox: plan.behind_inbox.clone(),
        grants: plan.grants.clone(),
        numbers_reused: BTreeMap::new(),
        acked_lost_total: 0,
        rids: std::sync::Arc::new(plan.held_rids.iter().copied().collect()),
        uploaders: std::sync::Arc::new(plan.uploaders.clone()),
        drop_released: std::sync::Arc::new(plan.drop_released.iter().copied().collect()),
    }
}

/// `manifest` with every chunk in `missing` turned into a hole: what a
/// dropped manifest's conflict copy keeps. A spilled manifest's chunk list
/// is not readable here, so only the length is kept (all holes) until the
/// node that makes the copy has read it ([`spec::GivenUp`]).
fn sanitize_manifest(manifest: &[u8], missing: &BTreeSet<ChunkHash>) -> Option<Vec<u8>> {
    let m = Manifest::decode(manifest).ok()?;
    let chunks = match m.chunks {
        ChunkInfo::Inline(chunks) => chunks
            .into_iter()
            .filter(|(_, h)| !missing.contains(h))
            .collect(),
        ChunkInfo::Spilled(_) => Default::default(),
    };
    Some(
        Manifest {
            layout: m.layout,
            file_len: m.file_len,
            chunks: ChunkInfo::Inline(chunks),
        }
        .encode(),
    )
}

impl Meta {
    /// Record the pending uploads whose chunks the upload pass found
    /// missing from the local cache. With `complete` (a full pass over
    /// every pending row) the set is replaced; otherwise (a pass limited
    /// to one inode) the pairs are added.
    ///
    /// `is_here`: whether the cache has the chunk now. The pass looked a while
    /// ago. A writer puts the bytes there and then enrolls them, which removes
    /// the record: whether its enrolment comes before this transaction or
    /// after it, the chunk is not recorded as lost.
    pub fn note_lost_chunks(
        &self,
        missing: &[(ChunkHash, Ino)],
        complete: bool,
        is_here: &dyn Fn(&ChunkHash) -> bool,
    ) -> Result<(), MetaError> {
        // Plan 30 §M4 round 2: the common case — nothing missing — costs
        // nothing on a limited pass (a write-through close's inode drain)
        // and one counter read on a full pass.
        if missing.is_empty() {
            if !complete {
                return Ok(());
            }
            let r = self.db.read_tx();
            if counter_get(&r, &self.local, KV_POISONED_COUNT)? == 0 {
                return Ok(());
            }
        }
        // (Read and counted in the transaction that writes: another pass, or an
        // enrolment, changes both.)
        let mut tx = self.db.write_tx();
        let existing: BTreeSet<Vec<u8>> = tx
            .prefix(&self.local, POISON_PREFIX)
            .map(|g| g.into_inner().map(|(k, _)| k.to_vec()))
            .collect::<Result<_, _>>()?;
        let wanted: BTreeSet<Vec<u8>> = missing
            .iter()
            .filter(|(hash, _)| !is_here(hash))
            .map(|(hash, ino)| poison_key(hash, *ino))
            .collect();
        let stale: Vec<&Vec<u8>> = if complete {
            existing.difference(&wanted).collect()
        } else {
            Vec::new()
        };
        let fresh: Vec<&Vec<u8>> = wanted.difference(&existing).collect();
        let marks = existing.len() - stale.len() + fresh.len();
        let counted = counter_get(&tx, &self.local, KV_POISONED_COUNT)?;
        if stale.is_empty() && fresh.is_empty() && counted == marks as u64 {
            return Ok(());
        }
        for key in stale {
            tx.remove(&self.local, key.clone());
        }
        for key in &fresh {
            tx.insert(&self.local, (*key).clone(), Vec::new());
        }
        counter_set_tx(&mut tx, &self.local, KV_POISONED_COUNT, marks as u64);
        tx.commit()?;
        if !fresh.is_empty() {
            tracing::error!(
                newly_unrecoverable = fresh.len(),
                written_by_nodes = ?self.writers_of_lost_chunks(),
                "pending upload chunk(s) are neither in the local cache nor in S3: the records \
                 that need them are held back (see `status`'s `held`); everything else keeps \
                 shipping. A node that wrote them and is away may still have them: start it again \
                 with its state directory, and it uploads them. Only if that is impossible, \
                 `constellation repair drop-held <fs> <ino>`: {}",
                constellation_fs_core::DROP_HELD_FIRST
            );
        }
        Ok(())
    }

    /// Tests: [`Self::note_lost_chunks`] with a cache that has none of them.
    #[cfg(any(test, feature = "test-util"))]
    pub fn note_unrecoverable_chunks(
        &self,
        missing: &[(ChunkHash, Ino)],
        complete: bool,
    ) -> Result<(), MetaError> {
        self.note_lost_chunks(missing, complete, &|_| false)
    }

    /// The nodes that wrote the lost chunks, for the log.
    fn writers_of_lost_chunks(&self) -> Result<BTreeSet<u64>, MetaError> {
        let r = self.db.read_tx();
        let poisoned = read_poisoned(&r, self)?;
        let plan = plan(&r, self, &poisoned, &read_pending(&r, self)?, None, None)?;
        Ok(plan.writers.into_values().flatten().collect())
    }

    /// The ship plan, unless nothing can hold a transaction back (three reads
    /// say so): then all ship in journal order.
    fn plan_of_held(&self, r: &impl Readable) -> Result<Option<Plan>, MetaError> {
        let poisoned = read_poisoned(r, self)?;
        let pending = read_pending(r, self)?;
        if poisoned.is_empty() && pending.is_empty() && Named::read(r, self)?.is_none() {
            return Ok(None);
        }
        plan(r, self, &poisoned, &pending, None, None).map(Some)
    }

    /// The first journal seq of every unshipped transaction the ship plan
    /// holds or defers now (planned afresh, not the last round's view): the
    /// rows a later transaction may ship ahead of.
    pub fn journal_held_back(&self) -> Result<BTreeSet<u64>, MetaError> {
        let r = self.db.read_tx();
        let Some(plan) = self.plan_of_held(&r)? else {
            return Ok(BTreeSet::new());
        };
        Ok(plan
            .held
            .iter()
            .map(|(tx, ..)| tx.first)
            .chain(plan.deferred.iter().map(|tx| tx.first))
            .collect())
    }

    /// The files with a chunk still to upload that the end of a delegation needs
    /// in S3: at the root by the last ship plan ([`HeldSummary::ends`]), at the
    /// stream's holder from its own rows once it gave a directory back. (Neither
    /// has to be told by the other.)
    pub fn files_ends_wait_for(&self) -> Result<BTreeSet<Ino>, MetaError> {
        let mut files: BTreeSet<Ino> = BTreeSet::new();
        for end in self.held.lock().unwrap().ends.values() {
            files.extend(&end.files);
        }
        let r = self.db.read_tx();
        let pending = read_pending(&r, self)?;
        if pending.is_empty() {
            return Ok(files);
        }
        let mut needs: BTreeMap<u64, BTreeSet<Ino>> = BTreeMap::new();
        for (first, row) in local::read_journal_txs(&r, self)? {
            if row.gen == 0 {
                continue;
            }
            let records = local::journal_records(&r, self, first, row.last)?;
            let needs = needs.entry(row.gen).or_default();
            if records.iter().any(|(_, rec)| rec.is_release_class()) {
                files.append(needs);
            }
            needs.extend(seed_inos_of(records.iter().map(|(_, rec)| rec), &pending));
        }
        for gen in self.released_whole_gens_tx(&r)? {
            files.extend(needs.remove(&gen).into_iter().flatten());
        }
        Ok(files)
    }

    /// Whether the ship plan keeps back the end, a release or a cut of a delegation
    /// now: a grant would wait for it ([`ends_delegation`]).
    pub fn delegation_end_held_back(&self) -> Result<bool, MetaError> {
        let r = self.db.read_tx();
        let Some(plan) = self.plan_of_held(&r)? else {
            return Ok(false);
        };
        let mut back = plan.held.iter().map(|(tx, ..)| tx).chain(&plan.deferred);
        Ok(back.any(ends_delegation))
    }

    /// The unrecoverable pending uploads currently recorded.
    pub fn unrecoverable_chunks(&self) -> Result<Vec<(ChunkHash, Ino)>, MetaError> {
        super::read_faults::check("lost chunks")?;
        let r = self.db.read_tx();
        Ok(read_poisoned(&r, self)?
            .into_iter()
            .flat_map(|(ino, hashes)| hashes.into_iter().map(move |h| (h, ino)))
            .collect())
    }

    /// Up to `max` journal rows to ship, from the head, whole transactions
    /// only (see `take_journal_whole_txs`) — skipping, when a chunk is
    /// unrecoverable, every held-back transaction (see the module doc).
    /// Refreshes [`Meta::held_summary`].
    ///
    /// With a gate installed (`store::ship_gate`), only rows whose chunks
    /// are proven to be in S3 now; the others are enrolled as pending
    /// uploads, and the plan is made again without them. Each turn enrols a
    /// chunk that was not pending, so the turns end.
    pub(crate) fn take_shippable(&self, max: usize) -> Result<Vec<(u64, LogRecord)>, MetaError> {
        let gate = self.ship_gate();
        loop {
            let mut batch = self.plan_shippable(max)?;
            let Some(gate) = &gate else {
                return Ok(batch);
            };
            let r = self.db.read_tx();
            if !self.gate_batch(&r, &**gate, &mut batch)? {
                return Ok(batch);
            }
        }
    }

    fn plan_shippable(&self, max: usize) -> Result<Vec<(u64, LogRecord)>, MetaError> {
        let r = self.db.read_tx();
        let poisoned = read_poisoned(&r, self)?;
        let pending = read_pending(&r, self)?;
        // ADR-59 part B (D1, D2): the plan also holds what a decided drop
        // names and what the log retired. Nothing of either (the common
        // case: two reads) leaves the fast path below as it was.
        let named = Named::read(&r, self)?;
        let r = if poisoned.is_empty() && pending.is_empty() {
            drop(r);
            let whole = self.take_journal_whole_txs(max)?;
            // With a drop decided or an identity retired the batch is
            // checked for a transaction either holds (one `journal_tx`
            // range read and a lookup per transaction of it); only then
            // does the plan run.
            let held = match &named {
                Some(named) => self.batch_names_a_drop(named, &whole)?,
                None => false,
            };
            if !held {
                if self.held_any.swap(false, Ordering::Relaxed) {
                    *self.held.lock().unwrap() = HeldSummary::default();
                }
                return Ok(whole);
            }
            self.db.read_tx()
        } else {
            r
        };
        self.held_work.fetch_add(1, Ordering::Relaxed);
        // ADR-58 C3: what is deferred for another node's pending upload
        // (its uploader may never return) is told apart from what waits for
        // this node's own upload, by the blame on the remote-pending rows.
        let remote = if pending.is_empty() {
            PoisonMap::new()
        } else {
            super::remote::remote_pending_all_tx(&r, self)?
        };
        let blame = (!remote.is_empty()).then_some(Blame {
            theirs: &remote,
            rid: None,
        });
        // ADR-58 C5 / FX-3: with a drop decided and unapplied, the plan also
        // tells which held rows its apply releases.
        let decided = decided_drop_idents(&r, self)?;
        let plan = plan(&r, self, &poisoned, &pending, blame, decided.as_ref())?;
        // Whether rows may be skipped (the session counts a read that
        // timed out meanwhile as `degraded_held`).
        self.held_any.store(
            !poisoned.is_empty() || !plan.held.is_empty() || !plan.deferred.is_empty(),
            Ordering::Relaxed,
        );
        let mut summary = summarize(&plan, &poisoned);
        summary.ends = waiting_ends(&r, self, &plan, &poisoned, &pending)?;
        summary.numbers_reused = numbers_reused(&r, self, &plan)?;
        let before = std::mem::replace(&mut *self.held.lock().unwrap(), summary.clone());
        for (first, change) in &summary.numbers_reused {
            if !before.numbers_reused.contains_key(first) {
                tracing::error!(
                    first,
                    rid = ?change.rid,
                    changes = ?change.changes,
                    "a change of this node never goes into the log: `repair drop-held` dropped \
                     its number, for another change or one that nobody can tell from it"
                );
            }
        }
        // ADR-59 part B (D2): what a `DropHeld` retired never ships. The plan
        // holds such a transaction ([`Named`]); this pins it.
        if cfg!(debug_assertions) && self.any_retired.load(Ordering::Relaxed) {
            for tx in &plan.ship {
                let row = super::local::get_journal_tx(&r, self, tx.first)?;
                let (rid, records) = (tx_rid(tx, row.as_ref()), records_of(tx));
                if let Some(epoch) = row.map(|r| r.epoch) {
                    debug_assert_eq!(
                        drop_says_tx(&r, self, epoch, (tx.first, tx.last), rid, &records)?,
                        DropSays::Nothing,
                        "the ship plan carries the transaction {epoch}/{}, which a DropHeld retired",
                        tx.first
                    );
                }
            }
        }
        let mut batch = Vec::new();
        for tx in plan.ship {
            if !batch.is_empty() && batch.len() >= max {
                break;
            }
            batch.extend(tx.rows);
        }
        Ok(batch)
    }

    /// Whether a transaction of `batch` (whole transactions from the head of
    /// the journal) is named by a decided drop or has a retired identity.
    fn batch_names_a_drop(
        &self,
        named: &Named,
        batch: &[(u64, LogRecord)],
    ) -> Result<bool, MetaError> {
        if !named.named.is_empty() {
            return Ok(true);
        }
        let (Some(&(from, _)), Some(&(to, _))) = (batch.first(), batch.last()) else {
            return Ok(false);
        };
        let r = self.db.read_tx();
        for guard in r.range(&self.journal_tx, local::tx_key(from)..=local::tx_key(to)) {
            let (k, v) = guard.into_inner()?;
            let first = local::decode_tx_key(&k)?;
            let head: local::JournalTxHead = postcard::from_bytes(&v)?;
            let Ok(at) = batch.binary_search_by_key(&first, |(seq, _)| *seq) else {
                continue;
            };
            let ident = super::member::tail_identity(std::slice::from_ref(&batch[at].1))
                .unwrap_or((head.epoch, first));
            let rows = batch[at..].iter().take_while(|(seq, _)| *seq <= head.last);
            let records: Vec<_> = rows.map(|(_, record)| record.clone()).collect();
            if (named.holds(&r, self, ident, head.last, None, &records)?).is_some() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The journal rows making up `records`, a segment this node shipped
    /// but never acked (found again by a tail, typically after a restart):
    /// before plan 30 §M4 always the journal's head; with held-back
    /// transactions skipped, a subsequence of whole transactions, in
    /// order. `None` if `records` is not one.
    pub fn match_own_segment(&self, records: &[&LogRecord]) -> Result<Option<Vec<u64>>, MetaError> {
        let r = self.db.read_tx();
        let mut seqs = Vec::new();
        let mut at = 0;
        for tx in transactions(&r, self)? {
            if at == records.len() {
                break;
            }
            let n = tx.rows.len();
            if at + n <= records.len()
                && tx
                    .rows
                    .iter()
                    .zip(&records[at..at + n])
                    .all(|((_, mine), theirs)| mine == *theirs)
            {
                seqs.extend(tx.rows.iter().map(|(seq, _)| *seq));
                at += n;
            }
        }
        if at != records.len() {
            return Ok(None);
        }
        // No ship of this process vouches for the moment they landed.
        self.recheck_records(records.iter().copied())?;
        Ok(Some(seqs))
    }

    /// What the last ship round held back (empty when nothing is
    /// poisoned). In memory, refreshed by every ship plan.
    /// ADR-59's negative control: classify a directory's merged attributes
    /// as exclusive again, and roll back every transaction that depends on
    /// a seed (`parent_taint_conservative`). Only the
    /// simulation and the tests that pin the replay queue's machinery use it.
    pub fn set_parent_taint_conservative(&self, on: bool) {
        self.parent_taint_conservative.store(on, Ordering::Relaxed);
    }

    /// ADR-59: shipped rows the publisher's view could not place (expected
    /// 0: the planner never lets one past an outstanding row it conflicts
    /// with).
    pub fn publish_unplaced(&self) -> u64 {
        self.publish_unplaced.load(Ordering::Relaxed)
    }

    pub fn held_summary(&self) -> HeldSummary {
        HeldSummary {
            acked_lost_total: self.acked_lost.load(Ordering::Relaxed),
            ..self.held.lock().unwrap().clone()
        }
    }

    /// ADR-58 C3: whether the last ship plan *holds* `rid`'s transaction
    /// (its row is a poisoned seed or depends on one: the chunk exists
    /// nowhere), or defers it behind another node's pending upload (the
    /// uploader may never return). A row that waits for this node's own
    /// upload ships by itself and is not behind a lost chunk. The sim's
    /// oracle checks the claim against its chunk ledger. As fresh as the
    /// last ship round.
    pub fn rid_behind_lost_chunk(&self, rid: crate::rid::Rid) -> bool {
        self.held.lock().unwrap().rids.contains(&rid)
    }

    /// For a row [`Self::rid_behind_lost_chunk`] reports because it is
    /// deferred: the nodes still to upload what it waits for (empty: not
    /// known here). `None` for a held row, whose chunk exists nowhere, and
    /// for a rid not reported.
    pub fn rid_pending_uploaders(&self, rid: crate::rid::Rid) -> Option<BTreeSet<u64>> {
        self.held.lock().unwrap().uploaders.get(&rid).cloned()
    }

    /// ADR-58 C5 / FX-3: whether the apply of a drop decided and not yet
    /// applied ends `rid`'s hold: the drop names its transaction, or the row
    /// is held only through transactions it names (every decided plan counts,
    /// its record shipped or not). Never true for a row
    /// [`Self::rid_behind_lost_chunk`] does not report. As fresh as the last
    /// ship round (a drop cancelled through [`Self::drop_held_cancel`] takes
    /// it back at once, unless a ship round that read the plans before the
    /// cancel stores its summary after it: then at the next round; a stream drop cancelled by `cancel_stream_drop_tx`,
    /// in the caller's transaction, does at the next round). A row whose
    /// second walk is deferred, an unidentified one and a retired identity
    /// are not released: the word stays on the safe side.
    pub fn rid_released_by_decided_drop(&self, rid: crate::rid::Rid) -> bool {
        self.held.lock().unwrap().drop_released.contains(&rid)
    }

    /// `constellation repair drop-held <ino>` (see the module doc's
    /// "Dropping"). `now_unix` stamps the conflict copies' names.
    pub fn drop_held(&self, ino: Ino, now_unix: i64) -> Result<DroppedHeld, MetaError> {
        self.drop_held_at_once(ino, now_unix, false)
    }

    /// The offline forms (`drop_held`, `drop_held_remote`) have no log to
    /// wait for (ADR-59 part B, D4): they decide and apply in one go.
    fn drop_held_at_once(
        &self,
        ino: Ino,
        now_unix: i64,
        remote: bool,
    ) -> Result<DroppedHeld, MetaError> {
        let none = |_: crate::rid::Rid| false;
        let no_ops = |_: &ChunkHash| Vec::new();
        let sessions = LiveSessions::default();
        self.drop_held_knowing(ino, now_unix, remote, None, &none, &no_ops, &sessions, true)?;
        self.drop_held_apply(ino, now_unix, &none, &no_ops, &sessions, true)
    }

    /// `constellation repair drop-held <ino> --remote`: the same for a
    /// transaction *deferred* on chunks another node forwarded as pending
    /// (`store::remote`) whose owner is gone for good — a continuation
    /// epoch member that died with the only copy of its epoch write's
    /// chunk (nothing reaches S3 in an epoch). The operator declares
    /// those chunks unrecoverable here; from then on it is the held case:
    /// the inode's manifests naming them become refused replays whose
    /// conflict copies carry the missing chunks as holes, their
    /// dependents are rolled back and replayed by rid, and the pending
    /// rows go. Nothing is dropped silently: the requester's op is a
    /// refusal or a conflict copy, never lost.
    pub fn drop_held_remote(&self, ino: Ino, now_unix: i64) -> Result<DroppedHeld, MetaError> {
        self.drop_held_at_once(ino, now_unix, true)
    }

    /// `drop_held` / `drop_held_remote` with what only the core knows
    /// (plan 46 M0.2 review): `unanswered(rid)` says that the answer of
    /// another node's op, journaled `RootGroup`/`DelegateNodeGroup`, is certainly
    /// not given — it still waits in the core for its group — so the row
    /// may become a placeholder like an `Archive` one. The offline forms
    /// above know nothing: such a row keeps its op, the only copy that can
    /// execute if the answer left.
    ///
    /// ADR-59 part B (D1): this is the *decision*. It journals one
    /// `LogRecord::DropHeld` naming what the drop rolls back and persists the
    /// [`DropPlan`]; it changes no other state. [`Meta::drop_held_apply`] is
    /// the effect, run when the log carries the record (D4). `live_ops` and
    /// `sessions` are read by the apply. `seen`: what the operator was shown;
    /// if a drop loses something else by now, nothing is decided.
    #[allow(clippy::too_many_arguments)]
    pub fn drop_held_knowing(
        &self,
        ino: Ino,
        now_unix: i64,
        remote: bool,
        seen: Option<&DropPreview>,
        unanswered: &dyn Fn(crate::rid::Rid) -> bool,
        live_ops: &dyn Fn(&ChunkHash) -> Vec<crate::rid::Rid>,
        sessions: &LiveSessions,
        sequencer: bool,
    ) -> Result<DroppedHeld, MetaError> {
        // A drop is a decision of the log (ADR-59 part B, D1), journaled by
        // the node whose rows reach the log by right: the sequencer in force
        // for root rows, here; the holder of a stream for that stream's rows
        // ([`Self::drop_held_in_stream`]). Any other node decides nothing and
        // changes nothing.
        if !sequencer {
            return Err(MetaError::Invalid(format!(
                "this node is not the sequencer in force: nothing was dropped; run `repair \
                 drop-held {ino}` on the holder (or `--remote` there) once the takeover is through"
            )));
        }
        self.drop_held_decide(
            ino,
            now_unix,
            remote,
            seen,
            unanswered,
            live_ops,
            sessions,
            Decider::Sequencer,
        )
    }

    /// ADR-59 part B (D1, widened for `far-placement+lost-chunk` 326): the
    /// drop decided by the holder of a delegation stream (`holds(gen)`: this
    /// node holds the live grant of `gen`, a deposed root's own sticky stream
    /// included) for held rows that are all rows of that stream. The
    /// `DropHeld` record is the stream's row at the lowest rolled-back index
    /// (the seed's), with `fills` for the stream's other rolled-back
    /// positions; it reaches the log as the stream's rows do (the root
    /// appends it) and is fenced as they are (a generation that ends without
    /// it cancels the drop). Its identities are the stream positions
    /// `(deleg_epoch(gen), idx)`, the keys the stream's copies are kept by.
    /// `remote` is `--remote`'s, as for the sequencer: a delegate's stream row
    /// deferred on another node's pending chunks whose owner is gone for good
    /// is that stream holder's to drop (`far-root-writes+lost-chunk` seed
    /// 1051: only the root could run the remote form, the delegate's row
    /// waited for the chunk forever).
    #[allow(clippy::too_many_arguments)]
    pub fn drop_held_in_stream(
        &self,
        ino: Ino,
        now_unix: i64,
        remote: bool,
        seen: Option<&DropPreview>,
        unanswered: &dyn Fn(crate::rid::Rid) -> bool,
        live_ops: &dyn Fn(&ChunkHash) -> Vec<crate::rid::Rid>,
        sessions: &LiveSessions,
        holds: &dyn Fn(u64) -> bool,
    ) -> Result<DroppedHeld, MetaError> {
        self.drop_held_decide(
            ino,
            now_unix,
            remote,
            seen,
            unanswered,
            live_ops,
            sessions,
            Decider::Stream(holds),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn drop_held_decide(
        &self,
        ino: Ino,
        now_unix: i64,
        remote: bool,
        seen: Option<&DropPreview>,
        unanswered: &dyn Fn(crate::rid::Rid) -> bool,
        live_ops: &dyn Fn(&ChunkHash) -> Vec<crate::rid::Rid>,
        sessions: &LiveSessions,
        decider: Decider<'_>,
    ) -> Result<DroppedHeld, MetaError> {
        // The `DropHeld` record is answered by the log alone — nobody is
        // told of it — so it is an `Archive` row, the class the core's check
        // wants set. (A caller that holds a configuration sets its own: the
        // core's drop is the archive's rule at the tenure's version.)
        let _class = super::journal::PendingClass::current()
            .is_none()
            .then(|| super::journal::PendingClass::set(super::local::RowCommit::ARCHIVE));
        let mut tx = self.db.write_tx();
        if tx.get(&self.local, drop_plan_key(ino))?.is_some() {
            return Err(MetaError::Invalid(format!(
                "a drop of inode {ino} is decided and waits for the log to carry it"
            )));
        }
        if remote {
            // The inode's remote-pending chunks are unrecoverable from
            // here on: marked in the same transaction, so the plan below
            // sees them as poisoned seeds.
            let hashes = super::remote::remote_pending_for_ino_tx(&tx, self, ino)?;
            if hashes.is_empty() {
                return Err(MetaError::Invalid(format!(
                    "nothing is deferred for inode {ino} on another node's chunks: no pending \
                     upload of it is marked remote (see `status`'s `held.remote`)"
                )));
            }
            let mut fresh = 0i64;
            for hash in &hashes {
                let key = poison_key(hash, ino);
                if tx.get(&self.local, &key)?.is_none() {
                    tx.insert(&self.local, key, Vec::new());
                    fresh += 1;
                }
            }
            counter_add_tx(&mut tx, &self.local, KV_POISONED_COUNT, fresh)?;
        }
        let poisoned = read_poisoned(&tx, self)?;
        let Some(missing) = poisoned.get(&ino).cloned() else {
            return Err(MetaError::Invalid(format!(
                "nothing is held for inode {ino}: no unrecoverable pending chunk is recorded \
                 for it (a transaction deferred on another node's pending chunks needs \
                 `--remote`)"
            )));
        };
        let strand_all = self.parent_taint_conservative.load(Ordering::Relaxed);
        let walked = walk_drop(
            &tx,
            self,
            ino,
            &missing,
            &poisoned,
            DropMode::Decide { strand_all },
        )?;
        // D1: a deferred row that is a live stream's row the root appended is
        // that stream holder's to drop (`--remote` included), not the root's:
        // otherwise both could decide one inode's drop, each with a record of
        // its own. The root decides it once the generation has ended.
        if remote && matches!(decider, Decider::Sequencer) {
            let table = crate::delegation::read_table_tx(&tx, self)?;
            if let Some(row) = walked
                .rows
                .iter()
                .find(|row| row.appended && table.has_gen(row.gen))
            {
                return Err(MetaError::Invalid(format!(
                    "inode {ino}'s deferred rows are rows of the live delegation stream {}, \
                     which this node appended: nothing was dropped; run `repair drop-held \
                     {ino} --remote` on that stream's holder",
                    crate::delegation::GenLabel::of(row.gen)
                )));
            }
        }
        // Another write may have come since the look, whose writer nobody asked.
        if let Some(seen) = seen {
            if self.what_a_drop_loses(&tx, ino, remote, &missing, &walked)? != *seen {
                return Err(MetaError::Invalid(format!(
                    "what a drop of inode {ino} loses has changed since it was looked at: \
                     nothing was dropped; run it again"
                )));
            }
        }
        // The stream holder's drop: every row walked is a row of one stream
        // it holds (not an append of another node's row); the record takes the
        // lowest rolled-back index.
        let stream = match decider {
            Decider::Sequencer => None,
            Decider::Stream(holds) => Some(stream_of_drop(ino, &walked, holds)?),
        };
        let (idents, fills) = match stream {
            None => (walked.idents.clone(), walked.fills.clone()),
            Some((gen, at)) => (
                walked
                    .rows
                    .iter()
                    .filter(|row| row.in_s)
                    .map(|row| {
                        (
                            (super::backup::deleg_epoch(gen), row.idx),
                            row.rid.or(row.completed),
                        )
                    })
                    .collect(),
                walked
                    .fills
                    .iter()
                    .copied()
                    .filter(|fill| *fill != (gen, at))
                    .collect(),
            ),
        };
        let mut plan = DropPlan {
            jseq: 0,
            epoch: 0,
            remote,
            strand_all,
            missing: missing.iter().copied().collect(),
            idents: idents.iter().map(|(ident, _)| *ident).collect(),
            rids: named_rids(&idents, &walked),
            fills: fills.clone(),
            seeds: walked.seeds.iter().map(|(_, seq, _)| *seq).collect(),
            queued: Vec::new(),
            s_deps: walked.dependents.iter().map(|(seq, _, _)| *seq).collect(),
            redone: walked.redone.iter().map(|(seq, _)| *seq).collect(),
            redone_rids: walked.redone.iter().filter_map(|(_, rid)| *rid).collect(),
            follow_ups: 0,
            at_unix: now_unix,
            shipped: false,
            acked_lost: Vec::new(),
            stream,
            named_firsts: match stream {
                Some(_) => walked
                    .rows
                    .iter()
                    .filter(|row| row.in_s)
                    .map(|row| row.first)
                    .collect(),
                None => Vec::new(),
            },
        };
        for (t, _, _) in &walked.seeds {
            // The journal row's own rid and class: what the writer was told.
            let Some(row) = super::local::get_journal_tx(&tx, self, t.first)? else {
                continue;
            };
            if let Some(rid) = row.rid {
                // A row this node re-appended carries the re-append's gated
                // class, not the rule its answer was given under: no class,
                // so listed.
                if row.appended || !(row.class.gated() && unanswered(rid)) {
                    plan.acked_lost
                        .push((rid, format!("wrote chunk(s) of inode {ino} that are gone")));
                }
            }
        }
        // The replays of this inode's manifest an earlier deposition queued
        // here (the root's own: `gen` 0) are refused by this drop too, so the
        // record names them (D1), by rid (`DropHeld::queued`: the row left
        // this journal; nothing retires). O(queue): an operator's path.
        // (Not a stream holder's: queued replays are root rows.)
        if stream.is_none() {
            plan.queued = queued_namers(&tx, self, ino, &missing)?;
        }
        for hash in &missing {
            super::misc::set_given_up_tx(&mut tx, self, hash, ino, true)?;
        }
        if walked.seeds.is_empty() && plan.queued.is_empty() {
            // Nothing to carry in the log: a run after an earlier drop kept a
            // lost chunk's rows because an op or a write session still named
            // it (no transaction is left to roll back, no queued replay to
            // refuse; the marks and pending rows of the chunks no longer named
            // go now).
            self.put_drop_plan_tx(&mut tx, ino, &plan)?;
            tx.commit()?;
            self.after_drop_plan_commit();
            return self.drop_held_apply(ino, now_unix, unanswered, live_ops, sessions, true);
        }
        // A stream holder's record is its stream's row at the seed's index,
        // of the stream's configuration (`stream_drop_class`).
        let _own = stream.map(|(gen, at)| {
            journal::PendingDelegate::set_own_at(gen, at, crate::session::Position::ZERO)
        });
        let _class = stream.map(|_| stream_drop_class());
        let local = self.begin_local(&tx)?;
        let jseq = journal::append_tx(
            &mut tx,
            &self.journal_ks,
            &self.local,
            &self.completed,
            &LogRecord::DropHeld {
                ino,
                chunks: missing.iter().copied().collect(),
                rolled_back: idents,
                fills,
                queued: plan.queued.iter().map(|(_, rid)| *rid).collect(),
            },
        )?;
        if stream.is_none() {
            self.append_drop_spans_tx(&mut tx, walked.spans.clone())?;
        }
        tx.insert(&self.local, drop_unshipped_key(jseq), Vec::new());
        self.finish_local(&mut tx, local)?;
        plan.jseq = jseq;
        plan.epoch = super::local::get_journal_tx_head(&tx, self, jseq)?.map_or(0, |h| h.epoch);
        self.put_drop_plan_tx(&mut tx, ino, &plan)?;
        self.commit_decided_drop(tx)?;
        tracing::warn!(
            ino,
            jseq,
            dropped = walked.seeds.len(),
            requeued = walked.dependents.len(),
            redone = walked.redone.len(),
            fills = ?plan.fills,
            stream = ?plan.stream,
            "drop-held decided: a DropHeld record is journaled; the drop takes effect when the \
             log carries it"
        );
        Ok(DroppedHeld {
            ino,
            dropped: walked.seeds.len(),
            requeued: walked.dependents.len(),
            redone: walked.redone.len(),
            redone_rids: plan.redone_rids.clone(),
            strand_all,
            missing,
            unidentified: walked.unidentified,
            pending: Some(jseq),
            pending_epoch: plan.epoch,
            ..DroppedHeld::default()
        })
    }

    /// Journals how far the transactions reach that the `DropHeld` before it names.
    fn append_drop_spans_tx(
        &self,
        tx: &mut fjall::SingleWriterWriteTx,
        spans: Vec<((u64, u64), u64)>,
    ) -> Result<(), MetaError> {
        if !spans.is_empty() {
            let record = LogRecord::DropHeldSpans { spans };
            let (journal, local) = (&self.journal_ks, &self.local);
            journal::append_tx(tx, journal, local, &self.completed, &record)?;
        }
        Ok(())
    }

    /// Commits a transaction that journaled a `DropHeld`, and syncs the store with it.
    /// The store lets nobody read the change before that, so no way out (stream, backup,
    /// segment, an answer) has a drop that is not on this node's disk, and none has it if
    /// the sync fails. Whoever hears of a drop retires the numbers it names for good:
    /// after a power loss this node would give them to other changes (ADR-138).
    fn commit_decided_drop(&self, tx: fjall::SingleWriterWriteTx) -> Result<(), MetaError> {
        tx.durability(Some(fjall::PersistMode::SyncAll)).commit()?;
        self.after_drop_plan_commit();
        Ok(())
    }

    /// What a drop of `ino` would make now. Changes nothing.
    pub fn drop_held_preview(&self, ino: Ino, remote: bool) -> Result<DropPreview, MetaError> {
        // Never committed. (The walk reads through a write transaction.)
        let tx = self.db.write_tx();
        let (poisoned, walked) = self.walk_to_look(&tx, ino, remote)?;
        self.what_a_drop_loses(&tx, ino, remote, &poisoned[&ino], &walked)
    }

    /// The walk of a drop of `ino` that is not decided, and the lost chunks of each inode.
    fn walk_to_look(
        &self,
        tx: &fjall::SingleWriterWriteTx,
        ino: Ino,
        remote: bool,
    ) -> Result<(PoisonMap, Walked), MetaError> {
        let mut poisoned = read_poisoned(tx, self)?;
        if remote {
            let deferred = super::remote::remote_pending_for_ino_tx(tx, self, ino)?;
            poisoned.entry(ino).or_default().extend(deferred);
        }
        let missing = poisoned.get(&ino).cloned().unwrap_or_default();
        if missing.is_empty() {
            return Err(MetaError::Invalid(format!(
                "nothing is held for inode {ino} behind a lost chunk"
            )));
        }
        let strand_all = self.parent_taint_conservative.load(Ordering::Relaxed);
        let mode = DropMode::Decide { strand_all };
        let walked = walk_drop(tx, self, ino, &missing, &poisoned, mode)?;
        Ok((poisoned, walked))
    }

    fn what_a_drop_loses(
        &self,
        r: &impl Readable,
        ino: Ino,
        remote: bool,
        missing: &BTreeSet<ChunkHash>,
        walked: &Walked,
    ) -> Result<DropPreview, MetaError> {
        let mut copies = Vec::new();
        for (t, _, _) in &walked.seeds {
            let row = walked.rows.iter().find(|row| row.first == t.first);
            let rid = row.and_then(|row| row.rid.or(row.completed));
            if let Some((manifest, _)) = content_of(t, ino) {
                copies.push((spec::rid_to_run_again(rid, &[], t.first)?, manifest));
            }
        }
        let named = queued_namers(r, self, ino, missing)?;
        for queued in spec::read_pending_replays(r, self)? {
            if !named.contains(&(queued.queue_seq, queued.rid)) {
                continue;
            }
            if let MutateOp::SetManifest { manifest, .. } | MutateOp::Publish { manifest, .. } =
                queued.op
            {
                copies.push((queued.rid, manifest));
            }
        }
        let mut writers: BTreeSet<u64> = copies.iter().map(|(rid, _)| rid.node).collect();
        if remote {
            let uploaders = super::remote::remote_uploaders_tx(r, self)?;
            writers.extend(uploaders.get(&ino).into_iter().flatten());
        }
        Ok(DropPreview {
            lost: missing.clone(),
            copies,
            writers,
        })
    }

    /// Every change in the journal and the replay queue that a drop of `ino` takes out or
    /// applies again, for a person to read before the drop.
    pub fn changes_a_drop_takes(&self, ino: Ino, remote: bool) -> Result<Vec<TakenOut>, MetaError> {
        // Never committed. (The walk reads through a write transaction.)
        let tx = self.db.write_tx();
        let (poisoned, walked) = self.walk_to_look(&tx, ino, remote)?;
        let mut out = Vec::new();
        for row in &walked.rows {
            let is_seed = walked
                .seeds
                .iter()
                .any(|(seed, _, _)| seed.first == row.first);
            let records: Vec<_> =
                transactions_between(&tx, self, row.first.saturating_sub(1), row.first)?
                    .iter()
                    .flat_map(records_of)
                    .collect();
            out.push(TakenOut {
                rid: row.rid.or(row.completed),
                changes: self.changes_of(&records),
                end: match row.in_s {
                    true if is_seed => DropEnd::GivenUp,
                    true => DropEnd::TriedAgain,
                    false => DropEnd::Stays,
                },
            });
        }
        let missing = poisoned.get(&ino).cloned().unwrap_or_default();
        for (_, rid) in queued_namers(&tx, self, ino, &missing)? {
            out.push(TakenOut {
                rid: Some(rid),
                changes: vec![format!("write {} (waits to run again)", self.path_of(ino)?)],
                end: DropEnd::GivenUp,
            });
        }
        Ok(out)
    }

    /// Tests only: decide and apply at once (no log to wait for).
    #[cfg(any(test, feature = "test-util"))]
    #[allow(clippy::too_many_arguments)]
    pub fn drop_held_knowing_now(
        &self,
        ino: Ino,
        now_unix: i64,
        remote: bool,
        unanswered: &dyn Fn(crate::rid::Rid) -> bool,
        live_ops: &dyn Fn(&ChunkHash) -> Vec<crate::rid::Rid>,
        sessions: &LiveSessions,
        sequencer: bool,
    ) -> Result<DroppedHeld, MetaError> {
        let decided = self.drop_held_knowing(
            ino, now_unix, remote, None, unanswered, live_ops, sessions, sequencer,
        )?;
        if decided.pending.is_none() {
            return Ok(decided);
        }
        self.drop_held_apply(ino, now_unix, unanswered, live_ops, sessions, sequencer)
    }

    /// The drops decided and not yet applied: `(inode, journal seq of the
    /// `DropHeld` record, epoch of the tenure that journaled it)`.
    pub fn drop_plans(&self) -> Result<Vec<(Ino, u64, u64, bool)>, MetaError> {
        let r = self.db.read_tx();
        let mut out = Vec::new();
        for guard in r.prefix(&self.local, DROP_PLAN_PREFIX) {
            let (k, v) = guard.into_inner()?;
            let ino = Ino::from_be_bytes(k[DROP_PLAN_PREFIX.len()..].try_into().map_err(|_| {
                MetaError::Invalid("a drop plan key is not an inode number".to_string())
            })?);
            let plan: DropPlan = postcard::from_bytes(&v)?;
            out.push((ino, plan.jseq, plan.epoch, plan.shipped));
        }
        Ok(out)
    }

    /// Tests: a stream holder's drop of `ino` decided at index `at` of `gen`
    /// (the plan alone, no record), for the core's gates.
    #[cfg(any(test, feature = "test-util"))]
    pub fn put_stream_drop_plan_for_tests(&self, ino: Ino, gen: u64, at: u64) {
        let plan = DropPlan {
            stream: Some((gen, at)),
            ..DropPlan::default()
        };
        let mut tx = self.db.write_tx();
        self.put_drop_plan_tx(&mut tx, ino, &plan).unwrap();
        tx.commit().unwrap();
        self.after_drop_plan_commit();
    }

    /// Tests: [`Self::put_stream_drop_plan_for_tests`], the plan naming `rids`
    /// (rows it rolls back), for the release rule's gates.
    #[cfg(any(test, feature = "test-util"))]
    pub fn put_stream_drop_plan_naming_for_tests(
        &self,
        ino: Ino,
        gen: u64,
        at: u64,
        rids: &[crate::rid::Rid],
    ) {
        let plan = DropPlan {
            stream: Some((gen, at)),
            rids: rids.to_vec(),
            ..DropPlan::default()
        };
        let mut tx = self.db.write_tx();
        self.put_drop_plan_tx(&mut tx, ino, &plan).unwrap();
        tx.commit().unwrap();
        self.after_drop_plan_commit();
    }

    /// Tests: the decided plan of `ino`'s rolled-back rids, and the
    /// `spec_seq`s of the rows it redoes in place.
    #[cfg(any(test, feature = "test-util"))]
    pub fn drop_plan_rids_for_tests(&self, ino: Ino) -> (Vec<crate::rid::Rid>, Vec<u64>) {
        self.db
            .read_tx()
            .get(&self.local, drop_plan_key(ino))
            .unwrap()
            .map(|raw| postcard::from_bytes::<DropPlan>(&raw).unwrap())
            .map(|plan| (plan.rids, plan.redone))
            .unwrap_or_default()
    }

    /// Tests: the follow-up decision of `ino`'s drop, as an apply that found
    /// the redone rows `skipped` not applying as they ran takes it.
    #[cfg(any(test, feature = "test-util"))]
    pub fn drop_held_follow_up_for_tests(
        &self,
        ino: Ino,
        skipped: &[u64],
    ) -> Result<DroppedHeld, MetaError> {
        self.drop_held_follow_up(ino, skipped)
    }

    /// ADR-59 part B: whether this node decided a drop as the holder of
    /// stream `gen` that is not applied yet (it holds the stream's release).
    /// Plans that cannot be read count as pending: the release waits.
    pub fn stream_drop_pending(&self, gen: u64) -> bool {
        let drops = super::read_faults::check("stream drops")
            .and_then(|()| stream_drops_tx(&self.db.read_tx(), self));
        self.held_read(|| FaultRow::DropPlans, drops)
            .map_or(true, |drops| drops.iter().any(|(g, _, _)| *g == gen))
    }

    /// ADR-59 part B: whether a drop of `ino` is decided and not yet applied,
    /// and if it is a stream holder's, the stream position of its record.
    pub fn drop_plan_of(&self, ino: Ino) -> Result<Option<Option<(u64, u64)>>, MetaError> {
        Ok(self.drop_plan(ino)?.map(|plan| plan.stream))
    }

    fn drop_plan(&self, ino: Ino) -> Result<Option<DropPlan>, MetaError> {
        super::read_faults::check("drop plan")?;
        let r = self.db.read_tx();
        match r.get(&self.local, drop_plan_key(ino))? {
            Some(raw) => Ok(Some(postcard::from_bytes(&raw)?)),
            None => Ok(None),
        }
    }

    /// ADR-59 part B (D2, D4): a segment of this node's own that carries a
    /// `DropHeld` (alone or with companion rows) and matches no journal row (a
    /// deposition stranded the rows after the segment's PUT: the shipper's ack
    /// never found them) is the record in the log all the same. What the ack
    /// of its row would have done is done from the record: its identities are
    /// retired and this node's own copies of them holed, and the decided plan
    /// whose record's journal seq is among the segment's `rows` (if the drop is
    /// still waiting for it) is marked shipped. Whether `records` carried a
    /// `DropHeld`. `epoch`: the segment's.
    pub fn own_drop_segment(
        &self,
        epoch: u64,
        records: &[LogRecord],
        rows: &[u64],
    ) -> Result<bool, MetaError> {
        let mut found = false;
        let mut all_fills: Vec<(u64, u64)> = Vec::new();
        let mut tx = self.db.write_tx();
        for rec in records {
            let LogRecord::DropHeld { ino, fills, .. } = rec else {
                continue;
            };
            found = true;
            self.note_drop_fills_tx(&mut tx, fills)?;
            all_fills.extend(fills.iter().copied());
            if let Some(raw) = tx.get(&self.local, drop_plan_key(*ino))? {
                let mut plan: DropPlan = postcard::from_bytes(&raw)?;
                if !plan.shipped && rows.contains(&plan.jseq) {
                    // (Its own row is in the log: it covers the copy of the
                    // record that the deposition kept.)
                    self.member_cover_own_rows_tx(&mut tx, plan.epoch, &[plan.jseq])?;
                    plan.shipped = true;
                    self.put_drop_plan_tx(&mut tx, *ino, &plan)?;
                    tx.remove(&self.local, drop_unshipped_key(plan.jseq));
                }
            }
        }
        if found {
            let drops = super::dropped::drops_of(epoch, rows, records)?;
            super::dropped::apply_drops_tx(&mut tx, self, &drops)?;
            tx.commit()?;
            self.after_drop_plan_commit();
            self.note_drop_fills(&all_fills);
        }
        Ok(found)
    }

    /// ADR-59 part B (D2): the rows `seqs` are in the log (before they go): a
    /// `DropHeld` among them retires what it names, as it does on every
    /// replica that applies the segment, whoever decided the drop: this node
    /// applies no segment of its own. A ship while no such row is in the
    /// journal (nearly every one) pays one seek.
    pub(crate) fn note_shipped_drops_tx(
        &self,
        tx: &mut fjall::SingleWriterWriteTx,
        seqs: &[u64],
    ) -> Result<(), MetaError> {
        let mut marked = Vec::new();
        for guard in tx.prefix(&self.local, journal::DROP_ROW) {
            let k = guard.key()?;
            let seq = <[u8; 8]>::try_from(&k[journal::DROP_ROW.len()..])
                .map_err(|_| MetaError::Invalid("drop row key".into()))?;
            marked.push(u64::from_be_bytes(seq));
        }
        for seq in marked.into_iter().filter(|seq| seqs.contains(seq)) {
            tx.remove(&self.local, journal::drop_row_key(seq));
            tx.remove(&self.local, drop_unshipped_key(seq));
            let Some(v) = tx.get(&self.journal_ks, journal::seq_key(seq))? else {
                continue;
            };
            let record = LogRecord::from_postcard(&v)?;
            let LogRecord::DropHeld { ino, fills, .. } = &record else {
                return Err(MetaError::Invalid(format!(
                    "journal row {seq} is marked as a drop and is none"
                )));
            };
            let ino = *ino;
            self.note_drop_shipped_tx(tx, ino, seq)?;
            // (A stream's holder may have dropped a write that this root sent it.)
            let (epoch, rows, records) = self.drop_transaction_tx(&*tx, seq)?;
            let drops = super::dropped::drops_of(epoch, &rows, &records)?;
            // (The stream positions the record fills are in the log from here
            // on. The session already holds them: the rows were executed or
            // appended here.)
            self.note_drop_fills_tx(tx, fills)?;
            super::dropped::apply_drops_tx(tx, self, &drops)?;
        }
        Ok(())
    }

    fn tenure_of_a_drop_without_its_row(&self, seq: u64) -> u64 {
        let epoch = self.holder_epoch();
        tracing::error!(
            seq,
            epoch,
            "a decided drop is acknowledged without its transaction's row: its epoch is a guess, \
             and a change that is run again could count as dropped. Report this"
        );
        epoch
    }

    /// The drop at journal seq `seq` as a segment carries it: the epoch, and the records
    /// that belong to it with their numbers, the `TailOf` before it and the spans after it.
    fn drop_transaction_tx(
        &self,
        r: &impl Readable,
        seq: u64,
    ) -> Result<(u64, Vec<u64>, Vec<LogRecord>), MetaError> {
        let mut rows = local::journal_records(r, self, seq.saturating_sub(1), seq + 1)?;
        rows.retain(|(at, record)| match record {
            LogRecord::TailOf { .. } => *at < seq,
            LogRecord::DropHeldSpans { .. } => *at > seq,
            _ => *at == seq,
        });
        let (rows, records): (Vec<u64>, _) = rows.into_iter().unzip();
        // (Without the transaction's row only in tests, whose acknowledgement by position has
        // taken it out already: it is of this tenure.)
        let head = local::get_journal_tx_head(r, self, *rows.first().unwrap_or(&seq))?;
        let epoch = head.map_or_else(|| self.tenure_of_a_drop_without_its_row(seq), |h| h.epoch);
        Ok((epoch, rows, records))
    }

    /// ADR-59 part B (drop contiguity): a `DropHeld` whose `fills` the log
    /// carries is the stream's row at each of them: the persisted log index
    /// of each generation counts it at its place in the stream's order
    /// ([`local::note_stream_fill_tx`]), in the caller's transaction (the
    /// session follows with [`Self::note_drop_fills`] once it commits).
    pub(crate) fn note_drop_fills_tx(
        &self,
        tx: &mut fjall::SingleWriterWriteTx,
        fills: &[(u64, u64)],
    ) -> Result<(), MetaError> {
        for (gen, idx) in fills {
            local::note_stream_fill_tx(tx, self, *gen, *idx)?;
        }
        Ok(())
    }

    /// `(gen, log index)` of each generation `fills` names, in the caller's
    /// transaction.
    #[cfg(debug_assertions)]
    fn stream_counts_tx(
        &self,
        tx: &impl Readable,
        fills: &[(u64, u64)],
    ) -> Result<Vec<(u64, u64)>, MetaError> {
        let gens: BTreeSet<u64> = fills.iter().map(|(gen, _)| *gen).collect();
        let mut out = Vec::with_capacity(gens.len());
        for gen in gens {
            let log_idx = super::kv_get_tx(tx, &self.local, &local::deleg_log_idx_key(gen))?
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0);
            out.push((gen, log_idx));
        }
        Ok(out)
    }

    /// The session half of [`Self::note_drop_fills_tx`].
    pub(crate) fn note_drop_fills(&self, fills: &[(u64, u64)]) {
        for (gen, idx) in fills {
            self.session.note_stream_fill(*gen, *idx);
        }
    }

    /// Write `plan` as the drop plan of `ino` in `tx`, telling the readers of
    /// [`Self::drop_plan_names_rid`] first that a plan may exist.
    fn put_drop_plan_tx(
        &self,
        tx: &mut fjall::SingleWriterWriteTx,
        ino: Ino,
        plan: &DropPlan,
    ) -> Result<(), MetaError> {
        // A new generation, `maybe` set: a reader's scan that began before
        // this write cannot clear it. The commit owes a second bump
        // (`after_drop_plan_commit`), for a reader that loaded the state
        // after this one and scanned before the commit.
        self.bump_drop_plans_state();
        self.drop_plan_written.store(true, Ordering::Release);
        tx.insert(
            &self.local,
            drop_plan_key(ino),
            postcard::to_allocvec(plan)?,
        );
        Ok(())
    }

    fn bump_drop_plans_state(&self) {
        self.drop_plans_state
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |s| {
                Some(((s >> 1).wrapping_add(1) << 1) | 1)
            })
            .ok();
    }

    /// After a commit: if the transaction wrote a drop plan
    /// ([`Self::put_drop_plan_tx`]), bump `drop_plans_state` again, so that a
    /// reader that cleared `maybe` while the write was uncommitted does not
    /// leave it clear over a stored plan. Every committer of a transaction
    /// that may write a plan calls it.
    pub(crate) fn after_drop_plan_commit(&self) {
        if self.drop_plan_written.swap(false, Ordering::AcqRel) {
            self.bump_drop_plans_state();
        }
    }

    /// Tests: a reader's scan that runs between a plan's write and its
    /// commit (the interleaving `after_drop_plan_commit` closes).
    #[cfg(test)]
    pub(crate) fn drop_plans_state_for_tests(&self) -> u64 {
        self.drop_plans_state.load(Ordering::Acquire)
    }

    /// ADR-59 part B (D3, the release rule): whether a drop decided here and
    /// not yet applied names `rid` (a transaction it rolls back, or a queued
    /// replay it refuses). An answer resting on `rid`'s row is not given
    /// while this holds, whatever acknowledged the row: the apply refuses
    /// it, or the fence cancels the drop and the row stands. One seek when
    /// there is no plan (the common case).
    pub fn drop_plan_names_rid(&self, rid: crate::rid::Rid) -> bool {
        let state = self.drop_plans_state.load(Ordering::Acquire);
        if state & 1 == 0 {
            return false;
        }
        let r = self.db.read_tx();
        let mut any = false;
        for guard in r.prefix(&self.local, DROP_PLAN_PREFIX) {
            any = true;
            #[cfg(any(test, feature = "test-util"))]
            let guard = drop_faults::check(&drop_faults::READ, "an injected drop-plan read fault")
                .map(|()| guard);
            #[cfg(not(any(test, feature = "test-util")))]
            let guard: Result<_, MetaError> = Ok(guard);
            let plan = guard
                .and_then(|g| g.into_inner().map_err(MetaError::from))
                .and_then(|(_, v)| postcard::from_bytes::<DropPlan>(&v).map_err(MetaError::from));
            match plan {
                Ok(plan) => {
                    if plan.rids.contains(&rid)
                        || plan.redone_rids.contains(&rid)
                        || plan.queued.iter().any(|(_, r)| *r == rid)
                    {
                        return true;
                    }
                }
                // Fail closed: a plan that cannot be read may name it. The
                // answer waits (in doubt, never `Ok`).
                Err(error) => {
                    if !self.drop_plan_read_warned.swap(true, Ordering::Relaxed) {
                        tracing::warn!(
                            %error,
                            ?rid,
                            "a drop plan could not be read: answers of rids it may name are held"
                        );
                    }
                    return true;
                }
            }
        }
        if !any {
            // No plan: clear `maybe`, unless a plan was written meanwhile.
            let _ = self.drop_plans_state.compare_exchange(
                state,
                state & !1,
                Ordering::AcqRel,
                Ordering::Relaxed,
            );
        }
        false
    }

    /// Whether the decided drop of `ino` has its record shipped from this node.
    pub fn drop_plan_shipped(&self, ino: Ino) -> Result<bool, MetaError> {
        Ok(self.drop_plan(ino)?.is_some_and(|plan| plan.shipped))
    }

    /// The `DropHeld` record of `ino` at journal seq `jseq` shipped (the
    /// caller's transaction acknowledges its row): the plan says so, for a
    /// restart that has to tell a record in the log from one that never left
    /// (ADR-59 part B, D4: "in the log" is "shipped by this node").
    pub(crate) fn note_drop_shipped_tx(
        &self,
        tx: &mut fjall::SingleWriterWriteTx,
        ino: Ino,
        jseq: u64,
    ) -> Result<(), MetaError> {
        if let Some(raw) = tx.get(&self.local, drop_plan_key(ino))? {
            let mut plan: DropPlan = postcard::from_bytes(&raw)?;
            if plan.jseq == jseq && !plan.shipped {
                plan.shipped = true;
                self.put_drop_plan_tx(tx, ino, &plan)?;
            }
        }
        Ok(())
    }

    /// The decided drop of `ino` never happened (its record is fenced: the
    /// dropper lost the lease before the record shipped): the plan goes.
    pub fn drop_held_cancel(&self, ino: Ino) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        // (The record never ships from here.)
        if cancel_stream_drop_tx(&mut tx, self, ino)? {
            tx.commit()?;
            // FX-3: the cancelled drop no longer releases its rows (a deposed
            // dropper may never plan again): the word is taken back at once,
            // for every plan's rows (the next round restores another plan's).
            self.held.lock().unwrap().drop_released = Default::default();
        }
        Ok(())
    }

    /// ADR-59 part B (D4): the effect of the drop of `ino` decided by
    /// [`Meta::drop_held_knowing`], run when the log carries its record. The
    /// plan's seeds and the rows that need the lost content are stranded
    /// (their queued replays refused or made placeholders), the rest is
    /// redone in place; the `Refused` rows and `completed` entries, the
    /// pending rows and marks go. A redo that skips a record commits only a
    /// follow-up `DropHeld` naming it (`pending` is returned again).
    ///
    /// Without the lease (`sequencer` false: a deposed dropper whose record the
    /// log carries, or one restarted after it) the effect is the same on this
    /// replica but nothing is journaled: the `Refused` rows could never ship
    /// (the journal is fenced), and the successor's gate answers the rids with
    /// the log's own record (`tail_retired`).
    #[allow(clippy::too_many_arguments)]
    pub fn drop_held_apply(
        &self,
        ino: Ino,
        now_unix: i64,
        unanswered: &dyn Fn(crate::rid::Rid) -> bool,
        live_ops: &dyn Fn(&ChunkHash) -> Vec<crate::rid::Rid>,
        sessions: &LiveSessions,
        sequencer: bool,
    ) -> Result<DroppedHeld, MetaError> {
        #[cfg(any(test, feature = "test-util"))]
        drop_faults::check(&drop_faults::APPLY, "an injected drop-apply fault")?;
        let _class = super::journal::PendingClass::current()
            .is_none()
            .then(|| super::journal::PendingClass::set(super::local::RowCommit::ARCHIVE));
        let mut tx = self.db.write_tx();
        let Some(raw) = tx.get(&self.local, drop_plan_key(ino))? else {
            return Err(MetaError::Invalid(format!(
                "no decided drop of inode {ino} is waiting"
            )));
        };
        let plan: DropPlan = postcard::from_bytes(&raw)?;
        // A plan applied from the log had its record's ship noted (at the ack
        // of its row, or by the reader that met its segment once the row was
        // stranded).
        debug_assert!(
            !plan.shipped || !tx.contains_key(&self.local, drop_unshipped_key(plan.jseq))?,
            "the drop of inode {ino} is applied from the log with its record still marked unshipped"
        );
        let missing: BTreeSet<ChunkHash> = plan.missing.iter().copied().collect();
        let poisoned = read_poisoned(&tx, self)?;
        let walked = walk_drop(&tx, self, ino, &missing, &poisoned, DropMode::Apply(&plan))?;
        let mut seqs: HashSet<u64> = walked.dependents.iter().map(|(seq, _, _)| *seq).collect();
        seqs.extend(walked.seeds.iter().map(|(_, seq, _)| *seq));
        let staged = UsageTracker::staging();
        // A stranded stream row's index is taken back only below the first
        // position the log does not carry (`local::retract_log_idx_tx`): a row
        // the record fills is in the log as the record, so the strand leaves
        // the counts of a shipped record's streams as they were.
        #[cfg(debug_assertions)]
        let streams_before = self.stream_counts_tx(&tx, &plan.fills)?;
        let (_, redo_skipped) = spec::strand_seqs_tx(&mut tx, self, &staged, &seqs)?;
        if !redo_skipped.is_empty() {
            // A row redone in place did not apply as it did: it is rolled
            // back with the others, by a follow-up decision (the loop of
            // round 2, moved into the log). Nothing of this attempt stands.
            drop(tx);
            return self.drop_held_follow_up(ino, &redo_skipped);
        }
        // D1: nothing the record names stays in the journal: the planner
        // holds a named transaction, so what is left here is a copy the
        // spec_seq match did not reach (a rewind re-captured it).
        let (leftovers, leftover_skipped) =
            strand_named_leftovers(&mut tx, self, &staged, &plan.idents)?;
        if !leftover_skipped.is_empty() {
            // The same for a redo the leftovers' strand skipped.
            drop(tx);
            return self.drop_held_follow_up(ino, &leftover_skipped);
        }
        debug_assert!(
            leftovers == 0,
            "the apply of the drop of inode {ino} left {leftovers} journal transaction(s) the \
             DropHeld names"
        );
        #[cfg(debug_assertions)]
        if plan.shipped {
            for ((gen, before), (_, after)) in streams_before
                .iter()
                .zip(self.stream_counts_tx(&tx, &plan.fills)?)
            {
                debug_assert!(
                    after >= *before,
                    "the apply of the drop of inode {ino} took the log index of stream {gen} \
                     back from {before} to {after} below a fill the log carries"
                );
            }
        }
        // (The offline forms' record has not shipped: its ack counts the
        // fills.)
        if plan.shipped {
            self.note_drop_fills_tx(&mut tx, &plan.fills)?;
        }
        if leftovers > 0 {
            tracing::warn!(
                ino,
                leftovers,
                "drop_apply_leftovers: journal transaction(s) the DropHeld names were still \
                 there after the apply stranded its rows; stranded by journal row"
            );
        }
        let mut rolled_back: Vec<crate::rid::Rid> = Vec::new();
        let mut placeholders: Vec<crate::rid::Rid> = Vec::new();
        // The rows of `S` whose answer may have left (the I1 loss the drop
        // cannot avoid: an acknowledged write of bytes that are gone, or an
        // acknowledged op that needs them). Listed, counted and warned of,
        // never excused silently. (Only a parked answer certainly has not
        // left. A row whose class waits for the archive alone is no
        // exception: a configuration that formed after it was journaled, an
        // epoch's hold, can release its answer before it ships, and the row's
        // class keeps the rule it was journaled under; flex-crash+durability
        // seed 26.)
        let mut acked_lost: Vec<(crate::rid::Rid, String)> = Vec::new();
        let may_have_left = |rid: crate::rid::Rid, class: super::local::RowCommit| {
            !(class.gated() && unanswered(rid))
        };
        // Plan 46 M0.2 (R1): another node's dependent whose answer was
        // never given is no copy of its op any more, but a placeholder in
        // its place: its requester's retry is the one copy that executes.
        let mut await_retry = 0;
        for (_, origin, keys) in &walked.dependents {
            // The redo is a fresh execution: not under the identity the
            // record retired.
            spec::strip_retired_tail_of_tx(&mut tx, self, *origin)?;
            let queued = spec::queued_class_at(&tx, self, *origin)?;
            if let Some((rid, _)) = queued {
                rolled_back.push(rid);
            }
            match spec::mark_await_retry_tx(
                &mut tx,
                self,
                *origin,
                keys.clone(),
                now_unix.saturating_mul(1000),
                unanswered,
            )? {
                Some(rid) => {
                    await_retry += 1;
                    placeholders.push(rid);
                }
                None => {
                    if let Some((rid, _)) =
                        queued.filter(|(rid, class)| may_have_left(*rid, *class))
                    {
                        acked_lost.push((
                            rid,
                            format!("needs the content of inode {ino}, whose chunk(s) are gone"),
                        ));
                    }
                }
            }
        }
        // The rids whose ops are dropped: their outcome goes in the log
        // (`Refused`), so a requester's shadow of one is rolled back
        // and a retry by rid is answered the same way everywhere.
        let mut refused_rids: Vec<crate::rid::Rid> = Vec::new();
        let refusal = |hashes: &BTreeSet<ChunkHash>| spec::Refusal {
            reason: format!(
                "dropped by `constellation repair drop-held {ino}`: chunk(s) {} unrecoverable",
                hashes
                    .iter()
                    .map(|h| h.to_hex()[..12].to_string())
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            ts_unix: plan.at_unix,
        };
        let given_up = |manifest: Vec<u8>| spec::GivenUp {
            manifest,
            lost: missing.iter().copied().collect(),
        };
        // The rolled-back rows that no op gave a rid (a local manifest commit, a
        // snapshot row) are listed under their own (the strand's, for
        // a queued row; an appended row with no rid is never queued, and a
        // seed of that kind is named by it here too). Only the debug check
        // below reads the set.
        #[cfg(debug_assertions)]
        let synthetic_rids: Vec<crate::rid::Rid> = walked
            .rows
            .iter()
            .filter(|row| row.in_s && row.rid.is_none())
            .filter_map(|row| row.completed)
            .collect();
        // The chunk lists that the rows and replays rolled back below name.
        let mut lists_dropped: BTreeSet<ChunkHash> = BTreeSet::new();
        // Each seed: its queued replay becomes a refused one carrying the
        // manifest with the lost chunks as holes, so the drain makes the
        // conflict copy and never re-executes the seed. (A clone is one
        // transaction: all of it is rolled back, and the copy is of this
        // file only. Its snapshot still has the rest.)
        for (t, _, origin) in &walked.seeds {
            let named = t.rows.iter().flat_map(|(_, rec)| rec.manifests());
            let named = named.filter(|named| named.ino == ino);
            lists_dropped.extend(named.filter_map(|named| list_of(named.manifest)));
            let Some((manifest, size)) = content_of(t, ino) else {
                continue;
            };
            let queued = spec::queued_class_at(&tx, self, *origin)?;
            // The seed's own rid and class, as the walk read them before the
            // strand deleted its journal row: a stream row this node appended
            // (a root's own, re-appended after it re-took its lease) is never
            // queued, yet has a real rid, the one the record names.
            let own = walked.rows.iter().find(|row| row.first == t.first);
            let own_rid = own.and_then(|row| row.rid);
            // A re-appended row's class is the re-append's gated `Group{Root}`,
            // not the rule its answer was given under (an epoch's hold, Final,
            // Singleton: it may have left before it shipped): no class, listed.
            let own_class = own.filter(|row| !row.appended).and_then(|row| row.class);
            let rid = match (queued, own_rid) {
                (Some((rid, _)), _) => rid,
                (None, Some(rid)) => rid,
                (None, None) => {
                    spec::rid_to_run_again(own.and_then(|row| row.completed), &[], t.first)?
                }
            };
            // (A seed with no queued replay is listed unless its own row's
            // class says its answer certainly has not left; one with no rid
            // or class cannot be told: listed.)
            let may_leave = match (queued, own_rid, own_class) {
                (Some((rid, class)), _, _) => may_have_left(rid, class),
                (None, Some(rid), Some(class)) => may_have_left(rid, class),
                _ => true,
            };
            if may_leave {
                acked_lost.push((rid, format!("wrote chunk(s) of inode {ino} that are gone")));
            }
            let op = MutateOp::SetManifest {
                ino,
                base_manifest: None,
                manifest: sanitize_manifest(&manifest, &missing).unwrap_or_default(),
                size,
                mtime_ns: None,
                ctime_ns: None,
            };
            spec::refuse_queued_tx(&mut tx, self, *origin, rid, op, refusal(&missing), true)?;
            spec::put_given_up_tx(&mut tx, self, *origin, &given_up(manifest))?;
            refused_rids.push(rid);
            rolled_back.push(rid);
        }
        // Replays of this inode's manifest already queued by an earlier
        // deposition: the same treatment. Not a shadow a delegate accepted
        // (`gen` other than 0): its row is the delegate's, which re-streams
        // it to the root or ends the generation, and refusing the local copy
        // rolls nothing back that the record names. The log carries the
        // delegate's row, or the entry replays here once the generation
        // ends and its journaled row is a later drop's seed.
        let mut queued_dropped = 0;
        let mut queued_kept = 0;
        // The lost chunks a queued replay this drop leaves alone still names.
        let mut queued_names: BTreeSet<ChunkHash> = BTreeSet::new();
        // The chunk lists that a replay or a row the drop leaves alone names.
        let mut lists_needed: BTreeSet<ChunkHash> = BTreeSet::new();
        for queued in spec::read_pending_replays(&tx, self)? {
            if queued.refused.is_some() {
                continue;
            }
            let (m, manifest, size) = match &queued.op {
                MutateOp::SetManifest {
                    ino: m,
                    manifest,
                    size,
                    ..
                }
                | MutateOp::Publish {
                    ino: m,
                    manifest,
                    size,
                    ..
                } => (*m, manifest, *size),
                _ => continue,
            };
            if m != ino || !names_any(manifest, &missing) {
                continue;
            }
            // D1: only what the record names. A delegate's shadow (`gen` other
            // than 0) is never named; an entry queued since the decision is
            // not either. Either keeps the chunk's marks (below).
            if queued.gen != 0
                || !plan
                    .queued
                    .iter()
                    .any(|(key, rid)| *key == queued.queue_seq && *rid == queued.rid)
            {
                add_named_missing(manifest, &missing, &mut queued_names);
                lists_needed.extend(list_of(manifest));
                queued_kept += 1;
                tracing::warn!(
                    ino,
                    rid = ?queued.rid,
                    gen = %crate::delegation::GenLabel::of(queued.gen),
                    "drop-held left a queued replay of a write of the inode alone (a \
                     delegate's shadow, or queued after the decision): its row lands or \
                     replays later, held behind the chunk, for a later drop"
                );
                continue;
            }
            lists_dropped.extend(list_of(manifest));
            let op = MutateOp::SetManifest {
                ino,
                base_manifest: None,
                manifest: sanitize_manifest(manifest, &missing).unwrap_or_default(),
                size,
                mtime_ns: None,
                ctime_ns: None,
            };
            if may_have_left(queued.rid, queued.class) {
                acked_lost.push((
                    queued.rid,
                    format!("a queued replay of a write of inode {ino} whose chunk(s) are gone"),
                ));
            }
            spec::refuse_queued_tx(
                &mut tx,
                self,
                queued.queue_seq,
                queued.rid,
                op,
                refusal(&missing),
                true,
            )?;
            spec::put_given_up_tx(&mut tx, self, queued.queue_seq, &given_up(manifest.clone()))?;
            refused_rids.push(queued.rid);
            rolled_back.push(queued.rid);
            queued_dropped += 1;
        }
        // The node never reports a loss the record does not name.
        #[cfg(debug_assertions)]
        debug_assert!(
            acked_lost.iter().all(|(rid, _)| plan.rids.contains(rid)
                || plan.queued.iter().any(|(_, q)| q == rid)
                || synthetic_rids.contains(rid)),
            "the apply of the drop of inode {ino} lists a loss the DropHeld does not name: \
             {acked_lost:?}"
        );
        // A seed gone from the journal by now (a dropper restarted after its
        // record shipped, the successor's re-ship or a deposition took it)
        // is still lost to its writer: the decision's list stands.
        if walked.seeds.len() < plan.seeds.len() {
            for (rid, why) in &plan.acked_lost {
                if !acked_lost.iter().any(|(r, _)| r == rid) {
                    acked_lost.push((*rid, why.clone()));
                }
                if !rolled_back.contains(rid) {
                    rolled_back.push(*rid);
                }
            }
        }
        // Fix "capture under an epoch hold": the dropped ops' outcome, in
        // the log. The `DropHeld` record is in the log already (this apply
        // runs when it is); its `Refused` rows follow.
        // (A stream holder's apply journals them as rows of its stream: they
        // follow the record there. Not into a stream that ended since: the
        // end stranded what the holder had of it, and the record's rids are
        // the log's answer.)
        let stream_live = match plan.stream {
            Some((gen, _)) => {
                super::kv_get_tx(&tx, &self.local, &local::deleg_void_cut_key(gen))?.is_none()
                    && !self.stream_fenced(gen)
            }
            None => false,
        };
        if !refused_rids.is_empty() && (sequencer || stream_live) {
            let _own = plan.stream.map(|(gen, _)| {
                journal::PendingDelegate::set_without_op(gen, crate::session::Position::ZERO)
            });
            // (Of the stream's configuration, as the record: seed 435's next
            // row.)
            let _class = plan.stream.map(|_| stream_drop_class());
            let local = self.begin_local(&tx)?;
            let now_ms = now_unix.saturating_mul(1000);
            for rid in &refused_rids {
                let position = journal::append_tx(
                    &mut tx,
                    &self.journal_ks,
                    &self.local,
                    &self.completed,
                    &LogRecord::Refused {
                        rid: *rid,
                        code: DROPPED_CODE,
                    },
                )?;
                let row = Meta::encode_refused_row(position, now_ms, DROPPED_CODE, &self.local);
                self.completed.put(&mut tx, *rid, row);
            }
            self.finish_local(&mut tx, local)?;
        }
        // What the file's rows since the decision name of them. (The planned
        // rows are gone from the journal by now. A write of another file with
        // the same bytes has a pending row of its own.)
        let mut named_since = BTreeSet::new();
        let from = journal::acked_watermark(&tx, &self.local)?.saturating_add(1);
        for row in tx.range(&self.journal_ks, journal::seq_key(from)..) {
            let (k, v) = row.into_inner()?;
            let (_, rec) = journal::decode_row(&k, &v)?;
            for named in rec.manifests().filter(|named| named.ino == ino) {
                lists_needed.extend(list_of(named.manifest));
                match self.chunks_named(named.manifest) {
                    Some(chunks) => named_since.extend(chunks),
                    None => named_since.extend(&missing),
                }
            }
        }
        let mut pending_removed = 0;
        let mut rows_removed: BTreeSet<ChunkHash> = BTreeSet::new();
        let mut kept_pending: Vec<ChunkHash> = Vec::new();
        let mut kept_for: Vec<crate::rid::Rid> = Vec::new();
        for hash in &missing {
            let given_up = super::misc::is_given_up(&tx, self, hash, ino)?;
            super::misc::set_given_up_tx(&mut tx, self, hash, ino, false)?;
            // An op in flight here, or an open session, still names the
            // chunk: its row and marks stay. (An op this drop rolled back
            // is not in flight any more: its row is a seed, refused above.)
            let mut live = live_ops(hash);
            // (Only while this node is the sequencer: a deposed dropper's
            // refusals were not journaled, so the op's retry by rid reaches the
            // successor with no outcome and names the chunk like any other op.)
            if sequencer {
                live.retain(|rid| !rolled_back.contains(rid));
            }
            // A queued replay the drop left alone still names the chunk too:
            // the row it lands as must be held at once.
            if !live.is_empty() || sessions.names(hash) || queued_names.contains(hash) {
                kept_pending.push(*hash);
                kept_for.extend(live);
                continue;
            }
            // (Enrolled again since the decision, here or for a node that
            // forwarded it: the row is that write's now, with its mark.)
            if given_up && !named_since.contains(hash) {
                super::misc::remove_pending_row_tx(&mut tx, self, hash, ino);
                pending_removed += 1;
                rows_removed.insert(*hash);
                // A row another node was to upload (`--remote`): its mark
                // goes with the row.
                super::remote::forget_remote_mark_tx(&mut tx, self, hash, ino)?;
            }
            forget_loss_tx(&mut tx, self, hash, ino)?;
        }
        // An adopted row's wait for its chunk list ends here only if the drop took
        // back what needs the list. Any other mark stays: the row it is for may
        // be in the log already, with nothing here that names it.
        let falls_back_to = super::ns::get_inode_record(&tx, &self.ns, ino)?
            .and_then(|rec| rec.manifest)
            .map(|manifest| super::ns::resolve_payload(&tx, &self.blobs, &manifest))
            .transpose()?
            .and_then(|manifest| list_of(&manifest));
        for (ino, blob) in read_spills_of(&tx, self, ino)? {
            // (A lost list whose pending row stays above is still awaited. One with
            // no row before this apply was uploaded: it can be read again.)
            let is_kept = missing.contains(&blob)
                && tx.contains_key(&self.pending_upload, super::misc::cr_key(&blob, ino))?;
            let is_over = rows_removed.contains(&blob)
                || !is_kept && lists_dropped.contains(&blob) && falls_back_to != Some(blob);
            if is_over && !lists_needed.contains(&blob) {
                tx.remove(&self.local, adopted_spill_key(ino, &blob));
            }
        }
        let (bytes, files) = staged.raw_delta();
        adjust_usage_tx(&mut tx, &self.local, bytes, files)?;
        let lost_total = counter_add_get_tx(
            &mut tx,
            &self.local,
            KV_ACKED_LOST_TOTAL,
            acked_lost.len() as i64,
        )?;
        tx.remove(&self.local, drop_plan_key(ino));
        tx.commit()?;
        if plan.shipped {
            self.note_drop_fills(&plan.fills);
        }
        self.acked_lost.store(lost_total, Ordering::Relaxed);
        self.report_rolled_back();
        staged.drain_into(self.usage_tracker());
        *self.held.lock().unwrap() = HeldSummary::default();
        tracing::warn!(
            ino,
            dropped = walked.seeds.len(),
            requeued = walked.dependents.len(),
            redone = plan.redone.len(),
            await_retry,
            queued_dropped,
            queued_kept,
            pending_removed,
            kept = kept_pending.len(),
            acked_lost = acked_lost.len(),
            "held records dropped into conflict copies"
        );
        for (rid, why) in &acked_lost {
            tracing::warn!(
                ino,
                ?rid,
                why,
                "drop-held rolled back an operation whose answer may have left: \
                 the lost data is the conflict copy (acked_lost)"
            );
        }
        kept_for.sort();
        kept_for.dedup();
        let done = DroppedHeld {
            ino,
            dropped: walked.seeds.len(),
            requeued: walked.dependents.len(),
            redone: plan.redone.len(),
            redone_rids: plan.redone_rids.clone(),
            strand_all: plan.strand_all,
            acked_lost,
            await_retry,
            pending_removed,
            queued_dropped,
            queued_kept,
            rolled_back,
            refused: refused_rids,
            placeholders,
            missing,
            kept_pending,
            kept_for,
            unidentified: walked.unidentified,
            pending: None,
            pending_epoch: 0,
            follow_ups: plan.follow_ups as usize,
            leftovers,
            deposed: !sequencer && !stream_live,
            applied_seq: self.applied_seq()?,
        };
        {
            let mut sink = self.applied_drops.lock().unwrap();
            if sink.len() >= 64 {
                sink.remove(0);
            }
            sink.push(done.clone());
        }
        Ok(done)
    }

    /// Tests and the simulation: the drops applied since the last call, in
    /// order (bounded).
    pub fn take_applied_drops(&self) -> Vec<DroppedHeld> {
        std::mem::take(&mut *self.applied_drops.lock().unwrap())
    }

    /// A redo at the apply skipped a record of the rows `skipped` (their
    /// `spec_seq`s): they join the rolled-back set by a follow-up
    /// `DropHeld` naming them, and the plan waits for that record too
    /// (expected never; counted `follow_ups`).
    fn drop_held_follow_up(&self, ino: Ino, skipped: &[u64]) -> Result<DroppedHeld, MetaError> {
        let _class = super::journal::PendingClass::current()
            .is_none()
            .then(|| super::journal::PendingClass::set(super::local::RowCommit::ARCHIVE));
        let mut tx = self.db.write_tx();
        let Some(raw) = tx.get(&self.local, drop_plan_key(ino))? else {
            return Err(MetaError::Invalid(format!(
                "no decided drop of inode {ino} is waiting"
            )));
        };
        let mut plan: DropPlan = postcard::from_bytes(&raw)?;
        let moved: HashSet<u64> = skipped.iter().copied().collect();
        let missing: BTreeSet<ChunkHash> = plan.missing.iter().copied().collect();
        let poisoned = read_poisoned(&tx, self)?;
        let walked = walk_drop(
            &tx,
            self,
            ino,
            &missing,
            &poisoned,
            DropMode::Follow(&plan, &moved),
        )?;
        if walked.idents.is_empty() {
            return Err(MetaError::Invalid(format!(
                "drop-held {ino}: a redone transaction diverged and cannot be named"
            )));
        }
        // A stream holder's follow-up is its stream's row at the lowest index
        // it rolls back, as the decision was.
        let stream = plan.stream.and_then(|(gen, _)| {
            walked
                .rows
                .iter()
                .filter(|row| row.in_s)
                .map(|row| row.idx)
                .min()
                .map(|at| (gen, at))
        });
        let (idents, fills): (Vec<_>, Vec<_>) = match stream {
            None => (walked.idents.clone(), walked.fills.clone()),
            Some((gen, at)) => (
                walked
                    .rows
                    .iter()
                    .filter(|row| row.in_s)
                    .map(|row| {
                        (
                            (super::backup::deleg_epoch(gen), row.idx),
                            row.rid.or(row.completed),
                        )
                    })
                    .collect(),
                walked
                    .fills
                    .iter()
                    .copied()
                    .filter(|fill| *fill != (gen, at))
                    .collect(),
            ),
        };
        let _own = stream.map(|(gen, at)| {
            journal::PendingDelegate::set_own_at(gen, at, crate::session::Position::ZERO)
        });
        let _class = stream.map(|_| stream_drop_class());
        let local = self.begin_local(&tx)?;
        let jseq = journal::append_tx(
            &mut tx,
            &self.journal_ks,
            &self.local,
            &self.completed,
            &LogRecord::DropHeld {
                ino,
                chunks: Vec::new(),
                rolled_back: idents.clone(),
                fills: fills.clone(),
                queued: Vec::new(),
            },
        )?;
        if stream.is_none() {
            self.append_drop_spans_tx(&mut tx, walked.spans.clone())?;
        }
        tx.insert(&self.local, drop_unshipped_key(jseq), Vec::new());
        self.finish_local(&mut tx, local)?;
        plan.idents.extend(idents.iter().map(|(ident, _)| *ident));
        for rid in named_rids(&idents, &walked) {
            if !plan.rids.contains(&rid) {
                plan.rids.push(rid);
            }
        }
        plan.fills.extend(fills.iter().copied());
        if stream.is_some() {
            plan.named_firsts.extend(
                walked
                    .rows
                    .iter()
                    .filter(|row| row.in_s)
                    .map(|row| row.first),
            );
            plan.stream = stream;
        }
        plan.redone.retain(|s| !moved.contains(s));
        plan.s_deps.extend(moved.iter().copied());
        plan.jseq = jseq;
        plan.shipped = false;
        plan.epoch = super::local::get_journal_tx_head(&tx, self, jseq)?.map_or(0, |h| h.epoch);
        plan.follow_ups += 1;
        self.put_drop_plan_tx(&mut tx, ino, &plan)?;
        self.commit_decided_drop(tx)?;
        tracing::warn!(
            ino,
            jseq,
            rows = skipped.len(),
            "drop-held: a transaction redone in place did not apply as it did (a record \
             skipped): a follow-up DropHeld rolls it back with the others"
        );
        Ok(DroppedHeld {
            ino,
            pending: Some(jseq),
            pending_epoch: plan.epoch,
            follow_ups: plan.follow_ups as usize,
            ..DroppedHeld::default()
        })
    }
}

/// ADR-59 part B (D1): strand every journal transaction whose identity
/// `idents` (a `DropHeld` record's) names: by its `spec_seq` if it is a live
/// `Local` entry, else (or if it is still there) by its journal rows. Returns
/// how many there were. The planner holds such a transaction until the apply,
/// so none is expected.
fn strand_named_leftovers(
    tx: &mut fjall::SingleWriterWriteTx,
    meta: &Meta,
    staged: &UsageTracker,
    idents: &[(u64, u64)],
) -> Result<(usize, Vec<u64>), MetaError> {
    if idents.is_empty() {
        return Ok((0, Vec::new()));
    }
    let named: HashSet<(u64, u64)> = idents.iter().copied().collect();
    let mut left: Vec<u64> = Vec::new();
    let mut seqs: HashSet<u64> = HashSet::new();
    for t in transactions(&*tx, meta)? {
        let epoch = local::get_journal_tx_head(&*tx, meta, t.first)?.map(|h| h.epoch);
        if tx_ident(&t, epoch).is_some_and(|i| named.contains(&i)) {
            left.push(t.first);
            seqs.extend(t.spec_seq);
        }
    }
    if left.is_empty() {
        return Ok((0, Vec::new()));
    }
    // (A redo that skipped a record is the caller's follow-up decision, as for
    // the rows the plan names.)
    let mut redo_skipped = Vec::new();
    if !seqs.is_empty() {
        redo_skipped = spec::strand_seqs_tx(tx, meta, staged, &seqs)?.1;
    }
    for first in &left {
        let Some(row) = local::get_journal_tx(&*tx, meta, *first)? else {
            // (An uncaptured one-row transaction has no `journal_tx` row.)
            if let Some(v) = tx.get(&meta.journal_ks, journal::seq_key(*first))? {
                let record = LogRecord::from_postcard(&v)?;
                tx.remove(&meta.journal_ks, journal::seq_key(*first));
                meta.ship_holds_stale
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                forget_outcomes_tx(tx, meta, *first..=*first, None, [&record])?;
                journal::note_rows_stranded_tx(tx, meta, [(*first, &record)])?;
            }
            continue;
        };
        // A live spec entry the strand did not take (not a `Local` one) still
        // stands for these rows: they stay, never a spec entry without them.
        if row
            .spec_seq
            .map(|seq| spec::row_keys_and_origin(&*tx, meta, seq))
            .transpose()?
            .flatten()
            .is_some()
        {
            continue;
        }
        let rows = local::journal_records(&*tx, meta, *first, row.last)?;
        let records = rows.iter().map(|(_, record)| record);
        forget_outcomes_tx(tx, meta, *first..=row.last, row.rid, records)?;
        journal::note_rows_stranded_tx(tx, meta, rows.iter().map(|(s, r)| (*s, r)))?;
        for seq in *first..=row.last {
            tx.remove(&meta.journal_ks, journal::seq_key(seq));
        }
        meta.ship_holds_stale
            .store(true, std::sync::atomic::Ordering::SeqCst);
        tx.remove(&meta.journal_tx, local::tx_key(*first));
        local::remove_journal_origin(tx, meta, row.gen, row.idx, *first);
        let count = if row.spec_seq.is_some() {
            KV_LOCAL_SPEC_COUNT
        } else {
            KV_UNCAPTURED_TX_COUNT
        };
        counter_add_tx(tx, &meta.local, count, -1)?;
    }
    Ok((left.len(), redo_skipped))
}

/// The journal rows `rows` go unshipped, and so do the outcomes of `rid`, their request, and
/// in their `records`. Else a request would count as answered in the log, which never had it.
fn forget_outcomes_tx<'a>(
    tx: &mut fjall::SingleWriterWriteTx,
    meta: &Meta,
    rows: std::ops::RangeInclusive<u64>,
    rid: Option<crate::rid::Rid>,
    records: impl IntoIterator<Item = &'a LogRecord>,
) -> Result<(), MetaError> {
    let in_records = records.into_iter().filter_map(|record| match record {
        LogRecord::Completed { rid } | LogRecord::Refused { rid, .. } => Some(*rid),
        _ => None,
    });
    for rid in rid.into_iter().chain(in_records) {
        meta.forget_stranded_outcome_tx(tx, rid, rows.clone())?;
        meta.forget_recent(rid);
    }
    Ok(())
}

/// ADR-59 part B: what a decided drop persists (`local["drop_plan:{ino}"]`)
/// until its record is in the log and the apply has run: the set of rows the
/// record names, so the apply rolls back exactly those whatever was held
/// since.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
struct DropPlan {
    /// The journal seq of the (latest) `DropHeld` record, and the epoch of
    /// the tenure that journaled it (its place in the log is
    /// `(epoch, jseq)`).
    jseq: u64,
    epoch: u64,
    remote: bool,
    strand_all: bool,
    missing: Vec<ChunkHash>,
    /// The identities the record names (`DropHeld::rolled_back`): the ship
    /// plan holds these transactions until the apply strands them
    /// ([`Named`]).
    idents: Vec<(u64, u64)>,
    /// The rids of the transactions `idents` names (those that complete
    /// one): an answer resting on such a row is never released until the
    /// apply or the fence ([`Meta::drop_plan_names_rid`]).
    rids: Vec<crate::rid::Rid>,
    /// The stream positions the record fills (`DropHeld::fills`): the
    /// apply counts them in the log again after its strand of the rows
    /// that held them (which takes a stranded row's index back).
    fills: Vec<(u64, u64)>,
    /// `spec_seq`s of the seed transactions.
    seeds: Vec<u64>,
    /// The queued replays the record names (`DropHeld::queued`), by queue
    /// key and rid: the apply refuses these and no other.
    queued: Vec<(u64, crate::rid::Rid)>,
    /// `spec_seq`s of the dependents rolled back with them.
    s_deps: Vec<u64>,
    /// `spec_seq`s of the dependents redone in place.
    redone: Vec<u64>,
    redone_rids: Vec<crate::rid::Rid>,
    follow_ups: u32,
    /// The record (at `jseq`) shipped from this node: the archive carries it
    /// (set in the transaction that acknowledges its row). Persisted, since
    /// the journal's acknowledged watermark stops below the held rows the
    /// record was journaled above, and the park's in-memory knowledge of the
    /// shipped rows does not survive a restart.
    shipped: bool,
    /// The seeds whose answer may have left, listed at the decision (a
    /// parked answer cannot leave while its row is held, so the list is
    /// exact then). The apply reports them if the seed is gone by then (a
    /// dropper restarted after its record shipped).
    acked_lost: Vec<(crate::rid::Rid, String)>,
    /// ADR-59 part B (a stream holder's drop): the record is the row of
    /// stream `gen` at index `idx` (the lowest rolled-back one); `None` for
    /// the sequencer's drop.
    stream: Option<(u64, u64)>,
    /// With `stream`: the first journal seqs of the rows the record names.
    /// The stream sends none of them and nothing above the record until
    /// the apply; a segment carrying the record's position retires the
    /// record's row, not the seed's.
    named_firsts: Vec<u64>,
    /// When it was decided, in seconds: the copies carry it in their names,
    /// which [`Meta::drop_held_preview`] foretells.
    /// (Last, so that a plan from before this is refused, [`unread_plans`], and never misread.)
    at_unix: i64,
}

const DROP_PLAN_PREFIX: &[u8] = b"drop_plan:";

/// The inodes of the decided drops that are not finished and that this version cannot read.
pub(super) fn unread_plans(r: &impl Readable, meta: &Meta) -> Result<Vec<Ino>, MetaError> {
    let mut unread = Vec::new();
    for guard in r.prefix(&meta.local, DROP_PLAN_PREFIX) {
        let (k, v) = guard.into_inner()?;
        if crate::record::from_bytes_exact::<DropPlan>(&v).is_err() {
            let ino = k[DROP_PLAN_PREFIX.len()..].try_into();
            unread.push(ino.map_or(0, Ino::from_be_bytes));
        }
    }
    Ok(unread)
}

/// `local` key prefix, then the journal seq (big endian) of the `DropHeld`
/// record of a drop decided here: whether the log has it is not known yet.
/// Unlike [`journal::DROP_ROW`] it outlives a strand of the row, whose segment
/// may be in the log all the same ([`Meta::own_drop_segment`]).
const DROP_UNSHIPPED: &[u8] = b"drop_unshipped:";

fn drop_unshipped_key(jseq: u64) -> Vec<u8> {
    [DROP_UNSHIPPED, &journal::seq_key(jseq)].concat()
}

/// Tests only (`test-util`): fail this thread's next `n` applies of a decided
/// drop ([`Meta::drop_held_apply`]) with an I/O error.
#[cfg(any(test, feature = "test-util"))]
pub fn fail_drop_applies_on_this_thread_for_tests(n: u32) {
    drop_faults::APPLY.with(|c| c.set(n));
}

/// Tests only (`test-util`): fail this thread's next `n` reads of a stored
/// drop plan in [`Meta::drop_plan_names_rid`].
#[cfg(any(test, feature = "test-util"))]
pub fn fail_drop_plan_reads_on_this_thread_for_tests(n: u32) {
    drop_faults::READ.with(|c| c.set(n));
}

#[cfg(any(test, feature = "test-util"))]
mod drop_faults {
    use crate::MetaError;

    thread_local! {
        pub(super) static APPLY: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
        pub(super) static READ: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    }

    pub(super) fn check(
        left: &'static std::thread::LocalKey<std::cell::Cell<u32>>,
        what: &str,
    ) -> Result<(), MetaError> {
        left.with(|c| match c.get() {
            0 => Ok(()),
            n => {
                c.set(n - 1);
                Err(MetaError::Io(std::io::Error::other(what.to_string())))
            }
        })
    }
}

/// The rids a drop's record rolls back: those its identities complete and
/// those of every walked row it rolls back (`in_s`), once each.
fn named_rids(
    idents: &[((u64, u64), Option<crate::rid::Rid>)],
    walked: &Walked,
) -> Vec<crate::rid::Rid> {
    let mut rids: Vec<crate::rid::Rid> = Vec::new();
    for rid in idents.iter().filter_map(|(_, rid)| *rid).chain(
        walked
            .rows
            .iter()
            .filter(|row| row.in_s)
            .filter_map(|row| row.rid),
    ) {
        if !rids.contains(&rid) {
            rids.push(rid);
        }
    }
    rids
}

/// ADR-59 part B: the stream holder's drops decided and not yet applied, as
/// `(gen, record's index, first journal seqs of the rows the record names)`.
/// One seek when there is no plan (the common case: the stream's sender and
/// a segment's apply read it).
pub(crate) fn stream_drops_tx(
    r: &impl Readable,
    meta: &Meta,
) -> Result<Vec<(u64, u64, BTreeSet<u64>)>, MetaError> {
    let mut out = Vec::new();
    for guard in r.prefix(&meta.local, DROP_PLAN_PREFIX) {
        let (_, v) = guard.into_inner()?;
        let plan: DropPlan = postcard::from_bytes(&v)?;
        if let Some((gen, at)) = plan.stream {
            out.push((gen, at, plan.named_firsts.iter().copied().collect()));
        }
    }
    Ok(out)
}

/// The stream positions `(gen, log index)` the decided, not yet applied
/// drops' records fill (`DropHeld::fills`), whoever decided them, for the
/// plans whose record the log carries (shipped): their fill markers were
/// written in the same ack transaction. An unshipped plan can still be
/// cancelled, which would leave its fill a hole.
pub(crate) fn drop_fills_tx(
    r: &impl Readable,
    meta: &Meta,
) -> Result<HashSet<(u64, u64)>, MetaError> {
    let mut out = HashSet::new();
    for guard in r.prefix(&meta.local, DROP_PLAN_PREFIX) {
        let (_, v) = guard.into_inner()?;
        let plan: DropPlan = postcard::from_bytes(&v)?;
        if plan.shipped {
            out.extend(plan.fills.iter().copied());
        }
    }
    Ok(out)
}

/// ADR-59 part B: the decided drop of `ino` never happened (its record, a row
/// of a stream, left the journal unshipped with the stream's end): the plan
/// goes, in the caller's transaction. Whether there was one.
pub(crate) fn cancel_stream_drop_tx(
    tx: &mut fjall::SingleWriterWriteTx,
    meta: &Meta,
    ino: Ino,
) -> Result<bool, MetaError> {
    let Some(raw) = tx.get(&meta.local, drop_plan_key(ino))? else {
        return Ok(false);
    };
    let plan: DropPlan = postcard::from_bytes(&raw)?;
    tx.remove(&meta.local, drop_plan_key(ino));
    tx.remove(&meta.local, drop_unshipped_key(plan.jseq));
    for hash in &plan.missing {
        super::misc::set_given_up_tx(tx, meta, hash, ino, false)?;
    }
    Ok(true)
}

fn drop_plan_key(ino: Ino) -> Vec<u8> {
    let mut k = DROP_PLAN_PREFIX.to_vec();
    k.extend_from_slice(&ino.to_be_bytes());
    k
}

/// Who decides a drop (ADR-59 part B, D1): the sequencer in force for root
/// rows, or the holder of a stream for its stream's rows (`holds(gen)`).
#[derive(Clone, Copy)]
enum Decider<'a> {
    Sequencer,
    Stream(&'a dyn Fn(u64) -> bool),
}

/// The stream `(gen, record's index)` of a stream holder's drop: every row
/// walked is a row of one generation this node holds, none an append of
/// another node's row, and a seed is among them.
fn stream_of_drop(
    ino: Ino,
    walked: &Walked,
    holds: &dyn Fn(u64) -> bool,
) -> Result<(u64, u64), MetaError> {
    let not_here = |why: &str| {
        MetaError::Invalid(format!(
            "this node is not the sequencer in force and {why}: nothing was dropped; run \
             `repair drop-held {ino}` (with `--remote` for a deferred row) on the holder once \
             the takeover is through"
        ))
    };
    let gens: BTreeSet<u64> = walked.rows.iter().map(|row| row.gen).collect();
    let gen = match gens.iter().next() {
        Some(&gen) if gens.len() == 1 && gen != 0 && holds(gen) => gen,
        _ => {
            return Err(not_here(
                "the held rows are not all rows of a stream it holds",
            ))
        }
    };
    if walked.rows.iter().any(|row| row.appended) {
        return Err(not_here("a held row is another node's row it appended"));
    }
    if walked.seeds.is_empty() {
        return Err(not_here("no seed of the stream is held here"));
    }
    let at = walked
        .rows
        .iter()
        .filter(|row| row.in_s)
        .map(|row| row.idx)
        .min()
        .ok_or_else(|| not_here("nothing of the stream is rolled back"))?;
    Ok((gen, at))
}

/// How [`walk_drop`] picks the rows.
enum DropMode<'a> {
    /// The decision: the seeds, and what depends on them; of those only the
    /// rows that need the lost content (or all of them, `strand_all`) are
    /// rolled back.
    Decide { strand_all: bool },
    /// The apply: exactly the plan's rows.
    Apply(&'a DropPlan),
    /// A follow-up: only the `moved` rows of the plan's redone set, named.
    Follow(&'a DropPlan, &'a HashSet<u64>),
}

/// One transaction [`walk_drop`] walked.
#[derive(Clone, Copy, Debug)]
struct WalkedRow {
    first: u64,
    gen: u64,
    idx: u64,
    appended: bool,
    /// Rolled back (else redone in place).
    in_s: bool,
    rid: Option<crate::rid::Rid>,
    /// The rid that its records complete.
    completed: Option<crate::rid::Rid>,
    /// The class the row was journaled under, from the `journal_tx` row
    /// (`None` when the row was not there). Read before anything strands it.
    class: Option<local::RowCommit>,
}

/// What [`walk_drop`] found.
struct Walked {
    /// (transaction, spec_seq, origin)
    seeds: Vec<(Tx, u64, u64)>,
    /// (spec_seq, origin, the keys a placeholder of it holds)
    dependents: Vec<(u64, u64, crate::replay::TouchSet)>,
    /// (spec_seq, rid) of the rows redone in place.
    redone: Vec<(u64, Option<crate::rid::Rid>)>,
    /// The identity of every transaction the drop rolls back, as a member
    /// keys it, and the rid it completes.
    idents: Vec<((u64, u64), Option<crate::rid::Rid>)>,
    /// The last number of each of them that has more than one.
    spans: Vec<((u64, u64), u64)>,
    /// The delegation stream positions of the rolled-back transactions
    /// (`DropHeld::fills`), in walk order.
    fills: Vec<(u64, u64)>,
    /// Every transaction walked (rolled back or redone). A stream holder's
    /// drop is decided only for rows of the stream it holds.
    rows: Vec<WalkedRow>,
    unidentified: usize,
}

/// The inode's seeds, and every held transaction that depends on them (key
/// overlap, `conflicts`, transitively, in journal order), sorted into the
/// ones rolled back and the ones redone in place.
fn walk_drop(
    tx: &fjall::SingleWriterWriteTx,
    meta: &Meta,
    ino: Ino,
    missing: &BTreeSet<ChunkHash>,
    poisoned: &PoisonMap,
    mode: DropMode<'_>,
) -> Result<Walked, MetaError> {
    let held = plan(tx, meta, poisoned, &PoisonMap::new(), None, None)?;
    let mut chain = Taint::default();
    // The inodes whose content the loss reaches: the damaged file, and any
    // file a later write of it was copied into.
    let mut lost: HashSet<Ino> = HashSet::from([ino]);
    let mut out = Walked {
        seeds: Vec::new(),
        dependents: Vec::new(),
        redone: Vec::new(),
        idents: Vec::new(),
        spans: Vec::new(),
        fills: Vec::new(),
        rows: Vec::new(),
        unidentified: 0,
    };
    for (t, seed_inos, keys) in held.held {
        let is_seed;
        let in_s;
        match &mode {
            DropMode::Decide { strand_all } => {
                is_seed = seed_inos.contains(&ino);
                let depends = keys.as_ref().is_some_and(|keys| chain.hit(keys, &[]));
                if !is_seed && !depends {
                    continue;
                }
                in_s = is_seed || *strand_all || needs_lost_content(&t, &mut lost, missing);
            }
            DropMode::Apply(plan) => {
                let Some(seq) = t.spec_seq else { continue };
                is_seed = plan.seeds.contains(&seq);
                in_s = is_seed || plan.s_deps.contains(&seq);
                if !in_s && !plan.redone.contains(&seq) {
                    continue;
                }
            }
            DropMode::Follow(plan, moved) => {
                let Some(seq) = t.spec_seq else { continue };
                is_seed = false;
                in_s = moved.contains(&seq) && plan.redone.contains(&seq);
                if !in_s {
                    continue;
                }
            }
        }
        let (Some(spec_seq), Some(keys)) = (t.spec_seq, keys) else {
            return Err(MetaError::Invalid(format!(
                "held transaction at journal seq {} was journaled without before-images, \
                 so it cannot be rolled back; rebuild this replica",
                t.first
            )));
        };
        let row = local::get_journal_tx(tx, meta, t.first)?;
        let rid = tx_rid(&t, row.as_ref());
        chain.add(&keys);
        let records: Vec<LogRecord> = t.rows.iter().map(|(_, rec)| rec.clone()).collect();
        out.rows.push(WalkedRow {
            first: t.first,
            gen: row.as_ref().map_or(0, |row| row.gen),
            idx: row.as_ref().map_or(0, |row| row.idx),
            appended: row.as_ref().is_some_and(|row| row.appended),
            in_s,
            rid,
            completed: spec::completed_rid(&records),
            class: row.as_ref().map(|row| row.class),
        });
        if !in_s {
            out.redone.push((spec_seq, rid));
            continue;
        }
        // The stream position the transaction holds (if it is a row of a
        // delegation stream): the record fills it, so the stream's later
        // rows the drop keeps land contiguous.
        if let Some(row) = row.as_ref().filter(|row| row.gen != 0) {
            out.fills.push((row.gen, row.idx));
        }
        let placeholder = placeholder_keys(&t, &keys);
        let head_epoch = super::local::get_journal_tx_head(tx, meta, t.first)?.map(|h| h.epoch);
        match rolled_back_ident(head_epoch, t.first, &records) {
            Some(ident) => {
                let rid = rid.or_else(|| spec::completed_rid(&records));
                out.idents.push((ident, rid));
                let last = spec::named_last(&records).map_or(t.last, |(_, last)| last);
                if last > ident.1 {
                    out.spans.push((ident, last));
                }
            }
            // A captured transaction (it has before-images) has its head;
            // one without cannot be named to the members, which keep their
            // copy of it. Said, counted, never silent.
            None => {
                out.unidentified += 1;
                tracing::warn!(
                    first = t.first,
                    "a transaction the drop rolls back has no journal head: \
                     members cannot be told to retract it"
                );
            }
        }
        let origin = spec::row_keys_and_origin(tx, meta, spec_seq)?
            .map(|row| row.origin)
            .unwrap_or(spec_seq);
        let origin = match rid.or_else(|| spec::completed_rid(&records)) {
            Some(rid) => spec::place_if_taken_back(tx, meta, rid, origin)?,
            None => origin,
        };
        if is_seed {
            out.seeds.push((t, spec_seq, origin));
        } else {
            out.dependents.push((spec_seq, origin, placeholder));
        }
    }
    Ok(out)
}

/// Whether `tx` writes or reads the content of an inode of `lost` (the
/// damaged file, and any file a write of it was copied into): a manifest of
/// it whatever the manifest says (these are data ops on the damaged file;
/// narrowing them to the chunks they name is a later refinement), or a
/// size change of it. A write naming a lost chunk of another inode copies
/// the damage there: that inode joins `lost`.
///
/// A row this does not select is redone in place: its journal row, `completed`
/// row, rid and answer are kept, so it can have been acknowledged and stays
/// so. If it was told in doubt and lands when the drop releases it, that is
/// the operator's action, as a queued replay's landing is (`redone_rids`
/// exempts it from the late-landing check). A kept in-doubt create keeps its
/// inode allocated: a requester's retry under a new rid allocates afresh.
fn needs_lost_content(tx: &Tx, lost: &mut HashSet<Ino>, missing: &BTreeSet<ChunkHash>) -> bool {
    let mut needs = false;
    for (_, rec) in &tx.rows {
        match rec {
            LogRecord::WriteManifest { ino, manifest, .. } => {
                if lost.contains(ino) {
                    needs = true;
                } else if matches!(
                    Manifest::decode(manifest),
                    Ok(Manifest { chunks: ChunkInfo::Inline(chunks), .. })
                        if chunks.values().any(|h| missing.contains(h))
                ) {
                    lost.insert(*ino);
                    needs = true;
                }
            }
            LogRecord::Setattr {
                ino, size: Some(_), ..
            } if lost.contains(ino) => needs = true,
            _ => {}
        }
    }
    needs
}

/// The class of a stream holder's `DropHeld` row (ADR-59 part B, D1), and of
/// the `Refused` rows its apply journals into the stream: the archive's, since
/// the drop takes effect when the log carries the record (D4), at the
/// stream's own configuration, the generation's
/// `DelegateNodeGroup` version as the journaling transaction reads it (0: no
/// group, `Meta::finish_local`). Not the lease's: a deposed root decides the
/// drop of its own sticky stream holding no lease, and a stream row journaled
/// with no lease is the delegate's (`row_version_matches_config`,
/// `far-root-writes-paused+lost-chunk` seed 435: the core's archive class at
/// the lease version it last held).
fn stream_drop_class() -> journal::PendingClassGuard {
    journal::PendingClass::set_stream_version(crate::store::local::RowCommit::ARCHIVE)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The rows of a named transaction without a spec entry are removed by hand, and its
    /// outcome with them: the log never had it.
    #[test]
    fn a_leftover_that_a_drop_removes_does_not_count_as_shipped() {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_node_prefix(1).unwrap();
        meta.set_holder_epoch(1);
        let rid = |seq| crate::rid::Rid {
            node: 1,
            incarnation: 1,
            seq,
        };
        let mut firsts = Vec::new();
        for seq in [7, 8] {
            firsts.push(meta.journal_tip().unwrap() + 1);
            let create = crate::mutate::MutateOp::Create {
                parent: 1,
                name: format!("f{seq}"),
                ino: 100 + seq,
                mode: 0o644,
                uid: 0,
                gid: 0,
            };
            crate::mutate::execute(&meta, &create, Some(rid(seq))).unwrap();
        }
        let mut tx = meta.db.write_tx();
        let mut row = local::get_journal_tx(&tx, &meta, firsts[0])
            .unwrap()
            .unwrap();
        row.spec_seq = None;
        local::put_journal_tx(&mut tx, &meta, firsts[0], &row).unwrap();
        let staged = UsageTracker::staging();
        let named = [(1, firsts[0])];
        let (left, _) = strand_named_leftovers(&mut tx, &meta, &staged, &named).unwrap();
        assert_eq!(left, 1);
        let outcome = |seq| crate::store::inbox::completed_outcome_tx(&tx, &meta, rid(seq));
        assert_eq!(outcome(7).unwrap(), None);
        assert!(outcome(8).unwrap().is_some(), "not named");
    }

    /// The version before wrote a plan without the time.
    #[test]
    fn a_drop_that_an_older_version_decided_is_refused_at_the_start() {
        let dir = tempfile::tempdir().unwrap();
        let plan = DropPlan {
            jseq: 7,
            named_firsts: vec![3, 4],
            at_unix: 1,
            ..DropPlan::default()
        };
        let new = postcard::to_allocvec(&plan).unwrap();
        // (Written by that version, for a drop of three transactions.)
        let old = crate::store::facts::tests::from_hex(
            "090100000160cab5f9ced81f5890d6c6daee6ad18f28e5b9388a7241e3dc79b7e9723a98ec\
             03010301050107020101070101080001020002030400000000000000",
        );
        for (stored, opens) in [(&new, true), (&old, false)] {
            let meta = Meta::open(dir.path()).unwrap();
            let mut tx = meta.db.write_tx();
            tx.insert(&meta.local, drop_plan_key(100), stored.clone());
            tx.commit().unwrap();
            drop(meta);
            let rows = || -> Vec<(Vec<u8>, Vec<u8>)> {
                let db = fjall::SingleWriterTxDatabase::builder(dir.path())
                    .open()
                    .unwrap();
                let local = db.keyspace("local", Default::default).unwrap();
                let rows = db.read_tx().iter(&local).map(|guard| {
                    let (k, v) = guard.into_inner().unwrap();
                    (k.to_vec(), v.to_vec())
                });
                rows.collect()
            };
            let before = rows();
            let reopened = Meta::open(dir.path()).map(drop);
            if opens {
                reopened.unwrap();
            } else {
                let why = reopened.unwrap_err().to_string();
                assert!(
                    why.contains("`repair drop-held` of inode(s) [100]"),
                    "{why}"
                );
                assert_eq!(rows(), before, "nothing was changed");
            }
        }
    }

    #[test]
    fn a_rolled_back_transaction_is_named_by_its_tail_or_its_place() {
        let recs = [LogRecord::Completed {
            rid: crate::rid::Rid {
                node: 1,
                incarnation: 1,
                seq: 1,
            },
        }];
        assert_eq!(rolled_back_ident(Some(3), 7, &recs), Some((3, 7)));
        let tail = [
            LogRecord::TailOf {
                epoch: 1,
                jseq: 4,
                last: 4,
            },
            recs[0].clone(),
        ];
        assert_eq!(rolled_back_ident(Some(3), 7, &tail), Some((1, 4)));
        assert_eq!(rolled_back_ident(None, 7, &recs), None, "no head: no name");
    }

    #[test]
    fn a_hole_replaces_each_lost_chunk() {
        let a = ChunkHash::of(b"a");
        let b = ChunkHash::of(b"b");
        let chunks = BTreeMap::from([(0u64, a), (1u64, b)]);
        let m = Manifest {
            layout: replicix_chunkfmt::ChunkLayout::new(4),
            file_len: 8,
            chunks: ChunkInfo::Inline(chunks),
        }
        .encode();
        assert!(names_any(&m, &BTreeSet::from([b])));
        assert!(!names_any(&m, &BTreeSet::from([ChunkHash::of(b"c")])));
        let clean = sanitize_manifest(&m, &BTreeSet::from([b])).unwrap();
        let clean = Manifest::decode(&clean).unwrap();
        assert_eq!(clean.file_len, 8);
        assert_eq!(clean.chunks, ChunkInfo::Inline(BTreeMap::from([(0u64, a)])));
        assert!(names_any(b"not a manifest", &BTreeSet::from([a])));
    }

    /// While a pass records a loss, another one records a second loss, or a
    /// writer enrolls the lost chunk: the count matches the records, and a chunk
    /// that was enrolled is not recorded.
    #[test]
    fn a_loss_is_recorded_whole_whatever_comes_in_between() {
        let (first, second) = (ChunkHash::of(b"first"), ChunkHash::of(b"second"));
        type Other = fn(&Meta, ChunkHash, ChunkHash);
        let another_pass: Other = |meta, _, second| {
            meta.note_unrecoverable_chunks(&[(second, 7)], false)
                .unwrap()
        };
        let a_writer: Other = |meta, first, _| meta.add_pending_upload(&first, 7).unwrap();
        for (other, recorded) in [
            (another_pass, vec![first, second]),
            (a_writer, vec![second]),
        ] {
            let meta = Meta::open_in_memory().unwrap();
            meta.add_pending_uploads(&[first, second], 7).unwrap();
            let is_writer = recorded.len() == 1;
            let missing = [(first, 7), (second, 7)];
            let missing = if is_writer {
                &missing[..]
            } else {
                &missing[..1]
            };
            std::thread::scope(|threads| {
                let (done, waits) = std::sync::mpsc::channel();
                let started = std::cell::Cell::new(false);
                let is_here = |_: &ChunkHash| {
                    if !started.replace(true) {
                        let (meta, done) = (&meta, done.clone());
                        threads.spawn(move || {
                            other(meta, first, second);
                            let _ = done.send(());
                        });
                        // (It waits for the pass's transaction, or is through.)
                        let _ = waits.recv_timeout(std::time::Duration::from_millis(500));
                    }
                    false
                };
                meta.note_lost_chunks(missing, false, &is_here).unwrap();
            });
            let r = meta.db.read_tx();
            let count = counter_get(&r, &meta.local, KV_POISONED_COUNT).unwrap();
            assert_eq!(count, recorded.len() as u64, "a writer: {is_writer}");
            let lost = read_poisoned(&r, &meta).unwrap();
            let wanted: BTreeSet<ChunkHash> = recorded.into_iter().collect();
            assert!(lost[&7].iter().eq(&wanted), "{lost:?}");
        }
    }

    /// A count that is off hides a recorded loss: the next pass corrects it,
    /// also if it finds the same losses.
    #[test]
    fn a_pass_corrects_the_count_of_recorded_losses() {
        let meta = Meta::open_in_memory().unwrap();
        let hash = ChunkHash::of(b"lost");
        meta.add_pending_upload(&hash, 7).unwrap();
        meta.note_unrecoverable_chunks(&[(hash, 7)], true).unwrap();
        let mut tx = meta.db.write_tx();
        counter_set_tx(&mut tx, &meta.local, KV_POISONED_COUNT, 0);
        tx.commit().unwrap();
        assert!(meta.unrecoverable_chunks().unwrap().is_empty());
        meta.note_unrecoverable_chunks(&[(hash, 7)], true).unwrap();
        assert_eq!(meta.unrecoverable_chunks().unwrap().len(), 1);
    }

    /// A drop ends the wait for the chunk list of a row that it takes back. Each
    /// other wait stays, whether or not something here still names the list.
    #[test]
    fn a_drop_ends_only_the_waits_for_lists_of_rows_it_took_back() {
        use super::super::misc;
        use crate::MetaStore;
        #[derive(Debug, Clone, Copy)]
        enum Step {
            /// A row of another node that names this list.
            Adopt(&'static str),
            /// The rows so far reach the log, their lists uploaded. They are checked
            /// again there (`recheck_records`), and the lists are not at hand.
            Ship,
            Decide,
            /// The upload of this list is through.
            Upload(&'static str),
            /// A replay that names this list is queued.
            Queue(&'static str),
        }
        use Step::*;
        let rid = |seq| crate::rid::Rid {
            node: 1,
            incarnation: 1,
            seq,
        };
        // (Steps, whether an op in flight names the lost list, the waits left.)
        type Case = (&'static [Step], bool, &'static [&'static str]);
        let cases: [Case; 11] = [
            (&[Adopt("lost"), Decide], false, &[]),
            (&[Adopt("lost"), Adopt("other"), Decide], false, &[]),
            // The row in the log is what the file falls back to, or an older one.
            (&[Adopt("a"), Ship, Adopt("lost"), Decide], false, &["a"]),
            (
                &[Adopt("a"), Adopt("b"), Ship, Adopt("lost"), Decide],
                false,
                &["a", "b"],
            ),
            (
                &[Adopt("a"), Ship, Adopt("lost"), Adopt("a"), Decide],
                false,
                &["a"],
            ),
            // The lost list keeps its pending row, and so its wait.
            (&[Adopt("lost"), Decide], true, &["lost"]),
            // Given up, although the row in the log names it too.
            (&[Adopt("lost"), Ship, Adopt("lost"), Decide], false, &[]),
            // The lost list turned up. The row in the log still needs it, or none.
            (
                &[Adopt("lost"), Ship, Adopt("lost"), Decide, Upload("lost")],
                false,
                &["lost"],
            ),
            (&[Adopt("lost"), Decide, Upload("lost")], false, &[]),
            // Lists of dropped rows that came again since the decision. (Nobody
            // can tell whether they name the lost one, which stays too.)
            (
                &[Adopt("lost"), Adopt("a"), Decide, Adopt("a"), Adopt("b")],
                false,
                &["a", "b", "lost"],
            ),
            (
                &[Adopt("lost"), Adopt("a"), Decide, Queue("a")],
                false,
                &["a", "lost"],
            ),
        ];
        for (steps, in_flight, left) in cases {
            let meta = Meta::open_in_memory().unwrap();
            meta.set_holder_epoch(1);
            let root = constellation_fs_core::types::ROOT_INO;
            let ino = meta.create(root, "f", 0o644, 0, 0).unwrap().ino;
            let list = |name: &str| ChunkHash::of(name.as_bytes());
            let naming = |name| {
                Manifest {
                    layout: replicix_chunkfmt::ChunkLayout::new(4096),
                    file_len: 40_960,
                    chunks: ChunkInfo::Spilled(list(name)),
                }
                .encode()
            };
            let (no, sessions) = (|_| false, LiveSessions::default());
            let live = |hash: &ChunkHash| match in_flight && *hash == list("lost") {
                true => vec![rid(8)],
                false => Vec::new(),
            };
            for step in steps {
                match *step {
                    Adopt(name) => {
                        let row = LogRecord::WriteManifest {
                            ino,
                            base_manifest: None,
                            manifest: naming(name),
                            size: 40_960,
                            time_ns: 1,
                            mtime_ns: 1,
                        };
                        meta.apply_adopted_records(&[row], None).unwrap();
                    }
                    Ship => {
                        let lists = meta.adopted_spills().unwrap();
                        let mut tx = meta.db.write_tx();
                        for (ino, blob) in &lists {
                            tx.remove(&meta.local, adopted_spill_key(*ino, blob));
                            misc::remove_pending_row_tx(&mut tx, &meta, blob, *ino);
                        }
                        tx.commit().unwrap();
                        let rows = meta.take_shippable(usize::MAX).unwrap();
                        let seqs: Vec<u64> = rows.iter().map(|(seq, _)| *seq).collect();
                        let writes = rows.iter().map(|(_, row)| row.manifests().count());
                        assert_eq!(writes.sum::<usize>(), lists.len());
                        meta.ack_journal_rows_at(&seqs, 1).unwrap();
                        let mut tx = meta.db.write_tx();
                        for (ino, blob) in &lists {
                            misc::add_pending_claim_tx(&mut tx, &meta, blob, *ino).unwrap();
                            mark_adopted_spill_tx(&mut tx, &meta, *ino, blob).unwrap();
                        }
                        tx.commit().unwrap();
                    }
                    Decide => {
                        meta.note_unrecoverable_chunks(&[(list("lost"), ino)], false)
                            .unwrap();
                        let decided = meta
                            .drop_held_knowing(ino, 1, false, None, &no, &live, &sessions, true)
                            .unwrap();
                        assert!(decided.pending.is_some(), "{decided:?}");
                    }
                    Upload(name) => {
                        let mut tx = meta.db.write_tx();
                        misc::remove_pending_row_tx(&mut tx, &meta, &list(name), ino);
                        tx.commit().unwrap();
                    }
                    Queue(name) => {
                        let write = MutateOp::SetManifest {
                            ino,
                            base_manifest: None,
                            manifest: naming(name),
                            size: 40_960,
                            mtime_ns: None,
                            ctime_ns: None,
                        };
                        meta.queue_replay(rid(9), &write, &Default::default())
                            .unwrap();
                    }
                }
            }
            meta.drop_held_apply(ino, 1, &no, &live, &sessions, true)
                .unwrap();
            let found: BTreeSet<_> = meta.adopted_spills().unwrap().into_iter().collect();
            let wanted: BTreeSet<_> = left.iter().map(|name| (ino, list(name))).collect();
            assert_eq!(found, wanted, "{steps:?}, in flight: {in_flight}");
        }
    }

    /// The mark of a row that a drop gives up ends with the drop: cancelled, or
    /// applied while an op in flight keeps the row.
    #[test]
    fn a_given_up_row_is_marked_only_while_its_drop_waits() {
        use crate::MetaStore;
        use constellation_fs_core::types::ROOT_INO;
        let live = crate::rid::Rid {
            node: 9,
            incarnation: 1,
            seq: 1,
        };
        for cancelled in [true, false] {
            let meta = Meta::open_in_memory().unwrap();
            meta.set_holder_epoch(1);
            let ino = meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
            let hash = ChunkHash::of(b"lost");
            let manifest = Manifest {
                layout: replicix_chunkfmt::ChunkLayout::new(4096),
                file_len: 7,
                chunks: ChunkInfo::Inline(BTreeMap::from([(0u64, hash)])),
            }
            .encode();
            meta.set_manifest_dirty(ino, None, &manifest, 7, None, None, &[hash])
                .unwrap();
            meta.note_unrecoverable_chunks(&[(hash, ino)], false)
                .unwrap();
            let marked =
                || super::super::misc::is_given_up(&meta.db.read_tx(), &meta, &hash, ino).unwrap();
            let (no, sessions) = (|_| false, LiveSessions::default());
            let decided = meta
                .drop_held_knowing(ino, 1, false, None, &no, &|_| Vec::new(), &sessions, true)
                .unwrap();
            assert!(decided.pending.is_some() && marked());
            if cancelled {
                meta.drop_held_cancel(ino).unwrap();
            } else {
                let applied = meta
                    .drop_held_apply(ino, 1, &no, &|_| vec![live], &sessions, true)
                    .unwrap();
                assert_eq!(applied.kept_pending, vec![hash]);
            }
            assert!(!marked(), "cancelled {cancelled}");
            assert_eq!(meta.pending_uploads().unwrap(), vec![(hash, ino)]);
        }
    }

    /// ADR-58 C1: a refusal journaled without observed keys (a settle's
    /// `ABANDONED`) ships past a held transaction on the very keys an
    /// errno refusal of the same op would have observed, which stays held.
    #[test]
    fn a_refusal_without_observed_keys_ships_past_a_held_transaction() {
        use crate::mutate::MutateOp;
        use crate::rid::Rid;
        use crate::MetaStore;
        use constellation_fs_core::types::ROOT_INO;
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        let f0 = meta.create(ROOT_INO, "f0", 0o644, 0, 0).unwrap().ino;
        let shipped = |segment: u64| -> Vec<LogRecord> {
            let rows = meta.take_shippable(usize::MAX).unwrap();
            let seqs: Vec<u64> = rows.iter().map(|(s, _)| *s).collect();
            if !seqs.is_empty() {
                meta.ack_journal_rows_at(&seqs, segment).unwrap();
            }
            rows.into_iter().map(|(_, r)| r).collect()
        };
        shipped(1);
        // A seed write whose chunk is lost, and a dependent on the same ino.
        let hash = ChunkHash::of(b"lost");
        let manifest = Manifest {
            layout: replicix_chunkfmt::ChunkLayout::new(4096),
            file_len: 7,
            chunks: ChunkInfo::Inline(BTreeMap::from([(0u64, hash)])),
        }
        .encode();
        meta.set_manifest_dirty(f0, None, &manifest, 7, None, None, &[hash])
            .unwrap();
        meta.note_unrecoverable_chunks(&[(hash, f0)], false)
            .unwrap();
        crate::mutate::execute(
            &meta,
            &MutateOp::Setattr {
                ino: f0,
                mode: Some(0o600),
                uid: None,
                gid: None,
                size: None,
                atime_ns: None,
                mtime_ns: None,
            },
            None,
        )
        .unwrap();
        let rid = |seq| Rid {
            node: 9,
            incarnation: 1,
            seq,
        };
        let op = MutateOp::Link {
            ino: f0,
            parent: ROOT_INO,
            name: "f0".into(),
        };
        let refusals = |rows: &[LogRecord]| {
            rows.iter()
                .filter(|r| matches!(r, LogRecord::Refused { .. }))
                .count()
        };
        // An errno refusal that observed the held keys stays held.
        meta.journal_refusal(rid(1), constellation_types::Code::Exists, Some(&op))
            .unwrap();
        assert_eq!(refusals(&shipped(2)), 0, "an errno refusal waits");
        // A refusal without observed keys (`ABANDONED`) ships.
        meta.journal_refusal(rid(2), constellation_types::Code::Canceled, None)
            .unwrap();
        let rows = shipped(3);
        assert!(
            rows.iter().any(|r| matches!(
                r,
                LogRecord::Refused { rid: r, .. } if *r == rid(2)
            )),
            "the settle's refusal ships past the held transaction: {rows:?}"
        );
        assert!(!rows.iter().any(|r| matches!(
            r,
            LogRecord::Refused { rid: r, .. } if *r == rid(1)
        )));
    }

    /// ADR-55 (M3): a stream's index order is an exclusive key of the ship
    /// plan. A held row of delegation stream `gen` holds every later row of
    /// `gen` too, though they touch other keys: shipping index 3 ahead of a
    /// held index 2 leaves a hole in the log's stream, and the successor's
    /// cursor, raised to the highest index it saw, skips the re-streamed
    /// row for good. Fails on the parent: the plan shipped index 3.
    #[test]
    fn a_held_stream_row_holds_the_later_rows_of_its_stream() {
        use crate::mutate::MutateOp;
        use crate::MetaStore;
        use constellation_fs_core::types::ROOT_INO;
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        let files: Vec<Ino> = (1..=3)
            .map(|i| {
                meta.create(ROOT_INO, &format!("f{i}"), 0o644, 0, 0)
                    .unwrap()
                    .ino
            })
            .collect();
        let shipped = |segment: u64| -> Vec<LogRecord> {
            let rows = meta.take_shippable(usize::MAX).unwrap();
            let seqs: Vec<u64> = rows.iter().map(|(s, _)| *s).collect();
            if !seqs.is_empty() {
                meta.ack_journal_rows_at(&seqs, segment).unwrap();
            }
            rows.into_iter().map(|(_, r)| r).collect()
        };
        shipped(1);
        let gen = (1u64 << 32) | 1;
        let setattr = |ino: Ino, mode: u32| MutateOp::Setattr {
            ino,
            mode: Some(mode),
            uid: None,
            gid: None,
            size: None,
            atime_ns: None,
            mtime_ns: None,
        };
        let run = |op: &MutateOp| {
            let _g = journal::PendingDelegate::set(gen, None, crate::session::Position::ZERO);
            crate::mutate::execute(&meta, op, None).unwrap();
        };
        // Index 1 ships; index 2 is a seed whose chunk is lost; index 3 is on
        // another file.
        run(&setattr(files[0], 0o600));
        let hash = ChunkHash::of(b"lost");
        let manifest = Manifest {
            layout: replicix_chunkfmt::ChunkLayout::new(4096),
            file_len: 7,
            chunks: ChunkInfo::Inline(BTreeMap::from([(0u64, hash)])),
        }
        .encode();
        {
            let _g = journal::PendingDelegate::set_without_op(gen, crate::session::Position::ZERO);
            meta.set_manifest_dirty(files[1], None, &manifest, 7, None, None, &[hash])
                .unwrap();
        }
        run(&setattr(files[2], 0o600));
        assert_eq!(meta.delegate_idx(gen).unwrap(), 3);
        meta.note_unrecoverable_chunks(&[(hash, files[1])], false)
            .unwrap();
        shipped(2);
        let left: Vec<u64> = meta
            .delegate_rows_for_audit(gen)
            .unwrap()
            .into_iter()
            .map(|(idx, ..)| idx)
            .collect();
        assert_eq!(
            left,
            vec![2, 3],
            "index 3 shipped ahead of the held index 2: a hole in the log's stream"
        );
        // Released: the rest ships, in order.
        meta.note_unrecoverable_chunks(&[], true).unwrap();
        meta.cancel_pending_upload(&hash, files[1]).unwrap();
        shipped(3);
        assert!(meta.delegate_rows_for_audit(gen).unwrap().is_empty());
    }

    /// A row of another stream whose `deps` name a row that stays, stays with
    /// it, though the two share no key, and so does what rests on that one; a
    /// row that names an earlier index, or none, ships. Without it the log had
    /// the effect and not the cause.
    #[test]
    fn a_row_that_names_a_held_row_of_another_stream_is_held_with_it() {
        use crate::session::Position;
        use crate::MetaStore;
        use constellation_fs_core::types::ROOT_INO;
        const FAR: u64 = (1 << 32) | 1;
        for lost in [true, false] {
            let meta = Meta::open_in_memory().unwrap();
            meta.set_holder_epoch(1);
            let file = meta.create(ROOT_INO, "data", 0o644, 0, 0).unwrap().ino;
            let ship = |segment: u64| {
                let rows = meta.take_shippable(usize::MAX).unwrap();
                let seqs: Vec<u64> = rows.iter().map(|(s, _)| *s).collect();
                meta.ack_journal_rows_at(&seqs, segment).unwrap();
            };
            ship(1);
            // Index 1 of the stream ships, index 2 names the chunk.
            let mkdir = |n: u64| LogRecord::Mkdir {
                parent: ROOT_INO,
                name: format!("d{n}"),
                ino: (n << 40) | 1,
                mode: 0o755,
                uid: 0,
                gid: 0,
                time_ns: 5,
            };
            let append = |gen: u64, idx: u64, deps: &[(u64, u64)]| {
                let mut at = Position::ZERO;
                for (gen, idx) in deps {
                    assert!(at.streams.raise(*gen, *idx));
                }
                assert!(meta
                    .apply_delegate_tx(&[mkdir(gen & 0xff)], None, gen, idx, at)
                    .unwrap());
            };
            {
                let _g = journal::PendingDelegate::set_without_op(FAR, Position::ZERO);
                meta.mkdir(ROOT_INO, "first", 0o755, 0, 0).unwrap();
            }
            let hash = ChunkHash::of(b"content");
            let manifest = Manifest {
                layout: replicix_chunkfmt::ChunkLayout::new(4096),
                file_len: 7,
                chunks: ChunkInfo::Inline(BTreeMap::from([(0u64, hash)])),
            }
            .encode();
            {
                let _g = journal::PendingDelegate::set_without_op(FAR, Position::ZERO);
                meta.set_manifest_dirty(file, None, &manifest, 7, None, None, &[hash])
                    .unwrap();
            }
            append(FAR + 1, 1, &[(FAR, 2)]);
            append(FAR + 2, 1, &[(FAR + 1, 1)]);
            append(FAR + 3, 1, &[(FAR, 1)]);
            append(FAR + 4, 1, &[]);
            if lost {
                meta.note_unrecoverable_chunks(&[(hash, file)], false)
                    .unwrap();
            }
            ship(2);
            let left = |gen: u64| -> Vec<u64> {
                let rows = meta.delegate_rows_for_audit(gen).unwrap();
                rows.into_iter().map(|(idx, ..)| idx).collect()
            };
            assert_eq!(left(FAR), [2], "premise: the row that names it stays");
            assert_eq!(left(FAR + 1), [1], "lost {lost}: shipped without its cause");
            assert_eq!(left(FAR + 2), [1], "lost {lost}: shipped without its cause");
            assert!(left(FAR + 3).is_empty(), "lost {lost}: names a shipped row");
            assert!(left(FAR + 4).is_empty(), "lost {lost}: names nothing");
            // The chunk is there: all of it ships.
            meta.note_unrecoverable_chunks(&[], true).unwrap();
            meta.cancel_pending_upload(&hash, file).unwrap();
            ship(3);
            assert!((0..3).all(|n| left(FAR + n).is_empty()), "lost {lost}");
        }
    }

    /// ADR-59 part B (drop contiguity, option (a)): a drop that rolls back
    /// rows of a delegation stream fills each of their indices with the
    /// `DropHeld` record's no-op row, so the rows of the stream it keeps land
    /// contiguous behind it. The root's own stream (the sim's
    /// `far-placement+lost-chunk` 96, `far-root-writes+lost-chunk` 557, ...):
    /// index 2 is the seed (its chunk is lost), index 3 changes the file's
    /// mode (redone in place: it does not need the lost bytes), index 4
    /// truncates it (rolled back: it does), index 5 is on another file. The
    /// log then carries index 1, the record (fills 2 and 4), then 3 and 5;
    /// a replica's index of the stream reaches 2 at the record and 5 at the
    /// last row, the fill at 4 counting once 3 is there (the 956 shape).
    /// Fails on the parent (no fills: the log skips 2 and 4).
    #[test]
    fn a_drop_fills_the_stream_indices_it_rolls_back() {
        use crate::mutate::MutateOp;
        use crate::MetaStore;
        use constellation_fs_core::types::ROOT_INO;
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        let replica = Meta::open_in_memory().unwrap();
        replica.set_node_prefix(2).unwrap();
        let files: Vec<Ino> = (1..=3)
            .map(|i| {
                meta.create(ROOT_INO, &format!("f{i}"), 0o644, 0, 0)
                    .unwrap()
                    .ino
            })
            .collect();
        let gen = (1u64 << 32) | 1;
        // Ship what the plan releases, into the replica as a segment; the
        // stream positions the log carries, in order.
        let positions = std::cell::RefCell::new(Vec::<u64>::new());
        let next_seq = std::cell::Cell::new(1u64);
        let ship = || -> Vec<LogRecord> {
            let rows = meta.take_shippable(usize::MAX).unwrap();
            if rows.is_empty() {
                return Vec::new();
            }
            let seqs: Vec<u64> = rows.iter().map(|(s, _)| *s).collect();
            let origins = meta.journal_origins(&seqs).unwrap();
            let records: Vec<LogRecord> = rows.into_iter().map(|(_, r)| r).collect();
            let seq = next_seq.get();
            next_seq.set(seq + 1);
            replica
                .apply_segment_rows(
                    seq,
                    1,
                    *seqs.iter().max().unwrap(),
                    &seqs,
                    &origins,
                    &records,
                    &Default::default(),
                )
                .unwrap();
            meta.ack_journal_rows_at(&seqs, seq).unwrap();
            let mut p = positions.borrow_mut();
            p.extend(origins.iter().filter(|(g, _)| *g == gen).map(|(_, i)| *i));
            for rec in &records {
                p.extend(
                    rec.stream_fills()
                        .iter()
                        .filter(|(g, _)| *g == gen)
                        .map(|(_, i)| *i),
                );
            }
            records
        };
        ship();
        let setattr = |ino: Ino, mode: Option<u32>, size: Option<u64>| MutateOp::Setattr {
            ino,
            mode,
            uid: None,
            gid: None,
            size,
            atime_ns: None,
            mtime_ns: None,
        };
        let run = |op: &MutateOp| {
            let _g = journal::PendingDelegate::set(gen, None, crate::session::Position::ZERO);
            crate::mutate::execute(&meta, op, None).unwrap();
        };
        run(&setattr(files[0], Some(0o600), None));
        let hash = ChunkHash::of(b"lost");
        let manifest = Manifest {
            layout: replicix_chunkfmt::ChunkLayout::new(4096),
            file_len: 7,
            chunks: ChunkInfo::Inline(BTreeMap::from([(0u64, hash)])),
        }
        .encode();
        {
            let _g = journal::PendingDelegate::set_without_op(gen, crate::session::Position::ZERO);
            meta.set_manifest_dirty(files[1], None, &manifest, 7, None, None, &[hash])
                .unwrap();
        }
        run(&setattr(files[1], Some(0o600), None));
        run(&setattr(files[1], None, Some(3)));
        run(&setattr(files[2], Some(0o600), None));
        assert_eq!(meta.delegate_idx(gen).unwrap(), 5);
        meta.note_unrecoverable_chunks(&[(hash, files[1])], false)
            .unwrap();
        ship();
        assert_eq!(
            *positions.borrow(),
            vec![1, 1], // the change and its outcome
            "only index 1 ships ahead of the seed"
        );
        let none = |_: crate::rid::Rid| false;
        let no_ops = |_: &ChunkHash| Vec::new();
        let sessions = LiveSessions::default();
        let decided = meta
            .drop_held_knowing(files[1], 0, false, None, &none, &no_ops, &sessions, true)
            .unwrap();
        assert!(decided.pending.is_some(), "{decided:?}");
        // The decision ships alone: the record, with its fills.
        let records = ship();
        assert!(
            records
                .iter()
                .any(|r| matches!(r, LogRecord::DropHeld { .. })),
            "{records:?}"
        );
        positions.borrow_mut().dedup();
        assert_eq!(*positions.borrow(), vec![1, 2, 4]);
        assert_eq!(
            replica.log_stream_idx(gen).unwrap(),
            2,
            "the fill at 4 waits for index 3"
        );
        meta.drop_held_apply(files[1], 0, &none, &no_ops, &sessions, true)
            .unwrap();
        ship();
        positions.borrow_mut().dedup();
        assert_eq!(*positions.borrow(), vec![1, 2, 4, 3, 5]);
        assert!(meta.delegate_rows_for_audit(gen).unwrap().is_empty());
        // Every index of the stream is in the log, once.
        let mut sorted = positions.borrow().clone();
        sorted.sort_unstable();
        assert_eq!(sorted, vec![1, 2, 3, 4, 5]);
        assert_eq!(replica.log_stream_idx(gen).unwrap(), 5);
        // The dropper's own count of the log's index.
        assert_eq!(meta.log_stream_idx(gen).unwrap(), 5);
    }

    /// ADR-60 (claim = release): a stream's release row ships after every
    /// lower row of its stream. Row 2 seeds a poisoned chunk, so rows 2 and 3
    /// are held; the release row (4) is held behind them though it touches
    /// no namespace key, and ships only after the drop frees row 3.
    #[test]
    fn a_release_row_stays_behind_a_held_row_of_its_stream() {
        use crate::mutate::MutateOp;
        use crate::MetaStore;
        use constellation_fs_core::types::ROOT_INO;
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        let files: Vec<Ino> = (1..=3)
            .map(|i| {
                meta.create(ROOT_INO, &format!("f{i}"), 0o644, 0, 0)
                    .unwrap()
                    .ino
            })
            .collect();
        let gen = (1u64 << 32) | 1;
        let order = std::cell::RefCell::new(Vec::<u64>::new());
        let ship = || {
            let rows = meta.take_shippable(usize::MAX).unwrap();
            if rows.is_empty() {
                return;
            }
            let seqs: Vec<u64> = rows.iter().map(|(s, _)| *s).collect();
            let origins = meta.journal_origins(&seqs).unwrap();
            order
                .borrow_mut()
                .extend(origins.iter().filter(|(g, _)| *g == gen).map(|(_, i)| *i));
            meta.ack_journal_rows_at(&seqs, 1).unwrap();
        };
        ship();
        let setattr = |ino: Ino| MutateOp::Setattr {
            ino,
            mode: Some(0o600),
            uid: None,
            gid: None,
            size: None,
            atime_ns: None,
            mtime_ns: None,
        };
        {
            let _g = journal::PendingDelegate::set(gen, None, crate::session::Position::ZERO);
            crate::mutate::execute(&meta, &setattr(files[0]), None).unwrap();
        }
        let hash = ChunkHash::of(b"lost");
        let manifest = Manifest {
            layout: replicix_chunkfmt::ChunkLayout::new(4096),
            file_len: 7,
            chunks: ChunkInfo::Inline(BTreeMap::from([(0u64, hash)])),
        }
        .encode();
        {
            let _g = journal::PendingDelegate::set_without_op(gen, crate::session::Position::ZERO);
            meta.set_manifest_dirty(files[1], None, &manifest, 7, None, None, &[hash])
                .unwrap();
        }
        {
            let _g = journal::PendingDelegate::set(gen, None, crate::session::Position::ZERO);
            crate::mutate::execute(&meta, &setattr(files[2]), None).unwrap();
        }
        let released = meta
            .delegate_release(
                &[LogRecord::StreamReleased {
                    node: 1,
                    gen,
                    through: 3,
                }],
                gen,
                crate::session::Position::ZERO,
            )
            .unwrap();
        assert_eq!(released, 4);
        meta.note_unrecoverable_chunks(&[(hash, files[1])], false)
            .unwrap();
        ship();
        assert_eq!(
            *order.borrow(),
            vec![1, 1], // the change and its outcome
            "only row 1 ships ahead of the seed"
        );
        let held: Vec<u64> = meta.journal_held_back().unwrap().into_iter().collect();
        let held_idx: Vec<u64> = meta
            .journal_origins(&held)
            .unwrap()
            .into_iter()
            .filter(|(g, _)| *g == gen)
            .map(|(_, i)| i)
            .collect();
        assert!(
            held_idx.contains(&4),
            "the release row is held: {held_idx:?}"
        );
        let none = |_: crate::rid::Rid| false;
        let no_ops = |_: &ChunkHash| Vec::new();
        let sessions = LiveSessions::default();
        let decided = meta
            .drop_held_knowing(files[1], 0, false, None, &none, &no_ops, &sessions, true)
            .unwrap();
        assert!(decided.pending.is_some(), "{decided:?}");
        ship();
        meta.drop_held_apply(files[1], 0, &none, &no_ops, &sessions, true)
            .unwrap();
        ship();
        let order = order.borrow();
        let at = |i: u64| order.iter().position(|x| *x == i);
        assert!(
            at(3).unwrap() < at(4).expect("the release row shipped"),
            "{order:?}"
        );
    }

    /// ADR-59 part B (drop contiguity), review SHOULD-3: a fill is the retire
    /// key of a delegate's own outstanding row. The root's drop rolled back
    /// its append of the delegate's row 2 (a dependent that needs the lost
    /// bytes) and the log carries the record there: the delegate, applying
    /// the record's segment, strands its own row 2 quietly (the root's queue
    /// owns the replay or the refusal), its rid's completion with it, and
    /// keeps row 1. Fails on the parent: row 2 stayed outstanding for good,
    /// with its `completed` entry, under a log index that passed it.
    #[test]
    fn a_fill_retires_the_delegates_own_row_at_its_position() {
        use crate::mutate::MutateOp;
        use crate::MetaStore;
        use constellation_fs_core::types::ROOT_INO;
        let meta = Meta::open_in_memory().unwrap();
        meta.set_node_prefix(2).unwrap();
        let files: Vec<Ino> = (1..=2)
            .map(|i| {
                meta.create(ROOT_INO, &format!("f{i}"), 0o644, 0, 0)
                    .unwrap()
                    .ino
            })
            .collect();
        meta.ack_journal(meta.journal_tip().unwrap()).unwrap();
        let gen = (1u64 << 32) | 3;
        let rid = |seq: u64| crate::rid::Rid {
            node: 2,
            incarnation: 1,
            seq,
        };
        for (i, ino) in files.iter().enumerate() {
            let _g = journal::PendingDelegate::set(gen, None, crate::session::Position::ZERO);
            crate::mutate::execute(
                &meta,
                &MutateOp::Setattr {
                    ino: *ino,
                    mode: Some(0o600),
                    uid: None,
                    gid: None,
                    size: None,
                    atime_ns: None,
                    mtime_ns: None,
                },
                Some(rid(i as u64 + 1)),
            )
            .unwrap();
        }
        let idx = |m: &Meta| -> Vec<u64> {
            m.delegate_rows_for_audit(gen)
                .unwrap()
                .into_iter()
                .map(|(idx, ..)| idx)
                .collect()
        };
        assert_eq!(idx(&meta), vec![1, 2]);
        assert!(meta.completed_position(rid(2)).unwrap().is_some());
        meta.apply_segment_rows(
            1,
            1,
            0,
            &[9],
            &[(0, 0)],
            &[LogRecord::DropHeld {
                ino: 99,
                chunks: Vec::new(),
                rolled_back: Vec::new(),
                fills: vec![(gen, 2)],
                queued: Vec::new(),
            }],
            &Default::default(),
        )
        .unwrap();
        assert_eq!(idx(&meta), vec![1], "the filled row is still outstanding");
        assert_eq!(meta.completed_position(rid(2)).unwrap(), None);
        assert!(meta.completed_position(rid(1)).unwrap().is_some());
        let queued = meta.pending_replays().unwrap();
        assert!(queued.is_empty(), "nothing is queued here: {queued:?}");
    }

    /// A stream's rows do not ship ahead of its grant: no replica would know
    /// the stream, and a takeover would find rows of a grant the log never
    /// made. The grant waits here for the release of its directory by the
    /// stream before, whose row waits for a chunk.
    #[test]
    fn a_streams_rows_ship_after_its_grant() {
        use crate::MetaStore;
        use constellation_fs_core::types::ROOT_INO;
        let zero = crate::session::Position::ZERO;
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        let dir = meta.mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap().ino;
        let file = meta.create(dir, "f", 0o644, 0, 0).unwrap().ino;
        let elsewhere = meta.mkdir(ROOT_INO, "other", 0o755, 0, 0).unwrap().ino;
        let [before, other, after] = [1, 2, 3].map(|n| (1u64 << 32) | n);
        let grant = |node, gen, dir| {
            [LogRecord::delegate_one(
                node,
                gen,
                dir,
                crate::SubtreeKind::Placed,
            )]
        };
        meta.apply_records_journaled(&grant(3, before, dir))
            .unwrap();
        meta.apply_records_journaled(&grant(5, other, elsewhere))
            .unwrap();
        meta.ack_journal(meta.journal_tip().unwrap()).unwrap();
        let hash = ChunkHash::of(b"not uploaded yet");
        let manifest = Manifest {
            layout: replicix_chunkfmt::ChunkLayout::new(4096),
            file_len: 7,
            chunks: ChunkInfo::Inline(BTreeMap::from([(0u64, hash)])),
        }
        .encode();
        {
            let _g = journal::PendingDelegate::set_without_op(before, zero);
            meta.set_manifest_dirty(file, None, &manifest, 7, None, None, &[hash])
                .unwrap();
        }
        let mkdir = |parent, n: u64| LogRecord::Mkdir {
            parent,
            name: format!("new{n}"),
            ino: (4 << 40) | n,
            mode: 0o755,
            uid: 0,
            gid: 0,
            time_ns: 5,
        };
        let released = LogRecord::StreamReleased {
            node: 3,
            gen: before,
            through: 1,
        };
        assert!(meta
            .apply_delegate_tx(&[released], None, before, 2, zero)
            .unwrap());
        meta.apply_records_journaled(&grant(4, after, dir)).unwrap();
        meta.apply_records_journaled(&[LogRecord::DelegateNodeGroup {
            node: 4,
            gen: after,
            version: 1,
            backups: vec![5],
        }])
        .unwrap();
        for idx in 1..=2 {
            assert!(meta
                .apply_delegate_tx(&[mkdir(dir, idx)], None, after, idx, zero)
                .unwrap());
        }
        // A row of a third stream that names the new stream's row.
        let mut rests_on = zero;
        rests_on.streams.raise(after, 2);
        assert!(meta
            .apply_delegate_tx(&[mkdir(elsewhere, 3)], None, other, 1, rests_on)
            .unwrap());
        assert_eq!(
            meta.take_shippable(usize::MAX).unwrap(),
            vec![],
            "all of it waits for the chunk"
        );
        meta.ack_upload(&hash, file).unwrap();
        let shipped = meta.take_shippable(usize::MAX).unwrap();
        // (The write logs a completion too.)
        assert_eq!(shipped.len(), 8, "{shipped:?}");
    }

    /// A stream holder's `DropHeld`, as the root gets it to append.
    const HOLDER_GEN: u64 = (1 << 32) | 3;
    fn holders_drop() -> LogRecord {
        let epoch = super::super::backup::deleg_epoch(HOLDER_GEN);
        LogRecord::DropHeld {
            ino: 99,
            chunks: Vec::new(),
            rolled_back: vec![((epoch, 1), None), ((epoch, 2), None)],
            fills: vec![(HOLDER_GEN, 2)],
            queued: Vec::new(),
        }
    }

    /// The root appends the holder's record; the journal seq of the row.
    fn append_holders_drop(meta: &Meta) -> u64 {
        let at = meta.journal_next_seq().unwrap();
        let deps = crate::session::Position::ZERO;
        assert!(meta
            .apply_delegate_tx(&[holders_drop()], None, HOLDER_GEN, 1, deps)
            .unwrap());
        at
    }

    fn holders_rows_retired(meta: &Meta) -> [bool; 2] {
        let epoch = super::super::backup::deleg_epoch(HOLDER_GEN);
        [1, 2].map(|idx| meta.number_dropped_for_tests(epoch, idx))
    }

    /// A stream holder's `DropHeld` that the root appended: what it names is
    /// retired at the root once the row ships, as at a replica that applies
    /// the segment (the root applies no segment of its own).
    #[test]
    fn a_shipped_drop_of_a_stream_holder_retires_at_the_root() {
        use crate::MetaStore;
        for by_position in [false, true] {
            let meta = Meta::open_in_memory().unwrap();
            meta.set_holder_epoch(1);
            let at = append_holders_drop(&meta);
            assert_eq!(holders_rows_retired(&meta), [false; 2], "not in the log");
            let replica = Meta::open_in_memory().unwrap();
            replica.set_node_prefix(2).unwrap();
            replica
                .apply_segment_rows(
                    1,
                    1,
                    at,
                    &[at],
                    &[(HOLDER_GEN, 1)],
                    &[holders_drop()],
                    &Default::default(),
                )
                .unwrap();
            assert_eq!(holders_rows_retired(&replica), [true; 2]);
            if by_position {
                meta.ack_journal(at).unwrap();
            } else {
                meta.ack_journal_rows_at(&[at], 1).unwrap();
            }
            assert_eq!(holders_rows_retired(&meta), [true; 2], "at the root");
        }
    }

    /// A root that decided a drop of a file itself and appended one of a
    /// stream's holder: the store, the file, the journal seqs of the two.
    fn a_root_with_two_drops() -> (Meta, Ino, u64, u64) {
        use crate::MetaStore;
        use constellation_fs_core::types::ROOT_INO;
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        let file = meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
        let hash = ChunkHash::of(b"lost");
        let manifest = Manifest {
            layout: replicix_chunkfmt::ChunkLayout::new(4096),
            file_len: 7,
            chunks: ChunkInfo::Inline(BTreeMap::from([(0u64, hash)])),
        }
        .encode();
        meta.set_manifest_dirty(file, None, &manifest, 7, None, None, &[hash])
            .unwrap();
        meta.note_unrecoverable_chunks(&[(hash, file)], false)
            .unwrap();
        let none = |_: crate::rid::Rid| false;
        let no_ops = |_: &ChunkHash| Vec::new();
        let sessions = LiveSessions::default();
        let own = meta
            .drop_held_knowing(file, 0, false, None, &none, &no_ops, &sessions, true)
            .unwrap()
            .pending
            .expect("a record");
        let holders = append_holders_drop(&meta);
        (meta, file, own, holders)
    }

    /// The mark of a decided drop whose record has not shipped goes with the
    /// segment that carries the record, met as the reader of the log, and
    /// with the drop when it is cancelled.
    #[test]
    fn the_mark_of_an_unshipped_drop_goes_with_its_segment_or_its_drop() {
        for cancelled in [false, true] {
            let (meta, file, own, _) = a_root_with_two_drops();
            let marked = || {
                let r = meta.db.read_tx();
                r.contains_key(&meta.local, drop_unshipped_key(own))
                    .unwrap()
            };
            assert!(marked(), "setup");
            if cancelled {
                meta.drop_held_cancel(file).unwrap();
                assert!(meta.drop_plan(file).unwrap().is_none());
            } else {
                let rows = local::journal_records(&meta.db.read_tx(), &meta, own, own).unwrap();
                let rows: Vec<LogRecord> = rows.into_iter().map(|(_, r)| r).collect();
                assert!(meta.own_drop_segment(1, &rows, &[own]).unwrap());
                assert!(meta.drop_plan(file).unwrap().expect("a plan").shipped);
            }
            assert!(!marked(), "cancelled {cancelled}");
        }
    }

    /// A member's copy that missed the drop of the root's own row reaches the
    /// next root, which knows of the log what this one's store said between
    /// the ship of the record and its apply: the row is not taken back.
    #[test]
    fn a_row_the_root_dropped_is_not_taken_back_from_a_stale_copy() {
        use constellation_fs_core::types::ROOT_INO;
        let (meta, file, own, holders) = a_root_with_two_drops();
        meta.ack_journal_rows_at(&[1], 1).unwrap();
        meta.ack_journal_rows_at(&[holders], 2).unwrap();
        meta.ack_journal_rows_at(&[own], 3).unwrap();
        let (epoch, first) = meta.drop_plan(file).unwrap().expect("a plan").idents[0];
        let row = local::get_journal_tx(&meta.db.read_tx(), &meta, first)
            .unwrap()
            .expect("not applied yet");
        let rows = local::journal_records(&meta.db.read_tx(), &meta, first, row.last).unwrap();
        let stale = crate::BackupTx {
            first,
            last: row.last,
            records: rows.into_iter().map(|(_, record)| record).collect(),
            origin: (0, 0),
        };

        // The next root starts from a commit of this store.
        let facts = meta
            .read_for_publish(|snap, changed| meta.log_facts_at(snap, changed, true))
            .and_then(|facts: Option<_>| facts.ok_or(MetaError::Invalid("it waits".into())))
            .unwrap();
        let outcomes = facts.outcomes.into_iter();
        let entries = outcomes.filter_map(|(k, v)| Some((k, v?)));
        let entries = entries.chain(facts.small).collect();
        let next = Meta::open_in_memory().unwrap();
        crate::MetaStore::create(&next, ROOT_INO, "f", 0o644, 0, 0).unwrap();
        next.ack_journal_rows_at(&[1], 1).unwrap();
        assert!(crate::MetaStore::lookup(&next, ROOT_INO, "f")
            .unwrap()
            .is_some_and(|f| f.ino == file));
        next.begin_bootstrap().unwrap();
        let facts = crate::store::facts::LoadedFacts::parse(3, entries).unwrap();
        next.load_log_facts(3, Some(facts)).unwrap();
        next.set_applied_seq(3).unwrap();
        next.finish_bootstrap().unwrap();
        next.backup_append(epoch, &[stale]).unwrap();
        let report = next
            .reship_at_takeover(
                None,
                Some(crate::TailArgs {
                    epoch,
                    through: row.last,
                    config_version: 1,
                    class: None,
                }),
            )
            .unwrap();
        assert_eq!(report.tail_applied, 0, "{report:?}");
    }

    /// The ship of a stream holder's `DropHeld` says nothing of a drop the
    /// root decided itself, whichever of the two ships first: the root's own
    /// is noted when its own record ships, and the rows it names are held
    /// until then.
    #[test]
    fn a_holders_drop_that_ships_leaves_the_roots_own_drop_as_it_was() {
        for own_first in [false, true] {
            let (meta, file, own, holders) = a_root_with_two_drops();
            // Whether the root's own drop is noted as shipped, and whether
            // what it names is retired; its rows are held by it either way.
            let own_state = || {
                let plan = meta.drop_plan(file).unwrap().expect("a plan");
                assert!(!plan.idents.is_empty());
                let r = meta.db.read_tx();
                let named = Named::read(&r, &meta).unwrap().expect("a drop is decided");
                let any = [LogRecord::Rmdir {
                    parent: 1,
                    name: "a".into(),
                    time_ns: 1,
                }];
                for ident in &plan.idents {
                    assert!(named
                        .holds(&r, &meta, *ident, ident.1, None, &any)
                        .unwrap()
                        .is_some());
                }
                let retired = |i: &(u64, u64)| meta.number_dropped_for_tests(i.0, i.1);
                let retired: Vec<bool> = plan.idents.iter().map(retired).collect();
                assert!(retired.iter().all(|r| *r == plan.shipped), "{retired:?}");
                plan.shipped
            };
            assert!(!own_state());
            if own_first {
                meta.ack_journal_rows_at(&[own], 1).unwrap();
                assert!(own_state());
                assert_eq!(holders_rows_retired(&meta), [false; 2]);
                meta.ack_journal_rows_at(&[holders], 2).unwrap();
            } else {
                meta.ack_journal_rows_at(&[holders], 1).unwrap();
                assert!(!own_state(), "the root's own record has not shipped");
                meta.ack_journal_rows_at(&[own], 2).unwrap();
            }
            assert!(own_state());
            assert_eq!(holders_rows_retired(&meta), [true; 2]);
        }
    }

    /// The marks of the `DropHeld` rows are the journal's rows: after a
    /// restart, a rebuild of the namespace (which strands them) and an ack alike. A mark
    /// too many costs a look and nothing else.
    #[test]
    fn the_marks_of_drop_rows_are_the_journals_drop_rows() {
        let dir = tempfile::tempdir().unwrap();
        let marks = |meta: &Meta| -> Vec<u64> {
            let r = meta.db.read_tx();
            let marks: Vec<u64> = r
                .prefix(&meta.local, journal::DROP_ROW)
                .map(|g| {
                    let k = g.key().unwrap();
                    u64::from_be_bytes(k[journal::DROP_ROW.len()..].try_into().unwrap())
                })
                .collect();
            let rows: Vec<u64> = r
                .iter(&meta.journal_ks)
                .filter_map(|g| {
                    let (k, v) = g.into_inner().unwrap();
                    let is_drop =
                        matches!(LogRecord::from_postcard(&v), Ok(LogRecord::DropHeld { .. }));
                    is_drop.then(|| u64::from_be_bytes(k[..].try_into().unwrap()))
                })
                .collect();
            assert_eq!(marks, rows);
            marks
        };
        let meta = Meta::open(dir.path()).unwrap();
        meta.set_holder_epoch(1);
        let first = append_holders_drop(&meta);
        assert_eq!(marks(&meta), [first]);
        drop(meta);
        let meta = Meta::open(dir.path()).unwrap();
        meta.set_holder_epoch(1);
        assert_eq!(marks(&meta), [first], "after a restart");
        let side = Meta::open_in_memory().unwrap();
        meta.replace_ns_from_rebuilt(&side, &Default::default())
            .unwrap();
        assert!(marks(&meta).is_empty(), "the rebuild strands the row");
        let first = append_holders_drop(&meta);

        // A mark of a row that is not there.
        let mut tx = meta.db.write_tx();
        tx.insert(&meta.local, journal::drop_row_key(first + 9), Vec::new());
        tx.commit().unwrap();
        meta.ack_journal_rows_at(&[first, first + 9], 1).unwrap();
        assert_eq!(holders_rows_retired(&meta), [true; 2]);
        assert!(marks(&meta).is_empty(), "after the ack");
    }

    /// Node 1 holds stream `gen`, whose row 2 is a write of `files[1]` with a chunk that is
    /// gone; row 4 comes after it on the same file. With the rid of its op `seq`.
    fn stream_with_a_held_row(meta: &Meta) -> (u64, Vec<Ino>, impl Fn(u64) -> crate::rid::Rid) {
        use crate::mutate::MutateOp;
        use crate::MetaStore;
        use constellation_fs_core::types::ROOT_INO;
        meta.set_node_prefix(1).unwrap();
        let files: Vec<Ino> = (1..=3)
            .map(|i| {
                meta.create(ROOT_INO, &format!("f{i}"), 0o644, 0, 0)
                    .unwrap()
                    .ino
            })
            .collect();
        meta.ack_journal(meta.journal_tip().unwrap()).unwrap();
        let gen = (1u64 << 32) | 1;
        let rid = |seq: u64| crate::rid::Rid {
            node: 1,
            incarnation: 1,
            seq,
        };
        let setattr = |ino: Ino, mode: Option<u32>, size: Option<u64>| MutateOp::Setattr {
            ino,
            mode,
            uid: None,
            gid: None,
            size,
            atime_ns: None,
            mtime_ns: None,
        };
        let run = |op: &MutateOp, seq: u64| {
            let _g = journal::PendingDelegate::set(gen, None, crate::session::Position::ZERO);
            crate::mutate::execute(meta, op, Some(rid(seq))).unwrap();
        };
        run(&setattr(files[0], Some(0o600), None), 1);
        let hash = ChunkHash::of(b"lost");
        let manifest = Manifest {
            layout: replicix_chunkfmt::ChunkLayout::new(4096),
            file_len: 7,
            chunks: ChunkInfo::Inline(BTreeMap::from([(0u64, hash)])),
        }
        .encode();
        {
            let _g = journal::PendingDelegate::set_without_op(gen, crate::session::Position::ZERO);
            meta.set_manifest_dirty(files[1], None, &manifest, 7, None, None, &[hash])
                .unwrap();
        }
        run(&setattr(files[2], Some(0o600), None), 3);
        run(&setattr(files[1], None, Some(3)), 4);
        assert_eq!(meta.delegate_idx(gen).unwrap(), 4);
        meta.note_unrecoverable_chunks(&[(hash, files[1])], false)
            .unwrap();
        (gen, files, rid)
    }

    /// A stream holder that decided a drop has it, and every row that the drop names, after a
    /// power loss: the stream's numbers in it are not given to other changes. Fails before:
    /// the stream began at 1 again.
    #[test]
    fn a_stream_holders_drop_survives_a_power_loss() {
        let dir = tempfile::tempdir().unwrap();
        let meta = Meta::open(dir.path()).unwrap();
        meta.arm_power_loss_for_tests().unwrap();
        let (gen, files, _) = stream_with_a_held_row(&meta);
        let none = |_: crate::rid::Rid| false;
        let no_ops = |_: &ChunkHash| Vec::new();
        let sessions = LiveSessions::default();
        meta.drop_held_in_stream(files[1], 0, false, None, &none, &no_ops, &sessions, &|g| {
            g == gen
        })
        .unwrap();
        meta.drop_losing_unsynced_for_tests();

        let meta = Meta::open(dir.path()).unwrap();
        assert_eq!(meta.delegate_idx(gen).unwrap(), 4);
        let sent = meta.delegate_txs_from(gen, 1, usize::MAX).unwrap();
        let drop = sent.iter().find(|t| t.idx == 2).expect("row 2");
        assert!(matches!(&drop.records[..], [LogRecord::DropHeld { .. }]));
    }

    /// ADR-59 part B, D1 widened (`far-placement+lost-chunk` 326): a node
    /// that is not the sequencer but holds the stream the held rows are rows
    /// of (a deposed root's own sticky stream) decides their drop. The record
    /// is the stream's own row at the seed's index (2), filling the other
    /// rolled-back index (4); the stream sends index 1 and the record and
    /// nothing above until the apply; the root's segment carrying the record
    /// at (gen, 2) acknowledges the record, not the seed; the apply strands 2
    /// and 4, keeps 3, and journals the seed's refusal as the stream's next
    /// row. Fails on the parent: the drop is refused ("not the sequencer").
    #[test]
    fn a_stream_holder_drops_its_streams_held_rows() {
        use constellation_fs_core::types::ROOT_INO;
        let meta = Meta::open_in_memory().unwrap();
        let (gen, files, _) = stream_with_a_held_row(&meta);
        let none = |_: crate::rid::Rid| false;
        let no_ops = |_: &ChunkHash| Vec::new();
        let sessions = LiveSessions::default();
        let decided = meta
            .drop_held_in_stream(files[1], 0, false, None, &none, &no_ops, &sessions, &|g| {
                g == gen
            })
            .unwrap();
        assert!(decided.pending.is_some(), "{decided:?}");
        // The stream sends index 1 and the record at index 2, nothing more.
        let sent = meta.delegate_txs_from(gen, 1, usize::MAX).unwrap();
        let idx: Vec<u64> = sent.iter().map(|t| t.idx).collect();
        assert_eq!(idx, vec![1, 2], "{sent:?}");
        let record = sent[1].records.clone();
        let [LogRecord::DropHeld {
            fills, rolled_back, ..
        }] = &record[..]
        else {
            panic!("index 2 is not the record: {record:?}");
        };
        assert_eq!(fills, &vec![(gen, 4)]);
        assert_eq!(rolled_back.len(), 2, "{rolled_back:?}");
        // The root's segment carries the record at (gen, 2).
        meta.apply_segment_rows(1, 1, 0, &[50], &[(gen, 2)], &record, &Default::default())
            .unwrap();
        assert!(
            meta.drop_plan_shipped(files[1]).unwrap(),
            "the record's row is acknowledged"
        );
        let applied = meta
            .drop_held_apply(files[1], 0, &none, &no_ops, &sessions, false)
            .unwrap();
        assert!(applied.pending.is_none(), "{applied:?}");
        assert!(!applied.deposed, "{applied:?}");
        assert_eq!(applied.refused.len(), 1, "the seed's refusal: {applied:?}");
        let left: Vec<u64> = meta
            .delegate_rows_for_audit(gen)
            .unwrap()
            .into_iter()
            .map(|(idx, ..)| idx)
            .collect();
        assert_eq!(
            left,
            vec![1, 3, 5],
            "the seed and index 4 go; the refusal is 5"
        );
        let sent: Vec<u64> = meta
            .delegate_txs_from(gen, 3, usize::MAX)
            .unwrap()
            .iter()
            .map(|t| t.idx)
            .collect();
        assert_eq!(sent, vec![3, 5]);
        // After a restart the rows given up leave no hole: the record fills their
        // places, so what names one waits for nothing.
        let grant = LogRecord::delegate_one(1, gen, ROOT_INO, crate::record::SubtreeKind::Placed);
        meta.apply_segment(2, 1, &[grant], &Default::default())
            .unwrap();
        let again = meta.fork_for_tests().unwrap();
        assert_eq!(again.session().stream_applied(gen), 5);
        let refusal = again.delegate_txs_from(gen, 5, usize::MAX).unwrap();
        assert_eq!(refusal.len(), 1);
    }

    /// `far-root-writes+lost-chunk` seed 1051: a delegate's stream row deferred
    /// on a chunk another node forwarded as pending, whose owner lost it, is
    /// the stream holder's to drop with `--remote` (D1 widened): the remote
    /// form marks the chunk unrecoverable and decides the drop in the stream,
    /// as the plain form does for a held row. Before, only the sequencer could
    /// run the remote form and the delegate's row waited forever.
    #[test]
    fn a_stream_holder_drops_its_row_deferred_on_a_gone_nodes_chunk() {
        use crate::MetaStore;
        use constellation_fs_core::types::ROOT_INO;
        let meta = Meta::open_in_memory().unwrap();
        meta.set_node_prefix(2).unwrap();
        let file = meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
        let gen = (1u64 << 32) | 1;
        let away = ChunkHash::of(b"only on the node that lost it");
        let manifest = Manifest {
            layout: replicix_chunkfmt::ChunkLayout::new(4096),
            file_len: 7,
            chunks: ChunkInfo::Inline(BTreeMap::from([(0u64, away)])),
        }
        .encode();
        meta.enroll_remote_chunks(file, &[away], 1).unwrap();
        {
            let _g = journal::PendingDelegate::set_without_op(gen, crate::session::Position::ZERO);
            meta.set_manifest_with_base(file, None, &manifest, 7, None, None)
                .unwrap();
        }
        let none = |_: crate::rid::Rid| false;
        let no_ops = |_: &ChunkHash| Vec::new();
        let sessions = LiveSessions::default();
        let holds = |g: u64| g == gen;
        assert!(
            meta.drop_held_in_stream(file, 0, false, None, &none, &no_ops, &sessions, &holds)
                .is_err(),
            "deferred, not held: the plain form has nothing to drop"
        );
        let decided = meta
            .drop_held_in_stream(file, 0, true, None, &none, &no_ops, &sessions, &holds)
            .unwrap();
        assert!(decided.pending.is_some(), "{decided:?}");
        let sent = meta.delegate_txs_from(gen, 1, usize::MAX).unwrap();
        assert!(
            sent.iter().any(|t| t
                .records
                .iter()
                .any(|r| matches!(r, LogRecord::DropHeld { .. }))),
            "the record is the stream's row: {sent:?}"
        );
    }

    /// `far-root-writes-paused+lost-chunk` seed 435 (`row_version_matches_config`):
    /// a deposed root decides the drop of its own sticky stream holding no
    /// lease, and the core around the call stamps the archive's class at the
    /// lease version it last held. The stream's `DropHeld` row and the
    /// refusals its apply journals into the stream carry the stream's own
    /// configuration instead: the archive's, at the generation's
    /// `DelegateNodeGroup` version (none here: 0). Fails on the parent: both
    /// rows carry version 7.
    #[test]
    fn a_stream_holders_drop_rows_carry_the_streams_configuration() {
        use crate::mutate::MutateOp;
        use crate::store::local::{GroupOn, RowCommit};
        use crate::MetaStore;
        use constellation_fs_core::types::ROOT_INO;
        let meta = Meta::open_in_memory().unwrap();
        meta.set_node_prefix(1).unwrap();
        let files: Vec<Ino> = (1..=2)
            .map(|i| {
                meta.create(ROOT_INO, &format!("f{i}"), 0o644, 0, 0)
                    .unwrap()
                    .ino
            })
            .collect();
        meta.ack_journal(meta.journal_tip().unwrap()).unwrap();
        let gen = (1u64 << 32) | 1;
        let chmod = MutateOp::Setattr {
            ino: files[0],
            mode: Some(0o600),
            uid: None,
            gid: None,
            size: None,
            atime_ns: None,
            mtime_ns: None,
        };
        {
            let _g = journal::PendingDelegate::set(gen, None, crate::session::Position::ZERO);
            crate::mutate::execute(&meta, &chmod, None).unwrap();
        }
        let hash = ChunkHash::of(b"lost");
        let manifest = Manifest {
            layout: replicix_chunkfmt::ChunkLayout::new(4096),
            file_len: 7,
            chunks: ChunkInfo::Inline(BTreeMap::from([(0u64, hash)])),
        }
        .encode();
        {
            let _g = journal::PendingDelegate::set_without_op(gen, crate::session::Position::ZERO);
            meta.set_manifest_dirty(files[1], None, &manifest, 7, None, None, &[hash])
                .unwrap();
        }
        // A write that reads the lost bytes: rolled back and refused.
        let truncate = MutateOp::Setattr {
            ino: files[1],
            mode: None,
            uid: None,
            gid: None,
            size: Some(3),
            atime_ns: None,
            mtime_ns: None,
        };
        {
            let _g = journal::PendingDelegate::set(gen, None, crate::session::Position::ZERO);
            let rid = crate::rid::Rid {
                node: 1,
                incarnation: 1,
                seq: 3,
            };
            crate::mutate::execute(&meta, &truncate, Some(rid)).unwrap();
        }
        meta.note_unrecoverable_chunks(&[(hash, files[1])], false)
            .unwrap();
        let none = |_: crate::rid::Rid| false;
        let no_ops = |_: &ChunkHash| Vec::new();
        let sessions = LiveSessions::default();
        // The core's class around a deposed dropper's call.
        let lease_class = RowCommit::group(7, GroupOn::Archive);
        let decided = {
            let _class = journal::PendingClass::set(lease_class);
            meta.drop_held_in_stream(files[1], 0, false, None, &none, &no_ops, &sessions, &|g| {
                g == gen
            })
            .unwrap()
        };
        let record_seq = decided.pending.expect("decided");
        let class_at = |first: u64| {
            meta.journal_rows_for_audit()
                .unwrap()
                .into_iter()
                .find(|r| r.first == first)
                .map(|r| (r.gen, r.class))
        };
        assert_eq!(
            class_at(record_seq),
            Some((gen, RowCommit::ARCHIVE)),
            "the record: the stream's configuration, not the lease's"
        );
        let sent = meta.delegate_txs_from(gen, 2, usize::MAX).unwrap();
        let record = sent[0].records.clone();
        meta.apply_segment_rows(1, 1, 0, &[50], &[(gen, 2)], &record, &Default::default())
            .unwrap();
        let applied = {
            let _class = journal::PendingClass::set(lease_class);
            meta.drop_held_apply(files[1], 0, &none, &no_ops, &sessions, false)
                .unwrap()
        };
        assert_eq!(applied.refused.len(), 1, "{applied:?}");
        let rows = meta.journal_rows_for_audit().unwrap();
        let refusals: Vec<RowCommit> = rows
            .iter()
            .filter(|r| r.gen == gen && r.first > record_seq)
            .map(|r| r.class)
            .collect();
        assert_eq!(
            refusals,
            vec![RowCommit::ARCHIVE],
            "the apply's refusal, of the stream's configuration: {rows:?}"
        );
    }

    /// W7(3): the drop's apply after the stream's fence: no row into it, and
    /// no error (the record's rids are the log's answer).
    #[test]
    fn a_stream_holders_apply_journals_nothing_into_a_fenced_stream() {
        use crate::mutate::MutateOp;
        use crate::MetaStore;
        use constellation_fs_core::types::ROOT_INO;
        let meta = Meta::open_in_memory().unwrap();
        meta.set_node_prefix(1).unwrap();
        let files: Vec<Ino> = (1..=2)
            .map(|i| {
                meta.create(ROOT_INO, &format!("f{i}"), 0o644, 0, 0)
                    .unwrap()
                    .ino
            })
            .collect();
        meta.ack_journal(meta.journal_tip().unwrap()).unwrap();
        let gen = (1u64 << 32) | 1;
        let chmod = MutateOp::Setattr {
            ino: files[0],
            mode: Some(0o600),
            uid: None,
            gid: None,
            size: None,
            atime_ns: None,
            mtime_ns: None,
        };
        {
            let _g = journal::PendingDelegate::set(gen, None, crate::session::Position::ZERO);
            crate::mutate::execute(&meta, &chmod, None).unwrap();
        }
        let hash = ChunkHash::of(b"lost");
        let manifest = Manifest {
            layout: replicix_chunkfmt::ChunkLayout::new(4096),
            file_len: 7,
            chunks: ChunkInfo::Inline(BTreeMap::from([(0u64, hash)])),
        }
        .encode();
        {
            let _g = journal::PendingDelegate::set_without_op(gen, crate::session::Position::ZERO);
            meta.set_manifest_dirty(files[1], None, &manifest, 7, None, None, &[hash])
                .unwrap();
        }
        // A write that reads the lost bytes: rolled back and refused.
        let truncate = MutateOp::Setattr {
            ino: files[1],
            mode: None,
            uid: None,
            gid: None,
            size: Some(3),
            atime_ns: None,
            mtime_ns: None,
        };
        {
            let _g = journal::PendingDelegate::set(gen, None, crate::session::Position::ZERO);
            let rid = crate::rid::Rid {
                node: 1,
                incarnation: 1,
                seq: 3,
            };
            crate::mutate::execute(&meta, &truncate, Some(rid)).unwrap();
        }
        meta.note_unrecoverable_chunks(&[(hash, files[1])], false)
            .unwrap();
        let none = |_: crate::rid::Rid| false;
        let no_ops = |_: &ChunkHash| Vec::new();
        let sessions = LiveSessions::default();
        // The core's class around a deposed dropper's call.
        meta.drop_held_in_stream(files[1], 0, false, None, &none, &no_ops, &sessions, &|g| {
            g == gen
        })
        .unwrap();
        let sent = meta.delegate_txs_from(gen, 2, usize::MAX).unwrap();
        let record = sent[0].records.clone();
        meta.apply_segment_rows(1, 1, 0, &[50], &[(gen, 2)], &record, &Default::default())
            .unwrap();
        // The stream ended here without a row, its end not in the log yet.
        let end = meta.end_stream_at_release(gen).unwrap();
        let journal = meta.journal_len().unwrap();
        meta.drop_held_apply(files[1], 0, &none, &no_ops, &sessions, false)
            .unwrap();
        assert_eq!(meta.delegate_idx(gen).unwrap(), end);
        assert!(
            meta.journal_len().unwrap() <= journal,
            "a row was journaled"
        );
    }

    /// ADR-59 part B, landing review MUST-1: a stream with two decided drops.
    /// The stream sends the lower record first, whichever inode it is for:
    /// here the lower inode's seed is at the higher index (5) and the higher
    /// inode's at index 3. Fails on the parent: the sender took the first plan
    /// by inode (the record at 5) and stopped at the other seed at 3, so
    /// neither record shipped and the stream stalled for good.
    #[test]
    fn a_stream_with_two_drops_sends_the_lower_record_first() {
        use crate::mutate::MutateOp;
        use crate::MetaStore;
        use constellation_fs_core::types::ROOT_INO;
        let meta = Meta::open_in_memory().unwrap();
        meta.set_node_prefix(1).unwrap();
        let files: Vec<Ino> = (1..=3)
            .map(|i| {
                meta.create(ROOT_INO, &format!("f{i}"), 0o644, 0, 0)
                    .unwrap()
                    .ino
            })
            .collect();
        meta.ack_journal(meta.journal_tip().unwrap()).unwrap();
        let gen = (1u64 << 32) | 1;
        let chmod = |ino: Ino| MutateOp::Setattr {
            ino,
            mode: Some(0o600),
            uid: None,
            gid: None,
            size: None,
            atime_ns: None,
            mtime_ns: None,
        };
        let run = |op: &MutateOp| {
            let _g = journal::PendingDelegate::set(gen, None, crate::session::Position::ZERO);
            crate::mutate::execute(&meta, op, None).unwrap();
        };
        let lost_write = |ino: Ino, tag: &[u8]| {
            let hash = ChunkHash::of(tag);
            let manifest = Manifest {
                layout: replicix_chunkfmt::ChunkLayout::new(4096),
                file_len: 7,
                chunks: ChunkInfo::Inline(BTreeMap::from([(0u64, hash)])),
            }
            .encode();
            let _g = journal::PendingDelegate::set_without_op(gen, crate::session::Position::ZERO);
            meta.set_manifest_dirty(ino, None, &manifest, 7, None, None, &[hash])
                .unwrap();
            hash
        };
        run(&chmod(files[1]));
        run(&chmod(files[1]));
        let high = lost_write(files[2], b"lost at 3");
        run(&chmod(files[1]));
        let low = lost_write(files[0], b"lost at 5");
        assert_eq!(meta.delegate_idx(gen).unwrap(), 5);
        meta.note_unrecoverable_chunks(&[(high, files[2]), (low, files[0])], false)
            .unwrap();
        let none = |_: crate::rid::Rid| false;
        let no_ops = |_: &ChunkHash| Vec::new();
        let sessions = LiveSessions::default();
        for ino in [files[0], files[2]] {
            let decided = meta
                .drop_held_in_stream(ino, 0, false, None, &none, &no_ops, &sessions, &|g| {
                    g == gen
                })
                .unwrap();
            assert!(decided.pending.is_some(), "{decided:?}");
        }
        let sent = meta.delegate_txs_from(gen, 1, usize::MAX).unwrap();
        let idx: Vec<u64> = sent.iter().map(|t| t.idx).collect();
        assert_eq!(idx, vec![1, 2, 3], "{sent:?}");
        assert!(
            matches!(&sent[2].records[..], [LogRecord::DropHeld { ino, .. }] if *ino == files[2]),
            "index 3 is the higher inode's record: {:?}",
            sent[2].records
        );
    }

    /// ADR-59 part B, landing review SHOULD-1: the root appended a stream
    /// holder's record and row 3 and the generation then ended (a recall, the
    /// holder cut off) before the holder applied it. The end strands every row
    /// of the stream the holder still has (the seed included: it is queued
    /// under the generation), so the apply finds nothing to refuse and leaves
    /// no row in the ended stream; it reports itself deposed, journaling
    /// nothing into a stream it no longer holds (the record's `rolled_back`
    /// rids are the log's answer). The parent also left no row, but called the
    /// apply not deposed.
    #[test]
    fn a_stream_holders_apply_journals_nothing_into_an_ended_stream() {
        use crate::mutate::MutateOp;
        use crate::MetaStore;
        use constellation_fs_core::types::ROOT_INO;
        let meta = Meta::open_in_memory().unwrap();
        meta.set_node_prefix(1).unwrap();
        let files: Vec<Ino> = (1..=3)
            .map(|i| {
                meta.create(ROOT_INO, &format!("f{i}"), 0o644, 0, 0)
                    .unwrap()
                    .ino
            })
            .collect();
        meta.ack_journal(meta.journal_tip().unwrap()).unwrap();
        let gen = (1u64 << 32) | 1;
        let chmod = |ino: Ino| MutateOp::Setattr {
            ino,
            mode: Some(0o600),
            uid: None,
            gid: None,
            size: None,
            atime_ns: None,
            mtime_ns: None,
        };
        let rid = |seq: u64| crate::rid::Rid {
            node: 1,
            incarnation: 1,
            seq,
        };
        let run = |op: &MutateOp, seq: u64| {
            let _g = journal::PendingDelegate::set(gen, None, crate::session::Position::ZERO);
            crate::mutate::execute(&meta, op, Some(rid(seq))).unwrap();
        };
        run(&chmod(files[0]), 1);
        let hash = ChunkHash::of(b"lost");
        let manifest = Manifest {
            layout: replicix_chunkfmt::ChunkLayout::new(4096),
            file_len: 7,
            chunks: ChunkInfo::Inline(BTreeMap::from([(0u64, hash)])),
        }
        .encode();
        {
            let _g = journal::PendingDelegate::set_without_op(gen, crate::session::Position::ZERO);
            meta.set_manifest_dirty(files[1], None, &manifest, 7, None, None, &[hash])
                .unwrap();
        }
        run(&chmod(files[2]), 3);
        meta.note_unrecoverable_chunks(&[(hash, files[1])], false)
            .unwrap();
        let none = |_: crate::rid::Rid| false;
        let no_ops = |_: &ChunkHash| Vec::new();
        let sessions = LiveSessions::default();
        meta.drop_held_in_stream(files[1], 0, false, None, &none, &no_ops, &sessions, &|g| {
            g == gen
        })
        .unwrap();
        let sent = meta.delegate_txs_from(gen, 1, usize::MAX).unwrap();
        let record = sent[1].records.clone();
        // The root appended the record (its segment) and row 3, then ended the
        // stream at its cursor.
        meta.apply_segment_rows(1, 1, 0, &[50], &[(gen, 2)], &record, &Default::default())
            .unwrap();
        meta.apply_segment_rows(
            2,
            1,
            0,
            &[51],
            &[(0, 0)],
            &[LogRecord::DelegateNodeEnded {
                node: 1,
                gen,
                through: 3,
            }],
            &Default::default(),
        )
        .unwrap();
        assert!(meta.drop_plan_shipped(files[1]).unwrap());
        let applied = meta
            .drop_held_apply(files[1], 0, &none, &no_ops, &sessions, false)
            .unwrap();
        assert!(applied.deposed, "{applied:?}");
        let rows: Vec<u64> = meta
            .delegate_rows_for_audit(gen)
            .unwrap()
            .into_iter()
            .map(|(idx, ..)| idx)
            .collect();
        assert!(
            rows.iter().all(|idx| *idx <= 3),
            "a row was journaled into the ended stream: {rows:?}"
        );
    }

    /// ADR-58 M1 (review): a transaction waiting for this node's own upload is
    /// not behind a lost chunk. The refusal of an op that touched a file
    /// whose chunk is still uploading here is merely deferred: it ships by
    /// itself, and its rid is not `rid_behind_lost_chunk`. Deferred behind
    /// another node's pending upload (named explicitly) it is, and held
    /// behind a poisoned chunk it is.
    #[test]
    fn a_row_deferred_for_its_own_upload_is_not_behind_a_lost_chunk() {
        use crate::mutate::MutateOp;
        use crate::rid::Rid;
        use crate::MetaStore;
        use constellation_fs_core::types::ROOT_INO;
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        let f0 = meta.create(ROOT_INO, "f0", 0o644, 0, 0).unwrap().ino;
        meta.take_shippable(usize::MAX).unwrap();
        let hash = ChunkHash::of(b"slow");
        let manifest = Manifest {
            layout: replicix_chunkfmt::ChunkLayout::new(4096),
            file_len: 4,
            chunks: ChunkInfo::Inline(BTreeMap::from([(0u64, hash)])),
        }
        .encode();
        meta.set_manifest_dirty(f0, None, &manifest, 4, None, None, &[hash])
            .unwrap();
        let rid = Rid {
            node: 9,
            incarnation: 1,
            seq: 1,
        };
        let op = MutateOp::Link {
            ino: f0,
            parent: ROOT_INO,
            name: "f0".into(),
        };
        meta.journal_refusal(rid, constellation_types::Code::Exists, Some(&op))
            .unwrap();
        // The chunk is still uploading: the planner defers the write and,
        // after it, the refusal.
        meta.take_shippable(usize::MAX).unwrap();
        assert_eq!(meta.held_summary().deferred, 2, "{:?}", meta.held_summary());
        assert!(
            !meta.rid_behind_lost_chunk(rid),
            "a row waiting for an upload is not behind a lost chunk"
        );
        // The chunk is another node's pending upload (its uploader may never
        // return): the refusal is still deferred, and now it counts.
        meta.enroll_remote_chunks(f0, &[hash], 5).unwrap();
        meta.take_shippable(usize::MAX).unwrap();
        assert_eq!(meta.held_summary().deferred, 2, "{:?}", meta.held_summary());
        assert!(
            meta.rid_behind_lost_chunk(rid),
            "deferred behind another node's pending upload: {:?}",
            meta.held_summary()
        );
        // The chunk is lost: the same refusal is held.
        meta.note_unrecoverable_chunks(&[(hash, f0)], false)
            .unwrap();
        meta.take_shippable(usize::MAX).unwrap();
        assert!(meta.rid_behind_lost_chunk(rid), "{:?}", meta.held_summary());
    }

    // ---- chunk close-stall-followup: the blame is the ship rule's ----

    mod blame {
        use super::*;
        use crate::mutate::{execute, MutateOp};
        use crate::rid::Rid;
        use crate::MetaStore;
        use constellation_fs_core::types::ROOT_INO;
        use proptest::prelude::*;

        const FILES: usize = 4;
        /// The forwarders whose chunks a close may name (node 7's is the
        /// blame under test; node 8's is pending but not theirs).
        const NODES: [u64; 2] = [7, 8];

        #[derive(Clone, Debug)]
        enum Step {
            /// A close of file `f` naming chunk `c`: pending here (`None`,
            /// the holder's own write-back), forwarded pending by a node,
            /// or already up.
            Close {
                f: usize,
                c: u8,
                from: Option<Option<usize>>,
            },
            Chmod {
                f: usize,
                node: usize,
            },
            Rename {
                f: usize,
                to: usize,
                node: usize,
            },
            /// A refusal that observed `f`'s name (a link onto it).
            Refuse {
                f: usize,
                node: usize,
            },
            /// ADR-59: a create, unlink or mkdir of another name in the
            /// same directory (`g{n}`), and an explicit utimes of it.
            Create {
                n: usize,
                node: usize,
            },
            Unlink {
                n: usize,
                node: usize,
            },
            Mkdir {
                n: usize,
                node: usize,
            },
            Utimes {
                node: usize,
            },
            /// Ack the `k`-th pending row enrolled so far.
            Ack(usize),
            /// Record the `k`-th pending row as unrecoverable.
            Poison(usize),
            Ship,
        }

        fn step() -> impl Strategy<Value = Step> {
            let f = 0..FILES;
            prop_oneof![
                4 => (f.clone(), 0..6u8, prop_oneof![
                    Just(None),
                    Just(Some(None)),
                    (0..NODES.len()).prop_map(|n| Some(Some(n))),
                ])
                    .prop_map(|(f, c, from)| Step::Close {
                        f,
                        c,
                        from: from.map(|n: Option<usize>| n),
                    }),
                3 => (f.clone(), 0..3usize).prop_map(|(f, node)| Step::Chmod { f, node }),
                2 => (f.clone(), 0..FILES, 0..3usize)
                    .prop_map(|(f, to, node)| Step::Rename { f, to, node }),
                1 => (f, 0..3usize).prop_map(|(f, node)| Step::Refuse { f, node }),
                2 => (0..3usize, 0..3usize).prop_map(|(n, node)| Step::Create { n, node }),
                1 => (0..3usize, 0..3usize).prop_map(|(n, node)| Step::Unlink { n, node }),
                1 => (0..3usize, 0..3usize).prop_map(|(n, node)| Step::Mkdir { n, node }),
                1 => (0..3usize).prop_map(|node| Step::Utimes { node }),
                2 => (0..16usize).prop_map(Step::Ack),
                1 => (0..16usize).prop_map(Step::Poison),
                1 => Just(Step::Ship),
            ]
        }

        fn manifest_naming(hash: ChunkHash) -> Vec<u8> {
            Manifest {
                layout: replicix_chunkfmt::ChunkLayout::new(4096),
                file_len: 7,
                chunks: ChunkInfo::Inline(BTreeMap::from([(0u64, hash)])),
            }
            .encode()
        }

        /// Run `steps` on a fresh holder. Node 7's and 8's ops carry
        /// their rids; index 2 stands for the holder itself (no rid).
        /// What [`journal`] left: the holder and every record it shipped
        /// (in order).
        struct Journaled {
            meta: Meta,
            shipped: Vec<LogRecord>,
        }

        fn journal(steps: &[Step]) -> Journaled {
            let mut shipped_records: Vec<LogRecord> = Vec::new();
            let meta = Meta::open_in_memory().unwrap();
            meta.set_holder_epoch(1);
            let mut inos = Vec::new();
            for i in 0..FILES {
                inos.push(
                    meta.create(ROOT_INO, &format!("f{i}"), 0o644, 0, 0)
                        .unwrap()
                        .ino,
                );
            }
            let shipped = |meta: &Meta, segment: u64, out: &mut Vec<LogRecord>| {
                let rows = meta.take_shippable(usize::MAX).unwrap();
                let seqs: Vec<u64> = rows.iter().map(|(s, _)| *s).collect();
                out.extend(rows.into_iter().map(|(_, r)| r));
                if !seqs.is_empty() {
                    meta.ack_journal_rows_at(&seqs, segment).unwrap();
                }
            };
            shipped(&meta, 1, &mut shipped_records);
            let mut segment = 1;
            let mut seq = 0;
            let mut rid = |node: usize| {
                seq += 1;
                NODES.get(node).map(|&node| Rid {
                    node,
                    incarnation: 1,
                    seq,
                })
            };
            let mut rows: Vec<(ChunkHash, Ino)> = Vec::new();
            let run = |meta: &Meta, rid: Option<Rid>, op: MutateOp| {
                if let Err(e) = execute(meta, &op, rid) {
                    if let Some(rid) = rid {
                        meta.journal_refusal(rid, e.code(), Some(&op)).unwrap();
                    }
                }
            };
            for (i, s) in steps.iter().enumerate() {
                match s {
                    Step::Close { f, c, from } => {
                        let ino = inos[*f];
                        let hash = ChunkHash::of(&[*c, *f as u8]);
                        let manifest = manifest_naming(hash);
                        match from {
                            // A file renamed over is gone: nothing to close.
                            Some(None) => {
                                if meta
                                    .set_manifest_dirty(
                                        ino,
                                        None,
                                        &manifest,
                                        7,
                                        None,
                                        None,
                                        &[hash],
                                    )
                                    .is_ok()
                                {
                                    rows.push((hash, ino));
                                }
                            }
                            Some(Some(n)) => {
                                meta.enroll_remote_chunks(ino, &[hash], NODES[*n]).unwrap();
                                rows.push((hash, ino));
                                let op = MutateOp::SetManifest {
                                    ino,
                                    base_manifest: None,
                                    manifest,
                                    size: 7,
                                    mtime_ns: None,
                                    ctime_ns: None,
                                };
                                run(&meta, rid(*n), op);
                            }
                            None => {
                                let _ = meta
                                    .set_manifest_with_base(ino, None, &manifest, 7, None, None);
                            }
                        }
                    }
                    Step::Chmod { f, node } => {
                        let op = MutateOp::Setattr {
                            ino: inos[*f],
                            mode: Some(0o600),
                            uid: None,
                            gid: None,
                            size: None,
                            atime_ns: None,
                            mtime_ns: None,
                        };
                        run(&meta, rid(*node), op);
                    }
                    Step::Rename { f, to, node } => {
                        let op = MutateOp::Rename {
                            parent: ROOT_INO,
                            name: format!("f{f}"),
                            new_parent: ROOT_INO,
                            new_name: format!("f{to}"),
                            noreplace: false,
                        };
                        run(&meta, rid(*node), op);
                    }
                    Step::Refuse { f, node } => {
                        let op = MutateOp::Link {
                            ino: inos[*f],
                            parent: ROOT_INO,
                            name: format!("f{f}"),
                        };
                        // (The holder's own: a rid of its own per refusal.)
                        let r = rid(*node).unwrap_or(Rid {
                            node: 9,
                            incarnation: 1,
                            seq: i as u64,
                        });
                        meta.journal_refusal(r, constellation_types::Code::Exists, Some(&op))
                            .unwrap();
                    }
                    Step::Create { n, node } => {
                        let op = MutateOp::Create {
                            parent: ROOT_INO,
                            name: format!("g{n}"),
                            ino: (1 << 40) + i as u64,
                            mode: 0o644,
                            uid: 0,
                            gid: 0,
                        };
                        run(&meta, rid(*node), op);
                    }
                    Step::Unlink { n, node } => {
                        let op = MutateOp::Unlink {
                            parent: ROOT_INO,
                            name: format!("g{n}"),
                        };
                        run(&meta, rid(*node), op);
                    }
                    Step::Mkdir { n, node } => {
                        let op = MutateOp::Mkdir {
                            parent: ROOT_INO,
                            name: format!("g{n}"),
                            ino: (1 << 41) + i as u64,
                            mode: 0o755,
                            uid: 0,
                            gid: 0,
                        };
                        run(&meta, rid(*node), op);
                    }
                    Step::Utimes { node } => {
                        let op = MutateOp::Setattr {
                            ino: ROOT_INO,
                            mode: None,
                            uid: None,
                            gid: None,
                            size: None,
                            atime_ns: None,
                            mtime_ns: Some(1 + i as i64),
                        };
                        run(&meta, rid(*node), op);
                    }
                    Step::Ack(k) => {
                        if let Some((hash, ino)) = rows.get(*k) {
                            meta.ack_upload(hash, *ino).unwrap();
                        }
                    }
                    Step::Poison(k) => {
                        if let Some(&pair) = rows.get(*k) {
                            meta.note_unrecoverable_chunks(&[pair], false).unwrap();
                        }
                    }
                    Step::Ship => {
                        segment += 1;
                        shipped(&meta, segment, &mut shipped_records);
                    }
                }
                // Chunk metered-own-rows: node 7's blame walk is kept
                // between answers and resumed; ask after every step, as a
                // holder does after every forwarded op, through the tip
                // and through half of it.
                let r = meta.db.read_tx();
                let theirs = crate::store::remote::remote_pending_from_tx(&r, &meta, 7).unwrap();
                if !theirs.is_empty() {
                    let tip = journal::max_seq(&r, &meta.journal_ks, &meta.local).unwrap();
                    blame_walk(&r, &meta, 7, &theirs, tip / 2).unwrap();
                    blame_walk(&r, &meta, 7, &theirs, tip).unwrap();
                }
            }
            Journaled {
                meta,
                shipped: shipped_records,
            }
        }

        /// The rule written out pairwise, quadratic, as the module doc
        /// states it (an uncaptured transaction touching every key): a
        /// transaction waits if it is a pending seed or depends on an
        /// earlier one that waits; its blame is its own seeds in `theirs`
        /// and the blame of every waiting transaction it depends on.
        /// Returns, per transaction (first seq), its rid, last seq and
        /// `Some(blame)` if it waits.
        #[allow(clippy::type_complexity)]
        fn model(
            meta: &Meta,
            theirs: &PoisonMap,
        ) -> Vec<(u64, Option<Rid>, u64, Option<BTreeSet<Ino>>)> {
            let r = meta.db.read_tx();
            let pending = read_pending(&r, meta).unwrap();
            let mut out: Vec<(u64, Option<Rid>, u64, Option<BTreeSet<Ino>>)> = Vec::new();
            let mut written: Vec<Option<Vec<(Vec<u8>, Mode)>>> = Vec::new();
            for tx in transactions(&r, meta).unwrap() {
                let row = local::get_journal_tx(&r, meta, tx.first).unwrap();
                let keys: Option<TxKeys> = tx_keys(
                    &tx,
                    tx.spec_seq.and_then(|seq| {
                        spec::row_keys_and_origin(&r, meta, seq)
                            .unwrap()
                            .map(|row| (row.keys, row.merge))
                    }),
                    row.as_ref(),
                );
                // What it writes (the taint), and what it accesses: the
                // same with a refusal's observation added.
                let taint: Option<Vec<(Vec<u8>, Mode)>> = keys.as_ref().map(|k| {
                    [Mode::Excl, Mode::Merge]
                        .into_iter()
                        .flat_map(|m| k.of(m).iter().map(move |key| (key.clone(), m)))
                        .collect()
                });
                let mut touched = taint.clone();
                if let (Some(t), Some(row)) = (touched.as_mut(), row.as_ref()) {
                    t.extend(row.observed.iter().map(|k| (k.clone(), Mode::Obs)));
                }
                let mut waits = !seed_inos(&tx, &pending).is_empty();
                let mut blame: BTreeSet<Ino> = seed_inos(&tx, theirs).into_iter().collect();
                for (i, (_, _, _, earlier)) in out.iter().enumerate() {
                    let Some(earlier) = earlier else { continue };
                    let depends = match (&written[i], &touched) {
                        (Some(w), Some(t)) => w.iter().any(|(wk, wm)| {
                            t.iter().any(|(tk, tm)| wk == tk && conflicts(*tm, *wm))
                        }),
                        _ => true,
                    };
                    if depends {
                        waits = true;
                        blame.extend(earlier);
                    }
                }
                written.push(taint);
                out.push((
                    tx.first,
                    tx_rid(&tx, row.as_ref()),
                    tx.last,
                    waits.then_some(blame),
                ));
            }
            out
        }

        fn check(steps: &[Step]) {
            let meta = journal(steps).meta;
            let r = meta.db.read_tx();
            let poisoned = read_poisoned(&r, &meta).unwrap();
            let pending = read_pending(&r, &meta).unwrap();
            let node7 = crate::store::remote::remote_pending_from_tx(&r, &meta, 7).unwrap();
            // Chunk metered-own-rows: the kept walk, resumed across the
            // steps, says what the rule says: every waiting transaction
            // with its blame, and every one of node 7's.
            if !node7.is_empty() {
                let expect = model(&meta, &node7);
                let kept = blame_walk(&r, &meta, 7, &node7, u64::MAX).unwrap();
                type Row = (u64, u64, Option<Rid>, Option<BTreeSet<Ino>>);
                let want: Vec<Row> = expect
                    .iter()
                    .filter(|e| e.3.is_some() || e.1.is_some_and(|rid| rid.node == 7))
                    .map(|e| (e.0, e.2, e.1, e.3.clone()))
                    .collect();
                let got: Vec<Row> = kept
                    .iter()
                    .map(|k| (k.first, k.last, k.rid, k.waits.clone()))
                    .collect();
                assert_eq!(got, want, "the kept walk, {steps:?}");
                // A fresh walk agrees with the kept one.
                meta.blame_cache.lock().unwrap().clear();
                let fresh = blame_walk(&r, &meta, 7, &node7, u64::MAX).unwrap();
                assert_eq!(fresh, kept, "{steps:?}");
            }
            for theirs in [&node7, &pending] {
                let expect = model(&meta, theirs);
                let p = plan(
                    &r,
                    &meta,
                    &poisoned,
                    &pending,
                    Some(Blame { theirs, rid: None }),
                    None,
                )
                .unwrap();
                let waiting: BTreeSet<u64> = p
                    .held
                    .iter()
                    .map(|(t, _, _)| t.first)
                    .chain(p.deferred.iter().map(|t| t.first))
                    .collect();
                let want: BTreeSet<u64> = expect
                    .iter()
                    .filter(|e| e.3.is_some())
                    .map(|e| e.0)
                    .collect();
                assert_eq!(waiting, want, "what waits, {steps:?}");
                assert_eq!(
                    p.blame.keys().copied().collect::<BTreeSet<u64>>(),
                    want,
                    "a blame for every waiting transaction, {steps:?}"
                );
                let all: BTreeSet<Ino> = expect
                    .iter()
                    .filter_map(|e| e.3.clone())
                    .flatten()
                    .collect();
                assert_eq!(p.blame_through, all, "{steps:?}");
                for (first, rid, last, blame) in &expect {
                    if let Some(blame) = blame {
                        assert_eq!(&p.blame[first], blame, "tx {first}, {steps:?}");
                        if std::ptr::eq(theirs, &pending) {
                            assert!(!blame.is_empty(), "every wait is some chunk's, {steps:?}");
                        }
                    }
                    if let (Some(rid), true) = (rid, std::ptr::eq(theirs, &node7)) {
                        // Everything waiting up to and including it.
                        let through: BTreeSet<Ino> = expect
                            .iter()
                            .take_while(|e| e.0 <= *first)
                            .filter_map(|e| e.3.clone())
                            .flatten()
                            .collect();
                        let got = deferral_blame(&r, &meta, *rid, theirs).unwrap();
                        assert_eq!(
                            got,
                            DeferralBlame {
                                tx: Some((*last, blame.clone().unwrap_or_default())),
                                through,
                            },
                            "rid {rid:?}, {steps:?}"
                        );
                    }
                }
            }
        }

        /// `ns` of a replica that applied `records` in order, without the
        /// root inode (two replicas' genesis timestamps differ).
        fn state_after(records: &[LogRecord]) -> BTreeMap<Vec<u8>, Vec<u8>> {
            let r = Meta::open_in_memory().unwrap();
            r.apply_records(records).unwrap();
            let mut map: BTreeMap<Vec<u8>, Vec<u8>> = r.ns_dump().unwrap().into_iter().collect();
            map.remove(&constellation_mtree::keys::inode(ROOT_INO));
            map
        }

        /// ADR-59, the commutation argument: what the plan ships ahead of
        /// what it holds or defers leaves the state that journal order
        /// does (the value of every `ns` key), and, once shipped, the
        /// publisher's view over the transactions still held is exactly
        /// the shipped log's prefix (never a deferral).
        fn check_ship_order(steps: &[Step]) {
            let j = journal(steps);
            let meta = &j.meta;
            {
                let r = meta.db.read_tx();
                let poisoned = read_poisoned(&r, meta).unwrap();
                let pending = read_pending(&r, meta).unwrap();
                let p = plan(&r, meta, &poisoned, &pending, None, None).unwrap();
                let rows = |txs: &mut dyn Iterator<Item = &Tx>| -> Vec<LogRecord> {
                    txs.flat_map(|t| t.rows.iter().map(|(_, r)| r.clone()))
                        .collect()
                };
                let journal_order = rows(&mut transactions(&r, meta).unwrap().iter());
                // What ships goes first; what is held or deferred follows
                // in journal order among themselves.
                let shipping: BTreeSet<u64> = p.ship.iter().map(|t| t.first).collect();
                let all = transactions(&r, meta).unwrap();
                let plan_order = rows(
                    &mut p
                        .ship
                        .iter()
                        .chain(all.iter().filter(|t| !shipping.contains(&t.first))),
                );
                let with = |tail: &[LogRecord]| -> Vec<LogRecord> {
                    j.shipped.iter().chain(tail).cloned().collect()
                };
                assert_eq!(
                    state_after(&with(&journal_order)),
                    state_after(&with(&plan_order)),
                    "shipping ahead of the held is journal order, {steps:?}"
                );
            }
            // Ship what ships, then compare the view with the log.
            let mut after = steps.to_vec();
            after.push(Step::Ship);
            let j = journal(&after);
            let meta = &j.meta;
            let basis = meta
                .read_consistent(|snap| meta.publish_basis_at(snap))
                .unwrap();
            let mut view: BTreeMap<Vec<u8>, Vec<u8>> =
                meta.ns_dump().unwrap().into_iter().collect();
            match &basis {
                crate::PublishBasis::AsIs => {}
                crate::PublishBasis::Substituted(overlay) => {
                    for (k, v) in overlay.iter() {
                        match v {
                            Some(v) => {
                                view.insert(k.to_vec(), v.to_vec());
                            }
                            None => {
                                view.remove(k);
                            }
                        }
                    }
                }
                crate::PublishBasis::Defer => panic!("the publisher defers, {after:?}"),
            }
            view.remove(&constellation_mtree::keys::inode(ROOT_INO));
            assert_eq!(view, state_after(&j.shipped), "the publish view, {after:?}");
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(256))]
            #[test]
            fn every_deferred_transaction_is_blamed_on_exactly_what_defers_it(
                steps in proptest::collection::vec(step(), 1..40)
            ) {
                check(&steps);
            }

            #[test]
            fn ship_order_equals_journal_order(
                steps in proptest::collection::vec(step(), 1..40)
            ) {
                check_ship_order(&steps);
            }

        }
    }
}

#[cfg(test)]
mod drop_plan_state_tests {
    use super::*;

    /// FX-3: a drop plan that cannot be decoded reports no row released and
    /// does not stop the ship round (`decided_drop_idents` is a latency hint).
    #[test]
    fn an_undecodable_drop_plan_releases_nothing_and_does_not_stop_the_round() {
        let m = Meta::open_in_memory().unwrap();
        let mut key = DROP_PLAN_PREFIX.to_vec();
        key.extend_from_slice(&7u64.to_be_bytes());
        let mut tx = m.db.write_tx();
        tx.insert(&m.local, key, vec![0xff; 3]);
        tx.commit().unwrap();
        m.bump_drop_plans_state();
        let r = m.db.read_tx();
        assert!(matches!(decided_drop_idents(&r, &m), Ok(None)));
        drop(r);
        assert!(m.take_shippable(usize::MAX).is_ok());
    }

    /// ADR-59 part B (D3): a reader that scans between a plan's write and its
    /// commit finds no plan and clears `maybe`; the commit's second bump sets
    /// it again, so the stored plan is seen from then on.
    #[test]
    fn a_scan_inside_a_plans_write_does_not_hide_it_after_the_commit() {
        let m = Meta::open_in_memory().unwrap();
        let rid = crate::rid::Rid {
            node: 1,
            incarnation: 1,
            seq: 7,
        };
        assert!(!m.drop_plan_names_rid(rid), "no plan: `maybe` cleared");
        assert_eq!(m.drop_plans_state_for_tests() & 1, 0);
        let plan = DropPlan {
            rids: vec![rid],
            ..DropPlan::default()
        };
        let mut tx = m.db.write_tx();
        m.put_drop_plan_tx(&mut tx, 5, &plan).unwrap();
        // The reader's scan runs now: the write is not committed.
        assert!(!m.drop_plan_names_rid(rid));
        assert_eq!(
            m.drop_plans_state_for_tests() & 1,
            0,
            "the reader cleared `maybe` over the uncommitted write"
        );
        tx.commit().unwrap();
        m.after_drop_plan_commit();
        assert_eq!(m.drop_plans_state_for_tests() & 1, 1, "set again");
        assert!(m.drop_plan_names_rid(rid), "the stored plan is seen");
    }

    /// What ships of a journal in which a grant of `dir` to node 2 follows a
    /// write of a file in a directory below `d` whose chunk was in S3 when it was
    /// journaled, and has to be looked for again (or is `lost`) at the ship.
    /// `row_of`: the stream the write is of (0: the root's own); `handed`: how
    /// that stream gave `d` up. `me`: the node whose journal it is.
    fn shipped_with_a_grant_after(
        me: u64,
        row_of: u64,
        handed: Option<LogRecord>,
        dir: Ino,
        lost: bool,
    ) -> (Meta, Vec<LogRecord>) {
        use crate::record::SubtreeKind;
        use constellation_fs_core::types::ROOT_INO;
        let meta = Meta::open_in_memory().unwrap();
        meta.set_node_prefix(me).unwrap();
        meta.set_holder_epoch(1);
        let [d, f, elsewhere, sub] = [900, 901, 902, 903].map(|n| (3 << 40) | n);
        let (gen, next) = ((1u64 << 32) | 5, (1u64 << 32) | 6);
        let mkdir = |parent, name: &str, ino| LogRecord::Mkdir {
            parent,
            name: name.into(),
            ino,
            mode: 0o755,
            uid: 0,
            gid: 0,
            time_ns: 1,
        };
        let mut base = vec![
            mkdir(ROOT_INO, "d", d),
            mkdir(ROOT_INO, "elsewhere", elsewhere),
            mkdir(d, "sub", sub),
            LogRecord::Create {
                parent: sub,
                name: "f".into(),
                ino: f,
                mode: 0o644,
                uid: 0,
                gid: 0,
                time_ns: 1,
            },
        ];
        if row_of != 0 {
            base.push(LogRecord::delegate_one(3, gen, d, SubtreeKind::Placed));
        }
        meta.apply_segment(1, 1, &base, &crate::replay::TouchSet::default())
            .unwrap();
        let hash = ChunkHash::of(b"proven once");
        let manifest = Manifest {
            layout: replicix_chunkfmt::ChunkLayout::new(4096),
            file_len: 11,
            chunks: ChunkInfo::Inline(BTreeMap::from([(0u64, hash)])),
        }
        .encode();
        let write = LogRecord::WriteManifest {
            ino: f,
            base_manifest: None,
            manifest,
            size: 11,
            time_ns: 2,
            mtime_ns: 2,
        };
        let at = crate::session::Position::ZERO;
        if row_of != 0 {
            meta.apply_delegate_tx(&[write], None, gen, 1, at).unwrap();
        } else {
            meta.apply_records_journaled(&[write]).unwrap();
        }
        match handed {
            Some(end @ LogRecord::DelegateNodeEnded { .. }) => {
                meta.apply_records_journaled(&[end]).unwrap()
            }
            Some(row) => {
                meta.apply_delegate_tx(&[row], None, gen, 2, at).unwrap();
            }
            None => {}
        }
        meta.apply_records_journaled(&[LogRecord::delegate_one(2, next, dir, SubtreeKind::Placed)])
            .unwrap();
        assert_eq!(meta.journal_held_back().unwrap().len(), 0, "premise");
        meta.add_pending_upload(&hash, f).unwrap();
        if lost {
            meta.note_unrecoverable_chunks(&[(hash, f)], false).unwrap();
        }
        let rows = meta.take_shippable(usize::MAX).unwrap();
        (meta, rows.into_iter().map(|(_, rec)| rec).collect())
    }

    /// A grant does not go into the log ahead of a row under its directory that
    /// stays, whatever stream the row is of and however that stream gave the
    /// directory up: the node that gets the directory would run on a state
    /// without the row. A grant of another directory goes on, and so
    /// does the root's own; `status` knows the one that waits.
    #[test]
    fn a_grant_does_not_overtake_a_row_under_its_directory() {
        let (d, elsewhere) = ((3 << 40) | 900, (3 << 40) | 902);
        let gen = (1u64 << 32) | 5;
        let ended = |through| LogRecord::DelegateNodeEnded {
            node: 3,
            gen,
            through,
        };
        let part = LogRecord::SubtreeReleased {
            node: 3,
            gen,
            dir: d,
            at: 1,
        };
        let whole = LogRecord::StreamReleased {
            node: 3,
            gen,
            through: 1,
        };
        let mut overtaken = Vec::new();
        for (name, row_of, handed) in [
            ("a part released by a row", gen, Some(part)),
            ("the stream released by a row", gen, Some(whole)),
            ("ended without a row", gen, Some(ended(1))),
            ("the root's own row", 0, None),
        ] {
            for lost in [false, true] {
                let (meta, ships) = shipped_with_a_grant_after(1, row_of, handed.clone(), d, lost);
                let grant = |rec: &LogRecord| matches!(rec, LogRecord::DelegateNode { .. });
                assert!(
                    !ships
                        .iter()
                        .any(|rec| matches!(rec, LogRecord::WriteManifest { .. })),
                    "premise: the row stays"
                );
                if ships.iter().any(grant) {
                    overtaken.push((name, lost));
                } else {
                    assert_eq!(meta.held_summary().grants, [(d, 2)].into(), "{name}");
                }
            }
        }
        let (meta, _) = shipped_with_a_grant_after(1, 0, None, d, false);
        let back = meta.journal_held_back().unwrap();
        assert_eq!(meta.journal_rows_at(&back).unwrap().len(), back.len());
        meta.journal_rows_at(&[u64::MAX].into())
            .expect_err("a row whose keys are not known is not left out");
        assert_eq!(overtaken, [], "the grant shipped ahead of the row");
        for (me, dir) in [(1, elsewhere), (2, d)] {
            let (_, ships) = shipped_with_a_grant_after(me, 0, None, dir, false);
            assert!(
                ships
                    .iter()
                    .any(|rec| matches!(rec, LogRecord::DelegateNode { node: 2, .. })),
                "a grant elsewhere or to the root itself waits: {ships:?}"
            );
        }
    }
}
