//! No journal row leaves this node naming a chunk that S3 may lack.
//!
//! # The problem
//!
//! A row's chunks are in S3 when its pending rows are acked, and may be
//! gone when it leaves: bucket GC deletes a chunk that no log row names,
//! and a row that has not shipped is in no log. An outage or a suspend
//! between the two is enough. The engine's `ship_gate` module has the GC
//! side of the argument and what a proof is; this is the journal's side.
//!
//! # The rule
//!
//! [`Meta::take_shippable`] (every segment) and
//! [`Meta::delegate_txs_from`] (a delegate's stream and its backup) ask the
//! installed [`ShipGate`] for a proof of each chunk a row names. Which
//! records name chunks is said in one place, [`LogRecord::manifests`]. A
//! chunk without a proof is enrolled as a pending upload again
//! ([`Meta::enrol_unproven`]). A pending row is all the ship plan needs: it
//! defers the transaction and what conflicts with it, ships everything
//! else, and the next upload pass asks S3 (or uploads the bytes again).
//!
//! If a peer vouches for the chunk and one read of the condemned pointer
//! decides whether that counts ([`Proof::Vouched`]), it is not enrolled yet.
//! The row and everything behind it wait for that read, which the next round
//! makes; if it fails, no vouch counts until one succeeds, and the chunks are
//! enrolled.
//!
//! # Chunks of the base
//!
//! An append to a large file names every old chunk of it. Those are exempt
//! when the file's current version names them: then the log names them
//! right up to this row, so GC keeps them. "Current" is checked, never
//! taken from the record:
//! - `base_manifest` must be what the replica held just before the
//!   transaction (its captured before-image). A row over a base that
//!   another node has since replaced has all its chunks checked;
//! - the replica must have been read to the log's head within the life of
//!   a proof ([`ShipGate::tailed`]). A row that needs this and has no such
//!   read waits for the next round's tail; it is not enrolled.
//!
//! A segment is created at the sequence after the replica's, or not at all,
//! so no other row can come between the version checked and this one.
//!
//! # Clones
//!
//! A `Clone` names every file of a snapshot. All of it is exempt under the
//! same two conditions, with the snapshot in the place of the base: its row
//! is in this replica with the clone's root, and is not one that this node
//! has yet to ship. GC keeps the chunks of every snapshot whose row is in
//! the log. Otherwise (deleted since, say) every chunk is checked.
//!
//! A delegate's stream does not ask for the tail: what it sends is appended
//! by the root, whose own ship applies the whole rule.
//!
//! # The bytes stay until the row is in the log
//!
//! Enrolling a chunk again helps only if somebody still has the bytes. So
//! each row's transaction, before it commits, has the cache hold the chunks
//! the row adds ([`ShipGate::hold`]); the hold goes once the row has left
//! the journal into the log. An operation this node forwarded is held the
//! same way from its acceptance until the log has its rid, and a row taken
//! back out of the journal keeps its hold while replays are queued. Holds
//! are in memory, and a mount takes them again ([`Meta::enrol_unshipped`]).
//!
//! The manifest of a large file names its chunks through a list, and a row of
//! another node may come without that list. The chunks of the pending rows are
//! held then: a forwarder says which ones S3 lacks. A row adopted from a backup
//! comes with no such word. Until the upload pass has read the list, no copy is
//! evicted that nobody here has seen in S3 ([`ToHold::unnamed`]). Then the row
//! holds its chunks by name ([`Meta::hold_listed`]). A list recorded as lost
//! ends the wait too: without it nobody can say what the file's chunks are.
//!
//! The chunks of a base are not held: the log names them, and a file may be
//! far larger than the cache. If another node replaces the file's version
//! during an outage longer than GC's horizon, a row over the old one can
//! find a chunk of its base gone from S3 and from here. It is then held for
//! good, visibly; it never ships dangling.
//!
//! # What waits behind a row that is held here
//!
//! While its chunks are enrolled, what waits behind any deferred row
//! (`store::held`): in a ship, only
//! transactions that conflict with it; in a delegate's stream, everything
//! after it, because the stream keeps its order.

use crate::error::MetaError;
use crate::mutate::MutateOp;
use crate::record::{LogRecord, NamedManifest};
use crate::rid::Rid;
use crate::store::{held, journal, local, misc, spec, Meta};
use constellation_fs_core::{ChunkInfo, Ino, Manifest};
use constellation_types::clock::HonourMs;
use fjall::Readable;
use replicix_chunkfmt::ChunkHash;
use std::collections::{BTreeSet, HashSet};
use std::sync::atomic::Ordering;
use std::sync::Arc;

/// What the engine knows of S3 and of the log's head.
pub trait ShipGate: Send + Sync {
    /// What says that S3 holds `hash` now.
    fn proof(&self, hash: &ChunkHash) -> Proof;
    /// S3 holds `hash`: the request that said so was sent at `asked`.
    fn proven(&self, hash: &ChunkHash, asked: HonourMs);

    /// The GC round under which each of `chunks` was proven, if it is one
    /// round and the last one seen: what a peer needs to rely on them.
    fn vouch(&self, chunks: &HashSet<ChunkHash>) -> Option<Round>;
    /// The peer that has `chunks` vouches for them under `round`.
    fn vouched(&self, chunks: &HashSet<ChunkHash>, round: Round);
    /// Have the next upload pass ask which round is the last one.
    fn want_round(&self);
    fn wants_round(&self) -> bool;
    /// The last round published is `round`, which condemned the chunks
    /// `listed` (hex), by a request sent at `asked`.
    fn observed(&self, round: Round, listed: Arc<HashSet<String>>, asked: HonourMs);
    /// The look failed. Until one succeeds nothing is [`Proof::Vouched`]:
    /// rows that wait for a look keep everything behind them back, and rows
    /// whose chunks are enrolled do not.
    fn look_failed(&self);

    /// The stamp of a read of the log to its head that is good now, if the
    /// replica (at `applied`) holds everything that read found.
    fn tailed(&self, applied: u64) -> Option<HonourMs>;
    /// The log ended at segment `head`, by a request sent at `asked`.
    fn note_tail(&self, asked: HonourMs, head: u64);

    /// The chunk list of a spilled manifest, if it is at hand.
    fn chunk_list(&self, blob: &ChunkHash) -> Option<Arc<Vec<ChunkHash>>>;
    /// Have the next upload pass fetch the list `blob`.
    fn want_list(&self, blob: &ChunkHash, want: WantList);
    /// The lists wanted, and why.
    fn wanted_lists(&self) -> Vec<(ChunkHash, WantList)>;
    /// The list `blob` was read.
    fn list_read(&self, blob: &ChunkHash, chunks: Vec<ChunkHash>);

    /// The batch just taken: the oldest stamp it rests on. `None`: it names
    /// no chunk.
    fn set_ship_bound(&self, oldest: Option<HonourMs>);
    /// By when the PUT of the segment built from the last batch must have
    /// ended. Taken once: it says nothing about any later segment.
    fn take_put_deadline(&self) -> Option<HonourMs>;

    /// The chunks enrolled here since S3 was last asked for them: a `HEAD`
    /// most likely settles each.
    fn checks(&self) -> Vec<ChunkHash>;
    /// S3 was asked for `hash`, or nothing waits for it any more.
    fn checked(&self, hash: &ChunkHash);
    /// These chunks were enrolled again, or (empty) rows wait for a look or
    /// a tail: run a round. One is asked for at a time, until its upload pass
    /// begins ([`Self::pass_begins`]).
    fn held_back(&self, enrolled: &[(Ino, ChunkHash)]);
    /// An upload pass over all files begins. It sees all that waits by now.
    fn pass_begins(&self);
    /// Rows may be able to ship now: run a round, whatever was asked for
    /// before. A pass on its way may still take long, and these rows do not
    /// need the next one. (Not for a caller that runs on every event.)
    fn can_ship(&self);
    /// Rows of these files passed.
    fn passed(&self, inos: &[Ino]);
    /// The files whose rows wait here, oldest first (`status`).
    fn waiting(&self) -> Vec<Waiting>;

    /// Keep `what` in the cache for `holder`, in place of what it held.
    fn hold(&self, holder: Holder, what: ToHold);
    /// Whose hold is [`ToHold::unlisted`].
    fn unlisted(&self) -> Vec<Holder>;
    /// Holders that have waited for longer than a proof lasts, and those of
    /// their chunks that nothing says S3 has any more. Empty when it was
    /// asked lately.
    fn overdue(&self) -> Vec<(Holder, Vec<(Ino, ChunkHash)>)>;
    /// Whatever these hold may go.
    fn release(&self, holders: Vec<Holder>);
    /// Everyone who holds chunks.
    fn holders(&self) -> Vec<Holder>;
}

/// Which GC round: the condemned pointer's epoch and publication time. Two
/// rounds never share one.
pub type Round = (u64, i64);

/// See [`ShipGate::proof`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Proof {
    /// By a request sent at this time, late enough to rely on.
    Good(HonourMs),
    /// By a peer that proved it under some GC round. One read of the
    /// condemned pointer decides whether that is still the last round.
    Vouched,
    None,
}

/// What a chunk is kept in the cache for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Holder {
    /// The journal row with this seq.
    Row(u64),
    /// An own operation another node executes.
    Forward(Rid),
}

/// What the cache keeps for a [`Holder`].
#[derive(Debug, Default)]
pub struct ToHold {
    pub chunks: Vec<(Ino, ChunkHash)>,
    /// A chunk list was not at hand: `chunks` lacks what it names.
    pub unlisted: bool,
    /// Nothing here says which of those chunks S3 may lack: keep every copy
    /// that may be the only one.
    pub unnamed: bool,
}

/// Rows of one file that wait for the gate.
#[derive(Debug, Clone, Copy)]
pub struct Waiting {
    pub ino: Ino,
    /// Chunks enrolled again since a row of the file last passed.
    pub chunks: u64,
    pub since: std::time::Instant,
}

/// Why the gate asks for a spilled manifest's chunk list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WantList {
    /// To judge its row at the next ship.
    Judge,
    /// To compare with, as the base of another: one that is gone counts as
    /// empty.
    Base,
    /// Its row is in the log already and no ship will judge it: every chunk
    /// of the list must be enrolled. Wins over the others.
    Enrol,
}

/// What the gate says of one transaction's rows.
#[derive(Debug, Default)]
struct Verdict {
    /// Chunks to enrol.
    unproven: BTreeSet<(Ino, ChunkHash)>,
    /// Chunks that a peer vouches for: one look decides.
    vouched: BTreeSet<(Ino, ChunkHash)>,
    /// Spilled manifests whose chunk list is not at hand.
    spilled: BTreeSet<(Ino, ChunkHash)>,
    /// It rests on a tail there has not been.
    needs_tail: bool,
    oldest: Option<HonourMs>,
    inos: BTreeSet<Ino>,
}

impl Verdict {
    fn passes(&self) -> bool {
        self.unproven.is_empty()
            && self.vouched.is_empty()
            && self.spilled.is_empty()
            && !self.needs_tail
    }

    /// For rows no ship asks about again: enrolled, and still acked by the
    /// one look if that is enough.
    fn enrol_vouched(&mut self, gate: &dyn ShipGate) {
        if !self.vouched.is_empty() {
            gate.want_round();
            self.unproven.append(&mut self.vouched);
        }
    }

    fn rests_on(&mut self, stamp: HonourMs) {
        self.oldest = Some(self.oldest.map_or(stamp, |old| old.min(stamp)));
    }

    /// `None`: there is no good tail. `Some(None)`: a delegate's stream,
    /// where the root asks for it.
    fn rests_on_tail(&mut self, tail: Option<Option<HonourMs>>) {
        match tail {
            Some(Some(stamp)) => self.rests_on(stamp),
            Some(None) => {}
            None => self.needs_tail = true,
        }
    }
}

/// The chunks a manifest names.
enum Named {
    Chunks(HashSet<ChunkHash>),
    /// Its list is not at hand.
    Unknown(ChunkHash),
}

fn named(gate: &dyn ShipGate, manifest: &Manifest) -> Named {
    match &manifest.chunks {
        ChunkInfo::Inline(chunks) => Named::Chunks(chunks.values().copied().collect()),
        ChunkInfo::Spilled(blob) => match gate.chunk_list(blob) {
            Some(list) => Named::Chunks(list.iter().copied().chain([*blob]).collect()),
            None => Named::Unknown(*blob),
        },
    }
}

/// The chunks `row` names and its base does not, with the list blob of a
/// spilled manifest, and whether that is known for certain: a list that is
/// not at hand counts as its blob only.
fn added(gate: &dyn ShipGate, row: NamedManifest<'_>) -> (HashSet<ChunkHash>, bool) {
    let of = |bytes: &[u8]| match Manifest::decode(bytes).map(|m| named(gate, &m)) {
        Ok(Named::Chunks(chunks)) => (chunks, true),
        Ok(Named::Unknown(blob)) => (HashSet::from([blob]), false),
        Err(_) => (HashSet::new(), false),
    };
    let (mut chunks, mut certain) = of(row.manifest);
    if let Some(base) = row.base {
        let (base, known) = of(base);
        certain &= known;
        chunks.retain(|hash| !base.contains(hash));
    }
    (chunks, certain)
}

/// The chunk list of `row`, if it is not at hand.
fn unlisted(gate: &dyn ShipGate, row: NamedManifest<'_>) -> Option<ChunkHash> {
    match named(gate, &Manifest::decode(row.manifest).ok()?) {
        Named::Chunks(_) => None,
        Named::Unknown(blob) => Some(blob),
    }
}

/// What `rows` add, if that is certain, without `pending`.
fn added_by<'a>(
    gate: &dyn ShipGate,
    rows: impl Iterator<Item = NamedManifest<'a>>,
    pending: &[ChunkHash],
) -> Option<HashSet<ChunkHash>> {
    let mut out = HashSet::new();
    for row in rows {
        let (chunks, certain) = added(gate, row);
        if !certain {
            return None;
        }
        out.extend(chunks);
    }
    for hash in pending {
        out.remove(hash);
    }
    Some(out)
}

/// The transaction the row `seq` belongs to: its first seq and capture.
fn tx_of(r: &impl Readable, meta: &Meta, seq: u64) -> Result<(u64, Option<u64>), MetaError> {
    let Some(guard) = r.range(&meta.journal_tx, ..=local::tx_key(seq)).next_back() else {
        return Ok((seq, None));
    };
    let (k, v) = guard.into_inner()?;
    let first = local::decode_tx_key(&k)?;
    let head: local::JournalTxHead = postcard::from_bytes(&v)?;
    Ok(if first <= seq && seq <= head.last {
        (first, head.spec_seq)
    } else {
        (seq, None)
    })
}

impl Meta {
    /// Install the gate. Without one (tools, the simulation, tests of the
    /// store) rows ship once their pending rows are acked.
    pub fn set_ship_gate(&self, gate: Arc<dyn ShipGate>) {
        *self.ship_gate.write().unwrap() = Some(gate);
    }

    pub fn ship_gate(&self) -> Option<Arc<dyn ShipGate>> {
        self.ship_gate.read().unwrap().clone()
    }

    /// The chunks `manifest` names, or `None` if nobody can tell now: it cannot be
    /// decoded, or its chunk list is not at hand.
    pub(super) fn chunks_named(&self, manifest: &[u8]) -> Option<HashSet<ChunkHash>> {
        let manifest = Manifest::decode(manifest).ok()?;
        if let ChunkInfo::Inline(chunks) = &manifest.chunks {
            return Some(chunks.values().copied().collect());
        }
        match named(&*self.ship_gate()?, &manifest) {
            Named::Chunks(chunks) => Some(chunks),
            Named::Unknown(_) => None,
        }
    }

    /// The transaction about to commit journals these rows: hold what they
    /// add. (One that is dropped instead leaves holds under seqs the next
    /// one uses; they go with its rows.)
    pub(crate) fn hold_chunks_of_rows(
        &self,
        r: &impl Readable,
        seqs: &[u64],
    ) -> Result<(), MetaError> {
        if seqs.is_empty() {
            return Ok(());
        }
        let Some(gate) = self.ship_gate() else {
            return Ok(());
        };
        for seq in seqs {
            if let Some(row) = r.get(&self.journal_ks, journal::seq_key(*seq))? {
                self.hold_row(r, &*gate, *seq, &LogRecord::from_postcard(&row)?)?;
            }
        }
        Ok(())
    }

    /// Hold what the row `seq` adds. If a chunk list is not at hand
    /// ([`Self::hold_listed`] comes back to it):
    /// - the pending rows of the file name what a forwarder said S3 lacks;
    /// - an adopted row comes without such a word. Until the list is read, or
    ///   recorded as lost and with it the file, any copy may be the last one.
    fn hold_row(
        &self,
        r: &impl Readable,
        gate: &dyn ShipGate,
        seq: u64,
        rec: &LogRecord,
    ) -> Result<(), MetaError> {
        let mut what = ToHold::default();
        for row in rec.manifests() {
            let (chunks, _) = added(gate, row);
            what.chunks.extend(chunks.into_iter().map(|h| (row.ino, h)));
            let Some(blob) = unlisted(gate, row) else {
                continue;
            };
            what.unlisted = true;
            let pending = misc::pending_for_ino_tx(r, self, row.ino)?;
            what.chunks
                .extend(pending.into_iter().map(|h| (row.ino, h)));
            what.unnamed |= held::list_is_awaited_tx(r, self, row.ino, &blob)?;
        }
        gate.hold(Holder::Row(seq), what);
        Ok(())
    }

    /// Hold again, now by name, for the rows whose chunk list was not at
    /// hand when they were held. After the upload pass has read lists or has
    /// recorded one as lost.
    pub fn hold_listed(&self) -> Result<(), MetaError> {
        let Some(gate) = self.ship_gate() else {
            return Ok(());
        };
        let waiting = gate.unlisted();
        if waiting.is_empty() {
            return Ok(());
        }
        // Under the writer lock, as in `release_shipped`: a row that leaves
        // the journal meanwhile must not be held again.
        let tx = self.db.write_tx();
        for holder in waiting {
            let Holder::Row(seq) = holder else {
                continue;
            };
            if let Some(row) = tx.get(&self.journal_ks, journal::seq_key(seq))? {
                self.hold_row(&tx, &*gate, seq, &LogRecord::from_postcard(&row)?)?;
            }
        }
        Ok(())
    }

    /// Hold what an own operation adds that another node executes.
    pub(crate) fn hold_chunks_of_forward(&self, rid: Rid, op: &MutateOp) {
        let Some(gate) = self.ship_gate() else {
            return;
        };
        // (The flush that made the op left its list here.)
        let chunks: Vec<_> = op
            .manifests()
            .flat_map(|row| {
                let ino = row.ino;
                added(&*gate, row)
                    .0
                    .into_iter()
                    .map(move |hash| (ino, hash))
            })
            .collect();
        if !chunks.is_empty() {
            let what = ToHold {
                chunks,
                ..ToHold::default()
            };
            gate.hold(Holder::Forward(rid), what);
        }
    }

    /// What this node can say to the node it sends `rows` to, about the
    /// chunks they add and that are not `pending`: the GC round under which
    /// it proved them. The base's chunks are not covered.
    pub fn vouch<'a>(
        &self,
        rows: impl Iterator<Item = NamedManifest<'a>>,
        pending: &[ChunkHash],
    ) -> Option<Round> {
        let gate = self.ship_gate()?;
        let chunks = added_by(&*gate, rows, pending)?;
        gate.vouch(&chunks)
    }

    /// The sender of `rows` said `round` ([`Self::vouch`]).
    pub fn take_vouch<'a>(
        &self,
        rows: impl Iterator<Item = NamedManifest<'a>>,
        pending: &[ChunkHash],
        round: Round,
    ) {
        let Some(gate) = self.ship_gate() else {
            return;
        };
        if let Some(chunks) = added_by(&*gate, rows, pending) {
            gate.vouched(&chunks, round);
        }
    }

    /// Release the holds of forwarded operations the log has, and of rows
    /// that left the journal other than by a ship. Those stay while replays
    /// are queued: the bytes of such a row are needed again.
    pub fn settle_ship_holds(&self) -> Result<(), MetaError> {
        let Some(gate) = self.ship_gate() else {
            return Ok(());
        };
        self.release_shipped(&*gate)?;
        self.enrol_overdue(&*gate)
    }

    /// Drop the holds of what the log has.
    fn release_shipped(&self, gate: &dyn ShipGate) -> Result<(), MetaError> {
        let stale = self.ship_holds_stale.load(Ordering::SeqCst);
        let holders: Vec<Holder> = gate
            .holders()
            .into_iter()
            .filter(|holder| stale || matches!(holder, Holder::Forward(_)))
            .collect();
        if holders.is_empty() {
            return Ok(());
        }
        // Under the writer lock: a hold is taken before its transaction
        // commits, and none may be open between the two looks.
        let tx = self.db.write_tx();
        let awaited: HashSet<Rid> = self
            .forwarded_awaiting_log()?
            .into_iter()
            .map(|(rid, _)| rid)
            .collect();
        let replays = self.has_pending_replays();
        let mut gone = Vec::new();
        for holder in holders {
            let left = match holder {
                Holder::Forward(rid) => !replays && !awaited.contains(&rid),
                Holder::Row(seq) => {
                    !replays && tx.get(&self.journal_ks, journal::seq_key(seq))?.is_none()
                }
            };
            if left {
                gone.push(holder);
            }
        }
        if stale && !replays {
            self.ship_holds_stale.store(false, Ordering::SeqCst);
        }
        drop(tx);
        gate.release(gone);
        Ok(())
    }

    /// Enrol what a row or a forward that has waited for long needs: this
    /// node may be the only one with the bytes, so it looks after them until
    /// the log names them, also when another node is to ship them.
    fn enrol_overdue(&self, gate: &dyn ShipGate) -> Result<(), MetaError> {
        let overdue = gate.overdue();
        if !overdue.is_empty() {
            let r = self.db.read_tx();
            let mut lapsed = Verdict::default();
            for (holder, chunks) in overdue {
                let row = match holder {
                    Holder::Row(seq) => {
                        let key = journal::seq_key(seq);
                        let row = r.get(&self.journal_ks, &key)?;
                        row.map(|v| journal::decode_row(&key, &v)).transpose()?
                    }
                    Holder::Forward(_) => None,
                };
                match row {
                    // By the rule its ship applies: a clone's chunks, say, are
                    // the snapshot's, and not asked for while that is in the
                    // log. (A ship judges the tail this rests on.)
                    Some((seq, rec)) => {
                        let at = tx_of(&r, self, seq)?;
                        self.judge_tx(&r, gate, at, [&rec], true, &mut lapsed)?;
                    }
                    None => lapsed.unproven.extend(chunks),
                }
            }
            drop(r);
            if !lapsed.vouched.is_empty() {
                gate.want_round();
            }
            self.enrol_verdict(gate, &lapsed)?;
        }
        Ok(())
    }

    /// Judge one manifest. `before`: the inode's manifest just before
    /// its transaction, as far as that is known.
    fn judge(
        gate: &dyn ShipGate,
        NamedManifest {
            ino,
            base,
            manifest,
            ..
        }: NamedManifest<'_>,
        want: WantList,
        before: impl FnOnce() -> Result<Option<Vec<u8>>, MetaError>,
        tail: impl FnOnce() -> Option<Option<HonourMs>>,
        out: &mut Verdict,
    ) -> Result<(), MetaError> {
        out.inos.insert(ino);
        // (A manifest nobody can decode names nothing that can be checked;
        // the planner treats it as naming everything, as it always did.)
        let Ok(decoded) = Manifest::decode(manifest) else {
            return Ok(());
        };
        let chunks = match named(gate, &decoded) {
            Named::Chunks(chunks) => chunks,
            Named::Unknown(blob) => {
                gate.want_list(&blob, want);
                out.spilled.insert((ino, blob));
                return Ok(());
            }
        };
        let mut unproven: Vec<ChunkHash> = Vec::new();
        let mut vouched: Vec<ChunkHash> = Vec::new();
        for hash in &chunks {
            match gate.proof(hash) {
                Proof::Good(stamp) => out.rests_on(stamp),
                Proof::Vouched => vouched.push(*hash),
                Proof::None => unproven.push(*hash),
            }
        }
        if unproven.is_empty() && vouched.is_empty() {
            return Ok(());
        }
        // Only now does the base matter.
        let base = base.and_then(|bytes| Manifest::decode(bytes).ok().map(|m| (bytes, m)));
        if let Some((bytes, base)) = base {
            if before()?.as_deref() == Some(bytes) {
                let live = match named(gate, &base) {
                    Named::Chunks(chunks) => chunks,
                    Named::Unknown(blob) => {
                        gate.want_list(&blob, WantList::Base);
                        if let ChunkInfo::Spilled(own) = &decoded.chunks {
                            out.spilled.insert((ino, *own));
                            return Ok(());
                        }
                        // An inline manifest over a spilled base (a
                        // truncate): few chunks, so check them all.
                        HashSet::new()
                    }
                };
                let checked = unproven.len() + vouched.len();
                unproven.retain(|hash| !live.contains(hash));
                vouched.retain(|hash| !live.contains(hash));
                if unproven.len() + vouched.len() < checked {
                    out.rests_on_tail(tail());
                }
            }
        }
        out.unproven
            .extend(unproven.into_iter().map(|hash| (ino, hash)));
        out.vouched
            .extend(vouched.into_iter().map(|hash| (ino, hash)));
        Ok(())
    }

    /// Judge the rows of one transaction, which starts at journal seq `seq`
    /// and is captured under `spec_seq`.
    /// `stream`: for a delegate's stream (see the module doc).
    fn judge_tx<'a>(
        &self,
        r: &impl Readable,
        gate: &dyn ShipGate,
        (seq, spec_seq): (u64, Option<u64>),
        records: impl IntoIterator<Item = &'a LogRecord>,
        stream: bool,
        out: &mut Verdict,
    ) -> Result<(), MetaError> {
        let tail = || {
            if stream {
                return Some(None);
            }
            let applied = super::applied_seq_at(r, &self.local).ok()?;
            gate.tailed(applied).map(Some)
        };
        for rec in records {
            if self.clones_a_logged_snapshot(r, rec, seq)? {
                out.rests_on_tail(tail());
                continue;
            }
            for named in rec.manifests() {
                Self::judge(
                    gate,
                    named,
                    WantList::Judge,
                    || match spec_seq {
                        Some(spec) => spec::manifest_before(r, self, spec, named.ino),
                        None => Ok(None),
                    },
                    tail,
                    out,
                )?;
            }
        }
        Ok(())
    }

    /// Whether `rec`, journaled at or after `seq`, is a clone of a snapshot
    /// whose row is in the log.
    fn clones_a_logged_snapshot(
        &self,
        r: &impl Readable,
        rec: &LogRecord,
        seq: u64,
    ) -> Result<bool, MetaError> {
        let LogRecord::Clone {
            source_path,
            snapshot,
            root_hash,
            ..
        } = rec
        else {
            return Ok(false);
        };
        let Some(row) = self
            .snapshots_at(r, Some(source_path))?
            .into_iter()
            .find(|row| row.name == *snapshot && row.root_hash == *root_hash)
        else {
            return Ok(false);
        };
        let from = journal::acked_watermark(r, &self.local)?.saturating_add(1);
        if from >= seq {
            return Ok(true);
        }
        for guard in r.range(
            &self.journal_ks,
            journal::seq_key(from)..journal::seq_key(seq),
        ) {
            let (k, v) = guard.into_inner()?;
            if let (_, LogRecord::SnapCreate { id, .. } | LogRecord::SnapCreate2 { id, .. }) =
                journal::decode_row(&k, &v)?
            {
                if id == row.id {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    /// The part of `batch` (whole transactions, in journal order) that may
    /// ship now, and whether something was enrolled, so that the plan must
    /// be made again.
    pub(crate) fn gate_batch(
        &self,
        r: &impl Readable,
        gate: &dyn ShipGate,
        batch: &mut Vec<(u64, LogRecord)>,
    ) -> Result<bool, MetaError> {
        let mut verdict = Verdict::default();
        let mut cut = None;
        let mut at = 0;
        while at < batch.len() {
            let row = &batch[at];
            if row.1.manifests().next().is_none() {
                at += 1;
                continue;
            }
            let (first, spec_seq) = tx_of(r, self, row.0)?;
            self.judge_tx(r, gate, (first, spec_seq), [&row.1], false, &mut verdict)?;
            if cut.is_none() && !verdict.passes() {
                cut = Some(first);
            }
            if verdict.needs_tail {
                break;
            }
            at += 1;
        }
        if !verdict.vouched.is_empty() {
            gate.want_round();
        }
        if self.enrol_verdict(gate, &verdict)? {
            return Ok(true);
        }
        // Nothing new to enrol: what does not pass waits for a tail, or for
        // rows the planner did not count against it. Either way it stays.
        if let Some(first) = cut {
            batch.retain(|(seq, _)| *seq < first);
            gate.held_back(&[]);
        }
        gate.set_ship_bound(verdict.oldest);
        let inos: Vec<Ino> = batch
            .iter()
            .flat_map(|(_, rec)| rec.manifests())
            .map(|named| named.ino)
            .collect();
        gate.passed(&inos);
        Ok(false)
    }

    /// Whether a delegate may send the transaction `records` now; enrols
    /// what is missing if not.
    pub(crate) fn gate_stream_tx(
        &self,
        r: &impl Readable,
        gate: &dyn ShipGate,
        at: (u64, Option<u64>),
        records: &[LogRecord],
    ) -> Result<bool, MetaError> {
        let mut verdict = Verdict::default();
        self.judge_tx(r, gate, at, records, true, &mut verdict)?;
        if !verdict.vouched.is_empty() {
            gate.want_round();
        }
        if !verdict.passes() && !self.enrol_verdict(gate, &verdict)? {
            gate.held_back(&[]);
        }
        Ok(verdict.passes())
    }

    /// Enrol every chunk `named` names that has no good proof, except those
    /// of its base if that is the file's version here now.
    /// Returns whether a row is new. For a manifest about to be
    /// forwarded: the sequencer judges the base again when it ships.
    pub fn enrol_unproven(&self, named: NamedManifest<'_>) -> Result<bool, MetaError> {
        let Some(gate) = self.ship_gate() else {
            return Ok(false);
        };
        let r = self.db.read_tx();
        let mut verdict = Verdict::default();
        Self::judge(
            &*gate,
            named,
            WantList::Judge,
            || {
                super::ns::get_inode_record(&r, &self.ns, named.ino)?
                    .and_then(|rec| rec.manifest)
                    .map(|p| super::ns::resolve_payload(&r, &self.blobs, &p))
                    .transpose()
            },
            || Some(None),
            &mut verdict,
        )?;
        drop(r);
        // (The sequencer gets proofs that are good now, or is told that the
        // chunk is pending here.)
        verdict.enrol_vouched(&*gate);
        self.enrol_verdict(&*gate, &verdict)
    }

    /// Enrol again every chunk that `records` name and nothing proves now:
    /// for rows that are in the log although no ship vouched for the moment
    /// they got there. That is a segment whose PUT ended after its bound,
    /// and one the tail found (`Meta::match_own_segment`): its PUT was given
    /// up, or its answer was lost, perhaps in an earlier process. Called
    /// before the rows are acked, so a crash in between repeats it. The base
    /// is not exempt: this is not a ship plan.
    pub fn recheck_records<'a>(
        &self,
        records: impl IntoIterator<Item = &'a LogRecord>,
    ) -> Result<bool, MetaError> {
        let Some(gate) = self.ship_gate() else {
            return Ok(false);
        };
        let mut verdict = Verdict::default();
        for named in records.into_iter().flat_map(LogRecord::manifests) {
            Self::judge(
                &*gate,
                NamedManifest {
                    base: None,
                    ..named
                },
                WantList::Enrol,
                || Ok(None),
                || Some(None),
                &mut verdict,
            )?;
        }
        // (No ship asks about these again.)
        verdict.enrol_vouched(&*gate);
        self.enrol_verdict(&*gate, &verdict)
    }

    /// At a mount: enrol the chunks every unshipped row adds. No proof
    /// survives a restart, so the ship would enrol them anyway; doing it now
    /// has them back in S3 (and unevictable) a round earlier, and covers a
    /// row that is in the log already but is not matched as an own segment
    /// (a replica rebuilt from a snapshot past it). Returns how many chunks.
    pub fn enrol_unshipped(&self) -> Result<u64, MetaError> {
        let Some(gate) = self.ship_gate() else {
            return Ok(0);
        };
        let r = self.db.read_tx();
        let from = journal::acked_watermark(&r, &self.local)?.saturating_add(1);
        let mut verdict = Verdict::default();
        for guard in r.range(&self.journal_ks, journal::seq_key(from)..) {
            let (k, v) = guard.into_inner()?;
            let (seq, rec) = journal::decode_row(&k, &v)?;
            if rec.manifests().next().is_none() {
                continue;
            }
            self.hold_row(&r, &*gate, seq, &rec)?;
            // (What the exemptions rest on is judged when the row ships.)
            let at = tx_of(&r, self, seq)?;
            self.judge_tx(&r, &*gate, at, [&rec], true, &mut verdict)?;
        }
        drop(r);
        for (rid, op) in self.own_ops_awaiting_log()? {
            self.hold_chunks_of_forward(rid, &op);
        }
        let enrolled = (verdict.unproven.len() + verdict.spilled.len()) as u64;
        self.enrol_verdict(&*gate, &verdict)?;
        Ok(enrolled)
    }

    /// Write `verdict`'s rows, in one transaction. A chunk that is pending
    /// already keeps its row as it is: one upload serves every claim.
    /// Returns whether a row or a mark is new.
    fn enrol_verdict(&self, gate: &dyn ShipGate, verdict: &Verdict) -> Result<bool, MetaError> {
        if verdict.unproven.is_empty() && verdict.spilled.is_empty() {
            return Ok(false);
        }
        let enrolled: Vec<(Ino, ChunkHash)> = verdict
            .unproven
            .iter()
            .chain(&verdict.spilled)
            .copied()
            .collect();
        // (An unreadable row is an error, so nothing leaves: taken as absent
        // it would be written anew, taken as present never uploaded.)
        super::read_faults::check("pending row of an enrolment")?;
        let mut new = false;
        let mut tx = self.db.write_tx();
        for (ino, hash) in &enrolled {
            if tx
                .get(&self.pending_upload, misc::cr_key(hash, *ino))?
                .is_none()
            {
                misc::add_pending_claim_tx(&mut tx, self, hash, *ino)?;
                new = true;
            }
        }
        for (ino, blob) in &verdict.spilled {
            new |= held::mark_adopted_spill_tx(&mut tx, self, *ino, blob)?;
        }
        tx.commit()?;
        if new {
            gate.held_back(&enrolled);
        }
        Ok(new)
    }
}

/// A gate for tests: `proven` says which chunks S3 has, asked at each ship. The
/// replica always counts as read to the log's head.
#[cfg(any(test, feature = "test-util"))]
pub struct TestGate<F>(pub F);

#[cfg(any(test, feature = "test-util"))]
impl<F: Fn(&ChunkHash) -> bool + Send + Sync> ShipGate for TestGate<F> {
    fn proof(&self, hash: &ChunkHash) -> Proof {
        match self.0(hash) {
            true => Proof::Good(HonourMs(0)),
            false => Proof::None,
        }
    }
    fn proven(&self, _: &ChunkHash, _: HonourMs) {}
    fn vouch(&self, _: &HashSet<ChunkHash>) -> Option<Round> {
        None
    }
    fn vouched(&self, _: &HashSet<ChunkHash>, _: Round) {}
    fn want_round(&self) {}
    fn wants_round(&self) -> bool {
        false
    }
    fn observed(&self, _: Round, _: Arc<HashSet<String>>, _: HonourMs) {}
    fn look_failed(&self) {}
    fn tailed(&self, _: u64) -> Option<HonourMs> {
        Some(HonourMs(0))
    }
    fn note_tail(&self, _: HonourMs, _: u64) {}
    fn chunk_list(&self, _: &ChunkHash) -> Option<Arc<Vec<ChunkHash>>> {
        None
    }
    fn want_list(&self, _: &ChunkHash, _: WantList) {}
    fn wanted_lists(&self) -> Vec<(ChunkHash, WantList)> {
        Vec::new()
    }
    fn list_read(&self, _: &ChunkHash, _: Vec<ChunkHash>) {}
    fn set_ship_bound(&self, _: Option<HonourMs>) {}
    fn take_put_deadline(&self) -> Option<HonourMs> {
        None
    }
    fn checks(&self) -> Vec<ChunkHash> {
        Vec::new()
    }
    fn checked(&self, _: &ChunkHash) {}
    fn held_back(&self, _: &[(Ino, ChunkHash)]) {}
    fn pass_begins(&self) {}
    fn can_ship(&self) {}
    fn passed(&self, _: &[Ino]) {}
    fn waiting(&self) -> Vec<Waiting> {
        Vec::new()
    }
    fn hold(&self, _: Holder, _: ToHold) {}
    fn unlisted(&self) -> Vec<Holder> {
        Vec::new()
    }
    fn overdue(&self) -> Vec<(Holder, Vec<(Ino, ChunkHash)>)> {
        Vec::new()
    }
    fn release(&self, _: Vec<Holder>) {}
    fn holders(&self) -> Vec<Holder> {
        Vec::new()
    }
}
