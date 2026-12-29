//! Fix "capture under an epoch hold" (plan 30 §M7 × §M10): a model of
//! file content in the simulation — chunks, dirty on the node that wrote
//! them until that node's upload pass puts them in S3.
//!
//! The daemon's rule is that a manifest reaches the log only once every
//! chunk it names is in S3 (`store::held`'s module doc). A non-owner
//! forwards its manifest at once, saying which chunks are still pending
//! on it; the sequencer enrolls them as remote pending rows before it
//! executes the op, its ship plan defers the transaction (and whatever
//! depends on it) until the rows are acked, and everything else ships.
//! Inside a continuation epoch nothing reaches S3 at all, so every epoch
//! write's chunks sit on a member until the close — and a member that
//! dies with the only copy leaves the hold owner's transaction deferred
//! until it returns, or until the operator drops it
//! (`repair drop-held --remote`).
//!
//! What is modelled, and where the driver hooks it in:
//! - a client `Step::Write(name)` names one fresh chunk, dirty on its
//!   node ([`ChunkWorld::write`] plus the node's own `pending_upload`
//!   row), and submits `MutateOp::SetManifest` like the FUSE close does;
//! - a `MutateRequest` carrying a manifest enrolls, on the receiver, the
//!   named chunks still pending on the sender ([`ChunkWorld::pending_on`]
//!   asks the sender's replica, as `cli::forwarded_pending_chunks` asks
//!   the local one — a replay by rid after a deposition carries the
//!   deposed owner's remote rows on the same way);
//! - `Action::UploadDirtyChunks` runs [`ChunkWorld::upload_pass`]: with
//!   S3 reachable, this node's own dirty chunks go up and their rows are
//!   acked; a remote row is acked when its chunk is in S3 (the daemon's
//!   fallback check; the forwarder's report is not modelled);
//! - every segment PUT is checked at PUT time: a `WriteManifest` naming
//!   a chunk S3 does not hold is a violation ([`ChunkWorld::check_segment`]).
//!
//! - with [`ChunkWorld::proof_ms`], what says that S3 has a chunk wears out,
//!   as the ship gate's proofs do (`store::ship_gate`): a pass enrolls the
//!   chunk of an unshipped row again, and a pass [`ChunkWorld::look_ms`] later
//!   finds it in S3. What the log then says of the order of a grant and an
//!   earlier change is judged at the end ([`grants_ahead_of_rows`]).
//!
//! A node that dies for good keeps its dirty set (its disk), and no one
//! else has the bytes: the run's end applies the operator procedure
//! (`run.rs`).

use constellation_authority::{segment, NodeId};
use constellation_fs_core::{ChunkInfo, Ino, Manifest};
use constellation_meta::store::ship_gate::{ShipGate, TestGate};
use constellation_meta::{LogRecord, Meta, TouchSet};
use constellation_store_s3::LogStore;
use replicix_chunkfmt::{ChunkHash, ChunkLayout};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// One chunk per write, one write per file: 4 KiB.
pub const CHUNK_SIZE: u32 = 4096;

/// ADR-59, over a run's operator drops (`DroppedHeld`).
#[derive(Debug, Default, Clone, Copy)]
pub struct DropCounts {
    pub drops: u64,
    /// Rows rolled back and queued for replay.
    pub requeued: u64,
    /// Held rows the drop redid in place (`DroppedHeld::redone`).
    pub redone: u64,
    /// Acknowledged operations the drops listed as lost (`acked_lost`).
    pub acked_lost: u64,
    /// ADR-59 part B: follow-up decisions (expected 0).
    pub follow_ups: u64,
    /// Drops refused because what they lose has changed since the look.
    pub changed: u64,
}

/// The grants that the log has ahead of an earlier change of the same journal
/// under the granted directory: the node that gets it runs without the change.
/// By the directories in which the inodes were made, so for a run without moves
/// between directories.
pub async fn grants_ahead_of_rows(log: &LogStore) -> Vec<String> {
    let mut parent: HashMap<Ino, Ino> = HashMap::new();
    // (holder, tenure, journal row, directory, node, segment)
    let mut grants: Vec<(NodeId, u64, u64, Ino, NodeId, u64)> = Vec::new();
    let mut ahead = Vec::new();
    let mut next = 1;
    loop {
        let run = log.get_run(next, 8).await.expect("the log");
        if run.is_empty() {
            return ahead;
        }
        for (seq, payload) in run {
            next = seq + 1;
            let seg = segment::decode(&payload).expect("segment");
            for rec in &seg.records {
                if let LogRecord::Mkdir { parent: p, ino, .. }
                | LogRecord::Create { parent: p, ino, .. } = rec
                {
                    parent.insert(*ino, *p);
                }
            }
            // (Atimes ride along behind the rows; a claim's or an epoch's segment
            // has no row at all.)
            let (rowed, rest) = seg.records.split_at(seg.rows.len());
            let atimes = (rest.iter()).all(|r| matches!(r, LogRecord::Atime { .. }));
            assert!(
                rowed.is_empty() || atimes,
                "segment {seq}: which record is of which row"
            );
            let rows = seg.rows.iter().zip(rowed);
            for (&row, rec) in rows {
                let keys = TouchSet::from_records([rec].into_iter());
                if let LogRecord::DelegateNode { node, dirs, .. } = rec {
                    if *node != seg.node {
                        grants.extend(
                            (dirs.iter()).map(|g| (seg.node, seg.epoch, row, g.dir, *node, seq)),
                        );
                    }
                }
                let touched = keys.dentries.iter().map(|(p, _)| *p).chain(keys.inos);
                for ino in touched {
                    let up: Vec<Ino> =
                        std::iter::successors(Some(ino), |i| parent.get(i).copied()).collect();
                    for (holder, epoch, granted, dir, node, at) in &grants {
                        if (*holder, *epoch) == (seg.node, seg.epoch)
                            && row < *granted
                            && *at < seq
                            && up.contains(dir)
                        {
                            ahead.push(format!(
                                "segment {at} of node {holder} grants {dir:#x} to node {node} \
                                 (journal row {granted}) and segment {seq} has the earlier row \
                                 {row}, of inode {ino:#x}"
                            ));
                        }
                    }
                }
            }
        }
    }
}

#[derive(Default)]
pub struct ChunkWorld {
    /// What the bucket holds.
    s3: Mutex<HashSet<ChunkHash>>,
    /// Per node, the chunks only its disk holds.
    dirty: Mutex<HashMap<NodeId, HashSet<ChunkHash>>>,
    /// Each node's replica (kept across restarts with its journal), for
    /// what is pending on a forward's sender.
    metas: Mutex<HashMap<NodeId, Arc<Meta>>>,
    /// Nodes crashed for good (`FaultKind::CrashEpochMember` with no
    /// restart): their dirty chunks never come.
    pub gone: Mutex<BTreeSet<NodeId>>,
    /// Segments that named a chunk S3 did not hold when they were put.
    pub violations: Mutex<Vec<String>>,
    pub writes: AtomicU64,
    /// Chunks `lose_dirty` took off a disk (a fault).
    pub lost: AtomicU64,
    pub uploaded: AtomicU64,
    pub remote_enrolled: AtomicU64,
    pub remote_acked: AtomicU64,
    /// Ship plans seen deferring a transaction (sampled by the run).
    pub deferred_seen: AtomicU64,
    /// Transactions dropped by the run's end-of-run operator procedure.
    pub remote_dropped: AtomicU64,
    /// Every rid the operator's drops rolled back (`DroppedHeld::rolled_back`):
    /// what the oracle treats as the operator's action.
    pub dropped_rids: Mutex<BTreeSet<constellation_meta::Rid>>,
    /// When each operator drop ran (the instant it answered), and the first
    /// instant each rid was rolled back: ADR-58 C3's end-of-run half of
    /// global truth compares them with an unsettled `EIO` and a landing.
    pub drop_times: Mutex<Vec<tokio::time::Instant>>,
    pub dropped_at: Mutex<HashMap<constellation_meta::Rid, tokio::time::Instant>>,
    /// For each of them, the highest log segment that had landed when its
    /// latest drop ran: only a completion past it is the drop's replay.
    pub dropped_head: Mutex<BTreeMap<constellation_meta::Rid, u64>>,
    /// ADR-59, over the run's operator drops.
    pub drop_counts: Mutex<DropCounts>,
    /// The rids the drops reported as acknowledged and lost (`acked_lost`):
    /// the double fault of a lost chunk plus an acknowledged operation that
    /// needs it (`drop_acked_loss_invisible`).
    pub acked_lost_rids: Mutex<BTreeSet<constellation_meta::Rid>>,
    /// Own pending rows found without bytes anywhere (a replay's adopted
    /// manifest of a departed node's chunk): marked unrecoverable.
    pub poisoned: AtomicU64,
    /// Chunk metered-own-rows: the metered upload hold — a round's pass
    /// leaves a node's own chunk dirty until it is this many ms old; only
    /// `Action::UploadAwaited` (an op's or an observed position's
    /// durability need, which the hold exempts) puts it up sooner. 0: no
    /// hold.
    pub hold_ms: AtomicU64,
    /// When each chunk was written (for the hold).
    written_at: Mutex<HashMap<ChunkHash, tokio::time::Instant>>,
    /// How long an upload or a look proves that S3 has a chunk, in ms (0: for
    /// ever).
    pub proof_ms: AtomicU64,
    /// How long it takes to find such a chunk in S3 again, in ms.
    pub look_ms: AtomicU64,
    /// Since when each node looks for a chunk.
    looks_since: Mutex<HashMap<(NodeId, ChunkHash), tokio::time::Instant>>,
    /// When each node last knew it of a chunk.
    proven_at: Mutex<HashMap<(NodeId, ChunkHash), tokio::time::Instant>>,
    /// Chunks of unshipped rows enrolled again for an old proof.
    pub proofs_expired: AtomicU64,
    /// Times the run saw a grant wait behind such a row (sampled).
    pub grants_kept_seen: AtomicU64,
    /// `FaultKind::ChunksUnproven`: the uploader, and whether S3 has lost the
    /// chunks (then an upload pass finds them nowhere).
    pub unproven: Mutex<Option<(NodeId, bool)>>,
    /// Whether the nodes ask at a ship ([`Self::gate`]).
    pub gated: AtomicBool,
    /// Own chunks a round's pass left held.
    pub held_back: AtomicU64,
    /// Own chunks `Action::UploadAwaited` put up past the hold.
    pub awaited_uploaded: AtomicU64,
}

impl ChunkWorld {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn register(&self, node: NodeId, meta: Arc<Meta>) {
        self.metas.lock().unwrap().insert(node, meta);
    }

    /// The manifest of a write naming `hash`.
    pub fn manifest(hash: ChunkHash) -> Vec<u8> {
        Manifest {
            layout: ChunkLayout::new(CHUNK_SIZE),
            file_len: CHUNK_SIZE as u64,
            chunks: ChunkInfo::Inline(BTreeMap::from([(0u64, hash)])),
        }
        .encode()
    }

    /// Whether `node` can tell that a chunk is in S3 which it finds there.
    fn proven_at(&self, node: NodeId) -> bool {
        let unproven = *self.unproven.lock().unwrap();
        unproven.is_none_or(|(uploader, _)| uploader == node)
    }

    /// What says, when `node` ships a row, that S3 has its chunks
    /// (`store::ship_gate`).
    pub fn gate(self: &Arc<Self>, node: NodeId) -> Arc<dyn ShipGate> {
        // (The store that has the gate is in `metas`: a strong reference here would keep every
        // store of the run open, with its threads and files.)
        let world = Arc::downgrade(self);
        Arc::new(TestGate(move |hash: &ChunkHash| {
            world
                .upgrade()
                .is_some_and(|world| world.in_s3(hash) && world.proven_at(node))
        }))
    }

    /// `node` wrote `hash`: dirty there, nowhere else.
    pub fn write(&self, node: NodeId, hash: ChunkHash) {
        self.dirty
            .lock()
            .unwrap()
            .entry(node)
            .or_default()
            .insert(hash);
        self.written_at
            .lock()
            .unwrap()
            .insert(hash, tokio::time::Instant::now());
        self.writes.fetch_add(1, Ordering::Relaxed);
    }

    /// `node` lost the chunks only its disk held (a disk fault, a cache
    /// wiped under the daemon): their pending-upload rows stay, and the
    /// next upload pass finds the bytes nowhere and marks them
    /// unrecoverable (`store::held`). Returns how many it lost.
    pub fn lose_dirty(&self, node: NodeId) -> usize {
        let lost = self
            .dirty
            .lock()
            .unwrap()
            .remove(&node)
            .map_or(0, |lost| lost.len());
        self.lost.fetch_add(lost as u64, Ordering::Relaxed);
        lost
    }

    /// An operator's `repair drop-held` just ran and rolled `rids` back.
    pub fn note_drop(&self, rids: impl IntoIterator<Item = constellation_meta::Rid>) {
        let now = tokio::time::Instant::now();
        self.drop_times.lock().unwrap().push(now);
        let mut at = self.dropped_at.lock().unwrap();
        for rid in rids {
            at.entry(rid).or_insert(now);
        }
    }

    /// The first operator drop at or after `at`, if any.
    pub fn first_drop_from(&self, at: tokio::time::Instant) -> Option<tokio::time::Instant> {
        self.drop_times
            .lock()
            .unwrap()
            .iter()
            .copied()
            .filter(|t| *t >= at)
            .min()
    }

    /// Whether an operator drop at or after `at` rolled `rid` back (a drop
    /// before `at` ran when a sequencer could already settle the rid).
    pub fn rolled_back_from(&self, rid: constellation_meta::Rid, at: tokio::time::Instant) -> bool {
        self.dropped_at
            .lock()
            .unwrap()
            .get(&rid)
            .is_some_and(|t| *t >= at)
    }

    /// How many chunks `lose_dirty` took.
    pub fn chunks_lost(&self) -> u64 {
        self.lost.load(Ordering::Relaxed)
    }

    /// ADR-58 C3's global truth: some chunk exists nowhere now: lost from a
    /// disk (`lose_dirty`), or dirty only on a node gone for good and in no
    /// bucket.
    pub fn has_lost_chunk(&self) -> bool {
        if self.lost.load(Ordering::Relaxed) > 0 {
            return true;
        }
        let gone = self.gone.lock().unwrap().clone();
        let s3 = self.s3.lock().unwrap();
        self.dirty
            .lock()
            .unwrap()
            .iter()
            .any(|(node, chunks)| gone.contains(node) && chunks.iter().any(|c| !s3.contains(c)))
    }

    pub fn in_s3(&self, hash: &ChunkHash) -> bool {
        self.s3.lock().unwrap().contains(hash)
    }

    pub fn dirty_on(&self, node: NodeId) -> usize {
        self.dirty.lock().unwrap().get(&node).map_or(0, |s| s.len())
    }

    /// The chunks a manifest names.
    pub fn named(manifest: &[u8]) -> Vec<ChunkHash> {
        match Manifest::decode(manifest).map(|m| m.chunks) {
            Ok(ChunkInfo::Inline(chunks)) => chunks.into_values().collect(),
            Ok(ChunkInfo::Spilled(blob)) => vec![blob],
            Err(_) => Vec::new(),
        }
    }

    /// Of the chunks `manifest` names, those still pending on `sender`
    /// (its own dirty rows or remote rows it awaits itself): what the
    /// daemon's forward says (`cli::forwarded_pending_chunks`).
    pub fn pending_on(&self, sender: NodeId, manifest: &[u8]) -> Vec<ChunkHash> {
        let Some(meta) = self.metas.lock().unwrap().get(&sender).cloned() else {
            return Vec::new();
        };
        Self::named(manifest)
            .into_iter()
            .filter(|h| meta.upload_pending_for_hash(h).unwrap_or(true))
            .collect()
    }

    /// The receiver of a forwarded manifest enrolls the sender's pending
    /// chunks before the op executes (`authority_driver.rs`'s
    /// `MutateRequest` arm). Returns how many it enrolled.
    pub fn enroll_forwarded(
        &self,
        receiver: &Meta,
        sender: NodeId,
        ino: Ino,
        manifest: &[u8],
    ) -> usize {
        let pending: Vec<ChunkHash> = self
            .pending_on(sender, manifest)
            .into_iter()
            .filter(|h| !self.in_s3(h))
            .collect();
        if pending.is_empty() {
            return 0;
        }
        receiver
            .enroll_remote_chunks(ino, &pending, sender)
            .expect("enroll remote chunks");
        self.remote_enrolled
            .fetch_add(pending.len() as u64, Ordering::Relaxed);
        pending.len()
    }

    /// `node`'s upload pass (`cli::upload_dirty_chunks`), for `ino` only
    /// or everything pending. With S3 reachable: its own dirty chunks go
    /// up and their rows are acked; a remote row is acked once its chunk
    /// is in S3 (whoever put it there). With S3 cut nothing moves.
    pub fn upload_pass(&self, node: NodeId, meta: &Meta, ino: Option<Ino>, s3_up: bool) {
        self.pass(node, meta, ino, s3_up, false)
    }

    /// `Action::UploadAwaited` (chunk metered-own-rows): `node`'s pass
    /// for `inos`, past the metered hold.
    pub fn upload_awaited(&self, node: NodeId, meta: &Meta, inos: &[Ino], s3_up: bool) {
        for ino in inos {
            self.pass(node, meta, Some(*ino), s3_up, true)
        }
    }

    /// A complete pass (a barrier's, a flush's): past the metered hold.
    pub fn upload_forced(&self, node: NodeId, meta: &Meta, ino: Option<Ino>, s3_up: bool) {
        self.pass(node, meta, ino, s3_up, true)
    }

    fn pass(&self, node: NodeId, meta: &Meta, ino: Option<Ino>, s3_up: bool, forced: bool) {
        if !s3_up {
            return;
        }
        let hold = std::time::Duration::from_millis(self.hold_ms.load(Ordering::Relaxed));
        let rows = meta.pending_uploads().unwrap_or_default();
        for (hash, row_ino) in rows {
            if ino.is_some_and(|i| i != row_ino) {
                continue;
            }
            let on_disk = self
                .dirty
                .lock()
                .unwrap()
                .get(&node)
                .is_some_and(|d| d.contains(&hash));
            // As the daemon's pass: a remote row is awaited only when the
            // bytes are not here (`upload.rs` reads the cache first). A
            // deposed holder's replay can mark this node's own chunk
            // remote from the deposed node, whose row is marked remote
            // from this one in turn: uploading what is on disk breaks
            // that cycle.
            if !on_disk && meta.remote_chunk(&hash, row_ino).ok().flatten().is_some() {
                if self.in_s3(&hash) {
                    let acked = meta.ack_remote_chunks(&[hash]).expect("ack remote");
                    self.remote_acked
                        .fetch_add(acked.len() as u64, Ordering::Relaxed);
                }
                continue;
            }
            let look = std::time::Duration::from_millis(self.look_ms.load(Ordering::Relaxed));
            if (self.looks_since.lock().unwrap().get(&(node, hash)))
                .is_some_and(|since| since.elapsed() < look)
            {
                continue;
            }
            // The metered hold: a round's pass leaves a young chunk of
            // this node's own on its disk.
            let young = !hold.is_zero()
                && self
                    .written_at
                    .lock()
                    .unwrap()
                    .get(&hash)
                    .is_some_and(|t| t.elapsed() < hold);
            if young && on_disk && !self.in_s3(&hash) {
                if forced {
                    self.awaited_uploaded.fetch_add(1, Ordering::Relaxed);
                } else {
                    self.held_back.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
            }
            let unproven = *self.unproven.lock().unwrap();
            if let (Some((uploader, lost)), false) = (unproven, on_disk) {
                if lost {
                    self.s3.lock().unwrap().remove(&hash);
                } else if uploader != node {
                    continue;
                }
            }
            // This node's own chunk: on its disk, or already up (a row
            // re-enrolled for content that uploaded under another inode).
            let mine = self
                .dirty
                .lock()
                .unwrap()
                .get_mut(&node)
                .is_some_and(|d| d.remove(&hash));
            if mine || self.in_s3(&hash) {
                if self.s3.lock().unwrap().insert(hash) {
                    self.uploaded.fetch_add(1, Ordering::Relaxed);
                }
                meta.ack_upload(&hash, row_ino).expect("ack upload");
                self.proven_at
                    .lock()
                    .unwrap()
                    .insert((node, hash), tokio::time::Instant::now());
            } else {
                // Not on this node's disk and not in S3: the row was
                // enrolled here by a replay's adopted records
                // (`apply_adopted_records`) for a chunk only a dead node
                // had. The daemon's pass finds it missing from the local
                // cache and marks it unrecoverable (`store::held`): the
                // transaction is held, and the operator drops it.
                meta.note_unrecoverable_chunks(&[(hash, row_ino)], false)
                    .expect("poison");
                self.poisoned.fetch_add(1, Ordering::Relaxed);
            }
        }
        if ino.is_none() {
            self.expire_proofs(node, meta);
        }
    }

    /// The ship round after this pass finds the proofs of its rows too old, and
    /// enrolls their chunks: the next pass looks for them.
    fn expire_proofs(&self, node: NodeId, meta: &Meta) {
        let lasts = std::time::Duration::from_millis(self.proof_ms.load(Ordering::Relaxed));
        if lasts.is_zero() {
            return;
        }
        let from = meta.journal_acked_seq().expect("acked") + 1;
        let rows = meta.journal_txs_from(from, usize::MAX).expect("journal");
        for named in rows
            .iter()
            .flat_map(|t| &t.records)
            .flat_map(LogRecord::manifests)
        {
            for hash in Self::named(named.manifest) {
                // (A peer's row comes with that peer's word for its chunks.)
                let now = tokio::time::Instant::now();
                let at = *(self.proven_at.lock().unwrap())
                    .entry((node, hash))
                    .or_insert(now);
                if self.in_s3(&hash) && now.duration_since(at) >= lasts {
                    let looks = &mut *self.looks_since.lock().unwrap();
                    if meta
                        .pending_uploads()
                        .expect("pending")
                        .contains(&(hash, named.ino))
                    {
                        continue;
                    }
                    looks.insert((node, hash), now);
                    meta.add_pending_upload(&hash, named.ino).expect("enroll");
                    self.proofs_expired.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }

    /// What the daemon's `S3Op::InboxPut` arm does before the PUT
    /// (`authority_driver.rs`, `inbox_manifests_pending`): the inbox
    /// carries no pending-chunk list, so a manifest goes through it only
    /// once its chunks are up — the upload pass for each such inode,
    /// failing the PUT if they cannot go up. Without it the sim put
    /// batches naming chunks only the sender's disk held (flex-crash seed
    /// 4373: the sender died for good, the next holder drained its batch
    /// and shipped the manifest of a chunk S3 never got).
    pub fn upload_before_inbox(
        &self,
        node: NodeId,
        batch: &constellation_store_s3::inbox::InboxBatch,
        s3_up: bool,
    ) -> Result<(), String> {
        let Some(meta) = self.metas.lock().unwrap().get(&node).cloned() else {
            return Ok(());
        };
        // One pass per inode, as the daemon dedups them.
        let mut inos = BTreeSet::new();
        for op in &batch.ops {
            let Ok(constellation_meta::MutateOp::SetManifest { ino, manifest, .. }) =
                constellation_meta::MutateOp::from_postcard(&op.op)
            else {
                continue;
            };
            if !self.pending_on(node, &manifest).is_empty() {
                inos.insert(ino);
            }
        }
        // Past the metered hold, as the daemon's (`Uploader::run` is not
        // the background pass: `upload_dirty_chunks_report`).
        for ino in inos {
            self.upload_forced(node, &meta, Some(ino), s3_up);
            if !s3_up {
                return Err("uploading a manifest's chunks before the inbox: S3 cut".into());
            }
        }
        Ok(())
    }

    /// Whether `hash`, awaited by someone from `uploader`, is never
    /// coming: not in S3, and the uploader is gone for good, or has
    /// nothing of it (no pending row: it dropped it), or awaits it in
    /// turn from a node that is hopeless (a deposed hold owner's replay
    /// forwarded its remote row on). What the operator would conclude
    /// from `status` on each node in the chain.
    pub fn hopeless(&self, hash: &ChunkHash, uploader: NodeId) -> bool {
        let mut node = uploader;
        for _ in 0..8 {
            if self.in_s3(hash) {
                return false;
            }
            if self.gone.lock().unwrap().contains(&node) {
                return true;
            }
            let Some(meta) = self.metas.lock().unwrap().get(&node).cloned() else {
                return true;
            };
            if !meta.upload_pending_for_hash(hash).unwrap_or(false) {
                // Nothing pending there: not its own dirty chunk either.
                return self
                    .dirty
                    .lock()
                    .unwrap()
                    .get(&node)
                    .is_none_or(|d| !d.contains(hash));
            }
            match meta
                .remote_chunks()
                .unwrap_or_default()
                .into_iter()
                .find(|r| r.hash == *hash)
            {
                // Its own: it uploads once its S3 is back -- unless its
                // pass found the chunk gone from its disk (marked
                // unrecoverable, `repair drop-held`'s seed): no upload is
                // coming, and a forward that waits on it waits for good.
                None => {
                    return meta
                        .unrecoverable_chunks()
                        .unwrap_or_default()
                        .iter()
                        .any(|(h, _)| h == hash)
                }
                Some(r) => node = r.node,
            }
        }
        false
    }

    /// A segment about to be put by `node`: every chunk its manifests
    /// name must be in S3 already.
    pub fn check_segment(&self, node: NodeId, seq: u64, payload: &[u8]) {
        let Ok(seg) = segment::decode(payload) else {
            return;
        };
        for rec in &seg.records {
            let LogRecord::WriteManifest { ino, manifest, .. } = rec else {
                continue;
            };
            for hash in Self::named(manifest) {
                if !self.in_s3(&hash) {
                    self.violations.lock().unwrap().push(format!(
                        "node {node} put segment {seq} (epoch {}) with a manifest of inode \
                         {ino:#x} naming chunk {} that is not in S3",
                        seg.epoch,
                        &hash.to_hex()[..12]
                    ));
                }
            }
        }
    }
}
