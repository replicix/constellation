//! The chunk upload runtime: the durable pending-upload queue's drain
//! (`upload_dirty_chunks*`), its adaptive concurrency, the dedup ladder,
//! and the bookkeeping for chunks forwarded to (or from) another node
//! while still pending (`meta::store::remote`).
//!
//! Lived in `cli/src/main.rs` until plan 31 C3 moved it here unchanged:
//! the authority core's driver (`crate::authority_driver`) calls into it
//! on every round, so it is engine code, not CLI code.

use crate::congestion::is_congestion;
use crate::{backend, fault, writeback};
use anyhow::{bail, Result};
use constellation_fs_core::cache::DiskCache;
use constellation_meta::store::ship_gate::Round;
use constellation_meta::{FaultRow, Meta};
use constellation_store_s3::{ChunkStore, PointerSeen};
use replicix_chunkfmt::CompressionSetting;

/// Drain `Meta::pending_uploads()` — the durable not-yet-uploaded
/// set (plan 07 step 1) — rather than `DiskCache::dirty_chunks()`,
/// which cannot survive a crash (`DiskCache::rescan` legitimately marks
/// everything `Clean`; only the meta journal's transaction-coupled
/// table knows what still owes S3 a PUT).
///
/// A pending row whose chunk is missing from the local cache is
/// unrecoverable content (a torn-disk case, impossible on a clean crash
/// given the write ordering `flush_inode` uses): log loudly, leave the
/// row, and refuse rather than silently drop it — returning an error
/// here already makes every caller treat the round as failed and skip
/// shipping (see `run_managed_sync_round`'s existing epoch-propose-on-
/// failure path), which is exactly the "journal must wait" behavior.
use replicix_upload_concurrency::{AdaptiveConcurrency, ConcurrencyGate, ConcurrencyPermit};

/// Ceiling for the adaptive search and for a user-pinned override alike.
/// Bounds both real S3 concurrency and (via [`ConcurrencyGate`]) worst-case
/// pending-upload memory: at most this many chunk buffers are ever held
/// at once regardless of how many rows `pending_upload` has queued.
const UPLOAD_CONCURRENCY_HARD_MAX: usize = 128;
/// Plan 30 §M7: upload slots above the adaptive target that small inode
/// drains may use, and what counts as small. Without them an `fsync` of a
/// one-chunk marker file written during a write-back burst waited for
/// most of the burst's upload backlog (2.5 s of a 3.4 s pass on floci):
/// the pass queues up to the hard maximum of uploads on the gate, and a
/// release wakes every waiter at once.
const PRIORITY_UPLOAD_RESERVE: usize = 4;
const PRIORITY_DRAIN_CHUNKS: u64 = 4;

/// See docs/explanation/DESIGN.md §5b step 2 / `docs/plans/v1/done/08-p5b-streaming-writeback.md`.
/// A durable pending-upload queue (the metadata store's fjall
/// `pending_upload` partition) is drained by a bounded pool;
/// the pool costs two things once it exists (dedup-probe RTT and the
/// create-vs-overwrite decision), both handled by `put_mode` below.
///
/// Concurrency itself is adaptive by default
/// (`replicix_upload_concurrency::AdaptiveConcurrency`): a single
/// upload's latency is dominated by RTT to the bucket region, so a
/// client far from the bucket but sitting on a fat pipe (e.g. a home
/// connection in the EU against a `us-west-2` bucket) needs a lot more
/// parallelism than one on a thin or nearby link to fill that
/// bandwidth-delay product, and a fixed pool size tuned for one path is
/// wrong for the other. `CONSTELLATION_UPLOAD_CONCURRENCY` still pins a
/// fixed value for anyone who wants to opt out of the search entirely.
///
/// The policy and gate live in their own crate
/// (`crates/upload-concurrency`) so `bench/uploadbench` can drive the
/// exact production algorithm against a synthetic or live S3 target,
/// rather than a reimplementation that could drift from what ships here.
/// Plan 31 C8, `UploadMode::UnmeteredOnly`: while the host's network is
/// metered, the *opportunistic* uploads hold — the sync round's background
/// pass takes no new chunk, and a `back` close's forwarded chunks are not
/// handed to a peer. Every chunk stays exactly where write-back leaves it
/// (a `pending_upload` row and the cached bytes, both durable locally), and
/// the ship plan defers just the manifests that name one (plan 30 §M7's
/// deferral, the same as a burst still uploading). What is *not* held: an
/// explicit durability request — `fsync`/`O_SYNC`/`--fsync-mode s3`'s
/// inode drain, a barrier, a snapshot's forced publish, a lease handoff's,
/// an unmount's or a suspension's final flush — each needs its chunks in
/// S3 to answer at all, and waiting out a metered network there would hold
/// the authority core's one job slot (and the lease renewals behind it).
/// Nor is what the end of a delegation waits for (`Meta::files_ends_wait_for`):
/// other nodes' directories wait with it.
/// Nor is a forwarded `back` close that still waits on the sequencer for
/// its own record (`Action::UploadAwaited`): that record ships only once
/// these chunks are up, so the close would wait out its forward deadline.
#[derive(Debug, Default)]
pub struct UploadHold {
    held: std::sync::atomic::AtomicBool,
    /// Deferrals because of the hold: a background pass skipped with
    /// chunks pending, or a chunk a running pass left behind.
    deferred: std::sync::atomic::AtomicU64,
    /// Times the hold was put on.
    engaged: std::sync::atomic::AtomicU64,
    /// A test's per-engine pause of the sync rounds (the in-process form of
    /// `CONSTELLATION_FAULT_HOLD_SYNC_FILE`, which is process-wide): while
    /// set, every round ends at its upload step, shipping nothing.
    rounds_paused: std::sync::atomic::AtomicBool,
    /// Rounds that ended at the pause.
    rounds_skipped: std::sync::atomic::AtomicU64,
}

impl UploadHold {
    pub fn set(&self, held: bool) {
        use std::sync::atomic::Ordering::Relaxed;
        if !self.held.swap(held, Relaxed) && held {
            self.engaged.fetch_add(1, Relaxed);
        }
    }

    pub fn is_held(&self) -> bool {
        self.held.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Pause (or resume) this engine's sync rounds; see `rounds_paused`.
    #[cfg(test)]
    pub fn pause_rounds(&self, paused: bool) {
        self.rounds_paused
            .store(paused, std::sync::atomic::Ordering::SeqCst);
    }

    /// Whether a round that reaches its upload step ends there. Counts the
    /// round when it does.
    pub fn round_skipped_by_pause(&self) -> bool {
        use std::sync::atomic::Ordering::SeqCst;
        let paused = self.rounds_paused.load(SeqCst);
        if paused {
            self.rounds_skipped.fetch_add(1, SeqCst);
        }
        paused
    }

    /// Rounds that ended at the pause so far. A round runs only once the
    /// one before it has ended, so one counted after the pause went up
    /// means no earlier round is still in flight.
    #[cfg(test)]
    pub fn rounds_skipped(&self) -> u64 {
        self.rounds_skipped
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// `(deferrals, times engaged)`.
    pub fn counters(&self) -> (u64, u64) {
        use std::sync::atomic::Ordering::Relaxed;
        (self.deferred.load(Relaxed), self.engaged.load(Relaxed))
    }

    fn note_deferred(&self) {
        self.deferred
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

pub struct UploadRuntime {
    pub gate: ConcurrencyGate,
    /// Plan 31 C8: `UploadMode::UnmeteredOnly`'s hold.
    pub hold: UploadHold,
    controller: Option<std::sync::Mutex<AdaptiveConcurrency>>,
    max_concurrency: usize,
    create_if_absent: bool,
    pub probe: std::sync::Mutex<writeback::ProbePolicy>,
    decisions: std::sync::atomic::AtomicU64,
    pub(crate) coop: Option<std::sync::Arc<crate::coop::Coop>>,
    pub existence: std::sync::Arc<crate::existence::Existence>,
    /// Chunks a drain is uploading right now, each with whether that
    /// upload has put it in S3 yet. A sync round's drain and a flush's
    /// `drain_inode` overlap freely; without this, both read the same
    /// pending row and both PUT it (plan 30 §M11's `delegated-subtrees`
    /// measured 1.3–1.7 chunk PUTs per file). The second drain leaves the
    /// row to the first and waits for its outcome: the chunk in S3 settles
    /// the second drain's rows too, as any upload of the content does
    /// (`Meta::add_pending_upload`); only a chunk the first did not get
    /// up is the second's to upload again.
    in_flight: std::sync::Mutex<
        std::collections::HashMap<replicix_chunkfmt::ChunkHash, tokio::sync::watch::Receiver<bool>>,
    >,
    /// Chunks smaller than this skip `Probe` (see [`Self::put_mode`]).
    probe_min_bytes: u64,
    /// Chunks this node named in a forwarded manifest while they were
    /// still pending here (a `back` close), and the nodes it forwarded to:
    /// each is told once the chunk is up (`meta::store::remote`).
    forwarded: std::sync::Mutex<
        std::collections::HashMap<replicix_chunkfmt::ChunkHash, std::collections::BTreeSet<u64>>,
    >,
    /// Reports owed, per node: forwarded chunks now durable.
    durable_reports: std::sync::Mutex<std::collections::HashMap<u64, Vec<Durable>>>,
    /// Since when reports to a node have not been delivered (see
    /// [`Self::requeue_report`]).
    report_attempts: std::sync::Mutex<std::collections::HashMap<u64, std::time::Instant>>,
    /// When this node next checks S3 itself for a chunk another node
    /// forwarded as pending (the fallback when its report never comes),
    /// and the current backoff.
    remote_polls: std::sync::Mutex<
        std::collections::HashMap<
            replicix_chunkfmt::ChunkHash,
            (std::time::Instant, std::time::Duration),
        >,
    >,
    /// Chunks another node reported durable recently, kept for a minute:
    /// its report can overtake the forward that names them (the report
    /// and the forward travel on different streams), and a forward whose
    /// chunks were already reported must not await them.
    reported: std::sync::Mutex<
        std::collections::HashMap<
            replicix_chunkfmt::ChunkHash,
            (std::time::Instant, Option<PointerSeen>),
        >,
    >,
    /// Pending chunks this node found at mount: a crash may have lost
    /// whom it forwarded them to (`forwarded` is in memory), so once up
    /// they are reported to every peer — a node that awaits one acks it,
    /// the rest ignore the report.
    inherited: std::sync::Mutex<std::collections::HashSet<replicix_chunkfmt::ChunkHash>>,
    /// EC2 finding 1: when a chunk PUT (or existence probe) last
    /// completed on this node, wait-clock ms — how a drain that is taking long
    /// tells a slow upload (progress) from an unreachable S3 (none), and
    /// only the latter hands its chunks to a peer.
    last_put_ms: std::sync::atomic::AtomicI64,
    /// EC2 finding 1: chunk handoffs (`authority_driver::ChunkHandoff`).
    pub handoff: HandoffStats,
    /// Upload passes started and chunk PUTs attempted (a pass that only
    /// finds the chunk durable, or only awaits it, attempts none): how a
    /// test tells "this `fsync` uploaded nothing" from "it was quick".
    pub(crate) passes: std::sync::atomic::AtomicU64,
    pub(crate) put_attempts: std::sync::atomic::AtomicU64,
    /// The chunk lists of adopted files that the last pass over all files could
    /// not read, for `status`.
    pub(crate) unread_lists: std::sync::Mutex<Vec<UnreadList>>,
}

/// A chunk this node has found in S3, and the condemned pointer it had read
/// before it asked (`crate::s3_proof`, "A peer's report").
pub(crate) type Durable = (replicix_chunkfmt::ChunkHash, Option<PointerSeen>);

/// The `durable_reports` key of a report owed to every peer.
pub(crate) const REPORT_TO_ALL: u64 = 0;

/// How long an undelivered durable report is retried.
const REPORT_RETRY: std::time::Duration = std::time::Duration::from_secs(60);

/// How long a durable report is remembered for a forward it overtook.
const REPORTED_KEEP: std::time::Duration = std::time::Duration::from_secs(60);

/// First S3 check of a chunk another node forwarded as pending, if its
/// report has not come by then; the checks back off to [`REMOTE_POLL_MAX`].
const REMOTE_POLL_FIRST: std::time::Duration = std::time::Duration::from_secs(2);
const REMOTE_POLL_MAX: std::time::Duration = std::time::Duration::from_secs(16);

/// `CONSTELLATION_REMOTE_CHUNK_WAIT_S` (default 60): how long a pass that
/// must leave nothing pending (a barrier, a forced publish, an unmount's
/// final flush) — and a reader that needs the bytes — waits for chunks
/// another node forwarded as pending before giving up on them.
pub fn remote_chunk_wait() -> std::time::Duration {
    std::time::Duration::from_secs(
        std::env::var("CONSTELLATION_REMOTE_CHUNK_WAIT_S")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(60),
    )
}

/// What this node says to the one it streams `txs` to: see [`Meta::vouch`].
pub(crate) fn vouch_for_stream(
    meta: &Meta,
    txs: &[constellation_meta::DelegateTx],
) -> Option<Round> {
    let records = txs.iter().flat_map(|tx| &tx.records);
    meta.vouch(records.flat_map(|record| record.manifests()), &[])
}

/// The chunks a forwarded manifest names that are pending here
/// (`meta::store::remote`), after enrolling those with no good proof that
/// S3 has them: empty for an op without a manifest, and for a close that
/// uploaded first (`--write-mode through`) and is sent promptly. A spilled manifest's chunk
/// list comes from the local cache, where this node's flush put it.
///
/// A chunk left out is one the holder takes as uploaded, so a failed read of
/// the pending rows is not "none": the caller sends nothing.
pub(crate) fn try_forwarded_pending_chunks(
    meta: &Meta,
    cache: &DiskCache,
    op: &constellation_meta::MutateOp,
) -> Result<Vec<replicix_chunkfmt::ChunkHash>, constellation_meta::MetaError> {
    let mut pending = std::collections::BTreeSet::new();
    for write in op.manifests() {
        // Only this node may have the bytes of a chunk that S3 has lost since
        // it was uploaded (`crate::ship_gate`).
        meta.enrol_unproven(write)?;
        pending.extend(pending_chunks(meta, cache, write.ino, write.manifest)?);
    }
    Ok(pending.into_iter().collect())
}

/// The chunks to await for each inode a forwarded `op` writes, of those its
/// sender says are still pending there. A chunk list that is not in the
/// manifest counts as naming them all.
pub(crate) fn awaited_chunks(
    op: &constellation_meta::MutateOp,
    pending: &[replicix_chunkfmt::ChunkHash],
) -> Vec<(
    constellation_fs_core::Ino,
    Vec<replicix_chunkfmt::ChunkHash>,
)> {
    if pending.is_empty() {
        return Vec::new();
    }
    op.manifests()
        .map(|write| {
            let named =
                match constellation_fs_core::Manifest::decode(write.manifest).map(|m| m.chunks) {
                    Ok(constellation_fs_core::ChunkInfo::Inline(chunks)) => {
                        let named: std::collections::HashSet<_> = chunks.into_values().collect();
                        pending
                            .iter()
                            .filter(|hash| named.contains(*hash))
                            .copied()
                            .collect()
                    }
                    Ok(constellation_fs_core::ChunkInfo::Spilled(_)) | Err(_) => pending.to_vec(),
                };
            (write.ino, named)
        })
        .filter(|(_, named): &(_, Vec<_>)| !named.is_empty())
        .collect()
}

/// The chunks `manifest` names for `ino` that are pending here.
fn pending_chunks(
    meta: &Meta,
    cache: &DiskCache,
    ino: constellation_fs_core::Ino,
    manifest: &[u8],
) -> Result<Vec<replicix_chunkfmt::ChunkHash>, constellation_meta::MetaError> {
    let mut named = std::collections::BTreeSet::new();
    let spilled = match constellation_fs_core::Manifest::decode(manifest).map(|m| m.chunks) {
        Ok(constellation_fs_core::ChunkInfo::Inline(chunks)) => {
            named.extend(chunks.into_values());
            None
        }
        Ok(constellation_fs_core::ChunkInfo::Spilled(blob)) => Some(blob),
        // Undecodable: whatever is pending for the inode (below).
        Err(_) => Some(replicix_chunkfmt::ChunkHash([0; 32])),
    };
    if let Some(blob) = spilled {
        named.insert(blob);
        if let Ok(Some(bytes)) = cache.get_verified(&blob) {
            if let Ok(list) = constellation_fs_core::manifest::decode_chunk_list(&bytes) {
                named.extend(list.into_values());
            }
        }
        // The list may not be readable here (the blob uploaded and
        // evicted): every chunk still pending for the inode counts too.
        // Rare (files past the inline limit) and a local scan.
        named.extend(
            meta.pending_uploads()?
                .into_iter()
                .filter(|(_, i)| *i == ino)
                .map(|(h, _)| h),
        );
    }
    Ok(named
        .into_iter()
        .filter(|hash| meta.upload_pending_for_hash(hash).unwrap_or(true))
        .collect())
}

/// `CONSTELLATION_PROBE_MIN_BYTES` (default 256 KiB; `0` lets every
/// chunk probe): the size below which an upload always uses a
/// conditional create instead of a HEAD-first probe. 256 KiB is about
/// 2 ms at 1 Gbit/s — less than any S3 round trip it saves.
fn probe_min_bytes() -> u64 {
    std::env::var("CONSTELLATION_PROBE_MIN_BYTES")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(256 * 1024)
}

/// EC2 finding 1: this node's chunk handoffs, for `status`.
#[derive(Default)]
pub struct HandoffStats {
    pub sent: std::sync::atomic::AtomicU64,
    pub ok: std::sync::atomic::AtomicU64,
    pub chunks: std::sync::atomic::AtomicU64,
    pub accepted: std::sync::atomic::AtomicU64,
    /// When a drain last needed a handoff (unix ms): while recent, and
    /// uploads still make no progress, the next drain hands off at once.
    pub(crate) last_needed_ms: std::sync::atomic::AtomicI64,
    /// A round's handoff of forwarded chunks is in flight.
    pub(crate) round_busy: std::sync::atomic::AtomicBool,
}

/// A drain's claim on the chunks it uploads ([`UploadRuntime::in_flight`]):
/// a hash is claimed only once its upload holds a permit ([`Self::claim`]),
/// [`Self::land`] tells the drains waiting on it that it is in S3, and
/// [`Self::release`] ends the claim at once when the upload ends without the
/// chunk in S3, so a waiter goes round again instead of waiting out the
/// pass. Whatever is still claimed is released when the drain ends, however
/// it ends.
struct InFlightClaim<'a> {
    upload: &'a UploadRuntime,
    landed: std::sync::Mutex<
        std::collections::HashMap<replicix_chunkfmt::ChunkHash, tokio::sync::watch::Sender<bool>>,
    >,
}

impl InFlightClaim<'_> {
    /// Claims `hash` for this pass, or returns the receiver of the drain
    /// that holds it.
    fn claim(
        &self,
        hash: &replicix_chunkfmt::ChunkHash,
    ) -> Result<(), tokio::sync::watch::Receiver<bool>> {
        let mut in_flight = self.upload.in_flight.lock().unwrap();
        if let Some(outcome) = in_flight.get(hash) {
            return Err(outcome.clone());
        }
        let (tx, rx) = tokio::sync::watch::channel(false);
        in_flight.insert(*hash, rx);
        self.landed.lock().unwrap().insert(*hash, tx);
        Ok(())
    }

    fn land(&self, hash: &replicix_chunkfmt::ChunkHash) {
        if let Some(landed) = self.landed.lock().unwrap().get(hash) {
            landed.send_replace(true);
        }
    }

    /// Ends this pass's claim on `hash` without the chunk in S3: waiters
    /// see "not landed" and upload it themselves.
    fn release(&self, hash: &replicix_chunkfmt::ChunkHash) {
        let sender = self.landed.lock().unwrap().remove(hash);
        if sender.is_some() {
            self.upload.in_flight.lock().unwrap().remove(hash);
        }
        // The sender drops last, once the hash is claimable again: a waiter
        // woken by the drop (`Err`) goes round and re-claims, and must find
        // the hash out of `in_flight`; dropped first, it could find it still
        // claimed, and wait for a claim nobody holds any more (a lost wakeup).
        drop(sender);
    }

    fn release_all(&self) {
        let hashes: Vec<_> = self.landed.lock().unwrap().keys().copied().collect();
        for hash in hashes {
            self.release(&hash);
        }
    }
}

impl Drop for InFlightClaim<'_> {
    fn drop(&mut self) {
        self.release_all();
    }
}

impl UploadRuntime {
    pub fn new(
        create_if_absent: bool,
        coop: Option<std::sync::Arc<crate::coop::Coop>>,
        existence: std::sync::Arc<crate::existence::Existence>,
    ) -> Self {
        let max = std::env::var("CONSTELLATION_UPLOAD_MAX_CONCURRENCY")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(UPLOAD_CONCURRENCY_HARD_MAX)
            .clamp(1, UPLOAD_CONCURRENCY_HARD_MAX);
        let fixed = std::env::var("CONSTELLATION_UPLOAD_CONCURRENCY")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .map(|n| n.clamp(1, max));
        let (initial, controller) = match fixed {
            Some(n) => (n, None),
            // Start conservatively (like TCP slow start) and let the
            // controller climb; an aggressive initial guess on a
            // constrained link just causes early retries/backoff.
            None => (
                4.min(max),
                Some(std::sync::Mutex::new(AdaptiveConcurrency::new(
                    4.min(max),
                    1,
                    max,
                ))),
            ),
        };
        debug_assert!(
            controller
                .as_ref()
                .is_none_or(|c| c.lock().unwrap().current() == initial),
            "gate and controller must start in agreement"
        );
        Self {
            gate: ConcurrencyGate::new(initial),
            controller,
            max_concurrency: max,
            create_if_absent,
            probe: std::sync::Mutex::new(writeback::ProbePolicy::default()),
            decisions: std::sync::atomic::AtomicU64::new(0),
            coop,
            existence,
            in_flight: std::sync::Mutex::new(std::collections::HashMap::new()),
            probe_min_bytes: probe_min_bytes(),
            forwarded: Default::default(),
            durable_reports: Default::default(),
            report_attempts: Default::default(),
            remote_polls: Default::default(),
            reported: Default::default(),
            inherited: Default::default(),
            last_put_ms: std::sync::atomic::AtomicI64::new(0),
            handoff: HandoffStats::default(),
            passes: Default::default(),
            unread_lists: Default::default(),
            put_attempts: Default::default(),
            hold: UploadHold::default(),
        }
    }

    /// EC2 finding 1: whether this node's S3 path has made no progress for
    /// `for_ms`: no chunk PUT and no S3 request of any kind has succeeded
    /// (`backend::last_s3_completion_ms`) in that long, while a request
    /// waited on it (`backend::s3_stall_in_ms`, finding 14).
    pub(crate) fn uploads_stalled(&self, for_ms: i64) -> bool {
        self.uploads_stall_in(backend::wait_ms(), for_ms) == Some(0)
    }

    /// [`Self::uploads_stalled`] at `now_ms`: `Some(0)` stalled, `Some(ms)`
    /// stalled in that long if nothing answers, `None` nothing asked.
    pub(crate) fn uploads_stall_in(&self, now_ms: i64, for_ms: i64) -> Option<i64> {
        self.s3_waits().stall_in(now_ms, for_ms)
    }

    /// When a chunk PUT (or existence probe) last completed on this node
    /// (wait-clock ms; 0: none yet): a token that changes while this
    /// instance uploads. Per instance, not the process's S3 clock.
    pub(crate) fn last_put_stamp(&self) -> i64 {
        self.last_put_ms.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// A test's stand-in for a chunk PUT completing.
    #[cfg(test)]
    pub(crate) fn note_put_for_test(&self, at: i64) {
        self.last_put_ms
            .store(at, std::sync::atomic::Ordering::Relaxed);
    }

    /// The S3 path's waits, a successful chunk PUT counting as an answer.
    pub(crate) fn s3_waits(&self) -> backend::S3Waits {
        backend::S3Waits::now()
            .with_progress(self.last_put_ms.load(std::sync::atomic::Ordering::Relaxed))
    }

    /// `hashes` went out in a manifest forwarded to `to` while still
    /// pending here.
    pub(crate) fn note_forwarded(&self, hashes: &[replicix_chunkfmt::ChunkHash], to: u64) {
        if hashes.is_empty() {
            return;
        }
        let mut forwarded = self.forwarded.lock().unwrap();
        for hash in hashes {
            forwarded.entry(*hash).or_default().insert(to);
        }
    }

    /// Another node says that S3 holds `hashes`. That proves nothing (it
    /// says not when S3 answered): it makes this node's own check due now
    /// ([`Self::remote_poll_due`]), also for a row the report overtook.
    pub(crate) fn note_reported(
        &self,
        hash: replicix_chunkfmt::ChunkHash,
        proven_under: Option<PointerSeen>,
    ) {
        let now = std::time::Instant::now();
        let mut reported = self.reported.lock().unwrap();
        if !reported.contains_key(&hash) {
            reported.retain(|_, (at, _)| now.duration_since(*at) < REPORTED_KEEP);
        }
        reported.insert(hash, (now, proven_under));
    }

    /// The pending chunks found at mount (see `inherited`).
    pub fn inherit(&self, hashes: impl IntoIterator<Item = replicix_chunkfmt::ChunkHash>) {
        self.inherited.lock().unwrap().extend(hashes);
    }

    /// Whether any chunk forwarded as pending is still owed a report.
    pub(crate) fn has_forwarded(&self) -> bool {
        !self.forwarded.lock().unwrap().is_empty()
    }

    /// Chunks forwarded as pending that are still pending here, with the
    /// nodes they were forwarded to (EC2 finding 1: what a round hands to
    /// a peer when this node's S3 path is down).
    pub(crate) fn forwarded_pending(&self) -> Vec<(replicix_chunkfmt::ChunkHash, Vec<u64>)> {
        self.forwarded
            .lock()
            .unwrap()
            .iter()
            .map(|(h, nodes)| (*h, nodes.iter().copied().collect()))
            .collect()
    }

    /// `hash` is up: owe its report to every node it was forwarded to
    /// (to every peer, for one found pending at mount). `seen`: the condemned
    /// pointer read before S3 was asked, `None` if unknown.
    pub(crate) fn note_up(&self, hash: &replicix_chunkfmt::ChunkHash, seen: Option<PointerSeen>) {
        let nodes = self.forwarded.lock().unwrap().remove(hash);
        let inherited = self.inherited.lock().unwrap().remove(hash);
        let mut reports = self.durable_reports.lock().unwrap();
        if inherited {
            reports
                .entry(REPORT_TO_ALL)
                .or_default()
                .push((*hash, seen.clone()));
        }
        for node in nodes.into_iter().flatten() {
            reports.entry(node).or_default().push((*hash, seen.clone()));
        }
    }

    /// A report that could not go out (its node unreachable, or no peer
    /// known yet right after a restart): owed again at the next pass, for
    /// up to [`REPORT_RETRY`] of failures in a row; past that the
    /// recipient's own S3 check covers it.
    pub(crate) fn requeue_report(&self, node: u64, chunks: Vec<Durable>) {
        let mut attempts = self.report_attempts.lock().unwrap();
        let since = *attempts.entry(node).or_insert_with(std::time::Instant::now);
        if since.elapsed() > REPORT_RETRY {
            attempts.remove(&node);
            return;
        }
        self.durable_reports
            .lock()
            .unwrap()
            .entry(node)
            .or_default()
            .extend(chunks);
    }

    pub(crate) fn report_delivered(&self, node: u64) {
        self.report_attempts.lock().unwrap().remove(&node);
    }

    /// The reports owed, per node (taken: see [`Self::requeue_report`]).
    pub(crate) fn take_durable_reports(&self) -> std::collections::HashMap<u64, Vec<Durable>> {
        std::mem::take(&mut *self.durable_reports.lock().unwrap())
    }

    /// The reports owed for `hashes` only, per node (taken); the rest
    /// stay owed for the background passes. An `fsync`'s drain sends its
    /// own file's reports before it returns, not every peer's (plan 39b).
    pub(crate) fn take_durable_reports_of(
        &self,
        hashes: &std::collections::HashSet<replicix_chunkfmt::ChunkHash>,
    ) -> std::collections::HashMap<u64, Vec<Durable>> {
        let mut owed = self.durable_reports.lock().unwrap();
        let mut taken = std::collections::HashMap::new();
        owed.retain(|node, owed| {
            let (mine, rest): (Vec<_>, Vec<_>) =
                owed.drain(..).partition(|(h, _)| hashes.contains(h));
            if !mine.is_empty() {
                taken.insert(*node, mine);
            }
            *owed = rest;
            !owed.is_empty()
        });
        taken
    }

    /// The report of `hash` that came before the forward naming it (taken).
    fn take_reported(&self, hash: &replicix_chunkfmt::ChunkHash) -> Option<Option<PointerSeen>> {
        let reported = self.reported.lock().unwrap().remove(hash);
        reported.map(|(_, proven_under)| proven_under)
    }

    /// Whether this node should check S3 now for `hash`, which another
    /// node forwarded as pending; schedules the next check if so.
    fn remote_poll_due(&self, hash: &replicix_chunkfmt::ChunkHash, reported: bool) -> bool {
        let now = std::time::Instant::now();
        let mut polls = self.remote_polls.lock().unwrap();
        if reported {
            polls.insert(*hash, (now + REMOTE_POLL_FIRST, REMOTE_POLL_FIRST));
            return true;
        }
        match polls.get_mut(hash) {
            None => {
                polls.insert(*hash, (now + REMOTE_POLL_FIRST, REMOTE_POLL_FIRST));
                false
            }
            Some((next, delay)) if now >= *next => {
                *delay = (*delay * 2).min(REMOTE_POLL_MAX);
                *next = now + *delay;
                true
            }
            Some(_) => false,
        }
    }

    pub(crate) fn forget_remote_poll(&self, hash: &replicix_chunkfmt::ChunkHash) {
        self.remote_polls.lock().unwrap().remove(hash);
    }

    /// Hard ceiling on real concurrency and thus on worst-case pending-
    /// upload memory: at most this many chunk buffers are held at once,
    /// however many rows `pending_upload` has queued.
    fn max_concurrency(&self) -> usize {
        self.max_concurrency
    }

    async fn permit(&self) -> ConcurrencyPermit<'_> {
        self.gate.acquire().await
    }

    /// Plan 30 §M7: a permit for a small inode drain (an `fsync` or a
    /// write-through close of a small file) that must not wait behind the
    /// round's bulk upload pass — see `ConcurrencyGate::acquire_priority`.
    async fn permit_priority(&self) -> ConcurrencyPermit<'_> {
        self.gate.acquire_priority(PRIORITY_UPLOAD_RESERVE).await
    }

    fn record_success(&self, bytes: u64, latency: std::time::Duration, now: std::time::Instant) {
        let Some(controller) = &self.controller else {
            return;
        };
        let new_target = controller.lock().unwrap().on_success(now, bytes, latency);
        if new_target != self.gate.target() {
            tracing::debug!(
                concurrency = new_target,
                previous = self.gate.target(),
                "adaptive upload concurrency adjusted"
            );
            self.gate.set_target(new_target);
        }
    }

    fn record_error(&self, now: std::time::Instant) {
        let Some(controller) = &self.controller else {
            return;
        };
        let new_target = controller.lock().unwrap().on_error(now);
        let previous = self.gate.target();
        if new_target != previous {
            tracing::debug!(
                concurrency = new_target,
                previous,
                "upload failed; backing off adaptive concurrency"
            );
            self.gate.set_target(new_target);
        } else {
            tracing::debug!(
                concurrency = new_target,
                "upload failure coalesced with current congestion episode"
            );
        }
    }

    /// The dedup-ladder rung for a chunk of `len` bytes.
    ///
    /// A small chunk probes only on a positive hint (a peer's digest or
    /// this node's existence cache says the bytes are already there): the
    /// adaptive policy's guess alone does not make it. `Probe` spends a
    /// HEAD to save sending the body on a hit, and a miss then costs a
    /// second serialized round trip (HEAD, then PUT). Below
    /// [`probe_min_bytes`] the body is cheaper than that round trip, so a
    /// conditional create (one round trip, hit or miss) is never slower —
    /// the OVH run's non-owner paid HEAD + PUT on every small file once
    /// its ladder had switched to `Probe`.
    pub(crate) fn put_mode(
        &self,
        hash: &replicix_chunkfmt::ChunkHash,
        len: usize,
    ) -> constellation_store_s3::ChunkPutMode {
        let small = self.create_if_absent && (len as u64) < self.probe_min_bytes;
        if self.existence.peer_hints_enabled()
            && self
                .coop
                .as_ref()
                .is_some_and(|coop| coop.peer_digest_contains(hash))
        {
            self.existence.note_peer_hint();
            return constellation_store_s3::ChunkPutMode::Probe;
        }
        if self.existence.contains(hash) {
            return constellation_store_s3::ChunkPutMode::Probe;
        }
        if small {
            return constellation_store_s3::ChunkPutMode::Create;
        }
        let n = self
            .decisions
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if self.probe.lock().unwrap().enabled() || n.is_multiple_of(16) {
            constellation_store_s3::ChunkPutMode::Probe
        } else if self.create_if_absent {
            constellation_store_s3::ChunkPutMode::Create
        } else {
            constellation_store_s3::ChunkPutMode::Overwrite
        }
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn for_test(create_if_absent: bool) -> Self {
        Self::new(
            create_if_absent,
            None,
            crate::existence::Existence::new(1024, false, None),
        )
    }

    /// Test helper: pin a fixed concurrency (no adaptive controller),
    /// bypassing environment variables so tests are hermetic.
    #[cfg(test)]
    pub(crate) fn for_test_fixed(create_if_absent: bool, concurrency: usize) -> Self {
        Self {
            gate: ConcurrencyGate::new(concurrency),
            controller: None,
            max_concurrency: concurrency.max(1),
            create_if_absent,
            probe: std::sync::Mutex::new(writeback::ProbePolicy::default()),
            decisions: std::sync::atomic::AtomicU64::new(0),
            coop: None,
            existence: crate::existence::Existence::new(1024, false, None),
            in_flight: std::sync::Mutex::new(std::collections::HashMap::new()),
            probe_min_bytes: probe_min_bytes(),
            forwarded: Default::default(),
            durable_reports: Default::default(),
            report_attempts: Default::default(),
            remote_polls: Default::default(),
            reported: Default::default(),
            inherited: Default::default(),
            last_put_ms: std::sync::atomic::AtomicI64::new(0),
            handoff: HandoffStats::default(),
            passes: Default::default(),
            unread_lists: Default::default(),
            put_attempts: Default::default(),
            hold: UploadHold::default(),
        }
    }

    /// Test helper: the adaptive controller at `initial` with ceiling
    /// `max`, bypassing environment variables so tests are hermetic.
    #[cfg(test)]
    fn for_test_adaptive(create_if_absent: bool, initial: usize, max: usize) -> Self {
        Self {
            gate: ConcurrencyGate::new(initial),
            controller: Some(std::sync::Mutex::new(AdaptiveConcurrency::new(
                initial, 1, max,
            ))),
            max_concurrency: max,
            create_if_absent,
            probe: std::sync::Mutex::new(writeback::ProbePolicy::default()),
            decisions: std::sync::atomic::AtomicU64::new(0),
            coop: None,
            existence: crate::existence::Existence::new(1024, false, None),
            in_flight: std::sync::Mutex::new(std::collections::HashMap::new()),
            probe_min_bytes: probe_min_bytes(),
            forwarded: Default::default(),
            durable_reports: Default::default(),
            report_attempts: Default::default(),
            remote_polls: Default::default(),
            reported: Default::default(),
            inherited: Default::default(),
            last_put_ms: std::sync::atomic::AtomicI64::new(0),
            handoff: HandoffStats::default(),
            passes: Default::default(),
            unread_lists: Default::default(),
            put_attempts: Default::default(),
            hold: UploadHold::default(),
        }
    }
}

/// At open, mark `Dirty` every cached chunk a local pending row still
/// names. Rescan makes every file `Clean`, so without this a restart
/// leaves the upload backlog evictable and servable to peers. Derived
/// from the journal each time, never from a stored flag. A row another
/// node forwarded (`meta::store::remote`) does not count: this node's
/// copy of that chunk is not what the system relies on. Returns how many
/// entries changed.
pub fn restore_pending_dirty(
    cache: &DiskCache,
    meta: &Meta,
) -> Result<usize, constellation_meta::MetaError> {
    let remote: std::collections::HashSet<_> = meta
        .remote_chunks()?
        .into_iter()
        .map(|mark| (mark.hash, mark.ino))
        .collect();
    let local = meta
        .pending_uploads()?
        .into_iter()
        .filter(|row| !remote.contains(row))
        .map(|(hash, _)| hash);
    Ok(cache.restore_dirty(local))
}

/// Another node reported `hashes` in S3, and that it had read the condemned
/// pointer `proven_under` before it asked. Acknowledge the ones this node
/// awaits on a proof of its own: by the pointer it has read itself
/// (`s3_proof::vouched`), else by asking S3. The rest stay pending; the
/// upload pass goes on asking. Returns how many rows were acknowledged.
pub(crate) async fn ack_reported(
    cache: &DiskCache,
    meta: &Meta,
    store: &ChunkStore,
    upload: &UploadRuntime,
    hashes: Vec<replicix_chunkfmt::ChunkHash>,
    proven_under: Option<PointerSeen>,
) -> usize {
    use futures::StreamExt;
    // One read, at most, for the whole report.
    if let Some(seen) = proven_under.as_ref().filter(|_| !hashes.is_empty()) {
        if let Err(error) = crate::s3_proof::look_for(store, seen).await {
            tracing::debug!(%error, "could not read the condemned pointer for a report");
        }
    }
    // (The cache keeps the stamp only of a chunk it has, and a sequencer has
    // few of those it awaits; its ship needs the stamp all the same.)
    let gate = meta.ship_gate();
    let prove = |hash: &replicix_chunkfmt::ChunkHash, asked| {
        cache.prove_in_s3(hash, asked);
        if let Some(gate) = &gate {
            gate.proven(hash, asked);
        }
    };
    let (proven_under, prove) = (&proven_under, &prove);
    let checks = hashes.into_iter().map(|hash| async move {
        let inos = meta.pending_inos_for_hash(&hash)?;
        let mut awaited = false;
        for ino in inos {
            awaited |= meta.remote_chunk(&hash, ino)?.is_some();
        }
        if !awaited {
            // The forward that names it may still be on its way.
            upload.note_reported(hash, proven_under.clone());
            return Ok(0);
        }
        let vouched = crate::s3_proof::vouched_now(store, proven_under.as_ref(), &hash);
        if let Some(asked) = vouched {
            prove(&hash, asked);
        } else if !crate::s3_proof::is_fresh(cache, store, &hash) {
            // (Fresh: this node's own PUT, of a handoff it accepted.)
            let asked = crate::s3_proof::asked_now();
            let durable = store.chunk_durable(&hash).await;
            if !matches!(durable, Ok(true)) {
                // Nobody reports it again: the next upload pass asks.
                upload.note_reported(hash, None);
                durable?;
                return Ok(0);
            }
            prove(&hash, asked);
        }
        let acked = crate::store_io::store_call(|| meta.ack_remote_chunks(&[hash])).await?;
        crate::chunk_claims::demote_if_settled(cache, meta, &hash)?;
        upload.forget_remote_poll(&hash);
        anyhow::Ok(acked.len())
    });
    futures::stream::iter(checks)
        .buffer_unordered(upload.max_concurrency())
        .fold(0, |acked, check| async move {
            match check {
                Ok(n) => acked + n,
                Err(error) => {
                    tracing::debug!(%error, "could not check a reported chunk in S3");
                    acked
                }
            }
        })
        .await
}

/// Plan 30 §M4: [`upload_dirty_chunks_report`] for a caller that needs
/// every pending chunk durable — an inode drain before a replay or an
/// `fsync`, a handoff's or an unmount's final flush — so an unrecoverable
/// chunk is still an error here.
pub async fn upload_dirty_chunks(
    cache: &DiskCache,
    meta: &Meta,
    store: &ChunkStore,
    compression: CompressionSetting,
    upload: &UploadRuntime,
    only_ino: Option<constellation_fs_core::Ino>,
    only_part: Option<&str>,
) -> Result<()> {
    let report =
        upload_dirty_chunks_report(cache, meta, store, compression, upload, only_ino, only_part)
            .await?;
    if let Some((hash, _)) = report.missing.first() {
        bail!("pending upload chunk {hash} missing from local cache");
    }
    if let Some(list) = report.unread.first() {
        bail!("{list}");
    }
    Ok(())
}

/// Why an `fsync`'s drain of one inode did not leave it durable although
/// no request failed (plan 39b). Never a success: the rows stay pending.
#[derive(Debug, thiserror::Error)]
pub(crate) enum DrainShortfall {
    /// Pending chunks of the inode that are neither in the local cache nor
    /// in S3: the content is gone, and no wait brings it back. Permanent
    /// (`EIO`; the classifier matches "missing from local cache"), and
    /// every later `fsync` of the inode fails the same way while the rows
    /// remain — until the file is rewritten or removed.
    #[error(
        "{count} pending upload chunk(s) of inode {ino} (first {hash}) missing from local cache \
         and not in S3"
    )]
    Lost {
        ino: constellation_fs_core::Ino,
        hash: replicix_chunkfmt::ChunkHash,
        count: usize,
    },
    /// Chunks of the inode another node forwarded as pending (a `back`
    /// close there, `meta::store::remote`) are not in S3 yet: that node
    /// has them and reports them once up. Transient: the `fsync` keeps
    /// waiting under plan 39's policy.
    #[error(
        "{awaiting} chunk(s) of inode {ino} another node forwarded as pending are not in S3 yet \
         (waited {waited_s} s)"
    )]
    AwaitingRemote {
        ino: constellation_fs_core::Ino,
        awaiting: u64,
        waited_s: u64,
    },
    /// The file came from another node, and its chunk list could not be read, so
    /// nobody here can say which chunks S3 lacks. Permanent if it is damaged.
    #[error("{0}")]
    ListUnread(UnreadList),
}

/// An adopted file whose chunk list could not be read: which of its chunks S3
/// lacks is not known.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct UnreadList {
    pub(crate) ino: constellation_fs_core::Ino,
    pub(crate) blob: replicix_chunkfmt::ChunkHash,
    /// S3 has the object, and it is damaged: no wait helps. What rests on it
    /// stays held all the same: a loss is for the operator to accept.
    pub(crate) damaged: bool,
    error: String,
}

/// The chunk lists that a pass wanted and could not read.
#[derive(Debug, Default)]
pub(crate) struct UnreadLists {
    pub(crate) failed: Vec<UnreadList>,
    /// How many are not up yet: the node that wrote the file still has them to
    /// upload, and reports them.
    pub(crate) awaited: u64,
}

impl std::fmt::Display for UnreadList {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self { ino, error, .. } = self;
        let object = constellation_store_s3::layout::chunk_key(&self.blob);
        if !self.damaged {
            return write!(
                f,
                "the chunk list of inode {ino} ({object}) can't be read: {error}"
            );
        }
        write!(
            f,
            "the chunk list of inode {ino} ({object}) is damaged in S3: {error}. The file's \
             changes wait, and nothing is given up. Keep the state directories of all nodes: one \
             that had the file may still have the list. There is no repair command for this yet"
        )
    }
}

/// What one upload pass found it cannot upload.
#[derive(Debug, Default)]
pub(crate) struct UploadReport {
    /// Pending `(chunk, ino)` rows whose chunk is gone from the local
    /// cache: unrecoverable content (plan 30 §M4).
    pub(crate) missing: Vec<(replicix_chunkfmt::ChunkHash, constellation_fs_core::Ino)>,
    /// Chunks another node forwarded as pending that are not in S3 yet
    /// (`meta::store::remote`): not lost, only not up yet.
    pub(crate) awaiting: u64,
    /// Files with chunks that the pass could not name.
    pub(crate) unread: Vec<UnreadList>,
}

/// Upload every pending chunk (or one inode's). A chunk missing from the
/// local cache is no longer an error (plan 30 §M4 item 2): it is reported,
/// and recorded in `Meta::note_lost_chunks`, so the ship plan
/// holds back just the records that need it and everything else ships.
/// Any other failure (S3 unreachable, a PUT that keeps failing) is still
/// an error for the round.
pub(crate) async fn upload_dirty_chunks_report(
    cache: &DiskCache,
    meta: &Meta,
    store: &ChunkStore,
    compression: CompressionSetting,
    upload: &UploadRuntime,
    only_ino: Option<constellation_fs_core::Ino>,
    only_part: Option<&str>,
) -> Result<UploadReport> {
    upload_dirty_chunks_pass(
        cache,
        meta,
        store,
        compression,
        upload,
        only_ino,
        only_part,
        false,
        0,
    )
    .await
}

/// The sync round's opportunistic pass: [`upload_dirty_chunks_report`],
/// except that it takes no new chunk while the upload hold is on
/// ([`UploadHold`]).
pub(crate) async fn upload_dirty_chunks_background(
    cache: &DiskCache,
    meta: &Meta,
    store: &ChunkStore,
    compression: CompressionSetting,
    upload: &UploadRuntime,
) -> Result<UploadReport> {
    if upload.hold.is_held() {
        let pending = meta.pending_upload_count().unwrap_or(0);
        if pending > 0 {
            upload.hold.note_deferred();
            tracing::debug!(pending, "chunk uploads held (metered network)");
        }
        // Not what the end of a delegation waits for: the other ends, and the
        // work in their directories, wait with it (ADR-109).
        for ino in meta.files_ends_wait_for()? {
            upload_dirty_chunks_report(cache, meta, store, compression, upload, Some(ino), None)
                .await?;
        }
        return Ok(UploadReport::default());
    }
    upload_dirty_chunks_pass(cache, meta, store, compression, upload, None, None, true, 0).await
}

/// Read the chunk list `blob`, verified: a list that has silently rotted would
/// enrol garbage hashes (plan 38 §2.3, `DiskCache::get_verified`).
async fn read_chunk_list(
    cache: &DiskCache,
    store: &ChunkStore,
    blob: &replicix_chunkfmt::ChunkHash,
) -> Result<Vec<replicix_chunkfmt::ChunkHash>, constellation_store_s3::StoreError> {
    let bytes = match cache.get_verified(blob) {
        Ok(Some(bytes)) => bytes,
        // (S3 has it too, if anybody has.)
        Ok(None) | Err(_) => store.get_chunk(blob).await?,
    };
    let list = constellation_fs_core::manifest::decode_chunk_list(&bytes)
        .map_err(|error| constellation_store_s3::StoreError::CorruptObject(error.to_string()))?;
    Ok(list.into_values().collect())
}

/// Plan 30 §M9 × §M4: enroll the chunk lists of adopted spilled
/// manifests (`Meta::adopted_spills`) as pending uploads, from the list
/// blob in the local cache or in S3. A blob that is in neither stays a
/// pending row of its own (this pass then records it unrecoverable, which
/// holds the manifest), and its mark keeps the manifest deferred until a
/// later pass can read it.
///
/// With a ship gate installed, a list it wants in order to judge a row is
/// handed to it instead: the gate enrols only the chunks that need it. What an
/// adopted row adds is enrolled all the same.
///
/// `only_ino`: the lists of that file, and no base's. Returns the lists that
/// could not be read.
pub(crate) async fn expand_adopted_spills(
    cache: &DiskCache,
    meta: &Meta,
    store: &ChunkStore,
    only_ino: Option<constellation_fs_core::Ino>,
) -> Result<UnreadLists> {
    use constellation_meta::store::ship_gate::WantList;
    let gate = meta.ship_gate();
    let wanted: std::collections::HashMap<_, _> =
        gate.iter().flat_map(|gate| gate.wanted_lists()).collect();
    if let Some(gate) = &gate {
        for blob in wanted
            .iter()
            .filter(|(_, want)| only_ino.is_none() && **want == WantList::Base)
            .map(|(blob, _)| blob)
        {
            match store.get_chunk(blob).await {
                Ok(bytes) => match constellation_fs_core::manifest::decode_chunk_list(&bytes) {
                    Ok(list) => gate.list_read(blob, list.into_values().collect()),
                    Err(error) => {
                        tracing::warn!(%error, %blob, "a base's chunk list is undecodable; every chunk is checked");
                        gate.list_read(blob, Vec::new());
                    }
                },
                Err(constellation_store_s3::StoreError::ObjectStore(
                    object_store::Error::NotFound { .. },
                )) => gate.list_read(blob, Vec::new()),
                Err(error) => {
                    tracing::debug!(%error, %blob, "a base's chunk list is not readable yet");
                }
            }
        }
    }
    let marked = match only_ino {
        Some(ino) => meta.adopted_spills_of(ino)?,
        None => meta.adopted_spills()?,
    };
    let mut unread = UnreadLists::default();
    let mut read = false;
    for (ino, blob) in marked {
        // (Its row asks S3 for it now and then, and once S3 has it, it is
        // another node's no more.)
        if !cache.contains(&blob) && matches!(meta.remote_chunk(&blob, ino), Ok(Some(_))) {
            unread.awaited += 1;
            continue;
        }
        let chunks = match read_chunk_list(cache, store, &blob).await {
            Ok(chunks) => chunks,
            Err(error) => {
                tracing::debug!(%error, ino, %blob, "adopted chunk list not readable yet");
                use constellation_store_s3::StoreError;
                let damaged = matches!(
                    error,
                    StoreError::HashMismatch { .. }
                        | StoreError::CorruptObject(_)
                        | StoreError::Compression(_)
                        | StoreError::UnknownCodec(_)
                );
                unread.failed.push(UnreadList {
                    ino,
                    blob,
                    damaged,
                    error: error.to_string(),
                });
                continue;
            }
        };
        let want = wanted.get(&blob);
        let mut enrol = chunks.clone();
        // (A row found in the log late has all its chunks checked.)
        if want != Some(&WantList::Enrol) {
            if let Some(before) = meta.list_before_adopted(ino, &blob)? {
                // (Not readable: then every chunk is asked for.)
                if let Ok(before) = read_chunk_list(cache, store, &before).await {
                    let before: std::collections::HashSet<_> = before.into_iter().collect();
                    enrol.retain(|hash| !before.contains(hash));
                }
            }
        }
        tracing::info!(
            ino,
            chunks = chunks.len(),
            added = enrol.len(),
            "enrolled an adopted manifest's chunk list for its durability check"
        );
        let judged = matches!(want, Some(WantList::Judge | WantList::Base));
        crate::store_io::store_call(|| meta.expand_adopted_spill(ino, &blob, &enrol, judged))
            .await?;
        if let Some(gate) = &gate {
            gate.list_read(&blob, chunks);
        }
        read = true;
    }
    // (Now, not after the uploads: until then the cache keeps more than it
    // needs. An `fsync` that has read nothing leaves it to the full pass.)
    if read || only_ino.is_none() {
        crate::store_io::store_call(|| meta.hold_listed()).await?;
    }
    Ok(unread)
}

/// How long a pass waits for a chunk another drain claimed to land.
const DEFERRED_UPLOAD_WAIT: std::time::Duration = std::time::Duration::from_secs(120);

/// Ask S3 for the chunks that were enrolled because their proof had run out,
/// all at once within the bound on requests, and acknowledge those it has.
/// The others stay in `grouped`, to be uploaded.
///
/// Apart from the uploads because a node back from an outage may have tens
/// of thousands of them: a `HEAD` holds no buffer and needs none of the
/// chunk's bytes, which an upload reads and verifies before it probes, and
/// it says nothing about the bandwidth that the uploads' own target follows.
/// That target would let the first proofs run out before the last chunk is
/// asked for.
///
/// Each answer is judged as `ChunkStore::chunk_durable` does it, by a read
/// of the condemned pointer sent after it, but one read serves all answers
/// so far. It is due at the latest when a quarter of a proof's life is gone:
/// the rest is for their rows to ship.
async fn check_in_s3(
    cache: &DiskCache,
    meta: &Meta,
    store: &ChunkStore,
    upload: &UploadRuntime,
    grouped: &mut std::collections::HashMap<
        replicix_chunkfmt::ChunkHash,
        Vec<constellation_fs_core::Ino>,
    >,
) -> Result<()> {
    use futures::StreamExt;
    let Some(gate) = meta.ship_gate() else {
        return Ok(());
    };
    let mut due = gate.checks();
    due.retain(|hash| grouped.contains_key(hash));
    if due.is_empty() {
        return Ok(());
    }
    let (mut round, _) = store.condemned_now().await?;
    let Some(life) = crate::s3_proof::life_ms(store) else {
        return Ok(());
    };
    let judge_after = std::time::Duration::from_millis(life / 4);
    // Within the maximum together with what the uploads may have in flight: what
    // they leave of it, or, if they may use most of it, their own permits. A
    // number the user has pinned is for all requests, so its permits too.
    // `(how many, whether they take permits)`.
    let width = || {
        let target = upload.gate.target();
        let left = upload.max_concurrency().saturating_sub(target);
        if upload.controller.is_none() || target > left {
            (target, true)
        } else {
            (left, false)
        }
    };
    let (total, mut found) = (due.len(), 0);
    let started = std::time::Instant::now();
    let mut asks = futures::stream::FuturesUnordered::new();
    loop {
        // Answers until it is time to judge them.
        let since = std::time::Instant::now();
        let mut there = Vec::new();
        while since.elapsed() < judge_after {
            loop {
                let (wide, shared) = width();
                if asks.len() >= wide {
                    break;
                }
                let Some(hash) = due.pop() else {
                    break;
                };
                let under = round;
                asks.push(async move {
                    let _permit = if shared {
                        Some(upload.permit().await)
                    } else {
                        None
                    };
                    let asked = crate::s3_proof::asked_now();
                    (hash, asked, under, store.has_chunk(&hash).await)
                });
            }
            // (Not longer than the answers at hand may wait to be judged: an
            // ask can be behind long uploads.)
            let left = judge_after.saturating_sub(since.elapsed());
            let Ok(Some((hash, asked, under, answer))) =
                tokio::time::timeout(left, asks.next()).await
            else {
                break;
            };
            match answer {
                Ok(true) => there.push((hash, asked, under)),
                Ok(false) => gate.checked(&hash),
                Err(error) => {
                    // (The rest is left to the uploads, with their retries.)
                    tracing::debug!(%error, %hash, "a chunk could not be checked in S3");
                    due.clear();
                }
            }
        }
        if there.is_empty() && asks.is_empty() && due.is_empty() {
            break;
        }
        let (now, listed) = store.condemned_now().await?;
        let seen = store.pointer_seen();
        for (hash, asked, under) in there {
            if listed.contains(&hash.to_hex()) {
                gate.checked(&hash);
            } else if now != under {
                // A round between the two may have deleted it: once more.
                due.push(hash);
            } else {
                let inos = grouped.remove(&hash).unwrap_or_default();
                settle_proven(cache, meta, upload, hash, inos, asked, seen.clone()).await?;
                found += 1;
            }
        }
        round = now;
        // Ship what waited for these now, not when the pass ends.
        gate.can_ship();
    }
    tracing::info!(
        chunks = total,
        found,
        ms = started.elapsed().as_millis() as u64,
        "checked in S3 the chunks whose proof had run out"
    );
    Ok(())
}

/// `hash` is in S3 by a request sent at `asked`: note the proof and
/// acknowledge its rows. `seen`: the condemned pointer read before that.
async fn settle_proven(
    cache: &DiskCache,
    meta: &Meta,
    upload: &UploadRuntime,
    hash: replicix_chunkfmt::ChunkHash,
    inos: Vec<constellation_fs_core::Ino>,
    asked: constellation_types::clock::HonourMs,
    seen: Option<PointerSeen>,
) -> Result<()> {
    cache.prove_in_s3(&hash, asked);
    if let Some(gate) = meta.ship_gate() {
        gate.proven(&hash, asked);
    }
    crate::store_io::store_call(|| {
        inos.into_iter()
            .try_for_each(|ino| meta.ack_upload(&hash, ino))
    })
    .await?;
    upload.note_up(&hash, seen);
    upload.forget_remote_poll(&hash);
    crate::chunk_claims::demote_if_settled(cache, meta, &hash)?;
    Ok(())
}

/// One pass of [`upload_dirty_chunks_report`]: `depth` counts the passes
/// a row another drain had claimed sent this one back for. `background`:
/// the upload hold stops it taking new chunks mid-pass.
#[allow(clippy::too_many_arguments)]
async fn upload_dirty_chunks_pass(
    cache: &DiskCache,
    meta: &Meta,
    store: &ChunkStore,
    compression: CompressionSetting,
    upload: &UploadRuntime,
    only_ino: Option<constellation_fs_core::Ino>,
    only_part: Option<&str>,
    background: bool,
    depth: u8,
) -> Result<UploadReport> {
    use futures::StreamExt;
    upload
        .passes
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    if only_ino.is_none() {
        crate::store_io::store_call(|| meta.settle_ship_holds()).await?;
        if let Some(gate) = meta.ship_gate() {
            crate::ship_gate::look_at_rounds(&*gate, store).await;
        }
    }
    let unread = expand_adopted_spills(cache, meta, store, only_ino).await?;
    if only_ino.is_none() {
        let mut before = upload.unread_lists.lock().unwrap();
        for list in unread.failed.iter().filter(|list| list.damaged) {
            if !before.contains(list) {
                tracing::error!("{list}");
            }
        }
        before.clone_from(&unread.failed);
    }
    let mut grouped: std::collections::HashMap<
        replicix_chunkfmt::ChunkHash,
        Vec<constellation_fs_core::Ino>,
    > = std::collections::HashMap::new();
    // An inode's drain (an `fsync`'s) reads just that inode's rows through
    // the by-inode mirror: O(its rows), not O(the whole queue).
    let rows = match only_ino {
        Some(ino) => meta
            .pending_uploads_for_ino(ino)?
            .into_iter()
            .map(|hash| (hash, ino))
            .collect(),
        None => meta.pending_uploads()?,
    };
    for (hash, ino) in rows {
        if let Some(wanted) = only_part {
            if wanted != "p0" {
                continue;
            }
        }
        grouped.entry(hash).or_default().push(ino);
    }
    // (On a metered network a background pass sends nothing.)
    if !(background && upload.hold.is_held()) {
        check_in_s3(cache, meta, store, upload, &mut grouped).await?;
    }
    // A hash is claimed only inside its upload future, once it holds a
    // permit: a hash another drain is uploading right now is its, and this
    // pass waits for that upload below instead of uploading it again. (A
    // pass that claimed its whole backlog up front made every other drain
    // of those chunks wait for the pass to end.)
    let deferred = std::sync::Mutex::new(Vec::new());
    let claim = InFlightClaim {
        upload,
        landed: std::sync::Mutex::new(std::collections::HashMap::new()),
    };
    let total = grouped.len() as u64;
    let priority = only_ino.is_some() && total <= PRIORITY_DRAIN_CHUNKS;
    if total > 0 {
        tracing::debug!(
            pending_chunks = total,
            concurrency = upload.gate.target(),
            max_concurrency = upload.max_concurrency(),
            "uploading pending chunks"
        );
    }
    // Materialize at most the configured maximum number of upload
    // futures. Each one reads bytes only after winning the adaptive gate,
    // so both future state and chunk buffers stay independent of a backlog
    // that may contain tens of thousands of rows.
    //
    // Missing-cache rows (torn disk, or a poisoned inherited backlog that
    // self-heal missed) must still fail the round so the journal does not
    // ship — but logging ERROR once per hash per round produced multi-GB
    // logs (plan 25). Count them and emit a single summary below.
    let missing_count = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let missing_sample =
        std::sync::Arc::new(std::sync::Mutex::new(None::<replicix_chunkfmt::ChunkHash>));
    let missing_rows = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(
        replicix_chunkfmt::ChunkHash,
        constellation_fs_core::Ino,
    )>::new()));
    let awaiting = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let claim_ref = &claim;
    let deferred_ref = &deferred;
    let in_flight = futures::stream::iter(grouped.into_iter().map(|(hash, inos)| {
        let claim = claim_ref;
        let deferred = deferred_ref;
        let missing_count = missing_count.clone();
        let missing_sample = missing_sample.clone();
        let missing_rows = missing_rows.clone();
        let awaiting = awaiting.clone();
        async move {
            let _permit = if priority {
                upload.permit_priority().await
            } else {
                upload.permit().await
            };
            if background && upload.hold.is_held() {
                // The network turned metered mid-pass: leave the row.
                upload.hold.note_deferred();
                return Ok(None);
            }
            if let Err(outcome) = claim.claim(&hash) {
                deferred.lock().unwrap().push((hash, inos, outcome));
                return Ok(None);
            }
            // Whatever ends without the chunk in S3 ends the claim at once.
            let outcome: Result<Option<_>> = async {
            if fault::lose_chunk(&hash) {
                tracing::warn!(%hash, "fault injection: dropping a pending chunk from the cache");
                let _ = cache.remove(&hash);
            }
            // `get_verified`, not `get`: these bytes are about to become
            // `chunk/<hash>` in the bucket, so the local copy is hashed even
            // under `--cache-verify admit` (plan 38 §2.3 trusts the local
            // copy for *readers*, who refetch; a wrong-content object is
            // permanent and poisons the chunk for every node). A corrupt
            // copy is dropped and the row takes the path below.
            let Some(data) = cache.get_verified(&hash)? else {
                // Another node forwarded a manifest naming this chunk while
                // it was still uploading there (`meta::store::remote`): it
                // reports it once it is up. Until then it is awaited, not
                // lost; S3 is checked here only now and then, in case the
                // report never comes.
                // (Nor does a failed read say it is lost: it is awaited, and
                // the others go up.)
                let mut remote = false;
                for ino in &inos {
                    let mark = meta.held_read(
                        || FaultRow::PendingUploads,
                        meta.remote_chunk(&hash, *ino),
                    );
                    remote |= !matches!(mark, Ok(None));
                }
                if remote {
                    let reported = upload.take_reported(&hash);
                    let seen = reported.as_ref().and_then(Option::as_ref);
                    let vouched = crate::s3_proof::vouched_now(store, seen, &hash);
                    let asked = vouched.unwrap_or_else(crate::s3_proof::asked_now);
                    if vouched.is_some()
                        || upload.remote_poll_due(&hash, reported.is_some())
                            && store.chunk_durable_or_saved(&hash, compression).await?
                    {
                        tracing::debug!(%hash, "a forwarded chunk is in S3; acknowledged");
                        return Ok(Some((
                            hash,
                            inos,
                            asked,
                            None,
                            constellation_store_s3::ChunkPutMode::Create,
                            true,
                        )));
                    }
                    awaiting.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    return Ok(None);
                }
                // The pass listed its rows a while ago. A forwarded chunk
                // that was reported since is settled, and not one to ask S3
                // about.
                // (Rows that cannot be read say neither: it is awaited.)
                let waiting = meta.held_read(
                    || FaultRow::PendingUploads,
                    meta.pending_inos_for_hash(&hash),
                );
                match waiting {
                    Ok(rows) if rows.is_empty() => return Ok(None),
                    Ok(_) => {}
                    Err(_) => {
                        awaiting.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        return Ok(None);
                    }
                }
                // Not in the cache is not the same as lost: the content
                // may already be durable in the bucket. The common way
                // there: a same-content writer on this node uploaded it
                // and the chunk was demoted to clean (and then evicted)
                // before this row's writer had enrolled it — demotion
                // checks for pending rows, and this one did not exist
                // yet. Content addressing makes that upload this row's
                // too, exactly as a `Probe` HEAD hit would: acknowledge
                // it instead of holding the writer's records back. And one
                // that GC has condemned but not deleted yet is read and
                // uploaded again before anything is called lost.
                let seen = store.pointer_seen();
                let asked = crate::s3_proof::asked_now();
                if store.chunk_durable_or_saved(&hash, compression).await? {
                    tracing::info!(
                        %hash,
                        "pending chunk not in the local cache but durable in S3; acknowledged"
                    );
                    return Ok(Some((
                        hash,
                        inos,
                        asked,
                        seen,
                        constellation_store_s3::ChunkPutMode::Create,
                        true,
                    )));
                }
                missing_count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                {
                    let mut sample = missing_sample.lock().unwrap();
                    if sample.is_none() {
                        *sample = Some(hash);
                    }
                }
                missing_rows
                    .lock()
                    .unwrap()
                    .extend(inos.iter().map(|ino| (hash, *ino)));
                return Ok(None);
            };
            let bytes = data.len() as u64;
            let mode = upload.put_mode(&hash, data.len());
            let mut last = None;
            let started = std::time::Instant::now();
            for attempt in 0..3 {
                upload
                    .put_attempts
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let seen = store.pointer_seen();
                let asked = crate::s3_proof::asked_now();
                match store.put_chunk_mode(&hash, &data, compression, mode).await {
                    Ok(result) => {
                        upload
                            .last_put_ms
                            .store(backend::wait_ms(), std::sync::atomic::Ordering::Relaxed);
                        let now = std::time::Instant::now();
                        // A Probe hit only performed HEAD; counting the
                        // chunk's logical bytes as uploaded would report
                        // impossible goodput and drive concurrency upward
                        // during deduplicated workloads.
                        if !result.existed {
                            upload.record_success(bytes, now.duration_since(started), now);
                        }
                        return Ok(Some((hash, inos, asked, seen, mode, result.existed)));
                    }
                    Err(error) => last = Some(error),
                }
                if attempt < 2 {
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
            }
            let Some(last) = last else {
                bail!("upload {hash} made no attempt");
            };
            if is_congestion(&last) {
                upload.record_error(std::time::Instant::now());
            } else {
                tracing::debug!(
                    %hash,
                    concurrency = upload.gate.target(),
                    "S3 unreachable; upload concurrency kept"
                );
            }
            Err(anyhow::anyhow!("upload {hash} failed: {last}"))
            }
            .await;
            if !matches!(outcome, Ok(Some(_))) {
                claim.release(&hash);
            }
            outcome
        }
    }))
    .buffer_unordered(upload.max_concurrency());
    futures::pin_mut!(in_flight);
    let mut first_error = None;
    let mut completed = 0u64;
    let mut proved = false;
    let mut last_progress = std::time::Instant::now();
    let progress_interval = std::env::var("CONSTELLATION_UPLOAD_PROGRESS_INTERVAL_S")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|seconds| *seconds > 0)
        .map(std::time::Duration::from_secs)
        .unwrap_or_else(|| std::time::Duration::from_secs(10));
    while let Some(result) = in_flight.next().await {
        match result {
            Ok(None) => {}
            Ok(Some((hash, inos, asked, seen, mode, existed))) => {
                upload.existence.insert(&hash);
                // Put, or found in S3 by a probe the condemned pointer
                // judged: either way S3 has it.
                cache.prove_in_s3(&hash, asked);
                if let Some(gate) = meta.ship_gate() {
                    gate.proven(&hash, asked);
                }
                proved = true;
                if mode == constellation_store_s3::ChunkPutMode::Probe {
                    upload.probe.lock().unwrap().record(existed);
                }
                // Off the runtime's worker (finding 14): an upload pass
                // acks every chunk it put, and a store write can wait
                // seconds on a slow disk.
                crate::store_io::store_call(|| {
                    inos.into_iter()
                        .try_for_each(|ino| meta.ack_upload(&hash, ino))
                })
                .await?;
                upload.note_up(&hash, seen);
                upload.forget_remote_poll(&hash);
                crate::chunk_claims::demote_if_settled(cache, meta, &hash)?;
                claim.land(&hash);
            }
            Err(error) => {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
        completed += 1;
        // Rows only awaited (another node's upload) are not progress:
        // a pass of nothing but those would log this every round.
        let awaited_only =
            completed == total && awaiting.load(std::sync::atomic::Ordering::Relaxed) >= total;
        if total > 0
            && !awaited_only
            && (completed == total || last_progress.elapsed() >= progress_interval)
        {
            tracing::info!(
                completed,
                total,
                concurrency = upload.gate.target(),
                "pending chunk upload progress"
            );
            last_progress = std::time::Instant::now();
        }
    }
    // Once per mount: until the grace is known, no proof is good.
    if proved && store.gc_grace_ms().is_none() {
        if let Err(error) = store.learn_gc_grace().await {
            tracing::warn!(%error, "could not learn the bucket's GC grace; rewritten chunks are checked in S3");
        }
    }
    let missing = missing_count.load(std::sync::atomic::Ordering::Relaxed);
    let missing_rows = std::mem::take(&mut *missing_rows.lock().unwrap());
    if missing > 0 {
        let sample = *missing_sample.lock().unwrap();
        tracing::warn!(
            missing_pending_chunks = missing,
            sample_hash = ?sample,
            "pending upload chunks missing from local cache (unrecoverable content); \
             leaving the pending rows and holding back only the records that need them"
        );
    }
    // A full pass sees every pending row, so its list replaces the
    // recorded set (a chunk that turned up again stops poisoning); a
    // limited pass only adds to it.
    crate::store_io::store_call(|| {
        meta.note_lost_chunks(&missing_rows, only_ino.is_none(), &|hash| {
            cache.contains(hash)
        })?;
        // (A list among them ends the wait for it.)
        if only_ino.is_none() || !missing_rows.is_empty() {
            meta.hold_listed()?;
        }
        Ok::<_, constellation_meta::MetaError>(())
    })
    .await?;
    if let Some(error) = first_error {
        return Err(error);
    }
    if total > 0 {
        tracing::debug!(uploaded = total, "pending chunk upload complete");
    }
    // The chunks another drain claimed: this pass is complete only once
    // they are in S3 too (a write-through flush must not name a hash S3
    // lacks). Once that drain has put one there, this pass's rows of it
    // are settled — acked here, as the uploader acks its own: content is
    // immutable and addressed by its hash, so one upload serves every
    // claim. (Asking instead whether *any* row of the chunk was still
    // pending failed write-through closes with `EIO` for data in S3,
    // finding 13: another file's drain acks only its own rows.) A claim
    // that ends without the chunk in S3 (the other drain failed, found it
    // missing, was held on a metered network, or ended before uploading
    // it) leaves this pass's rows to it: it goes round again and claims
    // them itself, so a missing chunk is reported here (M4's held
    // records) and a transient error there is retried here, never turned
    // into this caller's error.
    let mut not_landed = false;
    let deferred = std::mem::take(&mut *deferred.lock().unwrap());
    for (hash, inos, mut outcome) in deferred {
        let landed =
            match tokio::time::timeout(DEFERRED_UPLOAD_WAIT, outcome.wait_for(|landed| *landed))
                .await
            {
                Ok(landed) => landed.is_ok(),
                Err(_) => anyhow::bail!(
                    "upload {hash} still in flight elsewhere after {} s",
                    DEFERRED_UPLOAD_WAIT.as_secs()
                ),
            };
        if landed {
            // Another drain's upload of this chunk landed; that drain
            // recorded the proof, with its own stamp.
            crate::store_io::store_call(|| {
                inos.into_iter()
                    .try_for_each(|ino| meta.ack_upload(&hash, ino))
            })
            .await?;
            crate::chunk_claims::demote_if_settled(cache, meta, &hash)?;
            continue;
        }
        for ino in inos {
            if meta.pending_upload_claims(&hash, ino)? > 0 {
                not_landed = true;
            }
        }
    }
    if not_landed {
        if depth >= 3 {
            anyhow::bail!("chunks other drains claimed were still not in S3 after 4 passes");
        }
        claim.release_all();
        return Box::pin(upload_dirty_chunks_pass(
            cache,
            meta,
            store,
            compression,
            upload,
            only_ino,
            only_part,
            background,
            depth + 1,
        ))
        .await;
    }
    Ok(UploadReport {
        missing: missing_rows,
        // (Never none while a list is awaited: S3 may have got it meanwhile, and
        // nobody has read it.)
        awaiting: awaiting
            .load(std::sync::atomic::Ordering::Relaxed)
            .max(unread.awaited),
        unread: unread.failed,
    })
}

/// Plan 07's `pending_upload`-driven regression tests for
/// `upload_dirty_chunks`: the durable not-yet-uploaded set must survive
/// a crash even though `DiskCache::rescan` legitimately reports every
/// rediscovered chunk `Clean` (prerequisite 1), and a failed drain must
/// leave the pending row rather than silently dropping it (the "journal
/// must wait" state that backs prerequisite 2's unmount gate).
#[cfg(test)]
pub(crate) mod pending_upload_tests {
    use super::*;
    use constellation_fs_core::cache::{CacheVerify, ChunkState};
    use constellation_fs_core::Ino;
    use constellation_meta::MetaStore;
    use object_store::memory::InMemory;
    use object_store::path::Path as ObjPath;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
        PutMultipartOptions, PutOptions, PutPayload, PutResult,
    };
    use replicix_chunkfmt::ChunkHash;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
    use std::sync::Arc;

    /// How a [`FailingStore`] fails its `put`s.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    #[repr(u8)]
    pub(crate) enum PutFailure {
        /// `put`s succeed.
        None = 0,
        /// The connection is reset before any response: S3 is unreachable.
        Unreachable = 1,
        /// The request times out: the store or the path is overloaded.
        Overloaded = 2,
    }

    /// Wraps an in-memory backend and can be told to fail every `put`,
    /// simulating a cut S3 path without needing toxiproxy for a unit
    /// test.
    #[derive(Debug)]
    pub(crate) struct FailingStore {
        inner: InMemory,
        fail_puts: AtomicU8,
        fail_gets: AtomicU8,
        fail_heads: AtomicBool,
        delay_puts: AtomicBool,
        in_flight: AtomicUsize,
        max_in_flight: AtomicUsize,
        puts: AtomicUsize,
        heads: AtomicUsize,
        gets: AtomicUsize,
        /// The chunks (hex) whose `put`s wait until released
        /// ([`Self::hold`]): a drain's upload stalled at a moment a test
        /// chooses.
        held: tokio::sync::watch::Sender<std::collections::HashSet<String>>,
        /// `put`s and `HEAD`s waiting on [`Self::held`] right now.
        parked: AtomicUsize,
    }

    impl FailingStore {
        pub(crate) fn new() -> Arc<Self> {
            Arc::new(Self {
                inner: InMemory::new(),
                fail_puts: AtomicU8::new(PutFailure::None as u8),
                fail_gets: AtomicU8::new(PutFailure::None as u8),
                fail_heads: AtomicBool::new(false),
                delay_puts: AtomicBool::new(false),
                in_flight: AtomicUsize::new(0),
                max_in_flight: AtomicUsize::new(0),
                puts: AtomicUsize::new(0),
                heads: AtomicUsize::new(0),
                gets: AtomicUsize::new(0),
                held: tokio::sync::watch::Sender::new(Default::default()),
                parked: AtomicUsize::new(0),
            })
        }

        /// Stall every `put` and `HEAD` of `hash` until [`Self::release`].
        pub(crate) fn hold(&self, hash: &ChunkHash) {
            self.held.send_modify(|held| {
                held.insert(hash.to_hex());
            });
        }

        pub(crate) fn release(&self, hash: &ChunkHash) {
            self.held.send_modify(|held| {
                held.remove(&hash.to_hex());
            });
        }

        fn parked(&self) -> usize {
            self.parked.load(Ordering::SeqCst)
        }

        async fn stall(&self, location: &ObjPath) {
            let stalled = |held: &std::collections::HashSet<String>| {
                held.iter().any(|hex| location.as_ref().ends_with(hex))
            };
            let mut held = self.held.subscribe();
            if stalled(&held.borrow()) {
                self.parked.fetch_add(1, Ordering::SeqCst);
                let _ = held.wait_for(|held| !stalled(held)).await;
                self.parked.fetch_sub(1, Ordering::SeqCst);
            }
        }

        /// `true` cuts S3 ([`PutFailure::Unreachable`]); `false` heals it.
        pub(crate) fn set_fail_puts(&self, fail: bool) {
            self.set_put_failure(if fail {
                PutFailure::Unreachable
            } else {
                PutFailure::None
            });
        }

        fn set_put_failure(&self, failure: PutFailure) {
            self.fail_puts.store(failure as u8, Ordering::SeqCst);
        }

        /// How the object `get`s fail (`HEAD`s are not touched).
        pub(crate) fn set_get_failure(&self, failure: PutFailure) {
            self.fail_gets.store(failure as u8, Ordering::SeqCst);
        }

        /// How many `get`s were tried, `HEAD`s not included.
        pub(crate) fn gets(&self) -> usize {
            self.gets.load(Ordering::SeqCst)
        }

        /// How many `put`s were tried, failed ones included.
        pub(crate) fn puts(&self) -> usize {
            self.puts.load(Ordering::SeqCst)
        }

        fn set_delay_puts(&self, delay: bool) {
            self.delay_puts.store(delay, Ordering::SeqCst);
        }
    }

    impl std::fmt::Display for FailingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "FailingStore({})", self.inner)
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for FailingStore {
        async fn put_opts(
            &self,
            location: &ObjPath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.puts.fetch_add(1, Ordering::SeqCst);
            self.stall(location).await;
            let active = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_in_flight.fetch_max(active, Ordering::SeqCst);
            if self.delay_puts.load(Ordering::SeqCst) {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            let failure = self.fail_puts.load(Ordering::SeqCst);
            if failure != PutFailure::None as u8 {
                self.in_flight.fetch_sub(1, Ordering::SeqCst);
                let (kind, io_kind) = if failure == PutFailure::Unreachable as u8 {
                    (
                        object_store::client::HttpErrorKind::Request,
                        std::io::ErrorKind::ConnectionReset,
                    )
                } else {
                    (
                        object_store::client::HttpErrorKind::Timeout,
                        std::io::ErrorKind::TimedOut,
                    )
                };
                return Err(object_store::Error::Generic {
                    store: "FailingStore",
                    source: Box::new(object_store::client::HttpError::new(
                        kind,
                        std::io::Error::from(io_kind),
                    )),
                });
            }
            let result = self.inner.put_opts(location, payload, opts).await;
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            result
        }

        async fn put_multipart_opts(
            &self,
            location: &ObjPath,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &ObjPath,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            if options.head {
                self.heads.fetch_add(1, Ordering::SeqCst);
                self.stall(location).await;
                if self.fail_heads.load(Ordering::SeqCst) {
                    return Err(object_store::Error::Generic {
                        store: "FailingStore",
                        source: "a HEAD without an answer".into(),
                    });
                }
            } else {
                self.gets.fetch_add(1, Ordering::SeqCst);
            }
            if !options.head && self.fail_gets.load(Ordering::SeqCst) != PutFailure::None as u8 {
                let (kind, io_kind) =
                    if self.fail_gets.load(Ordering::SeqCst) == PutFailure::Unreachable as u8 {
                        (
                            object_store::client::HttpErrorKind::Request,
                            std::io::ErrorKind::ConnectionReset,
                        )
                    } else {
                        (
                            object_store::client::HttpErrorKind::Timeout,
                            std::io::ErrorKind::TimedOut,
                        )
                    };
                return Err(object_store::Error::Generic {
                    store: "FailingStore",
                    source: Box::new(object_store::client::HttpError::new(
                        kind,
                        std::io::Error::from(io_kind),
                    )),
                });
            }
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<'static, object_store::Result<ObjPath>>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<ObjPath>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&ObjPath>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjPath>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &ObjPath,
            to: &ObjPath,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    struct Fixture {
        meta: Meta,
        cache: Arc<DiskCache>,
        cache_dir: PathBuf,
        store: Arc<ChunkStore>,
        failing: Arc<FailingStore>,
        _cache_tmp: tempfile::TempDir,
    }

    impl Fixture {
        /// Reopen the cache from the same directory: `DiskCache::open`
        /// rebuilds accounting purely from what is on disk, the same
        /// path a real remount after `kill -9` takes.
        fn reopen_cache_simulating_crash(&mut self) {
            self.cache = Arc::new(DiskCache::open(&self.cache_dir, 64 * 1024 * 1024).unwrap());
        }
    }

    fn fixture() -> Fixture {
        fixture_with(false)
    }

    /// `resurrects`: a deployment whose GC deletes chunks.
    fn fixture_with(resurrects: bool) -> Fixture {
        let failing = FailingStore::new();
        let cache_tmp = tempfile::tempdir().unwrap();
        let cache_dir = cache_tmp.path().to_path_buf();
        // Once per mount, and not what these tests count.
        let mut store = ChunkStore::new(failing.clone() as Arc<dyn ObjectStore>);
        if resurrects {
            store = store.resurrecting();
        }
        rt().block_on(async {
            constellation_store_s3::create_pointer(store.inner(), 60_000).await?;
            store.learn_gc_grace().await
        })
        .unwrap();
        failing.puts.store(0, Ordering::SeqCst);
        Fixture {
            meta: Meta::open_in_memory().unwrap(),
            cache: Arc::new(DiskCache::open(&cache_dir, 64 * 1024 * 1024).unwrap()),
            cache_dir,
            store: Arc::new(store),
            failing,
            _cache_tmp: cache_tmp,
        }
    }

    fn rt() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    /// Regression test for prerequisite 1: after a "crash",
    /// `DiskCache::rescan` reports the chunk `Clean` (it cannot tell
    /// uploaded from un-uploaded content from a directory listing
    /// alone), but the durable `pending_upload` row must still drive the
    /// drain to completion.
    #[test]
    fn drain_finds_pending_row_even_though_cache_reports_clean_after_rescan() {
        let mut f = fixture();
        let file = f
            .meta
            .create(constellation_fs_core::types::ROOT_INO, "f", 0o644, 0, 0)
            .unwrap();
        let data = b"post-crash content".to_vec();
        let hash = ChunkHash::of(&data);
        f.cache.insert(&hash, &data, ChunkState::Dirty).unwrap();
        f.meta
            .set_manifest_dirty(file.ino, None, b"M", data.len() as u64, None, None, &[hash])
            .unwrap();

        // Simulate the crash: reopening the cache rebuilds accounting
        // purely from disk and legitimately reports Clean (see
        // `cache::tests::rescan_rebuilds_accounting`).
        f.reopen_cache_simulating_crash();
        assert_eq!(f.cache.state_of(&hash), Some(ChunkState::Clean));
        assert_eq!(f.meta.pending_uploads().unwrap(), vec![(hash, file.ino)]);

        rt().block_on(upload_dirty_chunks(
            &f.cache,
            &f.meta,
            &f.store,
            CompressionSetting::RAW,
            &UploadRuntime::for_test(true),
            None,
            None,
        ))
        .unwrap();

        assert!(
            f.meta.pending_uploads().unwrap().is_empty(),
            "drain must ack the pending row once the chunk is uploaded"
        );
        let uploaded = rt().block_on(f.store.get_chunk(&hash)).unwrap();
        assert_eq!(uploaded, data);
    }

    /// Regression test for prerequisite 2's failure mode: while S3 is
    /// unreachable, the drain must refuse (not silently drop the
    /// pending row), which is exactly the signal the clean-unmount path
    /// uses to call `set_skip_ship(true)` rather than shipping a
    /// manifest for content that never reached S3.
    #[test]
    fn failed_drain_leaves_the_pending_row_for_the_next_attempt() {
        let f = fixture();
        let file = f
            .meta
            .create(constellation_fs_core::types::ROOT_INO, "f", 0o644, 0, 0)
            .unwrap();
        let data = b"never uploaded".to_vec();
        let hash = ChunkHash::of(&data);
        f.cache.insert(&hash, &data, ChunkState::Dirty).unwrap();
        f.meta
            .set_manifest_dirty(file.ino, None, b"M", data.len() as u64, None, None, &[hash])
            .unwrap();

        f.failing.set_fail_puts(true);
        let err = rt().block_on(upload_dirty_chunks(
            &f.cache,
            &f.meta,
            &f.store,
            CompressionSetting::RAW,
            &UploadRuntime::for_test(true),
            None,
            None,
        ));
        assert!(err.is_err(), "drain must fail while S3 is unreachable");
        assert_eq!(
            f.meta.pending_uploads().unwrap(),
            vec![(hash, file.ino)],
            "a failed drain must not ack the row it could not upload"
        );

        // Heal, retry: the very next attempt must succeed and ack.
        f.failing.set_fail_puts(false);
        rt().block_on(upload_dirty_chunks(
            &f.cache,
            &f.meta,
            &f.store,
            CompressionSetting::RAW,
            &UploadRuntime::for_test(true),
            None,
            None,
        ))
        .unwrap();
        assert!(f.meta.pending_uploads().unwrap().is_empty());
    }

    /// Plan 29 M6's characterization test, flipped by plan 30 §M4 item 2
    /// (see `bench/remote/RESULTS.md` anomaly #2): a pending row whose chunk
    /// is gone from the local cache used to fail the *entire* round, and so
    /// block every other inode's manifest from ever shipping, forever. Now
    /// Plan 38 §2.3 lets `--cache-verify admit` (the default) trust the
    /// local copy of a chunk this process hashed, which is a trade made
    /// for *readers*: a reader that gets rotted bytes refuses them and
    /// refetches, and the bucket still holds the truth. The uploader must
    /// not make that trade — a `chunk/<H>` whose content is not `H` is
    /// permanent (`ChunkPutMode::Create` treats `AlreadyExists` as a dedup
    /// hit, so the node holding the correct bytes never overwrites it) and
    /// poisons the chunk for every node. So the upload read hashes
    /// regardless (`DiskCache::get_verified`) and a rotted chunk takes the
    /// "missing" path instead of being published.
    #[test]
    fn a_locally_rotted_dirty_chunk_is_never_published() {
        let f = fixture();
        f.meta.set_holder_epoch(1);
        let file = f
            .meta
            .create(
                constellation_fs_core::types::ROOT_INO,
                "rotted",
                0o644,
                0,
                0,
            )
            .unwrap();
        let data = b"content that a bad sector will eat".to_vec();
        let hash = ChunkHash::of(&data);
        f.cache.insert(&hash, &data, ChunkState::Dirty).unwrap();
        f.meta
            .set_manifest_dirty(file.ino, None, b"M", data.len() as u64, None, None, &[hash])
            .unwrap();
        // Default mode: this process wrote the chunk, so its entry is
        // `verified` and a plain read would hand the bytes over unchecked.
        assert_eq!(f.cache.verify_mode(), CacheVerify::Admit);
        let hex = hash.to_hex();
        let path = f
            .cache_dir
            .join(&hex[..2])
            .join(&hex[2..4])
            .join(hex.clone());
        let mut rot = data.clone();
        rot[3] ^= 0x80;
        std::fs::write(&path, &rot).unwrap();

        let report = rt()
            .block_on(upload_dirty_chunks_report(
                &f.cache,
                &f.meta,
                &f.store,
                CompressionSetting::RAW,
                &UploadRuntime::for_test(true),
                None,
                None,
            ))
            .expect("a rotted chunk is reported, not an error");
        assert_eq!(report.missing, vec![(hash, file.ino)]);
        // Nothing under the chunk's name in the bucket at all — not an
        // object that merely fails `get_chunk`'s own hash check — and the
        // corrupt local copy is gone (a refetch, or fsck, repairs it).
        assert!(!rt().block_on(f.store.chunk_durable(&hash)).unwrap());
        assert!(!f.cache.contains(&hash));
    }

    /// the upload pass reports it instead of failing, records it as
    /// unrecoverable, and the ship plan holds back only that inode's
    /// manifest (and whatever depends on it): **other inodes still
    /// publish**, including ones written after the broken one.
    #[test]
    fn one_missing_chunk_holds_back_only_its_own_records() {
        let f = fixture();
        // Holder capture on (this node holds the lease), so every
        // transaction has a key set and the isolation is exact.
        f.meta.set_holder_epoch(1);
        let healthy_file = f
            .meta
            .create(
                constellation_fs_core::types::ROOT_INO,
                "healthy",
                0o644,
                0,
                0,
            )
            .unwrap();
        let healthy_data = b"perfectly fine content".to_vec();
        let healthy_hash = ChunkHash::of(&healthy_data);
        f.cache
            .insert(&healthy_hash, &healthy_data, ChunkState::Dirty)
            .unwrap();
        f.meta
            .set_manifest_dirty(
                healthy_file.ino,
                None,
                b"M",
                healthy_data.len() as u64,
                None,
                None,
                &[healthy_hash],
            )
            .unwrap();

        // "broken": a pending_upload row with nothing behind it in the
        // cache -- the observed field condition, reproduced directly
        // rather than via whatever race produces it in practice.
        let broken_file = f
            .meta
            .create(
                constellation_fs_core::types::ROOT_INO,
                "broken",
                0o644,
                0,
                0,
            )
            .unwrap();
        let broken_hash = ChunkHash::of(b"bytes that are gone");
        f.meta
            .set_manifest_dirty(broken_file.ino, None, b"M2", 4, None, None, &[broken_hash])
            .unwrap();
        assert!(
            f.cache.get(&broken_hash).unwrap().is_none(),
            "the broken hash must not be in the cache"
        );
        // Written after the broken one, touching none of its keys.
        let later_file = f
            .meta
            .create(constellation_fs_core::types::ROOT_INO, "later", 0o644, 0, 0)
            .unwrap();

        let report = rt()
            .block_on(upload_dirty_chunks_report(
                &f.cache,
                &f.meta,
                &f.store,
                CompressionSetting::RAW,
                &UploadRuntime::for_test(true),
                None,
                None,
            ))
            .expect("a missing chunk no longer fails the round");
        assert_eq!(report.missing, vec![(broken_hash, broken_file.ino)]);
        assert_eq!(
            f.meta.unrecoverable_chunks().unwrap(),
            vec![(broken_hash, broken_file.ino)]
        );
        // The healthy chunk uploaded and acked; only the broken row stays.
        assert_eq!(
            f.meta.pending_uploads().unwrap(),
            vec![(broken_hash, broken_file.ino)]
        );
        let uploaded = rt().block_on(f.store.get_chunk(&healthy_hash)).unwrap();
        assert_eq!(uploaded, healthy_data);
        // A caller that needs everything durable (an fsync, an unmount's
        // final flush) still gets the error.
        assert!(rt()
            .block_on(upload_dirty_chunks(
                &f.cache,
                &f.meta,
                &f.store,
                CompressionSetting::RAW,
                &UploadRuntime::for_test(true),
                None,
                None,
            ))
            .is_err());

        // The ship plan: everything but the broken manifest ships — the
        // healthy file, the broken file's own create (it names no chunk),
        // and the later file.
        let batch: Vec<(u64, constellation_meta::LogRecord)> = f
            .meta
            .take_journal_grouped(10_000)
            .unwrap()
            .into_iter()
            .flat_map(|(_, batch)| batch)
            .collect();
        let manifests: Vec<u64> = batch
            .iter()
            .filter_map(|(_, rec)| match rec {
                constellation_meta::LogRecord::WriteManifest { ino, .. } => Some(*ino),
                _ => None,
            })
            .collect();
        assert_eq!(manifests, vec![healthy_file.ino]);
        let creates: Vec<String> = batch
            .iter()
            .filter_map(|(_, rec)| match rec {
                constellation_meta::LogRecord::Create { name, .. } => Some(name.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(creates, vec!["healthy", "broken", "later"]);
        let held = f.meta.held_summary();
        assert_eq!(held.transactions, 1, "{held:?}");
        assert_eq!(held.inodes[&broken_file.ino].missing, vec![broken_hash]);
        assert!(later_file.ino != broken_file.ino);

        // Ship what was planned: the held manifest is still journaled,
        // still outstanding speculation, and still held next round.
        let seqs: Vec<u64> = batch.iter().map(|(seq, _)| *seq).collect();
        f.meta.ack_journal_rows_at(&seqs, 1).unwrap();
        let rest: Vec<(u64, constellation_meta::LogRecord)> =
            constellation_meta::MetaStore::take_journal(&f.meta, usize::MAX).unwrap();
        assert!(rest.iter().any(|(_, rec)| matches!(
            rec,
            constellation_meta::LogRecord::WriteManifest { ino, .. } if *ino == broken_file.ino
        )));
        assert!(f.meta.take_journal_grouped(10_000).unwrap().is_empty());
        assert_eq!(f.meta.speculation_counts().unwrap().local, 1);
    }

    /// Plan 30 §M9 × §M4: a successor adopts, from its predecessor's
    /// backup tail, a manifest naming one chunk the predecessor uploaded
    /// and one it never did (a write-back close acknowledged before its
    /// upload). The adopted manifest never ships while a chunk it names is
    /// missing from the bucket: it is deferred until the upload pass has
    /// looked, then held (M4 status) — and it ships once the missing chunk
    /// turns up (the predecessor back, uploading). The same for a spilled
    /// manifest, whose list is read from its blob.
    fn adopted_manifest_ships_only_once_its_chunks_are_durable(spilled: bool) {
        use constellation_fs_core::{manifest::encode_chunk_list, Manifest};
        let f = fixture();
        f.meta.set_holder_epoch(2);
        let file = f
            .meta
            .create(
                constellation_fs_core::types::ROOT_INO,
                "adopted",
                0o644,
                0,
                0,
            )
            .unwrap();
        let shipped: Vec<u64> = constellation_meta::MetaStore::take_journal(&f.meta, usize::MAX)
            .unwrap()
            .into_iter()
            .map(|(s, _)| s)
            .collect();
        f.meta.ack_journal_rows_at(&shipped, 1).unwrap();

        let uploaded = b"uploaded by the predecessor".to_vec();
        let lost = b"only on the predecessor's disk".to_vec();
        let (up_hash, lost_hash) = (ChunkHash::of(&uploaded), ChunkHash::of(&lost));
        rt().block_on(
            f.store
                .put_chunk(&up_hash, &uploaded, CompressionSetting::RAW),
        )
        .unwrap();
        let chunks: constellation_fs_core::manifest::SparseChunks =
            [(0u64, up_hash), (1u64, lost_hash)].into_iter().collect();
        let (manifest, blob) = if spilled {
            let blob = encode_chunk_list(&chunks);
            let blob_hash = ChunkHash::of(&blob);
            rt().block_on(
                f.store
                    .put_chunk(&blob_hash, &blob, CompressionSetting::RAW),
            )
            .unwrap();
            let (m, spill) = Manifest::from_sparse_chunks(4096, 8192, chunks, 0, ChunkHash::of);
            assert!(spill.is_some());
            (m, Some(blob_hash))
        } else {
            (
                Manifest::from_sparse_chunks(4096, 8192, chunks, 8, ChunkHash::of).0,
                None,
            )
        };
        let rid = constellation_meta::Rid {
            node: 1,
            incarnation: 1,
            seq: 7,
        };
        f.meta
            .apply_adopted_records(
                &[
                    constellation_meta::LogRecord::WriteManifest {
                        ino: file.ino,
                        base_manifest: None,
                        manifest: manifest.encode(),
                        size: 8192,
                        time_ns: 1,
                        mtime_ns: 1,
                    },
                    constellation_meta::LogRecord::Completed { rid },
                ],
                Some(rid),
            )
            .unwrap();
        let manifests_shipped = |f: &Fixture| -> Vec<u64> {
            f.meta
                .take_journal_grouped(10_000)
                .unwrap()
                .into_iter()
                .flat_map(|(_, batch)| batch)
                .filter_map(|(_, rec)| match rec {
                    constellation_meta::LogRecord::WriteManifest { ino, .. } => Some(ino),
                    _ => None,
                })
                .collect()
        };
        // Enrolled: deferred before any upload pass has looked.
        assert!(!f.meta.pending_uploads().unwrap().is_empty());
        assert!(manifests_shipped(&f).is_empty(), "shipped before any check");
        if spilled {
            assert_eq!(
                f.meta.adopted_spills().unwrap(),
                vec![(file.ino, blob.unwrap())]
            );
        }

        // The upload pass: the uploaded chunk (and the blob) are
        // acknowledged from S3; the other is recorded unrecoverable.
        let report = rt()
            .block_on(upload_dirty_chunks_report(
                &f.cache,
                &f.meta,
                &f.store,
                CompressionSetting::RAW,
                &UploadRuntime::for_test(true),
                None,
                None,
            ))
            .unwrap();
        assert_eq!(report.missing, vec![(lost_hash, file.ino)]);
        assert!(
            f.meta.adopted_spills().unwrap().is_empty(),
            "the list was expanded"
        );
        assert_eq!(
            f.meta.pending_uploads().unwrap(),
            vec![(lost_hash, file.ino)]
        );
        assert!(
            manifests_shipped(&f).is_empty(),
            "a dangling manifest shipped"
        );
        let held = f.meta.held_summary();
        assert_eq!(held.transactions, 1, "{held:?}");
        assert_eq!(held.inodes[&file.ino].missing, vec![lost_hash]);
        // Held work is `Local` speculation: never published.
        assert_eq!(f.meta.speculation_counts().unwrap().local, 1);

        // The predecessor is back and uploads: the next pass finds the
        // chunk in S3, and the manifest ships.
        rt().block_on(
            f.store
                .put_chunk(&lost_hash, &lost, CompressionSetting::RAW),
        )
        .unwrap();
        let report = rt()
            .block_on(upload_dirty_chunks_report(
                &f.cache,
                &f.meta,
                &f.store,
                CompressionSetting::RAW,
                &UploadRuntime::for_test(true),
                None,
                None,
            ))
            .unwrap();
        assert!(report.missing.is_empty());
        assert!(f.meta.pending_uploads().unwrap().is_empty());
        assert_eq!(manifests_shipped(&f), vec![file.ino]);
    }

    #[test]
    fn an_adopted_manifest_ships_only_once_its_chunks_are_durable() {
        adopted_manifest_ships_only_once_its_chunks_are_durable(false);
    }

    #[test]
    fn an_adopted_spilled_manifest_ships_only_once_its_chunks_are_durable() {
        adopted_manifest_ships_only_once_its_chunks_are_durable(true);
    }

    /// Two failovers inside one upload window: B adopts A's manifest (its
    /// chunk only on A), then B is deposed before shipping it; the
    /// stranded adopted transaction is replayed by rid through the next
    /// holder C as a `Records` op. C must enroll its chunks for the
    /// durability check as B did — before, `Records` executed without
    /// enrolling anything and C shipped a manifest naming a missing chunk.
    #[test]
    fn a_stranded_adopted_manifest_replayed_elsewhere_is_still_held() {
        use constellation_fs_core::Manifest;
        let b = fixture();
        let c = fixture();
        b.meta.set_holder_epoch(2);
        let file = b
            .meta
            .create(constellation_fs_core::types::ROOT_INO, "f", 0o644, 0, 0)
            .unwrap();
        let on_c = c
            .meta
            .create(constellation_fs_core::types::ROOT_INO, "f", 0o644, 0, 0)
            .unwrap();
        assert_eq!(file.ino, on_c.ino, "the same file on both replicas");
        let lost = ChunkHash::of(b"only on A");
        let chunks: constellation_fs_core::manifest::SparseChunks =
            [(0u64, lost)].into_iter().collect();
        let manifest = Manifest::from_sparse_chunks(4096, 9, chunks, 8, ChunkHash::of).0;
        let rid = constellation_meta::Rid {
            node: 1,
            incarnation: 1,
            seq: 3,
        };
        // (Plan 43 C1-4: a re-shipped tail is committed, so a deposition keeps
        // it as a member copy and queues nothing; the replay this test is
        // about is the lone branch's, or an abandoned group's: the row is
        // journaled as a lone one's.)
        let _lone = constellation_meta::PendingClass::set(constellation_meta::RowCommit::LONE);
        b.meta
            .apply_adopted_records(
                &[
                    constellation_meta::LogRecord::WriteManifest {
                        ino: file.ino,
                        base_manifest: None,
                        manifest: manifest.encode(),
                        size: 9,
                        time_ns: 1,
                        mtime_ns: 1,
                    },
                    constellation_meta::LogRecord::Completed { rid },
                ],
                Some(rid),
            )
            .unwrap();
        // B is deposed (C's epoch 3): the adopted transaction strands.
        b.meta.set_holder_epoch(0);
        b.meta.strand_below_epoch(3).unwrap();
        let queue = b.meta.pending_replays().unwrap();
        let queued = queue.iter().find(|q| q.rid == rid).expect("queued by rid");
        assert!(matches!(
            queued.op,
            constellation_meta::MutateOp::Records { .. }
        ));

        // C executes the replay as holder.
        c.meta.set_holder_epoch(3);
        constellation_meta::execute_mutate(&c.meta, &queued.op, Some(rid)).unwrap();
        assert_eq!(c.meta.pending_uploads().unwrap(), vec![(lost, file.ino)]);
        rt().block_on(upload_dirty_chunks_report(
            &c.cache,
            &c.meta,
            &c.store,
            CompressionSetting::RAW,
            &UploadRuntime::for_test(true),
            None,
            None,
        ))
        .unwrap();
        let shipped: Vec<constellation_meta::LogRecord> = c
            .meta
            .take_journal_grouped(10_000)
            .unwrap()
            .into_iter()
            .flat_map(|(_, batch)| batch)
            .map(|(_, rec)| rec)
            .collect();
        assert!(
            !shipped
                .iter()
                .any(|r| matches!(r, constellation_meta::LogRecord::WriteManifest { .. })),
            "C shipped a manifest naming a chunk the bucket lacks: {shipped:?}"
        );
        assert!(c.meta.held_summary().inodes.contains_key(&file.ino));
    }

    /// A held manifest of a file whose chunk went with the predecessor.
    fn held_with_a_lost_chunk() -> (Fixture, Ino, ChunkHash) {
        held_with_a_lost_chunk_in(fixture())
    }

    /// The file's manifest: `chunks` of 4096 bytes, the last one 25 bytes long.
    fn manifest_of(chunks: &[ChunkHash]) -> Vec<u8> {
        let size = 4096 * (chunks.len() as u64 - 1) + 25;
        let chunks: constellation_fs_core::manifest::SparseChunks =
            (0u64..).zip(chunks.iter().copied()).collect();
        constellation_fs_core::Manifest::from_sparse_chunks(4096, size, chunks, 8, ChunkHash::of)
            .0
            .encode()
    }

    fn held_with_a_lost_chunk_in(f: Fixture) -> (Fixture, Ino, ChunkHash) {
        f.meta.set_holder_epoch(2);
        let file = f
            .meta
            .create(constellation_fs_core::types::ROOT_INO, "lost", 0o644, 0, 0)
            .unwrap();
        let lost_hash = ChunkHash::of(GONE);
        f.meta
            .apply_adopted_records(
                &[constellation_meta::LogRecord::WriteManifest {
                    ino: file.ino,
                    base_manifest: None,
                    manifest: manifest_of(&[lost_hash]),
                    size: 25,
                    time_ns: 1,
                    mtime_ns: 1,
                }],
                None,
            )
            .unwrap();
        rt().block_on(upload_dirty_chunks_report(
            &f.cache,
            &f.meta,
            &f.store,
            CompressionSetting::RAW,
            &UploadRuntime::for_test(true),
            None,
            None,
        ))
        .unwrap();
        // (The summary is the last ship plan's; the create ships.)
        assert!(f
            .meta
            .take_journal_grouped(10_000)
            .unwrap()
            .into_iter()
            .flat_map(|(_, b)| b)
            .all(|(_, rec)| !matches!(rec, constellation_meta::LogRecord::WriteManifest { .. })));
        assert!(f.meta.held_summary().inodes.contains_key(&file.ino));
        (f, file.ino, lost_hash)
    }

    const GONE: &[u8] = b"gone with the predecessor";

    fn decide_drop(f: &Fixture, ino: Ino) {
        let (no, none) = (|_| false, |_: &ChunkHash| Vec::new());
        let sessions = constellation_meta::LiveSessions::default();
        let decided = f
            .meta
            .drop_held_knowing(ino, 1, false, None, &no, &none, &sessions, true)
            .unwrap();
        assert!(decided.pending.is_some(), "{decided:?}");
    }

    fn apply_drop(f: &Fixture, ino: Ino) -> constellation_meta::DroppedHeld {
        let (no, none) = (|_| false, |_: &ChunkHash| Vec::new());
        let sessions = constellation_meta::LiveSessions::default();
        let applied = f
            .meta
            .drop_held_apply(ino, 1, &no, &none, &sessions, true)
            .unwrap();
        assert_eq!(applied.dropped, 1, "{applied:?}");
        assert!(f.meta.unrecoverable_chunks().unwrap().is_empty());
        applied
    }

    /// The file is written again, with the same bytes, while the decided drop
    /// waits for the log: the drop takes the old write back, and the new one is
    /// uploaded. So it is after a restart of the node.
    #[test]
    fn a_drop_leaves_a_chunk_written_after_the_decision_alone() {
        for restart in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("meta.db");
            let (mut f, ino, lost) = held_with_a_lost_chunk_in(Fixture {
                meta: Meta::open(&path).unwrap(),
                ..fixture()
            });
            decide_drop(&f, ino);
            f.cache.insert(&lost, GONE, ChunkState::Dirty).unwrap();
            let manifest = manifest_of(&[lost]);
            f.meta
                .set_manifest_dirty(ino, Some(&manifest), &manifest, 25, None, None, &[lost])
                .unwrap();
            if restart {
                drop(std::mem::replace(
                    &mut f.meta,
                    Meta::open_in_memory().unwrap(),
                ));
                f.meta = Meta::open(&path).unwrap();
                f.reopen_cache_simulating_crash();
                restore_pending_dirty(&f.cache, &f.meta).unwrap();
            }
            let applied = apply_drop(&f, ino);
            assert_eq!(applied.pending_removed, 0, "restart {restart}");
            assert_eq!(f.meta.pending_uploads().unwrap(), vec![(lost, ino)]);
            f.cache.prune_to(0).unwrap();
            rt().block_on(upload_dirty_chunks_report(
                &f.cache,
                &f.meta,
                &f.store,
                CompressionSetting::RAW,
                &UploadRuntime::for_test(true),
                None,
                None,
            ))
            .unwrap();
            assert!(rt().block_on(f.store.chunk_durable(&lost)).unwrap());
            assert!(f.meta.pending_uploads().unwrap().is_empty());
        }
    }

    /// The same bytes are written again after the loss was recorded and before
    /// anybody decides a drop: nothing is lost any more, so nothing is dropped,
    /// and both writes get their chunk.
    #[test]
    fn a_drop_leaves_a_chunk_written_again_before_the_decision_alone() {
        let (f, ino, lost) = held_with_a_lost_chunk();
        f.cache.insert(&lost, GONE, ChunkState::Dirty).unwrap();
        f.meta
            .set_manifest_dirty(
                ino,
                Some(&manifest_of(&[lost])),
                &manifest_of(&[lost]),
                25,
                None,
                None,
                &[lost],
            )
            .unwrap();
        let (no, none) = (|_| false, |_: &ChunkHash| Vec::new());
        let sessions = constellation_meta::LiveSessions::default();
        let refused = f
            .meta
            .drop_held_knowing(ino, 1, false, None, &no, &none, &sessions, true);
        let refused = refused.expect_err("the chunk is here").to_string();
        assert!(refused.contains("nothing is held"), "{refused}");
        rt().block_on(upload_dirty_chunks_report(
            &f.cache,
            &f.meta,
            &f.store,
            CompressionSetting::RAW,
            &UploadRuntime::for_test(true),
            None,
            None,
        ))
        .unwrap();
        assert!(rt().block_on(f.store.chunk_durable(&lost)).unwrap());
        assert!(f.meta.pending_uploads().unwrap().is_empty());
    }

    /// An upload pass finds the chunk missing, the same bytes are written again,
    /// and then the pass records what it found: the new write is not lost.
    #[test]
    fn a_pass_that_looked_before_the_write_records_no_loss() {
        let (f, ino, lost) = held_with_a_lost_chunk();
        f.failing.hold(&lost);
        std::thread::scope(|threads| {
            let pass = threads.spawn(|| {
                rt().block_on(upload_dirty_chunks_report(
                    &f.cache,
                    &f.meta,
                    &f.store,
                    CompressionSetting::RAW,
                    &UploadRuntime::for_test(true),
                    None,
                    None,
                ))
                .unwrap()
            });
            let started = std::time::Instant::now();
            while f.failing.parked() == 0 {
                assert!(started.elapsed().as_secs() < 20, "the pass asks S3");
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            f.cache.insert(&lost, GONE, ChunkState::Dirty).unwrap();
            f.meta
                .set_manifest_dirty(
                    ino,
                    Some(&manifest_of(&[lost])),
                    &manifest_of(&[lost]),
                    25,
                    None,
                    None,
                    &[lost],
                )
                .unwrap();
            f.failing.release(&lost);
            pass.join().unwrap();
        });
        assert!(f.meta.unrecoverable_chunks().unwrap().is_empty());
        let (no, none) = (|_| false, |_: &ChunkHash| Vec::new());
        let sessions = constellation_meta::LiveSessions::default();
        let refused = f
            .meta
            .drop_held_knowing(ino, 1, false, None, &no, &none, &sessions, true);
        assert!(refused.is_err(), "{refused:?}");
        assert_eq!(f.meta.pending_uploads().unwrap(), vec![(lost, ino)]);
    }

    /// Write the lost file again as `chunks` (the chunk list goes to the cache if
    /// it is long), over the version whose drop is decided. Only `lost` may still
    /// wait for its upload.
    fn write_again(f: &Fixture, ino: Ino, lost: ChunkHash, chunks: &[ChunkHash]) {
        let size = 4096 * (chunks.len() as u64 - 1) + 25;
        let numbered = (0u64..).zip(chunks.iter().copied()).collect();
        let (manifest, list) = constellation_fs_core::Manifest::from_sparse_chunks(
            4096,
            size,
            numbered,
            8,
            ChunkHash::of,
        );
        let mut enrolled: Vec<_> = chunks.iter().copied().filter(|h| *h != lost).collect();
        if let Some(list) = list {
            let blob = ChunkHash::of(&list);
            f.cache.insert(&blob, &list, ChunkState::Dirty).unwrap();
            enrolled.push(blob);
        }
        let (before, manifest) = (manifest_of(&[lost]), manifest.encode());
        f.meta
            .set_manifest_dirty(ino, Some(&before), &manifest, size, None, None, &enrolled)
            .unwrap();
        for hash in enrolled {
            f.meta.ack_upload(&hash, ino).unwrap();
        }
    }

    /// A drop removes the upload row of the lost chunk only if no write since the
    /// decision needs it. A forwarded write has no journal row here, only its
    /// claim, and a write of another part of the file keeps the chunk without a new
    /// claim. A long chunk list counts as naming the chunk only if it does, or
    /// cannot be read. Another file with the same bytes has a row of its own.
    #[test]
    fn a_drop_leaves_the_row_that_a_later_write_needs() {
        type Write = fn(&Fixture, Ino, ChunkHash) -> Vec<Ino>;
        let forwarded: Write = |f, ino, lost| {
            f.meta.add_pending_upload(&lost, ino).unwrap();
            vec![ino]
        };
        let from_another_node: Write = |f, ino, lost| {
            f.meta.enroll_remote_chunks(ino, &[lost], 7).unwrap();
            vec![ino]
        };
        let another_part: Write = |f, ino, lost| {
            write_again(f, ino, lost, &[lost, ChunkHash::of(b"another part")]);
            vec![ino]
        };
        fn many() -> Vec<ChunkHash> {
            (0..12u8).map(|n| ChunkHash::of(&[n])).collect()
        }
        let long_list: Write = |f, ino, lost| {
            gate(f);
            write_again(f, ino, lost, &[&[lost][..], &many()].concat());
            vec![ino]
        };
        let long_list_without_it: Write = |f, ino, lost| {
            gate(f);
            write_again(f, ino, lost, &many());
            Vec::new()
        };
        let unknown_list: Write = |f, ino, lost| {
            write_again(f, ino, lost, &many());
            vec![ino]
        };
        let another_file: Write = |f, _, lost| {
            let root = constellation_fs_core::types::ROOT_INO;
            let ino = f.meta.create(root, "same bytes", 0o644, 0, 0).unwrap().ino;
            f.meta
                .set_manifest_dirty(ino, None, &manifest_of(&[lost]), 25, None, None, &[lost])
                .unwrap();
            vec![ino]
        };
        for (what, write) in [
            ("nothing", (|_, _, _| Vec::new()) as Write),
            ("forwarded", forwarded),
            ("from another node", from_another_node),
            ("another part", another_part),
            ("a long list", long_list),
            ("a long list without it", long_list_without_it),
            ("a list that is not here", unknown_list),
            ("another file", another_file),
        ] {
            let (f, ino, lost) = held_with_a_lost_chunk();
            decide_drop(&f, ino);
            let needed_by = write(&f, ino, lost);
            apply_drop(&f, ino);
            let mut rows = f.meta.pending_uploads().unwrap();
            rows.retain(|(hash, _)| *hash == lost);
            let needed: Vec<_> = needed_by.into_iter().map(|ino| (lost, ino)).collect();
            assert_eq!(rows, needed, "{what}");
            let awaits = f.meta.remote_chunk(&lost, ino).unwrap().is_some();
            assert_eq!(awaits, what == "from another node", "{what}");
        }
    }

    fn gate(f: &Fixture) {
        let (cache, store) = (f.cache.clone(), f.store.clone());
        crate::ship_gate::install(&f.meta, cache, store, None, Box::new(|| {}));
    }

    /// The other way out: the predecessor never comes back, and the
    /// operator drops the held manifest (`repair drop-held`): it becomes a
    /// refused replay (a conflict copy with the lost chunk as a hole).
    #[test]
    fn an_adopted_manifest_with_a_lost_chunk_can_be_dropped() {
        let (f, ino, _) = held_with_a_lost_chunk();
        let dropped = f.meta.drop_held(ino, 1).unwrap();
        assert_eq!(dropped.dropped, 1, "{dropped:?}");
        assert!(f.meta.pending_uploads().unwrap().is_empty());
        let queue = f.meta.pending_replays().unwrap();
        assert_eq!(queue.len(), 1);
        assert!(queue[0].refused.is_some(), "a conflict copy is queued");
        assert!(f
            .meta
            .take_journal_grouped(10_000)
            .unwrap()
            .into_iter()
            .flat_map(|(_, b)| b)
            .all(|(_, rec)| !matches!(rec, constellation_meta::LogRecord::WriteManifest { .. })));
    }

    /// A file of two chunks written by node `writer`, whose first is lost.
    fn dropped_soon(f: &Fixture, writer: u64) -> (Ino, constellation_meta::Rid) {
        f.meta.set_holder_epoch(2);
        let root = constellation_fs_core::types::ROOT_INO;
        let ino = f.meta.create(root, "notes", 0o644, 0, 0).unwrap().ino;
        f.meta.take_journal_grouped(10_000).unwrap();
        let there = b"still here";
        f.cache
            .insert(&ChunkHash::of(there), there, ChunkState::Dirty)
            .unwrap();
        let chunks = [ChunkHash::of(GONE), ChunkHash::of(there)];
        let rid = constellation_meta::Rid {
            node: writer,
            incarnation: 1,
            seq: 7,
        };
        let write = constellation_meta::LogRecord::WriteManifest {
            ino,
            base_manifest: None,
            manifest: manifest_of(&chunks),
            size: 4121,
            time_ns: 1,
            mtime_ns: 1,
        };
        let done = constellation_meta::LogRecord::Completed { rid };
        f.meta
            .apply_adopted_records(&[write, done], Some(rid))
            .unwrap();
        rt().block_on(upload_dirty_chunks_report(
            &f.cache,
            &f.meta,
            &f.store,
            CompressionSetting::RAW,
            &UploadRuntime::for_test(true),
            None,
            None,
        ))
        .unwrap();
        (ino, rid)
    }

    /// What the drop of `ino` on node `me` would do, connected to `connected`.
    fn look(
        f: &Fixture,
        me: u64,
        connected: &[u64],
        gone: &[u64],
        ino: Ino,
    ) -> anyhow::Result<constellation_control::proto::types::DropHeldPreview> {
        let look = crate::held::DropLook {
            meta: &f.meta,
            cache: &f.cache,
            store: &f.store,
            objects: f.store.inner().as_ref(),
            node_id: me,
            around: crate::held::Around {
                power_cut: f.meta.power_cut(),
                epoch_without_s3: false,
                own_s3_outage: false,
                last_ship_error: None,
                backups: Some(Vec::new()),
            },
            peers: connected
                .iter()
                .map(|&node| crate::held::PeerSeen {
                    node,
                    connected: true,
                    last_seen_unix: None,
                })
                .collect(),
        };
        let (shown, _) = rt().block_on(look.preview(ino, false, 77, gone))?;
        Ok(shown)
    }

    /// The preview changes nothing, and names the copy and the bytes that the
    /// drop at the same time then makes.
    #[test]
    fn a_drops_preview_names_the_copy_and_its_zeros() {
        let f = fixture();
        let (ino, rid) = dropped_soon(&f, 1);
        let before = f.meta.unrecoverable_chunks().unwrap();

        let preview = look(&f, 1, &[], &[], ino).unwrap();

        assert_eq!(f.meta.unrecoverable_chunks().unwrap(), before);
        assert!(f.meta.pending_replays().unwrap().is_empty());
        assert_eq!(preview.refused, None);
        assert_eq!(preview.file, "/notes");
        assert_eq!(preview.changes.len(), 1);
        let taken = &preview.changes[0];
        let request = format!("{}.{}.{}", rid.node, rid.incarnation, rid.seq);
        assert_eq!(taken.rid.as_deref(), Some(request.as_str()));
        assert!(taken.changes[0].starts_with("write /notes"), "{taken:?}");
        assert_eq!(
            taken.end,
            constellation_control::proto::types::DropHeldEnd::GivenUp
        );
        assert_eq!(preview.copies.len(), 1);
        let name = constellation_meta::reintegrate::conflict_dentry_name("notes", 1, 77, rid.seq);
        assert_eq!(
            preview.copies[0].path,
            format!("/.constellation-conflict/{name}.incomplete")
        );
        let zeros = &preview.copies[0].zeros;
        assert_eq!(zeros.len(), 1);
        assert_eq!((zeros[0].offset, zeros[0].len), (0, 4096));

        f.meta.drop_held(ino, preview.at_unix).unwrap();
        let queue = f.meta.pending_replays().unwrap();
        assert_eq!(queue[0].rid, rid);
        assert_eq!(queue[0].refused.as_ref().unwrap().ts_unix, 77);
    }

    /// The node that wrote the content is registered: it may still have it, also
    /// when it cannot be reached. Then the operator must name it as gone. One
    /// that is running stays an obstacle all the same. One that has left, and
    /// this node itself, are none.
    #[test]
    fn a_drop_waits_for_a_registered_writer() {
        let f = fixture();
        let bucket = f.store.inner().clone();
        let writer = rt()
            .block_on(constellation_store_s3::claim_node_id(bucket.clone()))
            .unwrap();
        let (ino, _) = dropped_soon(&f, writer);
        let me = writer + 1;
        let before = f.meta.unrecoverable_chunks().unwrap();
        let refused = |connected: &[u64], gone: &[u64]| {
            let preview = look(&f, me, connected, gone, ino).unwrap();
            assert_eq!(preview.writers.len(), 1);
            assert_eq!(preview.writers[0].node, writer);
            assert!(preview.writers[0].last_seen_unix.is_some() || !preview.writers[0].registered);
            preview.refused
        };

        let silent = refused(&[], &[]).expect("nobody knows whether it runs");
        assert!(silent.contains(&format!("node {writer} ")), "{silent}");
        assert!(silent.contains("change nothing"), "{silent}");
        assert!(refused(&[], &[writer + 7]).is_some(), "another one is gone");
        assert_eq!(refused(&[], &[writer]), None);
        assert!(refused(&[writer], &[writer]).is_some_and(|why| why.contains("is running")));
        assert_eq!(
            look(&f, writer, &[], &[], ino).unwrap().refused,
            None,
            "its own write"
        );
        assert_eq!(f.meta.unrecoverable_chunks().unwrap(), before);
        assert!(f.meta.pending_replays().unwrap().is_empty());

        rt().block_on(constellation_store_s3::leave_node(bucket, writer))
            .unwrap();
        assert_eq!(refused(&[], &[]), None);
    }

    /// The lost chunk is in S3 or in the cache again: the write needs no drop.
    /// S3 is silent: whether it is there is not known.
    #[test]
    fn a_drop_looks_for_the_lost_chunks_first() {
        let f = fixture();
        let (ino, _) = dropped_soon(&f, 1);
        f.failing.fail_heads.store(true, Ordering::SeqCst);
        assert!(look(&f, 1, &[], &[], ino).is_err());
        f.failing.fail_heads.store(false, Ordering::SeqCst);
        assert_eq!(look(&f, 1, &[], &[], ino).unwrap().refused, None);
        f.cache
            .insert(&ChunkHash::of(GONE), GONE, ChunkState::Dirty)
            .unwrap();
        let refused = look(&f, 1, &[], &[], ino).unwrap().refused;
        assert!(refused.is_some_and(|why| why.contains("there after all")));
    }

    /// A big file (its chunk list is an object of its own) lost one chunk with
    /// the predecessor; the list and every other chunk are there. The copy is
    /// zeros where the lost chunk was, and nowhere else.
    /// Fails before: the copy kept only the length, so all of it read as zeros.
    #[test]
    fn a_big_files_copy_keeps_the_chunks_that_exist() {
        dropped_big_file(false);
    }

    /// The lost chunk turned up between the drop and the copy: it is no zeros.
    #[test]
    fn a_dropped_writes_copy_keeps_a_chunk_that_turned_up() {
        dropped_big_file(true);
    }

    /// A writer's own dropped write (a file it published in one step), queued as
    /// the log's refusal leaves it. Its chunk is in the cache, and the copy is
    /// the whole file; or the cache is lost too, and it is zeros there.
    #[test]
    fn a_writers_own_copy_has_what_its_cache_has() {
        for in_cache in [true, false] {
            let f = fixture();
            let root = constellation_fs_core::types::ROOT_INO;
            let chunk = ChunkHash::of(GONE);
            if in_cache {
                f.cache.insert(&chunk, GONE, ChunkState::Dirty).unwrap();
            }
            f.meta.add_pending_upload(&chunk, 77).unwrap();
            let manifest = manifest_of(&[chunk]);
            let op = constellation_meta::MutateOp::Publish {
                ino: 77,
                parent: root,
                name: "notes".into(),
                mode: 0o644,
                uid: 0,
                gid: 0,
                mtime_ns: 0,
                manifest: manifest.clone(),
                size: 4096,
                xattrs: Vec::new(),
                noreplace: false,
            };
            let rid = constellation_meta::Rid {
                node: 1,
                incarnation: 1,
                seq: 7,
            };
            assert!(f
                .meta
                .install_shadow(
                    rid,
                    1,
                    &op,
                    &[constellation_meta::LogRecord::Completed { rid }],
                )
                .unwrap()
                .installed());
            let dropped = constellation_meta::LogRecord::Refused {
                rid,
                code: constellation_meta::DROPPED_CODE,
            };
            f.meta
                .apply_segment_rows(1, 1, 1, &[1], &[(0, 0)], &[dropped], &Default::default())
                .unwrap();
            let queued = f.meta.pending_replays().unwrap();
            assert_eq!(queued.len(), 1);
            let refusal = constellation_meta::Refusal {
                reason: "refused".into(),
                ts_unix: 7,
            };
            f.meta
                .mark_replay_refused(queued[0].queue_seq, refusal, true)
                .unwrap();

            let settled = rt()
                .block_on(crate::recovery::settle_dropped(
                    &f.meta,
                    &f.cache,
                    &f.store,
                    queued[0].queue_seq,
                    queued[0].op.clone(),
                ))
                .unwrap();

            let constellation_meta::MutateOp::Publish { manifest: copy, .. } = &settled else {
                panic!("another op: {settled:?}");
            };
            assert_eq!(*copy == manifest, in_cache);
            let incomplete = f.meta.replay_is_incomplete(queued[0].queue_seq).unwrap();
            assert_eq!(incomplete, !in_cache);
            assert_eq!(f.meta.pending_upload_claims(&chunk, 77).unwrap(), 1);
        }
    }

    fn dropped_big_file(found_again: bool) {
        let f = fixture();
        gate(&f);
        f.meta.set_holder_epoch(2);
        let root = constellation_fs_core::types::ROOT_INO;
        let ino = f.meta.create(root, "big", 0o644, 0, 0).unwrap().ino;
        let lost = ChunkHash::of(GONE);
        let mut chunks = vec![lost];
        for n in 0..12u8 {
            let data = vec![n + 1; 4096];
            let hash = ChunkHash::of(&data);
            f.cache.insert(&hash, &data, ChunkState::Dirty).unwrap();
            chunks.push(hash);
        }
        let numbered: constellation_fs_core::manifest::SparseChunks =
            (0u64..).zip(chunks.iter().copied()).collect();
        let size = 4096 * chunks.len() as u64;
        let (manifest, list) = constellation_fs_core::Manifest::from_sparse_chunks(
            4096,
            size,
            numbered.clone(),
            8,
            ChunkHash::of,
        );
        let list = list.expect("a long list is an object of its own");
        f.cache
            .insert(&ChunkHash::of(&list), &list, ChunkState::Dirty)
            .unwrap();
        f.meta
            .apply_adopted_records(
                &[constellation_meta::LogRecord::WriteManifest {
                    ino,
                    base_manifest: None,
                    manifest: manifest.encode(),
                    size,
                    time_ns: 1,
                    mtime_ns: 1,
                }],
                None,
            )
            .unwrap();
        // One pass reads the list, the next one looks for its chunks.
        for _ in 0..2 {
            rt().block_on(upload_dirty_chunks_report(
                &f.cache,
                &f.meta,
                &f.store,
                CompressionSetting::RAW,
                &UploadRuntime::for_test(true),
                None,
                None,
            ))
            .unwrap();
        }
        assert_eq!(f.meta.unrecoverable_chunks().unwrap(), vec![(lost, ino)]);
        f.meta.take_journal_grouped(10_000).unwrap();

        f.meta.drop_held(ino, 1).unwrap();

        let queue = f.meta.pending_replays().unwrap();
        let copy = queue
            .iter()
            .find(|q| q.refused.is_some())
            .expect("a conflict copy is queued");
        if found_again {
            f.cache.insert(&lost, GONE, ChunkState::Dirty).unwrap();
        }
        let settled = rt()
            .block_on(crate::recovery::settle_dropped(
                &f.meta,
                &f.cache,
                &f.store,
                copy.queue_seq,
                copy.op.clone(),
            ))
            .unwrap();
        let constellation_meta::MutateOp::SetManifest { manifest, .. } = &settled else {
            panic!("not a content copy: {settled:?}");
        };
        assert!(f.meta.replay_given_up(copy.queue_seq).unwrap().is_none());
        // (As after a crash before the copy was made.)
        let again = rt()
            .block_on(crate::recovery::settle_dropped(
                &f.meta,
                &f.cache,
                &f.store,
                copy.queue_seq,
                settled.clone(),
            ))
            .unwrap();
        assert_eq!(again, settled);
        let queued = f.meta.pending_replays().unwrap();
        assert!(
            queued.iter().any(|q| q.op == settled),
            "a later attempt makes the same copy"
        );
        let copy = constellation_fs_core::Manifest::decode(manifest).unwrap();
        assert_eq!(copy.file_len, size);
        let kept = match copy.chunks {
            constellation_fs_core::ChunkInfo::Inline(chunks) => chunks,
            constellation_fs_core::ChunkInfo::Spilled(blob) => {
                let bytes = f.cache.get_verified(&blob).unwrap().expect("its list");
                constellation_fs_core::manifest::decode_chunk_list(&bytes).unwrap()
            }
        };
        let mut wanted = numbered;
        if !found_again {
            wanted.remove(&0);
        }
        assert_eq!(kept, wanted);
    }

    #[test]
    fn upload_pool_honours_its_bound() {
        let f = fixture();
        f.failing.set_delay_puts(true);
        for i in 0..12u8 {
            let file = f
                .meta
                .create(
                    constellation_fs_core::types::ROOT_INO,
                    &format!("f-{i}"),
                    0o644,
                    0,
                    0,
                )
                .unwrap();
            let data = vec![i; 4096];
            let hash = ChunkHash::of(&data);
            f.cache.insert(&hash, &data, ChunkState::Dirty).unwrap();
            f.meta
                .set_manifest_dirty(file.ino, None, b"M", data.len() as u64, None, None, &[hash])
                .unwrap();
        }
        let upload = UploadRuntime::for_test_fixed(true, 3);
        rt().block_on(upload_dirty_chunks(
            &f.cache,
            &f.meta,
            &f.store,
            CompressionSetting::RAW,
            &upload,
            None,
            None,
        ))
        .unwrap();
        assert!(f.failing.max_in_flight.load(Ordering::SeqCst) <= 3);
        assert!(
            f.failing.max_in_flight.load(Ordering::SeqCst) >= 2,
            "the test must observe actual parallelism"
        );
    }

    fn queue(f: &Fixture, name: &str, data: &[u8]) -> ChunkHash {
        let file = f
            .meta
            .create(constellation_fs_core::types::ROOT_INO, name, 0o644, 0, 0)
            .unwrap();
        let hash = ChunkHash::of(data);
        f.cache.insert(&hash, data, ChunkState::Dirty).unwrap();
        f.meta
            .set_manifest_dirty(file.ino, None, b"M", data.len() as u64, None, None, &[hash])
            .unwrap();
        hash
    }

    /// A hinted hash confirms with a HEAD and skips the PUT entirely; an
    /// unhinted one keeps the adaptive fallback, because no hint source can
    /// prove absence any more (plan 26 step 8 deleted the LIST seed that
    /// could). Neither decision costs a LIST.
    #[test]
    fn hinted_hash_probes_and_unhinted_hash_keeps_the_adaptive_fallback() {
        let f = fixture();
        let known_data = b"already in S3";
        let known = ChunkHash::of(known_data);
        rt().block_on(f.store.put_chunk_mode(
            &known,
            known_data,
            CompressionSetting::RAW,
            constellation_store_s3::ChunkPutMode::Create,
        ))
        .unwrap();
        f.failing.puts.store(0, Ordering::SeqCst);
        f.failing.heads.store(0, Ordering::SeqCst);

        queue(&f, "known", known_data);
        queue(&f, "new", b"not in S3");
        let existence = crate::existence::Existence::new(1024, true, None);
        existence.insert(&known);
        let mut upload = UploadRuntime::new(true, None, existence);
        upload.probe_min_bytes = 0;
        rt().block_on(upload_dirty_chunks(
            &f.cache,
            &f.meta,
            &f.store,
            CompressionSetting::RAW,
            &upload,
            None,
            None,
        ))
        .unwrap();

        assert_eq!(
            f.failing.heads.load(Ordering::SeqCst),
            2,
            "the hint confirms with a HEAD; the unhinted chunk probes too"
        );
        assert_eq!(
            f.failing.puts.load(Ordering::SeqCst),
            1,
            "only the chunk that is genuinely absent is uploaded"
        );
        assert_eq!(upload.existence.report().bloom_hits, 1);
        assert!(f.meta.pending_uploads().unwrap().is_empty());
    }

    #[test]
    fn bloom_false_positive_still_calls_store_before_ack() {
        let f = fixture();
        let data = b"forced false positive";
        let hash = queue(&f, "false-positive", data);
        let existence = crate::existence::Existence::new(1024, true, None);
        existence.insert(&hash);
        let mut upload = UploadRuntime::new(true, None, existence);
        upload.probe_min_bytes = 0;

        rt().block_on(upload_dirty_chunks(
            &f.cache,
            &f.meta,
            &f.store,
            CompressionSetting::RAW,
            &upload,
            None,
            None,
        ))
        .unwrap();
        assert_eq!(f.failing.heads.load(Ordering::SeqCst), 1);
        assert_eq!(f.failing.puts.load(Ordering::SeqCst), 1);
        assert!(f.meta.pending_uploads().unwrap().is_empty());
    }

    #[test]
    fn peer_hit_selects_probe_but_peer_miss_retains_adaptive_head() {
        let f = fixture();
        let hinted = ChunkHash::of(b"hinted");
        let bloom = constellation_net::Bloom::from_hashes(&[hinted.0]);
        let coop = crate::coop::Coop::new_for_upload_test(f.cache.clone(), f.store.clone());
        coop.apply_digest(constellation_net::DigestSnapshot {
            node_id: 2,
            generation: 1,
            bits: bloom.bits,
            nbits: bloom.nbits,
            k: bloom.k,
            n: bloom.n,
            bucket: 0,
            buckets: 1,
        });
        let existence = crate::existence::Existence::new(1024, true, None);
        let mut upload = UploadRuntime::new(true, Some(coop), existence);
        upload.probe_min_bytes = 0;
        assert_eq!(
            upload.put_mode(&hinted, 1 << 20),
            constellation_store_s3::ChunkPutMode::Probe
        );
        assert_eq!(upload.existence.report().peer_hints, 1);
        assert_eq!(
            upload.put_mode(&ChunkHash::of(b"peer miss"), 1 << 20),
            constellation_store_s3::ChunkPutMode::Probe,
            "an unhinted hash must keep the adaptive probe"
        );
    }

    #[test]
    fn condemned_hash_overwrites_even_when_existence_bloom_claims_present() {
        let f = fixture_with(true);
        let data = b"condemned existence hit";
        let hash = queue(&f, "condemned", data);
        rt().block_on(constellation_store_s3::publish_condemned(
            f.store.inner(),
            vec![hash.to_hex()],
            1,
            60_000,
        ))
        .unwrap();
        f.failing.puts.store(0, Ordering::SeqCst);
        f.failing.heads.store(0, Ordering::SeqCst);
        let existence = crate::existence::Existence::new(1024, true, None);
        existence.insert(&hash);
        let mut upload = UploadRuntime::new(true, None, existence);
        upload.probe_min_bytes = 0;

        rt().block_on(upload_dirty_chunks(
            &f.cache,
            &f.meta,
            &f.store,
            CompressionSetting::RAW,
            &upload,
            None,
            None,
        ))
        .unwrap();
        // The hinted HEAD comes first now (`CondemnedView`: the pointer is
        // read only once the object is there); the chunk is not in S3,
        // so the probe's miss uploads it.
        assert_eq!(f.failing.heads.load(Ordering::SeqCst), 1);
        assert_eq!(f.failing.puts.load(Ordering::SeqCst), 1);
        assert!(f.meta.pending_uploads().unwrap().is_empty());

        // In S3 and condemned: the HEAD finds it, the pointer (read after
        // it) lists it, and the bytes go up again.
        let file = f
            .meta
            .create(constellation_fs_core::types::ROOT_INO, "again", 0o644, 0, 0)
            .unwrap();
        f.cache.insert(&hash, data, ChunkState::Dirty).unwrap();
        f.meta
            .set_manifest_dirty(file.ino, None, b"M", data.len() as u64, None, None, &[hash])
            .unwrap();
        f.failing.puts.store(0, Ordering::SeqCst);
        f.failing.heads.store(0, Ordering::SeqCst);
        rt().block_on(upload_dirty_chunks(
            &f.cache,
            &f.meta,
            &f.store,
            CompressionSetting::RAW,
            &upload,
            None,
            None,
        ))
        .unwrap();
        assert_eq!(f.failing.heads.load(Ordering::SeqCst), 1);
        assert_eq!(
            f.failing.puts.load(Ordering::SeqCst),
            1,
            "a condemned hit is re-uploaded"
        );
        assert!(f.meta.pending_uploads().unwrap().is_empty());
    }

    /// The pending rows of a forward whose manifest names no chunk here (its
    /// list is not in the cache) cannot be read: the caller gets the error.
    /// Fails before: the forward said "all uploaded".
    #[test]
    fn a_forward_does_not_call_chunks_uploaded_on_an_unreadable_row() {
        let f = fixture();
        let pending = queue(&f, "p", b"pending here");
        let root = constellation_fs_core::types::ROOT_INO;
        let op = constellation_meta::MutateOp::SetManifest {
            ino: f.meta.lookup(root, "p").unwrap().unwrap().ino,
            base_manifest: None,
            manifest: b"M".to_vec(),
            size: 12,
            mtime_ns: None,
            ctime_ns: None,
        };
        let arm =
            || constellation_meta::fail_reads_on_this_thread_for_tests("pending_uploads", 0, 1);
        arm();
        assert!(try_forwarded_pending_chunks(&f.meta, &f.cache, &op).is_err());
        assert_eq!(
            try_forwarded_pending_chunks(&f.meta, &f.cache, &op).unwrap(),
            vec![pending]
        );
    }

    /// On a metered network the background pass keeps the chunks here, but not one
    /// that the end of a delegation waits for.
    #[test]
    fn a_held_pass_uploads_what_an_end_waits_for() {
        use constellation_meta::{LogRecord, Position, SubtreeKind};
        let f = fixture();
        f.meta.set_holder_epoch(1);
        let root = constellation_fs_core::types::ROOT_INO;
        let dir = f.meta.mkdir(root, "d", 0o755, 0, 0).unwrap().ino;
        let file = f.meta.create(dir, "f", 0o644, 0, 0).unwrap().ino;
        let (node, gen) = (1, (1 << 32) | 1);
        let grant = LogRecord::delegate_one(node, gen, dir, SubtreeKind::Placed);
        f.meta.apply_records_journaled(&[grant]).unwrap();
        let data = b"the stream's last change";
        let hash = ChunkHash::of(data);
        f.cache.insert(&hash, data, ChunkState::Dirty).unwrap();
        f.meta.add_pending_upload(&hash, file).unwrap();
        let manifest = constellation_fs_core::Manifest {
            layout: replicix_chunkfmt::ChunkLayout::new(4096),
            file_len: data.len() as u64,
            chunks: constellation_fs_core::ChunkInfo::Inline([(0, hash)].into()),
        };
        let row = LogRecord::WriteManifest {
            ino: file,
            base_manifest: None,
            manifest: manifest.encode(),
            size: manifest.file_len,
            time_ns: 5,
            mtime_ns: 5,
        };
        let applied = f
            .meta
            .apply_delegate_tx(&[row], None, gen, 1, Position::ZERO);
        assert!(applied.unwrap());
        let ours = queue(&f, "ours", b"nobody waits for this");
        let upload = UploadRuntime::for_test(true);
        upload.hold.set(true);
        let pass = || {
            f.meta.take_journal_grouped(usize::MAX).unwrap();
            let raw = CompressionSetting::RAW;
            rt().block_on(upload_dirty_chunks_background(
                &f.cache, &f.meta, &f.store, raw, &upload,
            ))
            .unwrap();
            let left = f.meta.pending_uploads().unwrap();
            [hash, ours].map(|hash| left.iter().any(|(h, _)| *h == hash))
        };
        assert_eq!(pass(), [true, true], "the stream lives");
        let through = 1;
        let end = LogRecord::DelegateNodeEnded { node, gen, through };
        f.meta.apply_records_journaled(&[end]).unwrap();
        assert_eq!(pass(), [false, true]);
    }

    /// The holder of a stream does the same once it gave the directory back, as the
    /// root cannot end the stream before it has the rows: a part of the stream, or
    /// the whole.
    #[test]
    fn a_held_pass_uploads_what_an_own_release_needs() {
        use constellation_meta::{LogRecord, Position, SubtreeKind};
        for whole in [false, true] {
            let f = fixture();
            let root = constellation_fs_core::types::ROOT_INO;
            let (dir, file) = ((9 << 40) | 1, (9 << 40) | 2);
            let (kept, later) = ((9 << 40) | 3, (9 << 40) | 4);
            let (node, gen) = (1, (1 << 32) | 1);
            let grant = |dir| LogRecord::delegate_one(node, gen, dir, SubtreeKind::Placed);
            // (Not this node's own rows: a stream's writes wait for those.)
            let (mode, uid, gid, time_ns) = (0o755, 0, 0, 1);
            let mkdir = |ino, name: &str| LogRecord::Mkdir {
                parent: root,
                name: name.into(),
                ino,
                mode,
                uid,
                gid,
                time_ns,
            };
            let create = |parent, ino| LogRecord::Create {
                parent,
                name: "f".into(),
                ino,
                mode,
                uid,
                gid,
                time_ns,
            };
            let log = [
                mkdir(dir, "d"),
                mkdir(kept, "k"),
                create(dir, file),
                create(kept, later),
                grant(dir),
                grant(kept),
            ];
            f.meta
                .apply_segment(1, 1, &log, &Default::default())
                .unwrap();
            let write = |file, data: &[u8]| {
                let hash = ChunkHash::of(data);
                f.cache.insert(&hash, data, ChunkState::Dirty).unwrap();
                f.meta.add_pending_upload(&hash, file).unwrap();
                let manifest = constellation_fs_core::Manifest {
                    layout: replicix_chunkfmt::ChunkLayout::new(4096),
                    file_len: data.len() as u64,
                    chunks: constellation_fs_core::ChunkInfo::Inline([(0, hash)].into()),
                };
                let write = constellation_meta::MutateOp::SetManifest {
                    ino: file,
                    base_manifest: None,
                    manifest: manifest.encode(),
                    size: manifest.file_len,
                    mtime_ns: None,
                    ctime_ns: None,
                };
                let tag = constellation_meta::locks::LockTag::NONE;
                let now = crate::locks::now();
                let (_, at) = f
                    .meta
                    .delegate_execute(&write, None, gen, Position::ZERO, &tag, now)
                    .unwrap();
                (hash, at)
            };
            let (hash, at) = write(file, b"the last change there");
            let upload = UploadRuntime::for_test(true);
            upload.hold.set(true);
            let pass = || {
                let raw = CompressionSetting::RAW;
                rt().block_on(upload_dirty_chunks_background(
                    &f.cache, &f.meta, &f.store, raw, &upload,
                ))
                .unwrap();
                let left = f.meta.pending_uploads().unwrap();
                left.into_iter().map(|(h, _)| h).collect::<Vec<_>>()
            };
            assert_eq!(pass(), [hash], "the stream lives");
            let release = if whole {
                let through = at;
                LogRecord::StreamReleased { node, gen, through }
            } else {
                LogRecord::SubtreeReleased { node, gen, dir, at }
            };
            f.meta
                .delegate_release(&[release], gen, Position::ZERO)
                .unwrap();
            let nobody_waits = if whole {
                queue(&f, "ours", b"not of the stream")
            } else {
                // The stream goes on in the other directory.
                write(later, b"after the release").0
            };
            assert_eq!(pass(), [nobody_waits], "whole: {whole}");
        }
    }

    /// Whether a chunk missing here is on its way from a forwarder cannot be
    /// read: it is awaited, not recorded as lost, and the others go up.
    #[test]
    fn a_chunk_is_not_lost_because_its_remote_row_cannot_be_read() {
        let f = fixture();
        let root = constellation_fs_core::types::ROOT_INO;
        let file = f.meta.create(root, "fwd", 0o644, 0, 0).unwrap();
        let hash = ChunkHash::of(b"uploading on the forwarder");
        f.meta.enroll_remote_chunks(file.ino, &[hash], 2).unwrap();
        let ours = queue(&f, "ours", b"in this node's cache");
        constellation_meta::fail_reads_on_this_thread_for_tests("remote_chunk", 0, 1);
        let drained = rt().block_on(upload_dirty_chunks_report(
            &f.cache,
            &f.meta,
            &f.store,
            CompressionSetting::RAW,
            &UploadRuntime::for_test(true),
            None,
            None,
        ));
        assert_eq!(
            constellation_meta::armed_read_faults_for_tests("remote_chunk"),
            0
        );
        assert_eq!(drained.unwrap().awaiting, 1);
        assert!(f.meta.unrecoverable_chunks().unwrap().is_empty());
        let left = f.meta.pending_uploads().unwrap();
        assert!(left.iter().any(|(h, _)| *h == hash));
        assert!(
            left.iter().all(|(h, _)| *h != ours),
            "one row stops the pass"
        );
    }

    /// Whether a row still waits for a chunk missing here cannot be read: it is
    /// neither settled nor lost, and the others go up.
    #[test]
    fn a_chunk_is_not_settled_because_its_rows_cannot_be_read() {
        let f = fixture();
        let hash = queue(&f, "missing", b"not in the cache, not in S3");
        f.cache.remove(&hash).unwrap();
        let ours = queue(&f, "ours", b"in this node's cache");
        let heads = f.failing.heads.load(Ordering::SeqCst);
        constellation_meta::fail_reads_on_this_thread_for_tests("pending_inos_for_hash", 0, 1);
        let drained = rt().block_on(upload_dirty_chunks_report(
            &f.cache,
            &f.meta,
            &f.store,
            CompressionSetting::RAW,
            &UploadRuntime::for_test(true),
            None,
            None,
        ));
        assert_eq!(
            constellation_meta::armed_read_faults_for_tests("pending_inos_for_hash"),
            0
        );
        assert_eq!(drained.unwrap().awaiting, 1);
        assert_eq!(f.failing.heads.load(Ordering::SeqCst), heads);
        assert!(f.meta.unrecoverable_chunks().unwrap().is_empty());
        let left = f.meta.pending_uploads().unwrap();
        assert_eq!(left.iter().map(|(h, _)| *h).collect::<Vec<_>>(), [hash]);
        assert_ne!(hash, ours);
    }

    /// The sequencer's side of a non-owner's `back` close: a chunk the
    /// forward named as pending is in neither its cache nor S3. The pass
    /// awaits it — not "missing" (no poison, no held records), not an
    /// error even for a strict drain — and checks S3 itself only once the
    /// first backoff is over; found there, the row is acked.
    #[test]
    fn a_chunk_forwarded_as_pending_is_awaited_not_lost() {
        let f = fixture();
        let file = f
            .meta
            .create(constellation_fs_core::types::ROOT_INO, "fwd", 0o644, 0, 0)
            .unwrap();
        let data = b"uploading on the forwarder";
        let hash = ChunkHash::of(data);
        f.meta.enroll_remote_chunks(file.ino, &[hash], 2).unwrap();
        let upload = UploadRuntime::for_test(true);
        let pass = |upload: &UploadRuntime| {
            rt().block_on(upload_dirty_chunks_report(
                &f.cache,
                &f.meta,
                &f.store,
                CompressionSetting::RAW,
                upload,
                None,
                None,
            ))
            .unwrap()
        };
        let report = pass(&upload);
        assert!(report.missing.is_empty());
        assert_eq!(report.awaiting, 1);
        assert_eq!(f.failing.heads.load(Ordering::SeqCst), 0, "no S3 check yet");
        rt().block_on(upload_dirty_chunks(
            &f.cache,
            &f.meta,
            &f.store,
            CompressionSetting::RAW,
            &upload,
            Some(file.ino),
            None,
        ))
        .expect("an awaited chunk is not a lost one");
        assert!(
            f.meta.unrecoverable_chunks().unwrap().is_empty(),
            "nothing poisoned"
        );
        // The forwarder's upload lands; its report was lost; the backoff
        // runs out and this node finds the chunk itself.
        rt().block_on(f.store.put_chunk(&hash, data, CompressionSetting::RAW))
            .unwrap();
        upload
            .remote_polls
            .lock()
            .unwrap()
            .insert(hash, (std::time::Instant::now(), REMOTE_POLL_FIRST));
        let report = pass(&upload);
        assert_eq!(report.awaiting, 0);
        assert!(f.meta.pending_uploads().unwrap().is_empty());
        assert!(!f.meta.awaits_remote_chunk(&hash).unwrap());
    }

    /// A peer's word that a chunk is in S3 acknowledges nothing: this node
    /// asks S3 itself, now or, for a row the report overtook, in its next
    /// pass.
    #[test]
    fn a_report_only_makes_this_node_ask_s3() {
        let f = fixture();
        let upload = UploadRuntime::for_test(true);
        let data = b"reported by a peer";
        let hash = ChunkHash::of(data);
        let report = |f: &Fixture| {
            rt().block_on(ack_reported(
                &f.cache,
                &f.meta,
                &f.store,
                &upload,
                vec![hash],
                None,
            ))
        };
        let enroll = |f: &Fixture, ino| f.meta.enroll_remote_chunks(ino, &[hash], 2).unwrap();
        enroll(&f, 77);
        assert_eq!(report(&f), 0, "S3 has no such chunk");
        assert!(f.meta.upload_pending_for_hash(&hash).unwrap());

        rt().block_on(f.store.put_chunk(&hash, data, CompressionSetting::RAW))
            .unwrap();
        assert_eq!(report(&f), 1);
        assert!(!f.meta.upload_pending_for_hash(&hash).unwrap());

        assert_eq!(report(&f), 0, "nothing awaits it yet");
        enroll(&f, 78);
        let pass = rt().block_on(upload_dirty_chunks_report(
            &f.cache,
            &f.meta,
            &f.store,
            CompressionSetting::RAW,
            &upload,
            None,
            None,
        ));
        assert_eq!(pass.unwrap().awaiting, 0, "checked in the first pass");
        assert!(!f.meta.upload_pending_for_hash(&hash).unwrap());
    }

    /// A report that names the pointer this node has read costs no request
    /// for the chunk, and the row's proof is as old as that read. One that
    /// names another pointer costs the `HEAD`.
    #[test]
    fn a_report_under_the_pointer_this_node_sees_needs_no_head() {
        use constellation_store_s3::faulty::{FaultyStore, OpKind};
        let mut f = fixture();
        let faulty = FaultyStore::new();
        f.store = Arc::new(ChunkStore::new(faulty.clone()));
        let peer = ChunkStore::new(faulty.clone());
        let upload = UploadRuntime::for_test(true);
        let publish = |hashes: Vec<String>| {
            rt().block_on(constellation_store_s3::publish_condemned(
                f.store.inner(),
                hashes,
                1,
                60_000,
            ))
            .unwrap();
        };
        rt().block_on(constellation_store_s3::create_pointer(
            f.store.inner(),
            60_000,
        ))
        .unwrap();
        // What the peer does, then what this node's requests were.
        let report = |data: &[u8], after: &dyn Fn(ChunkHash)| {
            let hash = ChunkHash::of(data);
            rt().block_on(peer.look_unless(|_| false)).unwrap();
            let seen = peer.pointer_seen();
            rt().block_on(peer.put_chunk(&hash, data, CompressionSetting::RAW))
                .unwrap();
            after(hash);
            f.meta.enroll_remote_chunks(77, &[hash], 2).unwrap();
            let count = || {
                (
                    faulty.calls(OpKind::Head, "chunks/"),
                    faulty.calls(OpKind::Get, "condemned"),
                )
            };
            let before = count();
            let acked = rt().block_on(ack_reported(
                &f.cache,
                &f.meta,
                &f.store,
                &upload,
                vec![hash],
                seen,
            ));
            let now = count();
            (acked, now.0 - before.0, now.1 - before.1)
        };
        assert_eq!(report(b"first", &|_| {}), (1, 0, 1), "acked, HEADs, looks");
        let name = f.cache.name_chunk(&ChunkHash::of(b"second"));
        assert_eq!(report(b"second", &|_| {}), (1, 0, 0));
        let look = f.store.pointer_look().unwrap();
        let proof = f.cache.named_chunks()[0].proof;
        assert_eq!(proof, Some(look.asked), "this node's read, not the arrival");
        drop(name);

        // A round after the peer's read lists the chunk. This node has seen it.
        let listed = report(b"third", &|hash| {
            publish(vec![hash.to_hex()]);
            rt().block_on(f.store.condemned_now()).unwrap();
        });
        assert_eq!(
            (listed.0, listed.1),
            (1, 1),
            "nothing deletes it, but S3 is asked"
        );
        // One that does not list it: S3 is asked.
        let moved = report(b"fourth", &|_| {
            publish(vec![]);
            rt().block_on(f.store.condemned_now()).unwrap();
        });
        assert_eq!((moved.0, moved.1), (1, 1));
    }

    /// A report that overtook the forward is judged the same way later.
    #[test]
    fn a_report_before_its_forward_needs_no_head_either() {
        let f = fixture();
        let upload = UploadRuntime::for_test(true);
        let hash = ChunkHash::of(b"overtaken");
        let ack = |seen| {
            rt().block_on(ack_reported(
                &f.cache,
                &f.meta,
                &f.store,
                &upload,
                vec![hash],
                seen,
            ))
        };
        let pass = || {
            let pass = rt().block_on(upload_dirty_chunks_report(
                &f.cache,
                &f.meta,
                &f.store,
                CompressionSetting::RAW,
                &upload,
                None,
                None,
            ));
            pass.unwrap().awaiting
        };
        // (The chunk is not in S3 here, so any request would tell.)
        assert_eq!(ack(f.store.pointer_seen()), 0, "nothing awaits it yet");
        f.meta.enroll_remote_chunks(77, &[hash], 2).unwrap();
        assert_eq!(pass(), 0, "on the report");
        assert_eq!(ack(None), 0);
        f.meta.enroll_remote_chunks(78, &[hash], 2).unwrap();
        assert_eq!(pass(), 1, "a report that names no pointer proves nothing");
    }

    /// A report judged by a look that has expired, for a chunk whose remote
    /// mark cannot be read: neither proves the chunk up, nor lost. It is
    /// awaited, and S3 is asked.
    #[test]
    fn an_expired_look_and_an_unreadable_mark_prove_nothing() {
        let f = fixture();
        let upload = UploadRuntime::for_test(true);
        let hash = ChunkHash::of(b"overtaken, then too late");
        let acked = rt().block_on(ack_reported(
            &f.cache,
            &f.meta,
            &f.store,
            &upload,
            vec![hash],
            f.store.pointer_seen(),
        ));
        assert_eq!(acked, 0, "nothing awaits it yet");
        f.meta.enroll_remote_chunks(77, &[hash], 2).unwrap();
        let ttl = i64::try_from(crate::lease::lease_ttl_ms()).unwrap();
        f.store.age_pointer_look(ttl);
        let heads = f.failing.heads.load(Ordering::SeqCst);
        constellation_meta::fail_reads_on_this_thread_for_tests("remote_chunk", 0, 1);
        let pass = rt().block_on(upload_dirty_chunks_report(
            &f.cache,
            &f.meta,
            &f.store,
            CompressionSetting::RAW,
            &upload,
            None,
            None,
        ));
        assert_eq!(
            constellation_meta::armed_read_faults_for_tests("remote_chunk"),
            0
        );
        assert_eq!(pass.unwrap().awaiting, 1);
        assert!(f.failing.heads.load(Ordering::SeqCst) > heads, "S3 asked");
        assert!(f.meta.upload_pending_for_hash(&hash).unwrap());
        assert!(f.meta.unrecoverable_chunks().unwrap().is_empty());
    }

    /// A condemned chunk is in S3 and must not be relied on, whoever
    /// reported it.
    #[test]
    fn a_reported_chunk_that_gc_condemned_is_not_acknowledged_as_it_is() {
        let f = fixture_with(true);
        let upload = UploadRuntime::for_test(true);
        let data = b"reported, then condemned";
        let hash = ChunkHash::of(data);
        rt().block_on(f.store.put_chunk(&hash, data, CompressionSetting::RAW))
            .unwrap();
        rt().block_on(constellation_store_s3::publish_condemned(
            f.store.inner(),
            vec![hash.to_hex()],
            1,
            60_000,
        ))
        .unwrap();
        rt().block_on(f.store.condemned_now()).unwrap();
        f.meta.enroll_remote_chunks(77, &[hash], 2).unwrap();
        let acked = rt().block_on(ack_reported(
            &f.cache,
            &f.meta,
            &f.store,
            &upload,
            vec![hash],
            f.store.pointer_seen(),
        ));
        assert_eq!(acked, 0);
        assert!(f.meta.upload_pending_for_hash(&hash).unwrap());
    }

    /// The forwarder's side: once its pass puts a chunk it forwarded as
    /// pending up, it owes the node it forwarded to a report — and only
    /// for those chunks.
    #[test]
    fn a_chunk_forwarded_as_pending_is_reported_once_up() {
        let f = fixture();
        let forwarded = queue(&f, "forwarded", b"forwarded while pending");
        let other = queue(&f, "other", b"never forwarded");
        let upload = UploadRuntime::for_test(true);
        upload.note_forwarded(&[forwarded], 9);
        rt().block_on(upload_dirty_chunks(
            &f.cache,
            &f.meta,
            &f.store,
            CompressionSetting::RAW,
            &upload,
            None,
            None,
        ))
        .unwrap();
        let reports = upload.take_durable_reports();
        assert_eq!(reports.len(), 1);
        let seen = f.store.pointer_seen();
        assert!(seen.is_some(), "setup: the fixture has read the pointer");
        assert_eq!(reports[&9], vec![(forwarded, seen)]);
        assert!(reports[&9].iter().all(|(hash, _)| *hash != other));
        assert!(upload.take_durable_reports().is_empty(), "sent once");
    }

    /// Plan 39b: an `fsync`'s drain takes only its own file's reports;
    /// every other report stays owed for the background passes.
    #[test]
    fn an_fsync_takes_only_its_own_files_reports() {
        let (mine, theirs, shared) = (
            ChunkHash::of(b"this file"),
            ChunkHash::of(b"another file"),
            ChunkHash::of(b"both"),
        );
        let upload = UploadRuntime::for_test(true);
        upload.note_forwarded(&[mine, shared], 2);
        upload.note_forwarded(&[theirs, shared], 3);
        upload.note_forwarded(&[theirs], 4);
        for hash in [mine, theirs, shared] {
            upload.note_up(&hash, None);
        }
        let only: std::collections::HashSet<_> = [mine, shared].into_iter().collect();
        let mut taken = upload.take_durable_reports_of(&only);
        for hashes in taken.values_mut() {
            hashes.sort_by_key(|(hash, _)| *hash);
        }
        let mut both = vec![(mine, None), (shared, None)];
        both.sort_by_key(|(hash, _)| *hash);
        assert_eq!(
            taken,
            [(2, both), (3, vec![(shared, None)])].into_iter().collect(),
            "this file's reports, to every node owed one"
        );
        assert_eq!(
            upload.take_durable_reports(),
            [(3, vec![(theirs, None)]), (4, vec![(theirs, None)])]
                .into_iter()
                .collect(),
            "the rest stays owed"
        );
    }

    /// What a forward says is still pending: the chunks its manifest names
    /// that have a pending row here, nothing for any other op.
    #[test]
    fn a_forward_names_only_the_chunks_still_pending() {
        let f = fixture();
        let pending = queue(&f, "p", b"pending here");
        let durable = ChunkHash::of(b"already up");
        let manifest = |hashes: &[ChunkHash]| {
            constellation_fs_core::Manifest::from_sparse_chunks(
                4096,
                4096 * hashes.len() as u64,
                hashes
                    .iter()
                    .enumerate()
                    .map(|(i, h)| (i as u64, *h))
                    .collect(),
                8,
                ChunkHash::of,
            )
            .0
            .encode()
        };
        let op = constellation_meta::MutateOp::SetManifest {
            ino: 5,
            base_manifest: None,
            manifest: manifest(&[durable, pending]),
            size: 8192,
            mtime_ns: None,
            ctime_ns: None,
        };
        assert_eq!(
            try_forwarded_pending_chunks(&f.meta, &f.cache, &op).unwrap(),
            vec![pending]
        );
        let other = constellation_meta::MutateOp::Unlink {
            parent: constellation_fs_core::types::ROOT_INO,
            name: "p".into(),
        };
        assert!(try_forwarded_pending_chunks(&f.meta, &f.cache, &other)
            .unwrap()
            .is_empty());
    }

    /// The OVH run's finding 3: a small chunk does not probe on the
    /// ladder's guess — a HEAD-first probe of a unique small file is two
    /// serialized round trips where a conditional create is one. A
    /// positive hint (the bytes were seen up) still probes: a HEAD is
    /// cheaper than re-sending them.
    #[test]
    fn a_small_chunk_creates_instead_of_probing() {
        let f = fixture();
        let data = b"a small file's only chunk";
        let hash = queue(&f, "small", data);
        let existence = crate::existence::Existence::new(1024, true, None);
        let hinted = ChunkHash::of(b"seen up before");
        existence.insert(&hinted);
        let upload = UploadRuntime::new(true, None, existence);
        assert_eq!(
            upload.put_mode(&hinted, 16),
            constellation_store_s3::ChunkPutMode::Probe,
            "a hinted small chunk probes"
        );
        assert!(
            upload.probe.lock().unwrap().enabled(),
            "the ladder leans to Probe"
        );
        assert_eq!(
            upload.put_mode(&hash, data.len()),
            constellation_store_s3::ChunkPutMode::Create
        );
        assert_eq!(
            upload.put_mode(&hash, 4 << 20),
            constellation_store_s3::ChunkPutMode::Probe,
            "a large chunk still follows the ladder"
        );
        rt().block_on(upload_dirty_chunks(
            &f.cache,
            &f.meta,
            &f.store,
            CompressionSetting::RAW,
            &upload,
            None,
            None,
        ))
        .unwrap();
        assert_eq!(f.failing.heads.load(Ordering::SeqCst), 0);
        assert_eq!(f.failing.puts.load(Ordering::SeqCst), 1);
        assert!(f.meta.pending_uploads().unwrap().is_empty());
    }

    /// The clean-demotion race, as a deterministic interleaving. Writer 1
    /// and writer 2 store the same content on one node. Writer 2's
    /// `cache_for_upload` merges into writer 1's dirty entry, but writer
    /// 2 has not enrolled its pending row yet (that happens at its
    /// manifest commit) when writer 1's upload round finishes: the round
    /// sees no pending row for the hash and demotes the chunk to clean,
    /// and cache pressure evicts it. Writer 2 then enrols. Its chunk is
    /// gone from the cache but durable in S3 (writer 1 uploaded the very
    /// same bytes), so its round must acknowledge it rather than report it
    /// lost and hold writer 2's records back.
    #[test]
    fn a_writer_enrolled_after_demotion_and_eviction_is_acknowledged_not_held() {
        let f = fixture();
        let data = b"same bytes, two writers".to_vec();
        let hash = ChunkHash::of(&data);
        let root = constellation_fs_core::types::ROOT_INO;
        let w1 = f.meta.create(root, "w1", 0o644, 0, 0).unwrap();
        let w2 = f.meta.create(root, "w2", 0o644, 0, 0).unwrap();
        // Writer 1 caches and commits.
        f.cache.insert(&hash, &data, ChunkState::Dirty).unwrap();
        f.meta
            .set_manifest_dirty(w1.ino, None, b"M1", data.len() as u64, None, None, &[hash])
            .unwrap();
        // Writer 2's cache_for_upload: a merge into the dirty entry.
        f.cache.insert(&hash, &data, ChunkState::Dirty).unwrap();
        // Writer 1's round uploads and, seeing no pending row, demotes.
        rt().block_on(upload_dirty_chunks(
            &f.cache,
            &f.meta,
            &f.store,
            CompressionSetting::RAW,
            &UploadRuntime::for_test(true),
            None,
            None,
        ))
        .unwrap();
        assert_eq!(f.cache.state_of(&hash), Some(ChunkState::Clean));
        // Cache pressure evicts the clean chunk; then writer 2 enrols.
        f.cache.prune_to(0).unwrap();
        assert!(!f.cache.contains(&hash));
        f.meta
            .set_manifest_dirty(w2.ino, None, b"M2", data.len() as u64, None, None, &[hash])
            .unwrap();

        let report = rt()
            .block_on(upload_dirty_chunks_report(
                &f.cache,
                &f.meta,
                &f.store,
                CompressionSetting::RAW,
                &UploadRuntime::for_test(true),
                None,
                None,
            ))
            .unwrap();
        assert!(
            report.missing.is_empty(),
            "held although durable: {:?}",
            report.missing
        );
        assert!(f.meta.pending_uploads().unwrap().is_empty());
        assert!(f.meta.unrecoverable_chunks().unwrap().is_empty());
        assert_eq!(rt().block_on(f.store.get_chunk(&hash)).unwrap(), data);
    }

    /// The acknowledgement above trusts S3 exactly as far as a dedup
    /// does: a chunk bucket GC has condemned may be deleted at any moment,
    /// so a pending row whose chunk is gone from the cache and condemned
    /// in the bucket is not acknowledged as it is: the chunk is read from S3
    /// and uploaded again first.
    #[test]
    fn a_cache_missing_chunk_condemned_in_s3_is_uploaded_again_from_s3() {
        let f = fixture_with(true);
        let data = b"condemned and evicted".to_vec();
        let hash = queue(&f, "condemned-evicted", &data);
        rt().block_on(upload_dirty_chunks(
            &f.cache,
            &f.meta,
            &f.store,
            CompressionSetting::RAW,
            &UploadRuntime::for_test(true),
            None,
            None,
        ))
        .unwrap();
        rt().block_on(constellation_store_s3::publish_condemned(
            f.store.inner(),
            vec![hash.to_hex()],
            1,
            60_000,
        ))
        .unwrap();
        f.cache.prune_to(0).unwrap();
        f.failing.puts.store(0, Ordering::SeqCst);
        let late = f
            .meta
            .create(constellation_fs_core::types::ROOT_INO, "late", 0o644, 0, 0)
            .unwrap();
        f.meta
            .set_manifest_dirty(late.ino, None, b"M", data.len() as u64, None, None, &[hash])
            .unwrap();
        let report = rt()
            .block_on(upload_dirty_chunks_report(
                &f.cache,
                &f.meta,
                &f.store,
                CompressionSetting::RAW,
                &UploadRuntime::for_test(true),
                None,
                None,
            ))
            .unwrap();
        assert!(report.missing.is_empty());
        assert!(f.meta.pending_uploads().unwrap().is_empty());
        assert_eq!(f.failing.puts(), 1);
    }

    /// `name`, a new file whose one chunk `data` is queued for upload.
    fn enqueue(f: &Fixture, name: &str, data: &[u8]) -> (constellation_fs_core::Ino, ChunkHash) {
        let ino = f
            .meta
            .create(constellation_fs_core::types::ROOT_INO, name, 0o644, 0, 0)
            .unwrap()
            .ino;
        let hash = ChunkHash::of(data);
        f.cache.insert(&hash, data, ChunkState::Dirty).unwrap();
        f.meta
            .set_manifest_dirty(ino, None, b"M", data.len() as u64, None, None, &[hash])
            .unwrap();
        (ino, hash)
    }

    /// `ino`'s drain (an `fsync`'s, a write-through close's), as a task.
    fn spawn_drain(
        f: &Arc<Fixture>,
        upload: &Arc<UploadRuntime>,
        ino: constellation_fs_core::Ino,
    ) -> tokio::task::JoinHandle<Result<UploadReport>> {
        let (f, upload) = (f.clone(), upload.clone());
        tokio::spawn(async move {
            upload_dirty_chunks_report(
                &f.cache,
                &f.meta,
                &f.store,
                CompressionSetting::RAW,
                &upload,
                Some(ino),
                None,
            )
            .await
        })
    }

    async fn until(what: &str, done: impl Fn() -> bool) {
        let started = std::time::Instant::now();
        while !done() {
            assert!(
                started.elapsed() < std::time::Duration::from_secs(10),
                "timed out waiting until {what}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    }

    /// Finding 13 (xcheckfs, write-through E2E mount): `close()` answered
    /// `EIO`, "pending uploads left behind by concurrent drains after 4
    /// passes", for data that was in S3. A drain that found a chunk
    /// claimed by another drain (another file with the same content)
    /// waited for that claim to end, then went round again if *any* row
    /// of the chunk was still pending — always, since the other drain acks
    /// only its own file's row. Each new pass found more of the file's
    /// content claimed by yet another file's drain, and the fourth failed.
    /// A chunk the other drain put in S3 settles this drain's rows for it.
    #[test]
    fn a_drain_is_settled_by_the_upload_it_waited_for() {
        let f = Arc::new(fixture());
        let upload = Arc::new(UploadRuntime::for_test(true));
        let passes = || upload.passes.load(Ordering::Relaxed);
        let file = f
            .meta
            .create(constellation_fs_core::types::ROOT_INO, "file", 0o644, 0, 0)
            .unwrap()
            .ino;
        // Chunk `k` of the file: content another file's drain is
        // uploading, stalled until released.
        let shared = |k: u8| {
            let (other, hash) = enqueue(&f, &format!("other-{k}"), &[k; 4096]);
            f.meta.add_pending_upload(&hash, file).unwrap();
            f.failing.hold(&hash);
            (hash, spawn_drain(&f, &upload, other))
        };
        let first = rt().block_on(async {
            let (first, other) = shared(0);
            let mut hashes = vec![first];
            let mut others = vec![other];
            until("the other drain stalls in its upload", || {
                f.failing.parked() == 1
            })
            .await;
            let drain = spawn_drain(&f, &upload, file);
            until("the file's drain defers to it", || passes() == 2).await;
            for k in 1..=4 {
                let (next, other) = shared(k);
                others.push(other);
                until("the next drain stalls", || f.failing.parked() == 2).await;
                let before = passes();
                f.failing.release(&hashes[usize::from(k) - 1]);
                hashes.push(next);
                until("the file's drain ends or goes round again", || {
                    drain.is_finished() || passes() > before
                })
                .await;
                if drain.is_finished() {
                    break;
                }
            }
            for hash in &hashes {
                f.failing.release(hash);
            }
            for other in others {
                other.await.unwrap().unwrap();
            }
            drain.await.unwrap().expect("the file's chunk is in S3");
            first
        });
        assert_eq!(
            f.meta.pending_upload_claims(&first, file).unwrap(),
            0,
            "the upload the drain waited for settled its row"
        );
    }

    /// The same for files of identical content drained at once (a test
    /// suite writing the same bytes to many files): one upload serves
    /// every drain that waited on it; none goes round again to put the
    /// chunk once more.
    #[test]
    fn one_upload_serves_every_drain_waiting_on_it() {
        let f = Arc::new(fixture());
        let upload = Arc::new(UploadRuntime::for_test(true));
        let files: Vec<_> = (0..8)
            .map(|i| enqueue(&f, &format!("same-{i}"), &[7; 4096]).0)
            .collect();
        let hash = ChunkHash::of(&[7; 4096]);
        rt().block_on(async {
            f.failing.hold(&hash);
            let drains: Vec<_> = files
                .iter()
                .map(|ino| spawn_drain(&f, &upload, *ino))
                .collect();
            until("one drain uploads, the others wait", || {
                upload.passes.load(Ordering::Relaxed) == 8 && f.failing.parked() == 1
            })
            .await;
            f.failing.release(&hash);
            for drain in drains {
                drain.await.unwrap().expect("the chunk is in S3");
            }
        });
        assert_eq!(
            upload.passes.load(Ordering::Relaxed),
            8,
            "no drain went round again"
        );
        assert_eq!(f.failing.puts(), 1, "one upload served every drain");
        assert_eq!(
            f.failing.heads.load(Ordering::SeqCst),
            0,
            "none asked S3 again"
        );
        assert!(f.meta.pending_uploads().unwrap().is_empty());
        assert_eq!(f.cache.state_of(&hash), Some(ChunkState::Clean));
    }

    /// The other side of the two tests above: a claim that ends without
    /// the chunk in S3 settles nothing. Here the claimer's upload fails
    /// (every attempt); the drain that waited on it goes round once,
    /// uploads the chunk itself, and only then is its row acked.
    #[test]
    fn a_drain_whose_claimer_failed_uploads_the_chunk_itself() {
        let f = Arc::new(fixture());
        let upload = Arc::new(UploadRuntime::for_test(true));
        let data = [9; 4096];
        let (other, hash) = enqueue(&f, "other", &data);
        let (file, _) = enqueue(&f, "file", &data);
        let (claimer, waiter) = rt().block_on(async {
            f.failing.hold(&hash);
            f.failing.set_fail_puts(true);
            let claimer = spawn_drain(&f, &upload, other);
            until("the claimer stalls in its upload", || {
                f.failing.parked() == 1
            })
            .await;
            let waiter = spawn_drain(&f, &upload, file);
            until("the file's drain defers to it", || {
                upload.passes.load(Ordering::Relaxed) == 2
            })
            .await;
            f.failing.release(&hash);
            // The claimer's last attempt fails within the poll that
            // counts it (no stall, no delay): S3 heals only after it.
            until("the claimer has failed", || f.failing.puts() >= 3).await;
            assert_eq!(
                f.meta.pending_upload_claims(&hash, file).unwrap(),
                1,
                "a failed claim settled the waiting drain's row"
            );
            f.failing.set_fail_puts(false);
            (claimer.await.unwrap(), waiter.await.unwrap())
        });
        assert!(claimer.is_err(), "the claimer's upload failed");
        let report = waiter.expect("the file's drain uploaded the chunk itself");
        assert!(report.missing.is_empty());
        assert_eq!(
            upload.passes.load(Ordering::Relaxed),
            3,
            "the file's drain went round once"
        );
        assert!(f.failing.puts() > 3, "the file's drain put the chunk");
        assert_eq!(f.meta.pending_upload_claims(&hash, file).unwrap(), 0);
        assert_eq!(rt().block_on(f.store.get_chunk(&hash)).unwrap(), data);
    }

    /// A background pass of tens of chunks, each stalled in its PUT, must
    /// not make an `fsync` drain of another file wait for the pass to end:
    /// the pass claimed its whole backlog at its start, so the drain found
    /// its chunk claimed (and untouched, the pass holding the one permit
    /// elsewhere) and waited up to two minutes on it. A hash is claimed
    /// only once its upload holds a permit. Fails on the parent: the drain
    /// does not finish while the pass is stalled.
    #[test]
    fn a_drain_is_not_held_behind_a_stalled_background_backlog() {
        const BOUND: std::time::Duration = std::time::Duration::from_secs(5);
        // The pass takes its chunks in a hash map's order: when it happens
        // to upload the drained file's chunk before it stalls there is
        // nothing to check, and the attempt is repeated.
        for _ in 0..20 {
            let f = Arc::new(fixture());
            let upload = Arc::new(UploadRuntime::for_test_fixed(true, 1));
            let root = constellation_fs_core::types::ROOT_INO;
            let stalled: Vec<ChunkHash> = (0..50u8).map(|k| ChunkHash::of(&[k; 4096])).collect();
            let big = f.meta.create(root, "big", 0o644, 0, 0).unwrap().ino;
            for (k, hash) in stalled.iter().enumerate() {
                f.cache
                    .insert(hash, &[k as u8; 4096], ChunkState::Dirty)
                    .unwrap();
                f.failing.hold(hash);
            }
            f.meta
                .set_manifest_dirty(big, None, b"M", 50 * 4096, None, None, &stalled)
                .unwrap();
            let (small, small_hash) = enqueue(&f, "small", &[0xb0; 4096]);
            let checked = rt().block_on(async {
                let pass = {
                    let (f, upload) = (f.clone(), upload.clone());
                    tokio::spawn(async move {
                        upload_dirty_chunks_background(
                            &f.cache,
                            &f.meta,
                            &f.store,
                            CompressionSetting::RAW,
                            &upload,
                        )
                        .await
                    })
                };
                until("the pass stalls in a PUT", || f.failing.parked() == 1).await;
                let checked = !f.meta.pending_uploads_for_ino(small).unwrap().is_empty();
                if checked {
                    let drain = spawn_drain(&f, &upload, small);
                    let done = tokio::time::timeout(BOUND, drain).await;
                    assert!(
                        done.is_ok(),
                        "the drain waited behind the stalled background pass"
                    );
                    done.unwrap().unwrap().expect("the small file's drain");
                    assert!(!pass.is_finished(), "the pass is still stalled");
                    assert_eq!(f.meta.pending_upload_claims(&small_hash, small).unwrap(), 0);
                }
                for hash in &stalled {
                    f.failing.release(hash);
                }
                pass.await.unwrap().unwrap();
                checked
            });
            if checked {
                return;
            }
        }
        panic!("the pass took the small file's chunk first in every attempt");
    }

    /// The claimer's PUT of a chunk fails while another of its PUTs is
    /// still stalled: the pass has not ended, but its claim on the failed
    /// chunk has, and the drain waiting on it uploads the chunk itself at
    /// once. Fails on the parent: a failed PUT released nothing and the
    /// drain waited for the pass to end.
    #[test]
    fn a_failed_put_releases_its_claim_before_the_pass_ends() {
        const BOUND: std::time::Duration = std::time::Duration::from_secs(5);
        let f = Arc::new(fixture());
        let upload = Arc::new(UploadRuntime::for_test_fixed(true, 2));
        let (_, stalled) = enqueue(&f, "stalled", &[0x51; 4096]);
        let (small, hash) = enqueue(&f, "small", &[0x52; 4096]);
        f.failing.hold(&stalled);
        f.failing.set_fail_puts(true);
        rt().block_on(async {
            let pass = {
                let (f, upload) = (f.clone(), upload.clone());
                tokio::spawn(async move {
                    upload_dirty_chunks_background(
                        &f.cache,
                        &f.meta,
                        &f.store,
                        CompressionSetting::RAW,
                        &upload,
                    )
                    .await
                })
            };
            until("the pass stalls in a PUT", || f.failing.parked() == 1).await;
            // The small chunk's three tries (the stalled one counts one).
            until("the small chunk's PUT has failed", || f.failing.puts() >= 4).await;
            f.failing.set_fail_puts(false);
            assert!(!pass.is_finished(), "the pass is still stalled");
            let drain = spawn_drain(&f, &upload, small);
            let done = tokio::time::timeout(BOUND, drain).await;
            assert!(
                done.is_ok(),
                "the drain waited for the pass: the failed PUT kept its claim"
            );
            done.unwrap().unwrap().expect("the small file's drain");
            assert_eq!(f.meta.pending_upload_claims(&hash, small).unwrap(), 0);
            f.failing.release(&stalled);
            pass.await
                .unwrap()
                .expect_err("the pass reports the failed PUT");
        });
    }

    /// The same when the claimer finds the chunk gone from the cache and
    /// not in S3: the drain that waited on it goes round, finds the same,
    /// and reports its own row lost (plan 30 §M4's held records) rather
    /// than counting the claim's end as an upload.
    #[test]
    fn a_drain_whose_claimer_found_the_chunk_lost_reports_it_lost() {
        let f = Arc::new(fixture());
        let upload = Arc::new(UploadRuntime::for_test(true));
        let data = [11; 4096];
        let (other, hash) = enqueue(&f, "other", &data);
        let (file, _) = enqueue(&f, "file", &data);
        f.cache.remove(&hash).unwrap();
        let (claimer, waiter) = rt().block_on(async {
            // The claimer's S3 check for the missing chunk stalls.
            f.failing.hold(&hash);
            let claimer = spawn_drain(&f, &upload, other);
            until("the claimer stalls in its S3 check", || {
                f.failing.parked() == 1
            })
            .await;
            let waiter = spawn_drain(&f, &upload, file);
            until("the file's drain defers to it", || {
                upload.passes.load(Ordering::Relaxed) == 2
            })
            .await;
            f.failing.release(&hash);
            (claimer.await.unwrap(), waiter.await.unwrap())
        });
        assert_eq!(claimer.unwrap().missing, vec![(hash, other)]);
        let report = waiter.expect("a lost chunk is reported, not an error");
        assert_eq!(
            report.missing,
            vec![(hash, file)],
            "the file's own row is lost"
        );
        assert_eq!(
            upload.passes.load(Ordering::Relaxed),
            3,
            "the file's drain went round once"
        );
        assert_eq!(f.meta.pending_upload_claims(&hash, file).unwrap(), 1);
        assert_eq!(f.failing.puts(), 0);
    }

    /// A UploadRuntime with the adaptive controller at `initial` (max 32).
    fn adaptive_runtime(initial: usize) -> UploadRuntime {
        UploadRuntime::for_test_adaptive(true, initial, 32)
    }

    /// One failed drain of one chunk against a store failing as `failure`;
    /// returns the gate target afterwards and whether the row is pending.
    fn failed_drain_target(failure: PutFailure) -> (usize, bool) {
        let f = Arc::new(fixture());
        let upload = Arc::new(adaptive_runtime(8));
        let (ino, hash) = enqueue(&f, "cut", &[0x61; 4096]);
        f.failing.set_put_failure(failure);
        rt().block_on(async {
            spawn_drain(&f, &upload, ino)
                .await
                .unwrap()
                .expect_err("the drain reports the failed PUT");
        });
        let pending = f.meta.pending_uploads().unwrap() == vec![(hash, ino)];
        (upload.gate.target(), pending)
    }

    /// A PUT that failed because S3 was unreachable (the connection was
    /// reset, no response) said nothing about congestion: halving the
    /// target on every 1.5 s cut left it at 2-8 and let a file's pending
    /// rows pile up into drains minutes long. Fails on the parent: the
    /// target fell to 4.
    #[test]
    fn an_s3_cut_does_not_back_off_upload_concurrency() {
        let (target, pending) = failed_drain_target(PutFailure::Unreachable);
        assert_eq!(target, 8, "an unreachable store must not lower the target");
        assert!(pending, "the failed PUT must not ack its row");
    }

    /// Control: a PUT that timed out still backs off.
    #[test]
    fn an_overloaded_store_still_backs_off_upload_concurrency() {
        let (target, pending) = failed_drain_target(PutFailure::Overloaded);
        assert_eq!(target, 4, "a timeout is congestion: the target halves");
        assert!(pending, "the failed PUT must not ack its row");
    }
}
