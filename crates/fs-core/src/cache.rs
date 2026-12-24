//! Local disk chunk cache: LRU over clean chunks, pinned/dirty never
//! evicted, reserve-before-accept ENOSPC discipline (DESIGN.md §7, §9).
//!
//! A clean chunk is also un-evictable while somebody holds its *file*
//! open ([`DiskCache::pin_open`], plan 38 §3(c)): an in-memory
//! open-refcount, not a [`ChunkState`], since it is a function of the
//! descriptors that exist right now and nothing a restart should carry.
//! It is the eviction paths it binds — explicit removal
//! ([`DiskCache::remove`]) ignores it exactly as it ignores
//! `Pinned`/`Dirty`.
//!
//! Chunks are stored decompressed at `<root>/<aa>/<bb>/<hex>` (first two
//! hex byte pairs), written temp-name + atomic rename. Accounting is in
//! memory and rebuilt by a directory scan at startup; a read that cannot
//! trust the file's bytes verifies the blake3 hash and drops corrupt
//! files (they are refetched upstream).
//!
//! What "cannot trust" means is [`CacheVerify`] (`--cache-verify`, plan
//! 38 §2.3). Every chunk is hashed exactly once before it is ever
//! admitted — while it streams in from the store or a peer — so under
//! the default [`CacheVerify::Admit`] a disk read re-hashes only entries
//! this process has not hashed itself, i.e. the files a restart's
//! directory scan found. [`CacheVerify::Always`] re-hashes every disk
//! read instead, which is what this cache did before the knob existed.
//!
//! Only a `Dirty` or `Pinned` commit waits for the device (`fdatasync`,
//! then the rename, then the directory fsync): a `Clean` one is a copy of
//! S3 or of a peer. Its entry is untrusted until a background `fdatasync`
//! on the descriptor that wrote the file succeeds (see [`Durability`]):
//! every disk read hashes it, passthrough and zero-copy refuse it, and a
//! failed sync drops it. ADR-70 has the rule and what it rejected.
//!
//! Optionally ([`DiskCache::with_memory_cache`]) verified contents are
//! also kept in memory ([`crate::memcache`]): [`DiskCache::get_shared`]
//! serves a resident chunk without touching the disk or re-hashing, and
//! loads a missing one once however many readers ask for it at the same
//! time. A fetch that still holds the bytes it just committed admits
//! them itself ([`DiskCache::admit_verified`]) instead of making the
//! first read load them back. Memory entries are a subset of the disk
//! entries at all times:
//! every path that drops a disk entry drops its memory copy under the
//! same state-lock hold, and a load is admitted only if its disk entry is
//! still there.

use crate::error::CoreError;
use crate::memcache::{MemCache, MemCacheStats};
use bytes::Bytes;
use constellation_types::clock::HonourMs;
use replicix_chunkfmt::ChunkHash;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs;
use std::io::{Read, Seek, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use zeroize::Zeroize;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChunkState {
    /// Evictable, LRU-ordered.
    Clean,
    /// Never evicted (pinned subtree membership).
    Pinned,
    /// Never evicted until uploaded, then demoted to clean.
    Dirty,
}

#[derive(Debug)]
struct Entry {
    size: u64,
    state: ChunkState,
    /// Logical LRU clock value of the last access.
    atime: u64,
    /// This process hashed these bytes: either it fetched them (the
    /// store/peer fetch hashes in flight and [`DiskCache::commit_spill`]
    /// publishes them) or a [`DiskCache::get_disk`] verified them here.
    /// Clear for a file the startup scan found on disk, which nobody in
    /// this process has checked. Under [`CacheVerify::Admit`] a verified
    /// entry's disk reads skip the blake3 pass (plan 38 §2.3); free in
    /// space, since the `bool` lands in the padding next to the one-byte
    /// `ChunkState`.
    verified: bool,
    /// Whether the file's bytes are known to have reached the device
    /// (see [`Durability`]). A `Dirty` entry is always `Synced`; a
    /// `Pinned` one may be waiting for the background pass that confirms
    /// it. `verified` only means something under `Synced`: the bytes were
    /// right in memory once, which says nothing about what a failed
    /// writeback left on the device.
    sync: Durability,
    /// When S3 was last asked about this chunk with the answer that an
    /// upload may be skipped: this node's own PUT of it, or a probe judged
    /// by the condemned pointer ([`DiskCache::prove_in_s3`]). The stamp is
    /// from before the request, and the proof expires: bucket GC deletes a
    /// chunk no manifest names and tells no cache, so "S3 had it once"
    /// says nothing (the engine's `s3_proof` module has the rule and the
    /// argument). `None` for every other source. An S3 GET is not a proof:
    /// it did not read the pointer, so the chunk may already be condemned.
    /// A tree node is in S3 only inside a pack. A peer serves its Dirty
    /// writes during a continuation epoch and the reader cannot tell. The
    /// startup scan has no memory of what was proven before the restart.
    s3_proof: Option<HonourMs>,
    /// These bytes were read from S3 ([`DiskCache::saw_in_s3`]). Less than a
    /// proof, and enough to say that this is not the only copy
    /// ([`DiskCache::keep_unseen`]).
    seen_in_s3: bool,
    /// The entry was `Pinned` when it became `Dirty`: the upload's
    /// demotion makes it `Pinned` again ([`DiskCache::demote_uploaded`]).
    repin: bool,
    /// Commits that merged into this entry after it was created, and
    /// changes to `Dirty` ([`DiskCache::make_dirty`]). A
    /// failed directory sync in the creating commit may only undo the
    /// entry while this is still 0: a merger returned `Ok` on the strength
    /// of the entry and may already have written a row for it.
    merges: u32,
    /// Which creation of this hash's entry this is (a per-cache counter):
    /// the same hash can be evicted and created again while a commit's
    /// directory sync is still running, and that commit must only ever
    /// undo its own entry.
    id: u64,
    /// An unreadable-file error was logged for this (Dirty) entry: later
    /// reads of it fail the same way, and one log line per read is a
    /// flood under load.
    damage_logged: bool,
}

/// How far an entry's file has got towards the device.
///
/// A `Clean` commit does not `fdatasync` (a copy of S3 or of a peer is
/// refetchable, and the sync cost most of the P2P throughput on btrfs),
/// so its file is only in the page cache, and a later writeback error is
/// reported to the descriptor that wrote it and to nobody else. Until a
/// confirming `fdatasync` on that descriptor succeeds the entry is
/// untrusted: every disk read hashes it and sets no trust bit, and
/// passthrough and zero-copy refuse it ([`Resident::verified`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Durability {
    /// An `fdatasync` succeeded on the bytes (inline for a `Dirty` or
    /// `Pinned` commit, in the background for a `Clean` one).
    Synced,
    /// The writer's descriptor waits in the sync queue; the background
    /// pass will confirm or drop the entry.
    Queued,
    /// No descriptor is kept: a file the startup scan found, a commit
    /// the full queue turned away, or an entry whose descriptor was
    /// handed on. The first disk read syncs a reopened descriptor and
    /// only then hashes (the order that makes the hash trustworthy).
    Unsynced,
}

/// Descriptors the sync queue keeps open at once: the crate's existing
/// 16-way constant (the same figure as the engine's per-node serve budget,
/// `MAX_GLOBAL_SERVES`), so no new tuning knob exists. A commit that finds the
/// queue full keeps its entry [`Durability::Unsynced`] and closes the
/// descriptor; the fetch path never waits for the queue.
const SYNC_QUEUE_MAX: usize = crate::memcache::SHARDS;

/// How a `Clean` commit is confirmed, chosen once at open from the file
/// system the cache sits on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SyncMode {
    /// The default: the entry is untrusted until the background pass
    /// confirms the writer's descriptor.
    Background,
    /// `tmpfs` and `ramfs`: `fdatasync` there is a no-op and nothing
    /// survives a power loss to be confirmed, so a `Clean` entry is
    /// trusted at once and the worker is never involved (the hand-off
    /// alone cost about 6 percent of an S3-spill stream at 5 GB/s).
    Immediate,
}

const TMPFS_MAGIC: i128 = 0x0102_1994;
const RAMFS_MAGIC: i128 = 0x8584_58f6;

impl SyncMode {
    /// The mode for a `statfs` `f_type`.
    fn for_fs_magic(magic: i128) -> Self {
        if magic == TMPFS_MAGIC || magic == RAMFS_MAGIC {
            SyncMode::Immediate
        } else {
            SyncMode::Background
        }
    }

    /// The mode for the file system under `root`. A failed `statfs`
    /// keeps the safe default. Unit tests always run the background pass
    /// (their temporary directories are often tmpfs).
    fn detect(root: &Path) -> Self {
        #[cfg(test)]
        {
            let _ = root;
            SyncMode::Background
        }
        #[cfg(not(test))]
        match rustix::fs::statfs(root) {
            Ok(st) => {
                let mode = Self::for_fs_magic(i128::from(st.f_type));
                tracing::info!(?mode, magic = i128::from(st.f_type), "cache sync mode");
                mode
            }
            Err(error) => {
                tracing::warn!(%error, "statfs of the cache directory failed; confirming Clean entries in the background");
                SyncMode::Background
            }
        }
    }
}

/// A kept writer descriptor waiting for its confirming `fdatasync`.
#[derive(Debug)]
struct SyncJob {
    hash: ChunkHash,
    id: u64,
    file: fs::File,
}

#[derive(Debug, Default)]
struct SyncJobs {
    queue: VecDeque<SyncJob>,
    in_flight: usize,
    closed: bool,
}

/// What the background sync pass needs of the cache, shared with its
/// worker thread so the thread never borrows the [`DiskCache`].
struct SyncCtx {
    state: Arc<Mutex<State>>,
    memory: OnceLock<Arc<MemCache>>,
    root: PathBuf,
    jobs: Mutex<SyncJobs>,
    /// A job was queued or the queue closed.
    wake: Condvar,
    /// The queue is empty and nothing is in flight.
    idle: Condvar,
    confirmed: AtomicU64,
    failed: AtomicU64,
    /// The worker takes no job while set ([`DiskCache::hold_sync`]).
    hold: std::sync::atomic::AtomicBool,
    /// Test-only: fail the n-th `fdatasync` from now (0: none).
    #[cfg(test)]
    fail_sync: std::sync::atomic::AtomicU32,
    /// Test-only: chunk paths whose file was `fdatasync`ed, in order.
    #[cfg(test)]
    data_syncs: Mutex<Vec<PathBuf>>,
    /// Test-only: every `fdatasync` of these chunk paths fails.
    #[cfg(test)]
    fail_paths: Mutex<Vec<PathBuf>>,
    /// Test-only: runs once, after a confirmation has chosen its jobs and
    /// before it syncs them.
    #[cfg(test)]
    before_sync: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Test-only: starting a sync thread fails.
    #[cfg(test)]
    fail_spawn: std::sync::atomic::AtomicBool,
}

/// What the first read of an unsynced entry found.
#[derive(Debug)]
enum SyncedRead {
    /// The entry is now `Synced`.
    Synced,
    /// Nothing was synced; read on, untrusted.
    Skip,
    /// The sync failed and the entry is gone.
    Dropped,
}

/// Counters of the background sync pass (tests, diagnostics).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SyncStats {
    /// Entries whose confirming `fdatasync` succeeded.
    pub confirmed: u64,
    /// Entries dropped because it failed.
    pub failed: u64,
    /// Descriptors waiting now.
    pub queued: usize,
}

/// Ends a batch's `in_flight` count on every exit, a panic included, so
/// [`DiskCache::sync_pass`] never waits for a batch that is gone.
struct BatchDone<'a>(&'a SyncCtx, usize);

impl Drop for BatchDone<'_> {
    fn drop(&mut self) {
        self.0.finish_batch(self.1);
    }
}

impl SyncCtx {
    fn path_for(&self, hash: &ChunkHash) -> PathBuf {
        chunk_path_in(&self.root, hash)
    }

    /// `fdatasync` a chunk's file; the one place every sync goes through.
    fn sync_file(&self, file: &fs::File, hash: &ChunkHash) -> std::io::Result<()> {
        #[cfg(test)]
        {
            self.data_syncs.lock().unwrap().push(self.path_for(hash));
            if self
                .fail_paths
                .lock()
                .unwrap()
                .contains(&self.path_for(hash))
            {
                return Err(std::io::Error::other("injected fdatasync failure (path)"));
            }
            let left = self.fail_sync.load(Ordering::Relaxed);
            if left > 0 {
                self.fail_sync.store(left - 1, Ordering::Relaxed);
                if left == 1 {
                    return Err(std::io::Error::other("injected fdatasync failure"));
                }
            }
        }
        #[cfg(not(test))]
        let _ = hash;
        file.sync_data()
    }

    /// Queue a descriptor for its confirming sync; the job comes back if
    /// the queue is full or closed.
    fn push(&self, job: SyncJob) -> Result<(), SyncJob> {
        let mut jobs = self.jobs.lock().unwrap();
        if jobs.closed || jobs.queue.len() >= SYNC_QUEUE_MAX {
            return Err(job);
        }
        jobs.queue.push_back(job);
        drop(jobs);
        self.wake.notify_one();
        Ok(())
    }

    /// Every queued job; with `block`, waits for one. Empty: nothing
    /// queued (or the queue closed). The worker honours the hold, a
    /// caller of [`DiskCache::sync_pass`] does not.
    fn next_batch(&self, block: bool, honour_hold: bool) -> Vec<SyncJob> {
        let mut jobs = self.jobs.lock().unwrap();
        loop {
            if jobs.closed {
                return Vec::new();
            }
            if !(honour_hold && self.hold.load(Ordering::Relaxed)) && !jobs.queue.is_empty() {
                let batch: Vec<SyncJob> = jobs.queue.drain(..).collect();
                jobs.in_flight += batch.len();
                return batch;
            }
            if !block {
                return Vec::new();
            }
            jobs = self.wake.wait(jobs).unwrap();
        }
    }

    #[cfg(test)]
    fn run_before_sync(&self) {
        let hook = self.before_sync.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
    }

    /// The queued job for entry `id` of `hash`, if still queued (not yet
    /// taken by the worker).
    fn take_job(&self, hash: &ChunkHash, id: u64) -> Option<SyncJob> {
        let mut jobs = self.jobs.lock().unwrap();
        let at = jobs
            .queue
            .iter()
            .position(|j| j.hash == *hash && j.id == id)?;
        jobs.queue.remove(at)
    }

    fn finish_batch(&self, n: usize) {
        let mut jobs = self.jobs.lock().unwrap();
        jobs.in_flight -= n;
        if jobs.queue.is_empty() && jobs.in_flight == 0 {
            self.idle.notify_all();
        }
    }

    /// Confirm a batch: every descriptor's own `fdatasync`, run together.
    /// One at a time they would each wait for their own device flush (on
    /// btrfs a log commit apiece), a rate far below what the fetches
    /// that queued them arrive at; together they share the flushes, as
    /// the inline syncs of concurrent fetches did. The batch is at most
    /// [`SYNC_QUEUE_MAX`] descriptors, so at most that many threads.
    fn confirm_batch(&self, jobs: Vec<SyncJob>) {
        let jobs: Vec<SyncJob> = {
            let st = self.state.lock().unwrap();
            jobs.into_iter()
                .filter(|job| {
                    st.entries
                        .get(&job.hash)
                        .is_some_and(|e| e.id == job.id && e.sync == Durability::Queued)
                })
                .collect()
        };
        if jobs.len() < 2 {
            for job in jobs {
                self.confirm(job);
            }
            return;
        }
        #[cfg(test)]
        self.run_before_sync();
        let results: Vec<std::io::Result<()>> = std::thread::scope(|scope| {
            let handles: Vec<_> = jobs
                .iter()
                .map(|job| {
                    #[cfg(test)]
                    if self.fail_spawn.load(Ordering::Relaxed) {
                        return None;
                    }
                    std::thread::Builder::new()
                        .spawn_scoped(scope, || self.sync_file(&job.file, &job.hash))
                        .ok()
                })
                .collect();
            // A thread the OS would not start syncs inline instead.
            jobs.iter()
                .zip(handles)
                .map(|(job, handle)| match handle {
                    Some(handle) => handle
                        .join()
                        .unwrap_or_else(|_| Err(std::io::Error::other("sync thread panicked"))),
                    None => self.sync_file(&job.file, &job.hash),
                })
                .collect()
        });
        for (job, result) in jobs.iter().zip(results) {
            match result {
                Ok(()) => {
                    let mut st = self.state.lock().unwrap();
                    if let Some(entry) = st
                        .entries
                        .get_mut(&job.hash)
                        .filter(|e| e.id == job.id && e.sync == Durability::Queued)
                    {
                        entry.sync = Durability::Synced;
                        self.confirmed.fetch_add(1, Ordering::Relaxed);
                    }
                }
                Err(error) => {
                    self.drop_failed(&job.hash, job.id, Durability::Queued, &job.file, &error)
                }
            }
        }
    }

    /// Confirm one entry's bytes with an `fdatasync` on the descriptor
    /// that wrote them (it was open before the first write, so every
    /// writeback error since is reported on it): success marks the entry
    /// `Synced`, an error drops it and its file.
    fn confirm(&self, job: SyncJob) {
        let ours = |st: &State| {
            st.entries
                .get(&job.hash)
                .is_some_and(|e| e.id == job.id && e.sync == Durability::Queued)
        };
        // Evicted, removed or rewritten meanwhile: nothing to confirm.
        if !ours(&self.state.lock().unwrap()) {
            return;
        }
        let result = self.sync_file(&job.file, &job.hash);
        let mut st = self.state.lock().unwrap();
        if !ours(&st) {
            return;
        }
        match result {
            Ok(()) => {
                if let Some(entry) = st.entries.get_mut(&job.hash) {
                    entry.sync = Durability::Synced;
                }
                self.confirmed.fetch_add(1, Ordering::Relaxed);
            }
            Err(error) => {
                drop(st);
                self.drop_failed(&job.hash, job.id, Durability::Queued, &job.file, &error);
            }
        }
    }

    /// A confirming `fdatasync` failed: the bytes may never have reached
    /// the device, so the entry (memory copy and file too) goes and the
    /// next reader refetches it. Only the entry `id` names, and only
    /// while it is still in the state `expect` the failing sync was for:
    /// one created again since is a different file, and one replaced by a
    /// synced commit (same id, `Synced`) no longer rests on the file that
    /// failed. The file is unlinked only if `file`, the descriptor that
    /// failed, is still what the path names and the cache is open.
    fn drop_failed(
        &self,
        hash: &ChunkHash,
        id: u64,
        expect: Durability,
        file: &fs::File,
        error: &std::io::Error,
    ) {
        let mut dropped = Vec::new();
        let mut st = self.state.lock().unwrap();
        let Some((state, _)) = st
            .entries
            .get(hash)
            .filter(|e| e.id == id && e.sync == expect)
            .map(|e| (e.state, ()))
        else {
            return;
        };
        if state == ChunkState::Dirty {
            // A Dirty entry may be the only copy of an acknowledged write
            // (a restore that could not sync it): keep it protected, but
            // untrusted, so the next read syncs and hashes it again.
            if let Some(entry) = st.entries.get_mut(hash) {
                entry.sync = Durability::Unsynced;
                entry.verified = false;
            }
            tracing::error!(?hash, %error, "fdatasync of a Dirty chunk failed; keeping it untrusted");
            return;
        }
        if let Some(entry) = st.entries.remove(hash) {
            st.used -= entry.size;
            st.note(*hash, Some(entry.state), None);
        }
        if let Some(bytes) = self.memory.get().and_then(|m| m.remove(hash)) {
            dropped.push(bytes);
        }
        let path = self.path_for(hash);
        if !self.jobs.lock().unwrap().closed && same_file(&path, file) {
            if let Err(unlink) = fs::remove_file(&path) {
                if unlink.kind() != std::io::ErrorKind::NotFound {
                    tracing::warn!(?hash, %unlink, "removing the unsynced chunk file failed");
                }
            }
        }
        self.failed.fetch_add(1, Ordering::Relaxed);
        tracing::error!(?hash, %error, "fdatasync of a cached chunk failed; entry dropped, to be refetched");
    }

    fn run(&self) {
        loop {
            let batch = self.next_batch(true, true);
            if batch.is_empty() {
                break;
            }
            let _done = BatchDone(self, batch.len());
            self.confirm_batch(batch);
        }
    }

    /// Run the queued jobs on this thread, then wait for any the worker
    /// has in flight.
    fn drain(&self) {
        loop {
            let batch = self.next_batch(false, false);
            if batch.is_empty() {
                break;
            }
            let _done = BatchDone(self, batch.len());
            self.confirm_batch(batch);
        }
        let mut jobs = self.jobs.lock().unwrap();
        while !jobs.closed && (!jobs.queue.is_empty() || jobs.in_flight > 0) {
            jobs = self.idle.wait(jobs).unwrap();
        }
    }
}

/// Whether `path` still names the file `file` is open on.
fn same_file(path: &Path, file: &fs::File) -> bool {
    use std::os::unix::fs::MetadataExt;
    match (fs::metadata(path), file.metadata()) {
        (Ok(a), Ok(b)) => a.dev() == b.dev() && a.ino() == b.ino(),
        _ => false,
    }
}

fn chunk_path_in(root: &Path, hash: &ChunkHash) -> PathBuf {
    let hex = hash.hex_ascii();
    let hex = std::str::from_utf8(&hex).expect("ascii");
    let mut path = PathBuf::with_capacity(root.as_os_str().len() + 72);
    path.push(root);
    path.push(&hex[0..2]);
    path.push(&hex[2..4]);
    path.push(hex);
    path
}

/// `EIO` on every Unix: the one errno a read reports for a damaged
/// medium, as opposed to a resource limit (`EMFILE`, `ENFILE`, `ENOMEM`)
/// or a permission that says nothing about the file's content.
const EIO: i32 = 5;

/// An error that says the file's content or medium is bad, so that
/// dropping the entry and refetching is right. Resource exhaustion under
/// load must not evict hot chunks and start a refetch storm.
fn is_damage(e: &std::io::Error) -> bool {
    e.kind() == std::io::ErrorKind::UnexpectedEof
        || e.kind() == std::io::ErrorKind::InvalidData
        || e.raw_os_error() == Some(EIO)
}

/// When a disk read re-verifies the chunk file it just read
/// (`--cache-verify`, `CONSTELLATION_CACHE_VERIFY`; plan 38 §2.3).
///
/// A chunk is always hashed **once**, while it streams in from the store
/// or a peer, before it is ever admitted; this only decides whether the
/// *local disk copy* is hashed again on every read afterwards.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CacheVerify {
    /// Verify once per file this process has not hashed yet — the
    /// in-flight hash covers a fetched chunk, and the first read of a
    /// file a restart found on disk covers that one. Later reads of a
    /// verified entry skip the hash.
    #[default]
    Admit,
    /// Hash every disk read, as before this knob existed. The `verified`
    /// bit is ignored; local corruption after admission is caught on the
    /// next read rather than on the next restart. Plan 38 also makes
    /// this mode disable zero-copy and passthrough, which by
    /// construction let the kernel serve the chunk file without the
    /// daemon seeing the bytes (Z3/Z4 wire that up).
    Always,
}

impl CacheVerify {
    pub fn as_str(self) -> &'static str {
        match self {
            CacheVerify::Admit => "admit",
            CacheVerify::Always => "always",
        }
    }

    /// Exactly the two names the CLI help, `docs/reference/configuration.md`
    /// and plan 38 §2.3 give, case- and whitespace-insensitive like
    /// `--cto`/`--locks`: an alias nobody documents is a value that works
    /// on one host and fails on the next.
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "admit" => Some(CacheVerify::Admit),
            "always" => Some(CacheVerify::Always),
            _ => None,
        }
    }
}

impl std::fmt::Display for CacheVerify {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug)]
struct State {
    entries: HashMap<ChunkHash, Entry>,
    /// Chunks whose file someone currently holds open, and how many
    /// holders ([`DiskCache::pin_open`]). Never persisted: a crash drops
    /// every open file descriptor with the process. Kept beside
    /// `entries` rather than as a third [`ChunkState`] because the two
    /// lifetimes are different things — a `Pinned` entry is an operator
    /// decision that survives restarts, this is "the kernel has a
    /// backing fd on it right now" (plan 38 §3(c)).
    open_pins: HashMap<ChunkHash, u32>,
    /// Chunks being made `Dirty` for a pending row that is not written
    /// yet, and by how many callers ([`DiskCache::begin_enrol`]): not
    /// evictable, and no upload's ack demotes them.
    enrolling: HashMap<ChunkHash, u32>,
    /// Chunks something outside the log names ([`DiskCache::name_chunk`]).
    named: HashMap<ChunkHash, Named>,
    /// The chunks named for a file rather than by a guard
    /// ([`DiskCache::keep_named`]).
    kept: HashMap<u64, Vec<ChunkHash>>,
    /// Living [`KeepUnseen`] guards.
    keep_unseen: u32,
    used: u64,
    clock: u64,
    digest: DigestLog,
    digest_limit: usize,
}

/// See [`DiskCache::name_chunk`].
#[derive(Debug, Default)]
struct Named {
    holders: u32,
    /// The proof of a named chunk that has no entry (it was evicted).
    proof: Option<HonourMs>,
}

/// See [`DiskCache::dirty_mark`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DirtyMark(u64, u32);

/// One [`DiskCache::named_chunks`] record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NamedStatus {
    pub hash: ChunkHash,
    /// `None`: not cached.
    pub state: Option<ChunkState>,
    pub proof: Option<HonourMs>,
}

/// Tells whether a proof is still good now ([`DiskCache::set_proof_judge`]).
type ProofJudge = Box<dyn Fn(HonourMs) -> bool + Send + Sync>;

/// Bound so a stalled consumer cannot grow the log without limit.
/// Past this the log collapses to [`DigestLog::Invalidated`] and the
/// next drain is a one-shot snapshot.
const MAX_DIGEST_LOG: usize = 65_536;
static SPILL_NONCE: AtomicU64 = AtomicU64::new(0);

/// Cache-owned temporary file used to receive a chunk incrementally.
///
/// The file lives under the cache root, so committing it can use an atomic
/// rename. Dropping an uncommitted spill removes it.
pub struct SpillFile {
    file: Option<fs::File>,
    path: PathBuf,
}

impl Write for SpillFile {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.file.as_mut().unwrap().write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.as_mut().unwrap().flush()
    }
}

impl Read for SpillFile {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.file.as_mut().unwrap().read(buf)
    }
}

impl Seek for SpillFile {
    fn seek(&mut self, pos: std::io::SeekFrom) -> std::io::Result<u64> {
        self.file.as_mut().unwrap().seek(pos)
    }
}

impl SpillFile {
    pub fn as_file(&self) -> &fs::File {
        self.file.as_ref().unwrap()
    }
}

impl Drop for SpillFile {
    fn drop(&mut self) {
        let _ = self.file.take();
        let _ = fs::remove_file(&self.path);
    }
}

#[derive(Debug)]
enum DigestLog {
    Incremental(Vec<DigestChange>),
    Invalidated,
}

impl Default for DigestLog {
    fn default() -> Self {
        Self::Incremental(Vec::new())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DigestChange {
    Add(ChunkHash),
    Remove(ChunkHash),
}

/// Drained cooperative-cache journal: hashes that became (or stopped
/// being) clean/pinned since the last drain. `rebuild` means the log
/// overflowed and `events` is an add-only snapshot of what is servable now.
#[derive(Debug, Default)]
pub struct DigestBatch {
    pub events: Vec<DigestChange>,
    pub rebuild: bool,
}

fn is_servable(state: ChunkState) -> bool {
    state != ChunkState::Dirty
}

impl Entry {
    /// A second commit or a state change of the same content.
    fn merge(&mut self, state: ChunkState) {
        let pinned = self.repin || state == ChunkState::Pinned || self.state == ChunkState::Pinned;
        self.state = merge_state(self.state, state);
        self.repin = pinned && self.state == ChunkState::Dirty;
        self.merges = self.merges.saturating_add(1);
    }
}

impl State {
    /// See [`DiskCache::demote_uploaded`].
    fn demote(&mut self, hash: &ChunkHash, mark: DirtyMark) -> bool {
        if self.enrolling.contains_key(hash) {
            return false;
        }
        let Some(entry) = self.entries.get_mut(hash) else {
            return false;
        };
        if entry.state != ChunkState::Dirty || DirtyMark(entry.id, entry.merges) != mark {
            return false;
        }
        let to = match std::mem::take(&mut entry.repin) {
            true => ChunkState::Pinned,
            false => ChunkState::Clean,
        };
        entry.state = to;
        self.note(*hash, Some(ChunkState::Dirty), Some(to));
        true
    }

    fn unname(&mut self, hash: &ChunkHash) {
        if let Some(named) = self.named.get_mut(hash) {
            named.holders -= 1;
            if named.holders == 0 {
                self.named.remove(hash);
            }
        }
    }

    /// Drop an eviction victim's entry; a named chunk keeps its proof.
    fn evict_entry(&mut self, hash: &ChunkHash) -> Option<Entry> {
        let entry = self.entries.remove(hash)?;
        if let Some(named) = self.named.get_mut(hash) {
            named.proof = entry.s3_proof;
        }
        Some(entry)
    }

    fn new(digest_limit: usize) -> Self {
        Self {
            entries: HashMap::new(),
            open_pins: HashMap::new(),
            enrolling: HashMap::new(),
            named: HashMap::new(),
            kept: HashMap::new(),
            keep_unseen: 0,
            used: 0,
            clock: 0,
            digest: DigestLog::default(),
            digest_limit,
        }
    }

    fn note(&mut self, hash: ChunkHash, was: Option<ChunkState>, now: Option<ChunkState>) {
        let was_s = was.is_some_and(is_servable);
        let now_s = now.is_some_and(is_servable);
        if was_s == now_s {
            return;
        }
        let DigestLog::Incremental(v) = &mut self.digest else {
            return;
        };
        v.push(if now_s {
            DigestChange::Add(hash)
        } else {
            DigestChange::Remove(hash)
        });
        if v.len() > self.digest_limit {
            self.digest = DigestLog::Invalidated;
        }
    }
}

/// One in-progress load of a chunk into memory, which concurrent readers
/// of the same chunk wait for instead of loading it again.
#[derive(Default)]
struct Flight {
    outcome: Mutex<Option<FlightOutcome>>,
    done: Condvar,
}

#[derive(Clone)]
enum FlightOutcome {
    /// The verified bytes, or `None`: absent (or corrupt, and dropped).
    Loaded(Option<Bytes>),
    /// The load failed (an I/O error, a panic): load it yourself.
    Failed,
}

impl Flight {
    fn wait(&self) -> FlightOutcome {
        let mut outcome = self.outcome.lock().unwrap();
        loop {
            if let Some(outcome) = &*outcome {
                return outcome.clone();
            }
            outcome = self.done.wait(outcome).unwrap();
        }
    }
}

/// The loading reader's registration: ends the flight (as failed, if
/// the load did not report an outcome — an error or a panic) when dropped.
struct FlightLead<'a> {
    flights: &'a Mutex<HashMap<ChunkHash, Arc<Flight>>>,
    hash: ChunkHash,
    flight: Arc<Flight>,
    outcome: Option<FlightOutcome>,
}

impl Drop for FlightLead<'_> {
    fn drop(&mut self) {
        self.flights.lock().unwrap().remove(&self.hash);
        *self.flight.outcome.lock().unwrap() =
            Some(self.outcome.take().unwrap_or(FlightOutcome::Failed));
        self.flight.done.notify_all();
    }
}

/// Disk-backed chunk cache with budget accounting.
pub struct DiskCache {
    root: PathBuf,
    budget: u64,
    addressing_key: Option<Box<[u8; 32]>>,
    state: Arc<Mutex<State>>,
    /// Verified contents in memory (see the module doc); `None`: off.
    memory: Option<Arc<MemCache>>,
    /// The background sync pass: queue, counters and what its worker
    /// shares with the cache.
    sync: Arc<SyncCtx>,
    /// [`SyncMode::Immediate`] chosen at open; [`Self::hold_sync`] turns
    /// it off so tests on a tmpfs temporary directory see the queue.
    immediate_sync: std::sync::atomic::AtomicBool,
    /// The pass's thread, started by the first queued descriptor and
    /// detached when the cache drops.
    sync_worker: Mutex<Option<std::thread::JoinHandle<()>>>,
    flights: Mutex<HashMap<ChunkHash, Arc<Flight>>>,
    verify: CacheVerify,
    /// Bytes read from chunk files by reads ([`Self::read_disk`],
    /// [`Self::get_range`]): the disk traffic a read costs.
    disk_read_bytes: AtomicU64,
    /// Directories whose link in their parent this process has already
    /// fsynced, so a later non-Clean commit into them syncs only the
    /// directory that received the rename.
    synced_dirs: Mutex<SyncedDirs>,
    /// Source of [`Entry::id`].
    next_entry_id: AtomicU64,
    /// Judges the proof of a named chunk that eviction looks at.
    proof_judge: std::sync::OnceLock<ProofJudge>,
    /// Someone renews the proofs of the named chunks.
    watched: std::sync::atomic::AtomicBool,
    /// See [`Self::watch_counts`].
    watch_counts: Mutex<(u64, u64)>,
    /// Test-only record of renames and directory fsyncs, in order.
    #[cfg(test)]
    fs_log: Mutex<Vec<FsOp>>,
    /// Test-only: fail the n-th directory fsync from now (0: none).
    #[cfg(test)]
    fail_dir_sync: std::sync::atomic::AtomicU32,
    /// Test-only: runs once between a commit's rename and its syncs.
    #[cfg(test)]
    after_rename: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

/// Which `<aa>` and `<aa>/<bb>` levels are known durable (see
/// [`DiskCache::sync_chunk_dirs`]), keyed by their hex name.
#[derive(Debug, Default)]
struct SyncedDirs {
    aa: HashSet<[u8; 2]>,
    bb: HashSet<[u8; 4]>,
}

#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
enum FsOp {
    Rename(PathBuf),
    SyncDir(PathBuf),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheUsage {
    pub used: u64,
    pub budget: u64,
    pub entries: usize,
    pub pinned: u64,
}

/// What [`DiskCache::resident`] knows about a cached chunk, for a caller
/// deciding whether it may hand the chunk *file* to someone else to read
/// instead of serving the bytes itself (plan 38 §3(c)'s passthrough
/// eligibility rule, which the engine owns: this is only the facts).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Resident {
    /// The chunk file's length on disk, as the accounting has it.
    pub len: u64,
    pub state: ChunkState,
    /// This process hashed these bytes (the `verified` bit, plan 38
    /// §2.3) and the file is known to have reached the device
    /// ([`Durability::Synced`]). A caller that lets someone else read the
    /// file without the daemon seeing the bytes must refuse an entry
    /// without it: nobody here has checked the copy a restart's directory
    /// scan found, and a `Clean` commit's bytes are not trusted until the
    /// background `fdatasync` confirms them.
    pub verified: bool,
}

/// A chunk file held open by someone outside the cache: while this guard
/// lives, eviction never chooses `hash` — exactly as it never chooses a
/// `Pinned` or `Dirty` entry (plan 38 §3(c)'s "pin while open").
///
/// Dropping it releases the pin, so the chunk becomes evictable again the
/// instant the last holder goes away; nothing about it is persisted,
/// because a crash drops every open descriptor anyway. It holds an
/// [`Arc`] of its cache, so a pin outliving the rest of the engine's
/// references cannot leave a dangling count.
pub struct OpenPin {
    cache: Arc<DiskCache>,
    hash: ChunkHash,
}

impl OpenPin {
    pub fn hash(&self) -> ChunkHash {
        self.hash
    }
}

impl std::fmt::Debug for OpenPin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenPin")
            .field("hash", &self.hash.to_hex())
            .finish()
    }
}

impl Drop for OpenPin {
    fn drop(&mut self) {
        let mut st = self.cache.state.lock().unwrap_or_else(|e| e.into_inner());
        if let std::collections::hash_map::Entry::Occupied(mut slot) = st.open_pins.entry(self.hash)
        {
            if *slot.get() <= 1 {
                slot.remove();
            } else {
                *slot.get_mut() -= 1;
            }
        }
    }
}

/// What a chunk is held for (see the constructors).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HoldKind {
    Enrol,
    Name,
}

/// [`DiskCache::begin_enrol`]'s or [`DiskCache::name_chunk`]'s claim on a
/// chunk, released when it is dropped. In memory only.
pub struct ChunkHold {
    cache: Arc<DiskCache>,
    hash: ChunkHash,
    kind: HoldKind,
}

impl ChunkHold {
    pub fn hash(&self) -> ChunkHash {
        self.hash
    }
}

impl std::fmt::Debug for ChunkHold {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChunkHold")
            .field("hash", &self.hash.to_hex())
            .field("kind", &self.kind)
            .finish()
    }
}

impl Drop for ChunkHold {
    fn drop(&mut self) {
        let mut st = self.cache.state.lock().unwrap_or_else(|e| e.into_inner());
        let st = &mut *st;
        match self.kind {
            HoldKind::Enrol => {
                let last = st.enrolling.get_mut(&self.hash).is_none_or(|count| {
                    *count -= 1;
                    *count == 0
                });
                if last {
                    st.enrolling.remove(&self.hash);
                }
            }
            HoldKind::Name => {
                st.unname(&self.hash);
            }
        }
    }
}

/// See [`DiskCache::keep_unseen`].
pub struct KeepUnseen(Arc<DiskCache>);

impl Drop for KeepUnseen {
    fn drop(&mut self) {
        let mut st = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
        st.keep_unseen -= 1;
    }
}

/// Result of [`DiskCache::prune_to`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PruneReport {
    pub freed_bytes: u64,
    pub freed_chunks: u64,
    pub used_bytes: u64,
    pub pinned_bytes: u64,
    pub dirty_bytes: u64,
    pub entries: u64,
}

/// The cache holds decrypted file contents: make its root private to the
/// owner (0o700). Best-effort — a filesystem without Unix permissions must not
/// make the cache unusable. This crate has no logger; the only report is
/// on stderr.
fn restrict_to_owner(root: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Err(error) = fs::set_permissions(root, fs::Permissions::from_mode(0o700)) {
            eprintln!(
                "warning: could not restrict cache directory {} to mode 0700: {error}",
                root.display()
            );
        }
    }
    #[cfg(not(unix))]
    let _ = root;
}

/// `bytes[start..end]`, clipped to the slice (empty past its end).
fn clip(bytes: &Bytes, start: usize, end: usize) -> Bytes {
    let end = end.min(bytes.len());
    bytes.slice(start.min(end)..end)
}

#[cfg(unix)]
fn read_exact_at(file: &fs::File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(file, buf, offset)
}

#[cfg(not(unix))]
fn read_exact_at(mut file: &fs::File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    file.seek(std::io::SeekFrom::Start(offset))?;
    file.read_exact(buf)
}

impl DiskCache {
    /// Open (or create) a cache directory and rebuild accounting from disk.
    pub fn open(root: impl Into<PathBuf>, budget: u64) -> Result<Self, CoreError> {
        Self::open_inner(root, budget, MAX_DIGEST_LOG, None)
    }

    /// Open an E2E cache whose decompressed entries use keyed identities.
    /// The key is needed locally because cache corruption must be detected
    /// before bytes are trusted or offered to a peer.
    pub fn open_keyed(
        root: impl Into<PathBuf>,
        budget: u64,
        addressing_key: [u8; 32],
    ) -> Result<Self, CoreError> {
        let key = Box::new(addressing_key);
        if region::lock(key.as_ptr(), key.len()).is_err() {
            eprintln!(
                "warning: could not mlock E2E cache verifier key; continuing in ordinary memory"
            );
        }
        Self::open_inner(root, budget, MAX_DIGEST_LOG, Some(key))
    }

    /// Alternate journal limit for deterministic tests and constrained
    /// deployments. The production constructor uses [`MAX_DIGEST_LOG`].
    pub fn open_with_digest_log_limit(
        root: impl Into<PathBuf>,
        budget: u64,
        digest_limit: usize,
    ) -> Result<Self, CoreError> {
        Self::open_inner(root, budget, digest_limit, None)
    }

    fn open_inner(
        root: impl Into<PathBuf>,
        budget: u64,
        digest_limit: usize,
        addressing_key: Option<Box<[u8; 32]>>,
    ) -> Result<Self, CoreError> {
        let root = root.into();
        fs::create_dir_all(&root)?;
        // The root's own link must survive a power loss before any chunk is
        // acknowledged under it. Every open, not only the one that created
        // it: an earlier open may have died before this sync, and an
        // existing directory proves nothing about durability (one fsync per
        // mount; only the immediate parent when several levels were made).
        let parent = match root.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        fs::File::open(parent)?.sync_all()?;
        restrict_to_owner(&root);
        let spill_dir = root.join(".spill");
        let _ = fs::remove_dir_all(&spill_dir);
        fs::create_dir_all(&spill_dir)?;
        let state = Arc::new(Mutex::new(State::new(digest_limit.max(1))));
        let sync = Arc::new(SyncCtx {
            state: Arc::clone(&state),
            memory: OnceLock::new(),
            root: root.clone(),
            jobs: Mutex::new(SyncJobs::default()),
            wake: Condvar::new(),
            idle: Condvar::new(),
            confirmed: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            hold: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            fail_sync: std::sync::atomic::AtomicU32::new(0),
            #[cfg(test)]
            data_syncs: Mutex::new(Vec::new()),
            #[cfg(test)]
            fail_paths: Mutex::new(Vec::new()),
            #[cfg(test)]
            before_sync: Mutex::new(None),
            #[cfg(test)]
            fail_spawn: std::sync::atomic::AtomicBool::new(false),
        });
        let root_for_mode = root.clone();
        let cache = Self {
            root,
            budget,
            addressing_key,
            state,
            memory: None,
            sync,
            immediate_sync: std::sync::atomic::AtomicBool::new(
                SyncMode::detect(&root_for_mode) == SyncMode::Immediate,
            ),
            sync_worker: Mutex::new(None),
            flights: Mutex::new(HashMap::new()),
            verify: CacheVerify::default(),
            disk_read_bytes: AtomicU64::new(0),
            synced_dirs: Mutex::new(SyncedDirs::default()),
            next_entry_id: AtomicU64::new(0),
            proof_judge: std::sync::OnceLock::new(),
            watched: std::sync::atomic::AtomicBool::new(false),
            watch_counts: Mutex::new((0, 0)),
            #[cfg(test)]
            fs_log: Mutex::new(Vec::new()),
            #[cfg(test)]
            fail_dir_sync: std::sync::atomic::AtomicU32::new(0),
            #[cfg(test)]
            after_rename: Mutex::new(None),
        };
        cache.rescan()?;
        Ok(cache)
    }

    /// Keep up to `budget` bytes of verified chunk contents in memory
    /// ([`crate::memcache`]); `0` leaves the memory tier off (every read
    /// loads and verifies the disk copy, as without it).
    pub fn with_memory_cache(mut self, budget: u64) -> Self {
        self.memory = (budget > 0).then(|| Arc::new(MemCache::new(budget)));
        if let Some(memory) = &self.memory {
            // Builder time: no commit has queued a job yet.
            let set = self.sync.memory.set(Arc::clone(memory));
            debug_assert!(set.is_ok(), "the memory tier is set once");
        }
        self
    }

    /// When a disk read re-hashes the file it read ([`CacheVerify`]).
    /// The default is [`CacheVerify::Admit`].
    pub fn with_verify(mut self, verify: CacheVerify) -> Self {
        self.verify = verify;
        self
    }

    /// The mode [`Self::with_verify`] set (`node.status`, diagnostics).
    pub fn verify_mode(&self) -> CacheVerify {
        self.verify
    }

    /// Whether `hash`'s disk entry has been hashed by this process
    /// (tests, diagnostics). `None`: no such entry.
    ///
    /// Public only because `engine`'s tests assert on it across the crate
    /// boundary; nothing in the running system reads the bit directly.
    /// The raw bit: it is set for a commit's in-flight hash even while the
    /// entry is not yet synced, unlike [`Resident::verified`].
    #[doc(hidden)]
    pub fn is_verified(&self, hash: &ChunkHash) -> Option<bool> {
        self.state
            .lock()
            .unwrap()
            .entries
            .get(hash)
            .map(|e| e.verified)
    }

    /// The memory tier's counters, if it is on.
    pub fn memory_stats(&self) -> Option<MemCacheStats> {
        self.memory.as_ref().map(|m| m.stats())
    }

    /// Whether `hash` is resident in the memory tier: a peek, which moves
    /// nothing — no hit or miss is counted and the entry is neither
    /// promoted nor made more recent, so asking cannot change what the
    /// tier keeps. Passthrough asks it at every open (plan 38 Z3c: a chunk
    /// held here is served faster by the daemon than by the kernel reading
    /// the chunk file), and tests and diagnostics use it too.
    pub fn in_memory(&self, hash: &ChunkHash) -> bool {
        self.memory.as_ref().is_some_and(|m| m.contains(hash))
    }

    /// Drop `hash`'s memory copy (its disk entry is going). Called under
    /// the state lock; the bytes go to `dropped`, freed after it.
    fn drop_memory(&self, hash: &ChunkHash, dropped: &mut Vec<Bytes>) {
        if let Some(bytes) = self.memory.as_ref().and_then(|m| m.remove(hash)) {
            dropped.push(bytes);
        }
    }

    fn rescan(&self) -> Result<(), CoreError> {
        let mut st = self.state.lock().unwrap();
        st.entries.clear();
        st.used = 0;
        for l1 in read_dirs(&self.root)? {
            for l2 in read_dirs(&l1)? {
                for f in read_files(&l2)? {
                    let name = f
                        .file_name()
                        .unwrap_or_default()
                        .to_string_lossy()
                        .to_string();
                    if name.ends_with(".tmp") {
                        let _ = fs::remove_file(&f); // startup cruft removal
                        continue;
                    }
                    let Some(hash) = ChunkHash::from_hex(&name) else {
                        continue;
                    };
                    let size = fs::metadata(&f)?.len();
                    st.used += size;
                    st.clock += 1;
                    let atime = st.clock;
                    st.entries.insert(
                        hash,
                        Entry {
                            size,
                            state: ChunkState::Clean,
                            atime,
                            // Found on disk: nobody in this process has
                            // hashed it, so the first read still does.
                            verified: false,
                            // Nobody in this process synced it: after a
                            // restart that says nothing about the device.
                            sync: Durability::Unsynced,
                            s3_proof: None,
                            seen_in_s3: false,
                            repin: false,
                            merges: 0,
                            id: self.next_entry_id.fetch_add(1, Ordering::Relaxed),
                            damage_logged: false,
                        },
                    );
                    st.note(hash, None, Some(ChunkState::Clean));
                }
            }
        }
        Ok(())
    }

    /// `<root>/ab/cd/abcd…`, built in one allocation (a lookup's path is
    /// on every cached read).
    fn path_for(&self, hash: &ChunkHash) -> PathBuf {
        chunk_path_in(&self.root, hash)
    }

    fn hash(&self, data: &[u8]) -> ChunkHash {
        self.addressing_key
            .as_ref()
            .map_or_else(|| ChunkHash::of(data), |key| ChunkHash::keyed(key, data))
    }

    pub fn usage(&self) -> CacheUsage {
        let st = self.state.lock().unwrap();
        CacheUsage {
            used: st.used,
            budget: self.budget,
            entries: st.entries.len(),
            pinned: st
                .entries
                .values()
                .filter(|entry| entry.state == ChunkState::Pinned)
                .map(|entry| entry.size)
                .sum(),
        }
    }

    /// Stable operator-facing snapshot of cache contents. Data bytes are
    /// deliberately not read: listing a TiB cache must remain metadata-only.
    pub fn entries(&self) -> Vec<(ChunkHash, u64, ChunkState)> {
        let st = self.state.lock().unwrap();
        let mut entries: Vec<_> = st
            .entries
            .iter()
            .map(|(hash, entry)| (*hash, entry.size, entry.state))
            .collect();
        entries.sort_by_key(|(hash, _, _)| hash.0);
        entries
    }

    pub fn dirty_bytes(&self) -> u64 {
        self.state
            .lock()
            .unwrap()
            .entries
            .values()
            .filter(|entry| entry.state == ChunkState::Dirty)
            .map(|entry| entry.size)
            .sum()
    }

    pub fn contains(&self, hash: &ChunkHash) -> bool {
        self.state.lock().unwrap().entries.contains_key(hash)
    }

    pub fn state_of(&self, hash: &ChunkHash) -> Option<ChunkState> {
        self.state
            .lock()
            .unwrap()
            .entries
            .get(hash)
            .map(|e| e.state)
    }

    /// [`Resident`] facts about `hash`'s disk entry; `None`: not resident.
    pub fn resident(&self, hash: &ChunkHash) -> Option<Resident> {
        self.state
            .lock()
            .unwrap()
            .entries
            .get(hash)
            .map(|e| Resident {
                len: e.size,
                state: e.state,
                verified: e.verified && e.sync == Durability::Synced,
            })
    }

    /// A new, already unlinked regular file in the cache directory: the
    /// filesystem every chunk file lives on, for a frontend's one-time
    /// check that its kernel accepts a file from there as a passthrough
    /// backing file (plan 38 Z3b). It never has a name a scan could see
    /// (a crash between the create and the unlink leaves a `.tmp` at the
    /// root, which no scan reads either; a process with the same id, as in
    /// a container, removes it here).
    pub fn probe_file(&self) -> std::io::Result<fs::File> {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let path = self
            .root
            .join(format!("passthrough-probe-{}-{n}.tmp", std::process::id()));
        let _ = fs::remove_file(&path);
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)?;
        let _ = fs::remove_file(&path);
        Ok(file)
    }

    /// Where `hash`'s chunk file is, so a caller that was granted an
    /// [`OpenPin`] can open it. Take the pin *first*: a pinned entry is
    /// never evicted, so the path cannot be unlinked between the two
    /// (the other order races with a prune).
    pub fn chunk_path(&self, hash: &ChunkHash) -> PathBuf {
        self.path_for(hash)
    }

    /// Hold `hash`'s chunk file against eviction for as long as the
    /// returned [`OpenPin`] lives (plan 38 §3(c)).
    ///
    /// `CoreError::NotCached` if the chunk is not resident — there is
    /// nothing to hand out, and the caller falls back to serving the
    /// bytes itself. The pin counts holders, so concurrent opens of the
    /// same chunk each take their own and the last one to drop releases
    /// it. Bumps the LRU position, because a passthrough open *is* a read
    /// of the whole chunk that the cache will never see again: without
    /// this the chunk would look untouched since before it was opened and
    /// be the first victim the moment the last handle closed.
    pub fn pin_open(self: &Arc<Self>, hash: &ChunkHash) -> Result<OpenPin, CoreError> {
        let mut st = self.state.lock().unwrap();
        if !st.entries.contains_key(hash) {
            return Err(CoreError::NotCached(hash.to_hex()));
        }
        st.clock += 1;
        let clock = st.clock;
        st.entries.get_mut(hash).unwrap().atime = clock;
        *st.open_pins.entry(*hash).or_insert(0) += 1;
        drop(st);
        Ok(OpenPin {
            cache: Arc::clone(self),
            hash: *hash,
        })
    }

    /// Keep `hash` in the cache while the returned [`OpenPin`] lives, as
    /// [`Self::pin_open`] does, whether or not it is resident now: a chunk
    /// inserted later is covered from then on. For a row outside the
    /// pending table that names the chunk and may still need its bytes. It
    /// is not a read: the LRU position stays.
    pub fn hold(self: &Arc<Self>, hash: &ChunkHash) -> OpenPin {
        *self
            .state
            .lock()
            .unwrap()
            .open_pins
            .entry(*hash)
            .or_insert(0) += 1;
        OpenPin {
            cache: Arc::clone(self),
            hash: *hash,
        }
    }

    /// While the guard lives, no copy is evicted that may be the only one:
    /// one this process has neither read from S3 nor proven there. For a row
    /// that needs chunks which cannot be named yet; [`Self::hold`] keeps
    /// those that can.
    pub fn keep_unseen(self: &Arc<Self>) -> KeepUnseen {
        self.state.lock().unwrap().keep_unseen += 1;
        KeepUnseen(Arc::clone(self))
    }

    /// The bytes of `hash` came from S3. The caller says so: a commit cannot
    /// tell a peer's bytes from these.
    pub fn saw_in_s3(&self, hash: &ChunkHash) {
        if let Some(entry) = self.state.lock().unwrap().entries.get_mut(hash) {
            entry.seen_in_s3 = true;
        }
    }

    /// Announce that the caller makes `hash` `Dirty` ([`Self::insert`],
    /// [`Self::make_dirty`]) and then writes a pending row for it. Until
    /// the guard goes the entry stays: it is not evicted, and
    /// [`Self::demote_uploaded`] leaves it. Whoever drops the guard looks at
    /// the rows afterwards and demotes the entry if there is none.
    pub fn begin_enrol(self: &Arc<Self>, hash: &ChunkHash) -> ChunkHold {
        *self
            .state
            .lock()
            .unwrap()
            .enrolling
            .entry(*hash)
            .or_insert(0) += 1;
        ChunkHold {
            cache: Arc::clone(self),
            hash: *hash,
            kind: HoldKind::Enrol,
        }
    }

    /// Something that is not in the log names `hash` (an open write
    /// session, a scratch file): bucket GC does not know that the chunk is
    /// needed. While a guard lives, the entry is evictable only as long as
    /// its proof is good ([`Self::set_proof_judge`]), and the proof outlives
    /// the entry ([`Self::named_chunks`]), so that whoever renews proofs can
    /// go on watching the evicted chunk in S3.
    pub fn name_chunk(self: &Arc<Self>, hash: &ChunkHash) -> ChunkHold {
        self.state
            .lock()
            .unwrap()
            .named
            .entry(*hash)
            .or_default()
            .holders += 1;
        ChunkHold {
            cache: Arc::clone(self),
            hash: *hash,
            kind: HoldKind::Name,
        }
    }

    /// Name `hashes` for the file `owner`, in place of what was named for
    /// it, until the next call. For a file that outlives every guard, whoever
    /// removes it: the views of one node share this cache. No hashes: it is
    /// gone.
    pub fn keep_named(&self, owner: u64, hashes: Vec<ChunkHash>) {
        let mut st = self.state.lock().unwrap();
        for hash in &hashes {
            st.named.entry(*hash).or_default().holders += 1;
        }
        let old = if hashes.is_empty() {
            st.kept.remove(&owner)
        } else {
            st.kept.insert(owner, hashes)
        };
        for hash in old.unwrap_or_default() {
            st.unname(&hash);
        }
    }

    /// Every chunk [`Self::name_chunk`] or [`Self::keep_named`] names.
    pub fn named_chunks(&self) -> Vec<NamedStatus> {
        let st = self.state.lock().unwrap();
        st.named
            .iter()
            .map(|(hash, named)| {
                let entry = st.entries.get(hash);
                NamedStatus {
                    hash: *hash,
                    state: entry.map(|e| e.state),
                    proof: entry.map_or(named.proof, |e| e.s3_proof),
                }
            })
            .collect()
    }

    /// Something names `hash`, and there is no copy of it here.
    pub fn lacks_named(&self, hash: &ChunkHash) -> bool {
        let st = self.state.lock().unwrap();
        st.named.contains_key(hash) && !st.entries.contains_key(hash)
    }

    /// How to tell whether a proof is still good; the first caller wins.
    /// Without it no named chunk is evictable.
    pub fn set_proof_judge(&self, judge: impl Fn(HonourMs) -> bool + Send + Sync + 'static) {
        let _ = self.proof_judge.set(Box::new(judge));
    }

    /// Whether the caller is to renew the named chunks' proofs from now on:
    /// nobody does yet.
    pub fn begin_watch(&self) -> bool {
        !self.watched.swap(true, Ordering::SeqCst)
    }

    /// Of the named chunks, at the watcher's last round: how many neither the
    /// cache nor S3 had, and how many more it could not renew. For status.
    pub fn watch_counts(&self) -> (u64, u64) {
        *self.watch_counts.lock().unwrap()
    }

    pub fn note_watch(&self, lost: u64, unrenewed: u64) {
        *self.watch_counts.lock().unwrap() = (lost, unrenewed);
    }

    /// The watcher died: the next chunk that is named starts another.
    pub fn abandon_watch(&self) {
        self.watched.store(false, Ordering::SeqCst);
    }

    /// The watcher saw no named chunk and wants to stop. `false`: one was
    /// named meanwhile, and it must go on.
    pub fn end_watch(&self) -> bool {
        // Under the lock a chunk is named under, so that a chunk named
        // after this finds no watcher and starts one.
        let st = self.state.lock().unwrap();
        if st.named.is_empty() {
            self.watched.store(false, Ordering::SeqCst);
            self.note_watch(0, 0);
            return true;
        }
        false
    }

    fn proof_is_good(&self, proof: Option<HonourMs>) -> bool {
        match (proof, self.proof_judge.get()) {
            (Some(asked), Some(judge)) => judge(asked),
            _ => false,
        }
    }

    /// [`OpenPin`]s over every chunk (`node.status`'s `cache.open_pins`).
    pub fn open_pin_total(&self) -> u64 {
        self.state
            .lock()
            .unwrap()
            .open_pins
            .values()
            .map(|n| u64::from(*n))
            .sum()
    }

    /// How many [`OpenPin`]s `hash` currently has (tests, diagnostics).
    pub fn open_pin_count(&self, hash: &ChunkHash) -> u32 {
        self.state
            .lock()
            .unwrap()
            .open_pins
            .get(hash)
            .copied()
            .unwrap_or(0)
    }

    /// Read a chunk, bumping its LRU position. Verifies the hash; corrupt
    /// files are removed and reported as absent (caller refetches).
    ///
    /// A copy of the memory tier's verified bytes when resident; a miss
    /// is not admitted (this is the path of uploads, peer serving and
    /// pins, which would only crowd reads out of memory: reads use
    /// [`Self::get_shared`]).
    pub fn get(&self, hash: &ChunkHash) -> Result<Option<Vec<u8>>, CoreError> {
        if let Some(bytes) = self.memory.as_ref().and_then(|m| m.get(hash)) {
            return Ok(Some(bytes.to_vec()));
        }
        self.get_disk(hash)
    }

    /// Read a chunk for a file read: shared, verified bytes. A resident
    /// copy is served from memory (no disk read, no hash); otherwise the
    /// disk copy is loaded and verified once — concurrent readers of the
    /// same chunk wait for that one load — and admitted to memory. Absent
    /// or corrupt (dropped) chunks are `None`, exactly like [`Self::get`].
    pub fn get_shared(&self, hash: &ChunkHash) -> Result<Option<Bytes>, CoreError> {
        let Some(memory) = &self.memory else {
            return Ok(self.get_disk(hash)?.map(Bytes::from));
        };
        if let Some(bytes) = memory.get(hash) {
            return Ok(Some(bytes));
        }
        if !self.contains(hash) {
            // Cold: nothing to load or wait for.
            return Ok(None);
        }
        let flight = {
            let mut flights = self.flights.lock().unwrap();
            match flights.get(hash) {
                Some(flight) => Err(flight.clone()),
                None => {
                    let flight = Arc::new(Flight::default());
                    flights.insert(*hash, flight.clone());
                    Ok(flight)
                }
            }
        };
        let flight = match flight {
            Ok(flight) => flight,
            Err(leader) => {
                memory.note_coalesced();
                return match leader.wait() {
                    FlightOutcome::Loaded(bytes) => Ok(bytes),
                    FlightOutcome::Failed => self.load_shared(memory, hash),
                };
            }
        };
        let mut lead = FlightLead {
            flights: &self.flights,
            hash: *hash,
            flight,
            outcome: None,
        };
        // A load that finished between the miss above and this flight's
        // registration has admitted the chunk already.
        if let Some(bytes) = memory.get(hash) {
            lead.outcome = Some(FlightOutcome::Loaded(Some(bytes.clone())));
            return Ok(Some(bytes));
        }
        let loaded = self.load_shared(memory, hash)?;
        lead.outcome = Some(FlightOutcome::Loaded(loaded.clone()));
        Ok(loaded)
    }

    /// Bytes `[start, end)` of a chunk for a file read, clipped to the
    /// chunk's length (`None`: absent or corrupt, as [`Self::get_shared`]).
    ///
    /// A resident copy is sliced. An entry this process has already
    /// hashed, under [`CacheVerify::Admit`], that the memory tier would
    /// refuse (larger than its `max_entry`, or the tier off) is read from
    /// its file for just that range: it would otherwise be read and
    /// copied whole for every read of a few KiB. A chunk the tier would
    /// keep still loads whole and is admitted, so what is resident (and
    /// what passthrough and zero-copy reads then decide on) is as before.
    /// Anything else — an entry the
    /// startup scan found, an entry whose `fdatasync` is not confirmed yet,
    /// [`CacheVerify::Always`], a file that is gone or short — takes the whole-chunk path of [`Self::get_shared`], whose
    /// check is unchanged and which marks the entry verified, so the
    /// reads after it are ranges.
    pub fn get_range(
        &self,
        hash: &ChunkHash,
        start: usize,
        end: usize,
    ) -> Result<Option<Bytes>, CoreError> {
        if let Some(bytes) = self.memory.as_ref().and_then(|m| m.get(hash)) {
            return Ok(Some(clip(&bytes, start, end)));
        }
        if self.verify == CacheVerify::Admit {
            if let Some(bytes) = self.read_verified_range(hash, start, end)? {
                return Ok(Some(bytes));
            }
        }
        Ok(self.get_shared(hash)?.map(|b| clip(&b, start, end)))
    }

    /// The range read of [`Self::get_range`]: `None` unless the entry is
    /// verified, too large for the memory tier (or the tier is off), and
    /// its file holds the whole range.
    fn read_verified_range(
        &self,
        hash: &ChunkHash,
        start: usize,
        end: usize,
    ) -> Result<Option<Bytes>, CoreError> {
        let (size, id) = {
            let mut st = self.state.lock().unwrap();
            st.clock += 1;
            let clock = st.clock;
            match st.entries.get_mut(hash) {
                Some(entry)
                    if entry.verified
                        && entry.sync == Durability::Synced
                        && !self.memory.as_ref().is_some_and(|m| m.admits(entry.size)) =>
                {
                    entry.atime = clock;
                    (entry.size, entry.id)
                }
                _ => return Ok(None),
            }
        };
        // Clip to the accounted length: a longer file is not read past it.
        let end = end.min(usize::try_from(size).unwrap_or(usize::MAX));
        let Some(len) = end.checked_sub(start).filter(|n| *n > 0) else {
            return Ok(Some(Bytes::new()));
        };
        let file = match fs::File::open(self.path_for(hash)) {
            Ok(file) => file,
            // Gone or replaced meanwhile: the whole-chunk path sorts out
            // whether the entry still exists.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => {
                if is_damage(&e) {
                    self.drop_unreadable(hash, id, "open failed");
                }
                return Err(e.into());
            }
        };
        let mut buf = vec![0u8; len];
        match read_exact_at(&file, &mut buf, start as u64) {
            Ok(()) => {}
            // The entry is verified and accounted at `size`, and the range
            // lies within it: a file that ends inside is damaged.
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                self.drop_unreadable(hash, id, "file shorter than accounted");
                return Err(CoreError::WrongLength {
                    hash: hash.to_hex(),
                    expected: size,
                    // A diagnostic only: 0 if the stat itself fails.
                    actual: file.metadata().map_or(0, |m| m.len()),
                });
            }
            Err(e) => {
                if is_damage(&e) {
                    self.drop_unreadable(hash, id, "read failed");
                }
                return Err(e.into());
            }
        }
        self.disk_read_bytes
            .fetch_add(len as u64, Ordering::Relaxed);
        Ok(Some(Bytes::from(buf)))
    }

    /// A verified entry's file is damaged (shorter or longer than
    /// accounted, or a read said so): drop the entry (memory and disk, as
    /// [`Self::remove`] does for a bad hash) so the caller refetches it.
    /// `id` is the entry the failed read saw: an entry created again
    /// since is a different file and is left alone.
    ///
    /// Only `Dirty` stays, with an error log (once per entry): it may be
    /// the only copy until it is uploaded, and the upload pass hashes the
    /// file and sorts it out. `Pinned` is dropped like `Clean`: it is
    /// never the only copy (a pin is set on a `Clean` entry or on a chunk
    /// fetched from a peer or S3, and a `Dirty` entry becomes `Clean`,
    /// not `Pinned`, once uploaded), and keeping a damaged one would fail
    /// every read of it, and nothing would repair it, until a restart.
    fn drop_unreadable(&self, hash: &ChunkHash, id: u64, why: &str) {
        let mut dropped = Vec::new();
        let mut st = self.state.lock().unwrap();
        let Some(entry) = st.entries.get_mut(hash).filter(|e| e.id == id) else {
            return;
        };
        if entry.state == ChunkState::Dirty {
            if !std::mem::replace(&mut entry.damage_logged, true) {
                tracing::error!(
                    ?hash,
                    why,
                    "cached chunk unreadable; keeping it, it is not uploaded yet"
                );
            }
            return;
        }
        if let Some(e) = st.entries.remove(hash) {
            st.used -= e.size;
            st.note(*hash, Some(e.state), None);
        }
        self.drop_memory(hash, &mut dropped);
        if let Err(error) = fs::remove_file(self.path_for(hash)) {
            if error.kind() != std::io::ErrorKind::NotFound {
                tracing::warn!(?hash, %error, "removing the damaged chunk file failed");
            }
        }
        tracing::warn!(
            ?hash,
            why,
            "cached chunk unreadable; dropped, to be refetched"
        );
    }

    /// Bytes chunk files have been read for, by reads (tests, diagnostics).
    pub fn disk_bytes_read(&self) -> u64 {
        self.disk_read_bytes.load(Ordering::Relaxed)
    }

    /// Load and verify the disk copy, and admit it to memory if its disk
    /// entry is still there (checked under the state lock, which every
    /// removal holds while it drops the memory copy: an entry removed
    /// meanwhile is not resurrected in memory).
    fn load_shared(&self, memory: &MemCache, hash: &ChunkHash) -> Result<Option<Bytes>, CoreError> {
        let Some(data) = self.get_disk(hash)? else {
            return Ok(None);
        };
        memory.note_miss();
        let bytes = Bytes::from(data);
        let evicted = {
            let st = self.state.lock().unwrap();
            if st.entries.contains_key(hash) {
                memory.insert(*hash, bytes.clone())
            } else {
                Vec::new()
            }
        };
        drop(evicted);
        Ok(Some(bytes))
    }

    /// Admit bytes this process has already verified — the `Bytes` a
    /// store or peer fetch holds after [`Self::commit_spill`], hashed in
    /// flight on their way into the spill file — to the memory tier.
    ///
    /// The point is the I/O it does *not* do: without this the first
    /// read of a just-fetched chunk goes through [`Self::load_shared`],
    /// which reads the whole file back and hashes it a second time (plan
    /// 38 §2.3, change 1). Only admitted if the disk entry is still
    /// there, checked under the state lock exactly as `load_shared`
    /// does, so a chunk removed between the fetch and here is not
    /// resurrected in memory.
    ///
    /// A no-op with the memory tier off, and (like every admission)
    /// for a chunk too large for the budget or already resident. Debug
    /// builds assert the bytes really are `hash`'s.
    pub fn admit_verified(&self, hash: &ChunkHash, bytes: Bytes) {
        debug_assert_eq!(&self.hash(&bytes), hash);
        let Some(memory) = &self.memory else {
            return;
        };
        let evicted = {
            let st = self.state.lock().unwrap();
            if st.entries.contains_key(hash) {
                memory.insert(*hash, bytes)
            } else {
                Vec::new()
            }
        };
        drop(evicted);
    }

    /// Read a chunk whose bytes are about to leave this node for shared
    /// storage, hashing it even where [`CacheVerify::Admit`] would trust
    /// the entry.
    ///
    /// `admit`'s trade (plan 38 §2.3) is that local corruption after
    /// admission reaches a *reader*, who finds the hash wrong and
    /// refetches: what is in the bucket is still right. Publishing those
    /// bytes is a different class of damage — `chunk/<H>` would hold
    /// content that is not `H`, every node's in-flight check would refuse
    /// it from then on, and `ChunkPutMode::Create`'s "already exists is a
    /// dedup hit" means a node holding the correct bytes never overwrites
    /// it. So the uploader pays one blake3 pass — next to a zstd encode
    /// and an S3 PUT, which it is not measurable against — and a corrupt
    /// local copy is dropped here instead, putting the row back on the
    /// "not in the cache" path it took before this knob existed.
    ///
    /// A resident memory copy is used but hashed too: under `admit` it may
    /// itself have come from a disk read that skipped the hash
    /// ([`Self::load_shared`]), so trusting it would leave the same hole.
    pub fn get_verified(&self, hash: &ChunkHash) -> Result<Option<Vec<u8>>, CoreError> {
        if let Some(bytes) = self.memory.as_ref().and_then(|m| m.get(hash)) {
            if &self.hash(&bytes) == hash {
                return Ok(Some(bytes.to_vec()));
            }
            // Rotted in memory (or admitted from a disk copy that had
            // already rotted): drop it under the state lock, as every
            // other memory removal does, and fall through to the disk
            // copy — which the forced read below hashes as well, so a
            // corrupt file is dropped and reported absent.
            let dropped = {
                let _st = self.state.lock().unwrap();
                self.memory.as_ref().and_then(|m| m.remove(hash))
            };
            drop(dropped);
        }
        self.read_disk(hash, true)
    }

    /// [`Self::get`] from the disk copy only.
    ///
    /// The blake3 pass is skipped for an entry this process has already
    /// hashed, unless [`CacheVerify::Always`] is in force (plan 38 §2.3,
    /// change 2); an unverified one — a file the startup scan found — is
    /// hashed here and marked, so a restart costs one hash per file and
    /// not one per read.
    fn get_disk(&self, hash: &ChunkHash) -> Result<Option<Vec<u8>>, CoreError> {
        self.read_disk(hash, false)
    }

    /// [`Self::get_disk`], with `force_verify` for the callers that must
    /// not trust the `verified` bit ([`Self::get_verified`]).
    fn read_disk(
        &self,
        hash: &ChunkHash,
        force_verify: bool,
    ) -> Result<Option<Vec<u8>>, CoreError> {
        let (verified, mut sync, size, id) = {
            let mut st = self.state.lock().unwrap();
            if !st.entries.contains_key(hash) {
                return Ok(None);
            }
            st.clock += 1;
            let clock = st.clock;
            let entry = st.entries.get_mut(hash).unwrap();
            entry.atime = clock;
            (entry.verified, entry.sync, entry.size, entry.id)
        };
        let path = self.path_for(hash);
        if sync == Durability::Unsynced && !force_verify {
            // A scanned file (or one the full sync queue turned away):
            // sync first and hash after, so the hash reads what the device
            // holds or the sync reports why it cannot. A caller that
            // forces the hash anyway trusts nothing and needs no sync.
            match self.sync_unsynced(hash, id, &path) {
                SyncedRead::Synced => sync = Durability::Synced,
                SyncedRead::Skip => {}
                SyncedRead::Dropped => return Ok(None),
            }
        }
        let data = loop {
            match fs::read(&path) {
                Ok(d) => break d,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    // An entry's file appears and disappears only under the
                    // state lock (see `commit_spill`, `unlink_absent`), so
                    // re-check there: the entry this read saw may have been
                    // evicted and re-inserted meanwhile, and forgetting the
                    // new entry would orphan its file — a pending chunk the
                    // uploader then reports as lost.
                    let st = self.state.lock().unwrap();
                    if !st.entries.contains_key(hash) {
                        return Ok(None);
                    }
                    if path.exists() {
                        continue;
                    }
                    drop(st);
                    // Present in the accounting but gone from disk:
                    // something outside the cache removed it.
                    self.forget(hash);
                    return Ok(None);
                }
                Err(e) => {
                    if verified && is_damage(&e) {
                        self.drop_unreadable(hash, id, "read failed");
                    }
                    return Err(e.into());
                }
            }
        };
        // Trusted only once the bytes are known to be on the device: an
        // unconfirmed `Clean` commit is hashed on every read.
        let trusted = verified && sync == Durability::Synced;
        let hashed = force_verify || self.verify == CacheVerify::Always || !trusted;
        // Where no hash follows, the length is the only check left: a
        // file that changed length since it was verified (cut short, or
        // grown) must not be served, nor admitted to memory.
        let len = data.len() as u64;
        if !hashed && len != size {
            self.drop_unreadable(hash, id, "file length differs from accounted");
            return Err(CoreError::WrongLength {
                hash: hash.to_hex(),
                expected: size,
                actual: len,
            });
        }
        self.disk_read_bytes
            .fetch_add(data.len() as u64, Ordering::Relaxed);
        if hashed {
            if &self.hash(&data) != hash {
                // Corrupt local copy: drop it, let the caller refetch.
                self.remove(hash)?;
                return Ok(None);
            }
            // Hashed here: later reads under `Admit` need not. Only if
            // the entry is still the one this read saw — an eviction and
            // re-insert in between has already marked its own — and only
            // if the sync came before the hash: a hash taken ahead of the
            // sync proves nothing about what the device was given.
            if sync == Durability::Synced {
                if let Some(entry) = self
                    .state
                    .lock()
                    .unwrap()
                    .entries
                    .get_mut(hash)
                    .filter(|e| e.id == id)
                {
                    entry.verified = true;
                }
            }
        }
        Ok(Some(data))
    }

    /// The first read of an [`Durability::Unsynced`] entry: `fdatasync`
    /// a reopened descriptor, before the read hashes. An error drops the
    /// entry (the caller refetches) and is counted and logged.
    fn sync_unsynced(&self, hash: &ChunkHash, id: u64, path: &Path) -> SyncedRead {
        let file = match fs::File::open(path) {
            Ok(file) => file,
            // Gone: the read below sorts out whether the entry is.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return SyncedRead::Skip,
            Err(e) => {
                tracing::warn!(?hash, error = %e, "could not open a chunk to sync it; reading it untrusted");
                return SyncedRead::Skip;
            }
        };
        #[cfg(test)]
        self.sync.run_before_sync();
        match self.sync.sync_file(&file, hash) {
            Ok(()) => {
                let mut st = self.state.lock().unwrap();
                match st.entries.get_mut(hash).filter(|e| e.id == id) {
                    Some(entry) => {
                        entry.sync = Durability::Synced;
                        SyncedRead::Synced
                    }
                    // Replaced meanwhile: that entry earned its own.
                    None => SyncedRead::Skip,
                }
            }
            Err(error) => {
                self.sync
                    .drop_failed(hash, id, Durability::Unsynced, &file, &error);
                SyncedRead::Dropped
            }
        }
    }

    /// Begin receiving a chunk into cache-owned storage.
    pub fn begin_spill(&self) -> Result<SpillFile, CoreError> {
        let nonce = SPILL_NONCE.fetch_add(1, Ordering::Relaxed);
        let path = self
            .root
            .join(".spill")
            .join(format!("{}-{nonce}", std::process::id()));
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)?;
        Ok(SpillFile {
            file: Some(file),
            path,
        })
    }

    /// Commit a fully written and externally verified spill into the cache.
    ///
    /// Accounting and eviction match [`Self::insert`]. If another fetch won
    /// the same-hash race, its entry is retained and this spill is discarded.
    pub fn commit_spill(
        &self,
        hash: &ChunkHash,
        mut spill: SpillFile,
        state: ChunkState,
    ) -> Result<(), CoreError> {
        self.commit_spill_in(hash, &mut spill, state, true)
    }

    /// [`Self::commit_spill`] for a fetch: with `read`, the spill's bytes
    /// are read first and returned, and a cache with no room for them
    /// ([`CoreError::CacheFull`]: what is left is Dirty or pinned) is no
    /// error. A fetch must serve what it fetched whether or not it can
    /// keep it, and must not count on reading it back from the cache:
    /// under pressure the entry it just committed is the one the next
    /// insert evicts. Either way every read of an uncached chunk failed
    /// with `EIO` while the cache was full of writes waiting to upload.
    pub fn commit_spill_read(
        &self,
        hash: &ChunkHash,
        mut spill: SpillFile,
        state: ChunkState,
        read: bool,
    ) -> Result<Option<Vec<u8>>, CoreError> {
        let bytes = if read {
            let file = spill.file.as_mut().unwrap();
            file.flush()?;
            Some(fs::read(&spill.path)?)
        } else {
            None
        };
        match self.commit_spill_in(hash, &mut spill, state, true) {
            Ok(()) | Err(CoreError::CacheFull { .. }) => Ok(bytes),
            Err(error) => Err(error),
        }
    }

    fn commit_spill_in(
        &self,
        hash: &ChunkHash,
        spill: &mut SpillFile,
        state: ChunkState,
        durable: bool,
    ) -> Result<(), CoreError> {
        let file = spill.file.as_mut().unwrap();
        file.flush()?;
        // Only an entry that is, or becomes, Dirty or Pinned is synced
        // here. A Clean one is a copy of S3 or of a peer: the fetch path
        // does not wait for the device, and the entry stays untrusted
        // until the background pass confirms the descriptor that wrote it.
        if state != ChunkState::Clean {
            self.sync.sync_file(file, hash)?;
        }
        let size = file.metadata()?.len();
        let path = self.path_for(hash);
        fs::create_dir_all(path.parent().unwrap())?;
        let kept = spill
            .file
            .take()
            .filter(|_| state == ChunkState::Clean && !self.immediate_sync.load(Ordering::Relaxed));

        let mut dropped = Vec::new();
        let created_id;
        let victims = {
            let mut st = self.state.lock().unwrap();
            if let Some(old_size) = st.entries.get(hash).map(|e| e.size) {
                // Our spill is synced exactly when `state != Clean`: it
                // then replaces an entry whose file is not (a Clean copy
                // still waiting for its confirmation), so the row the
                // caller is about to write never rests on the unsynced
                // file. The rename is atomic: a failure leaves the old
                // file and entry as they were.
                let replace = state != ChunkState::Clean
                    && st
                        .entries
                        .get(hash)
                        .is_some_and(|e| e.sync != Durability::Synced);
                if replace {
                    fs::rename(&spill.path, &path)?;
                    #[cfg(test)]
                    self.fs_log.lock().unwrap().push(FsOp::Rename(path.clone()));
                }
                let entry = st.entries.get_mut(hash).expect("checked above");
                let old = entry.state;
                entry.merge(state);
                let now = entry.state;
                if replace {
                    entry.size = size;
                    entry.sync = Durability::Synced;
                    entry.verified = true;
                    entry.damage_logged = false;
                    st.used = st.used.saturating_sub(old_size).saturating_add(size);
                }
                st.note(*hash, Some(old), Some(now));
                drop(st);
                // The winner of the race may not have synced its rename
                // yet, or the entry may have come in Clean, which never
                // does: this caller is about to write a row for it.
                return self.sync_if_durable(state, durable, &path);
            }
            let victims = self.plan_eviction(&mut st, size)?;
            for (victim, _) in &victims {
                st.note(*victim, Some(ChunkState::Clean), None);
                self.drop_memory(victim, &mut dropped);
            }
            st.used += size;
            st.clock += 1;
            let atime = st.clock;
            let created = self.next_entry_id.fetch_add(1, Ordering::Relaxed);
            created_id = created;
            // What S3 holds does not depend on this copy.
            let named_proof = st.named.get(hash).and_then(|named| named.proof);
            st.entries.insert(
                *hash,
                Entry {
                    size,
                    state,
                    atime,
                    // The caller hashed these bytes (the fetch does it in
                    // flight, `insert` against the data it was handed).
                    verified: true,
                    // A Clean entry starts queued: the worker takes the
                    // state lock before it looks at the entry, so it
                    // cannot see it earlier.
                    sync: if kept.is_some() {
                        Durability::Queued
                    } else {
                        Durability::Synced
                    },
                    s3_proof: named_proof,
                    seen_in_s3: false,
                    repin: false,
                    merges: 0,
                    id: created,
                    damage_logged: false,
                },
            );
            st.note(*hash, None, Some(state));
            if let Err(error) = fs::rename(&spill.path, &path) {
                if let Some(entry) = st.entries.remove(hash) {
                    st.used -= entry.size;
                    st.note(*hash, Some(entry.state), None);
                }
                return Err(error.into());
            }
            #[cfg(test)]
            self.fs_log.lock().unwrap().push(FsOp::Rename(path.clone()));
            if let Some(file) = kept {
                let job = SyncJob {
                    hash: *hash,
                    id: created,
                    file,
                };
                if !self.enqueue_sync(job) {
                    // Full queue: the descriptor is closed and the entry
                    // stays untrusted until a read syncs it.
                    if let Some(entry) = st.entries.get_mut(hash) {
                        entry.sync = Durability::Unsynced;
                        entry.verified = false;
                    }
                }
            }
            victims
        };

        self.unlink_absent(&victims);
        #[cfg(test)]
        {
            let hook = self.after_rename.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
        }
        if let Err(error) = self.sync_if_durable(state, durable, &path) {
            self.undo_unsynced_commit(hash, created_id, state, &path);
            return Err(error);
        }
        Ok(())
    }

    /// Hand a writer descriptor to the background pass, starting its
    /// thread on first use. `false`: queue full or no thread, and the
    /// descriptor is dropped.
    fn enqueue_sync(&self, job: SyncJob) -> bool {
        {
            let mut worker = self.sync_worker.lock().unwrap();
            if worker.is_none() {
                let ctx = Arc::clone(&self.sync);
                match std::thread::Builder::new()
                    .name("cache-sync".to_string())
                    .spawn(move || ctx.run())
                {
                    Ok(handle) => *worker = Some(handle),
                    Err(error) => {
                        tracing::warn!(%error, "could not start the cache sync thread; entries stay untrusted");
                        return false;
                    }
                }
            }
        }
        self.sync.push(job).is_ok()
    }

    /// Run the background confirmations that are queued, and wait for
    /// the ones in flight: when it returns, every entry committed before
    /// the call is `Synced`, dropped, or was turned away by a full
    /// queue. For tests and an orderly shutdown; the worker does the same
    /// on its own.
    pub fn sync_pass(&self) {
        self.sync.drain();
    }

    /// Stop (or resume) the background worker taking jobs, so a test can
    /// look at the cache between a commit and its confirmation.
    /// [`Self::sync_pass`] still runs them. Holding also turns the
    /// tmpfs mode off for good (a test's temporary directory is often
    /// tmpfs); releasing the hold does not bring it back.
    #[doc(hidden)]
    pub fn hold_sync(&self, hold: bool) {
        self.sync.hold.store(hold, Ordering::Relaxed);
        if hold {
            self.immediate_sync.store(false, Ordering::Relaxed);
        }
        if !hold {
            self.sync.wake.notify_all();
        }
    }

    /// The background pass's counters.
    pub fn sync_stats(&self) -> SyncStats {
        SyncStats {
            confirmed: self.sync.confirmed.load(Ordering::Relaxed),
            failed: self.sync.failed.load(Ordering::Relaxed),
            queued: self.sync.jobs.lock().unwrap().queue.len(),
        }
    }

    /// Whether `hash`'s file is known to have reached the device (tests,
    /// diagnostics). `None`: no such entry.
    #[doc(hidden)]
    pub fn is_synced(&self, hash: &ChunkHash) -> Option<bool> {
        self.state
            .lock()
            .unwrap()
            .entries
            .get(hash)
            .map(|e| e.sync == Durability::Synced)
    }

    /// The caller of a commit whose directory sync failed gets an error
    /// and writes no row, so the entry nobody owes an upload for is
    /// dropped, unless another commit merged into it since the rename:
    /// that one returned `Ok` and may already have a row naming the chunk,
    /// so the entry and its file stay.
    fn undo_unsynced_commit(&self, hash: &ChunkHash, id: u64, state: ChunkState, path: &Path) {
        let mut dropped = Vec::new();
        let mut st = self.state.lock().unwrap();
        let ours = st
            .entries
            .get(hash)
            .is_some_and(|e| e.id == id && e.merges == 0 && e.state == state);
        if !ours {
            tracing::error!(?hash, path = %path.display(), "directory sync failed but the entry changed since the rename (merged into, re-created or re-stated); keeping it");
            return;
        }
        if let Some(entry) = st.entries.remove(hash) {
            st.used -= entry.size;
            st.note(*hash, Some(entry.state), None);
        }
        self.drop_memory(hash, &mut dropped);
        match fs::remove_file(path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                tracing::warn!(?hash, path = %path.display(), %error, "removing the unsynced chunk file failed");
            }
        }
    }

    /// A commit that leaves a chunk Dirty or Pinned is what a pending row
    /// and an acknowledged write rest on, so its file name must survive a
    /// power loss before the caller goes on to write the row. The data
    /// was fdatasynced; the rename (and any directory created for it) was
    /// not, and on btrfs waits for the next transaction commit, while
    /// ext4 and xfs persist it only if some later fsync happens to force
    /// the journal. A Clean commit is refetchable and syncs nothing.
    fn sync_if_durable(
        &self,
        state: ChunkState,
        durable: bool,
        path: &Path,
    ) -> Result<(), CoreError> {
        if state == ChunkState::Clean || !durable {
            return Ok(());
        }
        self.sync_chunk_dirs(path)
    }

    /// fsync `<root>/<aa>/<bb>` (it received the rename), then `<aa>` and
    /// the root when this process has not yet synced the link that made
    /// `<bb>` and `<aa>` reachable. Created-but-unsynced levels are
    /// found through the in-memory set, so a Clean commit that created a
    /// directory is covered by the first non-Clean one after it, and a
    /// restart starts with an empty set (one extra pass per directory).
    fn sync_chunk_dirs(&self, path: &Path) -> Result<(), CoreError> {
        let bb_dir = path.parent().expect("chunk path has <aa>/<bb> parents");
        let aa_dir = bb_dir.parent().expect("chunk path has an <aa> parent");
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .map(str::as_bytes)
            .filter(|n| n.len() >= 4)
            .expect("chunk file names are hex");
        let aa_key = [name[0], name[1]];
        let bb_key = [name[0], name[1], name[2], name[3]];
        self.sync_dir(bb_dir)?;
        let (aa_known, bb_known) = {
            let synced = self.synced_dirs.lock().unwrap();
            (synced.aa.contains(&aa_key), synced.bb.contains(&bb_key))
        };
        if bb_known {
            return Ok(());
        }
        self.sync_dir(aa_dir)?;
        if !aa_known {
            self.sync_dir(&self.root)?;
        }
        let mut synced = self.synced_dirs.lock().unwrap();
        synced.aa.insert(aa_key);
        synced.bb.insert(bb_key);
        Ok(())
    }

    fn sync_dir(&self, dir: &Path) -> Result<(), CoreError> {
        #[cfg(test)]
        {
            self.fs_log
                .lock()
                .unwrap()
                .push(FsOp::SyncDir(dir.to_path_buf()));
            let left = self.fail_dir_sync.load(Ordering::Relaxed);
            if left > 0 {
                self.fail_dir_sync.store(left - 1, Ordering::Relaxed);
                if left == 1 {
                    return Err(std::io::Error::other("injected directory fsync failure").into());
                }
            }
        }
        fs::File::open(dir)?.sync_all()?;
        Ok(())
    }

    /// Insert a chunk: evicts clean LRU entries to make room, fails with
    /// `CacheFull` (never partial state) if non-evictable content leaves
    /// no room.
    ///
    /// The bytes go to a private spill file first and are published by
    /// [`Self::commit_spill`], which creates the entry and renames the file
    /// into place under one lock hold. An entry is therefore never visible
    /// before its file: a concurrent insert of the same hash (two files
    /// with the same content, which the write path dedups) returns only
    /// once the bytes are on disk, and a concurrent `get` can never see
    /// the entry without its file and forget it. Reserving the entry first
    /// and writing afterwards allowed exactly that, and a forgotten dirty
    /// entry is a pending upload whose chunk is "missing from the local
    /// cache" although its file is right there.
    pub fn insert(
        &self,
        hash: &ChunkHash,
        data: &[u8],
        state: ChunkState,
    ) -> Result<(), CoreError> {
        self.insert_in(hash, data, state, true)
    }

    /// [`Self::insert`] for content whose durability rests on something
    /// other than this file (a tree node: it is rebuilt from the pack
    /// upload, and no commit names it before that), so a Dirty or Pinned
    /// state keeps its non-evictability but pays no directory fsync.
    pub fn insert_recoverable(
        &self,
        hash: &ChunkHash,
        data: &[u8],
        state: ChunkState,
    ) -> Result<(), CoreError> {
        self.insert_in(hash, data, state, false)
    }

    fn insert_in(
        &self,
        hash: &ChunkHash,
        data: &[u8],
        state: ChunkState,
        durable: bool,
    ) -> Result<(), CoreError> {
        debug_assert_eq!(&self.hash(data), hash);
        {
            let mut st = self.state.lock().unwrap();
            // A Dirty insert onto an entry that is not synced writes and
            // syncs its own copy (`commit_spill_in` replaces the file):
            // the row this caller writes next must not rest on bytes only
            // the page cache has. A Pinned one promotes the entry and lets
            // the background pass confirm it.
            let needs_own_copy =
                |e: &Entry| state == ChunkState::Dirty && e.sync != Durability::Synced;
            if st.entries.get(hash).is_some_and(|e| !needs_own_copy(e)) {
                let entry = st.entries.get_mut(hash).expect("checked above");
                let old = entry.state;
                entry.merge(state);
                let now = entry.state;
                st.note(*hash, Some(old), Some(now));
                if now == ChunkState::Pinned {
                    self.confirm_promoted(&mut st, hash);
                }
                drop(st);
                // See `commit_spill_in`: the entry's rename may not be
                // durable, and a row is about to name it.
                return self.sync_if_durable(state, durable, &self.path_for(hash));
            }
        }
        let mut spill = self.begin_spill()?;
        spill.write_all(data)?;
        self.commit_spill_in(hash, &mut spill, state, durable)
    }

    /// Change a chunk's state (e.g. dirty -> clean after upload).
    ///
    /// A change to `Dirty` of an entry that is not synced syncs it first,
    /// inline (no production caller makes a Dirty entry this way; the
    /// writers insert it), and `false` means that sync failed and the
    /// state is unchanged. A change to `Pinned` leaves the confirmation
    /// to the background pass.
    pub fn set_state(&self, hash: &ChunkHash, state: ChunkState) -> bool {
        let mut st = self.state.lock().unwrap();
        self.set_state_locked(&mut st, hash, state)
    }

    /// Make the resident copy of `hash` `Dirty` for a pending row the caller
    /// is about to write (under [`Self::begin_enrol`]). `Ok(false)`: no copy
    /// is resident. On `Ok(true)` the bytes are on the device: a copy whose
    /// background sync has not finished is written again, as
    /// [`Self::insert`] does it.
    pub fn make_dirty(&self, hash: &ChunkHash) -> Result<bool, CoreError> {
        {
            let mut st = self.state.lock().unwrap();
            let Some(entry) = st.entries.get_mut(hash) else {
                return Ok(false);
            };
            if entry.sync == Durability::Synced {
                let old = entry.state;
                entry.merge(ChunkState::Dirty);
                st.note(*hash, Some(old), Some(ChunkState::Dirty));
                drop(st);
                // A Clean commit does not sync its rename.
                self.sync_if_durable(ChunkState::Dirty, true, &self.path_for(hash))?;
                return Ok(true);
            }
        }
        match self.get_verified(hash)? {
            Some(data) => self.insert(hash, &data, ChunkState::Dirty).map(|()| true),
            None => Ok(false),
        }
    }

    /// Which commit or change to `Dirty` of `hash` was the last one: read it
    /// before looking for pending rows, then pass it to
    /// [`Self::demote_uploaded`]. `None` during an enrolment
    /// ([`Self::begin_enrol`]): its row may be written right after that look,
    /// and whoever enrols looks again afterwards.
    pub fn dirty_mark(&self, hash: &ChunkHash) -> Option<DirtyMark> {
        let st = self.state.lock().unwrap();
        if st.enrolling.contains_key(hash) {
            return None;
        }
        st.entries.get(hash).map(|e| DirtyMark(e.id, e.merges))
    }

    /// `hash` has no pending row (left): a `Dirty` entry becomes evictable,
    /// or `Pinned` again if it was. Nothing changes if the entry was made
    /// `Dirty` once more since `mark`, or if someone is enrolling it: that
    /// one's row, or its own demotion, follows.
    pub fn demote_uploaded(&self, hash: &ChunkHash, mark: DirtyMark) -> bool {
        self.state.lock().unwrap().demote(hash, mark)
    }

    /// Change a chunk's state only if it is `from` now. Pin and unpin
    /// use it so they never overwrite `Dirty`: a chunk leaves `Dirty`
    /// only through an upload ack ([`Self::set_state`] by the uploader).
    pub fn set_state_if(&self, hash: &ChunkHash, from: ChunkState, to: ChunkState) -> bool {
        let mut st = self.state.lock().unwrap();
        // Unpinned while it is Dirty: its upload leaves it Clean.
        if (from, to) == (ChunkState::Pinned, ChunkState::Clean) {
            if let Some(entry) = st.entries.get_mut(hash) {
                if entry.state == ChunkState::Dirty {
                    return std::mem::take(&mut entry.repin);
                }
            }
        }
        if !st.entries.get(hash).is_some_and(|e| e.state == from) {
            return false;
        }
        self.set_state_locked(&mut st, hash, to)
    }

    fn set_state_locked(&self, st: &mut State, hash: &ChunkHash, state: ChunkState) -> bool {
        let Some(entry) = st.entries.get(hash) else {
            return false;
        };
        if state == ChunkState::Dirty && entry.sync != Durability::Synced {
            if let Err(error) = self.make_durable(st, hash) {
                tracing::error!(?hash, %error, "could not sync a chunk before marking it Dirty");
                return false;
            }
        }
        let Some(entry) = st.entries.get_mut(hash) else {
            return false;
        };
        let old = entry.state;
        entry.state = state;
        entry.repin = state == ChunkState::Dirty && (entry.repin || old == ChunkState::Pinned);
        st.note(*hash, Some(old), Some(state));
        if state == ChunkState::Pinned {
            self.confirm_promoted(st, hash);
        }
        true
    }

    /// Sync `hash`'s file now, on a reopened descriptor, and its
    /// directories; the entry is `Synced` on success. Under the state
    /// lock: for the rare caller that cannot wait for the pass.
    fn make_durable(&self, st: &mut State, hash: &ChunkHash) -> Result<(), CoreError> {
        let path = self.path_for(hash);
        let queued = st
            .entries
            .get(hash)
            .filter(|e| e.sync == Durability::Queued)
            .map(|e| e.id);
        match queued {
            // The writer's own descriptor holds the writeback errors since
            // the write: a reopened one may find them already reported to
            // the worker's sync. Take that job and sync it here; if the
            // worker has it in flight, say so and let the caller retry.
            Some(id) => {
                let job = self.sync.take_job(hash, id).ok_or_else(|| {
                    std::io::Error::other("the entry's confirmation is in flight")
                })?;
                if let Err(error) = self.sync.sync_file(&job.file, hash) {
                    if let Some(entry) = st.entries.get_mut(hash) {
                        entry.sync = Durability::Unsynced;
                        entry.verified = false;
                    }
                    return Err(error.into());
                }
            }
            None => {
                let file = fs::File::open(&path)?;
                self.sync.sync_file(&file, hash)?;
            }
        }
        self.sync_chunk_dirs(&path)?;
        if let Some(entry) = st.entries.get_mut(hash) {
            entry.sync = Durability::Synced;
        }
        Ok(())
    }

    /// An entry just became `Pinned` (the offline-read promise): make
    /// sure the background pass will confirm it. A queued entry already
    /// has its descriptor in the queue; an unsynced one gets a reopened
    /// descriptor, and is hashed again after that sync, as a scanned file
    /// is. With no room or no file it stays untrusted, and the next disk
    /// read syncs it.
    fn confirm_promoted(&self, st: &mut State, hash: &ChunkHash) {
        let Some(entry) = st.entries.get_mut(hash) else {
            return;
        };
        if entry.sync != Durability::Unsynced {
            return;
        }
        let Ok(file) = fs::File::open(self.path_for(hash)) else {
            return;
        };
        let id = entry.id;
        entry.sync = Durability::Queued;
        entry.verified = false;
        if !self.enqueue_sync(SyncJob {
            hash: *hash,
            id,
            file,
        }) {
            if let Some(entry) = st.entries.get_mut(hash) {
                entry.sync = Durability::Unsynced;
            }
        }
    }

    /// Record that S3 holds `hash` and that GC had not condemned it, as a
    /// request sent at `asked` or later answered (see `Entry::s3_proof` for
    /// who may say so). Keeps the newer of two proofs. `false`: no such
    /// entry, and nothing names the chunk ([`Self::name_chunk`]).
    pub fn prove_in_s3(&self, hash: &ChunkHash, asked: HonourMs) -> bool {
        let mut st = self.state.lock().unwrap();
        let st = &mut *st;
        let proof = match (st.entries.get_mut(hash), st.named.get_mut(hash)) {
            (Some(entry), _) => &mut entry.s3_proof,
            (None, Some(named)) => &mut named.proof,
            (None, None) => return false,
        };
        *proof = (*proof).max(Some(asked));
        true
    }

    /// The stamp of the last proof that S3 holds `hash`, if its entry is
    /// `Clean` or `Pinned`. The caller judges its age, and must also find no
    /// pending row for the hash before it skips an upload.
    pub fn s3_proof(&self, hash: &ChunkHash) -> Option<HonourMs> {
        self.state
            .lock()
            .unwrap()
            .entries
            .get(hash)
            .filter(|e| matches!(e.state, ChunkState::Clean | ChunkState::Pinned))
            .and_then(|e| e.s3_proof)
    }

    /// The stamp of the last proof that S3 holds `hash`, whatever became of
    /// this copy since: also of a `Dirty` entry, and of a named chunk that
    /// was evicted. For whoever only asks about S3 (a row about to leave the
    /// node); a write that wants to skip an upload asks [`Self::s3_proof`].
    pub fn last_s3_proof(&self, hash: &ChunkHash) -> Option<HonourMs> {
        let st = self.state.lock().unwrap();
        let entry = st.entries.get(hash).and_then(|e| e.s3_proof);
        entry.max(st.named.get(hash).and_then(|n| n.proof))
    }

    /// Whether `hash` has a proof of any age ([`Self::s3_proof`]). For tests
    /// and reports: never a reason to skip an upload.
    pub fn s3_backed(&self, hash: &ChunkHash) -> bool {
        self.s3_proof(hash).is_some()
    }

    /// Make every proof `by_ms` older, as if that much time had passed.
    #[doc(hidden)]
    pub fn age_s3_proofs(&self, by_ms: i64) {
        let mut st = self.state.lock().unwrap();
        let st = &mut *st;
        let entries = st.entries.values_mut().map(|e| &mut e.s3_proof);
        for proof in entries.chain(st.named.values_mut().map(|n| &mut n.proof)) {
            *proof = proof.map(|p| HonourMs(p.0.saturating_sub(by_ms)));
        }
    }

    /// At open, before anything reads or serves: re-mark as `Dirty` every
    /// cached chunk in `pending`, the hashes the journal still owes S3.
    /// The startup scan makes every file `Clean`, which would let the
    /// evictor drop a pending chunk and a peer be served it. Returns how
    /// many entries changed.
    pub fn restore_dirty(&self, pending: impl IntoIterator<Item = ChunkHash>) -> usize {
        let mut st = self.state.lock().unwrap();
        let mut changed = 0;
        for hash in pending {
            let Some((old, sync)) = st.entries.get(&hash).map(|e| (e.state, e.sync)) else {
                continue;
            };
            if old == ChunkState::Dirty {
                continue;
            }
            // Synced when its row was enrolled, before the restart: the
            // scan cannot know that, the journal does. A live commit still
            // waiting for its pass is no restart: sync it for real.
            // A failed sync must not leave a chunk with a pending row
            // evictable: it becomes Dirty all the same, untrusted, and its
            // next read syncs and hashes it again.
            let synced = sync != Durability::Queued
                || match self.make_durable(&mut st, &hash) {
                    Ok(()) => true,
                    Err(error) => {
                        tracing::error!(?hash, %error, "could not sync a pending chunk; keeping it Dirty and untrusted");
                        false
                    }
                };
            let Some(entry) = st.entries.get_mut(&hash) else {
                continue;
            };
            if synced {
                entry.sync = Durability::Synced;
            }
            entry.state = ChunkState::Dirty;
            st.note(hash, Some(old), Some(ChunkState::Dirty));
            changed += 1;
        }
        changed
    }

    /// Remove a chunk from cache and disk (and memory).
    ///
    /// Unconditional: `Pinned`, `Dirty` and open-pinned
    /// ([`Self::pin_open`]) entries go too. This is the caller saying
    /// "this chunk must not be here" (a corrupt copy, the conformance
    /// kit's `evict` hook), not eviction choosing a victim — the
    /// non-evictable states are only about the latter. A holder's open
    /// descriptor keeps reading the unlinked file, as any open file does.
    pub fn remove(&self, hash: &ChunkHash) -> Result<(), CoreError> {
        let mut dropped = Vec::new();
        let mut st = self.state.lock().unwrap();
        if let Some(e) = st.entries.remove(hash) {
            st.used -= e.size;
            st.note(*hash, Some(e.state), None);
        }
        self.drop_memory(hash, &mut dropped);
        match fs::remove_file(self.path_for(hash)) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    /// Delete evicted victims' files, each only if its hash has not been
    /// re-inserted since the eviction dropped its entry. Files appear only
    /// by a rename under the state lock, so checking and unlinking under
    /// it cannot delete a re-inserted chunk's fresh file (an unconditional
    /// unlink after the lock was released could, leaving a dirty entry
    /// without its bytes). One short lock hold per victim keeps a large
    /// prune from stalling readers.
    fn unlink_absent(&self, victims: &[(ChunkHash, u64)]) {
        for (victim, _) in victims {
            let st = self.state.lock().unwrap();
            if !st.entries.contains_key(victim) {
                let _ = fs::remove_file(self.path_for(victim));
            }
        }
    }

    /// Drop clean LRU chunks until `used <= target_used`, or until nothing
    /// clean remains. Pinned and dirty entries are never removed.
    ///
    /// Best-effort: if non-evictable content already exceeds `target_used`,
    /// every clean chunk is still freed and the report reflects what is
    /// left. Digest remove events are recorded for cooperative-cache
    /// republish.
    pub fn prune_to(&self, target_used: u64) -> Result<PruneReport, CoreError> {
        let mut dropped = Vec::new();
        let (victims, report) = {
            let mut st = self.state.lock().unwrap();
            let before = st.used;
            let need = st.used.saturating_sub(target_used);
            let clean = self.clean_by_recency(&st);
            let mut freed = 0u64;
            let mut victims = Vec::new();
            for (h, sz, _) in clean {
                if freed >= need {
                    break;
                }
                freed += sz;
                victims.push((h, sz));
            }
            for (h, sz) in &victims {
                st.evict_entry(h);
                st.used -= sz;
                st.note(*h, Some(ChunkState::Clean), None);
                self.drop_memory(h, &mut dropped);
            }
            let pinned: u64 = st
                .entries
                .values()
                .filter(|e| e.state == ChunkState::Pinned)
                .map(|e| e.size)
                .sum();
            let dirty: u64 = st
                .entries
                .values()
                .filter(|e| e.state == ChunkState::Dirty)
                .map(|e| e.size)
                .sum();
            let report = PruneReport {
                freed_bytes: before - st.used,
                freed_chunks: victims.len() as u64,
                used_bytes: st.used,
                pinned_bytes: pinned,
                dirty_bytes: dirty,
                entries: st.entries.len() as u64,
            };
            (victims, report)
        };
        self.unlink_absent(&victims);
        Ok(report)
    }

    /// Clean entries, least recently used first. A chunk resident in the
    /// memory tier counts as more recent than any that is not: its reads are
    /// served from memory and so never bump its disk `atime`, and it is by
    /// construction among the most recently read (the memory budget is a
    /// small fraction of the disk's).
    ///
    /// A chunk whose file someone holds open ([`DiskCache::pin_open`]) is not
    /// a candidate at all, exactly as a `Pinned` or `Dirty` one is not: this
    /// is the one filter every eviction path shares ([`DiskCache::prune_to`]
    /// and [`plan_eviction`] both select through it), so "pin while open"
    /// (plan 38 §3(c)) is enforced in one place and the cache's `used`
    /// accounting keeps covering every byte that is still on disk. Neither
    /// is one that is being enrolled ([`DiskCache::begin_enrol`]), nor a
    /// named one without a good proof ([`DiskCache::name_chunk`]), nor one
    /// that may be the only copy while someone keeps those
    /// ([`DiskCache::keep_unseen`]).
    fn clean_by_recency(&self, st: &State) -> Vec<(ChunkHash, u64, u64)> {
        let memory = self.memory.as_deref();
        let mut clean: Vec<(ChunkHash, u64, u64, bool)> = st
            .entries
            .iter()
            .filter(|(h, e)| {
                e.state == ChunkState::Clean
                    && !st.open_pins.contains_key(*h)
                    && !st.enrolling.contains_key(*h)
                    && (!st.named.contains_key(*h) || self.proof_is_good(e.s3_proof))
                    && (st.keep_unseen == 0 || e.seen_in_s3 || e.s3_proof.is_some())
            })
            .map(|(h, e)| (*h, e.size, e.atime, memory.is_some_and(|m| m.contains(h))))
            .collect();
        clean.sort_by_key(|(_, _, atime, resident)| (*resident, *atime));
        clean
            .into_iter()
            .map(|(h, size, atime, _)| (h, size, atime))
            .collect()
    }

    /// Pick clean LRU victims to fit `size`; error if impossible.
    fn plan_eviction(&self, st: &mut State, size: u64) -> Result<Vec<(ChunkHash, u64)>, CoreError> {
        if st.used + size <= self.budget {
            return Ok(Vec::new());
        }
        let need = st.used + size - self.budget;
        let clean = self.clean_by_recency(st);
        let mut freed = 0u64;
        let mut victims = Vec::new();
        for (h, sz, _) in clean {
            if freed >= need {
                break;
            }
            freed += sz;
            victims.push((h, sz));
        }
        if freed < need {
            return Err(CoreError::CacheFull {
                needed: size,
                available: self.budget.saturating_sub(st.used - freed),
            });
        }
        for (h, sz) in &victims {
            st.evict_entry(h);
            st.used -= sz;
        }
        Ok(victims)
    }

    fn forget(&self, hash: &ChunkHash) {
        let mut dropped = Vec::new();
        let mut st = self.state.lock().unwrap();
        if let Some(e) = st.entries.remove(hash) {
            st.used -= e.size;
            st.note(*hash, Some(e.state), None);
        }
        self.drop_memory(hash, &mut dropped);
    }

    /// Read a chunk only if it is clean or pinned. Dirty (unpublished)
    /// chunks are never served to peers.
    pub fn get_servable(&self, hash: &ChunkHash) -> Result<Option<Vec<u8>>, CoreError> {
        if self.state_of(hash) == Some(ChunkState::Dirty) {
            return Ok(None);
        }
        self.get(hash)
    }

    /// Hashes of clean/pinned chunks. Prefer [`Self::take_digest_events`]
    /// on the publish path: this clones the whole set under the lock.
    pub fn servable_hashes(&self) -> Vec<ChunkHash> {
        let st = self.state.lock().unwrap();
        st.entries
            .iter()
            .filter(|(_, e)| is_servable(e.state))
            .map(|(h, _)| *h)
            .collect()
    }

    /// Drain membership changes for the cooperative-cache publisher.
    /// Cheap in the common case: only hashes that became or stopped
    /// being servable since the last drain. Overflow collapses to a
    /// one-shot snapshot (`rebuild`).
    pub fn take_digest_events(&self) -> DigestBatch {
        let mut st = self.state.lock().unwrap();
        match std::mem::replace(&mut st.digest, DigestLog::Incremental(Vec::new())) {
            DigestLog::Incremental(events) => DigestBatch {
                events,
                rebuild: false,
            },
            DigestLog::Invalidated => DigestBatch {
                events: st
                    .entries
                    .iter()
                    .filter(|(_, e)| is_servable(e.state))
                    .map(|(h, _)| DigestChange::Add(*h))
                    .collect(),
                rebuild: true,
            },
        }
    }

    /// All chunks currently in `Dirty` state (needing upload).
    pub fn dirty_chunks(&self) -> Vec<ChunkHash> {
        let st = self.state.lock().unwrap();
        st.entries
            .iter()
            .filter(|(_, e)| e.state == ChunkState::Dirty)
            .map(|(h, _)| *h)
            .collect()
    }
}

impl Drop for DiskCache {
    fn drop(&mut self) {
        // Close the queue. The worker is not joined: it holds no reference
        // to the cache, and an `fdatasync` behind a large write backlog can
        // take longer than a daemon's shutdown may wait. Entries it has
        // not confirmed are rescanned as unsynced at the next open.
        self.sync.jobs.lock().unwrap().closed = true;
        self.sync.wake.notify_all();
        self.sync.idle.notify_all();
        drop(self.sync_worker.lock().unwrap().take());
        if let Some(key) = &mut self.addressing_key {
            let _ = unsafe { region::unlock(key.as_ptr(), key.len()) };
            key.zeroize();
        }
    }
}

fn merge_state(old: ChunkState, new: ChunkState) -> ChunkState {
    use ChunkState::*;
    match (old, new) {
        // Dirty wins until uploaded; pin beats clean.
        (Dirty, _) | (_, Dirty) => Dirty,
        (Pinned, _) | (_, Pinned) => Pinned,
        _ => Clean,
    }
}

fn read_dirs(path: &Path) -> Result<Vec<PathBuf>, CoreError> {
    let mut out = Vec::new();
    if !path.exists() {
        return Ok(out);
    }
    for e in fs::read_dir(path)? {
        let e = e?;
        if e.file_type()?.is_dir() {
            out.push(e.path());
        }
    }
    Ok(out)
}

fn read_files(path: &Path) -> Result<Vec<PathBuf>, CoreError> {
    let mut out = Vec::new();
    for e in fs::read_dir(path)? {
        let e = e?;
        if e.file_type()?.is_file() {
            out.push(e.path());
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use tempfile::TempDir;

    fn chunk(i: u8, len: usize) -> (ChunkHash, Vec<u8>) {
        let data = vec![i; len];
        (ChunkHash::of(&data), data)
    }

    #[test]
    fn insert_get_roundtrip() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 1024).unwrap();
        let (h, d) = chunk(1, 100);
        c.insert(&h, &d, ChunkState::Clean).unwrap();
        assert_eq!(c.get(&h).unwrap(), Some(d));
        assert_eq!(c.usage().used, 100);
    }

    #[test]
    #[cfg(unix)]
    fn a_probe_file_is_a_nameless_regular_file_in_the_cache_dir() {
        use std::os::unix::fs::MetadataExt;
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 1024).unwrap();
        let before: Vec<_> = fs::read_dir(dir.path()).unwrap().collect();
        let f = c.probe_file().unwrap();
        assert!(f.metadata().unwrap().is_file());
        assert_eq!(f.metadata().unwrap().nlink(), 0, "unlinked");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), before.len());
        assert_eq!(c.usage().used, 0);

        // One that a process with this id left behind is not in the way.
        for n in 0..100 {
            let name = format!("passthrough-probe-{}-{n}.tmp", std::process::id());
            fs::write(dir.path().join(name), b"").unwrap();
        }
        c.probe_file().unwrap();
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), before.len() + 99);
    }

    #[test]
    fn a_chunk_lives_at_its_two_level_hex_path() {
        // The on-disk layout survives restarts (and upgrades): unchanged.
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 1024).unwrap();
        let (h, d) = chunk(9, 10);
        c.insert(&h, &d, ChunkState::Clean).unwrap();
        let hex = h.to_hex();
        let expected = dir.path().join(&hex[0..2]).join(&hex[2..4]).join(&hex);
        assert_eq!(c.path_for(&h), expected);
        assert_eq!(std::fs::read(expected).unwrap(), d);
    }

    #[cfg(unix)]
    #[test]
    fn cache_root_is_private_to_the_owner() {
        use std::os::unix::fs::PermissionsExt;
        let mode = |path: &Path| fs::metadata(path).unwrap().permissions().mode() & 0o777;
        let dir = TempDir::new().unwrap();

        // Created by the open.
        let fresh = dir.path().join("fresh");
        let _c = DiskCache::open(&fresh, 1024).unwrap();
        assert_eq!(mode(&fresh), 0o700);
    }

    #[test]
    fn spill_commit_matches_insert_accounting() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 1024).unwrap();
        let (hash, data) = chunk(4, 100);
        let mut spill = c.begin_spill().unwrap();
        spill.write_all(&data).unwrap();
        c.commit_spill(&hash, spill, ChunkState::Clean).unwrap();
        assert_eq!(c.get(&hash).unwrap(), Some(data));
        assert_eq!(c.usage().used, 100);
    }

    #[test]
    fn dropped_spill_cleans_up() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 1024).unwrap();
        {
            let mut spill = c.begin_spill().unwrap();
            spill.write_all(b"incomplete").unwrap();
        }
        assert_eq!(fs::read_dir(dir.path().join(".spill")).unwrap().count(), 0);
        assert_eq!(c.usage().used, 0);
    }

    #[test]
    fn spill_commit_is_idempotent() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 1024).unwrap();
        let (hash, data) = chunk(5, 100);
        c.insert(&hash, &data, ChunkState::Clean).unwrap();
        let mut spill = c.begin_spill().unwrap();
        spill.write_all(&data).unwrap();
        c.commit_spill(&hash, spill, ChunkState::Pinned).unwrap();
        assert_eq!(c.usage().used, 100);
        assert_eq!(c.state_of(&hash), Some(ChunkState::Pinned));
        assert_eq!(fs::read_dir(dir.path().join(".spill")).unwrap().count(), 0);
    }

    #[test]
    fn lru_eviction_order() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 250).unwrap();
        let (h1, d1) = chunk(1, 100);
        let (h2, d2) = chunk(2, 100);
        c.insert(&h1, &d1, ChunkState::Clean).unwrap();
        c.insert(&h2, &d2, ChunkState::Clean).unwrap();
        // Touch h1 so h2 becomes LRU.
        c.get(&h1).unwrap();
        let (h3, d3) = chunk(3, 100);
        c.insert(&h3, &d3, ChunkState::Clean).unwrap();
        assert!(c.contains(&h1));
        assert!(!c.contains(&h2), "LRU victim should be h2");
        assert!(c.contains(&h3));
    }

    #[test]
    fn pinned_and_dirty_not_evicted() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 250).unwrap();
        let (h1, d1) = chunk(1, 100);
        let (h2, d2) = chunk(2, 100);
        c.insert(&h1, &d1, ChunkState::Pinned).unwrap();
        c.insert(&h2, &d2, ChunkState::Dirty).unwrap();
        let (h3, d3) = chunk(3, 100);
        let err = c.insert(&h3, &d3, ChunkState::Clean).unwrap_err();
        assert!(matches!(err, CoreError::CacheFull { .. }));
        // Failure left no partial state.
        assert!(!c.contains(&h3));
        assert_eq!(c.usage().used, 200);
        // Demote dirty to clean: now evictable.
        c.set_state(&h2, ChunkState::Clean);
        c.insert(&h3, &d3, ChunkState::Clean).unwrap();
        assert!(!c.contains(&h2));
    }

    #[test]
    fn prune_drops_clean_lru_and_spares_pinned_dirty() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 10_000).unwrap();
        let (h1, d1) = chunk(1, 100);
        let (h2, d2) = chunk(2, 100);
        let (h3, d3) = chunk(3, 100);
        c.insert(&h1, &d1, ChunkState::Clean).unwrap();
        c.insert(&h2, &d2, ChunkState::Pinned).unwrap();
        c.insert(&h3, &d3, ChunkState::Dirty).unwrap();
        c.get(&h1).unwrap(); // touch so h1 is MRU among clean (only clean)

        let report = c.prune_to(0).unwrap();
        assert_eq!(report.freed_chunks, 1);
        assert_eq!(report.freed_bytes, 100);
        assert!(!c.contains(&h1));
        assert!(c.contains(&h2));
        assert!(c.contains(&h3));
        assert_eq!(report.pinned_bytes, 100);
        assert_eq!(report.dirty_bytes, 100);
        assert_eq!(report.used_bytes, 200);

        let again = c.prune_to(0).unwrap();
        assert_eq!(again.freed_chunks, 0);
        assert_eq!(again.used_bytes, 200);
    }

    #[test]
    fn prune_to_target_keeps_newest_clean() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 10_000).unwrap();
        let (h1, d1) = chunk(1, 100);
        let (h2, d2) = chunk(2, 100);
        let (h3, d3) = chunk(3, 100);
        c.insert(&h1, &d1, ChunkState::Clean).unwrap();
        c.insert(&h2, &d2, ChunkState::Clean).unwrap();
        c.insert(&h3, &d3, ChunkState::Clean).unwrap();
        // Target just under 200 so one clean chunk (LRU = h1) must go.
        let report = c.prune_to(200).unwrap();
        assert_eq!(report.freed_chunks, 1);
        assert!(!c.contains(&h1));
        assert!(c.contains(&h2));
        assert!(c.contains(&h3));
        assert_eq!(report.used_bytes, 200);
    }

    #[test]
    fn rescan_rebuilds_accounting() {
        let dir = TempDir::new().unwrap();
        let (h, d) = chunk(7, 64);
        {
            let c = DiskCache::open(dir.path(), 1024).unwrap();
            c.insert(&h, &d, ChunkState::Dirty).unwrap();
        }
        let c = DiskCache::open(dir.path(), 1024).unwrap();
        assert_eq!(c.usage().used, 64);
        // Rescan legitimately returns Clean here: a directory listing
        // cannot distinguish uploaded content from un-uploaded content,
        // so the cache does not try. `constellation_meta::Meta`'s
        // `pending_upload` table (written in the same transaction as
        // the journal record that made the content dirty) is the real
        // source of truth for what still owes S3 a PUT — see
        // `cli::main::upload_dirty_chunks`, which drains that table
        // rather than `Self::dirty_chunks`. The node re-marks the pending
        // chunks from that table at open ([`DiskCache::restore_dirty`]);
        // until then they are ordinary evictable entries.
        assert_eq!(c.state_of(&h), Some(ChunkState::Clean));
        assert_eq!(c.get(&h).unwrap(), Some(d));
    }

    #[test]
    fn an_s3_proof_is_set_only_by_prove_in_s3_and_lost_on_rescan() {
        let dir = TempDir::new().unwrap();
        let (h, d) = chunk(1, 64);
        let (dirty_h, dirty_d) = chunk(2, 64);
        {
            let c = DiskCache::open(dir.path(), 4096).unwrap();
            assert!(!c.s3_backed(&h), "absent");
            c.insert(&h, &d, ChunkState::Clean).unwrap();
            assert!(!c.s3_backed(&h), "an insert proves nothing");
            assert!(c.prove_in_s3(&h, HonourMs(10)));
            assert!(c.s3_backed(&h));
            c.insert(&h, &d, ChunkState::Clean).unwrap();
            assert!(c.s3_backed(&h), "a merging insert keeps the proof");
            c.prove_in_s3(&h, HonourMs(7));
            assert_eq!(c.s3_proof(&h), Some(HonourMs(10)), "an older one");
            c.prove_in_s3(&h, HonourMs(12));
            assert_eq!(c.s3_proof(&h), Some(HonourMs(12)), "a newer one");
            c.set_state(&h, ChunkState::Pinned);
            assert!(c.s3_backed(&h), "Pinned keeps it");
            c.insert(&dirty_h, &dirty_d, ChunkState::Dirty).unwrap();
            assert!(c.prove_in_s3(&dirty_h, HonourMs(10)));
            assert!(!c.s3_backed(&dirty_h), "Dirty is never backed");
            c.set_state(&dirty_h, ChunkState::Clean);
            assert!(c.s3_backed(&dirty_h), "demoted after the upload ack");
            assert!(
                !c.prove_in_s3(&chunk(3, 64).0, HonourMs(10)),
                "no entry, no mark"
            );
            c.remove(&h).unwrap();
            c.insert(&h, &d, ChunkState::Clean).unwrap();
            assert!(!c.s3_backed(&h), "a reinserted entry starts unproven");
        }
        let c = DiskCache::open(dir.path(), 4096).unwrap();
        assert!(c.contains(&dirty_h));
        assert!(!c.s3_backed(&dirty_h), "a scanned entry proves nothing");
    }

    /// A one-chunk cache: what a second insert must evict.
    fn full(dir: &TempDir) -> (Arc<DiskCache>, ChunkHash, ChunkHash, Vec<u8>) {
        let c = Arc::new(DiskCache::open(dir.path(), 100).unwrap());
        let (h, d) = chunk(1, 64);
        let (other, other_d) = chunk(2, 64);
        c.insert(&h, &d, ChunkState::Clean).unwrap();
        (c, h, other, other_d)
    }

    /// Between the guard and `make_dirty` the entry is still `Clean`.
    #[test]
    fn a_chunk_about_to_be_enrolled_is_not_evicted() {
        let dir = TempDir::new().unwrap();
        let (c, h, other, d) = full(&dir);
        let enrol = c.begin_enrol(&h);
        assert_eq!(c.prune_to(0).unwrap().freed_chunks, 0);
        assert!(c.insert(&other, &d, ChunkState::Clean).is_err());
        drop(enrol);
        c.insert(&other, &d, ChunkState::Clean).unwrap();
    }

    #[test]
    fn a_held_chunk_is_not_evicted_until_the_last_hold_goes() {
        let dir = TempDir::new().unwrap();
        let (c, h, other, d) = full(&dir);
        let holds = [c.hold(&h), c.hold(&h)];
        for hold in holds {
            assert!(c.insert(&other, &d, ChunkState::Clean).is_err());
            assert_eq!(c.prune_to(0).unwrap().freed_chunks, 0);
            drop(hold);
        }
        c.insert(&other, &d, ChunkState::Clean).unwrap();
        // Taken before the chunk is there.
        let _hold = c.hold(&h);
        c.insert(&h, &chunk(1, 64).1, ChunkState::Clean).unwrap();
        assert_eq!(c.prune_to(0).unwrap().freed_chunks, 0);
    }

    #[test]
    fn a_chunk_named_for_a_file_stays_until_the_file_names_others() {
        let dir = TempDir::new().unwrap();
        let (c, h, other, d) = full(&dir);
        c.keep_named(7, vec![h]);
        c.keep_named(8, vec![h]);
        c.keep_named(7, vec![h]);
        c.keep_named(8, Vec::new());
        assert_eq!(c.prune_to(0).unwrap().freed_chunks, 0);
        assert_eq!(c.named_chunks().len(), 1);
        c.keep_named(7, vec![other]);
        assert_eq!(c.named_chunks()[0].hash, other);
        c.insert(&other, &d, ChunkState::Clean).unwrap();
        c.keep_named(7, Vec::new());
        assert!(c.named_chunks().is_empty());
        assert_eq!(c.prune_to(0).unwrap().freed_chunks, 1);
    }

    #[test]
    fn a_named_chunk_is_evicted_only_under_a_good_proof_and_keeps_it() {
        let dir = TempDir::new().unwrap();
        let (c, h, other, d) = full(&dir);
        c.prove_in_s3(&h, HonourMs(10));
        let name = c.name_chunk(&h);
        assert!(c.insert(&other, &d, ChunkState::Clean).is_err(), "no judge");
        c.set_proof_judge(|asked| asked >= HonourMs(20));
        assert!(c.insert(&other, &d, ChunkState::Clean).is_err(), "expired");
        c.prove_in_s3(&h, HonourMs(20));
        c.insert(&other, &d, ChunkState::Clean).unwrap();
        let status = |state, proof| NamedStatus {
            hash: h,
            state,
            proof: Some(HonourMs(proof)),
        };
        assert_eq!(c.named_chunks(), [status(None, 20)]);
        assert!(c.prove_in_s3(&h, HonourMs(30)), "renewed while it is away");
        c.insert(&h, &chunk(1, 64).1, ChunkState::Clean).unwrap();
        assert_eq!(c.named_chunks(), [status(Some(ChunkState::Clean), 30)]);
        drop(name);
        assert!(c.named_chunks().is_empty());
        assert_eq!(c.prune_to(0).unwrap().freed_chunks, 1);
    }

    #[test]
    fn a_dirty_copy_is_demoted_once_and_a_pinned_one_stays_pinned() {
        let dir = TempDir::new().unwrap();
        let (c, h, ..) = full(&dir);
        let mark = |c: &DiskCache| c.dirty_mark(&h).unwrap();
        for state in [ChunkState::Clean, ChunkState::Pinned] {
            c.set_state(&h, state);
            assert!(c.make_dirty(&h).unwrap());
            assert_eq!(c.state_of(&h), Some(ChunkState::Dirty));
            let before = mark(&c);
            assert!(c.make_dirty(&h).unwrap());
            assert!(!c.demote_uploaded(&h, before), "enrolled again since");
            let earlier = mark(&c);
            let enrols = [c.begin_enrol(&h), c.begin_enrol(&h)];
            for enrol in enrols {
                assert!(c.dirty_mark(&h).is_none(), "being enrolled");
                assert!(!c.demote_uploaded(&h, earlier), "being enrolled");
                drop(enrol);
            }
            assert!(c.demote_uploaded(&h, mark(&c)));
            assert_eq!(c.state_of(&h), Some(state));
            assert!(!c.demote_uploaded(&h, mark(&c)));
        }
        // Unpinned while it was Dirty.
        assert!(c.make_dirty(&h).unwrap());
        assert!(c.set_state_if(&h, ChunkState::Pinned, ChunkState::Clean));
        assert!(c.demote_uploaded(&h, mark(&c)));
        assert_eq!(c.state_of(&h), Some(ChunkState::Clean));
        assert!(!c.make_dirty(&chunk(9, 64).0).unwrap(), "no copy");
    }

    /// A copy just fetched waits for its background sync; a row must not
    /// rest on it.
    #[test]
    fn a_copy_that_is_not_on_the_device_yet_is_written_again_to_become_dirty() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 4096).unwrap();
        c.hold_sync(true);
        let (h, d) = chunk(1, 64);
        c.insert(&h, &d, ChunkState::Clean).unwrap();
        assert_eq!(c.state.lock().unwrap().entries[&h].sync, Durability::Queued);
        assert!(c.make_dirty(&h).unwrap());
        let st = c.state.lock().unwrap();
        assert_eq!(st.entries[&h].state, ChunkState::Dirty);
        assert_eq!(st.entries[&h].sync, Durability::Synced);
    }

    #[test]
    fn set_state_if_moves_only_from_the_named_state() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 4096).unwrap();
        let (clean_h, clean_d) = chunk(1, 64);
        let (dirty_h, dirty_d) = chunk(2, 64);
        c.insert(&clean_h, &clean_d, ChunkState::Clean).unwrap();
        c.insert(&dirty_h, &dirty_d, ChunkState::Dirty).unwrap();
        assert!(!c.set_state_if(&dirty_h, ChunkState::Clean, ChunkState::Pinned));
        assert!(!c.set_state_if(&dirty_h, ChunkState::Pinned, ChunkState::Clean));
        assert_eq!(c.state_of(&dirty_h), Some(ChunkState::Dirty));
        assert!(c.set_state_if(&clean_h, ChunkState::Clean, ChunkState::Pinned));
        assert!(!c.set_state_if(&clean_h, ChunkState::Clean, ChunkState::Pinned));
        assert!(c.set_state_if(&clean_h, ChunkState::Pinned, ChunkState::Clean));
        assert!(!c.set_state_if(&chunk(9, 64).0, ChunkState::Clean, ChunkState::Pinned));
    }

    #[test]
    fn restore_dirty_marks_scanned_chunks_unevictable_and_unserved() {
        let dir = TempDir::new().unwrap();
        let (h, d) = chunk(1, 64);
        let (other_h, other_d) = chunk(2, 64);
        {
            let c = DiskCache::open(dir.path(), 4096).unwrap();
            c.insert(&h, &d, ChunkState::Dirty).unwrap();
            c.insert(&other_h, &other_d, ChunkState::Clean).unwrap();
        }
        let c = DiskCache::open(dir.path(), 4096).unwrap();
        assert!(c.get_servable(&h).unwrap().is_some(), "scanned as Clean");
        let absent = chunk(9, 64).0;
        assert_eq!(c.restore_dirty([h, absent]), 1);
        assert_eq!(c.restore_dirty([h]), 0, "already Dirty");
        assert_eq!(c.state_of(&h), Some(ChunkState::Dirty));
        assert_eq!(c.state_of(&other_h), Some(ChunkState::Clean));
        assert!(c.get_servable(&h).unwrap().is_none());
        assert!(!c.servable_hashes().contains(&h));
        c.prune_to(0).unwrap();
        assert!(c.contains(&h), "a pending chunk was evicted");
        assert!(!c.contains(&other_h));
    }

    #[test]
    fn corrupt_chunk_dropped_on_read() {
        let dir = TempDir::new().unwrap();
        // `always`: this chunk was inserted by this process, so under
        // the default `admit` its file is trusted and not re-hashed
        // (plan 38 §2.3 — `a_startup_scanned_entry_is_hashed_on_its_first_read_only`
        // and `always_rehashes_every_disk_read` cover that split). What
        // is asserted here is the drop-on-corruption itself.
        let c = DiskCache::open(dir.path(), 1024)
            .unwrap()
            .with_verify(CacheVerify::Always);
        let (h, d) = chunk(9, 32);
        c.insert(&h, &d, ChunkState::Clean).unwrap();
        // Corrupt the file behind the cache's back.
        let hex = h.to_hex();
        let path = dir.path().join(&hex[0..2]).join(&hex[2..4]).join(&hex);
        fs::write(&path, b"garbage").unwrap();
        assert_eq!(c.get(&h).unwrap(), None);
        assert!(!c.contains(&h));
    }

    #[test]
    fn dirty_chunks_are_not_servable() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 1024).unwrap();
        let (h1, d1) = chunk(1, 32);
        let (h2, d2) = chunk(2, 32);
        c.insert(&h1, &d1, ChunkState::Dirty).unwrap();
        c.insert(&h2, &d2, ChunkState::Clean).unwrap();
        assert!(c.get_servable(&h1).unwrap().is_none());
        assert_eq!(c.get_servable(&h2).unwrap(), Some(d2));
        assert_eq!(c.servable_hashes(), vec![h2]);
    }

    #[test]
    fn digest_journal_tracks_servable_membership() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 1024).unwrap();
        let _ = c.take_digest_events(); // drop the empty-open drain

        let (dirty_h, dirty_d) = chunk(1, 32);
        let (clean_h, clean_d) = chunk(2, 32);
        c.insert(&dirty_h, &dirty_d, ChunkState::Dirty).unwrap();
        c.insert(&clean_h, &clean_d, ChunkState::Clean).unwrap();
        let batch = c.take_digest_events();
        assert_eq!(batch.events, vec![DigestChange::Add(clean_h)]);
        assert!(!batch.rebuild);

        c.set_state(&dirty_h, ChunkState::Clean);
        let batch = c.take_digest_events();
        assert_eq!(batch.events, vec![DigestChange::Add(dirty_h)]);

        // Marking a chunk Dirty is refused while the sync worker has its
        // confirmation in flight (the caller retries); let it finish, or
        // a loaded machine makes the refusal a flaky failure here.
        c.sync_pass();
        assert!(c.set_state(&clean_h, ChunkState::Dirty), "marked Dirty");
        let batch = c.take_digest_events();
        assert_eq!(batch.events, vec![DigestChange::Remove(clean_h)]);
        assert!(c.take_digest_events().events.is_empty());
    }

    /// A fetched chunk is handed to the reader whether or not the cache
    /// has room for it (here the rest is Dirty).
    #[test]
    fn a_spill_the_cache_cannot_take_is_read_back_not_dropped() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 100).unwrap();
        let (h1, d1) = chunk(1, 60);
        c.insert(&h1, &d1, ChunkState::Dirty).unwrap();
        let (h2, d2) = chunk(2, 60);
        let mut spill = c.begin_spill().unwrap();
        spill.write_all(&d2).unwrap();
        assert_eq!(
            c.commit_spill_read(&h2, spill, ChunkState::Clean, true)
                .unwrap(),
            Some(d2.clone())
        );
        assert!(!c.contains(&h2), "not cached");
        assert!(c.contains(&h1), "the dirty entry stays");
        // With room, it is cached and nothing is handed back.
        c.set_state(&h1, ChunkState::Clean);
        let mut spill = c.begin_spill().unwrap();
        spill.write_all(&d2).unwrap();
        assert_eq!(
            c.commit_spill_read(&h2, spill, ChunkState::Clean, false)
                .unwrap(),
            None
        );
        assert!(c.contains(&h2));
    }

    #[test]
    fn eviction_is_a_digest_remove() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 100).unwrap();
        let _ = c.take_digest_events();
        let (h1, d1) = chunk(1, 60);
        let (h2, d2) = chunk(2, 60);
        c.insert(&h1, &d1, ChunkState::Clean).unwrap();
        let _ = c.take_digest_events();
        c.insert(&h2, &d2, ChunkState::Clean).unwrap();
        let batch = c.take_digest_events();
        assert_eq!(
            batch.events,
            vec![DigestChange::Remove(h1), DigestChange::Add(h2)]
        );
    }

    #[test]
    fn a_flood_of_changes_collapses_to_a_rebuild_snapshot() {
        let dir = TempDir::new().unwrap();
        let limit = 8;
        let c = DiskCache::open_with_digest_log_limit(dir.path(), 1 << 20, limit).unwrap();
        let _ = c.take_digest_events();
        for i in 0..limit + 1 {
            let (h, d) = chunk((i % 250) as u8, 16 + i);
            c.insert(&h, &d, ChunkState::Clean).unwrap();
        }
        let batch = c.take_digest_events();
        assert!(batch.rebuild, "overflow must force a snapshot");
        assert_eq!(batch.events.len(), limit + 1);
        assert!(batch
            .events
            .iter()
            .all(|event| matches!(event, DigestChange::Add(_))));
    }

    #[test]
    fn digest_journal_preserves_add_then_remove_order() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 1024).unwrap();
        let _ = c.take_digest_events();
        let (h, d) = chunk(1, 32);
        c.insert(&h, &d, ChunkState::Clean).unwrap();
        c.remove(&h).unwrap();
        assert_eq!(
            c.take_digest_events().events,
            vec![DigestChange::Add(h), DigestChange::Remove(h)]
        );
    }

    #[test]
    fn digest_journal_preserves_remove_then_add_order() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 1024).unwrap();
        let (h, d) = chunk(1, 32);
        c.insert(&h, &d, ChunkState::Clean).unwrap();
        let _ = c.take_digest_events();
        c.remove(&h).unwrap();
        c.insert(&h, &d, ChunkState::Clean).unwrap();
        assert_eq!(
            c.take_digest_events().events,
            vec![DigestChange::Remove(h), DigestChange::Add(h)]
        );
    }

    /// The storm-hang regression (inbox-create-storm-p2p-off): two files
    /// with the same content insert the same hash concurrently. The
    /// second insert used to return as soon as the first had *reserved*
    /// the entry, before its file existed, so the second writer's read
    /// (or the uploader's) found no file and forgot the entry — leaving a
    /// pending upload whose chunk was "missing from the local cache"
    /// while the file sat on disk. After an insert returns, the chunk must
    /// be readable and must stay in the accounting.
    #[test]
    fn concurrent_same_hash_insert_is_readable_on_return() {
        let dir = TempDir::new().unwrap();
        let c = std::sync::Arc::new(DiskCache::open(dir.path(), 1 << 30).unwrap());
        let threads = 8;
        let rounds = 400u32;
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(threads));
        let handles: Vec<_> = (0..threads)
            .map(|_| {
                let c = c.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    for round in 0..rounds {
                        let data = format!("worker 0 file {round} xxxxxx").into_bytes();
                        let hash = ChunkHash::of(&data);
                        barrier.wait();
                        c.insert(&hash, &data, ChunkState::Dirty).unwrap();
                        assert_eq!(
                            c.get(&hash).unwrap().as_deref(),
                            Some(&data[..]),
                            "round {round}: a just-inserted chunk must be readable"
                        );
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        for round in 0..rounds {
            let data = format!("worker 0 file {round} xxxxxx").into_bytes();
            let hash = ChunkHash::of(&data);
            assert_eq!(c.state_of(&hash), Some(ChunkState::Dirty), "round {round}");
        }
        assert_eq!(c.dirty_chunks().len(), rounds as usize);
    }

    // ---- range reads (`get_range`) ----

    /// A chunk the memory tier refuses (8 MiB budget: 2 MiB `max_entry`).
    fn oversize_cache(dir: &TempDir, size: usize) -> (DiskCache, ChunkHash, Vec<u8>) {
        let c = DiskCache::open(dir.path(), 64 << 20)
            .unwrap()
            .with_memory_cache(8 << 20);
        // Distinct bytes everywhere, so a misplaced range shows.
        let d: Vec<u8> = (0..size)
            .map(|i| (i % 251) as u8 ^ (i >> 12) as u8)
            .collect();
        let h = ChunkHash::of(&d);
        c.insert(&h, &d, ChunkState::Clean).unwrap();
        c.sync_pass();
        (c, h, d)
    }

    #[test]
    fn a_chunk_the_memory_tier_refuses_is_read_by_range() {
        let dir = TempDir::new().unwrap();
        let size = 8 << 20;
        let (c, h, d) = oversize_cache(&dir, size);
        assert!(!c.memory.as_ref().unwrap().admits(size as u64));
        let piece = 1 << 20;
        let before = c.disk_bytes_read();
        for i in 0..size / piece {
            let got = c
                .get_range(&h, i * piece, (i + 1) * piece)
                .unwrap()
                .unwrap();
            assert_eq!(got, d[i * piece..(i + 1) * piece], "piece {i}");
        }
        let read = c.disk_bytes_read() - before;
        assert!(read > 0, "the pieces came from the disk");
        // Each byte once (a whole-chunk read per piece would be 8x this).
        assert_eq!(read, size as u64);
        // A range past the end is clipped, one at it is empty.
        assert_eq!(
            c.get_range(&h, size - 4, size + 9).unwrap().unwrap(),
            d[size - 4..]
        );
        assert!(c.get_range(&h, size, size + 9).unwrap().unwrap().is_empty());
    }

    #[test]
    fn a_range_of_an_unverified_chunk_is_served_only_after_the_whole_file_is_hashed() {
        let dir = TempDir::new().unwrap();
        let size = 8 << 20;
        let (c, h, d) = oversize_cache(&dir, size);
        drop(c);
        // A restart: the scan finds the file and nobody has checked it.
        let c = DiskCache::open(dir.path(), 64 << 20)
            .unwrap()
            .with_memory_cache(8 << 20);
        assert!(!c.resident(&h).unwrap().verified);
        let before = c.disk_bytes_read();
        let got = c.get_range(&h, 5, 4101).unwrap().unwrap();
        assert_eq!(got, d[5..4101]);
        assert_eq!(
            c.disk_bytes_read() - before,
            size as u64,
            "hashed whole first"
        );
        assert!(c.resident(&h).unwrap().verified);
        assert!(!c.in_memory(&h), "too large to keep");
        // Now verified: only the range is read.
        let before = c.disk_bytes_read();
        c.get_range(&h, 4096, 8192).unwrap().unwrap();
        assert_eq!(c.disk_bytes_read() - before, 4096);
    }

    #[test]
    fn a_corrupt_unverified_chunk_serves_no_range() {
        let dir = TempDir::new().unwrap();
        let size = 8 << 20;
        let (c, h, d) = oversize_cache(&dir, size);
        drop(c);
        let mut bad = d.clone();
        bad[size - 1] ^= 1; // outside the range asked for
        fs::write(file_of(&dir, &h), &bad).unwrap();
        let c = DiskCache::open(dir.path(), 64 << 20)
            .unwrap()
            .with_memory_cache(8 << 20);
        assert_eq!(c.get_range(&h, 0, 4096).unwrap(), None);
        assert!(!c.contains(&h), "the corrupt copy is dropped");
    }

    #[test]
    fn cache_verify_always_hashes_the_whole_file_for_every_range() {
        let dir = TempDir::new().unwrap();
        let size = 8 << 20;
        let (c, h, d) = oversize_cache(&dir, size);
        let c = c.with_verify(CacheVerify::Always);
        let before = c.disk_bytes_read();
        for i in 0..3 {
            let got = c.get_range(&h, i * 4096, (i + 1) * 4096).unwrap().unwrap();
            assert_eq!(got, d[i * 4096..(i + 1) * 4096]);
        }
        assert_eq!(c.disk_bytes_read() - before, 3 * size as u64);
        let mut bad = d;
        bad[size - 1] ^= 1;
        fs::write(file_of(&dir, &h), &bad).unwrap();
        assert_eq!(c.get_range(&h, 0, 4096).unwrap(), None);
    }

    #[test]
    fn a_range_of_a_chunk_the_memory_tier_keeps_loads_and_admits_it() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 64 << 20)
            .unwrap()
            .with_memory_cache(8 << 20);
        let (h, d) = chunk(5, 1 << 20);
        c.insert(&h, &d, ChunkState::Clean).unwrap();
        c.sync_pass();
        assert!(c.resident(&h).unwrap().verified);
        assert!(!c.in_memory(&h));
        assert_eq!(c.get_range(&h, 10, 20).unwrap().unwrap(), d[10..20]);
        assert!(c.in_memory(&h), "a verified chunk that fits is admitted");
        let read = c.disk_bytes_read();
        assert_eq!(read, 1 << 20, "loaded whole, once");
        assert_eq!(c.get_range(&h, 30, 40).unwrap().unwrap(), d[30..40]);
        assert_eq!(c.disk_bytes_read(), read, "then served from memory");
    }

    #[test]
    fn a_range_read_with_the_memory_tier_off_reads_only_the_range() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 64 << 20).unwrap();
        let (h, d) = chunk(4, 1 << 20);
        c.insert(&h, &d, ChunkState::Clean).unwrap();
        c.sync_pass();
        let got = c.get_range(&h, 100, 200).unwrap().unwrap();
        assert_eq!(got, d[100..200]);
        assert_eq!(c.disk_bytes_read(), 100);
    }

    // ---- the memory tier (`with_memory_cache`, `get_shared`) ----

    fn file_of(dir: &TempDir, h: &ChunkHash) -> PathBuf {
        let hex = h.to_hex();
        dir.path().join(&hex[0..2]).join(&hex[2..4]).join(&hex)
    }

    // ---- a verified entry whose file was cut short ----

    /// Everything tracing logged inside `f`, as text.
    fn logged(f: impl FnOnce()) -> String {
        #[derive(Clone, Default)]
        struct Sink(Arc<Mutex<Vec<u8>>>);
        impl Write for Sink {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(b);
                Ok(b.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Sink {
            type Writer = Sink;
            fn make_writer(&'a self) -> Sink {
                self.clone()
            }
        }
        let sink = Sink::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(sink.clone())
            .with_ansi(false)
            .finish();
        tracing::subscriber::with_default(subscriber, f);
        let bytes = sink.0.lock().unwrap().clone();
        String::from_utf8(bytes).unwrap()
    }

    fn cut(dir: &TempDir, h: &ChunkHash, len: u64) {
        let f = fs::OpenOptions::new()
            .write(true)
            .open(file_of(dir, h))
            .unwrap();
        f.set_len(len).unwrap();
    }

    #[test]
    fn a_verified_clean_entry_cut_short_is_dropped_and_never_served_by_range() {
        let dir = TempDir::new().unwrap();
        let size = 8 << 20;
        let (c, h, _) = oversize_cache(&dir, size);
        assert_eq!(c.is_verified(&h), Some(true));
        cut(&dir, &h, (size / 2) as u64);
        let got = c.get_range(&h, size - 4096, size);
        assert!(
            matches!(got, Err(CoreError::WrongLength { .. })),
            "served or mis-reported: {got:?}"
        );
        assert!(!c.contains(&h), "the entry is dropped");
        assert!(!file_of(&dir, &h).exists(), "and its file");
        assert_eq!(c.get_range(&h, 0, 4096).unwrap(), None, "now absent");
    }

    #[test]
    fn a_verified_clean_entry_cut_short_is_dropped_and_never_served_whole() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 64 << 20)
            .unwrap()
            .with_memory_cache(8 << 20);
        let (h, d) = chunk(5, 1 << 20);
        c.insert(&h, &d, ChunkState::Clean).unwrap();
        c.sync_pass();
        cut(&dir, &h, 1000);
        assert!(matches!(
            c.get_shared(&h),
            Err(CoreError::WrongLength { .. })
        ));
        assert!(!c.contains(&h));
        assert!(!c.in_memory(&h), "nothing short was admitted");
        assert!(!file_of(&dir, &h).exists());
        // The unshared reads take the same path.
        c.insert(&h, &d, ChunkState::Clean).unwrap();
        c.sync_pass();
        cut(&dir, &h, 1000);
        assert!(matches!(c.get(&h), Err(CoreError::WrongLength { .. })));
        assert!(!c.contains(&h));
    }

    #[test]
    fn a_dirty_entry_cut_short_is_kept_and_an_error_is_logged_once() {
        let dir = TempDir::new().unwrap();
        let size = 8 << 20;
        let (c, h, _) = oversize_cache(&dir, size);
        c.set_state(&h, ChunkState::Dirty);
        cut(&dir, &h, (size / 2) as u64);
        let mut got = Vec::new();
        let log = logged(|| {
            // Three reads, two paths: one log line for the entry.
            got.push(c.get_range(&h, size - 4096, size).map(|_| ()));
            got.push(c.get_range(&h, size - 4096, size).map(|_| ()));
            got.push(c.get_shared(&h).map(|_| ()));
        });
        assert_eq!(got.len(), 3);
        for r in &got {
            assert!(matches!(r, Err(CoreError::WrongLength { .. })), "{r:?}");
        }
        assert_eq!(c.state_of(&h), Some(ChunkState::Dirty), "the entry is kept");
        assert!(file_of(&dir, &h).exists(), "and its file");
        assert_eq!(log.matches("ERROR").count(), 1, "log: {log}");

        // A small chunk, through the whole-file read.
        let (h2, d2) = chunk(6, 1 << 20);
        c.insert(&h2, &d2, ChunkState::Dirty).unwrap();
        cut(&dir, &h2, 1000);
        let mut got = None;
        let log = logged(|| got = Some(c.get_shared(&h2)));
        assert!(matches!(got, Some(Err(CoreError::WrongLength { .. }))));
        assert_eq!(c.state_of(&h2), Some(ChunkState::Dirty));
        assert!(file_of(&dir, &h2).exists());
        assert!(log.contains("ERROR"), "no error logged: {log}");
    }

    /// A pin is set on a Clean entry or on a chunk fetched from a peer or
    /// S3, so it is never the only copy: a damaged one is dropped, and
    /// the next fill puts a whole file back.
    #[test]
    fn a_pinned_entry_cut_short_is_dropped_and_can_be_filled_again() {
        let dir = TempDir::new().unwrap();
        let size = 8 << 20;
        let (c, h, d) = oversize_cache(&dir, size);
        c.set_state(&h, ChunkState::Pinned);
        cut(&dir, &h, (size / 2) as u64);
        let got = c.get_range(&h, size - 4096, size);
        assert!(matches!(got, Err(CoreError::WrongLength { .. })), "{got:?}");
        assert!(!c.contains(&h));
        assert!(!file_of(&dir, &h).exists());
        c.insert(&h, &d, ChunkState::Pinned).unwrap();
        assert_eq!(c.state_of(&h), Some(ChunkState::Pinned));
        assert_eq!(
            c.get_range(&h, size - 4096, size).unwrap().unwrap(),
            d[size - 4096..]
        );
    }

    #[test]
    fn a_verified_entry_that_grew_is_not_served_nor_admitted() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 64 << 20)
            .unwrap()
            .with_memory_cache(8 << 20);
        let (h, d) = chunk(5, 1 << 20);
        c.insert(&h, &d, ChunkState::Clean).unwrap();
        c.sync_pass();
        let mut f = fs::OpenOptions::new()
            .append(true)
            .open(file_of(&dir, &h))
            .unwrap();
        f.write_all(b"tail").unwrap();
        drop(f);
        let got = c.get_shared(&h);
        assert!(matches!(got, Err(CoreError::WrongLength { .. })), "{got:?}");
        assert!(!c.in_memory(&h), "the longer file was admitted");
        assert!(!c.contains(&h));
    }

    #[test]
    fn only_damage_errors_drop_an_entry() {
        for (errno, damage) in [
            (5, true),
            (24, false),
            (23, false),
            (12, false),
            (13, false),
        ] {
            assert_eq!(is_damage(&std::io::Error::from_raw_os_error(errno)), damage);
        }
        assert!(is_damage(&std::io::ErrorKind::UnexpectedEof.into()));
        // A read error that is no damage (a directory where the file
        // should be: EISDIR) is reported and the entry stays.
        let dir = TempDir::new().unwrap();
        let size = 8 << 20;
        let (c, h, _) = oversize_cache(&dir, size);
        let path = file_of(&dir, &h);
        fs::remove_file(&path).unwrap();
        fs::create_dir(&path).unwrap();
        assert!(c.get_range(&h, 0, 4096).is_err());
        assert!(c.get(&h).is_err());
        assert!(c.contains(&h), "a non-damage error dropped the entry");
    }

    #[test]
    fn an_entry_created_again_is_not_dropped_for_the_old_ones_damage() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 64 << 20).unwrap();
        let (h, d) = chunk(5, 4096);
        c.insert(&h, &d, ChunkState::Clean).unwrap();
        let old = c.state.lock().unwrap().entries[&h].id;
        c.remove(&h).unwrap();
        c.insert(&h, &d, ChunkState::Clean).unwrap();
        c.drop_unreadable(&h, old, "stale");
        assert!(c.contains(&h));
        assert!(file_of(&dir, &h).exists());
        let new = c.state.lock().unwrap().entries[&h].id;
        c.drop_unreadable(&h, new, "current");
        assert!(!c.contains(&h));
    }

    #[test]
    fn a_range_ending_at_the_true_end_of_the_chunk_is_not_short() {
        let dir = TempDir::new().unwrap();
        let size = 8 << 20;
        let (c, h, d) = oversize_cache(&dir, size);
        // Ends exactly at the end; ends past it (clipped); starts at it.
        assert_eq!(
            c.get_range(&h, size - 4096, size).unwrap().unwrap(),
            d[size - 4096..]
        );
        assert_eq!(
            c.get_range(&h, size - 4, size + 4096).unwrap().unwrap(),
            d[size - 4..]
        );
        assert!(c.get_range(&h, size, size + 1).unwrap().unwrap().is_empty());
        assert_eq!(c.state_of(&h), Some(ChunkState::Clean));
        assert!(file_of(&dir, &h).exists());
        // A file cut after the range asked for still serves that range.
        cut(&dir, &h, (size - 100) as u64);
        assert_eq!(c.get_range(&h, 0, 4096).unwrap().unwrap(), d[..4096]);
    }

    #[test]
    fn a_resident_chunk_is_served_without_rereading_the_disk() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 1 << 20)
            .unwrap()
            .with_memory_cache(1 << 20);
        let (h, d) = chunk(1, 4096);
        c.insert(&h, &d, ChunkState::Clean).unwrap();
        assert!(!c.in_memory(&h), "a write is not admitted");
        let first = c.get_shared(&h).unwrap().unwrap();
        assert_eq!(first, d);
        assert!(c.in_memory(&h));
        // Were the disk copy re-read (and re-verified), this would now be
        // a corrupt chunk: dropped, and the read a miss.
        fs::write(file_of(&dir, &h), b"garbage").unwrap();
        let second = c.get_shared(&h).unwrap().unwrap();
        assert_eq!(second.as_ptr(), first.as_ptr(), "the same shared copy");
        assert_eq!(
            c.get(&h).unwrap(),
            Some(d),
            "`get` copies out of memory too"
        );
        let stats = c.memory_stats().unwrap();
        assert_eq!((stats.misses, stats.hits, stats.entries), (1, 2, 1));
    }

    #[test]
    fn a_corrupt_disk_copy_is_neither_served_nor_cached() {
        let dir = TempDir::new().unwrap();
        // `always`, so the check runs on a chunk this process inserted;
        // the second half below is the same assertion in the shape the
        // default `admit` mode still hashes — a file a restart found.
        let c = DiskCache::open(dir.path(), 1 << 20)
            .unwrap()
            .with_memory_cache(1 << 20)
            .with_verify(CacheVerify::Always);
        let (h, d) = chunk(2, 4096);
        c.insert(&h, &d, ChunkState::Clean).unwrap();
        let mut bad = d.clone();
        bad[100] ^= 1; // same length, one bit off
        fs::write(file_of(&dir, &h), &bad).unwrap();
        assert_eq!(c.get_shared(&h).unwrap(), None);
        assert!(!c.in_memory(&h), "unverified bytes were cached");
        assert!(!c.contains(&h), "the corrupt disk entry is dropped");
        assert_eq!(c.memory_stats().unwrap().used_bytes, 0);
        // Refetched and inserted again: served, and cached, normally.
        c.insert(&h, &d, ChunkState::Clean).unwrap();
        assert_eq!(c.get_shared(&h).unwrap().as_deref(), Some(&d[..]));
        assert!(c.in_memory(&h));
        drop(c);

        // Under `admit`: the startup scan's entries are unverified, so a
        // corrupt file found on disk is still caught on its first read.
        fs::write(file_of(&dir, &h), &bad).unwrap();
        let c = DiskCache::open(dir.path(), 1 << 20)
            .unwrap()
            .with_memory_cache(1 << 20);
        assert_eq!(c.get_shared(&h).unwrap(), None);
        assert!(!c.in_memory(&h), "unverified bytes were cached");
        assert!(!c.contains(&h), "the corrupt disk entry is dropped");
    }

    #[test]
    fn a_keyed_e2e_cache_verifies_before_admitting() {
        let dir = TempDir::new().unwrap();
        let key = [7u8; 32];
        // `always`: the point here is the keyed hasher, so the check has
        // to run on chunks this process inserted (plan 38 §2.3).
        let c = DiskCache::open_keyed(dir.path(), 1 << 20, key)
            .unwrap()
            .with_memory_cache(1 << 20)
            .with_verify(CacheVerify::Always);
        let d = vec![3u8; 4096];
        let h = ChunkHash::keyed(&key, &d);
        c.insert(&h, &d, ChunkState::Clean).unwrap();
        assert_eq!(c.get_shared(&h).unwrap().as_deref(), Some(&d[..]));
        assert!(c.in_memory(&h));
        // A second keyed chunk whose file is swapped for bytes that match
        // only the *plain* hash: the keyed check refuses it.
        let d2 = vec![4u8; 4096];
        let h2 = ChunkHash::keyed(&key, &d2);
        c.insert(&h2, &d2, ChunkState::Clean).unwrap();
        fs::write(file_of(&dir, &h2), &d).unwrap();
        assert_eq!(c.get_shared(&h2).unwrap(), None);
        assert!(!c.in_memory(&h2));
    }

    #[test]
    fn dropping_the_disk_entry_drops_the_memory_copy() {
        let dir = TempDir::new().unwrap();
        // Disk room for three 100-byte chunks.
        let c = DiskCache::open(dir.path(), 300)
            .unwrap()
            .with_memory_cache(1 << 20);
        let load = |i: u8| {
            let (h, d) = chunk(i, 100);
            c.insert(&h, &d, ChunkState::Clean).unwrap();
            c.get_shared(&h).unwrap().unwrap();
            assert!(c.in_memory(&h));
            h
        };
        // remove
        let h = load(1);
        c.remove(&h).unwrap();
        assert!(!c.in_memory(&h));
        // prune
        let h = load(2);
        c.prune_to(0).unwrap();
        assert!(!c.in_memory(&h));
        // removed behind the cache's back, then noticed by a disk read
        let h = load(3);
        fs::remove_file(file_of(&dir, &h)).unwrap();
        drop(c.memory.as_ref().unwrap().remove(&h)); // force the disk path
        assert_eq!(c.get_shared(&h).unwrap(), None);
        assert!(!c.contains(&h) && !c.in_memory(&h));
        // disk eviction: fill the disk budget with resident chunks, then
        // one more; the victim leaves memory with its disk entry
        let hs: Vec<_> = (10..13).map(load).collect();
        let (h4, d4) = chunk(20, 100);
        c.insert(&h4, &d4, ChunkState::Clean).unwrap();
        for h in &hs {
            assert_eq!(c.contains(h), c.in_memory(h), "{h:?}");
        }
        assert_eq!(hs.iter().filter(|h| c.contains(h)).count(), 2);
        assert_eq!(c.memory_stats().unwrap().entries, 2);
    }

    #[test]
    fn disk_eviction_spares_memory_resident_chunks() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 250)
            .unwrap()
            .with_memory_cache(1 << 20);
        let (h1, d1) = chunk(1, 100);
        let (h2, d2) = chunk(2, 100);
        c.insert(&h1, &d1, ChunkState::Clean).unwrap();
        c.insert(&h2, &d2, ChunkState::Clean).unwrap();
        c.get_shared(&h1).unwrap(); // resident in memory
        c.get(&h2).unwrap(); // a disk read: h2's atime is now the newest
        for _ in 0..3 {
            c.get_shared(&h1).unwrap(); // memory hits: no disk atime bump
        }
        let (h3, d3) = chunk(3, 100);
        c.insert(&h3, &d3, ChunkState::Clean).unwrap();
        assert!(
            c.contains(&h1),
            "the hot, memory-resident chunk was evicted"
        );
        assert!(!c.contains(&h2));
    }

    #[test]
    fn a_plain_get_miss_is_not_admitted() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 1 << 20)
            .unwrap()
            .with_memory_cache(1 << 20);
        let (h, d) = chunk(1, 4096);
        c.insert(&h, &d, ChunkState::Dirty).unwrap();
        assert_eq!(c.get(&h).unwrap(), Some(d.clone()));
        assert!(!c.in_memory(&h));
        // A read (here: a writer reading its own sealed chunk) admits.
        assert_eq!(c.get_shared(&h).unwrap().as_deref(), Some(&d[..]));
        assert!(c.in_memory(&h));
    }

    #[test]
    fn with_the_memory_tier_off_reads_are_unchanged() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 1 << 20)
            .unwrap()
            .with_memory_cache(0);
        let (h, d) = chunk(1, 4096);
        c.insert(&h, &d, ChunkState::Clean).unwrap();
        assert_eq!(c.get_shared(&h).unwrap().as_deref(), Some(&d[..]));
        assert!(c.memory_stats().is_none());
        assert!(!c.in_memory(&h));
        let (absent, _) = chunk(2, 10);
        assert_eq!(c.get_shared(&absent).unwrap(), None);
    }

    /// Concurrent first reads of one chunk load and verify it once.
    #[test]
    fn concurrent_first_reads_load_once() {
        let dir = TempDir::new().unwrap();
        let c = Arc::new(
            DiskCache::open(dir.path(), 64 << 20)
                .unwrap()
                .with_memory_cache(64 << 20),
        );
        let threads = 16;
        for round in 0..20u8 {
            let (h, d) = chunk(round, 4 << 20);
            c.insert(&h, &d, ChunkState::Clean).unwrap();
            let barrier = Arc::new(std::sync::Barrier::new(threads));
            let before = c.memory_stats().unwrap();
            let readers: Vec<_> = (0..threads)
                .map(|_| {
                    let (c, barrier) = (c.clone(), barrier.clone());
                    std::thread::spawn(move || {
                        barrier.wait();
                        c.get_shared(&h).unwrap().unwrap()
                    })
                })
                .collect();
            for r in readers {
                assert_eq!(r.join().unwrap().len(), d.len());
            }
            let after = c.memory_stats().unwrap();
            assert_eq!(after.misses - before.misses, 1, "round {round}: one load");
            assert_eq!(
                (after.hits - before.hits) + (after.coalesced - before.coalesced),
                threads as u64 - 1,
                "round {round}: every other reader hit or waited"
            );
        }
    }

    /// Memory entries are always a subset of the disk entries, under
    /// concurrent reads, removals, prunes, evicting inserts and direct
    /// admissions of fetched bytes (plan 38 §2.3's new writer into the
    /// memory tier: it must respect the invariant `load_shared` does).
    #[test]
    fn memory_never_outlives_the_disk_entry() {
        let dir = TempDir::new().unwrap();
        let c = Arc::new(
            DiskCache::open(dir.path(), 40 * 256)
                .unwrap()
                .with_memory_cache(16 * 256),
        );
        let data = |i: u32| {
            let mut d = format!("chunk {i} ").into_bytes();
            d.resize(256, b'z');
            d
        };
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let workers: Vec<_> = (0..6u32)
            .map(|t| {
                let (c, stop) = (c.clone(), stop.clone());
                std::thread::spawn(move || {
                    let mut i = t;
                    while !stop.load(Ordering::Relaxed) {
                        let d = data(i % 97);
                        let h = ChunkHash::of(&d);
                        match i % 7 {
                            0 => c.remove(&h).unwrap(),
                            1 if t == 0 => {
                                c.prune_to(20 * 256).unwrap();
                            }
                            1..=3 => {
                                let _ = c.insert(&h, &d, ChunkState::Clean);
                            }
                            4 => {
                                // The fetch path's shape: commit, then
                                // hand the bytes it still holds to the
                                // memory tier.
                                let _ = c.insert(&h, &d, ChunkState::Clean);
                                c.admit_verified(&h, Bytes::from(d.clone()));
                            }
                            5 => {
                                // A passthrough open's shape (plan 38
                                // §3(c)): pin, read through the pin,
                                // release. The pin only ever makes a
                                // chunk *less* evictable, so the memory
                                // subset invariant must still hold with
                                // pins coming and going under the prunes.
                                if let Ok(pin) = c.pin_open(&h) {
                                    if let Some(got) = c.get_shared(&h).unwrap() {
                                        assert_eq!(got, d);
                                    }
                                    drop(pin);
                                }
                            }
                            _ => {
                                if let Some(got) = c.get_shared(&h).unwrap() {
                                    assert_eq!(got, d);
                                }
                            }
                        }
                        i = i.wrapping_add(13);
                    }
                })
            })
            .collect();
        std::thread::sleep(std::time::Duration::from_millis(500));
        stop.store(true, Ordering::Relaxed);
        for w in workers {
            w.join().unwrap();
        }
        let stats = c.memory_stats().unwrap();
        assert!(stats.hits > 0 && stats.misses > 0, "{stats:?}");
        assert!(stats.used_bytes <= stats.budget_bytes);
        let mut resident = 0;
        for i in 0..97 {
            let h = ChunkHash::of(&data(i));
            if c.in_memory(&h) {
                resident += 1;
                assert!(c.contains(&h), "chunk {i} is in memory but not on disk");
            }
        }
        assert_eq!(resident, stats.entries);
    }

    // ---- pin while open (`pin_open`; plan 38 §3(c)) ----

    /// A chunk whose file someone holds open is not an eviction
    /// candidate, by either path that picks victims — and is one again
    /// the instant the guard drops.
    #[test]
    fn an_open_pinned_chunk_is_not_evicted_until_its_guard_drops() {
        let dir = TempDir::new().unwrap();
        let c = Arc::new(DiskCache::open(dir.path(), 250).unwrap());
        let (h1, d1) = chunk(1, 100);
        let (h2, d2) = chunk(2, 100);
        c.insert(&h1, &d1, ChunkState::Clean).unwrap();
        c.insert(&h2, &d2, ChunkState::Clean).unwrap();
        let pin = c.pin_open(&h1).unwrap();

        // `prune_to`: everything clean and unpinned goes, the pinned one
        // stays, and `used` still accounts for its bytes (which are still
        // on the disk — the point of pinning instead of unlinking under
        // the holder).
        let report = c.prune_to(0).unwrap();
        assert_eq!((report.freed_chunks, report.freed_bytes), (1, 100));
        assert!(c.contains(&h1) && !c.contains(&h2));
        assert_eq!(c.usage().used, 100);
        assert!(file_of(&dir, &h1).exists());

        // `plan_eviction`: an insert that needs the room cannot take it,
        // and fails whole rather than evicting the pinned chunk — exactly
        // what a `Pinned`/`Dirty` entry does (`pinned_and_dirty_not_evicted`).
        let (h3, d3) = chunk(3, 200);
        let err = c.insert(&h3, &d3, ChunkState::Clean).unwrap_err();
        assert!(matches!(err, CoreError::CacheFull { .. }));
        assert!(c.contains(&h1) && !c.contains(&h3));

        // The last holder closes: evictable again, by both paths.
        drop(pin);
        assert_eq!(c.open_pin_count(&h1), 0);
        c.insert(&h3, &d3, ChunkState::Clean).unwrap();
        assert!(!c.contains(&h1), "h1 should have made room for h3");
        assert!(!file_of(&dir, &h1).exists());
    }

    /// The count is the number of concurrent holders, and reaches zero
    /// only when the last one goes.
    #[test]
    fn open_pins_count_their_holders() {
        let dir = TempDir::new().unwrap();
        let c = Arc::new(DiskCache::open(dir.path(), 1 << 20).unwrap());
        let (h, d) = chunk(1, 4096);
        c.insert(&h, &d, ChunkState::Clean).unwrap();
        assert_eq!(c.open_pin_count(&h), 0);
        let a = c.pin_open(&h).unwrap();
        let b = c.pin_open(&h).unwrap();
        assert_eq!(c.open_pin_count(&h), 2);
        assert_eq!(a.hash(), h);
        drop(a);
        assert_eq!(c.open_pin_count(&h), 1);
        // Still held: a prune leaves it alone.
        c.prune_to(0).unwrap();
        assert!(c.contains(&h));
        drop(b);
        assert_eq!(c.open_pin_count(&h), 0);
        c.prune_to(0).unwrap();
        assert!(!c.contains(&h));
    }

    /// Nothing to hand out: the caller (plan 38 §3(c)'s `View::open`)
    /// falls back to serving the reads itself.
    #[test]
    fn pinning_a_chunk_that_is_not_cached_fails() {
        let dir = TempDir::new().unwrap();
        let c = Arc::new(DiskCache::open(dir.path(), 1 << 20).unwrap());
        let (h, _) = chunk(7, 4096);
        assert!(matches!(
            c.pin_open(&h),
            Err(CoreError::NotCached(hex)) if hex == h.to_hex()
        ));
        assert_eq!(c.open_pin_count(&h), 0);
        // And a pin taken, then dropped, leaves no entry behind in the
        // table either (a leaked count would make the chunk immortal).
        let (h2, d2) = chunk(8, 4096);
        c.insert(&h2, &d2, ChunkState::Clean).unwrap();
        drop(c.pin_open(&h2).unwrap());
        assert_eq!(c.open_pin_count(&h2), 0);
    }

    /// A pin names a chunk the caller is about to open by path, so
    /// `chunk_path` must be where the bytes are, and the entry's
    /// [`Resident`] facts must describe that file.
    #[test]
    fn a_pinned_chunks_path_and_resident_facts_describe_its_file() {
        let dir = TempDir::new().unwrap();
        let c = Arc::new(DiskCache::open(dir.path(), 1 << 20).unwrap());
        let (h, d) = chunk(4, 4096);
        assert_eq!(c.resident(&h), None);
        c.insert(&h, &d, ChunkState::Dirty).unwrap();
        let _pin = c.pin_open(&h).unwrap();
        assert_eq!(
            c.resident(&h),
            Some(Resident {
                len: 4096,
                state: ChunkState::Dirty,
                // `insert` hashed what it was handed (plan 38 §2.3).
                verified: true,
            })
        );
        assert_eq!(c.chunk_path(&h), file_of(&dir, &h));
        assert_eq!(fs::read(c.chunk_path(&h)).unwrap(), d);
    }

    // ---- verify-once (`CacheVerify`, `admit_verified`; plan 38 §2.3) ----

    /// Bytes a fetch already holds go to the memory tier without the
    /// whole-file read (and second hash) `load_shared` would do.
    #[test]
    fn fetched_bytes_are_admitted_without_reading_the_file_back() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 1 << 20)
            .unwrap()
            .with_memory_cache(1 << 20);
        let (h, d) = chunk(1, 4096);
        let mut spill = c.begin_spill().unwrap();
        spill.write_all(&d).unwrap();
        c.commit_spill(&h, spill, ChunkState::Clean).unwrap();
        c.admit_verified(&h, Bytes::from(d.clone()));
        assert!(c.in_memory(&h));
        // Nothing was loaded from disk: no miss was counted, and the
        // read below is a hit on the admitted copy — which a file
        // clobbered afterwards proves, since a disk read would have
        // dropped this chunk as corrupt.
        assert_eq!(c.memory_stats().unwrap().misses, 0);
        fs::write(file_of(&dir, &h), b"garbage").unwrap();
        assert_eq!(c.get_shared(&h).unwrap().as_deref(), Some(&d[..]));
        let stats = c.memory_stats().unwrap();
        assert_eq!((stats.misses, stats.hits, stats.admissions), (0, 1, 1));
    }

    /// `in_memory` is a peek: asking any number of times counts no hit
    /// or miss and promotes nothing, where one read does both.
    #[test]
    fn in_memory_moves_no_counter_and_no_entry() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 1 << 20)
            .unwrap()
            .with_memory_cache(1 << 20);
        let (h, d) = chunk(5, 4096);
        let (absent, _) = chunk(6, 4096);
        c.insert(&h, &d, ChunkState::Clean).unwrap();
        assert!(!c.in_memory(&h));
        assert_eq!(c.get_shared(&h).unwrap().as_deref(), Some(&d[..]));
        let before = c.memory_stats().unwrap();
        assert_eq!((before.hits, before.misses), (0, 1));
        assert_eq!(before.protected_bytes, 0, "admitted on probation");
        for _ in 0..3 {
            assert!(c.in_memory(&h));
            assert!(!c.in_memory(&absent));
        }
        let after = c.memory_stats().unwrap();
        assert_eq!(
            (
                after.hits,
                after.misses,
                after.protected_bytes,
                after.promotions
            ),
            (before.hits, before.misses, 0, before.promotions)
        );
        // A read, by contrast, is a hit (that it marks the entry
        // referenced and `in_memory` does not is `memcache`'s test).
        assert_eq!(c.get_shared(&h).unwrap().as_deref(), Some(&d[..]));
        assert_eq!(c.memory_stats().unwrap().hits, 1);
        // With the tier off nothing is in memory.
        let off = TempDir::new().unwrap();
        let c = DiskCache::open(off.path(), 1 << 20).unwrap();
        c.insert(&h, &d, ChunkState::Clean).unwrap();
        assert_eq!(c.get_shared(&h).unwrap().as_deref(), Some(&d[..]));
        assert!(!c.in_memory(&h));
    }

    /// A chunk whose disk entry went while the fetch was in flight is not
    /// resurrected in memory (`load_shared`'s invariant, same check).
    #[test]
    fn admitting_a_removed_chunk_is_a_no_op() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 1 << 20)
            .unwrap()
            .with_memory_cache(1 << 20);
        let (h, d) = chunk(2, 4096);
        c.insert(&h, &d, ChunkState::Clean).unwrap();
        c.remove(&h).unwrap();
        c.admit_verified(&h, Bytes::from(d));
        assert!(!c.in_memory(&h));
        assert_eq!(c.memory_stats().unwrap().entries, 0);
    }

    /// `commit_spill` marks what this process hashed; the startup scan
    /// does not. Under `admit` that is exactly the difference between a
    /// disk read that hashes and one that does not.
    #[test]
    fn a_startup_scanned_entry_is_hashed_on_its_first_read_only() {
        let dir = TempDir::new().unwrap();
        let (good, gd) = chunk(3, 4096);
        let (bad, bd) = chunk(4, 4096);
        {
            let c = DiskCache::open(dir.path(), 1 << 20).unwrap();
            c.insert(&good, &gd, ChunkState::Clean).unwrap();
            c.insert(&bad, &bd, ChunkState::Clean).unwrap();
            assert_eq!(c.is_verified(&good), Some(true));
        }
        // Corrupt one of the two files behind the cache's back, then
        // restart: the scan trusts neither.
        let mut rot = bd.clone();
        rot[7] ^= 0x80;
        fs::write(file_of(&dir, &bad), &rot).unwrap();
        let c = DiskCache::open(dir.path(), 1 << 20)
            .unwrap()
            .with_memory_cache(0);
        assert_eq!(c.is_verified(&good), Some(false));
        assert_eq!(c.is_verified(&bad), Some(false));
        // The corrupt one is hashed, refused and dropped.
        assert_eq!(c.get(&bad).unwrap(), None);
        assert!(!c.contains(&bad));
        // The good one is hashed once, served, and marked.
        assert_eq!(c.get(&good).unwrap(), Some(gd.clone()));
        assert_eq!(c.is_verified(&good), Some(true));
        // Marked means not hashed again: rot it now and the next read
        // hands the bytes over as they are (the trust model of §2.3 —
        // `always` below is the mode that keeps checking).
        let mut rot = gd.clone();
        rot[9] ^= 0x80;
        fs::write(file_of(&dir, &good), &rot).unwrap();
        assert_eq!(c.get(&good).unwrap(), Some(rot));
        assert!(c.contains(&good));
    }

    #[test]
    fn always_rehashes_every_disk_read() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 1 << 20)
            .unwrap()
            .with_memory_cache(0)
            .with_verify(CacheVerify::Always);
        assert_eq!(c.verify_mode(), CacheVerify::Always);
        let (h, d) = chunk(5, 4096);
        c.insert(&h, &d, ChunkState::Clean).unwrap();
        c.sync_pass();
        // Verified by this process, and re-hashed all the same: the
        // clobbered file is caught and dropped.
        assert_eq!(c.is_verified(&h), Some(true));
        assert_eq!(c.get(&h).unwrap(), Some(d.clone()));
        let mut rot = d.clone();
        rot[11] ^= 0x80;
        fs::write(file_of(&dir, &h), &rot).unwrap();
        assert_eq!(c.get(&h).unwrap(), None);
        assert!(!c.contains(&h));
        // And the same cache under `admit` (the default) would not have.
        let c = DiskCache::open(dir.path(), 1 << 20)
            .unwrap()
            .with_memory_cache(0);
        assert_eq!(c.verify_mode(), CacheVerify::Admit);
        c.insert(&h, &d, ChunkState::Clean).unwrap();
        c.sync_pass();
        fs::write(file_of(&dir, &h), &rot).unwrap();
        assert_eq!(c.get(&h).unwrap(), Some(rot));
    }

    /// `get_verified` is the read for bytes that are about to be
    /// published: it hashes under `admit` too, where the entry's
    /// `verified` bit would otherwise skip the pass — both for the disk
    /// copy and for a memory-resident one (which, under `admit`, may have
    /// been admitted from a disk read that itself skipped the hash).
    #[test]
    fn get_verified_hashes_even_what_admit_trusts() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 1 << 20)
            .unwrap()
            .with_memory_cache(1 << 20);
        assert_eq!(c.verify_mode(), CacheVerify::Admit);
        let (h, d) = chunk(7, 4096);
        c.insert(&h, &d, ChunkState::Dirty).unwrap();
        assert_eq!(c.is_verified(&h), Some(true));
        assert_eq!(c.get_verified(&h).unwrap(), Some(d.clone()));

        // Rot the file. A plain `get` trusts it (§2.3's trade for
        // readers); `get_verified` drops it and reports it absent, which
        // is the "not in the cache" path the uploader took before `admit`.
        let mut rot = d.clone();
        rot[17] ^= 0x80;
        fs::write(file_of(&dir, &h), &rot).unwrap();
        assert_eq!(c.get_verified(&h).unwrap(), None);
        assert!(!c.contains(&h));

        // Same, with the bytes resident in the memory tier: a read admits
        // them, the file rots underneath, and the memory copy still holds
        // the truth — so this one is served, not dropped.
        c.insert(&h, &d, ChunkState::Dirty).unwrap();
        assert_eq!(c.get_shared(&h).unwrap(), Some(Bytes::from(d.clone())));
        assert!(c.in_memory(&h));
        fs::write(file_of(&dir, &h), &rot).unwrap();
        assert_eq!(c.get_verified(&h).unwrap(), Some(d.clone()));
        assert!(c.contains(&h));

        // And a memory copy that does not match is dropped, falling
        // through to the (also rotted) disk copy: absent.
        let (h2, d2) = chunk(8, 4096);
        c.insert(&h2, &d2, ChunkState::Dirty).unwrap();
        let mut rot2 = d2.clone();
        rot2[3] ^= 0x80;
        fs::write(file_of(&dir, &h2), &rot2).unwrap();
        // Admit the rotted bytes to memory the way `admit` allows: the
        // entry is `verified`, so this disk read skips the hash.
        assert_eq!(c.get_shared(&h2).unwrap(), Some(Bytes::from(rot2)));
        assert!(c.in_memory(&h2));
        assert_eq!(c.get_verified(&h2).unwrap(), None);
        assert!(!c.contains(&h2));
        assert!(!c.in_memory(&h2));
    }

    #[test]
    fn verify_modes_parse() {
        assert_eq!(CacheVerify::parse("admit"), Some(CacheVerify::Admit));
        assert_eq!(CacheVerify::parse(" Always "), Some(CacheVerify::Always));
        assert_eq!(CacheVerify::parse("sometimes"), None);
        // Only the two documented names, no convenience aliases.
        assert_eq!(CacheVerify::parse("once"), None);
        assert_eq!(CacheVerify::parse("every"), None);
        assert_eq!(CacheVerify::default().as_str(), "admit");
        assert_eq!(CacheVerify::Always.to_string(), "always");
    }

    /// Eviction drops the victim's entry under the lock but used to unlink
    /// its file after releasing it; a dirty re-insert of the same hash in
    /// between had its fresh file deleted. Churn a tiny cache with clean
    /// fillers while other threads re-insert recently evicted hashes as
    /// dirty: every dirty chunk must stay readable.
    #[test]
    fn eviction_never_unlinks_a_reinserted_chunk() {
        let dir = TempDir::new().unwrap();
        // Room for ~16 chunks of 64 bytes.
        let c = std::sync::Arc::new(DiskCache::open(dir.path(), 16 * 64).unwrap());
        let shared = |i: u32| {
            let mut d = format!("shared {i} ").into_bytes();
            d.resize(64, b'x');
            d
        };
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let churners: Vec<_> = (0..4u32)
            .map(|t| {
                let c = c.clone();
                let stop = stop.clone();
                std::thread::spawn(move || {
                    let mut i = 0u32;
                    while !stop.load(Ordering::Relaxed) {
                        // Clean copies of the shared set plus fillers keep
                        // the LRU turning over the very hashes the dirty
                        // writers insert.
                        let d = shared(i % 64);
                        let _ = c.insert(&ChunkHash::of(&d), &d, ChunkState::Clean);
                        let mut f = format!("filler {t} {i} ").into_bytes();
                        f.resize(64, b'y');
                        let _ = c.insert(&ChunkHash::of(&f), &f, ChunkState::Clean);
                        i = i.wrapping_add(1);
                    }
                })
            })
            .collect();
        let writers: Vec<_> = (0..2u32)
            .map(|w| {
                let c = c.clone();
                std::thread::spawn(move || {
                    for n in 0..300u32 {
                        let d = shared((n * 2 + w) % 64);
                        let h = ChunkHash::of(&d);
                        if c.insert(&h, &d, ChunkState::Dirty).is_err() {
                            continue; // full of dirty chunks: fine
                        }
                        assert_eq!(
                            c.get(&h).unwrap().as_deref(),
                            Some(&d[..]),
                            "a dirty chunk lost its file"
                        );
                        // "Uploaded": make it evictable again.
                        c.set_state(&h, ChunkState::Clean);
                    }
                })
            })
            .collect();
        for w in writers {
            w.join().unwrap();
        }
        stop.store(true, Ordering::Relaxed);
        for t in churners {
            t.join().unwrap();
        }
        // Accounting matches the disk.
        for (hash, size, _) in c.entries() {
            let on_disk = fs::metadata(c.path_for(&hash)).map(|m| m.len());
            assert_eq!(
                on_disk.ok(),
                Some(size),
                "{hash:?} accounted but not on disk"
            );
        }
    }

    /// Directory-fsync ordering (power-loss durability of a pending row's
    /// chunk file). A real power cut cannot be injected from a unit test:
    /// these assert the order of renames and directory syncs the cache
    /// issues, through the `fs_log` hook, not what a kernel then persists.
    mod dir_sync {
        use super::*;

        fn hex_of(h: &ChunkHash) -> String {
            String::from_utf8(h.hex_ascii().to_vec()).unwrap()
        }

        /// A chunk whose hash starts with `prefix` (hex), by search.
        fn chunk_with_prefix(prefix: &str) -> (ChunkHash, Vec<u8>) {
            (0u32..)
                .map(|i| i.to_le_bytes().to_vec())
                .map(|d| (ChunkHash::of(&d), d))
                .find(|(h, _)| hex_of(h).starts_with(prefix))
                .expect("a chunk with the prefix exists")
        }

        fn log(c: &DiskCache) -> Vec<FsOp> {
            std::mem::take(&mut *c.fs_log.lock().unwrap())
        }

        fn syncs(ops: &[FsOp]) -> Vec<PathBuf> {
            ops.iter()
                .filter_map(|op| match op {
                    FsOp::SyncDir(p) => Some(p.clone()),
                    FsOp::Rename(_) => None,
                })
                .collect()
        }

        #[test]
        fn dirty_insert_syncs_bb_aa_root_after_the_rename_and_before_returning() {
            let dir = TempDir::new().unwrap();
            let c = DiskCache::open(dir.path(), 1 << 20).unwrap();
            let (h, d) = chunk(1, 100);
            c.insert(&h, &d, ChunkState::Dirty).unwrap();
            // The caller writes its pending row only after insert returned,
            // so everything logged here precedes the row.
            let path = c.chunk_path(&h);
            let bb = path.parent().unwrap().to_path_buf();
            let aa = bb.parent().unwrap().to_path_buf();
            assert_eq!(
                log(&c),
                vec![
                    FsOp::Rename(path),
                    FsOp::SyncDir(bb),
                    FsOp::SyncDir(aa),
                    FsOp::SyncDir(c.root.clone()),
                ]
            );
        }

        #[test]
        fn a_second_dirty_insert_into_a_synced_directory_syncs_only_bb() {
            let dir = TempDir::new().unwrap();
            let c = DiskCache::open(dir.path(), 1 << 20).unwrap();
            let (h1, d1) = chunk(1, 100);
            let prefix = &hex_of(&h1)[..4];
            let (h2, d2) = chunk_with_prefix(prefix);
            assert_ne!(h1, h2);
            c.insert(&h1, &d1, ChunkState::Dirty).unwrap();
            log(&c);
            c.insert(&h2, &d2, ChunkState::Dirty).unwrap();
            let ops = log(&c);
            assert_eq!(
                syncs(&ops),
                vec![c.chunk_path(&h2).parent().unwrap().to_path_buf()]
            );
        }

        #[test]
        fn a_new_bb_under_a_synced_aa_syncs_bb_and_aa_but_not_the_root() {
            let dir = TempDir::new().unwrap();
            let c = DiskCache::open(dir.path(), 1 << 20).unwrap();
            let (h1, d1) = chunk(1, 100);
            let aa = &hex_of(&h1)[..2];
            let (h2, d2) = (0u32..)
                .map(|i| i.to_le_bytes().to_vec())
                .map(|d| (ChunkHash::of(&d), d))
                .find(|(h, _)| hex_of(h).starts_with(aa) && hex_of(h)[2..4] != hex_of(&h1)[2..4])
                .unwrap();
            c.insert(&h1, &d1, ChunkState::Dirty).unwrap();
            log(&c);
            c.insert(&h2, &d2, ChunkState::Dirty).unwrap();
            let synced = syncs(&log(&c));
            assert_eq!(synced.len(), 2);
            assert!(!synced.contains(&c.root));
        }

        #[test]
        fn a_clean_insert_syncs_no_directory_and_the_next_dirty_one_covers_it() {
            let dir = TempDir::new().unwrap();
            let c = DiskCache::open(dir.path(), 1 << 20).unwrap();
            let (h1, d1) = chunk(1, 100);
            c.insert(&h1, &d1, ChunkState::Clean).unwrap();
            let ops = log(&c);
            assert_eq!(ops.len(), 1, "only the rename: {ops:?}");
            let (h2, d2) = chunk_with_prefix(&hex_of(&h1)[..4]);
            c.insert(&h2, &d2, ChunkState::Dirty).unwrap();
            // The Clean commit created the directories and synced none: the
            // Dirty one must sync bb, aa and the root.
            assert_eq!(syncs(&log(&c)).len(), 3);
        }

        #[test]
        fn a_dirty_insert_of_a_clean_resident_chunk_syncs_its_directory() {
            let dir = TempDir::new().unwrap();
            let c = DiskCache::open(dir.path(), 1 << 20).unwrap();
            let (h, d) = chunk(1, 100);
            c.insert(&h, &d, ChunkState::Clean).unwrap();
            log(&c);
            c.insert(&h, &d, ChunkState::Dirty).unwrap();
            assert_eq!(syncs(&log(&c)).len(), 3);
        }

        #[test]
        fn a_failed_directory_sync_fails_the_commit_and_leaves_no_entry() {
            let dir = TempDir::new().unwrap();
            let c = DiskCache::open(dir.path(), 1 << 20).unwrap();
            let (h, d) = chunk(1, 100);
            c.fail_dir_sync.store(1, Ordering::Relaxed);
            assert!(c.insert(&h, &d, ChunkState::Dirty).is_err());
            assert!(!c.contains(&h));
            assert!(!c.chunk_path(&h).exists());
            assert_eq!(c.usage().used, 0);
            c.insert(&h, &d, ChunkState::Dirty).unwrap();
            assert!(c.contains(&h));
        }

        #[test]
        fn a_failed_commit_keeps_an_entry_another_commit_merged_into() {
            let dir = TempDir::new().unwrap();
            let c = Arc::new(DiskCache::open(dir.path(), 1 << 20).unwrap());
            let (h, d) = chunk(1, 100);
            // Between A's rename and A's syncs, B merges Dirty into A's
            // entry and returns Ok (its caller would write a row now); then
            // A's first directory sync fails.
            let cache = Arc::clone(&c);
            let (bh, bd) = (h, d.clone());
            *c.after_rename.lock().unwrap() = Some(Box::new(move || {
                cache.insert(&bh, &bd, ChunkState::Dirty).unwrap();
                cache.fail_dir_sync.store(1, Ordering::Relaxed);
            }));
            assert!(c.insert(&h, &d, ChunkState::Dirty).is_err());
            assert!(c.contains(&h), "B's row would name this entry");
            assert!(c.chunk_path(&h).exists());
            assert_eq!(c.usage().used, 100);
            assert_eq!(c.get(&h).unwrap(), Some(d));
        }

        #[test]
        fn a_failed_commit_keeps_an_entry_created_again_after_its_own_was_evicted() {
            let dir = TempDir::new().unwrap();
            let c = Arc::new(DiskCache::open(dir.path(), 1 << 20).unwrap());
            let (h, d) = chunk(1, 100);
            // During A's slow sync its entry is evicted and C creates the
            // hash again (merges 0, Dirty, own rename and syncs, row
            // written); then A's sync fails and must not touch C's entry.
            let cache = Arc::clone(&c);
            let (ch, cd) = (h, d.clone());
            *c.after_rename.lock().unwrap() = Some(Box::new(move || {
                cache.remove(&ch).unwrap();
                cache.insert(&ch, &cd, ChunkState::Dirty).unwrap();
                cache.fail_dir_sync.store(1, Ordering::Relaxed);
            }));
            assert!(c.insert(&h, &d, ChunkState::Dirty).is_err());
            assert!(c.contains(&h), "C's row would name this entry");
            assert!(c.chunk_path(&h).exists());
            assert_eq!(c.usage().used, 100);
            assert_eq!(c.get(&h).unwrap(), Some(d));
        }

        #[test]
        fn a_spill_commit_merging_in_keeps_the_entry_when_the_creator_fails() {
            let dir = TempDir::new().unwrap();
            let c = Arc::new(DiskCache::open(dir.path(), 1 << 20).unwrap());
            let (h, d) = chunk(1, 100);
            let cache = Arc::clone(&c);
            let (bh, bd) = (h, d.clone());
            *c.after_rename.lock().unwrap() = Some(Box::new(move || {
                let mut sp = cache.begin_spill().unwrap();
                sp.write_all(&bd).unwrap();
                cache.commit_spill(&bh, sp, ChunkState::Dirty).unwrap();
                cache.fail_dir_sync.store(1, Ordering::Relaxed);
            }));
            assert!(c.insert(&h, &d, ChunkState::Dirty).is_err());
            assert!(c.contains(&h));
            assert!(c.chunk_path(&h).exists());
            assert_eq!(c.usage().used, 100);
        }

        #[test]
        fn a_failed_aa_or_root_sync_fails_the_commit_and_the_retry_syncs_all_three() {
            for fail_at in [2, 3] {
                let dir = TempDir::new().unwrap();
                let c = DiskCache::open(dir.path(), 1 << 20).unwrap();
                let (h, d) = chunk(1, 100);
                c.fail_dir_sync.store(fail_at, Ordering::Relaxed);
                assert!(c.insert(&h, &d, ChunkState::Dirty).is_err());
                assert!(!c.contains(&h));
                log(&c);
                c.insert(&h, &d, ChunkState::Dirty).unwrap();
                assert_eq!(syncs(&log(&c)).len(), 3, "fail_at {fail_at}");
            }
        }

        #[test]
        fn a_dirty_spill_commit_onto_a_clean_resident_entry_syncs_its_directories() {
            let dir = TempDir::new().unwrap();
            let c = DiskCache::open(dir.path(), 1 << 20).unwrap();
            let (h, d) = chunk(1, 100);
            c.insert(&h, &d, ChunkState::Clean).unwrap();
            log(&c);
            let mut sp = c.begin_spill().unwrap();
            sp.write_all(&d).unwrap();
            c.commit_spill(&h, sp, ChunkState::Dirty).unwrap();
            assert_eq!(syncs(&log(&c)).len(), 3);
        }

        #[test]
        fn a_recoverable_insert_keeps_dirty_but_syncs_nothing() {
            let dir = TempDir::new().unwrap();
            let c = DiskCache::open(dir.path(), 1 << 20).unwrap();
            let (h, d) = chunk(1, 100);
            c.insert_recoverable(&h, &d, ChunkState::Dirty).unwrap();
            assert!(syncs(&log(&c)).is_empty());
            assert_eq!(c.state_of(&h), Some(ChunkState::Dirty));
        }

        #[test]
        fn a_spill_commit_follows_the_same_rule() {
            let dir = TempDir::new().unwrap();
            let c = DiskCache::open(dir.path(), 1 << 20).unwrap();
            let (hd, dd) = chunk(1, 100);
            let (hc, dc) = chunk(2, 100);
            let mut sp = c.begin_spill().unwrap();
            sp.write_all(&dd).unwrap();
            c.commit_spill(&hd, sp, ChunkState::Pinned).unwrap();
            assert_eq!(syncs(&log(&c)).len(), 3);
            let mut sp = c.begin_spill().unwrap();
            sp.write_all(&dc).unwrap();
            c.commit_spill(&hc, sp, ChunkState::Clean).unwrap();
            assert!(syncs(&log(&c)).is_empty());
        }
    }
    /// The sync rule: a Clean commit does not `fdatasync` inline and its
    /// entry is untrusted until the background pass confirms it; a Dirty
    /// or Pinned entry is always synced (a Pinned promotion may wait for
    /// the pass). Uses the worker hold so each test sees the entry between
    /// the commit and its confirmation.
    #[test]
    fn the_sync_mode_follows_the_file_system_magic() {
        assert_eq!(
            SyncMode::for_fs_magic(0x0102_1994),
            SyncMode::Immediate,
            "tmpfs"
        );
        assert_eq!(
            SyncMode::for_fs_magic(0x8584_58f6),
            SyncMode::Immediate,
            "ramfs"
        );
        for disk in [0xEF53, 0x5846_5342, 0x9123_683E, 0x6969] {
            assert_eq!(
                SyncMode::for_fs_magic(disk),
                SyncMode::Background,
                "{disk:#x}"
            );
        }
        assert_eq!(SyncMode::for_fs_magic(0), SyncMode::Background);
    }

    #[test]
    fn an_immediate_cache_trusts_a_clean_commit_with_no_worker() {
        let dir = TempDir::new().unwrap();
        let c = DiskCache::open(dir.path(), 1 << 20).unwrap();
        c.immediate_sync.store(true, Ordering::Relaxed);
        let (h, d) = chunk(1, 4096);
        c.insert(&h, &d, ChunkState::Clean).unwrap();
        assert_eq!(c.is_synced(&h), Some(true));
        assert!(c.resident(&h).unwrap().verified);
        assert_eq!(c.sync_stats().queued, 0);
        assert!(
            c.sync_worker.lock().unwrap().is_none(),
            "no thread was started"
        );
        let (h2, d2) = chunk(2, 4096);
        let mut sp = c.begin_spill().unwrap();
        sp.write_all(&d2).unwrap();
        c.commit_spill(&h2, sp, ChunkState::Clean).unwrap();
        assert_eq!(c.is_synced(&h2), Some(true));
    }

    mod clean_sync {
        use super::*;

        fn held(dir: &TempDir) -> DiskCache {
            let c = DiskCache::open(dir.path(), 64 << 20).unwrap();
            c.hold_sync(true);
            c
        }

        fn data_syncs(c: &DiskCache) -> Vec<PathBuf> {
            std::mem::take(&mut *c.sync.data_syncs.lock().unwrap())
        }

        /// M1.1: no entry is non-Clean and unsynced, except a Pinned one
        /// the pass has yet to confirm.
        fn assert_invariant(c: &DiskCache) {
            let st = c.state.lock().unwrap();
            assert!(!st.entries.is_empty(), "the walk needs entries");
            for (hash, e) in &st.entries {
                let ok = e.state == ChunkState::Clean
                    || e.sync == Durability::Synced
                    || (e.state == ChunkState::Pinned && e.sync != Durability::Synced);
                assert!(ok, "{hash:?} is {:?} and {:?}", e.state, e.sync);
                assert!(
                    e.state != ChunkState::Dirty || e.sync == Durability::Synced,
                    "{hash:?} is Dirty and unsynced"
                );
            }
        }

        #[test]
        fn a_clean_insert_syncs_nothing_inline_and_the_pass_confirms_it() {
            let dir = TempDir::new().unwrap();
            let c = held(&dir);
            let (h, d) = chunk(1, 4096);
            c.insert(&h, &d, ChunkState::Clean).unwrap();
            assert_eq!(data_syncs(&c), Vec::<PathBuf>::new(), "no inline fdatasync");
            assert_eq!(c.is_synced(&h), Some(false));
            assert_eq!(c.sync_stats().queued, 1);
            c.sync_pass();
            assert_eq!(data_syncs(&c), vec![c.chunk_path(&h)]);
            assert_eq!(c.is_synced(&h), Some(true));
            assert_eq!(c.sync_stats().confirmed, 1);
            assert_eq!(c.sync_stats().queued, 0);
        }

        #[test]
        fn a_clean_spill_commit_syncs_nothing_inline_either() {
            let dir = TempDir::new().unwrap();
            let c = held(&dir);
            let (h, d) = chunk(1, 4096);
            let mut sp = c.begin_spill().unwrap();
            sp.write_all(&d).unwrap();
            c.commit_spill(&h, sp, ChunkState::Clean).unwrap();
            assert_eq!(data_syncs(&c), Vec::<PathBuf>::new());
            assert_eq!(c.is_synced(&h), Some(false));
        }

        #[test]
        fn the_worker_confirms_without_a_manual_pass() {
            let dir = TempDir::new().unwrap();
            let c = DiskCache::open(dir.path(), 64 << 20).unwrap();
            let (h, d) = chunk(1, 4096);
            c.insert(&h, &d, ChunkState::Clean).unwrap();
            // No `sync_pass`: only the worker thread can confirm it.
            let mut waited = 0;
            while c.sync_stats().confirmed < 1 && waited < 2000 {
                std::thread::sleep(std::time::Duration::from_millis(5));
                waited += 5;
            }
            assert_eq!(c.sync_stats().confirmed, 1, "the worker never ran");
            assert_eq!(c.is_synced(&h), Some(true));
        }

        #[test]
        fn dirty_and_pinned_inserts_sync_inline() {
            let dir = TempDir::new().unwrap();
            let c = held(&dir);
            let (hd, dd) = chunk(1, 4096);
            let (hp, dp) = chunk(2, 4096);
            c.insert(&hd, &dd, ChunkState::Dirty).unwrap();
            c.insert(&hp, &dp, ChunkState::Pinned).unwrap();
            assert_eq!(data_syncs(&c), vec![c.chunk_path(&hd), c.chunk_path(&hp)]);
            assert_eq!(c.is_synced(&hd), Some(true));
            assert_eq!(c.is_synced(&hp), Some(true));
            assert_eq!(c.sync_stats().queued, 0);
        }

        #[test]
        fn a_dirty_merge_onto_an_unsynced_clean_entry_ends_synced() {
            let dir = TempDir::new().unwrap();
            let c = held(&dir);
            let (h, d) = chunk(1, 4096);
            c.insert(&h, &d, ChunkState::Clean).unwrap();
            assert_eq!(c.is_synced(&h), Some(false));
            c.insert(&h, &d, ChunkState::Dirty).unwrap();
            assert_eq!(c.state_of(&h), Some(ChunkState::Dirty));
            assert_eq!(
                c.is_synced(&h),
                Some(true),
                "the row rests on a synced file"
            );
            assert_eq!(
                data_syncs(&c),
                vec![c.chunk_path(&h)],
                "its own copy was synced"
            );
            assert_eq!(fs::read(c.chunk_path(&h)).unwrap(), d);
            assert_eq!(c.usage().used, 4096);
            assert_invariant(&c);
        }

        #[test]
        fn a_dirty_spill_commit_onto_an_unsynced_clean_entry_replaces_its_file() {
            let dir = TempDir::new().unwrap();
            let c = held(&dir);
            let (h, d) = chunk(1, 4096);
            c.insert(&h, &d, ChunkState::Clean).unwrap();
            let mut sp = c.begin_spill().unwrap();
            sp.write_all(&d).unwrap();
            c.commit_spill(&h, sp, ChunkState::Dirty).unwrap();
            assert_eq!(c.is_synced(&h), Some(true));
            assert_eq!(c.state_of(&h), Some(ChunkState::Dirty));
            assert_eq!(data_syncs(&c), vec![c.chunk_path(&h)]);
            // The Clean commit's queued descriptor is moot now: the pass
            // neither syncs nor drops anything.
            c.sync_pass();
            assert_eq!(data_syncs(&c), Vec::<PathBuf>::new());
            assert_eq!(c.sync_stats().confirmed, 0);
            assert_eq!(c.sync_stats().failed, 0);
            assert!(c.contains(&h));
        }

        #[test]
        fn a_failed_confirmation_of_a_replaced_file_drops_nothing() {
            let dir = TempDir::new().unwrap();
            let c = held(&dir);
            let (h, d) = chunk(1, 4096);
            c.insert(&h, &d, ChunkState::Clean).unwrap();
            c.insert(&h, &d, ChunkState::Dirty).unwrap();
            data_syncs(&c);
            c.sync.fail_sync.store(1, Ordering::Relaxed);
            c.sync_pass();
            assert!(
                c.contains(&h),
                "the Dirty entry's file was never the failing one"
            );
            assert_eq!(
                c.sync.fail_sync.load(Ordering::Relaxed),
                1,
                "no sync was issued"
            );
        }

        #[test]
        fn a_dirty_merge_onto_a_rescanned_entry_ends_synced() {
            let dir = TempDir::new().unwrap();
            let (h, d) = chunk(1, 4096);
            {
                let c = held(&dir);
                c.insert(&h, &d, ChunkState::Clean).unwrap();
            }
            let c = held(&dir);
            assert_eq!(c.is_synced(&h), Some(false), "a scanned file is unsynced");
            c.insert(&h, &d, ChunkState::Dirty).unwrap();
            assert_eq!(c.is_synced(&h), Some(true));
            assert_invariant(&c);
        }

        #[test]
        fn a_pin_promotion_is_confirmed_by_the_pass() {
            let dir = TempDir::new().unwrap();
            let c = held(&dir);
            let (h, d) = chunk(1, 4096);
            c.insert(&h, &d, ChunkState::Clean).unwrap();
            assert!(c.set_state_if(&h, ChunkState::Clean, ChunkState::Pinned));
            assert_eq!(c.is_synced(&h), Some(false), "promotion does no inline I/O");
            assert_eq!(data_syncs(&c), Vec::<PathBuf>::new());
            assert!(!c.resident(&h).unwrap().verified, "refused until synced");
            assert_invariant(&c);
            c.sync_pass();
            assert_eq!(c.is_synced(&h), Some(true));
            assert_eq!(c.state_of(&h), Some(ChunkState::Pinned));
            assert!(c.resident(&h).unwrap().verified);
        }

        #[test]
        fn a_pin_insert_onto_an_unsynced_clean_entry_is_confirmed_by_the_pass() {
            let dir = TempDir::new().unwrap();
            let c = held(&dir);
            let (h, d) = chunk(1, 4096);
            c.insert(&h, &d, ChunkState::Clean).unwrap();
            c.insert(&h, &d, ChunkState::Pinned).unwrap();
            assert_eq!(c.state_of(&h), Some(ChunkState::Pinned));
            c.sync_pass();
            assert_eq!(c.is_synced(&h), Some(true));
            // A scanned entry has no descriptor in the queue: the insert
            // gives it one.
            drop(c);
            let c = held(&dir);
            assert_eq!(c.is_synced(&h), Some(false));
            c.insert(&h, &d, ChunkState::Pinned).unwrap();
            assert_eq!(c.is_synced(&h), Some(false), "no inline sync");
            c.sync_pass();
            assert_eq!(c.is_synced(&h), Some(true));
        }

        #[test]
        fn a_rescanned_pin_promotion_syncs_a_reopened_descriptor_then_hashes_on_read() {
            let dir = TempDir::new().unwrap();
            let (h, d) = chunk(1, 4096);
            {
                let c = held(&dir);
                c.insert(&h, &d, ChunkState::Clean).unwrap();
                c.sync_pass();
            }
            let c = held(&dir);
            assert!(c.set_state_if(&h, ChunkState::Clean, ChunkState::Pinned));
            c.sync_pass();
            assert_eq!(c.is_synced(&h), Some(true));
            assert_eq!(
                c.is_verified(&h),
                Some(false),
                "synced, but not hashed since"
            );
            assert!(!c.resident(&h).unwrap().verified);
            assert_eq!(c.get(&h).unwrap(), Some(d));
            assert!(c.resident(&h).unwrap().verified);
        }

        #[test]
        fn set_state_dirty_syncs_an_unsynced_entry_first() {
            let dir = TempDir::new().unwrap();
            let c = held(&dir);
            let (h, d) = chunk(1, 4096);
            c.insert(&h, &d, ChunkState::Clean).unwrap();
            assert!(c.set_state(&h, ChunkState::Dirty));
            assert_eq!(c.is_synced(&h), Some(true));
            assert_invariant(&c);
        }

        #[test]
        fn an_unsynced_entry_is_hashed_on_every_disk_read_and_never_trusted() {
            let dir = TempDir::new().unwrap();
            let c = held(&dir);
            let (h, d) = chunk(1, 4096);
            c.insert(&h, &d, ChunkState::Clean).unwrap();
            assert!(
                !c.resident(&h).unwrap().verified,
                "refused by passthrough and zero-copy"
            );
            assert_eq!(c.get(&h).unwrap(), Some(d.clone()));
            assert!(
                !c.resident(&h).unwrap().verified,
                "a read sets no trust bit"
            );
            // Rot the file after a read that passed: the next read still
            // hashes and catches it.
            let mut rot = d.clone();
            rot[7] ^= 0x40;
            fs::write(c.chunk_path(&h), &rot).unwrap();
            assert_eq!(c.get(&h).unwrap(), None);
            assert!(!c.contains(&h));
        }

        #[test]
        fn a_range_of_an_unsynced_entry_takes_the_hashing_path() {
            let dir = TempDir::new().unwrap();
            let c = held(&dir);
            let (h, d) = chunk(1, 1 << 20);
            c.insert(&h, &d, ChunkState::Clean).unwrap();
            let mut rot = d.clone();
            rot[1 << 19] ^= 1;
            fs::write(c.chunk_path(&h), &rot).unwrap();
            assert_eq!(
                c.get_range(&h, 0, 100).unwrap(),
                None,
                "the whole file was hashed"
            );
        }

        #[test]
        fn once_confirmed_the_entry_is_trusted_as_before() {
            let dir = TempDir::new().unwrap();
            let c = held(&dir);
            let (h, d) = chunk(1, 4096);
            c.insert(&h, &d, ChunkState::Clean).unwrap();
            c.sync_pass();
            assert!(c.resident(&h).unwrap().verified);
            let mut rot = d;
            rot[7] ^= 0x40;
            fs::write(c.chunk_path(&h), &rot).unwrap();
            assert_eq!(
                c.get(&h).unwrap(),
                Some(rot),
                "admit trusts a confirmed entry"
            );
        }

        #[test]
        fn a_failed_background_sync_drops_the_entry_and_counts_it() {
            let dir = TempDir::new().unwrap();
            let c = DiskCache::open(dir.path(), 64 << 20)
                .unwrap()
                .with_memory_cache(8 << 20);
            c.hold_sync(true);
            let (h, d) = chunk(1, 4096);
            c.insert(&h, &d, ChunkState::Clean).unwrap();
            c.admit_verified(&h, Bytes::from(d.clone()));
            assert!(c.in_memory(&h));
            c.sync.fail_sync.store(1, Ordering::Relaxed);
            c.sync_pass();
            assert!(!c.contains(&h), "the failing entry is gone");
            assert!(!c.in_memory(&h), "and its memory copy");
            assert!(!c.chunk_path(&h).exists());
            assert_eq!(c.get(&h).unwrap(), None);
            assert_eq!(c.usage().used, 0);
            assert_eq!(c.sync_stats().failed, 1);
            assert_eq!(c.sync_stats().confirmed, 0);
        }

        #[test]
        fn a_batch_syncs_every_descriptor_and_confirms_every_entry() {
            let dir = TempDir::new().unwrap();
            let c = held(&dir);
            let hs: Vec<_> = (1..=3).map(|i| chunk(i, 4096)).collect();
            for (h, d) in &hs {
                c.insert(h, d, ChunkState::Clean).unwrap();
            }
            c.sync_pass();
            let mut synced = data_syncs(&c);
            synced.sort();
            let mut want: Vec<_> = hs.iter().map(|(h, _)| c.chunk_path(h)).collect();
            want.sort();
            assert_eq!(synced, want, "each file's own descriptor");
            assert_eq!(c.sync_stats().confirmed, 3);
            assert!(hs.iter().all(|(h, _)| c.is_synced(h) == Some(true)));
        }

        #[test]
        fn a_failed_sync_in_a_batch_drops_only_its_entry() {
            let dir = TempDir::new().unwrap();
            let c = held(&dir);
            let hs: Vec<_> = (1..=3).map(|i| chunk(i, 4096)).collect();
            for (h, d) in &hs {
                c.insert(h, d, ChunkState::Clean).unwrap();
            }
            c.sync.fail_sync.store(1, Ordering::Relaxed);
            c.sync_pass();
            let kept = hs.iter().filter(|(h, _)| c.contains(h)).count();
            assert_eq!(kept, 2, "exactly the entry whose sync failed is gone");
            assert_eq!(c.sync_stats().failed, 1);
            assert_eq!(c.sync_stats().confirmed, 2);
            assert_eq!(c.usage().used, 2 * 4096);
        }

        #[test]
        fn a_failed_sync_of_a_pinned_promotion_drops_the_entry() {
            let dir = TempDir::new().unwrap();
            let c = held(&dir);
            let (h, d) = chunk(1, 4096);
            c.insert(&h, &d, ChunkState::Clean).unwrap();
            assert!(c.set_state_if(&h, ChunkState::Clean, ChunkState::Pinned));
            c.sync.fail_sync.store(1, Ordering::Relaxed);
            c.sync_pass();
            assert!(!c.contains(&h));
            assert_eq!(c.sync_stats().failed, 1);
        }

        #[test]
        fn a_restart_scan_hashes_after_a_sync_and_trusts_only_then() {
            let dir = TempDir::new().unwrap();
            let (h, d) = chunk(1, 4096);
            {
                let c = held(&dir);
                c.insert(&h, &d, ChunkState::Clean).unwrap();
                c.sync_pass();
            }
            let mut rot = d.clone();
            rot[9] ^= 0x10;
            fs::write(file_of(&dir, &h), &rot).unwrap();
            let c = held(&dir);
            assert_eq!(c.is_synced(&h), Some(false));
            assert_eq!(
                c.get(&h).unwrap(),
                None,
                "a rotted file is caught by the hash"
            );
            assert_eq!(data_syncs(&c), vec![c.chunk_path(&h)], "after a sync");
            assert!(!c.contains(&h));
            // An intact one: synced, hashed, then trusted.
            fs::create_dir_all(file_of(&dir, &h).parent().unwrap()).unwrap();
            fs::write(file_of(&dir, &h), &d).unwrap();
            let c = held(&dir);
            assert_eq!(c.get(&h).unwrap(), Some(d));
            assert_eq!(c.is_synced(&h), Some(true));
            assert!(c.resident(&h).unwrap().verified);
            assert_eq!(c.sync_stats().queued, 0, "no worker involved");
        }

        #[test]
        fn a_restart_scan_whose_sync_fails_drops_the_entry() {
            let dir = TempDir::new().unwrap();
            let (h, d) = chunk(1, 4096);
            {
                let c = held(&dir);
                c.insert(&h, &d, ChunkState::Clean).unwrap();
                c.sync_pass();
            }
            let c = held(&dir);
            c.sync.fail_sync.store(1, Ordering::Relaxed);
            assert_eq!(c.get(&h).unwrap(), None);
            assert!(!c.contains(&h));
            assert_eq!(c.sync_stats().failed, 1);
        }

        #[test]
        fn a_full_queue_leaves_the_entry_unsynced_without_blocking() {
            let dir = TempDir::new().unwrap();
            let c = held(&dir);
            let n = SYNC_QUEUE_MAX + 1;
            let chunks: Vec<_> = (0..n).map(|i| chunk(i as u8 + 1, 512)).collect();
            for (h, d) in &chunks {
                c.insert(h, d, ChunkState::Clean).unwrap();
            }
            assert_eq!(c.sync_stats().queued, SYNC_QUEUE_MAX);
            let (last, ld) = chunks.last().unwrap();
            assert_eq!(c.is_synced(last), Some(false));
            c.sync_pass();
            assert_eq!(c.sync_stats().confirmed, SYNC_QUEUE_MAX as u64);
            assert_eq!(
                c.is_synced(last),
                Some(false),
                "no descriptor was kept for it"
            );
            assert!(!c.resident(last).unwrap().verified);
            // Its first disk read syncs, then hashes, like a scanned file.
            data_syncs(&c);
            assert_eq!(c.get(last).unwrap().as_ref(), Some(ld));
            assert_eq!(data_syncs(&c), vec![c.chunk_path(last)]);
            assert_eq!(c.is_synced(last), Some(true));
        }

        #[test]
        fn a_removed_entrys_queued_descriptor_is_dropped_without_a_sync() {
            let dir = TempDir::new().unwrap();
            let c = held(&dir);
            let (h, d) = chunk(1, 4096);
            c.insert(&h, &d, ChunkState::Clean).unwrap();
            c.remove(&h).unwrap();
            c.sync_pass();
            assert_eq!(data_syncs(&c), Vec::<PathBuf>::new());
            assert_eq!(c.sync_stats().confirmed, 0);
        }

        #[test]
        fn a_forced_hash_of_an_unsynced_entry_sets_no_trust_bit() {
            let dir = TempDir::new().unwrap();
            let (h, d) = chunk(1, 4096);
            {
                let c = held(&dir);
                c.insert(&h, &d, ChunkState::Clean).unwrap();
                c.sync_pass();
            }
            let c = held(&dir);
            assert_eq!(c.get_verified(&h).unwrap(), Some(d));
            assert_eq!(c.is_verified(&h), Some(false), "hashed before any sync");
            assert_eq!(c.is_synced(&h), Some(false));
            assert_eq!(
                data_syncs(&c),
                Vec::<PathBuf>::new(),
                "an uploader reads, it does not sync"
            );
        }

        #[test]
        fn a_descriptor_queued_for_an_earlier_entry_is_not_synced_in_place_of_a_re_created_ones() {
            let dir = TempDir::new().unwrap();
            let c = held(&dir);
            let (h, d) = chunk(1, 4096);
            c.insert(&h, &d, ChunkState::Clean).unwrap();
            c.remove(&h).unwrap();
            c.insert(&h, &d, ChunkState::Clean).unwrap();
            assert_eq!(c.sync_stats().queued, 2);
            // The first sync that runs is the new entry's own, and it
            // fails: the entry goes. The earlier entry's descriptor is
            // skipped, not synced in its place.
            c.sync.fail_sync.store(1, Ordering::Relaxed);
            c.sync_pass();
            assert_eq!(
                data_syncs(&c),
                vec![c.chunk_path(&h)],
                "only the new entry's descriptor"
            );
            assert!(!c.contains(&h));
            assert_eq!(c.sync_stats().failed, 1);
        }

        /// M1: a sync that fails on the old inode, after a synced commit
        /// replaced the entry (same id), must not drop the new entry.
        #[test]
        fn a_failed_batch_sync_of_a_replaced_file_drops_nothing() {
            let dir = TempDir::new().unwrap();
            let c = Arc::new(held(&dir));
            let hs: Vec<_> = (1..=3).map(|i| chunk(i, 4096)).collect();
            for (h, d) in &hs {
                c.insert(h, d, ChunkState::Clean).unwrap();
            }
            let (h0, d0) = hs[0].clone();
            let cache = Arc::clone(&c);
            *c.sync.before_sync.lock().unwrap() = Some(Box::new(move || {
                cache.insert(&h0, &d0, ChunkState::Dirty).unwrap();
                let path = cache.chunk_path(&h0);
                cache.sync.fail_paths.lock().unwrap().push(path);
            }));
            c.sync_pass();
            assert!(
                c.contains(&hs[0].0),
                "the replaced entry's file never failed"
            );
            assert_eq!(c.state_of(&hs[0].0), Some(ChunkState::Dirty));
            assert_eq!(c.is_synced(&hs[0].0), Some(true));
            assert!(c.chunk_path(&hs[0].0).exists());
            assert_eq!(c.sync_stats().failed, 0);
        }

        /// M1, the first-read path.
        #[test]
        fn a_failed_first_read_sync_of_a_replaced_file_drops_nothing() {
            let dir = TempDir::new().unwrap();
            let (h, d) = chunk(1, 4096);
            {
                let c = held(&dir);
                c.insert(&h, &d, ChunkState::Clean).unwrap();
                c.sync_pass();
            }
            let c = Arc::new(held(&dir));
            assert_eq!(c.is_synced(&h), Some(false));
            let cache = Arc::clone(&c);
            let d2 = d.clone();
            *c.sync.before_sync.lock().unwrap() = Some(Box::new(move || {
                cache.insert(&h, &d2, ChunkState::Dirty).unwrap();
                let path = cache.chunk_path(&h);
                cache.sync.fail_paths.lock().unwrap().push(path);
            }));
            let _ = c.get(&h);
            assert_eq!(
                c.state_of(&h),
                Some(ChunkState::Dirty),
                "the Dirty entry stays"
            );
            assert_eq!(
                c.is_synced(&h),
                Some(true),
                "and stays trusted: its own file never failed"
            );
            assert!(c.chunk_path(&h).exists());
            assert_eq!(c.sync_stats().failed, 0);
        }

        /// S1: a thread the OS will not start must not hang the pass or
        /// strand entries Queued.
        #[test]
        fn a_sync_thread_that_cannot_start_falls_back_to_an_inline_sync() {
            let dir = TempDir::new().unwrap();
            let c = held(&dir);
            c.sync.fail_spawn.store(true, Ordering::Relaxed);
            let hs: Vec<_> = (1..=3).map(|i| chunk(i, 4096)).collect();
            for (h, d) in &hs {
                c.insert(h, d, ChunkState::Clean).unwrap();
            }
            c.sync_pass();
            assert_eq!(c.sync_stats().confirmed, 3);
            assert!(hs.iter().all(|(h, _)| c.is_synced(h) == Some(true)));
        }

        /// S2: a late failure must not unlink a file another cache's entry
        /// owns at the same path.
        #[test]
        fn a_late_failure_does_not_unlink_a_newer_owners_file() {
            let dir = TempDir::new().unwrap();
            let (h, d) = chunk(1, 4096);
            let a = held(&dir);
            a.insert(&h, &d, ChunkState::Clean).unwrap();
            // Another cache over the same directory takes the hash over
            // with a synced commit: a new file at the same path.
            let b = DiskCache::open(dir.path(), 64 << 20).unwrap();
            b.insert(&h, &d, ChunkState::Dirty).unwrap();
            a.sync.fail_sync.store(1, Ordering::Relaxed);
            a.sync_pass();
            assert!(!a.contains(&h), "a's own entry went");
            assert_eq!(a.sync_stats().failed, 1);
            assert!(b.chunk_path(&h).exists(), "b's file was unlinked");
            assert_eq!(b.get(&h).unwrap(), Some(d));
        }

        /// S3: the sync that makes a Queued entry Dirty uses the writer's
        /// own descriptor (and the worker will not sync it again).
        #[test]
        fn set_state_dirty_on_a_queued_entry_syncs_its_own_descriptor_once() {
            let dir = TempDir::new().unwrap();
            let c = held(&dir);
            let (h, d) = chunk(1, 4096);
            c.insert(&h, &d, ChunkState::Clean).unwrap();
            assert!(c.set_state(&h, ChunkState::Dirty));
            assert_eq!(c.sync_stats().queued, 0, "its job was taken");
            c.sync_pass();
            assert_eq!(
                data_syncs(&c),
                vec![c.chunk_path(&h)],
                "one sync, not a reopened one too"
            );
            assert_eq!(c.sync_stats().confirmed, 0);
        }

        #[test]
        fn set_state_dirty_fails_when_the_writers_descriptor_cannot_sync() {
            let dir = TempDir::new().unwrap();
            let c = held(&dir);
            let (h, d) = chunk(1, 4096);
            c.insert(&h, &d, ChunkState::Clean).unwrap();
            c.sync.fail_sync.store(1, Ordering::Relaxed);
            assert!(!c.set_state(&h, ChunkState::Dirty));
            assert_eq!(c.state_of(&h), Some(ChunkState::Clean));
            assert_eq!(c.is_synced(&h), Some(false));
            assert_ne!(c.is_verified(&h), Some(true), "no longer trusted");
        }

        /// S3: a Dirty entry whose confirmation fails is kept, untrusted.
        #[test]
        fn a_failed_sync_of_a_dirty_queued_entry_keeps_it_untrusted() {
            let dir = TempDir::new().unwrap();
            let c = held(&dir);
            let (h, d) = chunk(1, 4096);
            c.insert(&h, &d, ChunkState::Clean).unwrap();
            c.state.lock().unwrap().entries.get_mut(&h).unwrap().state = ChunkState::Dirty;
            c.sync.fail_sync.store(1, Ordering::Relaxed);
            c.sync_pass();
            assert_eq!(c.state_of(&h), Some(ChunkState::Dirty), "never dropped");
            assert_eq!(c.is_synced(&h), Some(false));
            assert!(!c.resident(&h).unwrap().verified);
            assert_eq!(c.is_verified(&h), Some(false));
        }

        /// S4: a pending chunk whose sync failed stays Dirty (protected),
        /// untrusted, and is synced and hashed again by its next read.
        #[test]
        fn restore_dirty_keeps_a_chunk_dirty_when_its_sync_fails() {
            let dir = TempDir::new().unwrap();
            let c = held(&dir);
            let (h, d) = chunk(1, 4096);
            c.insert(&h, &d, ChunkState::Clean).unwrap();
            c.sync.fail_sync.store(1, Ordering::Relaxed);
            assert_eq!(c.restore_dirty([h]), 1);
            assert_eq!(c.state_of(&h), Some(ChunkState::Dirty), "not evictable");
            assert_eq!(c.is_synced(&h), Some(false));
            assert!(c.prune_to(0).unwrap().freed_chunks == 0);
            assert_eq!(c.get(&h).unwrap(), Some(d), "the read syncs and hashes");
            assert_eq!(c.is_synced(&h), Some(true));
        }

        #[test]
        fn restore_dirty_marks_scanned_pending_chunks_synced() {
            let dir = TempDir::new().unwrap();
            let (h, d) = chunk(1, 4096);
            {
                let c = held(&dir);
                c.insert(&h, &d, ChunkState::Dirty).unwrap();
            }
            let c = held(&dir);
            assert_eq!(c.is_synced(&h), Some(false));
            assert_eq!(c.restore_dirty([h]), 1);
            assert_eq!(c.state_of(&h), Some(ChunkState::Dirty));
            assert_eq!(
                c.is_synced(&h),
                Some(true),
                "its row was enrolled after a sync"
            );
            assert_invariant(&c);
        }

        #[test]
        fn a_walk_over_every_state_changing_call_keeps_the_invariant() {
            let dir = TempDir::new().unwrap();
            let c = held(&dir);
            let (a, ad) = chunk(1, 1024);
            let (b, bd) = chunk(2, 1024);
            let (e, ed) = chunk(3, 1024);
            c.insert(&a, &ad, ChunkState::Clean).unwrap();
            assert_invariant(&c);
            c.insert(&a, &ad, ChunkState::Dirty).unwrap();
            assert_invariant(&c);
            c.insert(&b, &bd, ChunkState::Clean).unwrap();
            c.set_state_if(&b, ChunkState::Clean, ChunkState::Pinned);
            assert_invariant(&c);
            c.insert(&e, &ed, ChunkState::Clean).unwrap();
            c.set_state(&e, ChunkState::Dirty);
            assert_invariant(&c);
            c.set_state(&a, ChunkState::Clean);
            c.sync_pass();
            assert_invariant(&c);
            for h in [a, b, e] {
                assert!(c.is_synced(&h) == Some(true));
            }
        }
    }
}
