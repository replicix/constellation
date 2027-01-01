//! Chunks and publication: fetching committed chunks, sealing a
//! sequential writer's crossed chunks, and the flush that composes and
//! commits a write session's manifest (locally, or forwarded with rebase).

use super::commit_doubt::{Commit, Settled};
use super::give_way::{BOTH_CHANGED, NEWER_VERSION};
use super::shards::{Failed, Place};
use super::*;
use crate::recovery::conflict_name_for_path;
use constellation_control::proto::types::UnpublishedFile;

/// Sequential runs a write session follows at once ([`View::note_write`]).
const MAX_RUNS: usize = 8;
/// Whole dirty chunks a write seals under staging pressure, at most
/// ([`View::note_write`]).
const PRESSURE_SEALS: usize = 8;

/// How many times a forwarded whole-file manifest commit may rebase
/// onto a concurrent update before giving up with `EAGAIN`. Each pass
/// costs one round trip to the holder and loses only to a writer that
/// committed in between, so a handful of attempts absorbs a conflict
/// storm across a realistic writer set without spinning forever.
pub(super) const MANIFEST_COMMIT_ATTEMPTS: u32 = 8;

/// `CONSTELLATION_COMPOSE_CONCURRENCY`: how many chunks one flush composes
/// at once, its own thread included (default `min(CPUs, 8)`, like
/// `CONSTELLATION_ENCODE_CONCURRENCY`; `1` composes one at a time).
fn compose_concurrency() -> usize {
    static N: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *N.get_or_init(|| {
        std::env::var("CONSTELLATION_COMPOSE_CONCURRENCY")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or_else(|| {
                std::thread::available_parallelism()
                    .map(|n| n.get())
                    .unwrap_or(1)
                    .min(8)
            })
            .max(1)
    })
}

/// `CONSTELLATION_COMPOSE_MEMORY` (bytes, default 64 MiB): what the
/// compose workers beyond each flush's own thread may hold at once,
/// node-wide. A worker holds up to two chunks (the image it builds and,
/// transiently, the base chunk read from disk), so it is charged twice
/// the chunk size: at 4 MiB chunks the default admits eight, at 64 MiB
/// none (such a flush composes one chunk at a time, as before).
fn compose_memory() -> u64 {
    static N: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *N.get_or_init(|| {
        std::env::var("CONSTELLATION_COMPOSE_MEMORY")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(64 << 20)
    })
}

/// The bytes compose workers hold node-wide ([`compose_memory`]).
static COMPOSE_MEMORY_USED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Memory reserved in `used` (out of `limit`) for up to `want` extra
/// compose workers of `per` bytes each, as many as fit: the count
/// granted, released on drop.
pub(super) struct ComposeWorkers<'a> {
    used: &'a std::sync::atomic::AtomicU64,
    pub(super) granted: usize,
    per: u64,
}

impl<'a> ComposeWorkers<'a> {
    pub(super) fn reserve(
        used: &'a std::sync::atomic::AtomicU64,
        limit: u64,
        want: usize,
        per: u64,
    ) -> Self {
        use std::sync::atomic::Ordering::{AcqRel, Acquire};
        let mut granted = 0;
        while granted < want
            && used
                .fetch_update(AcqRel, Acquire, |now| {
                    now.checked_add(per).filter(|next| *next <= limit)
                })
                .is_ok()
        {
            granted += 1;
        }
        Self { used, granted, per }
    }
}

impl Drop for ComposeWorkers<'_> {
    fn drop(&mut self) {
        self.used.fetch_sub(
            self.per * self.granted as u64,
            std::sync::atomic::Ordering::AcqRel,
        );
    }
}

#[cfg(test)]
thread_local! {
    /// Tests: the compose concurrency of flushes on this thread, in
    /// place of [`compose_concurrency`]'s.
    pub(super) static COMPOSE_CONCURRENCY: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
    /// Tests: how long each chunk's compose is held, so the workers of a
    /// flush on this thread are seen to overlap.
    pub(super) static COMPOSE_HOLD: std::cell::Cell<Duration> =
        const { std::cell::Cell::new(Duration::ZERO) };
    /// Tests: the most chunks the last compose on this thread had in
    /// progress at once.
    pub(super) static COMPOSE_PEAK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Run `compose` on every chunk index in `jobs` — on the calling thread
/// and on as many scoped workers as [`compose_concurrency`] and
/// [`compose_memory`] admit — and return the outcomes in `jobs`' order.
/// The first failure (in `jobs`' order, among the chunks attempted) is
/// the result; after one, no worker starts another chunk. A panic in a
/// worker is resumed on the calling thread.
fn compose_each<T: Send>(
    jobs: &[u64],
    chunk_size: u32,
    compose: impl Fn(u64) -> Result<T, Code> + Sync,
) -> Result<Vec<T>, Code> {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
    #[cfg(not(test))]
    let concurrency = compose_concurrency();
    #[cfg(test)]
    let concurrency = COMPOSE_CONCURRENCY
        .with(|c| c.get())
        .unwrap_or_else(compose_concurrency);
    #[cfg(test)]
    let hold = COMPOSE_HOLD.with(|h| h.get());
    let want = concurrency.min(jobs.len()).saturating_sub(1);
    let workers = ComposeWorkers::reserve(
        &COMPOSE_MEMORY_USED,
        compose_memory(),
        want,
        2 * u64::from(chunk_size),
    );
    let next = AtomicUsize::new(0);
    let failed = AtomicBool::new(false);
    let (running, peak) = (AtomicUsize::new(0), AtomicUsize::new(0));
    /// A panicking compose stops the others from starting another chunk,
    /// as a failing one does (the panic is resumed after the joins).
    struct FailOnPanic<'a>(&'a AtomicBool);
    impl Drop for FailOnPanic<'_> {
        fn drop(&mut self) {
            if std::thread::panicking() {
                self.0.store(true, Relaxed);
            }
        }
    }
    let work = || {
        let _fail_on_panic = FailOnPanic(&failed);
        let mut done = Vec::new();
        while !failed.load(Relaxed) {
            let i = next.fetch_add(1, Relaxed);
            let Some(idx) = jobs.get(i) else {
                break;
            };
            peak.fetch_max(running.fetch_add(1, Relaxed) + 1, Relaxed);
            #[cfg(test)]
            std::thread::sleep(hold);
            let outcome = compose(*idx);
            running.fetch_sub(1, Relaxed);
            if outcome.is_err() {
                failed.store(true, Relaxed);
            }
            done.push((i, outcome));
        }
        done
    };
    if workers.granted == 0 {
        let done = work();
        #[cfg(test)]
        COMPOSE_PEAK.with(|p| p.set(peak.load(Relaxed)));
        return done.into_iter().map(|(_, outcome)| outcome).collect();
    }
    let mut done = std::thread::scope(|scope| {
        // Each worker works for the flush's op: the stall watchdog names
        // the stage a worker waits in (a chunk fetch from S3, say), not
        // only the flush's own.
        let spawned: Vec<_> = (0..workers.granted)
            .filter_map(|_| {
                let op = constellation_vfs::watch::current();
                std::thread::Builder::new()
                    .name("compose".into())
                    .spawn_scoped(scope, move || {
                        if let Some(op) = op {
                            op.adopt();
                        }
                        work()
                    })
                    .ok()
            })
            .collect();
        let mut done = work();
        for worker in spawned {
            match worker.join() {
                Ok(theirs) => done.extend(theirs),
                Err(panic) => std::panic::resume_unwind(panic),
            }
        }
        done
    });
    drop(workers);
    #[cfg(test)]
    COMPOSE_PEAK.with(|p| p.set(peak.load(Relaxed)));
    done.sort_unstable_by_key(|(i, _)| *i);
    let mut out = Vec::with_capacity(jobs.len());
    for (_, outcome) in done {
        out.push(outcome?);
    }
    // Every job ran unless one failed, and then the loop above returned.
    debug_assert_eq!(out.len(), jobs.len());
    Ok(out)
}

/// What `View::fail_write_session_naming` did to a session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SessionFate {
    /// None, or one that names none of the lost chunks.
    Untouched,
    /// Discarded: `EIO` once per open description.
    Failed,
    /// The inode is busy (another thread holds its operation lock): the
    /// session was not touched, and its chunks stay held.
    Busy,
}

/// What a test does between two steps of a write, once, on its thread.
#[cfg(test)]
pub(super) mod pause {
    use std::cell::Cell;
    type Hook = Cell<Option<Box<dyn FnOnce()>>>;

    thread_local! {
        /// Before a sealed chunk goes into the cache.
        pub static BEFORE_CACHED: Hook = const { Cell::new(None) };
        /// Before a chunk is named.
        pub static BEFORE_NAMED: Hook = const { Cell::new(None) };
    }

    pub(super) fn at(step: &'static std::thread::LocalKey<Hook>) {
        if let Some(hook) = step.take() {
            hook()
        }
    }
}

/// A file's committed state ([`View::load_committed`]).
pub(super) struct Committed {
    /// `None`: a node-private scratch file, or no such inode.
    pub(super) attr: Option<FileAttr>,
    /// Empty for no such inode, as for a file without content.
    pub(super) manifest: Manifest,
    /// `false`: no such inode, shared or private.
    pub(super) found: bool,
}

impl Committed {
    /// The size with no write session: the inode's. A `truncate` that made the
    /// file longer leaves its manifest's length as it was.
    pub(super) fn size(&self) -> u64 {
        self.attr
            .as_ref()
            .map_or(self.manifest.file_len, |attr| attr.size)
    }
}

impl View {
    pub(super) fn load_manifest(&self, ino: Ino) -> Result<Manifest, Code> {
        match self.meta.file_manifest(ino) {
            Ok(Some(bytes)) => Manifest::decode(&bytes).map_err(|_| Code::Io),
            Ok(None) => Ok(Manifest::empty(self.chunk_size)),
            Err(e) => Err(e.code()),
        }
    }

    /// The attributes and the manifest of `ino` as one commit left them: read
    /// one after the other, another node's commit can arrive in between, and
    /// what it wrote past the older manifest's end is taken for a hole.
    pub(super) fn load_committed(&self, ino: Ino) -> Result<Committed, Code> {
        let file = self.meta.attr_and_any_manifest(ino).map_err(|e| e.code())?;
        let found = file.is_some();
        let (attr, manifest) = file.unwrap_or((None, None));
        let manifest = match manifest {
            Some(bytes) => Manifest::decode(&bytes).map_err(|_| Code::Io)?,
            None => Manifest::empty(self.chunk_size),
        };
        Ok(Committed {
            attr,
            manifest,
            found,
        })
    }

    /// Resolve the sparse data-chunk map (following manifest spill).
    pub(super) fn chunk_list(&self, m: &Manifest) -> Result<SparseChunks, Code> {
        match &m.chunks {
            ChunkInfo::Inline(v) => Ok(v.clone()),
            ChunkInfo::Spilled(h) => {
                let blob = self.fetch_chunk(h)?;
                decode_chunk_list(&blob).map_err(|_| Code::Io)
            }
        }
    }

    /// The bytes of the file `manifest` describes, in order, for an export.
    /// A chunk that cannot be read ends it, named: nothing stands in for it.
    pub(crate) fn export_manifest(
        &self,
        manifest: &[u8],
        mut sink: impl FnMut(Bytes) -> bool,
    ) -> Result<(), String> {
        const SLICE: u64 = 1 << 20;
        let manifest = Manifest::decode(manifest).map_err(|e| format!("manifest: {e}"))?;
        let fetch = |hash: &ChunkHash| {
            self.fetch_chunk(hash)
                .map_err(|e| format!("chunk {} cannot be read: {e:?}", hash.to_hex()))
        };
        let chunks = match &manifest.chunks {
            ChunkInfo::Inline(chunks) => chunks.clone(),
            ChunkInfo::Spilled(list) => decode_chunk_list(&fetch(list)?)
                .map_err(|e| format!("chunk list {}: {e}", list.to_hex()))?,
        };
        let size = u64::from(manifest.layout.chunk_size);
        if size == 0 {
            return Err("manifest: chunk size 0".into());
        }
        let mut at = 0u64;
        while at < manifest.file_len {
            let index = at / size;
            let end = (index.saturating_add(1))
                .saturating_mul(size)
                .min(manifest.file_len);
            let start = usize::try_from(at - index * size).map_err(|e| e.to_string())?;
            let want = usize::try_from((end - at).min(SLICE)).map_err(|e| e.to_string())?;
            let mut out = Vec::with_capacity(want);
            if let Some(hash) = chunks.get(&index) {
                let chunk = fetch(hash)?;
                let start = start.min(chunk.len());
                out.extend_from_slice(&chunk[start..(start + want).min(chunk.len())]);
            }
            // (A hole, and what a chunk is short of its slot, read as zeros.)
            out.resize(want, 0);
            at += want as u64;
            if !sink(out.into()) {
                break;
            }
        }
        Ok(())
    }

    /// Get one chunk: cache first (memory, then the verified disk copy),
    /// then object store (inserted clean). An in-flight prefetch for the
    /// same chunk is awaited rather than duplicated. Shared bytes: a
    /// caller that edits them takes its own copy (`Vec::from`).
    pub(super) fn fetch_chunk(&self, hash: &ChunkHash) -> Result<Bytes, Code> {
        self.fetch_chunk_for_inode(None, hash)
    }

    /// A chunk another node forwarded in a manifest while it was still
    /// uploading there (`meta::store::remote`: only a sequencer has such
    /// manifests before the chunk is up) is in no store yet and no peer
    /// serves it: wait for its report rather than fail the read, up to
    /// `CONSTELLATION_REMOTE_CHUNK_WAIT_S`.
    pub(super) fn wait_forwarded_chunk(&self, hash: &ChunkHash) {
        if !self.meta.awaits_remote_chunk(hash).unwrap_or(false) {
            return;
        }
        let started = std::time::Instant::now();
        let limit = crate::upload::remote_chunk_wait();
        while started.elapsed() < limit && self.meta.awaits_remote_chunk(hash).unwrap_or(false) {
            std::thread::sleep(Duration::from_millis(10));
        }
        tracing::debug!(
            hash = %hash.to_hex(),
            waited_ms = started.elapsed().as_millis() as u64,
            "read waited for a chunk another node forwarded as pending"
        );
    }

    /// Bytes `[start, end)` of one chunk (clipped to its length) for a
    /// file read: from the cache by range, so a chunk the memory tier
    /// does not keep is not read whole for every read of it; whatever the
    /// cache cannot serve takes [`Self::fetch_chunk_for_inode`].
    pub(super) fn fetch_chunk_range_for_inode(
        &self,
        ino: Ino,
        hash: &ChunkHash,
        start: usize,
        end: usize,
    ) -> Result<Bytes, Code> {
        if let Ok(Some(data)) = self.cache.get_range(hash, start, end) {
            return Ok(data);
        }
        let chunk = self.fetch_chunk_for_inode(Some(ino), hash)?;
        let end = end.min(chunk.len());
        Ok(chunk.slice(start.min(end)..end))
    }

    pub(super) fn fetch_chunk_for_inode(
        &self,
        ino: Option<Ino>,
        hash: &ChunkHash,
    ) -> Result<Bytes, Code> {
        if let Ok(Some(data)) = self.cache.get_shared(hash) {
            return Ok(data);
        }
        // Everything past here may wait (a prefetch in flight, a
        // forwarded chunk, a peer, S3): a read tried inline with deferral
        // allowed stops here and goes to the completion pool instead.
        if super::io::cold_probe::refuse() {
            return Err(Code::Again);
        }
        if self.prefetch.claim_for_demand(hash) {
            if let Some(ino) = ino {
                self.prefetch.note_stall(ino);
                self.scan.note_stall(ino);
            }
        }
        if self.prefetch.is_inflight(hash) {
            constellation_vfs::watch::stage("chunk fetch: prefetch in flight");
            while self.prefetch.is_inflight(hash) {
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
        }
        if let Ok(Some(data)) = self.cache.get_shared(hash) {
            return Ok(data);
        }
        if let Some(ino) = ino {
            self.prefetch.note_stall(ino);
            self.scan.note_stall(ino);
        }
        constellation_vfs::watch::stage("chunk fetch: forwarded chunk wait");
        self.wait_forwarded_chunk(hash);
        if let Some(coop) = &self.coop {
            constellation_vfs::watch::stage("chunk fetch: coop (peers/S3)");
            return self
                .rt
                .block_on(coop.fetch(hash))
                .map(|data| {
                    // Verified in flight (a peer fetch hashes as it
                    // decodes, an S3 spill before it is committed): the
                    // memory tier can have them without a disk read
                    // (plan 38 §2.3).
                    let data = Bytes::from(data);
                    self.cache.admit_verified(hash, data.clone());
                    data
                })
                .map_err(|error| {
                    tracing::warn!(
                        hash = %hash.to_hex(),
                        error = %error,
                        "coop fetch failed"
                    );
                    Code::Io
                });
        }
        let mut data = None;
        let mut last_error = None;
        constellation_vfs::watch::stage("chunk fetch: S3");
        for attempt in 0..3 {
            let fetched = (|| {
                let mut spill = self
                    .cache
                    .begin_spill()
                    .map_err(|e| format!("begin_spill (plain): {e}"))?;
                let result = if self.store.is_e2e() {
                    let mut cipher = self
                        .cache
                        .begin_spill()
                        .map_err(|e| format!("begin_spill (cipher): {e}"))?;
                    self.rt.block_on(self.store.get_chunk_to_writer_e2e(
                        hash,
                        &mut cipher,
                        &mut spill,
                        DecodePriority::Demand,
                    ))
                } else {
                    self.rt
                        .block_on(self.store.get_chunk_to_writer(hash, &mut spill))
                }
                .map_err(|e| format!("get_chunk_to_writer: {e}"))?;
                let _ = result;
                spill.rewind().map_err(|e| format!("spill rewind: {e}"))?;
                let mut bytes = Vec::new();
                spill
                    .read_to_end(&mut bytes)
                    .map_err(|e| format!("spill read_to_end: {e}"))?;
                // No S3 proof: the GET did not read the condemned pointer
                // (`crate::s3_proof`).
                let _ = self.cache.commit_spill(hash, spill, ChunkState::Clean);
                self.cache.saw_in_s3(hash);
                // Hashed in flight by `get_chunk_to_writer` on their way
                // into the spill: the first read of this chunk is a
                // memory hit rather than a whole-file read and a second
                // hash (plan 38 §2.3).
                let bytes = Bytes::from(bytes);
                self.cache.admit_verified(hash, bytes.clone());
                Ok::<_, String>(bytes)
            })();
            match fetched {
                Ok(bytes) => {
                    data = Some(bytes);
                    break;
                }
                Err(error) => last_error = Some(error),
            }
            if attempt < 2 {
                std::thread::sleep(std::time::Duration::from_millis(50));
            }
        }
        let data = data.ok_or_else(|| {
            tracing::warn!(
                hash = %hash.to_hex(),
                attempts = 3,
                error = last_error.as_deref().unwrap_or("unknown"),
                "direct S3 chunk fetch failed after retries"
            );
            Code::Io
        })?;
        Ok(data)
    }

    /// Chunk `idx` (`len` bytes) as write session `ws` leaves it, into
    /// `data`: the bytes its writes delivered (`ws.written`, read from
    /// staging) laid over `base`'s content for the chunk — zeros where
    /// `base` has no chunk, past its length or the session's truncation
    /// floor (`WriteState::clip_base`), and in a chunk the session
    /// punched or zeroed whole (`zeroed`). The base's chunk is fetched
    /// only when the writes leave part of the chunk to it (plan 30 §M9 ×
    /// §M4: the base's chunk may be one only a departed holder had — an
    /// adopted, held manifest — and an overwrite must not depend on it).
    ///
    /// The one definition of a dirty chunk's content: the flush composes
    /// it over the base it commits on (rebasing re-composes it over the
    /// manifest that is current, 124cc95), a seal over the manifest
    /// current at the write that seals it (a sealed chunk's content is
    /// then fixed: the flush names its hash as is, and a rebase does not
    /// merge another writer's bytes into it — as before, when the seal
    /// froze the copy made at the first write), and a read of a dirty chunk
    /// over the manifest current at the read (`View::read_dirty`, the
    /// same rule piecewise). So a session reads back what its flush would
    /// publish were it to commit then; the staging file holds only the
    /// written bytes (finding 09; [`WriteState::written`]).
    pub(super) fn chunk_image(
        &self,
        ws: &WriteState,
        idx: u64,
        len: usize,
        base: &ImageBase<'_>,
        data: &mut Vec<u8>,
    ) -> Result<Option<StagedBase>, Code> {
        let start = idx * u64::from(self.chunk_size);
        let end = start + len as u64;
        data.clear();
        data.reserve(len);
        let floor = ws.base_floor(base.file_len);
        // The base chunk the image holds, and how much of it: what a
        // seal records for the chunk's later re-staging (`sealed_base`).
        let used = match base.chunks.get(&idx) {
            Some(hash)
                if start < floor && !ws.zeroed.contains(idx) && !ws.written.covers(start, end) =>
            {
                // Already in staging, if a read put it there
                // (`WriteState::staged_base`) and the disk still has it.
                let staged = ws
                    .staged_base_valid(idx, hash, start, floor, end)
                    .map(|valid| (valid as usize).min(len))
                    .filter(|valid| {
                        data.resize(len, 0);
                        ws.staging.read_at(start, &mut data[..*valid]).is_ok()
                    });
                let base_len = if staged.is_some() {
                    ws.staged_base[&idx].len
                } else {
                    let fetched = self.fetch_chunk(hash)?;
                    ws.forget_copy_damage(start, end);
                    data.clear();
                    data.extend_from_slice(&fetched);
                    data.resize(len, 0);
                    ws.clip_base(data, start, base.file_len);
                    fetched.len() as u64
                };
                let valid = base_len.min(floor - start).min(len as u64);
                Some(StagedBase {
                    hash: *hash,
                    len: base_len,
                    until: start + valid,
                })
            }
            _ => {
                data.resize(len, 0);
                None
            }
        };
        for (from, to) in ws.written.overlapping(start, end) {
            let rel = (from - start) as usize;
            ws.read_written(from, &mut data[rel..rel + (to - from) as usize])?;
        }
        Ok(used)
    }

    /// Get-or-create the pending write state for `ino`, allocating a
    /// fresh staging file (bounded-RAM, plan 07) the first time this
    /// inode is touched since its last flush.
    pub(super) fn write_state<'a>(
        &self,
        writes: &'a mut HashMap<Ino, WriteState>,
        ino: Ino,
        manifest: &Manifest,
    ) -> Result<&'a mut WriteState, Code> {
        self.write_state_by(writes, ino, manifest, WrittenBy::Program)
    }

    /// [`Self::write_state`] for a change that comes from `by`.
    pub(super) fn write_state_by<'a>(
        &self,
        writes: &'a mut HashMap<Ino, WriteState>,
        ino: Ino,
        manifest: &Manifest,
        by: WrittenBy,
    ) -> Result<&'a mut WriteState, Code> {
        let under = self.stage_under(ino, writes.get(&ino), by)?;
        if let std::collections::hash_map::Entry::Vacant(e) = writes.entry(ino) {
            debug_assert!(
                !self.truncates.running(ino),
                "a change that did not wait for the truncate (`lock_for_change`)"
            );
            // The inode's size is authoritative: a committed
            // `setattr(size)` (a truncate on this or another node whose
            // manifest commit has not happened, or never will) leaves the
            // manifest's `file_len` and chunks as they were. Below it the
            // manifest's content is valid; past it, it is dead.
            // (An unreadable size fails the write: the manifest's would
            // bring the dead bytes back, committed.)
            let size = self
                .meta
                .getattr(ino)
                .map_err(|e| e.code())?
                .map_or(manifest.file_len, |a| a.size);
            let mut staging = loop {
                let created = Staging::create(
                    &self.staging_dir,
                    ino,
                    crate::staging::next_gen(),
                    self.chunk_size,
                    self.session_staging_budget(),
                    self.host.fs.clone(),
                );
                match created {
                    // An earlier process's that could not be cleared.
                    Err(crate::staging::StagingError::Io(error))
                        if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                    created => break created.map_err(|e| staging_code(&e))?,
                }
            };
            staging.set_len_sparse(size).map_err(|e| staging_code(&e))?;
            e.insert(WriteState {
                staging,
                written_by: Default::default(),
                file_len: size,
                own_end: 0,
                own_cut: None,
                only_longer: false,
                base: Some(manifest.clone()),
                base_is_own: false,
                sealed: HashMap::new(),
                sealed_names: HashMap::new(),
                enrolling: Mutex::default(),
                enrolled: HashSet::new(),
                holes: crate::staging::DirtyRuns::default(),
                zeroed: crate::staging::DirtyRuns::default(),
                seal_buffer: Vec::new(),
                runs: Vec::new(),
                mtime_ns: None,
                ctime_ns: 0,
                written: Written::default(),
                staged_base: HashMap::new(),
                sealed_base: HashMap::new(),
                sealed_zeros: HashSet::new(),
                floor: (size < manifest.file_len).then_some(size),
                under: None,
                open: None,
            });
        }
        let ws = writes.get_mut(&ino).unwrap();
        ws.under = under;
        Ok(ws)
    }

    /// ADR-91 (M2 option A, N1): the grant `ino`'s session is stamped with: the
    /// one that the change about to be made is under, if the session has none
    /// yet, not only at its first write (what an unlocked write left before is
    /// published, or discarded, with what was written under the lock). Every
    /// write, truncate and allocation takes its session through
    /// [`Self::write_state`], after its fence (`lock_discard_tainted_for_write`).
    /// `EIO` when a grant ended since that fence (the op waited for the file's
    /// operation lock, or was throttled): staged without a stamp, the bytes would
    /// be committed by a publication that is past its own fence. Where a second
    /// program has brought the file's next grant since, the stamp is that one: the
    /// caller's own fence is asked after it is taken, and refuses.
    /// Two relaxed loads while this node holds no grant, lock or taint.
    ///
    /// A write made while no local lock is on the file gets no stamp. The
    /// grant can still be held here then: kept for the next local lock, or
    /// being released. After the release's last flush no later one could
    /// publish the stamped session, and it was discarded with everything
    /// written since. What was written under the lock is in the session that
    /// flush takes: it takes it under the inode's operation lock, which a
    /// write holds from its stamp until its bytes are in the session.
    pub(super) fn stage_under(
        &self,
        ino: Ino,
        ws: Option<&WriteState>,
        by: WrittenBy,
    ) -> Result<Option<constellation_meta::locks::GrantId>, Code> {
        let locks = self.meta.locks();
        let under = match ws.and_then(|ws| ws.under) {
            Some(under) => Some(under),
            None if locks.nothing_to_discard() => return Ok(None),
            None => locks
                .stage_under(ino, by == WrittenBy::Mapping, crate::locks::now())
                .map_err(|_| Code::Io)?,
        };
        if crate::locks::caller_fenced() {
            return Err(Code::Io);
        }
        Ok(under)
    }

    /// ADR-91 (M2 option A): the file token a publication of `ws` carries —
    /// the grant its data was stamped with, under the current id of its
    /// lineage held here, minted from the honour window now. `Ok(None)`:
    /// nothing was written under a grant. `Err`: the file's grant is no
    /// longer of that lineage (it ended and the file may have been granted
    /// since): the data must be discarded, never published under another
    /// token.
    fn flush_stamp(
        &self,
        ino: Ino,
        ws: &WriteState,
    ) -> Result<Option<constellation_meta::locks::LockToken>, StampMismatch> {
        let Some(under) = ws.under else {
            return Ok(None);
        };
        let locks = self.meta.locks();
        match locks.held(ino) {
            Some(h) if locks.lineage(h.id).contains(&under) => {
                Ok(Some(constellation_meta::locks::LockToken::minted(
                    h.id,
                    h.until,
                    crate::locks::now(),
                    constellation_platform::clock::protocol().id(),
                )))
            }
            _ => Err(StampMismatch),
        }
    }

    /// A detached session that must not be published (its stamp's grant
    /// ended): its staged bytes and the upload claims of its sealed chunks
    /// are dropped, the kernel's pages with them, and every open
    /// description reports `EIO` once (as [`Self::discard_lock_writes`]).
    fn discard_detached(&self, ino: Ino, mut ws: WriteState) {
        if ws.staging.is_damaged() {
            self.note_lost_writes(ino);
        }
        let enrolled: Vec<u64> = ws.enrolled.iter().copied().collect();
        for idx in enrolled {
            if let Err(error) = self.unseal(&mut ws, ino, idx) {
                tracing::warn!(ino, idx, %error, "withdrawing a discarded chunk's upload claim failed");
            }
        }
        ws.staging.discard();
        self.retire_writes(ino, Retired::Uncommitted);
        self.writes.note_gave_way(ino, Vec::new());
        self.meta.locks().note_discard(ino);
        tracing::warn!(
            target: "constellation::locks",
            ino,
            "discarded writes made under a lock grant this node no longer holds (EIO)"
        );
    }

    pub(super) fn drain_inode(&self, ino: Ino) -> Result<(), Code> {
        let Some(handle) = &self.sync else {
            return Ok(());
        };
        constellation_vfs::watch::stage("chunk drain (upload, core reply)");
        let (reply, receive) = tokio::sync::oneshot::channel();
        handle
            .tx
            .send(SyncRequest::DrainInode {
                ino,
                fsync: crate::fsync_wait::in_scope(),
                reply,
            })
            .map_err(|_| Code::Io)?;
        // On the `fsync` path (plan 39) the wait also ends on an interrupt
        // or the soft timeout, and the failure is classified for its
        // retry loop (`crate::fsync_wait`).
        match crate::fsync_wait::recv(&self.rt, receive) {
            Ok(Ok(())) => Ok(()),
            Ok(Err(failure)) => {
                if crate::fsync_wait::in_scope() {
                    tracing::debug!(error = %failure, class = failure.class.as_str(), ino, "fsync upload attempt failed");
                } else {
                    tracing::warn!(error = %failure, ino, "write-through upload failed");
                }
                crate::fsync_wait::note_sync_failure(&failure);
                Err(Code::Io)
            }
            Err(()) => Err(Code::Io),
        }
    }

    /// Note that `[offset, end)` was written, and seal the dirty chunks
    /// that made a sequential run move past (eager upload: a file larger
    /// than the cache streams through it). Byte continuity of a run is
    /// used instead of borrowing the read prefetcher's signal: it
    /// directly proves a sequential writer has crossed the boundary. Up
    /// to [`MAX_RUNS`] runs are followed at once (a multi-stream
    /// download writes at several fronts), and only what this write made
    /// a run cross is sealed: a rewrite inside a run (a header patched on
    /// every append) seals nothing. A later write into a sealed chunk
    /// re-admits and re-dirties that chunk.
    ///
    /// A random writer's chunks stay dirty until the flush, or until the
    /// node's staging is half full: then each write also seals up to
    /// [`PRESSURE_SEALS`] of its session's whole dirty chunks — well
    /// before `throttle_delay` slows writes (three quarters) or refuses
    /// them (full), and few at a time, as this runs under the write
    /// shard's lock.
    ///
    /// (A session on an existing file used to count the whole file as
    /// crossed, so each small overwrite re-sealed its whole chunk — read
    /// back, hashed, cached and uploaded: 4 KiB random writes into a
    /// 64 MiB file ran at 19-88 IOPS and left 11 GB of superseded chunks
    /// in the cache.)
    pub(super) fn note_write(
        &self,
        ino: Ino,
        ws: &mut WriteState,
        offset: u64,
        end: u64,
        base: &ImageBase<'_>,
    ) -> Result<(), Code> {
        let chunk = u64::from(self.chunk_size);
        let (start, old_end) = match ws
            .runs
            .iter()
            .position(|(s, e)| (*s..=*e).contains(&offset))
        {
            Some(i) => ws.runs.remove(i),
            None => {
                if ws.runs.len() == MAX_RUNS {
                    ws.runs.remove(0);
                }
                (offset, offset)
            }
        };
        let new_end = old_end.max(end);
        ws.runs.push((start, new_end));
        self.seal_chunks(ino, ws, old_end / chunk..new_end / chunk, base)?;
        if self.staging_budget.active().saturating_mul(2) >= self.staging_budget.budget() {
            let whole = ws.file_len / chunk;
            let victims: Vec<u64> = ws
                .staging
                .dirty_indices()
                .filter(|idx| *idx < whole)
                .take(PRESSURE_SEALS)
                .collect();
            self.seal_chunks(ino, ws, victims, base)?;
        }
        Ok(())
    }

    /// Seal `chunks` (whole ones) that are dirty: their content
    /// ([`Self::chunk_image`] over `base`, the manifest current at the
    /// write) goes into the cache as a pending upload, and their staged
    /// bytes are released.
    pub(super) fn seal_chunks(
        &self,
        ino: Ino,
        ws: &mut WriteState,
        chunks: impl IntoIterator<Item = u64>,
        base: &ImageBase<'_>,
    ) -> Result<(), Code> {
        let mut sealed_any = false;
        for idx in chunks {
            if !ws.staging.is_dirty(idx) || ws.sealed.contains_key(&idx) {
                continue;
            }
            let mut data = std::mem::take(&mut ws.seal_buffer);
            let used = match self.chunk_image(ws, idx, self.chunk_size as usize, base, &mut data) {
                Ok(used) => used,
                Err(code) => {
                    data.clear();
                    ws.seal_buffer = data;
                    return Err(code);
                }
            };
            let hash = self.store.hash(&data);
            if data.iter().all(|byte| *byte == 0) {
                ws.staging.release_chunk(idx);
                ws.staged_base.remove(&idx);
                let start = idx * u64::from(self.chunk_size);
                if !ws.zeroed.contains(idx)
                    && !ws.written.covers(start, start + u64::from(self.chunk_size))
                {
                    // A hole only as long as the base has nothing new there.
                    ws.sealed_zeros.insert(idx);
                    ws.set_sealed_base(idx, used);
                }
                ws.holes.mark(idx);
                ws.zeroed.mark(idx);
                data.clear();
                ws.seal_buffer = data;
                sealed_any = true;
                continue;
            }
            // It keeps the copy until the name does.
            let enrol = Enrol::begin(&self.cache, &self.meta, &hash);
            let known_durable = self
                .chunk_known_durable(&hash)
                .map_err(|error| error.code())?;
            if !known_durable {
                #[cfg(test)]
                pause::at(&pause::BEFORE_CACHED);
                crate::ship_gate::insert_dirty(&self.cache, &self.meta, &hash, &data)
                    .map_err(|_| Code::NoSpace)?;
                self.meta
                    .add_pending_upload(&hash, ino)
                    .map_err(|error| error.code())?;
                ws.enrolled.insert(idx);
            }
            // Only now: the watch takes a named chunk that is in neither place
            // for a lost one.
            let name = self.name_chunk(&hash);
            drop(enrol);
            ws.staging.release_chunk(idx);
            ws.staged_base.remove(&idx);
            ws.set_sealed_base(idx, used);
            ws.sealed.insert(idx, hash);
            ws.sealed_names.insert(idx, name);
            data.clear();
            ws.seal_buffer = data;
            sealed_any = true;
        }
        if sealed_any {
            self.nudge_sync();
        }
        Ok(())
    }

    /// Drop sealed chunk `idx` from the write session (it is being
    /// overwritten or punched). Its pending-upload claim stays: the copy
    /// uploads like any other, becomes Clean — durable, and evictable —
    /// and is garbage GC collects. Withdrawing the claim instead left a
    /// Dirty cache entry nothing would ever upload or evict: every chunk
    /// sealed and then written again leaked its cache space for good (a
    /// database's cache filled with them, and writes failed). Marking it
    /// Clean is no way out either: Clean means "in S3" to every check
    /// that skips an upload, so identical content written later went
    /// unuploaded, and its cache copy could be evicted — lost.
    pub(super) fn unseal(
        &self,
        ws: &mut WriteState,
        _ino: Ino,
        idx: u64,
    ) -> Result<Option<ChunkHash>, Code> {
        ws.enrolled.remove(&idx);
        ws.sealed_base.remove(&idx);
        ws.sealed_names.remove(&idx);
        if ws.sealed_zeros.remove(&idx) {
            // Its written bytes are known zeros, the others the base's.
            ws.zeroed.clear(idx);
        }
        Ok(ws.sealed.remove(&idx))
    }

    /// Whether S3 is known to hold `hash`: the cache entry is `Clean` or
    /// `Pinned` with a proof that has not expired ([`crate::s3_proof`]: GC
    /// may have deleted the chunk since an older one), and no pending row
    /// names the hash. Presence in the cache is not enough: a peer serves
    /// its `Dirty` writes during an epoch and the reader stores them
    /// `Clean`, and a `Dirty` entry may not have its row yet. The one
    /// predicate every "skip the enrolment" site uses.
    pub(super) fn chunk_known_durable(&self, hash: &ChunkHash) -> Result<bool, MetaError> {
        Ok(crate::s3_proof::is_fresh(&self.cache, &self.store, hash)
            && !self.meta.upload_pending_for_hash(hash)?)
    }

    /// Hold `hash`, which only this node's own state names, until the guard
    /// goes ([`crate::chunk_claims`]).
    pub(super) fn name_chunk(&self, hash: &ChunkHash) -> ChunkHold {
        #[cfg(test)]
        pause::at(&pause::BEFORE_NAMED);
        let hold = self.cache.name_chunk(hash);
        if self.cache.begin_watch() {
            self.rt.spawn(crate::chunk_claims::watch_named(
                Arc::downgrade(&self.cache),
                self.store.clone(),
                self.compression,
            ));
        }
        hold
    }

    /// Whether a manifest about to name `hash`, a chunk cached earlier (a
    /// sealed one, a scratch file's), must enrol it: it is pending, or its
    /// proof has expired. The cached copy is then `Dirty` and on the device,
    /// so that it stays until the upload pass has asked S3, and the caller
    /// drops the guard once the row is written. A copy already evicted is
    /// enrolled all the same: the pass finds the chunk in S3, or records it
    /// lost and holds the manifest back.
    fn must_enrol(&self, hash: &ChunkHash) -> Result<Option<Enrol>, Code> {
        let known = self.chunk_known_durable(hash);
        if known.map_err(|error| error.code())? {
            return Ok(None);
        }
        let enrol = Enrol::begin(&self.cache, &self.meta, hash);
        self.cache.make_dirty(hash).map_err(|error| {
            tracing::warn!(%hash, %error, "could not keep a chunk for its upload");
            match error {
                constellation_fs_core::CoreError::CacheFull { .. } => Code::NoSpace,
                _ => Code::Io,
            }
        })?;
        Ok(Some(enrol))
    }

    /// Enrol for `ino` every chunk `manifest` names that S3 is not known to
    /// hold: for a manifest composed some time ago, whose chunks went up
    /// then and which nothing in the log has named since.
    pub(super) fn enrol_unproven_chunks(&self, ino: Ino, manifest: &Manifest) -> Result<(), Code> {
        let mut enrols = Vec::new();
        for hash in &self.named_by(manifest)? {
            enrols.extend(self.must_enrol(hash)?);
        }
        let hashes: Vec<ChunkHash> = enrols.iter().map(Enrol::hash).collect();
        self.meta
            .add_pending_uploads(&hashes, ino)
            .map_err(|error| error.code())
    }

    /// Every chunk object `manifest` needs in S3: its chunks, and the blob
    /// its chunk list spilled into, which is stored as a chunk too.
    pub(super) fn named_by(&self, manifest: &Manifest) -> Result<BTreeSet<ChunkHash>, Code> {
        let mut named: BTreeSet<ChunkHash> = self.chunk_list(manifest)?.into_values().collect();
        if let ChunkInfo::Spilled(blob) = &manifest.chunks {
            named.insert(*blob);
        }
        Ok(named)
    }

    /// Make `manifest` the scratch file's: its chunks, which no log record
    /// names, are held until the file goes or is published
    /// ([`Self::scratch_gone`]), and those of its old manifest until the new
    /// one is in place.
    /// `Ok(false)`: it is not a private file any more, or being published.
    fn set_scratch_manifest(
        &self,
        ino: Ino,
        manifest: &[u8],
        ws: &WriteState,
    ) -> Result<bool, Code> {
        let names = self.named_by(&Manifest::decode(manifest).map_err(|_| Code::Io)?)?;
        let holds: Vec<ChunkHold> = names.iter().map(|hash| self.name_chunk(hash)).collect();
        let (len, mtime, ctime) = (ws.file_len, ws.mtime_ns, ws.commit_ctime());
        match (self.meta).scratch_set_manifest(ino, manifest, len, mtime, ctime) {
            Ok(()) => {}
            Err(MetaError::ScratchPublishing(_) | MetaError::NoEnt(_)) => return Ok(false),
            Err(error) => return Err(error.code()),
        }
        self.cache.keep_named(ino, names.into_iter().collect());
        drop(holds);
        // Unlinked since, perhaps through another view: whoever did it may
        // have let go of the names before they were taken here.
        if !matches!(self.meta.scratch_getattr(ino), Ok(Some(_)) | Err(_)) {
            self.scratch_gone(ino);
        }
        Ok(true)
    }

    /// The scratch file `ino` lost its name, or its last descriptor in this
    /// view: without either it goes, with what was written to it.
    pub(super) fn scratch_unnamed(&self, ino: Ino) {
        let open = self.opens.lock().unwrap().contains_key(&ino)
            || self
                .holds
                .as_ref()
                .is_some_and(|h| h.sources().has_handle(ino));
        if open {
            return;
        }
        match self.meta.scratch_forget(ino) {
            Ok(true) => {
                self.drop_writes(ino);
                self.scratch_gone(ino);
            }
            Ok(false) => {}
            Err(error) => tracing::warn!(ino, %error, "a removed scratch file stays until a mount"),
        }
    }

    /// The scratch file `ino` was removed or published.
    pub(super) fn scratch_gone(&self, ino: Ino) {
        self.cache.keep_named(ino, Vec::new());
    }

    /// Insert content as Dirty unless the local durable-set rung proves
    /// S3 already has it. Returns whether this inode must enrol a
    /// pending row; `ws` keeps the chunk `Dirty` until then.
    pub(super) fn cache_for_upload(
        &self,
        ws: &WriteState,
        hash: &ChunkHash,
        data: &[u8],
    ) -> Result<bool, Code> {
        let known_durable = self
            .chunk_known_durable(hash)
            .map_err(|error| error.code())?;
        if known_durable {
            return Ok(false);
        }
        let enrol = Enrol::begin(&self.cache, &self.meta, hash);
        ws.enrolling.lock().unwrap().push(enrol);
        crate::ship_gate::insert_dirty(&self.cache, &self.meta, hash, data)
            .map_err(|_| Code::NoSpace)?;
        Ok(true)
    }

    /// Flush an inode's pending writes: hash + upload chunks, write the
    /// new manifest. No-op when there is no pending state.
    ///
    /// The manifest commit is a namespace mutation, so it needs the
    /// lease — but the chunk uploads do not (content is immutable and
    /// content-addressed), which is why the gate sits just before the
    /// commit rather than at the top.
    ///
    /// Eager chunk upload is best-effort. The dirty cache entry is
    /// reserve-accounted and the sync task uploads all dirty chunks
    /// before publishing this manifest, so a transient reset on a
    /// healed S3 connection does not become application-visible EIO in
    /// local-fsync mode.
    ///
    /// [`Self::publish_inode`], then the write-through drain it leaves.
    pub(super) fn flush_inode(&self, ino: Ino, force_through: bool) -> Result<(), Code> {
        if self.publish_inode(ino, force_through)? {
            self.drain_inode(ino)?;
        }
        Ok(())
    }

    /// The publication half of [`Self::flush_inode`]: the inode's pending
    /// writes composed and their manifest committed at the sequencer.
    /// `Ok(true)`: the close acts as `through` and the caller still owes
    /// the inode's drain ([`Self::drain_inode`]: its chunks into S3)
    /// before it answers.
    ///
    /// The inode's operation lock is held from taking the session until
    /// the commit is answered, and no longer: that is what orders the
    /// file's publications (one commit at a time, each over the one
    /// before) and an mtime set against them. The drain only waits for
    /// what is already published to reach S3 — a `back` close leaves that
    /// to the background passes, and nothing waits for it — and every
    /// path that needs it (`fsync`, a lock release's flush, the next
    /// `through` close) drains the inode's pending chunks itself. Held
    /// across the drain, the lock made every read, write and close of the
    /// file wait one S3 round trip per close (xcheckfs
    /// `lock_traffic_concurrent_with_io`: four threads opening, writing
    /// and closing one file ran one close's upload at a time).
    pub(super) fn publish_inode(&self, ino: Ino, force_through: bool) -> Result<bool, Code> {
        // Nothing is confirmed for a number that two files have.
        self.move_apart(ino)?;
        let mut until = None;
        loop {
            match self.publish_unless_frozen(FileRef::exact(ino), force_through)? {
                Some(drain) => return Ok(drain),
                // The writes are for the file that the rename leaves under this
                // number, private or shared. (No lock is held here.)
                None => self.await_publish(ino, &mut until)?,
            }
        }
    }

    /// [`Self::publish_inode`], or `None`: a rename out of a scratch directory
    /// has the file, and the session is still there.
    pub(super) fn publish_unless_frozen(
        &self,
        file: FileRef,
        force_through: bool,
    ) -> Result<Option<bool>, Code> {
        let ino = file.ino;
        // The inode's operation lock, not its shard lock, is what keeps
        // per-inode request order across the publication: the session is
        // detached from its shard (its size stays visible to `getattr`
        // and `lookup`) so the compose and the commit — a forward — run
        // with no shard held (EC2 finding 1).
        let _op = self.inode_ops.lock(ino);
        // (These could be neither published nor kept aside a moment ago, and go once the
        // truncate is made.)
        if self.truncates.running(ino) && self.writes.has_session(ino) {
            return Err(Code::Io);
        }
        let Some(ws) = self.writes.detach(ino) else {
            return Ok(Some(false));
        };
        // Nothing to publish: no manifest commit, which would stamp both
        // times with its own (whatever the write that failed staged is
        // gone with it, as its error said).
        if ws.changed_nothing() {
            ws.staging.discard();
            self.retire_writes(ino, Retired::NothingChanged);
            return Ok(Some(false));
        }
        // Written, then unlinked while still open (here or on another
        // node): there is no name to publish the content under, and the
        // sequencer would refuse the manifest (`NotFound`). POSIX has the
        // descriptor's `write`/`fsync`/`close` succeed, and its reads see
        // the data: keep the session attached — this node's reads overlay
        // it — until the last close drops it with the inode
        // (`View::release`, [`Self::drop_writes`]).
        //
        // Only for an orphan this replica holds. An inode it merely lacks
        // is not known to be unlinked — speculation that installed it may
        // be rolled back and redone, the entry not in the log yet — so the
        // sequencer decides, below: taken for unlinked, the close of a
        // file another node had just created answered success, published
        // nothing, and the last close dropped the bytes (harness
        // `concurrent-create-no-excl`).
        if self.orphaned(ino) {
            // Reads of it answered `EIO` already: so does this.
            let damaged = ws.staging.is_damaged();
            self.writes.reattach(ino, ws);
            if damaged {
                return Err(Code::Io);
            }
            if !self.opens.lock().unwrap().contains_key(&ino) {
                self.keep_removed(ino)?;
            }
            return Ok(Some(false));
        }
        constellation_vfs::watch::stage("flush: compose and commit");
        // ADR-91 (M2 option A, N2): here, whoever publishes (a close, an
        // `fsync`, `syncfs`, a release's flush, an `O_SYNC` write, a rename
        // out of scratch) and whatever locks remain: the data's stamp, or
        // its discard when the stamped grant ended; the commit's tag names
        // the stamp, and the file is counted for the flush (R1: its grant
        // is not released while the commit may land).
        let stamp = match self.flush_stamp(ino, &ws) {
            Ok(stamp) => stamp,
            Err(StampMismatch) => {
                self.discard_detached(ino, ws);
                return Err(Code::Io);
            }
        };
        let _scope = self.cluster_locks().map(|l| l.flush_scope(ino, stamp));
        crate::locks::take_lapsed();
        REFUSED_COMMIT.with(|r| r.borrow_mut().take());
        // Plan 42 K1's fault point: a session dropped without becoming
        // the row (F13).
        let flushed = match crate::fault::commit_fault(|| self.path_below_view_root(ino)) {
            Some(crate::fault::CommitFault::Fail) => Err(FlushFail {
                errno: Code::Io,
                frozen: false,
                ws: None,
            }),
            Some(crate::fault::CommitFault::Lapse) => {
                crate::locks::note_lapsed();
                Err(FlushFail {
                    errno: Code::Io,
                    frozen: false,
                    ws: Some(Box::new(ws)),
                })
            }
            None => self.flush_detached(file, ws, force_through),
        };
        match flushed {
            Ok(drain) => {
                self.retire_writes(ino, Retired::Committed);
                Ok(Some(drain))
            }
            Err(FlushFail {
                ws: Some(ws),
                frozen: true,
                ..
            }) => {
                self.writes.reattach(ino, *ws);
                Ok(None)
            }
            Err(FlushFail {
                errno,
                ws: Some(ws),
                ..
            }) if crate::locks::take_lapsed() => {
                // Plan 30 §M14 phase 2: the sequencer refused the commit —
                // the lock grant these writes were made under had ended
                // (the fencing token; a grant this node still honoured
                // was re-sent, `mutate_op_rebasable`). They are never
                // published into the file, which the next lock holder may
                // have written since: they become a conflict copy beside
                // it (`.constellation-conflict/`, the replay drain's), and
                // every open description reports `EIO` once.
                Err(self.end_refused(ino, *ws, errno))
            }
            Err(FlushFail {
                errno,
                ws: Some(ws),
                ..
            }) => {
                self.writes.note_failed(ino, ws.file_len, errno);
                self.writes.reattach(ino, *ws);
                // (A suspend's or a handover's flush: no close will come.)
                self.drop_damaged_if_closed(ino);
                if errno == Code::NotFound {
                    // Unlinked by another node between the check above
                    // and the sequencer's answer: as above, once this
                    // replica has applied the unlink — the refusal raised
                    // the session watermark to the state it was answered
                    // from, and a replayed unlink of an inode the replica
                    // holds leaves the orphan record.
                    self.session_wait(&[ReadKey::Ino(ino)])?;
                    if self.orphaned(ino) {
                        return Ok(Some(false));
                    }
                    // An inode this replica never held, or held only
                    // through speculation that was rolled back (a
                    // takeover stranded the `Exists` hint's create): the
                    // sequencer has no such file, so nothing was written.
                    // Never a success — the session stays attached for a
                    // later close to retry, and the last close drops it
                    // only after answering this error (`View::release`).
                    return Err(Code::Stale);
                }
                Err(errno)
            }
            Err(FlushFail {
                errno, ws: None, ..
            }) => {
                self.retire_writes(ino, Retired::Uncommitted);
                Err(errno)
            }
        }
    }

    /// Whether `ino` (a shared-namespace inode, not a scratch one) is an
    /// orphan record on this replica: unlinked (`nlink == 0`) and kept
    /// for its open descriptors. Unlike [`Self::unlinked`], an inode the
    /// replica lacks altogether is not one.
    pub(super) fn orphaned(&self, ino: Ino) -> bool {
        self.try_orphaned(ino).unwrap_or(false)
    }

    /// [`Self::orphaned`] for a caller that lets go of what an orphan keeps.
    pub(super) fn try_orphaned(&self, ino: Ino) -> Result<bool, constellation_meta::MetaError> {
        if self.meta.scratch_getattr(ino)?.is_some() {
            return Ok(false);
        }
        Ok(self.meta.getattr(ino)?.is_some_and(|attr| attr.nlink == 0))
    }

    /// `NotEmpty` if the shared directory `attr`, about to be removed, holds
    /// private entries of this node.
    pub(super) fn no_private_entries(&self, attr: &FileAttr) -> Result<(), Code> {
        if attr.kind != InodeKind::Dir {
            return Ok(());
        }
        match self.meta.scratch_has_children(attr.ino) {
            Ok(false) => Ok(()),
            Ok(true) => Err(Code::NotEmpty),
            Err(e) => Err(e.code()),
        }
    }

    /// Whether `name` under `parent` is an entry of the node-private scratch
    /// area.
    pub(super) fn scratch_has(&self, parent: Ino, name: &str) -> Result<bool, Code> {
        let has = |parent| -> Result<bool, constellation_meta::MetaError> {
            Ok(self.meta.in_scratch(parent)? && self.meta.scratch_lookup(parent, name)?.is_some())
        };
        has(parent).map_err(|e| e.code())
    }

    /// Whether `ino` (a shared-namespace inode, not a scratch one) has no
    /// name left on this replica: an orphan record (`nlink == 0`, kept
    /// for its open descriptors), or gone from the replica altogether.
    pub(super) fn unlinked(&self, ino: Ino) -> bool {
        // (What cannot be read has a name: nothing is let go of on a guess.)
        match self.meta.scratch_getattr(ino) {
            Ok(None) => match self.meta.getattr(ino) {
                Ok(Some(attr)) => attr.nlink == 0,
                Ok(None) => true,
                Err(_) => false,
            },
            Ok(Some(_)) | Err(_) => false,
        }
    }

    /// `repair drop-held`: the chunks `ino`'s write session has sealed
    /// (`View::drop_writes` ends it), see [`constellation_meta::LiveSessions`].
    pub(crate) fn live_write_sessions(&self, ino: Ino) -> constellation_meta::LiveSessions {
        self.writes.live_sessions(ino)
    }

    /// `repair drop-held` dropped the lost chunks `lost` of `ino`: an
    /// attached write session that sealed one would compose a manifest
    /// naming what S3 never received on its next close. It is discarded
    /// like a lapsed lock's writes (`discard_lock_writes`): the bytes are
    /// gone with the chunk, every open description reports `EIO` once at
    /// its next close or `fsync`. `true` if there was such a session. A
    /// flush in flight holds the session detached and the inode's lock: it
    /// is not touched (the drop kept its chunks held for it).
    pub(crate) fn fail_write_session_naming(
        &self,
        ino: Ino,
        lost: &std::collections::BTreeSet<ChunkHash>,
    ) -> SessionFate {
        let Some(_op) = self.inode_ops.try_lock(ino) else {
            return SessionFate::Busy;
        };
        if !self.writes.names_any_of(ino, lost) || !self.discard_lock_writes(ino) {
            return SessionFate::Untouched;
        }
        self.meta.locks().note_discard(ino);
        tracing::error!(
            ino,
            "discarded the write session of a file whose chunk `repair drop-held` dropped: \
             the chunk is lost, the bytes cannot be published (EIO)"
        );
        SessionFate::Failed
    }

    /// Try once more to publish every write session, before the view or the
    /// node goes. Each file that still has unpublished writes, by its path and
    /// why, except a deleted file (once the sequencer has said so). Through the
    /// lock fence, as `sync_view`: writes made under a grant that has ended are
    /// discarded, and their file is named too. Every file is tried, whatever the
    /// one before met, until none could be published for `stall`. Kept writes of a file
    /// that is deleted but still open go into a conflict copy only if this is the `last`
    /// try: until then its program reads them.
    pub(crate) fn publish_left(&self, stall: Duration, last: bool) -> Vec<String> {
        let mut left = Vec::new();
        let mut progress = Instant::now();
        for ino in self.writes.pending_inos() {
            KEPT_ASIDE.take();
            let published = if progress.elapsed() >= stall {
                Err(Code::TimedOut)
            } else {
                self.lock_publish_gate(
                    ino,
                    constellation_vfs::Fh(0),
                    &mut super::lock_gate::Waiter::cancel(None),
                )
                .and_then(|_| self.publish_inode(ino, false).map(|_drain| ()))
                .or_else(|error| match error {
                    // Not lost: this node's disk has them, as a conflict copy.
                    _ if KEPT_ASIDE.take().is_some() => Ok(()),
                    Code::Stale if self.unlinked(ino) => Ok(()),
                    error => Err(error),
                })
                .and_then(|()| {
                    let open = || self.opens.lock().unwrap().contains_key(&ino);
                    match self.unlinked(ino) && (last || !open()) {
                        true => self.keep_removed(ino),
                        false => Ok(()),
                    }
                })
            };
            match published {
                Ok(_) => progress = Instant::now(),
                Err(error) => {
                    self.note_left(ino, error);
                    let path = self.place_of(ino).map(|place| place.path);
                    let path = path.unwrap_or_else(|| self.path_below_view_root(ino));
                    left.push(format!("{path} ({error})"));
                }
            }
        }
        left
    }

    /// The files with unpublished writes, by their paths.
    pub(crate) fn unpublished_files(&self) -> Vec<String> {
        let files = self.writes.pending_inos();
        files
            .iter()
            .map(|i| self.path_below_view_root(*i))
            .collect()
    }

    /// The files with writes that a flush, a close or an `fsync` could not publish,
    /// or that arrived with nobody left to publish them.
    fn failed(&self) -> impl Iterator<Item = (Ino, Failed)> + '_ {
        let files = self.writes.failed().into_iter();
        files.filter(|(ino, failed)| {
            !self.unlinked(*ino) || (failed.given_up && !self.writes.is_removed_here(*ino))
        })
    }

    pub(crate) fn failed_count(&self) -> u64 {
        self.failed().count() as u64
    }

    /// [`Self::failed`], at most `most` of them.
    pub(crate) fn failed_files(&self, most: usize) -> Vec<UnpublishedFile> {
        let file = |(ino, failed): (Ino, Failed)| UnpublishedFile {
            path: (self.meta.file_path(ino).ok())
                .filter(|path| !path.is_empty() && !self.unlinked(ino))
                .or_else(|| failed.place.map(|place| place.path))
                .unwrap_or_else(|| format!("ino-{ino}")),
            size: failed.len,
            since_unix_s: failed.since_s,
            error: failed.error.map_or_else(
                || "the file was closed when they arrived".into(),
                |error| error.to_string(),
            ),
        };
        self.failed().take(most).map(file).collect()
    }

    /// The last close of `ino` left its writes unpublished: said by its path.
    /// They stay for the next `fsync`, close or unmount.
    pub(super) fn note_left_unpublished(&self, ino: Ino) {
        if self.writes.has_changes(ino) && !self.unlinked(ino) {
            tracing::error!(
                ino,
                path = %self.path_below_view_root(ino),
                "the last close of a file could not publish its writes; this node keeps them and \
                 tries again at the file's next fsync, the next close after an open for writing, a \
                 suspend and the unmount, unless another node has saved a newer version by then: \
                 that one stays, and these go into a conflict copy"
            );
        }
    }

    /// Drop `ino`'s unpublished write session: its staged bytes, and the
    /// pending-upload claims of the chunks it sealed. `true` if there was
    /// one. For content that must never be published (a lapsed lock
    /// grant's, an unlinked file's at its last close).
    pub(super) fn drop_writes(&self, ino: Ino) -> bool {
        // After any flush of the file in flight (it holds the session
        // detached from its shard).
        let _op = self.inode_ops.lock(ino);
        let ws = self.writes.lock(ino).remove(&ino);
        self.writes.forget_failed(ino);
        let Some(mut ws) = ws else {
            return false;
        };
        // Plan 42 §5.1.5: the kernel's pages hold what this session wrote,
        // which the view will never answer now.
        if !ws.changed_nothing() {
            self.inflight.invalidate_uncommitted(ino);
        }
        let enrolled: Vec<u64> = ws.enrolled.iter().copied().collect();
        for idx in enrolled {
            if let Err(error) = self.unseal(&mut ws, ino, idx) {
                tracing::warn!(ino, idx, %error, "withdrawing a dropped chunk's upload claim failed");
            }
        }
        ws.staging.discard();
        true
    }

    /// After a flush that answered `ESTALE`: another node deleted `ino`, and its
    /// orphan is gone too. With no descriptor left here nobody can publish or
    /// read its writes: they go, as at the last close of a deleted file.
    pub(super) fn drop_deleted_if_closed(&self, ino: Ino) {
        let _op = self.inode_ops.lock(ino);
        if self.opens.lock().unwrap().contains_key(&ino)
            || self.unlinked_referenced(ino)
            || !self.unlinked(ino)
        {
            return;
        }
        if self.keep_removed(ino).is_ok() {
            self.drop_writes(ino);
        }
    }

    /// Drop `ino`'s write session if the disk lost bytes of it and no
    /// descriptor is left to write them again: every close answered `EIO`
    /// for it, and the file is what is committed of it from here on. Decided
    /// under the inode's operation lock: no flush has the session detached,
    /// and a write of a file opened again meanwhile either joined it (then
    /// the file is open, and it stays) or starts a new one.
    pub(super) fn drop_damaged_if_closed(&self, ino: Ino) {
        // (Most closes: they wait for no flush of the file.)
        if !self.writes.has_session(ino) {
            return;
        }
        let _op = self.inode_ops.lock(ino);
        if self.opens.lock().unwrap().contains_key(&ino) || !self.writes.is_damaged(ino) {
            return;
        }
        self.drop_writes(ino);
        tracing::error!(
            ino,
            "dropped the writes of a closed file the local disk had lost bytes of (EIO at its \
             close); the file keeps its last committed content"
        );
    }

    /// `ino`'s writes are being discarded for another reason (its lock grant
    /// ended) and the disk had lost bytes of them: while the file is open,
    /// `fsync` and close go on answering `EIO` ([`View::lost_writes`]).
    pub(super) fn note_lost_writes(&self, ino: Ino) {
        let opens = self.opens.lock().unwrap();
        if opens.contains_key(&ino) {
            self.lost_writes.lock().unwrap().insert(ino);
        }
    }

    /// [`Self::flush_inode`]'s body, on a detached session: `Ok(true)`
    /// when the published chunks still have to be drained to S3 before
    /// the close returns (write-through).
    pub(super) fn flush_detached(
        &self,
        file: FileRef,
        mut ws: WriteState,
        force_through: bool,
    ) -> Result<bool, FlushFail> {
        let ino = file.ino;
        // Nothing is committed yet: the session is put back as it was, and the
        // next flush publishes it.
        let kept = |errno, ws| FlushFail {
            errno,
            frozen: false,
            ws: Some(Box::new(ws)),
        };
        // What became of the commit before comes first: laid over the file a
        // second time, it could replace what another node wrote since.
        match self.settle_open_commit(ino, &mut ws) {
            Ok(Some(Settled::Landed { more: false })) => {
                self.recall_after_own_commit(ino);
                ws.staging.discard();
                return Ok(self.owes_drain(force_through));
            }
            Ok(Some(Settled::Landed { more: true } | Settled::NeverRan) | None) => {}
            Err(errno) => return Err(kept(errno, ws)),
        }
        let epoch_active = self.epoch_is_active();
        let base = match &ws.base {
            Some(m) => m.clone(),
            None => match self.load_manifest(ino) {
                Ok(base) => base,
                Err(errno) => return Err(kept(errno, ws)),
            },
        };
        let (manifest_bytes, dirty_hashes) = match self.compose_manifest(&ws, &base, ws.file_len) {
            Ok(composed) => composed,
            // (With damaged staging every `fsync` and close answers `EIO`
            // until the blocks are written again, whoever flushed first:
            // `Staging::is_damaged`.)
            Err(errno) => return Err(kept(errno, ws)),
        };
        let frozen = |ws| FlushFail {
            errno: Code::Io,
            frozen: true,
            ws: Some(Box::new(ws)),
        };
        // (Unreadable: the content could be committed to the wrong file.)
        let scratch = match self.file_now(file) {
            Ok(FileOf::Private) => true,
            Ok(FileOf::Shared) => false,
            Ok(FileOf::Publishing) => return Err(frozen(ws)),
            Err(errno) => return Err(kept(errno, ws)),
        };
        if scratch {
            let set = self
                .meta
                .add_pending_uploads(&dirty_hashes, ino)
                .map_err(|e| e.code())
                .and_then(|()| self.set_scratch_manifest(ino, &manifest_bytes, &ws));
            return match set {
                Ok(true) => {
                    ws.staging.discard();
                    Ok(force_through)
                }
                Ok(false) => Err(frozen(ws)),
                Err(errno) => Err(kept(errno, ws)),
            };
        }
        let floor = ws.floor;
        let mut done = self.finish_flush(
            ino,
            ws,
            base,
            manifest_bytes,
            dirty_hashes,
            force_through,
            epoch_active,
        );
        // A commit that conflicted dropped a cut from before the session
        // (`commit_manifest_with_rebase`). The session keeps its old base, so
        // it needs that cut again. The value cannot be out of date: only this
        // flush has the session (a truncate waits for the inode's operation
        // lock, and another node's cut changes the manifest, not a session),
        // and a commit changes nothing else that belongs to the old base
        // (`own_cut`, `file_len`).
        if let Err(FlushFail { ws: Some(ws), .. }) = &mut done {
            ws.floor = floor;
        }
        done
    }

    /// Compose the whole-file manifest this flush publishes: `base`'s
    /// chunks, minus holes and anything past `file_len`, with this
    /// flush's sealed and staged chunks laid over the top. Also returns
    /// the chunks newly sealed into the cache as dirty, which the
    /// manifest commit enrols as pending uploads.
    ///
    /// Separate from [`Self::flush_inode`] so that a commit the holder
    /// rejects for a stale base can be recomposed against the manifest
    /// that *is* current, without a second copy of this logic.
    pub(super) fn compose_manifest(
        &self,
        ws: &WriteState,
        base: &Manifest,
        file_len: u64,
    ) -> Result<(Vec<u8>, Vec<ChunkHash>), Code> {
        let cs = u64::from(self.chunk_size);
        // A manifest's content is valid only below its `file_len`
        // (`replay::clip_manifest`). A clipped *spilled* manifest keeps
        // its chunk list (the clip cannot rewrite the spill blob), so
        // the entries at or past `file_len` are dead: dropped here, or
        // the re-cut below measured one against a base it lies outside
        // of (`chunk_len`'s debug assertion; the truncate/fallocate fuzz
        // seed 34, a truncate to 32 of a ten-chunk file).
        let mut old_hashes = self.chunk_list(base)?;
        old_hashes.retain(|index, _| *index * cs < base.file_len);
        let layout = replicix_chunkfmt::ChunkLayout::new(self.chunk_size);
        let n_chunks = layout.chunk_count(file_len);
        let floor = ws.base_floor(base.file_len);
        let mut new_hashes: SparseChunks = old_hashes
            .iter()
            .filter(|(index, _)| **index < n_chunks && !ws.holes.contains(**index))
            // Wholly past a truncation: dead, a hole now.
            .filter(|(index, _)| **index * cs < floor)
            .map(|(index, hash)| (*index, *hash))
            .collect();
        // Every chunk this flush seals into the cache as Dirty: the
        // durable pending-upload set this manifest commit journals
        // (plan 07 step 1). Each chunk is sealed with only its own
        // image in memory (read its written ranges, hash, insert, drop
        // the buffer), so peak RSS stays O(chunk_size) per compose
        // worker — never O(file_len), 07's whole point — and the workers
        // are bounded node-wide ([`compose_each`]).
        let mut dirty_hashes: Vec<ChunkHash> = Vec::new();
        let image_base = ImageBase {
            chunks: &old_hashes,
            file_len: base.file_len,
        };
        // Sealed over a base that is not `base`'s any more: made again.
        let sealed = ws.sealed.iter().map(|(idx, hash)| (*idx, Some(*hash)));
        let zeros = ws.sealed_zeros.iter().map(|idx| (*idx, None));
        let mut made_again = HashSet::new();
        for (idx, copy) in sealed.chain(zeros).filter(|(idx, _)| *idx < n_chunks) {
            let len = layout.chunk_len(file_len, idx) as usize;
            if !ws.sealed_over_another_base(idx, len, self.chunk_size, &image_base) {
                continue;
            }
            made_again.insert(idx);
            // (Each one read before the next: one or two chunks in memory.)
            let data = self.sealed_again(ws, idx, copy, len, &image_base)?;
            if data.iter().all(|byte| *byte == 0) {
                new_hashes.remove(&idx);
                continue;
            }
            let hash = self.store.hash(&data);
            if self.cache_for_upload(ws, &hash, &data)? {
                dirty_hashes.push(hash);
            }
            new_hashes.insert(idx, hash);
        }
        for (&idx, hash) in &ws.sealed {
            if idx >= n_chunks || made_again.contains(&idx) {
                continue;
            }
            // Uploaded since it was sealed is not enough: no manifest has
            // named the chunk yet, and the session may be days old.
            if let Some(enrol) = self.must_enrol(hash)? {
                ws.enrolling.lock().unwrap().push(enrol);
                dirty_hashes.push(*hash);
            }
            new_hashes.insert(idx, *hash);
        }
        // A dirty chunk starts from `base`'s committed content — not
        // what was current when the session first wrote it — with just
        // the byte ranges this flush's own `write()` calls delivered
        // replayed on top (`chunk_image`). Otherwise a chunk two nodes
        // disjointly patch converges on whichever writer commits last,
        // each writer's copy of the base silently reproducing the
        // *other* writer's bytes as they were before its patch landed
        // (124cc95).
        //
        // The chunks are independent — content-addressed, each its own
        // cache file — so they are composed in parallel (finding 09):
        // with frequent `fsync`s a random writer dirties most of a
        // file's chunks per flush, and one at a time the flush waited
        // for each chunk's hash and its cache insert's `fdatasync` in
        // turn. Each insert is still durable before this returns, so
        // the order the commit relies on — every chunk in the cache
        // (durable) before the manifest that names it is journaled and
        // its pending rows inserted (plan 07) — is unchanged, and so is
        // the result: the outcomes are applied in chunk order, the
        // manifest and the pending list are the sequential compose's,
        // byte for byte. A failure fails the compose as before (the
        // workers start no further chunk); chunks other workers had
        // already cached stay Dirty entries no row names, as those
        // before a failing chunk always did.
        let jobs: Vec<u64> = ws
            .staging
            .dirty_indices()
            .filter(|idx| *idx < n_chunks)
            .collect();
        let outcomes = compose_each(&jobs, self.chunk_size, |idx| {
            let mut data = Vec::new();
            let len = layout.chunk_len(file_len, idx) as usize;
            self.chunk_image(ws, idx, len, &image_base, &mut data)?;
            if data.iter().all(|byte| *byte == 0) {
                return Ok(None);
            }
            let hash = self.store.hash(&data);
            let dirty = self.cache_for_upload(ws, &hash, &data)?;
            Ok(Some((hash, dirty)))
        })?;
        for (idx, outcome) in jobs.into_iter().zip(outcomes) {
            match outcome {
                None => {
                    new_hashes.remove(&idx);
                }
                Some((hash, dirty)) => {
                    if dirty {
                        dirty_hashes.push(hash);
                    }
                    new_hashes.insert(idx, hash);
                }
            }
        }
        // An untouched old chunk needs re-cutting when its length changed
        // (the tail after a truncate-down) or a truncation point falls
        // inside it (its bytes past the point are dead: zeroed, even when
        // the file was extended past them again).
        let straddle = (floor < file_len && !floor.is_multiple_of(cs) && floor / cs < n_chunks)
            .then_some(floor / cs);
        let recut: Vec<u64> = n_chunks
            .checked_sub(1)
            .into_iter()
            .chain(straddle)
            .collect::<std::collections::BTreeSet<u64>>()
            .into_iter()
            .collect();
        for idx in recut {
            if !ws.staging.is_dirty(idx) && !ws.sealed.contains_key(&idx) && !ws.holes.contains(idx)
            {
                if let Some(h) = old_hashes.get(&idx) {
                    let expect_len = layout.chunk_len(file_len, idx) as usize;
                    let old_len = base.layout.chunk_len(base.file_len.max(1), idx) as usize;
                    if old_len != expect_len || Some(idx) == straddle {
                        let mut data = Vec::from(self.fetch_chunk(h)?);
                        data.resize(expect_len, 0);
                        ws.clip_base(&mut data, idx * cs, base.file_len);
                        if data.iter().all(|byte| *byte == 0) {
                            new_hashes.remove(&idx);
                        } else {
                            let hash = self.store.hash(&data);
                            if self.cache_for_upload(ws, &hash, &data)? {
                                dirty_hashes.push(hash);
                            }
                            new_hashes.insert(idx, hash);
                        }
                    }
                }
            }
        }
        let (manifest, spill) = Manifest::from_sparse_chunks(
            self.chunk_size,
            file_len,
            new_hashes,
            INLINE_CHUNKS_MAX,
            // Must match the identity the blob is stored under below, which
            // on an E2E mount is the keyed addressing hash, not a plain one.
            |blob| self.store.hash(blob),
        );
        if let Some(blob) = spill {
            let bh = self.store.hash(&blob);
            if self.cache_for_upload(ws, &bh, &blob)? {
                dirty_hashes.push(bh);
            }
        }
        Ok((manifest.encode(), dirty_hashes))
    }

    /// Sealed chunk `idx` (`sealed`: its copy; `None`: it was all zeros)
    /// over `base`, which has something else there than what it was sealed
    /// over: only the bytes the session wrote are taken from the copy. The
    /// rest is `base`'s, as in every dirty chunk ([`Self::chunk_image`]):
    /// what another node cut off or replaced meanwhile does not come back.
    fn sealed_again(
        &self,
        ws: &WriteState,
        idx: u64,
        sealed: Option<ChunkHash>,
        len: usize,
        base: &ImageBase<'_>,
    ) -> Result<Vec<u8>, Code> {
        let start = idx * u64::from(self.chunk_size);
        let mut data = match base.chunks.get(&idx) {
            Some(hash) if !ws.discarded(idx) => Vec::from(self.fetch_chunk(hash)?),
            _ => Vec::new(),
        };
        data.resize(len, 0);
        ws.clip_base(&mut data, start, base.file_len);
        let copy = sealed.map(|hash| self.fetch_chunk(&hash)).transpose()?;
        for (from, to) in ws.written.overlapping(start, start + len as u64) {
            let range = (from - start) as usize..(to - start) as usize;
            match &copy {
                Some(copy) => {
                    data[range.clone()].copy_from_slice(copy.get(range).ok_or(Code::Io)?);
                }
                None => data[range].fill(0),
            }
        }
        Ok(data)
    }

    /// Publish a composed manifest and retire the write state.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn finish_flush(
        &self,
        ino: Ino,
        mut ws: WriteState,
        base: Manifest,
        manifest_bytes: Vec<u8>,
        dirty_hashes: Vec<ChunkHash>,
        force_through: bool,
        epoch_active: bool,
    ) -> Result<bool, FlushFail> {
        // Plan 30 §M3b: a local commit is admitted through the lease view
        // (counted in flight until the commit returns) so a release's final
        // flush cannot miss it — see `lease.rs`'s module doc, "The
        // releasing flag". The guard is dropped right after the commit:
        // the chunk drain below can take long and must not hold a release.
        let view = self.sync.as_ref().map(|handle| handle.lease.clone());
        let mut admitted = view.as_ref().and_then(|view| view.admit());
        // Plan 30 §M12: the sequencer's own commit runs here only for a
        // file the root owns; one a subtree's delegate owns
        // goes through the core, like the file's create did — before,
        // the root committed the manifest of a file it had created
        // through a delegate against a replica that lacked the
        // inode, the close's error was swallowed and the content never
        // published (harness `shared-dir-multi-writer`, the root's own
        // files in the split phase read back empty for the whole run).
        // The admission holds the delegation gate shared across the
        // commit (`Meta::root_fast_path`).
        let owned = admitted.as_ref().and_then(|_| {
            self.meta
                .root_fast_path(&constellation_meta::MutateOp::SetManifest {
                    ino,
                    base_manifest: None,
                    manifest: Vec::new(),
                    size: 0,
                    mtime_ns: None,
                    ctime_ns: None,
                })
        });
        if admitted.is_some() && owned.is_none() {
            admitted = None;
            if let Some(h) = &self.sync {
                h.delegates.note_routed();
            }
        }
        let holds_lease = self.sync.is_none() || admitted.is_some();
        if holds_lease {
            // Plan 30 §M9: under a durability gate the commit is
            // acknowledged (the close returns) only once its row is
            // durable, as `execute_mutate`'s fast path does; one in doubt is
            // asked for through the core, by its rid.
            //
            // Plan 43 C1-2: whether to wait is the committed row's own class
            // (as `execute_mutate`'s fast path).
            let rid = self.sync.as_ref().map(|h| h.own_rid(h.new_rid()));
            let floor = ws.floor;
            constellation_meta::clear_last_journaled();
            let epoch = self.meta.holder_epoch();
            let under = admitted.as_ref().zip(view.as_ref());
            let committed = self.commit_manifest_local(
                rid.as_ref().map(|own| own.rid),
                ino,
                &mut ws,
                base,
                manifest_bytes,
                dirty_hashes,
                || under.map(|(admitted, view)| admitted.admission(view)),
            );
            // (A rebase dropped it. The session's own base needs it as long as
            // the commit is in doubt: that may be the file's again.)
            ws.floor = floor;
            let target = match (&committed, &self.sync) {
                (Ok(Some(_)), Some(h)) => self.fast_ack_target(h, epoch),
                _ => super::write_gate::FastAck::Now,
            };
            drop(owned);
            drop(admitted);
            let commit = match committed {
                Ok(commit) => commit,
                Err(errno) => {
                    return Err(FlushFail {
                        errno,
                        frozen: false,
                        ws: Some(Box::new(ws)),
                    });
                }
            };
            let done = match commit {
                // The lease ended while the commit waited for the store: nothing was
                // written.
                None => self.commit_anew(ino, &mut ws),
                Some(commit) => {
                    let waited = match (&self.sync, target) {
                        (None, _) | (_, super::write_gate::FastAck::Now) => Ok(true),
                        (Some(h), super::write_gate::FastAck::Wait(target)) => {
                            self.local_ack_durable(h, target)
                        }
                        // ADR-52: the lease ran out under the commit: in doubt.
                        (Some(_), super::write_gate::FastAck::InDoubt) => {
                            self.meta.session().count_fast_ack_stale_lease();
                            Ok(false)
                        }
                    };
                    match (rid, waited) {
                        (None, _) | (_, Ok(true)) => Ok(()),
                        (Some(rid), waited) => {
                            // In doubt: the row may be rolled back, or reach the log
                            // and be written over by another node.
                            ws.in_doubt(rid, commit);
                            let settled = match waited {
                                Ok(_) => self.settle_open_commit(ino, &mut ws),
                                // Plan 43 C1-2 (D4): the gate went off and the row
                                // could not be re-tagged `Lone`: not acknowledged; the
                                // caller retries.
                                Err(_) => Err(Code::Io),
                            };
                            match settled {
                                Ok(Some(Settled::NeverRan)) => self.commit_anew(ino, &mut ws),
                                Ok(Some(Settled::Landed { .. }) | None) => Ok(()),
                                Err(errno) => Err(errno),
                            }
                        }
                    }
                }
            };
            if let Err(errno) = done {
                return Err(FlushFail {
                    errno,
                    frozen: false,
                    ws: Some(Box::new(ws)),
                });
            }
            self.recall_after_own_commit(ino);
        } else if let Err(errno) = self.commit_manifest_forwarded(
            ino,
            &mut ws,
            base,
            manifest_bytes,
            dirty_hashes,
            self.defers_upload(ino, force_through, epoch_active),
        ) {
            return Err(FlushFail {
                errno,
                frozen: false,
                ws: Some(Box::new(ws)),
            });
        }
        // The staged bytes now live in the durable chunk cache (and are
        // enrolled in `pending_upload`); the staging file is scratch
        // and safe to drop.
        ws.staging.discard();
        Ok(self.owes_drain(force_through))
    }

    /// Whether a publication acts as `through`: its chunks must be in S3
    /// before the close returns.
    fn owes_drain(&self, force_through: bool) -> bool {
        let through = self.sync.as_ref().is_none_or(|handle| {
            handle
                .write_mode
                .effective(force_through, false, handle.fsync_s3)
                == crate::writeback::WriteMode::Through
        });
        through && !self.epoch_is_active()
    }

    /// Whether a continuation epoch is active: S3 is away.
    pub(super) fn epoch_is_active(&self) -> bool {
        self.sync.as_ref().is_some_and(|h| {
            h.epoch_active
                .as_ref()
                .is_some_and(|active| active.load(std::sync::atomic::Ordering::Relaxed))
        })
    }

    /// Plan 30 §M8: the sequencer's own manifest commit bypasses
    /// `execute_mutate`; it recalls read delegations on the file before the
    /// close returns, like every other local write.
    fn recall_after_own_commit(&self, ino: Ino) {
        if let Some(h) = &self.sync {
            let now = constellation_platform::clock::protocol().wait();
            self.recall_after_local_inos(h, vec![ino], now);
        }
    }

    /// Commit the session through the core: its commit as the lease holder was
    /// refused, or rolled back.
    fn commit_anew(&self, ino: Ino, ws: &mut WriteState) -> Result<(), Code> {
        let base = match &ws.base {
            Some(base) => base.clone(),
            None => self.load_manifest(ino)?,
        };
        let (manifest, dirty) = self.compose_manifest(ws, &base, ws.file_len)?;
        self.commit_manifest_forwarded(ino, ws, base, manifest, dirty, false)
    }

    /// Commit a whole-file manifest as the lease holder, rebasing if our
    /// base turns out to be stale.
    ///
    /// A flush composes its image while it may not hold the lease; by
    /// the time an acquisition lets this commit through, a segment
    /// tailed from another node — or another flush forwarded through us
    /// while we *did* hold it — can have moved the manifest on. Without
    /// a check here, that lease thrash reproduces the disjoint-write
    /// lost update purely locally, with no forwarding involved: this
    /// node would overwrite whatever the tailed record wrote for the
    /// same inode with an image that never saw it.
    ///
    /// `admission`: what admitted each attempt (`None`: no core leads this store).
    /// `Ok(None)`: it was over once the commit held the store's writer lock. Nothing is
    /// written, and the commit is the core's.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn commit_manifest_local(
        &self,
        rid: Option<constellation_meta::Rid>,
        ino: Ino,
        ws: &mut WriteState,
        base: Manifest,
        manifest_bytes: Vec<u8>,
        dirty_hashes: Vec<ChunkHash>,
        admission: impl Fn() -> Option<constellation_meta::WriteAdmission>,
    ) -> Result<Option<Commit>, Code> {
        let (mtime_ns, ctime_ns) = (ws.mtime_ns, ws.commit_ctime());
        let mut refused = false;
        let committed = self.commit_manifest_with_rebase(
            ino,
            ws,
            base,
            manifest_bytes,
            dirty_hashes,
            |base, manifest_bytes, file_len, dirty_hashes| {
                // Plan 30 §M14 phase 2: the holder's own commit carries the
                // fencing token too (checked here, recorded for a replay).
                // ADR-91: `SetManifest { ino }` mutates `ino`.
                let tag =
                    crate::locks::current_tag_for(|| vec![ino]).map_err(|code| match code {
                        Code::Intr => MutateFail::Errno(Code::Intr),
                        _ => MutateFail::LockLapsed,
                    })?;
                let write = || {
                    self.meta.with_lock_tag(&tag, crate::locks::now(), || {
                        self.meta.set_manifest_dirty_as(
                            rid,
                            ino,
                            Some(&base.encode()),
                            manifest_bytes,
                            file_len,
                            mtime_ns,
                            ctime_ns,
                            dirty_hashes,
                        )
                    })
                };
                let written = match admission() {
                    Some(admission) => constellation_meta::with_admission(admission, write),
                    None => write(),
                };
                written.map_err(|e| {
                    if matches!(e, MetaError::LockLapsed) {
                        self.meta.locks().note_owner_fenced_op();
                    }
                    refused = matches!(e, MetaError::NotAdmitted);
                    mutate_fail(e)
                })
            },
        );
        if refused {
            return Ok(None);
        }
        committed.map(Some)
    }

    /// Whether a non-owner's close of `ino` forwards its manifest before
    /// its chunks are up (`--write-mode back`; see
    /// [`Self::commit_manifest_forwarded`]): not when the close must act
    /// as `through` (`fsync`, `O_SYNC`, `--fsync-mode s3`, a lock's
    /// flush), not in a continuation epoch (which never drains at close
    /// anyway), and only for a file the root sequences — a delegate's
    /// stream and backup feed hold such a manifest back until its chunks
    /// are up (`Meta::delegate_txs_from`), which under a delegate's
    /// backup would make the close wait for them anyway.
    pub(super) fn defers_upload(&self, ino: Ino, force_through: bool, epoch_active: bool) -> bool {
        let Some(h) = &self.sync else {
            return false;
        };
        !epoch_active
            && h.write_mode.effective(force_through, false, h.fsync_s3)
                == crate::writeback::WriteMode::Back
            && self
                .meta
                .root_fast_path(&constellation_meta::MutateOp::SetManifest {
                    ino,
                    base_manifest: None,
                    manifest: Vec::new(),
                    size: 0,
                    mtime_ns: None,
                    ctime_ns: None,
                })
                .is_some()
    }

    /// Forward a whole-file manifest commit to the lease holder,
    /// rebasing if our base turns out to be stale.
    ///
    /// The holder rejects an image composed on a superseded manifest
    /// instead of installing it, because a whole-file image built on an
    /// old base drops whatever chunks landed in between — that is how
    /// concurrent disjoint `WriteAt`s from several nodes used to lose
    /// every patch but the last. On rejection, lay this flush's own
    /// chunks over the manifest that is current and try again.
    ///
    /// `defer_upload` (a `--write-mode back` close, see
    /// [`Self::defers_upload`]): forward at once instead of uploading
    /// first. The chunks stay enrolled here (durable on local disk, as a
    /// sequencer's own `back` close leaves them); the forward names the
    /// ones still pending (`crate::try_forwarded_pending_chunks`, attached by
    /// the sync task as it sends), and the sequencer awaits them before
    /// anything naming them leaves it — its ship, its pre-S3 stream —
    /// until this node reports them up (`meta::store::remote`). So the
    /// log still never names a chunk S3 lacks, and the close costs one
    /// forward instead of an S3 round trip and a forward. Everything else
    /// is the forward's as before: the base check and rebase, the
    /// exactly-once rid, the shadow that gives this node read-your-writes
    /// (the bytes are in its cache), stranding and replay by rid (the
    /// queued op is re-sent with its pending list).
    pub(super) fn commit_manifest_forwarded(
        &self,
        ino: Ino,
        ws: &mut WriteState,
        base: Manifest,
        manifest_bytes: Vec<u8>,
        dirty_hashes: Vec<ChunkHash>,
        defer_upload: bool,
    ) -> Result<(), Code> {
        let (mtime_ns, ctime_ns) = (ws.mtime_ns, ws.commit_ctime());
        self.commit_manifest_with_rebase(
            ino,
            ws,
            base,
            manifest_bytes,
            dirty_hashes,
            |base, manifest_bytes, file_len, dirty_hashes| {
                // Content-addressed chunks can be uploaded before
                // authority is obtained. Enrol them without journaling
                // the manifest, then drain, so the manifest this pass
                // forwards never names a hash S3 does not have yet —
                // including a hash a rebase just introduced by merging
                // this flush's bytes onto a fresher base, which is not
                // the same chunk the very first attempt (if any)
                // already drained.
                for hash in dirty_hashes {
                    // Sealed into the cache and no longer pending: a
                    // sync round's drain already uploaded it (the round
                    // races this flush); enrolling it again would upload
                    // it twice (plan 30 §M11's `delegated-subtrees`
                    // measured 1.7 chunk PUTs per file from the rounds a
                    // delegate's writes trigger).
                    let known_durable = self.chunk_known_durable(hash).map_err(mutate_fail)?;
                    if known_durable {
                        continue;
                    }
                    self.meta
                        .add_pending_upload(hash, ino)
                        .map_err(mutate_fail)?;
                }
                // Plan 30 §M10: in an active continuation epoch S3 is away,
                // and the epoch's hold owner journals the manifest locally
                // like its own writes; the chunks stay enrolled here and
                // go up with this node's first round once S3 returns (a
                // reader before then fetches them from this node over
                // P2P). The epoch's writes are as durable as their nodes,
                // as the holder's own are. (A handoff of the hold would
                // carry the chunks' manifest to this node instead, but a
                // hold with an unshipped journal is no longer handed over.)
                if !self.epoch_is_active() && !defer_upload {
                    self.drain_inode(ino).map_err(MutateFail::Errno)?;
                }
                let result = self.mutate_op_rebasable(
                    ino,
                    constellation_meta::MutateOp::SetManifest {
                        ino,
                        base_manifest: Some(base.encode()),
                        manifest: manifest_bytes.to_vec(),
                        size: file_len,
                        mtime_ns,
                        ctime_ns,
                    },
                );
                if defer_upload {
                    // The chunks go up in the next round, which then
                    // reports them to the sequencer.
                    if let Some(h) = &self.sync {
                        let _ = h.tx.send(SyncRequest::Nudge);
                    }
                }
                result
            },
        )
        .map(|_commit| ())
    }

    /// Shared rebase-and-retry loop for a whole-file manifest commit.
    /// `attempt_commit` tries to install `manifest_bytes` (composed on
    /// `base` for length `file_len`, with `dirty_hashes` freshly sealed
    /// by this flush) and reports [`MutateFail::Conflict`] when that
    /// base has been superseded. On conflict this recomposes from the
    /// manifest that *is* current — the holder's reply, or this node's
    /// own replica when `manifest` comes back `None` because this node
    /// executed the mutation itself — and tries again, up to
    /// `MANIFEST_COMMIT_ATTEMPTS` times.
    pub(super) fn commit_manifest_with_rebase(
        &self,
        ino: Ino,
        ws: &mut WriteState,
        mut base: Manifest,
        mut manifest_bytes: Vec<u8>,
        mut dirty_hashes: Vec<ChunkHash>,
        mut attempt_commit: impl FnMut(&Manifest, &[u8], u64, &[ChunkHash]) -> Result<(), MutateFail>,
    ) -> Result<Commit, Code> {
        // A session that cut the file itself gives it its own length, and is
        // not silently re-extended by a peer's, unless what lies past the
        // cut is newer (`cut_over`). Any other flush adopts the longer of
        // the two so a
        // concurrent extension survives the rebase, unless that base was
        // cut meanwhile (a manifest gets shorter in no other way): then
        // only what this session itself added reaches past the cut. The
        // length it found would bring the cut part back as zeros.
        let mut file_len = ws.file_len;
        let mut cut_meanwhile = false;
        let mut given_up = None;
        for attempt in 1..=MANIFEST_COMMIT_ATTEMPTS {
            let done = attempt_commit(&base, &manifest_bytes, file_len, &dirty_hashes);
            let commit = Commit {
                base,
                manifest: manifest_bytes,
                file_len,
                dirty: dirty_hashes,
            };
            let current = match done {
                Ok(()) => return Ok(commit),
                Err(MutateFail::Errno(e)) => return Err(e),
                Err(MutateFail::InDoubt { rid }) => {
                    if let Some(h) = &self.sync {
                        ws.in_doubt(h.own_rid(rid), commit);
                    }
                    return Err(Code::Io);
                }
                Err(MutateFail::LockLapsed) => {
                    // Plan 30 §M14 phase 2: written under a lock grant
                    // that ended before the commit landed — `flush_inode`
                    // keeps it as a conflict copy rather than ever
                    // publishing it into the file.
                    crate::locks::note_lapsed();
                    self.refuse_commit(ino, &commit, GRANT_ENDED);
                    return Err(Code::Io);
                }
                Err(MutateFail::Conflict { manifest }) => manifest,
            };
            // (Sealed: by a write that failed later and stamped nothing.)
            if ws.only_longer && ws.sealed.is_empty() {
                // The content is newer than the truncate, whatever its
                // length: nothing of this session is left to publish.
                return Ok(commit);
            }
            // ADR-173. (Asked at the first conflict: `commit` has the session over
            // its own base then.)
            if *given_up.get_or_insert_with(|| self.writes.is_given_up(ino)) {
                let own = ws.base_is_own;
                return Err(self.give_way_to_newer(ino, &commit, current, own, NEWER_VERSION));
            }
            // `None` means whichever node executed the mutation was us,
            // so our own replica already holds the authoritative image.
            let superseded_len = commit.base.file_len;
            base = match &current {
                Some(bytes) => Manifest::decode(bytes).map_err(|_| Code::Io)?,
                None => self.load_manifest(ino)?,
            };
            if self.writes.has_failed(ino) && self.both_changed(ws, &commit.base, &base)? {
                let own = ws.base_is_own;
                return Err(self.give_way_to_newer(ino, &commit, current, own, BOTH_CHANGED));
            }
            cut_meanwhile |= base.file_len < superseded_len;
            // A cut that was newer than the manifest the session was opened
            // on is in this one, and so is what was written after it. What is
            // left to do is the session's own.
            ws.floor = match self.cut_over(ws, &base)? {
                CutOver::Applies(to) => Some(to),
                CutOver::NothingToCut => None,
                CutOver::Unclear => {
                    crate::locks::note_lapsed();
                    self.refuse_commit(ino, &commit, CUT_UNCLEAR);
                    return Err(Code::Io);
                }
            };
            file_len = if ws.floor.is_some() {
                ws.file_len
            } else if cut_meanwhile && ws.own_cut.is_none() {
                ws.own_end.max(base.file_len)
            } else {
                ws.file_len.max(base.file_len)
            };
            // The chunks are already cached and enrolled for upload, so
            // recomposing only rebuilds the manifest; a rebased dirty
            // list that comes back shorter just means some are already
            // durable (already-uploaded content is not re-enrolled).
            let (rebased, rebased_dirty) = self.compose_manifest(ws, &base, file_len)?;
            manifest_bytes = rebased;
            dirty_hashes = rebased_dirty;
            tracing::debug!(
                ino,
                attempt,
                file_len,
                "manifest commit rebased onto a concurrent update"
            );
        }
        tracing::warn!(
            ino,
            attempts = MANIFEST_COMMIT_ATTEMPTS,
            "manifest commit kept losing its base; giving up"
        );
        Err(Code::Again)
    }
}

/// What a truncate in a write session does to content that another node has
/// published since ([`View::cut_over`]).
enum CutOver {
    /// Nobody has written past the cut: it is made there too.
    Applies(u64),
    /// The session has cut nothing that was published: all there is is newer.
    NothingToCut,
    /// Past the cut there are bytes that may be from before it or newer.
    Unclear,
}

impl View {
    /// What `ws`'s own truncate has to remove from `now`, the content the file
    /// has got in the meantime: only what it was made on, nothing that another
    /// node has published since. A manifest does not say who wrote which byte,
    /// so where the part past the cut has changed at all, nobody can tell.
    ///
    /// Reads at most two pairs of chunks, one after the other.
    fn cut_over(&self, ws: &WriteState, now: &Manifest) -> Result<CutOver, Code> {
        let Some(OwnCut { to, of }) = &ws.own_cut else {
            return Ok(CutOver::NothingToCut);
        };
        let (to, cs) = (*to, u64::from(self.chunk_size));
        if to >= of.file_len {
            return Ok(CutOver::NothingToCut);
        }
        if now.file_len > of.file_len {
            return Ok(CutOver::Unclear);
        }
        let Ok(before) = self.chunk_list(of) else {
            return Ok(CutOver::Unclear);
        };
        let after = self.chunk_list(now)?;
        // Only these can have another hash and yet the same bytes from the cut
        // on: the chunk the cut is in, and a shorter file's last one.
        let first = to / cs;
        let last = now.file_len.saturating_sub(1) / cs;
        let indices: std::collections::BTreeSet<u64> =
            before.keys().chain(after.keys()).copied().collect();
        for idx in indices {
            let chunk = idx * cs;
            let (start, end) = (to.max(chunk), now.file_len.min(chunk + cs));
            let (then, now) = (before.get(&idx), after.get(&idx));
            if start >= end || then == now {
                continue;
            }
            if idx != first && idx != last {
                return Ok(CutOver::Unclear);
            }
            // (No chunk: zeros.)
            let part = |hash: Option<&ChunkHash>| -> Result<Vec<u8>, Code> {
                let mut data = match hash {
                    Some(hash) => Vec::from(self.fetch_chunk(hash)?),
                    None => Vec::new(),
                };
                data.resize((end - chunk) as usize, 0);
                Ok(data.split_off((start - chunk) as usize))
            };
            let now = part(now)?;
            if part(then) != Ok(now) {
                return Ok(CutOver::Unclear);
            }
        }
        Ok(CutOver::Applies(to))
    }
}

/// Who a change to a write session comes from.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum WrittenBy {
    /// A system call: a write, a truncate, an allocation, a copy.
    Program,
    /// The kernel, writing back a page of a mapping.
    Mapping,
}

/// A session's stamp names a grant this node no longer holds in that
/// lineage ([`View::flush_stamp`]).
#[derive(Debug)]
struct StampMismatch;

/// [`RefusedCommit::reason`] of a commit refused for its lock grant.
pub(super) const GRANT_ENDED: &str =
    "the lock grant it was written under had ended (fencing token)";

/// [`RefusedCommit::reason`] of a session with a truncate that may be older or
/// newer than what another node has published past it.
pub(super) const CUT_UNCLEAR: &str =
    "it cuts the file, and another node has changed the part that was to be cut";

/// Plan 30 §M14 phase 2: the manifest commit the sequencer refused for a
/// lock grant that had ended, as `commit_manifest_with_rebase` last tried
/// it (this thread's; `flush_inode` takes it).
struct RefusedCommit {
    ino: Ino,
    manifest: Vec<u8>,
    size: u64,
    dirty: Vec<ChunkHash>,
    /// Why it is not published, for whoever finds the copy.
    reason: &'static str,
    /// It gives way to a newer version: the older ones ([`View::older_than`]).
    older: Vec<Vec<u8>>,
}

thread_local! {
    static REFUSED_COMMIT: std::cell::RefCell<Option<RefusedCommit>> =
        const { std::cell::RefCell::new(None) };
    /// A session was ended for a conflict copy because it gave way ([`give_way`]): the
    /// file's error event before that (0: none), and the one of it.
    pub(super) static KEPT_ASIDE: std::cell::Cell<Option<(u64, u64)>> =
        const { std::cell::Cell::new(None) };
}

impl View {
    /// `ws` is not to be published ([`Self::refuse_commit`] has why): its content goes
    /// into a conflict copy, and every open description reports `EIO` once. The
    /// session ends with that. One that only gives way stays if no copy can be
    /// queued; one that may not be published at all is discarded then.
    pub(super) fn end_refused(&self, ino: Ino, mut ws: WriteState, errno: Code) -> Code {
        let refused = REFUSED_COMMIT.with(|r| r.borrow_mut().take());
        let refused = refused.filter(|c| c.ino == ino);
        let reason = refused.as_ref().map_or("", |c| c.reason);
        let path = self.place_of(ino).map(|place| place.path);
        let path = path.unwrap_or_else(|| format!("ino-{ino}"));
        let older = refused.as_ref().map_or(Vec::new(), |c| c.older.clone());
        let kept = refused.is_some_and(|c| self.keep_refused_commit(c));
        if !kept && give_way::gives_way(reason) {
            tracing::error!(
                ino,
                path,
                reason,
                "writes that are not published into the file could not be kept as a conflict \
                 copy yet; this node keeps them and tries again"
            );
            self.writes.reattach(ino, ws);
            return errno;
        }
        if !kept {
            let enrolled: Vec<u64> = ws.enrolled.iter().copied().collect();
            for idx in enrolled {
                if let Err(error) = self.unseal(&mut ws, ino, idx) {
                    tracing::warn!(ino, idx, %error, "withdrawing a discarded chunk's upload claim failed");
                }
            }
        }
        ws.staging.discard();
        self.retire_writes(ino, Retired::Uncommitted);
        // (Of a deleted file that is closed, no close would forget it.)
        if reason != give_way::REMOVED {
            self.writes.note_gave_way(ino, older);
        }
        if kept {
            if give_way::gives_way(reason) {
                self.handles.gave_way(&ws.written_by);
            }
            tracing::warn!(
                target: "constellation::locks",
                ino,
                path,
                reason,
                "writes are kept as a conflict copy, not published into the file (EIO)"
            );
        } else {
            tracing::error!(
                target: "constellation::locks",
                ino,
                path,
                reason,
                "discarded writes whose commit was refused: the lock grant they were made under \
                 has ended, and no conflict copy could be queued (EIO)"
            );
        }
        let events = self.meta.locks().note_discard_after(ino);
        KEPT_ASIDE.set((kept && give_way::gives_way(reason)).then_some(events));
        errno
    }

    /// `commit` was refused for the version `newer` ([`Self::older_than`]), and gives way
    /// to it for `reason`.
    fn give_way_to_newer(
        &self,
        ino: Ino,
        commit: &Commit,
        newer: Option<Vec<u8>>,
        base_is_own: bool,
        reason: &'static str,
    ) -> Code {
        crate::locks::note_lapsed();
        self.refuse_commit(ino, commit, reason);
        let older = self.older_than(ino, newer, &commit.base, base_is_own);
        REFUSED_COMMIT.with(|r| {
            if let Some(refused) = &mut *r.borrow_mut() {
                refused.older = older;
            }
        });
        Code::Io
    }

    /// `commit` is not to be published: `publish_inode` keeps it.
    pub(super) fn refuse_commit(&self, ino: Ino, commit: &Commit, reason: &'static str) {
        REFUSED_COMMIT.with(|r| {
            *r.borrow_mut() = Some(RefusedCommit {
                ino,
                manifest: commit.manifest.clone(),
                size: commit.file_len,
                dirty: commit.dirty.clone(),
                reason,
                older: Vec::new(),
            })
        });
    }

    /// Keep a refused commit's content as a conflict copy: its chunks stay
    /// enrolled for upload (the copy's manifest names them), and the
    /// commit is queued as a replay already refused, which the replay
    /// drain materializes under the view's root (`recovery::materialize_remote`)
    /// and never executes. `false`: nothing could be queued.
    fn keep_refused_commit(&self, c: RefusedCommit) -> bool {
        let Some(h) = &self.sync else {
            return false;
        };
        for hash in &c.dirty {
            let enrolled = self.must_enrol(hash).and_then(|enrol| match enrol {
                Some(_row_follows) => self
                    .meta
                    .add_pending_upload(hash, c.ino)
                    .map_err(|error| error.code()),
                None => Ok(()),
            });
            if let Err(error) = enrolled {
                tracing::warn!(ino = c.ino, %error, "enrolling a refused commit's chunk failed");
                return false;
            }
        }
        // The rest too: the base the image was composed on is superseded, so
        // nothing live may name its chunks. If the list cannot be read the
        // copy is still queued: dropping it would lose the writes for sure.
        let rest = Manifest::decode(&c.manifest)
            .map_err(|_| Code::Io)
            .and_then(|manifest| self.enrol_unproven_chunks(c.ino, &manifest));
        if let Err(error) = rest {
            tracing::warn!(ino = c.ino, %error, "could not check the older chunks of a conflict copy in S3");
        }
        // (Nobody asks for it: reported once it is queued, and pinned then as
        // a row to replay.)
        let rid = h.own_rid(h.new_rid());
        // The copy goes under the conflict directory of this view's root
        // (the filesystem root, or a subtree mount's root: the copy stays
        // where the writer can see it and confined to it), named after
        // the file's path below that root, not beside the file: a lock
        // guards files whose directories mean something to their
        // application (beside `.git/refs/heads/master.lock` it is a ref
        // with a bad name, and `git fsck` fails). It is the file's owner's
        // with the owner's permission bits only (`recovery::copy_op`):
        // the file's ancestors no longer guard it. Only the copy is made
        // of this op (it is queued refused, never executed).
        // (Gone by now: as it was when its save failed.)
        let place = self.place_of(c.ino).unwrap_or_else(|| Place {
            path: self.path_below_view_root(c.ino),
            uid: 0,
            gid: 0,
            mode: 0o600,
        });
        let op = constellation_meta::MutateOp::Publish {
            ino: c.ino,
            parent: self.view_root,
            name: conflict_name_for_path(&place.path),
            mode: place.mode & 0o700,
            uid: place.uid,
            gid: place.gid,
            mtime_ns: 0,
            manifest: c.manifest,
            size: c.size,
            xattrs: Vec::new(),
            noreplace: false,
        };
        let refusal = constellation_meta::Refusal {
            reason: c.reason.into(),
            ts_unix: (constellation_fs_core::types::now_ns() / 1_000_000_000) as i64,
        };
        match self.meta.queue_refused_replay(rid.rid, &op, refusal) {
            Ok(()) => {
                let _ = h.tx.send(SyncRequest::Nudge);
                true
            }
            Err(error) => {
                tracing::warn!(ino = c.ino, %error, "queueing a refused commit's conflict copy failed");
                false
            }
        }
    }
}

impl View {
    /// `ino`'s path below this view's root (`ino-<ino>` if it is not
    /// below it, or its path cannot be read).
    pub(super) fn path_below_view_root(&self, ino: Ino) -> String {
        let fallback = || format!("ino-{ino}");
        let Ok(path) = self.meta.path_of(ino) else {
            return fallback();
        };
        if self.view_root == constellation_fs_core::types::ROOT_INO {
            return path;
        }
        let Ok(root) = self.meta.path_of(self.view_root) else {
            return fallback();
        };
        match path.strip_prefix(&root) {
            Some(rest) if rest.starts_with('/') => rest.to_string(),
            _ => fallback(),
        }
    }
}

#[cfg(test)]
mod conflict_name_tests {
    #[test]
    fn a_path_becomes_one_name() {
        assert_eq!(
            super::conflict_name_for_path("/r/.git/refs/heads/master.lock"),
            "r%2F.git%2Frefs%2Fheads%2Fmaster.lock"
        );
        assert_eq!(super::conflict_name_for_path("/a%b"), "a%25b");
        let long = format!("/{}", "x/".repeat(300));
        assert!(super::conflict_name_for_path(&long).len() <= 200);
    }
}
