//! Write sessions and per-inode ordering: [`WriteState`], [`WriteShards`],
//! [`InodeOps`].

use super::flush::WrittenBy;
use super::*;

/// A truncate made in a write session, and the content it was made on.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(super) struct OwnCut {
    pub(super) to: u64,
    /// The manifest published at the time. What the file has got since is not
    /// the truncate's to remove ([`View::cut_over`]).
    pub(super) of: Manifest,
}

impl OwnCut {
    /// The two cuts of one session as one. The lower one says what is left. A
    /// higher one that came `later` was made on content that the lower one may
    /// not know: that counts as another node's, which errs towards keeping it.
    pub(super) fn and(self, later: Self) -> Self {
        if later.to <= self.to {
            later
        } else {
            self
        }
    }
}

/// In-flight write state for one inode: bytes live on disk in `staging`
/// (bounded RAM regardless of file size, plan 07), not in a `Vec` per
/// chunk. The staging file's dirty set tracks which chunk indices have
/// staged content, and `written` which of their bytes; everything else
/// (up to `file_len`) is the committed manifest's — `base` for the
/// flush (or whatever it rebases onto), the manifest current at the
/// read for a read ([`View::chunk_image`]).
pub(super) struct WriteState {
    pub(super) staging: Staging,
    /// The descriptions whose calls changed the file in this session. (Not those that the
    /// kernel names for a page of a mapping: any that can write will do for it.)
    pub(super) written_by: std::collections::BTreeSet<u64>,
    pub(super) file_len: u64,
    /// How far this session itself makes the file reach: the end of its
    /// writes and extensions, lowered by its truncates. The rest of
    /// `file_len` is what it found, and goes when another node cuts the
    /// file meanwhile ([`View::commit_manifest_with_rebase`]).
    pub(super) own_end: u64,
    /// The lowest length this session itself truncated the file to. Not the
    /// same as `floor`, which can also come from another node's cut that was
    /// applied while the session was opened.
    pub(super) own_cut: Option<OwnCut>,
    /// The session holds nothing but the length of a truncate that is
    /// committed and made the file longer ([`View::end_truncate`]): its
    /// commit gives way to any other content the file got meanwhile.
    pub(super) only_longer: bool,
    pub(super) base: Option<Manifest>,
    /// `base` is what a commit of this same session published: its record can still
    /// arrive here.
    pub(super) base_is_own: bool,
    pub(super) sealed: HashMap<u64, ChunkHash>,
    /// The cache's hold on each sealed chunk: nothing else names it until a
    /// flush commits ([`crate::chunk_claims`]).
    pub(super) sealed_names: HashMap<u64, ChunkHold>,
    /// The chunks a flush of this session makes `Dirty`, until the commit
    /// has written their pending rows or the flush has failed. (A lock: the
    /// compose's workers add to it.)
    pub(super) enrolling: Mutex<Vec<Enrol>>,
    /// The sealed indices whose seal enrolled a pending-upload claim
    /// (`seal_crossed_chunks` skips the claim for content already known
    /// durable). Unsealing withdraws exactly that claim and no other:
    /// see [`View::unseal`].
    pub(super) enrolled: HashSet<u64>,
    pub(super) holes: crate::staging::DirtyRuns,
    /// Chunks this session discarded whole (punched or zeroed): their
    /// base content is gone even after a later write re-dirties them —
    /// unlike `holes`, a write does not clear this, so the composition
    /// starts such a chunk from zeros, not from the base.
    pub(super) zeroed: crate::staging::DirtyRuns,
    pub(super) seal_buffer: Vec<u8>,
    /// The sequential runs this session's writes are in, `[start, end)`,
    /// least recently extended first (at most `MAX_RUNS`): a write that
    /// starts inside one extends it, any other starts a new one. The
    /// chunks a run moves past are sealed for eager upload
    /// ([`super::View::note_write`]).
    pub(super) runs: Vec<(u64, u64)>,
    /// The file's mtime as this session leaves it: now, at each data
    /// change ([`WriteState::changed`]); the time an `utimes`/`futimens`
    /// set since ([`WriteState::times_set`]). `None`: no change yet. The
    /// flush commits it, and `getattr` shows it meanwhile.
    pub(super) mtime_ns: Option<i64>,
    /// When the session last changed the file's data: its ctime
    /// meanwhile, unless the row's (an attribute change since) is later.
    pub(super) ctime_ns: i64,
    /// The bytes this session's `write()` calls actually delivered
    /// (absolute, merged half-open ranges), as opposed to the rest of a
    /// dirty chunk, which is the base's. Two things depend on that split:
    ///
    /// - The flush replays just these ranges over whatever base it
    ///   composes or rebases onto (124cc95), so a chunk several nodes
    ///   patch disjointly converges on the union of their writes instead
    ///   of each writer's copy of the base clobbering the others' bytes.
    /// - Only these ranges of a dirty chunk are read from staging, by
    ///   reads, seals and the flush alike ([`View::chunk_image`]); the
    ///   rest comes from the base, so a chunk's first partial write
    ///   stages only its own bytes. (Until finding 09 it also copied the
    ///   whole committed chunk into staging — a seed only reads used,
    ///   since the flush already ignored it: a 4 MiB read and write per
    ///   chunk per session, ~40 MiB staged per `fsync` for the 128 KiB
    ///   an 8 KiB random writer `fsync`ing every 16 writes wrote.)
    ///
    /// So staging must hold the latest written byte at every offset in
    /// these ranges of a dirty chunk, and nothing else of a dirty chunk
    /// is read from it but its staged base (`staged_base`). A chunk
    /// whose staged bytes were released while ranges here survive —
    /// sealed (`release_chunk`: its staging slot goes to another chunk,
    /// whose bytes it then holds), punched whole by `fallocate`
    /// (`zeroed`) — gets them back before it is staged again: the sealed
    /// copy, or zeros (`do_write`, the truncate straddle).
    pub(super) written: Written,
    /// Dirty chunks whose staging also holds the bytes of a base chunk
    /// (`hash`, `len` bytes long) at every offset below `until` that
    /// `written` leaves to the base: put there by the read that had to
    /// fetch that chunk ([`View::stage_base`]). While the chunk's base is
    /// still that chunk — content addressed, so the bytes are the same —
    /// reads, seals and the flush take it from staging instead of
    /// fetching it again, which with a cache too small to keep it means
    /// from S3 (a GET of a whole chunk per small read of a dirty chunk).
    /// An entry goes whenever staging stops holding those bytes: the
    /// chunk is sealed, punched, re-staged from a copy, cut by a
    /// truncate, or a write into it fails.
    pub(super) staged_base: HashMap<u64, StagedBase>,
    /// Sealed chunks whose sealed copy holds a base chunk's bytes (below
    /// `until`) at every offset `written` leaves to the base: the base
    /// the seal composed it over. Staged again from that copy (a write
    /// into the chunk, a truncate cutting it), the chunk has that base
    /// staged (`staged_base`) and needs no fetch of it — under staging
    /// pressure a random writer's chunks are sealed and staged again
    /// over and over, and with a small cache each round fetched the
    /// base anew.
    pub(super) sealed_base: HashMap<u64, StagedBase>,
    /// Chunks that were all zeros at their seal, though this session wrote
    /// only part of them: sealed without a copy, in `holes` and `zeroed` as
    /// long as they are here. Like `sealed` ones they are made again when
    /// another node has put something there meanwhile.
    pub(super) sealed_zeros: HashSet<u64>,
    /// The base's content is valid only below this offset: the lowest
    /// length the file was truncated to — by this session, or by a
    /// committed `setattr(size)` the base manifest predates (its
    /// `file_len` then exceeds the inode's size). Every read of base
    /// content for this session (a partial write's seed, a read of an
    /// untouched chunk, the flush's composition) zeroes what lies at or
    /// past it, so a later extension — by a write past a gap, a
    /// truncate-up, a `fallocate` — reads zeros there and never the
    /// bytes the truncate cut. `None`: nothing was truncated.
    pub(super) floor: Option<u64>,
    /// ADR-91 (M2 option A): the grant held here on the file when this
    /// session's data was written under one — taken by any write while a
    /// local lock is on the file, or by a mapping's page while the grant is
    /// held, if the session has none yet ([`View::stage_under`]), so bytes
    /// written before share its fate. It stays with the session through a
    /// failed flush (put back, published by a later one) and goes only with
    /// the session, published or discarded. The flush names its lineage's
    /// current id as a file token whoever publishes, or discards the data if
    /// the file's grant is no longer of that lineage ([`View::flush_inode`],
    /// in its publication half `publish_inode`).
    pub(super) under: Option<constellation_meta::locks::GrantId>,
    /// The session's last commit, while nobody could say whether it landed.
    pub(super) open: Option<Box<super::commit_doubt::OpenCommit>>,
}

impl WriteState {
    /// `[start, end)` was written, and staging has it.
    pub(super) fn note_written(&mut self, start: u64, end: u64) {
        self.written.insert(start, end);
        if let Some(open) = &mut self.open {
            open.written.insert(start, end);
        }
    }

    /// Nothing at or past `at` is written any more (a truncate).
    pub(super) fn clip_written(&mut self, at: u64) {
        self.written.clip(at);
        if let Some(open) = &mut self.open {
            open.written.clip(at);
        }
    }

    /// The chunks `[start, end)` were punched or zeroed whole.
    pub(super) fn note_zeroed(&mut self, start: u64, end: u64) {
        self.holes.mark_range(start, end);
        self.zeroed.mark_range(start, end);
        if let Some(open) = &mut self.open {
            open.zeroed.mark_range(start, end);
        }
    }

    /// Nothing from chunk `keep` on is punched or zeroed any more (a
    /// truncate): what the file gets there later is not this session's.
    pub(super) fn clip_zeroed(&mut self, keep: u64) {
        self.holes.retain_below(keep);
        self.zeroed.retain_below(keep);
        if let Some(open) = &mut self.open {
            open.zeroed.retain_below(keep);
        }
    }

    /// Chunk `idx`, punched or zeroed whole, was cut at `end`: its zeros in
    /// `[start, end)` are bytes the session wrote, and the rest is nobody's
    /// here. Staging has them, if the chunk is staged.
    pub(super) fn zeros_are_written(&mut self, idx: u64, start: u64, end: u64) {
        self.written.insert(start, end);
        if let Some(open) = &mut self.open {
            // (Of what was done before the commit, it only says so if the
            // chunk was not punched again since.)
            if open.zeroed.contains(idx) {
                open.written.insert(start, end);
                open.zeroed.clear(idx);
            }
        }
        if self.staging.is_dirty(idx) {
            self.zeroed.clear(idx);
        } else {
            self.sealed_zeros.insert(idx);
            self.sealed_base.remove(&idx);
        }
    }

    /// Where the content of a base manifest of length `base_len` stops
    /// being valid for this session: its own `file_len` (a manifest's
    /// content is valid only below it — a truncate lowers it, see
    /// `constellation_meta::replay::clip_manifest`), or this session's
    /// truncation, whichever is lower.
    pub(super) fn base_floor(&self, base_len: u64) -> u64 {
        self.floor.map_or(base_len, |f| f.min(base_len))
    }

    /// Whether sealed chunk `idx`, `len` bytes long in the file published
    /// now, has bytes this session did not write, and `base` has something
    /// else there than the base it was sealed over (`sealed_base`; not in
    /// it: zeros). Known without reading a chunk.
    pub(super) fn sealed_over_another_base(
        &self,
        idx: u64,
        len: usize,
        chunk_size: u32,
        base: &ImageBase<'_>,
    ) -> bool {
        let start = idx * u64::from(chunk_size);
        let end = start + u64::from(chunk_size);
        if self.written.covers(start, end) {
            return false;
        }
        let floor = self.base_floor(base.file_len);
        let now = base
            .chunks
            .get(&idx)
            .filter(|_| start < floor && !self.discarded(idx));
        let same = match (self.sealed_base.get(&idx), now) {
            (None, None) => true,
            (Some(then), Some(now)) => {
                then.hash == *now && then.until == (start + then.len).min(floor).min(end)
            }
            _ => false,
        };
        // (Sealed as a whole chunk, and now the file ends in it.)
        let too_long = len < chunk_size as usize && self.sealed.contains_key(&idx);
        !same || too_long
    }

    /// Whether this session punched or zeroed all of chunk `idx`: nothing in
    /// it is the base's.
    pub(super) fn discarded(&self, idx: u64) -> bool {
        self.zeroed.contains(idx) && !self.sealed_zeros.contains(&idx)
    }

    /// What chunk `idx` was sealed over.
    pub(super) fn set_sealed_base(&mut self, idx: u64, base: Option<StagedBase>) {
        match base {
            Some(base) => self.sealed_base.insert(idx, base),
            None => self.sealed_base.remove(&idx),
        };
    }

    /// Zero what in `data` (content of a base of length `base_len`, the
    /// chunk starting at `chunk_start`) lies at or past
    /// [`WriteState::base_floor`].
    pub(super) fn clip_base(&self, data: &mut [u8], chunk_start: u64, base_len: u64) {
        clip_at(Some(self.base_floor(base_len)), data, chunk_start);
    }
}

/// Zero what in `data` (content starting at absolute offset `start`) lies
/// at or past `floor`.
pub(super) fn clip_at(floor: Option<u64>, data: &mut [u8], start: u64) {
    if let Some(floor) = floor {
        let keep = floor.saturating_sub(start).min(data.len() as u64) as usize;
        data[keep..].fill(0);
    }
}

pub(super) const WRITE_SHARDS: usize = 256;

/// A set of absolute byte offsets kept as sorted, disjoint, non-adjacent
/// half-open ranges (`start -> end`): what a write session's writes
/// delivered ([`WriteState::written`]). Merged on insert, so its size is
/// the number of disjoint regions written, never the number of writes,
/// and a lookup is a `BTreeMap` range query — every read of a dirty
/// chunk asks it, and the flush once per dirty chunk.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(super) struct Written {
    ranges: std::collections::BTreeMap<u64, u64>,
}

impl Written {
    /// Add `[start, end)`, merging it with every range it overlaps or
    /// touches.
    pub(super) fn insert(&mut self, start: u64, end: u64) {
        if start >= end {
            return;
        }
        let (mut start, mut end) = (start, end);
        if let Some((&s, &e)) = self.ranges.range(..=start).next_back() {
            if e >= start {
                start = s;
                end = end.max(e);
            }
        }
        // Disjoint and non-adjacent: a range starting past `end` cannot
        // reach back into one merged here, so one pass suffices.
        let merged: Vec<u64> = self.ranges.range(start..=end).map(|(s, _)| *s).collect();
        for s in merged {
            let e = self.ranges.remove(&s).expect("listed");
            end = end.max(e);
        }
        self.ranges.insert(start, end);
    }

    /// Drop every offset at or past `at` (a truncate).
    pub(super) fn clip(&mut self, at: u64) {
        self.ranges.split_off(&at);
        if let Some((_, e)) = self.ranges.iter_mut().next_back() {
            *e = (*e).min(at);
        }
    }

    /// The parts of the set inside `[start, end)`, in order.
    pub(super) fn overlapping(
        &self,
        start: u64,
        end: u64,
    ) -> impl Iterator<Item = (u64, u64)> + '_ {
        let before = self
            .ranges
            .range(..start)
            .next_back()
            .filter(|(_, e)| **e > start)
            .map(|(s, e)| (*s, *e));
        let inside = self
            .ranges
            .range(start..end.max(start))
            .map(|(s, e)| (*s, *e));
        before
            .into_iter()
            .chain(inside)
            .map(move |(s, e)| (s.max(start), e.min(end)))
            .filter(|(s, e)| s < e)
    }

    /// Whether the set holds every offset of `[start, end)`.
    pub(super) fn covers(&self, start: u64, end: u64) -> bool {
        if start >= end {
            return true;
        }
        // Merged: only one range can cover it.
        self.ranges
            .range(..=start)
            .next_back()
            .is_some_and(|(_, e)| *e >= end)
    }

    #[cfg(test)]
    pub(super) fn ranges(&self) -> Vec<(u64, u64)> {
        self.ranges.iter().map(|(s, e)| (*s, *e)).collect()
    }
}

/// See [`WriteState::staged_base`].
#[derive(Clone, Copy, Debug)]
pub(super) struct StagedBase {
    pub(super) hash: ChunkHash,
    pub(super) len: u64,
    pub(super) until: u64,
}

impl WriteState {
    /// Bytes this session wrote, from staging. Damaged, they are lost.
    pub(super) fn read_written(&self, from: u64, buf: &mut [u8]) -> Result<(), Code> {
        self.staging.read_at(from, buf).map_err(|error| {
            self.staging.report_loss();
            staging_code(&error)
        })
    }

    /// `[from, to)` of a staged base was damaged and taken from the store
    /// instead ([`crate::staging::Staging::forget_damage`]): only blocks the
    /// session wrote nothing into are good for that.
    pub(super) fn forget_copy_damage(&self, from: u64, to: u64) {
        self.staging.forget_damage(from, to, |start, end| {
            self.written.overlapping(start, end).next().is_some()
        });
    }

    /// How many bytes from `chunk_start` of base chunk `hash` (for chunk
    /// `idx`) are valid below `floor` and staged, if staging holds every
    /// valid one below `need_end` (the end of what the caller reads).
    /// The staged extent stops at the session's length when it was
    /// staged; a base another node extended since is valid further, past
    /// what a read of the session can ask for (it ends at the session's
    /// length) — requiring all of it re-fetched and re-staged the chunk
    /// on every read. The flush, which may compose the chunk at the
    /// extended length, fetches it.
    pub(super) fn staged_base_valid(
        &self,
        idx: u64,
        hash: &ChunkHash,
        chunk_start: u64,
        floor: u64,
        need_end: u64,
    ) -> Option<u64> {
        let staged = self.staged_base.get(&idx).filter(|s| s.hash == *hash)?;
        let valid = staged.len.min(floor.saturating_sub(chunk_start));
        let held = staged.until.saturating_sub(chunk_start);
        (valid <= held || need_end <= staged.until).then_some(valid.min(held))
    }
}

/// The committed content a write session's chunk images lay its writes
/// over ([`View::chunk_image`]): a manifest's chunk list and its
/// `file_len` (its content is valid only below it).
pub(super) struct ImageBase<'a> {
    pub(super) chunks: &'a SparseChunks,
    pub(super) file_len: u64,
}

/// The open write sessions, sharded so unrelated files do not contend on
/// one process-wide mutex. A shard lock is only ever held for short,
/// local work: never across an S3 request, a forward, or a drain (EC2
/// finding 1: a close stuck on a black-holed S3 held its shard, and with
/// it the `getattr`/`lookup` of every inode sharing the shard — an
/// unrelated `ls -la` on that node hung for the whole outage). Ordering
/// between operations on the *same* inode is [`InodeOps`]' job.
///
/// `detached` carries the pending size of an inode whose session is out
/// of its map while an operation works on it without the shard lock (a
/// flush publishing it, a read overlaying it): `getattr` and `lookup`
/// read it under the shard lock exactly as they read a session's size.
pub(super) struct WriteShards {
    pub(super) maps: [Mutex<HashMap<Ino, WriteState>>; WRITE_SHARDS],
    pub(super) detached: [Mutex<HashMap<Ino, Pending>>; WRITE_SHARDS],
    /// The sessions that a flush could not publish. (Apart from the maps: a write
    /// can hold those while it reads from S3, and `status` must not wait for it.)
    failed: Mutex<std::collections::BTreeMap<Ino, Failed>>,
    /// The files whose last name is being removed through this view, and those of
    /// `failed` for which it was: their writes could be read here, and go with the file.
    removed_here: Mutex<HashSet<Ino>>,
    /// The files whose writes gave way, or went for a lock that ended, while the kernel
    /// may have the length that they gave it ([`View::check_append`]): until a last close
    /// with no notification pending. With the older versions (encoded) that can be seen
    /// here until the newer one is.
    pub(super) gave_way: Mutex<HashMap<Ino, Vec<Vec<u8>>>>,
}

/// Publishing a session has failed, or nobody is left to publish it.
#[derive(Clone, Debug)]
pub(super) struct Failed {
    /// Since when (Unix time).
    pub(super) since_s: i64,
    /// The file's length with the writes, the last time.
    pub(super) len: u64,
    /// Why it failed, the last time. `None`: no try has failed.
    pub(super) error: Option<Code>,
    /// What the session held when a call ended without publishing it, or when no call
    /// was left to wait for, is never laid over a newer version of the file
    /// ([`View::give_way`]). Not set while the first call that publishes it still waits
    /// and tries: then it is merged with what another node publishes meanwhile.
    pub(super) given_up: bool,
    /// The same for what was written since a commit that is in doubt.
    given_up_since: bool,
    /// A try to publish what the session holds has failed, though the call may still wait
    /// and try again: it is merged only with changes of other parts of the file
    /// ([`View::both_changed`]).
    tried: bool,
    /// The log has said that they cannot be kept aside yet, though the file is deleted.
    told: bool,
    /// Where the file was, for a conflict copy made once it is gone.
    pub(super) place: Option<Place>,
}

/// A file's path below the view's root, and whose it is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Place {
    pub(super) path: String,
    pub(super) uid: u32,
    pub(super) gid: u32,
    pub(super) mode: u32,
}

impl Failed {
    fn now() -> Self {
        Self {
            since_s: constellation_fs_core::types::now_ns() / 1_000_000_000,
            len: 0,
            error: None,
            given_up: false,
            given_up_since: false,
            tried: false,
            told: false,
            place: None,
        }
    }
}

/// What `getattr` overlays from a write session on the committed row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Pending {
    pub(super) len: u64,
    pub(super) mtime_ns: Option<i64>,
    pub(super) ctime_ns: i64,
    /// The session holds something to publish.
    pub(super) changed: bool,
}

impl Pending {
    /// `attr` as the session leaves it.
    pub(super) fn overlay(&self, attr: &mut FileAttr) {
        attr.size = self.len;
        if let Some(mtime) = self.mtime_ns {
            attr.mtime_ns = mtime;
        }
        attr.ctime_ns = attr.ctime_ns.max(self.ctime_ns);
    }
}

impl WriteState {
    pub(super) fn pending(&self) -> Pending {
        Pending {
            len: self.file_len,
            mtime_ns: self.mtime_ns,
            ctime_ns: self.ctime_ns,
            changed: !self.changed_nothing(),
        }
    }

    /// A data change (write, truncate, fallocate): mtime and ctime now,
    /// on the HLC every other inode time comes from (plan 30 §M12): above
    /// every stamp this node has issued or applied. The commit carries
    /// the ctime ([`Self::commit_ctime`]) and leaves the file the later of
    /// it and the row's (`constellation_meta::store::writes::commit_ctime`).
    ///
    /// Above the row's ctime of an attribute change made before it once
    /// that change's record is applied here. Not yet, on a node whose
    /// `fchmod` went to a sequencer whose clock is ahead: then the write
    /// can be stamped below it, and the commit leaves the `fchmod`'s
    /// ctime with the write's (earlier) mtime — the write's ctime late by
    /// at most that skew, never a ctime going back. (The sequencer
    /// observing this stamp at the commit covers the opposite skew, a
    /// writer ahead of it; nothing this node has can cover this one.)
    pub(super) fn changed(&mut self) {
        let now = constellation_meta::hlc::now_ns();
        self.mtime_ns = Some(now);
        self.ctime_ns = now;
        self.only_longer = false;
    }

    /// What the commit carries as the writer's last data change: the
    /// session's ctime. A session that changed no data is never committed
    /// ([`Self::changed_nothing`]); `None` (the commit's time) only for
    /// one that sealed a chunk all the same — a write that failed after
    /// staging pressure sealed part of it.
    pub(super) fn commit_ctime(&self) -> Option<i64> {
        (self.ctime_ns > 0).then_some(self.ctime_ns)
    }

    /// The chunks this session made that its next flush names: the sealed ones,
    /// and those of a commit in doubt, which is asked for as it was.
    fn names_to_publish(&self) -> impl Iterator<Item = &ChunkHash> {
        let open = self.open.iter().flat_map(|open| &open.commit.dirty);
        self.sealed.values().chain(open)
    }

    /// Whether the session changed no data and holds nothing to publish:
    /// every data change stamps it ([`Self::changed`]), so only a refused
    /// first write or truncate (quota, staging space) leaves one, maybe
    /// with an mtime a `futimens` set since (already on the row: its
    /// `setattr` committed it). Its close publishes nothing — a close is
    /// no change (DESIGN §3 "File times"); committing it restamped both
    /// times with the commit's.
    pub(super) fn changed_nothing(&self) -> bool {
        self.ctime_ns == 0 && self.sealed.is_empty() && self.enrolled.is_empty()
    }

    /// An explicit mtime (`utimes`/`futimens`) while the session is open:
    /// the flush must commit it, not the last write's time (`cp -p` sets
    /// the source's times before its `close`). Not a ctime of the
    /// session's: the `setattr` that set it stamped the row's, which
    /// `getattr` and the commit both take, so a later stamp here would be
    /// one the commit drops — ctime moving back at the close.
    ///
    /// Folded under the inode's [`InodeOps`] lock, with the session in
    /// its shard: a set that found it taken out by a flush already past
    /// its detach lost to that flush's commit of the write's time.
    pub(super) fn times_set(&mut self, mtime_ns: i64) {
        self.mtime_ns = Some(mtime_ns);
    }
}

impl WriteShards {
    pub(super) fn new() -> Self {
        Self {
            maps: std::array::from_fn(|_| Mutex::new(HashMap::new())),
            detached: std::array::from_fn(|_| Mutex::new(HashMap::new())),
            failed: Mutex::default(),
            removed_here: Mutex::default(),
            gave_way: Mutex::default(),
        }
    }

    pub(super) fn lock(&self, ino: Ino) -> std::sync::MutexGuard<'_, HashMap<Ino, WriteState>> {
        let m = &self.maps[ino as usize % WRITE_SHARDS];
        // Recover from poison instead of propagating it. If a fuser worker
        // panics while holding a shard guard, the guarded map is still
        // structurally valid — it maps inodes to their write sessions, and
        // a half-finished op does not break that invariant. Propagating the
        // poison (the old `unwrap()` / `panic!`) turned one worker's panic
        // into a cascade: every later op on any inode hashing to this shard
        // would panic too, killing workers one by one until the whole mount
        // wedged kernel-side (uninterruptible). Taking the inner guard, as
        // the rest of the codebase does (see `constellation_vfs::watch`), keeps a
        // poisoned shard from wedging the mount.
        match m.try_lock() {
            Ok(guard) => guard,
            Err(std::sync::TryLockError::WouldBlock) => {
                constellation_vfs::watch::stage("write shard lock");
                let guard = m.lock().unwrap_or_else(|e| e.into_inner());
                constellation_vfs::watch::stage("running");
                guard
            }
            Err(std::sync::TryLockError::Poisoned(e)) => e.into_inner(),
        }
    }

    /// The pending size of `ino`'s session: in the map, or detached. Call
    /// with the inode's shard lock held (`shard`).
    pub(super) fn pending_len(&self, shard: &HashMap<Ino, WriteState>, ino: Ino) -> Option<u64> {
        self.pending(shard, ino).map(|p| p.len)
    }

    /// What `ino`'s session overlays on the committed row (size, times):
    /// in the map, or detached. Call with the inode's shard lock held.
    pub(super) fn pending(&self, shard: &HashMap<Ino, WriteState>, ino: Ino) -> Option<Pending> {
        shard.get(&ino).map(WriteState::pending).or_else(|| {
            self.detached[ino as usize % WRITE_SHARDS]
                .lock()
                .unwrap()
                .get(&ino)
                .copied()
        })
    }

    /// Take `ino`'s session out of its map (under the shard lock, so a
    /// `getattr` sees either the session or its detached size, never
    /// neither). The caller holds `ino`'s [`InodeOps`] lock and must
    /// [`Self::reattach`] (or [`Self::retire`]) it.
    pub(super) fn detach(&self, ino: Ino) -> Option<WriteState> {
        let mut shard = self.lock(ino);
        let ws = shard.remove(&ino)?;
        self.detached[ino as usize % WRITE_SHARDS]
            .lock()
            .unwrap()
            .insert(ino, ws.pending());
        Some(ws)
    }

    /// Whether `ino` has a write session, attached or detached (a session
    /// is retired only once its commit has returned, or it is dropped
    /// unpublished).
    pub(super) fn has_session(&self, ino: Ino) -> bool {
        let shard = self.lock(ino);
        self.pending(&shard, ino).is_some()
    }

    /// Whether `ino`'s attached session cannot be published because the
    /// disk lost bytes of it (`Staging::is_damaged`). A flush in flight has
    /// it detached: ask under the inode's operation lock to be sure.
    pub(super) fn is_damaged(&self, ino: Ino) -> bool {
        self.lock(ino)
            .get(&ino)
            .is_some_and(|ws| ws.staging.is_damaged())
    }

    /// What `repair drop-held` must keep held for `ino`'s session: the
    /// chunks an attached session has sealed (its next close re-flushes
    /// them), and whether a flush has the session detached (it is composing
    /// or committing a manifest this cannot read).
    pub(super) fn live_sessions(&self, ino: Ino) -> constellation_meta::LiveSessions {
        let shard = self.lock(ino);
        constellation_meta::LiveSessions {
            hashes: shard
                .get(&ino)
                .map(|ws| ws.names_to_publish().copied().collect())
                .unwrap_or_default(),
            in_flight: self.detached[ino as usize % WRITE_SHARDS]
                .lock()
                .unwrap()
                .contains_key(&ino),
        }
    }

    /// Whether `ino`'s attached session would publish a chunk of `lost`.
    pub(super) fn names_any_of(
        &self,
        ino: Ino,
        lost: &std::collections::BTreeSet<ChunkHash>,
    ) -> bool {
        let shard = self.lock(ino);
        shard
            .get(&ino)
            .is_some_and(|ws| ws.names_to_publish().any(|h| lost.contains(h)))
    }

    /// Every inode with a write session, attached or detached
    /// (`View::sync_view`'s flush list).
    pub(super) fn pending_inos(&self) -> Vec<Ino> {
        let mut inos = Vec::new();
        for shard in 0..WRITE_SHARDS {
            inos.extend(self.lock_shard(shard).keys().copied());
            inos.extend(
                self.detached[shard]
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .keys()
                    .copied(),
            );
        }
        inos.sort_unstable();
        inos.dedup();
        inos
    }

    fn lock_shard(&self, shard: usize) -> std::sync::MutexGuard<'_, HashMap<Ino, WriteState>> {
        self.maps[shard].lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Put a detached session back.
    pub(super) fn reattach(&self, ino: Ino, mut ws: WriteState) {
        ws.enrolling.get_mut().unwrap().clear();
        let mut shard = self.lock(ino);
        self.detached[ino as usize % WRITE_SHARDS]
            .lock()
            .unwrap()
            .remove(&ino);
        shard.insert(ino, ws);
    }

    pub(super) fn failed(&self) -> std::collections::BTreeMap<Ino, Failed> {
        self.failed.lock().unwrap().clone()
    }

    pub(super) fn note_failed(&self, ino: Ino, len: u64, error: Code) {
        let mut failed = self.failed.lock().unwrap();
        let failed = failed.entry(ino).or_insert_with(Failed::now);
        failed.len = len;
        failed.error = Some(error);
        failed.tried = true;
    }

    /// Whether a try to publish `ino`'s session has failed ([`Failed::tried`]).
    pub(super) fn has_failed(&self, ino: Ino) -> bool {
        let failed = self.failed.lock().unwrap();
        failed.get(&ino).is_some_and(|f| f.tried)
    }

    /// Whether `ino`'s session is one that gives way to a newer version of the file
    /// ([`Failed::given_up`]).
    pub(super) fn is_given_up(&self, ino: Ino) -> bool {
        let failed = self.failed.lock().unwrap();
        failed.get(&ino).is_some_and(|f| f.given_up)
    }

    /// The files with such a session.
    pub(super) fn given_up(&self) -> Vec<Ino> {
        let failed = self.failed.lock().unwrap();
        let given_up = failed.iter().filter(|(_, f)| f.given_up);
        given_up.map(|(ino, _)| *ino).collect()
    }

    /// The commit in doubt of `ino`'s session landed: what was done since is left.
    pub(super) fn landed(&self, ino: Ino) {
        if let Some(f) = self.failed.lock().unwrap().get_mut(&ino) {
            f.given_up = std::mem::take(&mut f.given_up_since);
            f.tried = false;
        }
    }

    /// `ino`'s last name is about to be removed through this view. (Said before it is:
    /// the log's record of it can arrive before the answer.)
    pub(super) fn removing_here(&self, ino: Ino) {
        self.removed_here.lock().unwrap().insert(ino);
    }

    /// That is over: whether it was `removed`.
    pub(super) fn removal_over(&self, ino: Ino, removed: bool) {
        let failed = self.failed.lock().unwrap();
        let mut removed_here = self.removed_here.lock().unwrap();
        if removed && failed.contains_key(&ino) {
            removed_here.insert(ino);
        } else {
            removed_here.remove(&ino);
        }
    }

    pub(super) fn note_gave_way(&self, ino: Ino, older: Vec<Vec<u8>>) {
        let mut gave_way = self.gave_way.lock().unwrap();
        // (What was waited for before may still not be here.)
        let noted = gave_way.entry(ino).or_default();
        for version in older {
            if !noted.contains(&version) {
                noted.push(version);
            }
        }
    }

    pub(super) fn gave_way(&self, ino: Ino) -> Option<Vec<Vec<u8>>> {
        self.gave_way.lock().unwrap().get(&ino).cloned()
    }

    pub(super) fn forget_gave_way(&self, ino: Ino) {
        self.gave_way.lock().unwrap().remove(&ino);
    }

    pub(super) fn is_removed_here(&self, ino: Ino) -> bool {
        self.removed_here.lock().unwrap().contains(&ino)
    }

    /// Whether this is the first time that `ino`'s kept writes could not be kept aside.
    pub(super) fn first_told(&self, ino: Ino) -> bool {
        let mut failed = self.failed.lock().unwrap();
        (failed.get_mut(&ino)).is_some_and(|f| !std::mem::replace(&mut f.told, true))
    }

    /// Where `ino` was when its session was given up.
    pub(super) fn place(&self, ino: Ino) -> Option<Place> {
        self.failed.lock().unwrap().get(&ino)?.place.clone()
    }

    /// A call through `fh` has changed `ino`. (Said before it lets go of the operation
    /// lock, under which the session may be taken for a conflict copy.)
    pub(super) fn note_written_by(&self, ino: Ino, fh: constellation_vfs::Fh) {
        if let Some(ws) = self.lock(ino).get_mut(&ino) {
            ws.written_by.insert(fh.0);
        }
    }

    /// Whether `ino` has writes to publish. A read or a flush under way may have them
    /// detached.
    pub(super) fn has_changes(&self, ino: Ino) -> bool {
        let shard = self.lock(ino);
        self.pending(&shard, ino).is_some_and(|p| p.changed)
    }

    /// [`View::note_left`] and, without an error, [`View::note_unattended`].
    /// (Under the shard lock: whoever ends the session after this forgets it. So does a
    /// flush under way that succeeds.)
    pub(super) fn give_up(&self, ino: Ino, error: Option<Code>, place: Option<Place>) {
        let shard = self.lock(ino);
        let Some(pending) = self.pending(&shard, ino).filter(|p| p.changed) else {
            return;
        };
        // (Detached: it is not known here, and then it counts as changed.)
        let since = shard.get(&ino).is_none_or(WriteState::changed_since_open);
        let mut failed = self.failed.lock().unwrap();
        let failed = failed.entry(ino).or_insert_with(Failed::now);
        failed.len = pending.len;
        failed.error = error.or(failed.error);
        failed.place = place.or(failed.place.take());
        failed.given_up = true;
        failed.given_up_since |= since;
    }

    /// `ino`'s session is gone.
    pub(super) fn forget_failed(&self, ino: Ino) {
        let mut failed = self.failed.lock().unwrap();
        failed.remove(&ino);
        self.removed_here.lock().unwrap().remove(&ino);
    }

    /// A detached session is gone for good: published (its committed row
    /// now carries the size), or dropped by a failed flush.
    pub(super) fn retire(&self, ino: Ino) {
        let _shard = self.lock(ino);
        self.detached[ino as usize % WRITE_SHARDS]
            .lock()
            .unwrap()
            .remove(&ino);
        // Last: `note_left` notes a detached session too.
        self.forget_failed(ino);
    }
}

/// A flush that did not publish: the errno, and the session to put back
/// (`None`: it is gone, which only an injected fault does).
pub(super) struct FlushFail {
    pub(super) errno: Code,
    /// A rename is publishing the scratch file: the flush is to be tried again
    /// once that is over.
    pub(super) frozen: bool,
    pub(super) ws: Option<Box<WriteState>>,
}

/// The files whose truncate the sequencer has not answered yet
/// ([`View::begin_truncate`]). They have no write session, and get none
/// before the answer: there is nothing to undo when it is a refusal. (Or one that is
/// not published before it, [`give_way::Settled::Left`].)
#[derive(Default)]
pub(super) struct Truncates {
    inodes: Mutex<HashSet<Ino>>,
    /// As many as `inodes` holds: what a write looks at first.
    count: std::sync::atomic::AtomicUsize,
}

impl Truncates {
    /// Under the inode's operation lock, which orders it with
    /// [`Self::running`].
    fn begin(&self, ino: Ino, settled: give_way::Settled) -> Truncating<'_> {
        let new = self.inodes.lock().unwrap().insert(ino);
        debug_assert!(new, "one truncate of a file at a time");
        self.count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Truncating {
            of: self,
            ino,
            settled,
        }
    }

    pub(super) fn running(&self, ino: Ino) -> bool {
        self.count.load(std::sync::atomic::Ordering::Relaxed) > 0
            && self.inodes.lock().unwrap().contains(&ino)
    }
}

/// A truncate at the sequencer, until this is dropped.
pub(super) struct Truncating<'a> {
    of: &'a Truncates,
    ino: Ino,
    pub(super) settled: give_way::Settled,
}

impl Drop for Truncating<'_> {
    fn drop(&mut self) {
        self.of.inodes.lock().unwrap().remove(&self.ino);
        self.of
            .count
            .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }
}

impl View {
    /// The operation lock of `ino` for a change of its content: once no
    /// truncate of it is at the sequencer, and no rename is publishing it out
    /// of a scratch directory. That wait holds no lock, so
    /// reads, closes and a lock's release go on; it ends with the caller's
    /// signal (`EINTR`), and at `deadline` or the default wait of a
    /// held-back op (`EIO`).
    pub(super) fn lock_for_change(
        &self,
        ino: Ino,
        deadline: Option<Instant>,
        w: &mut super::lock_gate::Waiter<'_>,
    ) -> Result<InodeOpGuard<'_>, Code> {
        let mut until = deadline;
        let busy = || self.truncates.running(ino) || self.meta.scratch_publish_runs(ino);
        loop {
            self.move_apart(ino)?;
            let op = self.inode_ops.lock(ino);
            if !busy() {
                return Ok(op);
            }
            drop(op);
            let until = *until.get_or_insert_with(super::admission::default_deadline);
            constellation_vfs::watch::stage("truncate or publish at the sequencer");
            let waited = w.wait_while(until, busy);
            constellation_vfs::watch::stage("running");
            waited?;
        }
    }

    /// [`Self::lock_for_change`], then [`Self::begin_truncate`], and whether
    /// the file is private: again if a rename out of a scratch directory got in
    /// between.
    pub(super) fn lock_and_begin_truncate(
        &self,
        file: FileRef,
        size: u64,
        deadline: Option<Instant>,
        w: &mut super::lock_gate::Waiter<'_>,
    ) -> Result<(InodeOpGuard<'_>, Option<Truncating<'_>>, bool), Code> {
        let ino = file.ino;
        let until = deadline.unwrap_or_else(super::admission::default_deadline);
        loop {
            let op = self.lock_for_change(ino, Some(until), w)?;
            let begun = match self.begin_truncate(ino, size) {
                Err(_) if self.meta.scratch_publish_runs(ino) => continue,
                begun => begun?,
            };
            match self.file_now(file)? {
                FileOf::Private => return Ok((op, begun, true)),
                FileOf::Shared => return Ok((op, begun, false)),
                FileOf::Publishing => {}
            }
        }
    }

    /// Start a truncate of `ino` that the sequencer decides, or `None`: the
    /// file has writes here that are not published, and is cut in their
    /// session ([`Self::truncate`]); the cut is published with them.
    ///
    /// The session must not be cut before the answer, because a refusal
    /// could not bring the cut bytes back; nor after it, because an answer
    /// can stay in doubt. So a truncate goes to the sequencer only without
    /// a session. The caller holds the operation lock
    /// ([`Self::lock_for_change`]) and lets it go for the wait.
    pub(super) fn begin_truncate(
        &self,
        ino: Ino,
        size: u64,
    ) -> Result<Option<Truncating<'_>>, Code> {
        let unpublished = |ino| {
            let writes = self.writes.lock(ino);
            writes.get(&ino).is_some_and(|ws| !ws.changed_nothing())
        };
        let private = matches!(self.meta.scratch_getattr(ino), Ok(Some(_)));
        let mut settled = give_way::Settled::default();
        if unpublished(ino) && self.writes.is_given_up(ino) && !private {
            settled = self.settle_before_cut(ino, size)?;
        } else if unpublished(ino) && !self.writers.lock().unwrap().contains_key(&ino) {
            // No close will come that publishes the cut (one that could only
            // read publishes nothing).
            self.flush_inode(ino, false)?;
        }
        if settled != give_way::Settled::Left {
            if unpublished(ino) {
                return Ok(None);
            }
            // (What a refused first write left holds nothing.)
            self.drop_writes(ino);
        }
        // Its token is the one of a lock that is still good here: a grant that
        // comes while the sequencer is asked is not taken for it.
        crate::locks::current_tag_for(|| vec![ino])?;
        self.stage_under(ino, None, WrittenBy::Program)?;
        self.quota_check(ino, size)?;
        Ok(Some(self.truncates.begin(ino, settled)))
    }

    /// The sequencer has made `ino` `size` long: `ino`'s record here says so,
    /// or what came after it (the answer comes with the record, or behind
    /// it). Another length is a later change of another node's, and is left
    /// alone: cut a second time, here, the file would lose what that node
    /// was told is written.
    ///
    /// Only a longer file needs more: its manifest keeps its length until a
    /// commit makes that longer too, which is what another node's open
    /// session merges with. The close of a descriptor that can write does
    /// that, together with what it wrote; without one it is done here, as
    /// nobody else would, and no session stays, whatever becomes of it: it
    /// holds nothing but the length, which the record has.
    pub(super) fn end_truncate(
        &self,
        truncating: Truncating<'_>,
        ino: Ino,
        size: u64,
    ) -> Result<(), Code> {
        let _op = self.inode_ops.lock(ino);
        self.drop_cut_writes(truncating);
        // (Gone since: nothing to make longer.)
        if self.meta.getattr(ino).map_err(|e| e.code())?.is_none() {
            return Ok(());
        }
        let manifest = self.load_manifest(ino)?;
        if manifest.file_len >= size {
            return Ok(());
        }
        #[cfg(test)]
        super::ops::BEFORE_LONGER.with(super::ops::run_hook);
        let opened = self.open_longer(ino, size, &manifest);
        if opened == Ok(true) && self.writers.lock().unwrap().contains_key(&ino) {
            return Ok(());
        }
        let published = match opened {
            Ok(true) => self.flush_inode(ino, false),
            Ok(false) => Ok(()),
            Err(error) => Err(error),
        };
        self.drop_writes(ino);
        published
    }

    /// The truncate is made, and ends. Writes that were left to it go.
    fn drop_cut_writes(&self, truncating: Truncating<'_>) {
        let ino = truncating.ino;
        if truncating.settled == give_way::Settled::Left && self.drop_writes(ino) {
            tracing::warn!(
                ino,
                path = self.path_below_view_root(ino),
                "dropped the unpublished writes of a file that was emptied: they could neither \
                 be published nor be kept as a conflict copy"
            );
        }
    }

    /// A session that makes `manifest` as long as the record of `ino`.
    /// `false`: that is not `size` (any more).
    fn open_longer(&self, ino: Ino, size: u64, manifest: &Manifest) -> Result<bool, Code> {
        let mut writes = self.writes.lock(ino);
        let ws = self.write_state(&mut writes, ino, manifest)?;
        // (The length the session took from the record: read separately, a cut
        // that arrives in between would be undone.)
        if ws.file_len != size {
            return Ok(false);
        }
        ws.changed();
        ws.only_longer = true;
        Ok(true)
    }

    /// A descriptor of `ino` that could write is gone, and its close ended
    /// with `published`. If it was the last one: what a truncate left to that
    /// close after it had published ([`Self::begin_truncate`],
    /// [`Self::end_truncate`]) is published now, and a length that cannot be
    /// published stays with nobody.
    pub(super) fn after_a_writers_close(
        &self,
        ino: Ino,
        published: Result<(), Code>,
    ) -> Result<(), Code> {
        // (Without the operation lock, which another descriptor's flush may
        // hold: a truncate looks for writers only once its session is there.)
        if !self.writes.has_session(ino) {
            return published;
        }
        let _op = self.inode_ops.lock(ino);
        let session = |is: fn(&WriteState) -> bool| self.writes.lock(ino).get(&ino).is_some_and(is);
        if self.writers.lock().unwrap().contains_key(&ino) {
            return published;
        }
        let published = published.and_then(|()| {
            if session(|ws| !ws.changed_nothing()) {
                self.flush_inode(ino, false)?;
            }
            Ok(())
        });
        if published.is_err() && session(|ws| ws.only_longer && ws.sealed.is_empty()) {
            self.drop_writes(ino);
        }
        published
    }

    /// The truncate through a descriptor of a scratch file, which no sequencer
    /// decides: cut here, and stored by the close of a descriptor that can
    /// write, else now.
    pub(super) fn end_scratch_truncate(
        &self,
        truncating: Truncating<'_>,
        ino: Ino,
        size: u64,
    ) -> Result<(), Code> {
        let mut op = self.inode_ops.lock(ino);
        drop(truncating);
        if let Err(code) = self.cut(FileRef::exact(ino), size) {
            if !self.writers.lock().unwrap().contains_key(&ino) {
                self.drop_writes(ino);
            }
            return Err(code);
        }
        let (mut until, mut waited) = (None, Ok(()));
        loop {
            if self.writers.lock().unwrap().contains_key(&ino) {
                return Ok(());
            }
            if !self.writes.has_session(ino) {
                // Somebody else's flush had it during the wait. (Or it was
                // dropped with theirs: then the file is not cut.)
                let attr = self.current_attr(ino)?.ok_or(Code::Stale)?;
                return if attr.size == size {
                    Ok(())
                } else {
                    Err(Code::Io)
                };
            }
            match self.publish_unless_frozen(FileRef::exact(ino), false) {
                Ok(Some(drain)) => {
                    drop(op);
                    return if drain { self.drain_inode(ino) } else { Ok(()) };
                }
                Ok(None) if waited.is_ok() => {}
                // No close will come that publishes the cut.
                Ok(None) => {
                    self.drop_writes(ino);
                    return waited;
                }
                Err(code) => {
                    self.drop_writes(ino);
                    return Err(code);
                }
            }
            // (Never with the operation lock.)
            drop(op);
            waited = self.await_publish(ino, &mut until);
            op = self.inode_ops.lock(ino);
        }
    }

    /// The truncate by its name of a scratch file. It is stored before it is
    /// confirmed, also if a descriptor could write it later: a rename that ends
    /// in doubt leaves that descriptor to the published file, and the name to
    /// the private one. Until then the session has nothing but the cut, and is
    /// dropped if the file is another one by now.
    pub(super) fn truncate_by_name(
        &self,
        mut truncating: Option<Truncating<'_>>,
        file: FileRef,
        size: u64,
    ) -> Result<(), Code> {
        let (ino, mut until) = (file.ino, None);
        #[cfg(test)]
        ops::PUBLISH_STEPS.with(|steps| steps.meet("truncate by name"));
        loop {
            let op = self.inode_ops.lock(ino);
            drop(truncating.take());
            // What the descriptors wrote goes where they lead to.
            let written = || {
                let writes = self.writes.lock(ino);
                writes.get(&ino).is_some_and(|ws| !ws.changed_nothing())
            };
            let own = FileRef::exact(ino);
            if !written() || self.publish_unless_frozen(own, false)?.is_some() {
                if written() {
                    // Published and unlinked since: the writes are only for
                    // those descriptors, and the name is gone.
                    return Err(Code::Stale);
                }
                self.drop_writes(ino);
                let done = match self.file_now(file) {
                    Ok(FileOf::Private | FileOf::Shared) => self
                        .cut(file, size)
                        .and_then(|()| self.publish_unless_frozen(file, false)),
                    Ok(FileOf::Publishing) => Ok(None),
                    Err(code) => Err(code),
                };
                match done {
                    Ok(Some(drain)) => {
                        drop(op);
                        return if drain { self.drain_inode(ino) } else { Ok(()) };
                    }
                    Ok(None) => {
                        self.drop_writes(ino);
                    }
                    Err(code) => {
                        self.drop_writes(ino);
                        return Err(code);
                    }
                }
            }
            // (Never with the operation lock.)
            drop(op);
            self.await_publish(ino, &mut until)?;
        }
    }

    /// `ino` is unlinked, and `size` long by its record here: the content is
    /// cut in a session, which this node's reads see and nobody publishes.
    pub(super) fn end_orphan_truncate(
        &self,
        truncating: Truncating<'_>,
        ino: Ino,
        size: u64,
    ) -> Result<(), Code> {
        let _op = self.inode_ops.lock(ino);
        self.drop_cut_writes(truncating);
        self.cut(FileRef::exact(ino), size)
    }
}

/// Per-inode ordering of the operations that read or change a write
/// session (`read`, `write`, `truncate`, `fallocate`, `lseek`, an mtime
/// set while one is open, and the flush that publishes it), held across
/// their slow parts — the chunk fetch, the forward — so the per-inode
/// order a single shard lock used to give survives [`WriteShards`]
/// releasing it. A flush holds it until its commit is answered, not
/// across the write-through drain after that (`View::publish_inode`).
/// Only operations on the same inode wait. Re-entrant on one thread
/// (`fallocate` truncates and writes through the public paths).
pub(super) struct InodeOps {
    shards: [InodeOpShard; 64],
}

/// Held inodes (owner thread, depth) and the condvar their waiters sleep on.
pub(super) type InodeOpShard = (
    Mutex<HashMap<Ino, (std::thread::ThreadId, u32)>>,
    std::sync::Condvar,
);

pub(super) struct InodeOpGuard<'a> {
    ops: &'a InodeOps,
    ino: Ino,
}

impl InodeOps {
    pub(super) fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| {
                (Mutex::new(HashMap::new()), std::sync::Condvar::new())
            }),
        }
    }

    pub(super) fn lock(&self, ino: Ino) -> InodeOpGuard<'_> {
        let me = std::thread::current().id();
        let (m, cv) = &self.shards[ino as usize % 64];
        // Recover from poison rather than propagating it, for the same
        // reason as `WriteShards::lock`: the guarded map (inode -> owning
        // thread + re-entrancy depth) stays structurally valid across a
        // panic, and letting the poison through would panic every later op
        // on any inode hashing to this shard, wedging the mount worker by
        // worker. Matches `constellation_vfs::watch`'s `unwrap_or_else(|e| e.into_inner())`.
        let mut held = m.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            match held.get_mut(&ino) {
                None => {
                    held.insert(ino, (me, 1));
                    break;
                }
                Some((owner, depth)) if *owner == me => {
                    *depth += 1;
                    break;
                }
                Some(_) => {
                    constellation_vfs::watch::stage("inode operation lock");
                    held = cv.wait(held).unwrap_or_else(|e| e.into_inner());
                    constellation_vfs::watch::stage("running");
                }
            }
        }
        InodeOpGuard { ops: self, ino }
    }

    /// Whether this thread holds `ino`.
    pub(super) fn held_here(&self, ino: Ino) -> bool {
        let (m, _) = &self.shards[ino as usize % 64];
        let held = m.lock().unwrap_or_else(|e| e.into_inner());
        (held.get(&ino)).is_some_and(|(owner, _)| *owner == std::thread::current().id())
    }

    /// [`Self::lock`] if it would not wait: `None` while another thread
    /// holds `ino` (this thread's own hold re-enters, as `lock` does).
    pub(super) fn try_lock(&self, ino: Ino) -> Option<InodeOpGuard<'_>> {
        let me = std::thread::current().id();
        let (m, _) = &self.shards[ino as usize % 64];
        let mut held = m.lock().unwrap_or_else(|e| e.into_inner());
        match held.get_mut(&ino) {
            None => {
                held.insert(ino, (me, 1));
            }
            Some((owner, depth)) if *owner == me => *depth += 1,
            Some(_) => return None,
        }
        Some(InodeOpGuard { ops: self, ino })
    }
}

impl Drop for InodeOpGuard<'_> {
    fn drop(&mut self) {
        let (m, cv) = &self.ops.shards[self.ino as usize % 64];
        // Recover from poison here too: a poisoned held-map must still be
        // updated on guard drop, or the depth bookkeeping leaks and waiters
        // on this shard never wake.
        let mut held = m.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((_, depth)) = held.get_mut(&self.ino) {
            *depth -= 1;
            if *depth == 0 {
                held.remove(&self.ino);
                drop(held);
                cv.notify_all();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn written(ranges: &[(u64, u64)]) -> Written {
        let mut w = Written::default();
        for &(s, e) in ranges {
            w.insert(s, e);
        }
        w
    }

    #[test]
    fn covers_needs_the_whole_range() {
        assert!(written(&[(0, 13)]).covers(0, 13));
        assert!(written(&[(5, 13), (0, 6)]).covers(0, 13));
        assert!(written(&[(0, 100)]).covers(10, 20));
        assert!(!written(&[(0, 5), (6, 13)]).covers(0, 13));
        assert!(!written(&[(0, 12)]).covers(0, 13));
        assert!(!written(&[]).covers(0, 1));
        // Touching ranges merge.
        assert!(written(&[(0, 5), (5, 13)]).covers(0, 13));
        assert_eq!(written(&[(5, 13), (0, 5)]).ranges(), vec![(0, 13)]);
    }

    /// `Written` against a bitmap of written offsets: random inserts,
    /// clips, range queries and coverage checks.
    #[test]
    fn written_matches_a_bitmap() {
        let mut x: u64 = 0x9e37_79b9_7f4a_7c15;
        let mut next = |n: u64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x % n
        };
        for _ in 0..2000 {
            let mut w = Written::default();
            let mut bits = [false; 96];
            for _ in 0..12 {
                let a = next(96);
                let b = (a + next(20)).min(96);
                if next(5) == 0 {
                    w.clip(a);
                    bits[a as usize..].fill(false);
                } else {
                    w.insert(a, b);
                    bits[a as usize..b as usize].fill(true);
                }
                let ranges = w.ranges();
                for pair in ranges.windows(2) {
                    assert!(pair[0].1 < pair[1].0, "disjoint, non-adjacent: {ranges:?}");
                }
                let (qa, qb) = {
                    let a = next(96);
                    (a, (a + next(40)).min(96))
                };
                let mut got = [false; 96];
                for (s, e) in w.overlapping(qa, qb) {
                    assert!(qa <= s && s < e && e <= qb);
                    got[s as usize..e as usize].fill(true);
                }
                for i in 0..96 {
                    let want = bits[i] && (qa as usize..qb as usize).contains(&i);
                    assert_eq!(got[i], want, "offset {i} of [{qa}, {qb}) in {ranges:?}");
                }
                assert_eq!(
                    w.covers(qa, qb),
                    bits[qa as usize..qb as usize].iter().all(|b| *b),
                    "[{qa}, {qb}) in {ranges:?}"
                );
            }
        }
    }

    #[test]
    fn same_inode_serializes_while_unrelated_inode_remains_available() {
        let writes = WriteShards::new();
        let _same_inode_guard = writes.lock(1);

        assert!(matches!(
            writes.maps[1].try_lock(),
            Err(std::sync::TryLockError::WouldBlock)
        ));
        assert!(writes.maps[2].try_lock().is_ok());
    }

    /// EC2 finding 1: the inode lock orders operations on one inode only,
    /// re-entrantly on one thread; another inode — even one sharing the
    /// write shard — is never held up by it.
    #[test]
    fn inode_ops_block_only_the_same_inode_and_reenter() {
        let ops = std::sync::Arc::new(InodeOps::new());
        let outer = ops.lock(7);
        let inner = ops.lock(7);
        drop(inner);
        // Same shard of `InodeOps` (and of `WriteShards`): free.
        let other = ops.lock(7 + 64 * WRITE_SHARDS as u64);
        drop(other);
        let (tx, rx) = std::sync::mpsc::channel();
        let t = {
            let ops = ops.clone();
            std::thread::spawn(move || {
                let _g = ops.lock(7);
                tx.send(()).unwrap();
            })
        };
        assert!(rx
            .recv_timeout(std::time::Duration::from_millis(100))
            .is_err());
        drop(outer);
        rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
        t.join().unwrap();
    }
}
