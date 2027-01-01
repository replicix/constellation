//! Writes that a call could not publish stay on this node and are tried again
//! (ADR-173). Another node may have saved a newer version of the file by then, and
//! was told so, or may have deleted it. The kept writes are not laid over that: they
//! go into a conflict copy.
//!
//! Until a call has ended without publishing them they are not kept writes: two
//! programs that write different parts of a file at the same time are merged
//! ([`View::commit_manifest_with_rebase`]), also while one of them waits out a
//! failure of S3. If a try of that one has failed, and both wrote the same part, it
//! gives way as well ([`View::both_changed`]).

use super::flush::KEPT_ASIDE;
use super::shards::Place;
use super::*;
use constellation_meta::LogRecord;
use std::collections::{BTreeMap, BTreeSet};

/// The reason of a conflict copy of kept writes.
pub(super) const NEWER_VERSION: &str =
    "it could not be saved in time, and another node has saved a newer version of the file since";
/// The same for writes that a call still waits for.
pub(super) const BOTH_CHANGED: &str =
    "it could not be saved at first, and another node has changed the same part of the file since";
pub(super) const REMOVED: &str =
    "it could not be saved in time, and another node has deleted or replaced the file since";
const CUT_SINCE: &str = "it could not be saved in time, and the file was cut here since";

/// Whether a session refused for `reason` is kept if no conflict copy can be made now.
pub(super) fn gives_way(reason: &str) -> bool {
    [NEWER_VERSION, BOTH_CHANGED, REMOVED, CUT_SINCE].contains(&reason)
}

/// What a truncate has found of writes that are given up ([`View::settle_before_cut`]).
/// It gives up nothing more before it is made.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum Settled {
    /// There are none left. If they gave way for it: the file's error events before that
    /// and of it ([`KEPT_ASIDE`]). Writes that were discarded, as for a lock, are not that.
    GaveWay(Option<(u64, u64)>),
    /// They can neither be published nor be kept aside. They go with the cut.
    Left,
}

impl Default for Settled {
    fn default() -> Self {
        Self::GaveWay(None)
    }
}

/// Another node's change of a file's content.
struct Saved {
    ino: Ino,
    /// The whole new content; `None`: the file was cut or made longer.
    manifest: Option<Vec<u8>>,
    time_ns: i64,
}

/// Changes of other nodes that this view's kept writes may have to give way to.
#[derive(Default)]
pub(super) struct Changes {
    saved: BTreeMap<Ino, Saved>,
    /// A name was removed or replaced, maybe one of these files'.
    maybe_removed: BTreeSet<Ino>,
}

impl Changes {
    fn is_empty(&self) -> bool {
        self.saved.is_empty() && self.maybe_removed.is_empty()
    }

    fn add(&mut self, later: Changes) {
        for saved in later.saved.into_values() {
            self.add_saved(saved);
        }
        self.maybe_removed.extend(later.maybe_removed);
    }

    /// The last whole content is kept: what the file is now is read when it is asked.
    fn add_saved(&mut self, saved: Saved) {
        if saved.manifest.is_some() || !self.saved.contains_key(&saved.ino) {
            self.saved.insert(saved.ino, saved);
        }
    }
}

/// A task that panics is not there any more for what arrives later. (What it had taken is
/// left to the next try.)
struct EndsIfItPanics<'a>(&'a Mutex<Option<Changes>>);

impl Drop for EndsIfItPanics<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            *self.0.lock().unwrap_or_else(|e| e.into_inner()) = None;
        }
    }
}

#[cfg(test)]
thread_local! {
    pub(super) static BEFORE_GIVING_WAY: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

impl View {
    /// A call that was to publish `ino` ended with `error`, or its caller did not wait
    /// for the end: its writes, if there are any, give way from now on, and `status`
    /// lists them.
    pub(super) fn note_left(&self, ino: Ino, error: Code) {
        // (A deleted file's writes go with its last descriptor, if they were not given
        // up before.)
        if self.writes.has_changes(ino) && !self.unlinked(ino) {
            self.writes.give_up(ino, Some(error), self.place_now(ino));
        }
    }

    /// A page of a mapping was written back. No call is to come that publishes it if
    /// no descriptor can write (the kernel closes a mapped one once the mapping is
    /// gone): then it is as [`Self::note_left`] leaves it.
    pub(super) fn note_unattended(&self, ino: Ino) {
        self.note_unattended_without(ino, 0);
    }

    /// A descriptor opened with `flags` is released, which no program waits for. What
    /// its close has not published by now (a killed program's may never have come
    /// here) is as [`Self::note_left`] leaves it, unless another one can write.
    pub(super) fn note_released(&self, ino: Ino, flags: OpenFlags) {
        self.note_unattended_without(ino, u32::from(passthrough::writes(flags)));
    }

    fn note_unattended_without(&self, ino: Ino, released: u32) {
        let writers = self.writers.lock().unwrap().get(&ino).copied();
        let attended = writers.is_some_and(|writers| writers > released);
        if !attended && self.writes.has_changes(ino) && !self.unlinked(ino) {
            self.writes.give_up(ino, None, self.place_now(ino));
        }
    }

    /// `ino`'s path and owner, while it has a name.
    fn place_now(&self, ino: Ino) -> Option<Place> {
        let attr = self.meta.getattr(ino).ok().flatten()?;
        (attr.nlink > 0).then(|| Place {
            path: self.path_below_view_root(ino),
            uid: attr.uid,
            gid: attr.gid,
            mode: attr.mode,
        })
    }

    /// [`Self::place_now`], or where it was when its writes were given up.
    pub(super) fn place_of(&self, ino: Ino) -> Option<Place> {
        self.place_now(ino).or_else(|| self.writes.place(ino))
    }

    /// Another node's `records` are applied here. Kept writes of a file they change or
    /// delete go into a conflict copy now, not only at the next try: reads here see the
    /// newer version then. In the background, as it can wait for a flush of the file.
    pub(crate) fn foreign_applied(self: &Arc<Self>, records: &[LogRecord]) {
        if self.collect_arrived(records) {
            let view = self.clone();
            crate::fsync_wait::pool().submit(move || view.give_way_to_arrived());
        }
    }

    /// Whether a task is to be started for `records`. (One at a time: it can wait for S3,
    /// in the pool that `fsync`s wait in. What arrives meanwhile is added to its work.)
    pub(super) fn collect_arrived(&self, records: &[LogRecord]) -> bool {
        let Some(changes) = self.changes_to_kept(records) else {
            return false;
        };
        match &mut *self.arrived.lock().unwrap() {
            Some(arrived) => {
                arrived.add(changes);
                false
            }
            none => {
                *none = Some(changes);
                true
            }
        }
    }

    pub(super) fn give_way_to_arrived(&self) {
        let _ends = EndsIfItPanics(&self.arrived);
        loop {
            let changes = {
                let mut arrived = self.arrived.lock().unwrap();
                match arrived.as_mut().map(std::mem::take) {
                    Some(changes) if !changes.is_empty() => changes,
                    _ => {
                        *arrived = None;
                        return;
                    }
                }
            };
            #[cfg(test)]
            BEFORE_GIVING_WAY.with(super::ops::run_hook);
            self.give_way(&changes);
        }
    }

    /// What of `records` can concern this view's kept writes.
    pub(super) fn changes_to_kept(&self, records: &[LogRecord]) -> Option<Changes> {
        let given_up = self.writes.given_up();
        if given_up.is_empty() {
            return None;
        }
        let saved = records.iter().filter_map(|record| match record {
            LogRecord::WriteManifest {
                ino,
                manifest,
                time_ns,
                ..
            } if given_up.contains(ino) => Some(Saved {
                ino: *ino,
                manifest: Some(manifest.clone()),
                time_ns: *time_ns,
            }),
            LogRecord::Setattr {
                ino,
                size: Some(_),
                time_ns,
                ..
            } if given_up.contains(ino) => Some(Saved {
                ino: *ino,
                manifest: None,
                time_ns: *time_ns,
            }),
            _ => None,
        });
        let mut changes = Changes::default();
        saved.for_each(|saved| changes.add_saved(saved));
        let removes =
            |r: &LogRecord| matches!(r, LogRecord::Unlink { .. } | LogRecord::Rename { .. });
        if records.iter().any(removes) {
            changes.maybe_removed.extend(given_up);
        }
        (!changes.is_empty()).then_some(changes)
    }

    pub(super) fn give_way(&self, changes: &Changes) {
        for saved in changes.saved.values() {
            self.give_way_to(saved);
        }
        for ino in &changes.maybe_removed {
            self.keep_if_removed(*ino);
        }
    }

    /// [`Self::keep_removed`], if `ino` has no name and no descriptor here.
    pub(super) fn keep_if_removed(&self, ino: Ino) {
        if self.writes.is_given_up(ino)
            && self.unlinked(ino)
            && !self.opens.lock().unwrap().contains_key(&ino)
        {
            // (A failure is logged, and the next try finds the writes again.)
            let _ = self.keep_removed(ino);
        }
    }

    /// The files of the namespace with kept writes, except those removed through this
    /// view. (A private file's chunks are held by its name.)
    pub(super) fn kept_writes(&self) -> impl Iterator<Item = Ino> + '_ {
        self.writes.given_up().into_iter().filter(|ino| {
            !self.writes.is_removed_here(*ino)
                && !matches!(self.meta.scratch_getattr(*ino), Ok(Some(_)))
        })
    }

    /// Kept writes of the file that another node has saved give way to that.
    fn give_way_to(&self, saved: &Saved) {
        let ino = saved.ino;
        let _op = self.inode_ops.lock(ino);
        if !self.writes.is_given_up(ino) {
            return;
        }
        let Some(ws) = self.writes.detach(ino) else {
            return;
        };
        // What the sequencer has to answer first (a commit in doubt), or the locks (a
        // grant it was written under), is the next try's.
        let decided_here = ws.open.is_none() && ws.under.is_none();
        let newer = decided_here && self.is_newer(saved, &ws);
        if newer && self.refuse_session(ino, &ws, NEWER_VERSION).is_ok() {
            crate::locks::take_lapsed();
            self.end_refused(ino, ws, Code::Io);
        } else {
            self.writes.reattach(ino, ws);
        }
    }

    /// Whether the file has another content than the one `ws` was written on, or the
    /// same one saved again after it was written.
    fn is_newer(&self, saved: &Saved, ws: &WriteState) -> bool {
        let Some(base) = ws.base.as_ref().map(Manifest::encode) else {
            return false;
        };
        match self.meta.manifest(saved.ino) {
            Ok(Some(now)) if now != base => true,
            // (Every change here is stamped later than all that was applied before.)
            Ok(Some(_)) => {
                saved.manifest.as_ref() == Some(&base)
                    && !ws.base_is_own
                    && saved.time_ns > ws.ctime_ns
            }
            Ok(None) | Err(_) => false,
        }
    }

    /// `ino` has no name any more and no descriptor here. Kept writes that it has, if it
    /// was another node that deleted or replaced it, go into a conflict copy. `Err`:
    /// there is none yet, and they are still here.
    pub(super) fn keep_removed(&self, ino: Ino) -> Result<(), Code> {
        let _op = self.inode_ops.lock(ino);
        if !self.writes.is_given_up(ino) || self.writes.is_removed_here(ino) {
            return Ok(());
        }
        let kept = self.keep_aside(ino, REMOVED);
        if let Err(error) = kept {
            if self.writes.first_told(ino) {
                let path = self.place_of(ino).map(|place| place.path);
                tracing::error!(
                    ino,
                    path = path.unwrap_or_else(|| format!("ino-{ino}")),
                    %error,
                    "writes to a file that another node has deleted could not be kept as a \
                     conflict copy yet; this node keeps them and tries again at a suspend and \
                     the unmount"
                );
            }
        }
        kept
    }

    /// The file is to be cut to `size`. Writes that are given up are settled first: they
    /// may have to give way, and the cut would go with them, while what the program
    /// writes after it would be laid over the newer version. One try to publish them, or
    /// they are kept aside as they are. `Err`: neither, and nothing may be cut.
    pub(super) fn settle_before_cut(&self, ino: Ino, size: u64) -> Result<Settled, Code> {
        KEPT_ASIDE.take();
        let Err(error) = self.flush_inode(ino, false) else {
            return Ok(Settled::default());
        };
        let gave_way = KEPT_ASIDE.take();
        if gave_way.is_some() {
            return Ok(Settled::GaveWay(gave_way));
        }
        // (By its path alone the file is not cut then, as with any unpublished writes.)
        if !self.writers.lock().unwrap().contains_key(&ino) {
            return Err(error);
        }
        match self.keep_aside(ino, CUT_SINCE) {
            Ok(()) => Ok(Settled::GaveWay(KEPT_ASIDE.take())),
            Err(_) if size > 0 => Err(error),
            // Emptying the file is how a program gets rid of writes that nothing can read.
            Err(_) => Ok(Settled::Left),
        }
    }

    /// The versions of `ino` that can be seen here before the one is for which a commit
    /// over `base` was refused: the one shown now, and `base`, which is a commit of this
    /// node that may not have arrived either if `base_is_own`. The refusal came with
    /// `newer`. Without it, either this node ran the commit, and the newer version is
    /// here, or it is the repeated answer of another one. (Over a commit of this node's
    /// own that can't be told: then the version shown counts as older although it may be
    /// the newest, and appends fail until the last close or the next version.)
    pub(super) fn older_than(
        &self,
        ino: Ino,
        newer: Option<Vec<u8>>,
        base: &Manifest,
        base_is_own: bool,
    ) -> Vec<Vec<u8>> {
        let shown = self.load_manifest(ino).ok().map(|m| m.encode());
        let base = Some(base.encode());
        let is_here = match newer {
            Some(_) => newer == shown,
            None => shown != base && !base_is_own,
        };
        if is_here {
            return Vec::new();
        }
        shown.into_iter().chain(base).collect()
    }

    /// A program appends to `ino` (`O_APPEND`), and the kernel has chosen `off` by the
    /// length that it remembers. When writes give way it is notified, but nobody can wait
    /// for that, and until then it has the old length, also in a new open. The append
    /// would go over the newer version, or leave a hole behind it, so it fails. So it does
    /// while the newer version has not arrived here: its end is not known then. The caller
    /// holds the operation lock.
    pub(super) fn check_append(&self, ino: Ino, off: u64) -> Result<(), Code> {
        let Some(older) = self.writes.gave_way(ino) else {
            return Ok(());
        };
        let arrived = (self.load_manifest(ino)).is_ok_and(|now| !older.contains(&now.encode()));
        let size = self.current_attr(ino)?.map_or(off, |attr| attr.size);
        if arrived && size == off {
            return Ok(());
        }
        tracing::warn!(
            ino,
            path = self.path_below_view_root(ino),
            off,
            size,
            "refused an append (EIO): this file's older writes did not go into it, and \
             the append was not at the end of the file; open the file again, then append"
        );
        Err(Code::Io)
    }

    /// `ino`'s session goes into a conflict copy. `Err`: there is none, and the session
    /// is still here.
    fn keep_aside(&self, ino: Ino, reason: &'static str) -> Result<(), Code> {
        let _op = self.inode_ops.lock(ino);
        let Some(ws) = self.writes.detach(ino) else {
            return Ok(());
        };
        if let Err(error) = self.refuse_session(ino, &ws, reason) {
            self.writes.reattach(ino, ws);
            return Err(error);
        }
        crate::locks::take_lapsed();
        self.end_refused(ino, ws, Code::Io);
        match self.writes.has_session(ino) {
            true => Err(Code::Io),
            false => Ok(()),
        }
    }

    /// Whether what `ws` has written, or punched, is at a place where `then`, the
    /// content it was laid over, and `now`, the one that the file has got since, differ.
    /// Reads only chunks that `ws` has changed and that are not the same any more, one
    /// pair after the other. `Err`: one of them can't be read, and nothing is decided.
    /// (The session's own truncate: [`View::cut_over`].)
    pub(super) fn both_changed(
        &self,
        ws: &WriteState,
        then: &Manifest,
        now: &Manifest,
    ) -> Result<bool, Code> {
        let past_the_end = ws.written.overlapping(now.file_len, u64::MAX).next();
        if now.file_len < then.file_len && past_the_end.is_some() {
            return Ok(true);
        }
        let cs = u64::from(self.chunk_size);
        let (before, after) = (self.chunk_list(then)?, self.chunk_list(now)?);
        // (Where neither has a chunk, both have zeros.)
        let indices: std::collections::BTreeSet<u64> =
            before.keys().chain(after.keys()).copied().collect();
        for idx in indices {
            let start = idx * cs;
            let ours: Vec<(u64, u64)> = match ws.zeroed.contains(idx) {
                true => vec![(start, start + cs)],
                false => ws.written.overlapping(start, start + cs).collect(),
            };
            // (With how much of it is the file's.)
            let of = |list: &SparseChunks, len: u64| {
                let chunk = list.get(&idx).filter(|_| start < len);
                chunk.map(|hash| (*hash, len.min(start + cs) - start))
            };
            let (then, now) = (of(&before, then.file_len), of(&after, now.file_len));
            if ours.is_empty() || then == now {
                continue;
            }
            let content = |chunk: Option<(ChunkHash, u64)>| -> Result<Vec<u8>, Code> {
                let mut data = Vec::new();
                if let Some((hash, len)) = chunk {
                    data.extend_from_slice(&self.fetch_chunk(&hash)?);
                    data.truncate(len as usize);
                }
                data.resize(cs as usize, 0);
                Ok(data)
            };
            let (then, now) = (content(then)?, content(now)?);
            let same = |(from, to): (u64, u64)| {
                let part = (from - start) as usize..(to - start) as usize;
                then[part.clone()] == now[part]
            };
            if !ours.into_iter().all(same) {
                return Ok(true);
            }
        }
        Ok(false)
    }
}
