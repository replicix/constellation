//! A manifest commit whose outcome this node does not know.
//!
//! It may have landed, and another node may have written over it since: were
//! the session committed again under a new rid, the base check would refuse it
//! and the rebase would lay its old bytes over the newer ones. So the session
//! keeps the commit with its rid ([`OpenCommit`]), and asks for that rid's
//! outcome before it commits anything else ([`View::settle_open_commit`]).

use super::write_gate::MutateFail;
use super::*;
use constellation_meta::{MutateOp, Rid};

/// A manifest commit as it was handed to the sequencer.
pub(super) struct Commit {
    pub(super) base: Manifest,
    pub(super) manifest: Vec<u8>,
    pub(super) file_len: u64,
    /// The chunks it made pending uploads.
    pub(super) dirty: Vec<ChunkHash>,
}

/// An own rid until its outcome is known here. Then it is reported
/// (`SyncHandle::acked`), and the sequencer may forget the op.
pub(super) struct OwnRid {
    pub(super) rid: Rid,
    acked: Arc<Mutex<Vec<u64>>>,
}

impl Drop for OwnRid {
    fn drop(&mut self) {
        self.acked.lock().unwrap().push(self.rid.seq);
    }
}

/// The seq of a mount's first client op. Not 0: a requester's floor of 0 says
/// that no rid is done, and seq 0 would count as done from the start.
pub(crate) const FIRST_RID_SEQ: u64 = 1;

impl SyncHandle {
    pub(super) fn new_rid(&self) -> Rid {
        let seq = self
            .next_rid_seq
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        debug_assert!(seq >= FIRST_RID_SEQ, "a client op without a seq");
        Rid {
            node: self.node_id,
            incarnation: self.incarnation,
            seq,
        }
    }

    pub(super) fn own_rid(&self, rid: Rid) -> OwnRid {
        OwnRid {
            rid,
            acked: self.acked.clone(),
        }
    }
}

/// A commit of a write session that is in doubt, and what the session did
/// since: that is all it still has to publish if the commit landed.
pub(super) struct OpenCommit {
    rid: OwnRid,
    pub(super) commit: Commit,
    mtime_ns: Option<i64>,
    ctime_ns: Option<i64>,
    /// The session's `own_end` and `own_cut` up to the commit. The session's
    /// own fields start anew with it.
    own_end: u64,
    own_cut: Option<OwnCut>,
    /// What was written since ([`WriteState::written`]).
    pub(super) written: Written,
    /// The chunks punched or zeroed whole since.
    pub(super) zeroed: crate::staging::DirtyRuns,
}

/// What the session's commit in doubt is known to be, once it is asked for.
enum Answer {
    Landed,
    /// It never ran and never will.
    NeverRan,
    /// Not known yet: it is asked for again.
    Unknown,
    /// The session may not be published, for this reason: it could replace
    /// newer writes, and is kept as a conflict copy.
    Copy(&'static str),
}

/// What became of a commit in doubt.
pub(super) enum Settled {
    /// It landed. `more`: the session was changed since.
    Landed { more: bool },
    /// It never ran and never will.
    NeverRan,
}

/// A base that no chunk has: a sealed copy with it is always made again
/// ([`WriteState::sealed_over_another_base`]).
const NO_BASE: StagedBase = StagedBase {
    hash: ChunkHash([0; 32]),
    len: 0,
    until: 0,
};

impl WriteState {
    /// `commit` was handed to the sequencer under `rid` and is in doubt.
    pub(super) fn in_doubt(&mut self, rid: OwnRid, commit: Commit) {
        self.open = Some(Box::new(OpenCommit {
            rid,
            commit,
            mtime_ns: self.mtime_ns,
            ctime_ns: self.commit_ctime(),
            own_end: std::mem::take(&mut self.own_end),
            own_cut: self.own_cut.take(),
            written: Written::default(),
            zeroed: crate::staging::DirtyRuns::default(),
        }));
    }

    /// Whether the session was changed after the commit that is in doubt.
    pub(super) fn changed_since_open(&self) -> bool {
        let now = (self.mtime_ns, self.commit_ctime());
        (self.open.as_ref()).is_some_and(|open| (open.mtime_ns, open.ctime_ns) != now)
    }

    /// `open` never ran: all of the session is still to be published.
    fn never_ran(&mut self, open: OpenCommit) {
        let cut_since = self.own_cut.as_ref().map_or(u64::MAX, |cut| cut.to);
        self.own_end = self.own_end.max(open.own_end.min(cut_since));
        self.own_cut = match (open.own_cut, self.own_cut.take()) {
            (Some(before), Some(since)) => Some(before.and(since)),
            (a, b) => a.or(b),
        };
    }

    /// The file's length after `open` landed: its own, which another node's
    /// change may have made longer or shorter than the session's, with what the
    /// session itself did since.
    fn len_over(&self, open: &OpenCommit) -> u64 {
        match self.own_cut {
            Some(_) => self.file_len,
            None => open.commit.file_len.max(self.own_end),
        }
    }

    /// `open` landed: the session is what was done since, over `base`, the
    /// manifest it published.
    fn landed(&mut self, open: OpenCommit, base: Manifest, chunk_size: u64) {
        self.file_len = self.len_over(&open);
        // A cut made since is one of what landed, also if this node's replica
        // did not have that yet.
        if let Some(cut) = &mut self.own_cut {
            if cut.of == open.commit.base || Some(&cut.of) == self.base.as_ref() {
                cut.of = base.clone();
            }
        }
        self.base = Some(base);
        self.base_is_own = true;
        self.floor = self.own_cut.as_ref().map(|cut| cut.to);
        let wrote_into = |written: &Written, idx: u64| {
            let start = idx * chunk_size;
            written
                .overlapping(start, start + chunk_size)
                .next()
                .is_some()
        };

        // Holes: the chunks discarded since, and those written since that
        // were all zeros at their seal.
        let holes = std::mem::replace(&mut self.holes, open.zeroed.clone());
        self.zeroed = open.zeroed.clone();
        self.sealed_zeros.clear();
        for (start, end) in open.written.overlapping(0, u64::MAX) {
            for idx in start / chunk_size..end.div_ceil(chunk_size) {
                if !holes.contains(idx) {
                    self.holes.clear(idx);
                    continue;
                }
                let start = idx * chunk_size;
                if !open.zeroed.contains(idx) && !open.written.covers(start, start + chunk_size) {
                    self.sealed_zeros.insert(idx);
                }
                self.holes.mark(idx);
                self.zeroed.mark(idx);
            }
        }

        // The other chunks are the published ones.
        let done: Vec<u64> = self
            .staging
            .dirty_indices()
            .filter(|idx| !wrote_into(&open.written, *idx))
            .collect();
        for idx in done {
            self.staging.release_chunk(idx);
        }
        self.sealed.retain(|idx, _| wrote_into(&open.written, *idx));
        let sealed = &self.sealed;
        self.sealed_names.retain(|idx, _| sealed.contains_key(idx));
        self.enrolled.retain(|idx| sealed.contains_key(idx));

        // Where nothing was written since, staging and the sealed copies hold
        // the bytes from before the commit, not those of any one base.
        self.staged_base.clear();
        self.sealed_base = (self.sealed.keys().chain(&self.sealed_zeros))
            .map(|idx| (*idx, NO_BASE))
            .collect();
        self.written = open.written;
    }
}

impl View {
    /// Find out what became of the session's commit in doubt, if it has one,
    /// and leave in `ws` what is still to be published. `Err`: that is not
    /// known, or not to be published at all; `ws` is unchanged.
    pub(super) fn settle_open_commit(
        &self,
        ino: Ino,
        ws: &mut WriteState,
    ) -> Result<Option<Settled>, Code> {
        let (Some(open), Some(h)) = (&ws.open, &self.sync) else {
            return Ok(None);
        };
        let base = Manifest::decode(&open.commit.manifest).map_err(|_| Code::Io)?;
        let landed = match self.ask_for(h, ino, open, &base) {
            Answer::Landed => true,
            Answer::NeverRan => false,
            Answer::Unknown => return Err(Code::Io),
            Answer::Copy(reason) => {
                self.refuse_session(ino, ws, reason)?;
                return Err(Code::Io);
            }
        };
        if landed {
            let len = ws.len_over(open);
            ws.staging
                .set_len_sparse(len)
                .map_err(|e| staging_code(&e))?;
        }
        let Some(open) = ws.open.take() else {
            return Ok(None);
        };
        if !landed {
            ws.never_ran(*open);
            return Ok(Some(Settled::NeverRan));
        }
        let more = (open.mtime_ns, open.ctime_ns) != (ws.mtime_ns, ws.commit_ctime());
        ws.landed(*open, base, u64::from(self.chunk_size));
        self.writes.landed(ino);
        Ok(Some(Settled::Landed { more }))
    }

    /// The session as it is now, for `publish_inode` to keep as a conflict copy.
    pub(super) fn refuse_session(
        &self,
        ino: Ino,
        ws: &WriteState,
        why: &'static str,
    ) -> Result<(), Code> {
        let base = match &ws.base {
            Some(base) => base.clone(),
            None => self.load_manifest(ino)?,
        };
        let (manifest, dirty) =
            self.compose_manifest(ws, &base, ws.file_len)
                .inspect_err(|_| {
                    // Without its copy the session is not given up.
                    crate::locks::take_lapsed();
                })?;
        self.refuse_commit(
            ino,
            &Commit {
                base,
                manifest,
                file_len: ws.file_len,
                dirty,
            },
            why,
        );
        crate::locks::note_lapsed();
        Ok(())
    }

    /// Hand `open`, which published `manifest`, to the core again, in doubt: by
    /// its rid it is told its outcome, or runs now if it never did.
    fn ask_for(&self, h: &SyncHandle, ino: Ino, open: &OpenCommit, manifest: &Manifest) -> Answer {
        let not_now = || {
            crate::fsync_wait::note(crate::fsync_wait::Failure::Transient(
                "a metadata commit in doubt cannot be asked for now".into(),
            ));
            Answer::Unknown
        };
        if self.takes_ops(h).is_err() {
            return not_now();
        }
        let Some(_entered) = h.lease.leave_gate.enter(h.acquire_deadline) else {
            return not_now();
        };
        // It may run elsewhere, and only now: S3 must have what it names.
        if self.enrol_unproven_chunks(ino, manifest).is_err()
            || (!self.epoch_is_active() && self.drain_inode(ino).is_err())
        {
            return not_now();
        }
        let tag = match crate::locks::current_tag_for(|| vec![ino]) {
            Ok(tag) => tag,
            Err(Code::Intr) => return Answer::Unknown,
            // The grant the session was written under ended.
            Err(_) => return Answer::Copy(super::flush::GRANT_ENDED),
        };
        let commit = &open.commit;
        let op = MutateOp::SetManifest {
            ino,
            base_manifest: Some(commit.base.encode()),
            manifest: commit.manifest.clone(),
            size: commit.file_len,
            mtime_ns: open.mtime_ns,
            ctime_ns: open.ctime_ns,
        };
        match self.submit_to_core(h, &op, open.rid.rid, &tag, true) {
            Ok(()) => Answer::Landed,
            Err(MutateFail::InDoubt { .. }) => Answer::Unknown,
            // It was decided, and nobody remembers how; no copy of it runs.
            Err(MutateFail::Errno(constellation_meta::OUTCOME_TRIMMED_CODE)) => {
                Answer::Copy("nobody remembers whether an earlier commit of it landed")
            }
            // Asked for by its rid, a refusal is its outcome.
            Err(MutateFail::Errno(_) | MutateFail::Conflict { .. } | MutateFail::LockLapsed) => {
                Answer::NeverRan
            }
        }
    }
}
