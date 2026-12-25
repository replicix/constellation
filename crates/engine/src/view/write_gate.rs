//! The write gate (DESIGN.md §5) and the read waits: the lease, the
//! mutation paths (fast path, delegate, the core), durability
//! acknowledgements, `cto=strict`'s read index, and `fsync`'s barrier.

use super::*;

/// Plan 43 C1-2: the journal row a fast-path acknowledgement waits for:
/// its first seq (the key `Meta::reclass_journal_tx` finds it by) and its
/// last (what the durable watermark must cover).
#[derive(Clone, Copy, Debug)]
pub(crate) struct AckTarget {
    pub(super) first: u64,
    pub(super) last: u64,
    /// The configuration version the row was journaled in (`None`: no row
    /// of its own, or a `Final` one).
    pub(super) version: Option<u64>,
    /// The holder epoch the row was journaled in.
    pub(super) epoch: u64,
    /// The row is an `Archive` one (committed by the log alone).
    pub(super) archive: bool,
}

/// What the fast path's acknowledgement of the op that just executed on
/// this thread does ([`AckPath::fast_ack_target`]).
#[derive(Clone, Copy, Debug)]
pub(crate) enum FastAck {
    /// Answered at once.
    Now,
    /// Answered once the row is durable.
    Wait(AckTarget),
    /// ADR-52: a singleton row whose lease a fresh reading finds unusable
    /// (the commit stalled past it), or an op of a tenure that is over: not
    /// answered; resubmitted in doubt through the core, which dedups the rid.
    InDoubt,
}

/// What an acknowledgement goes by: the rows and their durable watermark, the
/// lease, and the task that ships. The mutation fast path and the control
/// calls that journal rows themselves ([`crate::control_ack`]) wait through
/// the same two functions here, so an answer means the same from either.
pub(crate) struct AckPath<'a> {
    pub(crate) meta: &'a Meta,
    pub(crate) tx: &'a tokio::sync::mpsc::UnboundedSender<SyncRequest>,
    pub(crate) lease: &'a crate::lease::LeaseView,
}

/// A cheap, non-cryptographic random value in `[0, 1)`, fresh per call.
/// `RandomState::new()` draws its keys from the OS RNG each time it is
/// constructed, so hashing nothing still yields a value that varies
/// call to call and thread to thread — exactly what jittering a retry
/// backoff needs, without pulling in a `rand` dependency for one call
/// site. Never used where actual unpredictability (security) matters.
pub(super) fn jitter_fraction() -> f64 {
    use std::hash::{BuildHasher, Hasher};
    let bits = std::collections::hash_map::RandomState::new()
        .build_hasher()
        .finish();
    (bits >> 11) as f64 / (1u64 << 53) as f64
}

/// Plan 30 §M9: how long a fast-path acknowledgement waits for
/// durability before the op is treated as in doubt (a backup that stops
/// answering is reconfigured out within `CONSTELLATION_BACKUP_ACK_TIMEOUT_MS`;
/// a lost lease ends the wait at once).
pub(super) const DURABLE_WAIT_BUDGET: std::time::Duration = std::time::Duration::from_secs(30);

/// Why a mutation did not commit. Separate from a bare errno so that an
/// optimistic-concurrency rejection can carry the state to rebase onto.
pub(crate) enum MutateFail {
    Errno(Code),
    /// The base this update was composed on is no longer current.
    /// `manifest` is the holder's image when it came back over the wire;
    /// `None` means rebase from the local replica, which is
    /// authoritative whenever this node executed the mutation itself.
    Conflict {
        manifest: Option<Vec<u8>>,
    },
    /// Plan 30 §M14 phase 2: a cluster-lock grant the op was issued under
    /// was no longer live where it executed (the fencing token). Nothing
    /// ran; `EIO` to the caller, and what it publishes is discarded.
    LockLapsed,
    /// Nobody could say whether the op ran: `EIO` to the caller. It may have,
    /// or may still: only `rid` may be asked for again, never the op issued
    /// under another.
    InDoubt {
        rid: constellation_meta::Rid,
    },
}

/// How many times one mutation refused for its token's window is sent
/// again while its grant is still honoured (`View::mutate_op_rebasable`).
const LAPSED_REISSUES: u32 = 3;

pub(super) fn mutate_fail(e: MetaError) -> MutateFail {
    match e {
        MetaError::Conflict => MutateFail::Conflict { manifest: None },
        MetaError::LockLapsed => MutateFail::LockLapsed,
        other => MutateFail::Errno(other.code()),
    }
}

impl View {
    /// Execute a namespace mutation locally when we hold the partition,
    /// otherwise ask the holder to validate and journal it. Busy or stale
    /// holder information falls back to the ordinary lease acquisition path.
    ///
    /// `file`: what `op` changes, or the directory it changes something in.
    pub(crate) fn change(
        &self,
        file: FileRef,
        op: constellation_meta::MutateOp,
    ) -> Result<(), Code> {
        self.still_named(file)?;
        self.mutate_op_rebasable(file.ino, op)
            .map_err(|failure| self.not_asked_again(failure))
    }

    #[cfg(test)]
    pub(crate) fn mutate_op(&self, ino: Ino, op: constellation_meta::MutateOp) -> Result<(), Code> {
        self.change(FileRef::exact(ino), op)
    }

    /// What a caller answers for `failure` that asks for the op no more.
    pub(super) fn not_asked_again(&self, failure: MutateFail) -> Code {
        match failure {
            MutateFail::Errno(e) => e,
            // Callers that cannot rebase surface the conflict as a
            // retryable error rather than losing the update.
            MutateFail::Conflict { .. } => Code::Again,
            MutateFail::LockLapsed => Code::Io,
            MutateFail::InDoubt { rid } => {
                if let Some(h) = &self.sync {
                    drop(h.own_rid(rid));
                }
                Code::Io
            }
        }
    }

    /// As [`Self::mutate_op`], but reporting an optimistic-concurrency
    /// rejection as [`MutateFail::Conflict`] so a caller holding the
    /// material to recompose its update can rebase and retry.
    ///
    /// Plan 30 §M2 GC: every completion path — success, an explicit
    /// refusal, or giving up entirely — marks this op's rid "acked"
    /// exactly once before returning (never left for only the forward
    /// path to do, which is what previously stalled `acked_through`
    /// forever behind the first op that executed locally, took a
    /// designation/read-only/departed refusal, or fell back to the
    /// lease path). A rid that this call never actually sends anywhere
    /// (an early refusal, or forwarding disabled) still gets marked: the
    /// holder never learned of it, so marking it is a no-op for GC
    /// purposes, but *skipping* it would leave a permanent hole in the
    /// contiguous `acked_through` floor for every later op's seq to
    /// stall behind. The one exception is the earliest checks
    /// (`is_synthetic`, no `self.sync`), which run *before* a rid is
    /// even allocated — there is nothing to mark yet.
    /// Plan 30 §M6: every local read path's session wait (read-your-
    /// writes and monotonic reads per node; see `constellation_meta::
    /// session`). A single-node mount (no sync handle) observes nothing
    /// and skips it. Bounded by `CONSTELLATION_SESSION_WAIT_MS`; a timeout
    /// answers from the replica anyway (degraded, not an error).
    ///
    /// ADR-57: a read of a key a pending acknowledged row touches (a row this
    /// node rolled back while the log lacks it) waits for the row's return
    /// whatever the budget, and fails with `EIO` after the read hold span:
    /// it is never answered without the row.
    #[must_use = "a refused read must fail with EIO"]
    pub(crate) fn session_wait(&self, keys: &[ReadKey]) -> Result<(), Code> {
        if self.sync.is_none() {
            return Ok(());
        }
        constellation_vfs::watch::stage("session wait");
        let waited = self.wait_for_op(keys);
        constellation_vfs::watch::stage("running");
        served(waited)
    }

    /// The session wait of a metadata read that is not itself a strict read
    /// (`getattr`, `readlink`, the attributes a lookup returns, the later
    /// chunks of a listing): [`Self::session_wait`] on a bounded mount; on a
    /// `--cto strict` mount the strict wait, which ends `EIO` when it times
    /// out (Q-STRICT-READ-EIO). (A replay's and a lock grant's waits are not
    /// reads and keep the session wait.)
    #[must_use = "a refused read must fail with EIO"]
    pub(crate) fn read_wait(&self, keys: &[ReadKey]) -> Result<(), Code> {
        // No sync handle (a single-node mount) or a bounded mount: the
        // session wait, which is itself a no-op without a sync handle.
        let strict = self.sync.as_ref().is_some_and(|h| h.cto_strict);
        if !strict {
            return self.session_wait(keys);
        }
        constellation_vfs::watch::stage("session wait (strict)");
        let waited = self.strict_wait_for_op(keys);
        constellation_vfs::watch::stage("running");
        self.strict_done(waited)
    }

    /// Plan 30 §M8: the read wait of a `cto=strict` open (`dir: false`)
    /// or lookup (`dir: true`, `name`) of `ino`, reading `keys`. Bounded
    /// mode, and a mount without a sync handle, is M6's session wait.
    ///
    /// Strict: the sequencer reads its own replica (authoritative); a
    /// node holding a read delegation on `ino` reads locally once its
    /// replica has reached the grant's position (renewing it in the
    /// background past half its lifetime); anyone else asks the sequencer
    /// (`SyncRequest::ReadIndex`) and waits for the position it answers.
    /// Every path ends in the session wait, bounded as M6's is, and a wait
    /// that times out ends the read `EIO` (Q-STRICT-READ-EIO), as does a
    /// sequencer that does not answer: a strict read is never answered from
    /// a replica without the proof of its position.
    ///
    /// `false`: the read was served under `ino`'s own read delegation,
    /// which covers `ino` (and, for a directory, its entries) but not the
    /// attributes of a child `name` leads to: a write that changes only
    /// the child (a truncate, a close's manifest) recalls the child's
    /// grants, not the parent's. A lookup then reads the child strictly
    /// too (`View::lookup`). `true` otherwise: the sequencer's own replica,
    /// or a ReadIndex position, which counts the child's unshipped writes
    /// (`unshipped_touches_read`'s `child`), or a mode without the promise.
    pub(crate) fn strict_read(
        &self,
        ino: Ino,
        dir: bool,
        name: Option<&str>,
        keys: &[ReadKey],
    ) -> Result<bool, Code> {
        self.strict_read_hinted(ino, dir, name, keys, None)
    }

    /// [`Self::strict_read`] with `scan`: the directory and name this read
    /// of a child (`ino`, no name) was looked up by, as a hint to the
    /// sequencer that a scan is under way.
    fn strict_read_hinted(
        &self,
        ino: Ino,
        dir: bool,
        name: Option<&str>,
        keys: &[ReadKey],
        scan: Option<(Ino, &str)>,
    ) -> Result<bool, Code> {
        let Some(h) = &self.sync else {
            return Ok(true);
        };
        constellation_vfs::watch::stage("session wait");
        if !h.cto_strict {
            let waited = self.wait_for_op(keys);
            constellation_vfs::watch::stage("running");
            served(waited)?;
            return Ok(true);
        }
        let deleg = self.meta.read_delegations();
        deleg.count(|s| s.strict_reads += 1);
        // The holder's replica is the index of what the root owns only:
        // under a live delegation it trails the delegate's stream, and the
        // delegate acknowledges before the root applies it (the core's
        // ReadIndex routes such a read to the delegate,
        // `Core::deleg_read_owner`).
        if h.lease.reads_locally() && !self.meta.read_delegated(ino, name) {
            deleg.count(|s| s.holder_local += 1);
            self.strict_done(self.strict_wait_for_op(keys))?;
            return Ok(true);
        }
        // On the honour clock, the delegation's (plan 43 C7-H1).
        let honour = constellation_platform::clock::protocol().honour();
        if let Some((held, renew)) = deleg.valid(ino, honour) {
            deleg.count(|s| s.delegation_local += 1);
            if renew {
                // In use and past half its life: renew in the background
                // (the answer installs the new grant; nobody waits).
                deleg.count(|s| s.renewals += 1);
                let (reply, _) = tokio::sync::oneshot::channel();
                let _ = h.tx.send(SyncRequest::ReadIndex {
                    ino,
                    dir,
                    name: name.map(str::to_string),
                    ahead: constellation_authority::ReadAhead::None,
                    reply,
                });
            }
            let waited = self.strict_wait_for_op_at(keys, &held.position);
            tracing::debug!(
                target: "constellation::cto",
                ino,
                dir,
                name,
                position = ?held.position,
                ?waited,
                "strict read under a delegation"
            );
            self.strict_done(waited)?;
            return Ok(false);
        }
        // The ReadIndex is the plain one for `ino`. A directory read (the
        // listing's first chunk) is the start of a scan: the answer also
        // delegates the directory's first children. The read of a child a
        // lookup under the directory's delegation missed (`scan`) tells
        // the sequencer which directory and name, so that it can delegate
        // the next children too when it answers for itself.
        let ahead = match scan {
            Some((dir, name)) => constellation_authority::ReadAhead::Siblings {
                dir,
                name: name.to_string(),
            },
            None if dir && name.is_none() => constellation_authority::ReadAhead::Listing,
            None => constellation_authority::ReadAhead::None,
        };
        self.read_index_round(h, ino, dir, name, ahead, keys)?;
        Ok(true)
    }

    /// The strict read of the child a lookup under `parent`'s delegation
    /// led to (`strict_read(parent, ..)` answered `false`): the plain
    /// strict read of the child, under its own delegation or with a
    /// ReadIndex of it, which for a file also carries the directory and
    /// name as a hint: a sequencer answering for itself then delegates the
    /// directory's next children too, so a scan pays a round trip once
    /// per `CONSTELLATION_READ_AHEAD_GRANTS` entries, not once per entry.
    pub(crate) fn strict_child_read(
        &self,
        parent: Ino,
        name: &str,
        child: Ino,
        dir: bool,
    ) -> Result<(), Code> {
        let scan = (!dir).then_some((parent, name));
        self.strict_read_hinted(child, dir, None, &[ReadKey::Ino(child)], scan)
            .map(|_| ())
    }

    /// One ReadIndex round trip for a strict read and the wait for the
    /// position it answers (every answer ends in the session wait, bounded
    /// as M6's is, and ends `EIO` if it times out; no answer ends `EIO`).
    fn read_index_round(
        &self,
        h: &SyncHandle,
        ino: Ino,
        dir: bool,
        name: Option<&str>,
        ahead: constellation_authority::ReadAhead,
        keys: &[ReadKey],
    ) -> Result<(), Code> {
        let deleg = self.meta.read_delegations();
        let started = std::time::Instant::now();
        constellation_vfs::watch::stage("strict read index (core reply)");
        let (reply, answer) = tokio::sync::oneshot::channel();
        let sent =
            h.tx.send(SyncRequest::ReadIndex {
                ino,
                dir,
                name: name.map(str::to_string),
                ahead,
                reply,
            })
            .is_ok();
        let answer = if sent {
            answer.blocking_recv().ok()
        } else {
            None
        };
        constellation_vfs::watch::stage("session wait (strict)");
        let waited = match answer {
            Some(constellation_authority::ReadAnswer::Holder) => {
                deleg.count(|s| s.holder_local += 1);
                self.strict_wait_for_op(keys)
            }
            Some(constellation_authority::ReadAnswer::Position {
                position,
                delegated,
                eio_on_timeout,
            }) => {
                let waited = self.strict_wait_for_op_at(keys, &position);
                if position_wait_refused(&waited, eio_on_timeout) {
                    deleg.count(|s| s.unserved += 1);
                    return Err(Code::Io);
                }
                tracing::debug!(
                    target: "constellation::cto",
                    ino,
                    dir,
                    name,
                    ?position,
                    delegated,
                    ?waited,
                    applied = ?self.meta.session().applied(),
                    "strict read after a ReadIndex"
                );
                deleg.note_read_index(started.elapsed().as_millis() as u64);
                waited
            }
            Some(constellation_authority::ReadAnswer::Tailed) => {
                tracing::debug!(target: "constellation::cto", ino, dir, name, "strict read: tailed S3");
                deleg.count(|s| s.s3_tail += 1);
                self.strict_wait_for_op(keys)
            }
            Some(constellation_authority::ReadAnswer::Unserved) => {
                deleg.count(|s| s.unserved += 1);
                return Err(Code::Io);
            }
            // No answer (the core is gone): the read waits as a strict read
            // does, and ends `EIO` if the wait times out.
            // No answer: the request could not be sent, or the core dropped
            // the reply (it is gone, or restarted). (The engine has no timer
            // of its own: the ReadIndex budget is the core's, answered
            // `Unserved`.) Nothing proves the replica fresh, whatever its
            // local wait says: the read ends `EIO`.
            None => {
                deleg.count(|s| s.unserved += 1);
                return Err(Code::Io);
            }
        };
        self.strict_done(waited)
    }

    /// [`strict_served`], counting a refused wait in `cto.unserved`.
    fn strict_done(&self, waited: constellation_meta::SessionWait) -> Result<(), Code> {
        let refused = matches!(waited, constellation_meta::SessionWait::TimedOut(_));
        let done = strict_served(waited);
        if refused {
            self.meta.read_delegations().count(|s| s.unserved += 1);
        }
        done
    }

    /// Plan 30 §M8: a write this node's FUSE fast path executed as the
    /// sequencer returns only once no other node honours a read
    /// delegation on what it touched. One lock and an empty map when
    /// nobody holds one (every single-node and bounded-only cluster).
    pub(super) fn recall_after_local_write(
        &self,
        h: &SyncHandle,
        records: &[constellation_meta::LogRecord],
        now: constellation_authority::WaitMs,
    ) {
        // (Called right after the op executed on this thread: the inodes
        // it changed that its records do not name are recalled too.)
        self.recall_after_local_inos(h, constellation_meta::recall_inos_executed(records), now);
    }

    /// [`Self::recall_after_local_write`] for writes that do not go
    /// through `execute_mutate` (the holder's own manifest commit).
    pub(super) fn recall_after_local_inos(
        &self,
        h: &SyncHandle,
        inos: Vec<Ino>,
        now: constellation_authority::WaitMs,
    ) {
        if self
            .meta
            .read_delegations()
            .touching(&inos, None, now)
            .is_empty()
        {
            return;
        }
        let started = std::time::Instant::now();
        constellation_vfs::watch::stage("read-delegation recall (core reply)");
        let (reply, done) = tokio::sync::oneshot::channel();
        if h.tx.send(SyncRequest::Recall { inos, reply }).is_ok() {
            let _ = done.blocking_recv();
        }
        constellation_vfs::watch::stage("running");
        let waited = started.elapsed().as_millis() as u64;
        self.meta.read_delegations().count(|s| {
            s.fuse_writes_recalled += 1;
            s.fuse_recall_wait_ms_total += waited;
        });
    }

    pub(crate) fn mutate_op_rebasable(
        &self,
        part_hint_ino: Ino,
        op: constellation_meta::MutateOp,
    ) -> Result<(), MutateFail> {
        if Self::is_synthetic(part_hint_ino) {
            return Err(MutateFail::Errno(Code::ReadOnly));
        }
        let Some(h) = &self.sync else {
            return constellation_meta::execute_mutate(&self.meta, &op, None)
                .map(|_| ())
                .map_err(mutate_fail);
        };
        // This op's exactly-once identity, allocated once, here, before
        // any forward or lease-acquisition attempt below, and kept
        // unchanged across every retry this call goes through (a
        // forward, a redirected forward, or the lease-path fallback). A
        // caller that needs a genuinely new op after a rebase (e.g.
        // `SetManifest`'s optimistic-concurrency retry) calls back into
        // this function again, which allocates a fresh one.
        let mut rid = h.new_rid();
        let started = std::time::Instant::now();
        let mut reissued = 0;
        let result = loop {
            let result = self.mutate_op_rebasable_with_rid(h, part_hint_ino, &op, rid);
            if !matches!(result, Err(MutateFail::InDoubt { .. })) {
                drop(h.own_rid(rid));
            }
            // Plan 30 §M14 phase 2: refused for a lapsed grant, but this
            // node still holds and honours every grant the token named,
            // under a window renewed since: the executor judged the old
            // window (its clock, or a wait that outlasted it), not an
            // ended grant. Nothing ran (the refusal is journaled as the
            // rid's outcome, so that rid never executes), so the op goes
            // again under a fresh rid and token; dropped, a continuously
            // renewed holder's write failed with `EIO`. ADR-89: not
            // renewed since, the grants are renewed first and the answer
            // waited for (`reissue_after_refusal`).
            let again =
                if matches!(result, Err(MutateFail::LockLapsed)) && reissued < LAPSED_REISSUES {
                    crate::locks::reissue_after_refusal()
                } else {
                    crate::locks::Reissue::No
                };
            if again == crate::locks::Reissue::Interrupted {
                break Err(MutateFail::Errno(Code::Intr));
            }
            if again == crate::locks::Reissue::Yes {
                reissued += 1;
                let old = rid;
                rid = h.new_rid();
                tracing::info!(
                    target: "constellation::locks",
                    ?old,
                    ?rid,
                    "re-issuing a mutation refused for its token's window: its grant is still held and renewed"
                );
                continue;
            }
            break result;
        };
        if matches!(result, Err(MutateFail::LockLapsed)) {
            // Plan 30 §M14 phase 2: refused for its owner's lapsed grant,
            // where it was to execute: counted with the owner fence's own.
            self.meta.locks().note_owner_fenced_op();
        }
        let took = started.elapsed();
        if took >= slow_fuse_op() {
            tracing::warn!(?rid, ?took, ?op, ok = result.is_ok(), "slow FUSE mutation");
        }
        result
    }

    /// Whether this node may change anything now, as a member of its cluster.
    pub(super) fn takes_ops(&self, h: &SyncHandle) -> Result<(), Code> {
        let is_set = |flag: &Option<Arc<std::sync::atomic::AtomicBool>>| {
            flag.as_ref()
                .is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Relaxed))
        };
        if h.read_only_member {
            return Err(Code::ReadOnly);
        }
        if is_set(&h.departed) {
            return Err(Code::Io);
        }
        if is_set(&h.epoch_frozen) {
            return Err(Code::ReadOnly);
        }
        Ok(())
    }

    pub(super) fn mutate_op_rebasable_with_rid(
        &self,
        h: &SyncHandle,
        _part_hint_ino: Ino,
        op: &constellation_meta::MutateOp,
        rid: constellation_meta::Rid,
    ) -> Result<(), MutateFail> {
        self.takes_ops(h).map_err(MutateFail::Errno)?;
        // While this node leaves, nothing new is answered: held here, not
        // run, until the leave has failed or the node is gone.
        let Some(_entered) = h.lease.leave_gate.enter(h.acquire_deadline) else {
            return Err(MutateFail::Errno(Code::Io));
        };
        // Plan 30 §M14 phase 2: the fencing token — the grants the calling
        // process holds (empty, after one relaxed load, when this node
        // holds no lock). Whoever executes the op checks it.
        // An owner fenced here (its lock under no honoured grant) is
        // refused as a lapsed grant is: `EIO`, and a close's content kept
        // aside (`flush_inode`).
        // ADR-91: with the file token of each inode the op mutates that the
        // caller holds a lock on, and those inodes counted for the op
        // (`TouchSet::mutated`, looked up only inside a scope).
        let mut unreadable = false;
        let tag = crate::locks::current_tag_for(|| {
            let read = self.meta.ownership_read(|rows| {
                constellation_meta::TouchSet::mutated(
                    op,
                    &|p, n| rows.child_ino(p, n),
                    &|i, limit| rows.names_of_ino(i, limit),
                )
            });
            unreadable = read.is_err();
            read.map_or_else(|_| Vec::new(), |keys| keys.inos.into_iter().collect())
        });
        if unreadable {
            // A tag without the token of an inode the op mutates would let it
            // run past that lock's end. Nothing ran.
            return Err(MutateFail::Errno(Code::Io));
        }
        let tag = tag.map_err(|code| match code {
            Code::Intr => MutateFail::Errno(Code::Intr),
            _ => MutateFail::LockLapsed,
        })?;
        // One reading of the protocol clock for everything this op decides
        // at its admission (the delegation's and the lease's honour window,
        // the handoff pause, the token check, the activity stamp, the read
        // delegations to recall): plan 43 C7-H1 §12. The re-check at the
        // store's writer lock reads afresh (F1: judged at the write).
        let now = crate::locks::now();
        // Plan 30 §M11: the delegate's own writes run here at local speed
        // (the sequencer's fast path, under a grant instead of the
        // lease); the core streams them from the journal. A write whose
        // `deps` this replica lacks, or whose grant is not honoured, goes
        // through the core, which parks it.
        if let Some(admission) = h.delegates.admit_for(&self.meta, op, now) {
            let gen = admission.gen;
            let session = self.meta.session();
            // The op's `deps` (`observed` plus every position this
            // node's clients were answered with); `None` (the streams
            // overflow, past what the applied log carries) goes through the
            // core, which holds the op until it fits (ADR-69). Likewise a
            // generation the core has not published a class for yet.
            //
            // Plan 43 C2d (§5.1), plan 46 M1.1 step 4: the row is stamped
            // when it is journaled, under the store's writer lock, with the
            // rule the core has published for the generation by then
            // (`Meta::delegate_execute_admitted`), provided the
            // configuration version it names is the store's: `Final` is
            // answered at once, a rule that waits (`Group`) once the group
            // holds the row. The check here only sends a
            // generation the core has not published yet through the core;
            // a version that changed before the journal is refused there.
            if let (Some(deps), Some(_)) = (
                session
                    .deps()
                    .filter(|d| session.reaches(d) && self.meta.stream_causes_shipped()),
                session.deleg_row_class(gen),
            ) {
                constellation_vfs::watch::stage("delegate execute (meta)");
                // F1/F9: the delegation is judged again once the op holds
                // the store's writer lock; one that ran out while the op
                // waited for it sends the op through the core instead.
                let delegates = h.delegates.clone();
                constellation_meta::clear_last_journaled();
                let result = self.meta.delegate_execute_admitted(
                    op,
                    Some(rid),
                    gen,
                    deps,
                    &tag,
                    now,
                    Box::new(move || delegates.honours(gen)),
                );
                let row = constellation_meta::take_last_journaled().map(|r| r.class);
                // Journaled (or refused): the admission ends here, before
                // the core can answer a recall with a `through` this op
                // would be past.
                drop(admission);
                if matches!(result, Err(MetaError::NotAdmitted)) {
                    // The delegation lapsed while the op waited for the
                    // writer lock, or the generation ended under this
                    // node's own takeover gate (`Meta::begin_local`): the
                    // core orders the op either way, and after the
                    // stranded rows its gate replays in the second case.
                    if self.meta.deleg_ended_at_gate(gen).unwrap_or(false) {
                        tracing::info!(
                            ?rid,
                            gen = %constellation_meta::delegation::GenLabel::of(gen),
                            ?op,
                            "delegate fast path refused at the write: its generation ended at the takeover gate; through the core"
                        );
                        h.delegates.note_fenced();
                    } else {
                        tracing::debug!(
                            ?rid,
                            gen = %constellation_meta::delegation::GenLabel::of(gen),
                            "delegate fast path refused at the write: its delegation lapsed; through the core"
                        );
                    }
                    return self.submit_to_core(h, op, rid, &tag, false);
                }
                // `Journaled`, not `Nudge`: the core streams the row on
                // any event (`deleg_after_event`); a nudge would start a
                // sync round per write, whose upload drain races the
                // flush's own (each chunk uploaded twice).
                h.wake_journaled();
                return match result {
                    Ok((records, idx)) => {
                        // This replica holds the stream through `idx`
                        // (what the core's path notes in its adapter):
                        // the next write of this node's clients carries
                        // it in its `deps`, so a marker written after
                        // this data into another subtree waits for it
                        // there (harness `marker-order` under load).
                        session.note_stream(gen, idx);
                        h.delegates.note_executed();
                        self.recall_after_local_write(h, &records, now.wait);
                        // Plan 43 C2d: the write is done; a row of a class
                        // that waits is answered once the delegation's
                        // group holds it (the core publishes how far the
                        // stream is committed, `wait_deleg_durable`). The
                        // generation lost or the budget out: in doubt, by
                        // rid through the core, which answers from the
                        // row's commit or re-executes it at the new owner.
                        //
                        // The rule is the row's own (its `RowCommit`).
                        // An op that journaled no row of its own (nothing
                        // changed) answers on the stream as it stands, by
                        // the rule published now; a generation withdrawn
                        // meanwhile is in doubt.
                        //
                        // ADR-132: the published rule is read after the
                        // commit also for a row that waits for nothing. The
                        // core may have begun to wait for a backup between
                        // the row's stamp and its commit, and may have listed
                        // one at a journal tip without the row. If the rule
                        // is still the old one here, the row was committed
                        // before any such change.
                        let published = session.deleg_row_class(gen);
                        let waits =
                            |c: Option<constellation_meta::RowCommit>| c.is_none_or(|c| c.gated());
                        if waits(published) || waits(row.or(published)) {
                            match session.wait_deleg_durable(gen, idx, DURABLE_WAIT_BUDGET) {
                                constellation_meta::DurableWait::Durable(waited) => {
                                    session.count_fast_ack(waited);
                                }
                                constellation_meta::DurableWait::Ungated
                                | constellation_meta::DurableWait::Unexpected
                                | constellation_meta::DurableWait::Lost
                                | constellation_meta::DurableWait::TimedOut => {
                                    session.count_fast_ack_in_doubt();
                                    return self.submit_to_core(h, op, rid, &tag, true);
                                }
                            }
                        }
                        Ok(())
                    }
                    Err(e) => Err(mutate_fail(e)),
                };
            }
        }
        // Plan 30 §M12: the root's fast path executes only what the root
        // owns. A name a live delegation owns — a subtree, or a hash
        // range of this very directory — goes through the core, which
        // forwards it to the delegate or recalls the grant first. The
        // check and the execution hold the delegation gate shared, so no
        // grant is journaled between them (`Meta::deleg_gate`; before it,
        // the root executed its own creates and unlinks in a delegated
        // directory behind the delegate: two winners under
        // harness `chaos-soak-4`). Placement counts these executions
        // too (`note_fast_path`), or the root's share of a directory is
        // invisible to it.
        constellation_vfs::watch::stage("delegation gate");
        let Some(gate) = self.meta.root_fast_path(op) else {
            h.delegates.note_routed();
            return self.submit_to_core(h, op, rid, &tag, false);
        };
        // Plan 30 §M3b: the fast path admits the op (counted in flight)
        // atomically with respect to a release's final flush + CAS — see
        // `lease.rs`'s module doc, "The releasing flag".
        if let Some(admitted) = h.lease.admit_at(now) {
            constellation_vfs::watch::stage("local execute (meta)");
            // F1/F9: the lease is judged again once the op holds the
            // store's writer lock (and its fencing token with it): an op
            // that waited for the lock past its lease's expiry goes
            // through the core instead of journaling a row a takeover
            // would strand.
            constellation_meta::clear_last_journaled();
            let epoch = self.meta.holder_epoch();
            let result = constellation_meta::execute_admitted(
                &self.meta,
                op,
                Some(rid),
                &tag,
                now,
                admitted.admission(&h.lease),
            );
            if matches!(result, Err(MetaError::NotAdmitted)) {
                drop(admitted);
                drop(gate);
                return self.submit_to_core(h, op, rid, &tag, false);
            }
            // Plan 30 §M9: under a durability gate, the row this op
            // journaled must reach the backups or the log before the
            // acknowledgement. Plan 43 C1-2: the op's own row and its own
            // class decide it (`fast_ack_target`), not the journal's tip
            // and the gate as it stands after the execution: what the row
            // is tagged with and what the answer waits for must agree.
            let ack = if result.is_ok() {
                self.fast_ack_target(h, epoch)
            } else {
                FastAck::Now
            };
            // The row is journaled: a release's quiescence wait need not
            // wait on the recall below (it recalls every grant itself).
            drop(admitted);
            drop(gate);
            h.delegates
                .note_fast_path(constellation_meta::TouchSet::from_op(op));
            return match result {
                Ok(records) => {
                    h.lease.touch(now.wait);
                    match ack {
                        FastAck::Now => {}
                        FastAck::Wait(target) => {
                            if let Some(outcome) = self.ack_when_durable(h, rid, op, &tag, target) {
                                return outcome;
                            }
                        }
                        FastAck::InDoubt => {
                            self.meta.session().count_fast_ack_stale_lease();
                            return self.submit_to_core(h, op, rid, &tag, true);
                        }
                    }
                    self.recall_after_local_write(h, &records, now.wait);
                    Ok(())
                }
                Err(e) => Err(mutate_fail(e)),
            };
        }
        drop(gate);
        // A lost lease is not a refusal. The core forwards the op to the
        // new holder (`LeaseState::mark_lost` records it) once this node's
        // replays are settled (`hold_for_lost_deps`), or retries the lease
        // path until the recovery round has run (`classify` refuses this
        // node's own re-acquisition while it is lost). Refusing here
        // returned `EIO` for every write admitted between `LEASE LOST` and
        // the recovery round's `clear_lost` — a replica rebuild from the
        // log, as long as that read takes (`load-probe-takeover` under
        // `pause:lock-lapse+500:10000@b`: 4 to 8 ops per cell in 90 to
        // 200 ms; seconds under a slow S3).
        //
        // Plan 30 M5: everything else — forwarding with its same-rid
        // retries, the inbox when there is no P2P path, the lease path
        // with its in-doubt resolution against `completed` (and an inbox
        // refusal, which is an outcome too), the causal wait, the
        // deadline — is the authority core's client machine. One channel
        // round trip; the reply is the op's outcome or "in doubt".
        self.submit_to_core(h, op, rid, &tag, false)
    }

    /// Plan 30 §M9: the fast path's acknowledgement wait under a
    /// durability gate. `Some(outcome)` ends the op with it; `None`
    /// means acknowledged as usual (durable, or the gate went off with
    /// the lease still this node's — `Local` again). A lost lease
    /// leaves the op in doubt: resubmitted by rid through the core,
    /// which resolves it against `completed` (the stranded row is
    /// replayed by rid).
    pub(super) fn ack_when_durable(
        &self,
        h: &SyncHandle,
        rid: constellation_meta::Rid,
        op: &constellation_meta::MutateOp,
        tag: &constellation_meta::locks::LockTag,
        target: AckTarget,
    ) -> Option<Result<(), MutateFail>> {
        match self.local_ack_durable(h, target) {
            Ok(true) => None,
            Ok(false) => Some(self.submit_to_core(h, op, rid, tag, true)),
            // The row is journaled and may still reach the log: its
            // grants wait for its token's window before a release, as for
            // every other `EIO` an executed op can get.
            Err(error) => {
                tracing::warn!(?rid, %error, "a mutation's row could not be answered for");
                crate::locks::note_tag_in_doubt(Some(rid));
                Some(Err(MutateFail::InDoubt { rid }))
            }
        }
    }

    fn ack_path<'a>(&'a self, h: &'a SyncHandle) -> AckPath<'a> {
        AckPath {
            meta: &self.meta,
            tx: &h.tx,
            lease: &h.lease,
        }
    }

    /// [`AckPath::local_ack_durable`] of this view's node.
    pub(super) fn local_ack_durable(
        &self,
        h: &SyncHandle,
        target: AckTarget,
    ) -> Result<bool, MetaError> {
        self.ack_path(h).local_ack_durable(target)
    }

    /// [`AckPath::fast_ack_target`] of this view's node.
    pub(super) fn fast_ack_target(&self, h: &SyncHandle, epoch: u64) -> FastAck {
        self.ack_path(h).fast_ack_target(epoch)
    }
}

/// A test's hook on its own thread, called once: the row is journaled, its admission
/// is over, and the wait for its answer has not begun.
#[cfg(test)]
pub(super) mod before_wait {
    use std::cell::RefCell;

    type Hook = Box<dyn FnOnce()>;

    thread_local! {
        static HOOK: RefCell<Option<Hook>> = const { RefCell::new(None) };
    }

    pub(crate) fn set(hook: Hook) {
        HOOK.with(|h| *h.borrow_mut() = Some(hook));
    }

    pub(super) fn fire() {
        if let Some(hook) = HOOK.with(|h| h.borrow_mut().take()) {
            hook();
        }
    }
}

impl AckPath<'_> {
    /// Plan 30 §M9: wait until the local journal row at or below `jseq`
    /// is durable under the lease's acknowledgement policy (or the gate
    /// went off with the lease still this node's). `false`: in doubt —
    /// the lease was lost meanwhile, or the budget ran out; the caller
    /// resolves the op through the core. `Err`: the gate went off and the
    /// row could not be re-tagged `Lone` — the answer may claim neither
    /// the class it was journaled with (nothing committed it) nor the one
    /// it could not record; the caller answers `EIO` (plan 43 C1-2, D4).
    /// Every fast-path acknowledgement
    /// under a gate goes through here: `execute_mutate`'s ops and the
    /// holder's own manifest commit on close (without it the close
    /// returned before its row was durable, and the file's next read
    /// waited for it in `Meta::durability_pending` instead).
    pub(crate) fn local_ack_durable(&self, target: AckTarget) -> Result<bool, MetaError> {
        let h = self;
        #[cfg(test)]
        before_wait::fire();
        // An `Archive` row (no backup listed, ADR-50's interim cost) is
        // committed only by a ship, which `Journaled` does not start: the
        // answer waited for the next poll round, one sync interval (200 ms
        // in the harness, 500 ms by default; bench topology 5). A nudge asks
        // for the round now, as a close or an fsync does; the core coalesces
        // nudges into one round in flight and at most one after it
        // (`Core::nudge`), so a burst of small ops costs a ship per round,
        // not one per op. A group's row is streamed to its members on any
        // event and needs no round. (An op that journaled no row waits for
        // the tip, which the published rule commits.)
        let session = self.meta.session();
        let request = if target.archive || session.published_class().is_archive() {
            SyncRequest::Nudge
        } else {
            SyncRequest::Journaled
        };
        // (The class read here only picks the wake-up: a stale one costs a
        // round, or its wait.)
        let _ = h.tx.send(request);
        constellation_vfs::watch::stage("durability acknowledgement");
        // `seen` is the publication the verdict rests on, and what is decided
        // from it below reads none of its fields anew.
        let (verdict, seen) = session.wait_durable(target.last, DURABLE_WAIT_BUDGET);
        match verdict {
            constellation_meta::DurableWait::Durable(waited) => {
                // The watermark is the present tenure's. One that is not the
                // row's says nothing of it: the row may have been stranded
                // between its journaling and the wait. (Read after the
                // wait: the epoch is cleared before another tenure publishes.)
                if self.meta.holder_epoch() != target.epoch {
                    session.count_fast_ack_in_doubt();
                    return Ok(false);
                }
                session.count_fast_ack(waited);
                Ok(true)
            }
            // Plan 43 C1-2 (D4): the gate went off with the lease still this
            // node's, and the node is lone or holds an epoch (plan 43 C2,
            // §5.4): the answer is a lone node's, so the row is re-tagged
            // `Singleton` before it is given — what a deposition does with it
            // must match what the client was told. The store keeps the
            // version the row was journaled in (plan 46 M1.1 review: never
            // the placeholder 0; the sim oracle judges the re-tag). A re-tag
            // that fails
            // leaves the row gated-class: no answer is given on it.
            constellation_meta::DurableWait::Ungated => {
                // That is the present tenure's. The takeover gate of a later
                // tenure than the row's may have dropped the row already
                // (`Archive`, not in the log), or do it next: the core knows,
                // by the rid.
                if self.meta.holder_epoch() != target.epoch {
                    session.count_fast_ack_in_doubt();
                    return Ok(false);
                }
                // Plan 46 M1.1 review (SHOULD-1, ADR-33 step 5): a row of a
                // configuration a change has replaced is not re-tagged: the
                // gate is off only once that configuration's own rule has
                // committed it (`durable_jseq`'s caps), so it is committed,
                // and its strand follows the group. Only an epoch's hold
                // (the published rule is `Final`) re-tags it whatever the
                // version: the answer there rests on this disk alone.
                let published = seen.class;
                let replaced = !published.is_final()
                    && matches!(
                        (target.version, published.config_version()),
                        (Some(row), Some(now)) if row < now
                    );
                // ADR-52: the answer given from here is a singleton's, on
                // this disk alone: it needs a lease usable on a reading
                // taken where it leaves. The wait above and the re-tag's
                // store write are the stall; checked before the re-tag
                // (do not re-tag a row nobody may answer) and after it
                // (the write itself may have outlived the lease). In
                // doubt, the core dedups the rid and its answer passes the
                // same gate.
                if !h.lease.usable() {
                    session.count_fast_ack_stale_lease();
                    return Ok(false);
                }
                if !replaced {
                    let changed = self
                        .meta
                        .reclass_journal_tx(target.first, constellation_meta::RowCommit::LONE)
                        .inspect_err(|error| {
                            tracing::warn!(%error, first = target.first, "could not re-tag a row answered with the gate off: EIO");
                        })?;
                    if changed {
                        session.count_fast_ack_downgraded();
                    }
                }
                if !h.lease.usable() {
                    session.count_fast_ack_stale_lease();
                    return Ok(false);
                }
                // The lease may be usable as a later tenure's: a loss or a
                // release since the verdict leaves the row in doubt.
                if session.durable_state().doubts != seen.doubts
                    || self.meta.holder_epoch() != target.epoch
                {
                    session.count_fast_ack_in_doubt();
                    return Ok(false);
                }
                Ok(true)
            }
            // Plan 43 C2 (§5.4, D5): the gate went off on a node that is
            // neither lone nor holding an epoch (a release or a handoff after
            // the write): nothing committed the row and nothing lets this node
            // answer on its disk alone. Counted, and in doubt: the core
            // answers from the row's commit or the rid's re-execution.
            constellation_meta::DurableWait::Unexpected => {
                session.count_ungated_unexpected();
                session.count_fast_ack_in_doubt();
                Ok(false)
            }
            constellation_meta::DurableWait::Lost | constellation_meta::DurableWait::TimedOut => {
                session.count_fast_ack_in_doubt();
                Ok(false)
            }
        }
    }

    /// Plan 43 C1-2: what the fast path's acknowledgement of the op that
    /// just executed on this thread waits for: its own journal row, when
    /// the row's class is a gated one. `Now`: nothing to wait for (the row
    /// is `Lone` or non-stealable: the gate was off when it was journaled).
    /// An op that journaled nothing waits for the journal's tip while the
    /// gate is on (its answer may rest on rows not yet durable).
    ///
    /// ADR-52: a `Singleton` row is answered at once only while the lease
    /// is still usable on a reading taken now. The in-lock check of
    /// `execute_admitted` precedes the commit; a commit that stalled (an
    /// fsync, a slow writer) is after it, and the lease may have been taken
    /// over meanwhile: the row is then in doubt.
    ///
    /// `epoch`: the holder epoch before the op ran. In another one by now, what
    /// the op wrote or found may have been rolled back, and the replay of its row
    /// refused.
    pub(crate) fn fast_ack_target(&self, epoch: u64) -> FastAck {
        let h = self;
        if self.meta.holder_epoch() != epoch {
            return FastAck::InDoubt;
        }
        match constellation_meta::take_last_journaled() {
            // Plan 43 C2f review (D5): a row journaled `Lone` or
            // non-stealable is answered at once only while the core says the
            // node may answer alone (lone, or in an epoch's hold). Journaled
            // under a class published before that ended (a release, a handoff,
            // a deposition, the hold's close: the lease mirror lags), it waits
            // like a gated row: for the group, or in doubt
            // (`DurableWait::Unexpected`) with the gate off.
            Some(row) => {
                if row.class.gated() || !self.meta.session().durable_lone_ok() {
                    FastAck::Wait(AckTarget {
                        first: row.first,
                        last: row.last,
                        version: row.class.config_version(),
                        epoch: row.epoch,
                        archive: row.class.is_archive(),
                    })
                // (After the row's commit, never before it: a claimant that is
                // given this node's journal asks once the lease has run out,
                // so a `Singleton` row that is answered here is in it. No
                // lock says so. A `Final` one is answered under a hold, whose
                // end stops the answers before it copies the journal.)
                } else if row.class.is_singleton() && !h.lease.usable() {
                    FastAck::InDoubt
                } else {
                    FastAck::Now
                }
            }
            None => {
                if h.lease.ack_gated() {
                    let tip = self.meta.journal_tip().unwrap_or(u64::MAX);
                    FastAck::Wait(AckTarget {
                        first: tip,
                        last: tip,
                        version: None,
                        epoch,
                        archive: false,
                    })
                } else {
                    FastAck::Now
                }
            }
        }
    }
}

impl View {
    pub(super) fn submit_to_core(
        &self,
        h: &SyncHandle,
        op: &constellation_meta::MutateOp,
        rid: constellation_meta::Rid,
        tag: &constellation_meta::locks::LockTag,
        in_doubt: bool,
    ) -> Result<(), MutateFail> {
        constellation_vfs::watch::stage("mutation submitted to the core (reply)");
        let (tx, rx) = tokio::sync::oneshot::channel();
        if h.tx
            .send(SyncRequest::Submit {
                op: op.clone(),
                rid,
                policy: constellation_authority::Policy::Client,
                in_doubt,
                tag: tag.clone(),
                reply: tx,
            })
            .is_err()
        {
            return Err(MutateFail::InDoubt { rid });
        }
        // On the `fsync` path (plan 39) a forwarded commit's wait (its
        // forward deadline is tens of seconds) ends on the caller's death,
        // the soft timeout or the kernel cap like every other wait there:
        // overshooting the cap would let the kernel abort the connection.
        match crate::fsync_wait::recv(&self.rt, rx) {
            Ok(constellation_authority::ClientReply::Outcome(outcome)) => match outcome {
                constellation_meta::MutateOutcome::Accepted { .. } => Ok(()),
                // Plan 30 §M14 phase 2: the op's lock grant had ended where
                // it was to execute; nothing ran.
                constellation_meta::MutateOutcome::LockLapsed => Err(MutateFail::LockLapsed),
                // Never a client outcome: the core retries it.
                constellation_meta::MutateOutcome::Held { .. } => {
                    crate::locks::note_tag_in_doubt(Some(rid));
                    crate::fsync_wait::note(crate::fsync_wait::Failure::Transient(
                        "metadata commit held".into(),
                    ));
                    Err(MutateFail::InDoubt { rid })
                }
                constellation_meta::MutateOutcome::Errno(e) => Err(MutateFail::Errno(e)),
                // The name exists on the holder; the core installed the
                // entry it sent with the refusal, so the caller's next
                // lookup resolves here too.
                constellation_meta::MutateOutcome::Exists { .. } => {
                    Err(MutateFail::Errno(Code::Exists))
                }
                constellation_meta::MutateOutcome::Conflict { manifest } => {
                    Err(MutateFail::Conflict { manifest })
                }
                // Plan 43 C2 (§5.3 item 5): settled before the deadline
                // ended — the sequencer in force refused the rid for good,
                // so nothing of it runs anywhere afterwards (no token window
                // to wait for). `EIO`, counted apart from an in-doubt one.
                constellation_meta::MutateOutcome::Abandoned => {
                    self.meta.session().count_settled_eio();
                    crate::fsync_wait::note(crate::fsync_wait::Failure::Transient(
                        "metadata commit abandoned at its deadline (settled: it never ran)".into(),
                    ));
                    Err(MutateFail::Errno(Code::Io))
                }
                // Never a client outcome (the core resends or holds them);
                // defensive: in doubt, like `Busy`.
                constellation_meta::MutateOutcome::Busy
                | constellation_meta::MutateOutcome::NotHolder { .. }
                | constellation_meta::MutateOutcome::Fenced { .. }
                | constellation_meta::MutateOutcome::Stale { .. }
                | constellation_meta::MutateOutcome::AwaitingArchive { .. }
                | constellation_meta::MutateOutcome::HolderUnreachable { .. } => {
                    crate::locks::note_tag_in_doubt(Some(rid));
                    crate::fsync_wait::note(crate::fsync_wait::Failure::Transient(
                        "no sequencer answered the metadata commit".into(),
                    ));
                    Err(MutateFail::InDoubt { rid })
                }
            },
            // Neither executed here nor answered by a holder within the
            // deadline: `EIO`, and the op stays retryable by the same rid
            // only, which is how the next flush asks for a manifest commit
            // (`View::settle_open_commit`).
            Ok(constellation_authority::ClientReply::InDoubt) => {
                // It may still execute somewhere: its grants wait for its
                // token's window before a release.
                crate::locks::note_tag_in_doubt(Some(rid));
                crate::fsync_wait::note(crate::fsync_wait::Failure::Transient(
                    "metadata commit in doubt (S3 or the sequencer unreachable)".into(),
                ));
                Err(MutateFail::InDoubt { rid })
            }
            Err(_) => {
                crate::locks::note_tag_in_doubt(Some(rid));
                Err(MutateFail::InDoubt { rid })
            }
        }
    }

    /// fsync() barrier. In `--fsync-mode s3`, block until the journal
    /// (up to now) is durable in the shared log; otherwise just nudge.
    pub(crate) fn sync_barrier(&self, ino: Ino) -> Result<(), Code> {
        self.sync_barrier_at(ino, Durability::Configured)
    }

    /// [`Self::sync_barrier`] at an explicit durability: `Configured` is
    /// the mount's `--fsync-mode`, `Local` never waits for the log,
    /// `Durable` always does.
    pub(crate) fn sync_barrier_at(&self, ino: Ino, level: Durability) -> Result<(), Code> {
        // Local durability first, in every mode: the metadata engine
        // commits to OS buffers, so fsync(2) must force them to disk.
        self.meta.sync().map_err(|e| e.code())?;
        let Some(h) = &self.sync else { return Ok(()) };
        let to_log = match level {
            Durability::Local => false,
            Durability::Durable => true,
            _ => h.fsync_s3,
        };
        if !to_log {
            let _ = h.tx.send(SyncRequest::Nudge);
            return Ok(());
        }
        constellation_vfs::watch::stage("fsync barrier (core reply)");
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        if h.tx
            .send(SyncRequest::Barrier {
                ino,
                forwarded: true,
                reply: reply_tx,
            })
            .is_err()
        {
            return Err(Code::Io);
        }
        match crate::fsync_wait::recv(&self.rt, reply_rx) {
            Ok(Ok(())) => Ok(()),
            Ok(Err(failure)) => {
                if crate::fsync_wait::in_scope() {
                    tracing::debug!(error = %failure, class = failure.class.as_str(), "fsync barrier attempt failed");
                } else {
                    tracing::warn!(error = %failure, "fsync barrier: sync failed");
                }
                crate::fsync_wait::note_sync_failure(&failure);
                Err(Code::Io)
            }
            Err(()) => Err(Code::Io),
        }
    }
}

/// ADR-57: a read the session wait refused (a pending acknowledged row still
/// touched its keys after the read hold span) fails with `EIO`, one its caller
/// interrupted while it waited for the row with `EINTR`; every other ending
/// answers.
/// Q-ABANDON-STALE-READ: a strict read the root answered with a position this
/// replica did not reach inside the session wait ends `EIO`, not degraded,
/// when the core said the keys are under a stream of this node's
/// (`ReadAnswer::Position::eio_on_timeout`): its replica may hold rows the
/// log voided, or miss what the root completed since.
///
/// Since Q-STRICT-READ-EIO the core sets the flag on every position, and the
/// round's end (`strict_served`) refuses every timed-out wait, so this check
/// is redundant by design: it counts the refusal where the flag says so, and
/// keeps the stream rule explicit if the flag is ever narrowed again.
fn position_wait_refused(waited: &constellation_meta::SessionWait, eio_on_timeout: bool) -> bool {
    eio_on_timeout && matches!(waited, constellation_meta::SessionWait::TimedOut(_))
}

/// [`served`] for a strict read (`--cto strict`): a session wait that timed
/// out ends `EIO` too (Q-STRICT-READ-EIO), never answered from a replica that
/// has not reached the position the read is owed.
pub(crate) fn strict_served(waited: constellation_meta::SessionWait) -> Result<(), Code> {
    if matches!(waited, constellation_meta::SessionWait::TimedOut(_)) {
        return Err(Code::Io);
    }
    served(waited)
}

pub(crate) fn served(waited: constellation_meta::SessionWait) -> Result<(), Code> {
    match waited {
        constellation_meta::SessionWait::Unserved(_) => Err(Code::Io),
        constellation_meta::SessionWait::Interrupted(_) => Err(Code::Intr),
        _ => Ok(()),
    }
}

thread_local! {
    /// The cancellation of the op this thread is running (set by `admit!`):
    /// a read that waits for a held row (ADR-57) ends with `EINTR` when its
    /// caller is interrupted, instead of holding the dispatch thread and
    /// the admission slot for the whole read hold span.
    static OP_CANCEL: std::cell::RefCell<Option<constellation_vfs::CancelToken>> =
        const { std::cell::RefCell::new(None) };
}

/// Restores the previous op cancellation when dropped.
pub(crate) struct OpCancelScope(Option<constellation_vfs::CancelToken>);

impl Drop for OpCancelScope {
    fn drop(&mut self) {
        let prev = self.0.take();
        OP_CANCEL.with(|c| *c.borrow_mut() = prev);
    }
}

/// Whether the op this thread runs was cancelled (interrupted).
pub(crate) fn op_cancelled() -> bool {
    OP_CANCEL.with(|c| c.borrow().as_ref().is_some_and(|t| t.is_cancelled()))
}

impl View {
    /// This thread runs the op of `cx`: [`op_cancelled`] answers for it
    /// until the scope is dropped.
    pub(crate) fn read_cancel_scope(&self, cx: &constellation_vfs::OpCtx<'_>) -> OpCancelScope {
        let prev = OP_CANCEL.with(|c| c.replace(cx.cancel.cloned()));
        OpCancelScope(prev)
    }

    /// [`Meta::session_wait`] for the op this thread runs: a held read
    /// ends with the op's interrupt.
    fn wait_for_op(&self, keys: &[ReadKey]) -> constellation_meta::SessionWait {
        self.meta
            .session_wait_cancellable(keys, &constellation_meta::Position::ZERO, &op_cancelled)
    }

    /// [`Self::wait_for_op`] of a strict read: up to the strict wait span
    /// (`read_span`), then `TimedOut`, which ends the read `EIO`.
    fn strict_wait_for_op(&self, keys: &[ReadKey]) -> constellation_meta::SessionWait {
        self.strict_wait_for_op_at(keys, &constellation_meta::Position::ZERO)
    }

    /// [`Self::wait_for_op_at`] of a strict read.
    fn strict_wait_for_op_at(
        &self,
        keys: &[ReadKey],
        position: &constellation_meta::Position,
    ) -> constellation_meta::SessionWait {
        let aborting = || {
            self.sync
                .as_ref()
                .is_some_and(|h| h.reads_abort.load(std::sync::atomic::Ordering::Relaxed))
        };
        let waited = self
            .meta
            .session_wait_strict_cancellable(keys, position, &|| op_cancelled() || aborting());
        // Ended by the shutdown, not by the caller's interrupt: `EIO`,
        // never an answer from a replica that has not reached the read.
        match waited {
            constellation_meta::SessionWait::Interrupted(d) if !op_cancelled() && aborting() => {
                constellation_meta::SessionWait::Unserved(d)
            }
            other => other,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Code;
    use super::{jitter_fraction, position_wait_refused, served, strict_served};
    use constellation_meta::SessionWait;
    use std::time::Duration;

    /// Q-STRICT-READ-EIO: a strict read whose session wait timed out ends
    /// `EIO`; an ordinary (bounded) read's still answers from the replica.
    #[test]
    fn a_strict_wait_that_timed_out_is_refused_and_a_bounded_one_is_not() {
        let d = Duration::from_millis(1);
        assert_eq!(strict_served(SessionWait::TimedOut(d)), Err(Code::Io));
        assert_eq!(served(SessionWait::TimedOut(d)), Ok(()));
        assert_eq!(strict_served(SessionWait::Waited(d)), Ok(()));
        assert_eq!(strict_served(SessionWait::Fast), Ok(()));
        assert_eq!(strict_served(SessionWait::Unserved(d)), Err(Code::Io));
    }

    #[test]
    fn a_position_wait_that_timed_out_is_refused_only_under_the_own_stream() {
        let d = Duration::from_millis(1);
        assert!(position_wait_refused(&SessionWait::TimedOut(d), true));
        assert!(!position_wait_refused(&SessionWait::TimedOut(d), false));
        for ok in [
            SessionWait::Fast,
            SessionWait::Covered,
            SessionWait::Waited(d),
            SessionWait::Disabled,
        ] {
            assert!(!position_wait_refused(&ok, true), "{ok:?}");
        }
    }

    #[test]
    fn jitter_fraction_stays_in_unit_range_and_varies() {
        let samples: Vec<f64> = (0..64).map(|_| jitter_fraction()).collect();
        for &v in &samples {
            assert!((0.0..1.0).contains(&v), "{v} outside [0, 1)");
        }
        // Not a statistical test, just a guard against a constant
        // fallback silently defeating the whole point of jittering.
        assert!(
            samples.windows(2).any(|w| w[0] != w[1]),
            "jitter_fraction must not be constant: {samples:?}"
        );
    }
}
