//! The authority job slot: the sync round (what `main::run_managed_sync_
//! round` plus `run_sync_round` plus `Shipper::run_ordinary_round` did),
//! lease acquisition (`shipper::acquire_lease_for` plus the `SyncRequest::
//! Acquire` arm), a peer's handoff (`SyncRequest::HandOff`), GC's
//! tail-to-head, and the flush before a leave or an unmount: each a phase
//! machine that issues one S3 request at a time and advances on its
//! result.
//!
//! At most one job runs; the others queue. That is the structural form of
//! the keepers lock: the release/handoff "final flush then CAS" section
//! cannot interleave with an acquisition or another round because they
//! are the same slot, and a forwarded or local mutation never needs the
//! slot at all (see the module doc of `core`).

use super::lease::{honour_end_of, not_renewed_since, wait_end_of, PendingGate, Plan};
use super::promise::ReleaseRecord;
use super::{Core, HoldRecord, S3For, Stats};
use crate::action::{Action, ControlOk, S3Op};
use crate::event::{
    CasFailure, Control, HandoffAnswer, HoldOffer, OfferKind, PeerMsg, S3Failure, S3Result,
    SegmentRunFailure, UploadResult,
};
use crate::ids::{Epoch, NodeId, Now, OpId, Seq, WaitMs};
use crate::replica::{GateFact, Replica};
use crate::segment;
use constellation_fs_core::Ino;
use constellation_meta::{CompletedOutcome, FwdKind, JournalPos, LogRecord, Rid};
use replicix_objcas::{AckPolicy, Lease, LeaseTag};
use std::collections::BTreeSet;

/// W2 C3: the renewal's work that runs beside the job slot. The slot's
/// other jobs keep waiting while it is out (`Core::renew_lane_out`); only a
/// round that ships its journal runs. One variant per step, so that a swap
/// can join them (design (d) of the C3 review).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RenewLane {
    /// The re-read after a lost renewal swap is out: its op, `held_gen` at
    /// the issue (the `older_read` fence), whether it is the final probe
    /// (the retry swap lost too), and the held epoch at the issue.
    Reread {
        op: OpId,
        gen: u64,
        final_probe: bool,
        epoch: Epoch,
    },
    /// The re-read showed this node's own tenure and the lost swap is to
    /// be retried: the slot's next op is the swap (`retry: true`), for the
    /// tenure of this epoch.
    Retry { epoch: Epoch },
}

/// EC2 campaign 8 A-1: the reason of an acquisition started because a
/// peer forwarded an op while the lease still names this node (see
/// `Core::readopt_own_lease_for_forward`). It claims only that lease — its
/// own, unreleased — and gives up on anything else.
pub(crate) const READOPT_REASON: &str = "readopt-for-forward";

/// WP6.3 (ADR-61): the reason of an acquisition a node's own leave queues
/// when it has no root to tell and the lease it read is released. It claims
/// only a lease nobody holds (none, or released): it never asks a live
/// holder (no `wanted_by` registration, no `LeaseRequest`) and never takes
/// an expired lease that was not released (see `Core::acquire_classified`).
pub(crate) const LEAVE_ACQUIRE_REASON: &str = "leave-acquire";

/// Plan 46 M1.3 step 3 (bucket C): claims lost in a row whose waiting ops
/// retry at the shortest backoff; later ones keep the grown backoff.
const CLAIM_LOST_FAST_RETRIES: u32 = 3;

/// How many whole sync rounds (each opening with a complete upload pass)
/// a `Control::Barrier` may see end with its rows still unshipped before
/// it fails. Its rows ship within one such round unless they cannot
/// (held back behind a chunk that cannot be uploaded, plan 30 §M4) or a
/// queued job cut the round short; the caller retries a failure. The
/// bound counts rounds that *end*: under a writer that never lets the
/// round end, a barrier behind a held-back row never reaches it and waits
/// for its caller's own timeout instead.
pub(super) const BARRIER_ROUNDS: u32 = 3;

/// How often the ERROR of a diverged sealed tail repeats while the takeover
/// gate stays closed (`Core::reship_failed`).
const TAIL_DIVERGED_LOG_EVERY_MS: i64 = 60_000;

/// A `Control::Barrier` waiting for this node's journal to ship through
/// `upto`, the journal's tip when it was admitted.
///
/// Fix (snap-drain-busy): a barrier used to be answered at the end of a
/// round, and only if the *whole* journal was empty then. A holder whose
/// own clients keep writing never has an empty journal once S3 adds a
/// few tens of milliseconds per request — a round ships until the journal
/// runs dry, which it then never does — so a snapshot's drain on a busy
/// holder took 10–45 s or failed ("journal not shipped: no lease", while
/// holding the lease). What a barrier promises is narrower: everything
/// journaled before it asked is in the log. So it waits for exactly
/// that, and is answered as soon as the segment that carries its last
/// row lands, mid-round, whatever was journaled since.
///
/// ADR-87: a `forwarded` barrier (`--fsync-mode s3`, every `Durable` fsync)
/// also waits, in a second phase, until the outcome of every write another
/// sequencer answered this node for is in the log this node applied, as
/// acknowledged.
#[derive(Debug)]
pub(crate) struct BarrierWait {
    op: OpId,
    upto: u64,
    /// Rounds begun since it was admitted.
    rounds: u32,
    /// The inode the caller syncs: an unreported divergence of a write to it
    /// fails the barrier (`Replica::take_fwd_diverged`).
    ino: Option<Ino>,
    /// `Control::Barrier::forwarded`.
    forwarded: bool,
    /// The writes the second phase waits for, fixed at admission (a write
    /// acknowledged later is not this caller's), or when the read that
    /// takes them first succeeds ([`Self::fwd_pending_read`]).
    fwd: Vec<(Rid, FwdKind)>,
    /// Reading `fwd` failed at admission: retried at each round's end,
    /// within the rounds the first phase has.
    fwd_pending_read: bool,
    phase: BarrierPhase,
}

/// What a [`BarrierWait`] is waiting for (ADR-87, 2.4.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BarrierPhase {
    /// This node's own journal rows are shipped: main's rule, with its
    /// failures (`can_ship`, the round bound, a deposition).
    Journal,
    /// The outcomes of `fwd` are in the log. Never failed by `can_ship`, the
    /// round count or a deposition: it waits as long as the sequencers of its
    /// rids cannot get them into the bucket, or this node cannot tail.
    Forwarded,
}

impl BarrierWait {
    pub(crate) fn new(op: OpId, upto: u64, ino: Option<Ino>, forwarded: bool) -> BarrierWait {
        BarrierWait {
            op,
            upto,
            rounds: 0,
            ino,
            forwarded,
            fwd: Vec::new(),
            fwd_pending_read: false,
            phase: BarrierPhase::Journal,
        }
    }

    /// Sets the writes it waits for from the read made at admission.
    pub(crate) fn admit_fwd(&mut self, read: Result<Vec<(Rid, FwdKind)>, String>) {
        match read {
            Ok(fwd) => self.fwd = fwd,
            Err(error) => {
                tracing::warn!(
                    op = ?self.op,
                    %error,
                    "a forwarded barrier could not read the writes it waits for; retried at each round's end"
                );
                self.fwd_pending_read = true;
            }
        }
    }
}

/// What judging a barrier came to.
enum BarrierStep {
    Done,
    Fail(String),
    Wait,
}

/// ADR-87 (2.4.5): the engine classifies a barrier failure by these prefixes
/// before the generic text classifier: T1 is transient, P1 permanent.
pub const BARRIER_FWD_UNREADABLE: &str = "barrier: cannot read this node's forwarded writes yet";
/// See [`BARRIER_FWD_UNREADABLE`].
pub const BARRIER_FWD_LOST: &str =
    "barrier: a forwarded write acknowledged to this node did not reach the bucket as acknowledged";

/// What a divergence record says: `fwd_diverged` stores the rid only, and a
/// replay that was refused without a conflict copy (`try_copy` failed) is
/// recorded like one that made it.
const FWD_DIVERGED: &str = "refused or conflict copy";

fn barrier_fwd_lost(rid: Rid, what: &str) -> String {
    format!(
        "{BARRIER_FWD_LOST} (rid {}.{}.{}: {what})",
        rid.node, rid.incarnation, rid.seq
    )
}

/// A failed round whose error is, byte for byte, that of the last line logged gets no line
/// until this long after it.
pub(crate) const REPEATED_FAILURE_LOG_MS: u64 = 60_000;

/// The sync rounds that have failed since the last one that succeeded.
#[derive(Debug)]
pub(crate) struct FailingRounds {
    /// All of them.
    rounds: u64,
    /// The error of the last line logged.
    logged: String,
    /// Those since that line that got none.
    unlogged: u64,
    /// From then on the same error is logged again.
    again: WaitMs,
}

impl FailingRounds {
    pub(crate) fn new(now: WaitMs) -> Self {
        Self {
            rounds: 0,
            logged: String::new(),
            unlogged: 0,
            again: now,
        }
    }

    /// Counts a failed round. `Some`: log it, and say that so many before it were not.
    pub(crate) fn note(&mut self, now: WaitMs, error: &str) -> Option<u64> {
        self.rounds += 1;
        if error == self.logged && now < self.again {
            self.unlogged += 1;
            return None;
        }
        error.clone_into(&mut self.logged);
        self.again = now.plus(REPEATED_FAILURE_LOG_MS);
        Some(std::mem::take(&mut self.unlogged))
    }
}

/// A request for the slot.
#[derive(Debug, Clone)]
pub(crate) enum JobReq {
    Round {
        poll_triggered: bool,
    },
    Acquire {
        reason: &'static str,
        ask_handoff: bool,
    },
    Handoff {
        req: OpId,
        from: NodeId,
        /// When the request arrived (see `begin_handoff`'s staleness rule).
        at: WaitMs,
    },
    TailToHead {
        control: OpId,
    },
    /// Flush the journal, publish if the holder, release; `stop` ends
    /// the core (unmount).
    Flush {
        control: OpId,
        stop: bool,
    },
}

/// How often a parked flush looks at the gate and the floor again.
const FLUSH_FLOOR_LOOK_MS: u64 = 200;

/// A `Control::Flush` or `Shutdown` that found the tenure inside its
/// takeover gate or floor and waits (plan 43 C7-H2).
#[derive(Debug)]
pub(crate) struct PendingFlush {
    control: OpId,
    stop: bool,
    since: WaitMs,
}

/// The kind of the job in the slot (`status`, tests).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobKind {
    Round,
    Acquire,
    Handoff,
    TailToHead,
    Flush,
}

/// How many times a marker or a ship retries after a CAS collision
/// before the job gives up (`ship_epoch_marker`'s bound).
const COLLISION_RETRIES: u32 = 16;
/// How many tail attempts a handoff's catch-up makes before claiming
/// anyway (`HANDOFF_CATCH_UP_ATTEMPTS`).
const CATCH_UP_ATTEMPTS: u32 = 10;
/// Slack for the segment envelope's own fields when measuring a batch
/// against the byte cap.
const SEGMENT_ENVELOPE_SLACK: usize = 64;

/// What a segment PUT carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ShipPurpose {
    /// Journal rows (with ride-along atime).
    Journal,
    /// An atime-only segment because the oldest row is stale.
    AtimeStale,
    /// An atime-only segment before a release; droppable on failure.
    AtimeBeforeRelease,
}

#[derive(Debug, Clone)]
enum Phase {
    /// `Action::UploadDirtyChunks` outstanding.
    Upload,
    /// A `SegmentRun` outstanding; `then` says what the tail was for.
    Tail { then: TailThen },
    /// A `SegmentGap` outstanding after an empty tail: is the cursor at
    /// the head, or past the retained log?
    GapCheck { then: TailThen },
    /// The replica is being rebuilt from the head commit after a
    /// retention gap (`Action::RebuildReplica` outstanding).
    RetentionRebuild { op: OpId },
    /// `LeaseSwap(renewed)` outstanding (`retry`: after a `wanted_by`
    /// edit was re-read).
    Renew {
        retry: bool,
        /// Issued between two segments of a round's ship loop (the
        /// renewal came due while it shipped): the loop resumes after it.
        mid_ship: bool,
        /// Plan 30 §M10: the object the swap writes. On success the held
        /// lease becomes exactly it (it used to be recomputed at the
        /// result's time, an expiry later than the object's by the
        /// round trip — which also broke the carried-lease match of an
        /// epoch's flush re-claim).
        sent: Box<Lease>,
    },
    /// W2 C3: a round that may not start a segment beside the renewal's
    /// re-read (a quarter of the TTL or less left) waits for the lane's
    /// answer (`Core::on_renew_lane`); it holds no op. The re-read after a
    /// lost swap is not a phase: it runs beside the slot (`RenewLane`).
    RenewLaneWait,
    /// The gate's epoch-marker `SegmentPut` outstanding.
    Marker { attempts: u32 },
    /// M13: the job waits for the gate's `InboxDrain`, which is in flight
    /// beside the job slot (`Core::gate_drain`, `S3For::GateDrain`; the job
    /// holds no op): a renewal that falls due meanwhile is not held up by
    /// it (`Core::on_gate_drain_renew`).
    InboxDrain,
    /// A segment `SegmentPut` outstanding.
    Ship {
        seqs: Vec<u64>,
        /// The delegation origins of `seqs` (`Replica::journal_origins`),
        /// as the segment carries them: raised in `shipped` when it lands.
        origins: Vec<(u64, u64)>,
        seq: Seq,
        payload: Vec<u8>,
        epoch: Epoch,
        /// Plan 30 §M6: the journal seq this segment ships through (the
        /// envelope's `through`).
        through: u64,
        attempts: u32,
        atime_inos: Vec<Ino>,
        purpose: ShipPurpose,
    },
    /// A flush's publish outstanding.
    FlushPublish { op: OpId },
    /// `LeaseSwap(released)` outstanding.
    Release,
    /// Plan 30 §M8: waiting for read delegations to be recalled before
    /// the release CAS.
    RecallBeforeRelease,
    /// The release record's durable write outstanding
    /// (`Action::PersistReleaseRecord`); the CAS goes out at its event
    /// (`on_release_record_persisted`). It holds no op: a stray S3 result
    /// is ignored.
    PersistRelease { rec: (Epoch, i64) },
    /// `LeaseGet` after a release CAS conflict, or after a release CAS
    /// that failed without an answer (`in_doubt`: it may have landed).
    ReleaseReread { in_doubt: bool },
    /// A release in doubt that waited for a read: the node's own re-read
    /// showed the lease standing, and a renewal CAS on the tag it returned is
    /// outstanding (`release_doubt.rs`). It changes the object's version, so
    /// the failed release PUT can never apply after it; the fence is lifted
    /// only when it lands. `sent`: the object it writes.
    ReleaseRenew { sent: Box<Lease> },
    /// A deposition recovery's `RebuildReplica` outstanding.
    Recover { op: OpId },
    /// Acquire: `LeaseGet` outstanding.
    Get,
    /// Plan 43 C1-3: a claim by TTL of a lease whose group may hold
    /// acknowledged rows waits for one member's sealed tail (`SealTail`
    /// outstanding; the state is `BackupState::tf`).
    TailFetch,
    /// Acquire: the CAS outstanding, and the object it writes (adopted
    /// exactly on success — see `Renew::sent`).
    Cas { plan: Plan, sent: Box<Lease> },
    /// Acquire: `LeaseGet` after a CAS that failed without an answer (it
    /// may have landed: `CasFailure::Failed`).
    CasReread { plan: Plan, sent: Box<Lease> },
    /// Acquire (a re-adoption for a forward): `LeaseGet` after the CAS lost
    /// to another write of the lease object. `epoch`: the epoch of the own
    /// lease the lost CAS tried to re-adopt.
    ReadoptReread { epoch: Epoch },
    /// Acquire: `LeaseRequest` sent to `holder`; waiting for its answer.
    /// `epoch_mode`: a continuation epoch's P2P-only handoff.
    LeaseRequest { req: OpId, epoch_mode: bool },
    /// Plan 30 §M10: a TTL takeover's promise check (`promise.rs`); the
    /// plan waits in `pending_plan`.
    PromiseCheck,
    /// A member's epoch probe found S3 back: `LeaseGet` outstanding, to
    /// learn whether the carried lease is still the epoch's (see
    /// `epoch_carrier_checked`).
    EpochCarrierCheck,
}

/// The phases `cursor_free_for_test` probes.
#[cfg(test)]
#[derive(Debug, Clone, Copy)]
pub(crate) enum TestCursorPhase {
    Get,
    Cas,
    CasReread,
    ReadoptReread,
    TailFetch,
    PromiseCheck,
    EpochCarrierCheck,
}

/// The tails `start_tail_for_test` can start.
#[cfg(test)]
#[derive(Debug, Clone, Copy)]
pub(crate) enum TestTail {
    Marker,
    Ship,
    CatchUp,
    /// The probe of an open continuation epoch.
    EpochProbe,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TailThen {
    /// The round's deposition recovery: strand and clear lost after.
    Recover,
    /// The round's ordinary tail.
    Round,
    /// A continuation epoch is open: the round's first step is a probe
    /// (S3 back?) before anything else.
    EpochProbe,
    /// A marker collided: retry the marker.
    Marker,
    /// A ship collided: retry the ship.
    Ship,
    /// Acquire: tail to head before a takeover CAS.
    Takeover,
    /// Acquire: catch up to a handoff's head before re-reading the lease.
    CatchUp,
    /// The tail-to-head control request.
    Control,
}

#[derive(Debug)]
enum What {
    Round {
        poll_triggered: bool,
        head_before: Seq,
        published: bool,
        /// This round closed the continuation epoch.
        epoch_closed: bool,
        /// The release this round issues is the epoch flush's.
        epoch_flush_release: bool,
        /// Deposition recovery: transactions rolled back so far.
        recover_rolled: u64,
        /// Plan 30 §M10 (found by the `epoch-missing-node` scenario): this
        /// round's epoch probe found S3 reachable. Only such a round may
        /// close an open epoch — a round that started before the epoch
        /// opened reaches its upload pass with S3 still down, and closing
        /// there tore the epoch down the instant it activated.
        epoch_probed: bool,
    },
    Acquire {
        reason: &'static str,
        ask_handoff: bool,
        attempts: u32,
        /// A handoff's head to catch up to, and the tails spent on it.
        catch_up: Option<(Seq, u32)>,
    },
    Handoff {
        req: OpId,
        from: NodeId,
        epoch: Epoch,
    },
    TailToHead {
        control: OpId,
    },
    Flush {
        control: OpId,
        stop: bool,
        published: bool,
        /// How often it has asked S3 to renew the lease
        /// ([`Core::stop_flush_renews`]).
        renewals: u8,
        /// The release was begun: a failure from here on is the release's.
        releasing: bool,
    },
}

#[derive(Debug)]
pub(crate) struct Job {
    what: What,
    phase: Phase,
    /// The S3 request this phase is waiting on.
    op: Option<OpId>,
    /// The tail width of the run in flight (saturation check).
    width: usize,
}

impl Job {
    pub fn kind(&self) -> JobKind {
        match self.what {
            What::Round { .. } => JobKind::Round,
            What::Acquire { .. } => JobKind::Acquire,
            What::Handoff { .. } => JobKind::Handoff,
            What::TailToHead { .. } => JobKind::TailToHead,
            What::Flush { .. } => JobKind::Flush,
        }
    }
}

/// The state of a pending takeover gate after one step of it.
pub(super) enum GateStep {
    Done,
    NeedMarker,
    NeedDrain,
    Failed(String),
    /// Plan 30 §M8: the restart quarantine has not passed; draining the
    /// inbox would acknowledge ops (their outcomes ride the log) while a
    /// previous incarnation's read delegations may still be honoured.
    /// Retried like a failure, without the alarm.
    Wait,
}

/// How many of `records` fit in one segment under `cap` bytes
/// (`shipper::records_within_cap`).
fn records_within_cap(records: &[LogRecord], cap: usize) -> Result<usize, String> {
    let mut total = SEGMENT_ENVELOPE_SLACK;
    for (i, rec) in records.iter().enumerate() {
        let len = rec.to_postcard().map_err(|e| e.to_string())?.len();
        if total + len > cap && i > 0 {
            return Ok(i);
        }
        total += len;
    }
    Ok(records.len())
}

/// Whether the log carries everything this node wrote: no journal row and no
/// operation waiting to run again. What cannot be read is not known to be
/// there.
fn own_rows_shipped(replica: &dyn Replica) -> bool {
    matches!(replica.journal_is_empty(), Ok(true))
        && replica.pending_replays().is_ok_and(|q| q.is_empty())
}

impl Core {
    // ---- the slot ----

    /// Queue a job, starting it now if the slot is free. An `Acquire`
    /// coalesces with a queued one; a `Round` with a queued round.
    pub(crate) fn enqueue_job(
        &mut self,
        now: Now,
        req: JobReq,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        // A queued re-adoption (A-1) gives way to an ordinary acquisition
        // coalescing with it: that one claims whatever is claimable.
        if let JobReq::Acquire {
            reason,
            ask_handoff,
        } = &req
        {
            if *reason != READOPT_REASON {
                for q in self.queued_jobs.iter_mut() {
                    if let JobReq::Acquire {
                        reason: queued,
                        ask_handoff: queued_ask,
                    } = q
                    {
                        if *queued == READOPT_REASON {
                            *queued = reason;
                            *queued_ask = *ask_handoff;
                        }
                    }
                }
            }
        }
        // A shutdown does not wait for a release in doubt to be resolved:
        // the process ends, and the record on disk keeps a restart
        // conservative.
        if matches!(req, JobReq::Flush { stop: true, .. }) && self.release_unresolved.is_some() {
            self.give_up_unresolved_release(now, replica, out);
        }
        let dup = self.queued_jobs.iter().any(|q| {
            matches!(
                (q, &req),
                (JobReq::Acquire { .. }, JobReq::Acquire { .. })
                    | (JobReq::Round { .. }, JobReq::Round { .. })
            )
        });
        if dup {
            return;
        }
        if let (Some(job), JobReq::Acquire { .. }) = (&self.job, &req) {
            if job.kind() == JobKind::Acquire {
                return;
            }
        }
        self.queued_jobs.push_back(req);
        if self.job.is_none() {
            self.start_next_job(now, replica, out);
        }
    }

    /// An acquisition is in the slot or queued for it.
    pub(crate) fn acquiring(&self) -> bool {
        self.job
            .as_ref()
            .is_some_and(|j| j.kind() == JobKind::Acquire)
            || self
                .queued_jobs
                .iter()
                .any(|q| matches!(q, JobReq::Acquire { .. }))
    }

    /// An acquisition for `reason` is in the slot or queued for it.
    #[cfg(test)]
    pub(crate) fn acquiring_for(&self, reason: &str) -> bool {
        matches!(
            self.job.as_ref().map(|j| &j.what),
            Some(What::Acquire { reason: r, .. }) if *r == reason
        ) || self
            .queued_jobs
            .iter()
            .any(|q| matches!(q, JobReq::Acquire { reason: r, .. } if *r == reason))
    }

    /// A-1: the acquisition in the slot is a re-adoption for a forward
    /// (`READOPT_REASON`), its takeover gate included.
    pub(crate) fn readopting(&self) -> bool {
        matches!(
            self.job.as_ref().map(|j| &j.what),
            Some(What::Acquire {
                reason: READOPT_REASON,
                ..
            })
        )
    }

    fn start_next_job(&mut self, now: Now, replica: &dyn Replica, out: &mut Vec<Action>) {
        // M7: streamed segments that arrived while the job owned the
        // cursor go in first.
        if self.job.is_none() {
            self.stream_drain(now, replica, out);
        }
        while self.job.is_none() {
            // W2 C3: while the renewal's lane is out only a round starts;
            // every other job stays queued, in order (an acquisition, a
            // handoff or a flush would swap the lease on the tag the
            // renewal is about to learn is stale).
            let next = if self.renew_lane_out() {
                self.queued_jobs
                    .iter()
                    .position(|j| matches!(j, JobReq::Round { .. }))
                    .and_then(|i| self.queued_jobs.remove(i))
            } else {
                self.queued_jobs.pop_front()
            };
            let Some(req) = next else {
                if self.nudged {
                    self.nudged = false;
                    self.arm_poll(now, 0, out);
                }
                return;
            };
            match req {
                JobReq::Round { poll_triggered } => self.begin_round(poll_triggered, out),
                JobReq::Acquire {
                    reason,
                    ask_handoff,
                } => self.begin_acquire(now, reason, ask_handoff, replica, out),
                JobReq::Handoff { req, from, at } => {
                    self.begin_handoff(now, req, from, at, replica, out)
                }
                JobReq::TailToHead { control } => {
                    // Plan 30 §M8: strict reads arriving from now on are
                    // not covered by this tail; they queue the next.
                    if self.rd.read_tail_open == Some(control) {
                        self.rd.read_tail_open = None;
                    }
                    self.job = Some(Job {
                        what: What::TailToHead { control },
                        phase: Phase::Tail {
                            then: TailThen::Control,
                        },
                        op: None,
                        width: 0,
                    });
                    self.issue_tail(out);
                }
                JobReq::Flush { control, stop } => self.begin_flush(now, control, stop, out),
            }
        }
    }

    /// Plan 30 §M7: whether a streamed segment may be applied now. A job
    /// that captured a sequence (a ship or marker PUT in flight, an
    /// acquisition's CAS or gate) owns the cursor; one that is only
    /// uploading or tailing does not — applying the next sequence during a
    /// tail is what the tail itself would do (`apply_incoming` skips a
    /// run's segments below the cursor).
    ///
    /// W2: an acquisition whose lease read is out (`Phase::Get` with its
    /// `LeaseGet` issued) is free too, like its `LeaseRequest` wait. The
    /// read touches no replica state until its answer, and
    /// `acquire_classified` reads everything it decides from at the answer
    /// (the lease note, `bk.sealed`, sealer keys, role, member epochs, the
    /// ship cursor), so a segment applied meanwhile is simply part of that
    /// state. Nothing is captured at the issue: a takeover claim tails from
    /// `ship.next_seq` before its CAS, a non-takeover claim follows the
    /// catch-up tail and is tailed by its gate (`claim_plan`). A slow read
    /// must not hold back the root's segments (a `ReleaseCut` row woken at
    /// its arrival, ADR-64 R5b). Not free: the initial `Phase::Get` (no
    /// read out yet; `begin_acquire` can go on to the gate from it), and
    /// every phase past the decision (`Cas`, `CasReread`, `ReadoptReread`,
    /// `TailFetch`, `PromiseCheck`, `EpochCarrierCheck`). The second caller,
    /// `on_stream_ahead` (backup.rs), installs pre-S3 stream-ahead batches
    /// during that read instead of parking them, as during a `Tail`
    /// (counted `stream_ahead_in_acquire_read`). Also during that read,
    /// `stream_drain`'s tail asks for an immediate poll (`nudge`: it sets
    /// `nudged` while a job is out, so a round follows the acquisition) when
    /// the stream shows a gap or a head ahead of the cursor (counted
    /// `stream_nudges_in_acquire_read`), as it does after a `Tail`.
    pub(crate) fn cursor_free(&self) -> bool {
        let Some(job) = &self.job else {
            return true;
        };
        // Exhaustive: a new phase defaults to owning the cursor.
        match &job.phase {
            // (An acquisition waiting for the holder's answer to its
            // lease request touches no replica state until the answer
            // comes, and then tails anyway: a claim of a placement offer
            // must not freeze this node's view of the holder's writes
            // for as long as the holder takes to answer — up to the
            // request timeout, `visibility-s3-latency`.)
            Phase::Upload | Phase::Tail { .. } | Phase::LeaseRequest { .. } => true,
            Phase::Get => job.kind() == JobKind::Acquire && job.op.is_some(),
            Phase::GapCheck { .. }
            | Phase::RetentionRebuild { .. }
            | Phase::Renew { .. }
            | Phase::RenewLaneWait
            | Phase::Marker { .. }
            | Phase::InboxDrain
            | Phase::Ship { .. }
            | Phase::FlushPublish { .. }
            | Phase::Release
            | Phase::RecallBeforeRelease
            | Phase::PersistRelease { .. }
            | Phase::ReleaseReread { .. }
            | Phase::ReleaseRenew { .. }
            | Phase::Recover { .. }
            | Phase::TailFetch
            | Phase::Cas { .. }
            | Phase::CasReread { .. }
            | Phase::ReadoptReread { .. }
            | Phase::PromiseCheck
            | Phase::EpochCarrierCheck => false,
        }
    }

    /// Whether the cursor is free only because an acquisition's lease read
    /// is out (W2): the segments applied now are counted.
    pub(crate) fn in_acquire_read(&self) -> bool {
        self.job.as_ref().is_some_and(|j| {
            matches!(j.phase, Phase::Get) && j.kind() == JobKind::Acquire && j.op.is_some()
        })
    }

    fn set_phase(&mut self, phase: Phase, op: Option<OpId>) {
        if let Some(job) = self.job.as_mut() {
            job.phase = phase;
            job.op = op;
        }
    }

    /// The release re-read's phase for a release in doubt, with `op` the
    /// node's own outstanding re-read (`None`: waiting on the timer and the
    /// peers, `release_doubt.rs`).
    pub(super) fn set_release_reread_phase(&mut self, op: Option<OpId>) {
        self.set_phase(Phase::ReleaseReread { in_doubt: true }, op);
    }

    /// The in-doubt release's CAS is out again.
    pub(super) fn set_phase_release(&mut self, op: OpId) {
        self.set_phase(Phase::Release, Some(op));
    }

    /// The in-doubt release's renewal CAS is out.
    pub(super) fn set_phase_release_renew(&mut self, sent: Lease, op: OpId) {
        self.set_phase(
            Phase::ReleaseRenew {
                sent: Box::new(sent),
            },
            Some(op),
        );
    }

    /// The job in the slot is a shutdown flush (`Control::Shutdown`).
    pub(super) fn job_is_stop_flush(&self) -> bool {
        matches!(
            self.job.as_ref().map(|j| &j.what),
            Some(What::Flush { stop: true, .. })
        )
    }

    /// A shutdown flush ships or publishes: it looks at the journal again
    /// ([`Self::flush_continue`]) before it gives the lease up.
    pub(super) fn stop_flush_ships(&self) -> bool {
        self.job_is_stop_flush()
            && self.job.as_ref().is_some_and(|j| match &j.phase {
                Phase::FlushPublish { .. } => true,
                Phase::Ship { purpose, .. } => matches!(purpose, ShipPurpose::Journal),
                _ => false,
            })
    }

    /// A shutdown flush waits in the queue.
    pub(super) fn stop_flush_queued(&self) -> bool {
        self.queued_jobs
            .iter()
            .any(|q| matches!(q, JobReq::Flush { stop: true, .. }))
    }

    /// The job in the slot waits for no S3 request of its own.
    pub(super) fn job_has_no_op(&self) -> bool {
        self.job.as_ref().is_some_and(|j| j.op.is_none())
    }

    pub(crate) fn start_round(&mut self, now: Now, replica: &dyn Replica, out: &mut Vec<Action>) {
        self.enqueue_job(
            now,
            JobReq::Round {
                poll_triggered: true,
            },
            replica,
            out,
        );
    }

    // ---- shared steps ----

    /// Test only: a job whose tail for `then` is outstanding, the state a
    /// marker conflict, a ship conflict or a handoff's catch-up leaves
    /// (their real paths are long; this approximates them).
    #[cfg(test)]
    pub(crate) fn start_tail_for_test(&mut self, then: TestTail, out: &mut Vec<Action>) {
        let (what, then) = match then {
            TestTail::Marker | TestTail::Ship | TestTail::EpochProbe => (
                What::Round {
                    poll_triggered: false,
                    head_before: 0,
                    published: false,
                    epoch_closed: false,
                    epoch_flush_release: false,
                    recover_rolled: 0,
                    epoch_probed: false,
                },
                match then {
                    TestTail::Marker => TailThen::Marker,
                    TestTail::EpochProbe => TailThen::EpochProbe,
                    TestTail::Ship | TestTail::CatchUp => TailThen::Ship,
                },
            ),
            TestTail::CatchUp => (
                What::Acquire {
                    reason: "test",
                    ask_handoff: false,
                    attempts: 0,
                    catch_up: None,
                },
                TailThen::CatchUp,
            ),
        };
        self.job = Some(Job {
            what,
            phase: Phase::Tail { then },
            op: None,
            width: 0,
        });
        self.issue_tail(out);
    }

    /// `cursor_free` of an acquisition (`acquire`) or a round parked in
    /// `phase`, with its S3 request out (`with_op`) or not; the job in place
    /// is put back.
    #[cfg(test)]
    pub(crate) fn cursor_free_for_test(
        &mut self,
        acquire: bool,
        phase: TestCursorPhase,
        with_op: bool,
    ) -> bool {
        let lease = || Box::new(Lease::granted("p0", 1, 1, 1000));
        let phase = match phase {
            TestCursorPhase::Get => Phase::Get,
            TestCursorPhase::Cas => Phase::Cas {
                plan: Plan::Create,
                sent: lease(),
            },
            TestCursorPhase::CasReread => Phase::CasReread {
                plan: Plan::Create,
                sent: lease(),
            },
            TestCursorPhase::ReadoptReread => Phase::ReadoptReread { epoch: 1 },
            TestCursorPhase::TailFetch => Phase::TailFetch,
            TestCursorPhase::PromiseCheck => Phase::PromiseCheck,
            TestCursorPhase::EpochCarrierCheck => Phase::EpochCarrierCheck,
        };
        let what = if acquire {
            What::Acquire {
                reason: "test",
                ask_handoff: false,
                attempts: 0,
                catch_up: None,
            }
        } else {
            What::Round {
                poll_triggered: false,
                head_before: 0,
                published: false,
                epoch_closed: false,
                epoch_flush_release: false,
                recover_rolled: 0,
                epoch_probed: false,
            }
        };
        let op = with_op.then(|| self.op_id());
        let saved = self.job.replace(Job {
            what,
            phase,
            op,
            width: 0,
        });
        let free = self.cursor_free();
        self.job = saved;
        free
    }

    fn issue_tail(&mut self, out: &mut Vec<Action>) {
        let width = self.cfg.tail_width.max(1);
        self.issue_tail_width(width, out);
    }

    fn issue_tail_width(&mut self, width: usize, out: &mut Vec<Action>) {
        let from = self.ship.next_seq;
        let op = self.issue_s3(S3Op::SegmentRun { from, width }, S3For::Job, out);
        if let Some(job) = self.job.as_mut() {
            job.op = Some(op);
            job.width = width;
        }
    }

    // ---- the retention gap check (DESIGN.md §14 "Falling behind
    // segment GC") ----
    //
    // A GET-next `404` cannot tell "at head" from "pruned past": GC
    // deletes segments below the head commit's `applied` minus the
    // retention window once they are old enough, and a replica that was
    // offline (or partitioned) past that point probes a deleted slot for
    // ever, believing itself current — and, worse, could CAS-create its
    // takeover marker into that deleted slot and fork the log. One LIST
    // with offset answers exactly (`S3Op::SegmentGap`): nothing at or
    // after the cursor means head; a later segment means the range was
    // pruned and the replica must be rebuilt from the head commit.
    //
    // When it runs: always before a takeover CAS, unless the acquisition
    // reached a handoff's reported head (segments above a holder's head
    // are above every floor any round could have used: floors come from
    // commits, commits from holders, and the CAS fences any later
    // holder). For a follower's rounds: when a gossip hint or the stream's
    // reported head lies at or past the cursor (rate-limited), and as a
    // backstop every `gap_check_ms` — plus once on the first empty probe
    // after a mount. A holder never checks: it is the sole appender.

    /// Whether the empty tail just applied should be followed by a LIST
    /// before `then` proceeds.
    fn gap_check_due(&self, now: Now, then: TailThen) -> bool {
        if self.lease.ship_epoch(now, &self.cfg).is_some() && !self.lease.lost {
            return false;
        }
        let next = self.ship.next_seq;
        match then {
            TailThen::Takeover | TailThen::CatchUp => {
                !self.catch_up_reached() && !self.readopting_own_lease()
            }
            TailThen::Round | TailThen::Control | TailThen::Recover => {
                let since = self
                    .gap_checked_at
                    .map(|at| now.wait.since(at))
                    .unwrap_or(i64::MAX);
                let hinted = self.stream_hinted() >= next
                    || self.stream_head().is_some_and(|head| head >= next);
                (hinted && since >= self.cfg.gap_hint_check_ms as i64)
                    || since >= self.cfg.gap_check_ms as i64
            }
            TailThen::EpochProbe | TailThen::Marker | TailThen::Ship => false,
        }
    }

    /// M4's re-adoption of this node's own lease after a restart: the
    /// object still names this node, so nobody else has appended since it
    /// last did, and its cursor is the head. Exact, and not a clock
    /// judgment: had another node taken the lease, the object would name
    /// that node.
    fn readopting_own_lease(&self) -> bool {
        matches!(
            &self.pending_plan,
            Some(Plan::Claim { prev, .. }) if prev.holder == self.cfg.node_id
        )
    }

    /// An acquisition that caught up to a handoff's reported head: the
    /// cursor is provably above every retention floor.
    fn catch_up_reached(&self) -> bool {
        matches!(
            self.job.as_ref().map(|j| &j.what),
            Some(What::Acquire {
                catch_up: Some((target, _)),
                ..
            }) if self.ship.head_seq >= *target
        )
    }

    fn issue_gap_check(&mut self, then: TailThen, out: &mut Vec<Action>) {
        let from = self.ship.next_seq;
        let op = self.issue_s3(S3Op::SegmentGap { from }, S3For::Job, out);
        self.set_phase(Phase::GapCheck { then }, Some(op));
    }

    fn after_gap_check(
        &mut self,
        now: Now,
        then: TailThen,
        first: Option<Seq>,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        self.gap_checked_at = Some(now.wait);
        let next = self.ship.next_seq;
        match first {
            None => {
                // At head. A catch-up whose target lies beyond what exists
                // (the departing holder counted a segment that never
                // landed) is complete as far as the log goes.
                if let Some(What::Acquire {
                    catch_up: Some((target, _)),
                    ..
                }) = self.job.as_mut().map(|j| &mut j.what)
                {
                    *target = (*target).min(self.ship.head_seq);
                }
                self.hold_at_head(replica);
                self.after_tail(now, then, replica, out);
            }
            Some(first) if first <= next => {
                // A segment landed between the probe and the LIST.
                self.set_phase(Phase::Tail { then }, None);
                self.issue_tail(out);
            }
            Some(first) => {
                tracing::error!(
                    node = self.cfg.node_id,
                    cursor = next,
                    first_retained = first,
                    journal = replica.journal_len().unwrap_or(0),
                    "the log was pruned past this replica's position; \
                     rebuilding the replica from the head commit"
                );
                self.stats.retention_gaps += 1;
                self.pending_plan = None;
                let op = self.op_id();
                self.set_phase(Phase::RetentionRebuild { op }, Some(op));
                out.push(Action::RebuildReplica { op });
            }
        }
    }

    /// The retention rebuild finished: the cursor restarts from the
    /// rebuilt replica's applied position (the head commit's, plus the
    /// retained log after it) and the job ends — a round quietly, an
    /// acquisition unacquired (its op retries from the new position), a
    /// tail-to-head answered.
    fn retention_rebuild_done(
        &mut self,
        now: Now,
        ok: bool,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let error = if ok {
            let applied = replica.applied_seq_known();
            self.ship.next_seq = applied + 1;
            self.ship.head_seq = applied;
            // The fencing floor follows the rebuilt position too (Q20 (h)).
            self.ship.max_epoch = self.ship.max_epoch.max(replica.applied_epoch());
            replica.clear_streamed();
            tracing::warn!(
                node = self.cfg.node_id,
                applied,
                "replica rebuilt from the head commit after a log retention gap"
            );
            None
        } else {
            Some("rebuilding the replica after a log retention gap failed".to_string())
        };
        match self.job.as_ref().map(|j| j.kind()) {
            Some(JobKind::Acquire) => self.finish_acquire(now, false, replica, out),
            Some(JobKind::TailToHead) => {
                if let Some(Job {
                    what: What::TailToHead { control },
                    ..
                }) = self.job.take()
                {
                    let result = match error {
                        None => Ok(ControlOk::Done),
                        Some(error) => Err(error),
                    };
                    self.read_tail_done(control, &result, out);
                    self.debug_assert_tail_done(control, out);
                }
                self.start_next_job(now, replica, out);
            }
            _ => self.finish_round(now, error, replica, out),
        }
    }

    /// Apply a probed run. `Ok(true)` when the run was saturated (the
    /// caller probes again).
    ///
    /// `round`: a round's tail, which a live log stream may race — a
    /// tail leaves the cursor free, so the stream applies what arrives
    /// while the GETs are out. A run whose last segment the stream had
    /// already applied is then no sign that S3 is ahead of this node:
    /// the stream reached the run's end first, and this round's follow-up
    /// would be a full-width run of 404s (`visibility-after-burst`: the
    /// one-GET backstop probe "hit" the marker the stream had just
    /// delivered, and 16 GETs followed — 17 tail GETs in about one run
    /// in three). An acquisition's tail keeps probing on any full run:
    /// it must reach the head before its CAS.
    fn apply_run(
        &mut self,
        now: Now,
        run: Vec<(Seq, Vec<u8>)>,
        round: bool,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> Result<bool, String> {
        let width = self.job.as_ref().map(|j| j.width).unwrap_or(1);
        let n = run.len();
        let mut last_new = false;
        for (seq, payload) in run {
            last_new = seq >= self.ship.next_seq;
            self.apply_incoming(now, seq, &payload, replica, out)
                .map_err(|e| e.to_string())?;
        }
        if n > 0 {
            self.stats.segments_applied += n as u64;
            self.answer_awaiting_log(now, replica, out);
            self.answer_forwarded_barriers(replica, out);
        }
        Ok(n >= width && n > 0 && (last_new || !round))
    }

    /// A node without a lease, hold or lost mark strands the delegates'
    /// rows it appended as an older tenure's root and never shipped, once it
    /// has applied the epoch `floor` of a newer tenure: that tenure's log can
    /// not carry them, and a node that applied `floor` cannot ship an older
    /// epoch's rows. They are rolled back, kept as member copies and leave
    /// the stream index (`Replica::strand_appended_below`). Idempotent and
    /// keyed on persisted state (the journal rows' epochs, the replica's
    /// applied epoch), so a crash between the segment's apply and this
    /// strand is repaired at the next start ([`Core::start`]) or segment.
    pub(crate) fn strand_unshipped_appends(
        &mut self,
        floor: Epoch,
        replica: &dyn Replica,
    ) -> Result<(), constellation_meta::MetaError> {
        if floor == 0 || self.lease.held.is_some() || self.lease.epoch_held() || self.lease.lost {
            return Ok(());
        }
        let stranded = replica.strand_appended_below(floor)?;
        self.ship.strand_owed = false;
        if stranded.any() {
            self.stats.local_rolled_back += (stranded.locals + stranded.deleg_member_copied) as u64;
            self.note_committed_stranded(&stranded);
            replica.clear_streamed();
            tracing::warn!(
                node = self.cfg.node_id,
                epoch = floor,
                rows = stranded.deleg_member_copied,
                "a newer tenure began: this node's unshipped appends of an older \
                 tenure are kept as member copies"
            );
        }
        Ok(())
    }

    /// Retry the strand owed to a newer tenure, if one is owed: at every
    /// applied foreign segment and at every poll, so a store error on a quiet
    /// log does not leave the rows in the journal until the next segment.
    pub(crate) fn retry_owed_strand(&mut self, seq: Seq, epoch: Epoch, replica: &dyn Replica) {
        if !self.ship.strand_owed {
            return;
        }
        if let Err(error) = self.strand_unshipped_appends(replica.applied_epoch(), replica) {
            tracing::error!(
                node = self.cfg.node_id,
                seq,
                epoch,
                %error,
                "stranding the unshipped appends of an older tenure failed; retried at \
                 the next applied segment or poll"
            );
        }
    }

    /// Whether a segment of `epoch` comes after one of a later epoch: no replica applies it.
    fn fenced(&self, epoch: Epoch) -> bool {
        epoch > 0 && epoch < self.ship.max_epoch
    }

    /// The journal rows of `seg`, a segment of this node's own that the log has at `seq`:
    /// acknowledged. `None`: a deposition took them back out of the journal after the PUT (ADR-59
    /// part B, D2). What the ack of the `DropHeld` among them would have done is done, and the
    /// segment is to be applied like another node's: its other rows are no longer in effect here.
    fn own_journal_rows(
        &mut self,
        seq: Seq,
        seg: &segment::Segment,
        marker: bool,
        replica: &dyn Replica,
    ) -> anyhow::Result<Option<Vec<u64>>> {
        let rows: Vec<LogRecord> = seg
            .records
            .iter()
            .filter(|r| !is_marker_record(r))
            .cloned()
            .collect();
        match replica.journal_head_matching(&rows)? {
            Some(_) if marker => {
                replica.ack_own_marker(seq, seg.journal_pos(), &seg.records)?;
                Ok(Some(Vec::new()))
            }
            Some(seqs) => {
                let origins = replica.try_journal_origins(&seqs)?;
                let segment = Some((seg.journal_pos(), &rows[..]));
                replica.ack_journal(&seqs, &origins, seq, segment)?;
                Ok(Some(seqs))
            }
            // (Nothing of a fenced one is in the log. The caller says so.)
            None if self.fenced(seg.epoch)
                && rows.iter().any(|r| matches!(r, LogRecord::DropHeld { .. })) =>
            {
                Ok(None)
            }
            None if replica.own_drop_segment(seg.epoch, &rows, &seg.rows)? => Ok(None),
            None => {
                // Every round meets it again: warn once for each segment.
                if self.ship.own_mismatch.replace(seq) != Some(seq) {
                    tracing::warn!(
                        node = self.cfg.node_id,
                        seq,
                        "{}",
                        super::CANNOT_FOLLOW_WARNING
                    );
                }
                anyhow::bail!(
                    "segment {seq} claims our node id {} but does not match the journal: \
                     state dir reuse or id collision",
                    self.cfg.node_id
                )
            }
        }
    }

    /// `Shipper::apply_decoded_segment`: own-segment recovery, epoch
    /// fencing, or a foreign apply that strands what it supersedes.
    pub(crate) fn apply_incoming(
        &mut self,
        now: Now,
        seq: Seq,
        payload: &[u8],
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> anyhow::Result<()> {
        if seq < self.ship.next_seq {
            return Ok(());
        }
        anyhow::ensure!(
            seq == self.ship.next_seq,
            "segment {seq} arrived before {}",
            self.ship.next_seq
        );
        let seg = match segment::decode(payload) {
            Ok(seg) => seg,
            Err(error) => {
                // Set here, for every kind of job: a claim's tail clears it too, and
                // only a failed round sets it.
                let said = segment::unreadable(seq, &error);
                self.ship.last_error = Some(said.clone());
                anyhow::bail!(said);
            }
        };
        let own = seg.node == self.cfg.node_id;
        let marker = own && seg.records.iter().all(is_marker_record);
        let journaled = if own {
            self.own_journal_rows(seq, &seg, marker, replica)?
        } else {
            None
        };
        if let Some(seqs) = journaled {
            self.stats.own_recovered += 1;
            // Plan 30 §M9: durable in the log, whichever way we learned it.
            self.note_shipped_in(seg.epoch, &seqs, seg.through);
            // M12 round 2 (long-sessions seed 10146): the segment is in
            // the window a forward reply's `base` is computed from, like
            // one whose PUT answered — or a reply names a base below a
            // rename this segment carried, and the requester's shadow
            // installs on a state where the name still exists (its
            // create skipped, the inode never materialised: node 1 ended
            // with a dentry to an inode it did not have).
            self.note_shipped_touches(seq, &seg.records);
            tracing::info!(
                node = self.cfg.node_id,
                seq,
                records = seg.records.len(),
                "recovered unacked segment"
            );
            // A marker whose PUT landed but whose reply was lost: the gate
            // need not ship another.
            if marker {
                if let Some(gate) = self.lease.gate.as_mut() {
                    if gate.epoch == seg.epoch && !gate.fence_only {
                        gate.marker_shipped = true;
                    }
                }
            }
        } else if self.fenced(seg.epoch) {
            self.stats.fenced += 1;
            tracing::error!(
                node = self.cfg.node_id,
                seq,
                epoch = seg.epoch,
                max_epoch = self.ship.max_epoch,
                "FENCING VIOLATION: segment from a superseded lease epoch; skipping"
            );
            replica.skip_segment(seq)?;
        } else {
            // Plan 43 C1-4: a backup whose holder's tenure a newer epoch's
            // segment ends keeps its tail as a member copy *before* the
            // segment is applied: the marker's `TailFollowsThrough` and the
            // re-shipped rows' identities that follow it are what drop and
            // retire the copy, and they find it there. (Not the tail that this
            // node's own claim carries.)
            // A role whose read failed at start is read first. If that fails again the tail stays
            // as it is, and the next segment asks again.
            let _ = self.read_role_again(replica);
            if let Some(role) = self.bk.role.filter(|r| r.epoch < seg.epoch) {
                if !self.claim_carries(role.epoch, seg.epoch, replica)
                    && self.keep_tail_as_member_copy(role, replica)
                {
                    self.drop_ended_tail(replica);
                }
            }
            // ADR-64 (R5b, round 8): a segment that carries the cut row and
            // the release row of one subtree takes the settle's keys past
            // the cut in its one apply: the waiting settles it concerns are
            // noted before.
            let cut_dirs: BTreeSet<(u64, constellation_fs_core::Ino)> = seg
                .records
                .iter()
                .flat_map(|r| match r {
                    LogRecord::ReleaseCut { gen, dirs, .. } => {
                        dirs.iter().map(|d| (*gen, *d)).collect::<Vec<_>>()
                    }
                    _ => Vec::new(),
                })
                .collect();
            let cut_gens: BTreeSet<u64> = cut_dirs.iter().map(|(g, _)| *g).collect();
            let cut_nodes: BTreeSet<NodeId> = seg
                .records
                .iter()
                .filter_map(|r| match r {
                    LogRecord::ReleaseCut { node, .. } => Some(*node),
                    _ => None,
                })
                .collect();
            // (F2c: the shipper of a segment that carried a cut is taken as
            // alive for either delivery path; ADR-64 round 9 records the cost
            // of a polled one.)
            let alive = (seg.node != self.cfg.node_id).then_some(seg.node);
            let waiting_cut = if cut_gens.is_empty() {
                BTreeSet::new()
            } else {
                self.settles_waiting_cut(&cut_nodes, &cut_dirs, replica)
            };
            let applied = replica.apply_shipped(
                own,
                seq,
                seg.epoch,
                seg.through,
                &seg.rows,
                &seg.origins,
                &seg.records,
            )?;
            tracing::debug!(
                node = self.cfg.node_id,
                seq,
                epoch = seg.epoch,
                from = seg.node,
                records = seg.records.len(),
                retired = applied.retired,
                skipped = applied.skipped,
                rows = ?seg.rows,
                through = seg.through,
                own,
                "applied a segment of the log"
            );
            self.stats.own_recovered += own as u64;
            self.stats.conflicts += applied.skipped as u64;
            if applied.stranded.any() {
                self.stats.speculation_rolled_back +=
                    (applied.stranded.shadows + applied.stranded.hints) as u64;
                self.stats.local_rolled_back +=
                    (applied.stranded.locals + applied.stranded.member_copied) as u64;
                self.note_committed_stranded(&applied.stranded);
            }
            self.stats.member_copies_retired += applied.member.retired as u64;
            self.stats.member_copies_dropped += applied.member.dropped as u64;
            self.stats.member_copies_abandoned += applied.member.abandoned as u64;
            // A newer tenure strands what the old one streamed ahead: the
            // stream's watermark no longer stands for this replica.
            if applied.stranded.any() || seg.epoch > self.ship.max_epoch {
                replica.clear_streamed();
            }
            // A segment above the epoch we hold is a deposition: only a
            // lease CAS winner can have written it. Plan 30 §M9: give the
            // lease up at once (a fast takeover's fence), not at the next
            // renewal — a deposed holder must stop answering strict reads
            // as soon as it can know.
            if let Some(mine) = self.lease.epoch() {
                if seg.epoch > mine && !self.lease.lost && !self.lease.epoch_held() {
                    self.ship.renew_now = true;
                    if self.lease.held.is_some() {
                        self.deposed(now, seg.node, seg.epoch, mine, replica, out);
                    }
                }
            }
            // A node that holds no lease (a restarted old root) and meets a
            // newer tenure's first segment: the delegates' rows it appended
            // under its own older tenure and never shipped are not in that
            // tenure's log. Strand them now, for the reads that would see
            // them. The strand is owed until it succeeds and is retried from
            // the persisted applied epoch at every applied foreign segment
            // (it is idempotent); a failure never holds the fencing floor
            // down, or an older tenure's straggler would pass the fence.
            if seg.epoch > self.ship.max_epoch {
                self.ship.strand_owed = true;
            }
            self.retry_owed_strand(seq, seg.epoch, replica);
            if seg.node != 0 && !own && seg.epoch >= self.ship.max_epoch {
                self.lease.name_holder(seg.node, self.clk.honour);
            }
            // Plan 30 §M9: a backup's tail is trimmed by the log itself;
            // the pre-S3 stream cursor follows the log.
            self.backup_note_segment(seg.epoch, seg.through, &seg.rows, replica);
            // Plan 30 §M11: a delegate's reply base is the last *applied*
            // segment that touched the keys (it ships nothing itself);
            // and the table may have changed.
            if !self.dl.mine.is_empty() {
                self.note_shipped_touches(seq, &seg.records);
            }
            // ADR-64 (R4): a successor root learns a delegate's cut from the
            // log; the settles it parked on that generation are answered.
            if !cut_gens.is_empty() {
                self.root_cut_seen(now, &cut_gens, replica, out);
                // (R5b: and a requester's own settle, waiting out a retry,
                // sent to the root whose segment carried the cut.)
                self.settles_cut_seen(now, &cut_nodes, &waiting_cut, alive, replica, out);
            }
            self.note_abandoned_nodes(now, &seg.records);
            if seg.records.iter().any(|r| {
                matches!(
                    r,
                    LogRecord::DelegateNode { .. }
                        | LogRecord::SubtreeReleased { .. }
                        | LogRecord::StreamReleased { .. }
                        | LogRecord::DelegateNodeEnded { .. }
                        | LogRecord::DelegateNodeGroup { .. }
                        | LogRecord::NodeLeaving { .. }
                )
            }) {
                self.delegation_sync(now, replica, out);
            }
        }
        self.ship.max_epoch = self.ship.max_epoch.max(seg.epoch);
        self.ship.next_seq = seq + 1;
        self.ship.head_seq = self.ship.head_seq.max(seq);
        self.ship.last_error = None;
        // Plan 30 §M9: pre-S3 batches that overtook this segment.
        self.retry_stream_ahead(now, replica, out);
        // M7: a holder streams what its cursor passes, read back from S3
        // included (its own unacked segments), so subscribers never miss
        // a sequence it knows.
        self.stream_passed(now, seq, seg.epoch, payload, out);
        Ok(())
    }

    /// ADR-90 (amendment of 2026-12-22): the nodes whose stream a root's
    /// operator abandoned, from the log's `GroupAbandoned { gen }` beside the
    /// generation's end. This node may be the next root, and must grant them
    /// nothing either until it has heard from them itself. (The abandon's two
    /// rows are one transaction, which no segment splits.) A later grant to the
    /// node, by a root that has heard from it, ends the mark: a replica that
    /// catches up late stamps it long after the node came back.
    fn note_abandoned_nodes(&mut self, now: Now, records: &[LogRecord]) {
        for r in records {
            if let LogRecord::DelegateNode { node, .. } = r {
                self.dl.abandoned_at.remove(node);
            }
            let LogRecord::GroupAbandoned { gen: given_up, .. } = r else {
                continue;
            };
            for e in records {
                if let LogRecord::DelegateNodeEnded { node, gen, .. } = e {
                    if gen == given_up && *node != self.cfg.node_id {
                        self.dl.abandoned_at.insert(*node, now.wait);
                    }
                }
            }
        }
    }

    /// The payload of a segment to upload: every upload is built here. One with a drop
    /// goes out only if the store was synced for exactly its rows (ADR-138).
    pub(super) fn segment_to_upload(
        &self,
        epoch: Epoch,
        through: u64,
        seqs: &[u64],
        origins: &[(u64, u64)],
        records: &[LogRecord],
    ) -> Result<Vec<u8>, String> {
        let is_drop = |r: &LogRecord| matches!(r, LogRecord::DropHeld { .. });
        let synced = !seqs.is_empty() && self.ship.drop_synced == seqs;
        if records.iter().any(is_drop) && !synced {
            return Err(format!(
                "a drop in rows {seqs:?} is not uploaded: the store was synced for rows {:?}",
                self.ship.drop_synced
            ));
        }
        segment::encode(self.cfg.node_id, epoch, through, seqs, origins, records)
            .map_err(|e| e.to_string())
    }

    /// Take the next batch (with ride-along atime) and PUT it. `false`
    /// when the journal is empty (or this node may not ship).
    fn issue_ship(
        &mut self,
        now: Now,
        attempts: u32,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> Result<bool, String> {
        if self.skip_ship {
            return Ok(false);
        }
        let Some(epoch) = self.lease.journal_ship_epoch(now, &self.cfg) else {
            tracing::debug!(
                node = self.cfg.node_id,
                held = self.lease.held.is_some(),
                lost = self.lease.lost,
                gate = self.lease.gate.is_some(),
                "not shipping: no ship epoch"
            );
            return Ok(false);
        };
        // b677 tripwire: a tenure whose committed rows left the journal for
        // this node's member copy of its epoch is over (`recover_deposed`
        // sealed it); a segment of that epoch from here would pass the copy
        // (`member.rs` rule 1) and strand the members' streamed rows. No
        // path revives it; if one does, the node ends the tenure it holds
        // (deposed -> strand -> claim at the next epoch) instead of
        // shipping. The sim fails a seed that counts one.
        if self.bk.member_epochs.contains(&epoch) {
            self.stats.ship_over_own_member_copy += 1;
            tracing::error!(
                node = self.cfg.node_id,
                epoch,
                "a segment of an epoch this node holds the member copy of: not shipped, the tenure ends"
            );
            if self.bk.sealed < epoch && replica.backup_seal(epoch) {
                self.bk.sealed = epoch;
            }
            if self.lease.held.is_some() {
                self.deposed(now, 0, epoch.saturating_add(1), epoch, replica, out);
            }
            return Ok(false);
        }
        let batch = replica
            .take_journal(self.cfg.segment_batch)
            .map_err(|e| e.to_string())?;
        if batch.is_empty() {
            tracing::trace!(node = self.cfg.node_id, "not shipping: empty batch");
            return Ok(false);
        }
        let mut records: Vec<LogRecord> = batch.iter().map(|(_, r)| r.clone()).collect();
        let journaled = records.len();
        // Ride-along atime drain (plan 20): a write segment is going out
        // anyway, so fold in the pending read-time bumps. Cleared only
        // after the PUT succeeds.
        let atime_rows = replica
            .take_atime(self.cfg.segment_batch)
            .map_err(|e| e.to_string())?;
        for (ino, atime_ns, time_ns) in &atime_rows {
            records.push(LogRecord::Atime {
                ino: *ino,
                atime_ns: *atime_ns,
                time_ns: *time_ns,
            });
        }
        // Cut to what fits in one segment, never inside a transaction
        // (plan 30 §M3b): the atime rows sit at the end and go first.
        let fits = records_within_cap(&records, self.cfg.segment_max_bytes)?;
        let (shipped_journal, shipped_atime) = if fits >= journaled {
            (journaled, fits - journaled)
        } else {
            (
                replica
                    .whole_tx_prefix(&batch, fits)
                    .map_err(|e| e.to_string())?,
                0,
            )
        };
        records.truncate(shipped_journal + shipped_atime);
        let seqs: Vec<u64> = batch[..shipped_journal].iter().map(|(s, _)| *s).collect();
        let atime_inos: Vec<Ino> = atime_rows[..shipped_atime]
            .iter()
            .map(|(ino, _, _)| *ino)
            .collect();
        // Plan 30 §M6: every journal row at or below `through` will have
        // shipped once this lands (a held-back transaction — M4 — stops
        // it below itself): the acked watermark this ship will leave.
        let through = replica
            .journal_through_after(&seqs)
            .map_err(|e| e.to_string())?;
        // Plan 30 §M11: each row's delegation origin rides the envelope.
        let origins = replica
            .try_journal_origins(&seqs)
            .map_err(|e| e.to_string())?;
        if origins.iter().any(|o| o.0 != 0) {
            tracing::trace!(
                node = self.cfg.node_id,
                ?seqs,
                ?origins,
                "shipping delegate origins"
            );
        }
        // A drop that the log has under this node's numbers is on this node's disk:
        // a power loss would give the numbers to other changes (ADR-138). Every row
        // that a node ships of its journal goes through here.
        if records
            .iter()
            .any(|r| matches!(r, LogRecord::DropHeld { .. }))
        {
            replica.sync().map_err(|e| e.to_string())?;
            self.ship.drop_synced.clone_from(&seqs);
            #[cfg(test)]
            if self.ship.drops_not_noted > 0 {
                self.ship.drops_not_noted -= 1;
                self.ship.drop_synced.clear();
            }
        }
        let payload = self.segment_to_upload(epoch, through, &seqs, &origins, &records)?;
        let seq = self.ship.next_seq;
        let op = self.issue_s3(
            S3Op::SegmentPut {
                seq,
                payload: payload.clone(),
            },
            S3For::Job,
            out,
        );
        self.set_phase(
            Phase::Ship {
                seqs,
                origins,
                seq,
                payload,
                epoch,
                through,
                attempts,
                atime_inos,
                purpose: ShipPurpose::Journal,
            },
            Some(op),
        );
        Ok(true)
    }

    /// An atime-only segment (plan 20 / plan 29 M3b): `false` when there
    /// is nothing pending or this node may not ship.
    fn issue_atime_ship(
        &mut self,
        now: Now,
        attempts: u32,
        purpose: ShipPurpose,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> bool {
        if self.skip_ship {
            return false;
        }
        let Some(epoch) = self.lease.ship_epoch(now, &self.cfg) else {
            return false;
        };
        let rows = match replica.take_atime(self.cfg.segment_batch) {
            Ok(r) if !r.is_empty() => r,
            Ok(_) => return false,
            Err(e) => {
                tracing::debug!(node = self.cfg.node_id, error = %e, "atime drain read failed");
                if purpose == ShipPurpose::AtimeBeforeRelease {
                    let _ = replica.drop_atime();
                }
                return false;
            }
        };
        let records: Vec<LogRecord> = rows
            .iter()
            .map(|(ino, atime_ns, time_ns)| LogRecord::Atime {
                ino: *ino,
                atime_ns: *atime_ns,
                time_ns: *time_ns,
            })
            .collect();
        let through = replica.journal_acked_seq().unwrap_or(0);
        let Ok(payload) = self.segment_to_upload(epoch, through, &[], &[], &records) else {
            return false;
        };
        let atime_inos: Vec<Ino> = rows.iter().map(|(ino, _, _)| *ino).collect();
        let seq = self.ship.next_seq;
        let op = self.issue_s3(
            S3Op::SegmentPut {
                seq,
                payload: payload.clone(),
            },
            S3For::Job,
            out,
        );
        self.set_phase(
            Phase::Ship {
                seqs: Vec::new(),
                origins: Vec::new(),
                seq,
                payload,
                epoch,
                through,
                attempts,
                atime_inos,
                purpose,
            },
            Some(op),
        );
        true
    }

    /// Whether the oldest pending atime row is older than the standalone
    /// ship ceiling.
    fn atime_stale(&self, now: Now, replica: &dyn Replica) -> bool {
        let _ = now;
        let Ok(Some(oldest_ns)) = replica.atime_oldest_pending_ns() else {
            return false;
        };
        let age_ns = constellation_fs_core::types::now_ns().saturating_sub(oldest_ns);
        age_ns >= (self.cfg.atime_ship_max_delay_ms as i64).saturating_mul(1_000_000)
    }

    /// Remember what segment `seq` touched (`Core::shipped_touches`).
    fn note_shipped_touches(&mut self, seq: Seq, records: &[LogRecord]) {
        let touches = constellation_meta::replay::TouchSet::from_records(records.iter());
        self.shipped_touches.push_back((seq, touches));
        while self.shipped_touches.len() > super::SHIPPED_TOUCH_WINDOW {
            if let Some((old, _)) = self.shipped_touches.pop_front() {
                self.shipped_floor = self.shipped_floor.max(old);
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn ship_landed(
        &mut self,
        now: Now,
        (seqs, origins): (&[u64], &[(u64, u64)]),
        seq: Seq,
        (epoch, through): (Epoch, u64),
        payload: Vec<u8>,
        atime_inos: &[Ino],
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> Result<(), String> {
        // (The segment that this node encoded itself. One that does not decode is a bug: nothing
        // of it counts as shipped then.)
        let records = segment::decode(&payload)
            .map_err(|e| e.to_string())?
            .records;
        let pos = JournalPos {
            epoch,
            jseq: through,
        };
        replica
            .ack_journal(seqs, origins, seq, Some((pos, &records)))
            .map_err(|e| e.to_string())?;
        if !atime_inos.is_empty() {
            let _ = replica.clear_atime(atime_inos);
        }
        self.ship.next_seq = seq + 1;
        self.ship.head_seq = self.ship.head_seq.max(seq);
        self.ship.max_epoch = self.ship.max_epoch.max(epoch);
        self.ship.last_ship_epoch = self.ship.last_ship_epoch.max(epoch);
        self.ship.last_error = None;
        if !seqs.is_empty() {
            self.ship.shipped_since_publish += 1;
        }
        self.stats.segments_shipped += 1;
        self.note_shipped_touches(seq, &records);
        // Plan 30 §M9: these rows are durable in the log (`ack=s3`'s
        // acknowledgements, and a backup's, wait for exactly this).
        self.note_shipped_in(epoch, seqs, through);
        if !seqs.is_empty() {
            self.answer_shipped_barriers(replica, out);
            // Plan 46 M0.3 (S5, ADR-42): `answer_awaiting_log` leaves an op
            // whose outcome is still a row of the unshipped journal (inside
            // a takeover gate the predecessor's tail the gate re-appended;
            // in any tenure a delegate's batch this node appended as the
            // root, `holder_append_uncommitted`): these rows are the log's
            // now, and nothing else would answer the op before the next
            // segment, appended batch or inbox recheck. An open root too: its
            // own op's reply can reach it before the delegate's batch, the
            // batch finds the row unshipped, and with the delegate's turn
            // waiting on that op no further batch came for 80 s, until the
            // delegation's recall (`git-under-flock-b2b` under load).
            self.answer_awaiting_log(now, replica, out);
        }
        tracing::debug!(
            target: "constellation_authority::stream",
            node = self.cfg.node_id,
            seq,
            epoch,
            records = seqs.len(),
            "ship"
        );
        self.stream_passed(now, seq, epoch, &payload, out);
        out.push(Action::Announce {
            seq,
            epoch,
            payload,
        });
        // The segment-count cadence's publish, off the ship path (plan 30
        // §M3b's `publish_in_background`): a round under sustained load
        // ships until its journal drains, so waiting for the round's end
        // could postpone every commit.
        if self.cfg.publisher
            && self.ship.shipped_since_publish >= self.cfg.publish_every
            && self.publishing.is_none()
            && !self.skip_ship
            && self.own_markers_applied(replica)
            && !replica.has_outstanding_speculation()
        {
            let op = self.op_id();
            self.publishing = Some(op);
            self.ship.shipped_since_publish = 0;
            self.ship.last_publish = now.wait;
            out.push(Action::Publish {
                op,
                epoch: self.ship.last_ship_epoch,
            });
            if let Some(Job {
                what: What::Round { published, .. },
                ..
            }) = self.job.as_mut()
            {
                *published = true;
            }
        }
        Ok(())
    }

    /// The `TailFollowsThrough` epochs the gate's marker names, ascending,
    /// each with the contiguous hold its tail reaches. A kept fetch's union
    /// names every epoch from its first to the one below the claim's (zero
    /// where the union has nothing: the fetch is complete, so a copy that is
    /// not in it does not exist).
    fn marker_tails(bk: &super::backup::BackupState, gate: &PendingGate) -> Vec<(Epoch, u64)> {
        let mut v = bk.gate_tails.clone();
        if v.is_empty() {
            if let Some(e) = gate.backup_tail_epoch {
                v.push((e, bk.tail_through));
            }
        }
        if bk.gate_tails_kept {
            if let Some(lo) = v.first().map(|t| t.0.min(bk.gate_tails_from)) {
                for e in lo..gate.epoch {
                    if !v.iter().any(|t| t.0 == e) {
                        v.push((e, 0));
                    }
                }
                v.sort_unstable();
            }
        }
        v
    }

    /// The records of the open gate's marker: the ones that were shipped
    /// (kept in memory, or persisted before the marker went out, so a
    /// restarted claimant has them), else worked out from the claim's state
    /// and remembered (review round 2, SHOULD-2: a marker recomputed after a
    /// restart is not the one that landed, and the claimant's own copies are
    /// dropped by it).
    pub(super) fn gate_marker_records(
        &mut self,
        gate: &PendingGate,
        replica: &dyn Replica,
    ) -> Vec<LogRecord> {
        if let Some((e, records)) = &self.bk.gate_marker {
            if *e == gate.epoch {
                return records.clone();
            }
        }
        if let Some((e, records)) = replica.gate_marker_persisted() {
            if e == gate.epoch {
                self.bk.gate_marker = Some((e, records.clone()));
                return records;
            }
        }
        let records = marker_records(
            gate,
            self.bk
                .gate_abandoned
                .map(|e| (e, self.bk.gate_abandoned_through)),
            &Self::marker_tails(&self.bk, gate),
            self.bk.gate_names_tail,
        );
        self.bk.gate_marker = Some((gate.epoch, records.clone()));
        records
    }

    pub(super) fn issue_marker(
        &mut self,
        now: Now,
        attempts: u32,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(gate) = self.lease.gate else {
            return;
        };
        if gate.fence_only {
            // Never driven: the re-claim after the epoch's close ships the
            // marker of a gate of its own. A job that got here (a marker
            // retry of the first epoch's gate, still in flight when the
            // lease was held again) ends as one whose gate was voided does
            // (`TailThen::Marker`).
            match self.job.as_ref().map(|j| j.kind()) {
                Some(JobKind::Acquire) => self.finish_acquire(now, false, replica, out),
                Some(_) => self.round_tail(now, replica, out),
                None => {}
            }
            return;
        }
        // Plan 30 §M6: the new tenure's journal position starts here, above
        // every position of the tenure it ends.
        let through = replica.journal_acked_seq().unwrap_or(0);
        let records = self.gate_marker_records(&gate, replica);
        // ADR-43 (orphan grants): the claim's proof is on disk before its
        // marker can reach the log, keyed by the epoch, so a claimant that
        // crashes between the two still runs the rule in the strand of the
        // re-adoption that finishes the gate. Only a fresh claim writes it
        // (a re-adoption or a released takeover preset `gate_orphan_proof`
        // at `acquire_won`).
        if gate.takeover && !matches!(self.bk.gate_orphan_proof, Some((e, _)) if e == gate.epoch) {
            let proof = constellation_meta::OrphanProof::of(&records);
            if !proof.is_empty() {
                if let Err(error) = replica.persist_gate_orphan_proof(Some((gate.epoch, proof))) {
                    // Withheld: a marker that ships before its proof is on
                    // disk leaves a crash before the strand without the rule
                    // every replica runs. The gate stays pending and the
                    // next attempt writes it again.
                    self.job_failed(
                        now,
                        format!("the takeover's orphan proof could not be persisted: {error}"),
                        replica,
                        out,
                    );
                    return;
                }
            }
            self.bk.gate_orphan_proof = Some((gate.epoch, proof));
            // (The marker too, for the claimant's strand after a restart.)
            if !records.is_empty() {
                if let Err(error) = replica.persist_gate_marker(Some((gate.epoch, &records[..]))) {
                    self.job_failed(
                        now,
                        format!("the takeover's marker could not be persisted: {error}"),
                        replica,
                        out,
                    );
                    return;
                }
            }
        }
        let payload = match self.segment_to_upload(gate.epoch, through, &[], &[], &records) {
            Ok(payload) => payload,
            Err(error) => return self.job_failed(now, error, replica, out),
        };
        let seq = self.ship.next_seq;
        let op = self.issue_s3(S3Op::SegmentPut { seq, payload }, S3For::Job, out);
        self.set_phase(Phase::Marker { attempts }, Some(op));
    }

    /// The takeover gate's inbox drain (M13): every batch of the epochs
    /// below the gate's, read with one LIST and the batches' GETs. It is
    /// issued beside the job slot (`S3For::GateDrain`), not as the job's
    /// op, and the job waits for it (`Phase::InboxDrain`). One drain per
    /// gate is in flight: a job that reaches the gate again while it is
    /// out waits for the same one.
    ///
    /// Why beside the slot: the slot holds one S3 op, and the lease is
    /// renewed only by a round's op in it. With the drain as the job's op,
    /// a drain that outlasted half the TTL kept the renewal from going out,
    /// and one that outlasted the TTL deposed the new holder before its
    /// gate opened (`sticky-root-designee-inbox` seeds 216 and 1025, inbox
    /// reads of 3 to 5 s against a 6 s lease: every claimant's drain took 5
    /// to 10 s, each was deposed in turn and the cluster never settled;
    /// about 1 % of the seeds, with as many ops never answered). Now the
    /// renewal falls due on its own clock (`on_gate_drain_renew`) and goes
    /// out while the drain is read. What the gate guards is unchanged: the
    /// view stays closed until the drain has run and a pass of
    /// `complete_gate` opens it. (The renewal's re-read after a lost swap
    /// goes beside the slot for the same reason, `RenewLane`: there the
    /// round ships meanwhile, and the gate waits, `renew_lane_out`.)
    fn issue_drain(&mut self, now: Now, out: &mut Vec<Action>) {
        let Some(gate) = self.lease.gate else {
            return;
        };
        if !matches!(self.gate_drain, Some((epoch, _, _)) if epoch == gate.epoch) {
            let op = self.issue_s3(
                S3Op::InboxDrain {
                    below_epoch: gate.epoch,
                },
                S3For::GateDrain(gate.epoch),
                out,
            );
            self.gate_drain = Some((gate.epoch, op, now.wait));
        }
        self.set_phase(Phase::InboxDrain, None);
        self.arm_gate_drain_renew(now, out);
    }

    /// How long until the held lease's renewal falls due by its clock (half
    /// the TTL left on the honour clock; 0 when it is due already or the
    /// lease has no honour end), while a job waits for the gate's drain.
    /// `None`: no renewal will fall due (no lease held, lost, or an epoch's).
    /// Only the clock: a renewal brought forward (`renew_now`, the grants'
    /// early renewal) waits for the drain as it did, and goes in the first
    /// round after the gate (detached at once, the acquisition of a lease
    /// handed over with a renewal asked for ended unopened, and its op's
    /// lease path ran again: `delegated-core-stall-root-lease6+commit`
    /// seeds 781 and 1953).
    pub(crate) fn gate_drain_renew_in_ms(&self, now: Now) -> Option<u64> {
        if self.renew_lane_out()
            || self.lease.lost
            || self.lease.epoch_held()
            || self.lease.held.is_none()
        {
            return None;
        }
        Some(self.lease.honour_left_ms(now, &self.cfg).map_or(0, |left| {
            (left - (self.cfg.ttl_ms / 2) as i64).max(0) as u64
        }))
    }

    /// Arm `Timer::GateDrainRenew` for when the lease renewal falls due by
    /// the clock (`gate_drain_renew_in_ms`).
    fn arm_gate_drain_renew(&mut self, now: Now, out: &mut Vec<Action>) {
        if let Some(id) = self.gate_drain_timer.take() {
            self.cancel_timer(id, out);
        }
        if let Some(delay) = self.gate_drain_renew_in_ms(now) {
            let id = self.set_timer_wait(now.wait.plus(delay), super::Timer::GateDrainRenew, out);
            self.gate_drain_timer = Some(id);
        }
    }

    fn job_waits_for_drain(&self) -> bool {
        self.job
            .as_ref()
            .is_some_and(|j| matches!(j.phase, Phase::InboxDrain))
    }

    /// The renewal fell due while a job waits for the gate's drain: the
    /// job lets go of the wait and the drain stays in flight. A round
    /// renews now and, renewed, comes back to the gate (it waits for the
    /// same drain again, or opens the gate if it landed meanwhile). An
    /// acquisition ends with the gate pending, as it does for the
    /// read-delegation quarantine: the rounds that follow renew the lease,
    /// and the drain's landing nudges the round that opens the gate.
    pub(crate) fn on_gate_drain_renew(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if !self.job_waits_for_drain() {
            return;
        }
        let kind = self.job.as_ref().map(|j| j.kind());
        match self.gate_drain_renew_in_ms(now) {
            None => return,
            Some(0) => {}
            Some(_) => {
                self.arm_gate_drain_renew(now, out);
                return;
            }
        }
        // A round's renewal that waits for this holder's own other lease CAS
        // goes once that CAS landed, or at a quarter of the TTL left
        // (`renew_waits_for_own_cas`): the wait is armed for then.
        if kind == Some(JobKind::Round) && self.renew_waits_for_own_cas(now) {
            // (Never without a timer: the lease would lapse under a slow drain.)
            let delay = self.renew_due_in_ms(now).unwrap_or_else(|| {
                let left = self.lease.honour_left_ms(now, &self.cfg).unwrap_or(0);
                (left - (self.cfg.ttl_ms / 4) as i64).max(1) as u64
            });
            if let Some(id) = self.gate_drain_timer.take() {
                self.cancel_timer(id, out);
            }
            let id = self.set_timer_wait(now.wait.plus(delay), super::Timer::GateDrainRenew, out);
            self.gate_drain_timer = Some(id);
            return;
        }
        self.stats.gate_drain_renewals += 1;
        tracing::info!(
            node = self.cfg.node_id,
            epoch = self.lease.gate.map(|g| g.epoch),
            honour_left = self.lease.honour_left_ms(now, &self.cfg),
            "takeover gate: the inbox drain outlasts half the lease; renewing while it is read"
        );
        match kind {
            Some(JobKind::Round) => self.issue_renew(now, false, out),
            Some(JobKind::Acquire) => {
                // The round that renews follows at once.
                self.nudged = true;
                self.finish_acquire(now, false, replica, out);
            }
            _ => {}
        }
    }

    /// `S3For::GateDrain`: the gate's drain landed. Run it if it is still
    /// this gate's (the lease held, not lost, the gate of that epoch still
    /// pending), then resume the job that waits for it, or nudge a round
    /// to open the gate when none does.
    pub(crate) fn on_gate_drain(
        &mut self,
        now: Now,
        epoch: Epoch,
        op: OpId,
        result: S3Result,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some((_, _, issued)) = self.gate_drain.filter(|(_, o, _)| *o == op) else {
            return;
        };
        self.gate_drain = None;
        if let Some(id) = self.gate_drain_timer.take() {
            self.cancel_timer(id, out);
        }
        let current = !self.lease.lost
            && self
                .lease
                .gate
                .is_some_and(|g| g.epoch == epoch && !g.fence_only);
        let ok = match result {
            // Deposed (or the gate gone) while it was read: the gate is
            // void and nothing of the read runs; the batches stay for the
            // next holder.
            _ if !current => {
                tracing::debug!(
                    node = self.cfg.node_id,
                    epoch,
                    "takeover gate: an inbox drain landed after its gate ended; dropped"
                );
                false
            }
            S3Result::InboxDrain(Ok(batches)) => {
                match self.inbox_drain(now, batches, issued, replica, out) {
                    Ok(()) => {
                        if let Some(gate) = self.lease.gate.as_mut() {
                            gate.drained = true;
                        }
                        true
                    }
                    Err(error) => {
                        tracing::error!(%error, node = self.cfg.node_id, "takeover gate: draining older epochs' inbox batches failed; the gate stays pending");
                        false
                    }
                }
            }
            S3Result::InboxDrain(Err(e)) => {
                tracing::warn!(node = self.cfg.node_id, error = %e.0, "takeover gate: inbox drain LIST failed; the gate stays pending");
                false
            }
            other => {
                tracing::error!(
                    node = self.cfg.node_id,
                    ?other,
                    "takeover gate: unexpected result for the inbox drain"
                );
                false
            }
        };
        if !self.job_waits_for_drain() {
            if current {
                self.nudge(now, out);
            }
            return;
        }
        let kind = self.job.as_ref().map(|j| j.kind());
        // A drain that ran, or one whose gate ended (the gate's pass sees
        // the lease lost or the gate gone), goes back to the gate; a failed
        // one leaves the gate pending, retried at the next round.
        let to_gate = ok || !current;
        match (kind, to_gate) {
            (Some(JobKind::Acquire), true) => self.acquire_gate(now, replica, out),
            (Some(JobKind::Acquire), false) => self.finish_acquire(now, false, replica, out),
            (_, true) => self.round_gate(now, replica, out),
            (_, false) => self.round_tail(now, replica, out),
        }
    }

    /// The generations this node's journal holds rows of as their
    /// delegate (it assigned their stream indices), with every generation
    /// its core holds: what a takeover's strand must take out ahead of the
    /// predecessor's tail. Not the core's table alone: a restart re-adopts
    /// only the generations the log's table lists, and the `DelegateNode`
    /// record of one may still be in the very tail being re-applied
    /// (delegated-holder-cut seed 1240: a delegate restarted, took the root
    /// over with its own rows of the generation in its journal and none in
    /// its table, and shipped them ahead of the tail's rename they depended
    /// on). A root's append of another delegate's row records that
    /// delegate's index and assigns none here.
    ///
    /// And those the table lists for this node: the core may not have taken one up
    /// again after a restart (never during an epoch), and one whose only row a rebuild
    /// took is not in the journal either.
    ///
    /// A read error is not "none": the strand would leave this node's own
    /// rows ahead of the tail they depend on. The caller keeps the gate
    /// closed and retries (counted and warned here).
    fn own_gens(&mut self, replica: &dyn Replica) -> Result<Vec<u64>, String> {
        let mut gens: std::collections::BTreeSet<u64> = self.dl.mine.keys().copied().collect();
        match replica.journal_own_gens() {
            Ok(own) => gens.extend(own),
            Err(e) => {
                self.stats.journal_read_errors += 1;
                let error = format!("reading the journal's own generations for the strand: {e}");
                tracing::warn!(node = self.cfg.node_id, %error, "journal read failed; the takeover gate stays closed");
                return Err(error);
            }
        }
        let me = self.cfg.node_id;
        let table = replica.delegation_table_folded();
        gens.extend(table.streams().filter(|s| s.node == me).map(|s| s.gen));
        Ok(gens.into_iter().collect())
    }

    /// Those of `gens` that gave out an index the log lacks and whose next row
    /// for the log is not in the journal: a rebuild of the replica took it.
    pub(super) fn gens_with_a_hole(
        gens: &[u64],
        replica: &dyn Replica,
    ) -> Result<Vec<u64>, constellation_meta::MetaError> {
        let mut holed = Vec::new();
        for gen in gens {
            // (Before the rows: an index comes with its row.)
            let given_out = replica.delegate_idx(*gen);
            let next = replica.try_log_stream_idx(*gen)? + 1;
            if given_out < next {
                continue;
            }
            let rows = replica.stream_rows_from(*gen, next)?;
            if rows.first().is_none_or(|(idx, _)| *idx != next) {
                holed.push(*gen);
            }
        }
        Ok(holed)
    }

    /// Those of this node's own streams that have a hole ([`Self::gens_with_a_hole`]).
    fn own_gens_with_a_hole(&mut self, replica: &dyn Replica) -> Result<Vec<u64>, String> {
        Self::gens_with_a_hole(&self.own_gens(replica)?, replica)
            .map_err(|error| format!("reading the own streams' rows: {error}"))
    }

    /// The re-ship of a takeover failed (`Meta::reship_at_takeover`):
    /// nothing changed, the gate stays closed and retries every round.
    ///
    /// `MetaError::TailRowUnproven` does not heal by itself either: whether the log had
    /// the row is not known any more, and both ways of going on could be wrong.
    ///
    /// `MetaError::TailDiverged` is the one that does not heal by itself: a
    /// record of the sealed tail does not apply to the state the tail was
    /// built on (a broken premise: the strand and the archive prefix should
    /// have made it apply exactly). It is an ERROR with the tail's epoch,
    /// its journal rows and the record, and `stats.tail_diverged` counts
    /// each pass; the sim fails the seed. The node does not serve as root
    /// until it is resolved, and no recovery here drops the rows: the
    /// operator stops this node (its lease then passes to another claimant,
    /// which fetches the tail from the sealer or a member copy) or abandons
    /// the group (the explicit decision to give up what no one else
    /// re-ships, plan 43 C1-4). Integrity over availability.
    fn reship_failed(&mut self, now: Now, e: constellation_meta::MetaError) -> GateStep {
        use constellation_meta::MetaError::{TailDiverged, TailRowUnproven};
        self.stats.tail_row_unproven += u64::from(matches!(e, TailRowUnproven { .. }));
        if let TailDiverged { prev, first, .. } | TailRowUnproven { prev, first, .. } = &e {
            self.stats.tail_diverged += 1;
            self.ship.gate_shut = Some(e.to_string());
            // Every round of the closed gate fails the same way: the ERROR
            // is logged the first time and then once a minute, with the
            // passes it stood for (`status.reship.tail_diverged` counts
            // them all).
            let due = match self.bk.tail_diverged_logged {
                None => Some(0),
                Some((at, n)) if now.wait.since(at) >= TAIL_DIVERGED_LOG_EVERY_MS => Some(n),
                Some(_) => None,
            };
            if let Some(repeats) = due {
                self.bk.tail_diverged_logged = Some((now.wait, 0));
                tracing::error!(
                    node = self.cfg.node_id,
                    prev,
                    first,
                    why = %e,
                    repeats,
                    "the predecessor's sealed tail does not apply: the takeover gate stays closed and changes nothing (operator: keep this node's data folder and stop it, so that another node takes over)"
                );
            } else if let Some((_, n)) = self.bk.tail_diverged_logged.as_mut() {
                *n += 1;
            }
        }
        GateStep::Failed(e.to_string())
    }

    /// [`Self::complete_gate`] once more, for a tenure that had carried its tail over
    /// already: from here on the gate is that of a restart with no tail left.
    fn gate_without_tail(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> GateStep {
        self.stats.tails_read_again += 1;
        self.forget_gate_tail();
        if let Some(gate) = self.lease.gate.as_mut() {
            gate.backup_tail_epoch = None;
        }
        self.complete_gate(now, replica, out)
    }

    /// `shipper::complete_gate`: after the marker (or with none needed),
    /// strand what the new epoch supersedes, replay the queue locally,
    /// drain the older epochs' inbox, open the view.
    pub(super) fn complete_gate(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> GateStep {
        let Some(gate) = self.lease.gate else {
            return GateStep::Done;
        };
        self.ship.gate_shut = None;
        if gate.fence_only {
            // Brehold: a gate that only fences (`PendingGate::fence_only`)
            // is ended by the epoch's close or a loss, never by a pass.
            return GateStep::Wait;
        }
        if !gate.marker_shipped {
            return GateStep::NeedMarker;
        }
        // Whatever the old tenure streamed ahead is stranded or re-shipped
        // under this one.
        replica.clear_streamed();
        // Plan 46 M1.2 step 5: the strand and the predecessor's tail are one
        // store transaction (`Meta::reship_at_takeover`), which also clears
        // the tail: what the gate needs of it afterwards (the delegate rows
        // it carries, its contiguous prefix) is read now.
        let tails: Vec<constellation_meta::TailArgs> = if gate.backup_tail_epoch.is_some() {
            self.gate_tail_args(&gate)
        } else {
            Vec::new()
        };
        // (Each epoch's rows up to the contiguous hold its tail reaches.)
        let tail_rows: Option<Vec<constellation_meta::BackupTx>> = if tails.is_empty() {
            None
        } else {
            let mut rows = Vec::new();
            for t in &tails {
                match replica.backup_tail(t.epoch) {
                    Some(r) => rows.extend(r.into_iter().filter(|x| x.last <= t.through)),
                    None => {
                        return GateStep::Failed(format!(
                            "the backup tail of epoch {} could not be read",
                            t.epoch
                        ))
                    }
                }
            }
            Some(rows)
        };
        let tail_through = u64::MAX;
        if gate.takeover {
            // With a predecessor's backup tail to re-apply, this node's
            // own rows as a delegate too: they must follow the tail, not
            // precede it (`strand_for_takeover`). Once: the tail is
            // cleared below, and a later pass of the gate (waiting for
            // the drain) must not strand the tail's own re-journaled rows.
            // Without a tail the strand still takes this node's own rows of
            // a generation the table does not list (plan 46 M0.4 MUST-1,
            // `Meta::strand_for_takeover_carrying`): they replay by rid.
            // And those of a stream that lost a row in a rebuild: above the
            // hole they would skip an index of the stream in the log.
            let own_gens = if gate.backup_tail_epoch.is_none() {
                self.own_gens_with_a_hole(replica)
            } else {
                self.own_gens(replica)
            };
            let own_gens = match own_gens {
                Ok(gens) => gens,
                Err(error) => return GateStep::Failed(error),
            };
            // The delegate rows the tail re-applies (its contiguous prefix,
            // `apply_backup_tail`): a committed shadow of one of them here
            // would apply twice; one of a row the tail does not carry stays
            // until the delegate's re-stream is appended.
            let carried: std::collections::HashSet<constellation_meta::Rid> = tail_rows
                .as_deref()
                .unwrap_or_default()
                .iter()
                .filter(|t| t.origin.0 != 0 && t.last <= tail_through)
                .flat_map(|t| t.records.iter())
                .filter_map(|r| match r {
                    constellation_meta::LogRecord::Completed { rid }
                    | constellation_meta::LogRecord::Refused { rid, .. } => Some(*rid),
                    _ => None,
                })
                .collect();
            // ADR-43 (orphan grants): this node never applies its own marker
            // as a segment, so the rule every other replica runs there runs
            // in this strand (SHOULD-3: a claimant that was the delegate of a
            // generation the log never granted kept its rows of it, and
            // shipped them as its first rows).
            let proof = match self.bk.gate_orphan_proof {
                Some((e, proof)) if e == gate.epoch => proof,
                _ => {
                    let proof = constellation_meta::OrphanProof::of(&marker_records(
                        &gate,
                        self.bk
                            .gate_abandoned
                            .map(|e| (e, self.bk.gate_abandoned_through)),
                        &Self::marker_tails(&self.bk, &gate),
                        self.bk.gate_names_tail,
                    ));
                    self.bk.gate_orphan_proof = Some((gate.epoch, proof));
                    proof
                }
            };
            // The records this claim's marker carries: the claimant never
            // applies it as a segment, so its own member copies are judged
            // by it in this strand's transaction.
            let marker = self.gate_marker_records(&gate, replica);
            // Plan 43 C3 item 3: what the core alone knows of its own rows,
            // for the re-append the same transaction runs after the tail.
            let own_lost_from: std::collections::BTreeMap<u64, u64> = self
                .dl
                .mine
                .iter()
                .filter_map(|(g, d)| d.lost_from.map(|l| (*g, l)))
                .collect();
            match replica.reship_epochs_at_takeover(
                Some(constellation_meta::StrandArgs {
                    epoch: gate.epoch,
                    own_gens: &own_gens,
                    abandoned: self.bk.gate_abandoned,
                    carried: &carried,
                    proof: &proof,
                    marker: &marker,
                    own_lost_from: &own_lost_from,
                    reappend_version: self.root_config_version(),
                }),
                &tails,
            ) {
                Ok(report) if report.carried_before => {
                    return self.gate_without_tail(now, replica, out);
                }
                Ok(report) => {
                    self.bk.tail_diverged_logged = None;
                    let stranded = report.stranded;
                    self.reappend_own_delegate_rows(&report);
                    if let Some(args) = tails.first() {
                        self.tail_reshipped(*args, &report, replica);
                    }
                    self.lock_note_replay_pins(now, replica);
                    if stranded.any() {
                        tracing::warn!(
                            node = self.cfg.node_id,
                            epoch = gate.epoch,
                            shadows = stranded.shadows,
                            hints = stranded.hints,
                            local = stranded.locals,
                            member_copied = stranded.member_copied,
                            superseded = stranded.superseded,
                            archive_dropped = stranded.archive_dropped,
                            answered_lost = stranded.answered_lost,
                            "takeover stranded speculative state; rolled back, replaying"
                        );
                        self.stats.speculation_rolled_back +=
                            (stranded.shadows + stranded.hints) as u64;
                        self.stats.local_rolled_back += (stranded.locals
                            + stranded.member_copied
                            + stranded.archive_dropped
                            + stranded.answered_lost)
                            as u64;
                        self.note_committed_stranded(&stranded);
                    }
                    // A generation that lost rows here never executes
                    // again: ended by this node once its gate opens, or
                    // by the next root should this one crash or lose the
                    // lease first.
                    // (With the generations the orphan rule ended, and
                    // those this node journals rows of that the table does
                    // not list, which the strand marks the same way, with or
                    // without a tail: the mark is never lifted.)
                    for (gen, d) in self.dl.mine.iter_mut() {
                        if replica.deleg_ended_at_gate(*gen) {
                            d.stopped = true;
                        }
                    }
                }
                Err(e) => return self.reship_failed(now, e),
            }
        }
        // Plan 30 §M9: what this node held as the predecessor's backup
        // goes into its own journal, in journal order — before the replay
        // of anything stranded, so the replay finds it completed. (Done by
        // the strand's transaction above for a takeover; alone for a gate
        // that is not one. That one applies the marker of an earlier claim
        // whose gate did not run, too.)
        if !gate.takeover {
            match replica.reship_epochs_at_takeover(None, &tails) {
                Ok(report) if report.carried_before => {
                    return self.gate_without_tail(now, replica, out);
                }
                Ok(report) => {
                    if let Some(args) = tails.first() {
                        self.tail_reshipped(*args, &report, replica);
                    }
                }
                Err(e) => return self.reship_failed(now, e),
            }
        }
        if tail_rows.is_some() {
            if let Some(g) = self.lease.gate.as_mut() {
                g.backup_tail_epoch = None;
            }
            // Plan 30 §M14: the predecessor's lock table, as last
            // mirrored; the floor covers what the mirror missed.
            self.lock_install_mirror(now, replica);
        }
        if let Err(e) = self.replay_queue_locally(now, replica, out) {
            return GateStep::Failed(e.to_string());
        }
        // Plan 30 §M9: the journal work is done; what waits now (the
        // quarantine, the drain) keeps the view closed, not the shipper.
        if let Some(g) = self.lease.gate.as_mut() {
            g.shippable = true;
        }
        // Plan 43 C1-3 (D2): a re-adoption of this node's own lease, which
        // still names a tail its tenure re-ships: everything in the journal
        // is what must ship before the lease stops naming it.
        if self.ack.inherited_last.is_none()
            && !self.bk.gate_tail_missing
            && self
                .lease
                .held
                .as_ref()
                .is_some_and(|(l, _)| l.inherited_tail.is_some())
        {
            self.ack.inherited_last = Some(replica.journal_tip());
        }
        if !gate.drained {
            if replica.read_delegations().quarantine_until() > now.wait {
                return GateStep::Wait;
            }
            return GateStep::NeedDrain;
        }
        self.lease.gate = None;
        // (A P2P transferee's gate sets no fact: the clear is guarded by the
        // epoch, and finds nothing of its own to clear.)
        self.gate_fact_clear(gate.epoch, replica);
        self.bk.gate_abandoned = None;
        self.bk.gate_names_tail = false;
        self.bk.gate_tail_missing = false;
        self.bk.gate_orphan_proof = None;
        self.bk.gate_marker = None;
        if replica.gate_marker_persisted().is_some() {
            if let Err(error) = replica.persist_gate_marker(None) {
                tracing::warn!(node = self.cfg.node_id, %error, "the persisted gate marker could not be cleared");
            }
        }
        if replica.gate_orphan_proof_persisted().is_some() {
            if let Err(error) = replica.persist_gate_orphan_proof(None) {
                tracing::warn!(node = self.cfg.node_id, %error, "the persisted orphan proof could not be cleared");
            }
        }
        GateStep::Done
    }

    /// Plan 43 C3 (§5.4 item 3, a delegate that takes the root over): this
    /// node's own rows as the delegate of a generation, which the gate's
    /// strand took out ahead of the predecessor's tail, went back into the
    /// journal after it, verbatim and under their stream origin `(gen,
    /// idx)`, in index order, in the very transaction of the strand and the
    /// tail (`Meta::reship_epochs_at_takeover`, `StrandArgs::own_gens`): a
    /// crash leaves them where they were or put back, never queued for a
    /// replay by rid under a new identity (I2c). What is left here is the
    /// core's bookkeeping of what that transaction did.
    ///
    /// Rows left to the replay (ended by the tail, past a lost dependency,
    /// not the log's next index, ...) are queued by rid as the strand
    /// queued them, and their generations are marked in that transaction (`Meta::deleg_claim_replayed`).
    fn reappend_own_delegate_rows(&mut self, report: &constellation_meta::ReshipReport) {
        self.stats.own_deleg_rows_reappended += report.own_reappended;
        if report.own_reappended > 0 {
            tracing::info!(
                node = self.cfg.node_id,
                rows = report.own_reappended,
                "re-appended this node's own delegate rows after the predecessor's tail"
            );
        }
    }

    pub(super) fn marker_landed(
        &mut self,
        now: Now,
        seq: Seq,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> Result<(), String> {
        let Some(gate) = self.lease.gate.as_mut().filter(|g| !g.fence_only) else {
            return Ok(());
        };
        let epoch = gate.epoch;
        let through = replica.journal_acked_seq().map_err(|e| e.to_string())?;
        let gate = *gate;
        let records = self.gate_marker_records(&gate, replica);
        let pos = JournalPos {
            epoch,
            jseq: through,
        };
        replica
            .ack_own_marker(seq, pos, &records)
            .map_err(|e| e.to_string())?;
        let Some(gate) = self.lease.gate.as_mut().filter(|g| !g.fence_only) else {
            return Ok(());
        };
        gate.marker_shipped = true;
        self.ship.next_seq = seq + 1;
        self.ship.head_seq = self.ship.head_seq.max(seq);
        self.ship.max_epoch = self.ship.max_epoch.max(epoch);
        self.stats.epoch_markers += 1;
        let payload = segment::encode(self.cfg.node_id, epoch, through, &[], &[], &records)
            .expect("marker segment");
        self.stream_passed(now, seq, epoch, &payload, out);
        out.push(Action::Announce {
            seq,
            epoch,
            payload,
        });
        tracing::info!(
            node = self.cfg.node_id,
            seq,
            epoch,
            "shipped the takeover's epoch marker"
        );
        // Plan 30 §M9: a fast takeover's acknowledgement floor counts
        // from here.
        self.note_marker_landed(now, replica, out);
        Ok(())
    }

    /// Whether a segment carrying journal row `jseq` has its PUT out (issued,
    /// not answered).
    pub(crate) fn ship_in_flight_has(&self, jseq: u64) -> bool {
        matches!(
            &self.job,
            Some(Job { phase: Phase::Ship { seqs, .. }, .. }) if seqs.contains(&jseq)
        )
    }

    /// The job's phase, for diagnostics (the simulation's quiescence
    /// report): its `Debug` form, without payloads.
    pub fn job_phase(&self) -> Option<String> {
        self.job.as_ref().map(|j| {
            let text = format!("{:?}", j.phase);
            text.split(['{', '('])
                .next()
                .unwrap_or(&text)
                .trim()
                .to_string()
        })
    }

    /// b677: forget the deposition's seal mark once the lease is at `epoch`,
    /// which is the marked epoch (a sealer answered for it) or above it (a
    /// claim landed, ours or a peer's). The mark is persisted; one that
    /// survives a failed clear is inert once the lease is past its epoch.
    pub(crate) fn clear_deposed_mark(&mut self, epoch: Epoch, replica: &dyn Replica) -> bool {
        let mark = self.bk.deposed_mark;
        if mark == 0 || epoch < mark {
            return false;
        }
        if !replica.clear_deposed_seal_mark(mark) {
            return false;
        }
        self.bk.deposed_mark = 0;
        true
    }

    /// `LeaseKeeper::mark_lost` plus what the keeper's callers do next.
    /// Plan 30 §M9: every acknowledgement parked for durability is
    /// answered as not given (the requester retries by rid).
    pub(crate) fn deposed(
        &mut self,
        now: Now,
        holder: NodeId,
        epoch: Epoch,
        my_epoch: Epoch,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        tracing::error!(
            node = self.cfg.node_id,
            new_holder = holder,
            new_epoch = epoch,
            my_epoch,
            "LEASE LOST: another node took write authority"
        );
        self.lease.mark_lost(holder, epoch, my_epoch);
        self.clear_holder_epoch(replica);
        let _ = replica.persist_lost(true);
        self.inbox.holder = None;
        self.inbox.drained.clear();
        self.fail_barriers(out);
        self.ack_abort_parked(now, replica, out);
        self.deleg_on_lease_gone(now, replica, out);
    }

    /// Plan 30 §M9: whether the job in the slot has a lease CAS (or its
    /// re-read) in flight — a reconfiguration waits for it rather than
    /// racing our own renewal or release on the object's version.
    /// A release CAS that lets the lease go unmarked is out, or its
    /// outcome is still being read back: from its mark on, the root
    /// extends no lock grant (`lock_renew_one`).
    pub(crate) fn release_unmarked_in_flight(&self) -> bool {
        self.lk.release_unmarked
            && self.lease.releasing
            && self.job.as_ref().is_some_and(|job| {
                matches!(
                    job.phase,
                    Phase::Release | Phase::ReleaseReread { .. } | Phase::ReleaseRenew { .. }
                )
            })
    }

    /// Whether the lease's release CAS is out, or its outcome is still
    /// being read back (`Phase::Release` / `Phase::ReleaseReread`) while
    /// `releasing` holds. From the send on, S3 may have let go already, so a
    /// peer may claim without a TTL wait (ADR-22); the node is fenced and
    /// can acknowledge no new write. The single-authority sampler does not
    /// count such a node's S3 lease as an authority, provided the node
    /// reports itself closed to new mutations.
    pub fn release_cas_out(&self) -> bool {
        self.lease.releasing
            && self.job.as_ref().is_some_and(|job| {
                matches!(
                    job.phase,
                    Phase::Release | Phase::ReleaseReread { .. } | Phase::ReleaseRenew { .. }
                )
            })
    }

    /// Issue the CAS that writes `lease` over the object `over` (`None`:
    /// creates it) and moves the lease on: a renewal, a claim, or the renewal
    /// that ends a release in doubt. No other CAS changes the lease's end.
    pub(super) fn issue_moving_cas(
        &mut self,
        lease: &Lease,
        over: Option<(&Lease, LeaseTag)>,
        out: &mut Vec<Action>,
    ) -> OpId {
        let body = lease.clone();
        let replaced = over.as_ref().map(|(l, _)| *l);
        let req = match over {
            Some((_, tag)) => S3Op::LeaseSwap { lease: body, tag },
            None => S3Op::LeaseCreate { lease: body },
        };
        let op = self.issue_s3(req, S3For::Job, out);
        self.lease.cas_sent(op, lease, replaced);
        op
    }

    /// The driver does not send `op`, and answers [`CasFailure::NotSent`]: it
    /// moves the lease on, and this node is in an epoch (`epoch_open`). The
    /// members leave the epoch once the lease is past the one this node
    /// claimed for it. The core may hear of the epoch later, so the driver
    /// asks here, after it has published the claim ([`Self::epoch_claim_view`])
    /// of the step that issued `op`. Whoever joins shows the epoch as open,
    /// then reads the claim.
    pub fn withholds(&self, op: OpId, epoch_open: impl FnOnce() -> bool) -> bool {
        self.lease.is_last_cas(op) && epoch_open()
    }

    /// W2 C3: the tenure of the lane, if it is the one held now. Level-
    /// triggered: a lane of a tenure that ended by any other path (a
    /// release, a deposition, a hold, a later epoch) is no lane, and its
    /// late answer is dropped (`on_renew_lane`).
    fn renew_lane_epoch(&self) -> Option<Epoch> {
        let epoch = match self.renew_lane? {
            RenewLane::Reread { epoch, .. } | RenewLane::Retry { epoch } => epoch,
        };
        (!self.lease.lost
            && !self.lease.epoch_held()
            && self
                .lease
                .held
                .as_ref()
                .is_some_and(|(l, _)| l.epoch == epoch))
        .then_some(epoch)
    }

    /// W2 C3: the renewal's lane reserves the slot for a round that ships.
    /// The re-read of a lost swap is out beside the slot, or its answer
    /// asked for the retry swap, which a round issues first. While it
    /// holds, everything that waited behind the old `Phase::RenewReread`
    /// keeps waiting (an acquisition, a handoff, a flush, a gate's marker
    /// or drain, a release, a reconfiguration, a mark: they swap the lease
    /// or read the gate on the tag the renewal is about to learn is
    /// stale), and a second renewal is not started (`renew_due`). The one
    /// thing newly allowed is a round that tails its own stream and ships
    /// its journal under `journal_ship_epoch`.
    pub(crate) fn renew_lane_out(&self) -> bool {
        self.renew_lane_epoch().is_some()
    }

    /// W2 C3: the re-read itself is out (not yet the retry swap).
    fn renew_reread_out(&self) -> bool {
        matches!(self.renew_lane, Some(RenewLane::Reread { .. })) && self.renew_lane_out()
    }

    /// W2 C3: the re-read showed this node's tenure and the swap is to be
    /// retried; it is the slot's next op.
    fn renew_retry_pending(&self) -> bool {
        matches!(self.renew_lane, Some(RenewLane::Retry { .. })) && self.renew_lane_out()
    }

    /// W2 C3: a renewal goes out now: the retry of a lost one, or one that
    /// is due and does not wait for the holder's own other lease CAS.
    fn renew_go(&mut self, now: Now) -> bool {
        self.renew_retry_pending() || (self.renew_due(now) && !self.renew_waits_for_own_cas(now))
    }

    /// W2 C3: the lane ends with the round that was to issue its retry: the
    /// next round renews as `renew_due` says, and the jobs the lane held
    /// back may start.
    fn drop_unissued_retry(&mut self) {
        if matches!(self.renew_lane, Some(RenewLane::Retry { .. })) {
            self.renew_lane = None;
        }
    }

    /// W2 C3: the renewal's re-read beside the slot answered. The outcomes
    /// of the old `Phase::RenewReread`, unchanged, fenced by the op id,
    /// the epoch held at the issue and `held_gen` at the issue: an answer
    /// of a tenure that ended meanwhile is dropped. Stale-lease parks
    /// (ADR-52) are released only where a landed swap or the final probe
    /// adopts the object, never at the issue and never because a ship
    /// landed.
    pub(crate) fn on_renew_lane(
        &mut self,
        now: Now,
        op: OpId,
        result: S3Result,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(RenewLane::Reread {
            op: lane_op,
            gen,
            final_probe,
            epoch,
        }) = self.renew_lane
        else {
            self.stats.renew_lane_late_answers += 1;
            return;
        };
        if lane_op != op {
            self.stats.renew_lane_late_answers += 1;
            return;
        }
        let live = self.renew_lane_out() && !self.lease.releasing;
        self.renew_lane = None;
        let mine = self.lease.held.as_ref().map(|(l, _)| l.clone());
        let (true, Some(mine)) = (live, mine) else {
            self.stats.renew_lane_late_answers += 1;
            self.lane_resume(now, replica, out);
            return;
        };
        debug_assert_eq!(mine.epoch, epoch, "renew_lane_out checked the epoch");
        match result {
            S3Result::LeaseGet(Ok(current)) => {
                let older = matches!(
                    &current,
                    Some((cur, tag)) if self.lease.older_read(now, cur, tag, gen)
                );
                match current {
                    // Served before a CAS of ours that landed (a
                    // reconfiguration out beside the renewal): it says
                    // nothing of the object now. Read again
                    // (`LeaseState::older_read`).
                    Some(_) if older => {
                        self.stats.renew_lane_stale_reads += 1;
                        let op = self.issue_s3(S3Op::LeaseGet, S3For::RenewReread, out);
                        self.renew_lane = Some(RenewLane::Reread {
                            op,
                            gen: self.lease.held_gen(),
                            final_probe,
                            epoch,
                        });
                        return;
                    }
                    Some((cur, tag))
                        if cur.holder == self.cfg.node_id && cur.epoch == mine.epoch =>
                    {
                        // C7-H1: expired on this node's honour clock; a body
                        // that carries no honour end of this process is
                        // treated as expired (only the tag was stale).
                        let honour_over = super::lease::honour_end_of(&cur, &self.cfg)
                            .is_none_or(|end| now.honour >= end);
                        if final_probe || cur.released || honour_over {
                            // Only the tag was stale (a retried PUT landing
                            // twice): adopt it and carry on.
                            self.lease.renewed(now, cur, tag);
                            if self.has_stale_lease_parks() {
                                self.complete_ready(now, replica, out);
                            }
                        } else {
                            // Lost the CAS to a `wanted_by` edit: renew
                            // against the fresh object, as the slot's next
                            // op.
                            self.lease.renewed(now, cur, tag);
                            self.renew_lane = Some(RenewLane::Retry { epoch });
                        }
                    }
                    // A body of an epoch below the held one proves nothing
                    // of this tenure (as `on_renew_probe` holds it).
                    Some((cur, _)) if cur.epoch < mine.epoch => {
                        self.stats.renew_lane_late_answers += 1;
                    }
                    Some((cur, _)) => {
                        self.stats.renew_lane_deposed += 1;
                        self.deposed(now, cur.holder, cur.epoch, mine.epoch, replica, out);
                    }
                    None => {
                        self.stats.renew_lane_deposed += 1;
                        self.deposed(now, 0, 0, mine.epoch, replica, out);
                    }
                }
            }
            S3Result::LeaseGet(Err(e)) => {
                self.stats.renew_lane_read_errors += 1;
                // As when the slot's own read failed: the round that ends next
                // reports the failure (`RoundDone { failed }`, the driver's S3
                // away signal) and a round follows at once, which swaps again.
                let error = format!("lease re-read failed: {}", e.0);
                tracing::warn!(node = self.cfg.node_id, %error, "renewal re-read beside the slot failed; a round follows");
                self.renew_lane_failure = Some(error);
            }
            other => {
                tracing::error!(
                    node = self.cfg.node_id,
                    ?other,
                    "unexpected answer to the renewal re-read"
                );
            }
        }
        self.lane_resume(now, replica, out);
    }

    /// W2 C3: after the lane's answer the slot goes on. A round that
    /// waited for it resumes its ship loop (the retry swap first, in
    /// `round_ship`); a round in another phase carries on and sees the
    /// lane's state at its next step; with no job the jobs the lane held
    /// back start. A round follows at once when something waits for one:
    /// the retry swap, the recovery of a deposition (`round_after_upload`
    /// runs the `Recover` tail: as prompt as when the slot's own read found
    /// it), a job held back, a failed read (its failure is reported by the
    /// round that ends next). Otherwise the renewal that was not retried is
    /// asked for at the next poll, as after the old chain's final probe.
    fn lane_resume(&mut self, now: Now, replica: &dyn Replica, out: &mut Vec<Action>) {
        let round_wanted = self.renew_retry_pending()
            || self.lease.lost
            || self.renew_lane_failure.is_some()
            || !self.queued_jobs.is_empty();
        let waits = self
            .job
            .as_ref()
            .map(|j| matches!(j.phase, Phase::RenewLaneWait));
        match waits {
            Some(true) => {
                self.nudged |= round_wanted;
                self.round_ship(now, 0, replica, out);
            }
            Some(false) => self.nudged |= round_wanted,
            None => {
                self.start_next_job(now, replica, out);
                if round_wanted {
                    self.nudge(now, out);
                }
            }
        }
    }

    pub(crate) fn lease_cas_in_flight(&self) -> bool {
        // W2 C3: the renewal's re-read beside the slot, or its retry swap
        // to come.
        if self.renew_lane_out() {
            return true;
        }
        match &self.job {
            None => false,
            Some(job) => matches!(
                job.phase,
                Phase::Renew { .. }
                    | Phase::PersistRelease { .. }
                    | Phase::Release
                    | Phase::ReleaseReread { .. }
                    | Phase::ReleaseRenew { .. }
                    | Phase::Cas { .. }
                    | Phase::CasReread { .. }
            ),
        }
    }

    /// The rows of the tenure this node sealed, kept for whoever claims next,
    /// if that has not worked yet (`end_sealed_hold`): the strand takes them
    /// out of the journal, and a claimant would then be told that there are
    /// none. Until it works the round fails and the node stays lost, which
    /// answers no claimant so. Not once the log is at a later tenure: that
    /// claim is made, and nothing would end the copy.
    fn keep_sealed_rows(&mut self, replica: &dyn Replica) -> Result<(), String> {
        if !self.backup_sealed_known(replica) {
            return Err("which epochs this node sealed could not be read".into());
        }
        let epoch = self.bk.sealed;
        if epoch == 0 || replica.applied_epoch() > epoch {
            return Ok(());
        }
        let unread = || format!("what this node keeps of epoch {epoch} could not be read");
        if !replica.journal_has_epoch_rows(epoch).ok_or_else(unread)?
            || replica.member_copy_held(epoch).ok_or_else(unread)?
        {
            return Ok(());
        }
        let first = replica.journal_acked_seq().unwrap_or(0) + 1;
        let cv = self.lease.last_config_version;
        let rows = replica
            .member_copy_put_journal(epoch, cv, first)
            .ok_or_else(|| format!("the rows of the sealed epoch {epoch} could not be kept"))?;
        if !self.bk.member_epochs.contains(&epoch) {
            self.bk.member_epochs.push(epoch);
        }
        tracing::warn!(
            node = self.cfg.node_id,
            epoch,
            rows = rows.len(),
            "kept the rows of the sealed epoch for the next holder"
        );
        Ok(())
    }

    /// `recovery::recover_deposed` after the tail to head: roll back from
    /// the before-images; journal rows the strand by epoch leaves (a
    /// delegation generation's rows this root appended, which belong to
    /// their generation, or a row journaled without before-images) need
    /// the namespace rebuilt from the log, which the driver does (plan 43
    /// C3 replaces this with the member copy).
    /// `Ok(true)` when the recovery is complete now.
    pub(super) fn recover_deposed(
        &mut self,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> Result<bool, String> {
        let floor = self.lease.lost_floor.max(1);
        let mut rolled = 0u64;
        self.keep_sealed_rows(replica)?;
        replica.clear_streamed();
        // Plan 46 M1.2 step 7 (c3-spec §6.2): the delegates' rows this node
        // appended as the root go to the member copy of their generation
        // (`JournalTx::appended`); its own rows as a delegate stay.
        let stranded = match replica.strand_deposed(floor, self.cfg.deposed_root_strands_own_stream)
        {
            Ok(stranded) => stranded,
            Err(error) => {
                // The strand may have committed its seal and copy before it
                // failed (the sync after the commit): read both again.
                self.bk.sealed_unread = true;
                self.bk.member_epochs = replica.member_copy_epochs();
                self.bk.deposed_mark = self
                    .bk
                    .deposed_mark
                    .max(replica.deposed_seal_mark().unwrap_or(0));
                return Err(error.to_string());
            }
        };
        // b677: the strand that moved committed rows of epoch `e` into the
        // member copy sealed `e` in its own transaction (`Meta::strand_deposed`):
        // the tenure is never revived, and a claim of this node's lease
        // takes the copy as the tail and lands above it (plan 43 C1-3 D7).
        if stranded.member_copied_epoch > 0 {
            self.bk.sealed = self.bk.sealed.max(stranded.member_copied_epoch);
            // (The strand wrote the mark only if its own seal rose: read it.)
            self.bk.deposed_mark = self
                .bk
                .deposed_mark
                .max(replica.deposed_seal_mark().unwrap_or(0));
            if !self
                .bk
                .member_epochs
                .contains(&stranded.member_copied_epoch)
            {
                self.bk.member_epochs.push(stranded.member_copied_epoch);
            }
            self.stats.deposed_tenure_sealed += 1;
            tracing::warn!(
                node = self.cfg.node_id,
                epoch = stranded.member_copied_epoch,
                rows = stranded.member_copied,
                "a deposition kept committed rows as the member copy of its tenure: the epoch is sealed, \
                 never revived"
            );
        }
        rolled += (stranded.locals + stranded.member_copied + stranded.deleg_member_copied) as u64;
        self.stats.speculation_rolled_back += (stranded.shadows + stranded.hints) as u64;
        self.note_committed_stranded(&stranded);
        let clk = self.clk;
        self.lock_note_replay_pins(clk, replica);
        if let Some(Job {
            what: What::Round { recover_rolled, .. },
            ..
        }) = self.job.as_mut()
        {
            *recover_rolled = rolled;
        }
        // Only a row without before-images needs the rebuild: a journal of
        // captured rows (this node's own delegate rows among them) was rolled
        // back or is its live stream (c3-spec D12).
        let left = replica.uncaptured_tx_count().map_err(|e| e.to_string())?;
        if left > 0 {
            let op = self.op_id();
            self.set_phase(Phase::Recover { op }, Some(op));
            out.push(Action::RebuildReplica { op });
            return Ok(false);
        }
        self.finish_recovery(rolled, "rolled back from before-images", replica)?;
        Ok(true)
    }

    fn finish_recovery(
        &mut self,
        rolled: u64,
        how: &str,
        replica: &dyn Replica,
    ) -> Result<(), String> {
        self.lease.clear_lost();
        replica.persist_lost(false).map_err(|e| e.to_string())?;
        self.stats.depositions += 1;
        self.stats.local_rolled_back += rolled;
        self.mark_unacked_replays(replica);
        let queued = match replica.pending_replays() {
            Ok(queue) => queue.len().to_string(),
            Err(error) => format!("an unknown number of (the queue cannot be read: {error})"),
        };
        let summary = format!(
            "deposition recovered: {rolled} unshipped transaction(s) {how}; \
             {queued} op(s) queued for replay by rid"
        );
        tracing::warn!(node = self.cfg.node_id, "{summary}");
        self.last_recovery = Some(summary);
        Ok(())
    }

    pub(crate) fn on_rebuild_done(
        &mut self,
        now: Now,
        op: OpId,
        ok: bool,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(job) = self.job.as_ref() else {
            return;
        };
        if matches!(job.phase, Phase::RetentionRebuild { op: o } if o == op) {
            self.retention_rebuild_done(now, ok, replica, out);
            return;
        }
        if !matches!(job.phase, Phase::Recover { op: o } if o == op) {
            return;
        }
        if !ok {
            self.finish_round(
                now,
                Some("rebuilding the deposed replica from the log failed".into()),
                replica,
                out,
            );
            return;
        }
        let rolled = match &job.what {
            What::Round { recover_rolled, .. } => *recover_rolled,
            _ => 0,
        };
        // The swap adopted the side replica's applied position: the log as
        // the rebuild read it, which segments shipped after this round's
        // tail to head extend. The cursor restarts there, as after a
        // retention rebuild — left behind, the next tail applied those
        // segments a second time over a namespace that already held them.
        let applied = replica.applied_seq_known();
        self.ship.next_seq = applied + 1;
        self.ship.head_seq = self.ship.head_seq.max(applied);
        self.ship.max_epoch = self.ship.max_epoch.max(replica.applied_epoch());
        let left = replica.journal_len().unwrap_or(0);
        match self.finish_recovery(
            rolled + left,
            "rolled back (rebuilt from the shared log where the strand left rows)",
            replica,
        ) {
            Ok(()) => self.round_renew(now, replica, out),
            Err(error) => self.finish_round(now, Some(error), replica, out),
        }
    }

    /// Whether this holder may skip reading its own stream this round
    /// (`Shipper::held_partitions`).
    fn skip_tail_as_holder(&mut self, now: Now) -> bool {
        if self.lease.ship_epoch(now, &self.cfg).is_none() || self.lease.epoch_held() {
            return false;
        }
        if self.ship.probe_now {
            // Plan 30 §M9: a strict read waits for proof of S3 liveness.
            self.ship.probe_now = false;
            self.ship.held_tail_at = Some(now.wait);
            return false;
        }
        match self.ship.held_tail_at {
            Some(at) if now.wait.since(at) < self.cfg.held_tail_staleness_ms as i64 => true,
            Some(_) => {
                self.ship.held_tail_at = Some(now.wait);
                false
            }
            None => {
                self.ship.held_tail_at = Some(now.wait);
                true
            }
        }
    }

    // ---- the round ----

    fn begin_round(&mut self, poll_triggered: bool, out: &mut Vec<Action>) {
        self.nudged = false;
        // This round takes the journal the waiting forward depends on.
        self.ship_for_forward = false;
        for barrier in &mut self.barriers {
            barrier.rounds = barrier.rounds.saturating_add(1);
        }
        tracing::trace!(node = self.cfg.node_id, poll_triggered, "round begins");
        self.job = Some(Job {
            what: What::Round {
                poll_triggered,
                head_before: self.ship.head_seq,
                published: false,
                epoch_closed: false,
                epoch_flush_release: false,
                recover_rolled: 0,
                epoch_probed: false,
            },
            phase: Phase::Upload,
            op: None,
            width: 0,
        });
        if self.epoch.open {
            // A continuation epoch is open: writes are local, nothing
            // ships; the round only probes whether S3 is back. Frozen (a
            // member is missing) or not, every member probes: the hold's
            // owner flushes and closes like an active epoch's holder
            // would (plan 30 §M10 — a member that never returns must not
            // keep the journal out of S3 forever; the flush's re-claim
            // CAS is the arbiter, and it fails if an admin leave fenced
            // the lease), and a member closes once the carried lease has
            // moved (`epoch_carrier_checked`), which it learns only by
            // asking S3. (Fix "S3 client recovery after a cut": a frozen
            // member used to skip its probe, so it stayed in the epoch —
            // applying nothing, its stream from the owner ended by the
            // close — until the missing member returned and unfroze it:
            // `epoch-member-dies-with-chunk`'s B.) A frozen epoch that
            // carries no lease has no hold owner either: every member
            // probes, or nobody would ever close it (the follow-up (d)
            // hang: S3 back, the cluster frozen for good).
            self.set_phase(
                Phase::Tail {
                    then: TailThen::EpochProbe,
                },
                None,
            );
            self.issue_tail(out);
            return;
        }
        let op = self.op_id();
        self.set_phase(Phase::Upload, Some(op));
        out.push(Action::UploadDirtyChunks {
            op,
            ino: None,
            round: true,
            complete: !self.round_waiters.is_empty()
                || self.journal_barrier_waiting()
                || self.publish_forced,
        });
    }

    pub(crate) fn on_uploads_done(
        &mut self,
        now: Now,
        op: OpId,
        result: UploadResult,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(job) = self.job.as_ref() else {
            return;
        };
        if job.op != Some(op) || !matches!(job.phase, Phase::Upload) {
            return;
        }
        let held = match &result {
            UploadResult::Done { held } => *held,
            _ => self.held_back,
        };
        self.held_back = held;
        match job.what {
            What::Round { .. } => match result {
                UploadResult::Done { .. } => {
                    let probed = matches!(
                        self.job.as_ref().map(|j| &j.what),
                        Some(What::Round {
                            epoch_probed: true,
                            ..
                        })
                    );
                    // ADR-99: what the probe found holds for the epoch it
                    // read for. An activation or another promise that came
                    // in since is asked about again next round.
                    let left = self.pr.epoch_left.take();
                    let unresolved =
                        self.epoch.promised() && left.is_some() && left == self.pr.epoch_id;
                    let probed = probed
                        && left.is_some() == unresolved
                        && unresolved == self.epoch.promised();
                    if self.epoch.open && !probed {
                        // Started before the epoch opened: S3 is not
                        // known to be back. Nothing ships; the next round
                        // probes.
                        self.finish_round(now, None, replica, out);
                        return;
                    }
                    if self.epoch.open {
                        // S3 is back and this node may ship: close the
                        // epoch; the journal ships under an ordinary S3
                        // lease from here.
                        if unresolved {
                            // Nothing of it is this node's to end.
                        } else if self.lease.epoch_held() {
                            // And the carried lease is re-claimed, whether
                            // or not anything waits to ship: members close
                            // only once it has moved (`epoch_reclaim_due`).
                            // FX-5: the `Ended { Owed }` record first; if it
                            // cannot be written there is no close this round
                            // (the next probed round retries), and this node
                            // stays the hold owner, not silent for nothing.
                            if !self.end_epoch_hold(replica, true) {
                                self.finish_round(now, None, replica, out);
                                return;
                            }
                            // Plan 30 §M10: silent until the journal is in.
                            self.pr.flush_pending = true;
                        } else if self.owes_carried_move() {
                            // The owed close (`owes_move`): it owes the
                            // carried lease's re-claim as a hold owner
                            // would, should the release not have landed.
                            if !self.end_epoch_hold(replica, true) {
                                self.finish_round(now, None, replica, out);
                                return;
                            }
                        }
                        out.push(Action::EpochClose {
                            epoch_id: self.pr.epoch_id.clone(),
                            unresolved,
                        });
                        self.skip_ship = false;
                        self.epoch_close_release(now, replica, out);
                        if let Some(Job {
                            what: What::Round { epoch_closed, .. },
                            ..
                        }) = self.job.as_mut()
                        {
                            *epoch_closed = true;
                        }
                    }
                    self.round_after_upload(now, replica, out);
                }
                UploadResult::Failed(error) => {
                    self.finish_round(
                        now,
                        Some(format!("chunk upload failed; not shipping: {error}")),
                        replica,
                        out,
                    );
                }
                UploadResult::Skip => self.finish_round(now, None, replica, out),
            },
            What::Handoff { .. } | What::Flush { .. } => match result {
                UploadResult::Done { .. } => {
                    self.lease.releasing = true;
                    self.flush_continue(now, 0, replica, out);
                }
                _ => self.finish_flush_job(now, false, replica, out),
            },
            _ => {}
        }
    }

    fn round_after_upload(&mut self, now: Now, replica: &dyn Replica, out: &mut Vec<Action>) {
        if self.lease.lost {
            self.set_phase(
                Phase::Tail {
                    then: TailThen::Recover,
                },
                None,
            );
            self.issue_tail(out);
            return;
        }
        self.round_renew(now, replica, out);
    }

    /// Whether the held lease should be renewed now: half its TTL is
    /// gone, a deposition hint asked for it, or a lease-capped grant asked
    /// for an early renewal of this very lease (`ShipState::renew_early_of`,
    /// `Core::lease_renew_for_grants`). Never under an epoch
    /// hold: the epoch carries exactly the lease object, and its other
    /// members close once S3 shows another (`epoch_carrier_checked`), so a
    /// renewal that lands changes what they wait on while this node still
    /// holds the epoch (chunk epoch-liveness-gap, `locks-blips-tight-faults`
    /// seed 409: a round begun before the activation renewed the lease it
    /// held again, the renewal landed as S3 was cut, the hold owner
    /// crashed, and the members closed and took the lease over at its
    /// expiry beside the hold it re-adopted at its restart). The hold
    /// needs no S3 lease; the flush's re-claim after the close renews it.
    fn renew_due(&self, now: Now) -> bool {
        // W2 C3: single flight; the lane's answer decides (`renew_go`
        // issues the retry of a lost swap).
        !self.renew_lane_out()
            && !self.lease.lost
            && !self.lease.epoch_held()
            && match &self.lease.held {
                Some((lease, _)) => {
                    self.ship.renew_now
                        || self.ship.renew_early_of == Some(lease.expires_unix_ms)
                        // C7-H1 (R6): on the honour clock; no honour end
                        // (a body of an earlier incarnation) is due now.
                        || self
                            .lease
                            .honour_left_ms(now, &self.cfg)
                            .is_none_or(|left| left <= (self.cfg.ttl_ms / 2) as i64)
                }
                None => false,
            }
    }

    /// How long until [`Self::renew_due`] turns true by the clock alone
    /// (`None`: it never will, or it is due already). The poll is armed
    /// for that moment (`next_poll_ms`), also when the renewal was brought
    /// forward: what asked for it starts a round at once, but the renewal may
    /// have to wait there like any other. A due renewal that waits for the
    /// holder's own other lease CAS ([`Self::renew_waits_for_own_cas`]) is
    /// due again when that wait ends by the clock, at a quarter of the TTL
    /// left: nothing else wakes the core for it while the CAS stays out.
    pub(crate) fn renew_due_in_ms(&self, now: Now) -> Option<u64> {
        if self.renew_lane_out()
            || self.lease.lost
            || self.lease.epoch_held()
            || self.lease.held.is_none()
        {
            return None;
        }
        // The honour remainder: a duration, armed as a wait-clock poll
        // (`next_poll_ms`); no honour end is due already (`None`).
        let honour_left = self.lease.honour_left_ms(now, &self.cfg)?;
        let left = honour_left - (self.cfg.ttl_ms / 2) as i64;
        if left > 0 {
            return Some(left as u64);
        }
        let guard = honour_left - (self.cfg.ttl_ms / 4) as i64;
        (self.ship.renew_after_cas && guard > 0).then_some(guard as u64)
    }

    /// A grant this root answered (a delegation's renewal, a lock grant
    /// or renewal of its own) was capped by its lease's usable end below
    /// what its holder needs (`grant_cap_ms`, `lock_cap_ms`): the lease is
    /// renewed at the next round, not at half its ttl. Each layer under
    /// the lease takes a margin off (the lease's usable end, the
    /// delegate's honoured window, its grant cap, the holder's window),
    /// so a delegated lock's window ends four margins before the lease
    /// expires: past the half-ttl renewal of a lease under eight margins
    /// (a 6 s lease at the 1 s margin). Asked once per lease expiry, and
    /// only while a renewal buys a margin or more: a lease renewed early
    /// is not renewed again for a margin. A renewal already due is asked
    /// for too: a round that began just before it fell due ends without
    /// it, and the next one came at the idle poll (up to a quarter ttl
    /// later: `-heavy` seed 1656, the root's own grant lapsed 1.2 s
    /// before its lease was renewed).
    pub(crate) fn lease_renew_for_grants(&mut self, now: Now, out: &mut Vec<Action>) {
        if self.lease.lost || self.lease.epoch_held() || self.lease.releasing {
            return;
        }
        let Some((lease, _)) = self.lease.held.as_ref() else {
            return;
        };
        let expires = lease.expires_unix_ms;
        // Honour left (none: nothing left to count on, a full TTL to gain).
        let left = self
            .lease
            .honour_left_ms(now, &self.cfg)
            .unwrap_or(0)
            .max(0);
        let gain = self.cfg.ttl_ms as i64 - left;
        if self.ship.renew_early_of == Some(expires) || gain < self.cfg.expiry_margin_ms as i64 {
            return;
        }
        self.ship.renew_early_of = Some(expires);
        self.stats.lease_renewals_for_grants += 1;
        self.nudge(now, out);
    }

    fn issue_renew(&mut self, now: Now, mid_ship: bool, out: &mut Vec<Action>) {
        self.ship.renew_after_cas = false;
        let (mine, tag) = self.lease.held.clone().expect("held");
        // W2 C3: the swap after the lane's own-tenure answer is the retry
        // on the tag that answer adopted: a second loss ends in the final
        // probe, not in a third swap. Never a tag kept in the lane.
        let retry =
            matches!(self.renew_lane, Some(RenewLane::Retry { epoch }) if epoch == mine.epoch);
        if retry {
            self.renew_lane = None;
        }
        let mut renewed = self.lease.renewed_lease(now, &self.cfg, &mine);
        self.clear_covered_tail(&mut renewed);
        let op = self.issue_moving_cas(&renewed, Some((&mine, tag)), out);
        self.set_phase(
            Phase::Renew {
                retry,
                mid_ship,
                sent: Box::new(renewed),
            },
            Some(op),
        );
    }

    fn round_renew(&mut self, now: Now, replica: &dyn Replica, out: &mut Vec<Action>) {
        if self.renew_go(now) {
            self.issue_renew(now, false, out);
            return;
        }
        self.round_gate(now, replica, out);
    }

    /// Whether a due renewal waits for this holder's own other CAS of the
    /// lease (a reconfiguration of the backup set, a mark, or the clear of
    /// an inherited mark, with their re-reads): both swap on the tag the
    /// renewal would, so the one that lands second always loses, re-reads
    /// the object and goes again: two lease reads, each a full S3 round trip.
    /// Under slow lease reads that put the renewal seconds late, landing
    /// after the core had stalled again: its lease then capped every grant
    /// to nothing (`delegated-core-stall-root-backup` under
    /// `AUTHORITY_SIM_LEASE_READS=0:0:800:1000`: the root dropped a backup
    /// after a stall, and a delegation lapsed at the cap of the lease the
    /// renewal never extended). The renewal goes once the other CAS has
    /// landed (`renew_after_own_cas`), on its tag. Not past a quarter of the
    /// TTL left: then the renewal races as before rather than wait on a CAS
    /// that may itself be slow.
    pub(crate) fn renew_waits_for_own_cas(&mut self, now: Now) -> bool {
        let cas_out = self.own_lease_cas_out();
        let waits = cas_out
            && self
                .lease
                .honour_left_ms(now, &self.cfg)
                .is_some_and(|left| left > (self.cfg.ttl_ms / 4) as i64);
        if waits && !self.ship.renew_after_cas {
            self.ship.renew_after_cas = true;
            self.stats.lease_renewals_after_own_cas += 1;
        }
        waits
    }

    /// A lease CAS of this holder's other than the renewal's is out (or its
    /// re-read): a reconfiguration, a mark, a mark's clear.
    fn own_lease_cas_out(&self) -> bool {
        self.ack.reconfig.is_some() || self.ack.marking.is_some() || self.ack.unmarking.is_some()
    }

    /// After every event: a renewal that waited for this holder's own
    /// other lease CAS (`renew_waits_for_own_cas`) goes in the next round
    /// once that CAS is no longer out.
    pub(crate) fn renew_after_own_cas(&mut self, now: Now, out: &mut Vec<Action>) {
        if self.ship.renew_after_cas && !self.own_lease_cas_out() {
            self.ship.renew_after_cas = false;
            if self.renew_due(now) {
                self.nudge(now, out);
            }
        }
    }

    /// Where a round goes after its renewal: the gate (the renewal
    /// opened the round), or back into the ship loop it interrupted.
    fn round_after_renew(
        &mut self,
        now: Now,
        mid_ship: bool,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        // ADR-52: a renewal that landed proves nobody took over: the
        // singleton answers held for a stale lease are asked again now, not
        // at the next shipping tick.
        if self.has_stale_lease_parks() {
            self.complete_ready(now, replica, out);
        }
        if mid_ship {
            self.round_ship(now, 0, replica, out);
        } else {
            self.round_gate(now, replica, out);
        }
    }

    fn round_gate(&mut self, now: Now, replica: &dyn Replica, out: &mut Vec<Action>) {
        // W2 C3: no marker, drain or gate opening while the renewal's lane
        // is out.
        if self.lease.gate.is_some() && !self.lease.lost && !self.renew_lane_out() {
            match self.complete_gate(now, replica, out) {
                GateStep::Done => {
                    // The gate opened in a round, not in the acquisition
                    // (its marker PUT failed there, or it waited for the
                    // quarantine or the drain): the root is usable only
                    // now, so the generations a predecessor left live are
                    // learned here — `finish_acquire` saw a closed gate
                    // (long-delegated seed 70705: never inherited, the
                    // delegate's stream refused for good and its
                    // acknowledged writes never appended).
                    self.delegation_sync(now, replica, out);
                }
                GateStep::NeedMarker => {
                    self.issue_marker(now, 0, replica, out);
                    return;
                }
                GateStep::NeedDrain => {
                    self.issue_drain(now, out);
                    return;
                }
                GateStep::Failed(error) => {
                    tracing::error!(%error, node = self.cfg.node_id, "takeover gate failed; retrying next round");
                }
                GateStep::Wait => {
                    tracing::debug!(
                        node = self.cfg.node_id,
                        "takeover gate waits out the read-delegation quarantine"
                    );
                }
            }
        }
        self.round_tail(now, replica, out);
    }

    fn round_tail(&mut self, now: Now, replica: &dyn Replica, out: &mut Vec<Action>) {
        if self.skip_tail_as_holder(now) {
            self.round_ship(now, 0, replica, out);
            return;
        }
        // The holder's periodic look at its own stream (`held_tail_
        // staleness_ms`): nobody else may have appended, so one GET of
        // the next sequence answers it (EC2 finding R2-2: a full-width
        // probe cost an idle holder ~100 GET-404s a minute); a hit is
        // followed by a full-width run like any saturated probe.
        if self.lease.ship_epoch(now, &self.cfg).is_some() && !self.lease.epoch_held() {
            self.set_phase(
                Phase::Tail {
                    then: TailThen::Round,
                },
                None,
            );
            self.issue_tail_width(1, out);
            return;
        }
        // M7: the holder's stream has delivered everything it reported;
        // S3 has nothing a round could find sooner.
        if self.stream_covers_tail(now) {
            self.stats.stream_tail_skips += 1;
            self.round_ship(now, 0, replica, out);
            return;
        }
        self.set_phase(
            Phase::Tail {
                then: TailThen::Round,
            },
            None,
        );
        let width = self.stream_tail_width(now);
        self.issue_tail_width(width, out);
    }

    fn round_ship(
        &mut self,
        now: Now,
        attempts: u32,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let is_round = self
            .job
            .as_ref()
            .is_some_and(|j| j.kind() == JobKind::Round);
        // W2 C3: the retry of a lost swap is the slot's next op, before
        // the next segment.
        if is_round && self.renew_retry_pending() {
            self.issue_renew(now, true, out);
            return;
        }
        if is_round && self.renew_reread_out() {
            // No new segment beside the re-read once a quarter of the TTL
            // or less is left (the `renew_waits_for_own_cas` bound, no new
            // constant): the retry swap must not wait behind a slow PUT
            // and let the lease lapse. The round waits for the answer.
            let quarter = self
                .lease
                .honour_left_ms(now, &self.cfg)
                .is_none_or(|left| left <= (self.cfg.ttl_ms / 4) as i64);
            if quarter {
                self.stats.renew_ships_held_by_quarter += 1;
                self.set_phase(Phase::RenewLaneWait, None);
                return;
            }
        }
        let lane = self.renew_reread_out();
        match self.issue_ship(now, attempts, replica, out) {
            Ok(true) if lane => self.stats.ships_during_renew_reread += 1,
            Ok(true) => {}
            Ok(false) => {
                // Journal but no authority: acquire for it (the
                // `ship-pending-journal` fallback), after this round.
                if !self.lease.lost
                    && !self.epoch.active
                    && self.lease.gate.is_none()
                    && self.lease.held.is_none()
                    && !self.lease.epoch_held()
                    && replica.journal_has_undelegated()
                {
                    self.queued_jobs.push_back(JobReq::Acquire {
                        reason: "ship-pending-journal",
                        ask_handoff: self.cfg.p2p,
                    });
                } else if self.lease.gate.is_none()
                    && (self.epoch_reclaim_due()
                        || (!self.epoch.open
                            && self.epoch_reclaim_pending(now)
                            && replica.locks().live_grants_len(now.wait) > 0))
                    && !self
                        .queued_jobs
                        .iter()
                        .any(|j| matches!(j, JobReq::Acquire { .. }))
                {
                    // Or the lease a close let go with lock grants kept
                    // under it: their holders' renewals wait for it,
                    // whether or not this node owed the carried lease's
                    // re-claim (an S3 holder the epoch did not carry, or
                    // a re-claim whose CAS was in doubt and landed).
                    self.queued_jobs.push_back(JobReq::Acquire {
                        reason: "epoch-close-reclaim",
                        ask_handoff: false,
                    });
                }
                self.dead_root_check(now, out);
                // A holder with nothing else to ship may still sit on a
                // stale backlog of read-time bumps (plan 29 M3b).
                if attempts == 0
                    && self.atime_stale(now, replica)
                    && self.issue_atime_ship(now, 0, ShipPurpose::AtimeStale, replica, out)
                {
                    return;
                }
                self.round_publish(now, replica, out);
            }
            Err(error) => self.finish_round(now, Some(error), replica, out),
        }
    }

    /// A root that dies with no backup is replaced only by a TTL
    /// takeover, and only the lease path starts one. An op a sequencer
    /// accepted that waits for the log to carry it (`AwaitingLog`: the
    /// root's append, or a delegate's stream appended by the root) is on
    /// no path at all: with the root dead it waited out its client
    /// deadline (2 × TTL) before its retry took the lease path. So a
    /// node with such an op older than the inbox's P2P grace reads the
    /// lease each round, and takes the root over once the lease ran out
    /// unrenewed (`on_dead_root_get`); a live root's lease never does,
    /// and nothing is asked of a live holder. A lease last seen live is
    /// not read again before the expiry it showed (a holder that is only
    /// slow renews before then), so the check costs about one read per
    /// renewal period, not one per round; nor while suspended, where the
    /// acquisition is refused anyway.
    pub(crate) fn dead_root_check(&mut self, now: Now, out: &mut Vec<Action>) {
        // (This node's own unexpired lease, an epoch close's pending
        // re-claim, is no dead root's either.)
        // Plan 43 C7b: seen live on this node's own observation (the key
        // watched for less than its holder's TTL), not by the holder's wall
        // expiry against this clock.
        let seen_live = self.lease.live_holder_seen(now, &self.cfg).is_some();
        if self.dead_root_get
            || seen_live
            || self.mode.suspended
            || self.lease.held.is_some()
            || self.lease.lost
            || self.lease.gate.is_some()
            || self.epoch.active
            || self.lease.epoch_held()
            || !self.awaits_dead_root(now)
            || self
                .queued_jobs
                .iter()
                .any(|j| matches!(j, JobReq::Acquire { .. }))
        {
            return;
        }
        self.dead_root_get = true;
        self.issue_s3(S3Op::LeaseGet, S3For::DeadRoot, out);
    }

    fn awaits_dead_root(&self, now: Now) -> bool {
        let grace = self.cfg.inbox_p2p_grace_ms as i64;
        self.clients.values().any(|c| {
            matches!(c.phase, super::client::Phase::AwaitingLog { .. })
                && now.wait.since(c.submitted) >= grace
        })
    }

    pub(crate) fn on_dead_root_get(
        &mut self,
        now: Now,
        result: S3Result,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        self.dead_root_get = false;
        let S3Result::LeaseGet(Ok(Some((lease, _)))) = result else {
            return;
        };
        self.lease.note_object(&lease);
        // Only a lease that ran out unrenewed is a dead root's: a released
        // one was let go with everything shipped (the op's records come
        // with the next tail), and taking it would only move it.
        if lease.holder == 0
            || lease.holder == self.cfg.node_id
            || lease.released
            || !self.lease.claimable_observed(now, &self.cfg)
            || self.lease.held.is_some()
            || !self.awaits_dead_root(now)
        {
            return;
        }
        self.stats.dead_root_acquires += 1;
        tracing::warn!(
            node = self.cfg.node_id,
            holder = lease.holder,
            epoch = lease.epoch,
            "ops wait for a root whose lease ran out: taking the root over"
        );
        self.enqueue_job(
            now,
            JobReq::Acquire {
                reason: "dead-root",
                ask_handoff: false,
            },
            replica,
            out,
        );
    }

    /// Whether this node has applied every marker of its own, which a publish
    /// waits for (`Meta::log_facts_at`). The gate has, but for the one of an
    /// earlier claim that turned up in the log since: it is applied here, so no
    /// publish waits for the next claim.
    fn own_markers_applied(&self, replica: &dyn Replica) -> bool {
        match replica.reship_epochs_at_takeover(None, &[]) {
            Ok(_) => true,
            Err(error) => {
                tracing::error!(node = self.cfg.node_id, %error, "an own marker could not be applied; the publish waits");
                false
            }
        }
    }

    pub(crate) fn round_publish(&mut self, now: Now, replica: &dyn Replica, out: &mut Vec<Action>) {
        let holder_epoch = self.lease.ship_epoch(now, &self.cfg);
        let cadence_due =
            self.publish_forced || self.ship.shipped_since_publish >= self.cfg.publish_every;
        // The time first: `has_dirty` reads the `dirty` keyspace from its
        // start, over every tombstone the publishes' clears left there
        // since the last vacuum. Asked on every round, it was most of a
        // busy root's core (two nodes, a delegate's 100,000-entry `rm -rf`:
        // 64 % of the core's samples, the delegate's unlinks from 1,200 to
        // 110 a second), and its answer only matters once a publish is
        // `publish_idle_ms` overdue.
        let idle_due = self.cfg.publisher
            && now.wait.since(self.ship.last_publish) >= self.cfg.publish_idle_ms as i64
            && replica.has_dirty();
        if !self.cfg.publisher || self.publishing.is_some() || self.skip_ship {
            self.round_release(now, replica, out);
            return;
        }
        match holder_epoch {
            Some(epoch)
                if (cadence_due || idle_due)
                    && self.own_markers_applied(replica)
                    && !replica.has_outstanding_speculation() =>
            {
                let op = self.op_id();
                self.publishing = Some(op);
                self.publish_forced = false;
                self.ship.shipped_since_publish = 0;
                self.ship.last_publish = now.wait;
                out.push(Action::Publish {
                    op,
                    epoch: self.ship.last_ship_epoch.max(epoch),
                });
                if let Some(Job {
                    what: What::Round { published, .. },
                    ..
                }) = self.job.as_mut()
                {
                    *published = true;
                }
            }
            // M4: a follower's idle cadence clears what the head commit
            // already covers instead of publishing.
            None if idle_due => {
                let op = self.op_id();
                self.publishing = Some(op);
                self.ship.last_publish = now.wait;
                out.push(Action::FollowHead { op });
            }
            _ => {}
        }
        self.round_release(now, replica, out);
    }

    /// Whether this node's journal is empty, for a decision that releases the
    /// lease or hands it off. A read error is not "drained": rows already
    /// acknowledged to clients may be unshipped behind it (`flex-tight` seed
    /// 485 lost operations from a release over such rows), so the caller must
    /// fail closed: keep the lease and try again. Counted and warned here.
    fn journal_drained(&mut self, replica: &dyn Replica, site: &str) -> Result<bool, String> {
        replica.journal_is_empty().map_err(|e| {
            self.stats.journal_read_errors += 1;
            let error = format!("reading the journal before {site}: {e}");
            tracing::warn!(node = self.cfg.node_id, %error, "journal read failed; failing closed");
            error
        })
    }

    pub(crate) fn round_release(&mut self, now: Now, replica: &dyn Replica, out: &mut Vec<Action>) {
        // W2 C3: no release or handoff while the renewal's lane is out; the
        // round ends.
        if self.renew_lane_out() {
            self.finish_round(now, None, replica, out);
            return;
        }
        let drained = match self.journal_drained(replica, "a release decision") {
            Ok(drained) => drained,
            // No release, no `EpochFlushed`, no handoff pause and no nudge:
            // the next round decides again. The round itself did not fail
            // (a read error here is counted and warned): its waiters and
            // barriers are answered as for any round that released nothing.
            Err(_) => {
                self.finish_round(now, None, replica, out);
                return;
            }
        };
        // The continuation epoch's flush: its journal is in S3 and the
        // lease taken for it can go — unless lock grants are live under
        // it: then the flush is over and the lease stays, as an idle
        // holder's would (below). Releasing dropped every grant a moment
        // after the close kept them (`epoch_close_release`), fencing the
        // lock holders with `EIO` all the same.
        //
        // Nor does it go when it is this node's own pre-cut lease (the
        // close let it go, the flush re-claimed it) and nobody wants it, or
        // when this node is the only write-eligible one and nobody wants it
        // (the acquisition and its release would repeat at every cut): a
        // node that gave it away held none when the next cut formed its
        // epoch, and every write in an epoch carrying no lease is refused
        // `EROFS` until S3 returns (`stress-ng-fs-faults`: the canary
        // create after the last grant ended). Afterwards the ordinary
        // rules apply: an idle release, a handoff to a wanter, the release
        // at unmount.
        let flushed = self.epoch.flushing
            && self.lease.held.is_some()
            && !self.lease.lost
            && !self.lease.epoch_held()
            && drained;
        // The takeover floor holds an epoch's flush release too, and so does
        // a *fast takeover's* gate before its marker landed (no floor yet,
        // no adopted delegation table). Not the epoch's own re-claim's
        // gate: `locks-blips-tight-faults` seed 5379 reaches that one, and
        // there the release is the epoch's design when a node wants the
        // lease; with nobody wanting it, `keep_own` holds it.
        let fast_gate = self.lease.gate.as_ref().is_some_and(|g| g.fast_prev);
        // And a takeover of another node's lease: its gate strands what the
        // previous tenure acknowledged to its clients but never shipped, and
        // replays it (`flex-tight` seed 485: a member took an epoch holder's
        // lease over while its own epoch flush was pending; the flush
        // released the lease before the marker landed, so the gate never
        // ran, and the next claim, a plain one, found nothing to strand: the
        // holder's acknowledged ops were lost).
        // And a gate that still re-applies a sealed backup's tail (a
        // self-claim's too): the release would strand those rows.
        let foreign_takeover = self.lease.gate.as_ref().is_some_and(|g| {
            (g.takeover && self.lease.prev_holder.is_some()) || g.backup_tail_epoch.is_some()
        });
        let nobody_wants = self.lease.wanted.is_empty() && !self.lease.release_when_idle;
        let keep_own = self.lease.resumed_tenure && nobody_wants;
        // A complete roster read listing only this node: nobody else can
        // write, so there is no one to hand the lease to. An unread or
        // partial roster counts as having peers.
        let sole_writer = nobody_wants
            && !self.roster.peers_unknown()
            && self.roster.write_eligible() == [self.cfg.node_id];
        // Nor when a lock request of this node's own waits for it: with a
        // grant live a moment later the lease would stay all the same, and
        // released before, each new lease (taken for that very request) went
        // back unused, every release in doubt fencing the node for seconds
        // (`locks-unlinked-delegated-blips-late-applied` seed 763 with slow
        // lease reads: a minute). The flush is over then, so a node that
        // wants the lease gets it by the ordinary handoff.
        if flushed
            && (replica.locks().live_grants_len(now.wait) > 0
                || self.lock_own_waits_for_root(replica)
                || keep_own
                || sole_writer
                || self.in_takeover_floor(now)
                || fast_gate
                || foreign_takeover)
        {
            out.push(Action::EpochFlushed);
        } else if flushed {
            self.lease.releasing = true;
            if let Some(Job {
                what:
                    What::Round {
                        epoch_flush_release,
                        ..
                    },
                ..
            }) = self.job.as_mut()
            {
                *epoch_flush_release = true;
            }
            self.release_after_atime(now, replica, out);
            return;
        }
        // A wanter whose batches stopped no longer wants it (`noted_ttl`).
        let note_ttl = self.noted_ttl();
        self.lease.expire_noted(now, note_ttl);
        if self.lease.held.is_none() || self.lease.lost || !self.lease.wants_handoff(now, &self.cfg)
        {
            self.finish_round(now, None, replica, out);
            return;
        }
        // Nor while the takeover gate is pending, nor inside the takeover
        // floor. The gate: a successor adopts its predecessor's delegation
        // table only once it is `root_usable`, which needs a ship epoch,
        // which a pending gate lacks, so the live-generation check below
        // sees none; released, the lease left the log's table naming this
        // node root of live generations and their delegates' forwards were
        // refused `NotHolder` for ever (`delegated-holder-cut` seeds 65
        // and 97, which the whole-bound floor of plan 43 C7-H2 exposed).
        // The floor (`in_takeover_floor`): the node that takes a released
        // lease over starts without it.
        if self.lease.gate.is_some() || self.in_takeover_floor(now) {
            self.finish_round(now, None, replica, out);
            return;
        }
        // Plan 30 §M11: the root lease stays while a delegation is live —
        // a successor could not honour the grants' expiries (it has no
        // clock for them), and the delegates keep their local speed
        // exactly by the root not moving. Other writers forward.
        if self.deleg_live_generations() > 0 {
            self.finish_round(now, None, replica, out);
            return;
        }
        // W2 C4 (ADR-64 R6): nor while a settle this root sent into a
        // generation that has ended is still to come back: the round that
        // shipped the cut and release rows is the one that decides here, and
        // the requester can only react to that very segment.
        if self.cut_settles_owed(now, replica) {
            self.stats.releases_held_for_cut_settles += 1;
            self.finish_round(now, None, replica, out);
            return;
        }
        // Plan 30 §M14: nor while the table holds any grant, expired ones
        // included (a successor would start a grace; the holders keep their
        // locks instead). Counting only live grants here let a fresh
        // takeover idle-release with waiters parked behind expired entries
        // and left two non-holders pointing at each other
        // (`locks-failover-backup` seed 1593).
        if replica.locks().grants_len() > 0 {
            self.finish_round(now, None, replica, out);
            return;
        }
        // Nor inside a lock grace (the quarantine of a released or
        // restarted predecessor's grants, an outwaited delegate's subtree
        // grace), or with any other lock duty live: the release would be
        // marked, and its taker grants nothing for a whole grace from its
        // first sight of it (`lock_on_released_takeover`). Handed over
        // inside the grace, the grace started again at every handoff, and
        // the nodes whose lock requests wanted the lease passed it round
        // inside theirs: no lock was granted for 40 s and more after a
        // suspended root's delegation was reclaimed
        // (`locks-delegated-production-ttl-heavy` seeds 969 and 1123 with
        // slow lease reads). Kept, the grace ends here once.
        if self.lock_duty_live(now, replica) {
            self.finish_round(now, None, replica, out);
            return;
        }
        // EC2 finding 2: the wanters are across a P2P partition from a
        // holder its own side is using: the lease stays (they keep being
        // served through the inbox).
        if self.keeps_lease_for_p2p_side(now) {
            self.finish_round(now, None, replica, out);
            return;
        }
        // Nor while the takeover drain's leftovers wait for the holder tick
        // (ADR-47: batches the gate's drain could not run, read again from
        // storage once the view is open). Released first, they are still in
        // the bucket, and the next holder's gate reads them again: under
        // inbox reads of seconds every drain outlasted the read freshness
        // bound and left them all, and the lease went from gate to gate,
        // each released on a peer's ask as it opened, with nothing run
        // (`sticky-root-designee-inbox-skew` seed 1261, once a slow drain no
        // longer cost the holder its lease).
        // Bounded (`Deadlines::leftover_hold`): a halt that persists (a
        // failing read, a meta error) would keep the lease for ever. Past
        // the bound the lease is released as idle; the leftovers stay in the
        // bucket for the next holder's drain.
        let leftover_hold = self.dl_t().leftover_hold;
        if self
            .inbox
            .leftover
            .as_ref()
            .is_some_and(|l| l.holds_lease(now.wait, leftover_hold))
        {
            self.finish_round(now, None, replica, out);
            return;
        }
        if self
            .lease
            .idle_release_due(now, &self.cfg, drained, self.held_back)
        {
            tracing::info!(node = self.cfg.node_id, "idle-releasing the lease");
            self.lease.releasing = true;
            self.begin_handoff_pause(now);
            self.release_after_atime(now, replica, out);
            return;
        }
        if !drained {
            // Force the backlog to zero: close the fast path for a while
            // so the next round can drain and release — but follow up
            // at once only if this round moved the log. A backlog that
            // did not ship is one the plan defers or holds (a manifest
            // waiting for a chunk only another node has, `store::held`),
            // and a round that ships nothing re-run with no delay is a
            // busy loop for as long as that node is away (fix "capture
            // under an epoch hold": flex seed 1007's holder ran 684 433
            // rounds at one instant). The poll retries at its cadence,
            // and the chunk's arrival nudges nothing it needs to.
            let moved = matches!(
                self.job.as_ref().map(|j| &j.what),
                Some(What::Round { head_before, .. }) if self.ship.head_seq != *head_before
            );
            // A round that moved nothing while rows are held or deferred is
            // not one a pause can help: the backlog is the held rows
            // (`store::held`; `repair drop-held`, a chunk only another node
            // has), which no pause drains. Renewed at every round for as
            // long as a peer wants the lease -- possibly hours without an
            // operator -- it kept the fast path shut, and with it this
            // holder's own ops waiting in line for the lease path
            // (`new_mutation_epoch` is `None` meanwhile): seconds per op in
            // drop-held-chain-backed seeds 1476 and 1851. The peer is
            // served by forwarding as before.
            let held = replica.held_summary();
            if !moved && (held.transactions > 0 || held.deferred > 0) {
                self.finish_round(now, None, replica, out);
                return;
            }
            self.begin_handoff_pause(now);
            if moved {
                self.nudged = true;
            }
        }
        self.finish_round(now, None, replica, out);
    }

    /// Ship-then-release (plan 20): pending read-time atime goes out in
    /// one last segment before the lease does.
    fn release_after_atime(&mut self, now: Now, replica: &dyn Replica, out: &mut Vec<Action>) {
        if self.issue_atime_ship(now, 0, ShipPurpose::AtimeBeforeRelease, replica, out) {
            return;
        }
        self.issue_release(now, replica, out);
    }

    /// ADR-55 (S8): the lease is not released while a release row of the
    /// root's own stream is unshipped. The flush before the release ships the
    /// journal, the row included; when S3 is unreachable the flush fails and
    /// the release never gets here, so the subtree stays blocked at the
    /// successor until the row ships (the cost of D3, `delegations.md`).
    pub(super) fn check_own_release_shipped(&mut self, replica: &dyn Replica) {
        // A journal that cannot be read is counted, not taken as empty: this
        // check only reports, but a silent skip would hide the very row it
        // looks for.
        let in_journal = match replica.journal_own_gens() {
            Ok(gens) => gens,
            Err(e) => {
                self.stats.journal_read_errors += 1;
                tracing::warn!(
                    node = self.cfg.node_id,
                    error = %e,
                    "reading the journal's own generations before the release failed"
                );
                Vec::new()
            }
        };
        let pending = self
            .dl
            .mine
            .iter()
            .filter(|(g, d)| d.release.is_some() && self.dl.own_minted.contains(g))
            .any(|(g, _)| in_journal.contains(g));
        if pending {
            self.stats.root_own_release_unshipped_at_lease_release += 1;
            tracing::error!(
                node = self.cfg.node_id,
                "releasing the lease with a release row of the root's own stream unshipped"
            );
            debug_assert!(
                false,
                "the lease is released with a release row of the root's own stream unshipped"
            );
        }
    }

    /// The release CAS — but a released lease can be taken over at once,
    /// so plan 30 §M8's read delegations must all be recalled (or
    /// outwaited) first. `releasing` is up by now: no new grant is made
    /// while the recalls run or the CAS is in flight.
    pub(super) fn issue_release(&mut self, now: Now, replica: &dyn Replica, out: &mut Vec<Action>) {
        if self.lease.held.is_none() {
            return;
        }
        self.lease.releasing = true;
        if let Some(Job {
            what: What::Flush { releasing, .. },
            ..
        }) = self.job.as_mut()
        {
            *releasing = true;
        }
        self.check_own_release_shipped(replica);
        if self.park_release_for_recalls(now, replica, out) {
            self.set_phase(Phase::RecallBeforeRelease, None);
            return;
        }
        let Some((lease, tag)) = self.lease.held.clone() else {
            return;
        };
        // Durable before the CAS goes out: a restart after it landed must
        // know the lease was let go (`PromiseState::released`), or an
        // activation carrying it would hold an epoch on a lease anyone
        // may claim without promises. The write runs off the core
        // (`Action::PersistReleaseRecord`): the CAS goes out at its event,
        // which comes back here (`on_release_record_persisted`).
        match self.record_release(&lease, out) {
            ReleaseRecord::Durable => {}
            ReleaseRecord::Pending => {
                self.pr.release_asked = Some(now.wait);
                self.set_phase(
                    Phase::PersistRelease {
                        rec: (lease.epoch, lease.expires_unix_ms),
                    },
                    None,
                );
                return;
            }
            ReleaseRecord::Failed => {
                self.release_wait_done(out);
                self.lease.releasing = false;
                self.job_failed(now, "persisting the released lease".into(), replica, out);
                return;
            }
        }
        // Waited for, or its bound passed: done with. (Kept until here, so
        // that the re-entry after the record's write finds the wait as it
        // was left, its bound passed, and does not park again.)
        if let Some(w) = self.dl.release_wait.take() {
            self.cancel_timer(w.timer, out);
        }
        // Plan 43 C7-F F-a0: a release that leaves lock grants (or a grace
        // for an earlier tenure's) behind says so, as a marked tenure's
        // lease does: whoever takes it over inherits the duty. The mark is
        // exactly that: the held lease's own is not carried over, or it
        // would pass down every chain of releases whatever they left.
        // A record that expired but is still in the table counts too: a
        // renewal is still served while the release is under way and
        // extends a known record, expired or not (`LockTables::extend`),
        // and the taker of an unmarked released lease grants at once
        // (`acquire_won`). An idle release and a handoff wait for an empty
        // table; an operator's flush or stop, or a continuation epoch's
        // flush (which waits for no live grant only), may leave one.
        let duty = self.lock_duty_standing(now, replica);
        // Unmarked, nothing may be left behind after all: no renewal is
        // served until the CAS is settled (`release_unmarked_in_flight`).
        self.lk.release_unmarked = !duty;
        self.release_again = 0;
        let released = lease.released_granting(duty);
        let op = self.issue_s3(
            S3Op::LeaseSwap {
                lease: released,
                tag,
            },
            S3For::Job,
            out,
        );
        self.set_phase(Phase::Release, Some(op));
    }

    /// The job in the slot waits for the release record's write
    /// (`Phase::PersistRelease`).
    pub(crate) fn release_record_pending(&self) -> bool {
        self.job
            .as_ref()
            .is_some_and(|j| matches!(j.phase, Phase::PersistRelease { .. }))
    }

    /// The release's wait for recalls (kept across the record's write) is
    /// over: the release does not go on.
    fn release_wait_done(&mut self, out: &mut Vec<Action>) {
        if let Some(w) = self.dl.release_wait.take() {
            self.cancel_timer(w.timer, out);
        }
    }

    /// `Action::PersistReleaseRecord` finished. The writes of the key are
    /// serialised (`PromiseState::write_release_record`), so this is the
    /// one in flight. The release CAS goes out here, in this step, when
    /// the job still waits for exactly this record and `ok`.
    pub(crate) fn on_release_record_persisted(
        &mut self,
        now: Now,
        record: Option<(Epoch, i64)>,
        ok: bool,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        self.pr.release_inflight = None;
        if ok {
            self.pr.release_record = record;
        } else {
            // The key may or may not have landed (the write went to the
            // journal, the sync failed): what is on disk is not known, so a
            // release writes its record again rather than trust the old one
            // (a clear that half landed must not let the CAS go out
            // unrecorded). A stale record that stands is the conservative
            // side.
            self.pr.release_record = None;
            tracing::warn!(
                node = self.cfg.node_id,
                ?record,
                "persisting the released lease failed"
            );
        }
        let waiting = match self.job.as_ref().map(|j| &j.phase) {
            Some(Phase::PersistRelease { rec }) => Some(*rec),
            _ => None,
        };
        match waiting {
            Some(rec) if Some(rec) == record => {
                let kind = self
                    .job
                    .as_ref()
                    .map(|j| j.kind())
                    .unwrap_or(JobKind::Round);
                let same_lease = self
                    .lease
                    .held
                    .as_ref()
                    .is_some_and(|(l, _)| (l.epoch, l.expires_unix_ms) == rec)
                    && !self.lease.lost;
                if !same_lease {
                    // Deposed or lost while the record was written: the
                    // record stands (conservative), no CAS goes out.
                    self.release_wait_done(out);
                    self.lease.releasing = false;
                    self.lease_gone_mid_job(now, kind, replica, out);
                } else {
                    let state = if ok {
                        ReleaseRecord::Durable
                    } else {
                        ReleaseRecord::Failed
                    };
                    match state {
                        ReleaseRecord::Durable => {
                            if let Some(asked) = self.pr.release_asked.take() {
                                let waited = now.wait.0.saturating_sub(asked.0).max(0) as u64;
                                self.stats.release_record_waits += 1;
                                self.stats.release_record_wait_ms_total += waited;
                                self.stats.release_record_wait_ms_max =
                                    self.stats.release_record_wait_ms_max.max(waited);
                                tracing::info!(
                                    node = self.cfg.node_id,
                                    waited_ms = waited,
                                    "release record durable; sending the release CAS"
                                );
                            }
                            if matches!(kind, JobKind::Handoff | JobKind::Flush)
                                && replica.journal_len().ok() != Some(0)
                            {
                                // Legal in the daemon: the FUSE fast path admits on
                                // a published view, concurrently with the core, and
                                // a write admitted just before `releasing` rose may
                                // journal in this gap. The driver's quiesce and
                                // journal check fail the CAS then. The invariant
                                // that holds is "no row at the CAS", enforced there.
                                self.stats.release_rows_in_gap += 1;
                                tracing::debug!(
                                    node = self.cfg.node_id,
                                    "journal rows appeared while the release record was written"
                                );
                            }
                            self.issue_release(now, replica, out);
                        }
                        ReleaseRecord::Pending | ReleaseRecord::Failed => {
                            self.release_wait_done(out);
                            self.lease.releasing = false;
                            self.job_failed(
                                now,
                                "persisting the released lease".into(),
                                replica,
                                out,
                            );
                        }
                    }
                }
            }
            // The job waits for a later write of the key (queued behind
            // the one that just finished).
            Some(_) => {}
            // The release was abandoned in the gap (the lease lost, the
            // job ended): no CAS goes out, and the record on disk is
            // stale, which is the conservative side. Clear it unless a
            // release is under way again.
            None => {
                if !self.lease.releasing {
                    self.release_wait_done(out);
                }
                self.release_superseded(false, out)
            }
        }
        if let Some(n) = self.pr.release_next.take() {
            if !(ok && n == record) {
                self.write_release_record(n, out);
            }
        }
    }

    /// Plan 30 §M8: the recalls a release waited for are done.
    pub(crate) fn release_after_recalls(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(job) = self.job.as_ref() else {
            return;
        };
        if !matches!(job.phase, Phase::RecallBeforeRelease) {
            return;
        }
        let kind = job.kind();
        let waited = self.dl.release_wait.take();
        if self.lease.held.is_some() && !self.lease.lost {
            match waited {
                // Past its bound: `issue_release` does not wait again.
                Some(w) if w.bound_passed => self.dl.release_wait = Some(w),
                Some(w) => {
                    self.cancel_timer(w.timer, out);
                    // The generations' ends journaled their `DelegateNodeEnded`s,
                    // after the delegates' last rows: they ship before the
                    // lease goes (the next root learns the table from the
                    // log). A round decides again once they shipped
                    // (with the lock grants the recalls handed back, it
                    // keeps the lease, as with any grant); a flush or a
                    // handoff ships on and releases.
                    let drained = match self.journal_drained(replica, "the release") {
                        Ok(drained) => drained,
                        Err(_) => {
                            match kind {
                                JobKind::Round => {
                                    self.lease.releasing = false;
                                    self.finish_round(now, None, replica, out);
                                }
                                _ => self.finish_flush_job(now, false, replica, out),
                            }
                            return;
                        }
                    };
                    if !drained {
                        match kind {
                            JobKind::Round => {
                                self.lease.releasing = false;
                                self.nudged = true;
                                self.finish_round(now, None, replica, out);
                            }
                            _ => self.flush_continue(now, 0, replica, out),
                        }
                        return;
                    }
                }
                None => {}
            }
            self.issue_release(now, replica, out);
            return;
        }
        if let Some(w) = waited {
            self.cancel_timer(w.timer, out);
        }
        // The lease went away while the recalls ran: nothing to release.
        self.lease.releasing = false;
        match kind {
            JobKind::Round => self.finish_round(now, None, replica, out),
            _ => self.finish_flush_job(now, false, replica, out),
        }
    }

    pub(super) fn finish_round(
        &mut self,
        now: Now,
        failed: Option<String>,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        self.epoch_hold_after_kept_release(now, replica, out);
        let Some(job) = self.job.take() else {
            return;
        };
        let What::Round {
            poll_triggered,
            head_before,
            published,
            ..
        } = job.what
        else {
            self.job = Some(job);
            return;
        };
        // A failed renewal re-read beside the slot ends a round as failed.
        let failed = failed.or_else(|| self.renew_lane_failure.take());
        self.stats.rounds_completed += 1;
        // A retry swap this round did not issue (it ended first) is not
        // kept: the jobs it held back start, and the next round renews as
        // `renew_due` says.
        self.drop_unissued_retry();
        if let Some(error) = &failed {
            let failing = self
                .failing
                .get_or_insert_with(|| FailingRounds::new(now.wait));
            if let Some(unlogged) = failing.note(now.wait, error) {
                tracing::warn!(
                    node = self.cfg.node_id,
                    %error,
                    unlogged,
                    "sync round failed; will retry"
                );
            }
            self.ship.last_error = Some(error.clone());
        } else if let Some(failing) = self.failing.take_if(|_| !self.epoch.open) {
            // A round of an open epoch ends without an error while S3 is still away.
            tracing::info!(
                node = self.cfg.node_id,
                failed = failing.rounds,
                "sync rounds succeed again"
            );
        }
        let backlog_left = !replica.journal_is_empty().unwrap_or(true);
        let productive = self.nudged
            || self
                .barriers
                .iter()
                .any(|b| b.phase == BarrierPhase::Forwarded)
            || self.ship.head_seq != head_before
            || backlog_left
            || !poll_triggered
            || failed.is_some()
            || !self.inbox.pending.is_empty();
        if productive {
            self.idle_rounds = 0;
        } else {
            self.idle_rounds = self.idle_rounds.saturating_add(1);
        }
        let waiters = std::mem::take(&mut self.round_waiters);
        for (op, req) in waiters {
            let result = match (&failed, req) {
                (Some(error), _) => Err(error.clone()),
                (None, Control::PublishNow) => {
                    if published {
                        Ok(ControlOk::Published {
                            applied: replica.applied_seq().unwrap_or(0),
                        })
                    } else {
                        Err("publish deferred: not the holder, or speculation outstanding".into())
                    }
                }
                (None, Control::Reintegrate) => {
                    if self.lease.lost {
                        // Not recovered this round: leave the request for
                        // the next one.
                        self.round_waiters.push((op, Control::Reintegrate));
                        continue;
                    }
                    Ok(ControlOk::Text(self.last_recovery.clone().unwrap_or_else(
                        || "not deposed: nothing to recover".into(),
                    )))
                }
                (None, req) => Err(format!("{req:?} is not answered by a sync round")),
            };
            out.push(Action::ControlDone { op, result });
        }
        self.finish_barriers(now, failed.as_deref(), replica, out);
        if !self.round_waiters.is_empty() || self.journal_barrier_waiting() {
            self.nudged = true;
        }
        out.push(Action::RoundDone { failed });
        let delay = if self.nudged {
            0
        } else {
            self.next_poll_ms(now)
        };
        self.arm_poll(now, delay, out);
        self.nudged = false;
        self.inbox_holder_tick(now, replica, out);
        self.start_next_job(now, replica, out);
    }

    /// Whether `barrier`'s rows are all in the log: none at or below its
    /// position is left in the journal, and none left it because a
    /// deposition stranded it.
    ///
    /// A deposition takes rows out of the journal without shipping them
    /// (`recover_deposed` strands them and queues them for replay by rid
    /// to the new holder), so an emptied journal proves nothing while
    /// this node is deposed or still has replays to run. Three guards
    /// cover it: a barrier is refused while `lease.lost` (`on_control`),
    /// every waiting barrier fails as the node is deposed
    /// ([`Self::fail_barriers`]) — before the recovery round strands
    /// anything — and a barrier admitted after the recovery waits here
    /// until this node's own replays have settled (the replayed op is
    /// then the new holder's, durable under its acknowledgement policy
    /// like any forwarded write).
    fn barrier_shipped(&self, barrier: &BarrierWait, replica: &dyn Replica) -> bool {
        !self.lease.lost
            && !replica
                .journal_unshipped_through(barrier.upto)
                .unwrap_or(true)
            && !self.own_replays_unsettled(replica)
    }

    /// The refusal of a barrier on a deposed node: transient, the caller
    /// retries once the recovery round has run.
    pub(crate) fn barrier_refused_deposed() -> String {
        "journal not shipped: this node was deposed and is recovering \
         (its unshipped rows are replayed to the new holder)"
            .into()
    }

    /// This node was deposed: fail every waiting barrier now, before the
    /// recovery round strands its rows (which would empty the journal
    /// without shipping them — [`Self::barrier_shipped`]).
    ///
    /// Not a barrier in its second phase (ADR-87): its own journal rows were
    /// shipped before it got there, and what it waits for is the log's
    /// outcome of writes other sequencers answered; a deposition strands
    /// none of that (the stranded shadows are judged by their replays).
    pub(crate) fn fail_barriers(&mut self, out: &mut Vec<Action>) {
        let (second, first): (Vec<_>, Vec<_>) = std::mem::take(&mut self.barriers)
            .into_iter()
            .partition(|b| b.phase == BarrierPhase::Forwarded);
        self.barriers = second;
        for barrier in first {
            out.push(Action::ControlDone {
                op: barrier.op,
                result: Err(Self::barrier_refused_deposed()),
            });
        }
    }

    /// ADR-87: the caller of barrier `op` stopped waiting.
    pub(crate) fn cancel_barrier(&mut self, op: OpId) {
        self.barriers.retain(|b| b.op != op);
    }

    /// Whether a barrier still waits for this node's own journal: what makes
    /// a round run again at once and upload completely. A barrier in its
    /// second phase waits for the log, which neither speeds up.
    pub(super) fn journal_barrier_waiting(&self) -> bool {
        self.barriers
            .iter()
            .any(|b| b.phase == BarrierPhase::Journal)
    }

    /// A segment landed: answer every barrier whose rows have now all
    /// shipped, without waiting for the round to end (a busy holder's
    /// round ships for as long as its clients write). A barrier in its
    /// second phase is judged here too: the root, or a node that executed
    /// or replayed the rid itself, completes it by shipping.
    fn answer_shipped_barriers(&mut self, replica: &dyn Replica, out: &mut Vec<Action>) {
        self.answer_barriers(replica, true, out);
    }

    /// ADR-87: a log segment was applied: the barriers in their second phase
    /// are judged by what it carried.
    pub(super) fn answer_forwarded_barriers(
        &mut self,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        self.answer_barriers(replica, false, out);
    }

    fn answer_barriers(&mut self, replica: &dyn Replica, journal: bool, out: &mut Vec<Action>) {
        if self.barriers.is_empty() {
            return;
        }
        let barriers = std::mem::take(&mut self.barriers);
        for mut barrier in barriers {
            let step = match barrier.phase {
                BarrierPhase::Forwarded => self.judge_forwarded(&mut barrier, replica),
                BarrierPhase::Journal if journal && self.barrier_shipped(&barrier, replica) => {
                    self.leave_journal_phase(&mut barrier, replica)
                }
                BarrierPhase::Journal => BarrierStep::Wait,
            };
            match step {
                BarrierStep::Done => out.push(Action::ControlDone {
                    op: barrier.op,
                    result: Ok(ControlOk::Done),
                }),
                BarrierStep::Fail(error) => out.push(Action::ControlDone {
                    op: barrier.op,
                    result: Err(error),
                }),
                BarrierStep::Wait => self.barriers.push(barrier),
            }
        }
    }

    /// The first phase is over (this node's rows are in the log): a barrier
    /// that does not wait for forwarded writes is done; the others go on to
    /// the second phase, reading the writes they wait for first if the read
    /// at admission failed. That read is retried within the rounds the
    /// first phase has (`BARRIER_ROUNDS`), then fails transiently: never
    /// `Ok` for writes it could not name.
    fn leave_journal_phase(
        &mut self,
        barrier: &mut BarrierWait,
        replica: &dyn Replica,
    ) -> BarrierStep {
        if !barrier.forwarded {
            return BarrierStep::Done;
        }
        if barrier.fwd_pending_read {
            match replica.forwarded_awaiting_log() {
                Ok(fwd) => {
                    barrier.fwd = fwd;
                    barrier.fwd_pending_read = false;
                }
                Err(error) => {
                    return if barrier.rounds >= BARRIER_ROUNDS {
                        BarrierStep::Fail(format!("{BARRIER_FWD_UNREADABLE}: {error}"))
                    } else {
                        BarrierStep::Wait
                    };
                }
            }
        }
        if !barrier.fwd.is_empty() {
            self.stats.barriers_forwarded_waited += 1;
        }
        barrier.phase = BarrierPhase::Forwarded;
        self.judge_forwarded(barrier, replica)
    }

    /// Whether journal seq `pos` of this node, the position its `completed`
    /// row carries, is in the bucket (2.4.3): 0 is the log's own row; any
    /// other is a seq this node journaled or appended, which says nothing
    /// until it is positively shipped. Absence from the journal is never
    /// evidence (a deposition removes rows without shipping them), and a
    /// read error is "not yet".
    ///
    /// Counting a position absent from the journal as shipped would add
    /// nothing today: a row's journal entry and its `completed` row are one
    /// KV transaction, a power loss drops a prefix of the WAL and so loses
    /// both (`Meta::drop_losing_unsynced_for_tests`), and the deposition
    /// strand removes both. A `completed` row without its journal row, which
    /// the shortcut would misjudge, therefore does not arise. The
    /// `lease.lost` guard (spec 2.4.3) is not equivalent to anything else: a
    /// deposed node judges nothing by its shipped marker, only by the log's
    /// own row (position 0).
    fn forwarded_in_bucket(&self, pos: u64, replica: &dyn Replica) -> bool {
        if pos == 0 {
            return true;
        }
        if self.lease.lost {
            return false;
        }
        replica
            .journal_acked_seq()
            .is_ok_and(|shipped| self.archive_covers(pos, shipped))
    }

    /// ADR-87 (2.4.3): the second phase's judgement, per rid, of `barrier`.
    ///
    /// A rid judged done in the bucket is dropped from `barrier.fwd` and is
    /// never read again: its `completed` row is only retained for a window
    /// (`prune_completed`), so a barrier that re-judged it could wedge on a
    /// row pruned while a slower rid was still open. The barrier is done
    /// when `fwd` is empty (and the inode check passes). A rid whose
    /// outcome is a failure fails the barrier at once.
    fn judge_forwarded(&self, barrier: &mut BarrierWait, replica: &dyn Replica) -> BarrierStep {
        let rids: Vec<Rid> = barrier.fwd.iter().map(|(rid, _)| *rid).collect();
        // A replay of an acknowledged write that settled refused or as a
        // conflict copy: reported once.
        match replica.take_fwd_diverged(None, &rids) {
            Ok(Some(rid)) => return BarrierStep::Fail(barrier_fwd_lost(rid, FWD_DIVERGED)),
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(op = ?barrier.op, %error, "a forwarded barrier could not read the divergences; not yet");
                return BarrierStep::Wait;
            }
        }
        // Read once, only if a hint is still open: the hint's presence is
        // what says the log has not reached it.
        let mut live: Option<Option<Vec<(Rid, FwdKind)>>> = None;
        let mut open = Vec::with_capacity(barrier.fwd.len());
        for (rid, kind) in std::mem::take(&mut barrier.fwd) {
            let entry = match replica.completed_entry(rid) {
                Ok(entry) => entry,
                Err(error) => {
                    tracing::warn!(op = ?barrier.op, ?rid, %error, "a forwarded barrier could not read a write's outcome; not yet");
                    open.push((rid, kind));
                    continue;
                }
            };
            let Some((outcome, pos)) = entry else {
                // A hint retired at its position (the log reached what the
                // refusal was read from) is judged: nothing is left to wait
                // for. Any other rid, or a hint that cannot be read, is not
                // yet.
                if kind == FwdKind::Hint {
                    let still = live.get_or_insert_with(|| replica.forwarded_awaiting_log().ok());
                    if still
                        .as_ref()
                        .is_none_or(|still| still.contains(&(rid, kind)))
                    {
                        open.push((rid, kind));
                    }
                } else {
                    open.push((rid, kind));
                }
                continue;
            };
            let in_bucket = self.forwarded_in_bucket(pos, replica);
            match (kind, outcome) {
                (
                    FwdKind::Shadow | FwdKind::StreamedOwn | FwdKind::Replay { .. },
                    CompletedOutcome::Executed { .. },
                )
                | (FwdKind::Hint, CompletedOutcome::Refused { .. }) => {
                    if !in_bucket {
                        open.push((rid, kind));
                    }
                }
                // The replay forgets this refusal as satisfied
                // (`replay::refusal_is_satisfied`), so it noted no
                // divergence: the write's effect holds.
                (FwdKind::Replay { forgives }, CompletedOutcome::Refused { code })
                    if forgives == Some(code) =>
                {
                    if !in_bucket {
                        open.push((rid, kind));
                    }
                }
                (
                    FwdKind::Shadow | FwdKind::StreamedOwn | FwdKind::Replay { .. },
                    CompletedOutcome::Refused { .. },
                ) => {
                    if in_bucket {
                        return BarrierStep::Fail(barrier_fwd_lost(rid, "refused"));
                    }
                    open.push((rid, kind));
                }
                (FwdKind::Hint, CompletedOutcome::Executed { .. }) => {
                    if in_bucket {
                        return BarrierStep::Fail(barrier_fwd_lost(rid, "executed for a hint"));
                    }
                    open.push((rid, kind));
                }
            }
        }
        barrier.fwd = open;
        if !barrier.fwd.is_empty() {
            return BarrierStep::Wait;
        }
        // The divergences of writes to the inode the caller syncs, whose
        // replay settled before this barrier was admitted.
        let Some(ino) = barrier.ino else {
            return BarrierStep::Done;
        };
        match replica.take_fwd_diverged(Some(ino), &[]) {
            Ok(Some(rid)) => BarrierStep::Fail(barrier_fwd_lost(rid, FWD_DIVERGED)),
            Ok(None) => BarrierStep::Done,
            Err(error) => {
                tracing::warn!(op = ?barrier.op, %error, "a forwarded barrier could not read the divergences; not yet");
                BarrierStep::Wait
            }
        }
    }

    /// A round ended: answer each barrier it settles. A barrier still
    /// short of its position waits for the next round while this node can
    /// ship and it has not yet seen [`BARRIER_ROUNDS`] whole rounds (one
    /// admitted mid-round may have missed that round's complete upload
    /// pass, or a queued job cut the round short).
    fn finish_barriers(
        &mut self,
        now: Now,
        failed: Option<&str>,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if self.barriers.is_empty() {
            return;
        }
        let can_ship = self.lease.journal_ship_epoch(now, &self.cfg).is_some();
        let mut lacks_rows = false;
        let barriers = std::mem::take(&mut self.barriers);
        for mut barrier in barriers {
            let step = match barrier.phase {
                BarrierPhase::Forwarded => Some(self.judge_forwarded(&mut barrier, replica)),
                BarrierPhase::Journal if self.barrier_shipped(&barrier, replica) => {
                    Some(self.leave_journal_phase(&mut barrier, replica))
                }
                BarrierPhase::Journal => None,
            };
            let result = match step {
                Some(BarrierStep::Done) => Ok(ControlOk::Done),
                Some(BarrierStep::Fail(error)) => Err(error),
                Some(BarrierStep::Wait) => {
                    lacks_rows = true;
                    self.barriers.push(barrier);
                    continue;
                }
                None => {
                    lacks_rows = true;
                    match self.unshipped_barrier_result(&barrier, failed, can_ship, replica) {
                        Some(result) => Err(result),
                        None => {
                            self.barriers.push(barrier);
                            continue;
                        }
                    }
                }
            };
            out.push(Action::ControlDone {
                op: barrier.op,
                result,
            });
        }
        if lacks_rows {
            self.fsync_seeks_root(now, out);
        }
    }

    /// Main's failures of a barrier whose rows are not all shipped when a
    /// round ends; `None`: it waits for the next round.
    fn unshipped_barrier_result(
        &self,
        barrier: &BarrierWait,
        failed: Option<&str>,
        can_ship: bool,
        replica: &dyn Replica,
    ) -> Option<String> {
        if let Some(error) = failed {
            Some(error.to_string())
        } else if !can_ship {
            Some(format!(
                "journal not shipped through position {}: {}",
                barrier.upto,
                if self.lease.lost {
                    "this node was deposed and is recovering"
                } else if self.own_replays_unsettled(replica) {
                    "this node's stranded ops are still being replayed to the holder"
                } else if self.lease.held.is_some() {
                    "this node's write lease is not usable yet (a takeover gate or an expiry)"
                } else {
                    "this node does not hold the write lease"
                }
            ))
        } else if barrier.rounds < BARRIER_ROUNDS {
            None
        } else if self.own_replays_unsettled(replica) {
            Some(format!(
                "journal not shipped through position {} after {} sync rounds: \
                 this node's stranded ops are still being replayed",
                barrier.upto, barrier.rounds
            ))
        } else {
            Some(format!(
                "journal not shipped through position {} after {} sync rounds \
                 (held back behind a chunk that cannot be uploaded)",
                barrier.upto, barrier.rounds
            ))
        }
    }

    // ---- acquire ----

    /// Close new local mutations while the lease is handed off or
    /// released. The successor needs a few S3 round trips to claim it
    /// (catch up to the head, read, CAS, ship its marker); an old holder
    /// whose own writes retried acquisition before that took the lease
    /// straight back through S3 at slow S3 (a flip and a flop, several
    /// seconds of stalled writes on both nodes). So the pause is at least
    /// `handoff_pause_ms` and eight observed S3 round trips. It closes
    /// acquisitions as well (a `ship-pending-journal` one included, which
    /// waits the pause out); shipping under a lease still held goes on.
    pub(crate) fn begin_handoff_pause(&mut self, now: Now) {
        let ms = self
            .cfg
            .handoff_pause_ms
            .max(self.ack.s3_rtt_ms.saturating_mul(8));
        self.lease.pause_until = now.wait.plus(ms);
    }

    /// An acquisition is running or queued.
    pub(super) fn acquisition_pending(&self) -> bool {
        self.job
            .as_ref()
            .is_some_and(|job| job.kind() == JobKind::Acquire)
            || self
                .queued_jobs
                .iter()
                .any(|j| matches!(j, JobReq::Acquire { .. }))
    }

    fn begin_acquire(
        &mut self,
        now: Now,
        reason: &'static str,
        ask_handoff: bool,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        // Plan 31 C8 (`mode.rs`): a forward-only or suspended node closes
        // some of the ways into holding the lease.
        let admitted = self.mode.admit_acquire(reason, ask_handoff);
        let ask_handoff = admitted.unwrap_or(false);
        self.job = Some(Job {
            what: What::Acquire {
                reason,
                ask_handoff,
                attempts: 0,
                catch_up: None,
            },
            phase: Phase::Get,
            op: None,
            width: 0,
        });
        if self.retired() {
            // Plan 30 §M10: admin `leave --node-id` retired this node.
            self.finish_acquire(now, false, replica, out);
            return;
        }
        // S-1: a leave-acquire is queued outside an epoch, and the epoch may
        // open while it waits behind another job: the acquisition of an epoch
        // sends a `LeaseRequest` whatever `ask_handoff` says, and would pull
        // the hold onto a node about to retire. The leave then fails at its
        // deadline (latency, not integrity).
        if reason == LEAVE_ACQUIRE_REASON
            && (self.epoch.open || self.epoch.active || self.dl.epoch_active)
        {
            self.finish_acquire(now, false, replica, out);
            return;
        }
        if admitted.is_none() {
            tracing::debug!(
                node = self.cfg.node_id,
                reason,
                suspended = self.mode.suspended,
                "acquisition refused by the authority mode"
            );
            self.finish_acquire(now, false, replica, out);
            return;
        }
        if self.lease.lost || replica.lost_persisted() {
            // Recovered by the next round; the callers retry.
            self.nudged = true;
            self.finish_acquire(now, false, replica, out);
            return;
        }
        // This node holds its own lease, not released and not lost, but by
        // its own clock it has run out (honour left below zero after a
        // suspend or a clock step) while the lease object still names it:
        // what it needs is a renewal, not an acquisition. An acquisition
        // reads the lease (slowly, under load), gets a claim plan against
        // itself and ends `acquired=false` after seconds, holding the job
        // slot while the rows of its journal wait unshipped and the ops that
        // fired it wait for it (`drop-held-chain` seeds 208 and 1446 with
        // slow lease reads). The renewal goes at the next round, and the
        // callers retry. A renewal that finds the lease taken is the
        // deposition path, as ever.
        if !self.epoch.active
            && !self.lease.epoch_held()
            && !self.lease.releasing
            && !self.lease.usable(now, &self.cfg)
            && self
                .lease
                .held
                .as_ref()
                .is_some_and(|(lease, _)| !lease.released)
        {
            self.ship.renew_now = true;
            self.nudged = true;
            self.stats.acquire_renewed_instead += 1;
            self.finish_acquire(now, false, replica, out);
            return;
        }
        // (The pause holds off the `ship-pending-journal` acquisition too,
        // by design: a node that gave the lease up claiming it back inside
        // the pause is the flip-flop the pause prevents. The journal waits
        // at most `pause_until`; shipping under a lease still held is not
        // paused.)
        if self.lease.is_paused_for_handoff(now) {
            self.finish_acquire(now, false, replica, out);
            return;
        }
        if self.epoch.active && !self.epoch.frozen {
            // A continuation epoch: authority moves by P2P handoff only.
            if self.lease.epoch_held() {
                self.acquire_gate(now, replica, out);
                return;
            }
            // Not while a stream of this node's own has a hole (a rebuild took a row):
            // only a takeover's gate ends one there ([`Self::complete_gate`]), and
            // under this hold the rows above it would go to the log. The holder stays
            // who it is, takes this node's ops, and ends the stream at its release. If
            // it dies, nobody has its hold until the epoch closes, asked or not, and
            // the claim after that is a takeover.
            // A hold already given to this node is not left lying: it had no hole when
            // it asked, and what rebuilds a replica comes after a segment that another
            // node shipped, so not before the epoch closes.
            if !self
                .own_gens_with_a_hole(replica)
                .is_ok_and(|holed| holed.is_empty())
            {
                self.finish_acquire(now, false, replica, out);
                return;
            }
            // FX-5: the giver a nudge named is asked first, once; then the
            // rotation (`epoch_ask_target`).
            let target = self.epoch_ask_target();
            match target {
                Some(holder) if self.cfg.p2p => {
                    let req = self.op_id();
                    self.epoch_ask.asked = Some((req, holder));
                    self.set_phase(
                        Phase::LeaseRequest {
                            req,
                            epoch_mode: true,
                        },
                        None,
                    );
                    self.set_timer_wait(
                        now.wait.plus(self.cfg.handoff_request_timeout_ms),
                        super::Timer::JobRequestTimeout(req),
                        out,
                    );
                    out.push(Action::Send {
                        to: holder,
                        msg: PeerMsg::LeaseRequest {
                            req,
                            epoch_applied: Some(replica.applied_seq().unwrap_or(0)),
                        },
                    });
                }
                _ => self.finish_acquire(now, false, replica, out),
            }
            return;
        }
        if self.epoch.open && !self.epoch.active {
            tracing::debug!(
                node = self.cfg.node_id,
                "continuation epoch open: no S3 acquisition"
            );
            self.finish_acquire(now, false, replica, out);
            return;
        }
        // A claim of the holder's placement offer asks the holder first,
        // over P2P: it re-checks the move against who writes now and may
        // decline (`placement::Placement::declines_claim`), and a decline
        // then costs no S3 request at all. Only a handoff is followed by
        // the S3 claim (catch-up, lease read, CAS).
        let offered_by = self
            .lease
            .cached_holder
            .filter(|h| *h != self.cfg.node_id && self.lease.held.is_none());
        if let (Some(holder), true) = (offered_by, reason == "claim-offer" && ask_handoff) {
            let req = self.op_id();
            self.set_phase(
                Phase::LeaseRequest {
                    req,
                    epoch_mode: false,
                },
                None,
            );
            self.set_timer_wait(
                now.wait.plus(self.cfg.handoff_request_timeout_ms),
                super::Timer::JobRequestTimeout(req),
                out,
            );
            out.push(Action::Send {
                to: holder,
                msg: PeerMsg::LeaseRequest {
                    req,
                    epoch_applied: None,
                },
            });
            return;
        }
        // W2 C4: a node that holds its own lease, usable and in good standing,
        // does not read it to learn that it holds it. The read could only
        // say `Plan::Held` (or show a deposition the fast path finds at its
        // next swap or ship, as for any write), and it held the job slot for
        // a second under slow lease reads while the rows journaled meanwhile
        // did not ship (`sticky-s4-merge` seed 956: a delegate's cut row sat
        // unshipped, and the requester's settle, woken by that segment, came
        // back after the root had begun a handoff). A pending takeover gate
        // goes on as `Plan::Held` took it, to `acquire_gate`.
        if self.held_tenure_needs_no_read(now) {
            let gate = self.lease.gate.is_some();
            // As `acquire_classified` does for every plan but a tail fetch.
            self.bk.group_wait = None;
            self.bk.abandon = None;
            self.acquire_gate(now, replica, out);
            if gate {
                self.stats.acquire_held_without_read_gate += 1;
            } else {
                // The waiters execute through `new_mutation_epoch`, which is
                // what the fast path would have done at this instant.
                debug_assert!(
                    self.lease.new_mutation_epoch(now, &self.cfg).is_some(),
                    "an acquisition of a held, usable lease ended with no open view"
                );
                self.stats.acquire_held_without_read += 1;
            }
            return;
        }
        let op = self.issue_s3(S3Op::LeaseGet, S3For::Job, out);
        self.set_phase(Phase::Get, Some(op));
    }

    /// W2 C4: whether an acquisition of this node's own lease may skip the
    /// read of it: held, not released, not lost, not releasing, not an
    /// epoch's, usable on the honour clock, and nothing makes the read the
    /// way to learn more. Each of these fails closed (the read is taken):
    /// a fence-only gate is ended only by a re-claim, which needs the read;
    /// a seal this node cannot read (`sealed_unread`), or one at or above
    /// the tenure's epoch (a deposition's seal is written with it), is a
    /// tenure that is never revived; a release in doubt is resolved by a
    /// read. No stale-lease park is released here, and nothing of the
    /// classification's claim-path state is touched.
    fn held_tenure_needs_no_read(&self, now: Now) -> bool {
        let Some((lease, _)) = self.lease.held.as_ref() else {
            return false;
        };
        !lease.released
            && !self.lease.lost
            && !self.lease.releasing
            && !self.lease.epoch_held()
            && !self.epoch.active
            && !self.epoch.open
            && self.lease.usable(now, &self.cfg)
            && !self.lease.gate.as_ref().is_some_and(|g| g.fence_only)
            && !self.bk.sealed_unread
            && self.bk.sealed < lease.epoch
            && self.release_unresolved.is_none()
    }

    fn acquire_classified(
        &mut self,
        now: Now,
        object: Option<(Lease, LeaseTag)>,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if let Some((lease, _)) = &object {
            self.lease.note_object(lease);
            // b677: the lease moved past the epoch a deposition sealed (a
            // peer holds or claimed above it): the mark is moot.
            if lease.epoch > self.bk.deposed_mark {
                self.clear_deposed_mark(lease.epoch, replica);
            }
        }
        if self.acquire_overtaken_by_epoch(now, replica, out) {
            return;
        }
        // Plan 43 C1-3: what this node holds of the group's tail, and the
        // epoch it sealed, are what the classification decides a claim by.
        self.lease.sealed_own = self.bk.sealed;
        self.lease.sealer_keys = self.bk.sealer_keys.clone();
        self.lease.sealer_at = self.bk.sealer_at;
        self.lease.deposed_mark = self.bk.deposed_mark;
        self.lease.tail_held.clear();
        if let Some(r) = self.bk.role {
            self.lease.tail_held.push((r.holder, r.epoch));
        }
        self.lease
            .tail_held
            .extend(self.bk.member_epochs.iter().map(|e| (self.cfg.node_id, *e)));
        if let Some((prev, _)) = object.as_ref().filter(|(p, _)| self.sealed_own_lease(p)) {
            // (An own copy without rows says nothing of the older tail that the
            // lease names: its group is asked.)
            if self.older_tail_missing(prev, replica) {
                let own = (self.cfg.node_id, prev.epoch);
                self.lease.tail_held.retain(|t| *t != own);
            }
        }
        let plan = self.lease.classify(now, &self.cfg, object, self.bk.sealed);
        if let Some(What::Acquire {
            reason: READOPT_REASON,
            ..
        }) = self.job.as_ref().map(|j| &j.what)
        {
            // A-1: only this node's own lease, unreleased, is re-adopted
            // for a forward; a released one is a handoff in flight, and
            // anything else is somebody else's to decide.
            let own = match &plan {
                Plan::Held => true,
                Plan::Claim { prev, .. } => prev.holder == self.cfg.node_id && !prev.released,
                _ => false,
            };
            if !own {
                tracing::debug!(
                    node = self.cfg.node_id,
                    ?plan,
                    "re-adoption for a forward: the lease is not ours any more"
                );
                self.finish_acquire(now, false, replica, out);
                return;
            }
        }
        if matches!(
            self.job.as_ref().map(|j| &j.what),
            Some(What::Acquire {
                reason: LEAVE_ACQUIRE_REASON,
                ..
            })
        ) {
            // WP6.3: a leave takes a lease nobody holds, and only that: the
            // one it holds already, none, or one its holder released (with
            // its tail fetch). A live holder is the `Busy` arm's, which
            // neither registers nor asks for this reason; an expired lease
            // that was not released is not taken at its TTL by a node that
            // is about to retire.
            let takes = match &plan {
                Plan::Held | Plan::Create | Plan::Busy { .. } => true,
                Plan::Claim { prev, .. } | Plan::FetchTail { prev, .. } => prev.released,
                Plan::Refused(_) => false,
            };
            if !takes {
                tracing::debug!(
                    node = self.cfg.node_id,
                    ?plan,
                    "leave acquisition: the lease is not a released one"
                );
                self.finish_acquire(now, false, replica, out);
                return;
            }
        }
        let waits = match &plan {
            Plan::FetchTail { .. } => true,
            // (A claim that asks for the kept rows waits too, across its
            // attempts, with the operator's abandon: of this very lease, no
            // later one's rows are given up by it.)
            Plan::Claim { prev, .. } => {
                let wait = self.bk.group_wait.as_ref();
                self.kept_needed(prev, replica) && wait.is_some_and(|w| w.key == prev.renewal_key())
            }
            _ => false,
        };
        if !waits {
            // Plan 43 C1-3: nothing waits for a group any more.
            self.bk.group_wait = None;
            self.bk.abandon = None;
        }
        match plan {
            Plan::Held => {
                self.acquire_gate(now, replica, out);
            }
            Plan::Refused(why) => {
                tracing::warn!(node = self.cfg.node_id, why, "lease acquisition refused");
                self.finish_acquire(now, false, replica, out);
            }
            Plan::Create => {
                let lease =
                    self.lease
                        .granted_lease(now, &self.cfg, None, false, self.singleton_now());
                let op = self.issue_moving_cas(&lease, None, out);
                self.set_phase(
                    Phase::Cas {
                        plan: Plan::Create,
                        sent: Box::new(lease),
                    },
                    Some(op),
                );
            }
            Plan::Busy {
                holder,
                epoch,
                prev,
                tag,
                retry_at,
            } => {
                // Plan 43 C7b: the next read is worth making when this
                // node's observation lets it claim, not on the backoff
                // alone (a cold claimant must not poll S3 every 100 ms for
                // a lease TTL).
                self.acquire_retry_hint = retry_at;
                self.claims_lost_streak = 0;
                tracing::debug!(
                    node = self.cfg.node_id,
                    holder,
                    epoch,
                    "lease held by another node"
                );
                // Register in `wanted_by` (best effort, result ignored) and,
                // once, ask the holder over P2P for a fast handoff. Not for
                // a claim of the holder's own placement offer: the holder
                // offers again while the move still pays, whereas a
                // registration outlives the reason for it — the holder
                // released to a node whose burst had ended, while it was
                // writing itself, and had to take the lease back through
                // S3 (seconds of stalled writes and reads at 300 ms per
                // request; EC2 campaign 6, visibility-s3-latency). Nor for
                // a dead-root takeover: it only claims a lease that ran
                // out, so a holder it finds live (renewed since the
                // check's read, or a dead `Backup` holder whose listed
                // backups are still in their claim grace) is asked for
                // nothing.
                let offered = matches!(
                    &self.job.as_ref().expect("job").what,
                    What::Acquire {
                        reason: "claim-offer" | "dead-root" | LEAVE_ACQUIRE_REASON,
                        ..
                    }
                );
                let escalating = matches!(
                    &self.job.as_ref().expect("job").what,
                    What::Acquire {
                        reason: "inbox-escalation",
                        ..
                    }
                );
                // Plan 31 C8: a forward-only node never asks a live
                // holder for the lease — a registration would make it
                // hand over (`wants_handoff`).
                // Nor in single-writer mode: a claim of another node's lease
                // is refused there, so a handover would strand it.
                if !offered
                    && !self.mode.forwards()
                    && !self.cfg.single_writer
                    && !prev.wanted_by.contains(&self.cfg.node_id)
                {
                    self.issue_s3(
                        S3Op::LeaseSwap {
                            lease: prev.wanting(self.cfg.node_id),
                            tag: tag.clone(),
                        },
                        S3For::RegisterWanted {
                            escalation: escalating,
                        },
                        out,
                    );
                    self.inbox.note_registering(escalating, tag);
                } else if escalating {
                    // The escalation finds its name listed (a registration
                    // whose answer was lost, or which landed late): it is
                    // the escalation's to withdraw, unless another
                    // acquisition of this node owns it. (A name that an
                    // earlier withdrawal gave up on is still `posted`, so
                    // there is nothing to claim; the next escalation's
                    // start clears `gave_up`.)
                    if prev.wanted_by.contains(&self.cfg.node_id) {
                        self.inbox.claim_listed_wanted();
                    }
                } else if !offered {
                    // Another acquisition of this node wants the lease (or
                    // found its name listed): the name is no longer only
                    // an escalation's to withdraw.
                    self.inbox.disown_wanted();
                }
                let (ask, attempts) = match &self.job.as_ref().expect("job").what {
                    What::Acquire {
                        ask_handoff,
                        attempts,
                        ..
                    } => (*ask_handoff, *attempts),
                    _ => (false, 0),
                };
                // (Not while a takeover permit names this holder: it is
                // known silent, and the permit's own rule decides when
                // the lease is claimable.)
                let permitted = self.lease.takeover_permit == Some((epoch, holder));
                if ask
                    && self.cfg.p2p
                    && !self.cfg.single_writer
                    && attempts == 0
                    && holder != self.cfg.node_id
                    && !permitted
                {
                    let req = self.op_id();
                    self.set_phase(
                        Phase::LeaseRequest {
                            req,
                            epoch_mode: false,
                        },
                        None,
                    );
                    // The ask is for a sooner lease than this node's own
                    // claim: it waits for the holder's answer no longer
                    // than the instant that claim falls due (`retry_at`).
                    // A holder dead since the read never answers, and a
                    // 6 s lease's claim fell due 2.4 s into the 5 s
                    // request timeout: the op behind it went in doubt
                    // before the claim was made (the late answer of a live
                    // holder finds no request and is dropped; its release
                    // is in the lease object the retry reads).
                    let until = now.wait.plus(self.cfg.handoff_request_timeout_ms);
                    let until = retry_at.map_or(until, |at| until.min(at.max(now.wait)));
                    self.set_timer_wait(until, super::Timer::JobRequestTimeout(req), out);
                    out.push(Action::Send {
                        to: holder,
                        msg: PeerMsg::LeaseRequest {
                            req,
                            epoch_applied: None,
                        },
                    });
                    return;
                }
                self.finish_acquire(now, false, replica, out);
            }
            Plan::Claim { .. } => self.claim_plan(now, plan, replica, out),
            // Plan 43 C1-3: the claim carries the group's sealed tail, or
            // waits for it.
            Plan::FetchTail { prev, tag, sources } => {
                self.begin_tail_fetch(now, prev, tag, sources, replica, out)
            }
        }
    }

    /// The claim of a `Plan::Claim`: a takeover first tails the log to its
    /// head (and passes the promise check), then CASes.
    fn claim_plan(&mut self, now: Now, plan: Plan, replica: &dyn Replica, out: &mut Vec<Action>) {
        let Plan::Claim { takeover, .. } = &plan else {
            return;
        };
        if *takeover {
            if let Plan::Claim { prev, .. } = &plan {
                if self.promise_check_needed(now, prev) {
                    let prev = prev.clone();
                    self.set_phase(Phase::PromiseCheck, None);
                    self.pending_plan = Some(plan);
                    self.promise_check_begin(now, &prev, out);
                    return;
                }
            }
            // Stash the plan for after the tail.
            self.pending_plan = Some(plan);
            self.pr.check_slack = None;
            self.pr.check_passed_at = None;
            self.claim_after_check(now, replica, out);
            return;
        }
        self.acquire_cas(now, plan, replica, out);
    }

    /// The promise check passed (or none was needed): a marker takeover
    /// collects the kept rows of the tenure it ends, then reads the log to
    /// head (ADR-51: the seal comes after the check, never before).
    fn claim_after_check(&mut self, now: Now, replica: &dyn Replica, out: &mut Vec<Action>) {
        if let Some(Plan::Claim {
            prev, marker: true, ..
        }) = &self.pending_plan
        {
            if self.kept_needed(prev, replica) {
                let prev = prev.clone();
                self.begin_kept_fetch(now, prev, replica, out);
                return;
            }
        }
        self.set_phase(
            Phase::Tail {
                then: TailThen::Takeover,
            },
            None,
        );
        self.issue_tail(out);
    }

    /// ADR-51: the kept fetch completed: the claim reads the log to head,
    /// and merges after it.
    pub(super) fn kept_to_tail(&mut self, out: &mut Vec<Action>) {
        self.set_phase(
            Phase::Tail {
                then: TailThen::Takeover,
            },
            None,
        );
        self.issue_tail(out);
    }

    /// Plan 43 C1-3: the sealed tail is in hand (or the group abandoned):
    /// the claim goes on as the takeover of `prev` it is.
    pub(super) fn claim_with_tail(
        &mut self,
        now: Now,
        prev: Lease,
        tag: LeaseTag,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let plan = Plan::Claim {
            prev,
            tag,
            takeover: true,
            marker: true,
        };
        self.claim_plan(now, plan, replica, out);
    }

    /// Plan 43 C1-3: the job is a claim waiting for a group's tail.
    pub(super) fn tail_fetch_phase(&mut self) {
        self.set_phase(Phase::TailFetch, None);
    }

    /// Plan 43 C1-3: this attempt of the acquisition ends without the lease
    /// (the group did not answer): the ops behind it retry.
    pub(super) fn end_acquire_attempt(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        self.finish_acquire(now, false, replica, out);
    }

    /// Plan 30 §M10: the promise check decided. Allowed: the takeover
    /// proceeds exactly as without it (tail to head, then the CAS naming
    /// the lease object read). Refused: the acquisition fails; the client
    /// op retries on its backoff and asks again.
    pub(crate) fn promise_check_resolved(
        &mut self,
        now: Now,
        allowed: bool,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if !self
            .job
            .as_ref()
            .is_some_and(|j| matches!(j.phase, Phase::PromiseCheck))
        {
            return;
        }
        if !allowed {
            self.finish_acquire(now, false, replica, out);
            return;
        }
        self.claim_after_check(now, replica, out);
    }

    /// A continuation epoch opened while this acquisition's lease read
    /// (or its takeover's tail, or promise check) was out: it ends here,
    /// before its CAS. A member of an open epoch runs no S3 acquisition
    /// (plan 30 §M10's rule (b)); the check at the job's start does not
    /// cover one already running. Chunk epoch-liveness-gap,
    /// `locks-blips-tight-faults` seed 409: the hold owner's re-claim,
    /// queued at its close, had its lease read out (slow replies) when its
    /// fresh epoch activated and it held the closed lease again; the CAS
    /// that followed landed, the other members saw the carried object
    /// replaced and closed while it held, and took the lease over at its
    /// expiry beside the hold it re-adopted after a crash.
    fn acquire_overtaken_by_epoch(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> bool {
        if !self.epoch.open {
            return false;
        }
        tracing::debug!(
            node = self.cfg.node_id,
            "a continuation epoch opened during the acquisition: no S3 CAS"
        );
        self.finish_acquire(now, false, replica, out);
        true
    }

    fn acquire_cas(&mut self, now: Now, plan: Plan, replica: &dyn Replica, out: &mut Vec<Action>) {
        let Plan::Claim {
            prev,
            tag,
            takeover,
            ..
        } = &plan
        else {
            return;
        };
        // A takeover's classification snapshot of the epoch this node sealed
        // is older than the claim's asynchronous gap (a promise check, the
        // tail to head) in which a peer claimant's seal can land on this
        // node's own epoch (a restart's re-adoption): the claim is then the
        // takeover at the next epoch (D7), never a revival of the sealed
        // one. (A plain claim has no gap between its classification and
        // this CAS.)
        if *takeover {
            self.lease.sealed_own = self.bk.sealed;
            self.lease.deposed_mark = self.bk.deposed_mark;
        }
        // Plan 43 C7-F F-a0: a takeover that will wait out what its
        // predecessor granted (a seal of a tenure that granted: the floor
        // `acquire_won` arms; a released lease whose tenure left lock
        // grants behind, marked at its release: the grace
        // `lock_on_released_takeover` sets) writes a lease that says so,
        // so its own successor waits too even if this tenure serves
        // nothing first. (Not read: `prev.is_expired(now)`, a stamp of
        // the predecessor's clock.)
        let takeover_of = prev.holder != 0 && prev.holder != self.cfg.node_id;
        let permitted = self.lease.takeover_permit == Some((prev.epoch, prev.holder));
        // Plan 43 C7-F F-a0 L3: a claim that is sealable from its first
        // CAS (`ack=s3`: `granted_lease`) says so for every duty the tenure
        // stands on at that moment, whatever its source: its own released
        // lease re-claimed over the grants it let go (the quarantine
        // `lock_on_lease_gone` set), a restart's quarantine, grants an
        // epoch's close kept. A tenure that becomes sealable later marks
        // at the reconfiguration that lists its first backup
        // (`issue_reconfig`).
        let inherits_duty = (takeover_of
            && prev.granted_delegations
            && if prev.released {
                self.cfg.locks
            } else {
                permitted
            })
            || (self.cfg.ack_s3 && self.tenure_duty_live(now, replica));
        // Plan 43 §11.2: the grace `acquire_won` arms for a released lease
        // that left lock grants is in memory: persisted before the CAS, as
        // the restart horizon, so a restart anywhere after it keeps it.
        if self.cfg.locks
            && takeover_of
            && prev.released
            && prev.granted_delegations
            && !self.lock_persist_released_grace(now, replica)
        {
            self.finish_acquire(now, false, replica, out);
            return;
        }
        self.lease.claim_floor = if *takeover { self.bk.kept_floor } else { 0 };
        let mut lease = self.lease.granted_lease(
            now,
            &self.cfg,
            Some(prev),
            inherits_duty,
            self.singleton_now(),
        );
        let rewrites_sealed = prev.holder == self.cfg.node_id
            && lease.epoch == prev.epoch
            && self.bk.sealed >= lease.epoch;
        if rewrites_sealed {
            self.stats.sealed_own_epoch_rewrites += 1;
        }
        debug_assert!(
            !rewrites_sealed,
            "a node never writes its own sealed epoch again"
        );
        // (This node's own tail is not whole: the others of the group first.)
        if self.own_tail_short(prev, replica) {
            let (prev, tag) = (prev.clone(), tag.clone());
            let sources = super::lease::LeaseState::tail_sources(&prev, false);
            self.begin_tail_fetch(now, prev, tag, sources, replica, out);
            return;
        }
        // Plan 43 C1-3: the claim's tail. A listed backup that claims at
        // expiry seals its role first, a self-sealed holder takes its own
        // member copy as the tail; whatever tail the claim re-ships is
        // named by the lease it writes (D2), until the log carries it. A
        // re-adoption of this node's own lease (a restart) names the group
        // its rows are held by (`own_group_tail`): this disk, and the
        // backups the lease listed, which the new configuration does not.
        if !self.prepare_tail_for_claim(prev, replica) {
            self.finish_acquire(now, false, replica, out);
            return;
        }
        // The kept union a re-adoption re-ships is read from the store at the
        // win; an unreadable store ends the attempt here, before the CAS
        // (`acquire_won` checks again for one that fails in between).
        if self.kept_gate_tails(Some(prev), replica).is_none() {
            self.finish_acquire(now, false, replica, out);
            return;
        }
        let Some(stored) = self.stored_tail(lease.epoch, replica) else {
            self.finish_acquire(now, false, replica, out);
            return;
        };
        lease.inherited_tail =
            if prev.holder == self.cfg.node_id && !prev.released && self.bk.sealed < prev.epoch {
                self.own_group_tail(prev, replica)
                    .map(Box::new)
                    .or_else(|| prev.inherited_tail.clone())
            } else {
                self.tail_to_inherit(prev, replica)
                    .map(Box::new)
                    .map(|own| self.keep_older_group(prev, own))
                    .or_else(|| {
                        // (Not one that the operator gave up.)
                        if self.bk.abandoned_claim.is_some() {
                            return None;
                        }
                        self.unshipped_tail(prev, stored.first().copied(), replica)
                            .map(Box::new)
                    })
            };
        // Plan 43 C7a (commit 4): a takeover of a tenure that granted may arm
        // a floor when its marker lands (`acquire_won` decides; the permit
        // can arrive while the CAS is out, so every such claim records it).
        // The floor counts from the marker, and it lives in memory: a
        // successor that stops between the CAS and the marker (or before the
        // floor's horizons are durable) re-adopts its own lease with no
        // floor, and grants and acknowledges inside the predecessor's
        // window. The epoch the CAS writes is recorded durably first; a
        // re-adoption at that epoch owes the floor (`acquire_won`).
        if takeover_of
            && !prev.released
            && prev.granted_delegations
            && self.ack.floor_mark != Some(lease.epoch)
        {
            if !replica.set_takeover_floor_pending(lease.epoch) {
                self.finish_acquire(now, false, replica, out);
                return;
            }
            self.ack.floor_mark = Some(lease.epoch);
            self.ack.floor_mark_unreadable = false;
            // Nothing durable covers this claim's floor yet.
            self.ack.floor_mark_locks = None;
        }
        if !self.note_claim_tail(&lease, replica) {
            self.finish_acquire(now, false, replica, out);
            return;
        }
        let op = self.issue_moving_cas(&lease, Some((prev, tag.clone())), out);
        self.set_phase(
            Phase::Cas {
                plan,
                sent: Box::new(lease),
            },
            Some(op),
        );
    }

    /// ADR-43 (orphan grants): the proof the claimant's own strand runs
    /// when it is fixed at the claim, `None` for a fresh claim (its marker
    /// is built at `issue_marker`, which persists it).
    /// - A takeover that ships no marker (a released lease) has no proof:
    ///   no replica sees a rule that was never announced.
    /// - A re-adoption of this node's own lease keeps its epoch, and its
    ///   marker proves nothing of the tail the tenure re-ships (replicas
    ///   honour a no-tail record on the first marker of an epoch only). It
    ///   runs the proof its crashed incarnation persisted for this epoch,
    ///   if any, else the abandon alone.
    pub(super) fn claim_orphan_proof(
        &self,
        replica: &dyn Replica,
        prev: Option<&Lease>,
        epoch: Epoch,
        marker: bool,
    ) -> Option<(Epoch, constellation_meta::OrphanProof)> {
        if !marker {
            return Some((epoch, constellation_meta::OrphanProof::default()));
        }
        prev.filter(|p| p.holder == self.cfg.node_id && p.epoch == epoch)
            .map(|_| {
                let proof = replica
                    .gate_orphan_proof_persisted()
                    .filter(|(e, _)| *e == epoch)
                    .map(|(_, proof)| proof)
                    .unwrap_or(constellation_meta::OrphanProof {
                        upto: self.bk.gate_abandoned,
                        upto_through: self.bk.gate_abandoned_through,
                        no_tail: None,
                    });
                (epoch, proof)
            })
    }

    fn acquire_won(
        &mut self,
        now: Now,
        plan: Plan,
        sent: Lease,
        tag: LeaseTag,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        self.claims_lost_streak = 0;
        self.deleg_judge_locks_at_acquisition(now, replica);
        // D7: a node never holds an epoch it sealed. A restart's re-adoption
        // CAS (the same epoch over this node's own lease) can be in flight
        // when a peer claimant's seal lands on that epoch (`acquire_cas`
        // refreshed the sealed epoch before it went out); the CAS then lands
        // over an epoch whose tail was handed to the claimant and kept as the
        // member copy at the seal. Adopting it would serve the sealed epoch:
        // the rows it acknowledges next are in no tail, and the self-sealed
        // re-claim that follows (`sealer_doomed`: the lease moved off the
        // sealer's key) would strand them in a member copy nobody ships or
        // drops (`backup-crash-slow+commit` seeds 204, 1115). Not adopted:
        // the lease it wrote is read as the self-sealed holder's own, which
        // claims the next epoch at once from its member copy.
        if let Plan::Claim { prev, .. } = &plan {
            // b677: this node's claim above the epoch its deposition sealed
            // landed: the mark has done its work.
            if prev.holder == self.cfg.node_id
                && prev.epoch == self.bk.deposed_mark
                && sent.epoch > prev.epoch
                && self.clear_deposed_mark(sent.epoch, replica)
            {
                self.stats.deposed_mark_claims += 1;
            }
            if prev.holder == self.cfg.node_id
                && sent.holder == self.cfg.node_id
                && sent.epoch == prev.epoch
                && self.bk.sealed >= sent.epoch
            {
                self.stats.sealed_own_readoptions_dropped += 1;
                self.bk.readoption_dropped = Some(sent.epoch);
                tracing::warn!(
                    node = self.cfg.node_id,
                    epoch = sent.epoch,
                    sealed = self.bk.sealed,
                    "a re-adoption CAS landed over an epoch sealed since it went out: not adopted"
                );
                self.note_acquire_cas_in_doubt(&plan, &sent);
                self.finish_acquire(now, false, replica, out);
                return;
            }
        }
        // Brehold: the "takeover gate pending" fact is durable before anything
        // of this tenure is adopted, held or acknowledged (the Held write, the
        // activation's claim ack, a restart's restore all read it). A write
        // that fails ends the attempt as the sealed case above does: the lease
        // it landed is read as this node's own untracked lease, and the M4
        // claim that follows re-gates it and writes the fact again. Unfenced
        // is never the way out: a hold of this lease after a restart would
        // settle and execute ahead of the tail its gate has yet to re-ship.
        // (The tail epoch the gate names is added where the gate is built.)
        // A prior fact that cannot be read ends it too: written without the
        // tail it names, that tail would never be re-shipped.
        let prior_fact = replica.takeover_gate_pending();
        let kept_tail = match &prior_fact {
            Ok(Some(f)) if f.epoch == sent.epoch => f.tail,
            _ => None,
        };
        let written = prior_fact.and_then(|prior| {
            self.gate_fact_claimed(
                GateFact {
                    epoch: sent.epoch,
                    tail: kept_tail,
                },
                replica,
            )
            .map(|()| prior)
        });
        let prior_fact = match written {
            Ok(prior) => prior,
            Err(error) => {
                self.stats.gate_fact_write_failed += 1;
                tracing::error!(
                    node = self.cfg.node_id,
                    epoch = sent.epoch,
                    %error,
                    "the takeover gate fact could not be read or written: the claim that landed is not adopted"
                );
                self.note_acquire_cas_in_doubt(&plan, &sent);
                self.finish_acquire(now, false, replica, out);
                return;
            }
        };
        self.bk.gate_fact_clear_failed = None;
        // A re-adoption of this node's own kept union that cannot read the
        // union's tails from the store ends here, as a re-adoption that is
        // not adopted (the lease it wrote is read again at the next attempt):
        // re-shipping from the lease's own hold instead could cut the union
        // silently (`kept_tails_readopted`).
        // (The plan's own predecessor: when it is this node's lease, it names
        // the union, whether or not an earlier ambiguous takeover CAS landed
        // behind it. The predecessor that CAS replaced serves the strict-read
        // floor below, never the union: it is another node's lease.)
        let gate_prev: Option<Lease> = match &plan {
            Plan::Claim { prev, .. } => Some(prev.clone()),
            _ => None,
        };
        let tails = self
            .kept_gate_tails(gate_prev.as_ref(), replica)
            .and_then(|kept| Some((kept, self.stored_tail(sent.epoch, replica)?)));
        let Some((readopted, stored)) = tails else {
            // (The record went with the gate fact: behind a write of it that
            // is under way, too.)
            self.release_superseded(true, out);
            self.note_acquire_cas_in_doubt(&plan, &sent);
            self.finish_acquire(now, false, replica, out);
            return;
        };
        let (prev, takeover, marker) = match plan {
            Plan::Claim {
                prev,
                takeover,
                marker,
                ..
            } => (Some(prev), takeover, marker),
            _ => (None, false, false),
        };
        // Plan 43 C7-F F-a0 (b): whose mark the claim carries. The lease
        // this node had held is carried (`granted_lease`'s `own`) or
        // `strict_mounts` marks for good: the tenure's own. A mark written
        // for a duty (`acquire_cas`) is inherited, and may be cleared once
        // nothing is live.
        let own_carry = prev
            .as_ref()
            .is_some_and(|p| p.holder == self.cfg.node_id && !p.released && p.granted_delegations);
        let lease = sent;
        // (The rows journaled before the lease is adopted below — the
        // tenure's first replays and records — are stamped with it.)
        self.lease.last_config_version = lease.config_version;
        self.ack.inherited_last = None;
        self.ack.mark_own = lease.granted_delegations && (self.cfg.strict_mounts || own_carry);
        self.ack.mark_inherited = lease.granted_delegations && !self.ack.mark_own;
        self.ack.marking = None;
        self.ack.unmarking = None;
        self.ack.unmark_unsettled = false;
        let epoch = lease.epoch;
        // Plan 30 §M9: this node's own lease at the epoch of a takeover
        // CAS whose outcome was unknown is that takeover having landed:
        // its predecessor is the lease that CAS replaced (the sealed
        // holder's), for the strict-read floor and the backup tail alike.
        // (The own lease's naming of a tail is read before the predecessor an
        // ambiguous takeover replaced stands in for it.)
        // (Or the lease this claim wrote: it names a tail that is neither
        // stored here nor proved to be in the log.)
        let own_names_tail = lease.inherited_tail.is_some()
            || prev.as_ref().is_some_and(|p| {
                p.holder == self.cfg.node_id && p.epoch == epoch && p.inherited_tail.is_some()
            });
        let ambiguous = self.lease.ambiguous_claim.take();
        let prev = match (prev, ambiguous) {
            (Some(p), Some((claimed, replaced)))
                if p.holder == self.cfg.node_id && p.epoch == claimed && epoch == claimed =>
            {
                tracing::info!(
                    node = self.cfg.node_id,
                    epoch,
                    prev_holder = replaced.holder,
                    prev_epoch = replaced.epoch,
                    "an earlier takeover CAS had landed; its predecessor stays the one it replaced"
                );
                Some(replaced)
            }
            (p, _) => p,
        };
        // Before the gate runs an entry of the queue. (Not noted, no older change runs
        // that could hit something newer: it is kept aside.)
        let replaced = (prev.as_ref()).map(|p| (p.epoch, p.holder == self.cfg.node_id));
        if let Err(error) = replica.note_own_claim(epoch, replaced) {
            tracing::warn!(node = self.cfg.node_id, epoch, %error, "the claim could not be noted");
        }
        tracing::info!(
            node = self.cfg.node_id,
            epoch,
            takeover,
            marker,
            policy = ?lease.ack_policy,
            "acquired the lease"
        );
        replica.set_holder_epoch(epoch);
        // Plan 30 §M9: a takeover of an unexpired lease (a seal, or
        // `ack=s3`) is what the permit allowed; the predecessor's
        // strict-read horizon becomes this tenure's acknowledgement floor
        // once the marker lands, and a backup's tail is re-applied inside
        // the gate.
        let permitted = prev
            .as_ref()
            .is_some_and(|p| self.lease.takeover_permit == Some((p.epoch, p.holder)));
        self.lease.takeover_permit = None;
        // A permitted takeover is a fast one whatever this node's clock
        // says of the lease's expiry (a stamp of the predecessor's clock:
        // a successor ahead of it by more than the lease has left would
        // read the lease as expired, take it for a TTL takeover and wait
        // for nothing while the predecessor's grants are still honoured).
        // Plan 43 C7b: by the permit alone. A TTL takeover that is not
        // permitted was proved expired by this node's own observation of the
        // lease (`LeaseState::classify`): the old holder's window is over in
        // true time, and no floor is needed.
        // Amends D7 (ADR-33): a self-sealed holder that claims its own lease
        // while that lease's window is still open (it moved off every key a
        // sealer read, `LeaseState::sealer_doomed`) replaces a body whose
        // grants it may have made itself (its delegations and lock grants
        // under the sealed epoch, capped by that window): a floor, to the
        // body's end on this node's wait clock. Under the TTL path that end
        // has passed and this is a no-op.
        let early_own = prev.as_ref().is_some_and(|p| {
            takeover
                && !p.released
                && p.holder == self.cfg.node_id
                && self.bk.sealed >= p.epoch
                && honour_end_of(p, &self.cfg).is_some_and(|h| now.honour < h)
        });
        if early_own {
            if let Some(p) = prev.as_ref() {
                if self.bk.readoption_dropped == Some(p.epoch) {
                    self.bk.readoption_dropped = None;
                    self.stats.sealed_own_early_claims_after_drop += 1;
                } else {
                    self.stats.sealed_own_early_claims += 1;
                }
                tracing::warn!(
                    node = self.cfg.node_id,
                    epoch,
                    sealed_epoch = p.epoch,
                    object_key = ?p.renewal_key(),
                    sealer_keys = ?self.bk.sealer_keys,
                    "a self-sealed holder claims its own lease with its window still open: no \
                     sealer's claim can land on this key, or none came in time"
                );
            }
        }
        let fast_prev = early_own
            || prev.as_ref().is_some_and(|p| {
                takeover && !p.released && permitted && p.holder != self.cfg.node_id
            });
        self.dl.inherit_slack_ms = 0;
        // Plan 43 C7-F F-c: the lease body a fast takeover replaced is this
        // takeover's alone; a value left by an earlier takeover whose gate
        // never installed the mirror must not let a later, non-fast one
        // trust a final mirror (`lock_install_mirror`).
        self.lk.takeover_prev = None;
        // Plan 43 C7a (commit 4): this node's own lease, at the epoch of a fast
        // claim of its own that stopped before its floor was durable
        // (`acquire_cas`'s mark): the predecessor's window is not over. The
        // marker of this re-adoption starts the floor.
        let floor_restart = !fast_prev
            && prev.as_ref().is_some_and(|p| {
                p.holder == self.cfg.node_id
                    && !p.released
                    && p.epoch == epoch
                    && (self.ack.floor_mark == Some(epoch) || self.ack.floor_mark_unreadable)
            });
        if let Some(p) = prev.as_ref().filter(|_| fast_prev) {
            let cap = if early_own {
                wait_end_of(p, &self.cfg)
            } else {
                self.beat_cap(p)
            };
            self.note_fast_takeover(p, cap);
        } else if floor_restart {
            tracing::info!(
                node = self.cfg.node_id,
                epoch,
                "re-adopted the lease of a fast takeover whose floor was not durable: \
                 the floor is armed again"
            );
            self.note_floor_restart();
            // The floor is owed for this epoch: the mark names it now, so
            // that the floor's coverage clears the key on disk (an
            // unreadable value would otherwise arm the floor at every
            // restart that re-adopts the lease).
            self.ack.floor_mark = Some(epoch);
        }
        // The start-time adoption is decided: an unreadable mark was
        // either taken for this epoch's above, or is not this lease's
        // (another holder, a TTL takeover, a claim of its own that wrote
        // a mark anew). It goes, and no later adoption of this process
        // arms a floor for it.
        if std::mem::take(&mut self.ack.floor_mark_unreadable) && self.ack.floor_mark.is_none() {
            replica.clear_takeover_floor_pending();
        }
        if !self.ack.pending_floor && self.ack.floor_mark.take().is_some() {
            // The claim armed no floor (a TTL takeover, or an unmarked
            // predecessor): its mark goes.
            replica.clear_takeover_floor_pending();
        }
        // The sealed backup's tail is re-applied by the tenure that
        // succeeds the epoch it backed: a takeover from that holder, or
        // this node's own lease at the very next epoch — its takeover
        // landed but its gate never ran (it crashed or restarted inside
        // it, backup-crash-slow seed 601692; its CAS reported failure
        // although it applied, 603631). The tail and the role are on
        // disk; nobody else can have held in between, since an epoch's
        // flush release waits for a gate that still has a tail to re-apply.
        let sealed = self.bk.sealed;
        // An epoch's close kept its tenure's lock grants: they stand if
        // this CAS replaced exactly the lease the close let go.
        let replaced = prev
            .as_ref()
            .filter(|p| !p.released)
            .map(|p| (p.holder, p.epoch, p.expires_unix_ms));
        let resumed = self.epoch_tenure_resumed(replaced, false, replica);
        // (The body this CAS replaced, never the predecessor of an earlier claim
        // that stands in for it above: others may have held the lease since.)
        self.lock_restore_released_table(now, gate_prev.as_ref(), replica);
        // Plan 30 §M14: a released (unexpired) lease's lock grants may
        // still be honoured: a grace before any new grant — when the
        // release says its tenure left any behind. Since plan 43 C7-F
        // F-a0 a release marks its lease (`granted_delegations`) when its
        // lock table held a live grant, a grant moved toward a delegate, a
        // subtree grace or a quarantine (`lock_duty_live`), or any grant
        // record at all (`issue_release`); no new grant is made while the
        // release is under way (`releasing`), a renewal finds no record to
        // extend, and a reclaim needs a grace, which would have marked it.
        // An unmarked release left nothing to wait out. An idle
        // release or a handoff never leaves a grant (both wait for an
        // empty table), yet the grace was waited after every one: in the
        // harness's `lock-failover` the successor's idle release raced
        // the locker's unlock and the contender's request behind it, and
        // the node that took the lease over granted the contender only
        // after `ttl + margin` (16 s) instead of at once.
        // Plan 43 C7b: from this node's first sight of the *release* (the
        // release flips the renewal key): the releaser's grants were issued
        // before its release CAS, each ends by true `T(release send) +
        // lock_ttl`, and the first sight is after the release landed. A taker
        // that saw the release long ago waits nothing; a cold one the whole
        // grace (never longer than `lock_ttl + 2M`, today's).
        if prev.as_ref().is_some_and(|p| {
            takeover && p.released && p.granted_delegations && p.holder != self.cfg.node_id
        }) {
            let since = prev
                .as_ref()
                .and_then(|p| self.lease.released_since(p))
                .unwrap_or(now.wait);
            self.lock_on_released_takeover(now, since, replica);
        }
        let backup_tail_epoch = prev
            .as_ref()
            .and_then(|p| {
                self.bk.role.filter(|r| {
                    if p.holder != self.cfg.node_id {
                        // Plan 43 C1-3: the tail this claim fetched may be
                        // an older epoch's than the lease's own (an
                        // inherited tail's).
                        takeover
                            && ((r.epoch == p.epoch && r.holder == p.holder)
                                || self.bk.fetched.iter().any(|f| f.epoch == r.epoch))
                    } else {
                        // (A self-sealed holder's own claim: its member
                        // copy is the tail, at the epoch it sealed.)
                        (p.epoch > r.epoch && epoch == p.epoch && sealed >= r.epoch)
                            || (takeover && sealed >= p.epoch && r.epoch == p.epoch)
                    }
                })
            })
            .map(|r| r.epoch);
        // ADR-51: the union a kept fetch brought, one tail per epoch with rows.
        // (An inherited tail of an older epoch the union does not cover rides
        // along, in epoch order.)
        let kept_fetched = self.bk.fetched.iter().any(|f| f.kept_owner.is_some());
        // (Read, and judged readable, before anything here changes state: the
        // check at the top of this function.)
        // (With no tail at all, whatever is still stored here is re-shipped:
        // the marker of this gate must not say that there is none.)
        let kept_tails: Vec<(Epoch, u64)> = if readopted.is_empty()
            && backup_tail_epoch.is_none()
            && takeover
            && marker
            && self.bk.abandoned_claim.is_none()
        {
            stored
        } else {
            readopted
        };
        if !kept_fetched && !kept_tails.is_empty() {
            self.bk.gate_tails_from = kept_tails[0].0;
            self.stats.kept_readoptions += 1;
        }
        let backup_tail_epoch = kept_tails.first().map(|t| t.0).or(backup_tail_epoch);
        if takeover
            && backup_tail_epoch.is_none()
            && self.bk.abandoned_claim.is_none()
            && prev.as_ref().is_some_and(|p| {
                p.holder != self.cfg.node_id
                    && !p.released
                    && ((p.ack_policy == AckPolicy::Backup && !p.backups.is_empty())
                        || p.inherited_tail.is_some())
            })
        {
            self.stats.ttl_claims_without_tail += 1;
            tracing::warn!(
                node = self.cfg.node_id,
                epoch,
                "claimed a lease whose group may hold acknowledged rows without a tail"
            );
        }
        // W6: what this claim knows to be committed, per epoch, before
        // `fetched` goes: the lease it read names an inherited tail (a
        // re-adoption's is the node's own, and survives the loss of
        // `fetched`), every fetch answer (a source's hold or a union's tip),
        // and the stored union a re-adoption re-ships. Set at every setup,
        // never carried over from an earlier gate (`tail_reshipped` clears it).
        // (Both leases, when an ambiguous takeover's predecessor stands in
        // for the lease that was read: that one names what the claim carried.)
        let leases = gate_prev.iter().chain(prev.as_ref());
        self.bk.gate_claimed =
            super::backup::claimed_extents(leases, &self.bk.fetched, &kept_tails);
        self.bk.fetched.clear();
        // Plan 43 C1-4: what this gate re-ships reaches `through` (the
        // sealed tail's contiguous hold: its marker says so), and the group
        // the operator gave up, if any, strands its committed entries too.
        self.bk.tail_through = backup_tail_epoch.map_or(0, |e| self.gate_hold(e, replica));
        self.bk.gate_tails_kept = !kept_tails.is_empty();
        self.bk.gate_tails = if kept_tails.is_empty() {
            backup_tail_epoch
                .map(|e| (e, self.bk.tail_through))
                .into_iter()
                .collect()
        } else {
            kept_tails
        };
        self.bk.gate_abandoned = self.bk.abandoned_claim.take();
        self.bk.gate_abandoned_through = std::mem::take(&mut self.bk.abandoned_through);
        self.bk.gate_names_tail = own_names_tail;
        self.bk.gate_tail_missing = self.bk.gate_tails.is_empty()
            && lease.inherited_tail.is_some()
            && gate_prev.as_ref().is_some_and(|p| p.epoch != epoch);
        self.bk.gate_orphan_proof = self.claim_orphan_proof(replica, prev.as_ref(), epoch, marker);
        // (A takeover that ships no marker proves, and drops, nothing.)
        self.bk.gate_marker = (!marker).then(|| (epoch, Vec::new()));
        // Plan 30 §M3 takeover gate; M13: every acquisition drains the
        // older epochs' inbox before its view opens.
        let gate = PendingGate {
            epoch,
            takeover,
            marker_shipped: !marker,
            drained: !self.cfg.inbox,
            fast_prev: fast_prev || floor_restart,
            backup_tail_epoch,
            shippable: false,
            fence_only: false,
        };
        if takeover {
            self.stats.takeovers += 1;
        }
        // Brehold: durable before the lease is adopted with the gate pending
        // (an epoch hold of this lease, here or after a restart, is fenced
        // until the gate completes: `gate_fact_clear`).
        self.reclaim_tripwire(&gate, prior_fact, replica);
        if backup_tail_epoch != kept_tail {
            // (The fact is durable already; the tail epoch it names only
            // feeds `reclaim_gate_lost_tail`.)
            if let Err(error) = self.gate_fact_write(
                Some(GateFact {
                    epoch,
                    tail: backup_tail_epoch,
                }),
                replica,
            ) {
                tracing::warn!(node = self.cfg.node_id, epoch, %error, "the takeover gate fact's tail epoch could not be updated");
            }
        }
        self.lease.adopt(now, lease, tag, Some(gate));
        self.lease.resumed_tenure = resumed;
        // Plan 46 M1.4 step 6a (ADR-53): the configuration this tenure starts
        // under is noted before anything parked is released in this event.
        self.sync_cfg_spans(replica);
        // Plan 46 M1.2 step 7 (c3-spec D6): whom a generation inherited with
        // no recorded backup is sealed with.
        self.lease.prev_holder = prev
            .as_ref()
            .map(|p| p.holder)
            .filter(|h| *h != self.cfg.node_id);
        self.release_superseded(true, out);
        self.shipped_touches.clear();
        self.shipped_floor = self.ship.head_seq;
        self.ship.held_tail_at = Some(now.wait);
        self.acquire_gate(now, replica, out);
        // Plan 43 C7-F F-a0: a floor armed (`note_fast_takeover`) means a
        // lease that says so. The claim CAS wrote it so when the permit was
        // there when it went out (`acquire_cas`); a seal's watch that set
        // the permit while that CAS was in flight (a TTL claim by this
        // node's clock) armed the floor above for a lease written
        // unmarked: mark it now, one CAS before the tenure serves anything
        // (after the gate has left `Phase::Cas`, which would hold it back).
        //
        // The same for a tenure that is sealable and unmarked while a duty
        // is live whatever its source (L3's catch-all; `tenure_duty_live`):
        // a claim CAS that could not know (the duty arose in between), or a
        // lease the in-doubt re-read adopted.
        if self.ack.pending_floor || (self.fast_tenure() && self.tenure_duty_live(now, replica)) {
            self.ensure_marked_inherited(out);
        }
    }

    /// Brehold tripwire: the claim re-claims a lease whose takeover gate was
    /// owed (the fact the fenced hold left) and named a backup tail, but the
    /// new gate re-ships none while that tail is still stored. The fenced
    /// hold's re-claim must rebuild the gate's tail from the stored copies
    /// (`reclaim_gate_lost_tail`, must stay 0). In-memory state the earlier
    /// setup consumed (`abandoned_claim`, `fetched`, the permit) is not
    /// rebuilt: as after a crash inside the gate.
    fn reclaim_tripwire(
        &mut self,
        gate: &PendingGate,
        prior: Option<GateFact>,
        replica: &dyn Replica,
    ) {
        let Some(GateFact {
            epoch,
            tail: Some(tail),
        }) = prior
        else {
            return;
        };
        if epoch != gate.epoch
            || !gate.takeover
            || gate.backup_tail_epoch.is_some()
            || !self.bk.gate_tails.is_empty()
        {
            return;
        }
        if replica
            .backup_tail(tail)
            .is_some_and(|rows| !rows.is_empty())
        {
            self.stats.reclaim_gate_lost_tail += 1;
            tracing::error!(
                node = self.cfg.node_id,
                epoch,
                tail,
                "a re-claim of a lease whose gate owed a tail names none, and the tail is stored"
            );
        }
    }

    fn acquire_gate(&mut self, now: Now, replica: &dyn Replica, out: &mut Vec<Action>) {
        if self.lease.lost {
            // Deposed while the gate's marker or drain was in flight: the
            // gate is void (`mark_lost`), and "no gate" is not "open".
            self.finish_acquire(now, false, replica, out);
            return;
        }
        match self.complete_gate(now, replica, out) {
            GateStep::Done => self.finish_acquire(now, true, replica, out),
            GateStep::NeedMarker => self.issue_marker(now, 0, replica, out),
            GateStep::NeedDrain => self.issue_drain(now, out),
            GateStep::Failed(error) => {
                tracing::error!(%error, node = self.cfg.node_id, "takeover gate failed; the view stays closed");
                self.finish_acquire(now, false, replica, out);
            }
            GateStep::Wait => {
                if !self.lease.gate.is_some_and(|g| g.fence_only) {
                    tracing::info!(
                        node = self.cfg.node_id,
                        "takeover gate waits out the read-delegation quarantine"
                    );
                }
                self.finish_acquire(now, false, replica, out);
            }
        }
    }

    fn finish_acquire(
        &mut self,
        now: Now,
        acquired: bool,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        self.pending_plan = None;
        self.stats.acquire_jobs_finished += 1;
        if let Some(w) = self.bk.group_wait.as_mut() {
            // (However long this attempt took, the wait went on.)
            w.last_attempt = now.wait;
        }
        self.promise_check_abandon(out);
        if let Some(t) = self.bk.kept.take().and_then(|k| k.timer) {
            self.cancel_timer(t, out);
        }
        if let Some((_, t)) = self.bk.kept_roster_wait.take() {
            self.cancel_timer(t, out);
        }
        self.bk.kept_union = None;
        self.bk.kept_ready = None;
        self.bk.kept_floor = 0;
        self.lease.claim_floor = 0;
        self.pr.check_slack = None;
        self.pr.check_passed_at = None;
        if !acquired {
            // Plan 43 C1-3: a tail fetched for a claim that did not happen
            // is not carried by the next, whatever it is; nor is an abandon
            // the operator made for it (the next claim's marker would record
            // `GroupAbandoned` for a group nobody abandoned it for, and its
            // `ttl_claims_without_tail` check would skip it).
            self.bk.fetched.clear();
            self.bk.abandoned_claim = None;
            self.bk.abandoned_through = 0;
        }
        let Some(job) = self.job.take() else {
            return;
        };
        self.readopt_conflicts = 0;
        if let What::Acquire { reason, .. } = job.what {
            tracing::debug!(
                node = self.cfg.node_id,
                reason,
                acquired,
                "acquisition finished"
            );
            if reason == READOPT_REASON && !acquired {
                // A-1: the lease was not ours to re-adopt after all (or
                // this node could not claim it): forwards hear `NotHolder`
                // again for a TTL, so a requester that can reach S3 takes
                // its own lease path instead of being held on and on.
                self.readopt_refused_until = now.wait.plus(self.cfg.ttl_ms);
            }
        }
        if acquired {
            self.nudged = true;
        }
        let waiters = std::mem::take(&mut self.acquire_waiters);
        for (op, _) in waiters {
            let (holder, epoch) = if acquired {
                (self.cfg.node_id, self.lease.epoch().unwrap_or(0))
            } else {
                self.lease
                    .live_holder_seen(now, &self.cfg)
                    .unwrap_or((0, 0))
            };
            out.push(Action::ControlDone {
                op,
                result: Ok(ControlOk::Lease {
                    acquired,
                    holder,
                    epoch,
                }),
            });
        }
        if acquired {
            // Plan 30 §M11: the generations a predecessor left live —
            // known before anything queued behind the takeover executes
            // (phase 2b: the root's own op under an inherited delegation
            // recalls it first, like a forwarded one).
            self.delegation_sync(now, replica, out);
        }
        self.on_acquire_finished(now, acquired, replica, out);
        if acquired {
            self.delegation_sync(now, replica, out);
            // M13/M5: start polling requesters' inboxes now, not at the
            // end of the first round — that round can spend seconds in
            // the upload pass (the write-back delay) with nothing armed.
            self.inbox_holder_tick(now, replica, out);
        }
        self.start_next_job(now, replica, out);
    }

    // ---- handoff / flush (flush then release) ----

    fn begin_handoff(
        &mut self,
        now: Now,
        req: OpId,
        from: NodeId,
        at: WaitMs,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        // A request that waited for the slot longer than its requester
        // waits for the answer is declined: the requester has given up
        // (and gone on forwarding), so a release now would leave the
        // lease to nobody, and this holder's own writes would take it
        // back through S3 once its pause ran out (`visibility-s3-
        // latency`: a claim queued 12 s behind a round's ship loop under
        // slow S3, served while this node was the one writing).
        // (The timeout is the longest the requester waits, not always how
        // long it does: an ask made for a sooner lease than its own claim
        // ends at the instant that claim falls due, when that is earlier
        // (`acquire_classified`). The request does not say when: a
        // wait-clock reading means nothing on this node, and a duration
        // would be one more field through the peer message, the payload and
        // the handler trait, to cut a window of at most the difference
        // between the two. A request queued longer than its requester
        // waited but shorter than the timeout is served: the release then
        // lands beside the requester's own claim, and whichever CAS loses
        // reads the object again.)
        let stale = now.wait.since(at) >= self.cfg.handoff_request_timeout_ms as i64;
        if stale {
            tracing::info!(
                node = self.cfg.node_id,
                requester = from,
                waited_ms = now.wait.since(at),
                "declining a stale lease request: its requester stopped waiting"
            );
        }
        // (Declined inside the takeover floor too: the request may have
        // been queued behind the round that armed it.)
        let epoch = self
            .lease
            .ship_epoch(now, &self.cfg)
            .filter(|_| !stale && !self.in_takeover_floor(now));
        // (And while a settle this root sent into an ended generation is
        // still to come back: queued behind the round that ended it, the
        // request meets the hold the round's own decision applied.)
        let epoch = match epoch {
            Some(_) if self.cut_settles_owed(now, replica) => {
                self.stats.handoffs_declined_for_cut_settles += 1;
                None
            }
            other => other,
        };
        let Some(epoch) = epoch else {
            self.stats.handoffs_declined += 1;
            out.push(Action::Send {
                to: from,
                msg: PeerMsg::LeaseHandoff {
                    req,
                    answer: HandoffAnswer::Declined { epoch: 0 },
                },
            });
            self.start_next_job(now, replica, out);
            return;
        };
        let op = self.op_id();
        self.job = Some(Job {
            what: What::Handoff { req, from, epoch },
            phase: Phase::Upload,
            op: Some(op),
            width: 0,
        });
        out.push(Action::UploadDirtyChunks {
            op,
            ino: None,
            round: false,
            complete: true,
        });
    }

    /// Whether releasing the lease now would hand a node a tenure without
    /// the gate or the floor of the takeover this one is still inside: it
    /// would start without them (`fast_prev` is false for a released
    /// lease) and the delegations and locks of the sealed tenure are still
    /// honoured elsewhere.
    fn release_held_back(&self, now: Now) -> bool {
        self.lease.held.is_some()
            && !self.lease.lost
            && (self.lease.gate.is_some() || self.in_takeover_floor(now))
    }

    /// Hold a flush or shutdown back until the takeover gate and floor are
    /// over (`service_pending_flushes`). It leaves the job slot free: the
    /// gate completes in rounds.
    fn park_flush(
        &mut self,
        now: Now,
        control: OpId,
        stop: bool,
        since: WaitMs,
        out: &mut Vec<Action>,
    ) {
        tracing::info!(
            node = self.cfg.node_id,
            stop,
            "a flush waits for the takeover gate and floor before it releases the lease"
        );
        self.pending_flushes.push(PendingFlush {
            control,
            stop,
            since,
        });
        self.arm_flush_floor(now, out);
    }

    fn arm_flush_floor(&mut self, now: Now, out: &mut Vec<Action>) {
        if self.flush_floor_timer.is_none() && !self.pending_flushes.is_empty() {
            let id = self.set_timer_wait(
                now.wait.plus(FLUSH_FLOOR_LOOK_MS),
                super::Timer::FlushFloor,
                out,
            );
            self.flush_floor_timer = Some(id);
        }
    }

    /// Start the parked flushes once the lease may be released; give up on
    /// the ones whose takeover *gate* stayed pending past the cap
    /// (`flush_floor_cap_ms`, a fixed 40 s). Never while the floor stands:
    /// it is bounded and ends on its own, and a release before it ends is
    /// the hole the wait closes (an upgrade's new image re-adopts the lease
    /// without the floor). The lease is then not released and the flush
    /// reports that: a stop leaves it to lapse by its TTL (its successor
    /// takes it over by TTL or seal), any other flush keeps renewing it and
    /// the next round releases it when it is idle.
    pub(crate) fn service_pending_flushes(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if self.pending_flushes.is_empty() {
            return;
        }
        if !self.release_held_back(now) {
            for p in std::mem::take(&mut self.pending_flushes) {
                self.enqueue_job(
                    now,
                    JobReq::Flush {
                        control: p.control,
                        stop: p.stop,
                    },
                    replica,
                    out,
                );
            }
            return;
        }
        let cap = self.cfg.flush_floor_cap_ms as i64;
        let floor = self.in_takeover_floor(now);
        let (expired, waiting): (Vec<_>, Vec<_>) = std::mem::take(&mut self.pending_flushes)
            .into_iter()
            .partition(|p| !floor && now.wait.since(p.since) >= cap);
        self.pending_flushes = waiting;
        for p in expired {
            tracing::warn!(
                node = self.cfg.node_id,
                waited_ms = now.wait.since(p.since),
                "a flush gave up waiting for the takeover floor: the lease is not released and lapses"
            );
            out.push(Action::ControlDone {
                op: p.control,
                result: Err(
                    "the lease was not released: the takeover floor outlasted the wait".into(),
                ),
            });
            if p.stop {
                self.stopped = true;
            }
        }
        self.arm_flush_floor(now, out);
    }

    fn begin_flush(&mut self, now: Now, control: OpId, stop: bool, out: &mut Vec<Action>) {
        if self.release_held_back(now) {
            self.park_flush(now, control, stop, now.wait, out);
            return;
        }
        let op = self.op_id();
        self.job = Some(Job {
            what: What::Flush {
                control,
                stop,
                published: false,
                releasing: false,
                renewals: 0,
            },
            phase: Phase::Upload,
            op: Some(op),
            width: 0,
        });
        out.push(Action::UploadDirtyChunks {
            op,
            ino: None,
            round: false,
            complete: true,
        });
    }

    /// Ship until the journal is empty, publish (a flush, as the holder,
    /// with dirty keys), then release.
    fn flush_continue(
        &mut self,
        now: Now,
        attempts: u32,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        // (Back to shipping: what fails now is the flush, until the release is
        // begun again.)
        if let Some(Job {
            what: What::Flush { releasing, .. },
            ..
        }) = self.job.as_mut()
        {
            *releasing = false;
        }
        match self.issue_ship(now, attempts, replica, out) {
            Ok(true) => {}
            Ok(false) if self.stop_flush_lease_over(now, replica) => {
                self.stop_flush_renews(now, replica, out);
            }
            Ok(false) if self.stop_flush_wait_needs_lease(now) => {
                self.stop_flush_renewal(now, out);
            }
            Ok(false) => {
                let holder = self.lease.ship_epoch(now, &self.cfg);
                let ready = holder.is_some() && self.own_markers_applied(replica);
                if let Some(Job {
                    what: What::Flush { published, .. },
                    ..
                }) = self.job.as_mut()
                {
                    if !*published && self.cfg.publisher && ready && replica.has_dirty() {
                        // A cadence publish still in flight is waited for,
                        // not counted as this flush's: it covers the
                        // replica as of its start, not what shipped since,
                        // and an unmount's stop ends the process — the
                        // daemon's publish task with it — once the release
                        // lands. (Before: the flush released at once, and
                        // a clean unmount under load could leave no commit
                        // at all.) Its `PublishDone` re-enters here.
                        if let Some(in_flight) = self.publishing {
                            self.set_phase(Phase::FlushPublish { op: in_flight }, Some(in_flight));
                            return;
                        }
                        *published = true;
                        let op = self.op_id();
                        self.publishing = Some(op);
                        self.ship.shipped_since_publish = 0;
                        self.ship.last_publish = now.wait;
                        let epoch = self.ship.last_ship_epoch.max(holder.unwrap_or(0));
                        out.push(Action::Publish { op, epoch });
                        self.set_phase(Phase::FlushPublish { op }, Some(op));
                        return;
                    }
                }
                // Fix "capture under an epoch hold": a handoff whose flush
                // could not drain the journal — what is left is deferred
                // (a manifest waiting for a chunk only another node has)
                // or held — is declined, not served. Released, the lease
                // moves and the successor's epoch strands those rows
                // here: rolled back, replayed by rid through it, deferred
                // there again, and the next handoff back repeats it —
                // flex-crash seed 3021 bounced its lease to epoch 111
                // this way, every bounce a rollback and a replay of the
                // same acknowledged writes. The requester forwards to
                // this node meanwhile, as an idle holder with a backlog
                // already makes it (`idle_release_due`).
                let handoff = matches!(
                    self.job.as_ref().map(|j| &j.what),
                    Some(What::Handoff { .. })
                );
                if handoff {
                    // A journal that cannot be read is declined like one
                    // that cannot drain: the handoff must not move the lease
                    // over rows it could not see.
                    match self.journal_drained(replica, "the handoff") {
                        Ok(true) => {}
                        Ok(false) => {
                            tracing::info!(
                                node = self.cfg.node_id,
                                "handoff declined: the journal cannot drain (deferred or held rows)"
                            );
                            self.finish_flush_job(now, false, replica, out);
                            return;
                        }
                        Err(_) => {
                            self.finish_flush_job(now, false, replica, out);
                            return;
                        }
                    }
                }
                // The handoff was admitted with no lock grant out
                // (`on_lease_request`), but grants go on being made while
                // it uploads and ships: released now, they would be
                // dropped under their holders' I/O (`locks-blips-tight`
                // seed 2723). Declined like a live grant at admission.
                if handoff && replica.locks().grants_len() > 0 {
                    tracing::info!(
                        node = self.cfg.node_id,
                        grants = replica.locks().grants_len(),
                        "handoff declined: lock grants were made while it flushed"
                    );
                    self.finish_flush_job(now, false, replica, out);
                    return;
                }
                // The gate or the floor began while this job ran (a handoff
                // or a flush queued behind the acquisition): not released
                // inside them.
                if self.release_held_back(now) {
                    match self.job.as_ref().map(|j| &j.what) {
                        Some(What::Flush { control, stop, .. }) => {
                            let (control, stop) = (*control, *stop);
                            self.job = None;
                            self.park_flush(now, control, stop, now.wait, out);
                            self.start_next_job(now, replica, out);
                        }
                        _ => self.finish_flush_job(now, false, replica, out),
                    }
                    return;
                }
                if self.lease.held.is_some() && !self.lease.lost {
                    self.begin_handoff_pause(now);
                    // Closed from here, as an idle release is: no grant
                    // (nor anything else) is admitted while the last atime
                    // segment ships ahead of the release CAS.
                    self.lease.releasing = true;
                    self.release_after_atime(now, replica, out);
                } else {
                    // Without the lease nothing shipped: an unmount that
                    // leaves rows here is not a clean one. (A leave's flush
                    // is asked again, and looks at the store itself.)
                    let clean = !self.job_is_stop_flush() || own_rows_shipped(replica);
                    self.finish_flush_job(now, clean, replica, out);
                }
            }
            Err(error) => {
                tracing::warn!(node = self.cfg.node_id, %error, "flush before release failed");
                self.finish_flush_job(now, false, replica, out);
            }
        }
    }

    /// A shutdown flush has rows to ship, and the lease this node holds is too
    /// close to its end to ship them under: its renewal was late, and none
    /// comes in the flush.
    fn stop_flush_lease_over(&self, now: Now, replica: &dyn Replica) -> bool {
        self.job_is_stop_flush()
            && self.lease.held.is_some()
            && !self.lease.lost
            && self.lease.gate.is_none()
            && !self.lease.usable(now, &self.cfg)
            // (Unread is not empty. The release would refuse as well.)
            && !matches!(replica.journal_is_empty(), Ok(true))
    }

    /// The release of a shutdown flush is about to wait for a generation being
    /// recalled (`release_recall_waits`), and a renewal of the lease is due.
    /// Only a usable lease takes the delegate's last rows and ends the
    /// generation, and no round renews it during the wait. (Once: where the
    /// wait outlasts the lease all the same, the generation stays with its
    /// delegate and rows of its end stay here, and the unmount is not clean.)
    fn stop_flush_wait_needs_lease(&self, now: Now) -> bool {
        self.job_is_stop_flush()
            && self.stop_flush_renewals() == 0
            && self.lease.gate.is_none()
            && self.renew_due(now)
            && !self.gens_being_recalled().is_empty()
    }

    /// Renews the lease of [`Self::stop_flush_lease_over`] by the ordinary CAS
    /// over the object it holds: where that lands nobody has taken over, and the
    /// rows ship in the same epoch. If it does not land, or the renewed lease is
    /// over as well, nothing ships: the rows stay for the next mount, the lease
    /// runs out by itself, and the unmount is not clean.
    fn stop_flush_renews(&mut self, now: Now, replica: &dyn Replica, out: &mut Vec<Action>) {
        if self.stop_flush_renewals() == 0 {
            self.stop_flush_renewal(now, out);
        } else {
            self.finish_flush_job(now, false, replica, out);
        }
    }

    fn stop_flush_renewals(&self) -> u8 {
        match self.job.as_ref().map(|j| &j.what) {
            Some(What::Flush { renewals, .. }) => *renewals,
            _ => 0,
        }
    }

    fn stop_flush_renewal(&mut self, now: Now, out: &mut Vec<Action>) {
        if let Some(Job {
            what: What::Flush { renewals, .. },
            ..
        }) = self.job.as_mut()
        {
            if *renewals == 0 {
                self.stats.lease_renewals_at_stop += 1;
            }
            *renewals += 1;
        }
        self.issue_renew(now, false, out);
    }

    /// S3 answered the renewal of [`Self::stop_flush_renewal`] or the read after
    /// it. The first CAS that lost is followed by one read: another node's name
    /// in `wanted_by` changes the object too, and so does this node's own change
    /// of the backup set or a mark, sent before the flush. Neither is a takeover.
    /// The second CAS is made from what was read.
    fn stop_flush_renew_answered(
        &mut self,
        now: Now,
        sent: Box<Lease>,
        answer: S3Result,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let held = self.lease.held.as_ref().filter(|_| !self.lease.lost);
        let mine = held.map(|(lease, _)| lease.clone());
        match (answer, mine) {
            (S3Result::LeasePut(Ok(tag)), Some(_)) => {
                self.lease.renewed(now, *sent, tag);
                self.flush_continue(now, 0, replica, out);
                return;
            }
            (S3Result::LeasePut(Err(CasFailure::Conflict)), Some(_))
                if self.stop_flush_renewals() == 1 =>
            {
                let op = self.issue_s3(S3Op::LeaseGet, S3For::Job, out);
                let reread = Phase::Renew {
                    retry: true,
                    mid_ship: false,
                    sent,
                };
                self.set_phase(reread, Some(op));
                return;
            }
            // (`sent`: the CAS landed, and the answer is that of a request the
            // store's client sent again.)
            (S3Result::LeaseGet(Ok(Some((cur, tag)))), Some(mine))
                if !cur.released
                    && (not_renewed_since(&cur, &mine) || not_renewed_since(&cur, &sent)) =>
            {
                self.lease.renewed(now, cur, tag);
                self.stop_flush_renewal(now, out);
                return;
            }
            // Not renewed, but nothing says that it is not this node's any more:
            // with time left (the renewal was for the wait,
            // `stop_flush_wait_needs_lease`) the flush goes on under it.
            (answer @ (S3Result::LeasePut(Err(_)) | S3Result::LeaseGet(Err(_))), Some(_))
                if self.lease.usable(now, &self.cfg) =>
            {
                tracing::warn!(
                    node = self.cfg.node_id,
                    ?answer,
                    "the lease was not renewed before the wait for a recalled delegation"
                );
                self.flush_continue(now, 0, replica, out);
                return;
            }
            (answer, _) => tracing::warn!(
                node = self.cfg.node_id,
                ?answer,
                "the lease was not renewed before the last flush: the flush ends here"
            ),
        }
        self.finish_flush_job(now, false, replica, out);
    }

    pub(crate) fn on_flush_publish_done(
        &mut self,
        now: Now,
        op: OpId,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(job) = self.job.as_ref() else {
            return;
        };
        if !matches!(job.phase, Phase::FlushPublish { op: o } if o == op) {
            return;
        }
        self.flush_continue(now, 0, replica, out);
    }

    pub(super) fn finish_flush_job(
        &mut self,
        now: Now,
        released: bool,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        self.lease.releasing = false;
        self.epoch_hold_after_kept_release(now, replica, out);
        let Some(job) = self.job.take() else {
            return;
        };
        match job.what {
            What::Handoff { req, from, epoch } => {
                if released {
                    self.stats.handoffs_served += 1;
                } else {
                    self.stats.handoffs_declined += 1;
                }
                out.push(Action::Send {
                    to: from,
                    msg: PeerMsg::LeaseHandoff {
                        req,
                        answer: if released {
                            HandoffAnswer::Released {
                                epoch,
                                head_seq: Some(self.ship.head_seq),
                            }
                        } else {
                            HandoffAnswer::Declined { epoch }
                        },
                    },
                });
            }
            What::Flush {
                control,
                stop,
                releasing,
                ..
            } => {
                out.push(Action::ControlDone {
                    op: control,
                    result: if released {
                        Ok(ControlOk::Done)
                    } else {
                        Err(if releasing {
                            "the lease release failed (the lease may stay until it expires)".into()
                        } else {
                            "the final flush failed".into()
                        })
                    },
                });
                if stop {
                    self.stopped = true;
                }
            }
            _ => {}
        }
        self.start_next_job(now, replica, out);
    }

    // ---- results ----

    pub(crate) fn on_job_s3(
        &mut self,
        now: Now,
        op: OpId,
        result: S3Result,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(job) = self.job.as_ref() else {
            return;
        };
        if job.op != Some(op) {
            return;
        }
        let phase = job.phase.clone();
        let kind = job.kind();
        match (phase, result) {
            // ---- tails ----
            (Phase::Tail { then }, S3Result::SegmentRun(Ok(run))) => {
                // S3 answered: a round's failure from before (an outage)
                // is not the state any more, even when the tail finds
                // nothing new. (`status.spool.last_ship_error` kept a cut's
                // "error sending request" for minutes on a node at head,
                // which read as an S3 client that never recovered.)
                self.ship.last_error = None;
                let empty = run.is_empty();
                let round = matches!(then, TailThen::Round);
                let probed = self.job.as_ref().map(|j| j.width).unwrap_or(1);
                // (An empty run is at the head only once the LIST says so.)
                let short = !empty && run.len() < probed;
                match self.apply_run(now, run, round, replica, out) {
                    Ok(true) => {
                        let width = self.stream_followup_width(now, probed);
                        self.issue_tail_width(width, out)
                    }
                    Ok(false) if empty && self.gap_check_due(now, then) => {
                        self.issue_gap_check(then, out)
                    }
                    Ok(false) => {
                        if short {
                            self.hold_at_head(replica);
                        }
                        self.after_tail(now, then, replica, out)
                    }
                    Err(error) => self.job_failed(now, error, replica, out),
                }
            }
            (Phase::GapCheck { then }, S3Result::SegmentGap(Ok(first))) => {
                self.after_gap_check(now, then, first, replica, out)
            }
            (Phase::GapCheck { .. }, S3Result::SegmentGap(Err(e))) => {
                self.job_failed(now, format!("log gap check: {}", e.0), replica, out)
            }
            // A run cut short by a failed GET. Its prefix is applied (the
            // segments are immutable and contiguous from the cursor, what a
            // slower run would have delivered); then today's error path.
            // The run never reaches `after_tail`, the gap check or a
            // follow-up probe, and never counts as "at head": the decision
            // is on the `Err` alone, never on how long the prefix is.
            (Phase::Tail { then }, S3Result::SegmentRun(Err(failure))) => {
                let SegmentRunFailure { prefix, error } = failure;
                // The saturation answer is ignored on purpose.
                if let Err(apply_error) =
                    self.apply_run(now, prefix, matches!(then, TailThen::Round), replica, out)
                {
                    self.job_failed(now, apply_error, replica, out);
                } else if matches!(then, TailThen::EpochProbe) {
                    // S3 is still away: the epoch stays open.
                    self.pr.close_waits = None;
                    self.finish_round(now, None, replica, out);
                } else {
                    self.job_failed(now, format!("tailing: {}", error.0), replica, out);
                }
            }
            // ---- renewal ----
            (Phase::Renew { sent, .. }, answer) if kind == JobKind::Flush => {
                self.stop_flush_renew_answered(now, sent, answer, replica, out);
            }
            (
                Phase::Renew {
                    ref sent, mid_ship, ..
                },
                S3Result::LeasePut(Ok(tag)),
            ) => {
                if self.lease.held.is_none() {
                    self.lease_gone_mid_job(now, kind, replica, out);
                    return;
                }
                let renewed = (**sent).clone();
                self.lease.renewed(now, renewed, tag);
                self.ship.renew_now = false;
                self.round_after_renew(now, mid_ship, replica, out);
            }
            (
                Phase::Renew {
                    retry, mid_ship, ..
                },
                S3Result::LeasePut(Err(CasFailure::Conflict)),
            ) => {
                let Some(epoch) = self.lease.held.as_ref().map(|(l, _)| l.epoch) else {
                    self.lease_gone_mid_job(now, kind, replica, out);
                    return;
                };
                // W2 C3: the re-read goes beside the slot and the round
                // ships meanwhile (see `renew_lane_out` for what stays
                // reserved). No stale-lease park is released here: only a
                // landed swap or the lane's final probe proves nobody took
                // over (ADR-52). The answer is judged with the `held_gen`
                // of now (`older_read`), as the slot's read was.
                let op = self.issue_s3(S3Op::LeaseGet, S3For::RenewReread, out);
                self.renew_lane = Some(RenewLane::Reread {
                    op,
                    gen: self.lease.held_gen(),
                    final_probe: retry,
                    epoch,
                });
                self.stats.renew_rereads_beside_slot += 1;
                // The slot holds no op of its own now.
                self.set_phase(Phase::Upload, None);
                if mid_ship {
                    self.round_ship(now, 0, replica, out);
                } else {
                    self.round_gate(now, replica, out);
                }
            }
            (Phase::Renew { .. }, S3Result::LeasePut(Err(CasFailure::Failed(e)))) => {
                // A round that cannot reach S3 fails (as `run_sync_round`
                // did): what the driver's continuation-epoch proposal
                // counts, a holder that skips its own tail included.
                self.finish_round(
                    now,
                    Some(format!("lease renewal failed: {e}")),
                    replica,
                    out,
                );
            }
            (Phase::Renew { .. }, S3Result::LeasePut(Err(CasFailure::NotSent))) => {
                self.finish_round(
                    now,
                    Some("lease renewal not sent: this node is in an epoch".into()),
                    replica,
                    out,
                );
            }
            // ---- the gate's marker ----
            (Phase::Marker { .. }, S3Result::SegmentPut(Ok(()))) => {
                let seq = self.ship.next_seq;
                if let Err(error) = self.marker_landed(now, seq, replica, out) {
                    self.job_failed(now, error, replica, out);
                    return;
                }
                match kind {
                    JobKind::Acquire => self.acquire_gate(now, replica, out),
                    _ => self.round_gate(now, replica, out),
                }
            }
            (Phase::Marker { attempts }, S3Result::SegmentPut(Err(CasFailure::Conflict))) => {
                if attempts >= COLLISION_RETRIES {
                    self.job_failed(
                        now,
                        "the log kept moving while shipping the epoch marker".into(),
                        replica,
                        out,
                    );
                    return;
                }
                self.set_phase(
                    Phase::Tail {
                        then: TailThen::Marker,
                    },
                    None,
                );
                self.marker_attempts = attempts + 1;
                self.issue_tail(out);
            }
            (Phase::Marker { .. }, S3Result::SegmentPut(Err(CasFailure::Failed(e)))) => {
                tracing::warn!(node = self.cfg.node_id, error = %e, "epoch marker PUT failed; gate stays pending");
                match kind {
                    JobKind::Acquire => self.finish_acquire(now, false, replica, out),
                    _ => self.round_tail(now, replica, out),
                }
            }
            // ---- shipping ----
            (
                Phase::Ship {
                    seqs,
                    origins,
                    seq,
                    payload,
                    epoch,
                    through,
                    atime_inos,
                    purpose,
                    ..
                },
                S3Result::SegmentPut(Ok(())),
            ) => {
                if let Err(error) = self.ship_landed(
                    now,
                    (&seqs, &origins),
                    seq,
                    (epoch, through),
                    payload,
                    &atime_inos,
                    replica,
                    out,
                ) {
                    self.job_failed(now, error, replica, out);
                    return;
                }
                match purpose {
                    // Plan 30 × campaign 6: a round ships until the
                    // journal is empty, and with writes arriving faster
                    // than one segment PUT (slow S3) that is never: the
                    // lease, renewed only as a round opens, lapsed under
                    // a live, writing holder — its backups stopped
                    // hearing from it at expiry and sealed it. Renew
                    // between two segments once half the TTL is gone.
                    ShipPurpose::Journal if kind == JobKind::Round && self.renew_go(now) => {
                        self.issue_renew(now, true, out);
                    }
                    // A job waits for the slot (a lease request above
                    // all): the round ends after this segment and the
                    // next round ships the rest. Under sustained writes
                    // the ship loop never runs dry, and a lease request
                    // used to wait past its requester's timeout, to be
                    // served (or, now, declined) long after it mattered.
                    ShipPurpose::Journal
                        if kind == JobKind::Round
                            && self
                                .queued_jobs
                                .iter()
                                .any(|j| !matches!(j, JobReq::Round { .. })) =>
                    {
                        self.nudged = true;
                        self.round_publish(now, replica, out);
                    }
                    ShipPurpose::Journal => match kind {
                        JobKind::Round => self.round_ship(now, 0, replica, out),
                        _ => self.flush_continue(now, 0, replica, out),
                    },
                    ShipPurpose::AtimeStale => self.round_publish(now, replica, out),
                    ShipPurpose::AtimeBeforeRelease => self.issue_release(now, replica, out),
                }
            }
            (
                Phase::Ship {
                    attempts, purpose, ..
                },
                S3Result::SegmentPut(Err(CasFailure::Conflict)),
            ) => {
                if attempts >= COLLISION_RETRIES {
                    if purpose == ShipPurpose::AtimeBeforeRelease {
                        let _ = replica.drop_atime();
                        self.issue_release(now, replica, out);
                        return;
                    }
                    self.job_failed(
                        now,
                        "the log kept moving while shipping".into(),
                        replica,
                        out,
                    );
                    return;
                }
                self.ship_attempts = attempts + 1;
                self.ship_purpose = purpose;
                self.set_phase(
                    Phase::Tail {
                        then: TailThen::Ship,
                    },
                    None,
                );
                self.issue_tail(out);
            }
            (Phase::Ship { purpose, .. }, S3Result::SegmentPut(Err(CasFailure::Failed(e)))) => {
                match purpose {
                    ShipPurpose::Journal => {
                        self.job_failed(now, format!("shipping log segment: {e}"), replica, out)
                    }
                    ShipPurpose::AtimeStale => {
                        tracing::debug!(node = self.cfg.node_id, error = %e, "standalone atime ship failed; rows stay queued");
                        self.round_publish(now, replica, out);
                    }
                    ShipPurpose::AtimeBeforeRelease => {
                        tracing::debug!(node = self.cfg.node_id, error = %e, "final atime ship failed; dropping rows");
                        let _ = replica.drop_atime();
                        self.issue_release(now, replica, out);
                    }
                }
            }
            // ---- release ----
            (Phase::Release, S3Result::LeasePut(Ok(_))) => {
                self.end_release_unresolved(out);
                self.release_landed(now, kind, replica, out)
            }
            // Released again in an epoch. Whatever came of it, it proves nothing
            // about the first one: the timer looks again. (Not at once: S3 may
            // refuse every write and still answer the reads.)
            (Phase::Release, S3Result::LeasePut(Err(_))) if self.release_in_doubt() => {
                self.set_release_reread_phase(None);
            }
            // A write came after the flush (the driver's guard): the lease is
            // kept, and the next round decides again. Not if an earlier send
            // of this release may still land.
            (Phase::Release, S3Result::LeasePut(Err(CasFailure::NotSent)))
                if self.release_again == 0 =>
            {
                self.release_job_tail(now, kind, replica, out);
            }
            (
                Phase::Release,
                S3Result::LeasePut(Err(CasFailure::Conflict | CasFailure::NotSent)),
            ) => {
                let op = self.issue_s3(S3Op::LeaseGet, S3For::Job, out);
                self.set_phase(Phase::ReleaseReread { in_doubt: false }, Some(op));
            }
            (Phase::Release, S3Result::LeasePut(Err(CasFailure::Failed(e)))) => {
                // No answer is not "not released": a PUT that timed out
                // may have landed, and a released lease is anyone's at
                // once. Keeping it then made two holders (long_backup
                // seed 52088: the deposed one went on acknowledging its
                // own writes under `Local`, rolled back and replayed
                // after the new holder's). The re-read says which;
                // `releasing` stays up, so nothing new is admitted until
                // it answers.
                tracing::warn!(
                    node = self.cfg.node_id,
                    error = %e,
                    "lease release failed without an answer; re-reading the lease"
                );
                let op = self.issue_s3(S3Op::LeaseGet, S3For::Job, out);
                self.set_phase(Phase::ReleaseReread { in_doubt: true }, Some(op));
            }
            (Phase::ReleaseReread { in_doubt }, S3Result::LeaseGet(result)) => {
                self.on_release_reread(now, kind, in_doubt, result, replica, out)
            }
            (Phase::ReleaseRenew { sent }, S3Result::LeasePut(result)) => {
                self.on_release_renew(now, kind, *sent, result, replica, out)
            }
            // ---- acquire ----
            (Phase::Get, S3Result::LeaseGet(Ok(object))) => {
                self.acquire_classified(now, object, replica, out)
            }
            (Phase::EpochCarrierCheck, S3Result::LeaseGet(Ok(object))) => {
                self.epoch_carrier_checked(object.map(|(l, _)| l), replica, out)
            }
            (Phase::EpochCarrierCheck, S3Result::LeaseGet(Err(_))) => {
                self.pr.close_waits = None;
                // S3 is away again: the epoch stays open.
                self.finish_round(now, None, replica, out);
            }
            (Phase::Get, S3Result::LeaseGet(Err(e))) => {
                tracing::warn!(node = self.cfg.node_id, error = %e.0, "lease read failed");
                self.finish_acquire(now, false, replica, out);
            }
            (Phase::Cas { plan, sent }, S3Result::LeasePut(Ok(tag))) => {
                self.acquire_won(now, plan, *sent, tag, replica, out)
            }
            (Phase::Cas { plan, sent }, S3Result::LeasePut(Err(CasFailure::Conflict))) => {
                if self.readopt_conflict_reread(&plan, out) {
                    return;
                }
                self.acquire_claim_lost(now, &plan);
                // The object can be this CAS's own: landed behind a lost
                // reply, then edited by a waiter's `wanted_by`, it no longer
                // compares equal to the body sent. An acquisition that finds
                // it must know the predecessor; no other one looks.
                self.note_ambiguous_takeover(&plan, &sent);
                self.finish_acquire(now, false, replica, out)
            }
            (Phase::Cas { plan, sent }, S3Result::LeasePut(Err(CasFailure::Failed(e)))) => {
                tracing::warn!(node = self.cfg.node_id, error = %e, "lease CAS failed; re-reading the lease");
                let op = self.issue_s3(S3Op::LeaseGet, S3For::Job, out);
                self.set_phase(Phase::CasReread { plan, sent }, Some(op));
            }
            (Phase::Cas { .. }, S3Result::LeasePut(Err(CasFailure::NotSent))) => {
                self.finish_acquire(now, false, replica, out);
            }
            (Phase::CasReread { plan, sent }, S3Result::LeaseGet(result)) => {
                self.acquire_cas_reread(now, plan, *sent, result, replica, out)
            }
            (Phase::ReadoptReread { epoch }, S3Result::LeaseGet(result)) => {
                self.readopt_reread(now, epoch, result, replica, out)
            }
            (phase, result) => {
                tracing::debug!(
                    node = self.cfg.node_id,
                    ?phase,
                    ?result,
                    "unexpected S3 result for the job phase"
                );
            }
        }
    }

    /// A re-adoption's CAS lost to another write of the lease object (a
    /// waiter's `wanted_by` registration changes the tag, not the tenure; the
    /// renewal path's "lost the CAS to a `wanted_by` edit"). The lease is
    /// read again and classified again ([`Self::readopt_reread`]) instead of
    /// refusing forwards for a TTL. Bounded by `CLAIM_LOST_FAST_RETRIES` per
    /// job (then the refusal stands, as before). Only a claim of this node's
    /// own unreleased lease: any other plan finishes as before. Returns
    /// whether the re-read was issued.
    fn readopt_conflict_reread(&mut self, plan: &Plan, out: &mut Vec<Action>) -> bool {
        if !matches!(
            self.job.as_ref().map(|j| &j.what),
            Some(What::Acquire {
                reason: READOPT_REASON,
                ..
            })
        ) {
            return false;
        }
        let Plan::Claim { prev, .. } = plan else {
            return false;
        };
        if prev.holder != self.cfg.node_id
            || prev.released
            || self.readopt_conflicts >= CLAIM_LOST_FAST_RETRIES
        {
            return false;
        }
        self.readopt_conflicts += 1;
        self.stats.readopt_rereads += 1;
        let op = self.issue_s3(S3Op::LeaseGet, S3For::Job, out);
        self.set_phase(Phase::ReadoptReread { epoch: prev.epoch }, Some(op));
        true
    }

    /// The re-read after a re-adoption's lost CAS. The lease still names this
    /// node at the same epoch, not released (only `wanted_by` changed): it is
    /// classified again, and the claim written against the new tag (never
    /// blind). Anything else (another holder or epoch, released, an absent
    /// object, a failed read): not ours to re-adopt, the acquisition finishes
    /// unacquired and forwards hear `NotHolder` for a TTL, as today.
    fn readopt_reread(
        &mut self,
        now: Now,
        epoch: Epoch,
        result: Result<Option<(Lease, LeaseTag)>, S3Failure>,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        match result {
            Ok(Some((cur, tag)))
                if cur.holder == self.cfg.node_id && cur.epoch == epoch && !cur.released =>
            {
                tracing::info!(
                    node = self.cfg.node_id,
                    epoch,
                    "re-adoption lost its CAS to an edit of the lease that still names this node: classifying again"
                );
                self.acquire_classified(now, Some((cur, tag)), replica, out);
            }
            other => {
                match other {
                    // The lease just read is what the node knows of the
                    // holder now: forwards get that hint, not this node.
                    Ok(Some((cur, _))) => {
                        self.lease.note_object(&cur);
                    }
                    Ok(None) => {}
                    Err(e) => {
                        tracing::warn!(node = self.cfg.node_id, error = %e.0, "lease re-read failed after a re-adoption's lost CAS");
                    }
                }
                self.finish_acquire(now, false, replica, out);
            }
        }
    }

    /// Plan 46 M1.3 step 3 (bucket C, `backup-crash` 57): the claim's CAS lost
    /// to another write of the lease object: a waiter's `wanted_by`
    /// registration, or the old holder's re-adoption. The acquisition ends
    /// unacquired as ever (an op whose holder is reachable forwards at once),
    /// but the ops waiting for the lease retry at the shortest backoff, not
    /// at the one their failed rounds had grown to (up to 2 s): the lease
    /// moved, its fresh read is what they need, and under slow lease reads
    /// the backoff came on top of a second of read and a second of verify.
    /// (Reading again inside the job, to keep the slot, made every such
    /// claim hold up the node's other work for two more reads and cost the
    /// slow-read sweeps more than it saved: `backup-two`, `placement-hot`.)
    /// Not for a re-adoption for a forward (its refusal is the answer).
    fn acquire_claim_lost(&mut self, now: Now, plan: &Plan) {
        if !matches!(plan, Plan::Claim { .. } | Plan::Create) {
            return;
        }
        if matches!(
            self.job.as_ref().map(|j| &j.what),
            Some(What::Acquire {
                reason: READOPT_REASON,
                ..
            })
        ) {
            return;
        }
        // Bounded: the first losses in a row retry at once (the lease moved
        // and its fresh read is what the ops need); a claimant that keeps
        // losing falls back to the grown backoff instead of polling the
        // lease object every `acquire_retry_min_ms` against a contender.
        self.claims_lost_streak += 1;
        if self.claims_lost_streak > CLAIM_LOST_FAST_RETRIES {
            return;
        }
        self.stats.acquire_claims_lost_retried += 1;
        self.acquire_retry_hint = Some(now.wait);
    }

    /// The re-read after an acquisition CAS that failed without an answer.
    /// The object is the tenure the CAS wrote (same holder, epoch and
    /// expiry, not released; a waiter's `wanted_by` edit since does not
    /// matter): it landed (S3's "applied, then timed out"), and the lease
    /// is this node's — won, as if the answer had come, adopting the
    /// object read with its tag. Taken for lost, nothing made this node
    /// adopt it until it expired: its peers read it as the holder and
    /// asked it, and it answered every op and lock request
    /// `NotHolder`/`NotOwner` (the lock waiters of `locks-blips-tight` with
    /// in-doubt lease PUTs timed out after 60 s). Anything else: not
    /// acquired, yet still in doubt — a PUT that timed out client-side can
    /// apply after the re-read answered — so the in-doubt bookkeeping runs
    /// whatever the re-read said (inert unless a later acquisition finds
    /// exactly the object the CAS wrote).
    fn acquire_cas_reread(
        &mut self,
        now: Now,
        plan: Plan,
        sent: Lease,
        result: Result<Option<(Lease, LeaseTag)>, S3Failure>,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let tenure = |l: &Lease| (l.holder, l.epoch, l.expires_unix_ms, l.released);
        match result {
            Ok(Some((cur, tag))) if tenure(&cur) == tenure(&sent) => {
                tracing::info!(
                    node = self.cfg.node_id,
                    epoch = sent.epoch,
                    "the lease CAS in doubt landed"
                );
                self.stats.acquire_cas_in_doubt_landed += 1;
                self.acquire_won(now, plan, cur, tag, replica, out);
            }
            result => {
                if let Err(e) = result {
                    tracing::warn!(node = self.cfg.node_id, error = %e.0, "lease re-read failed after a CAS in doubt");
                }
                self.note_acquire_cas_in_doubt(&plan, &sent);
                self.finish_acquire(now, false, replica, out);
            }
        }
    }

    /// An acquisition CAS writing `sent` whose outcome is unknown: what a
    /// later acquisition that finds `sent` must know about it (a kept
    /// tenure's grants, a takeover's predecessor).
    fn note_acquire_cas_in_doubt(&mut self, plan: &Plan, sent: &Lease) {
        if let Plan::Claim { prev, .. } = plan {
            self.epoch_tenure_cas_in_doubt(prev, sent);
        }
        self.note_ambiguous_takeover(plan, sent);
    }

    /// The takeover `plan` may have landed although its CAS said otherwise:
    /// the predecessor for a later acquisition that finds this node's own
    /// lease at that epoch (`LeaseState::ambiguous_claim`; inert for any
    /// other).
    fn note_ambiguous_takeover(&mut self, plan: &Plan, sent: &Lease) {
        if let Plan::Claim {
            prev,
            takeover: true,
            ..
        } = plan
        {
            if prev.holder != self.cfg.node_id {
                self.lease.ambiguous_claim = Some((sent.epoch, prev.clone()));
            }
        }
    }

    fn after_tail(
        &mut self,
        now: Now,
        then: TailThen,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        match then {
            TailThen::Recover => match self.recover_deposed(replica, out) {
                Ok(true) => self.round_renew(now, replica, out),
                Ok(false) => {}
                Err(error) => self.finish_round(now, Some(error), replica, out),
            },
            TailThen::Round => self.round_ship(now, 0, replica, out),
            TailThen::EpochProbe => {
                // S3 is reachable. The current epoch holder publishes
                // first; a previous holder keeps its promise open until it
                // has tailed that publication.
                // Plan 30 §M10's claim rule: an S3 holder whose lease the
                // epoch could not carry is the authority too, and closes
                // the epoch the same way (nobody else can: the epoch has
                // no holder to ship past `base`).
                let holds =
                    self.lease.epoch_held() || (self.lease.held.is_some() && !self.lease.lost);
                // (EC2 follow-up (d): an epoch that carries no lease has no
                // holder; any member closes it once S3 is back, and the
                // lease is then CAS's again, as before the epoch.)
                // ADR-99: a merely promised epoch may be active and carry
                // any member's lease, whatever this node knows or holds.
                if self.epoch.promised() || (!holds && self.pr.carried.is_some()) {
                    // The epoch carries another member's lease: it stays
                    // open here until that holder has taken its authority
                    // back to S3. Ask the lease object.
                    let op = self.issue_s3(S3Op::LeaseGet, S3For::Job, out);
                    self.set_phase(Phase::EpochCarrierCheck, Some(op));
                    return;
                }
                self.epoch_probe_close(out);
            }
            TailThen::Marker => {
                if self.lease.gate.is_none() {
                    // The tail deposed this node (a newer epoch's segment:
                    // the lease was taken while it retried), which voided
                    // the gate: there is no marker to ship. Finish the job
                    // like a failed marker PUT does, or it holds the slot
                    // for good and no round ever tails again (the M12
                    // coder's backup-crash seed 892).
                    match self.job.as_ref().map(|j| j.kind()) {
                        Some(JobKind::Acquire) => self.finish_acquire(now, false, replica, out),
                        _ => self.round_tail(now, replica, out),
                    }
                    return;
                }
                let attempts = self.marker_attempts;
                self.issue_marker(now, attempts, replica, out);
            }
            TailThen::Ship => {
                let attempts = self.ship_attempts;
                match self.ship_purpose {
                    ShipPurpose::Journal => match self.job.as_ref().map(|j| j.kind()) {
                        Some(JobKind::Round) => self.round_ship(now, attempts, replica, out),
                        _ => self.flush_continue(now, attempts, replica, out),
                    },
                    purpose => {
                        if !self.issue_atime_ship(now, attempts, purpose, replica, out) {
                            match purpose {
                                ShipPurpose::AtimeBeforeRelease => {
                                    self.issue_release(now, replica, out)
                                }
                                _ => self.round_publish(now, replica, out),
                            }
                        }
                    }
                }
            }
            TailThen::Takeover => {
                let Some(plan) = self.pending_plan.take() else {
                    self.finish_acquire(now, false, replica, out);
                    return;
                };
                if self.acquire_overtaken_by_epoch(now, replica, out) {
                    return;
                }
                // ADR-51: the union of the kept rows, merged now that the
                // log is at head.
                if !self.kept_install(now, replica, out) {
                    return;
                }
                // A fetch that outlasted the promise window checks again
                // before its CAS (the seals stay: they are idempotent).
                if self.bk.kept_ready.is_some()
                    && self
                        .pr
                        .check_passed_at
                        .is_some_and(|at| now.wait.since(at) > self.cfg.promise_ttl_ms as i64)
                {
                    if let Plan::Claim { prev, .. } = &plan {
                        if self.promise_check_needed(now, prev) {
                            let prev = prev.clone();
                            self.pr.check_passed_at = None;
                            self.set_phase(Phase::PromiseCheck, None);
                            self.pending_plan = Some(plan);
                            self.promise_check_begin(now, &prev, out);
                            return;
                        }
                    }
                }
                self.acquire_cas(now, plan, replica, out);
            }
            TailThen::CatchUp => {
                // Plan 30 §M2: reach the departing holder's head before
                // claiming (bounded), so the coverage rule is exact.
                let again = match self.job.as_mut().map(|j| &mut j.what) {
                    Some(What::Acquire {
                        catch_up: Some((target, attempts)),
                        ..
                    }) if self.ship.head_seq < *target && *attempts < CATCH_UP_ATTEMPTS => {
                        *attempts += 1;
                        true
                    }
                    _ => false,
                };
                if again {
                    self.issue_tail(out);
                    return;
                }
                let op = self.issue_s3(S3Op::LeaseGet, S3For::Job, out);
                self.set_phase(Phase::Get, Some(op));
            }
            TailThen::Control => {
                if let Some(Job {
                    what: What::TailToHead { control },
                    ..
                }) = self.job.take()
                {
                    self.read_tail_done(control, &Ok(ControlOk::Done), out);
                    self.debug_assert_tail_done(control, out);
                }
                self.start_next_job(now, replica, out);
            }
        }
    }

    /// The release CAS landed (its answer, or a re-read after none).
    pub(super) fn release_landed(
        &mut self,
        now: Now,
        kind: JobKind,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let epoch = self.lease.epoch().unwrap_or(0);
        if let Some((l, _)) = &self.lease.held {
            self.pr.released = Some((l.epoch, l.expires_unix_ms));
            let body = l.released_granting(!self.lk.release_unmarked);
            self.lock_keep_released_table(body, replica);
        }
        self.lease.released();
        self.drop_unexecuted_parks(now, replica, out);
        self.deleg_on_lease_gone(now, replica, out);
        self.clear_holder_epoch(replica);
        self.stats.releases += 1;
        self.inbox.holder = None;
        self.inbox.drained.clear();
        tracing::info!(node = self.cfg.node_id, epoch, "released the lease");
        match kind {
            JobKind::Round => {
                if let Some(Job {
                    what:
                        What::Round {
                            epoch_flush_release: true,
                            ..
                        },
                    ..
                }) = self.job.as_ref()
                {
                    out.push(Action::EpochFlushed);
                }
                self.finish_round(now, None, replica, out)
            }
            _ => self.finish_flush_job(now, true, replica, out),
        }
    }

    /// Plan 30 §M9: the lease went away while a renewal or release had
    /// an S3 request in flight — `apply_incoming` deposes the holder at
    /// once on a higher epoch's segment (a fast takeover's fence), which
    /// before M9 only the CAS path itself could do. A deposed node runs
    /// the recovery from here (the round's `Recover` tail, as the CAS
    /// path would); otherwise the job just ends.
    pub(super) fn lease_gone_mid_job(
        &mut self,
        now: Now,
        kind: JobKind,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        tracing::debug!(
            node = self.cfg.node_id,
            lost = self.lease.lost,
            "lease gone while its renewal or release was in flight"
        );
        if self.lease.lost && kind == JobKind::Round {
            self.set_phase(
                Phase::Tail {
                    then: TailThen::Recover,
                },
                None,
            );
            self.issue_tail(out);
            return;
        }
        match kind {
            JobKind::Round => self.finish_round(now, None, replica, out),
            _ => self.finish_flush_job(now, false, replica, out),
        }
    }

    fn job_failed(
        &mut self,
        now: Now,
        error: String,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        match self.job.as_ref().map(|j| j.kind()) {
            Some(JobKind::Round) => self.finish_round(now, Some(error), replica, out),
            Some(JobKind::Acquire) => {
                tracing::warn!(node = self.cfg.node_id, %error, "acquisition failed");
                self.finish_acquire(now, false, replica, out);
            }
            Some(JobKind::Handoff) | Some(JobKind::Flush) => {
                tracing::warn!(node = self.cfg.node_id, %error, "flush failed");
                self.finish_flush_job(now, false, replica, out);
            }
            Some(JobKind::TailToHead) => {
                if let Some(Job {
                    what: What::TailToHead { control },
                    ..
                }) = self.job.take()
                {
                    let result = Err(error);
                    self.read_tail_done(control, &result, out);
                    self.debug_assert_tail_done(control, out);
                }
                self.start_next_job(now, replica, out);
            }
            None => {}
        }
    }

    /// An acquisition's lease CAS is out, or the re-read after one that
    /// failed without an answer: the object it writes may stand in S3
    /// now, or land later (`EpochClaimView::in_doubt`).
    pub(crate) fn acquire_cas_unsettled(&self) -> bool {
        self.job
            .as_ref()
            .is_some_and(|j| matches!(j.phase, Phase::Cas { .. } | Phase::CasReread { .. }))
    }

    /// A takeover CAS for `epoch` may still land: it is out (or its re-read
    /// is), or an earlier one of this node for that epoch failed without an
    /// answer (`Lease::ambiguous_claim`). The claim mark of that epoch
    /// stands for a floor the claim may yet owe (`acquire_cas`).
    pub(crate) fn claim_unsettled_at(&self, epoch: Epoch) -> bool {
        let out = self.job.as_ref().is_some_and(|j| {
            matches!(&j.phase,
                Phase::Cas { sent, .. } | Phase::CasReread { sent, .. } if sent.epoch == epoch)
        });
        out || self
            .lease
            .ambiguous_claim
            .as_ref()
            .is_some_and(|(e, _)| *e == epoch)
    }

    /// The epoch probe's round may close the epoch: mark it probed and
    /// run the complete upload pass; `on_uploads_done` closes.
    fn epoch_probe_close(&mut self, out: &mut Vec<Action>) {
        self.pr.close_waits = None;
        if let Some(Job {
            what: What::Round { epoch_probed, .. },
            ..
        }) = self.job.as_mut()
        {
            *epoch_probed = true;
        }
        let op = self.op_id();
        self.set_phase(Phase::Upload, Some(op));
        out.push(Action::UploadDirtyChunks {
            op,
            ino: None,
            round: true,
            complete: true,
        });
    }

    /// A member of an epoch carrying another member's lease read the lease
    /// object once S3 was back. It closes the epoch only once that object
    /// is no longer the carried lease: the holder re-claimed it (its flush
    /// ships the epoch's journal under it), released it, or lost it.
    /// Until then the holder may still own the epoch's authority, and this
    /// member keeps promising nothing. (Flex-crash seed 4309: the rule was
    /// "a segment past `base`", and a member paused at the activation had
    /// a `base` below the holder's pre-outage segments; tailing those
    /// after the heal closed its epoch, it promised, and a third node took
    /// the lease over while the paused holder still held the epoch.)
    ///
    /// An earlier object of the carried holder and lease epoch is the
    /// carried lease not yet reached: the carrier claimed the latest
    /// object its re-claim CAS in doubt may have written
    /// (`Core::epoch_closed_claim`), and that CAS did not land. Nothing
    /// but the carrier's own re-claim after its close writes a later one
    /// (a holder's expiry only grows, and a CAS on the object orders its
    /// writes).
    fn epoch_carrier_checked(
        &mut self,
        object: Option<Lease>,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if let Some(l) = &object {
            self.lease.note_object(l);
        }
        if self.epoch.promised() {
            // ADR-99: only the epoch's own members say what became of it
            // (`EpochManager::resolve_promised`), not the lease object: one
            // that has moved, or was released, may be ahead of a CAS still
            // out. Except that an epoch cannot carry the lease of a node
            // outside it: that holder's needs no word from in there.
            let outside = object
                .as_ref()
                .is_some_and(|l| !l.released && !self.pr.epoch_members.contains(&l.holder));
            // (No id: the driver cannot read which epoch it is in.)
            if outside && self.pr.epoch_id.is_some() {
                self.pr.epoch_left.clone_from(&self.pr.epoch_id);
                self.epoch_probe_close(out);
            } else {
                self.epoch_probe_wait(out);
            }
            return;
        }
        let carried = self.pr.carried;
        let still_carried = match (&object, carried) {
            (Some(l), Some(c)) => !l.released && c.covers(l),
            _ => false,
        };
        // Or the carried lease is this node's own and it owes the move
        // (`owes_move`: it was releasing that lease at the activation,
        // flex-crash seed 16364): nobody holds the epoch, and its members
        // wait for this node.
        let owed = carried.is_some_and(|c| c.node == self.cfg.node_id)
            && !self.lease.epoch_held()
            && self.owes_carried_move();
        if !still_carried || owed {
            self.epoch_probe_close(out);
            return;
        }
        let _ = replica;
        if let Some(c) = carried {
            self.note_close_waits(c);
        }
        self.epoch_probe_wait(out);
    }

    /// The epoch stays open, S3 back.
    fn epoch_probe_wait(&mut self, out: &mut Vec<Action>) {
        // Still waiting for the holder — but upload this node's own
        // pending chunks now (the round stays unprobed, so
        // `on_uploads_done` closes nothing). A write this member forwarded
        // to the holder inside the epoch left its chunks enrolled here,
        // and the holder's flush waits for them (`remote_chunk_wait`)
        // before it publishes: waiting for the holder first made each
        // side wait for the other until the 60 s limit
        // (`continuation-epoch` with a carried lease). Chunks are
        // content-addressed: uploading them never needs the lease.
        let op = self.op_id();
        self.set_phase(Phase::Upload, Some(op));
        out.push(Action::UploadDirtyChunks {
            op,
            ino: None,
            round: true,
            complete: false,
        });
    }

    /// A peer answered the acquisition's `LeaseRequest`.
    pub(crate) fn on_lease_handoff(
        &mut self,
        now: Now,
        from: NodeId,
        req: OpId,
        answer: HandoffAnswer,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let waiting = self.job.as_ref().and_then(|job| match job.phase {
            Phase::LeaseRequest { req: r, epoch_mode } if r == req => Some(epoch_mode),
            _ => None,
        });
        let Some(epoch_mode) = waiting else {
            // No acquisition waits for this answer (it timed out, or ended
            // some other way). A hold answer lost this way is the signature
            // of class S: the giver's record re-offers it.
            if matches!(answer, HandoffAnswer::Hold(_)) {
                self.stats.epoch_hold_answers_dropped += 1;
            }
            return;
        };
        let (epoch, head_seq) = match answer {
            HandoffAnswer::Declined { .. } => {
                if epoch_mode {
                    self.epoch_ask_advance(from);
                }
                self.finish_acquire(now, false, replica, out);
                return;
            }
            HandoffAnswer::Hold(offer) => {
                if !epoch_mode {
                    // A hold answer to an S3 request declines.
                    self.stats.epoch_hold_offers_refused_mode += 1;
                    self.finish_acquire(now, false, replica, out);
                    return;
                }
                self.take_epoch_hold(now, from, offer, replica, out);
                return;
            }
            HandoffAnswer::Released { epoch, head_seq } => {
                if epoch_mode {
                    // The S3 handoff's answer carries no hold: refused
                    // (main adopted one on it).
                    self.stats.epoch_hold_released_refused += 1;
                    self.epoch_ask_advance(from);
                    self.finish_acquire(now, false, replica, out);
                    return;
                }
                (epoch, head_seq)
            }
        };
        // This node backed the holder that just handed it the lease: the
        // holder flushed its whole journal to the log before releasing,
        // so the backup tail is void, and its silence from now on is the
        // handoff, not a failure — sealing it (1.5 s later) only raced
        // this node's own claim.
        if self
            .bk
            .role
            .is_some_and(|r| r.holder == from && r.epoch == epoch)
        {
            tracing::debug!(
                node = self.cfg.node_id,
                holder = from,
                epoch,
                "handed the lease by the holder this node backs: backup role ends"
            );
            self.backup_role_ends(replica);
        }
        if let Some(Job {
            what: What::Acquire {
                attempts, catch_up, ..
            },
            ..
        }) = self.job.as_mut()
        {
            *attempts += 1;
            *catch_up = head_seq.map(|h| (h, 0));
        }
        // Catch up to the departing holder's head before claiming, so the
        // gate never strands a shadow whose confirming segment is merely
        // not applied yet (plan 30 §M3a), and the coverage rule is exact.
        self.set_phase(
            Phase::Tail {
                then: TailThen::CatchUp,
            },
            None,
        );
        self.issue_tail(out);
    }

    /// Plan 30 §M9: a takeover permit arrived (a sealed backup's, or the
    /// `ack=s3` silence rule's) while an acquisition waits for the silent
    /// holder's handoff answer — a wait of `handoff_request_timeout_ms`
    /// that would otherwise delay the takeover by that much. Stop waiting
    /// and re-classify now: with the permit the unexpired lease is
    /// claimable. A late answer or the request's timer find the phase
    /// gone and are ignored.
    pub(crate) fn permit_interrupts_handoff_wait(&mut self, out: &mut Vec<Action>) {
        let Some(job) = self.job.as_ref() else {
            return;
        };
        if job.kind() != JobKind::Acquire
            || !matches!(
                job.phase,
                Phase::LeaseRequest {
                    epoch_mode: false,
                    ..
                }
            )
        {
            return;
        }
        let op = self.issue_s3(S3Op::LeaseGet, S3For::Job, out);
        self.set_phase(Phase::Get, Some(op));
    }

    /// FX-5 (M3, defence): the epoch is not active and unfrozen any more, so
    /// an acquisition that waits for the epoch's hold ends. (The take
    /// refuses a late answer anyway; this frees the job slot.)
    pub(super) fn end_epoch_request(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if self.job.as_ref().is_some_and(|job| {
            matches!(
                job.phase,
                Phase::LeaseRequest {
                    epoch_mode: true,
                    ..
                }
            )
        }) {
            self.finish_acquire(now, false, replica, out);
        }
    }

    /// Take an offered transfer of the epoch hold (FX-5, rules T1 to T7; T1
    /// is the caller's). A first answer and a re-offer alike: the guard is
    /// the same, because it decides on the records, not on who sent what. A
    /// refusal ends the acquisition; the giver's record re-offers later.
    fn take_epoch_hold(
        &mut self,
        now: Now,
        from: NodeId,
        offer: HoldOffer,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let refuse = |core: &mut Self, out: &mut Vec<Action>, counter: fn(&mut Stats)| {
            counter(&mut core.stats);
            core.epoch_ask_advance(from);
            core.finish_acquire(now, false, replica, out);
        };
        // T2: only inside this node's own active, unfrozen epoch (M3).
        if !self.epoch.active || self.epoch.frozen {
            refuse(self, out, |s| s.epoch_hold_offers_refused_closed += 1);
            return;
        }
        // T3: only from a member of it.
        if !self.pr.epoch_members.contains(&from) {
            refuse(self, out, |s| s.epoch_hold_offers_refused_not_member += 1);
            return;
        }
        // T4: only the hold of the lease this epoch carries.
        if self.pr.carried != Some(offer.key) {
            refuse(self, out, |s| s.epoch_hold_offers_refused_key += 1);
            return;
        }
        // T5: only a number above the highest of this key ever taken or
        // given here. Unreadable record: declined.
        match self.pr.hold_rec.highest(offer.key) {
            None => {
                refuse(self, out, |s| s.epoch_hold_offers_refused_record += 1);
                return;
            }
            Some(highest) if offer.n <= highest => {
                refuse(self, out, |s| s.epoch_hold_offers_refused_stale += 1);
                return;
            }
            Some(_) => {}
        }
        // T6: holds nothing, can hold (not deposed, not retired), and its
        // record agrees (no involuntary end left unwritten).
        if self.lease.epoch_held() {
            refuse(self, out, |s| s.epoch_hold_offers_refused_held += 1);
            return;
        }
        if self.lease.lost || replica.lost_persisted() || self.pr.retired {
            refuse(self, out, |s| s.epoch_hold_offers_refused_unfit += 1);
            return;
        }
        if self.hold_rec_dirty() {
            refuse(self, out, |s| s.epoch_hold_offers_refused_record += 1);
            return;
        }
        // Never at or below this node's own seal, nor while it cannot be read:
        // a claimant may have been given what is journaled there.
        if !self.backup_sealed_known(replica) || self.epoch_hold_epoch_for(0) <= self.bk.sealed {
            refuse(self, out, |s| s.epoch_hold_offers_refused_unfit += 1);
            return;
        }
        // T7 (ADR-87): never under `ack=s3`: the offered hold would answer
        // from the group's copy. Refused before any record is written; the
        // giver's record stays `Given`, and this node ignores its nudges.
        if self.epoch_hold_refused_under_s3(self.epoch_hold_epoch_for(0)) {
            refuse(self, out, |_| {});
            return;
        }
        // The hold's epoch is the one this node's flush will ship under
        // (`epoch_hold_epoch_for`): the carried lease's for the carrier, the
        // next for anyone else, so what it journals and captures under the
        // hold is not stranded by its own flush gate, and the positions it
        // answers with are reached only by the flush's segments. The record
        // is written (durably) before the hold is used.
        let mine = self.epoch_hold_epoch_for(0);
        if let Err(error) = replica.note_hold_moves(mine) {
            tracing::warn!(node = self.cfg.node_id, %error, "an epoch hold could not be noted: not taken");
            refuse(self, out, |s| s.epoch_hold_take_persist_failed += 1);
            return;
        }
        if !self.persist_hold_rec(
            replica,
            HoldRecord::Held {
                key: offer.key,
                n: offer.n,
                at: mine,
            },
        ) {
            refuse(self, out, |s| s.epoch_hold_take_persist_failed += 1);
            return;
        }
        match offer.kind {
            OfferKind::Transfer => self.stats.epoch_hold_transfers_taken += 1,
            OfferKind::Reoffer => self.stats.epoch_hold_reoffers_taken += 1,
        }
        self.epoch_ask.skip_cached = None;
        self.epoch_ask.asked = None;
        // A continuation epoch's P2P-only handoff: local authority, gated
        // like a takeover (no marker: nothing ships). Plan 30 §M10: the
        // predecessor hands over only with an empty journal
        // (`give_epoch_hold`).
        if !self.adopt_epoch_hold_in_memory(now, mine, replica) {
            refuse(self, out, |_| {});
            return;
        }
        self.lease.gate = Some(PendingGate {
            epoch: mine,
            takeover: false,
            marker_shipped: true,
            drained: true,
            fast_prev: false,
            backup_tail_epoch: None,
            shippable: false,
            fence_only: false,
        });
        self.acquire_gate(now, replica, out);
    }

    pub(crate) fn on_job_peer_failed(
        &mut self,
        now: Now,
        req: OpId,
        to: NodeId,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let _ = to;
        let Some(job) = self.job.as_ref() else {
            return;
        };
        if matches!(job.phase, Phase::LeaseRequest { req: r, .. } if r == req) {
            // (An epoch-mode request that got no answer in time or failed:
            // the rotation moves on.)
            self.epoch_ask_silent(req);
            self.finish_acquire(now, false, replica, out);
        }
    }
}

/// Whether `r` is of a takeover's marker, not a journal row. (`gen` 0 only: a
/// delegation's `GroupAbandoned`, the operator's end of a generation, is
/// journaled with its cut, plan 43 C2e.)
fn is_marker_record(r: &LogRecord) -> bool {
    matches!(
        r,
        LogRecord::TailFollows { .. }
            | LogRecord::TailFollowsThrough { .. }
            | LogRecord::GroupAbandoned { gen: 0, .. }
    )
}

/// Plan 30 §M9 × §M6: an epoch marker's records — none, or the
/// announcement that this tenure re-ships its predecessor's acknowledged
/// backup tail (`LogRecord::TailFollows`), which keeps readers' older
/// observations waiting past the marker.
///
/// Plan 43 C1-3: a claim the operator made without the tail of a group no
/// member of which answered (`constellation repair abandon`) says so
/// instead: `LogRecord::GroupAbandoned`, the log's permanent record that
/// rows that group acknowledged are not re-shipped by this tenure.
///
/// Plan 43 C1-4: a takeover that carries no tail says so for the epoch it
/// took over, `TailFollowsThrough { prev_epoch, through: 0 }`: nothing of
/// that epoch's group was committed and unshipped (its lease listed no
/// backup and named no tail; a claim over a group that might hold rows
/// fetches its tail or waits, C1-3). A node that holds rows of that epoch as
/// a member copy — or comes to hold them later, a deposed holder back from a
/// crash — drops them: they were never committed.
fn marker_records(
    gate: &PendingGate,
    abandoned: Option<(Epoch, u64)>,
    tails: &[(Epoch, u64)],
    names_tail: bool,
) -> Vec<LogRecord> {
    // (`names_tail`: a re-adopted lease that still names a tail its tenure
    // re-ships. A re-adoption that lost the role it would re-ship it from
    // must not say "no tail": replicas would end the tail's generation.)
    let no_tail = (gate.takeover
        && gate.epoch >= 2
        && gate.backup_tail_epoch.is_none()
        && abandoned.is_none()
        && !names_tail)
        .then(|| LogRecord::TailFollowsThrough {
            prev_epoch: gate.epoch - 1,
            through: 0,
        });
    tails
        .iter()
        .map(|(prev_epoch, through)| LogRecord::TailFollowsThrough {
            prev_epoch: *prev_epoch,
            through: *through,
        })
        .chain(no_tail)
        .chain(
            abandoned.map(|(epoch, through_known)| LogRecord::GroupAbandoned {
                epoch,
                gen: 0,
                through_known,
            }),
        )
        .collect()
}
