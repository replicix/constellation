//! The sync task's request channel: every message the daemon's callers
//! (the FUSE adapter, the control socket, the P2P bridge, background
//! tickers) send to the authority core's driver
//! ([`crate::authority_driver`]), plus the two outcome structs they carry.
//!
//! These lived in `cli/src/fusefs.rs` until plan 31 C3: an accident of
//! history (the sync task's handle, `SyncHandle`, lived with
//! `ConstellationFs`, now `View`). They name no FUSE type; they are
//! engine-internal driver traffic, and moving them here is what lets
//! `authority_driver`, `gc`, `locks`, `prune` and `recovery` live in the
//! engine crate.

use constellation_fs_core::Ino;
use replicix_chunkfmt::ChunkHash;

/// Outcome of a `SyncRequest::Acquire` attempt (see its doc).
#[derive(Debug, Clone, Copy, Default)]
pub struct AcquireProgress {
    pub acquired: bool,
    pub holder: u64,
    pub epoch: u64,
}

impl AcquireProgress {
    pub fn busy(holder: u64, epoch: u64) -> Self {
        Self {
            acquired: false,
            holder,
            epoch,
        }
    }
}

/// Why a durability request (`Barrier`, `DrainInode`) failed, and whether
/// it is worth waiting out (plan 39: an `fsync` retries a
/// [`ErrorClass::Transient`] failure until the data is durable and
/// answers a [`ErrorClass::Permanent`] one with `EIO` at once).
#[derive(Debug, Clone)]
pub struct SyncFailure {
    pub class: ErrorClass,
    pub message: String,
}

pub use replicix_objcas::ErrorClass;

impl SyncFailure {
    /// Classified from the error's chain: content this node lost, or a
    /// local metadata-store failure, is permanent; chunks another node
    /// still has to upload are transient (plan 39b,
    /// `crate::upload::DrainShortfall`); the rest is the store's table
    /// (`replicix_objcas::classify`).
    pub fn from_error(error: &anyhow::Error) -> Self {
        let shortfall = error
            .chain()
            .find_map(|e| e.downcast_ref::<crate::upload::DrainShortfall>());
        let local = error
            .chain()
            .any(|e| e.downcast_ref::<constellation_meta::MetaError>().is_some());
        let class = if let Some(shortfall) = shortfall {
            match shortfall {
                crate::upload::DrainShortfall::Lost { .. } => ErrorClass::Permanent,
                crate::upload::DrainShortfall::AwaitingRemote { .. } => ErrorClass::Transient,
                crate::upload::DrainShortfall::ListUnread(list) if list.damaged => {
                    ErrorClass::Permanent
                }
                crate::upload::DrainShortfall::ListUnread(_) => ErrorClass::Transient,
            }
        } else if local {
            ErrorClass::Permanent
        } else {
            replicix_objcas::classify_chain(error.chain())
        };
        Self {
            class,
            message: format!("{error:#}"),
        }
    }

    /// [`Self::from_text`] for a barrier's failure text (ADR-87): the
    /// barrier's own two failures are classified by their prefix, before the
    /// generic text classifier can read an HTTP status into a rid or a store
    /// error. Not being able to read the forwarded writes is transient (the
    /// `fsync` retries); one that did not reach the bucket as acknowledged
    /// is permanent (`EIO`).
    pub fn from_barrier_text(message: impl Into<String>) -> Self {
        let message = message.into();
        let class = if message.starts_with(constellation_authority::core::BARRIER_FWD_UNREADABLE) {
            ErrorClass::Transient
        } else if message.starts_with(constellation_authority::core::BARRIER_FWD_LOST) {
            ErrorClass::Permanent
        } else {
            replicix_objcas::classify_message(&message)
        };
        Self { class, message }
    }

    /// A failure known only as text (a sync round's outcome crosses the
    /// authority core as a string).
    pub fn from_text(message: impl Into<String>) -> Self {
        let message = message.into();
        Self {
            class: replicix_objcas::classify_message(&message),
            message,
        }
    }
}

impl std::fmt::Display for SyncFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for SyncFailure {}

impl From<SyncFailure> for String {
    fn from(failure: SyncFailure) -> String {
        failure.message
    }
}

/// Plan 43 C1-3: what a member answers a `SealTail` with: whether it holds
/// the tail, whether it proved it holds nothing of the epoch (plan 46 M0.3
/// G), a batch of it, the last journal seq of its contiguous hold, and
/// where the next batch starts.
#[derive(Debug, Default)]
pub struct SealTailAnswer {
    pub held: bool,
    pub empty: bool,
    pub txs: Vec<constellation_meta::BackupTx>,
    pub through: u64,
    pub next: Option<u64>,
    /// ADR-51 (a kept request's answer).
    pub members: Vec<Vec<u64>>,
    pub sealed: Vec<(u64, u64)>,
    pub refused: u8,
    /// `PeerMsg::SealedTail::short`.
    pub short: Option<u64>,
    /// `PeerMsg::SealedTail::loose`.
    pub loose: Vec<u64>,
}

/// A delegation backup's answer to a seal: `(sealed, tail, previous roots still
/// owed)`.
/// What a backup's core answers to an append: `(acked, sealed, fresh, the
/// backup's stamp)`.
pub type BackupAppendReply = (u64, bool, bool, Option<constellation_authority::Stamp>);

pub type DelegSealAnswer = (bool, Vec<constellation_meta::DelegateTx>, Vec<u64>);

/// What the driver stamps on a registry read before it LISTs the registry
/// (`Event::Roster`): its number in the order the reads were issued (one
/// counter for every producer), the wait clock, and the `OwnLag` events the
/// driver had handed the core so far. Taken before the read, never after.
#[derive(Debug, Clone, Copy)]
pub struct RosterStamp {
    pub seq: u64,
    pub lapses: u64,
    pub issued: constellation_authority::WaitMs,
}

/// What the registry poll tells the core about the roster (ADR-50). A scan
/// that read every record is the roster; one that answered but could not
/// read every record lists what it read and says it is incomplete (the
/// epoch roster is emptied then: fail closed for epochs; the core learns of
/// the nodes that were read and treats the peer set as unknown, never as
/// empty: it would otherwise answer `Singleton` with peers linked); a scan
/// that failed altogether says nothing, so the core keeps what it knew.
pub(crate) fn roster_request(
    scan: Option<&constellation_store_s3::RegistryScan>,
    stamp: RosterStamp,
) -> Option<SyncRequest> {
    Some(SyncRequest::Roster {
        stamp,
        read: scan?.roster_read(),
    })
}

/// The views' wake-ups of the driver that carry nothing
/// ([`SyncRequest::Journaled`], [`SyncRequest::Nudge`]), at most one of each
/// queued. One per write (a delegate fast path's `Journaled`) and one per
/// sealed chunk (a `Nudge`) queued 26,000 deep on a single node holding its
/// own sticky stream (ADR-55) under `stress-ng-fs`, and a drain or a
/// `getlk` behind them waited 30-60 s.
///
/// A view sends one only when its flag was clear ([`Self::journaled_turn`],
/// [`Self::nudge_turn`]), and the driver clears the flag before it acts on
/// the request ([`Self::taken`]). Both requests only make the core look at
/// its current state (a step whose events stream the journal; a round over
/// what is pending), none carries a payload or is counted, so one wake-up
/// stands for all that were suppressed behind it: a view that finds the flag
/// set journaled (or sealed) before it looked, so the request still queued
/// is acted on after that and sees it; one that finds it clear sends a new
/// request. The flag is cleared with an acquiring swap, which pairs with
/// the sender's swap, so the state the sender left is visible to the
/// driver's step after the clear.
#[derive(Debug, Default)]
pub struct WakeCoalesce {
    journaled: std::sync::atomic::AtomicBool,
    nudge: std::sync::atomic::AtomicBool,
}

impl WakeCoalesce {
    /// Whether a [`SyncRequest::Journaled`] is to be sent now (none queued).
    #[must_use]
    pub fn journaled_turn(&self) -> bool {
        !self
            .journaled
            .swap(true, std::sync::atomic::Ordering::AcqRel)
    }

    /// Whether a [`SyncRequest::Nudge`] is to be sent now (none queued).
    #[must_use]
    pub fn nudge_turn(&self) -> bool {
        !self.nudge.swap(true, std::sync::atomic::Ordering::AcqRel)
    }

    /// The driver has taken `req` off its queue and is about to act on it:
    /// a wake-up sent from now on is queued again. Any other request does
    /// not touch the flags (a `Nudge` another sender made, outside the
    /// views, only clears early: one more request may then queue).
    pub fn taken(&self, req: &SyncRequest) {
        use std::sync::atomic::Ordering::AcqRel;
        match req {
            SyncRequest::Journaled => {
                self.journaled.swap(false, AcqRel);
            }
            SyncRequest::Nudge => {
                self.nudge.swap(false, AcqRel);
            }
            _ => {}
        }
    }

    /// Whether a `Journaled` is queued (as far as the flag knows).
    #[cfg(test)]
    pub(crate) fn journaled_queued(&self) -> bool {
        self.journaled.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Whether a `Nudge` is queued (as far as the flag knows).
    #[cfg(test)]
    pub(crate) fn nudge_queued(&self) -> bool {
        self.nudge.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// A request to the daemon's sync task — the authority core's driver
/// (`crate::authority_driver`), which turns each into a core event.
pub enum SyncRequest {
    /// Run a sync round soon; the sender does not wait.
    Nudge,
    /// One registry read for the core's roster object (M13: who the holder
    /// polls; ADR-50). `stamp` was taken before the read began. A scan that
    /// could not read every node record says so (`read.complete`) and lists
    /// what it read: the core learns of those nodes and treats the peer set
    /// as unknown, never as empty. A scan that failed altogether sends
    /// nothing.
    Roster {
        stamp: RosterStamp,
        read: constellation_store_s3::RosterRead,
    },
    /// The continuation-epoch machine changed state (the driver
    /// re-reports it to the core).
    EpochChanged,
    /// Ship everything this node can, then publish a plan 28 metadata
    /// commit and reply with `(seq, root)` — the tree a snapshot taken
    /// now retains. With `through: Some(applied)`, ship nothing first:
    /// publish a commit covering applied log position `applied` (a
    /// snapshot whose `Barrier` already shipped every row admitted
    /// before it; `TreePublisher::publish_through`).
    Publish {
        through: Option<u64>,
        reply: tokio::sync::oneshot::Sender<Result<(u64, constellation_mtree::NodeHash), String>>,
    },
    /// Upload `ino`'s chunks, then wait until every journal row admitted
    /// before this request has shipped (fsync, snapshot and clone
    /// barrier; `jobs::BarrierWait` in the core) — not for an empty
    /// journal, which a busy holder never has.
    Barrier {
        ino: Ino,
        /// ADR-87: also wait for the writes other sequencers answered this
        /// node for (`Control::Barrier::forwarded`).
        forwarded: bool,
        reply: tokio::sync::oneshot::Sender<Result<(), SyncFailure>>,
    },
    /// Upload `ino`'s pending chunks (all of them for `ino == 0`). EC2
    /// finding 1: when this node's own uploads make no progress for
    /// `chunk_handoff_after`, the chunks are handed to a peer that can
    /// reach S3 (`ChunkHandoff`), and the drain succeeds once that peer
    /// has them in S3.
    ///
    /// `fsync` (the drain of an `fsync` or an `O_SYNC` write, plan 39b;
    /// `ino != 0`): the reply is a success only once nothing of `ino` is
    /// pending here —
    /// - the durable reports this file's chunks owe
    ///   (`meta::store::remote`) are delivered before replying, each send
    ///   bounded, also after a peer handoff — so once the `fsync` returns,
    ///   the sequencer a `back` close forwarded the manifest to knows its
    ///   chunks are up; other files' reports stay in the background;
    /// - a pending chunk of `ino` neither in the cache nor in S3 fails it
    ///   permanently (`crate::upload::DrainShortfall::Lost`), never `Ok`;
    /// - rows of `ino` another node forwarded as pending (on the
    ///   sequencer) are waited for, and still missing after a slice of
    ///   the wait they fail it transiently
    ///   (`DrainShortfall::AwaitingRemote`) so the `fsync`'s retry loop
    ///   keeps waiting under plan 39's policy.
    DrainInode {
        ino: Ino,
        fsync: bool,
        reply: tokio::sync::oneshot::Sender<Result<(), SyncFailure>>,
    },
    /// EC2 finding 1: `requester` cannot reach S3 and hands us `hashes`
    /// to fetch from it and upload; `reply` is whether all are in S3.
    AcceptHandoff {
        requester: u64,
        hashes: Vec<ChunkHash>,
        reply: tokio::sync::oneshot::Sender<bool>,
    },
    /// Tail to the log head without shipping or publishing anything
    /// (plan 29 M3a: in-daemon GC's liveness-freshness gate). Never
    /// touches a lease, so it is safe from a read-only member.
    TailToHead {
        reply: tokio::sync::oneshot::Sender<Result<(), String>>,
    },
    /// Take the lease if it is free. `acquired: false` means a live
    /// foreign holder still owns it — `holder`/`epoch` are a best-effort
    /// snapshot of that holder (0/0 when unknown), letting a retrying
    /// caller tell forward progress from a genuinely stuck wait (plan 29
    /// M3c).
    Acquire {
        reply: tokio::sync::oneshot::Sender<Result<AcquireProgress, String>>,
    },
    /// A peer asked us to hand the lease over (M3.3 fast path): flush the
    /// journal to S3 and release. Replies with the epoch and last shipped
    /// seq we held, or `None` if we do not hold it or the flush failed —
    /// the requester then waits the lease out through S3.
    HandOff {
        requester: u64,
        /// `Payload::LeaseRequest::epoch_applied`.
        epoch_applied: Option<u64>,
        reply: tokio::sync::oneshot::Sender<constellation_authority::HandoffAnswer>,
    },
    /// A peer forwarded a mutation to this node as (believed) holder.
    /// The reply carries plan 30 §M6's `base` (see
    /// `constellation_authority::PeerMsg::MutateReply`).
    Mutate {
        requester: u64,
        op: Vec<u8>,
        /// Plan 30 §M2: the op's exactly-once identity, for holder-side
        /// dedup.
        rid: constellation_meta::Rid,
        /// Plan 30 §M2 GC: prune `recent` outcomes for `requester`'s
        /// current incarnation up to this seq.
        acked_through: u64,
        /// Plan 30 §M11: postcard of the requester's observed position.
        deps: Vec<u8>,
        /// Chunks the op's manifest names that are still uploading on the
        /// requester (`meta::store::remote`): enrolled before it executes.
        pending: Vec<ChunkHash>,
        /// `Payload::MutateRequest::proven_under`.
        proven_under: Option<(u64, i64)>,
        /// The log sequence the requester had applied when it sent the
        /// op (`PeerMsg::MutateRequest::applied`).
        applied: u64,
        /// Plan 30 §M14 phase 2: the op's fencing token.
        tag: constellation_meta::locks::LockTag,
        /// Plan 43 C2: a settle of `rid`, not an execution
        /// (`PeerMsg::MutateRequest::settle`).
        settle: bool,
        /// ADR-47: `PeerMsg::MutateRequest::routed_gen`.
        routed_gen: u64,
        /// ADR-47: `PeerMsg::MutateRequest::touched_gen`.
        touched_gen: u64,
        /// ADR-47: `PeerMsg::MutateRequest::inbox_ever`.
        inbox_ever: bool,
        /// ADR-76: `PeerMsg::MutateRequest::echo`.
        echo: Option<constellation_authority::Echo>,
        /// ADR-88: `PeerMsg::MutateRequest::df`.
        df: constellation_authority::DoubtFence,
        reply: tokio::sync::oneshot::Sender<crate::authority_driver::MutateReplyParts>,
    },
    /// `from` reports chunks it forwarded as pending durable in S3: ack
    /// the rows this node awaits for them (`meta::store::remote`), if this
    /// node finds so too (`crate::upload::ack_reported`).
    ChunksDurable {
        from: u64,
        hashes: Vec<ChunkHash>,
        /// The condemned pointer `from` had read before its requests.
        proven_under: Option<constellation_store_s3::PointerSeen>,
        reply: tokio::sync::oneshot::Sender<()>,
    },
    /// This node's own mutation, when the FUSE fast path could not
    /// execute it locally: the core forwards it, submits it through the
    /// holder's inbox, or takes the lease, per `policy`.
    Submit {
        op: constellation_meta::MutateOp,
        /// Plan 30 §M2: allocated once by the caller and kept across every
        /// retry this op goes through.
        rid: constellation_meta::Rid,
        policy: constellation_authority::Policy,
        /// Plan 30 §M9: a resubmission of an op the fast path executed
        /// here but could not acknowledge (the lease was lost while its
        /// acknowledgement waited for durability): in doubt from the
        /// start, resolved against `completed` by rid.
        in_doubt: bool,
        /// Plan 30 §M14 phase 2: the fencing token — the cluster-lock
        /// grants the issuing process held (empty: none).
        tag: constellation_meta::locks::LockTag,
        reply: tokio::sync::oneshot::Sender<constellation_authority::ClientReply>,
    },
    /// Plan 30 §M9: the fast path journaled a row under a durability
    /// gate; the core appends it to the backups now.
    Journaled,
    /// Plan 30 §M8: a strict open or lookup on this node needs to know
    /// how it may read (`constellation_authority::ReadAnswer`).
    ReadIndex {
        ino: Ino,
        dir: bool,
        name: Option<String>,
        /// Read-ahead wanted with the answer.
        ahead: constellation_authority::ReadAhead,
        reply: tokio::sync::oneshot::Sender<constellation_authority::ReadAnswer>,
    },
    /// Plan 30 §M8: a write the FUSE fast path executed here as the
    /// sequencer touched inodes other nodes hold read delegations on:
    /// answered once they are recalled (or outwaited).
    Recall {
        inos: Vec<Ino>,
        reply: tokio::sync::oneshot::Sender<()>,
    },
    /// Plan 30 §M11, one way: a delegate's stream batch (this node is
    /// the root). The core answers with its own `DelegateStreamAck`.
    PeerDelegateStream {
        from: u64,
        req_id: u64,
        gen: u64,
        round: u64,
        txs: Vec<constellation_meta::DelegateTx>,
        leaving: Vec<constellation_meta::locks::GrantWire>,
        leaving_barriers: Vec<(Ino, i64)>,
        released: Option<constellation_meta::locks::ReleaseNote>,
        /// ADR-88: `PeerMsg::DelegateStream::stamp`.
        stamp: Option<constellation_authority::Stamp>,
        /// `Payload::DelegateStream::proven_under`.
        proven_under: Option<(u64, i64)>,
    },
    /// Plan 30 §M11, one way: the root's acknowledgement of this
    /// delegate's stream.
    PeerDelegateStreamAck {
        from: u64,
        req_id: u64,
        gen: u64,
        round: u64,
        through: u64,
        committed: u64,
        refused: bool,
        archive_bound: bool,
        committed_on_group: u64,
    },
    /// The off-core lane sent a delegation renewal (urgent lane, ahead of
    /// its answer: [`Event::DelegRenewSentOffCore`]).
    DelegRenewSentOffCore {
        gen: u64,
        round: u64,
        to: u64,
        req_id: u64,
        sent: i64,
    },
    /// Plan 30 §M11, one way: a delegate's renewal. The core answers
    /// with its own `DelegRenewed`.
    PeerDelegRenew {
        from: u64,
        req_id: u64,
        gen: u64,
        round: u64,
        /// Phase 2b: the delegate's backup peer (0: none).
        backup: u64,
        /// Plan 30 §M14: the delegate's executed stream head, and when
        /// it sent the renewal (its clock).
        stream_head: u64,
        stream_head_at: i64,
        /// No renewal was granted to the delegate yet.
        first: bool,
        /// ADR-88: `PeerMsg::DelegRenew::stamp`.
        stamp: Option<constellation_authority::Stamp>,
    },
    /// One way: a delegate's off-core renewal (no backup, no head:
    /// `PeerMsg::DelegRenewOffCore`). The core answers with its own
    /// `DelegRenewed`.
    PeerDelegRenewOffCore {
        from: u64,
        req_id: u64,
        gen: u64,
        round: u64,
    },
    /// Plan 41 L2: the lock lane extended `renewed` of this node's own
    /// grants (urgent lane, `Event::LaneOwn`).
    LaneOwn {
        renewed: u32,
    },
    /// Plan 41 L4: the owner `from` answered the lane's renewal sent at
    /// `sent` (this node's honour clock): urgent lane, `Event::LaneRenewed`.
    LaneRenewed {
        from: u64,
        sent: i64,
        results: Vec<(
            Ino,
            constellation_meta::locks::GrantId,
            constellation_authority::LockRenewResult,
        )>,
    },
    /// The lane's renewal to `to` went unanswered: urgent lane,
    /// `Event::LaneUnanswered`.
    LaneUnanswered {
        to: u64,
    },
    /// Plan 41 R2: the root answered this delegate's renewal off its core
    /// (the RPC reply, [`Payload::DelegRenewedOffCore`]): a grant of
    /// `ttl_ms`, applied by the core as an extension only
    /// (`PeerMsg::DelegRenewedOffCore`). Urgent lane.
    PeerDelegRenewedOffCore {
        from: u64,
        req_id: u64,
        gen: u64,
        round: u64,
        ttl_ms: u64,
        /// Its receipt here, on the honour clock.
        arrived: constellation_authority::HonourMs,
    },
    /// Plan 41 R2, root: this node's P2P service extended delegate `from`'s
    /// window of `gen` off the core by `ttl_ms` ([`Event::DelegRenewAnsweredOffCore`]).
    /// Urgent lane, after the request it answers.
    DelegRenewAnsweredOffCore {
        gen: u64,
        from: u64,
        ttl_ms: u64,
    },
    /// Plan 41 D3: the root's off-core lease read for the tenure of `epoch`,
    /// sent at `sent` (honour clock), found `read`: urgent lane,
    /// `Event::RootProbed`.
    RootProbed {
        epoch: u64,
        sent: i64,
        read: constellation_authority::root_probe::LeaseRead,
    },
    /// The off-core lane's request `req_id` to `to` failed at the transport
    /// (urgent lane, behind its registration): the core takes it off its
    /// pending renewals (`Event::PeerFailed`).
    DelegRenewOffCoreFailed {
        to: u64,
        req_id: u64,
    },
    /// Plan 30 §M11, one way: the root's answer to this delegate's
    /// renewal: the ttl (0: refused) and (§M14) the root's lock grants
    /// under the subtree, the remaining lock grace on it (ms), its lock
    /// floor, its cut and the latest outwait barrier under the subtree
    /// (see `PeerMsg::DelegRenewed`).
    PeerDelegRenewed {
        from: u64,
        req_id: u64,
        gen: u64,
        round: u64,
        ttl_ms: u64,
        locks: Vec<constellation_meta::locks::GrantWire>,
        lock_grace_ms: u64,
        lock_floor: constellation_meta::Position,
        lock_cut_at: i64,
        lock_cut: Box<constellation_meta::Position>,
        lock_barrier: i64,
        lock_carry: Vec<(constellation_meta::locks::GrantId, u64)>,
        sent_at: i64,
        ends: bool,
        /// Its receipt here, on the honour clock.
        arrived: constellation_authority::HonourMs,
    },
    /// Plan 46 M1.2 step 10: the root asks this node to release subtrees of
    /// a stream it holds; the delegate answers in its stream.
    PeerReleaseRequest {
        root: u64,
        req_id: u64,
        gen: u64,
        dirs: Vec<Ino>,
        why: constellation_authority::ReleaseWhy,
    },
    /// Plan 30 §M11 phase 2b: a delegate's append to this backup;
    /// answered `(acked, sealed)`.
    PeerDelegBackupAppend {
        from: u64,
        gen: u64,
        txs: Vec<constellation_meta::DelegateTx>,
        reply: tokio::sync::oneshot::Sender<(u64, bool)>,
    },
    /// Plan 30 §M11 phase 2b: the root's seal request to this backup;
    /// answered `(sealed, tail, previous roots still owed)`.
    PeerDelegSeal {
        root: u64,
        gen: u64,
        reply: tokio::sync::oneshot::Sender<DelegSealAnswer>,
    },
    /// Plan 43 C1-3: a claimant's request to seal `epoch` and send this
    /// node's tail of it; answered `(held, txs, through, next)`.
    PeerSealTail {
        claimant: u64,
        epoch: u64,
        config_version: u64,
        from_seq: u64,
        key: replicix_objcas::RenewalKey,
        kept: bool,
        tenure: (u64, u64),
        closed_hold: bool,
        reply: tokio::sync::oneshot::Sender<SealTailAnswer>,
    },
    /// Plan 30 §M11 phase 2b: the live write designations `(dir,
    /// designee)`, after every refresh, and the names of the damaged ones;
    /// the root keeps the table in step.
    SyncDesignations {
        entries: Vec<(Ino, u64)>,
        damaged: Vec<String>,
    },
    /// Plan 30 §M11: operator controls (`constellation delegate` /
    /// `undelegate`).
    Delegate {
        dir: Ino,
        node: u64,
        sticky: bool,
        reply: tokio::sync::oneshot::Sender<Result<String, String>>,
    },
    Undelegate {
        dir: Ino,
        reply: tokio::sync::oneshot::Sender<Result<String, String>>,
    },
    /// Plan 46 M1.3 step 7: this node, as a holder, releases its sticky
    /// subtrees (`dirs` empty: all of them) by its own decision (a clean
    /// unmount, a suspension). With `wait` the reply comes once the root
    /// has appended the release row (or the core's bound runs out), else
    /// at once. The core's answer is bounded by `Deadlines::leave_wait`;
    /// [`release_sticky`] bounds the caller's wait as well.
    StickyRelease {
        dirs: Vec<Ino>,
        wait: bool,
        /// Who asked (plan 46 M1.3 step 17: status shows the reason).
        why: constellation_authority::StickyReleaseWhy,
        reply: tokio::sync::oneshot::Sender<Result<String, String>>,
    },
    /// Whether `node` is gone as far as this node can tell; the error says
    /// why it may not be ([`constellation_authority::Control::NodeGone`]).
    NodeGone {
        node: u64,
        reply: tokio::sync::oneshot::Sender<Result<String, String>>,
    },
    /// Plan 46 M1.2 step 11 ("Leave ends grants first"): before the
    /// registry retires `node`, the root ends every delegation it holds
    /// (answered once the log has).
    EndGrantsOf {
        node: u64,
        reply: tokio::sync::oneshot::Sender<Result<String, String>>,
    },
    /// Plan 30 §M8: a peer's ReadIndex, to answer as the sequencer.
    PeerReadIndex {
        requester: u64,
        ino: Ino,
        dir: bool,
        name: Option<String>,
        ahead: constellation_authority::ReadAhead,
        reply: tokio::sync::oneshot::Sender<constellation_authority::ReadIndexOutcome>,
    },
    /// Plan 30 §M8: the sequencer recalls a read delegation this node
    /// holds; answered once it is no longer honoured.
    PeerRecall {
        holder: u64,
        ino: Ino,
        grant: u64,
        reply: tokio::sync::oneshot::Sender<()>,
    },
    /// Plan 46 M1.3 step 13: the root abandons stream `gen`; answered once
    /// this node no longer honours the read delegations its holder granted.
    PeerReadVoid {
        root: u64,
        gen: u64,
        /// The holder's own void after a restart (ADR-46).
        restart: bool,
        reply: tokio::sync::oneshot::Sender<()>,
    },
    /// Plan 30 §M9: the holder streams journal transactions to this
    /// node as its backup; answered with `(acked through, sealed, fresh)`.
    PeerBackupAppend {
        holder: u64,
        epoch: u64,
        config_version: u64,
        candidacy: u64,
        from: u64,
        txs: Vec<constellation_meta::BackupTx>,
        through: u64,
        /// `(sent_ms, expires_ms, clock)` of the holder's wait clock when it
        /// built the append (what a beat carries).
        stamp: (i64, i64, u64),
        /// `(acked, sealed, fresh, the backup's stamp)`.
        reply: tokio::sync::oneshot::Sender<BackupAppendReply>,
    },
    /// Plan 37 §8: the holder this node backs is being replaced on its
    /// own state dir (`Payload::BackupHold`).
    PeerBackupHold {
        holder: u64,
        epoch: u64,
        for_ms: u64,
    },
    /// Plan 37 §8: this node, the holder, is about to be replaced on its
    /// own state dir: ask each committed backup to hold its seal watch
    /// for `for_ms`; answered with the backups that confirmed.
    HoldBackups {
        for_ms: u64,
        reply: tokio::sync::oneshot::Sender<Vec<u64>>,
    },
    /// Plan 30 §M9: backup-acked transactions streamed ahead of S3 by
    /// the holder this node follows.
    PeerStreamAhead {
        from: u64,
        epoch: u64,
        base: u64,
        txs: Vec<constellation_meta::BackupTx>,
        committed: constellation_authority::Committed,
    },
    /// Plan 46 M1.4 step 1: an epoch member holds the hold owner's
    /// journal through `through`.
    PeerStreamAheadAck {
        from: u64,
        epoch: u64,
        through: u64,
    },
    /// ADR-51: an epoch member sealed the hold owner's stream.
    PeerStreamAheadRefused {
        from: u64,
        epoch: u64,
        sealed: bool,
    },
    /// The lease holder's off-core liveness heartbeat, stamped with its
    /// arrival (this node's wait clock, ms): `Event::HolderAlive`, with the beat's number
    /// and stamps (`constellation_net::Beat`).
    PeerHolderAlive {
        holder: u64,
        epoch: u64,
        candidacy: u64,
        listed: bool,
        at_unix_ms: i64,
        beat: constellation_net::Beat,
    },
    /// Plan 30 §M10: a would-be taker asks this node for a promise anchored
    /// to the lease key it claims (plan 43 C7b); answered with `(granted,
    /// epoch_slack)`.
    PeerPromiseRequest {
        requester: u64,
        key: replicix_objcas::RenewalKey,
        reply: tokio::sync::oneshot::Sender<(bool, u32)>,
    },
    /// A peer whose lease release is in doubt asks this node for a fresh
    /// read of the lease object (`PeerMsg::LeaseProbe`); answered with what
    /// the read returned.
    PeerLeaseProbe {
        requester: u64,
        reply: tokio::sync::oneshot::Sender<constellation_authority::ProbedLease>,
    },
    /// Plan 30 §M10: `meta.json`'s `epoch_slack` as last read.
    Slack(u32),
    /// Plan 30 §M10: this node's registry record is retired.
    Retired,
    /// A peer's gossip says segment `seq` landed (plan 30 §M7: a hint
    /// with no payload). The core tails now unless its log stream from
    /// the holder delivers it.
    SegmentHint {
        seq: u64,
        epoch: u64,
    },
    /// Plan 30 §M7: a peer subscribes to this node's log stream. The
    /// driver hands it to the core and writes whatever the core streams
    /// to `requester` into `sink` (bounded: a subscriber that falls
    /// behind is dropped back to S3 tailing).
    LogSubscribe {
        requester: u64,
        req: u64,
        from: u64,
        sink: tokio::sync::mpsc::Sender<constellation_net::LogEvent>,
        /// Segment bytes queued in `sink` and not yet taken by the stream
        /// writer (the driver adds, the writer's relay subtracts).
        queued_bytes: std::sync::Arc<std::sync::atomic::AtomicU64>,
        /// ADR-88: `PeerMsg::LogSubscribe::stamp`.
        stamp: Option<constellation_authority::Stamp>,
    },
    ClaimOffer {
        epoch: u64,
    },
    /// Run the deposition recovery now (the control API, or automatically
    /// after mounting a persisted deposed state dir).
    Reintegrate(tokio::sync::oneshot::Sender<Result<String, String>>),
    /// Plan 43 C1-3 and plan 46 M1.3 step 13, `repair abandon`: let the lease
    /// claim that waits for an epoch's tail go on without it, or end the
    /// streams of a generation or a node at the root's cursor.
    Abandon {
        target: constellation_authority::AbandonTarget,
        /// Even though a delegate or a strict member was heard from within
        /// `delegation_ttl_ms` (`--force`).
        force: bool,
        reply: tokio::sync::oneshot::Sender<Result<String, String>>,
    },
    /// `repair drop-held` (plan 46 M0.2 review): run by the core, which
    /// knows which answers of the dropped rows are still parked.
    DropHeld {
        ino: Ino,
        remote: bool,
        /// The time the copies carry in their names, in seconds.
        at_unix: i64,
        /// What was looked at before.
        seen: constellation_meta::DropPreview,
        /// What the node's open write sessions of `ino` name
        /// (`Engine::live_write_sessions`).
        sessions: constellation_meta::LiveSessions,
        reply: tokio::sync::oneshot::Sender<Result<constellation_meta::DroppedHeld, String>>,
    },
    /// Permanently leave the cluster (self). Flushes, tombstones the
    /// registry record, marks the state dir spent, then the caller
    /// unmounts.
    Leave {
        force: bool,
        reply: tokio::sync::oneshot::Sender<Result<String, String>>,
    },
    /// Plan 30 §M14: a local lock on `ino` needs a cross-node grant in
    /// `mode` (`Control::Lock`); `blocking` waits at the owner.
    Lock {
        ino: Ino,
        mode: constellation_meta::locks::LockMode,
        blocking: bool,
        /// How long the application has waited for this lock call so far.
        waited_ms: u64,
        reply: tokio::sync::oneshot::Sender<constellation_authority::LockAnswer>,
    },
    /// Plan 30 §M14: the last local lock under a recalled grant on `ino`
    /// left; the core releases the grant (nobody waits).
    LockIdle {
        ino: Ino,
    },
    /// Plan 30 §M14 phase 2: the last tagged mutation in flight under
    /// `ino`'s recalled grant was answered; a release waiting for it goes
    /// on now.
    LockReleaseWake {
        ino: Ino,
    },
    /// Plan 30 §M14: `getlk` — does another node hold a conflicting
    /// grant?
    LockTest {
        ino: Ino,
        mode: constellation_meta::locks::LockMode,
        reply: tokio::sync::oneshot::Sender<constellation_authority::LockTestAnswer>,
    },
    /// Plan 30 §M14: a peer's lock request, to answer as the owning
    /// sequencer.
    PeerLockRequest {
        requester: u64,
        ino: Ino,
        mode: constellation_meta::locks::LockMode,
        blocking: bool,
        /// The requester's clock when it sent (echoed in a push).
        sent: i64,
        /// The id of the clock `sent` is a reading of.
        clock: u64,
        incarnation: u32,
        /// How long its application has waited (a duration).
        waited_ms: u64,
        reply: tokio::sync::oneshot::Sender<constellation_authority::LockOutcome>,
    },
    /// Plan 30 §M14: the owner recalls a grant this node holds; answered
    /// on receipt.
    PeerLockRecall {
        owner: u64,
        ino: Ino,
        grant: constellation_meta::locks::GrantId,
        reply: tokio::sync::oneshot::Sender<bool>,
    },
    /// Plan 30 §M14: a holder renews its grants at this node.
    PeerLockRenew {
        from: u64,
        entries: Vec<constellation_authority::LockRenewEntry>,
        /// `(clock id, honour reading)` of the holder when it sent.
        sent: (u64, i64),
        reply: tokio::sync::oneshot::Sender<
            Vec<(
                Ino,
                constellation_meta::locks::GrantId,
                constellation_authority::LockRenewResult,
            )>,
        >,
    },
    /// The owner's answer to this node's own lock renewal `req_id` sent
    /// to `to` (`None`: none came; `outage` as in `Event::PeerFailed`).
    /// The driver's renewal RPC puts it on the urgent lane, as the
    /// renewal was at the owner: a grant renewed late here lapses all
    /// the same.
    LockRenewAnswered {
        to: u64,
        req_id: u64,
        results: Option<
            Vec<(
                Ino,
                constellation_meta::locks::GrantId,
                constellation_authority::LockRenewResult,
            )>,
        >,
        outage: bool,
    },
    /// Plan 30 §M14: a peer's `getlk`, to answer as the owner.
    PeerLockTest {
        requester: u64,
        ino: Ino,
        mode: constellation_meta::locks::LockMode,
        reply: tokio::sync::oneshot::Sender<constellation_authority::LockTestOutcome>,
    },
    /// Plan 30 §M14, one way: the owner pushed a parked request's grant.
    PeerLockGranted {
        from: u64,
        ino: Ino,
        sent: i64,
        outcome: constellation_authority::LockOutcome,
        clock: u64,
    },
    /// ReleaseCut round 8, one way: the root took `gen` on and now takes
    /// this delegate's stream.
    PeerDelegateStreamResume {
        from: u64,
        gen: u64,
    },
    /// One way: a peer no longer waits for `ino` in the modes named.
    PeerLockCancel {
        from: u64,
        ino: Ino,
        exclusive: bool,
        shared: bool,
        upto: i64,
    },
    /// Plan 30 §M14, one way: a holder released a grant.
    PeerLockReleased {
        from: u64,
        ino: Ino,
        grant: constellation_meta::locks::GrantId,
        /// The releaser's frontier (`PeerMsg::LockReleased::position`).
        position: constellation_meta::Position,
    },
    /// Plan 30 §M14, one way: the holder's grant table (this node backs
    /// it up).
    PeerLockMirror {
        from: u64,
        ver: u64,
        grants: Vec<constellation_meta::locks::GrantWire>,
        floor: constellation_meta::Position,
        final_for: Option<constellation_authority::LeaseKey>,
    },
    /// FX-5, one way: `from` gave the epoch hold of the carried lease `key`
    /// as transfer `n` to this node and holds nothing.
    PeerEpochHoldNudge {
        from: u64,
        key: constellation_authority::Carrier,
        n: constellation_authority::XferNo,
    },
    /// Final flush + release on unmount; the core stops afterwards.
    Shutdown {
        reply: tokio::sync::oneshot::Sender<Result<(), String>>,
    },
    /// Plan 31 C8: how this node may take write authority from now on
    /// (`constellation_authority::AuthorityMode`: the profile's
    /// `LeaseMode::ForwardOnly`, and a host suspension).
    Authority {
        forward_only: bool,
        suspended: bool,
        reply: tokio::sync::oneshot::Sender<Result<(), String>>,
    },
    /// Plan 31 C8: a suspension's flush — every pending chunk up, the
    /// journal shipped, a commit published if the holder, the lease
    /// released — without stopping (`Control::Flush`, as `leave` uses).
    Flush {
        reply: tokio::sync::oneshot::Sender<Result<(), String>>,
    },
}

#[cfg(test)]
mod wake_coalesce_tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;
    use tokio::sync::mpsc;

    /// What a view does after it journaled a row: the wake-up, if it is its
    /// turn. Whether it was sent.
    fn view_wakes(wake: &WakeCoalesce, tx: &mpsc::UnboundedSender<SyncRequest>) -> bool {
        if wake.journaled_turn() {
            tx.send(SyncRequest::Journaled).unwrap();
            true
        } else {
            false
        }
    }

    /// A burst of wake-ups queues one; the driver taking it opens the next.
    #[test]
    fn a_burst_of_wakeups_queues_one_until_the_driver_takes_it() {
        let wake = WakeCoalesce::default();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let sent = (0..1000).filter(|_| view_wakes(&wake, &tx)).count();
        assert_eq!(sent, 1);
        assert_eq!(rx.len(), 1);
        // The other kind has its own flag.
        assert!(wake.nudge_turn() && !wake.nudge_turn());
        // The driver takes the `Journaled` (and acts): the next one queues.
        let req = rx.try_recv().unwrap();
        wake.taken(&req);
        assert!(!wake.journaled_queued() && wake.nudge_queued());
        assert!(view_wakes(&wake, &tx));
        assert!(!view_wakes(&wake, &tx));
        assert_eq!(rx.len(), 1);
        // A request that is not a wake-up leaves the flags as they are.
        let (reply, _) = tokio::sync::oneshot::channel();
        wake.taken(&SyncRequest::Flush { reply });
        assert!(wake.journaled_queued() && wake.nudge_queued());
    }

    /// The race the order of the driver's two steps decides: a view journals
    /// a row after the driver took the wake-up and before it cleared the
    /// flag. Its wake-up is not sent (the flag is still set), so the row
    /// must be visible to what the driver does after the clear. (A driver
    /// that cleared the flag after acting would leave the row unseen until
    /// the next write.)
    #[test]
    fn a_wakeup_that_races_with_the_clear_is_not_lost() {
        let wake = WakeCoalesce::default();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let rows = AtomicU64::new(0);
        // A first row and its wake-up.
        rows.fetch_add(1, Ordering::Release);
        assert!(view_wakes(&wake, &tx));
        // The driver took it off the queue ...
        let req = rx.try_recv().unwrap();
        // ... and a second row is journaled before it clears the flag: no
        // wake-up is sent for it.
        rows.fetch_add(1, Ordering::Release);
        assert!(!view_wakes(&wake, &tx));
        assert!(rx.try_recv().is_err());
        // The driver clears the flag, then acts over the state as it is: it
        // streams both rows.
        wake.taken(&req);
        assert_eq!(rows.load(Ordering::Acquire), 2, "a row went unseen");
        // And a row journaled after the clear is woken for again.
        rows.fetch_add(1, Ordering::Release);
        assert!(view_wakes(&wake, &tx));
    }

    /// The same, with real threads: writers journal and wake as fast as they
    /// can while a driver takes, clears and acts. Once the writers are done
    /// and the driver has drained its queue, what it last saw is every row.
    #[test]
    fn a_driver_that_clears_before_acting_ends_up_seeing_every_row() {
        const WRITERS: u64 = 4;
        const ROWS: u64 = 20_000;
        for _ in 0..20 {
            let wake = Arc::new(WakeCoalesce::default());
            let rows = Arc::new(AtomicU64::new(0));
            let (tx, mut rx) = mpsc::unbounded_channel::<SyncRequest>();
            let writers: Vec<_> = (0..WRITERS)
                .map(|_| {
                    let (wake, rows, tx) = (wake.clone(), rows.clone(), tx.clone());
                    std::thread::spawn(move || {
                        for _ in 0..ROWS {
                            rows.fetch_add(1, Ordering::Release);
                            view_wakes(&wake, &tx);
                        }
                    })
                })
                .collect();
            drop(tx);
            let driver = {
                let (wake, rows) = (wake.clone(), rows.clone());
                std::thread::spawn(move || {
                    let mut seen = 0;
                    // Ends when every sender is gone and the queue is empty.
                    while let Some(req) = rx.blocking_recv() {
                        wake.taken(&req);
                        seen = rows.load(Ordering::Acquire);
                    }
                    seen
                })
            };
            for w in writers {
                w.join().unwrap();
            }
            assert_eq!(driver.join().unwrap(), WRITERS * ROWS, "a wake-up was lost");
        }
    }
}

#[cfg(test)]
mod roster_request_tests {
    use super::*;
    use object_store::memory::InMemory;
    use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
    use std::sync::Arc;

    fn stamp() -> RosterStamp {
        RosterStamp {
            seq: 7,
            lapses: 2,
            issued: constellation_authority::WaitMs(1),
        }
    }

    async fn store_with_two_nodes() -> Arc<dyn ObjectStore> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        constellation_store_s3::claim_node_id(store.clone())
            .await
            .unwrap();
        constellation_store_s3::claim_node_id(store.clone())
            .await
            .unwrap();
        store
    }

    /// The core's roster of an incomplete scan lists the nodes the scan read
    /// (ADR-50, F1): the epoch roster is emptied by the same scan, which the
    /// core's roster must not follow.
    #[tokio::test]
    async fn the_core_roster_of_an_incomplete_scan_is_not_empty() {
        let store = store_with_two_nodes().await;
        store
            .put(
                &object_store::path::Path::from("nodes/00000063.json"),
                PutPayload::from(b"{ truncated".to_vec()),
            )
            .await
            .unwrap();
        let scan = constellation_store_s3::registry_scan(store.as_ref())
            .await
            .unwrap();
        assert!(scan.roster().is_err(), "the epochs' view fails closed");
        let Some(SyncRequest::Roster { stamp: s, read }) = roster_request(Some(&scan), stamp())
        else {
            panic!("an incomplete scan still tells the core what it read");
        };
        assert_eq!((s.seq, s.lapses), (7, 2));
        assert_eq!(read.write_eligible, vec![1, 2]);
        assert!(!read.complete);
    }

    /// A scan that failed altogether sends nothing (not an empty roster); a
    /// complete one sends its roster.
    #[tokio::test]
    async fn a_failed_scan_sends_nothing_and_a_complete_one_sends_its_roster() {
        assert!(roster_request(None, stamp()).is_none());
        let empty = constellation_store_s3::RegistryScan::default();
        assert!(matches!(
            roster_request(Some(&empty), stamp()),
            Some(SyncRequest::Roster { read, .. })
                if read.complete && read.write_eligible.is_empty()
        ));
        let store = store_with_two_nodes().await;
        let scan = constellation_store_s3::registry_scan(store.as_ref())
            .await
            .unwrap();
        assert!(matches!(
            roster_request(Some(&scan), stamp()),
            Some(SyncRequest::Roster { read, .. })
                if read.complete && read.write_eligible == [1, 2]
        ));
    }
}

/// Plan 46 M1.3 step 7: release every sticky subtree this node holds and
/// wait for the root to take the rows, for at most `cap` (the lifecycle's
/// own remaining time, and `Deadlines::leave_wait` at most): a holder that
/// cannot reach the root must never hang an unmount or a suspension. The
/// rows of an undrained remainder stay final and stream on return.
pub(crate) async fn release_sticky(
    tx: &tokio::sync::mpsc::UnboundedSender<SyncRequest>,
    cap: std::time::Duration,
    why: constellation_authority::StickyReleaseWhy,
) -> Result<String, String> {
    let (reply, receive) = tokio::sync::oneshot::channel();
    tx.send(SyncRequest::StickyRelease {
        dirs: Vec::new(),
        wait: true,
        why,
        reply,
    })
    .map_err(|_| "the sync task is not running".to_string())?;
    match tokio::time::timeout(cap, receive).await {
        Ok(Ok(result)) => result,
        Ok(Err(_)) => Err("the sync task stopped".into()),
        Err(_) => Err(format!("not released within {cap:?}")),
    }
}

#[cfg(test)]
mod sticky_release_tests {
    use super::*;
    use constellation_authority::StickyReleaseWhy;
    use std::time::Duration;

    /// An unmount's (and a suspension's) release asks for every sticky
    /// subtree, with the wait, and returns the core's answer.
    #[tokio::test]
    async fn the_release_asks_for_all_subtrees_and_waits() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let asked = tokio::spawn(async move {
            match rx.recv().await {
                Some(SyncRequest::StickyRelease {
                    dirs,
                    wait,
                    why,
                    reply,
                }) => {
                    let _ = reply.send(Ok("released".into()));
                    Some((dirs, wait, why))
                }
                _ => None,
            }
        });
        let done = release_sticky(&tx, Duration::from_secs(5), StickyReleaseWhy::Unmount).await;
        assert_eq!(done, Ok("released".to_string()));
        assert_eq!(
            asked.await.unwrap(),
            Some((Vec::new(), true, StickyReleaseWhy::Unmount))
        );
    }

    /// Plan 46 M1.3 step 17: the trigger reaches the core as asked (an
    /// unmount's and a suspension's release are told apart in status).
    #[tokio::test]
    async fn the_release_carries_its_trigger() {
        for why in [StickyReleaseWhy::Unmount, StickyReleaseWhy::Suspend] {
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let asked = tokio::spawn(async move {
                match rx.recv().await {
                    Some(SyncRequest::StickyRelease { why, reply, .. }) => {
                        let _ = reply.send(Ok(String::new()));
                        Some(why)
                    }
                    _ => None,
                }
            });
            let _ = release_sticky(&tx, Duration::from_secs(5), why).await;
            assert_eq!(asked.await.unwrap(), Some(why));
        }
    }

    /// A root that does not answer never hangs the caller past its bound.
    #[tokio::test]
    async fn the_release_is_bounded_when_the_root_does_not_answer() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let keep = tokio::spawn(async move {
            let held = rx.recv().await;
            tokio::time::sleep(Duration::from_secs(30)).await;
            drop(held);
        });
        let started = std::time::Instant::now();
        let done = release_sticky(&tx, Duration::from_millis(100), StickyReleaseWhy::Unmount).await;
        assert!(done.is_err(), "{done:?}");
        assert!(started.elapsed() < Duration::from_secs(5));
        keep.abort();
    }

    /// With no sync task the release fails at once.
    #[tokio::test]
    async fn the_release_fails_at_once_without_a_sync_task() {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        drop(rx);
        assert!(
            release_sticky(&tx, Duration::from_secs(5), StickyReleaseWhy::Unmount)
                .await
                .is_err()
        );
    }
}
