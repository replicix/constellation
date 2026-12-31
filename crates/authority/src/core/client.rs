//! A local client op from `Event::Submit` to `Action::Reply`: the local
//! fast path, the forward with its same-rid retries and one redirect,
//! M13's inbox when there is no P2P path, the lease path with its in-doubt
//! resolution, the read-your-refusal wait and the deadline (what
//! `view::View::mutate_op_rebasable` + `node_runtime::dispatch_forward` +
//! `forward::request_mutate_with` + `inbox::forward_via_inbox` did).
//!
//! A stranded op's replay (`recovery::drain_pending_replays`) rides the
//! same machine under `Origin::Replay`: it reaches the holder the same way
//! and gets the same retries, but its outcome goes to the replay drain,
//! never to a client.

use super::backup::{is_answer, EmissionHold, EmissionPath};
use super::delegate::HOLDER_LOST;
use super::holder::{Fence, TOUCHED_UNKNOWN};
use super::{ack_counter, Core, S3For, Timer};
use crate::action::{Action, AnswerSource, ClientReply, S3Op};
use crate::event::{PeerMsg, Policy, S3Result};
use crate::ids::{Epoch, HonourMs, NodeId, Now, OpId, WaitMs};
use crate::replica::Replica;
use constellation_fs_core::Ino;
use constellation_meta::delegation::Ownership;
use constellation_meta::locks::LockTag;
use constellation_meta::{
    CompletedOutcome, HintInstall, HoldKind, KeySet, LogRecord, MetaError, MutateOp, MutateOutcome,
    OwnChunks, Position, Rid, ShadowInstall, StrandedOp, Streams, TouchSet, WideDeps, WideStep,
};
use constellation_types::Code;
use std::collections::{BTreeMap, BTreeSet};

/// What an operator is told beside "start the node": one that was replaced could take
/// the lease over without changes that were confirmed in its name.
const NOT_REPLACED: &str = "Don't start a node that was replaced by a newer one: see \"Do not \
                            start a replaced node again\" in durability-and-failover.md";

/// How many `InDoubt` rids the core remembers for their resubmission. A rid
/// evicted past this bound is resubmitted with an unknown send history
/// (`TOUCHED_UNKNOWN`, ADR-47), which only ever holds a refusal; the same
/// eviction already allows a second execution of an ordinary in-doubt rid.
pub(super) const MAX_IN_DOUBT_RIDS: usize = 10_000;

/// Who submitted the op and therefore where its outcome goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Origin {
    Client,
    /// A queued stranded op (`pending_replay` row `queue_seq`).
    Replay {
        queue_seq: u64,
        /// Plan 30 §M11: the delegate-stream rows the stranded
        /// transaction was ordered after (`StrandedOp::deps`).
        deps: Streams,
    },
}

/// Late-landing F1: a settle's withdrawal of the rid's inbox batches. The
/// tombstones are written one at a time alongside the settle, which leaves at
/// once, after a freshness bound (`Deadlines::inbox_read_fresh`); only the
/// unsettled `EIO` and the inbox route wait for them.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SettleWithdraw {
    /// The batch whose tombstone is being written.
    pub in_flight: constellation_store_s3::inbox::InboxKey,
    /// `T_d` plus a settle window: a tombstone not acknowledged by then is
    /// given up on (`settle_withdraw_gave_up`).
    pub deadline: WaitMs,
    /// `T0`, when the last tombstone was acknowledged. No unsettled `EIO`
    /// before `T0` plus a settle window.
    pub acked_at: Option<WaitMs>,
    /// The retry of a failed tombstone, or else the timer at `deadline`.
    pub retry: Option<crate::ids::TimerId>,
    /// The settle's route reached the inbox (the epoch of the holder it
    /// learned, and the holder) and waits for the last acknowledgement.
    pub route_waiting: Option<(Epoch, NodeId)>,
    /// The first tombstone has been issued (`Deadlines::inbox_read_fresh`
    /// after `T_d`, unless the forward's was in flight already).
    pub started: bool,
    /// ADR-80: an answer to one of this withdrawal's PUTs came. With a PUT
    /// still outstanding, the witness that it wrote or adopted one before
    /// it gave up (`settle_withdraw_gave_up`). A debug witness only: read by
    /// that `debug_assert!` and by nothing that decides behaviour.
    pub answered: bool,
}

impl SettleWithdraw {
    pub(crate) fn unacked(&self) -> bool {
        self.acked_at.is_none()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Phase {
    /// Behind an earlier op of this node that touches a common inode
    /// (plan 29 M5's `KeyGate`): issued only once that op's outcome has
    /// landed here, so two replies can never install out of order.
    Gated,
    /// Reading the lease object to learn the holder.
    LearnHolder,
    /// Forwarded to `holder`; waiting for the reply or the timeout.
    Forwarded { req: OpId, holder: NodeId },
    /// Between two forward attempts.
    Backoff,
    /// M13: queued for the submitter's next batch under `epoch`.
    InboxQueued { epoch: Epoch },
    /// M13: durable in the holder's inbox; the outcome arrives through
    /// the log.
    InboxWaiting { epoch: Epoch },
    /// M13: the op left the inbox path with its batch still durable and
    /// is about to be forwarded to `holder`; the batch is being deleted
    /// first, so no later takeover drain can execute it a second time
    /// (a P2P refusal leaves no `completed` witness to dedup against).
    InboxWithdraw { holder: NodeId, gen: u64 },
    /// Waiting for the acquire job to give this node the lease.
    WaitingLease,
    /// The acquire job answered busy; retrying after a backoff.
    AcquireRetry,
    /// Accepted by the holder on a base this replica has not applied
    /// (`PeerMsg::MutateReply::base`): the records arrive through the
    /// log; answered when the rid's completion is applied. `position` is
    /// the reply's (plan 30 §M6), raised into `observed` then.
    AwaitingLog { epoch: Epoch, position: Position },
    /// Plan 30 §M8: executed here as the sequencer; the reply waits for
    /// read delegations on what it touched to be recalled.
    Recalling,
}

/// The externally visible phase, for tests and `status`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientPhase {
    Gated,
    LearnHolder,
    Forwarded,
    Backoff,
    InboxQueued,
    InboxWaiting,
    InboxWithdraw,
    WaitingLease,
    AcquireRetry,
    AwaitingLog,
    Recalling,
    /// Plan 43 C2 (§5.3 item 5): its own attempts reached their deadline;
    /// a settle of its rid is on its way (whatever route it takes).
    Settling,
}

/// ADR-77: where the root's own parked op stands against its holder.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LocalTwin {
    No,
    Unlinked,
    Linked,
}

/// What bounds a settle's second deadline (`Core::client_deadline_until`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SettleUntil {
    /// A settle window from now, or the client's deadline when that is later
    /// (the ordinary deadline).
    Deadline,
    /// A settle window from now, no later than the client's deadline when it
    /// is still ahead: the early S3-less deadline.
    S3Less,
    /// A settle window from now, whatever the client's deadline: a sent op
    /// in an epoch that refuses writes (ADR-58 C2).
    Window,
}

/// What an op's sends to a possible sequencer say about running it on this
/// node under a delegation of its keys (ADR-54/55).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum Sent {
    /// Never sent (or into an inbox): nothing ran elsewhere.
    #[default]
    Never,
    /// Sent to a holder at least once: it may have taken effect there. A
    /// delegation of its keys does not run it, and a settle does not decide
    /// it here (the delegate's copy of the row would be skipped by the root,
    /// which has the rid completed, and never retired).
    MayHaveRun,
    /// The sequencer's last answer was a `Held` saying the op is this node's
    /// own to run and that it has not run it (`MutateOutcome::Held::yours`).
    SequencerSaysMine,
}

/// TFIX R2: how many timed-out forwards of one settle stay mapped. A settle
/// retries about once per forward timeout over its window, and the root's
/// late answers it can still use come from its last few requests; the bound
/// keeps `by_req` at most this much larger per in-flight settle.
pub const MAX_LATE_REQS: usize = 4;

/// A settle whose root keeps naming a designee this node cannot reach asks
/// the root again; every this many rounds it follows the redirect instead,
/// in case the node's view of the link is stale (the follow spends the
/// redirect budget, so a designee that is cut for good ends on the lease
/// path).
const SETTLE_UNREACHED_PROBE_EVERY: u32 = 4;
// (The driver caps the open RPCs per peer at the same number, the core the kept
// requests per op: under one slow root with many settles most kept requests
// have no open RPC left. Harmless: they are never answered and are unmapped
// at the end of the op.)

/// TFIX R2: a settle's forward that timed out: its request and the node it
/// was sent to (only that node's answer to it is adopted).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LateReq {
    pub req: OpId,
    pub to: NodeId,
}

/// ADR-87: where an op that heard "alive, nothing ran, ask again"
/// (`MutateOutcome::AwaitingArchive`) or "decided, waits for the archive"
/// (`HoldKind::Archive`) keeps asking.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ArchiveWait {
    /// The node that said it.
    pub(crate) node: NodeId,
    /// The generation it routes the op's keys by (0: the root's epoch hold).
    pub(crate) gen: u64,
    /// When it was last heard (the wait clock).
    pub(crate) heard: WaitMs,
    /// When this node was first heard for this wait: the start of the span
    /// within which a stale wait may be revived (`archive_wait_revives`).
    pub(crate) since: WaitMs,
    /// `Held { Archive }`: the op ran there.
    pub(crate) decided: bool,
    /// The sends since: the probe alternation.
    pub(crate) sends: u32,
}

/// ADR-78: a node that answered a settle's routed-0 ask `NotHolder` (see
/// `ClientOp::not_root`).
#[derive(Debug, Clone, Copy)]
pub(crate) struct NotRoot {
    pub node: NodeId,
    /// Its latest such answer.
    pub at: WaitMs,
    /// Where its unbroken run of `NotHolder { 0 }` answers began (a gap of
    /// two forward timeouts or any other answer breaks the run).
    pub since: WaitMs,
    /// It named another node as the holder: proof it is not the root, not a
    /// takeover's answer.
    pub names_other: bool,
}

#[derive(Debug)]
pub(crate) struct ClientOp {
    pub op: MutateOp,
    pub origin: Origin,
    pub policy: Policy,
    pub phase: Phase,
    /// Submission order, for the gate.
    pub order: u64,
    /// The inodes the op reads or writes (`forward::conflict_keys`).
    pub keys: TouchSet,
    pub attempts: u32,
    /// `NotHolder` redirects followed (plan 30 §M11: two, since a
    /// delegate's names the root and the root's a delegate).
    pub redirected: u32,
    /// ADR-58 follow-up: the nodes this settle has asked in a frozen epoch
    /// (`settle_ask_frozen`), cleared when every candidate has been asked.
    pub frozen_asked: Vec<NodeId>,
    /// ADR-58 follow-up: a settle forward was in flight at the second
    /// deadline and got its one forward-timeout grace.
    pub forward_grace: bool,
    /// ADR-58 follow-up: a probe in flight to an extra peer beside the
    /// main candidate's forward: its request, the node, when it was sent.
    pub probe: Option<(OpId, NodeId, WaitMs)>,
    /// Extra peers already probed in this rotation, and those that did not
    /// answer a probe within a forward timeout (not probed again).
    pub probed: Vec<NodeId>,
    pub probe_dead: Vec<NodeId>,
    /// Whether the probe in flight (`probe`) was sent with `settle` set.
    pub probe_settle: bool,
    /// ADR-78: the probe in flight is the tick's (its answers that are not an
    /// outcome are only heard, so the op stays in its lease-ish phase).
    pub probe_tick: bool,
    /// ADR-78: the node a tick probe's `NotHolder { h }` named, or that
    /// answered it `Held`: the next ask of the rotation's or the root's tick
    /// goes there first (when reachable); a held settle's tick ignores it.
    pub ask_hint: Option<NodeId>,
    /// ADR-78: the nodes that answered the settle's routed-0 ask
    /// `NotHolder` (a stale cached or held-by node, not the root now) and
    /// when. The tick does not take one for the root for a forward timeout,
    /// unless it is the only one reached (a held settle's). The epoch's
    /// carrier is denied only for an answer naming another node, or once its
    /// `NotHolder { 0 }` (what a takeover answers) has gone on for a forward
    /// timeout: then it is asked once per forward timeout, the rotation
    /// between.
    pub not_root: Vec<NotRoot>,
    /// ADR-78: the settle-ask tick of a settle waiting on the lease path.
    pub ask_timer: Option<crate::ids::TimerId>,
    /// ADR-78: when the tick last probed a node (a re-entry never probes
    /// sooner than the tick's delay after it).
    pub last_settle_ask: Option<WaitMs>,
    /// ADR-78: the nodes the tick has probed in this rotation (every one once
    /// before any again).
    pub settle_asked: Vec<NodeId>,
    /// ADR-78: the probes sent since the settle last left the lease path;
    /// the tick's delay grows with it, up to a forward timeout.
    pub ask_k: u32,
    /// TFIX R2: the request of the forward in flight, if it was sent with
    /// `settle` set (the only requests whose late answer is adopted).
    pub fwd_settle: Option<OpId>,
    /// TFIX R2: forwards of this settle that timed out and whose request
    /// stays mapped to it, oldest first (at most [`MAX_LATE_REQS`]).
    pub late_reqs: Vec<LateReq>,
    /// W2hang: the epoch under which `resolve_moot_waits` last resolved this
    /// op (it may have gone straight back to `Backoff`). Its own back-off timer drives it from there: a
    /// settle that went back to `Backoff` (asked again, waiting for the
    /// sequencer's row or its own stream) is not resolved again by every
    /// event of the epoch.
    pub moot_backoff_epoch: Option<Epoch>,
    /// ADR-58 follow-up: when this settle first asked a node in a frozen
    /// epoch (the latency of the answer it gets is measured from here).
    pub frozen_since: Option<WaitMs>,
    /// A non-stealable holder's refusal was held back for this op (it was
    /// sent on, so it may have run): its in-doubt end is I4's exception for
    /// an unreachable non-stealable holder (`unsettled_nonstealable_holder`).
    pub designation_held: bool,
    /// ADR-77: forwards of this op routed by a generation (a holder's, a
    /// stealable delegate's too: any of them may have run it), or offered to
    /// one of this node's own, not yet answered `Stale` or `Fenced` (a refusal
    /// that ran nothing). Timeouts and late replies never lower it.
    pub ns_open_sends: u32,
    /// ADR-77: the request of the forward in flight if it was counted in
    /// `ns_open_sends`: only its `Stale` or `Fenced` reply lowers the count.
    pub ns_counted_req: Option<OpId>,
    /// ADR-87: the node that last told this op "alive, nothing ran, ask
    /// again" or "decided, waits for the archive" (see [`ArchiveWait`]). Fresh
    /// for one settle window after it was heard.
    pub archive_wait: Option<ArchiveWait>,
    /// ADR-77: the last silence-ended hold was given its final ask (a root
    /// still reached is asked once more and the end waits one forward
    /// timeout); an answer clears it.
    pub hold_final_asked: bool,
    /// The settle's rounds in which the root named a designee this node
    /// cannot reach and the settle asked the root again instead of following
    /// (`MutateOutcome::NotHolder`); drives the backoff and the probes.
    pub settle_unreached: u32,
    /// ADR-77: the node that gave the last non-final answer that counted (a
    /// root, not the holder): whom a final ask goes to when no holder is
    /// cached.
    pub undecided_from: Option<NodeId>,
    /// ADR-77: the instant the final ask's answer is waited for.
    pub hold_final_until: Option<WaitMs>,
    /// ADR-77: when the hold of this op first moved its deadline (for the
    /// longest hold seen, `unsettled_hold_ms_max`).
    pub hold_since: Option<WaitMs>,
    /// ADR-77: the last wait-clock instant a node other than the touched
    /// generation's holder gave this settle a non-final answer (`Busy`,
    /// `Held`, `NotHolder`, `Fenced`, `HolderUnreachable`): a sequencer is
    /// alive and has not decided the rid.
    pub undecided_at: Option<WaitMs>,
    /// ADR-77: the hold of the unsettled end for the holder's row was counted
    /// and warned of (once per op).
    pub hold_counted: bool,
    /// ADR-58 C3: this op's settle heard a `Held` that said its row is held
    /// behind a lost chunk: its unsettled `EIO` is labelled
    /// `held-behind-lost-chunk` (`take_unsettled_lost_chunk`).
    pub lost_chunk_held: bool,
    /// A delegate executed the op and said so (`Accepted` with its
    /// generation): what the op still lacks is the commit of the delegate's
    /// rows through the root (it awaits the log). The sim judges its
    /// unsettled `EIO` against a root, not against the delegate it already
    /// heard (`Core::take_unsettled_accepted`).
    pub accepted_by_delegate: bool,
    /// Plan 46 M0.3 (B): the root that last answered this op `Held` (it is
    /// alive and holds the op by design): the backoff retry goes back to
    /// it when this node's cached holder was dropped meanwhile.
    /// (ADR-47: with the generation to route the retry by; `0`: the lease
    /// holder.)
    pub held_by: Option<(NodeId, u64)>,
    /// ADR-47: the highest non-zero generation this rid was ever sent under
    /// or offered to locally (`0`: never; `TOUCHED_UNKNOWN`: cannot know),
    /// monotone over the rid's life on this node; raised before the send or
    /// the admission it describes, carried on every forward and into the
    /// inbox batch.
    pub touched_gen: u64,
    /// ADR-47: the rid was queued for an inbox batch at some point (or a
    /// resubmission of a rid that was).
    #[allow(dead_code)]
    pub inbox_ever: bool,
    /// ADR-84: the inbox reroute (`inbox_reroute_if_linked`) sent this settle
    /// to the holder beside the batches its own withdrawal owns. Cleared only
    /// when the op waits on a batch again (`inbox_enqueue`).
    pub inbox_rerouted: bool,
    /// ADR-84: this settle reached the lease path, not from an inbox wait,
    /// while `inbox_rerouted` was set: ADR-78's tick and final ask ask beside
    /// its batches from then on (never cleared).
    pub inbox_ask_ok: bool,
    /// ADR-47: the rid was offered to a generation of this node (only for
    /// the inbox hold's reason counters; `touched_gen` carries the safety).
    pub touched_local: bool,
    /// ADR-47: `Fenced` answers followed with a resend routed by the
    /// answering generation, since the last reset of `attempts`; past two
    /// the op is routed afresh.
    pub fence_bounces: u32,
    /// ADR-76: `Stale { Challenge }` answers followed with an immediate
    /// resend since the last reset of `attempts`; past two the op spends an
    /// attempt.
    pub stale_bounces: u32,
    /// ADR-76: the latest WAIT instant before which this node will not
    /// answer the rid in doubt, because a forward it sent made that promise
    /// to a non-stealable holder (the largest send-time WAIT plus budget it
    /// put on the wire). [`Core::finish_in_doubt`], the one exit that emits
    /// `InDoubt`, keeps it whatever path ends the op early. `None`: none
    /// made (BestEffort sends promise nothing; a replay's client has been
    /// told already).
    pub promised: Option<WaitMs>,
    /// ADR-88: where the stamp of the latest forward's echo came from
    /// (`None`: it carried no echo). Only for the counter of expiries of
    /// echoes built from a frame's or a relay's stamp.
    pub echo_origin: Option<super::StampOrigin>,
    /// What the op's sends to a possible sequencer say about running it
    /// here: see [`Sent`]. Set only through [`ClientOp::mark_sent`] and
    /// [`ClientOp::sequencer_says_mine`].
    pub sent: Sent,
    pub acquire_retries: u32,
    pub deadline: crate::ids::TimerId,
    /// Plan 43 C7b: the deadline was moved once to cover this node's own
    /// claim of the lease ([`Core::on_client_deadline_timer`]).
    pub deadline_extended: bool,
    /// ADR-79, ADR-83: an outwait moved the deadline before its plan 43 C7b
    /// claim extension was spent (in any phase): the next firing of the
    /// deadline takes it, whatever the phase then, while this node's claim
    /// or its one retry is still ahead, capped by the settle's cap; cleared
    /// at that firing (taken or forfeited).
    pub claim_owed: bool,
    /// ADR-83: an outwait has moved this settle's deadline (sticky): every
    /// claim extension from then on is capped by the settle's cap, also one
    /// taken after an owed claim was forfeited (the op still waiting on the
    /// lease at a later firing).
    pub outwaited: bool,
    pub timer: Option<crate::ids::TimerId>,
    /// M13: when the op entered the inbox path (its in-doubt deadline
    /// counts from here) and when its batch became durable.
    pub inbox_since: Option<WaitMs>,
    pub inbox_durable_at: Option<WaitMs>,
    /// Every durable batch this rid was submitted in and may still sit
    /// in (plan 30 M5 round 4; seed 10476 of the long configuration,
    /// found by the M8 coder and bisected by the M7 coder). One op can
    /// be submitted more than once under the same epoch — its inbox
    /// deadline sends it down the lease path, the acquisition loses to
    /// the live holder, and `on_acquire_retry` routes it back through
    /// the inbox — and each submission is its own batch. All of them
    /// must be withdrawn before a P2P forward: a forgotten one is
    /// drained by the next takeover after the client was already
    /// answered from the P2P reply.
    pub inbox_keys: Vec<constellation_store_s3::inbox::InboxKey>,
    /// Plan 30 §M11: what this node had observed when the op was
    /// submitted — the op's causal dependencies, carried on every forward.
    pub deps: Position,
    /// A replay (`Origin::Replay`) whose rid a client resubmitted while
    /// it ran (after hearing `InDoubt`): the replay's outcome answers
    /// that client too (long-acks3 seed 50557: the resubmission was
    /// dropped as a duplicate and never answered).
    pub also_client: bool,
    /// Held by `hold_for_lost_deps` at least once: its `deps` are taken
    /// afresh before it proceeds, so they order after the replays it
    /// waited for.
    pub deps_held: bool,
    /// ADR-101: `deps.pending` at the submission, never raised (`deps` are,
    /// when they are taken afresh). Whether the op rests on a change of the
    /// root's own that was taken back since is judged on it
    /// (`Replica::stranded_causes`).
    pub rests_on: Option<constellation_meta::JournalPos>,
    /// ADR-69: the op's causal past names more streams than a position
    /// carries, past what the applied log holds: the whole of it, as it
    /// was when the op first overflowed (`SessionState::deps_wide`), and the
    /// op is held (`hold_for_lost_deps`) while `deps` is a placeholder
    /// that names no stream. The snapshot only shrinks, at each backoff
    /// tick (`SessionState::compact_wide`), and the op is released once
    /// what remains fits. Never set for a replay or a settle, which are not
    /// held for it. An op never leaves this node while it is set.
    pub wide: Option<WideDeps>,
    /// ADR-69: the hold of `wide` was counted (`deps_overflow_holds`).
    pub wide_counted: bool,
    /// Plan 30 §M14 phase 2: the op's fencing token, carried on every
    /// forward and inbox batch and checked by every local execution.
    pub tag: LockTag,
    /// When the op was submitted, and the states it went through since
    /// (`(ms after submission, state)`, at most [`HISTORY_CAP`]): a slow
    /// op is logged with them when it finishes (`finish`).
    pub submitted: WaitMs,
    pub history: Vec<(i64, String)>,
    /// Chunk close-stall-metered: the safety timer of
    /// `Core::await_own_records` (cancelled when the op finishes), the
    /// inodes whose pending chunks here the op's transaction waits for
    /// (as its sequencers named them), and whether this op already
    /// uploaded them all (`Action::UploadAwaited`).
    pub own_record_timer: Option<crate::ids::TimerId>,
    pub own_record_inos: BTreeSet<Ino>,
    pub own_record_uploaded: bool,
    /// Chunk metered-own-rows: the journal rows of the reply's position
    /// this op's observation does not owe (`Core::settle_own_rows`): an
    /// `AwaitingLog` op observes its position once the log answered it.
    pub excused: Vec<(u64, u64)>,
    /// Plan 43 C2a: who decided the outcome this op will be answered with,
    /// set by whatever decides it (an execution here, a reply passed on, a
    /// row read from the log) just before `finish`. Unset when `finish`
    /// emits a definitive outcome is a bug.
    pub answered_by: Option<AnswerSource>,
    /// Plan 43 C2 (§5.3 item 5): the op's own attempts reached their
    /// deadline and it is being *settled*: every forward, inbox batch and
    /// lease-path execution of it from now on asks for the rid's outcome,
    /// or for its refusal for good, instead of executing it.
    pub settle: bool,
    /// W2 C4 (D): the lease read this op waits for in `Phase::LearnHolder`;
    /// an answer of any other read is dropped (a settle woken at the cut and
    /// routed again may enter the phase a second time while the first read
    /// is still out: its late answer must not route the op).
    pub learn_read: Option<OpId>,
    /// Plan 46 M1.2 step 13: while `settle`, when the settle's second
    /// deadline fires (the wait clock), and the latest it may be moved to
    /// (`settle_cap`: `Deadlines::settle_cap_span` past the settle's start, or
    /// the settle's first deadline if that is later). Zero for a settle that
    /// started as one (a placeholder's): those are never moved.
    pub settle_until: WaitMs,
    pub settle_cap: WaitMs,
    /// When the settle began (the wait clock): its duration is reported at
    /// its end (`Stats::settle_dur_hist`).
    pub settle_began: WaitMs,
    /// The settle's answer was decided by a live sequencer (this node, the
    /// root) and waited only for its row's durability when the second
    /// deadline fired, and the deadline was moved one more window for the
    /// row to land (`client_deadline`; once). Also spent by ADR-58 C5b's
    /// route, and by FX-3 (c): the root answered the settle's final ask
    /// `Held` with its hold ending.
    pub durable_grace: bool,
    /// ADR-58 C5: the settle's last answer was a live root's `Held` behind a
    /// lost chunk, and the second deadline asked it once more before telling
    /// the unsettled `EIO` (`client_deadline`; once).
    pub final_ask: bool,
    /// ADR-58 C5: the root (generation 0) whose `Held` was the settle's last
    /// answer and said the row waits behind a lost chunk (the answer's own
    /// word, never the negative control's label,
    /// `Config::lost_chunk_label_always`).
    pub last_held_lost_chunk: Option<NodeId>,
    /// ADR-58 C5b: this node's own plan held the settled op's row behind a
    /// lost chunk when a second deadline fired (the requester is itself the
    /// root, so it hears no `Held`). If the hold has ended by the next
    /// deadline (the operator's `drop-held` landed), that deadline routes the
    /// settle once more (`client_deadline`; once, with `final_ask`).
    pub own_lost_chunk: bool,
    /// ADR-44: this settle waits in `Backoff` for a recall this node's
    /// shippable gate sent on demand; the backoff routes it as a settle
    /// again (`settle_route`), where the gate answers it after the cut.
    pub gate_recall_wait: bool,
    /// Late-landing F1: the tombstone of this settle's inbox batch could not
    /// be written within a window. The settle goes on without the inbox
    /// route, and an unsettled end is counted (`settle_withdraw_failed`).
    pub settle_withdraw_failed: bool,
    /// Late-landing F1: the tombstones of the rid's inbox batches a settle
    /// writes alongside itself (`SettleWithdraw`).
    pub withdraw: Option<SettleWithdraw>,
    /// Late-landing F1: the rid's inbox batches as they stood at `T_d`, which
    /// the settle's withdrawal tombstones. A batch the settle's own inbox
    /// route adds later is not among them: a settle never executes, and its
    /// tombstone would take the settle away.
    pub withdraw_keys: Vec<constellation_store_s3::inbox::InboxKey>,
}

impl ClientOp {
    /// ADR-78: record that `from` answered the settle's routed-0 ask
    /// `NotHolder` (`names_other`: it named another node as the holder).
    pub(crate) fn deny_root(&mut self, from: NodeId, now: WaitMs, names_other: bool, timeout: i64) {
        let since = self
            .not_root
            .iter()
            .find(|e| e.node == from && now.since(e.at) <= timeout.saturating_mul(2))
            .map_or(now, |e| e.since);
        self.not_root.retain(|e| e.node != from);
        self.not_root.push(NotRoot {
            node: from,
            at: now,
            since,
            names_other,
        });
    }

    /// A settle whose own withdrawal owns the rid's inbox batches: its
    /// forwards leave beside them, with no tombstone first (`send_forward`),
    /// and ADR-84's probes may too.
    pub(crate) fn settle_withdrawing(&self) -> bool {
        self.settle && self.withdraw.is_some()
    }

    /// TFIX R2: whether `req` is one of the timed-out forwards kept.
    pub(crate) fn is_late_req(&self, req: OpId) -> bool {
        self.late_reqs.iter().any(|l| l.req == req)
    }

    /// Sent to a holder or an inbox at least once.
    pub(crate) fn forwarded(&self) -> bool {
        self.sent != Sent::Never
    }

    /// Another node, or an inbox, may have a copy of the op.
    pub(crate) fn ever_sent(&self) -> bool {
        self.forwarded() || self.attempts > 0 || self.touched_gen != 0 || self.inbox_ever
    }

    /// ADR-77: the reply to the forward in flight says the holder ran
    /// nothing (`Stale`, `Fenced`): that send is no longer open. (A settle's
    /// forwards are never counted.)
    pub(crate) fn close_open_send(&mut self, req: OpId) {
        if self.ns_counted_req == Some(req) {
            self.ns_counted_req = None;
            self.ns_open_sends = self.ns_open_sends.saturating_sub(1);
        }
    }

    /// A send to a possible sequencer starts: whatever it said before no
    /// longer covers this one.
    pub(crate) fn mark_sent(&mut self) {
        self.sent = Sent::MayHaveRun;
    }

    /// The sequencer said the op is this node's own and not run.
    pub(crate) fn sequencer_says_mine(&mut self) {
        self.sent = Sent::SequencerSaysMine;
    }

    /// Take that word back (any other answer): the op may have run.
    pub(crate) fn unsay_mine(&mut self) {
        if self.sent == Sent::SequencerSaysMine {
            self.sent = Sent::MayHaveRun;
        }
    }

    /// Whether a delegation of the op's keys on this node may run or settle
    /// it here.
    pub(crate) fn may_run_here(&self) -> bool {
        self.sent != Sent::MayHaveRun
    }
}

/// Chunk metered-own-rows: an observed position's pending upload
/// (`Core::repeat_observed_upload`).
///
/// `inos` accumulates across raises until the watermark is reached or
/// the repeats run out, and the timer is not cancelled on a role change:
/// both harmless, as a pass uploads only what is still pending here (an
/// index lookup per inode for the rest) and stops once `observed` is
/// reached.
#[derive(Debug, Default)]
pub(crate) struct ObservedUpload {
    pub inos: BTreeSet<Ino>,
    pub repeats: u32,
    pub timer: Option<crate::ids::TimerId>,
}

/// How many times an observed position's upload is repeated
/// (`own_record_wait_ms` apart) before it is left to the watermark's TTL.
pub(crate) const OBSERVED_UPLOAD_REPEATS: u32 = 6;

/// How many state changes a client op remembers for its slow-op log.
pub(crate) const HISTORY_CAP: usize = 24;

/// avail2 (review S7): the upper bounds (ms) of the settle-duration buckets
/// (`Stats::settle_dur_hist`; reporting only, no behaviour reads them).
pub(crate) const SETTLE_DUR_BOUNDS_MS: [u64; 12] = [
    1_000, 2_000, 3_000, 4_000, 5_000, 7_500, 10_000, 15_000, 20_000, 30_000, 45_000, 70_000,
];
/// One bucket per bound, then the overflow.
pub(crate) const SETTLE_DUR_BUCKETS: usize = SETTLE_DUR_BOUNDS_MS.len() + 1;

/// A client op slower than this is logged, with its states, when it
/// finishes (`CONSTELLATION_SLOW_OP_MS`, default 2000; 0 turns it off).
fn slow_op_ms() -> i64 {
    static MS: std::sync::OnceLock<i64> = std::sync::OnceLock::new();
    *MS.get_or_init(|| {
        std::env::var("CONSTELLATION_SLOW_OP_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(2000)
    })
}

impl ClientOp {
    pub fn phase_kind(&self) -> ClientPhase {
        if self.settle {
            return ClientPhase::Settling;
        }
        match self.phase {
            Phase::Gated => ClientPhase::Gated,
            Phase::LearnHolder => ClientPhase::LearnHolder,
            Phase::Forwarded { .. } => ClientPhase::Forwarded,
            Phase::Backoff => ClientPhase::Backoff,
            Phase::InboxQueued { .. } => ClientPhase::InboxQueued,
            Phase::InboxWaiting { .. } => ClientPhase::InboxWaiting,
            Phase::InboxWithdraw { .. } => ClientPhase::InboxWithdraw,
            Phase::WaitingLease => ClientPhase::WaitingLease,
            Phase::AcquireRetry => ClientPhase::AcquireRetry,
            Phase::AwaitingLog { .. } => ClientPhase::AwaitingLog,
            Phase::Recalling => ClientPhase::Recalling,
        }
    }
}

impl super::Core {
    /// Note every in-flight client op's state if it changed (run after
    /// each event): what [`Self::log_if_slow`] logs for a slow op.
    pub(crate) fn note_client_states(&mut self, now: Now) {
        if slow_op_ms() <= 0 || self.clients.is_empty() {
            return;
        }
        let pending_exec = &self.dl.pending_exec;
        let parked_local = &self.rd.parked_local;
        for (rid, c) in self.clients.iter_mut() {
            let mut state = format!("{:?}", c.phase_kind());
            if let Phase::Forwarded { holder, .. } = c.phase {
                state.push_str(&format!("->{holder}"));
            }
            if pending_exec.contains(rid) {
                state.push_str("+delegate-parked");
            }
            if parked_local.contains_key(rid) {
                state.push_str("+ack-parked");
            }
            if c.deps_held {
                state.push_str("+held-for-replays");
            }
            if c.wide.is_some() {
                state.push_str("+held-for-deps-overflow");
            }
            if c.history.last().is_none_or(|(_, s)| *s != state) && c.history.len() < HISTORY_CAP {
                c.history.push((now.wait.since(c.submitted), state));
            }
        }
    }

    /// avail2 (review S7): a client settle's duration, from its start to its
    /// end (an outcome or in doubt), into `Stats::settle_dur_hist` (upper
    /// bounds `SETTLE_DUR_BOUNDS_MS`, then the overflow bucket) and
    /// `settle_dur_ms_max`.
    fn note_settle_done(&mut self, now: Now, c: &ClientOp) {
        if !c.settle || !matches!(c.origin, Origin::Client) {
            return;
        }
        let took = u64::try_from(now.wait.since(c.settle_began)).unwrap_or(0);
        let i = SETTLE_DUR_BOUNDS_MS
            .iter()
            .position(|b| took <= *b)
            .unwrap_or(SETTLE_DUR_BOUNDS_MS.len());
        if let Some(n) = self.stats.settle_dur_hist.get_mut(i) {
            *n += 1;
        }
        self.stats.settle_dur_ms_max = self.stats.settle_dur_ms_max.max(took);
        if took > self.dl_t().settle_cap_span {
            self.stats.settles_past_cap_span += 1;
            if !c.tag.is_empty() {
                self.stats.lock_settles_past_cap_span += 1;
            }
        }
    }

    /// A client op that took longer than `CONSTELLATION_SLOW_OP_MS` is
    /// logged with the states it went through.
    fn log_if_slow(&self, now: Now, rid: Rid, c: &ClientOp, outcome: &str, replica: &dyn Replica) {
        let took = now.wait.since(c.submitted);
        if slow_op_ms() <= 0 || took < slow_op_ms() {
            return;
        }
        tracing::warn!(
            node = self.cfg.node_id,
            ?rid,
            took_ms = took,
            op = ?c.op,
            outcome,
            attempts = c.attempts,
            redirected = c.redirected,
            deps = ?c.deps,
            applied = ?replica.applied_position(),
            history = ?c.history,
            "slow client op"
        );
    }
}

/// ADR-88 (DF2): where the requester's S-check found that a rid executed
/// (`Core::executed_row_stands`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ExecutedRow {
    /// The applied log's row.
    Log,
    /// This node's own unshipped journal (or `recent`) while it holds the
    /// lease.
    OwnJournal,
    /// The row, or where it came from, cannot be read: it may stand.
    Unreadable,
}

/// `forward::AckTracker`: the contiguous prefix of this incarnation's rid
/// seqs the requester has decided (or never sent, or ran locally), sent as
/// `acked_through`, with the pins ADR-88 (DF0) holds back: decided rids a
/// copy of which may still run. Together they say which rids are dead
/// (`constellation_meta::FloorPins`).
#[derive(Debug, Default)]
pub(crate) struct AckTracker {
    floor: u64,
    /// The highest seq reported so far.
    high: u64,
    done: BTreeSet<u64>,
    pins: BTreeMap<u64, Pin>,
    /// The applied log position at which the inbox pins were last read
    /// against the log ([`Self::publish`]), and the inbox pins added since,
    /// not read yet.
    inbox_checked_at: Option<u64>,
    inbox_unread: BTreeSet<u64>,
}

/// Why a decided rid is still pinned: a copy of it may run until its last
/// forward's echo budget has passed (`until`, on this node's wait clock),
/// and while a batch of it may still be in the inbox (`inbox`: until its
/// outcome is in the log).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Pin {
    pub until: Option<WaitMs>,
    pub inbox: bool,
    /// The client has not reported the rid ([`AckTracker::mark_reported`]): the
    /// op ended in doubt, or its answer may not have been heard, and the client
    /// may ask for the outcome again.
    pub asked: bool,
}

impl Pin {
    /// A pin that holds nothing back.
    fn is_empty(self) -> bool {
        self.until.is_none() && !self.inbox && !self.asked
    }
}

/// ADR-88: the decided rids whose outcome the log has not brought to this
/// node, from the rows it would replay them from. A published floor pins
/// them: an outcome may be trimmed once the floor kills its rid, and a replay
/// of the rid after that would run it a second time.
///
/// A floor covers only what was decided when the rows were last read: each
/// such op had its row by then.
#[derive(Debug, Default)]
pub(crate) struct ReplayPins {
    /// The tracker's floor at that read.
    floor: u64,
    rows: constellation_meta::Replayable,
}

impl AckTracker {
    pub fn mark_done(&mut self, seq: u64) {
        self.high = self.high.max(seq);
        self.done.insert(seq);
        while self.done.remove(&(self.floor + 1)) {
            self.floor += 1;
        }
    }

    /// [`Self::mark_done`] for a rid decided while a copy of it may run.
    pub fn mark_done_pinned(&mut self, seq: u64, pin: Pin) {
        if !pin.is_empty() {
            self.pins.insert(seq, pin);
        }
        if pin.inbox {
            self.inbox_unread.insert(seq);
        }
        self.mark_done(seq);
    }

    /// [`Self::mark_done_pinned`] for a rid whose client was answered. (One the
    /// client reported before has nobody who would ask for it.)
    pub fn mark_answered(&mut self, seq: u64, pin: Pin) {
        let reported = seq <= self.floor || self.done.contains(&seq);
        let asked = !reported || self.pins.get(&seq).is_some_and(|p| p.asked);
        self.mark_done_pinned(seq, Pin { asked, ..pin });
    }

    /// The client is done with the rid: it knows the outcome, or will not ask.
    pub fn mark_reported(&mut self, seq: u64) {
        if let Some(pin) = self.pins.get_mut(&seq) {
            pin.asked = false;
            if pin.is_empty() {
                self.pins.remove(&seq);
            }
        }
        self.mark_done(seq);
    }

    /// The seqs whose client may ask for them again.
    #[cfg(test)]
    pub fn asked(&self) -> Vec<u64> {
        let asked = self.pins.iter().filter(|(_, pin)| pin.asked);
        asked.map(|(seq, _)| *seq).collect()
    }

    pub fn floor(&self) -> u64 {
        self.floor
    }

    pub fn high(&self) -> u64 {
        self.high
    }

    /// The floor with its pins at `now`: the decided pins still holding,
    /// and `in_flight`, the seqs at or below the floor the core still has
    /// an op for (reported early by the engine, a cancelled caller's).
    /// `resolved(seq)`: the rid's outcome is in the log, which only an
    /// applied segment changes: an inbox pin is read against it when it is
    /// new, and again only when the applied position (`applied`, `None`:
    /// unknown) moved since the last read, not at every forward. A pin that
    /// has ended never comes back, so it is dropped here for good.
    pub fn publish(
        &mut self,
        now: WaitMs,
        in_flight: impl IntoIterator<Item = u64>,
        applied: Option<u64>,
        resolved: impl Fn(u64) -> bool,
    ) -> constellation_meta::FloorPins {
        let moved = applied.is_none() || applied != self.inbox_checked_at;
        let unread = std::mem::take(&mut self.inbox_unread);
        self.pins.retain(|&seq, p| {
            let read = moved || unread.contains(&seq);
            p.asked
                || p.until.is_some_and(|until| now < until)
                || (p.inbox && !(read && resolved(seq)))
        });
        self.inbox_checked_at = applied;
        constellation_meta::FloorPins::from_seqs(
            self.floor,
            self.pins.keys().copied().chain(in_flight),
        )
    }
}

/// `forward::conflict_keys`: the keys `op` reads or writes, for the
/// ordering gate (plan 30 §M12: [`super::holder::keys_of_op_in`], with
/// an unlink's target exclusive too — a name that does not resolve
/// locally is left out; the dentry and the shared parent hold still
/// serialize two ops racing on an unresolved child).
pub(crate) fn conflict_keys(op: &MutateOp, replica: &dyn Replica) -> TouchSet {
    // ADR-91 (M5): one function, the engine's scope and flush use it too.
    TouchSet::mutated(op, &|p, n| replica.lookup_ino(p, n), &|i, limit| {
        replica.names_of_ino(i, limit)
    })
}

/// `forward::named_child`.
pub(crate) fn named_child(op: &MutateOp) -> Option<(Ino, &str)> {
    match op {
        MutateOp::Mkdir { parent, name, .. }
        | MutateOp::Create { parent, name, .. }
        | MutateOp::Symlink { parent, name, .. }
        | MutateOp::Mknod { parent, name, .. }
        | MutateOp::Link { parent, name, .. } => Some((*parent, name.as_str())),
        _ => None,
    }
}

/// The code a refusal for an ended lock grant (`LockLapsed`) is journaled
/// under on the P2P paths (`ENOLCK`, which no mutation refuses with
/// otherwise), so a dedup of the rid answers `LockLapsed` again: a client
/// re-sends under a fresh token while it still holds the grant, or keeps
/// its refused commit as a conflict copy (`refused_as_outcome`).
pub(crate) const LAPSED_CODE: Code = Code::NoLock;

/// Plan 43 C2 (§5.3 item 5, D2): the code a settled op's refusal is
/// journaled under (`Refused { rid, code: ABANDONED_CODE }`): `ECANCELED`,
/// which no mutation refuses with otherwise, so a dedup of the rid answers
/// [`MutateOutcome::Abandoned`] again (`refused_as_outcome`). Not a new
/// portable code: the errno table has no hole, and the client hears `EIO`.
pub const ABANDONED_CODE: Code = constellation_meta::ABANDONED_CODE;

/// The inert op of a settle of a rid `repair drop-held` dropped: the
/// refusal the settle journals if the rid has no outcome (plan 46 M0.2
/// follow-up, defect C), spelled as a record. The op travels with every
/// settle request, wherever it goes (the holder, a delegate, an inbox
/// batch); it executes nothing and touches no key.
pub(crate) fn dropped_settle_op(rid: Rid) -> MutateOp {
    MutateOp::Records {
        records: vec![LogRecord::Refused {
            rid,
            code: constellation_meta::DROPPED_CODE,
        }],
    }
}

/// The code a settle of `rid` journals when the rid has no outcome:
/// [`ABANDONED_CODE`] (a requester's op nobody heard of), or the dropped
/// code when the settle's op says so ([`dropped_settle_op`]: the op was
/// acknowledged and then dropped by an operator, and its conflict copy is
/// made once the refusal is the rid's outcome).
pub(crate) fn settle_code(rid: Rid, op: Option<&MutateOp>) -> Code {
    match op {
        Some(MutateOp::Records { records }) => match records.as_slice() {
            [LogRecord::Refused { rid: r, code }] if *r == rid => *code,
            _ => ABANDONED_CODE,
        },
        _ => ABANDONED_CODE,
    }
}

/// A journaled refusal (`Refused { rid, code }`) as the outcome the
/// sequencer gave: a stale base is the `Conflict` a client rebases on, an
/// ended grant `LockLapsed`, a settled op `Abandoned`, anything else its
/// errno.
pub(crate) fn refused_as_outcome(code: Code) -> MutateOutcome {
    match code {
        Code::Stale => MutateOutcome::Conflict { manifest: None },
        LAPSED_CODE => MutateOutcome::LockLapsed,
        ABANDONED_CODE => MutateOutcome::Abandoned,
        code => MutateOutcome::Errno(code),
    }
}

/// What the local log already says about `rid`, as the outcome a
/// forward would have produced (`inbox::local_outcome`). `Err`: the row
/// cannot be read, which is not "no outcome": a caller that would run the
/// op, answer it otherwise or send it elsewhere on `Ok(None)` waits instead.
/// (The store counts and logs the failure, and aborts if it lasts.)
pub(crate) fn completed_as_outcome(
    replica: &dyn Replica,
    rid: Rid,
    epoch: Epoch,
) -> Result<Option<MutateOutcome>, constellation_meta::MetaError> {
    Ok(replica.completed_outcome(rid)?.map(|done| match done {
        CompletedOutcome::Executed { .. } => MutateOutcome::Accepted {
            epoch,
            records: Vec::new(),
        },
        CompletedOutcome::Refused { code } => refused_as_outcome(code),
    }))
}

/// Whether this node's unshipped journal holds `rid`'s outcome (its
/// `Completed` or `Refused` record).
fn journal_carries_outcome(replica: &dyn Replica, rid: Rid) -> bool {
    replica
        .journal_txs_from(0, usize::MAX)
        .iter()
        .flat_map(|tx| &tx.records)
        .any(|rec| {
            matches!(rec, LogRecord::Completed { rid: r } | LogRecord::Refused { rid: r, .. } if *r == rid)
        })
}

/// Whether `rid`'s `completed` row is a root row (`gen == 0`) of this node's
/// own unshipped journal, which is this journal's alone until it ships: a
/// tenure's or a deposed one's, and so not to be read as the log's (an answer
/// of class `Archive`). `long-delegated-late-answers` seed 3159: a root that
/// took over drained its own inbox batch in the takeover gate, the gate
/// opened, and a sealed delegation's drain answered the op `EEXIST` from the
/// refusal its lone journal held, before the ship; only the gate's own
/// re-appends were excluded. The node's own ship (`ship_landed`), the open
/// (`resolve_moot_waits`) or the settle answers it. (Not meta's
/// `log_carries`, position 0.) A delegation row (`gen != 0`) commits by its
/// group or the log (`Core::completed_row_settled`).
pub(crate) fn own_unshipped_root_row(replica: &dyn Replica, rid: Rid) -> bool {
    replica.outcome_row(rid).is_some_and(|r| r.gen == 0)
}

/// The rows of `streams` whose generation is live in the delegation table
/// this replica holds from the log. A generation the table does not list
/// has ended (its `DelegateNodeEnded` is applied: its rows are in the log below the
/// cut, or lost with it) or was never in the log (a deposed root's
/// delegation that did not ship): the rows named in it can only be met or
/// are never coming, so nobody waits for them.
fn live_rows(streams: &Streams, replica: &dyn Replica) -> Streams {
    let table = replica.delegation_table();
    let mut live = Streams::NONE;
    for (gen, idx) in streams.iter() {
        if idx > 0 && table.has_gen(gen) {
            live.raise(gen, idx);
        }
    }
    live
}

/// What [`Core::settle_ask_next`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SettleAsk {
    Sent,
    /// A probe younger than a forward timeout is out.
    InFlight,
    /// Nobody reachable to ask.
    None,
}

impl Core {
    // ---- entry ----

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn on_submit(
        &mut self,
        now: Now,
        rid: Rid,
        op: MutateOp,
        policy: Policy,
        tag: LockTag,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let rests_on = match self.named_position(now, replica) {
            Ok(rests_on) => rests_on,
            // (The op's record is here, or its replay's, with its own position.)
            Err(_) if self.clients.contains_key(&rid) => None,
            // What the op rests on is not known, and it must not run as one that
            // rests on nothing: `EIO`, and nothing of this attempt runs. In doubt,
            // as an earlier attempt may have run or may still run.
            Err(error) => {
                tracing::warn!(node = self.cfg.node_id, ?rid, %error, "an op is refused: what it rests on cannot be read");
                if Self::holds_lock_op(Origin::Client, rid, self.cfg.node_id, &tag) {
                    // (As in `finish_in_doubt`.)
                    self.lock_rotate_doubted(now, rid, &tag, &op, replica, out);
                    if !self.lk.rotation_deferred.iter().any(|d| d.rid == rid) {
                        self.end_tagged_hold(now, rid, false, replica);
                    }
                }
                out.push(Action::Reply {
                    rid,
                    reply: ClientReply::InDoubt,
                    source: AnswerSource::None,
                });
                return;
            }
        };
        let origin = Origin::Client;
        self.submit(now, rid, op, policy, tag, rests_on, origin, replica, out);
    }

    /// Plan 30 §M9 (`Event::SubmitInDoubt`): `rid` is a resubmission of
    /// an op this node may have executed. If the rid's op is live here (the
    /// deposition's queue entry for the same write), that op is marked in
    /// doubt: it reads `completed` before any local execution instead of
    /// running as one never sent. Otherwise the next `submit` of `rid`
    /// starts in doubt (see `in_doubt_rids`).
    ///
    /// `load-probe-takeover` seed 46: a fast-path write resubmitted when
    /// its acknowledgement wait ended `DurableWait::Lost` was also the
    /// queue entry; the takeover gate replayed that entry (`Completed`),
    /// and the waiting op, not in doubt, executed a second time: refused
    /// (`EEXIST`, `ENOENT`), journaled as the rid's second outcome and
    /// answered to the application.
    pub(crate) fn note_in_doubt(&mut self, rid: Rid) {
        // ADR-47: executed locally under no generation this node can name
        // (the fast path): its send history is unknown.
        if let Some(c) = self.clients.get_mut(&rid) {
            c.mark_sent();
            c.touched_gen = TOUCHED_UNKNOWN;
            return;
        }
        self.in_doubt_rids.insert(rid);
        self.in_doubt_touched.insert(rid, TOUCHED_UNKNOWN);
        self.evict_in_doubt();
    }

    /// A replay of `rid` leaves `clients` (answered or in doubt) while a
    /// client's resubmission of the same rid can still come
    /// (`in_doubt_rids`, or merged into it): what the replay took from the
    /// client's parked record goes back, with what it added.
    ///
    /// Invariant (ADR-68): the op is live in exactly one place. While the
    /// replay runs it holds the parked batches (`submit` takes them); when it
    /// leaves, the parked record holds them and the client's resubmission
    /// inherits the record and tombstones every batch before any forward. A
    /// replay that left nothing parked made that resubmission keyless, not
    /// `inbox_ever` and `touched_gen` 0, so a designee could run it while the
    /// root's drain of the batch refused or ran it as well. Its batches not
    /// yet withdrawn stay with the rid, so the resubmission tombstones them
    /// before any forward, and its send history (unknown: a replay's) stays
    /// the rid's. Bounded with `in_doubt_rids` (`evict_in_doubt`).
    ///
    /// A replay that finished with `also_client` (the client joined it and
    /// hears the outcome, or `InDoubt`, itself) passes `client_waits` false
    /// when the outcome is definitive and drops its remaining keys on
    /// purpose: no resubmission follows, and the drain of those batches
    /// dedups by rid.
    fn repark_replay(&mut self, rid: Rid, c: &ClientOp, client_waits: bool) {
        if !client_waits {
            return;
        }
        self.in_doubt_rids.insert(rid);
        if c.touched_gen != 0 {
            let touched = self.in_doubt_touched.entry(rid).or_insert(0);
            *touched = (*touched).max(c.touched_gen);
        }
        let keys = self.in_doubt_batches.entry(rid).or_default();
        for key in &c.inbox_keys {
            if !keys.contains(key) {
                keys.push(*key);
            }
        }
        self.evict_in_doubt();
    }

    /// ADR-47: whether what became of the own rid `rid` before is lost: with an
    /// earlier process, or with an eviction.
    fn history_lost(&self, rid: Rid) -> bool {
        rid.node == self.cfg.node_id
            && (rid.incarnation < self.cfg.incarnation
                || self.in_doubt_evicted_max.is_some_and(|m| rid <= m))
    }

    /// Keeps `in_doubt_rids` within `MAX_IN_DOUBT_RIDS`: the lowest rid goes,
    /// with what was remembered of it. An own rid evicted raises the
    /// watermark (ADR-47): every own rid at or below it is submitted with an
    /// unknown send history from then on.
    fn evict_in_doubt(&mut self) {
        while self.in_doubt_rids.len() > MAX_IN_DOUBT_RIDS {
            let first = *self.in_doubt_rids.iter().next().expect("non-empty");
            self.in_doubt_rids.remove(&first);
            self.in_doubt_batches.remove(&first);
            self.in_doubt_touched.remove(&first);
            if first.node == self.cfg.node_id {
                self.in_doubt_evicted_max = self.in_doubt_evicted_max.max(Some(first));
            }
        }
    }

    /// `rests_on`: see [`ClientOp::rests_on`]. An argument, so that every way in
    /// says where the op's first submission was.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn submit(
        &mut self,
        now: Now,
        rid: Rid,
        op: MutateOp,
        policy: Policy,
        tag: LockTag,
        rests_on: Option<constellation_meta::JournalPos>,
        origin: Origin,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let how = (origin, false);
        self.submit_as(now, rid, op, policy, tag, rests_on, how, replica, out);
    }

    /// Plan 46 M0.2 (R5): settle the rid of the placeholder at `queue_seq`
    /// (`Core::settle_placeholder_if_due`): a client entry under the rid
    /// that is a *settle* from its first step — it asks for the rid's
    /// outcome or its refusal for good, wherever the op would have gone,
    /// and executes nothing (its op is inert and `settle` is set before
    /// anything routes it). Its outcome reaches `replay_outcome` as a
    /// replay's does.
    ///
    /// `op`: the inert op the settle carries: empty for a placeholder's
    /// (the refusal is the `ABANDONED_CODE` one), [`dropped_settle_op`] for
    /// a refused entry's (`Core::copy_after_settle`).
    pub(crate) fn submit_settle(
        &mut self,
        now: Now,
        (rid, queue_seq): (Rid, u64),
        op: MutateOp,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        self.submit_as(
            now,
            rid,
            op,
            Policy::Client,
            LockTag::NONE,
            // (A settle runs nothing, so it rests on nothing.)
            None,
            (
                Origin::Replay {
                    queue_seq,
                    deps: Streams::NONE,
                },
                true,
            ),
            replica,
            out,
        );
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn submit_as(
        &mut self,
        now: Now,
        rid: Rid,
        op: MutateOp,
        policy: Policy,
        tag: LockTag,
        rests_on: Option<constellation_meta::JournalPos>,
        (origin, settle): (Origin, bool),
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if self.clients.contains_key(&rid) {
            let c = self.clients.get_mut(&rid).expect("present");
            if origin == Origin::Client && matches!(c.origin, Origin::Replay { .. }) {
                // The client retries a rid this node is replaying by rid
                // (it heard `InDoubt` for an earlier attempt, which the
                // takeover stranded): one execution, both answered.
                tracing::debug!(
                    node = self.cfg.node_id,
                    ?rid,
                    "a client resubmitted a rid under replay: the replay answers it"
                );
                c.also_client = true;
                return;
            }
            tracing::warn!(node = self.cfg.node_id, ?rid, "duplicate submit ignored");
            return;
        }
        // ADR-86: an own tagged op is tagged with the current id of each grant
        // (a grant re-affirmed under a newer id since the engine built the
        // tag: the old id is dead at its owner).
        let mut tag = tag;
        if origin == Origin::Client && !settle && !tag.is_empty() {
            for t in &mut tag.0 {
                t.grant = replica.locks().current_id_of(t.grant);
            }
        }
        // ADR-91: the lock table learns at once, before anything is sent or
        // armed, that the core has this own op, with the inodes it mutates
        // (R1(c): their grants are not released while it has it). An own
        // tagged op is registered (ADR-86) only if its tag names the grant
        // held here on every inode it mutates under a lock of its owners
        // (R2, the guard): refused otherwise, as lapsed, nothing sent. (The
        // same predicate as `end_lock_hold`, which unregisters it.)
        // One that was asked before may have run: `LockLapsed` says that nothing
        // did, and the engine would issue the op again under a new rid. It is
        // settled below: told what became of it, and never run from here.
        let mut only_settle = false;
        let keys = conflict_keys(&op, replica);
        if Self::holds_lock_op(origin, rid, self.cfg.node_id, &tag) {
            let mutates: Vec<Ino> = keys.inos.iter().copied().collect();
            let asked_before = self.in_doubt_rids.contains(&rid) || self.history_lost(rid);
            let locks = replica.locks();
            let guarded = if asked_before {
                locks.register_asked_op(rid, mutates.clone(), &mutates, &tag)
            } else {
                locks.register_op(rid, mutates.clone(), &mutates, &tag)
            };
            if guarded.is_err() {
                tracing::debug!(
                    node = self.cfg.node_id,
                    ?rid,
                    asked_before,
                    "ADR-91: refused an own op whose tag lacks the file token of a held grant \
                     it writes under (LockLapsed, nothing sent; settled if it was asked before)"
                );
                only_settle = asked_before;
                if !asked_before {
                    // Refused with nothing registered by this call; one held
                    // for a rotation (`lock_release_deferred`) was registered at
                    // its first submit and ends here, as at any finish.
                    if replica.locks().has_op(rid) {
                        self.end_tagged_hold(now, rid, false, replica);
                    }
                    out.push(Action::Reply {
                        rid,
                        reply: ClientReply::Outcome(MutateOutcome::LockLapsed),
                        source: AnswerSource::None,
                    });
                    return;
                }
            }
        } else if origin == Origin::Client && rid.node == self.cfg.node_id {
            let mutates: Vec<Ino> = keys.inos.iter().copied().collect();
            replica.locks().register_mut(rid, &mutates);
        }
        // ADR-86: one whose grant awaits its rotation is held here, nothing
        // sent, until the rotation is done or the grant is gone
        // (`lock_release_deferred`): an op that left under the old id would
        // be refused once the owner mints, and the ops in flight under the
        // grant must end before the rotation goes out.
        if origin == Origin::Client
            && !settle
            && !only_settle
            && tag.0.iter().any(|t| {
                replica.locks().rotation_pending(t.grant) || replica.locks().doubt_gated(t.grant)
            })
        {
            // Registered above (`end_lock_hold` ends it once it has been
            // submitted and finished): a caller that gives up on it while
            // it waits here leaves a doubt that holds as long.
            self.stats.lock_rotation_deferred_ops += 1;
            self.lk
                .rotation_deferred
                .push(super::locks::DeferredSubmit {
                    rid,
                    op,
                    policy,
                    tag,
                    rests_on,
                });
            // (The tick polls while it is held: its release does not
            // always follow a renewal answer, e.g. a gate's end.)
            self.lock_arm_renew_tick(now, replica, out);
            return;
        }
        // Plan 43 C2 (§5.3 item 5, Q9): a client op's own attempts end a
        // settle window before its deadline; the settle has the rest.
        let tries_for = if settle {
            // (A placeholder's settle runs for one settle window; unanswered,
            // it ends in doubt and the drain settles again.)
            self.dl_t().settle_window
        } else if only_settle {
            self.dl_t().client_deadline
        } else if Self::settles(origin, policy) {
            self.dl_t().client_deadline - self.dl_t().settle_window
        } else {
            self.dl_t().client_deadline
        };
        let deadline =
            self.set_timer_wait(now.wait.plus(tries_for), Timer::ClientDeadline(rid), out);
        let replay = matches!(origin, Origin::Replay { .. });
        let (mut deps, mut wide) = self.fresh_deps(now, replay, replica);
        // Plan 30 §M11: a replay is ordered after this node's session
        // and after the delegate-stream rows its first execution was
        // (`StrandedOp::deps`). Those are kept when both do not fit. A
        // replay is never held for the session's overflow (ADR-69): a
        // takeover gate replays while the root's session holds unshipped
        // tails, and a held replay would never ship them.
        if let Origin::Replay { deps: queued, .. } = origin {
            deps.streams = if wide.is_some() {
                queued
            } else {
                queued.join(&deps.streams).unwrap_or(queued)
            };
            wide = None;
        }
        // A rid this core already answered `InDoubt` may have taken
        // effect somewhere: its resubmission is in doubt from the start.
        // So is a stranded op's replay (`Origin::Replay`): its first
        // execution may be in the log already, and the takeover gate
        // replays the queue locally while a drain-submitted copy of the
        // same op can be waiting for that very acquisition (M5 round 5,
        // long seed 11932: the gate's replay journaled it, then
        // `on_acquire_finished` executed the waiting copy a second time).
        //
        // The mark is the client's: a replay leaves it for the client's
        // own resubmission (`placement-hot+links+stalebase` seed 1397: a
        // deposed root's op went in doubt at its deadline, the drain then
        // submitted the rid's queue entry and took the mark, the replay
        // completed it, and the client's resubmission by rid, not in
        // doubt, ran it again: refused `EEXIST`, the rid's second outcome
        // in the log, and the answer the client heard).
        // A resubmission of a rid that went in doubt may have been sent to a
        // holder by the earlier record: the mark carries over. A replay's
        // starts unmarked: it is the queue's own entry, and its refusals are
        // held by the inbox hold (`on_holder_learned`), not by the reply
        // hold, which is the client's (`Origin::Client`); a replay that
        // `send_forward` sends to a designee is marked from then on, as any.
        let resubmitted =
            !matches!(origin, Origin::Replay { .. }) && self.in_doubt_rids.remove(&rid);
        let in_doubt = matches!(origin, Origin::Replay { .. }) || resubmitted || only_settle;
        // An entry, even with no keys left, says the rid was in an inbox.
        let in_doubt_batch = self.in_doubt_batches.remove(&rid);
        let was_in_inbox = in_doubt_batch.is_some();
        let inbox_keys = in_doubt_batch.unwrap_or_default();
        // ADR-47: the send history this node can vouch for. Whatever may
        // have lost it reads as unknown, which only ever holds a refusal.
        let touched_gen = if matches!(origin, Origin::Replay { .. }) {
            // The queue entry: its history is not known here.
            TOUCHED_UNKNOWN
        } else if resubmitted {
            // (A fast-path in-doubt resubmission, `Event::SubmitInDoubt`,
            // put `TOUCHED_UNKNOWN` there itself.)
            self.in_doubt_touched.remove(&rid).unwrap_or(0)
        } else if self.history_lost(rid) {
            TOUCHED_UNKNOWN
        } else {
            0
        };
        if touched_gen == TOUCHED_UNKNOWN {
            self.stats.touched_unknown_submits += 1;
        }
        // ADR-47: an unknown send history may include an inbox (a replay,
        // an older incarnation, an evicted rid, a fast-path in-doubt op):
        // the fail-safe reading is "was in an inbox".
        let inbox_ever = was_in_inbox || !inbox_keys.is_empty() || touched_gen == TOUCHED_UNKNOWN;
        self.next_client_order += 1;
        self.clients.insert(
            rid,
            ClientOp {
                op,
                origin,
                policy,
                phase: Phase::WaitingLease,
                order: self.next_client_order,
                keys,
                attempts: 0,
                redirected: 0,
                frozen_asked: Vec::new(),
                learn_read: None,
                forward_grace: false,
                probe: None,
                probed: Vec::new(),
                probe_dead: Vec::new(),
                probe_settle: false,
                probe_tick: false,
                ask_hint: None,
                not_root: Vec::new(),
                ask_timer: None,
                last_settle_ask: None,
                settle_asked: Vec::new(),
                ask_k: 0,
                fwd_settle: None,
                late_reqs: Vec::new(),
                moot_backoff_epoch: None,
                frozen_since: None,
                held_by: None,
                touched_gen,
                inbox_ever,
                inbox_rerouted: false,
                inbox_ask_ok: false,
                touched_local: false,
                fence_bounces: 0,
                stale_bounces: 0,
                promised: None,
                echo_origin: None,
                sent: if in_doubt {
                    Sent::MayHaveRun
                } else {
                    Sent::Never
                },
                acquire_retries: 0,
                deadline,
                deadline_extended: false,
                claim_owed: false,
                outwaited: false,
                timer: None,
                inbox_since: None,
                inbox_durable_at: None,
                inbox_keys,
                rests_on,
                deps,
                also_client: false,
                deps_held: false,
                wide: if settle || only_settle { None } else { wide },
                wide_counted: false,
                submitted: now.wait,
                history: Vec::new(),
                own_record_timer: None,
                own_record_inos: BTreeSet::new(),
                own_record_uploaded: false,
                excused: Vec::new(),
                answered_by: None,
                settle: false,
                settle_until: WaitMs(0),
                settle_cap: WaitMs(0),
                settle_began: WaitMs(0),
                durable_grace: false,
                final_ask: false,
                last_held_lost_chunk: None,
                own_lost_chunk: false,
                gate_recall_wait: false,
                designation_held: false,
                ns_open_sends: 0,
                ns_counted_req: None,
                archive_wait: None,
                hold_final_asked: false,
                settle_unreached: 0,
                undecided_from: None,
                hold_final_until: None,
                hold_since: None,
                undecided_at: None,
                hold_counted: false,
                lost_chunk_held: false,
                accepted_by_delegate: false,
                settle_withdraw_failed: false,
                withdraw: None,
                withdraw_keys: Vec::new(),
                tag,
            },
        );
        // ADR-91 I1 (N-3): a persisted replay's tag (and any other origin's)
        // names each grant under its current id here from the start; the
        // sends and probes do it again (`map_tag_ids`).
        self.map_tag_ids(rid, replica);
        if settle || only_settle {
            // Plan 46 M0.2 (R5): settled from the start; nothing of the
            // op's own is ever routed.
            // It gets the same window and cap as a settle that began at a
            // deadline, so the outwait hold applies to it too (I4). (One that
            // is only settled for its token gets the op's whole deadline.)
            let until = now.wait.plus(tries_for);
            let cap = WaitMs(self.dl_t().settle_cap(now.wait.0, until.0));
            if let Some(c) = self.clients.get_mut(&rid) {
                c.settle = true;
                c.settle_until = until;
                c.settle_cap = cap;
                c.settle_began = now.wait;
            }
            if only_settle {
                self.stats.lapsed_submits_settled += 1;
                if self.begin_lapsed_settle(now, rid, replica, out) {
                    return;
                }
            }
            self.settle_route(now, rid, replica, out);
            return;
        }
        // Causal order after a generation ended with this node's writes
        // tentative (see `hold_for_lost_deps`), and held while its `deps`
        // overflow (ADR-69).
        if self.hold_for_lost_deps(now, rid, replica, out) {
            return;
        }
        // The hold may have set the op's deps (an overflow's snapshot
        // released, or the session taken afresh): the local copy is the
        // placeholder that names no stream then. Everything below reads
        // the op's own.
        let deps = self.clients[&rid].deps;
        // Plan 30 §M11: a delegate executes its own subtree here; an op
        // under another node's delegation goes to that delegate (or to
        // the root, which recalls, when the delegate is unreachable).
        if self.cfg.delegation {
            let (op_ref, tag) = self
                .clients
                .get(&rid)
                .map(|c| (c.op.clone(), c.tag.clone()))
                .expect("present");
            if self.delegate_try_execute(
                now,
                0,
                None,
                rid,
                &op_ref,
                deps,
                0,
                &tag,
                false,
                Fence::default(),
                replica,
                out,
            ) {
                return;
            }
            if self.forward_to_delegate(now, rid, replica, out) {
                return;
            }
        }
        // The local fast path: the view is open, so execute here with no
        // await between the check and the write.
        if let Some(epoch) = self.lease.new_mutation_epoch(now, &self.cfg) {
            let outcome = self.resolve_in_doubt_then_execute(now, rid, epoch, replica, out);
            self.finish(now, rid, outcome, replica, out);
            return;
        }
        if self.lease.lost && policy != Policy::Client {
            // As the deadline would (plan 43 C2g's review: a system op is
            // settled too, never answered in doubt unsettled at once).
            self.client_deadline(now, rid, false, replica, out);
            return;
        }
        if self.gated(rid, replica) {
            self.clients.get_mut(&rid).expect("present").phase = Phase::Gated;
            return;
        }
        self.route(now, rid, replica, out);
    }

    /// Send an op under another node's delegation to that delegate, if it is reached.
    fn forward_to_delegate(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> bool {
        // (ADR-47, §4.2: not a rid that was ever in an inbox: a drain may
        // still hold its batch, and the lease holder alone is not a
        // designee that could run it beside a drain's refusal.)
        let c = &self.clients[&rid];
        if !self.cfg.delegation || !self.cfg.forwarding || !self.cfg.p2p || c.inbox_ever {
            return false;
        }
        let keys = super::holder::keys_of_op_in(&c.op, replica);
        let Ownership::Delegated(d) = replica.resolve_ownership(&keys) else {
            return false;
        };
        if d.node == self.cfg.node_id || !self.reaches(now, d.node) {
            return false;
        }
        self.stats.deleg_forwarded += 1;
        self.send_forward(now, rid, d.node, d.gen, replica, out);
        true
    }

    /// ADR-44: this node's own op or settle, routed while this node is the
    /// root in a shippable takeover gate (its view closed: it waits for the
    /// open). An open root would execute it here and recall, first, every
    /// generation its keys fall under (`execute_local_outcome` plans the
    /// recall without a redirect: a live, reachable delegate was tried
    /// before the route, and one that answered `NotHolder` naming this node
    /// has disowned the generation). The gate does the same now
    /// (`gate_recall_on_demand` with no redirect), not when it opens.
    /// ADR-44: this node's own settle waits in `Backoff` for the recall its
    /// gate sent on demand, and is routed as a settle again then
    /// (`on_forward_backoff` -> `settle_route`).
    fn gate_hold_settle(&mut self, now: Now, rid: Rid, out: &mut Vec<Action>) {
        self.settle_hold_backoff(now, rid, true, out);
    }

    /// `true`: a recall the op needs is in flight in the gate.
    fn gate_recall_for_own(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> bool {
        if !self.cfg.delegation || self.lease.gate.is_none() {
            return false;
        }
        let Some(op) = self.clients.get(&rid).map(|c| c.op.clone()) else {
            return false;
        };
        let keys = super::holder::keys_of_op_in(&op, replica);
        self.gate_recall_on_demand(now, None, &keys, replica, out)
    }

    /// Whether an earlier op of this node touching a common inode is
    /// still in flight. A replay of a stranded op goes ahead of every other
    /// op that has not left this node yet, whenever it was submitted: it
    /// was acknowledged before anything in flight on its keys was
    /// submitted (the gate kept them behind it then), and those may depend
    /// on it. (An op already sent to the new holder is not held back: it
    /// can still execute before the replay.) Ordered by submission,
    /// a replay waited behind an op that waited for the log to carry its
    /// acceptance by the dead holder — which never came: both waited for
    /// the client deadline (40 s), and the op was answered in doubt
    /// (`fuse-inval-storm` on uring: an unlink behind its own rename). Two
    /// replays go in the order of the queue: the later one may have been
    /// submitted first, and waits for the other (`replay_waits_its_turn`).
    /// So does a client's op whose rid is queued (a drop or a deposition took its
    /// row back, and the client asks for it again): the replays behind its entry
    /// wait for it, and so does the drain, which stops at it. It waits neither for
    /// them nor for an op that is not queued, which may wait for them.
    pub(super) fn gated(&self, rid: Rid, replica: &dyn Replica) -> bool {
        let Some(me) = self.clients.get(&rid) else {
            return false;
        };
        let replay = |c: &ClientOp| matches!(c.origin, Origin::Replay { .. });
        // (The queue's order is that of the list. Unreadable: as if nothing was
        // queued; a replay does not run then, `replay_waits_its_turn`. Looked at once,
        // and only if there is another op on the keys.)
        let queue = std::cell::OnceCell::new();
        let place_of = |rid: Rid| {
            let queue = queue.get_or_init(|| replica.queue_snapshot().ok());
            queue.as_ref().and_then(|queue| queue.place_of(rid))
        };
        let queued = || place_of(rid).is_some();
        let ahead_in_queue = |other: Rid| {
            place_of(other).is_some_and(|place| place_of(rid).is_none_or(|mine| place < mine))
        };
        self.clients.iter().any(|(other, c)| {
            *other != rid
                && !matches!(
                    c.phase,
                    Phase::InboxQueued { .. } | Phase::InboxWaiting { .. }
                )
                && c.keys.overlaps(&me.keys)
                && match (replay(c), replay(me)) {
                    (true, true) => ahead_in_queue(*other),
                    (false, true) => false,
                    (_, false) if queued() => ahead_in_queue(*other),
                    (true, false) => true,
                    (false, false) => c.order < me.order,
                }
        })
    }

    /// An op finished: release the gated ops it was holding back, in
    /// submission order.
    pub(crate) fn release_gated(&mut self, now: Now, replica: &dyn Replica, out: &mut Vec<Action>) {
        let mut ready: Vec<(u64, Rid)> = self
            .clients
            .iter()
            .filter(|(_, c)| c.phase == Phase::Gated)
            .map(|(rid, c)| (c.order, *rid))
            .collect();
        ready.sort_unstable();
        let mut held_any = false;
        for (_, rid) in ready {
            // `finish` below re-enters this method for the ops still
            // gated at that point, so an op later in `ready` may already
            // have been released and finished by that nested pass (M5
            // round 5, long seed 11932: two gated ops behind one that a
            // takeover's acquisition released; the nested pass finished
            // the second and the outer loop indexed a removed entry).
            let Some(c) = self.clients.get_mut(&rid) else {
                continue;
            };
            if c.phase != Phase::Gated || self.gated(rid, replica) {
                continue;
            }
            // ADR-86 (model test): an own tagged op held at the gate behind
            // the very op that just ended in doubt never left: it is tagged
            // with each grant's current id now, and stays here while one of
            // them awaits its rotation (released by `lock_release_deferred`
            // once none does), as at its submit. Sent now under the dying
            // id, it would be a new write under it while the doubted copy
            // can still land. (Held here it keeps its client deadline,
            // unlike one held at its submit: answered `EIO` at it while it
            // waits. A release flush then reattaches its writes and flushes
            // again, `view/flush.rs`.)
            if let Some(c) = self.clients.get_mut(&rid) {
                if c.origin == Origin::Client && !c.settle && !c.tag.is_empty() {
                    for t in &mut c.tag.0 {
                        t.grant = replica.locks().current_id_of(t.grant);
                    }
                    if c.tag.0.iter().any(|t| {
                        replica.locks().rotation_pending(t.grant)
                            || replica.locks().doubt_gated(t.grant)
                    }) {
                        held_any = true;
                        continue;
                    }
                }
            }
            if let Some(epoch) = self.lease.new_mutation_epoch(now, &self.cfg) {
                // A gated resubmission is in doubt like any other: the
                // op it waited behind may have been the takeover gate's
                // own drain of this very rid.
                let outcome = self.resolve_in_doubt_then_execute(now, rid, epoch, replica, out);
                self.finish(now, rid, outcome, replica, out);
                continue;
            }
            // It leaves this node, but not ahead of what came into the queue while it
            // was here: it stays at the gate until that is done. It does not wait for
            // the rows of a delegate that is still there, which streams them itself: it
            // takes its deps afresh, and they name them.
            let c = &self.clients[&rid];
            if !c.settle {
                let table = replica.delegation_table();
                let streamed = |q: &StrandedOp| q.gen != 0 && table.has_gen(q.gen);
                if self.queue_blocks(rid, &c.op, &|q| !streamed(q), replica) {
                    continue;
                }
                if self.queue_blocks(rid, &c.op, &streamed, replica) {
                    self.clients.get_mut(&rid).expect("present").deps_held = true;
                }
                if self.hold_for_lost_deps(now, rid, replica, out)
                    || self.forward_to_delegate(now, rid, replica, out)
                {
                    continue;
                }
            }
            if let Some(c) = self.clients.get_mut(&rid) {
                c.phase = Phase::WaitingLease;
            }
            self.route(now, rid, replica, out);
        }
        if held_any {
            // (The tick polls while one is held: `lock_release_deferred`.)
            self.lock_arm_renew_tick(now, replica, out);
        }
    }

    /// The `deps` a write submitted now carries: the session's (see
    /// `SessionState::deps`), plus, on the root, its own journal.
    ///
    /// ADR-69: when the session's streams overflow (past what the applied
    /// log carries) there are no `deps` to carry: the second part is the
    /// whole of the causal past (`SessionState::deps_wide`), which the op
    /// is held on, and the first a placeholder that names no stream
    /// (its `seq` and `pending` are the session's). Such an op is never
    /// sent, run or routed: not to the delegate, which would not wait for
    /// the streams the placeholder left out, and not to the root, which
    /// orders only after the rows it appended.
    pub(crate) fn fresh_deps(
        &mut self,
        now: Now,
        replay: bool,
        replica: &dyn Replica,
    ) -> (Position, Option<WideDeps>) {
        let (mut deps, mut wide) = match replica.deps() {
            Some(d) => (d, None),
            None => {
                let w = replica.deps_wide();
                (
                    Position {
                        seq: w.seq,
                        pending: w.pending,
                        streams: Streams::NONE,
                    },
                    Some(w),
                )
            }
        };
        // (Without delegation no stream is ever named, and nothing holds. The
        // sims' negative control holds nothing either:
        // `Config::skip_deps_overflow_hold`.)
        if !self.cfg.delegation || self.cfg.skip_deps_overflow_hold {
            wide = None;
        }
        // ADR-55: the rows of other streams that only this root's journal
        // holds, by the store's own word: the op's client can have read each
        // of them, and an op of a stream this node holds waits for them. (Not
        // a replay: it rests on the rows recorded when it first ran.)
        if self.cfg.delegation && !replay {
            for (gen, idx) in self.append_tips(replica) {
                if let Some(w) = wide.as_mut() {
                    let e = w.streams.entry(gen).or_insert(0);
                    *e = (*e).max(idx);
                } else if deps.streams.get(gen).is_none_or(|named| named < idx) {
                    let mut joined = deps.streams;
                    if joined.raise(gen, idx) && joined.len() <= constellation_meta::deps_cap() {
                        deps.streams = joined;
                    } else if !self.cfg.skip_deps_overflow_hold {
                        let mut w = WideDeps {
                            seq: deps.seq,
                            pending: deps.pending,
                            streams: Default::default(),
                        };
                        w.raise_all(&deps.streams);
                        w.streams.insert(gen, idx);
                        deps.streams = Streams::NONE;
                        wide = Some(w);
                    }
                }
            }
        }
        let here = self.position_here(now, replica).unwrap_or_else(|error| {
            // (The op's own premise reads the same rows, and waits.)
            tracing::warn!(node = self.cfg.node_id, %error, "cannot read the last tenure's rows");
            None
        });
        if here > deps.pending {
            deps.pending = here;
            if let Some(w) = wide.as_mut() {
                w.pending = here;
            }
        }
        (deps, wide)
    }

    /// The root's own journal (its local executions, the streams it appended)
    /// is ahead of what it shipped: a delegate orders after all of it. (Its
    /// tenure over, what it left there is still visible, so the op's client can
    /// have read it: ADR-101.)
    fn position_here(
        &self,
        now: Now,
        replica: &dyn Replica,
    ) -> Result<Option<constellation_meta::JournalPos>, MetaError> {
        match self.lease.ship_epoch(now, &self.cfg) {
            Some(epoch) => Ok(replica.journal_position(epoch)),
            None if !self.cfg.delegation => Ok(None),
            None => replica.past_tenure_position(),
        }
    }

    /// What an op submitted now names of a root's journal
    /// ([`ClientOp::rests_on`]): all its client can have read.
    pub(crate) fn named_position(
        &self,
        now: Now,
        replica: &dyn Replica,
    ) -> Result<Option<constellation_meta::JournalPos>, MetaError> {
        let session = match replica.deps() {
            Some(deps) => deps.pending,
            None => replica.deps_wide().pending,
        };
        Ok(session.max(self.position_here(now, replica)?))
    }

    /// The unshipped appends of the streams this node does not execute
    /// itself. When the store cannot say, the root's own cursors stand in:
    /// they reach at least as far.
    fn append_tips(&self, replica: &dyn Replica) -> Vec<(u64, u64)> {
        let held = |gen: u64| {
            self.dl
                .mine
                .get(&gen)
                .is_some_and(|d| !d.stopped && !d.lapsed && !replica.deleg_ended_at_gate(gen))
        };
        replica.unshipped_append_tips(&held).unwrap_or_else(|error| {
            tracing::warn!(node = self.cfg.node_id, %error, "cannot read the unshipped appends");
            let cursors = self.dl.gens.iter().map(|(gen, g)| (*gen, g.cursor));
            let cursors = cursors.map(|(gen, idx)| {
                let cut = replica.void_cut(gen).unwrap_or(u64::MAX);
                (gen, idx.min(cut))
            });
            cursors.filter(|(gen, idx)| *idx > 0 && !held(*gen)).collect()
        })
    }

    /// ADR-69: arm the tick at which a held op looks again
    /// (`delegation_stream_tick_ms`): in `Backoff`, `ForwardBackoff`.
    /// A wait for the log whose row could not be read: the backoff timer
    /// reads it again (`on_forward_backoff`). The phase is left as it is.
    fn arm_log_recheck(&mut self, now: Now, rid: Rid, out: &mut Vec<Action>) {
        if self.clients.get(&rid).is_none_or(|c| c.timer.is_some()) {
            return;
        }
        let at = now.wait.plus(self.cfg.delegation_stream_tick_ms.max(10));
        let timer = self.set_timer_wait(at, Timer::ForwardBackoff(rid), out);
        if let Some(c) = self.clients.get_mut(&rid) {
            c.timer = Some(timer);
        }
    }

    /// The driver could not send the forward `req` (what it must say with it
    /// is unreadable). Nothing reached the holder, so nothing is learnt of it:
    /// the op backs off and is sent again.
    pub(crate) fn on_forward_unsent(&mut self, now: Now, req: OpId, out: &mut Vec<Action>) {
        let Some(rid) = self.by_req.remove(&req) else {
            return;
        };
        let at = now.wait.plus(self.cfg.forward_backoff_ms.max(1));
        let Some(c) = self.clients.get_mut(&rid) else {
            return;
        };
        if !matches!(c.phase, Phase::Forwarded { req: sent, .. } if sent == req) {
            return;
        }
        c.phase = Phase::Backoff;
        // (The holder cannot have run it: no send of this stays open.)
        if c.ns_counted_req == Some(req) {
            c.ns_counted_req = None;
            c.ns_open_sends = c.ns_open_sends.saturating_sub(1);
        }
        self.stats.unreadable_held += 1;
        let timer = self.set_timer_wait(at, Timer::ForwardBackoff(rid), out);
        if let Some(old) = self
            .clients
            .get_mut(&rid)
            .and_then(|c| c.timer.replace(timer))
        {
            self.cancel_timer(old, out);
        }
    }

    pub(super) fn arm_hold_tick(&mut self, now: Now, rid: Rid, out: &mut Vec<Action>) {
        let old = self.clients.get_mut(&rid).and_then(|c| c.timer.take());
        if let Some(t) = old {
            self.cancel_timer(t, out);
        }
        let timer = self.set_timer_wait(
            now.wait.plus(self.cfg.delegation_stream_tick_ms.max(10)),
            Timer::ForwardBackoff(rid),
            out,
        );
        let c = self.clients.get_mut(&rid).expect("present");
        c.phase = Phase::Backoff;
        c.timer = Some(timer);
    }

    /// Whether this op of this node must not leave it now: the guard of every
    /// path that sends, routes or runs one, in case it was not through
    /// `hold_for_lost_deps` first. A client op is held for its `deps`
    /// overflow (ADR-69), a replay for the ones ahead of it. Not a settle.
    pub(super) fn held_back(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> bool {
        let replay = (self.clients.get(&rid))
            .is_some_and(|c| matches!(c.origin, Origin::Replay { .. }) && !c.settle);
        if replay && self.replay_waits_its_turn(now, rid, replica) {
            self.arm_hold_tick(now, rid, out);
            // (Its `deps` are taken afresh each time it is looked at again.)
            self.clients.get_mut(&rid).expect("present").deps_held = true;
            return true;
        }
        let overflowing = self.clients.get(&rid).is_some_and(|c| {
            c.wide.is_some() && !c.settle && !matches!(c.origin, Origin::Replay { .. })
        });
        let held = overflowing && self.hold_for_lost_deps(now, rid, replica, out);
        // No op leaves the node with `deps` truncated by an overflow.
        debug_assert!(
            held || self.clients.get(&rid).is_none_or(|c| {
                c.wide.is_none() || c.settle || matches!(c.origin, Origin::Replay { .. })
            }),
            "an op of this node leaves with its deps overflow unresolved"
        );
        held
    }

    /// Causal order across a generation's end. This node's own
    /// tentatively acknowledged ops (a delegate's acceptance whose
    /// generation ended before the root appended it) are stranded and
    /// replayed by rid; a later write of this node must not overtake
    /// those replays — above all one whose `deps` name such a
    /// transaction (`Replica::deps_lost`), which the void rule alone
    /// would let run first (a `marker-order` marker ahead of its data:
    /// long-delegated seeds 74189, 76967, long-delegated-backup 77901).
    ///
    /// So a client op is held (a backoff, re-checked on its timer) while
    /// this node has replays to settle *ahead of its own entry, if it has
    /// one* (a fast-path row a deposition stranded is resubmitted through
    /// the core by `DurableWait::Lost` and is also queued; held for the
    /// entries behind it, the op and the drain — which waits for a live
    /// client op at the head of the queue — waited for each other until
    /// the client deadline: `load-probe-takeover` under
    /// `pause:lock-lapse+500:10000@b`, 32 of 40 cells); then, if its
    /// `deps` were lost, they are taken afresh — ordering after wherever the replays
    /// landed — and it proceeds. `true`: held. A replay itself is never held
    /// here (for those ahead of it: `held_back`); its own lost `deps`
    /// are refreshed, and so are the recorded rows (`StrandedOp::deps`) of
    /// a generation the log has ended (see `live_rows`).
    ///
    /// ADR-69: an op whose causal past names more streams than a position
    /// holds, past what the applied log carries (`ClientOp::wide`, from
    /// `fresh_deps`, or the queue's rows that do not fit beside its own),
    /// is held here too, on its snapshot, until 8 or fewer remain. A replay
    /// or a settle is not.
    pub(crate) fn hold_for_lost_deps(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> bool {
        if !self.cfg.delegation {
            return false;
        }
        let Some(c) = self.clients.get(&rid) else {
            return false;
        };
        let replay = matches!(c.origin, Origin::Replay { .. });
        // A settle is never held for the overflow: its snapshot is let go.
        if c.settle && c.wide.is_some() {
            if let Some(c) = self.clients.get_mut(&rid) {
                c.wide = None;
            }
            return self.hold_for_lost_deps(now, rid, replica, out);
        }
        let lost = replica.deps_lost(&c.deps);
        let first_hold = !c.deps_held;
        let unsettled = !replay && self.own_replays_unsettled_ahead_of(replica, Some(rid));
        // A client op that is also a queue entry (a deposition stranded its
        // row after the op was resubmitted in doubt) owes the rows its
        // entry recorded of the generations that are still live, as its
        // replay would (`live_rows`): the executor waits for them.
        let queued_owed = if replay {
            Streams::NONE
        } else if let Some(owed) = self.queued_rows_owed(rid, replica) {
            owed
        } else {
            // What the executor must wait for is unknown: looked at again.
            self.stats.unreadable_held += 1;
            self.arm_hold_tick(now, rid, out);
            return true;
        };
        // A replay's recorded rows (`StrandedOp::deps`) of a generation
        // the log has ended are not waited for either: see below.
        let ended = match &c.origin {
            Origin::Replay { deps, .. } => live_rows(deps, replica) != *deps,
            _ => false,
        };
        let mut owing = None;
        if !replay && c.wide.is_none() {
            owing = Some(c.deps.streams.join(&queued_owed));
        }
        // ADR-69: the queue's rows do not fit beside the op's own streams:
        // not dropped (they are what the executor waits for), and not sent
        // short either: the op is held on the whole of them.
        if let Some(None) = owing {
            if !lost && !unsettled && !self.clients[&rid].deps_held && !ended {
                let c = self.clients.get_mut(&rid).expect("present");
                let mut w = WideDeps {
                    seq: c.deps.seq,
                    pending: c.deps.pending,
                    streams: Default::default(),
                };
                w.raise_all(&c.deps.streams);
                w.raise_all(&queued_owed);
                c.wide = Some(w);
                c.deps.streams = Streams::NONE;
            }
        }
        if self.clients.get(&rid).is_some_and(|c| c.wide.is_some()) {
            // ADR-69: held for the overflow of its `deps`, on the snapshot
            // (its causal past is fixed at the submission: taking the
            // session afresh each tick would chase generations that keep
            // arriving). Behind this node's replays first, as any op.
            if unsettled {
                self.stats.deps_lost_holds += 1;
                // The snapshot predates where those replays land: once they
                // have settled it is let go and the session taken afresh
                // (below), as for any op held behind them.
                self.clients.get_mut(&rid).expect("present").deps_held = true;
                self.arm_hold_tick(now, rid, out);
                return true;
            }
            let c = self.clients.get_mut(&rid).expect("present");
            if c.deps_held {
                // Held behind this node's replays, which have settled: the
                // snapshot does not name the rows they landed at. The
                // session is taken afresh below, which snapshots again if
                // it still overflows (once per replay hold, so the hold
                // stays monotone).
                c.wide = None;
                c.wide_counted = false;
            }
        }
        if let Some(c) = self.clients.get_mut(&rid).filter(|c| c.wide.is_some()) {
            let mut w = c.wide.take().expect("checked");
            w.raise_all(&queued_owed);
            match replica.compact_wide(&mut w) {
                WideStep::Fits(p) => {
                    // (The root's journal moved on meanwhile: a delegate
                    // orders after all of it, as `fresh_deps` has it.)
                    c.deps = p;
                    c.wide_counted = false;
                    self.stats.deps_refreshed += 1;
                    if let Some(epoch) = self.lease.ship_epoch(now, &self.cfg) {
                        if let Some(jp) = replica.journal_position(epoch) {
                            let c = self.clients.get_mut(&rid).expect("present");
                            if Some(jp) > c.deps.pending {
                                c.deps.pending = Some(jp);
                            }
                        }
                    }
                    return false;
                }
                WideStep::Holds => {
                    c.wide = Some(w);
                    if !c.wide_counted {
                        c.wide_counted = true;
                        self.stats.deps_overflow_holds += 1;
                    }
                    self.arm_hold_tick(now, rid, out);
                    return true;
                }
                WideStep::Lost => {
                    // A generation the snapshot names ended below the row:
                    // the dependency is lost with it, taken afresh below.
                    c.wide_counted = false;
                }
            }
        } else if !lost && !unsettled && !self.clients[&rid].deps_held && !ended {
            if let Some(Some(joined)) = owing {
                if let Some(c) = self.clients.get_mut(&rid) {
                    c.deps.streams = joined;
                }
            }
            return false;
        }
        if unsettled {
            self.stats.deps_lost_holds += 1;
            if first_hold && tracing::enabled!(tracing::Level::DEBUG) {
                // A silent hold hid a 40 s deadlock once: say what the op
                // waits for (it is also in the op's history, as
                // `+held-for-replays`), by the hold's own rule.
                let queue = replica.pending_replays().unwrap_or_default();
                let own = queue.iter().find(|s| s.rid == rid).map(|s| s.queue_seq);
                let table = replica.delegation_table();
                let waiting_for: Vec<_> = queue
                    .iter()
                    .filter(|s| self.is_unsettled_replay_ahead(s, own, &table))
                    .take(4)
                    .map(|s| (s.rid, s.queue_seq, s.gen))
                    .collect();
                tracing::debug!(
                    node = self.cfg.node_id,
                    ?rid,
                    in_flight = ?self.replay.in_flight,
                    ?waiting_for,
                    "an op is held for this node's replays queued ahead of it"
                );
            }
            self.arm_hold_tick(now, rid, out);
            self.clients.get_mut(&rid).expect("present").deps_held = true;
            return true;
        }
        let (mut deps, fresh_wide) = self.fresh_deps(now, replay, replica);
        // A replay's recorded rows of the generations that are still live
        // stay owed (the delegate re-streams them to the log's root, and
        // the executor waits for them): only the rows of an ended
        // generation are replaced by the fresh session. Which generation
        // ended is the log's word, not this replica's own memory of it:
        // a deposed root's session still holds the cut at which it ended
        // the generation itself (`end_generation`, a `DelegateNodeEnded` that was
        // journaled and never shipped), above the one the successor's
        // `DelegateNodeEnded` made of it in the log, and its `deps_lost` calls the
        // rows between them present while the executor refuses them as
        // lost (long-delegated-backup seed 3585: `Held`, re-sent, forever).
        let mut owed = None;
        let mut wide = None;
        if let Some(Origin::Replay { deps: recorded, .. }) =
            self.clients.get(&rid).map(|c| &c.origin)
        {
            let live = live_rows(recorded, replica);
            deps.streams = live.join(&deps.streams).unwrap_or(live);
            owed = Some(live);
        } else if let Some(mut w) = fresh_wide {
            // ADR-69: the session overflows again: held on its whole.
            w.raise_all(&queued_owed);
            wide = Some(w);
        } else if let Some(joined) = deps.streams.join(&queued_owed) {
            deps.streams = joined;
        } else {
            let mut w = WideDeps {
                seq: deps.seq,
                pending: deps.pending,
                streams: Default::default(),
            };
            w.raise_all(&deps.streams);
            w.raise_all(&queued_owed);
            wide = Some(w);
        }
        tracing::debug!(
            node = self.cfg.node_id,
            ?rid,
            ?deps,
            overflow = wide.is_some(),
            "an op held for this node's replays (or with deps lost with their generation) proceeds with fresh deps"
        );
        self.stats.deps_refreshed += 1;
        if let Some(c) = self.clients.get_mut(&rid) {
            c.deps = deps;
            c.deps_held = false;
            // What the replay still owes is what stays recorded: the next
            // call asks again only when another generation ends.
            if let (Origin::Replay { deps, .. }, Some(live)) = (&mut c.origin, owed) {
                *deps = live;
            }
            if let Some(w) = wide {
                c.deps.streams = Streams::NONE;
                c.wide = Some(w);
                c.wide_counted = false;
            }
        }
        // The session overflows again: held on the new snapshot, looked at
        // on the next tick (not at once: a look that finds an entry lost
        // would take the session afresh again, and what ends that is
        // nothing but the session's own change).
        if let Some(c) = self.clients.get_mut(&rid).filter(|c| c.wide.is_some()) {
            if !c.wide_counted {
                c.wide_counted = true;
                self.stats.deps_overflow_holds += 1;
            }
            self.arm_hold_tick(now, rid, out);
            return true;
        }
        false
    }

    /// Replays this node still has to run (its own stranded ops, not a
    /// refused one waiting for its conflict copy, not another node's
    /// streamed op, not one held while its generation lives — the
    /// delegate re-streams it in order — and not one whose rid is already
    /// in flight as a client op).
    pub(super) fn own_replays_unsettled(&self, replica: &dyn Replica) -> bool {
        self.own_replays_unsettled_ahead_of(replica, None)
    }

    /// [`Self::own_replays_unsettled`], for an op of the given rid: only
    /// the entries the drain replays *before the op's own entry* count
    /// (those with a smaller `queue_seq`; the drain walks the queue in
    /// that order), and so none do for an op at the head of the queue.
    /// An op whose rid is not queued (or `None`: a barrier has no rid)
    /// waits for every entry.
    ///
    /// The distinction is one of liveness. A fast-path row a deposition
    /// strands is a live client op (the `DurableWait::Lost` resubmission)
    /// and a queue entry at once; the drain stops at an entry that is in
    /// flight as a client op, so it never reaches the entries behind it,
    /// and an op held for them is held until its deadline.
    pub(super) fn own_replays_unsettled_ahead_of(
        &self,
        replica: &dyn Replica,
        rid: Option<Rid>,
    ) -> bool {
        // A barrier (no rid) waits for everything, a replay in flight
        // included, without reading the queue.
        if rid.is_none() && self.replay.in_flight.is_some() {
            return true;
        }
        // (Unreadable: unsettled, as any entry could be ahead.)
        let Ok(queue) = replica.pending_replays().inspect_err(|error| {
            tracing::debug!(%error, "the replay queue could not be read: taken as unsettled");
        }) else {
            return true;
        };
        let own = rid.and_then(|rid| queue.iter().find(|s| s.rid == rid).map(|s| s.queue_seq));
        // Plan 46 M0.2 review (MUST 1 b): an entry the drain holds behind a
        // placeholder (R2) can wait for the placeholder's bound; an op
        // waits for it only if it shares a key with it.
        let held = super::replay::held_behind_placeholders(&queue, replica);
        let keys = rid.and_then(|rid| self.clients.get(&rid)).map(|c| &c.keys);
        let held_unrelated = |s: &constellation_meta::StrandedOp| {
            held.contains(&s.queue_seq)
                && keys.is_some_and(|k| !super::replay::entry_keys(s, replica).overlaps(k))
        };
        if self
            .replay
            .in_flight
            .is_some_and(|q| own.is_none_or(|own| q < own))
        {
            return true;
        }
        if queue.is_empty() {
            return false;
        }
        let table = replica.delegation_table();
        queue
            .iter()
            .any(|s| self.is_unsettled_replay_ahead(s, own, &table) && !held_unrelated(s))
    }

    /// The hold's rule for one queue entry: an op whose own entry has
    /// `queue_seq` `own` (none: it has none) waits for `entry` when the
    /// drain replays it first and it is this node's own, not refused, not
    /// held while its generation lives, and not a live client op itself.
    pub(super) fn is_unsettled_replay_ahead(
        &self,
        entry: &constellation_meta::StrandedOp,
        own: Option<u64>,
        table: &constellation_meta::delegation::DelegationTable,
    ) -> bool {
        own.is_none_or(|own| entry.queue_seq < own)
            && entry.refused.is_none()
            // (A placeholder is another node's row awaiting its requester's
            // retry, not a replay of this node's.)
            && !entry.is_await_retry()
            && !entry.foreign
            && !(self.clients.get(&entry.rid))
                .is_some_and(|c| !matches!(c.origin, Origin::Replay { .. }))
            && (entry.gen == 0 || !table.has_gen(entry.gen))
    }

    /// The rows of live generations the queue entry of `rid` recorded (its
    /// `StrandedOp::deps`, `live_rows`); none when the rid is not queued,
    /// `None` when the queue cannot be read.
    fn queued_rows_owed(&self, rid: Rid, replica: &dyn Replica) -> Option<Streams> {
        let queue = replica
            .pending_replays()
            .inspect_err(|error| {
                tracing::warn!(?rid, %error, "the replay queue could not be read: the op is held");
            })
            .ok()?;
        Some(
            queue
                .iter()
                .find(|s| s.rid == rid)
                .map_or(Streams::NONE, |s| live_rows(&s.deps, replica)),
        )
    }

    /// Ops of this node waiting in an S3 inbox with lost `deps`: the root
    /// leaves them there (it will not execute them), so they are withdrawn
    /// and held here (`send_forward` to node 0 = withdraw, then back off).
    pub(crate) fn withdraw_lost_deps_inbox_ops(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let lost: Vec<Rid> = self
            .clients
            .iter()
            .filter(|(_, c)| {
                matches!(c.phase, Phase::InboxWaiting { .. })
                    && !c.inbox_keys.is_empty()
                    && !matches!(c.origin, Origin::Replay { .. })
                    // A settle whose withdrawal is under way writes its own
                    // tombstones: `send_forward` withdraws nothing for it and
                    // each round would leave another inbox batch behind.
                    && !c.settle_withdrawing()
            })
            .filter(|(_, c)| replica.deps_lost(&c.deps))
            .map(|(r, _)| *r)
            .collect();
        for rid in lost {
            tracing::debug!(
                node = self.cfg.node_id,
                ?rid,
                "inbox op's dependency was lost with its generation: withdrawing it"
            );
            if let Some(t) = self.clients.get_mut(&rid).and_then(|c| c.timer.take()) {
                self.cancel_timer(t, out);
            }
            self.send_forward(now, rid, 0, 0, replica, out);
        }
    }

    /// ADR-91 I1 (N-3): `rid`'s tag names each grant under its current id
    /// here (identity for an id with no known lineage).
    fn map_tag_ids(&mut self, rid: Rid, replica: &dyn Replica) {
        if let Some(c) = self.clients.get_mut(&rid) {
            for t in &mut c.tag.0 {
                t.grant = replica.locks().current_id_of(t.grant);
            }
        }
    }

    /// Not the holder: forward if a holder is known and reachable, learn
    /// it if not, submit through its inbox when there is no P2P path, or
    /// take the lease path when forwarding is off.
    pub(crate) fn route(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some((policy, settle)) = self.clients.get(&rid).map(|c| (c.policy, c.settle)) else {
            return;
        };
        // ADR-91 I1 (N-3): every send of an op names each grant of its tag
        // under its current id here. A grant the owner replaced since the op
        // was tagged (an upgrade, a re-affirmation: the old id is dead at the
        // owner) would be refused as lapsed, and a resend, a settle's or a
        // persisted replay's, has no engine reissue behind it (a flush commit
        // went to a conflict copy, a replay was dropped). An id with no known
        // lineage here stays as it is.
        self.map_tag_ids(rid, replica);
        if self.held_back(now, rid, replica, out) {
            return;
        }
        // ADR-44: this node is the root in a shippable takeover gate; the
        // generations the op needs ended are recalled now. A settle whose
        // recall is in flight is asked again here (`on_forward_backoff` ->
        // `settle_route`) once the cut may be journaled, not sent down the
        // lease path, which waits for the open.
        if self.gate_recall_for_own(now, rid, replica, out) && settle {
            self.gate_hold_settle(now, rid, out);
            return;
        }
        // Plan 31 C8: a forward-only node forwards whatever
        // `CONSTELLATION_FORWARD` says.
        if !self.cfg.forwarding && !self.mode.forwards() {
            self.lease_path(now, rid, replica, out);
            return;
        }
        // Plan 30 M5 round 3: an op from a node whose own journal is not
        // shipped yet (an ephemeral clone made at mount, a deposed node's
        // recovery, a rebuild) may depend on records no holder has; a
        // holder would refuse it (`ENOENT`) for state that exists here.
        // Only this node can execute it, after its journal ships — the
        // lease path, which the `ship-pending-journal` acquisition is
        // already on. A non-holder with nothing journaled never pays this.
        // Plan 30 §M11: a delegate's own stream rows are not such work
        // (the root ships them); only undelegated rows count.
        if !replica.journal_is_empty().unwrap_or(false) && replica.journal_has_undelegated() {
            tracing::debug!(
                node = self.cfg.node_id,
                ?rid,
                "unshipped local journal: the op takes the lease path, not a forward"
            );
            self.lease_path(now, rid, replica, out);
            return;
        }
        if policy == Policy::BestEffort && self.lease.cached_holder.is_none() {
            self.finish_in_doubt(now, rid, replica, out);
            return;
        }
        let cached = self.route_holder().filter(|h| *h != self.cfg.node_id);
        match cached {
            Some(holder) if self.reaches(now, holder) => {
                self.send_forward(now, rid, holder, 0, replica, out)
            }
            // A cache naming this node is not trustworthy on its own
            // (nothing invalidates it when the lease is lost); re-read.
            // An unreachable holder needs the lease object too: the
            // inbox is addressed by its epoch.
            _ => {
                if policy == Policy::BestEffort {
                    self.finish_in_doubt(now, rid, replica, out);
                    return;
                }
                if self.epoch_refuses_writes() {
                    // The lease read leads to a forward to nobody or to
                    // the lease path, which cannot end in this epoch.
                    self.refuse_on_lease_path(now, rid, Code::ReadOnly, replica, out);
                    return;
                }
                let read = self.issue_s3(S3Op::LeaseGet, S3For::LearnHolder(rid), out);
                if let Some(c) = self.clients.get_mut(&rid) {
                    c.phase = Phase::LearnHolder;
                    c.learn_read = Some(read);
                }
                self.arm_settle_ask(now, rid, out);
            }
        }
    }

    /// ADR-47 (the requester's inbox liveness rule; not safety-bearing: the
    /// drain decides by the op's `touched_gen`): why `rid` should not be put
    /// in the holder's inbox now, as `(what its keys resolve to, how it
    /// touched a generation)` indexes for the counters, or `None` to put it
    /// there. The drain halts a touched op under a non-stealable grant, and
    /// the halt would keep this node's later batches behind it for the
    /// grant's life; that costs only where this node's table predicts the
    /// halt:
    /// - keys the table gives to the root: held only when a send was routed
    ///   by a generation the table has not applied yet (`touched > max_gen`);
    ///   an op of unknown history, or whose generation the table shows
    ///   ended, goes (the drain at an up-to-date root runs it, with dedup);
    /// - a placed generation: the drain does not halt it (no hold);
    /// - a stealable grant, or a set with one: held.
    ///
    /// A table that lags costs a halted batch, never a final refusal.
    pub(crate) fn inbox_hold(&self, rid: Rid, replica: &dyn Replica) -> Option<(usize, usize)> {
        let c = self.clients.get(&rid)?;
        if c.touched_gen == 0 || self.cfg.inbox_ignores_touched {
            return None;
        }
        let reason = if c.touched_gen == TOUCHED_UNKNOWN {
            0
        } else if c.touched_local {
            2
        } else {
            1
        };
        let placed = |d: &constellation_meta::delegation::Delegation| {
            d.kind == constellation_meta::SubtreeKind::Placed
        };
        let keys = super::holder::keys_of_op_in(&c.op, replica);
        match replica.resolve_ownership(&keys) {
            Ownership::Root => (c.touched_gen != TOUCHED_UNKNOWN
                && c.touched_gen > replica.delegation_table().max_gen())
            .then_some((0, reason)),
            Ownership::Delegated(d) => (!placed(&d)).then_some((1, reason)),
            Ownership::CrossSubtree { involved, .. } => {
                (!involved.iter().all(placed)).then_some((2, reason))
            }
        }
    }

    fn count_inbox_hold(&mut self, (kind, reason): (usize, usize)) {
        let s = &mut self.stats;
        let counter = [
            [
                &mut s.inbox_hold_root_unknown,
                &mut s.inbox_hold_root_sent,
                &mut s.inbox_hold_root_local,
            ],
            [
                &mut s.inbox_hold_nonplaced_unknown,
                &mut s.inbox_hold_nonplaced_sent,
                &mut s.inbox_hold_nonplaced_local,
            ],
            [
                &mut s.inbox_hold_cross_unknown,
                &mut s.inbox_hold_cross_sent,
                &mut s.inbox_hold_cross_local,
            ],
        ];
        *counter
            .into_iter()
            .nth(kind)
            .expect("kind")
            .into_iter()
            .nth(reason)
            .expect("reason") += 1;
    }

    pub(crate) fn on_holder_learned(
        &mut self,
        now: Now,
        rid: Rid,
        read: OpId,
        result: S3Result,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        // Only an op still waiting for this read is routed by it. The read
        // may come back long after it was sent (the response held up on
        // its way), the op meanwhile answered in doubt at its deadline and
        // resubmitted by rid, executed here and parked for its answer's
        // durability: routed again by the late read, it took the lease path
        // and executed a second time, not in doubt (`completed` was not
        // asked), and the client heard the first outcome while the log
        // carried the second (`locks-core-stall-backup-long-slow-lease`
        // seed 671: refused `EEXIST`, then created once the name was gone).
        // (W2 C4: this very read, not any read of the rid: an op woken at a
        // cut and routed again may be waiting for a second one.)
        if !self
            .clients
            .get(&rid)
            .is_some_and(|c| c.phase == Phase::LearnHolder && c.learn_read == Some(read))
        {
            return;
        }
        let object = match result {
            S3Result::LeaseGet(Ok(Some((lease, _)))) => {
                // W2 (M5): a body older than what this node has seen
                // (`note_object`'s verdict; `adopt` records the node's own
                // tenure, so this covers a read served before it) is a read
                // served before a later write; routing by it forwards to a
                // holder that has since released. The op reads again.
                if !self.lease.note_object(&lease) {
                    self.stats.learn_holder_stale_reads += 1;
                    tracing::debug!(
                        node = self.cfg.node_id,
                        ?rid,
                        epoch = lease.epoch,
                        "holder read older than what this node has seen: reading again"
                    );
                    let again = self.issue_s3(S3Op::LeaseGet, S3For::LearnHolder(rid), out);
                    if let Some(c) = self.clients.get_mut(&rid) {
                        c.learn_read = Some(again);
                    }
                    return;
                }
                Some(lease)
            }
            _ => None,
        };
        let live = object
            .as_ref()
            .filter(|lease| lease.holder != 0 && !self.lease.claimable_observed(now, &self.cfg));
        match live {
            Some(lease) if lease.holder != self.cfg.node_id => {
                let holder = lease.holder;
                let epoch = lease.epoch;
                let reaches = self.reaches(now, holder);
                tracing::debug!(
                    node = self.cfg.node_id,
                    ?rid,
                    holder,
                    reaches,
                    inbox = self.cfg.inbox,
                    "holder learned from the lease"
                );
                if reaches {
                    self.send_forward(now, rid, holder, 0, replica, out);
                } else if let Some(hold) = self
                    .cfg
                    .inbox
                    .then(|| self.inbox_hold(rid, replica))
                    .flatten()
                {
                    self.count_inbox_hold(hold);
                    // The inbox drain refuses an op under a designation for
                    // good (journaled, `Refused`), and an op sent to the
                    // designee may have run there: the refusal would
                    // contradict the designee's answer (I1). It waits, as
                    // for the root's `HolderUnreachable` (`on_mutate_reply`),
                    // until the holder's word or its deadlines.
                    self.stats.designation_refusals_held += 1;
                    let timer = self.set_timer_wait(
                        now.wait.plus(self.cfg.forward_timeout_ms.max(10)),
                        Timer::ForwardBackoff(rid),
                        out,
                    );
                    if let Some(c) = self.clients.get_mut(&rid) {
                        c.phase = Phase::Backoff;
                        c.timer = Some(timer);
                        c.designation_held = true;
                    }
                } else if self.cfg.inbox
                    && self
                        .clients
                        .get(&rid)
                        .is_some_and(|c| c.withdraw.is_some_and(|w| w.unacked() && w.started))
                {
                    // A settle's inbox route waits for its tombstones (U1):
                    // the last acknowledgement sends it on
                    // (`on_settle_withdrawn`), or the first window's end
                    // takes the inbox away (`settle_withdraw_gave_up`).
                    if let Some(c) = self.clients.get_mut(&rid) {
                        c.phase = Phase::Backoff;
                        if let Some(w) = c.withdraw.as_mut() {
                            w.route_waiting = Some((epoch, holder));
                        }
                    }
                } else if self.cfg.inbox
                    && !self
                        .clients
                        .get(&rid)
                        .is_some_and(|c| c.settle_withdraw_failed)
                {
                    self.inbox_enqueue(now, rid, epoch, replica, out);
                } else {
                    self.lease_path(now, rid, replica, out);
                }
            }
            // Nobody to forward to (no lease, claimable, or it names us
            // while our view is closed): the lease path.
            _ => {
                self.lease.cached_holder = None;
                self.lease_path(now, rid, replica, out);
            }
        }
    }

    /// ADR-76: the echo a forward of `c` to `to` carries, and the promise it
    /// makes. The holder runs the forward only before `stamp + elapsed +
    /// budget - m` on its own clock, which is before this node's earliest
    /// in-doubt answer because that answer is not given before `now +
    /// budget` ([`Self::finish_in_doubt`] keeps `ClientOp::promised`).
    ///
    /// The budget is what the code guarantees from this send on, per send
    /// (review M1):
    /// - a client op (policy `Client` or `System`) that is not settling: a
    ///   settle window `w`. Its attempts end `w` before its deadline and the
    ///   settle runs at least `w` from whenever it starts, whatever path
    ///   starts it (`SettleUntil`); a budget above `w` buys nothing, since a
    ///   forward delayed more than `w - m` is sent again by the forward
    ///   timer anyway;
    /// - `BestEffort`: none. It ends in doubt at once, so a holder never
    ///   runs one;
    /// - a replay: the rest of its own deadline, up to `w`, and no promise:
    ///   the client heard its answer (`InDoubt`) before the replay existed,
    ///   so no first in-doubt answer can follow.
    ///
    /// A settle carries none: the holder runs nothing for it.
    fn forward_echo(
        c: &mut ClientOp,
        stamps: &std::collections::BTreeMap<NodeId, super::HeldStamp>,
        stats: &mut super::Stats,
        wait: WaitMs,
        to: NodeId,
        (window, client_deadline): (u64, u64),
    ) -> Option<crate::event::Echo> {
        c.echo_origin = None;
        if c.settle {
            return None;
        }
        let Some(&super::HeldStamp {
            stamp,
            heard,
            origin,
        }) = stamps.get(&to)
        else {
            stats.echo_sent_without_stamp += 1;
            return None;
        };
        c.echo_origin = Some(origin);
        let budget_ms = match (c.origin, c.policy) {
            (Origin::Client, Policy::BestEffort) => 0,
            (Origin::Client, _) => window,
            (Origin::Replay { .. }, _) => {
                let left = c.submitted.plus(client_deadline).since(wait);
                u64::try_from(left).unwrap_or(0).min(window)
            }
        };
        if matches!(c.origin, Origin::Client) && budget_ms > 0 {
            let until = wait.plus(budget_ms);
            c.promised = Some(c.promised.map_or(until, |p| p.max(until)));
        }
        Some(crate::event::Echo {
            stamp,
            elapsed_ms: u64::try_from(wait.since(heard)).unwrap_or(0),
            budget_ms,
        })
    }

    /// ADR-76: keeps the stamp of a reply from `from`, with this node's WAIT
    /// reading when the reply was handled (never earlier than its arrival:
    /// the safe side of `elapsed`). Only a stamp the sender minted itself
    /// counts (a reply this node's driver built for itself carries none),
    /// and within one clock of the sender the larger reading wins; across
    /// clocks (a restart) the later receipt does. ADR-88: the same for
    /// every stamp received from its minter (`origin`: a reply or a carrier,
    /// or a log frame's own); one received directly always replaces a
    /// relayed one. No pair is preferred for being the most optimistic: a
    /// fresher reading replaces an older one, so a short suspend the host
    /// did not count never stays in the pair for good (`clock.rs` P2).
    /// Whether the stamp was kept.
    fn note_stamp_as(
        &mut self,
        now: Now,
        from: NodeId,
        stamp: Option<crate::event::Stamp>,
        origin: super::StampOrigin,
    ) -> bool {
        let Some(stamp) = stamp else {
            return false;
        };
        if from == self.cfg.node_id {
            return false;
        }
        if stamp.node != from {
            self.stats.echo_stamps_ignored += 1;
            return false;
        }
        if self.echo_stamps.get(&from).is_some_and(|h| {
            h.origin.is_direct() && h.stamp.clock == stamp.clock && h.stamp.honour >= stamp.honour
        }) {
            return false;
        }
        self.echo_stamps.insert(
            from,
            super::HeldStamp {
                stamp,
                heard: now.wait,
                origin,
            },
        );
        true
    }

    fn note_stamp(&mut self, now: Now, from: NodeId, stamp: Option<crate::event::Stamp>) {
        self.note_stamp_as(now, from, stamp, super::StampOrigin::Direct);
    }

    /// ADR-88: the stamps a node relays in a frame it sent: nodes it heard
    /// from directly. They fill an entry nothing is held for, or replace a
    /// relayed one of the same clock with a larger reading; one of another
    /// clock (a restart this node cannot order) replaces a relayed entry
    /// only when the same node relayed it (frames of one subscription are
    /// ordered); a stamp received directly is never displaced, and the
    /// stamp of this node or of the relaying node (which minted its own for
    /// itself) is not taken. The receipt is this step's WAIT reading, as for
    /// a reply: a frame was never read before the step that handles it.
    fn note_relayed(&mut self, now: Now, from: NodeId, relayed: &[crate::event::Stamp]) {
        for &s in relayed {
            if s.node == self.cfg.node_id || s.node == from {
                continue;
            }
            let take = match self.echo_stamps.get(&s.node) {
                None => true,
                Some(h) if h.stamp.clock != s.clock => {
                    let same_relayer = h.origin == super::StampOrigin::Relayed { via: from };
                    if !same_relayer {
                        self.stats.echo_relay_other_clock += 1;
                    }
                    same_relayer
                }
                Some(h) if h.origin.is_direct() => {
                    self.stats.echo_relay_kept_direct += 1;
                    false
                }
                Some(h) => s.honour > h.stamp.honour,
            };
            if take {
                self.echo_stamps.insert(
                    s.node,
                    super::HeldStamp {
                        stamp: s,
                        heard: now.wait,
                        origin: super::StampOrigin::Relayed { via: from },
                    },
                );
                self.stats.echo_stamps_relayed_in += 1;
            }
        }
    }

    /// ADR-88: every stamp a peer's message carries, before anything else
    /// is decided about the message: a refused, stale or dropped message's
    /// stamp was really received. (The reply's is noted by
    /// `on_mutate_reply`.)
    pub(crate) fn note_carrier_stamps(&mut self, now: Now, from: NodeId, msg: &PeerMsg) {
        let carried = match msg {
            PeerMsg::LogStream { stamp, relayed, .. } => {
                if self.note_stamp_as(now, from, *stamp, super::StampOrigin::Frame) {
                    self.stats.echo_stamps_from_frames += 1;
                }
                self.note_relayed(now, from, relayed);
                return;
            }
            PeerMsg::LogSubscribe { stamp, .. }
            | PeerMsg::DelegRenew { stamp, .. }
            | PeerMsg::DelegateStream { stamp, .. }
            | PeerMsg::BackupAck { stamp, .. } => *stamp,
            _ => return,
        };
        if self.note_stamp_as(now, from, carried, super::StampOrigin::Direct) {
            self.stats.echo_stamps_from_carriers += 1;
        }
    }

    pub(crate) fn send_forward(
        &mut self,
        now: Now,
        rid: Rid,
        holder: NodeId,
        routed_gen: u64,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        // (Withdrawing from the inbox, `holder == 0`, sends nothing.)
        let asks = (self.replay_asks(rid, replica)).filter(|_| holder != 0);
        if holder != 0
            && (self.held_back(now, rid, replica, out)
                || (asks.is_none() && self.replay_stays_here(now, rid, false, replica, out)))
        {
            return;
        }
        self.map_tag_ids(rid, replica);
        let req = self.op_id();
        let timer = self.set_timer_wait(
            now.wait.plus(self.cfg.forward_timeout_ms),
            Timer::ForwardTimeout(rid),
            out,
        );
        let floor = self.forward_floor(now, rid, replica);
        let acked_through = floor.floor;
        let from_journal = self
            .clients
            .get(&rid)
            .is_some_and(|c| matches!(c.origin, Origin::Replay { .. }));
        let (window, client_deadline) = (self.dl_t().settle_window, self.dl_t().client_deadline);
        let Some(c) = self.clients.get_mut(&rid) else {
            return;
        };
        // ADR-47: the rid is touched by the generation this send is routed
        // by from here on, whether the send leaves now or after the batch
        // withdrawal below; the value travels with it.
        c.touched_gen = c.touched_gen.max(routed_gen);
        // (A settle's tombstones are written alongside it, by its own
        // withdrawal: it executes nothing, so the batch needs none first.)
        let settle_withdrawing = c.settle_withdrawing();
        if let Some(&key) = c.inbox_keys.first().filter(|_| !settle_withdrawing) {
            // Withdraw the durable batches (one at a time, every one the
            // rid was submitted in) before the holder can see the op
            // twice: a drain that read one later would find no
            // `completed` witness for a P2P refusal and execute it again.
            if c.inbox_keys.len() > 1 && !matches!(c.phase, Phase::InboxWithdraw { .. }) {
                self.stats.inbox_multi_batch_withdrawals += 1;
            }
            // Withdrawn by overwriting the batch with a tombstone, not by
            // DELETE: the key stays taken, so the holder's GET-next reads
            // past it to this node's later batches instead of stopping at
            // a hole (co-batched ops are re-submitted by
            // `on_inbox_withdrawn`).
            c.phase = Phase::InboxWithdraw {
                holder,
                gen: routed_gen,
            };
            self.cancel_timer(timer, out);
            self.inbox.pending.remove(&rid);
            self.issue_tombstone(now, rid, key, out);
            return;
        }
        if holder == 0 {
            // `withdraw_lost_deps_inbox_ops`: withdrawn; back off, where
            // `hold_for_lost_deps` decides.
            c.phase = Phase::Backoff;
            self.cancel_timer(timer, out);
            let t = self.set_timer_wait(
                now.wait.plus(self.cfg.delegation_stream_tick_ms.max(10)),
                Timer::ForwardBackoff(rid),
                out,
            );
            self.clients.get_mut(&rid).expect("present").timer = Some(t);
            return;
        }
        c.phase = Phase::Forwarded { req, holder };
        // (As a settle it runs nothing, and from the holder of its names it is only
        // asked after.)
        let settle = c.settle || asks.is_some();
        c.fwd_settle = settle.then_some(req);
        c.timer = Some(timer);
        c.mark_sent();
        // ADR-77: a non-settle forward routed by a generation may run at its
        // holder; it stays open until the holder says it ran nothing.
        c.ns_counted_req = (!settle && routed_gen != 0).then_some(req);
        if c.ns_counted_req.is_some() {
            c.ns_open_sends = c.ns_open_sends.saturating_add(1);
        }
        let (deps, rests_on) = (c.deps, c.rests_on);
        let echo = Self::forward_echo(
            c,
            &self.echo_stamps,
            &mut self.stats,
            now.wait,
            holder,
            (window, client_deadline),
        );
        self.by_req.insert(req, rid);
        out.push(Action::Send {
            to: holder,
            msg: PeerMsg::MutateRequest {
                req,
                rid,
                op: c.op.clone(),
                acked_through,
                deps,
                applied: replica.applied_seq().unwrap_or(0),
                tag: c.tag.clone(),
                settle,
                // (Its own generation says that it only asks: `Core::delegate_asks`.)
                routed_gen: asks.unwrap_or(routed_gen),
                touched_gen: c.touched_gen,
                inbox_ever: c.inbox_ever,
                echo,
                df: crate::event::DoubtFence {
                    pins: floor.pins,
                    from_journal,
                    rests_on,
                },
            },
        });
        // The delegate parks this op until this root's log brings the
        // journal rows its `deps` name (`fresh_deps`): ask for the round
        // that ships them now. One round in flight with at most one after
        // it, as for any nudge; only its start is earlier.
        if deps.pending.is_some() {
            self.ship_for_waiter(now, replica, out);
        }
    }

    /// An op waits for rows of this root's journal: ask for the round that
    /// ships them now. The round takes the whole journal, for every op that
    /// waits; one that arrives while a round is in flight asks for one more
    /// after it, however many arrive.
    pub(crate) fn ship_for_waiter(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if let Some(epoch) = self.lease.ship_epoch(now, &self.cfg) {
            if replica.journal_position(epoch).is_some() {
                self.ship_for_forward = true;
                self.nudge(now, out);
            }
        }
    }

    // ---- the forward's outcomes ----

    /// Plan 43 C2 (§5.3): a shadow or hint installed for an answer its
    /// sequencer did not say is committed. A non-stealable sequencer's — a
    /// designee or a sticky holder (`gen` names a designation) — is one by
    /// design, to its own node's clients only (ADR-87: an answer to another
    /// node is committed: the log, or an epoch group of two members or more,
    /// holds the row), and counted apart; any other is an answer outside the
    /// commit rule: counted and warned once, so a sequencer that still gives
    /// one is seen.
    /// Plan 46 M1.4 step 5: whether an answer (not `committed`) came from a
    /// designee or a sticky holder. An uncommitted answer in an open epoch is
    /// no longer one (a hold with two members or more answers committed).
    ///
    /// ADR-55 (M2): the holder's reply says so itself (`said`): it knows its
    /// grant is non-stealable, while the requester's table may not list the
    /// generation yet (the root's own grant is minted and used before a far
    /// requester reads its record). The table is the requester's other
    /// witness, for a reply that did not say.
    fn answered_non_stealable(
        &self,
        committed: bool,
        said: bool,
        gen: u64,
        replica: &dyn Replica,
    ) -> bool {
        !committed
            && gen != 0
            && (said
                || replica
                    .delegation_table()
                    .iter()
                    .any(|d| d.gen == gen && d.non_stealable()))
    }

    fn note_ungated_shadow(
        &mut self,
        from: NodeId,
        rid: Rid,
        (committed, said): (bool, bool),
        gen: u64,
        replica: &dyn Replica,
    ) {
        if committed {
            return;
        }
        if self.answered_non_stealable(committed, said, gen, replica) {
            self.stats.ungated_shadows_non_stealable += 1;
            return;
        }
        self.stats.ungated_shadows += 1;
        if self.stats.ungated_shadows == 1 {
            tracing::warn!(
                node = self.cfg.node_id,
                from,
                ?rid,
                "installed a shadow for an answer its sequencer did not say is committed"
            );
        }
    }

    /// An accepted reply whose records are not installed as a shadow: the
    /// log (or the holder's stream) delivers the transaction, and the op is
    /// answered when it has. Whether the op's effect is in this replica's
    /// log prefix already, the stream carried it here ahead of the reply, or
    /// this node waits (`Phase::AwaitingLog`).
    ///
    /// Nothing here claims coverage for the records' keys unless the
    /// transaction is in place already (the log's or the stream's): a skipped
    /// shadow lacks the effect it would stand for.
    fn accepted_awaits_log(
        &mut self,
        now: Now,
        rid: Rid,
        (from, epoch, records, position): (NodeId, Epoch, Vec<LogRecord>, Position),
        own_chunks: OwnChunks,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if replica.completed_position(rid).ok().flatten().is_some() {
            // Delivered by the log already; the rest of what the
            // holder evaluated against normally came with it.
            self.observe_reply(now, rid, position, &own_chunks, replica, out);
            self.finish_as(
                now,
                rid,
                MutateOutcome::Accepted { epoch, records },
                AnswerSource::Relayed { from },
                replica,
                out,
            );
            return;
        }
        self.stats.awaited_log += 1;
        // Plan 30 §M9 (the OVH run's finding 4): the holder's
        // pre-S3 stream carried the transaction here ahead of
        // this reply — installed already, in the holder's order.
        if self.adopt_streamed(rid, &position, replica) {
            replica.note_covering(KeySet::from_records(&records), position);
            self.finish_as(
                now,
                rid,
                MutateOutcome::Accepted { epoch, records },
                AnswerSource::Relayed { from },
                replica,
                out,
            );
            return;
        }
        let c = self.clients.get_mut(&rid).expect("present");
        c.phase = Phase::AwaitingLog { epoch, position };
        // What the pre-S3 stream brings (`answer_awaiting_streamed`)
        // is this sequencer's own transaction, its answer passed on;
        // an outcome read from the log is the log's
        // (`answer_awaiting_log`).
        c.answered_by = Some(AnswerSource::Relayed { from });
        // Chunk metered-own-rows (OVH run 31): a replay of a
        // stranded op waits for a transaction the sequencer's
        // stream may have carried here already — before this
        // node's deposition was recovered (a deposed holder drops
        // the new holder's stream, and its recovery rolls back
        // what it installed), so it is gone here and the stream
        // does not resend it. Answered `Streamed`, each replay
        // waited out the safety timer (10 s) before its upload,
        // one after another (the queue replays one op at a time),
        // and a close queued behind seven of them hit its 120 s
        // deadline. Replays are rare (a takeover's stranded ops):
        // upload at once.
        let own_chunks = match own_chunks {
            OwnChunks::Streamed(inos) if matches!(c.origin, Origin::Replay { .. }) => {
                OwnChunks::Upload(inos)
            }
            own => own,
        };
        self.await_own_records(now, rid, own_chunks, out);
        self.nudge(now, out);
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn on_mutate_reply(
        &mut self,
        now: Now,
        from: NodeId,
        req: OpId,
        outcome: MutateOutcome,
        (base, position, gen, own_chunks, own_rows, (committed, said_non_stealable)): (
            Option<crate::ids::Seq>,
            Position,
            u64,
            OwnChunks,
            Option<constellation_meta::OwnRows>,
            (bool, bool),
        ),
        stamp: Option<crate::event::Stamp>,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        // ADR-76: any stamp this node really received is safe to keep, a
        // reply to a forward no longer current included.
        self.note_stamp(now, from, stamp);
        let Some(rid) = self.by_req.remove(&req) else {
            return;
        };
        self.note_undecided(now, rid, from, &outcome, replica);
        let Some(c) = self.clients.get_mut(&rid) else {
            return;
        };
        // TFIX R2: the answer to a settle's forward that timed out. The
        // request is unmapped for good (above); the answer counts only if
        // it is the committed, definitive answer of the node asked, the
        // settle is still where the in-time answer would be taken from,
        // and no inbox copy or its withdrawal is outstanding. It then runs
        // the same code as an in-time answer.
        let mut late_adopted = false;
        if let Some(i) = c.late_reqs.iter().position(|l| l.req == req) {
            let late = c.late_reqs.remove(i);
            let definitive = matches!(
                outcome,
                MutateOutcome::Accepted { .. }
                    | MutateOutcome::Errno(_)
                    | MutateOutcome::Exists { .. }
                    | MutateOutcome::Abandoned
            );
            let adoptable = definitive
                && committed
                && gen == 0
                && from == late.to
                && c.settle
                && matches!(c.phase, Phase::Forwarded { .. } | Phase::Backoff)
                && c.inbox_keys.is_empty()
                && c.withdraw.as_ref().is_none_or(|w| !w.unacked());
            if !adoptable {
                tracing::debug!(
                    node = self.cfg.node_id,
                    ?rid,
                    from,
                    ?outcome,
                    "a late answer to a timed-out settle forward is not adopted"
                );
                // ADR-87 (3.1, amended in the sweep round, seed 160): it is
                // still the word of a node that is alive and has not let go of
                // the op. When that node is the one this op waits for, the
                // wait is refreshed as a current answer refreshes it
                // (`undecided_at` was refreshed above). Nothing else of the
                // late answer is taken.
                if matches!(
                    outcome,
                    MutateOutcome::AwaitingArchive { .. }
                        | MutateOutcome::Held {
                            kind: HoldKind::Plain
                                | HoldKind::Gate
                                | HoldKind::Releasing
                                | HoldKind::Archive,
                            ..
                        }
                ) {
                    if let Some(aw) = c.archive_wait.as_mut().filter(|aw| aw.node == from) {
                        aw.heard = aw.heard.max(now.wait);
                    }
                }
                return;
            }
            tracing::debug!(
                node = self.cfg.node_id,
                ?rid,
                from,
                ?outcome,
                "a late committed answer to a timed-out settle forward is adopted"
            );
            let old = match c.phase {
                Phase::Forwarded { req: old, .. } => Some(old),
                _ => None,
            };
            let timer = c.timer.take();
            c.phase = Phase::Forwarded { req, holder: from };
            late_adopted = true;
            if let Some(old) = old {
                self.by_req.remove(&old);
            }
            if let Some(t) = timer {
                self.cancel_timer(t, out);
            }
        }
        let carrier = self.pr.carried.map(|c| c.node);
        let timeout = i64::try_from(self.cfg.forward_timeout_ms).unwrap_or(i64::MAX);
        let Some(c) = self.clients.get_mut(&rid) else {
            return;
        };
        // ADR-58 follow-up: a probe's answer that names a holder or says an
        // outcome stands for the forward; a refusal to answer is only heard.
        if c.probe.is_some_and(|(r, ..)| r == req) {
            c.probe = None;
            if matches!(
                outcome,
                MutateOutcome::NotHolder { holder: 0 }
                    | MutateOutcome::Busy
                    | MutateOutcome::Held {
                        kind: HoldKind::Gate | HoldKind::Releasing,
                        ..
                    }
            ) {
                // A probe is routed 0: a `NotHolder { 0 }` to it says `from` is
                // not the root now (`not_root`); any other answer lifts that.
                if matches!(outcome, MutateOutcome::NotHolder { .. }) {
                    c.deny_root(from, now.wait, false, timeout);
                } else {
                    c.not_root.retain(|e| e.node != from);
                }
                // ADR-79, ADR-83: a takeover gate's or a releasing root's
                // `Held` is heard as a `Busy` is (no adoption, no hint: the
                // rotation moves on), but its outwait holds the second
                // deadline, capped.
                if let MutateOutcome::Held {
                    kind: HoldKind::Gate | HoldKind::Releasing,
                    outwait_ms: Some(d),
                    ..
                } = &outcome
                {
                    if self.settle_outwait(now, rid, *d, out) {
                        self.stats.settles_extended_for_outwait += 1;
                    }
                }
                self.note_p2p_result(now, from, true);
                return;
            }
            // ADR-78: the tick's probe stands for the forward only when it
            // brings an outcome. Any other answer (a redirect, `Held`, a
            // refusal to answer) is only heard: adopting it moved the op out
            // of `WaitingLease` or `AcquireRetry`, where the deadline's claim
            // extension and the cut's wake wait for it.
            if c.probe_tick
                && !matches!(
                    outcome,
                    MutateOutcome::Accepted { .. }
                        | MutateOutcome::Errno(_)
                        | MutateOutcome::Exists { .. }
                        | MutateOutcome::Abandoned
                )
            {
                match outcome {
                    // (A node that names another is no root; the carrier
                    // that does is denied too, as no takeover answers so.)
                    MutateOutcome::NotHolder { holder } if holder != 0 && holder != from => {
                        if Some(from) == carrier {
                            c.deny_root(from, now.wait, true, timeout);
                        } else {
                            c.not_root.retain(|e| e.node != from);
                        }
                        if holder != self.cfg.node_id {
                            c.ask_hint = Some(holder);
                        }
                    }
                    MutateOutcome::Held { .. } => {
                        c.not_root.retain(|e| e.node != from);
                        c.ask_hint = Some(from);
                    }
                    _ => c.not_root.retain(|e| e.node != from),
                }
                // ADR-82: a sequencer's own `Held` that says how long it holds
                // the op (step 13's, a commit wait's) holds the second
                // deadline too, capped; heard, not adopted.
                if let MutateOutcome::Held {
                    outwait_ms: Some(d),
                    ..
                } = &outcome
                {
                    if self.settle_outwait(now, rid, *d, out) {
                        self.stats.settles_extended_for_outwait += 1;
                    }
                }
                self.note_p2p_result(now, from, true);
                return;
            }
            // ADR-78: only a phase that waits for an answer adopts it; an op
            // that won the lease meanwhile (`Recalling`, a park) keeps its
            // own, and the answer is dropped (the request is unmapped above).
            if !matches!(
                c.phase,
                Phase::Forwarded { .. }
                    | Phase::Backoff
                    | Phase::LearnHolder
                    | Phase::WaitingLease
                    | Phase::AcquireRetry
            ) {
                return;
            }
            c.ask_k = 0;
            if let Some(t) = c.ask_timer.take() {
                self.cancel_timer(t, out);
            }
            let Some(c) = self.clients.get_mut(&rid) else {
                return;
            };
            let old = match c.phase {
                Phase::Forwarded { req: old, .. } => Some(old),
                _ => None,
            };
            let timer = c.timer.take();
            c.phase = Phase::Forwarded { req, holder: from };
            c.fwd_settle = c.probe_settle.then_some(req);
            // ADR-84: an op its probe answered has no route left to go on
            // with: its withdrawal's tombstones still run, but the route that
            // waited for them (`route_waiting`) must not send it round again.
            if let Some(w) = c.withdraw.as_mut() {
                w.route_waiting = None;
            }
            // (Counted for an outcome only: the final ask also adopts a
            // redirect or a `Held`, which ends nothing.)
            let beside_batches = !c.inbox_keys.is_empty()
                && matches!(
                    outcome,
                    MutateOutcome::Accepted { .. }
                        | MutateOutcome::Errno(_)
                        | MutateOutcome::Exists { .. }
                        | MutateOutcome::Abandoned
                );
            if let Some(old) = old {
                self.by_req.remove(&old);
            }
            if let Some(t) = timer {
                self.cancel_timer(t, out);
            }
            let Some(c) = self.clients.get_mut(&rid) else {
                return;
            };
            c.mark_sent();
            c.redirected = 0;
            if beside_batches {
                self.stats.settle_inbox_asks_adopted += 1;
            }
        }
        let Some(c) = self.clients.get_mut(&rid) else {
            return;
        };
        if !matches!(c.phase, Phase::Forwarded { req: r, .. } if r == req) {
            return;
        }
        // ADR-87 (S10): a settle is exempt from `AwaitingArchive`, so this is
        // a late reply. It closes its send and changes nothing else: the
        // settle's phase and timer stay.
        if c.settle && matches!(outcome, MutateOutcome::AwaitingArchive { .. }) {
            c.close_open_send(req);
            return;
        }
        if let Some(t) = c.timer.take() {
            self.cancel_timer(t, out);
        }
        let own_chunks = self.settle_own_rows(rid, own_chunks, own_rows.as_ref(), replica);
        self.stats.forwards_ok += 1;
        self.note_p2p_result(now, from, true);
        // Plan 30 §M11: whatever the reply installs here, this client's
        // next write orders after the answering sequencer's position.
        replica.note_frontier(&position);
        if gen == 0
            && !late_adopted
            && !matches!(
                outcome,
                MutateOutcome::NotHolder { .. }
                    | MutateOutcome::Busy
                    | MutateOutcome::Held {
                        kind: HoldKind::Gate | HoldKind::Releasing,
                        ..
                    }
            )
        {
            // (ADR-79: nor does a takeover gate's `Held`: the gated node may
            // have been deposed without knowing it yet. ADR-83: nor a
            // releasing root's: its release may land.)
            // (A late answer is old evidence of who holds the lease: not
            // cached, as a stale holder would take this node's lock renewals,
            // below.)
            // Plan 30 §M11: a delegate's reply says nothing about the
            // lease; only the root's names the holder. Nor does a
            // refusal to execute: a recalled delegate answers its parked
            // ops `NotHolder` with no generation, and cached as the
            // holder, it took this node's lock renewals for the rest of
            // an S3 cut (`locks-blips-tight-delegated` seed 3117: two
            // former delegates each sent the other their renewals until
            // the grant lapsed under its I/O; chunk delegate-fenced-io).
            self.lease.name_holder(from, self.clk.honour);
        }
        let applied = replica.applied_seq().unwrap_or(0);
        // The base this replica has applied: the premise the holder
        // evaluated the op on is here, so a shadow or hint of its records
        // stands for the effect. Under the test-only knob a reply on a
        // base this replica lacks is installed and answered all the same
        // (`base_ok`), but its premise is not here, so it never covers.
        let base_held = base.is_some_and(|b| applied >= b);
        let base_ok = self.cfg.speculate_on_stale_base || base_held;
        tracing::debug!(
            node = self.cfg.node_id,
            ?rid,
            from,
            gen = %constellation_meta::delegation::GenLabel::of(gen),
            ?base,
            ?position,
            applied,
            base_ok,
            base_held,
            ?outcome,
            "forward reply"
        );
        if !matches!(
            &outcome,
            MutateOutcome::Held {
                kind: HoldKind::Plain | HoldKind::Gate | HoldKind::Archive,
                ..
            }
        ) {
            // ADR-58 C3: only a `Held` that says so labels a settle. (ADR-83:
            // a releasing root's `Held` stands for a `Busy` here too.)
            if let Some(c) = self.clients.get_mut(&rid) {
                c.unsay_mine();
                if c.settle {
                    c.lost_chunk_held = false;
                    c.last_held_lost_chunk = None;
                }
            }
        }
        if matches!(&outcome, MutateOutcome::Accepted { .. }) {
            // The latest acceptance decides: a root's after a delegate's
            // leaves the op awaiting the root's log, not a delegate's rows.
            if let Some(c) = self.clients.get_mut(&rid) {
                c.accepted_by_delegate = gen != 0;
            }
        }
        if self.archive_wait_hears(now, rid, from, (&outcome, gen), replica, out) {
            return;
        }
        match outcome {
            MutateOutcome::Accepted { epoch, records } if !base_ok || records.is_empty() => {
                // The holder evaluated the op against state this replica
                // has not applied: installing the records now would put
                // them ahead of records they follow. The log delivers
                // them in order; answer when it has.
                //
                // No records: the holder's `completed` dedup answer (an
                // op it executed before). There is nothing to install,
                // and a shadow of nothing would stand for the op's
                // effect: the holder's stream then adopts it in place by
                // rid and the transaction is never applied here
                // (`delegated-backup+links+stalebase` seed 138: a
                // deposed root's replay of a delegate's create was
                // answered from dedup, and the create was lost on that
                // replica). Wait for the log, or the stream, instead.
                self.accepted_awaits_log(
                    now,
                    rid,
                    (from, epoch, records, position),
                    own_chunks,
                    replica,
                    out,
                );
            }
            MutateOutcome::Accepted { epoch, records } => {
                let Some((op, tag)) = self
                    .clients
                    .get(&rid)
                    .map(|c| (c.op.clone(), c.tag.clone()))
                else {
                    return;
                };
                let answer = (
                    committed,
                    self.answered_non_stealable(committed, said_non_stealable, gen, replica)
                        .then_some(now.wall.0),
                );
                match replica.install_shadow(rid, epoch, gen, &op, &tag, &records, answer) {
                    Ok(ShadowInstall::Installed) => {
                        tracing::debug!(node = self.cfg.node_id, ?rid, epoch, "shadow installed");
                        self.stats.shadows_installed += 1;
                        self.note_ungated_shadow(
                            from,
                            rid,
                            (committed, said_non_stealable),
                            gen,
                            replica,
                        );
                        // Plan 30 §M6 (coordinator decision 2): installed
                        // effects do not raise `observed` when the shadow
                        // covers its keys (the parent directory's
                        // attributes included) up to the reply's position.
                        // It covers only on a base this replica has
                        // applied: that is when the holder's premise is
                        // here, so the records stand for the effect (a
                        // stale-base reply's records may apply as a no-op
                        // on a missing source, or have none to apply).
                        // Otherwise reads wait for the log (read-your-writes
                        // ryw464, `speculate_on_stale_base` only).
                        if base_held {
                            replica.note_covering(KeySet::from_records(&records), position);
                        } else {
                            self.stats.stale_base_uncovered += 1;
                            self.observe_reply(now, rid, position, &own_chunks, replica, out);
                        }
                        self.finish_as(
                            now,
                            rid,
                            MutateOutcome::Accepted { epoch, records },
                            AnswerSource::Relayed { from },
                            replica,
                            out,
                        );
                    }
                    Ok(ShadowInstall::InLog) => {
                        // Not installed: the completion is already in the
                        // log prefix, which is fine.
                        self.observe_reply(now, rid, position, &own_chunks, replica, out);
                        self.finish_as(
                            now,
                            rid,
                            MutateOutcome::Accepted { epoch, records },
                            AnswerSource::Relayed { from },
                            replica,
                            out,
                        );
                    }
                    Ok(ShadowInstall::QueuedBehindTakeover) => {
                        // This node took the lease at a higher epoch and
                        // queued the op for replay (plan 30 §M3b): the lease
                        // path executes it here at once by the same rid.
                        self.stats.queued_behind_takeover += 1;
                        self.lease_path(now, rid, replica, out);
                    }
                    Ok(ShadowInstall::Unapplied) => {
                        // The records skipped on this replica's state (a
                        // stale-base reply): nothing was installed, and
                        // nothing covers their keys. Wait for the log, as a
                        // reply whose base is not applied does.
                        self.stats.shadows_unapplied += 1;
                        self.accepted_awaits_log(
                            now,
                            rid,
                            (from, epoch, records, position),
                            own_chunks,
                            replica,
                            out,
                        );
                    }
                    Err(error) => {
                        tracing::warn!(%error, node = self.cfg.node_id, ?rid, "failed to install shadow");
                        // ADR-88 (DF2): the sequencer accepted the op, so an
                        // `EIO` here tells the caller an executed write
                        // failed. The op waits for its row in the log, as a
                        // reply on an unapplied base does, and is answered
                        // `Accepted` from it (in doubt at its deadline as on
                        // main until the doubt wait). If this replica cannot
                        // apply the log, its fail-stop applies.
                        self.stats.shadow_install_waits += 1;
                        self.accepted_awaits_log(
                            now,
                            rid,
                            (from, epoch, records, position),
                            own_chunks,
                            replica,
                            out,
                        );
                    }
                }
            }
            MutateOutcome::Busy => self.retry_or_lease(now, rid, replica, out),
            // ADR-47: the answering node holds the keys under `fenced` and
            // was not routed by it; nothing ran. Not an attempt, and not a
            // holder to cache. Sent again routed by that generation, at most
            // twice; past that the op is routed afresh (table, cache, lease).
            MutateOutcome::Fenced { gen: fenced } => {
                let bounced = self.clients.get_mut(&rid).map(|c| {
                    c.close_open_send(req);
                    c.fence_bounces += 1;
                    c.fence_bounces
                });
                // (ADR-47, the inbox rule: a rid that was ever in an inbox
                // runs through the lease holder alone. The answering node
                // is a designee, not the lease holder: it is dropped from
                // the cache and the rid is routed afresh, never resent to it
                // by its generation. An execution there would not be seen by
                // a drain that still holds the rid's batch. A settle is
                // included unless the rid touched a generation before it:
                // rule 2's settle sentence has the root decide a settle of an
                // untouched inbox-ever rid (`inbox_only` at the root), and a
                // resend routed by the designee's generation would touch the
                // rid there alone and have it refused for good beside the
                // drain's own refusal of the batch copy.)
                let (ever, settle, touched) =
                    self.clients.get(&rid).map_or((false, false, 0), |c| {
                        (c.inbox_ever, c.settle, c.touched_gen)
                    });
                let settle_untouched = ever && settle && touched == 0;
                if ever && (!settle || settle_untouched) {
                    if settle_untouched {
                        self.stats.inbox_ever_settle_rerouted += 1;
                    } else {
                        self.stats.inbox_ever_rerouted += 1;
                    }
                    if self.lease.cached_holder == Some(from) {
                        self.lease.cached_holder = None;
                    }
                    if let Some(c) = self.clients.get_mut(&rid) {
                        c.held_by = None;
                    }
                    if bounced.is_some_and(|n| n <= 2) {
                        self.route(now, rid, replica, out);
                    } else {
                        self.stats.fence_bounce_limit += 1;
                        self.retry_or_lease(now, rid, replica, out);
                    }
                    return;
                }
                if bounced.is_some_and(|n| n <= 2) {
                    self.stats.fenced_resends += 1;
                    self.send_forward(now, rid, from, fenced, replica, out);
                } else {
                    // Past the limit the op waits (an attempt spent, the
                    // backoff, then the lease path when they run out) and is
                    // sent again by the latest generation heard of, not
                    // routed 0 to the same stale cache with no delay.
                    self.stats.fence_bounce_limit += 1;
                    if let Some(c) = self.clients.get_mut(&rid) {
                        c.held_by = Some((from, fenced));
                    }
                    self.retry_or_lease(now, rid, replica, out);
                }
            }
            // ADR-76: the non-stealable holder of `gen` did not run the
            // forward (it carried no usable echo, or outlived its budget);
            // nothing was parked or journaled, and the answer's stamp is
            // kept already. A challenge is sent again at once, routed by
            // `gen`, at most twice (it is no attempt); past that, and for
            // an expiry, which a resend would only repeat, an attempt is
            // spent and the op backs off, as `Fenced` does past its limit.
            // `BestEffort` has no budget to resend with. ADR-88: an expiry of
            // an echo built from a stamp that came by a frame or a relay is
            // sent again like a challenge: the pair lost the time its stamp
            // travelled (the root held it, a queue held the frame), which a
            // reply's stamp does not, and the resend carries that reply's.
            // The same bound (two), the same fresh promise; nothing ran.
            MutateOutcome::Stale { gen: stale, why } => {
                let by_frame_or_relay = why == constellation_meta::StaleWhy::Expired
                    && self.clients.get(&rid).is_some_and(|c| {
                        c.echo_origin
                            .is_some_and(|o| o != super::StampOrigin::Direct)
                    });
                if by_frame_or_relay {
                    self.stats.echo_expired_relayed += 1;
                }
                let bounced = self.clients.get_mut(&rid).map(|c| {
                    c.close_open_send(req);
                    c.stale_bounces += 1;
                    (c.stale_bounces, c.policy)
                });
                let resend = (why == constellation_meta::StaleWhy::Challenge || by_frame_or_relay)
                    && bounced.is_some_and(|(n, policy)| n <= 2 && policy != Policy::BestEffort);
                if resend {
                    self.stats.echo_stale_resends += 1;
                    self.send_forward(now, rid, from, stale, replica, out);
                } else {
                    match why {
                        constellation_meta::StaleWhy::Challenge => {
                            self.stats.echo_stale_bounce_limit += 1;
                        }
                        constellation_meta::StaleWhy::Expired => {
                            self.stats.echo_stale_expired += 1;
                        }
                        constellation_meta::StaleWhy::NoTenure => {
                            self.stats.echo_stale_no_tenure += 1;
                        }
                    }
                    if why == constellation_meta::StaleWhy::NoTenure {
                        // The node holds no tenure (it was deposed): no later
                        // answer of it decides the op, and `held_by` naming it
                        // would send a held settle back to it, routed by its
                        // stream, until the settle deadline. Asked no more:
                        // the next route reads the lease, or the new root's
                        // redirect names it.
                        if self.lease.cached_holder == Some(from) {
                            self.lease.cached_holder = None;
                        }
                        if let Some(c) = self.clients.get_mut(&rid) {
                            c.held_by = None;
                        }
                    } else if let Some(c) = self.clients.get_mut(&rid) {
                        c.held_by = Some((from, stale));
                    }
                    self.retry_or_lease(now, rid, replica, out);
                }
            }
            MutateOutcome::AwaitingArchive {
                gen: waiting,
                retry_ms,
            } => self.on_awaiting_archive(now, (rid, req), from, (waiting, retry_ms), replica, out),
            // ADR-47: the root holds an op that touched a non-stealable
            // generation whose holder it does not reach (nothing journaled).
            // Held like a `Held`: asked again, no attempt spent; the op ends
            // by the root's later answer or in doubt at its deadlines (under
            // `ack=s3`, ADR-77: when the root has gone a settle window
            // without an answer that says it is alive and undecided).
            MutateOutcome::HolderUnreachable { retry_ms, .. } => {
                self.stats.designation_refusals_held += 1;
                if self
                    .clients
                    .get(&rid)
                    .is_some_and(|c| matches!(c.origin, Origin::Replay { .. }))
                {
                    self.replay.stuck_since = None;
                }
                let timer =
                    self.set_timer_wait(now.wait.plus(retry_ms), Timer::ForwardBackoff(rid), out);
                if let Some(c) = self.clients.get_mut(&rid) {
                    c.phase = Phase::Backoff;
                    c.timer = Some(timer);
                    c.designation_held = true;
                    c.held_by = Some((from, 0));
                }
            }
            // ADR-83: a releasing root's `Held` moves the settle's second
            // deadline by its outwait (capped) and is otherwise the `Busy` it
            // replaces: an attempt spent, then the lease path, where a release
            // that has landed is claimed (`flex-tight-late-applied` seed 1159:
            // held in `Backoff` without spending, the settle kept asking the
            // released node). No label, no holder named, no durability grace.
            MutateOutcome::Held {
                kind: HoldKind::Releasing,
                outwait_ms,
                ..
            } => {
                if let Some(d) = outwait_ms {
                    if self.settle_outwait(now, rid, d, out) {
                        self.stats.settles_extended_for_outwait += 1;
                    }
                }
                self.retry_or_lease(now, rid, replica, out)
            }
            // ADR-87 (2.3.3): the owner of a continuation epoch of one member
            // has decided the op and its answer waits for the archive. Its own
            // arm (N-2): the final ask of `finish_in_doubt` (ADR-58 C5) and the
            // settle's cap clamp (FX-3 (c), `settle_outwait`) must not apply.
            MutateOutcome::Held {
                retry_ms,
                yours,
                kind: HoldKind::Archive,
                ..
            } => {
                if let Some(c) = self.clients.get_mut(&rid) {
                    if yours {
                        c.sequencer_says_mine();
                    } else {
                        c.unsay_mine();
                    }
                }
                self.stats.held_retries += 1;
                if self
                    .clients
                    .get(&rid)
                    .is_some_and(|c| matches!(c.origin, Origin::Replay { .. }))
                {
                    self.replay.stuck_since = None;
                }
                let timer =
                    self.set_timer_wait(now.wait.plus(retry_ms), Timer::ForwardBackoff(rid), out);
                if let Some(c) = self.clients.get_mut(&rid) {
                    c.phase = Phase::Backoff;
                    c.timer = Some(timer);
                    c.held_by = Some((from, gen));
                    // (The send stays open: the op ran there. A best-effort
                    // op has no budget to wait with: it is held as a plain
                    // `Held` holds it.)
                    if c.policy != Policy::BestEffort {
                        let same = c.archive_wait.filter(|a| a.node == from && a.decided);
                        let sends = same.map_or(0, |a| a.sends);
                        c.archive_wait = Some(ArchiveWait {
                            node: from,
                            gen: 0,
                            heard: now.wait,
                            since: same.map_or(now.wait, |a| a.since),
                            decided: true,
                            sends,
                        });
                    }
                }
                if matches!(own_chunks, OwnChunks::Upload(_)) {
                    self.await_own_records(now, rid, own_chunks, out);
                }
            }
            MutateOutcome::Held {
                retry_ms,
                outwait_ms,
                lost_chunk,
                releasing,
                yours,
                kind: HoldKind::Plain | HoldKind::Gate,
            } => {
                // The last `Held`'s word on whose the op is
                // (`MutateOutcome::Held::yours`).
                // (A later `Held` that does not say it, or any other answer,
                // takes the labels back.)
                if let Some(c) = self.clients.get_mut(&rid) {
                    if yours {
                        c.sequencer_says_mine();
                    } else {
                        c.unsay_mine();
                    }
                    if c.settle {
                        c.lost_chunk_held = lost_chunk || self.cfg.lost_chunk_label_always;
                        c.last_held_lost_chunk = (lost_chunk && gen == 0).then_some(from);
                    }
                }
                // ADR-58 C5: the answer to the settle's final ask is the root's
                // `Held` behind a lost chunk again: the settle ends now, in
                // doubt and labelled, not at the deadline a forward timeout
                // later (an operator's `drop-held` landing meanwhile would
                // leave the root able to answer, unasked). Not when the root
                // says the hold ends with a drop it has decided
                // (`releasing`): that is FX-3 (c) below.
                if lost_chunk
                    && !releasing
                    && gen == 0
                    && self
                        .clients
                        .get(&rid)
                        .is_some_and(|c| c.settle && c.final_ask)
                {
                    self.stats.in_doubt += 1;
                    self.stats.settle_final_asks_held += 1;
                    tracing::debug!(
                        node = self.cfg.node_id,
                        ?rid,
                        "final ask answered held behind a lost chunk: op goes in doubt"
                    );
                    self.finish_in_doubt(now, rid, replica, out);
                    return;
                }
                // ADR-58 C5, FX-3 (c): the final ask answered `Held` with
                // the hold ending (no lost chunk, or a drop it decided
                // releases the row): the row waits only for what follows the
                // hold (its durability, the drop's apply). The deadline moves
                // once more, to one settle window after this answer, never
                // past the settle's cap; the durability grace is spent (a C5b
                // route spent it already: no stacking). Not for a settle that
                // asked in an epoch refusing writes: ADR-58 C2's bound stands.
                if gen == 0 && (!lost_chunk || releasing) {
                    let window = self.dl_t().settle_window;
                    let want = self
                        .clients
                        .get(&rid)
                        .filter(|c| {
                            c.settle && c.final_ask && !c.durable_grace && c.frozen_since.is_none()
                        })
                        .map(|c| now.wait.plus(window).min(c.settle_cap));
                    if let Some(want) = want {
                        if self.extend_settle_deadline(rid, want, None, out) {
                            self.clients.get_mut(&rid).expect("present").durable_grace = true;
                            self.stats.settle_final_asks_ended_hold += 1;
                            if releasing {
                                self.stats.settle_final_asks_releasing += 1;
                            }
                        }
                    }
                }
                // Plan 30 §M8: executed; the holder is recalling read
                // delegations before it acknowledges. Ask again (same
                // rid, no attempt spent) — the holder answers from its
                // dedup, or holds the retry until the recalls are done.
                self.stats.held_retries += 1;
                // Plan 46 M1.2 step 13: the sequencer holds this settle for
                // the end of a generation it outwaits: its rows land when
                // that ends and the settle then finds them. The second
                // deadline moves past it (never earlier), at most to the
                // settle's cap.
                if let Some(d) = outwait_ms {
                    if self.settle_outwait(now, rid, d, out) {
                        self.stats.settles_extended_for_outwait += 1;
                    }
                }
                // Plan 46 M0.2 review: a holder answering `Held` is alive
                // and holding the op by design (behind its replay queue, up
                // to the placeholder's bound, or for a recall): a replay it
                // holds is not stuck, and the lease fallback
                // (`replay_lease_fallback_ms`) does not count the time.
                if self
                    .clients
                    .get(&rid)
                    .is_some_and(|c| matches!(c.origin, Origin::Replay { .. }))
                {
                    self.replay.stuck_since = None;
                }
                let timer =
                    self.set_timer_wait(now.wait.plus(retry_ms), Timer::ForwardBackoff(rid), out);
                if let Some(c) = self.clients.get_mut(&rid) {
                    c.phase = Phase::Backoff;
                    c.timer = Some(timer);
                    // (A delegate's `Held` names its generation: the retry
                    // goes back to it routed by that.)
                    c.held_by = Some((from, gen));
                }
                // Only an acknowledgement waiting for durability that
                // needs this node's chunks says `Upload`; a recall's, a
                // lost dependency's or a redirect's hold never does.
                if matches!(own_chunks, OwnChunks::Upload(_)) {
                    self.await_own_records(now, rid, own_chunks, out);
                }
            }
            MutateOutcome::NotHolder { holder } => {
                // The root's redirect to a designee carries the designee's
                // generation (`gen`); a lease holder's redirect (a deposed
                // root naming the new one, a delegate naming the root) does
                // not.
                // Plan 30 §M11: the root's `NotHolder` names a delegate
                // (the op is wholly the delegate's); that is a route, not
                // the lease holder, so the cache keeps the root. A redirect that
                // carries a generation is the root naming a designee even when
                // this node's table lags: caching it would route other rids
                // to the designee unmarked (I1).
                let names_delegate = holder != 0
                    && (gen != 0 || replica.delegation_table().iter().any(|e| e.node == holder));
                if holder != 0 && !names_delegate {
                    self.lease.name_holder(holder, self.clk.honour);
                }
                // (Only a settle's routed-0 ask says anything about whether
                // `from` is the root: not a delegate's miss.)
                if holder == 0
                    && gen == 0
                    && !replica.delegation_table().iter().any(|e| e.node == from)
                {
                    if let Some(c) = self.clients.get_mut(&rid).filter(|c| c.settle) {
                        let timeout =
                            i64::try_from(self.cfg.forward_timeout_ms).unwrap_or(i64::MAX);
                        c.deny_root(from, now.wait, false, timeout);
                    }
                }
                // M12 round 2: this node's table names `from` the owner of
                // the op's keys (a subtree just delegated to it) but `from` answered `NotHolder` — its own table has
                // not applied the grant yet. Executing here now would
                // recall the grant this node just gave (the root's own
                // create 3 ms after a grant); ask again in a
                // stream tick instead, like a `Held` (the backoff retries
                // the delegate path first, then the forward).
                let grant_lags = self.cfg.delegation
                    && from != self.cfg.node_id
                    && self.clients.get(&rid).is_some_and(|c| {
                        matches!(
                            replica.resolve_ownership(&super::holder::keys_of_op_in(&c.op, replica)),
                            Ownership::Delegated(d) if d.node == from
                        )
                    });
                if grant_lags {
                    self.stats.deleg_grant_lag_retries += 1;
                    let timer = self.set_timer_wait(
                        now.wait.plus(self.cfg.delegation_stream_tick_ms.max(10)),
                        Timer::ForwardBackoff(rid),
                        out,
                    );
                    if let Some(c) = self.clients.get_mut(&rid) {
                        c.phase = Phase::Backoff;
                        c.timer = Some(timer);
                    }
                    return;
                }
                // A settle's root names a designee (a generation) this node
                // cannot reach (cut off from it): the root is the one that
                // answers, once the designee's stream is released, so ask it
                // again after a backoff. Following would spend the redirect
                // budget on lost sends, and the lease path that follows takes
                // more than a root run may last (`sticky-s4-merge+unsettled`
                // lr seed 1313, `sticky-s4-root-restart+unsettled` lr 1230).
                // Bounded by the settle's own deadline (nothing here moves
                // it); every `SETTLE_UNREACHED_PROBE_EVERY`th round follows
                // anyway in case `reaches` is stale, which spends the
                // redirect budget and ends on the lease path. Not while a
                // final ask (the hold's, within the wait it set, or the
                // settle's) is out: it stays final. (`note_undecided` runs
                // first on this answer but returns early without clearing
                // `hold_final_asked` for the table node's non-`Held` answer.)
                if names_delegate
                    && gen != 0
                    && holder != self.cfg.node_id
                    && !self.reaches(now, holder)
                {
                    let settle = self.clients.get_mut(&rid).filter(|c| {
                        c.settle
                            && !c.final_ask
                            && !c.hold_final_asked
                            && !c.hold_final_until.is_some_and(|until| now.wait <= until)
                    });
                    if let Some(c) = settle {
                        c.settle_unreached = c.settle_unreached.saturating_add(1);
                        let round = c.settle_unreached;
                        if round % SETTLE_UNREACHED_PROBE_EVERY != 0 && round != u32::MAX {
                            self.stats.settle_root_reasks_unreached += 1;
                            self.settle_unreached_backoff(now, rid, round, out);
                            return;
                        }
                        self.stats.settle_unreached_probes += 1;
                    }
                }
                let c = self.clients.get_mut(&rid).expect("present");
                // (Fence C9.3: an inbox-ever rid follows the redirect too. No
                // designee runs one under a non-stealable generation, and a
                // stealable one answers `Fenced`, which reroutes.)
                if holder != 0 && holder != from && holder != self.cfg.node_id && c.redirected < 2 {
                    c.redirected += 1;
                    self.stats.forward_redirects += 1;
                    self.send_forward(now, rid, holder, gen, replica, out);
                } else {
                    self.lease_path(now, rid, replica, out);
                }
            }
            MutateOutcome::Exists { ref records, epoch } => {
                // Plan 30 §M6: `Exists` is the general rule plus a hint.
                // Same base rule as a shadow: the entry was read on the
                // holder's state, which this replica must have applied.
                // Installed, the hint covers the entry's keys up to the
                // reply's position; otherwise the refusal observed state
                // this replica lacks, and reads wait for it.
                let floor = position.hint_floor();
                let mut hinted = false;
                if base_ok && applied < floor {
                    // Not installed (`Ok(false)`; a hint whose records skip
                    // here counts in `hints_unapplied`): the refusal is here
                    // already — streamed ahead of the log, with what the
                    // holder did after it — so the hint is stale (backup
                    // sim seed 600396); the refusal is uncovered, as below.
                    match replica.install_hint(rid, records, position, epoch, gen, committed) {
                        Ok(HintInstall::Installed) => {
                            self.stats.hints_installed += 1;
                            self.note_ungated_shadow(
                                from,
                                rid,
                                (committed, said_non_stealable),
                                gen,
                                replica,
                            );
                            // As a shadow: covers only on a base applied
                            // here; a stale-base hint stays installed and
                            // `observed` is raised below.
                            if base_held {
                                replica.note_covering(KeySet::from_records(records), position);
                                hinted = true;
                            } else {
                                self.stats.stale_base_uncovered += 1;
                            }
                        }
                        Ok(HintInstall::Redundant) => {}
                        Ok(HintInstall::Unapplied) => self.stats.hints_unapplied += 1,
                        Err(error) => tracing::warn!(%error, "failed to install hint"),
                    }
                }
                if !hinted {
                    self.observe_reply(now, rid, position, &own_chunks, replica, out);
                }
                self.finish_as(
                    now,
                    rid,
                    outcome,
                    AnswerSource::Relayed { from },
                    replica,
                    out,
                );
            }
            MutateOutcome::LockLapsed => {
                // Plan 30 §M14 phase 2: a grant the op was issued under
                // ended before it reached the executor. Nothing ran;
                // final (`EIO`), never retried by rid.
                self.stats.lock_lapsed_refusals += 1;
                // Q-UPGRADE-DROP: a grant it named that this node still
                // holds and honours is renewed at once: the owner may have
                // replaced its record by an id never learned here (an
                // upgrade's answer lost), and the engine sends the op again
                // under a fresh rid once the answer renames the grant
                // (`reissue_after_lapse`).
                let tag = self.clients.get(&rid).map(|c| c.tag.clone());
                if let Some(tag) = tag {
                    if replica.locks().urge_renewal(&tag, now) {
                        self.lock_arm_renew_tick(now, replica, out);
                    }
                }
                self.finish_as(
                    now,
                    rid,
                    outcome,
                    AnswerSource::Relayed { from },
                    replica,
                    out,
                )
            }
            outcome @ (MutateOutcome::Errno(_)
            | MutateOutcome::Conflict { .. }
            | MutateOutcome::Abandoned) => {
                // Plan 30 §M6: a refusal observed the holder's state
                // without installing anything here (this replaces plan 29
                // M6's per-name causal wait: every later read waits).
                self.observe_reply(now, rid, position, &own_chunks, replica, out);
                self.finish_as(
                    now,
                    rid,
                    outcome,
                    AnswerSource::Relayed { from },
                    replica,
                    out,
                )
            }
        }
    }

    /// ADR-87 (2.2.3): `from` is alive and has run nothing for `rid`
    /// (`MutateOutcome::AwaitingArchive`): ask it again after `retry_ms`.
    /// The send is closed (nothing ran for it), no attempt is spent and no
    /// redirect, fence or stale bounce is counted. An op that has no budget
    /// (`BestEffort`) hears it as the expiry it is, as `Stale { Expired }`.
    /// (A settle's late reply never gets here: `on_mutate_reply`.)
    fn on_awaiting_archive(
        &mut self,
        now: Now,
        (rid, req): (Rid, OpId),
        from: NodeId,
        (gen, retry_ms): (u64, u64),
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(c) = self.clients.get_mut(&rid) else {
            return;
        };
        c.close_open_send(req);
        if c.policy == Policy::BestEffort {
            c.held_by = Some((from, gen));
            self.retry_or_lease(now, rid, replica, out);
            return;
        }
        let replay = matches!(c.origin, Origin::Replay { .. });
        // The probe alternation goes on while the same node keeps answering.
        let same = c.archive_wait.filter(|a| a.node == from && a.gen == gen);
        c.archive_wait = Some(ArchiveWait {
            node: from,
            gen,
            heard: now.wait,
            since: same.map_or(now.wait, |a| a.since),
            decided: same.is_some_and(|a| a.decided),
            sends: same.map_or(0, |a| a.sends),
        });
        c.phase = Phase::Backoff;
        if replay {
            self.replay.stuck_since = None;
        }
        let timer = self.set_timer_wait(now.wait.plus(retry_ms), Timer::ForwardBackoff(rid), out);
        if let Some(c) = self.clients.get_mut(&rid) {
            c.timer = Some(timer);
        }
    }

    /// ADR-87 (2.2.3): `rid`'s archive wait while it is fresh, that is for one
    /// settle window after its node was last heard.
    fn archive_wait_fresh(&self, now: Now, rid: Rid) -> Option<ArchiveWait> {
        let aw = self.clients.get(&rid)?.archive_wait?;
        (now.wait < aw.heard.plus(self.dl_t().settle_window)).then_some(aw)
    }

    /// The instant `rid`'s fresh archive wait ends if its node says nothing
    /// more: what every deadline of the op is moved to, never earlier.
    fn archive_wait_until(&self, now: Now, rid: Rid) -> Option<WaitMs> {
        self.archive_wait_fresh(now, rid)
            .map(|aw| aw.heard.plus(self.dl_t().settle_window))
    }

    /// A `Held` that says its sender is alive and has not decided the op: a
    /// plain, gate or releasing one (a decided one is `HoldKind::Archive`).
    fn holds_undecided(outcome: &MutateOutcome) -> bool {
        matches!(
            outcome,
            MutateOutcome::Held {
                kind: HoldKind::Plain | HoldKind::Gate | HoldKind::Releasing,
                ..
            }
        )
    }

    /// `rid`'s archive wait was heard at `now` (never earlier than before).
    fn refresh_archive_wait(&mut self, rid: Rid, now: Now) {
        if let Some(a) = self
            .clients
            .get_mut(&rid)
            .and_then(|c| c.archive_wait.as_mut())
        {
            a.heard = a.heard.max(now.wait);
        }
    }

    /// ADR-87 (2.2.3, amendment B, seed 1671): a kept wait that has gone stale
    /// (its node said nothing for a settle window, e.g. it crashed) is
    /// revived by an undecided `Held` of the node waited for, at the
    /// generation the wait was kept under: the node is alive again and has not
    /// let go of the op. Only `heard` moves, so the op's next backoff asks
    /// that node again by the path its node's role has (`archive_resend`, or
    /// `root_archive_resend` for an open root); nothing is executed or settled
    /// here. Called only for the reply to the op's current send (the phase is
    /// `Forwarded` with that request: `on_mutate_reply` returns before this
    /// otherwise, and a late request never gets here). Not revived: another
    /// node or generation, a decided wait or the root's own epoch hold (the
    /// generation 0: nothing re-asks them), a generation the table shows
    /// ended (a void cut, a newer owner, or no longer owned by the node) or
    /// a wait first heard more than `settle_cap_span` ago, so that a node
    /// that comes and goes cannot hold the op for ever. A `NotHolder` or
    /// `Fenced` from the node drops the wait, as it drops a fresh one.
    fn archive_wait_revives(
        &mut self,
        now: Now,
        rid: Rid,
        from: NodeId,
        (outcome, gen): (&MutateOutcome, u64),
        replica: &dyn Replica,
    ) {
        let Some(aw) = self.clients.get(&rid).and_then(|c| c.archive_wait) else {
            return;
        };
        if aw.node != from {
            return;
        }
        if matches!(
            outcome,
            MutateOutcome::NotHolder { .. } | MutateOutcome::Fenced { .. }
        ) {
            self.drop_archive_wait(rid);
            return;
        }
        if !Self::holds_undecided(outcome)
            || aw.decided
            || aw.gen == 0
            || aw.gen != gen
            || now.wait >= aw.since.plus(self.dl_t().settle_cap_span)
        {
            return;
        }
        if replica.void_cut(aw.gen).is_some() {
            self.drop_archive_wait(rid);
            return;
        }
        let Some(keys) = self
            .clients
            .get(&rid)
            .map(|c| super::holder::keys_of_op_in(&c.op, replica))
        else {
            return;
        };
        match replica.resolve_ownership(&keys) {
            Ownership::Delegated(d) if d.gen == aw.gen && d.node == aw.node => {
                self.refresh_archive_wait(rid, now);
            }
            Ownership::Delegated(d) if d.gen > aw.gen => self.drop_archive_wait(rid),
            // (Another owner or the root: nothing says the node still holds
            // the op's keys: not revived, kept as it was.)
            _ => {}
        }
    }

    /// ADR-87 (2.2.3, "Answers while `archive_wait` is fresh"): an answer of
    /// another node than the one waited for says only that it is alive and has
    /// not decided the op. `NotHolder`, `Busy`, `HolderUnreachable` and a
    /// plain, gate or releasing `Held` back the op off for the hold interval:
    /// they neither replace `held_by` nor count against `redirected` or the
    /// attempts, and do not refresh the wait (only its node does). A
    /// `NotHolder` or `Fenced` from the node waited for says its generation
    /// ended: the wait is dropped and the answer is heard as ever. Whether the
    /// answer was handled here.
    fn archive_wait_hears(
        &mut self,
        now: Now,
        rid: Rid,
        from: NodeId,
        (outcome, gen): (&MutateOutcome, u64),
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> bool {
        let Some(aw) = self.archive_wait_fresh(now, rid) else {
            self.archive_wait_revives(now, rid, from, (outcome, gen), replica);
            return false;
        };
        if from == aw.node {
            if matches!(
                outcome,
                MutateOutcome::NotHolder { .. } | MutateOutcome::Fenced { .. }
            ) {
                if let Some(c) = self.clients.get_mut(&rid) {
                    c.archive_wait = None;
                }
            } else if Self::holds_undecided(outcome) {
                // (N-2 amended, sweep seeds 113 and 160: the node waited for ran
                // the op and holds its answer, or holds it for another reason,
                // and says so with a `Held` of any kind. It is alive and has not
                // let go: the wait is refreshed, for a settle as for any op, as
                // a `Held` of kind `Archive` refreshes it. The generation stays
                // the route; every outer bound is unchanged.)
                // (No generation check, unlike the revival of a stale wait: a
                // fresh wait is the route in use, and the reply's generation
                // is whatever route it was answered on.)
                self.refresh_archive_wait(rid, now);
            }
            return false;
        }
        let retry_ms = match outcome {
            MutateOutcome::HolderUnreachable { retry_ms, .. }
            | MutateOutcome::Held {
                retry_ms,
                kind: HoldKind::Plain | HoldKind::Gate | HoldKind::Releasing,
                ..
            } => *retry_ms,
            MutateOutcome::NotHolder { .. } | MutateOutcome::Busy => {
                self.cfg.delegation_stream_tick_ms.max(10)
            }
            _ => return false,
        };
        if let MutateOutcome::NotHolder { holder } = outcome {
            // (As the redirect's own arm: the lease holder it names is
            // cached, a delegate it names is only a route.)
            let names_delegate = *holder != 0
                && (gen != 0 || replica.delegation_table().iter().any(|e| e.node == *holder));
            if *holder != 0 && !names_delegate {
                self.lease.name_holder(*holder, self.clk.honour);
            }
        }
        let replay = self
            .clients
            .get(&rid)
            .is_some_and(|c| matches!(c.origin, Origin::Replay { .. }));
        if replay {
            self.replay.stuck_since = None;
        }
        let timer = self.set_timer_wait(now.wait.plus(retry_ms), Timer::ForwardBackoff(rid), out);
        if let Some(c) = self.clients.get_mut(&rid) {
            c.phase = Phase::Backoff;
            c.timer = Some(timer);
            if matches!(outcome, MutateOutcome::HolderUnreachable { .. }) {
                c.designation_held = true;
            }
        }
        true
    }

    /// ADR-87 (2.2.3, "Resend target"): the backoff of an op with a fresh
    /// archive wait goes to the node that gave it, ahead of the cached
    /// holder's rule. Every second send is the probe, whatever this node's
    /// table lists for the op's keys unless a newer generation: the lease
    /// holder, routed 0, which answers finally once the generation is gone
    /// (an abandon), where the holder alone would answer `AwaitingArchive`
    /// for ever. A decided op (`Held { Archive }`) and the epoch owner
    /// (generation 0) are asked alone. The wait is dropped only on positive
    /// evidence that the generation ended (S-1): its void cut applied, or a
    /// newer generation owning the keys. A table that merely does not list it
    /// yet is no evidence. A wait gone stale is dropped too. Whether the op
    /// was sent.
    fn archive_resend(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> bool {
        // (A wait gone stale is kept, not cleared: the op is on today's path,
        // but a late or current answer of the node waited for refreshes it
        // (spec 3.1 amended, sweep seed 160), and every use judges freshness.)
        let Some(aw) = self.archive_wait_fresh(now, rid) else {
            return false;
        };
        let probe = if aw.decided || aw.gen == 0 {
            false
        } else {
            if replica.void_cut(aw.gen).is_some() {
                self.drop_archive_wait(rid);
                return false;
            }
            let keys = self
                .clients
                .get(&rid)
                .map(|c| super::holder::keys_of_op_in(&c.op, replica));
            match keys.map(|k| replica.resolve_ownership(&k)) {
                Some(Ownership::Delegated(d)) if d.gen > aw.gen => {
                    self.drop_archive_wait(rid);
                    return false;
                }
                // (Also when the table lists an older generation, or none, or
                // several: it trails the log, as with this node's S3 down, and
                // would never show that the generation waited for was
                // abandoned. The lease holder knows.)
                _ => aw.sends % 2 == 1,
            }
        };
        if let Some(c) = self.clients.get_mut(&rid) {
            if let Some(a) = c.archive_wait.as_mut() {
                a.sends = a.sends.saturating_add(1);
            }
        }
        if !probe {
            let routed = if aw.decided { 0 } else { aw.gen };
            self.send_forward(now, rid, aw.node, routed, replica, out);
            self.stats.archive_wait_resends += 1;
            return true;
        }
        match self.route_holder().filter(|h| *h != self.cfg.node_id) {
            // The lease holder this node has cached is unreachable. A probe to
            // it gets only silence, and the holder being waited for answers
            // `AwaitingArchive` as long as it cannot renew, so a root lost for
            // good would leave the wait uncapped with nobody claiming the
            // lease: the probe takes the lease path (no attempt is spent). The
            // acquisition's retry asks the holder again (`on_acquire_retry`),
            // so the wait stays fresh while the acquisition goes on or fails.
            Some(holder) if !self.reaches(now, holder) => {
                self.stats.archive_wait_probes += 1;
                self.lease_path(now, rid, replica, out);
                return true;
            }
            Some(holder) => self.send_forward(now, rid, holder, 0, replica, out),
            // No lease holder is cached (a restarted node, or one that has
            // not read the lease): the lease read is no probe. It needs S3,
            // which this node may not reach, and the op would leave the
            // backoff and stop asking the node it waits for, until its wait
            // went stale. A peer answers `NotHolder` naming the lease holder,
            // which `archive_wait_hears` caches for the next probe; with no
            // peer to ask, the node waited for is asked again, which keeps
            // the wait fresh.
            None => match self.archive_probe_peer(now, aw) {
                Some(peer) => self.send_forward(now, rid, peer, 0, replica, out),
                None => {
                    self.send_forward(now, rid, aw.node, aw.gen, replica, out);
                    self.stats.archive_wait_resends += 1;
                    return true;
                }
            },
        }
        self.stats.archive_wait_probes += 1;
        true
    }

    /// Q-RESTARTED-HOLDER-AWAITING-ARCHIVE: the open root's resend of an op
    /// in a fresh archive wait (not a decided one) to the sticky holder that gave
    /// it, while the table still lists that holder's generation as owning the
    /// op's keys. The root is the lease holder, so the probe of
    /// [`Self::archive_resend`] has nobody to ask; the holder is asked alone.
    /// A holder this node does not reach keeps the op in backoff, re-armed at
    /// the backoff interval. The wait's freshness is measured from the
    /// holder's last answer (`heard`), never from this node's sends, so a
    /// holder silent for a settle window ends it. The resend is bounded by
    /// `settle_cap_span` at the resend interval, and the wait ends as ever:
    /// the holder answers `NotHolder` or `Fenced`, a void cut or a newer
    /// generation drops it, or it goes stale. Whenever this returns `false`
    /// the op takes the old path (local execution under the holder's
    /// designation: refused and parked, never applied, until the holder's
    /// word or the client deadline, which ends it in doubt). It is not ended
    /// with an errno here: the holder may have run it since its last answer,
    /// so only the deadline's in-doubt answer is true. Returns whether the op
    /// was sent or kept in backoff.
    fn root_archive_resend(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> bool {
        let Some(aw) = self.archive_wait_fresh(now, rid) else {
            return false;
        };
        let tick = self.cfg.delegation_stream_tick_ms.max(10);
        // (A decided wait, `Held { Archive }`, is recorded with generation 0.)
        if aw.decided || aw.gen == 0 || u64::from(aw.sends) >= self.dl_t().settle_cap_span / tick {
            return false;
        }
        if replica.void_cut(aw.gen).is_some() {
            self.drop_archive_wait(rid);
            return false;
        }
        let Some(keys) = self
            .clients
            .get(&rid)
            .map(|c| super::holder::keys_of_op_in(&c.op, replica))
        else {
            return false;
        };
        match replica.resolve_ownership(&keys) {
            Ownership::Delegated(d) if d.gen == aw.gen && d.node == aw.node => {}
            Ownership::Delegated(d) if d.gen > aw.gen => {
                self.drop_archive_wait(rid);
                return false;
            }
            // (An older generation, another owner or the root: the wait is
            // kept, the op takes the old path, which judges the ownership.)
            _ => return false,
        }
        if !self.reaches(now, aw.node) {
            let rearm = self.cfg.forward_backoff_ms.max(tick);
            let timer = self.set_timer_wait(now.wait.plus(rearm), Timer::ForwardBackoff(rid), out);
            if let Some(c) = self.clients.get_mut(&rid) {
                c.phase = Phase::Backoff;
                c.timer = Some(timer);
            }
            return true;
        }
        if let Some(a) = self
            .clients
            .get_mut(&rid)
            .and_then(|c| c.archive_wait.as_mut())
        {
            a.sends = a.sends.saturating_add(1);
        }
        self.send_forward(now, rid, aw.node, aw.gen, replica, out);
        self.stats.archive_wait_resends += 1;
        true
    }

    /// An op that stood in a fresh archive wait while this node won the lease
    /// asks the sticky holder that gave it again (the bounded, throttled
    /// [`Self::root_archive_resend`]) before it executes here: executing
    /// refuses it under the holder's designation and parks it for the
    /// holder's word, which nothing asks for, until the client's deadline.
    /// The checks that come before an execution come before the resend too,
    /// in the order of `resolve_in_doubt_then_execute`: a row this node's log
    /// already holds for the rid answers an op in doubt (it must not be
    /// forwarded and applied again), and an op behind this node's own
    /// replays is held, not sent ahead of them (a settle has none). A system
    /// op never waits for a holder: it takes the old path. The op's timer
    /// is cancelled when the resend takes over, so it leaves one timer chain. Every other
    /// op takes the old path untouched.
    fn resolve_after_acquire(
        &mut self,
        now: Now,
        rid: Rid,
        epoch: Epoch,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let candidate = self.archive_wait_fresh(now, rid).is_some()
            && self
                .clients
                .get(&rid)
                .is_some_and(|c| c.policy != Policy::System);
        if candidate {
            // (A fresh archive wait means the op was forwarded: the row of
            // the rid is looked for whatever the op's phase; a miss changes
            // nothing.)
            if let Some(outcome) = self.own_completed_answer(now, rid, epoch, replica, out) {
                self.finish(now, rid, outcome, replica, out);
                return;
            }
            let settle = self.clients.get(&rid).is_some_and(|c| c.settle);
            if !settle && self.hold_for_lost_deps(now, rid, replica, out) {
                // Held, as `resolve_in_doubt_then_execute` returns it
                // (`finish` leaves a held op alone).
                self.finish(now, rid, MutateOutcome::held(0), replica, out);
                return;
            }
            let old_timer = self.clients.get_mut(&rid).and_then(|c| c.timer.take());
            if self.root_archive_resend(now, rid, replica, out) {
                if let Some(t) = old_timer {
                    self.cancel_timer(t, out);
                }
                return;
            }
            if let Some(c) = self.clients.get_mut(&rid) {
                c.timer = c.timer.or(old_timer);
            }
            // Both checks of the old path are behind this op: it executes.
            let outcome = self.execute_local(now, rid, epoch, replica, out);
            self.finish(now, rid, outcome, replica, out);
            return;
        }
        let outcome = self.resolve_in_doubt_then_execute(now, rid, epoch, replica, out);
        self.finish(now, rid, outcome, replica, out);
    }

    /// ADR-87 (2.2.3): the peer a probe asks while no lease holder is cached:
    /// the directory's reachable peers other than the node waited for, in
    /// turn (each probe asks the next).
    fn archive_probe_peer(&mut self, now: Now, aw: ArchiveWait) -> Option<NodeId> {
        let me = self.cfg.node_id;
        let peers: Vec<NodeId> = self
            .roster
            .links()
            .keys()
            .copied()
            .filter(|n| *n != me && *n != 0 && *n != aw.node)
            .collect();
        let mut reached: Vec<NodeId> = Vec::new();
        for n in peers {
            if self.reaches(now, n) {
                reached.push(n);
            }
        }
        let turn = usize::try_from(aw.sends / 2).ok()?;
        reached.get(turn.checked_rem(reached.len())?).copied()
    }

    /// Whether request `req` is still mapped to an op of this node (an open
    /// forward, a kept late settle forward or a probe): an answer to it is
    /// heard, not dropped as late. Read-only; the simulation's oracles use it
    /// to count only what the core heard (it errs towards counting more).
    pub fn forward_open(&self, req: OpId) -> bool {
        self.by_req.contains_key(&req)
    }

    fn drop_archive_wait(&mut self, rid: Rid) {
        if let Some(c) = self.clients.get_mut(&rid) {
            c.archive_wait = None;
        }
    }

    pub(crate) fn on_forward_timeout(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(c) = self.clients.get_mut(&rid) else {
            return;
        };
        if let Phase::Forwarded { req, holder } = c.phase {
            c.timer = None;
            if !self.keep_late_req(rid, req, holder) {
                self.by_req.remove(&req);
            }
            self.stats.forwards_err += 1;
            self.retry_or_lease(now, rid, replica, out);
        }
    }

    /// TFIX R2: a finished client's timed-out requests are unmapped, so a
    /// reply to one of them is dropped and `by_req` holds nothing of it.
    fn unmap_late_reqs(&mut self, c: &ClientOp) {
        for late in &c.late_reqs {
            self.by_req.remove(&late.req);
        }
        if let Some((req, ..)) = c.probe {
            self.by_req.remove(&req);
        }
    }

    /// TFIX R2: the request of a settle's forward that gave up (its timeout,
    /// or the driver's report that it did not answer in time) stays mapped to
    /// its client, to this client only, at most [`MAX_LATE_REQS`] of them:
    /// the timeout is a liveness knob, not a safety boundary, and the root's
    /// committed answer to a settle may still arrive (slow replies; the
    /// daemon keeps the settle's RPC open for it). Not for a request sent
    /// without `settle`, to no node (the inbox withdrawal sends nothing), or
    /// with an inbox copy outstanding. Whether it was kept.
    fn keep_late_req(&mut self, rid: Rid, req: OpId, holder: NodeId) -> bool {
        let Some(c) = self.clients.get_mut(&rid) else {
            return false;
        };
        if holder == 0 || c.fwd_settle != Some(req) || !c.inbox_keys.is_empty() {
            return false;
        }
        if !c.is_late_req(req) {
            c.late_reqs.push(LateReq { req, to: holder });
        }
        let evicted = (c.late_reqs.len() > MAX_LATE_REQS).then(|| c.late_reqs.remove(0));
        self.by_req.insert(req, rid);
        if let Some(old) = evicted {
            self.by_req.remove(&old.req);
        }
        true
    }

    pub(crate) fn on_forward_failed(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(c) = self.clients.get_mut(&rid) else {
            return;
        };
        if let Phase::Forwarded { req, holder } = c.phase {
            if let Some(t) = c.timer.take() {
                self.cancel_timer(t, out);
            }
            // (The driver reports a settle's RPC that ran past the forward
            // timeout as a failure too; the RPC stays open for a late answer.)
            self.keep_late_req(rid, req, holder);
            self.retry_or_lease(now, rid, replica, out);
        }
    }

    /// Plan 30 §M2: a timeout, transport failure or `Busy` leaves the op
    /// in doubt; retry the same rid a few times before the lease path
    /// (a system op gets no retries; a best-effort one is dropped).
    pub(crate) fn retry_or_lease(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        // EC2 campaign 8 A-1: with this node's own S3 stalled the lease
        // path waits on S3 requests that cannot complete (30 s each, then
        // the acquisition retries); while the holder's P2P link is up the
        // op keeps forwarding instead, the backoff capped, until the
        // holder answers or `s3_less_deadline_ms` ends it (`on_own_s3`).
        let keep_forwarding = self.s3_less()
            && self
                .lease
                .cached_holder
                .filter(|h| *h != self.cfg.node_id)
                .is_some_and(|h| self.reaches(now, h));
        // ADR-77: a settle that a non-stealable holder's row may still answer
        // (`hold_applies`) keeps asking its sequencer at the backoff cadence
        // until its deadline and spends no attempt: a silent forward, a lost
        // reply or a `Busy` must not send it down the slow lease path, where
        // nothing asks the holder or the root again before the hold ends with
        // the root alive.
        let held = self.hold_applies(rid, replica);
        // ADR-87: so is an op that hears a node that is alive and has not run
        // it (`archive_wait`): a silent send or a lost reply keeps it asking at
        // the backoff cadence, spending no attempt, until the node has said
        // nothing for a settle window.
        let waits = self.archive_wait_fresh(now, rid).is_some();
        let Some(c) = self.clients.get_mut(&rid) else {
            return;
        };
        match c.policy {
            Policy::BestEffort => {
                self.finish_in_doubt(now, rid, replica, out);
            }
            Policy::Client | Policy::System if waits => {
                let delay = self.cfg.forward_backoff_ms.max(10);
                c.phase = Phase::Backoff;
                let timer =
                    self.set_timer_wait(now.wait.plus(delay), Timer::ForwardBackoff(rid), out);
                self.clients
                    .get_mut(&rid)
                    .expect("c was found in clients at the top of this function, and nothing here removes it")
                    .timer = Some(timer);
            }
            Policy::Client if held => {
                let delay = self.cfg.forward_backoff_ms.max(10);
                c.phase = Phase::Backoff;
                let timer =
                    self.set_timer_wait(now.wait.plus(delay), Timer::ForwardBackoff(rid), out);
                self.clients.get_mut(&rid).expect("present").timer = Some(timer);
            }
            Policy::Client if c.attempts < self.cfg.forward_retries || keep_forwarding => {
                c.attempts += 1;
                self.stats.forward_retries += 1;
                if c.attempts > self.cfg.forward_retries {
                    self.stats.s3_less_retries += 1;
                }
                let delay = (self.cfg.forward_backoff_ms * u64::from(c.attempts))
                    .min(self.cfg.s3_less_retry_ms.max(self.cfg.forward_backoff_ms));
                c.phase = Phase::Backoff;
                let timer =
                    self.set_timer_wait(now.wait.plus(delay), Timer::ForwardBackoff(rid), out);
                self.clients.get_mut(&rid).expect("present").timer = Some(timer);
            }
            _ => {
                tracing::debug!(
                    node = self.cfg.node_id,
                    ?rid,
                    attempts = c.attempts,
                    "forward retries exhausted: the lease path"
                );
                self.lease_path(now, rid, replica, out)
            }
        }
    }

    /// The op may be this node's own to execute as a delegate (a delegation
    /// of its subtree installed while the op was away, or handed to this node
    /// since it was forwarded: ADR-56): offered to the delegate path, which
    /// dedups by rid. `true`: the delegate path has the op (it answers).
    fn offer_to_own_delegation(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> bool {
        if !self.cfg.delegation {
            return false;
        }
        let Some((op, deps, settle, tag)) = self
            .clients
            .get(&rid)
            .map(|c| (c.op.clone(), c.deps, c.settle, c.tag.clone()))
        else {
            return false;
        };
        let taken = self.delegate_try_execute(
            now,
            0,
            None,
            rid,
            &op,
            deps,
            0,
            &tag,
            settle,
            Fence::default(),
            replica,
            out,
        );
        if taken {
            self.stats.deleg_retry_executed += 1;
        }
        taken
    }

    pub(crate) fn on_forward_backoff(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(c) = self.clients.get_mut(&rid) else {
            return;
        };
        if matches!(
            c.phase,
            Phase::AwaitingLog { .. } | Phase::InboxWaiting { .. } | Phase::InboxQueued { .. }
        ) {
            c.timer = None;
            self.answer_awaiting_log(now, replica, out);
            return;
        }
        if c.phase != Phase::Backoff {
            return;
        }
        c.timer = None;
        let held_by = c.held_by.take();
        let inbox_ever = c.inbox_ever;
        // (A settle has no effect to order after this node's replays.)
        let settle = c.settle;
        if !settle && self.hold_for_lost_deps(now, rid, replica, out) {
            return;
        }
        // Q-RESTARTED-HOLDER-AWAITING-ARCHIVE: a root whose op the sticky
        // holder answered "alive, nothing ran" asks that holder again, as any
        // other requester does. Executing here would refuse the op under the
        // holder's designation and park it for the holder's word, which
        // nothing asks for, until the client's deadline.
        let open_epoch = self.lease.new_mutation_epoch(now, &self.cfg);
        if open_epoch.is_some() && self.root_archive_resend(now, rid, replica, out) {
            if let Some(c) = self.clients.get_mut(&rid) {
                c.held_by = held_by;
            }
            return;
        }
        // The view may have opened meanwhile (another op's acquisition
        // landed the lease here, tailed to head). The op was forwarded,
        // so it is in doubt: the coverage rule applies before executing.
        if let Some(epoch) = open_epoch {
            let outcome = self.resolve_in_doubt_then_execute(now, rid, epoch, replica, out);
            self.finish(now, rid, outcome, replica, out);
            return;
        }
        // ADR-44: this node's own settle, held for a recall its shippable
        // gate sent on demand: routed as a settle again (the gate answers
        // it once the cut is journaled, S1).
        let gate_recall_wait = self
            .clients
            .get_mut(&rid)
            .is_some_and(|c| std::mem::take(&mut c.gate_recall_wait));
        if settle && gate_recall_wait {
            if let Some(c) = self.clients.get_mut(&rid) {
                c.held_by = held_by;
            }
            self.settle_route(now, rid, replica, out);
            return;
        }
        // ADR-44: an open root would execute the op here (above), after
        // recalling what its keys fall under: its delegate answered
        // `NotHolder` naming this node, or `Held`, and the backoff tries it
        // again. In a shippable gate the recall goes out now; a settle
        // waits for it here.
        if self.gate_recall_for_own(now, rid, replica, out) && settle {
            self.gate_hold_settle(now, rid, out);
            if let Some(c) = self.clients.get_mut(&rid) {
                c.held_by = held_by;
            }
            return;
        }
        // Plan 30 §M12: the op may be this node's own to execute by now
        // (a delegation of its subtree installed
        // while the forward was held: the root answers `Held` to a
        // delegate's own op until the delegate's table carries the
        // grant). The delegate path dedups by rid.
        if self.offer_to_own_delegation(now, rid, replica, out) {
            return;
        }
        // Plan 46 M0.3 (B): an op the root answered `Held` is asked again
        // there, also when this node dropped its cached holder meanwhile
        // (another request's refusal, such as a read or lock request the
        // re-adopting root answered naming no holder). The route instead read the lease (slow), sent
        // the op to the lease path and its settle outlasted its window while
        // the root, reachable all along, answered every other node's
        // (`backup-strict` 1551 with slow lease reads). The rid is the same:
        // the root answers it from its dedup, or holds it again.
        // A delegate's `Held` (or a fence) names the node and the generation
        // that ran or fenced the op. When the cache names that same node (it
        // may be stale: the node is a designee now) the retry goes routed by
        // the generation, not routed 0, which it would fence again.
        let me = self.cfg.node_id;
        // ADR-58 follow-up: this node's own settle in an epoch that refuses
        // writes asks the next reachable node instead of only backing off.
        if settle && self.epoch_refuses_writes() {
            self.settle_ask_frozen(now, rid, held_by, replica, out);
            return;
        }
        // ADR-87: an op that heard "alive, nothing ran" or "decided, waits for
        // the archive" keeps asking that node.
        if self.archive_resend(now, rid, replica, out) {
            return;
        }
        // (ADR-47, §4.2: a rid that was ever in an inbox is not retried at a
        // delegate; it asks the lease holder, which redirects it.)
        let held_by = held_by.filter(|(_, g)| *g == 0 || !inbox_ever);
        let cached = match (self.lease.cached_holder, held_by) {
            (Some(c), Some((h, g))) if g != 0 && h == c => Some((h, g)),
            (c, held) => c.map(|h| (h, 0)).or(held),
        }
        .filter(|(h, _)| *h != me);
        match cached {
            Some((holder, routed)) if self.reaches(now, holder) => {
                self.send_forward(now, rid, holder, routed, replica, out)
            }
            _ => self.route(now, rid, replica, out),
        }
    }

    // ---- this node without S3 (EC2 campaign 8 A-1) ----

    /// This node's own S3 path is stalled and no continuation epoch is in
    /// force: an S3 request it makes (a lease read, an acquisition, an
    /// inbox batch) will not complete, so its ops must not wait on one.
    /// (In a continuation epoch authority moves by P2P handoff and the
    /// lease path needs no S3.)
    pub(crate) fn s3_less(&self) -> bool {
        self.own_s3.stalled && !self.epoch.open && !self.epoch.active && !self.lease.epoch_held()
    }

    /// `Event::OwnS3`, every second. While this node's S3 is stalled:
    ///
    /// - an op waiting on the lease path (it entered it before the stall
    ///   was known, or the holder answered `NotHolder`) is forwarded again
    ///   to the known holder whenever the P2P link to it is up — the
    ///   acquisition it waits on needs S3 and would hold it for one S3
    ///   retry budget (30 s) per attempt;
    /// - a client op not answered `s3_less_deadline_ms` after its
    ///   submission fails (`InDoubt`: `EIO`, retryable by rid) instead of
    ///   waiting out the client deadline (2 × TTL, 120 s) — unless the
    ///   peers answered that none of them reaches S3 either (a bucket
    ///   outage, which the continuation epoch serves).
    pub(crate) fn on_own_s3(
        &mut self,
        now: Now,
        stalled: bool,
        peers_reach_s3: Option<bool>,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if stalled != self.own_s3.stalled {
            if stalled {
                tracing::warn!(
                    node = self.cfg.node_id,
                    ?peers_reach_s3,
                    "this node's S3 path is stalled: ops forward over P2P and do not wait on S3"
                );
            } else {
                tracing::info!(node = self.cfg.node_id, "this node's S3 path answers again");
            }
        }
        self.own_s3 = super::OwnS3 {
            stalled,
            peers_reach_s3: if stalled { peers_reach_s3 } else { None },
            since: if stalled {
                self.own_s3.since.or(Some(now.wait))
            } else {
                None
            },
        };
        if !self.s3_less() || !self.cfg.forwarding {
            return;
        }
        if peers_reach_s3 != Some(false) {
            let over: Vec<Rid> = self
                .clients
                .iter()
                .filter(|(_, c)| {
                    c.origin == Origin::Client
                        && c.policy == Policy::Client
                        && !c.settle
                        && now.wait.since(c.submitted) >= self.cfg.s3_less_deadline_ms as i64
                })
                .map(|(rid, _)| *rid)
                .collect();
            for rid in over {
                if let Some(c) = self.clients.get(&rid) {
                    tracing::warn!(
                        node = self.cfg.node_id,
                        ?rid,
                        op = ?c.op,
                        phase = ?c.phase_kind(),
                        age_ms = now.wait.since(c.submitted),
                        "no answer while this node's S3 is stalled: the op fails (in doubt)"
                    );
                }
                self.stats.s3_less_deadlines += 1;
                self.client_deadline(now, rid, true, replica, out);
            }
        }
        if !self.cfg.p2p {
            return;
        }
        let Some(holder) = self.lease.cached_holder.filter(|h| *h != self.cfg.node_id) else {
            return;
        };
        if !self.reaches(now, holder) {
            return;
        }
        // `route`'s rule: an op of a node with unshipped journal of its
        // own may depend on records no holder has.
        if !replica.journal_is_empty().unwrap_or(false) && replica.journal_has_undelegated() {
            return;
        }
        let mut waiting: Vec<(u64, Rid)> = self
            .clients
            .iter()
            .filter(|(_, c)| {
                c.policy == Policy::Client
                    && matches!(c.phase, Phase::WaitingLease | Phase::AcquireRetry)
            })
            .map(|(rid, c)| (c.order, *rid))
            .collect();
        waiting.sort_unstable();
        for (_, rid) in waiting {
            let Some(c) = self.clients.get_mut(&rid) else {
                continue;
            };
            if !matches!(c.phase, Phase::WaitingLease | Phase::AcquireRetry) {
                continue;
            }
            // Not ahead of this node's own stranded writes (a deposed
            // node's recovery needs S3 too): held, it forwards from its
            // backoff once they have landed.
            if self.hold_for_lost_deps(now, rid, replica, out) {
                continue;
            }
            let Some(c) = self.clients.get_mut(&rid) else {
                continue;
            };
            if let Some(t) = c.timer.take() {
                self.cancel_timer(t, out);
            }
            tracing::debug!(
                node = self.cfg.node_id,
                ?rid,
                holder,
                "S3 stalled: forwarding the op again instead of waiting on the lease path"
            );
            self.stats.s3_less_forwards += 1;
            self.send_forward(now, rid, holder, 0, replica, out);
        }
    }

    // ---- the lease path ----

    /// The park of an own op ended before the op ran, and it goes on to
    /// another path. Still `Recalling`, it would read as an executed op whose
    /// acknowledgement waits: no settle would begin, its deadline would find no
    /// park to give up, and its client would never hear
    /// (`locks-blips-tight-delegated` seeds 1351 and 1667).
    pub(crate) fn unparked_unrun(&mut self, rid: Rid) {
        if let Some(c) = self.clients.get_mut(&rid) {
            if c.phase == Phase::Recalling {
                c.phase = Phase::Backoff;
            }
        }
    }

    /// `mutate_op_rebasable`'s `Busy | NotHolder` arm: ask for the lease
    /// and, once held, execute here — unless the rid already completed.
    pub(crate) fn lease_path(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if self.held_back(now, rid, replica, out) {
            return;
        }
        let Some(c) = self.clients.get_mut(&rid) else {
            return;
        };
        if c.policy == Policy::BestEffort {
            self.finish_in_doubt(now, rid, replica, out);
            return;
        }
        if self.epoch_refuses_writes() {
            // Admitted before the engine's gate closed, or routed here
            // after: the lease path cannot end in this epoch.
            self.refuse_on_lease_path(now, rid, Code::ReadOnly, replica, out);
            return;
        }
        let c = self.clients.get_mut(&rid).expect("present");
        if !matches!(c.phase, Phase::WaitingLease) {
            self.stats.lease_path_taken += 1;
        }
        let from_inbox = matches!(
            c.phase,
            Phase::InboxQueued { .. } | Phase::InboxWaiting { .. }
        );
        // ADR-84: a settle the inbox reroute sent to the holder, back on the
        // lease path by any route but an inbox wait, may be probed beside its
        // batches (set before `arm_settle_ask` below, so the first probe goes
        // at once).
        if c.settle && c.inbox_rerouted && !from_inbox {
            c.inbox_ask_ok = true;
        }
        c.phase = Phase::WaitingLease;
        let timer = c.timer.take();
        let old_deadline = c.deadline;
        if let Some(t) = timer {
            self.cancel_timer(t, out);
        }
        if from_inbox {
            // The inbox wait had its own deadline; the lease path gets
            // the ordinary one from here. A settle's is clamped to its
            // settle cap (ADR-83): an outwait never moves an armed deadline
            // earlier, so an unclamped one here (`now + client_deadline`,
            // 120 s at the defaults against a 69.5 s cap span) would be kept
            // past the cap, and recorded so that later moves compare with it.
            self.cancel_timer(old_deadline, out);
            let ordinary = now.wait.plus(self.dl_t().client_deadline);
            let c = self.clients.get(&rid).expect("present");
            let settle_cap = (c.settle && c.settle_cap > WaitMs(0)).then_some(c.settle_cap);
            let at = settle_cap.map_or(ordinary, |cap| ordinary.min(cap).max(c.settle_until));
            let deadline = self.set_timer_wait(at, Timer::ClientDeadline(rid), out);
            let c = self.clients.get_mut(&rid).expect("present");
            c.deadline = deadline;
            if settle_cap.is_some() {
                c.settle_until = at;
            }
        }
        self.enqueue_job(
            now,
            super::jobs::JobReq::Acquire {
                reason: "fuse-acquire",
                ask_handoff: self.cfg.p2p,
            },
            replica,
            out,
        );
        self.arm_settle_ask(now, rid, out);
    }

    /// The acquire job ended: every op waiting for the lease either
    /// executes here (or finds itself already completed), or backs off
    /// and asks again (a system op gives up instead).
    pub(crate) fn on_acquire_finished(
        &mut self,
        now: Now,
        acquired: bool,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let waiting: Vec<Rid> = self
            .clients
            .iter()
            .filter(|(_, c)| matches!(c.phase, Phase::WaitingLease))
            .map(|(rid, _)| *rid)
            .collect();
        let retry_hint = self.acquire_retry_hint.take();
        for rid in waiting {
            // An earlier iteration's `finish` may have released and
            // finished this one through the key gate.
            let Some(policy) = self.clients.get(&rid).map(|c| c.policy) else {
                continue;
            };
            if acquired {
                if let Some(epoch) = self.lease.new_mutation_epoch(now, &self.cfg) {
                    self.resolve_after_acquire(now, rid, epoch, replica, out);
                    continue;
                }
            }
            if policy == Policy::System {
                // One acquisition and no wait for a live holder: the op's own
                // attempts end here, and it is settled (plan 43 C2g's review)
                // — or, already settling, answered in doubt, unsettled.
                self.client_deadline(now, rid, false, replica, out);
                continue;
            }
            // Plan 46 M1.3 step 3 (bucket A): a settle whose lease was won
            // while the op still waited is the gate's to answer now.
            if self.settled_by_gate(now, rid, replica, out) {
                continue;
            }
            self.acquire_retry_hint = retry_hint;
            self.schedule_acquire_retry(now, rid, out);
        }
        self.acquire_retry_hint = None;
        if acquired {
            // The queue can run now, not only at its next tick.
            self.on_drain_tick(now, replica, out);
        }
    }

    /// Plan 46 M1.3 step 3 (bucket A, `delegated-holder-cut` 252): this
    /// node's own settle, its lease won while the op was on the lease path or
    /// in the acquire backoff: the takeover gate (read quarantine, drain)
    /// keeps the view closed for 12 to 20 s, and the op looped "the holder is
    /// unreachable, routing again" with this node as the holder until its
    /// deadline, long after the gate's journal work was done. `settle_route`
    /// (the settle's own routing, S1) answers it on the keys the gate owns,
    /// as it does for a settle that began while the gate stood. Only where the
    /// gate answers: any other settle goes on as it did.
    fn settled_by_gate(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> bool {
        let Some(c) = self.clients.get(&rid) else {
            return false;
        };
        if !c.settle || c.policy != Policy::Client {
            return false;
        }
        if !matches!(
            self.gate_settle(now, self.cfg.node_id, rid, &c.op, replica),
            Some(super::holder::GateSettle::Answer(_))
        ) {
            return false;
        }
        // (A rid that took effect here is not answered before the
        // quarantine: `settle_route` would go on to the lease path, whose
        // acquisition ends at once under the gate and calls this again.)
        if super::holder::took_effect_here(replica, rid) {
            return false;
        }
        if let Some(t) = self.clients.get_mut(&rid).and_then(|c| c.timer.take()) {
            self.cancel_timer(t, out);
        }
        self.stats.gate_settles_after_win += 1;
        self.settle_route(now, rid, replica, out);
        true
    }

    /// Answer every op on the lease path with `code` (a frozen epoch's,
    /// or a carrier-less one's, `EROFS`): an op never sent to a holder is
    /// refused; one that was sent gets the log's answer, else in doubt
    /// ([`Self::refuse_on_lease_path`]). `LearnHolder` counts: its lease
    /// read leads only to the lease path or to a forward, and in such an
    /// epoch the lease path cannot end (no write executes under it) — the
    /// read's late answer finds no op.
    pub(crate) fn refuse_waiting_for_lease(
        &mut self,
        now: Now,
        code: Code,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let waiting: Vec<Rid> = self
            .clients
            .iter()
            .filter(|(_, c)| {
                matches!(
                    c.phase,
                    Phase::LearnHolder | Phase::WaitingLease | Phase::AcquireRetry
                )
            })
            .map(|(rid, _)| *rid)
            .collect();
        for rid in waiting {
            self.refuse_on_lease_path(now, rid, code, replica, out);
        }
    }

    /// TFIX R3: the carrier of the active, unfrozen epoch this node is a
    /// member of (its hold owner sequences the epoch), when it is another
    /// node. A forward to it is answered by dedup, a refusal, or `NotHolder`
    /// naming the holder: no authority is inferred here.
    pub(crate) fn epoch_carrier(&self) -> Option<NodeId> {
        if !self.epoch.active || self.epoch_refuses_writes() {
            return None;
        }
        self.pr
            .carried
            .map(|c| c.node)
            .filter(|n| *n != self.cfg.node_id && self.pr.epoch_members.contains(n))
    }

    /// TFIX R3: where a forward goes: the cached lease holder, else the
    /// epoch's carrier. Reads `cached_holder` and never writes it. (A retry
    /// asks the node that answered `Held` before it gets here: `on_forward_backoff`
    /// ranks the cached holder, then that node, and only then routes.)
    pub(crate) fn route_holder(&self) -> Option<NodeId> {
        self.lease.cached_holder.or_else(|| self.epoch_carrier())
    }

    /// Chunk close-stall-metered (review must-fix 2): whether this node
    /// is in a continuation epoch under which no write can execute — one
    /// that froze, or one whose claim resolution carried no lease (no hold
    /// owner): the engine's write gate refuses new writes with `EROFS`
    /// (`EpochManager::writes_refused`), and an op on the lease path would
    /// otherwise wait for its 2 × TTL deadline (120 s) and end in doubt.
    ///
    /// Also one carrying this node's lease that it gave up with its
    /// release in doubt (`PromiseState::given_up`): nobody holds that
    /// epoch, nor can until it closes (this node owes the move,
    /// `owes_move`), so a write would only wait out its deadline.
    pub(crate) fn epoch_refuses_writes(&self) -> bool {
        self.epoch.frozen
            || (self.epoch.active && (self.pr.carried.is_none() || self.epoch_carried_given_up()))
    }

    /// The active epoch carries the lease this node gave up in doubt, and
    /// it holds no epoch.
    pub(super) fn epoch_carried_given_up(&self) -> bool {
        !self.lease.epoch_held()
            && self.lease.held.is_none()
            && self
                .pr
                .given_up
                .is_some_and(|(epoch, _)| self.epoch_carries_mine_of(epoch))
    }

    /// `rid` is on the lease path in an epoch that refuses writes.
    /// Flex-crash seed 10248: an op sent anywhere before may have taken
    /// effect (a forward whose reply was lost), so "refused" would be a
    /// lie, and its resubmission would not check `completed`: it executed
    /// a second time and answered `EEXIST` for its own create. It gets the
    /// log's answer if this node has applied it (a node holding nothing
    /// has `completed` rows from applied segments only, as at the
    /// deadline); otherwise in doubt (`EIO`, retryable by rid; the
    /// resubmission is in doubt too). One never sent gets `code` — but
    /// never a stranded op's replay: refused, it would become a conflict
    /// copy of a write that was acknowledged; in doubt, it stays queued
    /// and the drain resends it once the epoch is over.
    fn refuse_on_lease_path(
        &mut self,
        now: Now,
        rid: Rid,
        code: Code,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(c) = self.clients.get(&rid) else {
            return;
        };
        let sent = c.forwarded() || c.attempts > 0 || c.touched_gen != 0;
        if matches!(c.origin, Origin::Replay { .. }) {
            self.finish_in_doubt(now, rid, replica, out);
            return;
        }
        if !sent {
            // This node's own refusal (nothing journaled).
            // (Nothing journaled, nothing to commit: this node's own answer,
            // as a lone node's. Not `root_commit`, which since the C2f
            // review is `Archive` for a node that holds no lease.)
            let source = AnswerSource::Sequenced(constellation_meta::RowCommit::LONE);
            self.finish_as(now, rid, MutateOutcome::Errno(code), source, replica, out);
            return;
        }
        let settled = match self.settled_outcome(rid, replica) {
            Ok(settled) => settled,
            Err(error) => {
                self.hold_deadline_unreadable(now, rid, &error, out);
                return;
            }
        };
        if let Some(outcome) = settled {
            // ADR-88 (DF2): a class the store cannot record is no `EIO`: the
            // op goes on as one with no outcome found (asked again, and in
            // doubt at its deadline as on main).
            match self.completed_source(replica, rid) {
                Ok(source) => {
                    self.stats.forward_indoubt_resolved += 1;
                    self.park_settled_acceptance(now, rid, &outcome, replica, out);
                    self.finish_as(now, rid, outcome, source, replica, out);
                    return;
                }
                Err(_) => self.stats.held_unrecorded += 1,
            }
        }
        // (A settle whose tombstones have not stood a window yet is not
        // refused again here: that would only send it round its route and
        // back. It is not left idle either: the deadline that answers it can
        // be far off (the settle cap), and a sequencer may become reachable
        // before it (`flex-tight` seed 615). It waits in its backoff, which
        // routes it again, unless its route waits for the withdrawal's last
        // acknowledgement, which continues it.)
        if self.clients.get(&rid).is_some_and(|c| {
            c.settle
                && c.withdraw.is_some_and(|w| {
                    now.wait
                        < w.acked_at
                            .map_or(w.deadline, |t| t.plus(self.dl_t().settle_window))
                })
        }) {
            if self
                .clients
                .get(&rid)
                .is_some_and(|c| c.withdraw.is_none_or(|w| w.route_waiting.is_none()))
            {
                self.settle_hold_backoff(now, rid, false, out);
            }
            return;
        }
        // ADR-58 C2: a sent op that settles is never answered in doubt at
        // once: it is settled for one settle window from here, not for the
        // client's deadline (the tombstones of an
        // op with a durable inbox batch are written first and the unsettled
        // `EIO` waits a window after the last acknowledgement,
        // `finish_in_doubt`; flex-tight seed 1002). The classifier credits an
        // unsettled `EIO` with the window it ran, not with the time before
        // the outage (flex 560, 40 violations in one seed).
        if self
            .clients
            .get(&rid)
            .is_some_and(|c| !c.settle && Self::settles(c.origin, c.policy))
        {
            self.client_deadline_until(now, rid, SettleUntil::Window, replica, out);
            return;
        }
        // A settle that came back here: no sequencer can answer it in this
        // epoch yet. It waits (the epoch may end, its owner answer) and the
        // deadline, a window or the cap later, tells the unsettled `EIO`.
        if self.clients.get(&rid).is_some_and(|c| c.settle) {
            self.settle_hold_backoff(now, rid, false, out);
            return;
        }
        // (A best-effort op, or one that is not a client's: in doubt at once.)
        self.stats.client_unsettled_eio += 1;
        self.finish_in_doubt(now, rid, replica, out);
    }

    /// ADR-58 C2: this node's settle waits in `Backoff` for `recall_hold_ms`
    /// and is routed again then (`on_forward_backoff`). `gate`: the wait is
    /// for a recall the takeover gate sent on demand (ADR-44).
    fn settle_hold_backoff(&mut self, now: Now, rid: Rid, gate: bool, out: &mut Vec<Action>) {
        let delay = self.cfg.recall_hold_ms.max(50);
        let timer = self.set_timer_wait(now.wait.plus(delay), Timer::ForwardBackoff(rid), out);
        if let Some(c) = self.clients.get_mut(&rid) {
            c.phase = Phase::Backoff;
            c.gate_recall_wait = gate;
            if let Some(t) = c.timer.replace(timer) {
                self.cancel_timer(t, out);
            }
        }
    }

    /// A settle that asks the root again because its designee is out of
    /// reach: the wait doubles from the floor of [`Self::settle_hold_backoff`]
    /// up to `forward_backoff_ms` (a root run is about that long: a longer
    /// wait may miss it), less a spread by rid so cut-off settles do not ask
    /// in step.
    pub(super) fn settle_unreached_backoff(
        &mut self,
        now: Now,
        rid: Rid,
        round: u32,
        out: &mut Vec<Action>,
    ) {
        let cap = self.cfg.forward_backoff_ms.max(50);
        // (The shift stays below 64: a wider one drops every set bit of 50,
        // which would read as a zero wait.)
        let step = (50u64 << round.saturating_sub(1).min(20)).min(cap);
        // (A quarter of the step at most, taken off: never past the cap.)
        let spread = rid.seq % (step / 4 + 1);
        let delay = step - spread;
        let timer = self.set_timer_wait(now.wait.plus(delay), Timer::ForwardBackoff(rid), out);
        if let Some(c) = self.clients.get_mut(&rid) {
            c.phase = Phase::Backoff;
            c.gate_recall_wait = false;
            if let Some(t) = c.timer.replace(timer) {
                self.cancel_timer(t, out);
            }
        }
    }

    /// FX-2, level-triggered: the epoch that refused writes ended (thaw,
    /// re-adoption, close). Every settle that asked a node of it
    /// (`frozen_since`) and now waits for its next timer (`Backoff`,
    /// `AcquireRetry`), or sits idle after the answer of its ask with no
    /// timer (`Forwarded`, as `refuse_on_lease_path` leaves a settle whose
    /// tombstones have not stood a window), is routed now by the handler
    /// that timer runs (`on_forward_backoff`, `on_acquire_retry`); no timer
    /// is added. A settle whose route waits for the withdrawal's last
    /// acknowledgement goes on from there instead.
    pub(crate) fn wake_frozen_settles(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let rids: Vec<Rid> = self
            .clients
            .iter()
            .filter(|(_, c)| Self::wakeable(c))
            .map(|(rid, _)| *rid)
            .collect();
        for rid in rids {
            // Handling an earlier settle may have moved this one on: act on
            // its phase and timer now, not as the snapshot saw them.
            let Some(c) = self.clients.get(&rid) else {
                continue;
            };
            if !Self::wakeable(c) {
                continue;
            }
            let phase = c.phase.clone();
            tracing::debug!(
                node = self.cfg.node_id,
                ?rid,
                ?phase,
                "settle: the epoch no longer refuses writes, routing now"
            );
            if let Some(t) = self.clients.get_mut(&rid).and_then(|c| c.timer.take()) {
                self.cancel_timer(t, out);
            }
            match phase {
                Phase::AcquireRetry => self.on_acquire_retry(now, rid, replica, out),
                Phase::Forwarded { req, .. } => {
                    self.by_req.remove(&req);
                    if let Some(c) = self.clients.get_mut(&rid) {
                        c.phase = Phase::Backoff;
                    }
                    self.on_forward_backoff(now, rid, replica, out);
                }
                _ => self.on_forward_backoff(now, rid, replica, out),
            }
        }
    }

    /// A settle `wake_frozen_settles` acts on (see there).
    fn wakeable(c: &ClientOp) -> bool {
        c.settle
            && c.frozen_since.is_some()
            && c.withdraw.is_none_or(|w| w.route_waiting.is_none())
            && match c.phase {
                Phase::Backoff | Phase::AcquireRetry => true,
                Phase::Forwarded { .. } => c.timer.is_none(),
                _ => false,
            }
    }

    fn schedule_acquire_retry(&mut self, now: Now, rid: Rid, out: &mut Vec<Action>) {
        let Some(c) = self.clients.get_mut(&rid) else {
            return;
        };
        c.acquire_retries += 1;
        let mut delay = (self.cfg.acquire_retry_min_ms << c.acquire_retries.min(10))
            .min(self.cfg.acquire_retry_max_ms);
        // Plan 43 C7b: a retry also at the instant this node's observation
        // lets it claim, when that is before the backoff's. The backoff
        // (capped at `acquire_retry_max_ms`) still bounds the polling of a
        // cold claimant, and a retry is never later than it was: the lease
        // may change hands or be released before the observation passes, and
        // the read that finds out must not wait for it.
        if let Some(at) = self.acquire_retry_hint {
            let to_claim = at.since(now.wait).max(0) as u64 + 1;
            delay = delay.min(to_claim.max(self.cfg.acquire_retry_min_ms));
        }
        c.phase = Phase::AcquireRetry;
        let timer = self.set_timer_wait(now.wait.plus(delay), Timer::AcquireRetry(rid), out);
        self.clients.get_mut(&rid).expect("present").timer = Some(timer);
        self.arm_settle_ask(now, rid, out);
    }

    /// Whether this node's own observation of the cached lease holder makes
    /// the claim due (the holder's lease went unrenewed for its TTL) and
    /// this node can make it (it forwards nowhere, has S3).
    fn claim_due_now(&self, now: Now) -> bool {
        !self.mode.forwards()
            && !self.cfg.single_writer
            && !self.s3_less()
            && self
                .lease
                .claim_due(&self.cfg)
                .is_some_and(|due| due <= now.wait)
            && self
                .lease
                .obs
                .as_ref()
                .is_some_and(|o| Some(o.body.holder) == self.lease.cached_holder)
    }

    pub(crate) fn on_acquire_retry(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(c) = self.clients.get_mut(&rid) else {
            return;
        };
        if c.phase != Phase::AcquireRetry {
            return;
        }
        c.timer = None;
        if let Some(epoch) = self.lease.new_mutation_epoch(now, &self.cfg) {
            self.resolve_after_acquire(now, rid, epoch, replica, out);
            return;
        }
        // Plan 46 M1.3 step 3 (bucket A): a settle the gate answers.
        if self.settled_by_gate(now, rid, replica, out) {
            return;
        }
        // A node's later write must not overtake its own earlier ones: the
        // replays this node has to settle first (a deposition's, queued by
        // rid) hold the op here, as they hold one that was forwarded
        // (`on_forward_backoff`); and while the deposition's journal is
        // still unshipped (the recovery round has not run) only the lease
        // path is open to it, which the deposed node's own re-acquisition
        // refusal turns into this retry. A deposed node's mutations are not
        // refused at the write gate: this is where they wait.
        if self.hold_for_lost_deps(now, rid, replica, out) {
            return;
        }
        if self.lease.lost
            && !replica.journal_is_empty().unwrap_or(false)
            && replica.journal_has_undelegated()
        {
            self.lease_path(now, rid, replica, out);
            return;
        }
        // ADR-87: an op in a fresh archive wait is still waiting for the node
        // that said it is alive and has not decided it: after an acquisition a
        // probe started, this retry asks that node again instead of routing
        // the op to the unreachable lease holder's inbox (which never asks it
        // and let the wait go stale while the node answered). After the lost-deps
        // hold and the deposed node's lease path above, as in `on_forward_backoff`:
        // a later write must not overtake this node's own replays.
        if self.archive_wait_fresh(now, rid).is_some()
            && self.archive_resend(now, rid, replica, out)
        {
            return;
        }
        // Before re-asking S3, one more look at forwarding: the holder may
        // simply have changed (the lease read told us who). Not to a holder
        // whose lease this node has itself watched go unrenewed for its TTL
        // (plan 43 C7b's claim is due): that holder is claimed, and the
        // lease read finds out if it renewed meanwhile. Forwarding to it
        // again cost an op on a dead holder's lease its forward retries
        // after the claim fell due (3.4 s of a 6 s lease's 12 s deadline),
        // and the op went in doubt. Not while this node's own S3 is stalled
        // either: the claim it would make needs S3 (the lease read would
        // wait on a dead path), and a live holder it can reach is the way
        // out (`s3_less`).
        let claim_due = self.claim_due_now(now);
        if (self.cfg.forwarding || self.mode.forwards()) && !claim_due {
            if let Some(holder) = self.lease.cached_holder {
                if holder != self.cfg.node_id && self.reaches(now, holder) {
                    let c = self.clients.get_mut(&rid).expect("present");
                    c.attempts = 0;
                    c.fence_bounces = 0;
                    c.stale_bounces = 0;
                    c.redirected = 0;
                    self.send_forward(now, rid, holder, 0, replica, out);
                    return;
                }
            }
            // M13/M5: with a live holder this node cannot reach, the op
            // goes back through the holder's inbox (a lease re-read says
            // who and under which epoch) rather than spinning on
            // acquisitions until that holder lets go; the escalation
            // asks for the lease on the op's behalf meanwhile.
            //
            // Plan 46 M1.3 step 3 (bucket O, `delegated-holder-cut` 128): not
            // for a settle whose holder is silent and whose lease this
            // node's own observation lets it claim by TTL (`claim_due`)
            // before the op's deadline: the route read the lease (a second,
            // slow one before the job's own) and put the settle in the inbox
            // of a holder nobody reaches, a restarted one that only
            // re-adopts at a forward or its own claim; the settle waited
            // there while the claim, which is all that can end it, was a
            // read behind. It claims. (A claim that falls due after the
            // deadline helps nothing, and a live holder cut off by a
            // partition drains the inbox: `delegated-long-delegation`.)
            let until = self
                .clients
                .get(&rid)
                .filter(|c| c.settle)
                .map(|c| c.submitted.plus(self.dl_t().client_deadline));
            let settle_claims = until.is_some_and(|until| {
                self.lease
                    .claim_due(&self.cfg)
                    .is_some_and(|due| due <= until)
            }) && !self.mode.forwards()
                && !self.cfg.single_writer
                && !self.s3_less()
                && self
                    .lease
                    .obs
                    .as_ref()
                    .is_some_and(|o| Some(o.body.holder) == self.lease.cached_holder);
            if settle_claims {
                self.stats.settle_claims_not_routes += 1;
            }
            // ADR-58 follow-up (flex 736): a settle whose holder is unknown
            // asks a reachable peer, which names the holder it knows, on
            // every other retry (the lease cannot be read while this node's
            // S3 is cut, and the route below then leads nowhere; with S3 up
            // the other retries read it).
            if !settle_claims
                && self.lease.cached_holder.is_none()
                && self
                    .clients
                    .get(&rid)
                    .is_some_and(|c| c.settle && c.acquire_retries % 2 == 1)
                && self.settle_ask_peers(now, rid, None, replica, out)
            {
                return;
            }
            if self.cfg.inbox
                && !settle_claims
                && self
                    .clients
                    .get(&rid)
                    .is_some_and(|c| c.policy == Policy::Client)
            {
                tracing::debug!(
                    node = self.cfg.node_id,
                    ?rid,
                    holder = ?self.lease.cached_holder,
                    "acquire retry: the holder is unreachable, routing again (the inbox)"
                );
                self.route(now, rid, replica, out);
                return;
            }
        }
        self.lease_path(now, rid, replica, out);
    }

    /// The coverage rule: this node holds the lease and has tailed to the
    /// departing holder's head, so `completed` is exact — found means an
    /// earlier attempt took effect (or was refused through an inbox) and
    /// nothing runs again. An op that was never sent anywhere cannot have
    /// taken effect and skips the read (the fast path's cost).
    pub(crate) fn resolve_in_doubt_then_execute(
        &mut self,
        now: Now,
        rid: Rid,
        epoch: Epoch,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> MutateOutcome {
        let (in_doubt, settle) = self.clients.get(&rid).map_or((false, false), |c| {
            (c.forwarded() || c.attempts > 0 || c.settle, c.settle)
        });
        if in_doubt {
            if let Some(outcome) = self.own_completed_answer(now, rid, epoch, replica, out) {
                return outcome;
            }
        }
        // (A settle has no effect to order after this node's replays.)
        if !settle && self.hold_for_lost_deps(now, rid, replica, out) {
            // Held (`finish` leaves a held op alone).
            return MutateOutcome::held(0);
        }
        self.execute_local(now, rid, epoch, replica, out)
    }

    /// The answer to this node's own client from the rid's `completed` row,
    /// at a node that holds the lease (`None`: no outcome here). The answer
    /// waits as the row's rule says (`answer_need_of`; a settle's refusal by
    /// the remote rule, `Core::settle_refusal`), parked in `parked_local` for
    /// `finish`, and `answered_by` is set. Shared by the root path's in-doubt
    /// resolution and the delegate path's dedup of a root row in this node's
    /// own journal (Q-STALE-ROOT-ANSWER).
    pub(crate) fn own_completed_answer(
        &mut self,
        now: Now,
        rid: Rid,
        epoch: Epoch,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> Option<MutateOutcome> {
        // An unreadable outcome holds the op: neither run on a guess, nor a
        // settle's refusal answered as any other row by a second read.
        let Ok(completed) = completed_as_outcome(replica, rid, epoch) else {
            tracing::warn!(
                node = self.cfg.node_id,
                ?rid,
                "the rid's outcome could not be read: the op is held"
            );
            self.stats.unreadable_held += 1;
            return Some(self.own_answer_unrecorded(now, rid, out));
        };
        if let Some(outcome) = completed.clone().filter(|o| *o == MutateOutcome::Abandoned) {
            // The rid's settle refusal (an earlier settle of it here): it
            // is answered once committed, as when it was journaled — never
            // re-tagged `Lone` for this node's own client
            // (`Core::settle_refusal`).
            let position = Position {
                seq: self.ship.head_seq,
                pending: replica.journal_position(epoch),
                streams: Default::default(),
            };
            let Ok(from_log) = replica.try_outcome_from_log(rid) else {
                tracing::warn!(
                    node = self.cfg.node_id,
                    ?rid,
                    "where the rid's refusal came from could not be read: the op is held"
                );
                self.stats.unreadable_held += 1;
                return Some(self.own_answer_unrecorded(now, rid, out));
            };
            let class = if from_log {
                Ok(constellation_meta::RowCommit::ARCHIVE)
            } else {
                self.journaled_answer_class_for(replica, rid, super::Asker::Remote)
            };
            // ADR-88 (DF2): a class the store cannot record is not `EIO` for a
            // row that stands: it asks again at the backoff.
            let Ok(class) = class else {
                self.stats.held_unrecorded += 1;
                return Some(self.own_answer_unrecorded(now, rid, out));
            };
            self.stats.forward_indoubt_resolved += 1;
            if !from_log {
                let shipped = replica.journal_acked_seq().unwrap_or(0);
                if let Some(need) =
                    self.answer_need(&position, class, super::Asker::Remote, shipped)
                {
                    self.rd
                        .parked_local
                        .insert(rid, (Default::default(), Some(need)));
                }
            }
            if let Some(c) = self.clients.get_mut(&rid) {
                c.answered_by = Some(AnswerSource::Sequenced(class));
            }
            return Some(outcome);
        }
        if let Some(outcome) = completed {
            // Plan 30 §M9: a completion found in this node's own
            // unshipped journal is not durable yet under a
            // `Backup`/`S3` policy; the answer waits like a fresh
            // execution's would.
            let position = Position {
                seq: self.ship.head_seq,
                pending: replica.journal_position(epoch),
                streams: Default::default(),
            };
            let durable = self.answer_need_of(rid, &position, replica);
            // (The class first: a row whose class the store cannot record
            // is answered by asking again, and parks nothing, counts
            // nothing and starts no wait.)
            let Ok(source) = self.completed_source(replica, rid) else {
                self.stats.held_unrecorded += 1;
                return Some(self.own_answer_unrecorded(now, rid, out));
            };
            self.stats.forward_indoubt_resolved += 1;
            // Plan 41 P41-01: an acceptance found completed waits for the
            // read-delegation quarantine as a fresh execution's does
            // (`dedup_acceptance_wait`).
            let wait = matches!(outcome, MutateOutcome::Accepted { .. })
                .then(|| self.dedup_acceptance_wait(now, rid, replica, out))
                .flatten();
            if wait.is_some() || durable.is_some() {
                self.rd
                    .parked_local
                    .insert(rid, (wait.unwrap_or_default(), durable));
            }
            if let Some(c) = self.clients.get_mut(&rid) {
                c.answered_by = Some(source);
            }
            return Some(outcome);
        }
        None
    }

    /// Execute as holder, on this node's own behalf (`dispatch_forward`'s
    /// local branch). The op is answered as this node's own sequencing,
    /// of the class the root's answers have now (`answered_by`).
    pub(crate) fn execute_local(
        &mut self,
        now: Now,
        rid: Rid,
        epoch: Epoch,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> MutateOutcome {
        constellation_meta::clear_last_journaled();
        let outcome = self.execute_local_outcome(now, rid, epoch, replica, out);
        let Ok(class) = self.executed_answer_class(replica, rid) else {
            self.stats.held_unrecorded += 1;
            return self.own_answer_unrecorded(now, rid, out);
        };
        // ADR-55 (plan §5.4): the root path's answer that waits for the
        // archive while the root holds a sticky grant of its own (an op in `/`
        // or in another node's subtree).
        if !class.is_final()
            && !class.is_singleton()
            && self
                .dl
                .gens
                .values()
                .any(|g| !g.ended && g.node == self.cfg.node_id && g.non_stealable())
        {
            self.stats.root_own_archive_waits_elsewhere += 1;
        }
        if let Some(c) = self.clients.get_mut(&rid) {
            c.answered_by = Some(AnswerSource::Sequenced(class));
        }
        outcome
    }

    fn execute_local_outcome(
        &mut self,
        now: Now,
        rid: Rid,
        epoch: Epoch,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> MutateOutcome {
        if self.held_back(now, rid, replica, out)
            || self.replay_stays_here(now, rid, true, replica, out)
        {
            return MutateOutcome::held(0);
        }
        let Some((op, policy, deps, tag, settle, fence)) = self.clients.get(&rid).map(|c| {
            (
                c.op.clone(),
                c.policy,
                c.deps,
                c.tag.clone(),
                c.settle,
                super::holder::Fence {
                    routed_gen: 0,
                    touched_gen: c.touched_gen,
                    inbox_ever: c.inbox_ever,
                    // This node's own op: the holder's rule never reads it.
                    echo: None,
                    run_by: None,
                    from_journal: matches!(c.origin, Origin::Replay { .. }),
                    rests_on: c.rests_on,
                },
            )
        }) else {
            // Already finished by a nested pass (see `release_gated`);
            // the outcome goes to `finish`, which drops it.
            return MutateOutcome::Errno(Code::Io);
        };
        // Plan 46 M0.2 (review MUST 1): this node's own op stands behind the
        // replay queue on its keys as another node's does (R3): what the
        // queue holds ran before it, and a placeholder's requester is
        // retrying a row that stood ahead of it. A replay is the queue's
        // own and a settle executes nothing; both go on.
        if !settle
            && !matches!(
                self.clients.get(&rid).map(|c| c.origin),
                Some(Origin::Replay { .. })
            )
            && !self.refusal_journaled_for(&op, fence, replica)
            && self.queue_gate_blocks(rid, &op, replica)
        {
            self.stats.ops_parked_behind_queue += 1;
            self.stats.deleg_exec_parked += 1;
            self.park_exec_local(now, Default::default(), None, rid, true);
            return MutateOutcome::Busy;
        }
        // ADR-47 rule 2, ADR-88 (DF2), for an op of this node's that was
        // sent before, under an unreachable designation: its refusal is
        // journaled and answered like a settle's (`root_journals_refusal`).
        let mut refused_here: Option<Code> = None;
        // Plan 30 §M11: as the root, recall the write delegations the
        // op's keys fall under first, and wait for its `deps`; `finish`
        // skips this rid until the parked continuation executes it.
        if self.cfg.delegation {
            self.deleg_root_sync_due(now, replica, out);
            let keys = super::holder::keys_of_op_in(&op, replica);
            tracing::debug!(
                node = self.cfg.node_id,
                ?rid,
                gens = self.dl.gens.len(),
                ownership = ?replica.resolve_ownership(&keys),
                "root executes locally"
            );
            // Plan 46 M0.3 (S5, ADR-42): a settle executes nothing, and the
            // takeover gate ends its own generations without a recall
            // (`delegation_sync` skips their rows until it opens): the plan
            // would wait on a generation `start_recall` does not know until
            // the gate opens. A gated root's settle is answered by
            // `gate_settle` on keys no generation of another node owns.
            // ADR-64 (R2): nor does a settle at a delegate's cut wait for the
            // release row; it is answered from the dedup or refused, as the
            // release row's append would leave it.
            let at_cut = settle && !self.cfg.root_ignores_cut && replica.settle_at_cut(&keys);
            if at_cut {
                self.stats.settles_answered_at_cut += 1;
            }
            let wait = if !self.deleg_known() || (settle && self.lease.gate.is_some()) || at_cut {
                Default::default()
            } else {
                match self.deleg_recall_plan(now, true, &keys, replica, out) {
                    super::delegate::RecallPlan::None => Default::default(),
                    super::delegate::RecallPlan::Wait(w) => w,
                    super::delegate::RecallPlan::Refuse(code) => {
                        // An op already sent to a generation's holder (or
                        // offered to one here) may have run there: a
                        // refusal for good would tell the application it did
                        // not. It waits for the holder's word instead: its row
                        // (the rid's completion, which ends the wait), its
                        // release or the stream's end; else the client's
                        // deadline answers it in doubt.
                        // (ADR-47: by the op's own send history. `touched_gen`
                        // is set before a send or a local offer to a
                        // generation, `UNKNOWN` for a replay or an in-doubt
                        // resubmission; `EXDEV` is final.)
                        // Fence C9.3 here: a touched inbox-ever rid under a
                        // live non-stealable holder goes to it, one attempt
                        // per round (its deadlines end the bounce).
                        // (ADR-77: such a settle under `ack=s3` is asked of the
                        // holder at every route and spends no attempt: its
                        // silent forwards spend none either, `retry_or_lease`
                        // keeps such a settle forwarding until its deadline.)
                        let held_settle =
                            settle && self.ns_rows_wait_for_root(super::Asker::Remote);
                        if let Some((holder, gen)) = self
                            .local_redirect_to_live_holder(now, code, fence, settle, &keys, replica)
                            .filter(|_| {
                                self.clients
                                    .get(&rid)
                                    .is_some_and(|c| c.attempts < self.cfg.forward_retries)
                            })
                        {
                            if !held_settle {
                                self.stats.inbox_ever_redirects += 1;
                                if let Some(c) = self.clients.get_mut(&rid) {
                                    c.attempts += 1;
                                }
                            }
                            self.stats.local_redirects_to_live_holder += 1;
                            self.send_forward(now, rid, holder, gen, replica, out);
                            return MutateOutcome::held(0);
                        }
                        if self.root_holds_touched(code, fence.touched_gen) {
                            let gens: Vec<u64> = match replica.resolve_ownership(&keys) {
                                constellation_meta::delegation::Ownership::Delegated(d) => {
                                    vec![d.gen]
                                }
                                constellation_meta::delegation::Ownership::CrossSubtree {
                                    involved,
                                    ..
                                } => involved.iter().map(|d| d.gen).collect(),
                                constellation_meta::delegation::Ownership::Root => Vec::new(),
                            };
                            let wait: BTreeSet<u64> =
                                gens.into_iter().map(super::delegate::wait_id).collect();
                            if !wait.is_empty() {
                                if let Some(c) = self.clients.get_mut(&rid) {
                                    c.designation_held = true;
                                }
                                self.park_exec_local(now, (wait, None), None, rid, false);
                                return MutateOutcome::Busy;
                            }
                        }
                        // (ADR-88 (DF2): a refusal of an op that was ever
                        // sent anywhere is journaled, `root_journals_refusal`;
                        // the answer waits for the row like any refusal's. An
                        // op never sent has no other copy to contradict, and
                        // its refusal stays this node's own.)
                        let ever_sent = self.clients.get(&rid).is_some_and(ClientOp::ever_sent);
                        if ever_sent && self.root_journals_refusal(code, fence.touched_gen) {
                            refused_here = Some(code);
                            Default::default()
                        } else {
                            self.note_final_nonholder_refusal(rid, code, false);
                            return MutateOutcome::Errno(code);
                        }
                    }
                    // The gate recalls nothing (ADR-42): retried once it opens.
                    super::delegate::RecallPlan::Gated => return MutateOutcome::Busy,
                    // ADR-55: the root's own stream; the delegate executor
                    // takes the op once it is honoured.
                    // ADR-56: an op that was away (forwarded to a holder the
                    // subtree was handed over from) comes back through here
                    // when the stream is this node's own; `submit`'s order:
                    // the stream takes it, the client is answered from there.
                    super::delegate::RecallPlan::Hold(_) => {
                        // This node is the sequencer the stream would ask. The
                        // caller found no outcome of the rid here, and if no
                        // executed answer waits for it either, it has not run:
                        // `Held { yours }`, as a delegate's forward hears it. An
                        // earlier word does not count, and this one lasts while
                        // the op waits in the stream (`answer_not_owner`).
                        let answer_waits = self.rid_answer_parked(rid);
                        if let Some(c) = self.clients.get_mut(&rid) {
                            c.unsay_mine();
                            if !answer_waits && !c.may_run_here() {
                                c.sequencer_says_mine();
                                self.stats.root_own_says_mine += 1;
                            }
                        }
                        let taken = self.offer_to_own_delegation(now, rid, replica, out);
                        if !self.own_op_waits_in_stream(rid) {
                            if let Some(c) = self.clients.get_mut(&rid) {
                                c.unsay_mine();
                            }
                        }
                        if !taken {
                            // The stream does not take it yet (the op was sent
                            // to a sequencer that may have run it, or the stream
                            // is not honoured): asked again after a back-off,
                            // which finds the sequencer's row, or the stream.
                            if let Some(c) = self.clients.get_mut(&rid) {
                                c.phase = Phase::Backoff;
                            }
                            let delay = self.cfg.forward_backoff_ms.max(1);
                            let timer = self.set_timer_wait(
                                now.wait.plus(delay),
                                Timer::ForwardBackoff(rid),
                                out,
                            );
                            if let Some(c) = self.clients.get_mut(&rid) {
                                c.timer = Some(timer);
                            }
                        }
                        return MutateOutcome::Held {
                            retry_ms: 0,
                            outwait_ms: None,
                            lost_chunk: false,
                            releasing: false,
                            yours: false,
                            kind: HoldKind::Plain,
                        };
                    }
                }
            };
            // (A journaled refusal orders nothing: no `deps` wait.)
            let deps_wait = (!settle && refused_here.is_none() && !replica.reaches_streams(&deps))
                .then_some(deps);
            if !wait.is_empty() || deps_wait.is_some() {
                if deps_wait.is_some() {
                    self.stats.deleg_deps_waits += 1;
                }
                tracing::debug!(
                    node = self.cfg.node_id,
                    ?rid,
                    ?wait,
                    ?deps_wait,
                    applied = ?replica.applied_position(),
                    "root parks a local execution"
                );
                self.stats.deleg_exec_parked += 1;
                self.park_exec_local(now, (wait, None), deps_wait, rid, false);
                return MutateOutcome::Busy;
            }
        }
        // Plan 30 §M8, option (c) (review S1): the root's own op recalls
        // every read delegation that misses it *before* it executes, as a
        // forwarded one does (`holder.rs`, `recall_before_execute`): a root
        // deposed while its honour still runs (a seal of a live holder)
        // must not answer its own client from a row that reached the log
        // while a grant of this root still serves the old state. Not for a
        // settle (it executes nothing). A retry the dedup answers never gets
        // here (`resolve_in_doubt_then_execute`). Parked as a delegation
        // recall's execution is (`ExecuteLocal`): re-run once the recall is
        // acked or the grant outwaited, or the lease path if it is lost.
        // Only the grants that miss it, not the quarantine: the op's own
        // acknowledgement waits for that after the execution, and no other
        // node answers this node's rid from the log (the backup-strict
        // seeds 892, 894 of `+unsettled` settled `EIO` otherwise: parked
        // through a long quarantine, past the client's settle window).
        let touched = if !settle && refused_here.is_none() && self.cfg.recall_before_ack {
            replica.recall_inos_of_op(&op)
        } else {
            Vec::new()
        };
        if !touched.is_empty() {
            let me = self.cfg.node_id;
            if let Some(wait) = self.recall_before_execute(now, me, &touched, false, replica, out) {
                self.stats.local_recalls_first += 1;
                self.stats.deleg_exec_parked += 1;
                self.park_exec_local(now, wait, None, rid, false);
                return MutateOutcome::Busy;
            }
        }
        if !settle && refused_here.is_none() {
            self.audit_root_path_execution(&op, replica);
        }
        if self.cfg.placement && self.cfg.delegation && refused_here.is_none() {
            let dirs = Core::dirs_of_keys(&super::holder::keys_of_op(&op), replica);
            self.place_note(self.cfg.node_id, dirs);
        }
        let _class = self.journal_class();
        // A refusal of an op that was sent before: a copy of it may still run at
        // the next holder, if this node loses the lease before the log has the
        // refusal's row. So the refusal is journaled and answered by the rule for
        // another node's op, never from this disk alone, as a settle's is.
        // An op never sent has no other copy.
        let refusal_asker = if self.clients.get(&rid).is_some_and(ClientOp::ever_sent) {
            super::Asker::Remote
        } else {
            super::Asker::Own
        };
        let mut refused = false;
        // Plan 43 C2 (§5.3 item 5): this node settles its own op as the root
        // (`resolve_in_doubt_then_execute` found no outcome): refused for
        // good, answered once the refusal's row is committed (below).
        let outcome = if let Some(code) = refused_here {
            if !self.journal_inbox_ever_refusal(now, rid, code, replica, out) {
                return MutateOutcome::Busy;
            }
            (MutateOutcome::Errno(code), None)
        } else if settle {
            match self.settle_refusal(rid, Some(&op), super::Asker::Own, replica) {
                // (Not journaled: the requester retries the settle.)
                MutateOutcome::Busy => return MutateOutcome::Busy,
                settled => {
                    // Its answer waits for the log: start a round now, not
                    // at the idle backoff's next one.
                    self.nudge(now, out);
                    (settled, None)
                }
            }
        } else {
            self.tripwire_ungated_exec(replica);
            let executed = constellation_meta::locks::TokenPath::Local
                .scope(|| replica.execute(&op, Some(rid), &tag, now));
            // The op ran (or was refused): grants on its inodes may resume.
            if !touched.is_empty() {
                self.recall_unblock(now, &touched);
            }
            match executed {
                Ok(records) => {
                    if policy == Policy::Client {
                        self.lease.touch(now);
                    }
                    if self.kernel_lacks(rid) {
                        replica.note_foreign_executed(&records);
                    }
                    self.nudge(now, out);
                    // Plan 30 §M8: the sequencer's own writes recall read
                    // delegations too; `finish` parks the reply until done.
                    // (`_executed`: plus what an unlink or rename changed
                    // that its records do not name.)
                    let inos = constellation_meta::recall_inos_executed(&records);
                    let wait = self.recall_needed(now, &inos, None, replica, out);
                    (MutateOutcome::Accepted { epoch, records }, wait)
                }
                // Nothing ran and nothing was written: no outcome.
                Err(MetaError::NotAdmitted) => {
                    return self.own_answer_unrecorded(now, rid, out);
                }
                // A stale base or an ended grant is a definitive answer (a
                // client rebases or reissues under a fresh rid; a replay makes
                // its conflict copy): the rid's outcome, journaled like any
                // refusal (`Code::Stale`: a dedup answers it as the conflict it
                // was), as the inbox drain journals it. Unrecorded, a copy of
                // the op queued by the same rid on another node (as `Records`,
                // which apply without the base check or the token) could still
                // run it.
                Err(MetaError::Conflict) => {
                    if matches!(op, MutateOp::SetManifest { .. }) {
                        if !self.record_refusal(rid, Code::Stale, Some(&op), refusal_asker, replica)
                        {
                            return self.own_answer_unrecorded(now, rid, out);
                        }
                        refused = true;
                    }
                    (MutateOutcome::Conflict { manifest: None }, None)
                }
                // Plan 30 §M14 phase 2: the op's lock grant ended; nothing ran
                // but the refusal's row. That row is the rid's outcome, so the
                // answer waits for its commit as every refusal's does (below;
                // plan 46 I1: answered at once, it claimed a commit nothing
                // backed).
                Err(MetaError::LockLapsed) => {
                    self.stats.lock_lapsed_refusals += 1;
                    if !self.record_refusal(rid, LAPSED_CODE, Some(&op), refusal_asker, replica) {
                        return self.own_answer_unrecorded(now, rid, out);
                    }
                    refused = true;
                    (MutateOutcome::LockLapsed, None)
                }
                Err(MetaError::OutcomeTrimmed) => {
                    self.nudge(now, out);
                    let refused = self.refuse_unvouched(rid, super::Asker::Own, replica);
                    (refused, None)
                }
                Err(error) => {
                    // Plan 30 §M9: a definitive refusal is journaled as an
                    // outcome (`record_refusal`), for the same reason as a
                    // forwarded op's — and so that the refusal's position is
                    // never "nothing unshipped": under `Backup`/`S3` the
                    // answer then waits for that row to reach the backup /
                    // the log, which is what proves this node still holds.
                    // Without it a holder taken over fast (`ack=s3`, a seal)
                    // could answer a refusal from its stale replica at once
                    // (long-acks3 seed 50277: EEXIST for a name a newer
                    // holder had already renamed away).
                    let code = error.code();
                    // (Not journaled: no answer. The op asks again, and its
                    // deadline ends it in doubt.)
                    if !self.record_refusal(rid, code, Some(&op), refusal_asker, replica) {
                        return self.own_answer_unrecorded(now, rid, out);
                    }
                    refused = true;
                    (MutateOutcome::Errno(code), None)
                }
            }
        };
        // Plan 30 §M9: accepted or refused, the reply observed the
        // journal as it stands; under a `Backup`/`S3` policy it leaves
        // only once that is durable.
        let position = Position {
            seq: self.ship.head_seq,
            pending: replica.journal_position(epoch),
            streams: Default::default(),
        };
        // (A settle's refusal waits for its commit like another node's
        // answer: never the lone shortcut, `settle_refusal`; so does a
        // journaled inbox-ever refusal, whose batch a successor may drain, and
        // any refusal of an op that was sent before.)
        let refused_after_sent = refused && refusal_asker == super::Asker::Remote;
        let durable = if settle || refused_here.is_some() || refused_after_sent {
            // For its own row, not the tip: another thread's row can be there
            // by now, and ships first if this one waits behind a held row. And
            // always by the remote rule, which `answer_need_of` has for this
            // node's own rids only: a placeholder's settle has another's.
            let need = self.answer_need_of(rid, &position, replica).or_else(|| {
                let row = replica.journal_class_of_rid(rid).map(|(first, _)| first);
                let row = row.or(position.pending.map(|p| p.jseq))?;
                let shipped = replica.journal_acked_seq().unwrap_or(0);
                (!self.park_durable(row, true, shipped)).then_some(row)
            });
            if refused_after_sent && need.is_some() {
                // The answer waits for the log: a round now.
                self.nudge(now, out);
                if self.ack_need(&position).is_none() {
                    self.stats.sent_refusals_awaiting_log += 1;
                }
            }
            need
        } else {
            self.ack_need(&position)
        };
        let (outcome, wait) = outcome;
        if wait.is_some() || durable.is_some() {
            self.rd
                .parked_local
                .insert(rid, (wait.unwrap_or_default(), durable));
        }
        outcome
    }

    // ---- finishing ----

    /// Chunk metered-own-rows: what of the reply's position this node
    /// already has. The sequencer named its own transactions still
    /// unshipped through the position (`OwnRows`): a `back` close answered
    /// at once and deferred there behind its chunk, held here on a metered
    /// network. Those whose effects this replica carries (or that have
    /// none: refusals) are excused from the watermark the reply raises
    /// (kept with the op: `observe` uses them, now or once the log answers
    /// an `AwaitingLog` op), and nothing is uploaded for them; what the
    /// rest wait for — this op's own transaction, an earlier incarnation's,
    /// any other node's op deferred behind this node's chunks — still is.
    /// Returns `own_chunks` narrowed to that (`None` when nothing is left).
    ///
    /// Safe because every row through the position is either at most the
    /// log position a read waits for, or one of this node's own whose
    /// effect is in this replica already, in the sequencer's order: the
    /// sequencer evaluated the reply on its journal, this node's rows
    /// included, and installed them here on the same state (an accepted
    /// reply is installed only on its `base`, and only a transaction the
    /// sequencer ships later than the rows below it can be deferred). Every
    /// other node's row is still waited for; one deferred behind this
    /// node's chunks makes this node upload them (`OwnRows::others`). A
    /// shadow rolled back later (a deposition) queues its replay, which
    /// every read of its keys waits for.
    fn settle_own_rows(
        &mut self,
        rid: Rid,
        own_chunks: OwnChunks,
        own_rows: Option<&constellation_meta::OwnRows>,
        replica: &dyn Replica,
    ) -> OwnChunks {
        let Some(rows) = own_rows else {
            if let Some(c) = self.clients.get_mut(&rid) {
                c.excused.clear();
            }
            return own_chunks;
        };
        let rids: Vec<Rid> = rows
            .txs
            .iter()
            .filter(|t| t.effect)
            .map(|t| t.rid)
            .collect();
        let installed = replica.effects_installed(&rids);
        let (excused, upload) = rows.settle(|r| installed.contains(&r));
        if !excused.is_empty() {
            self.stats.own_rows_excused += 1;
        }
        if let Some(c) = self.clients.get_mut(&rid) {
            c.excused = excused;
        }
        match own_chunks {
            OwnChunks::None => OwnChunks::None,
            _ if upload.is_empty() => OwnChunks::None,
            OwnChunks::Streamed(_) => OwnChunks::Streamed(upload),
            OwnChunks::Upload(_) => OwnChunks::Upload(upload),
        }
    }

    /// [`Self::observe`] a reply's position, for an op that finishes
    /// with it. Chunk close-stall-followup: every later read here waits
    /// until the log reaches that position, and the sequencer said whether
    /// that waits for this node's own held chunks (`OwnChunks`, through
    /// the position: a `back` close of this node's answered at once and
    /// still deferred there keeps every segment's `through` below it).
    /// `Upload`: upload them now, as for an op's own record; nothing else
    /// would on a metered network, and the reads would wait out the
    /// session budget until the watermark's TTL drops it. `Streamed`: the
    /// stream brings the position here. Chunk metered-own-rows: not when
    /// the watermark is reached already (the rows are here, streamed or
    /// excused), and repeated while it stays unreached
    /// (`Core::on_observed_upload`: a pass that failed).
    fn observe_reply(
        &mut self,
        now: Now,
        rid: Rid,
        position: Position,
        own_chunks: &OwnChunks,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let client = self
            .clients
            .get(&rid)
            .is_some_and(|c| c.origin == Origin::Client);
        self.observe(rid, position, replica);
        if let (true, OwnChunks::Upload(inos)) = (client, own_chunks) {
            if self.cfg.own_record_wait_ms > 0 && !inos.is_empty() && !replica.reaches_observed() {
                self.stats.own_record_uploads += 1;
                tracing::debug!(
                    node = self.cfg.node_id,
                    ?rid,
                    ?inos,
                    "an observed position waits for this node's pending chunks: uploading them"
                );
                out.push(Action::UploadAwaited { inos: inos.clone() });
                self.repeat_observed_upload(now, inos, out);
            }
        }
    }

    /// Chunk metered-own-rows (review nit): repeat an observed position's
    /// upload every `own_record_wait_ms` while the watermark stays
    /// unreached, as an op's own-record upload is: one pass that failed
    /// (S3 away a moment) left the reads waiting out the watermark's TTL.
    /// A pass with nothing left to upload costs an index lookup per
    /// inode. At most [`OBSERVED_UPLOAD_REPEATS`] times per raise.
    fn repeat_observed_upload(&mut self, now: Now, inos: &[Ino], out: &mut Vec<Action>) {
        let u = &mut self.observed_upload;
        u.inos.extend(inos.iter().copied());
        u.repeats = 0;
        if u.timer.is_none() {
            let t = self.set_timer_wait(
                now.wait.plus(self.cfg.own_record_wait_ms),
                Timer::ObservedUpload,
                out,
            );
            self.observed_upload.timer = Some(t);
        }
    }

    /// `Timer::ObservedUpload` (see [`Self::repeat_observed_upload`]).
    pub(crate) fn on_observed_upload(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        self.observed_upload.timer = None;
        let u = &mut self.observed_upload;
        if u.inos.is_empty() || replica.reaches_observed() || u.repeats >= OBSERVED_UPLOAD_REPEATS {
            *u = ObservedUpload::default();
            return;
        }
        u.repeats += 1;
        let inos: Vec<Ino> = u.inos.iter().copied().collect();
        self.stats.own_record_uploads += 1;
        tracing::debug!(
            node = self.cfg.node_id,
            ?inos,
            "an observed position still waits for this node's pending chunks: uploading again"
        );
        out.push(Action::UploadAwaited { inos });
        let t = self.set_timer_wait(
            now.wait.plus(self.cfg.own_record_wait_ms),
            Timer::ObservedUpload,
            out,
        );
        self.observed_upload.timer = Some(t);
    }

    /// Plan 30 §M6: a client-visible reply to `rid` observed `position`
    /// without installing its effects here: raise `observed`, less the
    /// rows of this node's own its reply excused (`settle_own_rows`). A
    /// replay's outcome is not client-visible and raises nothing.
    fn observe(&self, rid: Rid, position: Position, replica: &dyn Replica) {
        if let Some(c) = self
            .clients
            .get(&rid)
            .filter(|c| c.origin == Origin::Client)
        {
            replica.raise_observed_excusing(position, &c.excused);
        }
    }

    /// Plan 31 C8 × write-back (chunk close-stall-metered): this node's
    /// forwarded op waits for its own transaction — accepted on state
    /// this replica has not applied (`AwaitingLog`), or answered `Held`
    /// while the holder's acknowledgement waits for durability — and the
    /// sequencer said what it waits for from here (`OwnChunks`,
    /// `Core::own_chunks_for`). A `--write-mode back` close forwards its
    /// manifest with chunks still pending here (`meta::store::remote`);
    /// the sequencer ships that transaction, and every later one that
    /// depends on it (a `chmod` or a `rename` of the same file, plan 30
    /// §M4's key dependence), only once this node reports the chunks up,
    /// and with the upload hold on (a metered network) this node's rounds
    /// upload nothing, so the op used to wait out the whole forward
    /// deadline and end in doubt (chunk 39b on real S3; the review's
    /// `chmod` right after the close). Any op, not only the close: the
    /// answer names the inodes whose chunks it waits for.
    ///
    /// - `Upload`: nothing but this node's upload brings the transaction
    ///   back (no backup holds it, so no pre-S3 stream carries it;
    ///   `ack=s3`; the stream stops before it at a chunk this node lacks;
    ///   a delegate's execution): upload the inodes' pending chunks now
    ///   (`Action::UploadAwaited`). That is a durability need of this op,
    ///   as an `fsync`'s is, and the hold exempts it.
    /// - `Streamed`: the sequencer's stream carries it here past those
    ///   chunks, which stay held. Only a stream that stalls (a backup
    ///   lost after the reply) leaves the op waiting: past
    ///   `own_record_wait_ms` the safety timer uploads them anyway.
    /// - `None`: nothing of this node's is pending in what it waits for.
    ///
    /// After an upload the timer repeats it every `own_record_wait_ms`
    /// while the op still exists (a pass that failed). The op's phase is
    /// not consulted: whatever it waits in after this (a retry, a new
    /// holder, the lease path) its transaction still needs the same
    /// chunks in S3 before any sequencer ships it, and a pass with
    /// nothing left to upload costs one index lookup per inode in the
    /// driver. The timer is cancelled when the op finishes.
    pub(crate) fn await_own_records(
        &mut self,
        now: Now,
        rid: Rid,
        own_chunks: OwnChunks,
        out: &mut Vec<Action>,
    ) {
        let wait = self.cfg.own_record_wait_ms;
        // `0` turns the whole mechanism off (the stall comes back: for
        // reproducing it).
        if wait == 0 {
            return;
        }
        let Some(c) = self.clients.get_mut(&rid) else {
            return;
        };
        let (inos, upload) = match own_chunks {
            OwnChunks::None => return,
            OwnChunks::Streamed(inos) => (inos, false),
            OwnChunks::Upload(inos) => (inos, true),
        };
        let fresh = inos.iter().any(|ino| !c.own_record_inos.contains(ino));
        c.own_record_inos.extend(inos);
        if fresh {
            c.own_record_uploaded = false;
        }
        if upload {
            if !c.own_record_uploaded {
                self.upload_own_records(now, rid, out);
            }
        } else if c.own_record_timer.is_none() {
            let t = self.set_timer_wait(now.wait.plus(wait), Timer::OwnRecordWait(rid), out);
            self.clients
                .get_mut(&rid)
                .expect("present")
                .own_record_timer = Some(t);
        }
    }

    /// `Timer::OwnRecordWait`: the op still waits (a stale fire finds no
    /// op: the timer is cancelled when it finishes).
    pub(crate) fn on_own_record_wait(&mut self, now: Now, rid: Rid, out: &mut Vec<Action>) {
        let Some(c) = self.clients.get_mut(&rid) else {
            return;
        };
        c.own_record_timer = None;
        self.upload_own_records(now, rid, out);
    }

    fn upload_own_records(&mut self, now: Now, rid: Rid, out: &mut Vec<Action>) {
        let Some(c) = self.clients.get_mut(&rid) else {
            return;
        };
        if c.own_record_inos.is_empty() {
            return;
        }
        let inos: Vec<Ino> = c.own_record_inos.iter().copied().collect();
        c.own_record_uploaded = true;
        let old = c.own_record_timer.take();
        if let Some(old) = old {
            self.cancel_timer(old, out);
        }
        self.stats.own_record_uploads += 1;
        tracing::debug!(
            node = self.cfg.node_id,
            ?rid,
            ?inos,
            "forwarded op waits for its own transaction: uploading the pending chunks it needs"
        );
        out.push(Action::UploadAwaited { inos });
        let wait = self.cfg.own_record_wait_ms;
        if wait > 0 {
            let t = self.set_timer_wait(now.wait.plus(wait), Timer::OwnRecordWait(rid), out);
            self.clients
                .get_mut(&rid)
                .expect("present")
                .own_record_timer = Some(t);
        }
    }

    /// Whether the pre-S3 stream installed `rid`'s transaction here
    /// (adopting it as this node's op): then an accepted reply this
    /// replica could not install as a shadow is answered at once.
    ///
    /// A delegate's reply too (its position names the delegation stream):
    /// the root appends a generation's stream in index order, after the
    /// `deps` of each transaction and after everything it had streamed to
    /// the delegate, so the root's journal through the transaction
    /// completing `rid` holds everything the delegate evaluated it
    /// against — the delegate's own earlier transactions, root rows it
    /// held only as streamed speculation, the log it had applied. The
    /// pre-S3 stream installs that journal here contiguously from the
    /// applied log, in order, so the op's effect sits exactly where the
    /// log will put it. (A first version of this rule, with the root's
    /// stream alone, failed `delegated-holder-cut` seed 1607: a takeover
    /// re-shipped the predecessor's appends of delegate streams without
    /// their origin and behind the successor's own delegate rows, so the
    /// log's order differed from the journal's the stream had carried;
    /// both are fixed in the takeover, see `apply_backup_tail` and
    /// `Meta::strand_for_takeover`.)
    fn adopt_streamed(&mut self, rid: Rid, position: &Position, replica: &dyn Replica) -> bool {
        let Some((op, tag)) = self
            .clients
            .get(&rid)
            .map(|c| (c.op.clone(), c.tag.clone()))
        else {
            return false;
        };
        match replica.adopt_streamed(rid, &op, &tag) {
            Ok(true) => {
                tracing::debug!(
                    node = self.cfg.node_id,
                    ?rid,
                    "accepted forward answered from the pre-S3 stream"
                );
                self.stats.awaited_log_streamed += 1;
                if self.epoch.open {
                    self.stats.epoch_forwards_streamed += 1;
                }
                if !position.streams.is_empty() {
                    self.stats.awaited_log_streamed_deleg += 1;
                }
                true
            }
            Ok(false) => false,
            Err(error) => {
                tracing::warn!(%error, node = self.cfg.node_id, ?rid, "failed to adopt a streamed transaction");
                false
            }
        }
    }

    /// Plan 30 §M9 (the OVH run's findings 4 and 6): the holder's pre-S3
    /// stream just installed the transactions completing `installed`
    /// (with their keys): every op of this node waiting for the log
    /// among them — a forward accepted behind unshipped work on its keys,
    /// as a close after a create or a `utimensat` after a close from a
    /// non-owning node is — has its effect here now, in the holder's
    /// order: answer it, as an installed shadow would be. Before, it
    /// waited for the segment to reach S3 and come back, one S3 round
    /// trip per such op although the stream had delivered it.
    pub(crate) fn answer_awaiting_streamed(
        &mut self,
        now: Now,
        installed: &[(Rid, KeySet)],
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        for (rid, keys) in installed {
            let Some((epoch, position)) = self.clients.get(rid).and_then(|c| match c.phase {
                Phase::AwaitingLog { epoch, position } => Some((epoch, position)),
                _ => None,
            }) else {
                continue;
            };
            if !self.adopt_streamed(*rid, &position, replica) {
                continue;
            }
            replica.note_covering(keys.clone(), position);
            self.finish(
                now,
                *rid,
                MutateOutcome::Accepted {
                    epoch,
                    records: Vec::new(),
                },
                replica,
                out,
            );
        }
    }

    /// After segments were applied: answer every op waiting for the log
    /// whose completion is now here — a forward accepted on a stale base,
    /// or an inbox op whose outcome the holder shipped.
    pub(crate) fn answer_awaiting_log(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let waiting: Vec<(Rid, Epoch, Option<Position>)> = self
            .clients
            .iter()
            .filter_map(|(rid, c)| match c.phase {
                Phase::AwaitingLog { epoch, position } => Some((*rid, epoch, Some(position))),
                Phase::InboxWaiting { epoch } | Phase::InboxQueued { epoch } => {
                    Some((*rid, epoch, None))
                }
                _ => None,
            })
            .collect();
        // Plan 46 M0.3 (S5, ADR-42): inside a takeover gate the replica's
        // `completed` also holds what the gate re-appended to its journal
        // (the predecessor's tail, a delegate's rows): the journal's, not
        // the log's yet (I1: an inbox op answered from the re-shipped tail
        // before it shipped). The node's own ship answers it (`ship_landed`
        // calls this once rows are in the log), or the open
        // (`resolve_moot_waits`). A belt: the gate's root rows are also
        // refused by `own_unshipped_root_row` below, and its delegation rows
        // by `completed_row_settled`; the scan stays as the one check that
        // names the gate's journal outright. An op so held under an epoch
        // hold or an S3 outage waits for its client deadline.
        let gated_journal: Option<std::collections::BTreeSet<Rid>> =
            (self.lease.gate.is_some() && !waiting.is_empty()).then(|| {
                replica
                    .journal_txs_from(0, usize::MAX)
                    .iter()
                    .flat_map(|tx| &tx.records)
                    .filter_map(|rec| match rec {
                        LogRecord::Completed { rid } | LogRecord::Refused { rid, .. } => Some(*rid),
                        _ => None,
                    })
                    .collect()
            });
        for (rid, epoch, position) in waiting {
            if gated_journal.as_ref().is_some_and(|j| j.contains(&rid)) {
                continue;
            }
            // (Unreadable: it goes on waiting, and is looked at again: the
            // log may bring nothing more.)
            let outcome = match completed_as_outcome(replica, rid, epoch) {
                Ok(Some(outcome)) => outcome,
                Ok(None) => continue,
                Err(_) => {
                    self.stats.unreadable_held += 1;
                    self.arm_log_recheck(now, rid, out);
                    continue;
                }
            };
            // Not from this delegate's own uncommitted row (D6): the log's
            // answer is still to come. Nor from a root row of this node's
            // own unshipped journal, gate or no gate (`own_unshipped_root_row`).
            if !self.completed_row_settled(rid, replica) || own_unshipped_root_row(replica, rid) {
                continue;
            }
            match position {
                // Plan 30 §M6: normally already dominated by the applied
                // position (the segment carrying the completion ships
                // everything before it), unless an M4 held row keeps the
                // shipped-through position below it.
                Some(position) => {
                    self.observe(rid, position, replica);
                    // The outcome is the log's, which need not be what the
                    // sequencer said (long-delegated seed 1297: a delegate's
                    // tentative acceptance, its generation ended, the rid
                    // run again and refused): the client hears what the log
                    // carries.
                    if let Some(c) = self.clients.get_mut(&rid) {
                        c.answered_by = Some(AnswerSource::Sequenced(
                            constellation_meta::RowCommit::ARCHIVE,
                        ));
                    }
                }
                // M13: an inbox outcome rides the log behind every row it
                // was evaluated against; nothing to raise. Read from the
                // log: the archive's (the sequencer that drained the batch
                // was judged where it journaled the row, but its answer
                // reached this node only through the log).
                None => {
                    self.inbox_answered(now, rid);
                    if let Some(c) = self.clients.get_mut(&rid) {
                        c.answered_by = Some(AnswerSource::Sequenced(
                            constellation_meta::RowCommit::ARCHIVE,
                        ));
                    }
                }
            }
            self.finish(now, rid, outcome, replica, out);
        }
    }

    /// After every event: once this node holds an S3 lease with its view
    /// open, the waits a takeover makes moot end at once instead of at
    /// their own timers — above all an op of this node that some earlier
    /// holder accepted on a base this replica had not applied
    /// (`AwaitingLog`). The acquisition tailed the log to head and
    /// applied the predecessor's backup tail before the view opened, so
    /// `completed` is exact for every epoch below this one: the rid's
    /// outcome is there (answered from it, parked for durability like a
    /// fresh execution's), or it never landed and cannot any more (the
    /// predecessor's later segments are fenced by the marker), so it
    /// executes here by rid. Before, such an op waited for a log that
    /// would never carry it, up to the client deadline, and the client
    /// heard in doubt (`EIO`) for a write that had landed.
    ///
    /// Round 9: also this node's own settle backing off between forwards
    /// (`Backoff`); its timer resolves it the same way
    /// (`on_forward_backoff`), up to a back-off later, and a deadline can
    /// fall in between (`sticky-s4-merge` seed 73).
    ///
    /// W2: also an op waiting on a lease read to learn the holder
    /// (`LearnHolder`; any op, as `AcquireRetry`): this node holds, so the
    /// read could only name it. The read is not cancelled; the op's phase
    /// moves to `WaitingLease` first so its late answer routes nothing.
    ///
    /// Also: an inbox op durable under an older epoch (the gate drained
    /// that epoch's inbox, so the same rule holds; before, it waited for
    /// the next recheck), and an op backing off between acquisitions.
    /// Not: a continuation-epoch hold (S3 away, `completed` not exact);
    /// an op awaiting the log under this very epoch (a delegate's
    /// stream: the log carries it); a forward in flight or backing off
    /// (its own short timer checks the view first).
    pub(crate) fn resolve_moot_waits(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if self.clients.is_empty() || self.lease.epoch_held() {
            return;
        }
        let Some(held) = self.lease.held.as_ref().map(|(l, _)| l.epoch) else {
            return;
        };
        if self.lease.new_mutation_epoch(now, &self.cfg) != Some(held) {
            return;
        }
        let epoch = held;
        let moot = |c: &ClientOp| match c.phase {
            Phase::AwaitingLog { epoch: e, .. } | Phase::InboxWaiting { epoch: e } => e < epoch,
            Phase::AcquireRetry => true,
            // Round 9 (review 3, MUST-2): a settle of this node's own backing
            // off between forwards; its timer would resolve it so
            // (`on_forward_backoff`), up to a backoff later.
            //
            // W2hang: once per epoch. The resolution can end in `Backoff`
            // again (the op was sent to a sequencer that may have run it, and
            // this node's own stream does not take it: the answer is the
            // sequencer's row or the stream's release, neither of which this
            // pass brings). Resolving it again on every event re-armed its
            // timer each time, and an event that is a stale timer's own fire
            // re-armed two: the events multiplied without end.
            Phase::Backoff => c.settle && c.moot_backoff_epoch != Some(epoch),
            // W2 (Fix 2): an op waiting for a lease read to learn who holds.
            // This node holds with its view open, and the acquisition
            // tailed to head first, so the answer would only say "this
            // node" (`lease_path`). The read is not cancelled; its late
            // answer finds the phase moved on (`on_holder_learned`).
            Phase::LearnHolder => true,
            _ => false,
        };
        let mut rids: Vec<(u64, Rid)> = self
            .clients
            .iter()
            .filter(|(_, c)| moot(c))
            .map(|(rid, c)| (c.order, *rid))
            .collect();
        if rids.is_empty() {
            return;
        }
        rids.sort_unstable();
        for (_, rid) in rids {
            // An earlier iteration's `finish` may have released or
            // finished this one; the view may have closed.
            let Some(c) = self.clients.get_mut(&rid) else {
                continue;
            };
            if !moot(c) {
                continue;
            }
            if self.lease.new_mutation_epoch(now, &self.cfg) != Some(epoch) {
                return;
            }
            let c = self.clients.get_mut(&rid).expect("present");
            let kind = c.phase_kind();
            let backing_off = matches!(c.phase, Phase::Backoff);
            c.moot_backoff_epoch = Some(epoch);
            let learning = matches!(c.phase, Phase::LearnHolder);
            if learning {
                // The read stays out and cannot be cancelled: leave the
                // phase before anything else, as `lease_path` does, so an
                // exit that keeps the op (a recall's park, a lost-deps
                // hold) cannot let the late answer route it again. The op's
                // forward ended before it entered `LearnHolder`, but its
                // requests may still be mapped: a timed-out settle's kept
                // late requests (TFIX R2, `keep_late_req`) and an ADR-58
                // probe in flight. This node holds now, so none of their
                // answers is adopted: unmap them with the phase.
                for late in c.late_reqs.drain(..) {
                    self.by_req.remove(&late.req);
                }
                if let Some((req, ..)) = c.probe.take() {
                    self.by_req.remove(&req);
                }
                c.phase = Phase::WaitingLease;
            }
            debug_assert!(
                !learning || !self.by_req.values().any(|r| *r == rid),
                "a mooted LearnHolder op with a request still mapped"
            );
            if let Some(t) = c.timer.take() {
                self.cancel_timer(t, out);
            }
            self.inbox.pending.remove(&rid);
            match kind {
                ClientPhase::AwaitingLog => self.stats.awaiting_log_resolved += 1,
                ClientPhase::InboxWaiting => self.stats.inbox_waits_resolved += 1,
                _ => {}
            }
            if backing_off {
                self.stats.settles_backoff_resolved += 1;
            }
            if learning {
                self.stats.learn_holder_waits_resolved += 1;
            }
            tracing::debug!(
                node = self.cfg.node_id,
                ?rid,
                ?kind,
                epoch,
                "this node holds: resolving a wait its acquisition made moot"
            );
            self.resolve_after_acquire(now, rid, epoch, replica, out);
            debug_assert!(
                self.clients
                    .get(&rid)
                    .is_none_or(|c| c.phase != Phase::LearnHolder),
                "a mooted LearnHolder op left in LearnHolder"
            );
            // Every moot arm resolves an op once per view: it must not come
            // out of the resolution in a moot phase again (the Backoff arm
            // is gated by `moot_backoff_epoch`, the others by their phase).
            debug_assert!(
                self.clients.get(&rid).is_none_or(|c| !moot(c)),
                "a resolved op is still moot"
            );
        }
    }

    /// After every event, on a node that does not hold the lease: an op
    /// accepted by an earlier holder on a base this replica had not
    /// applied (`AwaitingLog`) whose epoch the log has since moved past
    /// without its completion (`answer_awaiting_log` answers those that
    /// came). The log is applied in order, so the dead holder's epoch is
    /// all here and the acceptance never shipped — unless a sealed
    /// backup's tail re-ships it under the new epoch, which the new
    /// holder's gate applies before it answers. Either way it is the new
    /// holder's to settle: the op goes there again by rid (in doubt:
    /// answered from `completed`, or executed once). Before, it waited for
    /// the client deadline (40 s) and its client heard in doubt (`EIO`);
    /// only a node that took the lease itself resolved it
    /// (`resolve_moot_waits`). Not before this node's own stranded ops
    /// are replayed: those came first, and the op may depend on them.
    pub(crate) fn reroute_ended_epoch_waits(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if self.clients.is_empty() || self.lease.held.is_some() || self.lease.epoch_held() {
            return;
        }
        let max = self.ship.max_epoch;
        let ended =
            |c: &ClientOp| matches!(c.phase, Phase::AwaitingLog { epoch, .. } if epoch < max);
        if !self.clients.values().any(ended) {
            return;
        }
        let mut rids: Vec<(u64, Rid, Epoch)> = self
            .clients
            .iter()
            .filter_map(|(rid, c)| match c.phase {
                Phase::AwaitingLog { epoch, .. } if epoch < max => Some((c.order, *rid, epoch)),
                _ => None,
            })
            .collect();
        rids.sort_unstable();
        for (_, rid, epoch) in rids {
            if !self.clients.get(&rid).is_some_and(&ended) {
                continue;
            }
            // Per op, as `hold_for_lost_deps` holds it: for the replays
            // queued ahead of its own entry (an op that is itself the head
            // of the queue is not held for the entries behind it, which
            // the drain cannot reach while it is in flight).
            if self.own_replays_unsettled_ahead_of(replica, Some(rid)) {
                continue;
            }
            // Not from this delegate's own uncommitted row (D6): the op
            // asks the new holder, as one the log does not carry.
            let Ok(completed) = completed_as_outcome(replica, rid, epoch) else {
                self.stats.unreadable_held += 1;
                continue;
            };
            if let Some(outcome) = completed.filter(|_| {
                self.completed_row_settled(rid, replica) && !own_unshipped_root_row(replica, rid)
            }) {
                // Read from the log, as `answer_awaiting_log` does.
                self.finish_as(
                    now,
                    rid,
                    outcome,
                    AnswerSource::Sequenced(constellation_meta::RowCommit::ARCHIVE),
                    replica,
                    out,
                );
                continue;
            }
            self.stats.awaiting_log_rerouted += 1;
            tracing::debug!(
                node = self.cfg.node_id,
                ?rid,
                epoch,
                max,
                "the log moved past the epoch that accepted an op without it: asking the new holder"
            );
            let c = self.clients.get_mut(&rid).expect("present");
            c.phase = Phase::WaitingLease;
            // No longer awaiting the accepting delegate's rows: a live
            // delegate may settle the op afresh, without a root.
            c.accepted_by_delegate = false;
            if let Some(t) = c.timer.take() {
                self.cancel_timer(t, out);
            }
            if self.gated(rid, replica) {
                self.clients.get_mut(&rid).expect("present").phase = Phase::Gated;
                continue;
            }
            self.route(now, rid, replica, out);
        }
    }

    /// `Timer::ClientDeadline`. Plan 43 C7b: an op still waiting for the
    /// lease whose node may claim it only after the deadline — a cold claim
    /// waits one *holder's* TTL from its first read (plus the backups' claim
    /// grace for a non-backup of a `Backup` lease), and the client deadline
    /// is two of this node's own TTLs: a holder with a longer TTL, or a short
    /// TTL under a long grace, outlasts it — gets until then (plus one
    /// retry backoff), once, instead of failing in doubt before its claim
    /// was ever possible. (`on_own_s3`'s early deadline does not come here.)
    pub(crate) fn on_client_deadline_timer(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        // ADR-79, ADR-83: a claim an outwait owed to this deadline (it moved
        // the deadline before the one-shot was spent, in any phase) is
        // judged here, with the lease as this node sees it now, whatever the
        // phase: taken while the claim or its one retry is still ahead. An op
        // that met no outwait keeps plan 43 C7b exactly (waiting on the lease,
        // the claim itself ahead). Every claim after an outwait (`outwaited`)
        // is capped by the settle's cap, also one taken after an owed claim
        // was forfeited.
        let (take, owed, capped) = self.clients.get(&rid).map_or((false, false, None), |c| {
            let waiting = matches!(c.phase, Phase::WaitingLease | Phase::AcquireRetry);
            let take = (waiting || c.claim_owed) && !c.deadline_extended;
            (take, c.claim_owed, c.outwaited.then_some(c.settle_cap))
        });
        if take {
            let due = self.lease.claim_due(&self.cfg);
            tracing::debug!(
                node = self.cfg.node_id,
                ?rid,
                owed,
                ?capped,
                now = ?now.wait,
                ?due,
                "deadline: judging the claim extension"
            );
            if let Some(due) = due {
                let claim = due.plus(self.cfg.acquire_retry_max_ms);
                let ahead = if owed {
                    claim > now.wait
                } else {
                    due > now.wait
                };
                let until = capped.map_or(claim, |cap| claim.min(cap));
                // (A claim the cap leaves no room for moves nothing.)
                if ahead && until > now.wait {
                    let timer = self.set_timer_wait(until, Timer::ClientDeadline(rid), out);
                    let c = self.clients.get_mut(&rid).expect("present");
                    c.deadline = timer;
                    c.deadline_extended = true;
                    c.claim_owed = false;
                    if capped.is_some() {
                        // (Recorded, so a later move only lengthens it.)
                        c.settle_until = until;
                    }
                    if owed {
                        self.stats.gate_outwait_claims_kept += 1;
                    }
                    self.stats.client_deadlines_extended += 1;
                    return;
                }
            }
        }
        // (An owed claim is owed to one firing: taken above, or forfeited.)
        if let Some(c) = self.clients.get_mut(&rid) {
            c.claim_owed = false;
        }
        self.on_client_deadline(now, rid, replica, out);
    }

    pub(crate) fn on_client_deadline(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        self.client_deadline(now, rid, false, replica, out);
    }

    /// Whether an op of `origin` submitted under `policy` is settled at its
    /// deadline (plan 43 C2, §5.3 item 5): a client's (FUSE or system) op.
    /// A replay of a stranded op is the lone branch's (C5), and a
    /// best-effort batch (atime) is dropped in doubt as ever.
    pub(crate) fn settles(origin: Origin, policy: Policy) -> bool {
        origin == Origin::Client && policy != Policy::BestEffort
    }

    /// The op's deadline (`Timer::ClientDeadline`, or `s3_less` A-1's early
    /// one while this node's S3 is stalled).
    ///
    /// Plan 43 C2 (§5.3 item 5): the first deadline ends the op's own
    /// attempts. What the log or this node already says of the rid answers
    /// it; an op that never left this node, with nothing of it executed
    /// here, has no copy anywhere and is answered `Abandoned` at once;
    /// otherwise the op is *settled*: under the same rid and the same client
    /// entry (one submission, I2(b)), a settle goes the ordinary route
    /// (`settle_route`: this node as the sequencer, a delegate, a forward,
    /// the inbox, the lease path), and the sequencer in force answers the
    /// rid's outcome — the late success, a refusal — or journals `Refused
    /// { rid, ABANDONED_CODE }` and answers `Abandoned` once that row is
    /// committed. The client hears that outcome (`Abandoned` is `EIO`). The
    /// second deadline, a settle window later, finds no sequencer answered:
    /// the client hears the unsettled `EIO` (in doubt, retryable by rid:
    /// the rid stays in `in_doubt_rids`; `client_unsettled_eio`).
    ///
    /// Plan 46 M1.2 step 13: "a settle window later" is the least. Later
    /// only while a live sequencer says it holds the settle for the end of a
    /// generation it outwaits (`Held::outwait_ms`: a silent delegate's window,
    /// which the lease argument forbids cutting short), or while a lapsed
    /// generation of this node's holding the op's row is ended by the root
    /// (`own_gen_end_due`): the deadline then moves to that end and a settle
    /// window, never earlier, and never past `settle_cap` (but for the one
    /// durability-only window below, which moves the cap with the deadline):
    /// the settle's start
    /// plus `Deadlines::settle_cap_span`, which covers the waits a hold is
    /// for, one after the other:
    ///
    /// - one reclaim horizon (no renewal is granted once a recall starts, so
    ///   every outwait of a generation ends within it);
    /// - the takeover window, for a generation inherited after a fast
    ///   takeover (its outwait ends a horizon and the takeover window past
    ///   the tenure's start);
    /// - a seal window: the longer of two forward timeouts and the release
    ///   seal's retry (`max(T, F)`);
    /// - the delegation lane's request timeout, which the outwait hold adds
    ///   to the outwait's end;
    /// - two settle windows (the first deadline's and the last answer's).
    ///
    /// With the defaults (lease TTL 60 s: a 30 s window; 5 s grant TTL, 1 s
    /// margin, 0.5 s forward timeout, 1.5 s takeover window) the worst case
    /// adds one settle window, the horizon, the takeover window, a seal window
    /// and the request timeout: 39.5 s more to the unsettled `EIO`, and only
    /// for a settle a live sequencer reports holding. An isolated requester,
    /// which hears no `Held`, keeps the plain window.
    ///
    /// Why a settled `EIO` means "did not, and will not, happen": the
    /// refusal is a committed row of the sequencer in force for the op's
    /// keys, and every other copy of the op can execute only at a sequencer
    /// in force for those keys later, which holds the refusal first and
    /// dedups the copy to it. Two cases make that the whole of "no
    /// execution of the rid exists anywhere afterwards":
    ///
    /// - *A copy in flight across a routing change.* The op was forwarded
    ///   to root R and delayed in the network; its directory was delegated
    ///   to D meanwhile; the settle goes to D, and D journals the refusal;
    ///   the delayed op arrives at R. R does not execute in a delegated
    ///   subtree without recalling it first, the recall drains D's stream
    ///   (which carries the refusal), and `completed` then dedups the op at
    ///   R. (The other way round, a generation's end drains the delegate's
    ///   committed rows before anything executes at the root.)
    /// - *A takeover.* A successor's takeover gate re-ships the sealed tail
    ///   (the committed rows, the refusal among them) before it executes
    ///   anything, so a copy executed there after the gate dedups too.
    ///
    /// A parked execution of the rid at a sequencer is left to dedup on the
    /// refusal when it resumes, or is dropped by the settle itself
    /// (`drop_unexecuted_park`, the delegate's own park). The unsettled
    /// `EIO` keeps only the older guarantee (retry by rid; an isolated
    /// requester's op may still land).
    pub(crate) fn client_deadline(
        &mut self,
        now: Now,
        rid: Rid,
        s3_less: bool,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let rule = if s3_less {
            SettleUntil::S3Less
        } else {
            SettleUntil::Deadline
        };
        self.client_deadline_until(now, rid, rule, replica, out);
    }

    /// [`Self::client_deadline`] with the rule that bounds the settle.
    pub(crate) fn client_deadline_until(
        &mut self,
        now: Now,
        rid: Rid,
        rule: SettleUntil,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(c) = self.clients.get(&rid) else {
            return;
        };
        // Late-landing F1: the settle's tombstones are written alongside it.
        // Not all acknowledged by `T_d` plus a window: the settle goes on
        // without the inbox route (`settle_withdraw_gave_up`). Until then, and
        // until a window after the last acknowledgement, no unsettled `EIO`:
        // the deadline moves.
        if let Some(w) = c.withdraw.filter(|_| c.settle) {
            let window = self.dl_t().settle_window;
            if w.unacked() && now.wait >= w.deadline {
                self.settle_withdraw_gave_up(now, rid, replica, out);
                return;
            }
            let allowed = w.acked_at.map_or(w.deadline, |t| t.plus(window));
            if now.wait < allowed && self.extend_settle_deadline(rid, allowed, Some(now.wait), out)
            {
                self.settle_wake_idle(now, rid, replica, out);
                return;
            }
        }
        // ADR-87: no deadline ends an op that hears a node that is alive and
        // has not decided it: the attempt deadline, the second, the S3-less
        // one and the settle's cap all move to a settle window after the last
        // answer, never earlier, with no cap. A silent window later the op goes
        // on, as ever (its wait is kept, stale: a later answer of the node
        // refreshes it, spec 3.1 amended).
        if let Some(at) = self.archive_wait_until(now, rid) {
            // (The S3-less deadline has not fired its timer: it only ever
            // moves the deadline later.)
            let fired = (rule != SettleUntil::S3Less).then_some(now.wait);
            self.extend_settle_deadline(rid, at, fired, out);
            return;
        }
        let Some(c) = self.clients.get(&rid) else {
            return;
        };
        let second = c.settle;
        let (recalling, settle_cap) = (c.phase == Phase::Recalling, c.settle_cap);
        // ADR-58 C5b: remember that this node's own plan holds the row behind
        // a lost chunk (read at each second deadline; a lookup, off the hot
        // path).
        if second && !c.own_lost_chunk && replica.rid_behind_lost_chunk(rid) {
            self.clients.get_mut(&rid).expect("present").own_lost_chunk = true;
        }
        // Plan 46 M1.2 step 13 (review): a settle of this node's own op, parked
        // here as the root for the recall of a generation the root outwaits
        // (a silent delegate, an inherited generation), is kept until the
        // outwait ends: the generation's rows, the op's among them, land when
        // it does, and the settle then finds them; a client told `EIO`
        // before would see the row land after (I4). A `Sealing` generation
        // resets its end at every expiry pass, so the hold is capped at the
        // settle's cap: a silent delegate and backups end it in doubt there.
        if second && recalling && now.wait < settle_cap {
            if let Some(end) = self.exec_local_park_outwait(rid) {
                if now.wait <= end {
                    let at = end.plus(self.deleg_request_timeout_ms()).min(settle_cap);
                    if self.extend_settle_deadline(rid, at, Some(now.wait), out) {
                        self.stats.settles_held_for_outwait += 1;
                        return;
                    }
                }
            }
        }
        // The generation of this node's an op in doubt sits in lapsed after
        // the first deadline (an acquire deadline short against the grant's
        // ttl): the root ends it by `deleg_end_due` and the row lands then.
        if second && settle_cap > WaitMs(0) {
            if let Some(due) = self.own_gen_end_due(rid, replica) {
                if due > now.honour {
                    let rest = due.0.saturating_sub(now.honour.0).max(0) as u64;
                    let want = now
                        .wait
                        .plus(rest + self.dl_t().settle_window)
                        .min(settle_cap);
                    if self.extend_settle_deadline(rid, want, Some(now.wait), out) {
                        self.stats.settles_extended_for_lapsed_gen += 1;
                        return;
                    }
                }
            }
        }
        // ADR-77 (`ack=s3`): a settle the root says it has not decided, for an
        // op a non-stealable holder may have run, is not ended in doubt
        // here, nor is the local park of such an op aborted below.
        if second && self.hold_for_holder_commit(now, rid, Some(now.wait), replica, out) {
            return;
        }
        // ADR-79: this node is the root in its takeover gate: its own settle
        // waits for the gate to open as a peer's does (the gate's outwait
        // and a window, capped; it rolls at each second deadline while the
        // gate stands). Before the park aborts and C5b's local route below:
        // an own row held behind a lost chunk waits for the gate too.
        if second && settle_cap > WaitMs(0) && now.wait < settle_cap {
            if let Some(left) = self.gate_settle_outwait(now, replica) {
                if !matches!(self.settled_outcome(rid, replica), Ok(Some(_))) {
                    let at = now
                        .wait
                        .plus(left)
                        .plus(self.dl_t().settle_window)
                        .min(settle_cap);
                    if self.extend_settle_deadline(rid, at, Some(now.wait), out) {
                        self.stats.settles_held_for_own_gate += 1;
                        return;
                    }
                }
            }
        }
        // Phase 2b round 2: parked *before* executing (the root waits
        // for a delegation's recall, or this node, the op's delegate,
        // for its grant's renewal or the op's deps): nothing ran, the
        // park is dropped and the client hears in doubt — never held past
        // its deadline. A delegate's park kept the op, deadline spent,
        // and let it go to the lease path with none (the delegate-restart
        // wedge's op was re-sent for 540 s, never in doubt).
        if !second {
            self.warn_premise_wait(rid, replica);
        }
        let unexecuted =
            recalling && (self.abort_exec_local_park(rid) || self.abort_deleg_own_park(rid));
        let Some(c) = self.clients.get(&rid) else {
            return;
        };
        if c.phase == Phase::Recalling && !unexecuted {
            // Executed; only the acknowledgement waits. A recall ends by
            // the grant's TTL: not in doubt. A durability wait (plan 30
            // §M9) can outlast anything (S3 away under `ack=s3`): the
            // client hears in doubt and retries by rid, which `completed`
            // answers once the row is durable.
            // (An ack parked on a delegate's stream row is given up only for a
            // generation whose delegate stopped, its renewal refused: nothing
            // streams or renews, and the row commits when the log ends the
            // generation, which a dead lone root never does. A running one
            // commits it by the root's acknowledgement: waiting is the rule.)
            let stopped: std::collections::BTreeSet<u64> = self
                .dl
                .mine
                .iter()
                .filter(|(_, d)| d.stopped)
                .map(|(g, _)| *g)
                .collect();
            // A settle this node answered as the root (the refusal or the
            // outcome is journaled, the lease usable) and whose row only
            // waits for its durability: the row ships behind the job in the
            // slot (a lease renewal, a round) and the archive's
            // acknowledgement follows. The unsettled `EIO` for a row a
            // few ms from its commit would be told with a sequencer
            // reachable (I4; `long-delegated+unsettled` 22825): one more
            // window, once. A durability wait that outlasts it (S3 away)
            // still ends in doubt.
            if second
                && !self.clients.get(&rid).is_some_and(|c| c.durable_grace)
                && self.lease.journal_ship_epoch(now, &self.cfg).is_some()
                && self.durable_only_park_of(rid)
            {
                let at = now.wait.plus(self.dl_t().settle_window);
                if self.extend_settle_deadline(rid, at, Some(now.wait), out) {
                    if let Some(c) = self.clients.get_mut(&rid) {
                        c.durable_grace = true;
                        c.settle_cap = c.settle_cap.max(at);
                    }
                    self.stats.settles_extended_for_durability += 1;
                    return;
                }
            }
            if !self.abort_durable_park_of(rid, &stopped, out) {
                return;
            }
            self.stats.acks_aborted += 1;
        }
        // ADR-58 C5: the settle's last answer was a live root's `Held` behind
        // a lost chunk, and its next ask is due later (its backoff) or was
        // sent before now (in flight). The operator's `drop-held` may have
        // landed since, and the root can answer the rid now: it is asked once
        // more at once (an ask in flight is let go: the root answers the rid
        // from its dedup either way), and the deadline waits one forward
        // timeout for the answer. A root that still holds it answers `Held`
        // behind the lost chunk again, which tells the unsettled `EIO`
        // (labelled) at once; no answer, by the moved deadline. (Not when the
        // log already answers the rid: that answer is told below. The move is
        // not capped by `settle_cap`: it happens once.)
        if let Some(root) = second
            .then(|| self.settle_final_ask_root(now, rid, replica))
            .flatten()
        {
            let at = now.wait.plus(self.cfg.forward_timeout_ms);
            if self.extend_settle_deadline(rid, at, Some(now.wait), out) {
                let c = self.clients.get_mut(&rid).expect("present");
                c.final_ask = true;
                // (The frozen-epoch grace is spent too: the moved deadline
                // ends the settle, one forward timeout in all.)
                c.forward_grace = true;
                if let Phase::Forwarded { req, .. } = c.phase {
                    self.by_req.remove(&req);
                }
                c.phase = Phase::Backoff;
                if let Some(t) = c.timer.take() {
                    self.cancel_timer(t, out);
                }
                self.stats.settle_final_asks += 1;
                self.send_forward(now, rid, root, 0, replica, out);
                return;
            }
        }
        // ADR-58 C5b: the local twin of C5. This node's own plan held the
        // op's row behind a lost chunk at an earlier second deadline and no
        // longer does (the operator's `drop-held` landed, or the chunk came
        // back): the row can be answered now, by this node if it is still
        // the root, else by the holder that took over, and the lease may
        // have gone with the drop. The settle is routed once more, as at its
        // first deadline, and the deadline waits one forward timeout for the
        // answer (once per settle, shared with C5's `final_ask`, so the two
        // do not stack; not capped by `settle_cap`). A row that is still held
        // gets no ask: it ends in doubt, labelled, at this deadline.
        if second && self.settle_local_final_route(rid, replica) {
            let at = now.wait.plus(self.cfg.forward_timeout_ms);
            if self.extend_settle_deadline(rid, at, Some(now.wait), out) {
                let c = self.clients.get_mut(&rid).expect("present");
                c.final_ask = true;
                // (The other once-only graces are spent too: the moved
                // deadline ends the settle, one forward timeout in all.)
                c.forward_grace = true;
                c.durable_grace = true;
                // (As the tail does for an executed op, and C5: the settle
                // goes out from `Backoff`, its first attempt marked sent.)
                if c.phase == Phase::Recalling {
                    c.mark_sent();
                }
                if let Phase::Forwarded { req, .. } = c.phase {
                    self.by_req.remove(&req);
                }
                c.phase = Phase::Backoff;
                if let Some(t) = c.timer.take() {
                    self.cancel_timer(t, out);
                }
                self.stats.settle_local_final_routes += 1;
                self.settle_route(now, rid, replica, out);
                return;
            }
        }
        // ADR-58 follow-up: a settle that asked a node in a frozen epoch and
        // has a forward in flight (sent less than a forward timeout ago: its
        // timer is armed) waits for the answer, once.
        // Likewise a settle that waits in its backoff for the tick after the
        // epoch that refused writes ended meanwhile: it is sent now, and
        // given the same grace to be answered.
        let graced = if second {
            self.clients.get(&rid).and_then(|c| {
                (c.frozen_since.is_some() && !c.forward_grace).then(|| c.phase.clone())
            })
        } else {
            None
        };
        let idle = matches!(graced, Some(Phase::Backoff)) && !self.epoch_refuses_writes();
        if matches!(graced, Some(Phase::Forwarded { .. })) || idle {
            let at = now.wait.plus(self.cfg.forward_timeout_ms);
            if self.extend_settle_deadline(rid, at, Some(now.wait), out) {
                if let Some(c) = self.clients.get_mut(&rid) {
                    c.forward_grace = true;
                    if idle {
                        if let Some(t) = c.timer.take() {
                            self.cancel_timer(t, out);
                        }
                    }
                }
                self.stats.settle_forward_graces += 1;
                if idle {
                    self.settle_route(now, rid, replica, out);
                }
                return;
            }
        }
        // ADR-78: a settle on the lease path asks once more.
        if second && self.settle_final_ask_general(now, rid, replica, out) {
            return;
        }
        let Some(c) = self.clients.get_mut(&rid) else {
            return;
        };
        if c.phase == Phase::Recalling && !unexecuted {
            // Executed here, never acknowledged: the resubmission is in
            // doubt (it must find the completion, not run again).
            c.mark_sent();
        }
        if let Phase::Forwarded { req, .. } = c.phase {
            self.by_req.remove(&req);
        }
        if let Some(t) = c.timer.take() {
            self.cancel_timer(t, out);
        }
        let settled = match self.settled_outcome(rid, replica) {
            Ok(settled) => settled,
            Err(error) => {
                self.hold_deadline_unreadable(now, rid, &error, out);
                return;
            }
        };
        if settled.is_some_and(|outcome| self.tell_settled(now, rid, outcome, replica, out)) {
            return;
        }
        let c = self.clients.get(&rid).expect("present");
        if second || !Self::settles(c.origin, c.policy) {
            self.stats.in_doubt += 1;
            if second && c.settle_cap > WaitMs(0) && now.wait >= c.settle_cap {
                self.stats.settles_in_doubt_at_cap += 1;
            }
            tracing::debug!(
                node = self.cfg.node_id,
                ?rid,
                settle = second,
                "op goes in doubt"
            );
            self.finish_in_doubt(now, rid, replica, out);
            return;
        }
        // (Nothing of it executed here either: no row of the rid in this
        // node's journal or `recent`, no `completed` row — a belt over
        // `forwarded`, which every path that executes the op here sets.)
        if !c.forwarded()
            && c.attempts == 0
            && c.inbox_keys.is_empty()
            && replica.recent_outcome(rid).is_none()
            // (Unreadable: not "never ran": settled by its sequencer.)
            && matches!(
                replica.completed_outcome(rid).inspect_err(|error| {
                    tracing::warn!(?rid, %error, "the rid's outcome could not be read: not abandoned here");
                }),
                Ok(None)
            )
            && !journal_carries_outcome(replica, rid)
        {
            // Never sent anywhere, and nothing of it executed here: no copy
            // of it exists, so nothing can ever execute it. Settled here, by
            // no sequencer (no row records it: nothing to commit).
            self.stats.settled_local += 1;
            tracing::debug!(
                node = self.cfg.node_id,
                ?rid,
                "deadline: never left this node; abandoned"
            );
            self.finish_as(
                now,
                rid,
                MutateOutcome::Abandoned,
                AnswerSource::None,
                replica,
                out,
            );
            return;
        }
        // Settle: until the client's deadline (twice the lease TTL from the
        // submission), and at least a settle window from here — a deadline
        // extended for a cold claim keeps its window — but no later than the
        // full deadline when the early S3-less one started it. (An inbox
        // op's own attempts end early by the inbox's deadline: its settle
        // still has the rest of the client's.)
        let window = self.dl_t().settle_window;
        let full = c.submitted.plus(self.dl_t().client_deadline);
        let mut until = now.wait.plus(window);
        match rule {
            SettleUntil::S3Less => {
                if full > now.wait {
                    until = until.min(full);
                }
            }
            // ADR-58 C2 (M3): an epoch that refuses writes ends the wait at
            // one settle window, not at the client's deadline (twice the
            // lease TTL after the submission): the window is what a settle
            // needs, and the epoch may not end for much longer.
            SettleUntil::Window => {}
            SettleUntil::Deadline => {
                if full > until {
                    until = full;
                }
            }
        }
        // An op in doubt in a generation of this node's that lapsed: its row
        // is journaled here and lands when the root ends the generation and
        // fetches the tail, which it does by `deleg_end_due` and a recall
        // later. A settle that expired before would end the op unsettled
        // and its row land after (I4).
        if let Some(due) = self.own_gen_end_due(rid, replica) {
            let rest = due.0.saturating_sub(now.honour.0).max(0) as u64;
            until = until.max(now.wait.plus(rest + window));
        }
        // The settle may be moved later (the sequencer holding it for a
        // generation it outwaits, a lapsed generation of this node's), but
        // never past `Deadlines::settle_cap_span` from here: the waits it
        // holds for, in the order they can follow each other.
        let cap = WaitMs(self.dl_t().settle_cap(now.wait.0, until.0));
        let attempts_ms = self.dl_t().attempts;
        let old = c.deadline;
        self.cancel_timer(old, out);
        let deadline = self.set_timer_wait(until, Timer::ClientDeadline(rid), out);
        let c = self.clients.get_mut(&rid).expect("present");
        c.deadline = deadline;
        c.settle_until = until;
        c.settle_cap = cap;
        c.settle = true;
        c.settle_began = now.wait;
        // ADR-86 (reporting): a tagged own
        // client op whose settle began later than its attempts' end.
        let late_start = (!c.tag.is_empty() && matches!(c.origin, Origin::Client))
            .then(|| now.wait.since(c.submitted.plus(attempts_ms)))
            .filter(|late| *late > 50)
            .map(|late| u64::try_from(late).unwrap_or(0));
        c.wide = None;
        c.attempts = 0;
        c.fence_bounces = 0;
        c.stale_bounces = 0;
        c.redirected = 0;
        if let Some(late) = late_start {
            self.stats.lock_settle_late_start += 1;
            self.stats.lock_settle_late_start_ms_max =
                self.stats.lock_settle_late_start_ms_max.max(late);
        }
        self.stats.settles_sent += 1;
        tracing::debug!(
            node = self.cfg.node_id,
            ?rid,
            window,
            "deadline: settling the op"
        );
        if self
            .clients
            .get(&rid)
            .is_some_and(|c| !c.inbox_keys.is_empty())
        {
            self.settle_withdraw_first(now, rid, out);
        }
        self.settle_route(now, rid, replica, out);
    }

    /// Late-landing F1: a settle of an op with durable inbox batches writes a
    /// tombstone over each, one at a time, alongside itself. Whatever read a
    /// batch before its tombstone runs only inside the executor's freshness
    /// bound (`Deadlines::inbox_read_fresh`, S1), so an unsettled `EIO` waits
    /// for a window after the last acknowledgement: by then no drain executes
    /// the batch. A settled answer needs no tombstone (the refusal is a
    /// committed row the batch's drain dedups on), so the settle itself leaves
    /// at once; only the inbox route, which puts a new batch beside the old
    /// ones, waits for the acknowledgements. The first tombstone is written
    /// a freshness bound after the first deadline, not at it: until then the
    /// batch is still the op's quickest way to a sequencer (a holder reached
    /// only through S3 runs it, and the settle finds the outcome), and a
    /// tombstone over it turns that outcome into a refusal the settle has
    /// to fetch from scratch. The window of the tombstones counts from there.
    /// A failing tombstone is tried again until a window after the first.
    fn settle_withdraw_first(&mut self, now: Now, rid: Rid, out: &mut Vec<Action>) {
        let (window, f) = (self.dl_t().settle_window, self.dl_t().inbox_read_fresh);
        let Some(c) = self.clients.get_mut(&rid) else {
            return;
        };
        let Some(&key) = c.inbox_keys.first() else {
            return;
        };
        c.withdraw_keys = c.inbox_keys.clone();
        // ADR-80: a withdrawal already under way (the forward's) has its
        // tombstone in flight: the settle takes it over without writing it
        // twice. Only a PUT still outstanding is taken over, never one the
        // phase suggests: a settle begun by that PUT's failed answer (the
        // lease path refused in the same step) would wait for nothing and
        // give up a window later with the batch live (seed 511).
        let adopted = self.inbox.tombstone_in_flight(rid, &c.inbox_keys);
        let in_withdraw = matches!(c.phase, Phase::InboxWithdraw { .. });
        if in_withdraw {
            c.phase = Phase::Backoff;
        }
        let under_way = adopted.is_some();
        let key = adopted.unwrap_or(key);
        let several = c.inbox_keys.len() > 1;
        // (The forward's tombstone, in flight already, is not held back.)
        let delay = if under_way { 0 } else { f };
        let deadline = now.wait.plus(delay + window);
        c.withdraw = Some(SettleWithdraw {
            in_flight: key,
            deadline,
            acked_at: None,
            retry: None,
            route_waiting: None,
            started: delay == 0,
            answered: false,
        });
        self.inbox.pending.remove(&rid);
        // The settle's withdrawal replaces a reroute's (`under_way`).
        self.inbox.forget_reroute(rid);
        self.stats.settles_withdrawn_first += 1;
        if under_way {
            self.stats.settle_withdraw_takeovers += 1;
        } else if in_withdraw {
            self.stats.settles_withdraw_nothing_in_flight += 1;
        }
        if several {
            self.stats.settle_multi_batch_withdrawals += 1;
        }
        if delay > 0 {
            self.arm_withdraw_timer(rid, now.wait.plus(delay), out);
            return;
        }
        self.arm_withdraw_timer(rid, deadline, out);
        if !under_way {
            self.issue_tombstone(now, rid, key, out);
        }
    }

    /// (Re)arm the settle withdrawal's timer: a failed tombstone's retry, or
    /// the end of its first window.
    fn arm_withdraw_timer(&mut self, rid: Rid, at: WaitMs, out: &mut Vec<Action>) {
        let old = self
            .clients
            .get_mut(&rid)
            .and_then(|c| c.withdraw.as_mut())
            .and_then(|w| w.retry.take());
        if let Some(t) = old {
            self.cancel_timer(t, out);
        }
        let t = self.set_timer_wait(at, Timer::WithdrawRetry(rid), out);
        if let Some(w) = self.clients.get_mut(&rid).and_then(|c| c.withdraw.as_mut()) {
            w.retry = Some(t);
        }
    }

    /// The PUT of a tombstone over `key` (the withdrawal of `rid`'s batch).
    pub(crate) fn issue_tombstone(
        &mut self,
        now: Now,
        rid: Rid,
        key: constellation_store_s3::inbox::InboxKey,
        out: &mut Vec<Action>,
    ) {
        let batch = constellation_store_s3::inbox::InboxBatch::tombstone(
            key,
            self.cfg.incarnation,
            now.wall.0,
        );
        self.inbox.tombstone_issued(rid, key);
        self.issue_s3(
            S3Op::InboxTombstone { batch },
            super::S3For::InboxWithdraw(rid, key),
            out,
        );
    }

    /// A tombstone of a settle's withdrawal was answered. Acknowledged: the
    /// next batch's, or, with the last, `T0`: the unsettled `EIO` is not
    /// given before a window after it (not capped by `settle_cap`: the wait is
    /// for safety, not liveness), and a settle that waited for the inbox
    /// route goes on. Failed: tried again a moment later, until `T_d` plus a
    /// window.
    pub(crate) fn on_settle_withdrawn(
        &mut self,
        now: Now,
        rid: Rid,
        key: constellation_store_s3::inbox::InboxKey,
        result: S3Result,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(c) = self.clients.get_mut(&rid) else {
            return;
        };
        let Some(w) = c.withdraw.as_mut() else {
            return;
        };
        // An answer for a key no longer in flight is a duplicate of one
        // already handled (a tombstone written twice): it moves nothing.
        if w.in_flight == key {
            w.answered = true;
        }
        if w.in_flight != key || !w.unacked() || !c.inbox_keys.contains(&key) {
            return;
        }
        let deadline = w.deadline;
        if !matches!(result, S3Result::InboxTombstone(Ok(()))) {
            tracing::debug!(
                node = self.cfg.node_id,
                ?rid,
                "inbox: withdrawing the batch for a settle failed; retried"
            );
            if now.wait < deadline {
                let at = now.wait.plus(self.cfg.recall_hold_ms.max(50)).min(deadline);
                self.arm_withdraw_timer(rid, at, out);
            }
            return;
        }
        c.inbox_keys.retain(|k| *k != key);
        c.withdraw_keys.retain(|k| *k != key);
        self.stats.inbox_withdrawn_ops += 1;
        self.inbox_forget_leftover(key);
        self.inbox_resubmit_cobatched(now, key, replica, out);
        let window = self.dl_t().settle_window;
        let Some(c) = self.clients.get_mut(&rid) else {
            return;
        };
        let held = c.inbox_keys.clone();
        c.withdraw_keys.retain(|k| held.contains(k));
        if let Some(&next) = c.withdraw_keys.first() {
            if let Some(w) = c.withdraw.as_mut() {
                w.in_flight = next;
            }
            self.issue_tombstone(now, rid, next, out);
            return;
        }
        let at = now.wait.plus(window);
        let w = c.withdraw.as_mut().expect("present");
        w.acked_at = Some(now.wait);
        let waiting = w.route_waiting.take();
        let timer = w.retry.take();
        c.settle_cap = c.settle_cap.max(at);
        if let Some(t) = timer {
            self.cancel_timer(t, out);
        }
        self.extend_settle_deadline(rid, at, None, out);
        // The route goes on from what it had learned, without reading the
        // lease again.
        if let Some((epoch, holder)) = waiting {
            if self.cfg.forwarding && self.reaches(now, holder) {
                self.send_forward(now, rid, holder, 0, replica, out);
            } else {
                self.inbox_enqueue(now, rid, epoch, replica, out);
            }
        }
    }

    /// The withdrawal's timer: the retry of a failed tombstone, or the end of
    /// the first window.
    pub(crate) fn on_withdraw_timer(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(c) = self.clients.get_mut(&rid) else {
            return;
        };
        let Some(w) = c.withdraw.as_mut() else {
            return;
        };
        w.retry = None;
        if !w.unacked() {
            return;
        }
        let (key, deadline) = (w.in_flight, w.deadline);
        if !w.started {
            w.started = true;
            self.arm_withdraw_timer(rid, deadline, out);
            self.issue_tombstone(now, rid, key, out);
            return;
        }
        if now.wait >= deadline {
            self.settle_withdraw_gave_up(now, rid, replica, out);
            return;
        }
        self.arm_withdraw_timer(rid, deadline, out);
        self.issue_tombstone(now, rid, key, out);
    }

    /// The first window ended with a tombstone still unwritten (S3 is down
    /// or throttled for this node). The settle goes on, by P2P and the lease
    /// path and never the inbox, with a window of its own from now, and its
    /// unsettled end is counted (`settle_withdraw_failed`): the batch may
    /// still be drained. The tombstones go on in the background.
    fn settle_withdraw_gave_up(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let dl = self.dl_t();
        let window = dl.settle_window;
        // ADR-80: by the end of its window the withdrawal wrote or took
        // over a tombstone: one was answered, or the one it waits for is
        // outstanding.
        debug_assert!(
            self.clients
                .get(&rid)
                .and_then(|c| c.withdraw)
                .is_none_or(|w| {
                    w.answered
                        || self
                            .inbox
                            .tombstone_in_flight(rid, &[w.in_flight])
                            .is_some()
                }),
            "a settle's withdrawal gives up with no tombstone written or in flight"
        );
        let Some(c) = self.clients.get_mut(&rid) else {
            return;
        };
        let Some(w) = c.withdraw.take() else {
            return;
        };
        let old = c.deadline;
        let until = now.wait.plus(window);
        c.settle_until = until;
        c.settle_cap = c.settle_cap.max(WaitMs(dl.settle_cap(now.wait.0, until.0)));
        c.settle_withdraw_failed = true;
        // (Only the batches of `T_d`: the settle's own are never executed.)
        let mut keys = std::mem::take(&mut c.inbox_keys);
        let snapshot = std::mem::take(&mut c.withdraw_keys);
        keys.retain(|k| snapshot.contains(k));
        if let Some(t) = w.retry {
            self.cancel_timer(t, out);
        }
        self.cancel_timer(old, out);
        let deadline = self.set_timer_wait(until, Timer::ClientDeadline(rid), out);
        self.clients.get_mut(&rid).expect("present").deadline = deadline;
        self.bg_tombstones_add(now, keys, out);
        self.stats.settle_withdraw_failed += 1;
        if w.route_waiting.is_some() {
            self.settle_route(now, rid, replica, out);
        }
    }

    /// A settle held back to `T0` plus a window (no unsettled `EIO` before)
    /// is sent on again if it sits idle: durable in the inbox, or between
    /// attempts with no timer, goes down its route again; one waiting on a
    /// lease read or the lease path (S3 is slow, which is when a window can
    /// pass without a verdict) is forwarded to the holder it knows if that
    /// one is reachable now, as `on_own_s3` does. A sequencer that became
    /// reachable in the last moments gets the settle and answers it, rather
    /// than the op ending unsettled with one in reach.
    fn settle_wake_idle(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(c) = self.clients.get(&rid).filter(|c| c.settle) else {
            return;
        };
        let route = match c.phase {
            Phase::InboxWaiting { .. } => true,
            Phase::Backoff => {
                c.timer.is_none() && c.withdraw.is_none_or(|w| w.route_waiting.is_none())
            }
            _ => false,
        };
        if route {
            self.settle_route(now, rid, replica, out);
            return;
        }
        if !matches!(
            c.phase,
            Phase::LearnHolder | Phase::WaitingLease | Phase::AcquireRetry
        ) || !self.cfg.forwarding
            || !self.cfg.p2p
        {
            return;
        }
        let Some(holder) = self
            .lease
            .cached_holder
            .filter(|h| *h != self.cfg.node_id && self.reaches(now, *h))
        else {
            return;
        };
        if let Some(t) = self.clients.get_mut(&rid).and_then(|c| c.timer.take()) {
            self.cancel_timer(t, out);
        }
        self.send_forward(now, rid, holder, 0, replica, out);
    }

    /// ADR-58 C5: the root the settle of `rid` asks once more at its second
    /// deadline: the log does not answer the rid already, its last answer was
    /// that root's `Held` behind a lost chunk, it has not asked so already,
    /// it waits in its backoff or for its ask to that root, and this node
    /// still reaches the root.
    fn settle_final_ask_root(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
    ) -> Option<NodeId> {
        if matches!(self.settled_outcome(rid, replica), Ok(Some(_))) {
            return None;
        }
        let root = self
            .clients
            .get(&rid)
            .filter(|c| c.settle && !c.final_ask && !c.forward_grace)
            .and_then(|c| {
                let root = c.last_held_lost_chunk?;
                match c.phase {
                    Phase::Backoff => Some(root),
                    Phase::Forwarded { holder, .. } if holder == root => Some(root),
                    _ => None,
                }
            })
            .filter(|root| *root != self.cfg.node_id)?;
        self.reaches(now, root).then_some(root)
    }

    /// ADR-58 C5b: whether the settle of `rid` is routed once more at its
    /// second deadline: its own plan held the row behind a lost chunk
    /// (`ClientOp::own_lost_chunk`), the hold has ended, it has not been
    /// routed so already (`final_ask`), and the log does not answer the rid.
    fn settle_local_final_route(&self, rid: Rid, replica: &dyn Replica) -> bool {
        self.clients
            .get(&rid)
            .is_some_and(|c| c.settle && c.own_lost_chunk && !c.final_ask && !c.forward_grace)
            && !replica.rid_behind_lost_chunk(rid)
            && !matches!(self.settled_outcome(rid, replica), Ok(Some(_)))
    }

    /// Plan 46 M1.2 step 13, ADR-79, ADR-82, ADR-83: a sequencer (or a
    /// takeover gate, or a releasing root) holds this settle for `d` ms more:
    /// its second deadline moves to `now + d + w`, never earlier and never
    /// past its settle cap. Whether it moved.
    ///
    /// The move never spends the deadline's one-shot claim extension (plan
    /// 43 C7b, `on_client_deadline_timer`: this node's claim of the lease and
    /// one acquire retry): if it is not spent, the moved deadline owes it
    /// (`claim_owed`), in any phase, and its firing judges it with the lease
    /// as this node sees it then. Judged at the move, the one-shot was lost
    /// to a lease read renewed later (`sticky-s4-idle+unsettled` seed 1606
    /// at lr) or to a reply heard outside the lease wait (seed 1760 of the
    /// `s3ack` cell), and a moved deadline that fired after the wait ended
    /// lost it too (`flex-tight+unsettled` seed 707,
    /// `flex-tight-late-applied-shortcut+unsettled` seed 700 at lr).
    fn settle_outwait(&mut self, now: Now, rid: Rid, d: u64, out: &mut Vec<Action>) -> bool {
        let window = self.dl_t().settle_window;
        let Some(c) = self
            .clients
            .get(&rid)
            .filter(|c| c.settle && c.settle_cap > WaitMs(0))
        else {
            return false;
        };
        let cap = c.settle_cap;
        let held = now.wait.plus(d).plus(window).min(cap);
        // The claim this node can make now, if the one-shot is not spent:
        // the move goes at least that far at once (as ADR-79 did), without
        // spending it (`flex-tight-late-applied-shortcut+unsettled` seed 700
        // and the `s3ack` cell's seed 1760 at lr: the lease is seen released
        // or fenced by the time the moved deadline fires, and a claim judged
        // only there was lost).
        let claim = (!c.deadline_extended)
            .then(|| self.lease.claim_due(&self.cfg))
            .flatten()
            .filter(|due| *due > now.wait)
            .map(|due| due.plus(self.cfg.acquire_retry_max_ms).min(cap));
        let to = claim.map_or(held, |at| at.max(held));
        if !self.extend_settle_deadline(rid, to, None, out) {
            return false;
        }
        if claim.is_some_and(|at| at > held) {
            self.stats.gate_outwait_claims_kept += 1;
        }
        if let Some(c) = self.clients.get_mut(&rid) {
            c.outwaited = true;
            if !c.deadline_extended {
                c.claim_owed = true;
            }
        }
        true
    }

    /// Move a settle's second deadline to `at` (the wait clock): cancels the
    /// armed one and records the new one in `settle_until`. `false` (nothing changed) if the op is
    /// gone or `at` is not later than the deadline in force (the later of
    /// `settle_until` and the armed timer): a deadline is never shortened.
    ///
    /// `fired`: the deadline in force has just fired (at that reading of
    /// the wait clock), so the new one only has to lie after that; `None`:
    /// it is still armed, and the new one has to lie after it.
    fn extend_settle_deadline(
        &mut self,
        rid: Rid,
        at: WaitMs,
        fired: Option<WaitMs>,
        out: &mut Vec<Action>,
    ) -> bool {
        let Some(c) = self.clients.get(&rid) else {
            return false;
        };
        // The deadline in force is the armed timer's too, not only the
        // recorded `settle_until`: a settle sent down the lease path from the
        // inbox gets the ordinary deadline there (`lease_path`'s
        // `from_inbox`), which `settle_until` does not record, and an
        // outwait moved that deadline earlier (`sticky-s4-idle+unsettled`
        // seed 1606 at lr: armed for 29.8 s, moved to 24.8 s by a releasing
        // root's `Held`, an unsettled `EIO` there).
        let armed = match self.timer_at(c.deadline) {
            Some(super::TimerAt::Wait(w)) => w,
            // (A client deadline is armed on the wait clock; anything else
            // leaves the recorded one.)
            Some(super::TimerAt::Honour(_)) | None => c.settle_until,
        };
        if at <= fired.unwrap_or(c.settle_until.max(armed)) {
            return false;
        }
        let old = c.deadline;
        self.cancel_timer(old, out);
        let deadline = self.set_timer_wait(at, Timer::ClientDeadline(rid), out);
        let c = self.clients.get_mut(&rid).expect("present");
        c.deadline = deadline;
        c.settle_until = at;
        true
    }

    /// ADR-77, `ack=s3`: a node that is not the touched generation's holder
    /// answered the settle of `rid` with a non-final answer: a sequencer is
    /// alive and has not decided it. `Stale` says only that a holder ran
    /// nothing, and a final answer ends the op.
    fn note_undecided(
        &mut self,
        now: Now,
        rid: Rid,
        from: NodeId,
        outcome: &MutateOutcome,
        replica: &dyn Replica,
    ) {
        let undecided = match outcome {
            // A row held behind a lost chunk can only be dropped by the
            // operator: ADR-58 C5's labelled end stands (a `Held` that says
            // its hold ends, `releasing`, is alive and undecided).
            MutateOutcome::Held {
                lost_chunk: true,
                releasing: false,
                ..
            } => false,
            MutateOutcome::Busy
            | MutateOutcome::Held { .. }
            | MutateOutcome::NotHolder { .. }
            | MutateOutcome::Fenced { .. }
            | MutateOutcome::AwaitingArchive { .. }
            | MutateOutcome::HolderUnreachable { .. } => true,
            MutateOutcome::Stale { .. }
            | MutateOutcome::Accepted { .. }
            | MutateOutcome::Errno(_)
            | MutateOutcome::Conflict { .. }
            | MutateOutcome::Exists { .. }
            | MutateOutcome::LockLapsed
            | MutateOutcome::Abandoned => false,
        };
        if !undecided || !self.ns_rows_wait_for_root(super::Asker::Remote) {
            return;
        }
        let Some(c) = self.clients.get(&rid) else {
            return;
        };
        if !c.settle || !matches!(c.origin, Origin::Client) {
            return;
        }
        let touched = c.touched_gen;
        let holder = replica
            .delegation_table()
            .iter()
            .find(|e| e.gen == touched)
            .map(|e| e.node);
        // (A holder's `Held` is its parked answer, waiting for the archive:
        // alive and undecided as well; its other answers say nothing of the
        // root.)
        // (ADR-83: a releasing root's `Held` counts as the `Busy` it replaces.)
        if holder == Some(from)
            && !matches!(
                outcome,
                MutateOutcome::Held {
                    kind: HoldKind::Plain | HoldKind::Gate | HoldKind::Archive,
                    ..
                }
            )
        {
            return;
        }
        if let Some(c) = self.clients.get_mut(&rid) {
            c.undecided_at = Some(now.wait);
            c.hold_final_asked = false;
            if holder != Some(from) {
                c.undecided_from = Some(from);
            }
        }
    }

    /// ADR-77, `ack=s3`: whether the unsettled end of `rid` may be held at
    /// all: a settle of a client's op (not a replay's) that a holder may have
    /// run (`ns_open_sends`, or a history it cannot tell) and that the log
    /// does not answer.
    pub(crate) fn hold_applies(&self, rid: Rid, replica: &dyn Replica) -> bool {
        if !self.ns_rows_wait_for_root(super::Asker::Remote) {
            return false;
        }
        let Some(c) = self.clients.get(&rid) else {
            return false;
        };
        c.settle
            && matches!(c.origin, Origin::Client)
            && (c.ns_open_sends > 0 || c.touched_gen == TOUCHED_UNKNOWN)
            && !matches!(self.settled_outcome(rid, replica), Ok(Some(_)))
    }

    /// The node that holds the folder `rid` works in: by the grant, never by
    /// who answered last (the root answers for a holder that it does not
    /// reach). `None`: not known here.
    pub(super) fn folder_holder(&self, rid: Rid, replica: &dyn Replica) -> Option<NodeId> {
        let c = self.clients.get(&rid)?;
        let me = self.cfg.node_id;
        let keys = super::holder::keys_of_op_in(&c.op, replica);
        match replica.resolve_ownership(&keys) {
            Ownership::Delegated(d) if d.node != me => Some(d.node),
            // (Generation 0: an answer that names no grant.)
            _ => (c.held_by)
                .filter(|(node, gen)| *gen != 0 && *node != me)
                .map(|(node, _)| node),
        }
    }

    /// ADR-77: the root's own op, parked under `root_holds_touched` for the
    /// non-stealable generation of a holder, with this node's lease usable
    /// and the generation not ended: `Unlinked` while the holder's link is
    /// down (the cut itself: nothing can answer, as a remote requester is
    /// answered `HolderUnreachable`), `Linked` once the holder can be asked.
    fn local_twin(&self, now: Now, rid: Rid, replica: &dyn Replica) -> LocalTwin {
        let Some(c) = self.clients.get(&rid) else {
            return LocalTwin::No;
        };
        if !(c.designation_held
            && c.phase == Phase::Recalling
            && (self.lease.held.is_some() || self.lease.epoch_held()))
        {
            return LocalTwin::No;
        }
        let keys = super::holder::keys_of_op_in(&c.op, replica);
        let Ownership::Delegated(d) = replica.resolve_ownership(&keys) else {
            return LocalTwin::No;
        };
        let live = self
            .dl
            .gens
            .get(&d.gen)
            .is_some_and(|g| !g.ended && g.non_stealable());
        if !live || d.node == self.cfg.node_id {
            return LocalTwin::No;
        }
        if self.deleg_gen_reachable(now, d.gen, d.node) {
            LocalTwin::Linked
        } else if !self
            .roster
            .links()
            .get(&d.node)
            .is_some_and(|l| l.connected)
        {
            LocalTwin::Unlinked
        } else {
            LocalTwin::No
        }
    }

    /// ADR-77, `ack=s3`: where the unsettled end of `rid` waits, if it must.
    /// Under `ack=s3` nobody, a non-stealable holder included, tells an
    /// outcome before the root has archived the row, so a root that is alive
    /// and has not decided (`undecided_at`, refreshed by every non-final
    /// answer of a node that is not the holder, and by the holder's `Held`)
    /// may still be sent the row: until one settle window after its last
    /// such answer (and the final ask's forward timeout). The window is not
    /// capped by `settle_cap`: a hold ended by the cap would bring the late
    /// landing back. The root's own op parked for a holder that is not
    /// linked is the cut itself and holds as a remote requester's does on
    /// `HolderUnreachable`; once the holder is linked it is asked (a settle
    /// at every route, `local_redirect_to_live_holder`) and only answers
    /// refresh: a live park with a linked holder never holds. `None`: no
    /// hold.
    pub(crate) fn holder_commit_hold(
        &self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
    ) -> Option<WaitMs> {
        if !self.hold_applies(rid, replica) {
            return None;
        }
        let window = self.dl_t().settle_window;
        if self.local_twin(now, rid, replica) == LocalTwin::Unlinked {
            return Some(now.wait.plus(window));
        }
        let c = self.clients.get(&rid)?;
        let last = c.undecided_at?.plus(window);
        let at = c.hold_final_until.map_or(last, |f| last.max(f));
        (now.wait < at).then_some(at)
    }

    /// ADR-77: holds the unsettled end of `rid` if [`Self::holder_commit_hold`]
    /// says so: moves the deadline, counts and warns once, and asks the root
    /// again if the op sits idle (no attempt spent). Before a silence-ended
    /// end, a root still reached is asked once more and the end waits one
    /// forward timeout (as ADR-58 C5 does); a root's own parked op whose
    /// holder is linked now is sent to it. Whether it held.
    fn hold_for_holder_commit(
        &mut self,
        now: Now,
        rid: Rid,
        fired: Option<WaitMs>,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> bool {
        if !self.hold_applies(rid, replica) {
            return false;
        }
        if self.local_twin(now, rid, replica) == LocalTwin::Linked
            && self.abort_exec_local_park(rid)
        {
            // The holder can be asked now: its answers hold the op from here.
            let at = now.wait.plus(self.cfg.forward_timeout_ms);
            self.extend_settle_deadline(rid, at, fired, out);
            if let Some(c) = self.clients.get_mut(&rid) {
                c.phase = Phase::Backoff;
                if let Some(t) = c.timer.take() {
                    self.cancel_timer(t, out);
                }
            }
            self.settle_route(now, rid, replica, out);
            return true;
        }
        let Some(at) = self.holder_commit_hold(now, rid, replica) else {
            return self.hold_final_ask(now, rid, fired, replica, out);
        };
        // (Whether or not the deadline moved: an earlier hold may have put
        // it there already.)
        self.extend_settle_deadline(rid, at, fired, out);
        let node = self.cfg.node_id;
        let Some(c) = self.clients.get_mut(&rid) else {
            return true;
        };
        let since = *c.hold_since.get_or_insert(now.wait);
        let ms = u64::try_from(now.wait.since(since)).unwrap_or(0);
        self.stats.unsettled_hold_ms_max = self.stats.unsettled_hold_ms_max.max(ms);
        let c = self.clients.get_mut(&rid).expect("present");
        if !c.hold_counted {
            c.hold_counted = true;
            let (touched_gen, held_by) = (c.touched_gen, c.held_by);
            let holder = self.folder_holder(rid, replica);
            self.stats.unsettled_held_for_holder_commit += 1;
            match holder {
                Some(holder) => tracing::warn!(
                    node,
                    ?rid,
                    touched_gen,
                    ?held_by,
                    holder,
                    "waiting for the outcome of a change: node {holder} holds this folder. If it \
                     isn't running, start it with its data folder; if it is, check the network \
                     between the nodes. {NOT_REPLACED}. {HOLDER_LOST}"
                ),
                None => tracing::warn!(
                    node,
                    ?rid,
                    touched_gen,
                    ?held_by,
                    "waiting for the outcome of a change under a folder that another node holds, \
                     which this node cannot name. If a node isn't running, start it with its data \
                     folder; else check the network between the nodes. {NOT_REPLACED}. {HOLDER_LOST}"
                ),
            }
        }
        self.rearm_hold_ask(now, rid, replica, out);
        true
    }

    /// ADR-77: the hold ran out of answers, with the root's last word within
    /// reach of one more: a root still reached is asked once more, and the
    /// end waits one forward timeout for its answer (any answer refreshes
    /// the hold). Once per silence.
    fn hold_final_ask(
        &mut self,
        now: Now,
        rid: Rid,
        fired: Option<WaitMs>,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> bool {
        let me = self.cfg.node_id;
        let Some(c) = self.clients.get(&rid) else {
            return false;
        };
        if c.undecided_at.is_none() || c.hold_final_asked {
            return false;
        }
        let root = c
            .held_by
            .filter(|(_, gen)| *gen == 0)
            .map(|(node, _)| node)
            .or(c.undecided_from)
            .or(self.lease.cached_holder)
            .filter(|node| *node != 0 && *node != me);
        let Some((to, routed)) = self.hold_ask_target(now, rid, root, replica) else {
            return false;
        };
        let at = now.wait.plus(self.cfg.forward_timeout_ms);
        let Some(c) = self.clients.get_mut(&rid) else {
            return false;
        };
        c.hold_final_asked = true;
        c.hold_final_until = Some(at);
        self.open_hold_round(rid, out);
        self.extend_settle_deadline(rid, at, fired, out);
        self.stats.unsettled_hold_final_asks += 1;
        self.send_forward(now, rid, to, routed, replica, out);
        true
    }

    /// ADR-77: whom a held op asks: the root (`root`, routed 0) while it is
    /// reached; else the holder of the generation the op touched, routed by
    /// it, while that holder is reached. Its `Held` refreshes the hold as
    /// the root's answers do (`note_undecided`), and its settle of the rid
    /// is the stream's own refusal or dedup (a rid ever in an inbox is
    /// refused there, Fence C9.2). Asking only an unreached root let the
    /// hold run out one window after the holder's last `Held` while the
    /// holder was linked and answering (`sticky-holder-root-cut-requester-too`
    /// seed 160).
    pub(crate) fn hold_ask_target(
        &mut self,
        now: Now,
        rid: Rid,
        root: Option<NodeId>,
        replica: &dyn Replica,
    ) -> Option<(NodeId, u64)> {
        if let Some(root) = root.filter(|r| self.reaches(now, *r)) {
            return Some((root, 0));
        }
        // Only a settle is routed to a holder by its generation: it executes
        // nothing there (the stream refuses or dedups it, ADR-47 §4.2). An
        // op that is not one, were it ever held, must not reach a delegate
        // by `touched_gen`.
        let c = self.clients.get(&rid).filter(|c| c.settle)?;
        let touched = c.touched_gen;
        let me = self.cfg.node_id;
        replica
            .delegation_table()
            .iter()
            .find(|e| touched != 0 && e.gen == touched)
            .map(|e| e.node)
            .filter(|n| *n != 0 && *n != me && self.reaches(now, *n))
            .map(|n| (n, touched))
    }

    /// ADR-77: a hold ask (the idle re-ask, the final ask) is a round of its
    /// own: its timer is dropped and one redirect is left for the root's
    /// `NotHolder` naming the delegate that holds the op's row, which one
    /// follow reaches. A budget spent while that delegate was cut off (every
    /// follow lost) would never be refilled and the hold would ask the root
    /// alone, which answers `NotHolder` for ever (`sticky-s4-root-restart` lr
    /// seeds 494, 736, 1989). At most one follow per round, so a ping-pong
    /// between two stale designations costs 2 sends a round, not 3. Only a
    /// settle is held (`hold_applies`).
    pub(crate) fn open_hold_round(&mut self, rid: Rid, out: &mut Vec<Action>) {
        let Some(c) = self.clients.get_mut(&rid) else {
            return;
        };
        if c.settle {
            c.redirected = c.redirected.min(1);
        }
        if let Some(t) = c.timer.take() {
            self.cancel_timer(t, out);
        }
    }

    /// ADR-77: a held op that waits with no timer armed (or on the lease
    /// path, which spends attempts the hold does not have) asks the root
    /// routed 0 again, spending no attempt.
    fn rearm_hold_ask(&mut self, now: Now, rid: Rid, replica: &dyn Replica, out: &mut Vec<Action>) {
        let Some(c) = self.clients.get(&rid) else {
            return;
        };
        let idle = match c.phase {
            Phase::Backoff => c.timer.is_none(),
            Phase::LearnHolder | Phase::WaitingLease | Phase::AcquireRetry => true,
            _ => false,
        };
        if !idle {
            return;
        }
        let me = self.cfg.node_id;
        let Some(root) = c
            .held_by
            .filter(|(_, gen)| *gen == 0)
            .map(|(node, _)| node)
            .or(self.lease.cached_holder)
            .filter(|node| *node != 0 && *node != me)
        else {
            return;
        };
        // (Unlike `hold_final_ask`, which gives up when nobody is reached,
        // the idle re-ask falls back to the root even unreached: a send the
        // transport may fail, which costs no attempt, and the hold's own end
        // is decided by the final ask.)
        let (to, routed) = self
            .hold_ask_target(now, rid, Some(root), replica)
            .unwrap_or((root, 0));
        self.open_hold_round(rid, out);
        self.send_forward(now, rid, to, routed, replica, out);
    }

    /// When the root ends the lapsed generations of this node's that may
    /// hold `rid`'s row (journaled here, not acknowledged): the latest
    /// [`Core::deleg_end_due`] of them; `None` if the journal carries no
    /// row of the rid or no generation of this node's has lapsed.
    fn own_gen_end_due(&self, rid: Rid, replica: &dyn Replica) -> Option<HonourMs> {
        let due = self
            .dl
            .mine
            .values()
            .filter(|d| d.lapsed && !d.stopped)
            .map(|d| self.deleg_end_due(d))
            .max()?;
        journal_carries_outcome(replica, rid).then_some(due)
    }

    /// ADR-64 (R5b): a segment this node applied carries the `ReleaseCut` row
    /// of the delegates `nodes`. A settle of this node's own whose keys are
    /// now at the cut, and that waits in a backoff or on a forward to one of
    /// those stopped holders, is routed again at once: R5 changed only where
    /// the next retry goes, and the retry came after the backoff, a second
    /// or more later, when the root's idle release and the successor's
    /// takeover could already have closed the window the cut opened
    /// (`sticky-s4-merge` seed 841). A settle is the rid's own question:
    /// asking twice is what its retries do, and the answer is by dedup.
    pub(crate) fn settles_cut_seen(
        &mut self,
        now: Now,
        nodes: &BTreeSet<NodeId>,
        waiting: &BTreeSet<Rid>,
        alive: Option<NodeId>,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if self.cfg.root_ignores_cut || !self.cfg.delegation {
            return;
        }
        // (Round 9: only the settles of the subtrees this segment cuts, as the
        // snapshot before the apply resolved them.)
        let due: Vec<Rid> = self
            .clients
            .iter()
            .filter(|(rid, c)| self.settle_waits_for_cut(c, nodes) && waiting.contains(rid))
            .map(|(rid, _)| *rid)
            .collect();
        for rid in due {
            let Some(c) = self.clients.get_mut(&rid) else {
                continue;
            };
            let from_acquire = matches!(c.phase, Phase::AcquireRetry | Phase::WaitingLease);
            let from_learn = c.phase == Phase::LearnHolder;
            if let Phase::Forwarded { req, .. } = c.phase {
                self.by_req.remove(&req);
            }
            c.phase = Phase::Backoff;
            if let Some(t) = c.timer.take() {
                self.cancel_timer(t, out);
            }
            self.stats.settles_woken_at_cut += 1;
            if from_acquire {
                self.stats.settles_woken_at_cut_phase += 1;
            }
            if from_learn {
                self.stats.learn_holder_woken_at_cut += 1;
            }
            if waiting.contains(&rid) {
                let at_cut = self.clients.get(&rid).is_some_and(|c| {
                    replica.settle_at_cut(&super::holder::keys_of_op_in(&c.op, replica))
                });
                if !at_cut {
                    self.stats.settles_woken_at_cut_released += 1;
                }
            }
            self.settle_route_to(now, rid, alive, replica, out);
        }
    }

    /// ADR-64 (R5b): whether `c` is a settle of this node's own in a phase
    /// the cut row's arrival wakes: a backoff (not a gate's recall wait), a
    /// forward to one of the stopped holders `nodes`, or either wait of the
    /// lease path (round 8: `sticky-s4-root-restart` seed 403's settle slept
    /// the acquire back-off past its deadline). A lease read in flight is
    /// woken too (W2 C4): its answer names the holder after the cut, by
    /// when the root may have handed off. An inbox settle's route is the
    /// withdraw's.
    fn settle_waits_for_cut(&self, c: &ClientOp, nodes: &BTreeSet<NodeId>) -> bool {
        c.settle
            && match c.phase {
                Phase::Backoff => !c.gate_recall_wait,
                Phase::Forwarded { holder, .. } => nodes.contains(&holder),
                Phase::AcquireRetry | Phase::WaitingLease => true,
                // W2 C4 (D): a settle that waits for a lease read learns the
                // holder only after the cut, when the root has handed off:
                // the cut's segment, applied, routes it to the root that sent
                // it. The read's late answer is dropped by its op id.
                Phase::LearnHolder => true,
                _ => false,
            }
    }

    /// ADR-64 (R5b, round 8): the settles of this node's own, waiting for the
    /// cut, whose keys the segment about to be applied will take to the cut
    /// *and* release in one step: already at the cut, or delegated to a
    /// generation among the segment's `ReleaseCut` rows `gens`. Taken before
    /// the apply, because the release row of the same segment ends the
    /// generation and clears the cut mark, and the keys then resolve to the
    /// root with `settle_at_cut` false (`sticky-s4-root-restart` seed 60).
    pub(crate) fn settles_waiting_cut(
        &self,
        nodes: &BTreeSet<NodeId>,
        cuts: &BTreeSet<(u64, constellation_fs_core::Ino)>,
        replica: &dyn Replica,
    ) -> BTreeSet<Rid> {
        if self.cfg.root_ignores_cut || !self.cfg.delegation {
            return BTreeSet::new();
        }
        self.clients
            .iter()
            .filter(|(_, c)| self.settle_waits_for_cut(c, nodes))
            .filter(|(_, c)| {
                let keys = super::holder::keys_of_op_in(&c.op, replica);
                match replica.resolve_ownership(&keys) {
                    Ownership::Delegated(d) => cuts.contains(&(d.gen, d.dir)),
                    Ownership::CrossSubtree { involved, .. } => {
                        involved.iter().any(|d| cuts.contains(&(d.gen, d.dir)))
                    }
                    Ownership::Root => false,
                }
            })
            .map(|(rid, _)| *rid)
            .collect()
    }

    /// Plan 43 C2 (§5.3 item 5): send a settle of `rid` the way the op itself
    /// would go now, from wherever it stood — executed here if this node is
    /// the sequencer for it (the root with its view open, or its delegate),
    /// forwarded to a live delegate of its keys or to the known holder,
    /// else the ordinary route (`route`: the lease read, the inbox, the
    /// lease path). Retries (`Busy`, a timeout, `NotHolder`) go on as the
    /// op's did until the second deadline.
    fn settle_route(&mut self, now: Now, rid: Rid, replica: &dyn Replica, out: &mut Vec<Action>) {
        self.settle_route_to(now, rid, None, replica, out);
    }

    /// [`Self::settle_route`], where `alive` is a node whose segment this
    /// node has just applied (R5b, round 8): it is the lease's holder and
    /// reachable for this one forward although the peers view still calls
    /// its link down (the outage record stands until the next peers tick).
    /// Only the last test, "is the holder reachable", takes it; every
    /// earlier branch is unchanged. A forward to a node that is in fact cut
    /// off fails or times out into the retry as any forward does.
    fn settle_route_to(
        &mut self,
        now: Now,
        rid: Rid,
        alive: Option<NodeId>,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        // (In `submit`'s order: this node as the op's delegate, a live
        // delegate of its keys, this node as the root, the route.)
        let Some((op, deps, tag)) = self
            .clients
            .get(&rid)
            .map(|c| (c.op.clone(), c.deps, c.tag.clone()))
        else {
            return;
        };
        if self.cfg.delegation {
            if self.delegate_try_execute(
                now,
                0,
                None,
                rid,
                &op,
                deps,
                0,
                &tag,
                true,
                Fence::default(),
                replica,
                out,
            ) {
                return;
            }
            // ADR-64 (R2, R5): a settle whose keys lie under subtrees a delegate
            // cut is not sent to that stopped holder: the root answers it
            // below (this node, when it sequences), else it goes to the
            // lease holder by the ordinary route.
            let at_cut = replica.settle_at_cut(&super::holder::keys_of_op_in(&op, replica));
            if at_cut {
                self.stats.settles_routed_around_cut += 1;
            }
            if self.cfg.forwarding
                && self.cfg.p2p
                && !at_cut
                && !self.clients.get(&rid).is_some_and(|c| c.inbox_ever)
            {
                if let Ownership::Delegated(d) =
                    replica.resolve_ownership(&super::holder::keys_of_op_in(&op, replica))
                {
                    // A generation this root is recalling has a stopped
                    // delegate: it answers `NotHolder` naming this node, one
                    // bounced round trip per hold (ADR-44: the gated root's
                    // own held settle). `on_forward` applies the same rule
                    // to a forwarded settle.
                    let recalling = self
                        .dl
                        .gens
                        .get(&d.gen)
                        .is_some_and(|g| g.recall != super::delegate::RecallPhase::None);
                    if d.node != self.cfg.node_id && self.reaches(now, d.node) && !recalling {
                        self.send_forward(now, rid, d.node, d.gen, replica, out);
                        return;
                    }
                }
            }
        }
        if let Some(epoch) = self.lease.new_mutation_epoch(now, &self.cfg) {
            let outcome = self.resolve_in_doubt_then_execute(now, rid, epoch, replica, out);
            self.finish(now, rid, outcome, replica, out);
            return;
        }
        // Plan 46 M0.3 (S1): this node's own settle, the root in a takeover
        // gate whose journal work is done: the gate keeps the view closed
        // (`new_mutation_epoch`) but answers a settle on the keys it owns
        // (`Core::gate_settle`) — as it answers another node's — instead of
        // routing it in a loop with this node as the holder. A rid that took
        // effect is not answered here before the quarantine: it goes on
        // retrying.
        if let Some(super::holder::GateSettle::Answer(epoch)) =
            self.gate_settle(now, self.cfg.node_id, rid, &op, replica)
        {
            if !super::holder::took_effect_here(replica, rid) {
                // (The gate's keys are the root's and this node's own
                // generations', which the gate ends when it opens: a
                // settle on them recalls nothing, whether or not the gate
                // has taken on generations of other nodes, ADR-42; and
                // `execute_local_outcome` plans no recall for it.)
                self.stats.gate_settles_answered += 1;
                let outcome = self.resolve_in_doubt_then_execute(now, rid, epoch, replica, out);
                self.finish(now, rid, outcome, replica, out);
                return;
            }
            self.stats.gate_settles_held_executed += 1;
        }
        if let Some(c) = self.clients.get_mut(&rid) {
            c.phase = Phase::Backoff;
        }
        // ADR-58 C2: in an epoch that refuses writes the settle goes to the
        // epoch's hold owner when this node reaches it (it answers from its
        // dedup, or `Held`/`Busy` until its hold is usable); otherwise it
        // waits for the epoch to end or for its own deadline.
        if self.epoch_refuses_writes() {
            self.settle_ask_frozen(now, rid, None, replica, out);
            return;
        }
        // FX-2: in an active epoch carried by another node, that carrier is
        // the holder to ask, before the cached holder or the inbox (the
        // frozen branch above ranks it first too). Routing only: it answers
        // from its dedup or a sequencer does.
        if self.epoch.active && self.cfg.forwarding {
            if let Some(carrier) = self
                .pr
                .carried
                .map(|c| c.node)
                .filter(|n| *n != self.cfg.node_id)
            {
                if self.reaches(now, carrier) {
                    self.send_forward(now, rid, carrier, 0, replica, out);
                    return;
                }
            }
        }
        let cached = self.lease.cached_holder.filter(|h| *h != self.cfg.node_id);
        match cached {
            Some(holder)
                if (self.reaches(now, holder) || alive == Some(holder)) && self.cfg.forwarding =>
            {
                if !self.reaches(now, holder) {
                    self.stats.settles_cut_forwarded_alive += 1;
                }
                self.send_forward(now, rid, holder, 0, replica, out)
            }
            _ => self.route(now, rid, replica, out),
        }
    }

    /// ADR-58 follow-up: a settle of this node's own op that has no holder to
    /// ask (in an epoch that refuses writes, or on the lease path with no
    /// cached holder reachable) asks one node per call, inside its one
    /// window: the node that last answered it `Held` (`held`), else the
    /// epoch's carrier, the cached holder, then every roster peer `reaches`
    /// says is up, each once before any is asked again. A non-holder answers
    /// `NotHolder` naming the holder it knows (followed, with a fresh
    /// redirect budget), `NotHolder { 0 }` moves the next call on, and a
    /// sequencer answers the outcome. `false` (nothing sent): nobody to ask.
    /// The deadline stays the window's.
    fn settle_ask_peers(
        &mut self,
        now: Now,
        rid: Rid,
        held: Option<(NodeId, u64)>,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> bool {
        let me = self.cfg.node_id;
        if !self.cfg.forwarding || !self.cfg.p2p {
            return false;
        }
        let mut order: Vec<NodeId> = Vec::new();
        let peers: Vec<NodeId> = self.roster.links().keys().copied().collect();
        for n in self
            .pr
            .carried
            .map(|c| c.node)
            .into_iter()
            .chain(self.lease.cached_holder)
            .chain(peers)
        {
            if n != me && !order.contains(&n) {
                order.push(n);
            }
        }
        order.retain(|n| self.reaches(now, *n));
        let held = held.map(|(n, _)| n).filter(|n| order.contains(n));
        // The main candidate is asked on every tick: the node that last
        // answered `Held`, else the carrier, else the cached holder. With
        // one, the other peers are probed beside it (`settle_probe`); with
        // none, they take the ticks in turn.
        let carried = self.pr.carried.map(|c| c.node);
        let main = held
            .or(carried.filter(|n| order.contains(n)))
            .or(self.lease.cached_holder.filter(|n| order.contains(n)));
        let pick = main.or_else(|| {
            let asked = self
                .clients
                .get(&rid)
                .map(|c| c.frozen_asked.clone())
                .unwrap_or_default();
            order
                .iter()
                .copied()
                .find(|n| !asked.contains(n))
                .or_else(|| order.first().copied())
        });
        let Some(node) = pick else {
            return false;
        };
        if main.is_some() {
            self.settle_probe(now, rid, node, &order, replica, out);
        }
        if let Some(c) = self.clients.get_mut(&rid) {
            if main.is_none() {
                if c.frozen_asked.len() >= order.len() {
                    c.frozen_asked.clear();
                }
                c.frozen_asked.push(node);
            }
            if held.is_none() {
                // (A new candidate has its own redirect and retry budgets:
                // a dead one must not use up the attempts the holder's
                // forwards are retried with once the epoch ends.)
                c.redirected = 0;
                c.attempts = 0;
                c.fence_bounces = 0;
                c.stale_bounces = 0;
            }
            c.frozen_since.get_or_insert(now.wait);
            if let Some(t) = c.timer.take() {
                self.cancel_timer(t, out);
            }
        }
        self.stats.settle_frozen_asks += 1;
        tracing::debug!(
            node = me,
            ?rid,
            asks = node,
            candidates = ?order,
            "settle: asking a reachable node (no holder to ask)"
        );
        self.send_forward(now, rid, node, 0, replica, out);
        true
    }

    /// Beside the main candidate's forward, one probe to an extra peer: the
    /// next of `order` not probed in this rotation and not dead. A probe
    /// that no answer reached within a forward timeout marks its peer dead
    /// for the rest of the window; its reply, unless `NotHolder { 0 }` or
    /// `Busy`, is taken as the forward's (`on_mutate_reply`).
    fn settle_probe(
        &mut self,
        now: Now,
        rid: Rid,
        main: NodeId,
        order: &[NodeId],
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let timeout = self.cfg.forward_timeout_ms as i64;
        let Some(c) = self.clients.get_mut(&rid) else {
            return;
        };
        if let Some((req, node, at)) = c.probe {
            if now.wait.since(at) < timeout {
                return;
            }
            c.probe = None;
            // (An expired tick probe's node lands here too: the tick's rotation
            // never reads `probe_dead`, so it stays asked.)
            c.probe_dead.push(node);
            self.by_req.remove(&req);
        }
        let Some(c) = self.clients.get_mut(&rid) else {
            return;
        };
        if !c.inbox_keys.is_empty() {
            return;
        }
        let extras: Vec<NodeId> = order
            .iter()
            .copied()
            .filter(|n| *n != main && !c.probe_dead.contains(n))
            .collect();
        if c.probed.len() >= extras.len() {
            c.probed.clear();
        }
        let Some(node) = extras.into_iter().find(|n| !c.probed.contains(n)) else {
            return;
        };
        c.probed.push(node);
        self.stats.settle_frozen_asks += 1;
        self.settle_probe_to(now, rid, node, false, replica, out);
    }

    /// Send `rid` to `node` as the settle's probe (`c.probe`): the request
    /// is mapped to the op, the phase, timers and attempts are untouched.
    /// ADR-58 follow-up (the frozen path's extra peers) and ADR-78 (the
    /// lease path's tick) send it.
    fn settle_probe_to(
        &mut self,
        now: Now,
        rid: Rid,
        node: NodeId,
        tick: bool,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        self.map_tag_ids(rid, replica);
        let (window, client_deadline) = (self.dl_t().settle_window, self.dl_t().client_deadline);
        let req = self.op_id();
        let floor = self.forward_floor(now, rid, replica);
        let acked_through = floor.floor;
        let from_journal = self
            .clients
            .get(&rid)
            .is_some_and(|c| matches!(c.origin, Origin::Replay { .. }));
        let Some(c) = self.clients.get_mut(&rid) else {
            return;
        };
        c.probe = Some((req, node, now.wait));
        c.probe_settle = c.settle;
        c.probe_tick = tick;
        c.mark_sent();
        let (deps, op, tag) = (c.deps, c.op.clone(), c.tag.clone());
        let rests_on = c.rests_on;
        let (settle, touched_gen, inbox_ever) = (c.settle, c.touched_gen, c.inbox_ever);
        let echo = Self::forward_echo(
            c,
            &self.echo_stamps,
            &mut self.stats,
            now.wait,
            node,
            (window, client_deadline),
        );
        self.by_req.insert(req, rid);
        out.push(Action::Send {
            to: node,
            msg: PeerMsg::MutateRequest {
                req,
                rid,
                op,
                acked_through,
                deps,
                applied: replica.applied_seq().unwrap_or(0),
                tag,
                settle,
                routed_gen: 0,
                touched_gen,
                inbox_ever,
                echo,
                df: crate::event::DoubtFence {
                    pins: floor.pins,
                    from_journal,
                    rests_on,
                },
            },
        });
    }

    /// ADR-78: a phase a settle waits for the lease in.
    fn lease_ish(phase: &Phase) -> bool {
        matches!(
            phase,
            Phase::LearnHolder | Phase::WaitingLease | Phase::AcquireRetry
        )
    }

    /// ADR-78: the tick's delay after `k` probes: a forward backoff per
    /// probe, up to a forward timeout.
    fn settle_ask_delay(&self, k: u32) -> u64 {
        self.cfg
            .forward_backoff_ms
            .max(10)
            .saturating_mul(u64::from(k.max(1)))
            .min(self.cfg.forward_timeout_ms)
            .max(10)
    }

    /// ADR-78: whether the settle of `rid` is one the tick asks for: a
    /// client's settle on the lease path that an ADR-77 hold does not have,
    /// with nothing of it in an inbox (or, ADR-84, with batches its own
    /// withdrawal owns, once the inbox reroute sent it to the lease path:
    /// `inbox_ask_ok`), where nodes can be asked and the epoch takes writes.
    fn settle_ask_fits(&self, rid: Rid, replica: &dyn Replica) -> bool {
        self.settle_tick_base_fits(rid) && !self.hold_applies(rid, replica)
    }

    /// [`Self::settle_ask_fits`] without its ADR-77 clause: the conditions
    /// the tick has whether the settle is held or not.
    fn settle_tick_base_fits(&self, rid: Rid) -> bool {
        self.clients.get(&rid).is_some_and(|c| {
            c.settle
                && matches!(c.origin, Origin::Client)
                && c.policy == Policy::Client
                && Self::lease_ish(&c.phase)
                && (c.inbox_keys.is_empty() || (c.settle_withdrawing() && c.inbox_ask_ok))
        }) && self.cfg.forwarding
            && self.cfg.p2p
            && !self.epoch_refuses_writes()
            && self.lease.held.is_none()
            && !self.lease.epoch_held()
    }

    /// ADR-78: arm the settle-ask tick when a settle enters the lease path
    /// (a no-op while armed). It is due at the delay after the last probe,
    /// at once for the first: a re-entry never probes sooner.
    fn arm_settle_ask(&mut self, now: Now, rid: Rid, out: &mut Vec<Action>) {
        self.arm_settle_ask_from(rid, now.wait, out);
    }

    /// [`Self::arm_settle_ask`] with the tick due no sooner than `floor`.
    fn arm_settle_ask_from(&mut self, rid: Rid, floor: WaitMs, out: &mut Vec<Action>) {
        let Some(c) = self.clients.get(&rid) else {
            return;
        };
        if c.ask_timer.is_some()
            || !c.settle
            || !matches!(c.origin, Origin::Client)
            || c.policy != Policy::Client
            || !Self::lease_ish(&c.phase)
        {
            return;
        }
        let mut delay = self.settle_ask_delay(c.ask_k);
        if c.ask_k == 0 {
            // After a reset (the first tick, a root ask): a quarter at most is
            // taken off, by rid, so settles that entered together do not ask
            // in step.
            delay -= rid.seq % (delay / 4 + 1);
        }
        let due = c
            .last_settle_ask
            .map_or(floor, |at| at.plus(delay).max(floor));
        let timer = self.set_timer_wait(due, Timer::SettleAsk(rid), out);
        if let Some(c) = self.clients.get_mut(&rid) {
            c.ask_timer = Some(timer);
        }
    }

    /// ADR-78 (Q-SETTLE-REARM): a settle tick that is due more than a backoff
    /// away (a delay grown while no root answered) is re-armed when a root
    /// becomes reachable: the epoch's carrier or the cached holder is a node
    /// that is not this one and is reached, and it was not before (the level
    /// `settle_roots_seen` holds, checked after every event by
    /// [`Self::reach_verdict`], which takes no outage mark off as `reaches`
    /// does). A node triggers it at most once per forward timeout
    /// (`settle_rearmed`), so a root that flaps does not hold the delays at a
    /// backoff. Each settle on the tick's path (`settle_tick_base_fits`, held
    /// or not) restarts its delay at a backoff (`ask_k` 0): due a backoff
    /// after its last ask less its rid spread (the tick's own formula), and no
    /// sooner than that spread from now, so settles that learn the root
    /// together do not ask in step (they spread over a quarter of a backoff).
    /// The tick keeps its guards (the probe in flight, the young probe), and
    /// the final ask and the deadlines are untouched. A held-by node
    /// (generation 0) is not a trigger: it is set when the settle leaves the
    /// lease path, where the tick is re-armed on the way back.
    pub(crate) fn rearm_settle_asks(&mut self, now: Now, out: &mut Vec<Action>) {
        let me = self.cfg.node_id;
        let candidates = [self.pr.carried.map(|c| c.node), self.lease.cached_holder];
        let mut seen = [None; 2];
        for (slot, node) in seen.iter_mut().zip(candidates) {
            *slot = node.filter(|n| *n != 0 && *n != me && self.reach_verdict(now, *n).0);
        }
        if seen == self.settle_roots_seen {
            return;
        }
        let timeout = i64::try_from(self.cfg.forward_timeout_ms).unwrap_or(i64::MAX);
        let triggers: Vec<NodeId> = seen
            .iter()
            .flatten()
            .copied()
            .filter(|n| !self.settle_roots_seen.contains(&Some(*n)))
            .filter(|n| {
                self.settle_rearmed
                    .get(n)
                    .is_none_or(|at| now.wait.since(*at) >= timeout)
            })
            .collect();
        self.settle_roots_seen = seen;
        if triggers.is_empty() {
            return;
        }
        for n in triggers {
            self.settle_rearmed.insert(n, now.wait);
        }
        let backoff = self.cfg.forward_backoff_ms.max(10);
        let late = i64::try_from(backoff).unwrap_or(i64::MAX);
        // Only a tick that would fire more than a backoff from now misses the
        // root's window; one due within a backoff is left as it is. (The
        // settle ticks are `set_timer_wait` timers: always `Wait`.)
        let grown: Vec<Rid> = self
            .clients
            .iter()
            .filter(|(_, c)| {
                c.ask_timer.and_then(|t| self.timer_at(t)).is_some_and(
                    |at| matches!(at, super::TimerAt::Wait(at) if at.since(now.wait) > late),
                )
            })
            .map(|(rid, _)| *rid)
            .filter(|rid| self.settle_tick_base_fits(*rid))
            .collect();
        for rid in grown {
            let Some(c) = self.clients.get_mut(&rid) else {
                continue;
            };
            c.ask_k = 0;
            if let Some(t) = c.ask_timer.take() {
                self.cancel_timer(t, out);
            }
            let spread = rid.seq % (backoff / 4 + 1);
            self.arm_settle_ask_from(rid, now.wait.plus(spread), out);
        }
    }

    /// ADR-78: the tick. A settle that still waits for the lease probes one
    /// reachable node beside the lease path (`settle_probe_to`: the phase,
    /// the retry timer and the attempts stay as they are) and arms the next
    /// tick; one that an ADR-77 hold applies to asks the root only
    /// (`settle_ask_root`), the same way. A tick that finds the settle off the
    /// lease path, or no longer one the tick asks for, ends the chain: the
    /// next entry arms it again.
    pub(crate) fn on_settle_ask(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(c) = self.clients.get_mut(&rid) else {
            return;
        };
        c.ask_timer = None;
        if !Self::lease_ish(&c.phase) {
            c.ask_k = 0;
            return;
        }
        if !self.settle_tick_base_fits(rid) {
            return;
        }
        if self.hold_applies(rid, replica) {
            // ADR-77's hold keeps the tick from probing peers (their `Busy`
            // must not refresh `undecided_at`), but a held settle that sits
            // on the lease path asks the root, whose answers are the hold's:
            // a hold that ran out before the settle began left it silent for
            // the whole window while the root came back
            // (`sticky-s4-merge+unsettled` lr seed 1622).
            let beside_batches = self
                .clients
                .get(&rid)
                .is_some_and(|c| !c.inbox_keys.is_empty());
            if self.settle_ask_root(now, rid, replica, out) == SettleAsk::Sent {
                self.stats.settle_held_asks += 1;
                if beside_batches {
                    self.stats.settle_lease_asks_inbox += 1;
                }
            }
            self.arm_settle_ask(now, rid, out);
            return;
        }
        let beside_batches = self
            .clients
            .get(&rid)
            .is_some_and(|c| !c.inbox_keys.is_empty());
        if self.settle_ask_next(now, rid, true, replica, out) == SettleAsk::Sent {
            self.stats.settle_lease_asks += 1;
            if beside_batches {
                self.stats.settle_lease_asks_inbox += 1;
            }
        }
        self.arm_settle_ask(now, rid, out);
    }

    /// ADR-78: the root the tick asks, when one is reached: the first reached
    /// of the epoch's carrier (the current root), the node the op was last
    /// held by at generation 0 and the cached holder. While there is one the
    /// tick asks it alone, every forward backoff (Q-SETTLE-ASK-CAP: a rotation
    /// over peers with a growing delay missed the short window in which the
    /// root answered, sim seed 716). A node that answered the settle's ask
    /// `NotHolder` within a forward timeout (`not_root`) comes after the
    /// others (the carrier only when it named another node, or once its
    /// `NotHolder { 0 }` has gone on for a forward timeout); when it is the only one reached it is
    /// the root for a held settle (`rotating` false: it has no rotation to
    /// fall back on) and none for the rotation's tick.
    fn settle_root(&mut self, now: Now, rid: Rid, rotating: bool) -> Option<NodeId> {
        let me = self.cfg.node_id;
        let timeout = i64::try_from(self.cfg.forward_timeout_ms).unwrap_or(i64::MAX);
        let c = self.clients.get(&rid)?;
        let carrier = self.pr.carried.map(|c| c.node);
        let held = c.held_by.filter(|(_, gen)| *gen == 0).map(|(node, _)| node);
        // (The carrier is exempt from a plain `NotHolder { 0 }`, which a
        // takeover answers, until the run has gone on for a forward timeout.)
        let denied: Vec<NodeId> = c
            .not_root
            .iter()
            .filter(|e| now.wait.since(e.at) < timeout)
            .filter(|e| {
                Some(e.node) != carrier || e.names_other || now.wait.since(e.since) >= timeout
            })
            .map(|e| e.node)
            .collect();
        let mut reached: Vec<NodeId> = Vec::new();
        for node in [carrier, held, self.lease.cached_holder]
            .into_iter()
            .flatten()
        {
            if node != 0 && node != me && !reached.contains(&node) && self.reaches(now, node) {
                reached.push(node);
            }
        }
        reached
            .iter()
            .copied()
            .find(|n| !denied.contains(n))
            .or_else(|| reached.first().copied().filter(|_| !rotating))
    }

    /// ADR-78 on a held settle (ADR-77): the tick's probe, pinned to the root
    /// (routed 0), as it is a probe like any other: the in-flight guard, the
    /// phase, the retry timer and the attempts stay as they are. The root is
    /// the one [`Self::settle_root`] names. Nothing is sent while none is
    /// reached (no holder of a generation is asked in its place, nor a node
    /// out of reach), and `ask_k` grows then, so the wake-ups back off; while
    /// one is reached the tick comes every forward backoff. A hold's
    /// own ask moves the phase off the lease path (`send_forward`), where the
    /// tick does not run, and never touches `c.probe`.
    fn settle_ask_root(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> SettleAsk {
        let timeout = i64::try_from(self.cfg.forward_timeout_ms).unwrap_or(i64::MAX);
        let backoff = i64::try_from(self.cfg.forward_backoff_ms.max(10)).unwrap_or(i64::MAX);
        let Some(c) = self.clients.get_mut(&rid) else {
            return SettleAsk::None;
        };
        // (As the rotation's tick: one that sends nothing still counts as the
        // last, so the next one is a delay away.)
        c.last_settle_ask = Some(now.wait);
        let Some(root) = self.settle_root(now, rid, false) else {
            if let Some(c) = self.clients.get_mut(&rid) {
                c.ask_k = c.ask_k.saturating_add(1);
            }
            return SettleAsk::None;
        };
        let Some(c) = self.clients.get_mut(&rid) else {
            return SettleAsk::None;
        };
        if let Some((req, node, at)) = c.probe {
            // (A probe to another node is the root's no more: dropped, its
            // late answer is not adopted, unless it went to a reached node
            // not a backoff ago.)
            let age = now.wait.since(at);
            if (node == root && age < timeout) || (age < backoff && self.reaches(now, node)) {
                if let Some(c) = self.clients.get_mut(&rid) {
                    c.ask_k = 0;
                }
                return SettleAsk::InFlight;
            }
            let Some(c) = self.clients.get_mut(&rid) else {
                return SettleAsk::None;
            };
            c.probe = None;
            self.by_req.remove(&req);
        }
        let Some(c) = self.clients.get_mut(&rid) else {
            return SettleAsk::None;
        };
        // (Back to a backoff: while the root is reached that is the delay.)
        c.ask_k = 0;
        self.settle_probe_to(now, rid, root, true, replica, out);
        SettleAsk::Sent
    }

    /// ADR-78: the tick's (or the final ask's) one node. While a root is
    /// reached (`settle_root`) it is that, or the reachable node a probe's
    /// `NotHolder` named; else the next reachable node of the rotation (the epoch's
    /// carrier, the cached holder, then the roster's peers; each once before
    /// any again; none excluded for its earlier `NotHolder { 0 }`, which a
    /// node answers mid-takeover). A probe younger than a forward timeout
    /// stands in for the next one.
    fn settle_ask_next(
        &mut self,
        now: Now,
        rid: Rid,
        tick: bool,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> SettleAsk {
        let timeout = i64::try_from(self.cfg.forward_timeout_ms).unwrap_or(i64::MAX);
        let backoff = i64::try_from(self.cfg.forward_backoff_ms.max(10)).unwrap_or(i64::MAX);
        let me = self.cfg.node_id;
        let Some(c) = self.clients.get_mut(&rid) else {
            return SettleAsk::None;
        };
        // (A tick that sends nothing still counts as the last: the next one
        // is a delay away, not at this instant.)
        c.last_settle_ask = Some(now.wait);
        let mut order: Vec<NodeId> = Vec::new();
        let peers: Vec<NodeId> = self.roster.links().keys().copied().collect();
        for n in self
            .pr
            .carried
            .map(|c| c.node)
            .into_iter()
            .chain(self.lease.cached_holder)
            .chain(peers)
        {
            if n != me && n != 0 && !order.contains(&n) {
                order.push(n);
            }
        }
        order.retain(|n| self.reaches(now, *n));
        // While a root is reached it is asked alone (the final ask too), but
        // for a reachable node a probe's `NotHolder { h }` named: that wins.
        let root = self.settle_root(now, rid, true);
        let Some(c) = self.clients.get_mut(&rid) else {
            return SettleAsk::None;
        };
        let hint = c.ask_hint.filter(|h| *h != 0 && order.contains(h));
        let target = root.map(|r| hint.filter(|h| *h != r).unwrap_or(r));
        if let Some((req, node, at)) = c.probe {
            // (A probe to a node that is not the target is dropped in root
            // mode, its late answer with it, unless it went to a reached node
            // not a backoff ago: a hinted node's answer is heard.)
            let age = now.wait.since(at);
            if (target.is_none_or(|t| t == node) && age < timeout)
                || (target.is_some() && age < backoff && order.contains(&node))
            {
                if target.is_some() {
                    c.ask_k = 0;
                }
                return SettleAsk::InFlight;
            }
            c.probe = None;
            self.by_req.remove(&req);
        }
        if let Some(target) = target {
            if hint.is_some() {
                c.ask_hint = None;
            }
            // The root ask: no rotation, and the delay is a backoff.
            c.ask_k = 0;
            tracing::debug!(
                node = me,
                ?rid,
                asks = target,
                "settle: asking the reachable root beside the lease path"
            );
            self.settle_probe_to(now, rid, target, tick, replica, out);
            return SettleAsk::Sent;
        }
        let hinted = c.ask_hint.take().filter(|h| order.contains(h));
        let rotated = || order.iter().copied().find(|n| !c.settle_asked.contains(n));
        let node = match hinted.or_else(rotated) {
            Some(node) => node,
            None => {
                let Some(first) = order.first().copied() else {
                    return SettleAsk::None;
                };
                c.settle_asked.clear();
                first
            }
        };
        tracing::debug!(
            node = me,
            ?rid,
            asks = node,
            candidates = ?order,
            k = c.ask_k,
            "settle: probing a reachable node beside the lease path"
        );
        c.settle_asked.push(node);
        c.ask_k = c.ask_k.saturating_add(1);
        self.settle_probe_to(now, rid, node, tick, replica, out);
        SettleAsk::Sent
    }

    /// ADR-78: a settle that waits on the lease path at its second deadline
    /// gets one last ask and one forward timeout for the answer, once: it
    /// shares `final_ask` and `forward_grace` with ADR-58 C5, C5b and the
    /// frozen grace, so the extensions never stack, and an ADR-77 hold keeps
    /// its own. Not capped by `settle_cap` (it happens once). `true`: the
    /// deadline moved, nothing else to do.
    fn settle_final_ask_general(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> bool {
        let spent = self.clients.get(&rid).is_none_or(|c| {
            c.final_ask || c.forward_grace || c.hold_final_asked || c.hold_since.is_some()
        });
        if spent
            || !self.settle_ask_fits(rid, replica)
            || matches!(self.settled_outcome(rid, replica), Ok(Some(_)))
        {
            return false;
        }
        // (The extension fails only for a zero forward timeout: checked
        // first, so a probe is never sent for a deadline that does not move.)
        if self.cfg.forward_timeout_ms == 0 {
            return false;
        }
        let at = now.wait.plus(self.cfg.forward_timeout_ms);
        let beside_batches = self
            .clients
            .get(&rid)
            .is_some_and(|c| !c.inbox_keys.is_empty());
        if self.settle_ask_next(now, rid, false, replica, out) == SettleAsk::None
            || !self.extend_settle_deadline(rid, at, Some(now.wait), out)
        {
            return false;
        }
        if let Some(c) = self.clients.get_mut(&rid) {
            c.final_ask = true;
            c.forward_grace = true;
            // (A tick probe still in flight is adopted as the final ask's: the
            // settle is at its end, so its answers, `Held` included, count.)
            c.probe_tick = false;
        }
        self.stats.settle_final_asks_general += 1;
        if beside_batches {
            self.stats.settle_final_asks_inbox += 1;
        }
        true
    }

    /// [`Self::settle_ask_peers`] in an epoch that refuses writes: with
    /// nobody to ask the settle only backs off.
    fn settle_ask_frozen(
        &mut self,
        now: Now,
        rid: Rid,
        held: Option<(NodeId, u64)>,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if !self.settle_ask_peers(now, rid, held, replica, out) {
            self.settle_hold_backoff(now, rid, false, out);
        }
    }

    /// Plan 43 C2 (D6): whether `rid`'s `completed` row here is an outcome
    /// its client may hear. Not while it is this node's own row of a
    /// delegated generation that waits for its group (gated) and the
    /// group does not hold it: the generation may end without it (the
    /// backup sealed it short of the row, the root's drain drops what is
    /// past the cut), and the rid then runs again at the generation's new
    /// owner. Settled once the group or the log holds it, or when it is
    /// this node's own client's `Lone` row.
    ///
    /// Also not while it is this node's own *append* of a delegate's row
    /// (this node is the root) that its tenure has not committed
    /// ([`Core::holder_append_uncommitted`]), whatever the class the row
    /// carries: a root answers its own forwarded op from the row the
    /// delegate streamed, and that row, tagged `Lone`, is held by this
    /// journal alone until it ships or the backups hold it (`placement-hot`
    /// 1659, `long-delegated-late-answers` 542, 992: answered `Archive`,
    /// the root then sealed by its backup).
    ///
    /// ADR-59 part B (D3, the release rule): a rid a decided, unapplied drop
    /// names is not settled, whatever acknowledged its row (the group holds a
    /// held row): the apply refuses it, or the fence cancels the drop and the
    /// row stands. Every path that answers from a `completed` row asks this
    /// (the release, the awaiting-log and reroute answers, the inbox, a
    /// non-holder's `settled_outcome`); the emission gate asks again
    /// (`Core::emission_hold_of`).
    pub(crate) fn completed_row_settled(&self, rid: Rid, replica: &dyn Replica) -> bool {
        self.unsettled_delegate_row(rid, replica).is_none()
            && self.unsettled_root_row_early(rid, replica).is_none()
            && !replica.drop_plan_names_rid(rid)
    }

    /// `(gen, idx)` of `rid`'s `completed` row when it is a delegation row
    /// (`gen != 0`) its group or the log does not hold yet; `None`: not a
    /// delegation row, or committed ([`Self::completed_row_settled`]).
    pub(crate) fn unsettled_delegate_row(
        &self,
        rid: Rid,
        replica: &dyn Replica,
    ) -> Option<(u64, u64)> {
        replica
            .outcome_row(rid)
            .filter(|r| r.gen != 0)
            .filter(|r| {
                !((!r.class.gated() || self.deleg_stream_durable(r.gen, r.idx, replica))
                    && !self.holder_append_uncommitted(r.gen, r.idx, replica))
            })
            .map(|r| (r.gen, r.idx))
    }

    /// What this replica can answer for `rid` without running it, at a
    /// point where the op would otherwise go in doubt: its `completed`
    /// row, if that row is an outcome a client may hear now.
    ///
    /// Plan 30 §M9: a node that holds no lease has `completed` rows only
    /// from applied segments (speculation records none), so one here is
    /// the rid's outcome in the log (acks3 seed 700087: the deposed
    /// holder's own write had landed in its last segment before a pause;
    /// its durability wait was aborted, the retries timed out, and the
    /// client heard `EIO` for a write the log carried). A holder's row may
    /// be in its own unshipped journal instead: answered only when that
    /// journal is durable under the lease's policy (flex-crash seed 2140:
    /// the deadline fired between a takeover's CAS and its gate, and the
    /// client heard `EIO` for a rename the log carried at seq 7). A
    /// deposed holder's journal will be rolled back: never answered —
    /// and a deposed node holds no lease either (`mark_lost`), so until
    /// its recovery has rolled the journal back, a row the journal still
    /// carries is not the log's (long_backup seed 56774: the deposed
    /// holder's own `Refused` row, never acknowledged, answered `ENOENT`
    /// at the deadline; the op then ran by rid under the next holder and
    /// succeeded). The same holds for any node that holds no lease: a row its
    /// journal carries and no applied segment does is unshipped, whatever
    /// ended the tenure (a continuation epoch's close, a lapse, a hold):
    /// never the log's (`flex-tight` seed 1286: the lease let go, the
    /// deadline answered `Archive` for a row that had not shipped). A
    /// holder's row that is not in its journal is in an
    /// applied segment — the log (a holder applies its own segments once
    /// they landed): answered as a non-holder's is, whatever its journal
    /// still waits for (long-delegated-late-answers seed 1381: a backup
    /// took over 120 ms before its own forwarded create's deadline; the
    /// create was at log seq 15, the new holder's first segments were not
    /// durable yet, and the client heard `EIO`). The journal decides only
    /// while the `completed` row is its own: once an applied segment
    /// carried the rid's outcome, the row is the log's (position 0, as
    /// `store::spec`'s stranding tells them apart), whatever the deposed
    /// journal still holds (long-delegated-late-answers seed 9287: a
    /// deposed root's journal kept its delegate's appended row of the
    /// root's own create — a generation's row, which a deposition does
    /// not strand — while the successor's segment carrying the create was
    /// applied; the client heard `EIO` for a write the log carried).
    ///
    /// `Err`: the row or where it came from cannot be read. That is no "no
    /// answer": a deadline holds the op on it
    /// ([`Self::hold_deadline_unreadable`]).
    pub(crate) fn settled_outcome(
        &self,
        rid: Rid,
        replica: &dyn Replica,
    ) -> Result<Option<MutateOutcome>, constellation_meta::MetaError> {
        let holds = self.lease.held.is_some() || self.lease.epoch_held();
        if !holds {
            // Plan 46 M1.4 step 6a (ADR-53): a node that holds no lease never
            // reads a row of its own journal as the log's: the journal still
            // carries the rid's outcome and no applied segment does, so it
            // is unshipped (an ended hold's, a lapsed or closed tenure's, a
            // deposed holder's): the settle path decides, not the deadline.
            // (A delegation row, `gen != 0`, commits by its group or the log:
            // `completed_row_settled` below.)
            // (A delegate holds no root lease by design: only its row of a
            // generation the deposed-holder rule and an ended hold name stay
            // held back as before.)
            let held_back = self.lease.lost
                || replica
                    .journal_class_of_rid(rid)
                    .is_some_and(|(first, _)| self.left_by_hold(first))
                || own_unshipped_root_row(replica, rid);
            if held_back
                && journal_carries_outcome(replica, rid)
                && !replica.try_outcome_from_log(rid)?
            {
                return Ok(None);
            }
            if !self.completed_row_settled(rid, replica) {
                return Ok(None);
            }
            return completed_as_outcome(replica, rid, self.ship.max_epoch);
        }
        if self.lease.lost {
            return Ok(None);
        }
        let epoch = self.lease.epoch().unwrap_or(self.ship.max_epoch);
        let Some(outcome) = completed_as_outcome(replica, rid, epoch)? else {
            return Ok(None);
        };
        if !journal_carries_outcome(replica, rid) {
            return Ok(Some(outcome));
        }
        // A delegation row in this journal (this node's own row of its
        // generation, or this tenure's append of it) commits by its group
        // or the log, not by the root journal's position below: a lone
        // root's `ack_need` gates nothing (`long-delegated` seeds 255 and
        // 865 under slow lease reads: a delegate took the root over, and
        // its own client's row, which the restarted root never
        // acknowledged, was answered at the deadline inside the takeover
        // gate on this disk alone).
        let position = Position {
            seq: self.ship.head_seq,
            pending: replica.journal_position(epoch),
            streams: Default::default(),
        };
        if outcome == MutateOutcome::Abandoned {
            // A settle's refusal: answered once committed, as another
            // node's answer (never the lone shortcut, `Core::settle_refusal`).
            if !self.completed_row_settled(rid, replica) {
                return Ok(None);
            }
            let shipped = replica.journal_acked_seq().unwrap_or(0);
            let class = self.root_commit(super::Asker::Remote);
            return Ok(self
                .answer_need(&position, class, super::Asker::Remote, shipped)
                .is_none()
                .then_some(outcome));
        }
        Ok(self
            .answer_need_of(rid, &position, replica)
            .is_none()
            .then_some(outcome))
    }

    /// **This is the fast path, not the guarantee.** The guarantee is the
    /// emission gate where an answer leaves (`Core::send_answer` for a
    /// `MutateReply`, `Core::finish` for a local client): an answer resting
    /// on a delegation row (`gen != 0`) that is not settled
    /// ([`Self::unsettled_delegate_row`]) is parked there whatever path
    /// produced it, and released only by [`Self::park_released`]
    /// (`Stats::answers_held_at_emission` counts the answers a path let
    /// through to the gate, and a debug build asserts). The release check,
    /// not the seq this returns, is what holds a delegation row's answer.
    ///
    /// The one durability predicate of an answer to `rid`'s `completed` row at
    /// a node that holds the lease: the journal seq the answer must wait
    /// for, or `None` when the row may be answered as committed now. Every
    /// holder-side answer of a `completed` row goes through it
    /// (`settled_outcome`, so the deadline, and
    /// `resolve_in_doubt_then_execute`, so the retries, the gate's
    /// re-submissions and the fast path), and a parked answer is released by
    /// the same rule ([`Self::park_released`]).
    ///
    /// - A delegation row (`gen != 0`: this node's own row of its generation,
    ///   its tenure's append of a delegate's row, or the takeover gate's
    ///   re-append) is committed only by its group or the log
    ///   ([`Self::unsettled_delegate_row`]), whatever the root journal
    ///   gates: a lone root's `durable_jseq` is `u64::MAX` and its own
    ///   client's shortcut (`park_durable`) leaves at once, so the root
    ///   journal's position says nothing about it (`long-delegated` seeds
    ///   255 and 865, I1). The answer waits on the row's own seq, and its
    ///   release asks the row again (`park_released`).
    /// - A root row (`gen == 0`) waits as [`Self::ack_need`] says (a row keeps
    ///   the rule it was journaled under: the configuration's caps are in
    ///   `durable_jseq`); a row an ended hold left uncommitted waits as
    ///   `park_durable` makes it wait (the archive or the group, a lone
    ///   node's disk included; plan 46 M1.4 step 2 fix).
    pub(crate) fn answer_need_of(
        &self,
        rid: Rid,
        position: &Position,
        replica: &dyn Replica,
    ) -> Option<u64> {
        let first = replica.journal_class_of_rid(rid).map(|(first, _)| first);
        // ADR-59 part B (D3, the release rule): a rid a decided, unapplied
        // drop names waits for the apply or the fence, whatever rule its row
        // was journaled under (a hold's, an earlier tenure's) and whether or
        // not it has a row here (a queued replay the drop refuses has none).
        if replica.drop_plan_names_rid(rid) {
            return Some(first.or(position.pending.map(|p| p.jseq)).unwrap_or(0));
        }
        if self.unsettled_delegate_row(rid, replica).is_some() {
            return Some(first.or(position.pending.map(|p| p.jseq)).unwrap_or(0));
        }
        // Plan 46 M1.4 step 6a (ADR-53): a row of an earlier tenure, journaled
        // under a configuration that is no longer in force, is answered once
        // the archive carries it, whatever this tenure's rule says.
        if let Some(seq) = self.unsettled_root_row_early(rid, replica) {
            return Some(seq);
        }
        if let Some(first) = first.filter(|first| self.left_by_hold(*first)) {
            let shipped = replica.journal_acked_seq().unwrap_or(0);
            return (!self.park_durable(first, false, shipped)).then_some(first);
        }
        // ADR-59 part A: the rid's own row, not the tip, when the journal
        // still has it. A row is durable by itself once it ships (rows ship
        // ahead of a held one, `durable_covers`), so a later row shipped
        // ahead says nothing of this one: an answer waiting on the tip left
        // with its own row still held behind a lost chunk (the I1 pin's
        // drop-held-chain-backed seed 592, a takeover's re-shipped tail).
        // The rid's latest row (`journal_class_of_rid`): a rid has one live
        // row; a re-execution after a rollback journals anew only once the
        // earlier row is gone from the journal, so no earlier row of it is
        // left to wait for.
        if let Some(first) = first {
            // (A refusal that no node's disk can carry alone, as the emission
            // gate judges it. Told by a deadline that asked only the lone rule,
            // it was parked there for good, its deadline spent.)
            if self.row_answers_remote(rid, replica) {
                let shipped = replica.journal_acked_seq().unwrap_or(0);
                return (!self.park_durable(first, true, shipped)).then_some(first);
            }
            return self.ack_need_at(first);
        }
        self.ack_need(position)
    }

    /// Tell the program the `outcome` that [`Self::settled_outcome`] found.
    ///
    /// ADR-88 (DF2): `false` if the store cannot record its class: that is no
    /// `EIO` for an op whose row stands. Until the doubt wait (phase 3) the op
    /// goes on as if nothing had been found.
    fn tell_settled(
        &mut self,
        now: Now,
        rid: Rid,
        outcome: MutateOutcome,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> bool {
        let Ok(source) = self.completed_source(replica, rid) else {
            self.stats.held_unrecorded += 1;
            return false;
        };
        self.stats.forward_indoubt_resolved += 1;
        tracing::debug!(
            node = self.cfg.node_id,
            ?rid,
            "the log answered the op; not in doubt"
        );
        self.park_settled_acceptance(now, rid, &outcome, replica, out);
        self.finish_as(now, rid, outcome, source, replica, out);
        true
    }

    /// ADR-91: `rid`, asked before, came back with a tag that no longer covers
    /// what it writes. `true` if its outcome is known here and told. Else the
    /// sequencer is asked (one that cannot be read is no "nothing ran").
    fn begin_lapsed_settle(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> bool {
        match self.settled_outcome(rid, replica) {
            Ok(Some(outcome)) => {
                if self.tell_settled(now, rid, outcome, replica, out) {
                    return true;
                }
            }
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(node = self.cfg.node_id, ?rid, %error, "the rid's outcome could not be read: its sequencer is asked");
            }
        }
        if self
            .clients
            .get(&rid)
            .is_some_and(|c| !c.inbox_keys.is_empty())
        {
            self.settle_withdraw_first(now, rid, out);
        }
        false
    }

    /// Plan 41 P41-01: an acceptance `settled_outcome` found at a lease
    /// holder (a deadline, a lease-path refusal) is a dedup answer like
    /// `resolve_in_doubt_then_execute`'s: it waits for the read-delegation
    /// quarantine (`dedup_acceptance_wait`), parked as `finish` parks a
    /// local answer. A non-holder knows no successor's quarantine (open).
    fn park_settled_acceptance(
        &mut self,
        now: Now,
        rid: Rid,
        outcome: &MutateOutcome,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if !matches!(outcome, MutateOutcome::Accepted { .. })
            || !(self.lease.held.is_some() || self.lease.epoch_held())
        {
            return;
        }
        if let Some(wait) = self.dedup_acceptance_wait(now, rid, replica, out) {
            let durable = self.rd.parked_local.remove(&rid).and_then(|(_, d)| d);
            self.rd.parked_local.insert(rid, (wait, durable));
        }
    }

    /// Starts recording the rids of unsettled `EIO`s whose refusal was held
    /// back for a designee, for `take_unsettled_designation` (the sim driver).
    pub fn track_unsettled_designation(&mut self) {
        self.track_unsettled_designation = true;
    }

    /// ADR-47: starts recording the root's decisions to refuse an op under a
    /// non-stealable grant and the executions of this node's non-stealable
    /// generations (`take_final_nonholder_refusals`,
    /// `take_nonstealable_executions`; the sim driver).
    pub fn track_fence_audit(&mut self) {
        self.track_fence_audit = true;
    }

    /// ADR-88 (the simulation driver): starts recording the forwards an echo
    /// bound here ([`Self::take_echo_bounds`]).
    pub fn track_echo_bounds(&mut self) {
        self.track_echo_bounds = true;
    }

    /// The forwards an echo bound at this node since the last call.
    pub fn take_echo_bounds(&mut self) -> Vec<super::EchoBound> {
        std::mem::take(&mut self.echo_bounds)
    }

    /// The promise of each own op in flight: the earliest instant (this
    /// node's WAIT) it may answer the rid in doubt (`ClientOp::promised`).
    /// The simulation's audit reads it after every step.
    pub fn echo_promises(&self) -> Vec<(Rid, WaitMs)> {
        self.clients
            .iter()
            .filter(|(_, c)| matches!(c.origin, Origin::Client))
            .filter_map(|(rid, c)| c.promised.map(|p| (*rid, p)))
            .collect()
    }

    /// The refusals decided since the last call: `(rid, code, drain)`, the
    /// last flag set for the inbox drain's journaled `Refused`.
    pub fn take_final_nonholder_refusals(&mut self) -> Vec<(Rid, Code, bool)> {
        std::mem::take(&mut self.final_nonholder_refusals)
    }

    /// The `(rid, gen)` executed under a non-stealable generation of this
    /// node since the last call.
    pub fn take_nonstealable_executions(&mut self) -> Vec<(Rid, u64)> {
        std::mem::take(&mut self.nonstealable_executions)
    }

    pub(crate) fn note_final_nonholder_refusal(&mut self, rid: Rid, code: Code, drain: bool) {
        if self.track_fence_audit {
            self.final_nonholder_refusals.push((rid, code, drain));
        }
    }

    /// Whether `rid`'s unsettled `EIO` was one whose refusal was held back
    /// for a designee (`Stats::unsettled_nonstealable_holder`); taken once.
    pub fn take_unsettled_designation(&mut self, rid: Rid) -> bool {
        self.unsettled_designation_rids.remove(&rid)
    }

    /// Whether `rid`'s unsettled `EIO` was one of an op a delegate had
    /// executed and answered (`ClientOp::accepted_by_delegate`); taken once.
    pub fn take_unsettled_accepted(&mut self, rid: Rid) -> bool {
        self.unsettled_accepted_rids.remove(&rid)
    }

    /// ADR-58 C3: whether `rid`'s unsettled `EIO` was one whose settle heard
    /// that the op's row is held behind a lost chunk
    /// (`ClientOp::lost_chunk_held`); taken once.
    pub fn take_unsettled_lost_chunk(&mut self, rid: Rid) -> bool {
        self.unsettled_lost_chunk_rids.remove(&rid)
    }

    /// Late-landing U1(a): whether `rid`'s in-doubt answer was one of an op
    /// whose settle could not write a tombstone over its inbox batch
    /// (`ClientOp::settle_withdraw_failed`): the batch may still be drained,
    /// so the op may land after the `EIO`. Taken once.
    pub fn take_withdraw_failed(&mut self, rid: Rid) -> bool {
        self.withdraw_failed_rids.remove(&rid)
    }

    /// The core is done with this node's own tagged op `rid` (answered,
    /// settled or given up in doubt): the lock holder's next turn no longer
    /// waits for it ([`LockTables::end_hold`]).
    /// ADR-86: whether `rid` is this node's own tagged client op, which the
    /// lock table holds a doubt of while the core has it (registered at the
    /// submit, unregistered by [`Self::end_lock_hold`]).
    pub(crate) fn holds_lock_op(origin: Origin, rid: Rid, me: NodeId, tag: &LockTag) -> bool {
        matches!(origin, Origin::Client) && rid.node == me && !tag.is_empty()
    }

    fn end_lock_hold(&mut self, now: Now, c: &ClientOp, rid: Rid, replica: &dyn Replica) {
        if Self::holds_lock_op(c.origin, rid, self.cfg.node_id, &c.tag) {
            self.end_tagged_hold(now, rid, c.settle_withdraw_failed, replica);
        } else if c.origin == Origin::Client && rid.node == self.cfg.node_id {
            // ADR-91 R1(c): an untagged own op (`register_mut`).
            replica.locks().end_mut(rid, now);
        }
    }

    /// ADR-86: the registration of the own tagged op `rid` ends
    /// ([`LockTables::end_hold`]), with its reporting.
    fn end_tagged_hold(
        &mut self,
        now: Now,
        rid: Rid,
        withdraw_failed: bool,
        replica: &dyn Replica,
    ) {
        if let Some(ms) = replica.locks().end_hold_lapse(rid, now.wait) {
            self.stats.lock_finish_past_hold += 1;
            self.stats.lock_finish_past_hold_ms_max =
                self.stats.lock_finish_past_hold_ms_max.max(ms);
            if withdraw_failed {
                self.stats.lock_finish_past_hold_withdraw_failed += 1;
            }
            tracing::debug!(
                node = self.cfg.node_id,
                ?rid,
                lapse_ms = ms,
                withdraw_failed,
                "lockspan: the core finished a tagged op past its doubt hold"
            );
        }
        if withdraw_failed {
            self.stats.lock_settle_withdraw_failed += 1;
        }
    }

    /// The op's outcome cannot be read: neither told nor ended, its deadline
    /// is set a settle window on and reads again. Always armed, and no sign
    /// of life. What bounds the wait is the store, which aborts on a row that
    /// stays unreadable (`Meta::held_read`).
    fn hold_deadline_unreadable(
        &mut self,
        now: Now,
        rid: Rid,
        error: &constellation_meta::MetaError,
        out: &mut Vec<Action>,
    ) {
        if !self.clients.contains_key(&rid) {
            return;
        }
        tracing::warn!(node = self.cfg.node_id, ?rid, %error, "the rid's outcome could not be read: the op is held past its deadline");
        self.stats.unreadable_held += 1;
        let at = now.wait.plus(self.dl_t().settle_window.max(1));
        let timer = self.set_timer_wait(at, Timer::ClientDeadline(rid), out);
        if let Some(c) = self.clients.get_mut(&rid) {
            let old = std::mem::replace(&mut c.deadline, timer);
            if c.settle {
                c.settle_until = at;
            }
            self.cancel_timer(old, out);
        }
    }

    /// ADR-76: an in-doubt end before the op's promise is moved to it: the
    /// op's deadline timer is set at `promised` (earlier or later than where
    /// it was: the caller wanted the end now, and the promise is the
    /// soonest it may come). Counted by policy when it moves the timer
    /// (`Client` must stay 0: a floor the paths do not honour is a bug).
    fn hold_in_doubt(&mut self, rid: Rid, promised: WaitMs, out: &mut Vec<Action>) {
        let Some(c) = self.clients.get(&rid) else {
            return;
        };
        if self.timer_at(c.deadline) == Some(super::TimerAt::Wait(promised)) {
            return;
        }
        match c.policy {
            Policy::Client => self.stats.echo_promise_held += 1,
            Policy::System => self.stats.echo_promise_held_system += 1,
            Policy::BestEffort => {}
        }
        tracing::warn!(
            node = self.cfg.node_id,
            ?rid,
            policy = ?c.policy,
            "an in-doubt end before its forward's promise: held to it"
        );
        let old = c.deadline;
        self.cancel_timer(old, out);
        let deadline = self.set_timer_wait(promised, Timer::ClientDeadline(rid), out);
        if let Some(c) = self.clients.get_mut(&rid) {
            c.deadline = deadline;
            if c.settle {
                c.settle_until = promised;
            }
        }
    }

    /// The op is neither executed here nor answered by anyone: the client
    /// hears `InDoubt` (`EIO`; retryable by the same rid), the replay
    /// drain leaves it queued.
    pub(crate) fn finish_in_doubt(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        // ADR-76 (review M1): no in-doubt answer before the instant a
        // forward promised its holder (`ClientOp::promised`), whatever path
        // ended the op early. The holder runs a forward only before that
        // instant less a margin, so the rid's row is journaled before this
        // answer and lands before the client's later ops. The op waits for
        // it: the deadline moves there (and answers then); a definitive
        // answer arriving meanwhile still finishes the op as ever, and its
        // other timers go on (a further forward only raises the promise).
        if let Some(promised) = self
            .clients
            .get(&rid)
            .and_then(|c| c.promised)
            .filter(|p| now.wait < *p)
        {
            self.hold_in_doubt(rid, promised, out);
            return;
        }
        // Late-landing F1: no unsettled `EIO` before the settle's tombstones
        // have stood a window (`settle_withdraw_first`); the deadline moves
        // there, and answers then.
        if let Some(c) = self.clients.get(&rid).filter(|c| c.settle) {
            if let Some(w) = c.withdraw {
                let window = self.dl_t().settle_window;
                let allowed = w.acked_at.map_or(w.deadline, |t| t.plus(window));
                if now.wait < allowed {
                    // Woken only when the deadline moved: the wake routes
                    // the settle again, and a route that ends in doubt
                    // (the epoch refuses writes) comes back here with the
                    // deadline where this call left it, so waking again
                    // would recurse without end. The op waits for it.
                    if self.extend_settle_deadline(rid, allowed, None, out) {
                        self.settle_wake_idle(now, rid, replica, out);
                    }
                    return;
                }
            }
        }
        // ADR-77 (`ack=s3`, review S6): after the two holds above; the label
        // `designation_held` stays set, so a silence-ended `EIO` is counted
        // as it is today.
        if self.hold_for_holder_commit(now, rid, None, replica, out) {
            return;
        }
        // An unreadable `completed` row is no doubt: the op may have run and
        // its row say so. Asked again a window later; the store aborts if the
        // row stays unreadable.
        if self.clients.contains_key(&rid) {
            if let Err(error) = replica.completed_outcome(rid) {
                self.hold_deadline_unreadable(now, rid, &error, out);
                return;
            }
        }
        // ADR-87: an op that hears a node that is alive and has not decided
        // it is not ended in doubt either: its deadline moves to a window
        // after the last answer. (After the holds above, before the op leaves
        // `clients`: the doubt is not noted.)
        if let Some(at) = self.archive_wait_until(now, rid) {
            self.extend_settle_deadline(rid, at, None, out);
            return;
        }
        let Some(c) = self.clients.remove(&rid) else {
            return;
        };
        // An execution still parked here ends with the op: its mark would
        // drop the outcomes of the client's next attempt by this rid.
        self.abort_exec_local_park(rid);
        self.unmap_late_reqs(&c);
        self.inbox.forget_reroute(rid);
        self.inbox.forget_tombstones(rid);
        // ADR-86: a copy of the op may still execute somewhere (a batch whose
        // tombstone failed, a forward delayed in transit, a park), judged
        // exactly while its grant is live: the grant is rotated, and new
        // owners wait for it. Before the hold ends (the doubt is noted while
        // the core still has the op).
        if Self::holds_lock_op(c.origin, rid, self.cfg.node_id, &c.tag) {
            self.lock_rotate_doubted(now, rid, &c.tag, &c.op, replica, out);
        }
        self.end_lock_hold(now, &c, rid, replica);
        if let Some(t) = c.withdraw.and_then(|w| w.retry) {
            self.cancel_timer(t, out);
        }
        if c.settle_withdraw_failed && self.track_unsettled_designation {
            self.withdraw_failed_rids.insert(rid);
            while self.withdraw_failed_rids.len() > MAX_IN_DOUBT_RIDS {
                let first = *self.withdraw_failed_rids.iter().next().expect("non-empty");
                self.withdraw_failed_rids.remove(&first);
            }
        }
        if c.settle && matches!(c.origin, Origin::Client) {
            // Plan 43 C2: no sequencer answered the settle (I4's one
            // exception: an isolated requester).
            self.stats.client_unsettled_eio += 1;
            // Of those, the op whose refusal was held back for a designee
            // (the op was sent to it, or its keys are waited on): only an
            // unsettled `EIO` is I4's exception, by rid.
            if c.accepted_by_delegate && self.track_unsettled_designation {
                self.unsettled_accepted_rids.insert(rid);
                while self.unsettled_accepted_rids.len() > MAX_IN_DOUBT_RIDS {
                    let first = *self
                        .unsettled_accepted_rids
                        .iter()
                        .next()
                        .expect("non-empty");
                    self.unsettled_accepted_rids.remove(&first);
                }
            }
            // (A requester that is the sequencer itself, settling its own
            // op, hears no `Held`: its own ship plan says it.)
            if c.lost_chunk_held || replica.rid_behind_lost_chunk(rid) {
                self.stats.unsettled_held_lost_chunk += 1;
                if self.track_unsettled_designation {
                    self.unsettled_lost_chunk_rids.insert(rid);
                }
                while self.unsettled_lost_chunk_rids.len() > MAX_IN_DOUBT_RIDS {
                    let first = *self
                        .unsettled_lost_chunk_rids
                        .iter()
                        .next()
                        .expect("non-empty");
                    self.unsettled_lost_chunk_rids.remove(&first);
                }
            }
            if c.designation_held {
                self.stats.unsettled_nonstealable_holder += 1;
                // (Recorded only when a consumer takes them: the sim
                // driver. A production core would never drain the set.)
                if self.track_unsettled_designation {
                    self.unsettled_designation_rids.insert(rid);
                }
                while self.unsettled_designation_rids.len() > MAX_IN_DOUBT_RIDS {
                    let first = *self
                        .unsettled_designation_rids
                        .iter()
                        .next()
                        .expect("non-empty");
                    self.unsettled_designation_rids.remove(&first);
                }
            }
        }
        self.log_if_slow(now, rid, &c, "in doubt", replica);
        self.note_settle_done(now, &c);
        if let Some(t) = c.ask_timer {
            self.cancel_timer(t, out);
        }
        self.cancel_timer(c.deadline, out);
        if let Some(t) = c.timer {
            self.cancel_timer(t, out);
        }
        if let Some(t) = c.own_record_timer {
            self.cancel_timer(t, out);
        }
        self.inbox_forget(rid);
        match c.origin {
            Origin::Client => {
                self.mark_decided(now, rid, &c, replica);
                if c.forwarded() || c.attempts > 0 {
                    self.in_doubt_rids.insert(rid);
                    if c.touched_gen != 0 {
                        self.in_doubt_touched.insert(rid, c.touched_gen);
                    }
                    // Park the batches before evicting, as `repark_replay`
                    // does: if this rid is itself the lowest it goes with
                    // its batches, and an entry inserted afterwards would
                    // have no mark and never be evicted.
                    if c.inbox_ever || !c.inbox_keys.is_empty() {
                        self.in_doubt_batches.insert(rid, c.inbox_keys);
                    }
                    self.evict_in_doubt();
                }
                out.push(Action::Reply {
                    rid,
                    reply: ClientReply::InDoubt,
                    source: AnswerSource::None,
                });
            }
            Origin::Replay { queue_seq, .. } => {
                // A replay's submit leaves `in_doubt_rids` alone (only a
                // client's resubmission removes the mark), and a client
                // that joined it (`also_client`) leaves it in place too. So
                // the mark is still the client's own while it has not come;
                // a client that joined has just heard `InDoubt` and will
                // resubmit again, even if the mark was evicted meanwhile.
                let client_waits = c.also_client || self.in_doubt_rids.contains(&rid);
                self.repark_replay(rid, &c, client_waits);
                if c.also_client {
                    out.push(Action::Reply {
                        rid,
                        reply: ClientReply::InDoubt,
                        source: AnswerSource::None,
                    });
                }
                self.on_replay_outcome(now, queue_seq, rid, None, replica, out)
            }
        }
        self.release_gated(now, replica, out);
    }

    /// ADR-88 (DF2): the row of `rid` that says it executed and stands for
    /// this node, if any: one the applied log carries, or one of this
    /// node's own journal (or its `recent` outcomes) while it holds the
    /// lease. The log's row is named first: it is the one no recovery
    /// rolls back.
    pub(super) fn executed_row_stands(
        &self,
        rid: Rid,
        replica: &dyn Replica,
    ) -> Option<ExecutedRow> {
        let executed = match replica.completed_outcome(rid) {
            Ok(done) => matches!(done, Some(CompletedOutcome::Executed { .. })),
            // (The row may stand: a refusal waits, as for this node's own.)
            Err(error) => {
                tracing::warn!(?rid, %error, "the rid's outcome could not be read: a refusal waits");
                return Some(ExecutedRow::Unreadable);
            }
        };
        if executed {
            match replica.try_outcome_from_log(rid) {
                Ok(true) => return Some(ExecutedRow::Log),
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(?rid, %error, "the outcome's origin could not be read: a refusal waits");
                    return Some(ExecutedRow::Unreadable);
                }
            }
        }
        let own_journal_counts = self.lease.held.is_some() && !self.lease.lost;
        (own_journal_counts && (executed || replica.recent_outcome(rid).is_some()))
            .then_some(ExecutedRow::OwnJournal)
    }

    /// ADR-88 (DF2): this node's own op ran (or its row stands) here but
    /// the store could not record the class its answer claims
    /// ([`Self::held_unless_recorded`]). The op stays registered as one that
    /// may have run, so its next dispatch finds the row instead of running
    /// again, and asks again at the backoff; its deadline ends it in doubt
    /// as on main. Never `EIO` for a row that stands.
    pub(crate) fn own_answer_unrecorded(
        &mut self,
        now: Now,
        rid: Rid,
        out: &mut Vec<Action>,
    ) -> MutateOutcome {
        let delay = self.cfg.forward_backoff_ms.max(1);
        let timer = self.set_timer_wait(now.wait.plus(delay), Timer::ForwardBackoff(rid), out);
        if let Some(c) = self.clients.get_mut(&rid) {
            c.mark_sent();
            c.phase = Phase::Backoff;
            if let Some(t) = c.timer.replace(timer) {
                self.cancel_timer(t, out);
            }
        } else {
            self.cancel_timer(timer, out);
        }
        MutateOutcome::held(0)
    }

    /// ADR-88 (DF0): this node's own rid `rid` was decided (answered, or
    /// ended in doubt) and its op `c` leaves. A rid of another incarnation
    /// (a replay's) has no floor here. A copy of the rid may still run
    /// until the echo budget of its last forward has passed
    /// (`ClientOp::promised`, on this node's wait clock: it never
    /// over-counts), and while a batch of it may be in the inbox, so it is
    /// pinned for that long; a rid that was never sent anywhere has no copy.
    /// It is also pinned until its client has reported it: the client may have
    /// missed the answer and ask again (ADR-110).
    fn mark_decided(&mut self, now: Now, rid: Rid, c: &ClientOp, replica: &dyn Replica) {
        if rid.node != self.cfg.node_id || rid.incarnation != self.cfg.incarnation {
            return;
        }
        let pin = Pin {
            until: c.promised.filter(|until| now.wait < *until),
            inbox: !c.inbox_keys.is_empty(),
            asked: true,
        };
        self.acked.mark_answered(rid.seq, pin);
        self.journal_own_floor(now, replica);
    }

    /// ADR-88 (DF0): this node's own floor, journaled as any requester's
    /// when it is the lease holder (its own forwards reach no one).
    pub(crate) fn journal_own_floor(&mut self, now: Now, replica: &dyn Replica) {
        let (node, incarnation) = (self.cfg.node_id, self.cfg.incarnation);
        // (Cheap checks first: this runs at every decided op.)
        if self.lease.new_mutation_epoch(now, &self.cfg).is_none()
            || self
                .floor_journaled
                .get(&(node, incarnation))
                .is_some_and(|(_, at)| now.wait.since(*at) < self.settle_window_ms())
        {
            return;
        }
        let fp = self.publish_floor(now, replica);
        self.journal_floor(now, node, incarnation, fp, replica);
    }

    /// The settle window in wait-clock milliseconds (saturating).
    pub(crate) fn settle_window_ms(&self) -> i64 {
        i64::try_from(self.dl_t().settle_window).unwrap_or(i64::MAX)
    }

    /// ADR-88 (DF0): the lease holder journals `RequesterFloor` for
    /// `(node, incarnation)` when its floor or pins changed since it last
    /// did, at most once per settle window per requester, so every replica
    /// learns which rids of that incarnation are dead. Only the holder
    /// journals; a failed journal write is counted and retried at the next
    /// forward (nothing waits on the row).
    pub(crate) fn journal_floor(
        &mut self,
        now: Now,
        node: NodeId,
        incarnation: u32,
        fp: constellation_meta::FloorPins,
        replica: &dyn Replica,
    ) {
        // (A floor of 0 with no pins says nothing a replica lacks.)
        // (As the inbox ack: a row journaled while the tenure is being released,
        // after its drain, is a `Group{Root}` row nothing ships, kept as a
        // member copy for ever; hence the gate of a new mutation, not the
        // ship gate.)
        if fp.floor == 0 || self.lease.new_mutation_epoch(now, &self.cfg).is_none() {
            return;
        }
        let key = (node, incarnation);
        // The first sight of a requester only starts its window (nothing is
        // recorded as journaled): a floor journaled as soon as it is first
        // seen would be a row per requester for a state that has barely
        // changed.
        let Some((last, at)) = self.floor_journaled.get(&key) else {
            self.floor_journaled
                .insert(key, (constellation_meta::FloorPins::default(), now.wait));
            return;
        };
        if *last == fp || now.wait.since(*at) < self.settle_window_ms() {
            return;
        }
        let _class = self.journal_class_for(super::Asker::Remote);
        match replica.journal_requester_floor(node, incarnation, &fp) {
            Ok(()) => {
                self.stats.requester_floors_journaled += 1;
                self.floor_journaled.insert(key, (fp, now.wait));
            }
            Err(error) => {
                tracing::warn!(node = self.cfg.node_id, node_of = node, %error, "could not journal a requester floor");
            }
        }
    }

    /// ADR-88 (DF0): the floor and pins a forward of `rid` carries. Its
    /// receiver files them under the rid's requester incarnation
    /// (`rid.node`, `rid.incarnation`), and this node knows the floor of
    /// its own current incarnation only: a forward of any other rid (a
    /// settle of another node's rid, a replay of an earlier incarnation's
    /// row) carries none, `0` with no pins, which kills nothing and which
    /// the receiver does not record. (The other choice, naming the
    /// publisher in `DoubtFence`, would change the wire to carry a floor
    /// that no receiver of a foreign rid needs: this node's own forwards
    /// carry it.)
    fn forward_floor(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
    ) -> constellation_meta::FloorPins {
        if rid.node == self.cfg.node_id && rid.incarnation == self.cfg.incarnation {
            self.publish_floor(now, replica)
        } else {
            constellation_meta::FloorPins::default()
        }
    }

    /// ADR-88 (DF0): the floor this node publishes now, with its pins.
    pub(crate) fn publish_floor(
        &mut self,
        now: Now,
        replica: &dyn Replica,
    ) -> constellation_meta::FloorPins {
        let (node, incarnation) = (self.cfg.node_id, self.cfg.incarnation);
        let floor = self.acked.floor();
        let lo = Rid {
            node,
            incarnation,
            seq: 0,
        };
        let hi = Rid {
            node,
            incarnation,
            seq: floor,
        };
        let in_flight = self.clients.range(lo..=hi).map(|(r, _)| r.seq);
        let top = Rid {
            node,
            incarnation,
            seq: u64::MAX,
        };
        let highest = self
            .clients
            .range(lo..=top)
            .next_back()
            .map_or(0, |(r, _)| r.seq)
            .max(self.acked.high());
        let applied = replica.applied_seq().ok();
        let known = &mut self.replay_pins;
        match replica.refresh_replayable(node, incarnation, &mut known.rows) {
            Ok(()) => known.floor = floor,
            Err(error) => {
                tracing::warn!(node, %error, "the rows to replay could not be read: the floor waits");
            }
        }
        let pinned = in_flight.chain(known.rows.seqs.iter().copied());
        let fp = self
            .acked
            .publish(now.wait, pinned, applied, |seq| {
                replica.outcome_from_log(Rid {
                    node,
                    incarnation,
                    seq,
                })
            })
            .held_to(known.floor);
        self.stats.floor_lag = highest.saturating_sub(fp.floor);
        self.stats.floor_pins = fp.pinned_count();
        fp
    }

    /// [`Self::finish`] an outcome whose source is `source` (plan 43 C2a:
    /// who decided it).
    pub(crate) fn finish_as(
        &mut self,
        now: Now,
        rid: Rid,
        outcome: MutateOutcome,
        source: AnswerSource,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if let Some(c) = self.clients.get_mut(&rid) {
            c.answered_by = Some(source);
        }
        self.finish(now, rid, outcome, replica, out);
    }

    /// The source `finish` names for `outcome`, which `answered_by` says
    /// (a definitive outcome nobody named is a bug, and counts as the
    /// archive's), counted when it leaves as a sequencer's answer.
    fn answer_source(
        &mut self,
        answered_by: Option<AnswerSource>,
        outcome: &MutateOutcome,
    ) -> AnswerSource {
        let source = match answered_by {
            Some(source) => source,
            None if is_answer(outcome) => {
                debug_assert!(false, "an outcome with no source: {outcome:?}");
                AnswerSource::Sequenced(constellation_meta::RowCommit::ARCHIVE)
            }
            None => AnswerSource::None,
        };
        if let (AnswerSource::Sequenced(class), true) = (source, is_answer(outcome)) {
            self.stats.ack_classes[ack_counter(class)] += 1;
            self.stats.answers_after_lapse += u64::from(self.ack.renewed_after_lapse);
        }
        source
    }

    /// The view takes a truncate that is answered as done for done here, too
    /// (`View::end_truncate`). (Truncates only: it is a read of the store.)
    fn check_truncate_is_here(
        &mut self,
        rid: Rid,
        c: &ClientOp,
        outcome: &MutateOutcome,
        replica: &dyn Replica,
    ) {
        if !matches!(outcome, MutateOutcome::Accepted { .. })
            || !matches!(c.op, MutateOp::Setattr { size: Some(_), .. })
            || !(matches!(c.origin, Origin::Client) || c.also_client)
        {
            return;
        }
        // (Unreadable says nothing: the client's own reads fail as well.)
        if matches!(replica.effect_here(rid), Ok(false)) {
            self.stats.truncates_answered_early += 1;
            tracing::error!(
                node = self.cfg.node_id,
                ?rid,
                "a truncate is answered as done, and its record is not here"
            );
            debug_assert!(false, "a truncate answered before its record: {rid:?}");
        }
    }

    /// Deliver the op's outcome to whoever submitted it.
    pub(crate) fn finish(
        &mut self,
        now: Now,
        rid: Rid,
        outcome: MutateOutcome,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        // Plan 30 §M11: the execution itself is parked (a recall, `deps`);
        // the parked continuation finishes it, so the `Busy` that parked it,
        // like anything else that decides nothing, ends here. An answer does
        // not: a sequencer asked beside the park, or the log at the deadline,
        // decided the rid, and what the park waits for may never come (a
        // sticky generation renewed for ever). The op ends with it and its
        // unexecuted park goes first, so that nothing runs it afterwards. The
        // checks below (the row that stands, the emission gate) still decide
        // whether the answer may leave now.
        if self.dl.pending_exec.contains(&rid) {
            if !is_answer(&outcome) || !self.abort_exec_local_park(rid) {
                return;
            }
            self.stats.parked_execs_answered += 1;
        }
        // ADR-88 (DF2), the S-check at the requester's funnel: a refusal is
        // never delivered to a caller for a rid whose own journal or log
        // shows it executed. The op waits (asks again at its backoff, finds
        // the row, answers `Accepted`); counted, never expected. This node's
        // own unshipped row counts only while it holds the lease: a deposed
        // holder's rows are the ones its recovery rolls back, and the refusal
        // is then the new sequencer's journaled row (`LEASE LOST`, seed 3096
        // of `locks-late-stale-mirror+unsettled`: held until the recovery).
        let row = if is_answer(&outcome)
            && !matches!(outcome, MutateOutcome::Accepted { .. })
            && self
                .clients
                .get(&rid)
                .is_some_and(|c| matches!(c.origin, Origin::Client) || c.also_client)
        {
            self.executed_row_stands(rid, replica)
        } else {
            None
        };
        if let Some(row) = row {
            match row {
                ExecutedRow::Unreadable => self.stats.unreadable_held += 1,
                // Two deciders: the applied log says the rid executed and a
                // sequencer refused it. Ceiling 0.
                ExecutedRow::Log => {
                    self.stats.requester_answer_mismatch_log += 1;
                    tracing::error!(
                        node = self.cfg.node_id,
                        ?rid,
                        ?outcome,
                        "a refusal for a rid the log says executed: not delivered"
                    );
                }
                // A wait, not an error: a holder cut off from the lease
                // object does not know yet that a successor deposed it and
                // journaled its own refusal; its row is then the one the
                // recovery rolls back, and the answer is delivered once it
                // has (`forget_recent`). Seen as `Abandoned` for 150 to 500
                // ms in the sim's `locks-late-stale-mirror+unsettled` seeds
                // 339, 777, 815, 1533 and 1703.
                ExecutedRow::OwnJournal => {
                    self.stats.requester_answer_withheld_own_row += 1;
                    tracing::warn!(
                        node = self.cfg.node_id,
                        ?rid,
                        ?outcome,
                        "a refusal for a rid this holder's own journal ran: withheld"
                    );
                }
            }
            let _ = self.own_answer_unrecorded(now, rid, out);
            return;
        }
        // ADR-58 follow-up: the latency of a frozen-epoch settle's answer.
        if is_answer(&outcome) {
            if let Some(since) = self
                .clients
                .get_mut(&rid)
                .and_then(|c| c.frozen_since.take())
            {
                let ms = now.wait.since(since).max(0) as u64;
                let b = ((ms / 250) as usize).min(self.stats.settle_frozen_answer_ms.len() - 1);
                self.stats.settle_frozen_answer_ms[b] += 1;
            }
        }
        // The op is parked in this node's own stream (ADR-55, `Hold`): the
        // stream executes it and answers; a refusal to execute here is not
        // an answer.
        if !is_answer(&outcome)
            && self
                .dl
                .mine
                .values()
                .any(|d| d.parked.iter().any(|p| p.from == 0 && p.rid == rid))
        {
            return;
        }
        // Held for a lost dependency (`hold_for_lost_deps`): its backoff
        // timer drives it on. Or sent on to a live holder from the root's own
        // path (`local_redirect_to_live_holder`): the forward's reply does.
        if matches!(outcome, MutateOutcome::Held { .. })
            && self.clients.get(&rid).is_some_and(|c| {
                (c.phase == Phase::Backoff && c.timer.is_some())
                    || matches!(
                        c.phase,
                        Phase::Forwarded { .. } | Phase::InboxWithdraw { .. }
                    )
            })
        {
            return;
        }
        if let Some((wait, durable)) = self.rd.parked_local.remove(&rid) {
            if let Some(c) = self.clients.get(&rid) {
                let class = match c.answered_by {
                    Some(AnswerSource::Sequenced(class)) => class,
                    other => {
                        debug_assert!(false, "a parked local answer with source {other:?}");
                        constellation_meta::RowCommit::ARCHIVE
                    }
                };
                self.park_finish(now, rid, wait, durable, outcome, class);
                return;
            }
        }
        // The I1 emission gate: an answer to a client of this node resting
        // on a delegation row its group or the log does not hold is parked
        // here, whatever path brought it (`Core::emission_hold_of`); its
        // release asks the row again (`Core::park_released`).
        // (Only this node's own decision: another sequencer's answer passed
        // on, `Relayed`, rests on that node's row, judged where it left.)
        if is_answer(&outcome) {
            if let Some(c) = self.clients.get(&rid) {
                if let (Some(AnswerSource::Sequenced(class)), true) = (
                    c.answered_by,
                    matches!(c.origin, Origin::Client)
                        || matches!(c.origin, Origin::Replay { .. }) && c.also_client,
                ) {
                    // (The asker is this node's own client: the row's own rule
                    // decides whether it is committed by the remote rule, as a
                    // settle's refusal is, `Core::row_answers_remote`.)
                    match self.emission_hold_of(rid, class, false, replica) {
                        // Q-STALE-ROOT-ANSWER: a root row of this node's own
                        // journal, and no tenure to commit it: in doubt, as a
                        // deposition's abort leaves a parked `finish`.
                        Some(EmissionHold::RootRow { tenure: false, .. }) => {
                            self.stats.answers_held_root_row_no_tenure += 1;
                            self.own_answer_in_doubt(now, rid, class, true, replica, out);
                            return;
                        }
                        Some(EmissionHold::RootRow {
                            seq, tenure: true, ..
                        }) => {
                            // (Counted apart from the send gate's: an own
                            // answer a path left to this gate, as an
                            // `ack_need(position)` judged on the tip does when
                            // the tip shipped out of order and the row's own
                            // seq did not, ADR-59 A, is the backstop working,
                            // not a path that failed to decide.)
                            self.stats.answers_held_root_row_finish_holding += 1;
                            self.park_finish(
                                now,
                                rid,
                                (Default::default(), None),
                                Some(seq),
                                outcome,
                                class,
                            );
                            return;
                        }
                        // ADR-52: the lease is no longer usable on a fresh
                        // reading: the singleton's answer waits for the
                        // archive or a usable lease, in doubt if deposed.
                        Some(EmissionHold::StaleLease(seq)) => {
                            self.note_held_stale_lease(EmissionPath::Finish, rid);
                            self.park_stale_lease(now, rid, seq, outcome, class, replica, out);
                            return;
                        }
                        Some(
                            hold @ (EmissionHold::Unsettled(seq) | EmissionHold::DropPlan(seq)),
                        ) => {
                            if matches!(hold, EmissionHold::DropPlan(_)) {
                                self.note_held_drop_plan(EmissionPath::Finish, rid);
                            } else {
                                self.note_held_at_emission(EmissionPath::Finish, rid, replica);
                            }
                            self.park_finish(
                                now,
                                rid,
                                (Default::default(), None),
                                Some(seq),
                                outcome,
                                class,
                            );
                            return;
                        }
                        None => {}
                    }
                }
            }
        }
        let Some(c) = self.clients.remove(&rid) else {
            return;
        };
        // The client was told: no deposition recovery has an answer left to
        // keep for it (`own_answer_in_doubt` marked it unacked).
        if matches!(c.origin, Origin::Client) {
            self.replay.unacked.remove(&rid);
        }
        self.unmap_late_reqs(&c);
        self.inbox.forget_reroute(rid);
        self.inbox.forget_tombstones(rid);
        self.end_lock_hold(now, &c, rid, replica);
        self.log_if_slow(now, rid, &c, &format!("{outcome:?}"), replica);
        self.note_settle_done(now, &c);
        if let Some(t) = c.ask_timer {
            self.cancel_timer(t, out);
        }
        self.cancel_timer(c.deadline, out);
        if let Some(t) = c.timer {
            self.cancel_timer(t, out);
        }
        if let Some(t) = c.withdraw.and_then(|w| w.retry) {
            self.cancel_timer(t, out);
        }
        if let Some(t) = c.own_record_timer {
            self.cancel_timer(t, out);
        }
        self.inbox_forget(rid);
        if c.settle && is_answer(&outcome) && matches!(c.origin, Origin::Client) {
            if outcome == MutateOutcome::Abandoned {
                self.stats.settled_abandoned += 1;
            } else {
                self.stats.settled_late_success += 1;
            }
        }
        self.check_truncate_is_here(rid, &c, &outcome, replica);
        match c.origin {
            Origin::Client => {
                // Plan 30 §M2 GC: every completion path marks the rid
                // acked, not just the forward reply.
                self.mark_decided(now, rid, &c, replica);
                let source = self.answer_source(c.answered_by, &outcome);
                out.push(Action::Reply {
                    rid,
                    reply: ClientReply::Outcome(outcome),
                    source,
                });
            }
            Origin::Replay { queue_seq, .. } => {
                // Here a client that joined (`also_client`) hears the
                // outcome below: no resubmission follows, nothing is parked.
                // Otherwise the mark in `in_doubt_rids` (still there, see
                // `finish_in_doubt`) says the client's own resubmission has
                // yet to come.
                let client_waits = !c.also_client && self.in_doubt_rids.contains(&rid);
                self.repark_replay(rid, &c, client_waits);
                if c.also_client {
                    self.mark_decided(now, rid, &c, replica);
                    let source = self.answer_source(c.answered_by, &outcome);
                    out.push(Action::Reply {
                        rid,
                        reply: ClientReply::Outcome(outcome.clone()),
                        source,
                    });
                }
                self.on_replay_outcome(now, queue_seq, rid, Some(outcome), replica, out)
            }
        }
        self.release_gated(now, replica, out);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// ADR-88 (DF0): the floor pins what a copy may still run: a decided rid
    /// until its echo budget has passed, one with an unresolved inbox batch
    /// until its outcome is in the log, and an op the core still has; the
    /// floor itself is the contiguous prefix of what was reported.
    #[test]
    fn the_published_floor_pins_what_may_still_run() {
        let mut t = AckTracker::default();
        for seq in 1..=5 {
            t.mark_done(seq);
        }
        t.mark_done_pinned(
            6,
            Pin {
                until: Some(WaitMs(100)),
                inbox: false,
                asked: false,
            },
        );
        t.mark_done_pinned(
            7,
            Pin {
                until: None,
                inbox: true,
                asked: false,
            },
        );
        t.mark_done(9);
        let fp = t.publish(WaitMs(50), [3], None, |_| false);
        assert_eq!(
            (fp.floor, fp.pins.clone()),
            (7, vec![(3, 3), (6, 7)]),
            "{fp:?}"
        );
        // Past the budget: only the unresolved inbox pin is left.
        let fp = t.publish(WaitMs(150), [], None, |_| false);
        assert_eq!(fp.pins, vec![(7, 7)]);
        // Its outcome is in the log: nothing is pinned, and never again.
        let fp = t.publish(WaitMs(150), [], None, |seq| seq == 7);
        assert!(fp.pins.is_empty());
        let fp = t.publish(WaitMs(0), [], None, |_| false);
        assert!(fp.pins.is_empty(), "an ended pin does not come back");
        t.mark_done(8);
        assert_eq!(t.floor(), 9);
    }

    /// S2 of the ADR-88 code review (mutation m54): an inbox pin is read
    /// against the log once per applied position, not at every forward; a
    /// moved position reads it again and ends it once its outcome is there.
    #[test]
    fn an_inbox_pin_is_read_once_per_applied_position() {
        let mut t = AckTracker::default();
        t.mark_done_pinned(
            1,
            Pin {
                until: None,
                inbox: true,
                asked: false,
            },
        );
        let reads = std::cell::Cell::new(0u32);
        let unresolved = |_: u64| {
            reads.set(reads.get() + 1);
            false
        };
        for _ in 0..3 {
            let fp = t.publish(WaitMs(0), [], Some(5), unresolved);
            assert_eq!(fp.pins, vec![(1, 1)]);
        }
        assert_eq!(reads.get(), 1, "read once at position 5");
        let fp = t.publish(WaitMs(0), [], Some(5), |_| true);
        assert_eq!(fp.pins, vec![(1, 1)], "not read again at position 5");
        // A new inbox pin is read at once, the old one is not.
        t.mark_done_pinned(
            2,
            Pin {
                until: None,
                inbox: true,
                asked: false,
            },
        );
        let fp = t.publish(WaitMs(0), [], Some(5), |_| true);
        assert_eq!(fp.pins, vec![(1, 1)], "the new pin read, and resolved");
        let fp = t.publish(WaitMs(0), [], Some(6), |seq| seq == 1);
        assert!(fp.pins.is_empty(), "the log moved: read, and resolved");
    }

    #[test]
    fn ack_tracker_advances_a_contiguous_floor() {
        let mut t = AckTracker::default();
        t.mark_done(2);
        assert_eq!(t.floor(), 0);
        t.mark_done(1);
        assert_eq!(t.floor(), 2);
        t.mark_done(4);
        t.mark_done(3);
        assert_eq!(t.floor(), 4);
    }
}
