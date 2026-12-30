//! Wire messages for the P2P fast path (DESIGN.md §4, §12).
//!
//! Encoding is postcard. Gossip carries the bare signed envelope
//! ([`Signed`]); direct streams carry the bare [`Payload`] behind a
//! four-byte length prefix ([`write_payload`], [`read_payload`]). Cache
//! digests make JSON materially expensive (base64 bloom bits and hex
//! hashes), so every P2P message uses one compact format rather than
//! maintaining two codecs.
//!
//! **Gossip messages are signed by the sender's node key and verified
//! before they are acted on**: they are forwarded by third parties, so the
//! transport peer is not necessarily the author. **Direct-stream messages
//! carry no signature.** A direct connection is QUIC (TLS 1.3, raw public
//! key) whose `remote_id()` is the peer's Ed25519 key proved in the
//! handshake, so the connection's identity is the author of every frame
//! on it, and the TLS session gives integrity. A frame is never signed,
//! never relayed and never stored (docs/explanation/DECISIONS.md, the ADR on unsigned
//! direct streams). The two decoders are distinct on purpose: gossip
//! refuses a bare `Payload`, and there is no "try one, fall back to the
//! other". Direct-stream frames must never be sent as 0-RTT early data
//! (replayable). iroh's TLS config permits early data and has no switch to
//! turn it off, so constellation never calls `into_0rtt` (a clippy
//! `disallowed-methods` entry enforces it); a peer that sent early data
//! would only replay itself, and tickets are single-use.
//!
//! Nothing here is load-bearing for correctness. Every message is an
//! accelerator for something the S3 path already does on a timer, so a
//! dropped, delayed, or rejected message can only cost latency.

use anyhow::{Context, Result};
use constellation_types::LeaseBody;
use iroh::{PublicKey, SecretKey};
use serde::{Deserialize, Serialize};

/// ADR-88: `constellation_authority::DoubtFence` on the wire.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireDoubtFence {
    pub pins: Vec<(u64, u64)>,
    pub from_journal: bool,
    /// `(epoch, jseq)`.
    pub rests_on: Option<(u64, u64)>,
}

/// ALPN for direct (non-gossip) requests. Versioned so a future
/// message-set change can be negotiated rather than mis-parsed.
///
/// `5`: an epoch proposal names the epoch it knows as closed, and a member
/// asks what became of one (ADR-98, ADR-99). `4`: direct streams carry the bare `Payload` with no signature
/// ([`write_payload`]); gossip stays signed. `3`: `Payload::MutateRequest` carries `applied` (chunk
/// close-stall-followup). `2`: `Payload::MutateReply` carries
/// `own_chunks` (chunk close-stall-metered). Nodes of different versions
/// do not talk P2P (no compatibility shim): a cluster upgrades all its
/// nodes together.
pub const ALPN: &[u8] = b"constellation/5";

/// The ALPN of a peer's chunk lanes: connections that carry chunk requests
/// and pings only. Its own entry in the router and the endpoint, not one of
/// [`OLDER_ALPNS`] (those are refused by name), so the holder can allow, track
/// and cap them as what they are.
pub const BULK_ALPN: &[u8] = b"constellation/4/chunks";

/// Earlier versions of [`ALPN`]. An endpoint accepts their handshakes only
/// to refuse the connection by name (closing it with a reason naming both
/// versions), and a dial the peer refused is retried with them once, to
/// learn its version: either way both sides log the mismatch explicitly
/// (`endpoint::log_version_mismatch`), where they used to log only
/// rustls' "peer doesn't support any known protocol" every few seconds.
pub const OLDER_ALPNS: &[&[u8]] = &[
    b"constellation/4",
    b"constellation/3",
    b"constellation/2",
    b"constellation/1",
];

/// Largest accepted frame. Messages are small; the cap just stops a
/// malicious peer from making us allocate.
pub const MAX_FRAME: usize = 64 * 1024;
/// The most entries a `LockRenew` (and so its `LockRenewed`) may carry and
/// still fit [`MAX_FRAME`] at the largest values
/// (`maximum_lock_renewals_fit_a_frame`); the holders chunk their renewal
/// rounds by it (`constellation_authority::event::LOCK_RENEW_MAX_ENTRIES`).
pub const LOCK_RENEW_MAX_ENTRIES: usize = 512;
/// iroh-gossip's transport frame. Its default is only 4 KiB; every node
/// must configure this same value so a full bloom bucket is deliverable.
pub const GOSSIP_MAX_MESSAGE_SIZE: usize = 32 * 1024;
/// Conservative content budget beneath iroh-gossip's postcard protocol
/// envelope. `Signed::encode_bare` enforces this before enqueue, because
/// the gossip sender otherwise reports an oversized frame asynchronously.
pub const GOSSIP_CONTENT_LIMIT: usize = GOSSIP_MAX_MESSAGE_SIZE - 1024;
/// Largest log segment a stream frame may carry (plan 30 §M7). A shipped
/// segment is capped at 4 MiB of records; this leaves room for the
/// envelope and stops a peer from making us allocate.
/// ADR-88: the most stamps one log frame relays
/// (`constellation_authority::MAX_RELAYED_STAMPS`, which the engine checks it
/// equals); 64 of them are far inside [`MAX_FRAME`].
pub const MAX_RELAYED_STAMPS: usize = 64;
pub const MAX_LOG_SEGMENT: u64 = 64 * 1024 * 1024;
/// Conservative delta batch under [`GOSSIP_CONTENT_LIMIT`]. Raw hashes
/// cost 32 bytes each; the remaining headroom covers payload/envelope
/// tags, counters, author, and signature.
pub const MAX_GOSSIP_DELTA_ADDS: usize = 900;

/// A `ReadIndexReply`'s read-ahead delegations: `(ttl_ms, epoch, [(ino, grant id)])`.
pub type ReadAheadGrants = (u64, u64, Vec<(u64, u64)>);

/// ADR-76: `constellation_authority::Stamp` on the wire (this crate keeps
/// clear of the authority crate): the sender's node id, its clock's id and
/// its HONOUR reading.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireStamp {
    pub node: u64,
    pub clock: u64,
    pub honour: i64,
}

/// ADR-76: `constellation_authority::Echo` on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireEcho {
    pub stamp: WireStamp,
    pub elapsed_ms: u64,
    pub budget_ms: u64,
}

/// What a peer can say. Extensible on purpose: phase 5 adds cooperative
/// chunk serving over the same ALPN.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Payload {
    /// Gossiped after a segment PUT succeeds: recipients that do not
    /// follow the holder's log stream tail immediately instead of waiting
    /// for their next poll. Plan 30 §M7: a hint only — the log itself
    /// travels on direct log streams ([`Payload::LogSubscribe`]) or through
    /// S3; gossip carries membership and digests.
    SegmentPublished {
        part: String,
        seq: u64,
        epoch: u64,
    },
    /// Plan 30 §M7: subscribe to the holder's log stream from `from`.
    /// Sent directly to the holder, on a bidirectional stream that stays
    /// open: the holder answers with [`Payload::LogFrame`]s (each followed
    /// by its segment bytes) until one side lets go, or with one
    /// [`Payload::LogEnd`].
    LogSubscribe {
        part: String,
        requester: u64,
        req_id: u64,
        from: u64,
        /// ADR-88: the subscriber's stamp (`PeerMsg::LogSubscribe::stamp`).
        stamp: Option<WireStamp>,
    },
    /// Plan 30 §M7: frame `n` of subscription `req_id`. `segment` names
    /// the log sequence whose S3 object bytes (`len` of them, `blake3`
    /// hash `hash`) follow the frame on the stream; `None` is a
    /// heartbeat. `head` is the holder's highest applied-or-shipped
    /// sequence, `epoch` the epoch it holds.
    LogFrame {
        req_id: u64,
        n: u64,
        epoch: u64,
        head: u64,
        segment: Option<(u64, u64, [u8; 32])>,
        /// ADR-88: `PeerMsg::LogStream::stamp`.
        stamp: Option<WireStamp>,
        /// ADR-88: `PeerMsg::LogStream::relayed`, at most `MAX_RELAYED_STAMPS`.
        relayed: Vec<WireStamp>,
    },
    /// Plan 30 §M7: the holder ends subscription `req_id` (it stopped
    /// holding, or `refused`: it never held).
    LogEnd {
        req_id: u64,
        refused: bool,
    },
    /// GC has CAS-published `gc/condemned.json`. Writers still re-read S3;
    /// this is only a freshness nudge, never the authority.
    CondemnedPublished {
        epoch: u64,
    },
    /// "I want the lease for `part`." Sent directly to the holder.
    /// `epoch_applied`: `Some(applied)` asks for a continuation epoch's
    /// P2P-only hold transfer (nothing reaches S3 during an epoch, so the
    /// holder hands its hold only to a requester that has applied its
    /// whole log); `None` asks for the S3 handoff.
    LeaseRequest {
        part: String,
        requester: u64,
        epoch_applied: Option<u64>,
    },
    /// Holder's answer: it flushed and released, so the requester can
    /// CAS-claim now. `released: false` means it declined (still busy).
    /// `etag` / `head_seq` are optional accelerators so the requester
    /// can skip a classify GET.
    LeaseHandoff {
        part: String,
        epoch: u64,
        released: bool,
        etag: Option<String>,
        head_seq: Option<u64>,
    },
    /// Liveness for status UX only — never a safety input.
    Ping {
        node_id: u64,
    },
    /// A would-be proposer of a continuation epoch asks whether this node
    /// reaches S3: the recipient probes S3 now (one bounded lease GET,
    /// skipped when its own rounds are failing) and answers `Pong` with
    /// `s3_ok` (EC2 follow-up 3c; the epoch-member-lost fix: a stale
    /// last-success time is not evidence).
    PingS3 {
        node_id: u64,
    },
    Pong {
        node_id: u64,
        /// EC2 follow-up 3c: answering a [`Payload::PingS3`], the node's
        /// S3 probe just succeeded. A would-be proposer of a continuation
        /// epoch that hears it from a live member is not in a bucket
        /// outage, only its own S3 is gone: it does not propose. Always
        /// `false` for a plain `Ping`. Advisory only: `false` changes
        /// nothing.
        s3_ok: bool,
    },
    /// Propose a continuation epoch (DESIGN.md §5.3). Recipients persist
    /// the promise locally BEFORE replying; activation is a later
    /// [`Payload::EpochActivate`] once every member has acked.
    EpochPropose {
        epoch_id: String,
        members: Vec<u64>,
        /// Applied-seq vector at proposal time (`part` → seq).
        base: Vec<(String, u64)>,
        proposer: u64,
        /// Plan 30 §M10: the proposer's `epoch_slack`; `members` is at
        /// least `N − f` of the write-eligible roster (all of it at 0).
        epoch_slack: u32,
        /// ADR-98: an epoch that is over at the proposer, on its disk. A
        /// member may take this proposal in place of that very epoch, and
        /// of no other.
        closed: Option<EpochOver>,
    },
    /// Signed ack of an [`Payload::EpochPropose`]. The ack is only sent
    /// after the promise is durable on the member's local disk.
    EpochAck {
        epoch_id: String,
        member: u64,
        accepted: bool,
        /// Plan 30 §M10's claim resolution: the lease this member holds
        /// usably (epoch, expiry, whether the claim rule lets an epoch of
        /// these members carry it), and the highest lease epoch it knows
        /// exists.
        claim: Option<EpochClaim>,
        known: u64,
        /// ADR-118: whose lease this member sealed for a claimant, and the last
        /// body of it that it did that for.
        sealed: Vec<(u64, LeaseBody)>,
        /// ADR-98: refused because the member is in this open epoch. The
        /// proposer asks again if it has closed it.
        open: Option<EpochOpen>,
    },
    /// All members have acked: the epoch is now the authority root.
    /// Redistributed by the proposer; also gossiped so a late joiner of
    /// the message stream still activates.
    EpochActivate {
        epoch_id: String,
        members: Vec<u64>,
        base: Vec<(String, u64)>,
        /// Plan 30 §M10: the lease the epoch carries (`None`: none), and
        /// the epoch below which a member's claim is stale.
        carrier: Option<EpochCarrier>,
        stale_below: u64,
    },
    /// Plan 30 §M10: the proposer of `epoch_id` gave up on it (a member
    /// declined or did not answer) and will never activate it: a member
    /// that persisted its promise for it drops the promise (it would
    /// otherwise stay `Promised`, an open epoch, for good). Answered
    /// with `Ok`.
    EpochAbort {
        epoch_id: String,
        proposer: u64,
    },
    /// Plan 30 §M10: a would-be taker of the expired lease asks for a
    /// promise anchored to the lease key it is about to claim (plan 43 C7b:
    /// the taker's own observation of that key has run out, and the request
    /// is sent after that). Answered by [`Payload::PromiseReply`].
    PromiseRequest {
        requester: u64,
        req_id: u64,
        key: LeaseKeyWire,
    },
    /// Plan 30 §M10: whether the promise was given (`granted: false`:
    /// refused — in an open continuation epoch, retired, or running with no
    /// slack), and the answerer's slack.
    PromiseReply {
        req_id: u64,
        granted: bool,
        epoch_slack: u32,
    },
    /// Gossiped bloom of one hash-prefix bucket of this node's
    /// clean/pinned chunk cache (DESIGN.md §7). Recipients consult it
    /// locally on a miss — zero per-request messages. Caches larger
    /// than one frame are split: `bucket` / `buckets` identify the
    /// slice. A node with a small cache sends `buckets = 1`.
    CacheDigest {
        node_id: u64,
        generation: u64,
        /// Packed bloom bit vector (see [`crate::bloom`]).
        bits: Vec<u8>,
        nbits: u64,
        k: u32,
        n: u64,
        /// Index of this slice.
        bucket: u32,
        /// How many slices this sender currently uses.
        buckets: u32,
    },
    /// Add-only delta between snapshots. Removals are not sent: they
    /// raise FPR until the next [`Payload::CacheDigest`] for that
    /// bucket. `adds` may span buckets; the receiver routes each hash
    /// with the sender's `buckets` count.
    CacheDigestDelta {
        node_id: u64,
        generation: u64,
        /// Raw blake3 hashes newly inserted since the last snapshot.
        adds: Vec<[u8; 32]>,
        buckets: u32,
    },
    /// Direct request for one cached chunk. The payload is tiny; the
    /// bytes follow on the same stream (length-prefixed) if `found`.
    ChunkRequest {
        hash: [u8; 32],
    },
    ChunkResponse {
        hash: [u8; 32],
        status: ChunkStatus,
    },
    /// Plan 30 §M15: exact cache-membership heartbeat, gossiped every
    /// digest interval. A receiver whose mirror of `node_id` does not
    /// match starts a reconciliation session with it.
    CacheSummary {
        node_id: u64,
        summary: crate::reconcile::Summary,
    },
    /// Plan 30 §M15: one publish tick's exact adds and removes, chained
    /// by `seq` and by before/after root fingerprints.
    CacheSetDelta {
        node_id: u64,
        delta: crate::reconcile::Delta,
    },
    /// Plan 30 §M15: one reconciliation round, sent directly to the
    /// owner of the set being mirrored.
    ReconcileRequest {
        queries: Vec<crate::reconcile::Query>,
    },
    ReconcileReply {
        reply: crate::reconcile::Reply,
    },
    /// Non-holder asks the lease holder to validate and journal `op`
    /// (postcard-encoded `MutateOp` from constellation-meta).
    MutateRequest {
        part: String,
        requester: u64,
        req_id: u64,
        epoch_seen: u64,
        /// Postcard bytes of `constellation_meta::MutateOp`.
        op: Vec<u8>,
        /// Plan 30 §M2: this op's exactly-once identity. Stable across
        /// every retry of the same op (unlike `req_id`, a fresh
        /// per-attempt correlation id every time) — the holder keys its
        /// dedup/`recent`-outcome lookup on this, not on `req_id`. A
        /// plain `(u64, u32, u64)` here rather than importing
        /// `constellation_meta::Rid`: this crate stays free of the
        /// metadata dependency (see the module doc).
        rid: (u64, u32, u64),
        /// Plan 30 §M2 GC: the highest contiguous `rid.seq` of this
        /// requester's current incarnation whose reply it has already
        /// received. The holder drops `recent` outcomes for that
        /// requester's incarnation up to this seq — a request carries
        /// its own future GC receipt.
        acked_through: u64,
        /// Plan 30 §M11: postcard bytes of the requester's observed
        /// `constellation_meta::Position` (its causal dependencies).
        deps: Vec<u8>,
        /// The chunks a `SetManifest` op names that are still uploading
        /// on the requester (a `--write-mode back` close). The recipient
        /// enrolls them as pending uploads of its own, awaited from the
        /// requester, before it executes the op, so nothing naming them
        /// leaves it before they are in S3 (`meta::store::remote`).
        pending: Vec<[u8; 32]>,
        /// The GC round (epoch, publication time) under which the requester
        /// found the other chunks in S3 that the op adds: good for the
        /// recipient if it sees the same round as the last one and the
        /// round did not condemn them.
        proven_under: Option<(u64, i64)>,
        /// The log sequence the requester had applied when it sent this
        /// (chunk close-stall-followup): a reply whose base it covers is
        /// installed there at once, so the holder skips working out what
        /// the op's records wait for (`Core::own_chunks_for`).
        applied: u64,
        /// Plan 30 §M14 phase 2, the fencing token
        /// (`constellation_meta::locks::LockTag`): the cluster-lock grants
        /// the op was issued under, as `(minter, seq, until_ms, until_h,
        /// clock, remaining_ms)` — the grant's id, the end of the window the
        /// requester honoured it for as an absolute wall stamp and on its
        /// honour clock `clock`, and the time it had left when the op left
        /// the requester (plan 43 C7b, row 6). Empty for an op whose issuer
        /// holds no lock (one byte). The executor refuses the op once a
        /// named grant is no longer live.
        lock_tag: Vec<(u64, u64, i64, i64, u64, i64)>,
        /// Plan 43 C2: a settle of `rid` (answer its outcome, or refuse it
        /// for good), not an execution (`PeerMsg::MutateRequest::settle`).
        settle: bool,
        /// ADR-47: the generation this send was routed by (0: the lease
        /// holder) (`PeerMsg::MutateRequest::routed_gen`).
        routed_gen: u64,
        /// ADR-47: the highest generation the rid was ever sent under
        /// (`PeerMsg::MutateRequest::touched_gen`).
        touched_gen: u64,
        /// ADR-47: `PeerMsg::MutateRequest::inbox_ever`.
        inbox_ever: bool,
        /// ADR-76: `PeerMsg::MutateRequest::echo`.
        echo: Option<WireEcho>,
        /// ADR-88: `PeerMsg::MutateRequest::df`.
        df: WireDoubtFence,
    },
    /// Holder's answer: postcard-encoded `MutateOutcome`.
    MutateReply {
        req_id: u64,
        /// Postcard bytes of `constellation_meta::MutateOutcome`.
        outcome: Vec<u8>,
        /// Plan 30 M5 (§M6's first form): the log position the requester
        /// must have applied before it may install the reply's records
        /// ahead of the log — the holder's last shipped sequence when it
        /// evaluated the op — or `None` when the holder's unshipped
        /// journal already touched one of the op's keys (then only the
        /// log delivers the records, in their order).
        base: Option<u64>,
        /// Plan 30 §M6: the state the holder evaluated the op against —
        /// its shipped-through log sequence, and its unshipped journal
        /// position `(epoch, journal seq)` if it had one
        /// (`constellation_meta::Position`).
        position_seq: u64,
        position_pending: Option<(u64, u64)>,
        /// Plan 30 §M11: the position's per-stream part (`(gen, idx)`).
        position_streams: Vec<(u64, u64)>,
        /// Plan 30 §M11: the generation that executed the op (0: root).
        gen: u64,
        /// Whether the op's transaction waits for the requester's own
        /// pending chunks (`constellation_meta::OwnChunks::to_wire`: 0
        /// no, 1 yes but streamed to it past them, 2 yes and only its
        /// upload releases them), and of which inodes (`own_inos`).
        own_chunks: u8,
        own_inos: Vec<u64>,
        /// Chunk metered-own-rows: `constellation_meta::OwnRows::to_wire`
        /// of the requester's own transactions unshipped through the
        /// position (empty: not worked out).
        own_rows: Vec<u8>,
        /// Plan 43 C1-2: the answer waited for a group or the archive.
        committed: bool,
        /// ADR-55: `PeerMsg::MutateReply::non_stealable`.
        non_stealable: bool,
        /// ADR-76: `PeerMsg::MutateReply::stamp`.
        stamp: Option<WireStamp>,
    },
    /// Plan 30 §M8: a `cto=strict` reader asks the sequencer where the
    /// state of `ino` is (its record; with `dir`, its entries; with
    /// `name`, that entry and its target) — `constellation_authority`'s
    /// `PeerMsg::ReadIndex`.
    ReadIndex {
        requester: u64,
        req_id: u64,
        ino: u64,
        dir: bool,
        name: Option<String>,
        /// The read-ahead asked for besides this read (a hint only the
        /// sequencer answering for itself acts on): 0 none, 1 the
        /// directory's own read is a listing's (delegations on its first
        /// children), 2 a plain read of a child looked up as `ahead_name`
        /// in directory `ahead_dir` (delegations on that directory's next
        /// children).
        ahead: u8,
        ahead_dir: u64,
        ahead_name: String,
    },
    /// The sequencer's answer: `status` 0 = the position (and maybe a
    /// read delegation `(id, ttl_ms, epoch)`), 1 = not the holder
    /// (`holder`: whom it believes holds, 0 unknown), 2 = busy (fenced).
    /// `gen`: the generation of the delegation `holder` is the delegate
    /// of when the root names a delegate (0: the lease holder).
    ReadIndexReply {
        req_id: u64,
        status: u8,
        holder: u64,
        gen: u64,
        position_seq: u64,
        position_pending: Option<(u64, u64)>,
        grant: Option<(u64, u64, u64)>,
        position_streams: Vec<(u64, u64)>,
        /// The read-ahead delegations: `(ttl_ms, epoch, [(ino, grant id)])`,
        /// at most the sequencer's `CONSTELLATION_READ_AHEAD_GRANTS`.
        ahead: Option<ReadAheadGrants>,
    },
    /// Plan 30 §M11: a delegate streams its transactions of generation
    /// `gen` to the root (`txs`: postcard of
    /// `Vec<constellation_meta::DelegateTx>`; `leaving`: postcard of
    /// `Vec<constellation_meta::locks::Grant>`, the delegate's grants on
    /// inodes the batch takes out of its subtree; `leaving_barriers`:
    /// postcard of `Vec<(u64, i64)>`, its outwait barriers on them). One
    /// way (answered `Ok` once queued): the root acknowledges with its own
    /// [`Payload::DelegateStreamAck`], echoing `req_id` and `round`, so
    /// no stream slot waits on the root's core and no answer is lost to a
    /// request timeout.
    DelegateStream {
        from: u64,
        req_id: u64,
        gen: u64,
        /// The delegate's stream round (its incarnation and root tenure,
        /// `DelegateState::stream_round`), echoed by the acknowledgement.
        round: u64,
        txs: Vec<u8>,
        leaving: Vec<u8>,
        leaving_barriers: Vec<u8>,
        /// Plan 46 M1.2 step 10: postcard of the delegate's
        /// `constellation_meta::locks::ReleaseNote` (empty: none).
        released: Vec<u8>,
        /// ADR-88: `PeerMsg::DelegateStream::stamp`.
        stamp: Option<WireStamp>,
        /// As [`Payload::MutateRequest`]'s, for the chunks `txs` add.
        proven_under: Option<(u64, i64)>,
    },
    /// Plan 30 §M11, one way: the root holds `gen`'s stream through
    /// `through` (cumulative), or `refused` the batch `req_id`.
    /// `committed` (at most `through`): the prefix of it the root's own
    /// tenure has committed (shipped, or held by its backups).
    DelegateStreamAck {
        from: u64,
        req_id: u64,
        gen: u64,
        round: u64,
        through: u64,
        committed: u64,
        refused: bool,
        archive_bound: bool,
        /// ADR-87: the stream index the root's continuation epoch group of
        /// two or more holds through (0: none).
        committed_on_group: u64,
    },
    /// Plan 30 §M11, one way: a delegate renews its grant on `gen`; the
    /// root answers with its own [`Payload::DelegRenewed`] (`ttl_ms` 0
    /// refuses).
    DelegRenew {
        from: u64,
        req_id: u64,
        gen: u64,
        /// As [`Payload::DelegateStream::round`].
        round: u64,
        /// Phase 2b: the delegate's backup peer (0: none).
        backup: u64,
        /// Plan 30 §M14: the delegate's executed stream head for `gen`,
        /// and when it sent this (its clock, unix ms).
        stream_head: u64,
        stream_head_at: i64,
        /// No renewal of `gen` was granted to the delegate yet.
        first: bool,
        /// ADR-88: `PeerMsg::DelegRenew::stamp`.
        stamp: Option<WireStamp>,
    },
    /// Plan 30 §M11, one way: the root's answer to the renewal `req_id`.
    DelegRenewed {
        from: u64,
        req_id: u64,
        gen: u64,
        round: u64,
        ttl_ms: u64,
        /// Plan 30 §M14: postcard of the root's lock grants under the
        /// subtree (`Vec<constellation_meta::locks::Grant>`), handed over
        /// with the first renewal; empty otherwise.
        locks: Vec<u8>,
        /// Plan 30 §M14: the remaining lock grace on the subtree (ms; 0:
        /// none) — see `PeerMsg::DelegRenewed::lock_grace_ms`.
        lock_grace_ms: u64,
        /// Plan 30 §M14: postcard of the subtree's lock floor (a
        /// `constellation_meta::Position`; empty: none).
        lock_floor: Vec<u8>,
        /// Plan 30 §M14: the root's lock cut, as of `lock_cut_at` (unix
        /// ms; 0: none), postcard of a `constellation_meta::Position`, and
        /// the latest outwait barrier left under the subtree (0: none) —
        /// see `PeerMsg::DelegRenewed`.
        lock_cut_at: i64,
        lock_cut: Vec<u8>,
        lock_barrier: i64,
        /// Postcard of `Vec<(GrantId, u64)>`: what is left (ms, on the
        /// root's clock at the send) of the record of each listed grant
        /// of `locks` (empty: none) — see `PeerMsg::DelegRenewed::lock_carry`.
        lock_carry: Vec<u8>,
        /// When the root sent this answer (its clock, unix ms; 0: not said)
        /// — see `PeerMsg::DelegRenewed::sent_at`.
        sent_at: i64,
        /// See `PeerMsg::DelegRenewed::ends`.
        ends: bool,
    },
    /// Plan 46 M1.2 step 10, one way: the root asks the holder of stream
    /// `gen` to release the subtrees `dirs` (postcard of `Vec<u64>`; all of
    /// the stream's for a recall). The delegate answers in its stream: a
    /// release row, and the lock grants of the subtrees in
    /// [`Payload::DelegateStream::released`].
    ReleaseRequest {
        root: u64,
        req_id: u64,
        gen: u64,
        dirs: Vec<u8>,
        /// Why (plan 46 M1.3 step 8): 0 a recall, 1 a handover.
        why: u8,
    },
    /// Plan 30 §M11 phase 2b: a delegate's append to its backup (postcard
    /// `Vec<DelegateTx>`), and the backup's contiguous hold (or `sealed`).
    DelegBackupAppend {
        from: u64,
        req_id: u64,
        gen: u64,
        txs: Vec<u8>,
    },
    DelegBackupAck {
        req_id: u64,
        gen: u64,
        acked: u64,
        sealed: bool,
    },
    /// Plan 30 §M11 phase 2b: the root asks a delegate's backup to seal
    /// generation `gen` and hand its tail over.
    DelegSeal {
        root: u64,
        req_id: u64,
        gen: u64,
    },
    DelegSealed {
        req_id: u64,
        gen: u64,
        sealed: bool,
        txs: Vec<u8>,
        /// Plan 46 M1.2 step 7 (c3-spec D6): the previous roots the answering
        /// node itself still had to seal for `gen` (a node deposed and
        /// succeeded before its own predecessor answered): the sealing root
        /// seals them too.
        prev_roots: Vec<u64>,
    },
    /// Plan 30 §M8: the sequencer recalls read delegation `grant` on
    /// `ino`; the delegate stops honouring it, then answers
    /// [`Payload::ReadRecalled`].
    ReadRecall {
        holder: u64,
        req_id: u64,
        ino: u64,
        grant: u64,
    },
    ReadRecalled {
        req_id: u64,
    },
    /// Plan 46 M1.3 step 13: the root abandons stream `gen`: the reader stops
    /// honouring every read delegation that stream's holder granted it,
    /// refuses any later one, then answers [`Payload::ReadRecalled`].
    ///
    /// `restart`: the sender is the stream's holder, restarted, and voids
    /// what its previous process granted (ADR-46): the reader drops the
    /// held ones and fails the installs racing this message, but a later
    /// grant of the same stream is fine.
    ReadVoidGen {
        root: u64,
        req_id: u64,
        gen: u64,
        restart: bool,
    },
    /// Plan 30 §M9: the holder streams whole journal transactions to a
    /// backup (`constellation_authority`'s `PeerMsg::BackupAppend`).
    /// `txs` is postcard of `Vec<constellation_meta::BackupTx>`; `from`
    /// is the journal seq the batch starts at (the seq after what the
    /// backup last acknowledged), `through` the holder's shipped-through
    /// seq. `candidacy` names the holder's bring-up of this backup (a
    /// dismissal, [`Payload::HolderAlive`], applies to it only).
    /// `sent_ms`, `expires_ms` and `clock` are what a [`Beat`] carries: the
    /// holder's wait clock when it built the append, the end of the lease it
    /// holds at `epoch` on that clock (0: none held or unknown) and the
    /// clock's id (plan 43 C7b, row 24). Answered by [`Payload::BackupAck`].
    BackupAppend {
        holder: u64,
        req_id: u64,
        epoch: u64,
        config_version: u64,
        candidacy: u64,
        from: u64,
        txs: Vec<u8>,
        through: u64,
        sent_ms: i64,
        expires_ms: i64,
        clock: u64,
    },
    /// Plan 30 §M9: the backup holds every row through `acked`, or has
    /// `sealed` the epoch (it will never acknowledge it again).
    BackupAck {
        req_id: u64,
        epoch: u64,
        acked: u64,
        sealed: bool,
        /// Plan 43 C1-1: this append created the backup's hold (see
        /// `PeerMsg::BackupAck::fresh`).
        fresh: bool,
        /// ADR-88: `PeerMsg::BackupAck::stamp`.
        stamp: Option<WireStamp>,
    },
    /// Plan 30 §M9: pre-S3 streaming — backup-acked transactions
    /// (postcard of `Vec<BackupTx>`) evaluated against the log through
    /// `base`, for a subscriber to install ahead of the log. Answered
    /// with [`Payload::Ok`] (nothing to say).
    StreamAhead {
        from: u64,
        epoch: u64,
        base: u64,
        txs: Vec<u8>,
        /// Plan 43 C1-4: see `PeerMsg::StreamAhead::committed`.
        committed: bool,
        /// The rows of `txs` that are not committed all the same, by first seq.
        lone: Vec<u64>,
    },
    /// A reply with nothing to say.
    Ok {
        req_id: u64,
    },
    /// `from` has put `hashes` in S3: chunks it named in a forwarded
    /// manifest while they were still uploading ([`Payload::MutateRequest`]'s
    /// `pending`). The recipient acks the rows it awaits for them.
    /// Answered with [`Payload::Ok`].
    ChunksDurable {
        from: u64,
        hashes: Vec<[u8; 32]>,
        /// The condemned pointer (epoch, publication time, ETag) `from` had
        /// read before it asked S3 for or PUT any of them. `None`: it cannot
        /// say, and the recipient asks S3 itself.
        proven_under: Option<(u64, i64, Option<String>)>,
    },
    /// Gossiped RTT vector for holder-driven lease placement.
    PeerRtts {
        node_id: u64,
        /// `(peer_id, rtt_ms)` samples.
        rtts: Vec<(u64, u16)>,
    },
    /// Holder offers the lease to a better-placed writer (placement).
    LeaseOffer {
        part: String,
        epoch: u64,
    },
    // ---- Plan 30 §M14: cross-node `flock`/`fcntl` (appended: postcard
    // numbers variants by position). The authority core's `PeerMsg::Lock*`
    // one for one; a grant id travels as `(node, seq)`, a mode as
    // `exclusive`.
    /// A node asks the owning sequencer of `ino` for a lock grant.
    /// Answered by [`Payload::LockReply`].
    LockRequest {
        requester: u64,
        req_id: u64,
        ino: u64,
        exclusive: bool,
        blocking: bool,
        /// The requester's clock (unix ms) when it sent; echoed in a
        /// `LockGranted` push.
        sent: i64,
        /// The id of the clock `sent` is a reading of (the requester's
        /// `clock_id`; opaque here).
        clock: u64,
        /// The requester's node incarnation: the owner drops what an
        /// earlier one left queued.
        incarnation: u32,
        /// How long the application has been waiting for the lock (ms):
        /// the owner queues the request from there. Appended.
        waited_ms: u64,
    },
    LockReply {
        req_id: u64,
        outcome: LockOutcomeWire,
    },
    /// One way: a parked request's grant, pushed (`sent`: the requester's
    /// clock at its last send, echoed).
    LockGranted {
        from: u64,
        ino: u64,
        sent: i64,
        outcome: LockOutcomeWire,
        /// The clock id of the request (`PeerMsg::LockGranted::clock`). Last:
        /// a push without it does not decode.
        clock: u64,
    },
    /// The owner recalls `grant`; answered by [`Payload::LockRecalled`]
    /// on receipt (the release follows as [`Payload::LockReleased`]).
    LockRecall {
        owner: u64,
        req_id: u64,
        ino: u64,
        grant: (u64, u64),
    },
    LockRecalled {
        req_id: u64,
        /// `PeerMsg::LockRecalled::again`.
        again: bool,
    },
    /// One way: the holder released `grant`. `position`: what its
    /// clients had seen or been acknowledged (a postcard
    /// `constellation_meta::Position`), which the next grant carries.
    LockReleased {
        from: u64,
        ino: u64,
        grant: (u64, u64),
        position: Vec<u8>,
    },
    /// Renew grants at their owner; answered by [`Payload::LockRenewed`].
    LockRenew {
        from: u64,
        req_id: u64,
        entries: Vec<LockRenewWire>,
        /// The holder's honour reading when this left it, and the id of
        /// that clock (opaque here): the owner confirms grants it installed
        /// as copies from that send on (plan 43 C7b, row 29).
        sent_ms: i64,
        clock: u64,
    },
    LockRenewed {
        req_id: u64,
        results: Vec<(u64, (u64, u64), LockRenewResultWire)>,
    },
    /// One way: the holder's grant table mirrored to a backup (`grants`:
    /// postcard of `Vec<constellation_meta::locks::Grant>`).
    LockMirror {
        from: u64,
        ver: u64,
        grants: Vec<u8>,
        /// Postcard of every lock floor the holder knows, joined.
        floor: Vec<u8>,
        /// Plan 43 C7-F F-c (appended): the final mirror of the lease
        /// `(holder, holder_clock, holder_wait_ms, epoch)` names.
        final_for: Option<(u64, u64, i64, u64)>,
    },
    /// `getlk`: is a conflicting grant held elsewhere? Answered by
    /// [`Payload::LockTestReply`].
    LockTest {
        requester: u64,
        req_id: u64,
        ino: u64,
        exclusive: bool,
    },
    LockTestReply {
        req_id: u64,
        outcome: LockTestOutcomeWire,
    },
    /// EC2 finding 1: `requester` cannot reach S3 but must make chunks
    /// durable there before its close may publish a manifest naming them
    /// (every chunk a segment references is in S3 first). The recipient,
    /// a peer that can, fetches each of `hashes` from the requester
    /// (an ordinary [`Payload::ChunkRequest`], which the requester serves
    /// although the chunks are still dirty there), verifies it, uploads
    /// it, and answers [`Payload::ChunkHandoffReply`] once every one is
    /// in S3.
    ChunkHandoff {
        requester: u64,
        req_id: u64,
        hashes: Vec<[u8; 32]>,
    },
    /// Answer to [`Payload::ChunkHandoff`]: whether every chunk is now
    /// durable in S3.
    ChunkHandoffReply {
        req_id: u64,
        uploaded: bool,
    },
    // ---- Plan 32 Step 0.1: snapshot rows at the root-lease holder
    // (appended: postcard encodes the variant index, so a new variant
    // anywhere but the end would renumber every one after it) ----
    /// A non-holder asks the root-lease holder to execute a snapshot
    /// batch: every snapshot row write (create, delete, hold) goes
    /// through here, so taking, deleting or holding a snapshot never
    /// moves the write lease. Answered by [`Payload::SnapshotBatchReply`].
    SnapshotBatchRequest {
        requester: u64,
        req_id: u64,
        /// The batch's exactly-once identity (`constellation_meta::Rid`
        /// as a tuple, as in [`Payload::MutateRequest`]), allocated once
        /// and kept across every retry: the holder answers a duplicate
        /// from the results it kept, without executing it again.
        rid: (u64, u32, u64),
        items: Vec<SnapshotItem>,
    },
    SnapshotBatchReply {
        req_id: u64,
        outcome: SnapshotBatchOutcome,
    },
    // ---- Plan 37 §8 (37-k5a): a holder replaced on its own state dir
    // (appended, as above) ----
    /// The lease holder `holder` is about to be replaced by a successor
    /// on its own state dir (an engine-pod handoff): the same node, lease
    /// and epoch, silent while the successor starts. A backup of `holder`
    /// at `epoch` counts no silence for `for_ms` (capped by the
    /// recipient) instead of sealing the epoch after its usual budget;
    /// the successor's first append ends the hold. Answered with
    /// [`Payload::Ok`].
    BackupHold {
        holder: u64,
        epoch: u64,
        for_ms: u64,
    },
    // ---- overload-cascade: the holder's off-core liveness (appended,
    // as above) ----
    /// The lease holder's liveness, sent to its backups every backup
    /// heartbeat interval by a task of the holder's driver, off its
    /// authority core's step: a slow step (a busy or overloaded node)
    /// silences the core's own heartbeat appends, and a backup that took
    /// that for death sealed a live holder. Sent only while the core is
    /// responsive (no step running longer than
    /// `CONSTELLATION_HOLDER_STALL_MS`) and the lease unexpired.
    /// `listed: false` goes to a backup the holder dropped (its
    /// `candidacy`, as in [`Payload::BackupAppend`]): it stops watching
    /// instead of sealing a holder that dropped it. Answered with
    /// [`Payload::HolderAliveAck`]. `beat` numbers and stamps it
    /// ([`Beat`]).
    HolderAlive {
        holder: u64,
        epoch: u64,
        candidacy: u64,
        listed: bool,
        beat: Beat,
    },
    // ---- overload-cascade-2 ----
    /// The answer to [`Payload::HolderAlive`]: whether the backup's own
    /// authority driver is progressing (it is waiting for work, or its
    /// current wake-up started within a bound). The holder gives a
    /// backup that says so longer to acknowledge its appends; a backup
    /// whose process answers while its core is stuck says no, and is
    /// held to the ordinary acknowledgement timeout.
    HolderAliveAck {
        core_responsive: bool,
    },
    // ---- the off-core delegation renewal lane ----
    /// A delegate's off-core lane renews its grant on `gen` while its core
    /// is stuck: as [`Payload::DelegRenew`] without the backup and the
    /// stream head, which the lane does not know (the root extends the
    /// grant and notes nothing else). Answered by [`Payload::DelegRenewed`].
    DelegRenewOffCore {
        from: u64,
        req_id: u64,
        gen: u64,
        round: u64,
    },
    // ---- ask again (appended) ----
    /// One way: `from` no longer waits for `ino` in the modes named; the
    /// owner drops its parked waiters of `from` there.
    LockCancel {
        from: u64,
        ino: u64,
        exclusive: bool,
        shared: bool,
        /// The requester's clock: waiters last sent before it are dropped.
        upto: i64,
    },
    // ---- the root's off-core answer (plan 41 R2, appended) ----
    /// The root's answer to [`Payload::DelegRenew`] or
    /// [`Payload::DelegRenewOffCore`] `req_id`, as the RPC reply of that
    /// request (in place of [`Payload::Ok`]), made by its P2P service while
    /// its authority core was stuck in a step: a grant of `ttl_ms` on
    /// `gen`, stream round `round`, carrying no lock handoff, grace, floor,
    /// cut or barrier. The delegate honours it from its own send and only as
    /// an extension of a grant it already serves; the root's core still
    /// answers the request in full ([`Payload::DelegRenewed`]).
    DelegRenewedOffCore {
        req_id: u64,
        gen: u64,
        round: u64,
        ttl_ms: u64,
    },
    // ---- plan 43 C1-3: the tail fetch (appended, as above) ----
    /// A claimant of the lease by TTL asks a member of the old group to
    /// seal epoch `epoch` and send what it holds of it, from journal seq
    /// `from_seq` (0: the first batch); `config_version`: the version of
    /// the lease the claimant read. Answered by [`Payload::SealedTail`].
    SealTail {
        claimant: u64,
        req_id: u64,
        epoch: u64,
        config_version: u64,
        from_seq: u64,
        /// The renewal key of the lease the claimant read.
        key: LeaseKeyWire,
        /// ADR-51: a kept fetch (the claimant collects the committed rows
        /// the member kept of the hold streams of tenure `tenure`).
        kept: bool,
        /// ADR-51: the tenure `(holder, lease epoch)` a kept fetch is for.
        tenure: (u64, u64),
        /// ADR-51: the claimant held the epoch's hold of this tenure and
        /// closed it: no hold of the tenure stands anywhere, so a member's
        /// open epoch is no refusal of the seal.
        closed_hold: bool,
    },
    /// The member's answer: `txs` is postcard of `Vec<BackupTx>` (a batch
    /// of `backup_batch_rows`; `next`: ask again from there), `through`
    /// the last journal seq of its contiguous hold; `held: false`: it
    /// holds no tail of the epoch; `empty` (with `held: false`): it holds
    /// no row of the epoch at all, provably (plan 46 M0.3 G; never the
    /// default answer of a node that cannot ask its core).
    SealedTail {
        req_id: u64,
        epoch: u64,
        held: bool,
        empty: bool,
        txs: Vec<u8>,
        through: u64,
        next: Option<u64>,
        /// ADR-51: the member sets of the epochs this node belonged to that
        /// carried the tenure (a kept request's answer).
        members: Vec<Vec<u64>>,
        /// ADR-51: the streams `(epoch, source)` this node sealed.
        sealed: Vec<(u64, u64)>,
        /// ADR-51: why a kept request was refused (0: not refused; 1: the
        /// member's own epoch carries the tenure; 2: the claimant's key is
        /// older than a renewal the member saw).
        refused: u8,
        /// The member lost rows of the tail it stored as the backup: its answer to a
        /// kept request ends below them, and a plain request is refused. The first
        /// number it lacks.
        short: Option<u64>,
        /// The first number of each of `txs` that this node stored above that one, and
        /// has in no other copy: they count only if another answer has what it lost.
        loose: Vec<u64>,
    },
    /// Plan 46 M1.4 step 1: an epoch member tells the hold owner it holds
    /// the owner's journal of `epoch` through `through` (its store
    /// transaction committed). Cumulative; `from` is the member. Answered
    /// with [`Payload::Ok`] (nothing to say).
    StreamAheadAck {
        from: u64,
        epoch: u64,
        through: u64,
    },
    /// Plan 47 P3: "send me your deltas after `after_seq`" (the first
    /// repair step, before a reconciliation session), sent directly to
    /// the owner of the set being mirrored.
    ReplayRequest {
        incarnation: u64,
        after_seq: u64,
    },
    ReplayReply {
        reply: crate::reconcile::ReplayReply,
    },
    /// ADR-51: an epoch member refuses the hold owner's `StreamAhead`
    /// batches of `epoch`: it sealed the stream for a claimant (`sealed`),
    /// installs nothing more of it and acknowledges nothing. One-way.
    StreamAheadRefused {
        from: u64,
        epoch: u64,
        sealed: bool,
    },
    /// A node whose lease release is in doubt asks the peer to read the
    /// lease object for it. The peer issues a fresh read after this request
    /// arrives and answers [`Payload::LeaseProbeReply`].
    LeaseProbe {
        requester: u64,
        req_id: u64,
    },
    /// What the peer's fresh read of the lease object returned.
    LeaseProbeReply {
        req_id: u64,
        read: LeaseReadWire,
    },
    /// ReleaseCut round 8, one way: the root took generation `gen` on
    /// (it inherited it from a predecessor tenure) and now takes the
    /// delegate's stream: the delegate starts a new stream round at once
    /// instead of waiting out a refusal back-off.
    DelegateStreamResume {
        from: u64,
        gen: u64,
    },
    /// FX-5, the answer to a [`Payload::LeaseRequest`] that asked for a
    /// continuation epoch's hold transfer (`epoch_applied: Some`): transfer
    /// `n` of the epoch hold of the carried lease `(key_node, key_epoch,
    /// key_expires_unix_ms)`. `reoffer`: the giver's record answered a later
    /// request for a transfer it already gave (stats and logs only; the
    /// taker's guard is the same). Appended.
    EpochHoldOffer {
        part: String,
        key_node: u64,
        key_epoch: u64,
        key_expires_unix_ms: i64,
        n: u32,
        reoffer: bool,
    },
    /// FX-5, one way: the sender gave the epoch hold of the carried lease
    /// as transfer `n` to the receiver and holds nothing; the receiver asks
    /// for it again if it has not taken `n` (`from`: the sender). Appended.
    EpochHoldNudge {
        from: u64,
        key_node: u64,
        key_epoch: u64,
        key_expires_unix_ms: i64,
        n: u32,
    },
    // (Last: the variants before them, gossip and chunk requests among them,
    // keep their encoding.)
    /// ADR-99: a member that acked `epoch_id` and has heard neither its
    /// activation nor its abort asks another member. `retired`: its
    /// proposer has left the roster. Answered with
    /// [`Payload::EpochVerdict`].
    EpochQuery {
        epoch_id: String,
        retired: bool,
    },
    EpochVerdict {
        epoch_id: String,
        verdict: EpochVerdict,
    },
    /// ADR-163: the request was for another node, and nothing was done with it. The one that
    /// asked gets an error, as for a node that cannot be reached ([`answer`]).
    NotThisNode,
}

/// A peer's read of the lease object on the wire
/// ([`Payload::LeaseProbeReply`]): the object as its serde JSON bytes (the
/// net crate does not know the lease type).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum LeaseReadWire {
    /// The read failed.
    Failed,
    /// No lease object.
    Absent,
    /// The lease body, JSON.
    Object(Vec<u8>),
}

/// A lease's renewal key on the wire (`replicix_objcas::RenewalKey`):
/// what a taker asks a promise for, and what the promise names.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseKeyWire {
    pub holder: u64,
    pub epoch: u64,
    pub holder_clock: u64,
    pub holder_wait_ms: i64,
    pub released: bool,
}

/// One beat of the holder's off-core heartbeat ([`Payload::HolderAlive`]):
/// `seq` numbers the beats (one per interval, from 1, per process),
/// `sent_ms` is the holder's **wait** clock when it sent this one
/// (`ProtocolClock::wait`) and `clock` the id of that clock
/// (`ProtocolClock::id`: a restarted holder is a new process with a new
/// clock). A watcher tells from `seq` and `sent_ms` whether beats it
/// heard late were sent on time (held up on the way, or by its own runtime)
/// or late (the holder's process itself was held up), and lengthens its
/// silence window while either has happened lately.
///
/// `sent_ms`, `expires_ms` and `guard_ms` are readings of one clock of the
/// holder, `clock`: a difference of two of them is a duration measured on
/// the holder, with no offset in it. They let the watcher place the lease's
/// end on its own wait clock, the end named plus the least `arrival - sent`
/// lately (`Core::known_end`), which is how the seal watch knows that the
/// lease ran out (plan 43 C7b, row 24: no wall expiry crosses nodes), and,
/// once it has taken the lease over, place the end of what the holder's
/// grants could still be honoured on its own clock (`Core::beat_cap`): a
/// difference on the holder's clock added to the beat's arrival stamp on the
/// watcher's. The
/// holder's wait clock ignores a wall step in both directions and never
/// over-counts real time, so that difference never under-estimates the time
/// left (a forward step moves the holder's honour clock, which is right for
/// what it honours and wrong here: its grantees' clocks did not step).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Beat {
    pub seq: u64,
    /// The holder's wait clock at send.
    pub sent_ms: i64,
    /// What the holder waits out that its lease does not cap (its takeover
    /// floor, its lock and read quarantines, its subtree graces), as the
    /// latest instant on the same wait clock at which grants it protects
    /// may still be honoured. 0: none; `i64::MAX`: unknown (its takeover
    /// gate is pending).
    pub guard_ms: i64,
    /// The end of the lease the holder holds, on the same wait clock
    /// (`Lease::holder_wait_ms` of the lease it holds; 0: none).
    pub expires_ms: i64,
    /// `ProtocolClock::id` of the clock `sent_ms`, `guard_ms` and
    /// `expires_ms` are on.
    pub clock: u64,
}

/// Plan 30 §M14: `constellation_authority::LockOutcome` on the wire.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum LockOutcomeWire {
    Granted {
        grant: (u64, u64),
        exclusive: bool,
        ttl_ms: u64,
        position_seq: u64,
        position_pending: Option<(u64, u64)>,
        position_streams: Vec<(u64, u64)>,
    },
    Waiting {
        retry_ms: u64,
        grace: bool,
    },
    WouldBlock,
    /// `gen`: the generation of the delegation `owner` is the delegate of
    /// (0: the lease holder).
    NotOwner {
        owner: u64,
        gen: u64,
    },
    Busy,
}

/// Plan 30 §M14: one `constellation_authority::LockRenewEntry`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LockRenewWire {
    pub ino: u64,
    pub grant: (u64, u64),
    pub exclusive: bool,
    /// Plan 43 C7-F F-c: a late renewal (appended).
    pub late: bool,
    /// ADR-86: a rotation (re-affirm under a new id; appended).
    pub rotate: bool,
}

/// Plan 30 §M14: `constellation_authority::LockRenewResult` on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LockRenewResultWire {
    /// `id`/`exclusive`: the grant the owner holds for the node (a newer
    /// one than asked about when its reply was lost).
    Ok {
        ttl_ms: u64,
        recalled: bool,
        id: (u64, u64),
        exclusive: bool,
    },
    Lost,
    /// `gen`: the generation of the delegation `owner` is the delegate of
    /// (0: the lease holder).
    NotOwner {
        owner: u64,
        gen: u64,
    },
}

/// Plan 30 §M14: `constellation_authority::LockTestOutcome` on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LockTestOutcomeWire {
    Free,
    Held { node: u64, exclusive: bool },
    NotOwner { owner: u64 },
}

/// Plan 30 §M10: a member's lease claim in an [`Payload::EpochAck`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct EpochClaim {
    pub body: LeaseBody,
    pub expires_unix_ms: i64,
    pub may_carry: bool,
}

/// ADR-98: an epoch that is over at the node that names it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EpochOver {
    pub epoch_id: String,
    /// It was activated once, and carried this lease tenure (holder, lease
    /// epoch). `None`: it was never activated.
    pub activated: Option<Option<(u64, u64)>>,
}

/// ADR-98: the open epoch a member declines a proposal for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EpochOpen {
    pub epoch_id: String,
    /// The member has heard its activation.
    pub active: bool,
}

/// ADR-99: what a member knows of an epoch it is asked about.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EpochVerdict {
    /// Activated and still open here: the activation.
    Active {
        members: Vec<u64>,
        base: Vec<(String, u64)>,
        carrier: Option<EpochCarrier>,
        stale_below: u64,
    },
    /// Activated once and over.
    Over { carrier: Option<(u64, u64)> },
    /// Never activated, and it never will be.
    Never,
    /// This member has heard no activation. `barred`: and takes none any
    /// more, only another member's word that the epoch is active.
    Unheard { barred: bool },
    /// Its record cannot be read, or its proposer still collects acks.
    Unknown,
    /// The proposer's own word: it has no record of an epoch it proposed,
    /// so it lost its store. It activates it no more, and cannot tell
    /// whether it ever did.
    Forgotten,
}

/// Plan 30 §M10: the lease a continuation epoch carries, as its holder
/// read it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct EpochCarrier {
    pub node: u64,
    pub epoch: u64,
    pub expires_unix_ms: i64,
}

/// Why a holder did not serve a requested chunk. The requester needs
/// the distinction to account precisely: `Absent` for a chunk it was
/// told the holder has is a false-positive peer fetch; a chunk the
/// holder dropped moments ago is only a propagation race.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChunkDecline {
    /// Serving budget exhausted, cooperative cache off, or a local read
    /// error: nothing to learn about membership.
    Busy,
    /// The holder does not have it and has not dropped it recently.
    Absent,
    /// The holder dropped it (evicted, or it became dirty) within its
    /// recent-removal window, so a requester's view may not have caught
    /// up yet.
    RecentlyRemoved,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChunkStatus {
    /// The chunk body follows on the stream.
    Found,
    Declined(ChunkDecline),
}

/// Bytes a [`Signed`] envelope adds around a payload's postcard body:
/// author key, 64-byte signature and their length prefixes. Gossip only:
/// direct streams are unsigned (see [`stream_wire_len`]).
pub const SIGNED_ENVELOPE: usize = 32 + 1 + 64 + 3;

/// Approximate on-the-wire size of `payload` once signed for gossip, for
/// the digest-plane byte counters. Exact postcard body plus the fixed
/// envelope; gossip fan-out and QUIC framing are not included.
pub fn gossip_wire_len(payload: &Payload) -> usize {
    postcard::to_allocvec(payload).map(|v| v.len()).unwrap_or(0) + SIGNED_ENVELOPE
}

/// Size of `payload` as one direct-stream frame: postcard body plus the
/// four-byte length prefix ([`write_payload`]). (A request's number is not counted.)
pub fn stream_wire_len(payload: &Payload) -> usize {
    postcard::to_allocvec(payload).map(|v| v.len()).unwrap_or(0) + 4
}

/// A payload plus its author and signature.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Signed {
    /// Author's raw public key (also the iroh endpoint id).
    pub from: [u8; 32],
    /// Ed25519 signature over `body`.
    sig: Vec<u8>,
    /// Exact postcard bytes that were signed.
    body: Vec<u8>,
}

impl Signed {
    pub fn new(key: &SecretKey, payload: &Payload) -> Result<Self> {
        let body = postcard::to_allocvec(payload)?;
        let sig = key.sign(&body);
        Ok(Self {
            from: *key.public().as_bytes(),
            sig: sig.to_bytes().to_vec(),
            body,
        })
    }

    /// Verify the signature and return the payload. The author is
    /// [`Signed::from`]; the caller still has to decide whether that
    /// key is allowed (see [`crate::allowlist`]).
    pub fn verify(&self) -> Result<(PublicKey, Payload)> {
        let key = PublicKey::from_bytes(&self.from)?;
        let sig: [u8; 64] = self
            .sig
            .as_slice()
            .try_into()
            .context("signature must be 64 bytes")?;
        key.verify(&self.body, &iroh::Signature::from_bytes(&sig))
            .context("bad signature on peer message")?;
        Ok((key, postcard::from_bytes(&self.body)?))
    }

    /// Bare postcard envelope, the gossip content.
    pub fn encode_bare(&self) -> Result<Vec<u8>> {
        Ok(postcard::to_allocvec(self)?)
    }

    /// Decode exactly one bare message. Trailing bytes and a signature
    /// that is not Ed25519-sized are refused: `postcard::from_bytes`
    /// ignores trailing input, which let a length-prefixed frame decode
    /// as a bare message whenever the prefix happened to parse (about 1
    /// in 20 random keys) — the silent framing mismatch
    /// `stream_framing_and_bare_encoding_are_distinct` exists to catch.
    pub fn decode(frame: &[u8]) -> Result<Self> {
        let (signed, rest): (Signed, _) = postcard::take_from_bytes(frame)?;
        anyhow::ensure!(
            rest.is_empty(),
            "{} trailing bytes after a message",
            rest.len()
        );
        anyhow::ensure!(signed.sig.len() == 64, "signature must be 64 bytes");
        Ok(signed)
    }
}

/// Encode `payload` as one direct-stream frame: 4-byte big-endian length,
/// then the postcard body. No signature: the connection's identity is the
/// author (module docs).
pub fn encode_payload(payload: &Payload) -> Result<Vec<u8>> {
    frame(payload)
}

fn frame<T: Serialize>(message: &T) -> Result<Vec<u8>> {
    let body = postcard::to_allocvec(message)?;
    anyhow::ensure!(body.len() <= MAX_FRAME, "message too large: {}", body.len());
    let mut out = Vec::with_capacity(4 + body.len());
    out.extend_from_slice(&(body.len() as u32).to_be_bytes());
    out.extend_from_slice(&body);
    Ok(out)
}

/// Write one unsigned length-prefixed frame in a single `write_all`, then
/// flush.
pub async fn write_payload<W>(w: &mut W, payload: &Payload) -> Result<()>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    use tokio::io::AsyncWriteExt;
    w.write_all(&encode_payload(payload)?).await?;
    w.flush().await?;
    Ok(())
}

/// Begins the first frame of a direct stream. No [`Payload`] begins like this (its kind
/// would be 127 or more), so a node of a version without the number and one with it read
/// nothing in each other's requests, instead of another request.
const REQUEST_MARK: u8 = 0xff;

/// Write the first frame of a direct stream: `payload`, for the node `to`. `None`:
/// for whichever node has the key that was dialled.
///
/// Two registry records can carry one key (a node that came back with a new data folder
/// beside its dead predecessor), so the key alone does not say which node answers.
pub async fn write_request<W>(w: &mut W, to: Option<u64>, payload: &Payload) -> Result<()>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    use tokio::io::AsyncWriteExt;
    w.write_all(&frame(&(REQUEST_MARK, to, payload))?).await?;
    w.flush().await?;
    Ok(())
}

/// Read what [`write_request`] wrote, on node `me`. `None`: it is for another node, and
/// [`Payload::NotThisNode`] is all it may get: whoever sent it would count any other answer
/// as that node's.
pub async fn read_request<R>(r: &mut R, me: u64) -> Result<Option<Payload>>
where
    R: tokio::io::AsyncRead + Unpin,
{
    let body = read_frame(r).await?;
    let request = body.strip_prefix(&[REQUEST_MARK]).map(decode);
    let (to, payload): (Option<u64>, Payload) = match request {
        Some(Ok(request)) => request,
        other => {
            warn_other_version();
            return Err(match other {
                Some(Err(e)) => e.context("a request that cannot be read"),
                _ => anyhow::anyhow!("not the beginning of a request"),
            });
        }
    };
    Ok(to.is_none_or(|to| to == me).then_some(payload))
}

/// Said once a minute: such a peer goes on asking.
fn warn_other_version() {
    static SAID: std::sync::Mutex<Option<std::time::Instant>> = std::sync::Mutex::new(None);
    let mut said = SAID.lock().unwrap();
    if said.is_none_or(|at| at.elapsed() >= std::time::Duration::from_secs(60)) {
        *said = Some(std::time::Instant::now());
        tracing::warn!(
            "a peer sent a request that this node cannot read: does it run another version? \
             All nodes of a filesystem have to run the same one"
        );
    }
}

/// What a request got: an error if the node with the dialled key is not the one it was for.
/// (Not an error of the connection, which that node goes on using.)
pub fn answer(reply: Payload) -> Result<Payload> {
    anyhow::ensure!(
        !matches!(reply, Payload::NotThisNode),
        "another node has this node's P2P key now"
    );
    Ok(reply)
}

/// Decode exactly one [`Payload`]. Trailing bytes are refused:
/// `postcard::from_bytes` ignores trailing input, which would let a frame
/// with a different framing decode as a payload whenever its prefix
/// happened to parse (see `Signed::decode`).
pub fn decode_payload(body: &[u8]) -> Result<Payload> {
    decode(body)
}

fn decode<'a, T: Deserialize<'a>>(body: &'a [u8]) -> Result<T> {
    let (message, rest): (T, _) = postcard::take_from_bytes(body)?;
    anyhow::ensure!(
        rest.is_empty(),
        "{} trailing bytes after a message",
        rest.len()
    );
    Ok(message)
}

/// Read one unsigned length-prefixed frame. The length is checked against
/// [`MAX_FRAME`] before anything is allocated.
pub async fn read_payload<R>(r: &mut R) -> Result<Payload>
where
    R: tokio::io::AsyncRead + Unpin,
{
    decode_payload(&read_frame(r).await?)
}

async fn read_frame<R>(r: &mut R) -> Result<Vec<u8>>
where
    R: tokio::io::AsyncRead + Unpin,
{
    use tokio::io::AsyncReadExt;
    let mut len = [0u8; 4];
    r.read_exact(&mut len).await?;
    let len = u32::from_be_bytes(len) as usize;
    anyhow::ensure!(len <= MAX_FRAME, "peer announced a {len}-byte frame");
    let mut buf = vec![0u8; len];
    r.read_exact(&mut buf).await?;
    Ok(buf)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> SecretKey {
        SecretKey::generate()
    }

    /// One payload or more of every kind, with fields of different sizes.
    fn payloads_of_every_kind() -> Vec<(u8, Payload)> {
        let mut found = Vec::new();
        for kind in 0..127u8 {
            // (Bytes that decode are found by trying; small ones make short strings.)
            let mut seed = u64::from(kind) + 1;
            for limit in [1, 2, 3, 4, 128] {
                for _ in 0..200 {
                    let mut body = vec![kind];
                    body.extend((0..400).map(|_| {
                        seed ^= seed << 13;
                        seed ^= seed >> 7;
                        seed ^= seed << 17;
                        (seed >> 32) as u8 % limit
                    }));
                    if let Ok((payload, _)) = postcard::take_from_bytes::<Payload>(&body) {
                        found.push((kind, payload));
                        break;
                    }
                }
            }
        }
        found
    }

    /// Nodes with and without the number in a request, both ways (the bytes of a payload
    /// alone are the request without it).
    #[tokio::test]
    async fn no_request_is_read_as_another_by_a_node_of_another_version() {
        let payloads = payloads_of_every_kind();
        let kinds: std::collections::BTreeSet<u8> = payloads.iter().map(|(k, _)| *k).collect();
        let last = postcard::to_allocvec(&Payload::NotThisNode).unwrap()[0];
        assert_eq!(
            kinds.into_iter().collect::<Vec<_>>(),
            (0..=last).collect::<Vec<_>>()
        );
        let mut all = blake3::Hasher::new();
        for (kind, payload) in &payloads {
            let without = encode_payload(payload).unwrap();
            assert_eq!(without[4], *kind);
            if *kind != last {
                all.update(&without);
            }
            let read = read_request(&mut &without[..], 3).await;
            assert!(read.is_err(), "read as {read:?}: {payload:?}");
            for to in [
                None,
                Some(0),
                Some(1),
                Some(3),
                Some(127),
                Some(300),
                Some(u64::MAX),
            ] {
                let mut with = Vec::new();
                write_request(&mut with, to, payload).await.unwrap();
                let read = decode_payload(&with[4..]);
                assert!(read.is_err(), "read as {read:?}: {payload:?}");
            }
        }
        println!("{} payloads, {}", payloads.len(), all.finalize());
    }

    #[tokio::test]
    async fn a_request_is_read_only_by_the_node_it_is_for() {
        let ping = Payload::Ping { node_id: 1 };
        for (to, read) in [(None, true), (Some(3), true), (Some(2), false)] {
            let mut frame = Vec::new();
            write_request(&mut frame, to, &ping).await.unwrap();
            let got = read_request(&mut &frame[..], 3).await.unwrap();
            assert_eq!(got, read.then(|| ping.clone()), "{to:?}");
        }
    }

    #[test]
    fn sign_verify_roundtrip() {
        let k = key();
        let payload = Payload::SegmentPublished {
            part: "p0".into(),
            seq: 7,
            epoch: 3,
        };
        let signed = Signed::new(&k, &payload).unwrap();
        let (author, got) = signed.verify().unwrap();
        assert_eq!(author, k.public());
        assert_eq!(got, payload);
    }

    /// A tampered body must not verify: gossip is forwarded by third
    /// parties, so the transport peer is not necessarily the author.
    #[test]
    fn tampered_body_is_rejected() {
        let k = key();
        let mut signed = Signed::new(
            &k,
            &Payload::LeaseRequest {
                part: "p0".into(),
                requester: 1,
                epoch_applied: None,
            },
        )
        .unwrap();
        signed.body[0] ^= 1;
        assert!(signed.verify().is_err(), "modified body must not verify");
    }

    /// Re-signing someone else's payload under our own key changes the
    /// author, so a relay cannot impersonate the original sender.
    #[test]
    fn signature_from_another_key_is_rejected() {
        let (a, b) = (key(), key());
        let payload = Payload::Ping { node_id: 1 };
        let real = Signed::new(&a, &payload).unwrap();
        let forged = Signed {
            from: *b.public().as_bytes(),
            ..real
        };
        assert!(forged.verify().is_err(), "author/signature mismatch");
    }

    #[test]
    fn frame_roundtrip_over_a_duplex() {
        let msg = Payload::Pong {
            node_id: 42,
            s3_ok: true,
        };
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let (mut a, mut b) = tokio::io::duplex(4096);
            write_payload(&mut a, &msg).await.unwrap();
            assert_eq!(read_payload(&mut b).await.unwrap(), msg);
        });
    }

    /// A stream frame is the length prefix plus the bare postcard payload
    /// and nothing else: no author, no signature.
    #[test]
    fn a_stream_frame_is_the_prefix_and_the_bare_payload() {
        let payload = Payload::SegmentPublished {
            part: "p0".into(),
            seq: 3,
            epoch: 1,
        };
        let frame = encode_payload(&payload).unwrap();
        let body = postcard::to_allocvec(&payload).unwrap();
        assert_eq!(frame.len(), stream_wire_len(&payload));
        assert_eq!(frame.len(), body.len() + 4);
        assert_eq!(&frame[..4], &(body.len() as u32).to_be_bytes());
        assert_eq!(&frame[4..], &body[..]);
    }

    /// Trailing bytes after a payload are refused, as `Signed::decode`
    /// refuses them.
    #[test]
    fn a_payload_with_trailing_bytes_is_refused() {
        let payload = Payload::Ping { node_id: 1 };
        let mut body = postcard::to_allocvec(&payload).unwrap();
        assert_eq!(decode_payload(&body).unwrap(), payload);
        body.push(0);
        assert!(decode_payload(&body).is_err());
        let mut frame = (body.len() as u32).to_be_bytes().to_vec();
        frame.extend_from_slice(&body);
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        rt.block_on(async {
            assert!(read_payload(&mut &frame[..]).await.is_err());
        });
    }

    /// A pushed lock answer without the clock id of its request does not
    /// decode, and one with it does not at a node that does not know the
    /// field: neither installs a grant whose process nobody named. (All nodes
    /// are stopped for the upgrade; this holds the encodings apart.)
    #[test]
    fn a_pushed_lock_answer_without_its_clock_is_refused_both_ways() {
        let push = Payload::LockGranted {
            from: 1,
            ino: 42,
            sent: 5,
            outcome: LockOutcomeWire::WouldBlock,
            clock: 7,
        };
        let new = postcard::to_allocvec(&push).unwrap();
        assert_eq!(decode_payload(&new).unwrap(), push);
        // What a node without the field sends: the same, one byte shorter.
        let old = &new[..new.len() - 1];
        assert!(decode_payload(old).is_err());
        // What such a node reads of ours: its fields, and a byte too many,
        // which `decode_payload` refuses in any version
        // (`a_payload_with_trailing_bytes_is_refused`).
        assert_eq!(new[old.len()], 7);
    }

    /// The announced length is checked against `MAX_FRAME` before the
    /// buffer is allocated: the reader refuses without the body existing.
    #[test]
    fn an_oversized_announced_length_is_refused_before_allocating() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        rt.block_on(async {
            // Only the 4-byte prefix is present: an attempt to read the
            // body would fail with EOF, not with the length error.
            for len in [(MAX_FRAME + 1) as u32, u32::MAX] {
                let frame = len.to_be_bytes();
                let err = read_payload(&mut &frame[..]).await.unwrap_err();
                assert!(err.to_string().contains("-byte frame"), "{err}");
            }
        });
    }

    /// Gossip has no unsigned fallback: a bare `Payload`, and a stream
    /// frame's bytes, are not accepted as gossip content, and a tampered
    /// `Signed` fails verification. The two decoders stay distinct.
    #[test]
    fn gossip_refuses_a_bare_payload_a_stream_frame_and_a_tampered_envelope() {
        let k = key();
        let payload = Payload::SegmentPublished {
            part: "p0".into(),
            seq: 3,
            epoch: 1,
        };
        let accept = |bytes: &[u8]| Signed::decode(bytes).and_then(|s| s.verify());
        let bare = postcard::to_allocvec(&payload).unwrap();
        assert!(accept(&bare).is_err(), "a bare payload is not gossip");
        let frame = encode_payload(&payload).unwrap();
        assert!(accept(&frame).is_err(), "a stream frame is not gossip");
        // The signed envelope is not a stream frame either.
        let signed = Signed::new(&k, &payload).unwrap();
        let wire = signed.encode_bare().unwrap();
        assert_eq!(accept(&wire).unwrap().1, payload);
        assert!(decode_payload(&wire).is_err());
        // A tampered envelope decodes but does not verify.
        let mut tampered = signed.clone();
        tampered.body[0] ^= 1;
        let wire = tampered.encode_bare().unwrap();
        assert!(accept(&wire).is_err(), "a tampered envelope");
    }

    /// The off-core delegation renewal message is the last variant of
    /// [`Payload`] (postcard encodes the variant index: the others keep
    /// theirs, and a binary without it fails to decode it rather than
    /// reading another message).
    #[test]
    fn the_off_core_renewal_message_is_appended_after_every_other_variant() {
        let tag = |payload: &Payload| postcard::to_allocvec(payload).unwrap()[0];
        let ack = tag(&Payload::HolderAliveAck {
            core_responsive: true,
        });
        let off_core = tag(&Payload::DelegRenewOffCore {
            from: 1,
            req_id: 2,
            gen: 3,
            round: 4,
        });
        assert!(ack < 0x80 && off_core < 0x80, "one-byte variant indices");
        assert_eq!(off_core, ack + 1);
        let payload = Payload::DelegRenewOffCore {
            from: 2,
            req_id: 9,
            gen: 7,
            round: 1,
        };
        let k = key();
        let signed = Signed::new(&k, &payload).unwrap();
        assert_eq!(signed.verify().unwrap().1, payload);
    }

    /// The root's off-core answer (plan 41 R2) is appended after every other
    /// variant: the others keep their postcard variant indices, and a binary
    /// without it fails to decode it rather than reading another message.
    #[test]
    fn the_root_off_core_answer_is_appended_after_every_other_variant() {
        let tag = |payload: &Payload| postcard::to_allocvec(payload).unwrap()[0];
        let last_before = tag(&Payload::LockCancel {
            from: 1,
            ino: 2,
            exclusive: true,
            shared: false,
            upto: 3,
        });
        let answer = Payload::DelegRenewedOffCore {
            req_id: 9,
            gen: 7,
            round: 1,
            ttl_ms: 5_000,
        };
        assert!(
            last_before < 0x80 && tag(&answer) < 0x80,
            "one-byte variant indices"
        );
        assert_eq!(tag(&answer), last_before + 1);
        let k = key();
        let signed = Signed::new(&k, &answer).unwrap();
        assert_eq!(signed.verify().unwrap().1, answer);
    }

    /// Plan 32 Step 0.1: the snapshot batch variants are appended after
    /// every existing one (postcard encodes the variant index, so the
    /// earlier variants keep theirs), and both round-trip a signature.
    #[test]
    fn snapshot_batch_variants_are_appended_and_round_trip() {
        let tag = |payload: &Payload| postcard::to_allocvec(payload).unwrap()[0];
        let last_before = tag(&Payload::ChunkHandoffReply {
            req_id: 0,
            uploaded: false,
        });
        let request = Payload::SnapshotBatchRequest {
            requester: 2,
            req_id: 9,
            rid: (2, u32::MAX, 1 << 32 | 7),
            items: vec![
                SnapshotItem::Create {
                    path: "/vol".into(),
                    name: "auto-20260928T1405Z".into(),
                    origin: 1,
                    policy_ino: 42,
                    creator: 2,
                    held: false,
                    held_by: None,
                    skip_if_unchanged_since: Some("mtree:3:00:42".into()),
                },
                SnapshotItem::Delete {
                    id: "abc".into(),
                    force: false,
                },
                SnapshotItem::Hold {
                    id: "abc".into(),
                    held: true,
                    by: Some("user:op".into()),
                    force: false,
                },
            ],
        };
        let reply = Payload::SnapshotBatchReply {
            req_id: 9,
            outcome: SnapshotBatchOutcome::Done(vec![
                SnapshotItemResult::Created {
                    id: "abc".into(),
                    seq: 4,
                    root_hash: "mtree:4:00:42".into(),
                    row: SnapshotRowWire {
                        id: "abc".into(),
                        held_by: Some("csi:x".into()),
                        refer_bytes: Some(9),
                        ..Default::default()
                    },
                },
                SnapshotItemResult::Skipped,
                SnapshotItemResult::AlreadyExists { id: "abc".into() },
                SnapshotItemResult::Deleted,
                SnapshotItemResult::NotFound,
                SnapshotItemResult::HoldSet {
                    row: SnapshotRowWire::default(),
                },
                SnapshotItemResult::Refused {
                    reason: "held".into(),
                },
                SnapshotItemResult::DeletedObjectRemains {
                    reason: "503".into(),
                },
                SnapshotItemResult::Held {
                    reason: "held by csi:x".into(),
                },
            ]),
        };
        assert_eq!(tag(&request), last_before + 1);
        assert_eq!(tag(&reply), last_before + 2);
        let k = key();
        for payload in [request, reply] {
            let signed = Signed::new(&k, &payload).unwrap();
            assert_eq!(signed.verify().unwrap().1, payload);
        }
    }

    /// Plan 32 Step 7.6: the largest snapshot delete batch a requester
    /// sends, and the largest reply a holder sends for it (every item
    /// refused with a reason far past the clip), both fit a frame.
    #[test]
    fn maximum_snapshot_delete_batch_fits_a_frame() {
        let request = Payload::SnapshotBatchRequest {
            requester: u64::MAX,
            req_id: u64::MAX,
            rid: (u64::MAX, u32::MAX, u64::MAX),
            items: (0..MAX_SNAPSHOT_DELETES_PER_BATCH)
                .map(|_| SnapshotItem::Delete {
                    id: "f".repeat(64),
                    force: true,
                })
                .collect(),
        };
        let n = encode_payload(&request).unwrap().len();
        assert!(n <= MAX_FRAME, "{n}");

        let mut outcome = SnapshotBatchOutcome::Done(
            (0..MAX_SNAPSHOT_DELETES_PER_BATCH)
                .map(|i| {
                    // Multi-byte chars, so the clip must find a boundary.
                    let reason = "é/".repeat(4096);
                    match i % 2 {
                        0 => SnapshotItemResult::Refused { reason },
                        _ => SnapshotItemResult::Held { reason },
                    }
                })
                .collect(),
        );
        outcome.clip_reasons();
        let SnapshotBatchOutcome::Done(results) = &outcome else {
            unreachable!()
        };
        for result in results {
            let (SnapshotItemResult::Refused { reason } | SnapshotItemResult::Held { reason }) =
                result
            else {
                unreachable!()
            };
            assert!(
                reason.len() <= MAX_SNAPSHOT_REASON_BYTES,
                "{}",
                reason.len()
            );
            assert!(reason.ends_with('…'));
        }
        let reply = Payload::SnapshotBatchReply {
            req_id: u64::MAX,
            outcome,
        };
        let n = encode_payload(&reply).unwrap().len();
        assert!(n <= MAX_FRAME, "{n}");

        // A short reason is left alone.
        let mut short = SnapshotBatchOutcome::Failed("drain failed".into());
        short.clip_reasons();
        assert_eq!(short, SnapshotBatchOutcome::Failed("drain failed".into()));
    }

    #[test]
    fn oversized_frame_is_refused() {
        let msg = Payload::SegmentPublished {
            part: "p".repeat(MAX_FRAME),
            seq: 1,
            epoch: 1,
        };
        assert!(
            encode_payload(&msg).is_err(),
            "must refuse to send a huge frame"
        );
    }

    #[test]
    fn a_full_bloom_bucket_fits_the_real_gossip_budget() {
        let bits = vec![0xa5; crate::bloom::MAX_BITS_BYTES];
        let msg = Signed::new(
            &key(),
            &Payload::CacheDigest {
                node_id: 1,
                generation: 2,
                nbits: (bits.len() * 8) as u64,
                k: crate::bloom::K,
                n: crate::bloom::ENTRIES_PER_BUCKET as u64,
                bits,
                bucket: 127,
                buckets: 128,
            },
        )
        .unwrap();
        let n = msg.encode_bare().unwrap().len();
        assert!(
            n <= GOSSIP_CONTENT_LIMIT,
            "full digest is {n} bytes, content limit is {GOSSIP_CONTENT_LIMIT}"
        );
    }

    #[test]
    fn a_maximum_delta_batch_fits_the_real_gossip_budget() {
        let msg = Signed::new(
            &key(),
            &Payload::CacheDigestDelta {
                node_id: 1,
                generation: 2,
                adds: vec![[7; 32]; MAX_GOSSIP_DELTA_ADDS],
                buckets: 128,
            },
        )
        .unwrap();
        let n = msg.encode_bare().unwrap().len();
        assert!(
            n <= GOSSIP_CONTENT_LIMIT,
            "maximum delta is {n} bytes, content limit is {GOSSIP_CONTENT_LIMIT}"
        );
    }

    /// A delta of [`crate::reconcile::MAX_DELTA_KEYS`] worst-case keys
    /// (10-byte varints) must fit one gossip frame.
    #[test]
    fn a_maximum_exact_delta_fits_the_real_gossip_budget() {
        use crate::reconcile::{Delta, MAX_DELTA_KEYS};
        // Real gaps between 2048 sorted random keys are ~8-byte varints;
        // charge every key the 10-byte maximum.
        let mut worst = Vec::with_capacity(MAX_DELTA_KEYS * 10);
        for _ in 0..MAX_DELTA_KEYS {
            worst.extend_from_slice(&[0xff; 9]);
            worst.push(0x01);
        }
        let msg = Signed::new(
            &key(),
            &Payload::CacheSetDelta {
                node_id: u64::MAX,
                delta: Delta {
                    incarnation: u64::MAX,
                    seq: u64::MAX,
                    base: [0xff; 16],
                    root: [0xff; 16],
                    adds: worst,
                    removes: Vec::new(),
                },
            },
        )
        .unwrap();
        let n = msg.encode_bare().unwrap().len();
        assert!(
            n <= GOSSIP_CONTENT_LIMIT,
            "maximum exact delta is {n} bytes, content limit is {GOSSIP_CONTENT_LIMIT}"
        );
    }

    /// Plan 41 item 7: a lock renewal round of `LOCK_RENEW_MAX_ENTRIES`
    /// entries, and its answer, fit a frame at the largest values (a round
    /// of 10,000 grants did not: it was never sent, and every grant lapsed).
    #[test]
    fn maximum_lock_renewals_fit_a_frame() {
        let entries = (0..LOCK_RENEW_MAX_ENTRIES)
            .map(|_| LockRenewWire {
                rotate: true,
                ino: u64::MAX,
                grant: (u64::MAX, u64::MAX),
                exclusive: true,
                late: true,
            })
            .collect();
        let req = Payload::LockRenew {
            from: u64::MAX,
            req_id: u64::MAX,
            entries,
            sent_ms: i64::MIN,
            clock: u64::MAX,
        };
        let n = encode_payload(&req)
            .expect("maximum renewal exceeds MAX_FRAME")
            .len();
        assert!(n <= MAX_FRAME, "{n}");
        let results = (0..LOCK_RENEW_MAX_ENTRIES)
            .map(|_| {
                (
                    u64::MAX,
                    (u64::MAX, u64::MAX),
                    LockRenewResultWire::Ok {
                        ttl_ms: u64::MAX,
                        recalled: true,
                        id: (u64::MAX, u64::MAX),
                        exclusive: true,
                    },
                )
            })
            .collect();
        let reply = Payload::LockRenewed {
            req_id: u64::MAX,
            results,
        };
        let n = encode_payload(&reply)
            .expect("maximum answer exceeds MAX_FRAME")
            .len();
        assert!(n <= MAX_FRAME, "{n}");
        // Four times as many would not fit: the bound is the frame's.
        let entries = (0..4 * LOCK_RENEW_MAX_ENTRIES)
            .map(|_| LockRenewWire {
                rotate: true,
                ino: u64::MAX,
                grant: (u64::MAX, u64::MAX),
                exclusive: true,
                late: true,
            })
            .collect();
        let big = Payload::LockRenew {
            from: 1,
            req_id: 1,
            entries,
            sent_ms: 0,
            clock: 1,
        };
        assert!(
            encode_payload(&big).is_err(),
            "a round of 2,048 fit a frame"
        );
    }

    /// The largest request and reply a session can produce must fit a
    /// direct-stream frame, or the round silently fails on the wire.
    #[test]
    fn maximum_reconcile_frames_fit_a_stream_frame() {
        use crate::reconcile::{
            respond, KeySet, Query, Range, Summary, MAX_QUERIES_PER_REQUEST, REPLY_BUDGET,
        };
        let queries: Vec<Query> = (0..MAX_QUERIES_PER_REQUEST as u64)
            .map(|i| Query {
                range: Range {
                    bits: 60,
                    path: (1u64 << 60) - 1 - i,
                },
                fp: [0xff; 16],
                count: u64::MAX,
            })
            .collect();
        let req = Payload::ReconcileRequest { queries };
        assert!(
            encode_payload(&req).is_ok(),
            "maximum request exceeds MAX_FRAME"
        );

        // A dense owner answering "send everything" pages at the budget.
        let owner =
            KeySet::from_keys((0..200_000u64).map(|i| i.wrapping_mul(0x9E37_79B9_7F4A_7C15)));
        let empty = KeySet::new();
        let queries: Vec<Query> = Range::level(8)
            .into_iter()
            .map(|r| {
                let a = empty.acc(&r);
                Query {
                    range: r,
                    fp: a.fingerprint(),
                    count: 0,
                }
            })
            .collect();
        let summary = Summary {
            incarnation: u64::MAX,
            seq: u64::MAX,
            root: owner.root_fingerprint(),
            count: owner.len() as u64,
        };
        let reply = respond(&owner, summary, &queries, REPLY_BUDGET);
        let msg = Payload::ReconcileReply { reply };
        let n = encode_payload(&msg)
            .expect("maximum reply exceeds MAX_FRAME")
            .len();
        assert!(n <= MAX_FRAME, "{n}");

        // And a reply made only of child splits.
        let mirror = KeySet::from_keys((0..200_000u64).map(|i| i.wrapping_mul(31)));
        let queries: Vec<Query> = Range::level(8)
            .into_iter()
            .map(|r| {
                let a = mirror.acc(&r);
                Query {
                    range: r,
                    fp: a.fingerprint(),
                    count: a.count.max(1),
                }
            })
            .collect();
        let reply = respond(&owner, summary, &queries, REPLY_BUDGET);
        let msg = Payload::ReconcileReply { reply };
        assert!(
            encode_payload(&msg).is_ok(),
            "children-only reply exceeds MAX_FRAME"
        );
    }

    /// Plan 47 P3: the largest replay page (a few worst-case deltas up to
    /// the page budget, plus the one-delta minimum) fits a stream frame.
    #[test]
    fn maximum_replay_frames_fit_a_stream_frame() {
        use crate::reconcile::{
            encode_keys, respond_replay, Delta, DeltaLog, Summary, MAX_DELTA_KEYS,
            REPLAY_PAGE_BUDGET,
        };
        let keys = |salt: u64| -> Vec<u64> {
            (0..MAX_DELTA_KEYS as u64)
                .map(|i| (i + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ salt)
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect()
        };
        let mut log = DeltaLog::new(1 << 30, std::time::Duration::from_secs(60));
        for seq in 1..=12u64 {
            let ks = keys(seq << 40);
            let half = ks.len() / 2;
            log.push(
                Delta {
                    incarnation: u64::MAX,
                    seq,
                    base: [0xFF; 16],
                    root: [0xFE; 16],
                    adds: encode_keys(0, &ks[..half]),
                    removes: encode_keys(0, &ks[half..]),
                },
                std::time::Instant::now(),
            );
        }
        let summary = Summary {
            incarnation: u64::MAX,
            seq: 12,
            root: [0xFF; 16],
            count: u64::MAX,
        };
        for budget in [REPLAY_PAGE_BUDGET, 1] {
            let reply = respond_replay(&log, summary, u64::MAX, 0, budget);
            assert!(reply.available && !reply.deltas.is_empty());
            let msg = Payload::ReplayReply { reply };
            let n = encode_payload(&msg)
                .expect("replay page exceeds MAX_FRAME")
                .len();
            assert!(n <= MAX_FRAME, "{n}");
        }
        let req = Payload::ReplayRequest {
            incarnation: u64::MAX,
            after_seq: u64::MAX,
        };
        assert!(encode_payload(&req).is_ok());
    }

    /// Plan 43 C7-F F-a / C7-H1: the beat's guard rides after the three
    /// fields it was added to, and the lease's wait-clock end and the clock id append
    /// to that (the earlier fields keep their positions in the encoding), and
    /// all survive signing and framing, the unknown guard (`i64::MAX`)
    /// included.
    #[test]
    fn a_beat_carries_its_guard_and_clock_at_the_end() {
        for guard_ms in [0, 123_456_789, i64::MAX] {
            let beat = Beat {
                seq: 7,
                sent_ms: 1_000,
                guard_ms,
                expires_ms: 6_500,
                clock: 9,
            };
            let payload = Payload::HolderAlive {
                holder: 1,
                epoch: 2,
                candidacy: 3,
                listed: true,
                beat,
            };
            let frame = encode_payload(&payload).unwrap();
            assert_eq!(decode_payload(&frame[4..]).unwrap(), payload);
        }
        // The guard rides after the send reading, the wait-clock end and
        // the clock id follow.
        let head = postcard::to_stdvec(&(7u64, 1_000i64, 42i64)).unwrap();
        let whole = postcard::to_stdvec(&Beat {
            seq: 7,
            sent_ms: 1_000,
            guard_ms: 42,
            expires_ms: 6_500,
            clock: 9,
        })
        .unwrap();
        assert!(whole.starts_with(&head));
        assert_eq!(
            whole[head.len()..],
            postcard::to_stdvec(&(6_500i64, 9u64)).unwrap()[..]
        );
    }

    /// ADR-76: a reply's stamp crosses the wire, and a reply without one
    /// (the driver's own) stays without.
    #[test]
    fn a_replys_stamp_round_trips() {
        for stamp in [
            Some(WireStamp {
                node: 3,
                clock: 7,
                honour: 1_700_000_000_123,
            }),
            None,
        ] {
            let payload = Payload::MutateReply {
                req_id: 4,
                outcome: vec![1],
                base: None,
                position_seq: 0,
                position_pending: None,
                position_streams: Vec::new(),
                gen: 7,
                own_chunks: 0,
                own_inos: Vec::new(),
                own_rows: Vec::new(),
                committed: false,
                non_stealable: true,
                stamp,
            };
            let frame = encode_payload(&payload).unwrap();
            let got = decode_payload(&frame[4..]).unwrap();
            assert!(matches!(got, Payload::MutateReply { stamp: s, .. } if s == stamp));
        }
    }

    /// Plan 43 C2: a forward's `settle` flag crosses the wire.
    #[test]
    fn a_settle_request_round_trips() {
        for settle in [false, true] {
            let payload = Payload::MutateRequest {
                part: "p".into(),
                requester: 2,
                req_id: 3,
                epoch_seen: 0,
                op: vec![1, 2, 3],
                rid: (2, 1, 9),
                acked_through: 8,
                deps: Vec::new(),
                pending: Vec::new(),
                proven_under: Some((3, 1)),
                applied: 4,
                lock_tag: Vec::new(),
                settle,
                routed_gen: 7,
                touched_gen: u64::MAX,
                inbox_ever: true,
                echo: Some(WireEcho {
                    stamp: WireStamp {
                        node: 3,
                        clock: 5,
                        honour: 9,
                    },
                    elapsed_ms: 1,
                    budget_ms: 2,
                }),
                df: WireDoubtFence {
                    pins: vec![(3, 5), (7, 7)],
                    from_journal: true,
                    rests_on: Some((4, 11)),
                },
            };
            let frame = encode_payload(&payload).unwrap();
            let got = decode_payload(&frame[4..]).unwrap();
            assert!(matches!(
                got,
                Payload::MutateRequest { settle: s, routed_gen: 7, touched_gen: u64::MAX, inbox_ever: true, echo: Some(WireEcho { stamp: WireStamp { node: 3, clock: 5, honour: 9 }, elapsed_ms: 1, budget_ms: 2 }), df: WireDoubtFence { from_journal: true, rests_on: Some((4, 11)), .. }, .. }
                    if s == settle
            ));
        }
    }

    #[test]
    fn lock_payloads_round_trip() {
        for payload in [
            Payload::LockRequest {
                requester: 1,
                req_id: 2,
                ino: 3,
                exclusive: true,
                blocking: false,
                sent: 7,
                clock: 5,
                incarnation: 2,
                waited_ms: 1_500,
            },
            Payload::LockCancel {
                from: 3,
                ino: 4,
                exclusive: true,
                shared: false,
                upto: 9,
            },
            Payload::LockReply {
                req_id: 2,
                outcome: LockOutcomeWire::Granted {
                    grant: (4, 5),
                    exclusive: false,
                    ttl_ms: 5000,
                    position_seq: 6,
                    position_pending: Some((7, 8)),
                    position_streams: vec![(9, 10)],
                },
            },
            Payload::LockRenewed {
                req_id: 2,
                results: vec![(
                    3,
                    (4, 5),
                    LockRenewResultWire::Ok {
                        ttl_ms: 1,
                        recalled: true,
                        id: (4, 5),
                        exclusive: true,
                    },
                )],
            },
            Payload::LockTestReply {
                req_id: 2,
                outcome: LockTestOutcomeWire::Held {
                    node: 1,
                    exclusive: true,
                },
            },
            Payload::DelegRenewed {
                from: 6,
                req_id: 1,
                gen: 2,
                round: 7,
                ttl_ms: 3,
                locks: vec![1, 2, 3],
                lock_grace_ms: 4,
                lock_floor: vec![5],
                lock_cut_at: 6,
                lock_cut: vec![7],
                lock_barrier: 8,
                lock_carry: vec![9, 10],
                sent_at: 11,
                ends: true,
            },
            Payload::ReleaseRequest {
                root: 1,
                req_id: 3,
                gen: 2,
                dirs: vec![1, 2],
                why: 1,
            },
        ] {
            let frame = encode_payload(&payload).unwrap();
            assert_eq!(decode_payload(&frame[4..]).unwrap(), payload);
        }
    }

    /// Plan 43 Q16 (ADR-41): the root's acknowledgement of a delegate's
    /// stream carries the appended cursor (`through`) and the prefix its own
    /// tenure has committed (`committed`) apart.
    #[test]
    fn a_delegate_stream_ack_round_trips_its_committed_prefix() {
        let payload = Payload::DelegateStreamAck {
            from: 6,
            req_id: 1,
            gen: 2,
            round: 7,
            through: 9,
            committed: 4,
            refused: false,
            archive_bound: true,
            committed_on_group: 3,
        };
        let frame = encode_payload(&payload).unwrap();
        assert_eq!(decode_payload(&frame[4..]).unwrap(), payload);
    }

    /// ReleaseCut round 8: the root's resume of a delegate's stream round
    /// is one-way and appended after every other variant.
    #[test]
    fn a_delegate_stream_resume_round_trips_and_follows_the_probe_reply() {
        let payload = Payload::DelegateStreamResume { from: 1, gen: 7 };
        let frame = encode_payload(&payload).unwrap();
        assert_eq!(decode_payload(&frame[4..]).unwrap(), payload);
        let tag = |payload: &Payload| postcard::to_allocvec(payload).unwrap()[0];
        let last_before = tag(&Payload::LeaseProbeReply {
            req_id: 1,
            read: LeaseReadWire::Absent,
        });
        assert_eq!(tag(&payload), last_before + 1);
    }

    /// FX-5: the epoch hold's offer and nudge are appended after the
    /// delegate stream resume, and round-trip.
    #[test]
    fn the_epoch_hold_offer_and_nudge_round_trip_and_are_appended() {
        let offer = Payload::EpochHoldOffer {
            part: "p".into(),
            key_node: 1,
            key_epoch: 4,
            key_expires_unix_ms: -7,
            n: 3,
            reoffer: true,
        };
        let nudge = Payload::EpochHoldNudge {
            from: 2,
            key_node: 1,
            key_epoch: 4,
            key_expires_unix_ms: 1_700_000_000_000,
            n: u32::MAX,
        };
        for payload in [&offer, &nudge] {
            let frame = encode_payload(payload).unwrap();
            assert_eq!(&decode_payload(&frame[4..]).unwrap(), payload);
        }
        let tag = |payload: &Payload| postcard::to_allocvec(payload).unwrap()[0];
        let resume = tag(&Payload::DelegateStreamResume { from: 1, gen: 7 });
        assert_eq!(tag(&offer), resume + 1);
        assert_eq!(tag(&nudge), resume + 2);
    }

    #[test]
    fn gossip_wire_len_tracks_the_signed_encoding() {
        let payload = Payload::Ping { node_id: 7 };
        let real = Signed::new(&key(), &payload)
            .unwrap()
            .encode_bare()
            .unwrap()
            .len();
        let est = gossip_wire_len(&payload);
        assert!(est.abs_diff(real) <= 8, "estimate {est} vs real {real}");
    }
}

/// Plan 32 Step 0.1: one snapshot row operation of a
/// [`Payload::SnapshotBatchRequest`]. Plain data, so the engine's
/// executor and the wire share one definition
/// (`constellation_engine::snapshot_batch` re-exports it).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SnapshotItem {
    /// Take `path@name`. `origin`/`policy_ino`/`creator`/`held`/`held_by`
    /// are the row's plan 32 §0.4 fields; `creator` is the node that
    /// asked, not the holder that executes.
    Create {
        path: String,
        name: String,
        origin: u8,
        policy_ino: u64,
        creator: u64,
        held: bool,
        held_by: Option<String>,
        /// An encoded `SnapshotRoot` (`mtree:<seq>:<root>:<ino>`): skip
        /// the snapshot when the subtree has not changed since that one
        /// (plan 32 Step 3.4).
        skip_if_unchanged_since: Option<String>,
    },
    /// Delete snapshot `id`; a held one only with `force`.
    Delete { id: String, force: bool },
    /// Set or release snapshot `id`'s retention hold, under the owner
    /// rule of plan 32 §0.4 (`force` overrides it).
    Hold {
        id: String,
        held: bool,
        by: Option<String>,
        force: bool,
    },
}

/// Plan 32 Step 0.1: one item's result, in item order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SnapshotItemResult {
    /// The snapshot exists now: its `snaps/` object and its row. `row`
    /// is the row as recorded, so a requester need not wait for its
    /// replica to hear of it.
    Created {
        id: String,
        seq: u64,
        root_hash: String,
        row: SnapshotRowWire,
    },
    /// The subtree did not change since `skip_if_unchanged_since`:
    /// nothing written.
    Skipped,
    /// The `snaps/` object already exists (the name is taken — by this
    /// same batch on an earlier holder, when a retry crossed a holder
    /// change). Nothing written.
    AlreadyExists {
        id: String,
    },
    Deleted,
    NotFound,
    /// The hold row as now recorded.
    HoldSet {
        row: SnapshotRowWire,
    },
    /// Refused or failed; nothing (more) written for this item.
    Refused {
        reason: String,
    },
    /// A delete removed the row, but deleting its `snaps/` object
    /// failed: the snapshot is gone from every listing, and the object
    /// is an orphan (plan 32 §0.3's reconciliation removes it). The
    /// caller reports `reason` as an error, as before batches.
    DeletedObjectRemains {
        reason: String,
    },
    /// A delete without `force` refused because the snapshot is held
    /// (plan 32 Step 5); `reason` is the message for a person. Its own
    /// variant so a caller (plan 32 Step 4's expiry, which counts a hold
    /// that won the race rather than failing) never parses `reason`.
    Held {
        reason: String,
    },
}

/// `constellation_meta::SnapshotRow` on the wire.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotRowWire {
    pub id: String,
    pub path: String,
    pub name: String,
    pub root_hash: String,
    pub created_unix_ms: i64,
    pub origin: u8,
    pub policy_ino: u64,
    pub held: bool,
    pub creator: u64,
    pub held_by: Option<String>,
    pub refer_bytes: Option<u64>,
}

/// Plan 32 Step 0.1: how a holder answered a snapshot batch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SnapshotBatchOutcome {
    /// Executed (now, or earlier under the same rid): per-item results.
    Done(Vec<SnapshotItemResult>),
    /// This node does not hold the root lease; nothing executed.
    NotHolder,
    /// The batch could not run (its drain or its publish failed);
    /// nothing executed. The requester may retry under the same rid.
    Failed(String),
}

/// The most snapshot deletes one [`Payload::SnapshotBatchRequest`]
/// carries. A delete item is a fixed 67 bytes on the wire (a 64-hex id),
/// so a `snapshot delete <range>` of thousands of snapshots would
/// overflow [`MAX_FRAME`] in one batch: a requester splits its deletes
/// into batches of at most this many (plan 32 Step 7.6). Together with
/// [`MAX_SNAPSHOT_REASON_BYTES`] it bounds the reply as well; the tests
/// pin both under the frame.
pub const MAX_SNAPSHOT_DELETES_PER_BATCH: usize = 256;

/// The longest reason a forwarded [`Payload::SnapshotBatchReply`]
/// carries per item. A refusal names the snapshot's path, which has no
/// useful bound, so a reply of 256 refusals could otherwise outgrow
/// [`MAX_FRAME`] after the holder had already executed the batch.
pub const MAX_SNAPSHOT_REASON_BYTES: usize = 192;

impl SnapshotBatchOutcome {
    /// Clip every reason to [`MAX_SNAPSHOT_REASON_BYTES`] (on a char
    /// boundary, marked with `…`) before the outcome goes on the wire.
    pub fn clip_reasons(&mut self) {
        match self {
            Self::Done(results) => {
                for result in results {
                    if let SnapshotItemResult::Refused { reason }
                    | SnapshotItemResult::DeletedObjectRemains { reason }
                    | SnapshotItemResult::Held { reason } = result
                    {
                        clip_reason(reason);
                    }
                }
            }
            Self::Failed(reason) => clip_reason(reason),
            Self::NotHolder => {}
        }
    }
}

fn clip_reason(reason: &mut String) {
    const MARK: &str = "…";
    if reason.len() <= MAX_SNAPSHOT_REASON_BYTES {
        return;
    }
    let mut end = MAX_SNAPSHOT_REASON_BYTES - MARK.len();
    while !reason.is_char_boundary(end) {
        end -= 1;
    }
    reason.truncate(end);
    reason.push_str(MARK);
}
