# Constellation Decisions (ADRs)

Each record: decision, alternatives rejected, and why. Context in
[DESIGN.md](DESIGN.md). New decisions (or changed minds) are appended here.

## ADR-1: Greenfield in Rust

**Decision**: build new, in Rust, as one static binary.
**Rejected**: forking JuiceFS (Go) — its metadata layer assumes an always-on
service; retrofitting offline-first would fight the architecture. Composing
existing tools (JuiceFS + sync glue) — cannot deliver conflict prevention.
Go — weaker fit: no iroh equivalent (libp2p is heavier, ~70% hole-punch vs
~90%+), and the FUSE/S3/embedded-DB crates in Rust are excellent.

## ADR-2: Metadata plane = S3 CAS + local replicas + leases, P2P as fast path

**Decision**: S3 conditional writes are the only linearizable arbiter; every
node has a full local metadata replica; subtree leases give holders
local-speed writes; iroh accelerates forwarded mutations,
handoff/invalidation, and segment delivery but is never required for
correctness. An empty `MutateReply`, refusal, timeout, or unreachable holder
makes the requester use the S3-backed lease path.
**Rejected**: central metadata service — load-bearing extra infrastructure;
if it's unreachable nothing can lock even though S3 is fine; and the offline
machinery is needed anyway, making the service redundant. Pure gossip/CRDT —
CRDTs cannot express locks (locks are consensus); merge-based systems produce
exactly the syncthing conflicts this project exists to prevent. Raft among
nodes — a 2-of-3 quorum cannot distinguish "laptop offline" from "partition",
and a minority node with S3 access must not be fenced out of reads.

## ADR-3: Content-addressed chunks, not 1:1 path mirror

**Decision**: fixed-size chunks (4 MiB default; per-FS setting, recorded
per file in its manifest so per-path overrides stay possible without
migration) keyed by plaintext blake3; namespace lives in
metadata.
**Rejected**: 1:1 object-per-path (s3fs/rclone/mountpoint style) — renames
become O(size) copies (explicit goal violation), no dedup, no atomic
multi-file ops, multi-writer correctness much harder.
**Consequence accepted**: the bucket is opaque; access control is at
bucket/prefix granularity via IAM credentials only — per-subtree IAM
scoping is not supported (ADR-7).

## ADR-4: Consistency default = close-to-open; strict and relaxed opt-ins

**Rejected**: strict-everywhere (every op pays RTTs; nobody needs it by
default) and relaxed-default (reintroduces conflicts; violates "correctness
first, user opts out").

**Amended by plan 30**: close-to-open now comes in two modes per mount,
`--cto bounded` (the default) and `--cto strict` (ADR-20). Cross-node
`flock`/`fcntl` locks are on by default whenever P2P is on (ADR-25),
rather than being part of an opt-in strict mode. The relaxed mode has
not been built.

## ADR-5: Scale envelope 1–10M files with a format that reaches 100M+

**Decision**: implement/test for 1–10M files, 1–5 TB, 3–10 nodes; partition
the log per subtree (automatic, invisible) and type all manifest entries so
larger scale needs no bucket-format migration.
**Rejected**: all-in-RAM small design (user census already at 10M files);
full 100M+ design now (partial replicas, leveled compaction ≈ 2–3× surface
for problems we don't have).

**Amended by plans 29 and 30**: plan 29 M0a removed the per-subtree log
partitions (automatic split and merge, cross-partition renames); there is
one log. Plan 30 scales writes out with delegated sub-sequencers over
that one log instead (ADR-23).

## ADR-6: Offline designation, not exclusive checkout

**Decision**: `offline <path>` names a *designee* that stays writable when
disconnected; while the designee is reachable everyone writes (foreign
flushes ack through the designee); designation is not a lock.
**Rejected**: checkout-as-lock (original sketch) — blocks other nodes even
while the designee is online, which the use case explicitly does not want.
The ack-through-designee protocol is what makes "everyone writes until the
designee leaves" conflict-free.

## ADR-7: Access control = bucket IAM; no internal user management

**Decision**: bucket credentials are the only identity; no user DB, ACL
mapping, share tokens, or gateway. uid/gid/mode are plain attributes
(NFS-style). Node registry is self-enrollment gated by bucket write.
**Rejected**: internal users + wrapped-key sharing + gateway (earlier
design) — a second identity system to administer; the user chose IAM.
**Rejected**: materialized `exports/` subtree shares (plain-object copies
under an IAM-scopable prefix) — duplicates data, complicates GC, and
presign/ expiry semantics do not fit the content-addressed model well
enough to be worth building.
**Consequence accepted**: no cryptographic isolation between holders of the
same bucket credentials; permissions are cooperative.

## ADR-8: Encryption default = SSE; E2E is a passphrase mode

**Decision**: by default the provider is trusted (SSE + TLS) so credentials
alone fully mount; optional per-FS E2E mode (argon2id KEK → wrapped DEKs in
the bucket keyring) for zero-trust storage.
**Rejected**: E2E-by-default (earlier choice) — incompatible with
"credentials alone = full use" (ADR-7); node-key-wrapped keyrings — an
open self-enrollment registry makes per-node wrapping meaningless.

## ADR-9: Local metadata store = SQLite behind an engine trait

**Decision**: SQLite (WITHOUT ROWID tables, WAL). Benchmarked at census scale
(20.2M records, desktop machine): 1.60 GB (79 B/row), 578K dentry lookups/s,
521K readdir scans/s — DB latency ≈ 2 µs vs ~10 µs FUSE overhead; plus SQL
tooling for fsck/inspect and single-file backup. Engine trait keeps LMDB
(787K/s lookups, 2.5 GB, mmap RSS) as a drop-in read-optimized alternative.
**Rejected**: redb (7× slower load, 4.3 GB, 59K/s lookups at this scale);
fjall/LSM (most compact at 0.66 GB and fastest load, but 4K/s untuned point
reads disqualify it for a lookup-heavy FS); RocksDB (C++ dependency and
tuning burden; fjall represented the LSM class). Bench: `bench/dbbench`.

## ADR-10: Chunk identity = uncompressed plaintext hash

**Decision**: compression (ZFS-style inheritable attribute, zstd all levels,
pluggable codec registry, self-describing object headers) and encryption are
storage encodings, invisible to identity.
**Rejected**: hashing stored bytes — would break dedup across settings
changes, force recompression on attribute change, and make peer serving
depend on encoding agreement.

## ADR-11: Format reservations instead of features

**Decision**: known future mechanisms are *reserved manifest entry types*
(`pack`, `cdc`, `slice-overlay`, inline-manifest prefixes), deliberately
unimplemented. Reserving costs bytes; retrofitting costs migrations. Each
can later coexist with existing data forever (e.g. packed and loose chunks
side by side) — enabling one is a code change, never a repack of history.

**Packfiles** (`pack` = pack hash + offset + length): the tiny-object fix.
The census maps ~10M mostly-small files to ~10M S3 objects of a few KB
median — each paying full per-request latency and cost (a cold directory of
1,000 small files = 1,000 GETs at full TTFB), making GC/fsck LISTs walk 10M+
keys, and interacting badly with storage classes that bill per-object
minimums (S3-IA counts every object as ≥128 KB). Bundling small chunks into
~64 MiB objects (git/borg/restic style) turns those into a handful of ranged
GETs, and packing locality becomes read locality for the prefetcher; dedup
is untouched (chunks stay individually addressed).
**Why deferred**: the write path needs batch/spool/seal, and — the real
cost — GC becomes *compaction*: rewriting packs as their chunks die, a whole
background subsystem with write-amplification tuning (where restic's `prune`
complexity lives). At 10M objects the pain is bounded; not worth it yet.

**CDC chunking** (`cdc`, content-defined boundaries via FastCDC-class
rolling hash, min/avg/max bounds): the content-shift fix. POSIX has no
byte-granular insert (`FALLOC_FL_INSERT_RANGE` is block-aligned only), so
"inserting" means the application rewrites the file with everything after
the edit shifted — a plain overwrite from the FS's view. With fixed 4 MiB
chunks, an in-place 1-byte overwrite of a 1 GB file syncs ~4 MiB, but a
rewrite containing a 1-byte shift changes every downstream boundary — all
256 chunks hash differently, ~1 GB uploads, dedup against the previous
version drops to zero. Content-anchored boundaries land in the same places
relative to the *content* and resynchronize a few chunks past the edit, so
the same rewrite uploads ~2–3 chunks (the local write I/O is identical
either way; CDC saves upload and storage, which is why backup tools that
only ever see whole new file versions rely on it).
**Why deferred**: it complicates offset→chunk mapping (cumulative-length
table + binary search instead of `offset / 4 MiB`), the RMW write path
(re-chunk the edit region), and sparse handling — and it only pays for
shift-heavy rewrites of large files (VM images, mbox, DB files), which the
reference corpus barely contains. If added, it becomes a per-path
inheritable attribute like compression, so only subtrees that need it pay.

The two compose (restic's architecture): CDC decides where chunks *end*,
packfiles decide how chunks are *stored* — hence two independent entry
types.

**Slice overlays** (`slice-overlay`): append small overwrites as
(offset, bytes) deltas on a base manifest instead of rewriting whole
chunks — a random-write amplification fix for the same large-mutable-file
workloads; same verdict.

## ADR-12: Safety never depends on failure detection

Heartbeats and RTT measurements drive UX and source selection only. Every
write requires an unexpired authority chain (lease TTL, delegation ack,
epoch promise) — correctness is preserved under arbitrary partitions,
including the all-writers-on-LAN continuation epoch (all-members rule, not
majority; see DESIGN.md §5.3).

**Amended by plan 30**: heartbeats and silence now also drive liveness
decisions: a backup seals and takes over after holder silence (ADR-21),
and with `epoch_slack > 0` a TTL takeover needs heartbeat promises
(ADR-22). Neither makes safety depend on detection: a seal, a log-slot
CAS or an unexpired promise is what fences, and a false suspicion costs
only availability. The all-members rule becomes `N − f` members with
promises (ADR-22).

## ADR-13: Optional iroh relays; default remains registry-direct

**Decision**: keep iroh `RelayMode::Disabled` as the Constellation default.
Peers dial addresses published in the S3 node registry (LAN/VPN topologies).
Operators may opt into n0 public relays or self-hosted relays via
`CONSTELLATION_P2P_RELAY` so nodes with no mutual L3 path (NAT, internet-only
EC2 private IPs vs off-VPN laptops) can still form the P2P fast path.

**Rejected**: enabling n0 relays by default — would send encrypted traffic
through third-party infrastructure without an explicit operator choice, and
most Constellation fleets already share a VPC/VPN where direct dialing works.
Global pkarr/DNS address publishing (iroh `N0` preset) — the registry remains
the only peer directory and trust root (DESIGN.md §8).

**Consequence**: all nodes that need to talk over relays must share the same
relay policy (same public map, or the same custom URL list + optional token).
Allowlist enrollment is unchanged: a relay only carries bytes between already
enrolled endpoints. A single self-hosted relay (with or without one shared
admission token for all tenants) is the same security shape as n0's public
relays — tenant isolation is registry/IAM/E2E crypto, not relay tokens.
Multiple `shared_token` values are an admission OR-list, not per-tenant
overlays; partition capacity with separate relay URLs when needed. Details:
[P2P relays — shared relays and multi-tenancy](../reference/features/p2p-relays.md#shared-relays-and-multi-tenancy).

## ADR-14: Forward mutations to the lease holder instead of moving the lease

**Decision**: a node without the partition lease sends its mutation to the
holder. The holder validates and journals the operation as the sole
sequencer, then returns the accepted records for the requester to shadow
locally. S3 lease CAS, epochs, and log fencing remain the authority.

**Rejected**: handoff-only operation — alternating writers move the lease on
every burst and pay flush plus CAS latency. Multi-appender or CRDT metadata —
either weakens the single ordered history or requires conflict semantics the
filesystem is designed to avoid. Per-node partitions — path placement would
leak into the namespace and cross-node operations would become distributed
transactions.

**Amended by plan 30**: forwarding is exactly-once (ADR-18), the
requester's shadow is recoverable speculation (ADR-19), what an
acknowledgement means depends on the durability layer (ADR-21), a
requester with no P2P path forwards through the S3 inbox (ADR-24), and
a forward goes to the owning sequencer, which may be a delegate
(ADR-23).

## ADR-15: Holder-driven placement, no election

**Decision**: the current holder computes
`cost(candidate) = sum(ops_writer * RTT(candidate, writer))` over recent
writers and offers the lease to the lowest-cost direct-path writer when the
improvement passes hysteresis and dwell limits. The holder already owns the
right to sequence the transition, so no election protocol is needed.

**Rejected**: CPU load or S3 distance as placement inputs — forwarding cost is
the latency between writers and sequencer; S3 shipping remains asynchronous,
and CPU is not currently the limiting signal. A distributed election adds
failure and tie-breaking states without adding authority.

**Amended by plan 30**: this still places the root lease. Placement of
subtrees on their dominant writers, by the root, is ADR-23.

## ADR-16: Scratch directories are explicit and node-private

**Decision**: only directories marked `user.constellation.scratch=1` contain
node-private entries. Their local create/write/unlink operations produce no
shared metadata. Renaming a regular file out is the explicit Publish boundary;
unsupported boundary crossings fail rather than partially sharing state.

**Rejected**: implicit deferred-create based on filename or write pattern —
applications and peers could not tell whether a path was shared, crash
recovery would have to infer intent, and close or rename could unexpectedly
publish temporary files.

## ADR-17: Segment payload push is an accelerator; S3 remains the source

**Decision**: `SegmentPublished` includes compressed segment bytes when they
fit the gossip budget. Receivers may apply the payload immediately, while the
same segment is still committed and recoverable from S3.

**Rejected**: treating gossip delivery as the commit or only copy — offline
and P2P-disabled nodes would lose history, retries would need a new durable
protocol, and ADR-2's single S3 authority would no longer hold.

**Superseded by ADR-20 (plan 30 M7)**: `SegmentPublished` gossip no longer
carries segment bytes; it is a hint to tail now. Followers receive the
log over direct streams from the holder (`LogSubscribe`), and S3 remains
the source. The rejection above still holds.

---

The ADRs below come from plan 30 ([write-path resilience and
scale-out](../plans/v1/done/30-write-path-resilience-and-scale-out.md)).
Each gives the context, the decision, its consequences, the alternatives
rejected, and where it lives. The plan's §2 hard constraints (portable
S3 only, one bucket, single-node degradation, no WAN round trip on every
write, safety independent of failure detection) bind all of them.

## ADR-18: Exactly-once forwarding with request ids

**Context**: before plan 30, a forwarded mutation whose reply timed out
was re-executed through the lease path. If the holder had executed it,
the second execution saw its own effect: `O_EXCL` create, `mkdir` and
`link` returned `EEXIST`, and `unlink`, `rmdir` and `rename` returned
`ENOENT` (plan 30 bug A). Lock-file protocols such as git's `index.lock`
failed and left stale locks behind. A slow holder (suspend, I/O stall,
WAN jitter) was enough to trigger it.

**Decision**: apply RIFL (SOSP'15) to forwarding.
- Every `MutateOp` gets a request id `Rid { node, incarnation, seq }` at
  the top of `mutate_op_rebasable` and keeps it on every path: local,
  forwarded, retried, replayed or sent through the inbox.
  `incarnation` is persisted node-locally and bumped at every mount
  before serving.
- Executing an op appends `LogRecord::Completed { rid }` in the same
  transaction as the op's records, and a shipped segment never splits a
  transaction. Replay records the rid's outcome in a node-local
  `completed` keyspace on every replica.
- The sequencer answers a rid it already executed from an in-memory map
  of recent outcomes or from `completed`, and never executes it again.
- A timeout, transport error or `Busy` leaves the op *in doubt*. The
  requester retries the same rid: the same holder (three attempts with
  backoff), then a redirected holder, then the lease path. After tailing
  to head, the lease path looks the rid up in `completed`. Only an
  explicit refusal ends an op without executing it.
- Coverage rule: an in-doubt op may be resolved only against a
  `completed` table that has seen every segment since the op was first
  sent. Log GC keeps every segment younger than
  `CONSTELLATION_COMPLETION_RETENTION_S` (default 900 s), whatever the
  head commit says. The client deadline (twice the lease TTL) keeps an
  in-doubt op far inside that window; an op still in doubt at its
  deadline fails with `EIO`, never with a re-execution — *settled* first
  since plan 43 C2 (below).

**Consequences**: every mutation carries a rid, and every executed op
adds one small `Completed` record to its segment. A definitive refusal
is an outcome too: it is journaled as `Refused { rid, errno }` (plan 30
M13 for the inbox, M9 for P2P forwards and delegates), so a second
execution of the rid answers the same errno instead of re-evaluating
the op against a state that may have changed. A transient refusal (a
stale manifest base) is not recorded; the requester rebases and retries
under a new rid. The same identity makes stranded-op replay (ADR-19),
backup re-shipping (ADR-21), inbox drains (ADR-24) and delegate replay
(ADR-23) exactly-once without further machinery.

**Amended (plan 43 C2g, 2026-11-01; §5.3 item 5, §11 Q9, Q15, Q21 (b),
(e), (j))**: an op settles before its client hears `EIO`. Its own attempts
end a settle window before the deadline (a quarter of it, derived: no knob);
then a *settle* of the rid — a `settle` flag on the forward, the inbox op and
the lease path, not a new op — goes the op's ordinary route from its one
client entry. Every sequencer treats it like the op it carries (ownership,
recall, a delegate's grant, the takeover gate), never waits for its `deps`,
and answers the rid's outcome, or journals `Refused { rid, ABANDONED_CODE }`
(`ABANDONED_CODE = Code::Canceled`: no new portable code, the errno table has
no hole) and answers `MutateOutcome::Abandoned` once the row is committed.
Every dedup site maps the refusal to `Abandoned`; the engine answers `EIO`.
A settled `EIO` means the op did not and will not take effect: any other
copy executes only at a later sequencer in force for its keys, which holds
the refusal first (its `completed`, a takeover's re-shipped tail, a
delegation's drained stream). No answer within the window is the unsettled
`EIO` (in doubt, as before; counted). An op that never left its node is
settled there at once. An answer in a continuation epoch's hold is the
hold's, uncommitted (C2f): its settled `EIO` is as strong as the hold.
*Amended (plan 46 M1.2 step 13)*: the window is the least. A root that holds
the settle for a generation's outwait says how long (`Held { outwait_ms }`)
and the client moves its second deadline past it, capped at the settle's
start plus two windows, a reclaim horizon and a seal window (67 s after it
with the defaults instead of 30 s: 37 s more).
Rejected: a second full deadline for the settle (240 s to an `EIO`), and a
`MutateOp::Abandon` (it would reach the fast path, the replay queue and the
inbox format).

**Rejected**: a longer forward timeout (it narrows the window but cannot
close it, and makes a dead holder cost more). Idempotent op rewriting,
such as turning a retried `O_EXCL` create into "succeed if it exists"
(wrong when another client created the name in between). Holder-side
dedup without durable completions (a takeover loses the dedup state,
which is exactly when retries happen).

**See**: plan 30 §M2; [Forwarded
mutations](../reference/features/forwarded-mutations.md#exactly-once-identity-and-in-doubt-handling);
[`crates/meta/src/rid.rs`](../../crates/meta/src/rid.rs),
[`crates/meta/src/record.rs`](../../crates/meta/src/record.rs),
[`crates/authority/src/core/client.rs`](../../crates/authority/src/core/client.rs),
[`crates/authority/src/core/holder.rs`](../../crates/authority/src/core/holder.rs);
model `crates/model/tests/today_bugs.rs`.

## ADR-19: The replica is a log prefix plus explicit speculation

**Context**: a requester applied an accepted forwarded op to its replica
at once, and a holder executed ahead of shipping. If the holder died
before shipping and another node took over, those effects never reached
the log but stayed in replicas for good (plan 30 bug B). A requester
could publish them in a commit that a fresh node then bootstrapped from.
A requester that became the next holder validated new ops against the
phantom state and answered `EEXIST` for a name that never existed.

**Superseded in part by [ADR-40](#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay)
(plan 46 stage 2)**: the capture and before-images stay (recovery still
rolls back from them), but the server's *replay by rid* of stranded ops
goes. An unacknowledged stranded op has one copy, its requester's retry;
an acknowledged row is never stranded on a node with write-eligible peers,
and a singleton's or an operator-abandoned row becomes a conflict copy
exported by the node that holds its data, not a replay.

**Decision**: every effect a node applies ahead of the durable log is
*speculation*, captured with its before-images so it can be taken back.
- The one funnel every `ns` write goes through records the before-image
  of each key (and the usage delta) in a node-local `spec` keyspace, in
  the same transaction. Kinds: a requester's shadow, an `Exists` hint, a
  holder's unshipped transaction (`Local`), and, while older speculation
  is outstanding, a tailed segment kept as redo material. Pre-S3
  streamed records (ADR-21) and delegate transactions (ADR-23) are
  speculation too.
- Speculation retires when the log confirms it: a shadow on its
  `Completed { rid }`, a hint when the applied position passes its
  floor, a local transaction when it ships.
- A segment from a later epoch *strands* older-epoch speculation, and a
  deposition strands a holder's unshipped journal. Recovery rolls back
  to the earliest stranded entry, redoes what still stands, and replays
  the stranded ops **by rid** through the current sequencer. ADR-18
  makes the replay exactly-once. A replay the log no longer admits is a
  genuine conflict, materialized as a `.constellation-conflict/` copy.
- A takeover gate keeps a new holder's view closed until it has shipped
  an epoch marker (which fences the old epoch in the log) and executed
  its queued replays. A new holder never validates against phantom
  state.
- Commits are log prefixes. Only the lease holder publishes (plan 30
  M4), and it substitutes the earliest before-image for every key its
  unshipped journal touched. A node with outstanding shadows or hints
  does not publish.

**Consequences**: deposed-holder reintegration no longer classifies a
stranded branch against a side replica: it is rollback plus replay by
rid, and only true overlaps become conflict copies. Holder capture costs
a before-image write per journaled transaction. It passed the milestone's
10% performance gate and stays on. `CONSTELLATION_HOLDER_CAPTURE=0` was
the internal fallback, which rebuilt a deposed holder from the shared log
instead; it was removed on 2026-10-31 (plan 43) because the off path no
longer kept the invariants: in the simulation it lost and duplicated
acknowledged writes, for a root and for a delegation. Capture is always
on; the rebuild remains for the rows a deposition's strand leaves. The Stateright model's `commits_are_log_prefixes` and
`converged_at_quiescence` properties hold under the `Recovery` variant.

**Rejected**: rebuilding the replica from the head commit after every
takeover (correct but O(namespace) per failover, and a requester would
still lose its own acknowledged writes). Deferring a requester's shadow
until the segment arrives (read-your-writes then waits on S3 shipping).
Recording speculation outside the funnel (every new write path would be
a new place to forget it).

**See**: plan 30 §M3, §M4;
[Forwarded mutations — speculation and stranded-op recovery](../reference/features/forwarded-mutations.md#speculation-and-stranded-op-recovery);
[`crates/meta/src/store/spec.rs`](../../crates/meta/src/store/spec.rs),
[`crates/meta/src/store/ns.rs`](../../crates/meta/src/store/ns.rs),
[`crates/authority/src/core/replay.rs`](../../crates/authority/src/core/replay.rs);
model `crates/model/tests/holder_side.rs`.

## ADR-20: Positions, session guarantees, and two close-to-open modes

**Context**: reads had no freshness barrier. `open()` did no
revalidation, so close-to-open was really bounded staleness, and every
session anomaly (a node not seeing its own refused create's winner, for
example) needed its own point fix. Cross-node visibility after a write
burst measured p50 16 s and p99 21 s on EC2 (plan 30 M7 later found
that this run largely measured the benchmark, whose pollers started
only after the writer finished; the M16 EC2 campaigns re-measured it
with concurrent pollers at p50 28–34 ms on AWS and about 210 ms on OVH,
see [RESULTS.md](../../bench/remote/RESULTS.md#plan-30-real-s3-results)).
Follower delivery rode
gossip payloads (ADR-17), which were capped in size and fell back to S3
for anything larger.

**Decision**:
- **Positions.** Every mutation reply carries the position it was
  evaluated at: the log sequence, plus the unshipped journal position
  `(epoch, jseq)` when it had one, plus per-delegation stream positions
  (ADR-23). A node keeps an `observed` watermark of positions whose
  effects it has not installed locally (a refusal, an `Exists` without a
  hint, an op that waited for the log).
- **Session guarantees.** Every FUSE read (`lookup`, `getattr`,
  `readlink`, `open`, the first `readdir` chunk, `getxattr`,
  `listxattr`) waits until the replica reaches `observed`, unless
  speculation already covers the keys it reads. The wait is bounded by
  `CONSTELLATION_SESSION_WAIT_MS` (2 s); on timeout the read answers from
  the replica and is counted as degraded. This gives read-your-writes
  and monotonic reads per node.
- **Direct log streams.** The holder serves its shipped segments to
  subscribers over direct QUIC streams (`LogSubscribe`), applied through
  the tail path with fencing. Gossip carries only hints, membership and
  digests. A lost or slow stream falls back to S3 tailing. This
  supersedes ADR-17.
- **Two close-to-open modes**, per mount (`--cto`):
  - `bounded` (the default): an open reads the local replica, which
    follows the log within the visibility bound; the session guarantees
    still hold per node.
  - `strict`: an open, lookup or first listing on a node that is not the
    sequencer sees every close another node completed before it began.
    It asks the owning sequencer for a position (**ReadIndex**) and waits
    for its replica to reach it. The answer may carry a short **read
    delegation** on the inode, under which later opens are local until
    the sequencer recalls it. The sequencer recalls every delegation on
    what a mutation touched before it acknowledges the mutation.
    Delegations are capped by the lease and time-bounded with the
    lease's margin, so a partitioned reader loses them by itself.

**Consequences**: a node never answers a read from a state older than
one its client has already seen. Strict mode costs nothing on a single
node, about one round trip on a first open on a LAN, and one WAN round
trip for a write-then-open cycle across continents, the minimum strict
close-to-open allows at that distance. A writer whose file is delegated
to a silent reader waits up to the delegation's TTL plus the lease
margin (6 s at the defaults). With P2P off there is no ReadIndex: a
strict open tails S3 to head, so the sequencer's own unshipped writes
are visible only after its next ship. The default stays `bounded`,
decided from the EC2 measurements in ADR-30. The first
visibility root causes found were a ship blocked behind the whole upload
pass, an `fsync` drain behind the bulk upload queue, and the kernel's 1 s
cache TTL; all three are fixed.

**Rejected**: revalidating every `open()` against S3 (an S3 round trip
per open, and S3 is not where a sequencer's unshipped writes are).
Revalidating against a reader's own replica alone (a reader cannot know
what it has not received without asking the sequencer). Installing the sequencer's
inode record as a hint in the ReadIndex answer (a later segment of an
older write could regress it; a per-read position floor is used
instead). A relay tree for log streams (not needed at the tested scale;
the holder serves every subscriber and drops slow ones to S3).

**See**: plan 30 §M6–§M8;
[Close-to-open modes](../reference/features/cto-modes.md);
[`crates/meta/src/session.rs`](../../crates/meta/src/session.rs),
[`crates/meta/src/readdeleg.rs`](../../crates/meta/src/readdeleg.rs),
[`crates/authority/src/core/readindex.rs`](../../crates/authority/src/core/readindex.rs),
[`crates/authority/src/core/stream.rs`](../../crates/authority/src/core/stream.rs);
models `crates/model/src/positions.rs`, `crates/model/src/cto.rs`.

## ADR-21: Layered durability and seal-based failover

**Context**: an acknowledgement existed only on the holder until S3 had
the records. A holder that died before shipping stranded what it had
acknowledged (bug B, fixed by ADR-19 as replay), and every writer waited
out the lease TTL (30–60 s) before anyone could take over. The fix had
to respect the topology: a synchronous copy on a peer across an ocean
would put a WAN round trip on every write (plan 30 §2, constraint 4).

**Superseded in part by [ADR-40](#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay)
(plan 46 stages 1–2)**: Layer A (`Local`, an acknowledgement resting on
the holder's disk, replayed by rid after a takeover) survives only for a
singleton. Layer A answers alone only as a singleton whose roster lists no
write-eligible peer ([ADR-50](#adr-50-a-root-answers-alone-only-when-one-roster-object-lists-no-write-eligible-peer)). A node with write-eligible peers and no backup in budget
answers under a sticky non-stealable grant (final) or waits for the
archive; `AckPolicy::Local` and `ack=local` go. Layers B and C are
unchanged.

**Decision**: durability comes in layers, matched to the topology.
- **Layer A (always, no added latency).** Requesters keep what they
  were acknowledged and replay it by rid after a takeover (ADR-18,
  ADR-19). The lease's `ack_policy` is `Local`.
- **Layer B (only when a peer is within an RTT budget).** The holder
  picks up to `CONSTELLATION_BACKUPS` (1) backups among write-eligible
  peers whose measured RTT is within `CONSTELLATION_BACKUP_RTT_BUDGET_MS`
  (5 ms), preferring the one connected longest. It streams whole journal
  transactions to them and acknowledges only what every backup listed
  in the committed lease object holds (`ack_policy = Backup`). Appends
  are pipelined, which group-commits whatever is journaled meanwhile.
  A backup that stops acknowledging is removed by a lease CAS before
  the holder acknowledges anything further without it; a new backup is
  streamed the unshipped tail and CASed in once it has caught up.
- **Seal-based failover.** A backup that hears nothing from the holder
  for `CONSTELLATION_BACKUP_TAKEOVER_MS` (1.5 s) persists and fsyncs
  "epoch *e* sealed" and refuses further epoch-*e* appends. The old holder can then
  collect no write-all acknowledgement, so it can acknowledge nothing
  more. The backup CASes the lease to epoch *e*+1, tails S3 to head,
  re-ships its backup tail deduplicated by rid, and opens.
- **Layer C (opt-in): `ack=s3`.** `fs create --ack-policy s3` (its
  default is `CONSTELLATION_ACK`) acknowledges a mutation only once its
  segment is CAS-created in the log, group-committed per sync round.
  The policy is the filesystem's, for every mount and tenure (M16: a
  per-mount `--ack` could only apply to the tenures its own mount
  acquired, since an acknowledgement is the sequencer's; a `--ack s3`
  requester forwarding to a `local` holder got local acknowledgements.
  It was removed rather than honoured per request).
  Any peer may then take over a silent holder before the TTL: the next
  log slot's create-if-absent CAS fences the old holder. `--fsync-mode
  s3` is the older, per-`fsync` form of the same guarantee.
- **Observers.** Under `Backup` and `S3` the holder does not answer a
  read or an op from state that includes acknowledged-but-not-yet-durable
  effects of other clients, so no client ever observes an effect that a
  failover could roll back.
- **Pre-S3 streaming.** Backup-acknowledged transactions are streamed to
  log subscribers ahead of S3, as speculation (ADR-19), so visibility
  does not wait for the bucket.

**Consequences**: a single node and a cluster of distant peers behave as
before (Layer A, TTL failover). A cluster with a peer in budget adds one
LAN round trip per acknowledgement and fails over in about 1.5 s (as
measured on the test host) with nothing acknowledged lost. `ack=s3` adds
one S3 round trip per group commit and needs P2P for its fast takeover;
with P2P off it gives durability but TTL failover. Safety never depends
on the timeouts (ADR-12): the seal and the log-slot CAS are the fences.
A fast takeover cannot be gated by an epoch's promises, so a
continuation epoch never carries an `S3` lease, and carries a `Backup`
lease only when every listed backup is a member (ADR-22).

The durability contract (M16) is plan 30 §3's single-failure one.
"Persisted" means committed to the node's fjall store
(`PersistMode::Buffer`): it survives a crash of the process, and the
kernel writes it back within seconds, but a power loss or kernel crash
can drop the last commits. What *safety* rests on is synced before it
is acted on — a promise and the epoch join gate, the epoch's persisted
state, a seal, the read-grant horizon — so a power loss makes a node
forget work, never a promise. Backup appends are committed, not synced:
a `Backup` acknowledgement survives any failure of the holder (power
loss included, as long as a backup's OS keeps its copy until the
takeover re-ships it) and any failure of a backup (the holder still
has it), but not a power loss of the holder and every backup together.
That is a correlated failure, outside the contract; `ack=s3` covers it.
An fsync per append would put a disk flush on every Layer B
acknowledgement, the latency the layer exists to avoid. One backup
survives one failure.

**Rejected**: a synchronous backup regardless of distance (a WAN round
trip on every write). A majority quorum of replicas (Raft-style) inside
the cluster (it cannot tell a sleeping laptop from a partition, ADR-2,
and adds a second arbiter beside S3). Failover by failure detection
alone (a false suspicion would create two writers; the seal makes a
false suspicion cost only availability). A per-backup snapshot on
addition (streaming the unshipped tail is enough and needs no extra
format).

**See**: plan 30 §3 and §M9;
[Durability and failover](../reference/features/durability-and-failover.md);
[`crates/authority/src/core/backup.rs`](../../crates/authority/src/core/backup.rs),
[`crates/meta/src/store/backup.rs`](../../crates/meta/src/store/backup.rs),
`lease.rs` of `replicix-objcas`
(`AckPolicy`); model `crates/model/src/backup.rs`.

## ADR-22: Flexible-quorum continuation epochs with promises

**Context**: with one bucket (ADR-27), a continuation epoch is the only
way to keep writing through a bucket outage without an offline
designation. The rule was that the epoch must contain *every*
write-eligible node (DESIGN.md §5.3), because any missing node might
still reach S3 and take an expired lease. As the node count grows, an
epoch becomes impossible to form: one sleeping laptop blocks everyone.

**Decision**: a per-filesystem slack `f` (`epoch_slack`, set with
`fs create --epoch-slack` or `fs set epoch-slack`, default 0).
- An epoch needs `N − f` members of the write-eligible roster.
- A *promise* is a node's persisted word that it is in no open epoch and
  joins none for a while, a duration on its own wait clock, made for one
  lease key (plan 43 C7b: it names the key, so no clock of another node
  is compared). It is written to `heartbeat/<node>` after being persisted
  locally, and only on demand: when a would-be taker asks over P2P, when
  the node's own observation of a foreign lease key ran out and nobody
  can ask it, or when its slack changes.
- A node joins an epoch only once its own last issued promise has run
  out on its wait clock, and publishes no promise while its epoch is
  open.
- An S3 takeover of an expired lease that another node held needs at
  least `f` *other* roster nodes with evidence for the lease key it
  claims (a heartbeat naming the key, or a P2P grant to a request sent
  after its own observation of the key ran out). A taker's `f` promisers
  and an epoch's `N − f` members must share a node, which would have to
  be in no open epoch after the key's lease had ended and yet a member of
  an epoch that formed before.
- The promise TTL is at most a quarter of the lease TTL, so members'
  promises run out well before the leases an epoch wants to carry.
- A taker honours the largest slack any roster node advertises, so a
  change of `f` is safe while it propagates.

**Consequences**: with `f = 0` nothing changes and no heartbeat object
is ever written; a TTL takeover costs one `heartbeat/` LIST. With
`f = 1` a three-node cluster keeps writing through a bucket outage with
one node missing, and the steady state writes no heartbeat at all.
The price: a TTL takeover by a node that reaches S3 now needs `f`
promises, so `f` close to `N` can block TTL failover while a crashed
holder stays away (`fs set` refuses `f ≥ N` and warns when
`f > N − 2`); an admin `leave --node-id` fences the retired node's
leases (on a member of a frozen epoch that the dead carrier carries it
fences without retiring, and the root that then takes over retires it:
ADR-61). Writes inside an epoch are acknowledged on the hold owner's disk
alone. A member that can still reach S3 declines to join. A node that
enrolls during an epoch is a known gap.

**Rejected**: majority epochs without promises (a minority node with S3
access could legally take an expired lease: two writers). A steady
heartbeat refresh (it costs PUTs forever for an event that may never
happen). A second bucket as a witness (ADR-27).

**Amendment (capture under an epoch hold)**: the hold owner's epoch
journal is speculation in ADR-19's sense — captured with before-images,
under the epoch its flush will ship under: the carried lease's epoch
for the carrier, the next epoch for a member that took the hold over
(what its flush CAS on the carried object grants; nothing else can
touch that object while the epoch is open). Since M5 the hold had set
the capture epoch to 0 and journaled uncaptured, so the ship plan after
the close, unable to tell what depended on a transaction deferred on a
member's chunk, deferred everything after it: one member away with the
only copy of a chunk stalled the whole cluster's log at its pre-epoch
head. Now the plan skips exactly that transaction and its dependents
(a refusal counts as depending on the keys it observed), the publisher
substitutes, a deposed hold owner rolls back and replays by rid, and a
member gone for good is an operator decision: `repair drop-held <ino>
--remote` drops the write into a conflict copy whose refusal ships —
members' streamed copies and the requester's shadow roll back on it.
Consequences on the rules above: a member's streamed copy of a
transaction the tenure shipped past without naming is rolled back
(it was dropped), never confirmed; a stream-ahead a member already holds
is not installed again; a handoff whose flush cannot drain the journal
is declined (the deferred rows would bounce between epochs); a round
that shipped nothing does not follow itself at once.

**Amendment (2026-11-18: the release record is written off the core step)**:
the rule of 670e57d3 stands: the lease a release CAS is about to replace
is durable in `local["lease_released"]` before the CAS goes out. The
write (the key, then a sync of the whole journal, 70-394 ms on a loaded
disk) no longer runs inside the core's step, where it stalled the node's
events and the lapse measure: the core sends `Action::PersistReleaseRecord`
and parks the job (`Phase::PersistRelease`), the driver writes and syncs
on the blocking pool, and the CAS goes out in the step of
`Event::ReleaseRecordPersisted`, which re-enters the release. Writes of
the key are serialised (one in flight, latest wins), and the waiting
phase counts as a lease CAS in flight. A crash at any point leaves
either no record and no CAS, or a record without a CAS (the conservative
side: the node owes a move it did not need to); never a CAS without a
record. The sync's duration is not exempted from the step lapse (the
core is as blind during it as during any stall), it is moved out of the
step.

**Amendment (2026-11-18: a release in doubt whose re-read fails stays fenced until a read resolves it)**:
56085d00 made a release CAS that failed without an answer re-read the
lease: landed completes the release, ours keeps the lease, another's
deposes, and, as a matter of liveness only, a re-read that failed too gave
the lease up at once. That left the object naming a node that held
nothing, and a continuation epoch that formed in the same cut carried a
lease no node claimed: it refused writes, and the peers' settles found no
sequencer (the I4 count of `locks-unlinked-delegated-blips+unsettled`,
seeds 64, 391, 1477). The give-up was never an integrity rule; the
integrity rules are the three the release keeps (fenced until the lease's
state is known, no hold on a lease that may be released, the record before
the CAS), and this amendment keeps all of them.

The rule: a re-read that fails too does not give the lease up. The node
stays the named holder, `releasing` (every fence of a release in flight
holds unchanged: nothing new is admitted, no grant or delegation is
renewed, no epoch hold is adopted, an activation carrying the lease owes
the move), and looks for the lease's state until it is known. It re-reads
its own on a backoff and asks every reachable peer to read the lease
(`LeaseProbe`/`LeaseProbeReply`), and answers the forwards it is asked
`Held`, never `Busy` or `NotHolder`, executing nothing.

What ends the wait (amended 2026-11-19, the maintainer's decision: the fence
is safe):
- The release landed (an own or a peer's read shows the lease released by
  this node): complete it.
- Another holder, a later epoch or no object (an own or a peer's read):
  deposed. Final either way: the tag such a read shows differs from the one
  the failed PUT carries, so nothing of this node's can undo it.
- The node's own re-read shows the lease standing, the first one included
  (the maintainer's rule: only the node's own CAS lifts the fence): the node
  enters the wait if it is not in it and renews the lease with a CAS on the tag that read returned (`Phase::ReleaseRenew`) and the
  fence is lifted, the held lease and its renewed tag kept, when that CAS
  lands. The renewal moves the lease object, so a lease a continuation epoch
  carried is no longer the one the node holds: no hold is adopted on it
  (`epoch_hold_after_kept_release` matches the carried lease), the epoch closes
  on the lease's move and the node goes on as the S3 holder. A conflict reads again; no answer leaves the wait as it was.
- A peer's read that shows the lease standing decides nothing. It informs the
  wait (the node keeps answering `Held` and looking) and never lifts the
  fence or adopts the epoch hold.

Why a read that shows the lease standing is not enough: the failed PUT is
still a request in flight, not a request that was dropped. A send error can
follow written bytes; a request orphaned by a closed connection can be
delivered when the path heals, seconds after a later request of the same node
was served, and S3 applies it if its precondition (the held tag) still holds.
A peer's read says nothing about this node's path, and it is used exactly when
the node's path is cut while the peers' is not. The simulation's
`Fault::TimeoutThenApplied` (error now, applied later) shows it: with the
peer's read lifting the fence (248abc82) seeds of `flex-tight-late-applied`
end with an epoch hold on one node and a usable S3 lease on another (I1);
with a lifted fence on the node's own read alone, 11 of 1,500 do. A CAS of the
node's own changes the object's version, so the failed PUT can never apply
after it. This holds for every own read of a release in doubt, the first one
made at once after the failed CAS too: it is served earlier than any other and
the late PUT is the likelier still to be on its way
(`flex-tight-late-applied-nocut`, where the first re-read succeeds, fails "two
authorities at once" without the renewal). Where the node may not wait (a
shutdown, an epoch hold, no honour left) it gives the lease up instead of
keeping it. A release that failed with a conflict was answered: no late PUT
is behind it, and its re-read keeps the lease on the read alone. A renewal
sent before a give-up may have landed without its answer: the give-up covers
its expiry (`PromiseState::given_up_renewed`), so an epoch carrying it has a
given-up lease, refuses writes and is owed its move.

The bound: the wait ends at the first conclusive read, or when the held
lease's honour runs out (`honour_left <= expiry_margin`), where the old
give-up runs unchanged (the `given_up` mark, the owed move, `EROFS` if the
epoch now refuses writes). A read handled after that end (a late core, a late
reply) does not count: it gives up too. A shutdown flush gives up at once,
queued before the wait or after it, as does a release that runs under an epoch
hold. The record is durable before the CAS and nothing is written during the
wait, so a crash restarts on the conservative side. The retry interval is
`deadlines::release_reread_retry_ms`.

The cost, all of it latency, none of it bounded by more than one lease TTL
(the honour end), and none of it a different kind of cost: a node whose
release CAS is in doubt and whose own S3 path stays cut while a peer's does
not (or whose peers all fail their reads, or which has no reachable peer, or
whose CAS the driver refused locally because a write landed before it) waits
up to the honour end instead of one failed read. While it waits the job slot
is taken (operator flushes and the handoff's answer queue behind it), no
backup reconfiguration starts (`lease_cas_in_flight`), the root's lease reads
are not open (`releasing`), no lock grant is renewed under an unmarked
release, and the forwards are answered `Held`. A peer's read that shows the
lease standing no longer shortens the wait: the three seeds this amendment
was made for (`locks-unlinked-delegated-blips+unsettled` 64, 391 and 1477, in
the pin `regression_a_release_in_doubt_waits_and_asks_the_peers`) end through
the node's own re-read and renewal. Seed 1045 is not on this path (its
re-read succeeded and found the release landed).

The probe's framing: `LeaseProbe` carries a bare payload on an
unsigned stream, and its `requester` is bound to the connection's
enrolled key like every claim field (`claimed_node_id`): a probe naming
another node than its sender is dropped before the service sees it.

**Amendment (2026-11-19: the single-authority oracle's definition)**:
the sampler's `single_authority` means that at most one live node *could
acknowledge a write now*, the definition of the model
(`crates/model/src/flex.rs`). An epoch hold always could; an S3 holder
could while its lease is usable on its own clock. The model has no
release. One state is outside the definition: the release CAS is out
(`Core::release_cas_out`: `releasing`, job in `Release` or
`ReleaseReread`). From the send on S3 may already have let go, so a peer
may claim at once (this ADR, 670e57d3), and the releaser is fenced
(`open_for_new_mutation` is false, the fast path refuses, forwards get
`Busy`/`Held`, no delegation is renewed). Such a node is not counted
(`Report::fenced_release_samples` counts the samples left out), and the
exclusion rests on the fence, and the sampler checks the published flags on
every sample: a node with its CAS out whose published view still admits new
mutations is called a split brain on its own. That check compares the node's
published flags with each other (on the real core the release implies the
fence, so it cannot fire; `plant_release_admits` only changes the published
bit): it pins the plumbing, not the behaviour. That the fence holds is argued
from the core (`fenced()`) and covered by the core tests. Paused nodes are not excluded. Flush and `PersistRelease`, before
the CAS, still count. The false positive it removes: flex-tight seed 366,
a paused releaser whose CAS had landed while a peer claimed and formed an
epoch. No protocol rule changes. Testing: `docs/how-to-guides/development/TESTING.md`.

**See**: plan 30 §M10;
[Durability and failover — flexible continuation epochs](../reference/features/durability-and-failover.md#flexible-continuation-epochs);
[`crates/authority/src/core/promise.rs`](../../crates/authority/src/core/promise.rs),
[`crates/store-s3/src/heartbeat.rs`](../../crates/store-s3/src/heartbeat.rs),
[`crates/net/src/epoch.rs`](../../crates/net/src/epoch.rs);
model `crates/model/src/flex.rs`. Amends ADR-12's all-members rule.

## ADR-23: Delegated sub-sequencers over one log

**Superseded in part by [ADR-40](#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay)
(plan 46 stage 1)**: a grant goes to a *node* and covers a set of
subtrees under one stream, one group and one cut (`DelegateNode`,
`SubtreeReleased`, `DelegateNodeGroup`, `DelegateNodeEnded` replace
`Delegate { dir, node, gen }`, `Recall`, `RecallCut`, `DelegGroup`); no
delegate is lone; placement is sticky (a long dwell, recall by request)
and far writers hold non-stealable grants released by the holder. The
one lease, one log, the ownership walk, cross-subtree recall instead of
2PC, and the HLC-stamped shared parents stay.

**Context**: one lease and one sequencer for the whole namespace capped
throughput at one node's store writer, and every other writer paid a
round trip to it (a WAN round trip across continents). Only one node
ever ran at local speed. The earlier per-subtree log partitions (removed
in plan 29 M0a) had needed a linked two-record commit, with its own
recovery rule, for every rename across partitions.

**Decision**: keep one root lease in S3 and one log, and let the root
delegate subtrees to their dominant writers over P2P.
- `Delegate { dir, node, gen }` and `RecallCut { dir, gen, through }`
  records keep a replicated delegation table (the end of a generation
  carries its cut: plan 43 C2). Delegations never overlap, and there is
  no sub-delegation. A grant lasts `CONSTELLATION_DELEGATION_TTL_MS`
  (5 s), is renewed by the delegate, and is capped by the root's lease.
- A dentry belongs to the delegation containing its parent; an inode's
  keys belong to the delegation containing its primary link's parent.
  An op whose keys span two owners is cross-subtree.
- The delegate validates against its replica (authoritative for the
  subtree, since every write there goes through it), journals as
  speculation (ADR-19), acknowledges under its own durability layer (a
  backup chosen by RTT to the delegate, or Layer A), and streams its
  transactions in order to the root.
- The root appends a delegate's stream in order, after checking the
  generation, without re-validating. A forward carries `deps` (the
  delegate stream positions the requester has observed), and the root
  appends a transaction only once everything in its `deps` is in its
  replica, so no replica ever holds a record whose causes are missing.
- Cross-subtree ops (renames and hard links across delegations, `rmdir`
  or rename of a delegated root) go to the root, which **recalls** the
  involved delegations first: the delegate drains its stream and stops,
  or is outwaited by its grant's TTL. The root then executes the op
  alone. There is no two-phase commit.
- **Placement** generalizes ADR-15: the root sees every op's origin and
  delegates the *topmost* directory that one node dominates (at least
  70% of its ops over a 30 s window, above a rate floor), recalling
  when the share stays under 50% for a dwell. This follows Ceph's
  finding (Mantle, SC'15) that metadata load should move to its
  dominant writer rather than be spread.
- **Hot shared directories** (plan 30 M12): parent attributes merge
  commutatively (HLC timestamps with `max`, `nlink` as deltas), creates
  and unlinks hold their parent *shared*. (A directory could also be
  split into up to 16 name-hash ranges, GIGA+; plan 46 D5 deleted that, ADR-38.)
- Offline designations are non-stealable delegations: the same
  machinery without TTL expiry.

**Consequences**: a node writing its own subtree runs at local speed and
S3 request counts do not change, since there is still one log. The
cost moves to cross-subtree ops (a recall round trip, or a TTL wait if
the delegate is gone) and to the root, which must stay reachable to
append streams. The root lease stays put while any delegation or lock
grant is live. No delegation exists inside a continuation epoch.
(Hash-range splits of a hot directory, once part of this decision,
measured slower on real names and were deleted by plan 46 D5, ADR-38.)

**Rejected**: per-subtree partitions with their own logs (ADR-5's
original plan; cross-partition ops need distributed commit).
Multi-appender logs or CRDT metadata (ADR-14). Two-phase commit for
cross-subtree ops (recall is simpler and cross-subtree ops are rare in
the target workloads). Spreading load across sequencers by hashing
(it destroys locality; every writer would pay a hop). Leaseless
optimistic commits (ADR-28).

**See**: plan 30 §M11–§M12;
[Delegations](../reference/features/delegations.md);
[`crates/authority/src/core/delegate.rs`](../../crates/authority/src/core/delegate.rs),
[`crates/authority/src/core/placement.rs`](../../crates/authority/src/core/placement.rs),
[`crates/meta/src/delegation.rs`](../../crates/meta/src/delegation.rs),
[`crates/meta/src/hlc.rs`](../../crates/meta/src/hlc.rs);
model `crates/model/src/delegation.rs` (the model `hotdir.rs` went with the splits, plan 46 D5).
Amends ADR-5, ADR-14 and ADR-15.

**Amended (a stuck core and delegations, plan 41)**: both ends of a
delegation's renewal are steps of an authority core, and a core stuck in
one step (a metadata-store write behind a slow journal write) renewed or
answered nothing, so a delegation was reclaimed and lapsed with both nodes
alive. Two lanes beside the cores keep it: the delegate's, which sends the
renewals the stuck core cannot (`deleg_lane`, registered with the core and
counted as a late answer, honoured from the lane's own send), and, at the
root, its P2P service answering the renewal itself while the root's driver
is stuck (`deleg_lane::answer_root`): the generation's window lives in one
shared table (`DelegWindows`), extended by a `max` by the core and the
answerer alike, and **closed inside the core's step** by whatever ends or
shortens it or after which the core would grant no more (a recall, a seal,
the end, an epoch, the lease gone); the expiry decision reads the clock
inside the table's guard and closes in the same critical section, so a
window extended after a step took its `now` is re-armed, never reclaimed on
the stale read. The answer rests on the lease certificate the core publishes
at the end of every step (usability, the cap by the lease, the freshness rule
of a tenure that can be taken over early, the lease mark) and on a lock side
that has nothing to hand over; it carries no lock content, and the delegate
applies it only as an extension of a grant it already serves. Every
extension is one the core could have made then. Checked by the delegation
model (`Stall`, `LaneRenew`; the lane extending a closed slot, or without the
cap, violates `recall_safety`, the design is clean), the simulator
(`delegated-core-stall-root*`) and the harness (`delegate-store-stall` with
the root stalled). A root with a backup answers only within
`backup_takeover_ms` of a proof of liveness, and a stuck core makes none: the
lane proves its own with one read of the lease object, off the core, dated at
its send and judged by holder and epoch as the core judges its own (plan 41
D3; ADR-25's amendment has the argument). Same pattern for lock grants:
ADR-25's amendment.

## ADR-24: The hybrid S3 inbox for writes without a P2P path

**Context**: with P2P off, or with no path to the holder, every write
from a non-holder had to move the lease through S3. Alternating writers
then ping-ponged it, which capped a P2P-off cluster at 41–57 ops/s and
disturbed the holder's own work for every sporadic write.

**Decision**: a requester with no P2P path to the holder forwards
through the bucket, and moves the lease only when its demand is
sustained.
- "No P2P path" means P2P is disabled, the holder is not in the peer
  directory, or an outage to it (a failed dial, or a transport error
  that evicted the connection) has lasted longer than
  `CONSTELLATION_INBOX_P2P_GRACE_MS` (3 s) with nothing heard since. A
  slow reply on an open connection is never an outage.
- Ops, with their rids, are batched into CAS-created objects
  `inbox/<epoch>/<node>/<n>`. The holder polls each requester's next
  batch with one GET on an adaptive schedule (hot after a hit, a warm
  ceiling for a minute, then the sync loop's idle ceiling) and polls
  nobody it is P2P-connected to.
- Outcomes ride the log: `Completed { rid }`, or `Refused { rid, errno }`,
  plus an `InboxAck`. The requester already tails the log, so it reads
  its outcome there. Recording refusals (later extended to every
  definitive refusal, ADR-18) is required here because a successor's
  drain and a requester's re-submission can both re-read the same rid.
- A requester whose inbox-answered ops in a 10 s window reach 8, or
  whose round trips add up to 1.5 s over at least five ops (the single
  slowest left out), *escalates*: it asks for the lease through the
  ordinary `wanted_by` path and keeps using the inbox until the lease
  arrives. (Plan 30 M13 shipped 20 ops and 3 s; M5 retuned them.)

**Consequences**: a sporadic write from a non-holder costs a few S3
round trips and leaves the lease alone. A create storm still moves the
lease, as before, because Linux serializes creates in one directory:
each op is one sequential inbox round trip, and no batch can form. An
idle P2P-off cluster costs the holder one GET per requester per cold
interval. Cluster locks and `cto=strict` ReadIndex do not use the inbox
(ADR-25, ADR-20). `CONSTELLATION_INBOX=off` restores the pre-plan-30
behaviour.

**Rejected**: the inbox as a full replacement for lease movement. Plan
30 M13 measured it: under a per-directory create storm the inbox cannot
batch and loses to moving the lease. Polling every requester at a fixed
fast rate (S3 cost grows with node count while idle). Unrecorded
refusals on the inbox path: the Stateright model found both a drain
without rid dedup and undeduplicated refusals executing an op whose
caller had been told `EEXIST`.

**See**: plan 30 §M13;
[Forwarded mutations — the inbox](../reference/features/forwarded-mutations.md#the-inbox-forwarding-without-p2p);
[`crates/authority/src/core/inbox.rs`](../../crates/authority/src/core/inbox.rs),
[`crates/store-s3/src/inbox.rs`](../../crates/store-s3/src/inbox.rs);
model `crates/model/tests/inbox.rs`.

**Amendment (2026-11-17: an ended escalation does not move the lease)**:
a link outage that has ended must not move the root's lease; real sustained
demand still does, after the wanted grace. The harness (`delegate-partition`,
under host load) showed the root handing its lease to a delegate whose inbox
escalation had asked while the link was down. Three rules follow.
- An escalation never asks over P2P. Its acquisition asks through S3 only
  (`wanted_by`), which the holder honours after the wanted grace. A P2P
  `LeaseRequest` is served at once, and the first thing heard on a healed
  link was that ask, which the "holder reachable again" rule could not beat.
- A `wanted_by` registration is withdrawn when the escalation ends (the demand
  fell off, or the holder is reachable over P2P again), and only a name the
  escalation itself registered. The withdrawal waits for its own registration
  swap and for any acquisition in flight, skips when a new escalation began,
  swaps on the tag it read (a renewal that wins makes it read again), and is
  tried again with a backoff, a bounded number of times, when S3 fails. The
  holder takes the body's `wanted_by` as it reads it and does not carry over a
  name the body dropped.
- A name an inbox batch gave (`wants_lease`, no S3 record) expires at half
  the wanted grace (and no more than the escalation window) after the last
  batch, with the grace it started. A single batch of a detour cannot then
  carry the grace to its end by itself; the one window left is a holder round
  that releases between the end of a long escalation and the landing of its
  withdrawal (one S3 read and one swap). The durable signal of sustained demand
  is the body registration: it stands until withdrawn, and the escalation's
  acquisition adds it again within `escalate_retry_ms` when it is missing; a
  note that lapses between sparse batches cannot starve a genuine wanter.
- A registration is tracked by a generation. A withdrawal acts only on the
  generation it started with: an answer that comes after a newer registration
  (a new escalation that began, registered and maybe ended meanwhile) leaves
  that registration's state alone, and its own escalation's end withdraws it.
  An escalation that finds its name already listed (a registration whose
  answer timed out and landed late) claims it, unless another acquisition of
  the node owns it; after a registration that timed out in doubt the
  withdrawal reads again, after a wait, until a read shows a lease tag other
  than the one the in-doubt swap was made against (the swap is conditional on
  that tag, so it usually can no longer land), at most eight times, before it
  calls the name gone. The hole is usually closed when the tag moves within
  that bound (a holder renews within half a TTL). It is narrowed otherwise: a
  swap that lands after the bound leaves the name until a later escalation
  claims it. A tag can also repeat (an S3-compatible ETag is the MD5 of the
  body, so a `wanted_by` add and its remove between two renewals restore it;
  a renewal always changes the bytes), and the wait may then end early. In
  both cases the effect is one unwanted lease move after a wanted grace, with
  no integrity loss: the settle writes nothing, and an equal ETag means an
  equal holder, epoch and expiry.

Who holds the lease is still decided by CAS and TTL alone; none of this writes
a holder field.
See [DESIGN.md, leases are sticky](DESIGN.md#one-log-one-root-lease),
[Forwarded mutations — the inbox](../reference/features/forwarded-mutations.md#the-inbox-forwarding-without-p2p),
`crates/authority/src/core/inbox.rs` (`withdraw_wanted`, `noted_ttl`).

## ADR-25: Cluster locks are leased grants from the owning sequencer

**Context**: `flock` and `fcntl` were node-local, so SQLite or any other
lock-based application on two nodes could corrupt data. DESIGN.md's
strict mode (cross-node byte-range locks) had never been built.

**Decision**: `--locks cluster`, the default whenever P2P is on.
- The owning sequencer of a file (the lease holder, or the delegate of
  its subtree or range) grants whole-file shared or exclusive *grants*
  to nodes; byte ranges and lock owners are resolved on the node under
  its grant.
- Grants are leased (`CONSTELLATION_LOCK_TTL_MS`, 20 s), capped by the
  sequencer's own authority, and use read delegations' time discipline:
  the node honours a grant until `sent + ttl − margin`, the sequencer
  outwaits it until `granted + ttl + margin`.
- A node whose grant lapsed fails I/O on the files it holds locks on
  with `EIO` until they are unlocked or a new grant arrives (NFSv4's
  fencing rule), and fences the lock's *owner* (its process and the
  processes it started) on every file of the mount until the owner's
  locks are gone: an application guarding other files with the lock
  (git) must not write on without it. The TTL is long (20 s) so that
  lapses are rare; a crashed holder costs its waiters `ttl + margin`.
  Renewed half-way through its window, a grant is sure to survive a
  *stop* of its holder (a partition, a frozen or dead process: nothing
  in it runs) only up to `(ttl − margin) / 2` (9.5 s), and one up to
  `ttl − margin` (19 s) only right after a renewal, never a whole TTL.
  A stall of the authority core alone (a metadata-store write behind a
  slow journal write) is no longer such a stop: see the amendment below.
- Each mutation of a lock owner carries a fencing token (Chubby's
  sequencer, Kleppmann's argument): its grants, the end of the window
  its node honours them for and what that window had left when the
  operation left the node. A sequencer that holds the grant (its
  minter) judges it exactly, live or ended; any other refuses it once
  its own wall clock reaches the end or its honour clock reaches its own
  receipt plus what was left (plan 43 C7b), so an operation admitted
  before a lapse and delayed past it never lands: safe with either the
  offset below the margin or the operation's one-way delay below
  `2 × margin`. A
  window, not only an id, because the sequencer executing a write often
  did not mint the lock (a delegated subtree under a root-owned lock
  file): checking the window costs no round trip to the minter and no
  revocation broadcast.
- A conflicting request recalls the other grants; a recalled node
  flushes the file's dirty data before it releases. The next grant
  carries a position the new holder waits for, and it drops its kernel
  cache of the file, so lock-protected read-modify-write works across
  nodes. The position covers every file, not only the locked one: a
  release carries the releaser's session frontier (every reply its
  clients got, and a root holder's unshipped journal), the owner joins
  it into every later grant of the file, and the new holder makes it
  its session watermark (EC2 campaign 4 B-1: git's refs under an
  `flock` turn file).
- Grants are cached after the last unlock, so an uncontended re-lock
  costs nothing.
- After a fast takeover, the successor waits out a grace period and
  accepts reclaims; after a TTL takeover every old grant has already
  lapsed. Locks never go through the S3 inbox.
- The grant table moves with a delegated subtree. The handoff rides a
  renewal reply, which the delegation's recall can overtake or which can
  be lost, so the root keeps a copy of what it handed. It re-sends the
  copy with every renewal and takes it back into its own table if the
  delegation ends without returning it. A grace period left at the root
  would not follow the subtree to its next delegate. So a delegation's
  first renewal also carries what is left of any root grace over its
  subtree, for example after a takeover of a released lease.

**Consequences**: lock users get correct cross-node exclusion by
default; workloads that never lock pay one atomic load per I/O; a single
node pays about 10–30 µs per lock/unlock pair. A blocked lock wait
cannot be interrupted (fuser 0.18 delivers no `FUSE_INTERRUPT`), there
is no deadlock detection, and a process's `flock` and `fcntl` locks on
the same file conflict with each other. With P2P off the mode is
`local`, and an explicit `--locks cluster` fails the mount.

**Rejected**: `local` as the default (silent corruption for the
applications that lock). Locks through the S3 inbox (one S3 round trip
per lock operation and renewals as S3 writes would make SQLite unusable
and fence I/O whenever S3 is slow). A separate lock server (ADR-2).
Byte-range state at the sequencer (more traffic for no benefit: ranges
are resolved where the processes are). A reclaim grace after a TTL
takeover (unnecessary: grants are capped by the lease they came from).

**See**: plan 30 §M14;
[Cluster locks](../reference/features/cluster-locks.md);
[`crates/authority/src/core/locks.rs`](../../crates/authority/src/core/locks.rs),
[`crates/meta/src/locks.rs`](../../crates/meta/src/locks.rs),
[`crates/cli/src/locks.rs`](../../crates/cli/src/locks.rs);
model `crates/model/src/locks.rs`. Amends ADR-4.

**Amended (close and release)**: the kernel drops nothing at close for
the locks it forwards: `FLUSH` (every `close(2)`, waited for) drops the
closing process's POSIX locks, and `RELEASE` (the description's last
close) its OFD and `flock` locks. `RELEASE` is sent after `close(2)`
returned, in the background, so a request served before it saw a closed
description's lock (`EAGAIN` where local file systems grant). A
non-blocking request or a test whose only conflicts are such locks now
waits for their `RELEASE`, for at most
`CONSTELLATION_LOCK_CLOSE_WAIT_MS` (100 ms) from the `FLUSH`, and never
more than that from the request itself (closes of the description's
other descriptors keep coming in a shell loop that holds the lock), and
a non-blocking request refused only because an earlier turn's
operations are still in flight under the grant (the release's
publication, or an op whose tag ends just after its answer) waits for
them as a blocking one does, within the same bound. A mount served by
a single worker takes no wait for a closed description: the kernel's
queue order serves the `RELEASE` first, and the wait would hold the
worker it needs. Rejected:
dropping OFD and `flock` locks at `FLUSH` (a `dup`'s close would drop
them while the description stays open); waiting for every `RELEASE` in
flight (a `dup`'s close is followed by none, and the daemon cannot tell
the last close from the others). See
[Close and release](../reference/features/cluster-locks.md#close-and-release).

**Amended (concurrent operations)**: a new turn on a node waits only
for what the earlier turn counts as done and may still land at the
minter after the new turn's writes — a close's (`FLUSH`, `RELEASE`)
publication of the file under the grant, and an operation tagged with
the grant that ended in doubt, pinned from the moment it is found in
doubt, before its answer. It no longer waits for every tagged operation
in flight: the fencing token is per process, so another thread's
operation (or, through xcheckfs, any mirrored application's) carried
the grant, and under load a non-blocking lock nobody held waited for it
past `CONSTELLATION_LOCK_CLOSE_WAIT_MS` and answered `EAGAIN`. An
operation still waiting for its answer is concurrent with the unlock;
the release still waits for it. What makes the narrowing safe beyond
that: the node commits one file's publications one at a time (its
operation lock), so a new turn's commit of the file is never sent
before an earlier one was answered, and a stale commit replayed later
is refused by its manifest base. Residual: an operation of the same
process that ended in doubt, on any file, still pins the grant for up
to its window, and a non-blocking request answers `EAGAIN` meanwhile.
Rejected: an unbounded wait for every
tagged operation (correct answers, but `F_SETLK` would stall behind an
unrelated `fsync`, for as long as an S3 outage lasts).

**Amended (a publication ends with its commit)**: a close's publication,
which a new turn on the node waits for, ends when its manifest commit is
answered, as the turn rule above says; under `--write-mode through` on
the sequencer the close then waits for the file's chunks to reach S3,
and that wait no longer counts. Nor does it hold the file's operation
lock: the lock orders the file's publications (one commit at a time)
and an mtime set against them, and that order is settled at the commit.
The upload is what the closing caller waits for, as `through` promises;
whoever needs the chunks in S3 next (an `fsync`, a lock release's flush,
the next `through` close) drains the file's pending chunks itself.
Before, both lasted through the upload: a non-blocking lock of the next
turn behind a close waited up to `CONSTELLATION_LOCK_CLOSE_WAIT_MS` and
answered `EAGAIN` with no lock in the way when an upload took longer,
and every read, write and close of the file queued one upload per close
(xcheckfs `lock_traffic_concurrent_with_io`, four threads opening,
writing and closing one file, timed out at 60 s on a loaded host). The
release ordering is unchanged: a recalled grant's release runs its own
flush first, which drains the file's pending chunks (sharing the
close's uploads in flight) and syncs the journal before the grant
moves.

**Amended (renewals on a fast tenure, plan 41 L0)**: a root whose tenure
can be taken over before its lease expires (a listed backup, or
`ack=s3`) extends a window it promised (a lock grant's renewal, its own
grants' included; a reclaim; a delegation's renewal) only as a new grant
is made: within `backup_takeover_ms` of the send of an S3 request that
proved the tenure, on a lease marked as granting. The successor's grace
covers no more. Renewals had checked only that the lease was usable, so
a root its backups had sealed, still reachable from lock holders, kept
renewing (its own grants and its peers') until it noticed the
deposition, up to `lock_ttl` past the successor's grace, and its
delegates kept granting in a subtree the successor reclaimed (the
model's `fast_takeover_renewals_without_the_probe_violate`). A renewal
decided on stale liveness is applied to the owner's table and its answer
held behind one lease read, sent once the read shows the tenure still
holds (a proof sent after the decision covers it) and refused
(`NotOwner { 0 }`; a delegation's answer dropped) if it shows a
successor. A root that cannot reach S3 therefore renews nothing: cut
longer than about `(ttl − margin) / 2`, its tenure's grants lapse even
while its backups acknowledge (before, they lasted until the lease
ran out). After a fast takeover, the successor outwaits an inherited
delegation `backup_takeover_ms` longer than the reclaim horizon, as its
lock quarantine adds that window. A lone node, and any `Local` tenure
without backups, is unchanged: no read, no wait. Rejected: answering `NotOwner { 0 }` at
once (each holder would re-read the lease from S3 and send again, the
same round trip, for every holder); a shorter TTL instead of the read
(a window still decided without a proof). See
[Leases, renewal and fencing](../reference/features/cluster-locks.md#leases-renewal-and-fencing).

**Amended (the token at the write, load review F1)**: an executor
checks the fencing token where the write happens: inside the
operation's own store transaction, with the store's writer lock held,
on its clock read there. The check before the operation stays, as an
early refusal. Before, that earlier check was the only one. It ran
before the operation waited for the writer lock: a FUSE thread behind
a slow journal write, or a core step that took its `now` before it
waited. A grant could end during the wait, the next holder be granted
and write, and the stale write then land and be answered `OK`. For
data, that was the next holder's read-modify-write rebased over it
(`commit_manifest_with_rebase`), silently losing an acknowledged
write. Then the order between the check and the next grant: a write
that passed the check *pins* its grants until it commits, which can
still take seconds. A position the node reports as covering what it
executed (a grant's floor or position, an outwait's cut, a delegate's
stream head, a delegate's release cut) first waits for the pinned
writes under grants no longer live in its table — ended there, or, for another sequencer's grant,
past its token's window (earlier, no cut it reports can settle a
barrier that needs the write, so a delegate's renewal does not wait for
every commit in flight). They hold the writer lock, so taking it once is
the wait. A write that checks later is refused (the grant ended at its
minter, or its window is over elsewhere). So every write that passed
a check is under the next holder's floor. That held only for outwaits
and same-node releases. A release after an operation tagged with the
grant ended in doubt has no position for that operation, which may
still be committing at its executor. Such a grant is not released
while that op is unresolved (its `Completed` or refusal not yet in the
node's replica): the node drops it and its owner outwaits it, whose
barrier waits for the cut. An owner's own grant that runs out unreleased while
one of its operations tagged with it is in flight or in doubt leaves
the same barrier. The FUSE fast path also re-checks its lease, or its
delegation, inside the transaction. One that ran out sends the op
through the core rather than journaling a row a takeover would strand.
Rejected: re-checking only with a fresh clock after the lock is taken
(the commit can still outlast the window or follow the next grant);
holding the lock table's mutex across the commit (every lock operation
would wait for disk writes); bounding the commit's duration (a blocked
`write(2)` has no bound). See
[The fencing token](../reference/features/cluster-locks.md#the-fencing-token).

**Amended (renewals off the core, plan 41)**: the renewal of a grant was a
step of the node's authority core, and the core's step writes the metadata
store synchronously, so a store write that waits seconds on the device (a
FUSE writer's slow journal write holding the writer lock, the core's
priority write behind it; the xcheckfs run of 2026-10-13: 18 s and 24 s on
one node) lapsed the node's grants and fenced its lock owner with `EIO`
although nothing was wrong with the node but a slow disk. A **renewal lane**
beside the core now extends windows from memory alone — the lock tables
the FUSE threads already share — under a **certificate** the core publishes
at the end of every step, before the driver dispatches the step's actions
(`Core::lock_lane_view`, `crates/authority/src/lane.rs`). It renews this
node's own grants at its own owner table (one `LockTables` critical
section, `renew_own`) and sends `LockRenew` for the grants it holds at an
owner, applying `Ok` answers from the send as the core does; it never
grants, reclaims, refuses, releases, drops a grant, routes, touches the
store or logs, and reports every result to the core, which decides the rest.
It runs always (so every lock workload exercises it).

*What it may judge*: own grants only under the certificate — the root lease
held, usable and not fenced, no continuation epoch, no delegation (checked
live), not resuming, no unmarked release or final mirror — `now` below the
lease's usable end, and, for a tenure that can be taken over early, an S3
proof of liveness within `backup_takeover_ms` and a marked lease (the L0
freshness rule); held grants at a remote owner without such conditions
(routing is liveness only: a wrong owner answers `NotOwner`, which the core
handles), until the driver has been stuck `CONSTELLATION_LOCK_LANE_MAX_STALL_MS`
(120 s).

*The argument*: every extension at `t` is one the core could have made at
`t`. One process, one clock; the lane extends a record only if it is live
under the tables' mutex and every core decision that ends a record is one
critical section of the tables (`forget_outwaited_if_expired`,
`drop_held_if_lapsed`, `renew_own`: plan 41 L1), so it precedes or follows
an extension, never straddles it; the authority facts are time-bounded and
enforced by the lane (the cap, the freshness window) or withdrawn by the
certificate of the step that changes them, published before the step's
actions (a release's CAS, an epoch's recall) go out, so any extension
precedes the change and the successor's grace covers it.

*Checked by*: the lock model (`Stall`, `LaneRenewOwn`; the lane ignoring the
cap, ignoring a fast tenure's freshness, or — together — keeping its
certificate through a release and reviving dropped records, each violates
`mutual_exclusion`; the design with stalls, backups, TTL and released
takeovers is clean), the simulator on every lock configuration
(`locks-core-stall*`), the unit tests of the lane and of the certificate
(`lock_lane_core_tests`), and the harness (`lock-stall-lone-node`,
`lock-store-stall-holder`, `lock-store-stall-past-lease`).

*The root's own proof of liveness (plan 41 D3)*: a tenure that can be taken
over early answers only within `backup_takeover_ms` of an S3 request that
proved it live, and a stuck core makes none. While the core is stuck (and
not hung), the lanes that find only that proof stale (the lock lane's own
renewals, the delegation answerer) ask for a read of the lease object,
off the core, at most one started per stagger (a quarter of the window),
overlapping, the next following a stagger after the last while a renewal
waits (amended 2026-10-31, below); a read that names
this node at the certificate's epoch is a proof as of its **send**, judged
by the unchanged freshness rule at the answer; any other reading withdraws
the epoch's proof and ends its answers. A successor takes the tenure only
by a lease CAS and quarantines from its marker, so a read served before
the CAS, and an answer within the window of its send, is covered exactly
as the core's own proof is.

*Amendment (2026-10-31): the proof's reads overlap.* One read per window
made the proof as likely to fail as one lease GET is to miss the window,
twice or three times in a row: when the GET's round trip nears
`backup_takeover_ms` (a slow S3), a root whose core stalled lost its
delegates' grants although it held its lease throughout (the simulator's
`delegated-core-stall-root-backup` under lease GETs of 0.8 to 1 s against a
1 s window: 249 of 2,000 seeds). Now a read is started at most once per
*stagger*, a quarter of the window: a renewal that arrives within a stagger
of the newest read joins it and a later one starts the next; while renewals
wait, the next read follows a stagger after the last whether or not another
renewal arrives (`RootProbe::follow_up`); a read that proves nothing hands
its renewals to the next one still out, and one that proves the tenure live
also wakes the older reads' renewals. At most four reads are out at once, a
GET per stagger at most and only while the core is stuck and a renewal
waits (a window at most after the last one asked). The argument is
unchanged: each read is dated at its own send and judged by the same rule,
so more reads change how often a proof is had, never what it proves. Not
closed: a GET slower than the window every time proves nothing, by design;
the residue is a grant renewed a few hundred ms late (1 of 2,000 seeds), and
a proof that does not ride the lease GET (the backup's answers to the
holder's off-core beats) is the follow-up.

*Not covered, on purpose*: a **stalled owner's** peers' grants (answering
their renewals off the core, and the restart horizon's lead: follow-up L5);
`ack=s3` holders, deposed on the core's silence;
a stall past the root lease (the grants end at its usable end); a hung core
(past the bound). *Rejected*: asynchronous store writes in the core (a
rewrite of the step discipline), bounding the core's blocking (timeouts
on a write that cannot be abandoned), a second lease renewer (it races
the core's CAS tags), and the journal's `write(2)` outside the store's
single-writer lock (vendored fjall change 10, plan 41 §4 D8: decided on
2026-10-22, withdrawn by the maintainer on 2026-10-23 after its review). A
commit can drop the lock across its `write(2)` only by publishing before its
bytes reach the OS, which lets the shipper or a backup read a commit a crash
then loses; restoring that order removes every gain, since a later commit
may depend on the stuck one and the kernel's inode lock serializes the
journal's writes anyway (the core's 12 s stall waited 62 µs for the lock).
The same pattern, for delegations, is `deleg_lane` / `DelegWindows` (the
delegate's renewal lane, and the root's answer off its core, plan 41 R).

**Amended (latency, not errors, across a failover; plan 43 C7-F)**: a lock
request or a lapsed grant used to fail where the owner could not act yet: a
non-blocking request in a grace got `EAGAIN`, one at a stale owner (cut from
S3, its lease not over) `ENOLCK` after three `Busy` answers, one at an
unreachable owner `ENOLCK` once its attempts were spent, and a grant that
lapsed across a root failover fenced its owner with `EIO` from the lapse
whether or not anyone else was granted the lock (25 of 50 reads of the
harness's in-process locker at a 20 s lease). The maintainer decided
(plan 43 §11 Q18, 2026-10-18; C7-F F-c) that these cost latency:
- *F-b*: a request for a lock nobody holds waits out the grace, the new
  tenure's floor, a barrier, a delegate's short authority, a stale owner and
  an unreachable one (asked again as a fresh request, routed to the
  successor once the lease names it), all under one bound from the
  request's start, `lock_owner_wait_max_ms = ttl + margin +
  acquire_retry_max + lock_grace_wait_max` (112.5 s at the defaults), then
  `EAGAIN`; a signal ends it with `EINTR`; a conflicting grant still
  answers `EAGAIN` at once. The wait holds no frontend thread.
- *F-c*: a grant that lapses while local locks or an unpublished write rest
  on it is *lapsing*: the I/O that would be fenced is parked and asked again
  once the verdict is in, the holder sends late renewals, and the owner
  admits one only where it can prove no conflicting grant was issued since
  (a *settled* record in its table or in a bounded memory of outwaited
  records that every change letting another node act on the inode forgets,
  or, at a fast successor, the old root's *final mirror* of the lease body
  it replaced). Refused, or unanswered within the same bound, the fence
  applies from the end of the grant's window as before.

Checked by the lock model (`late_reclaim` and the three naive variants
`late_admit_unknown`, `late_admit_nonfinal`, `late_lapsed_unsuperseded`,
each violating mutual exclusion), the simulator and the harness
(`s3-cut-holder-failover-with-locks`). *Rejected*: reclaiming an unknown late
grant inside a grace (the old owner may have outwaited it and granted
another node the successor never heard of). Plan 43 C4 moves grants into
the log and replaces the final mirror with it. See
[Cluster locks](../reference/features/cluster-locks.md); PROGRESS, "a stale
or unreachable owner is a wait" and "a lapsed lock holder parks instead of
failing".

## ADR-26: Exact chunk-location reconciliation replaces bloom digests

**Context**: peers learned each other's cached chunks from bloom-filter
digests (~1% false positives). Bloom deltas are add-only, so an evicted
chunk stayed advertised until its bucket's next snapshot, and every false
positive cost a peer round trip before the fetch fell back to S3.

**Decision**: every node keeps an exact mirror of each peer's published
chunk set (clean or pinned chunks, keyed by the first 8 bytes of the
hash). Pushed deltas (`CacheSetDelta`) keep mirrors current, a small
summary heartbeat (`CacheSummary`) detects drift, and range-based set
reconciliation (Negentropy-style additive range fingerprints over
aligned 16-ary hash-prefix ranges) repairs any gap over a direct stream.
`CONSTELLATION_COOP_DIGEST=exact` is the default; `bloom` stays
available.

**Consequences**: zero false-positive peer fetches by construction (the
`peer_false_positives` counter makes this checkable). Removals propagate
within one publish tick (250 ms). By design, steady-state digest traffic
is a ~150-byte summary per interval plus a few bytes per changed chunk.
That is not yet confirmed by measurement: the only comparison run
(`coop-digest-compare`: 3 nodes, heavy churn, a 1 s digest interval
instead of the default 30 s) measured about 2.4 kB/s of fleet digest
traffic in exact mode against about 0.65 kB/s for blooms, with zero
false positives in both and fewer stale misses in exact mode. The bloom
code therefore stays until a production-interval measurement settles
it. The cost is
receiver memory: 8–12 bytes per peer chunk, which exceeds the bloom
mode's 4 MiB-per-peer cap beyond ~350k chunks per peer; a peer with more
than 8M chunks is not mirrored. An initial sync costs about 7 bytes per
key. Upload existence hints ask the exact mirrors too, so they no longer
spend HEADs on bloom false positives. The protocol carries no safety
state: a wrong mirror only costs a declined fetch.

**Rejected**: the `negentropy` crate (40-byte items, a sealed vector
that re-seals on every change, and symmetric union-sync rather than an
asymmetric mirror with removals). Rendezvous hashing (it decides where a
chunk *should* be, not where it is). Keeping blooms as the default (the
false positives are exactly what the counter was built to eliminate).

**See**: plan 30 §M15;
[Cooperative cache membership](../reference/features/cooperative-cache.md);
[`crates/net/src/reconcile.rs`](../../crates/net/src/reconcile.rs),
[`crates/cli/src/coop/exact.rs`](../../crates/cli/src/coop/exact.rs).

## ADR-27: Portable S3 only, and one bucket

**Context**: plan 28 §P12 proposed an optional latency tier on S3
Express One Zone: a directory bucket for the hot commit chain and WAL,
with single-digit-millisecond latency and appendable objects. That tier
is AWS-only, lives in one availability zone, costs about 7× as much to
store, and needs a second bucket. Plan 30 also considered buckets in
several providers or regions, for disaster recovery or as a quorum.

**Decision**: Constellation relies only on what every mainstream S3
implementation offers: GET, PUT, LIST and DELETE, plus `If-None-Match: *`
and `If-Match` on PUT. `fs create` preflights exactly these (it refuses a
backend without create-if-absent), and `doctor` probes them. Nothing
AWS-only is used: no S3 Express One Zone, no conditional DELETE, no
`RenameObject`. A filesystem lives in one bucket (under one prefix).
There is no second bucket for disaster recovery and no quorum across
buckets. Plan 28 §P12 is retired.

**Consequences**: the same binary runs on AWS S3, MinIO, R2, OVH and the
floci test backend, and every protocol can be tested against an
in-memory object store. Latency has to come from elsewhere: forwarding
to a sequencer and P2P delivery (ADR-14, ADR-20), delegated
sub-sequencers for locality (ADR-23), and durability layers matched to
the topology (ADR-21). With one bucket, a bucket outage is survived by
authority that already exists: held leases until their TTL, offline
designations, and continuation epochs (ADR-22). Durability beyond the
provider's own is the operator's business (bucket replication,
versioning); `doctor` reports versioning but nothing relies on it.

**Rejected**: an optional Express tier. It would be the only fast path
on AWS, untested everywhere else, and it adds a second bucket's failure
modes. Multi-bucket quorums (CASPaxos or Disk Paxos across providers):
every write would pay the slowest provider's round trip, and operators
would have to run several buckets for one filesystem.

**See**: plan 30 §2 (constraints 1 and 2) and §5; plan 28
[§P12](../plans/v1/done/28-s3-native-metadata-store.md#p12--optional-latency-tier-s3-express-one-zone)
(retired);
[`crates/store-s3/src/store.rs`](../../crates/store-s3/src/store.rs)
(`preflight`, `probe_conditional_writes`);
[Write-path hygiene](../reference/features/write-path-hygiene.md).

## ADR-28: Leaseless optimistic commits stay deferred

**Context**: plan 28 §P3 sketched writers committing without a lease:
CAS-create the next commit and, on a lost race, rebase structurally or
re-execute. That would remove the sequencer (and forwarding) entirely.

**Decision**: keep the lease-and-sequencer design. Plan 30 scales it out
with delegated sub-sequencers (ADR-23) instead of making commits
optimistic.

**Consequences**: a portable conditional PUT takes 28–190 ms depending
on distance to the bucket. The optimistic systems that work
(FoundationDB, Aurora DSQL, Tango, Aria) rely on a commit path in the low
milliseconds. At S3 latency, every conflicting write would pay one or
more S3 round trips, and a hot directory would livelock on retries.
Leases and forwarding keep the common case at local or LAN speed.

Revisit only if all of these hold:
- a real workload has no write locality, so ADR-23's placement cannot
  find a dominant writer or a hash-range split for it, and forwarding
  latency to the root dominates;
- a portable conditional PUT reaches the low milliseconds across the
  deployments that matter (ADR-27 still rules out an AWS-only tier);
- the structural rebase of plan 28 §P3 can run without the lease's
  fencing, including against a deposed holder's late batch.

**Rejected**: building §P3 now. It is the larger bet, and the benefit
appears only on workloads that ADR-23 does not already cover.

**See**: plan 30 §5; plan 28
[§P3](../plans/v1/done/28-s3-native-metadata-store.md#p3--concurrency-optimistic-commit-with-structural-rebase-leases-demoted).

## ADR-29: A state dir is taken over only from a process the kernel has already killed

**Context**: `mount` takes `daemon.lock` (`flock`) to decide between
becoming the daemon and attaching to the one that holds it. EC2
campaign 6 (finding B-1) showed that a held lock is not proof of a
daemon that will answer: a `kill -9`ed lease holder lingered as a zombie
whose last thread was stuck in the kernel, so its file table — the lock
and the `control.sock` listener — stayed alive, and every remount
attached to a listener nobody served and waited forever.

**Decision**: a lock holder is pinged before anything is asked of it,
every wait on it is bounded, and a holder that does not answer is
classified from `/proc`, not from a timeout. Only a process the kernel
itself reports as killed — thread-group leader a zombie and SIGKILL
pending, or every remaining thread past `exit_mm` — is taken over: its
lock inode is moved aside (the zombie keeps its lock on it) and the
mount becomes the daemon on a fresh lock. A holder that can still run
(sleeping, stopped by SIGSTOP, busy, or a zombie leader with live
threads) is never taken over; the mount fails within the attach timeout,
naming the pid and its state.

**Consequences**: a rejoining node never blocks its startup on a dead
predecessor, and the mutual exclusion the lock provides (one writer of
`meta.db` per state dir) is preserved without a liveness guess: the
only process displaced is one that can never run user code again. A
holder that is alive but wedged needs an operator (`kill -9`; if it then
lingers, abort its FUSE connection under
`/sys/fs/fuse/connections/*/abort`), and the next mount takes over.

**Rejected**: taking over on a timeout alone (a stopped or busy daemon
would be displaced while it could still write `meta.db`); never taking
over (the campaign's node could not rejoin until its kernel state was
resolved by hand).

**See**: `crates/cli/src/daemon_lock.rs`; the `stale-daemon-lock` and
`holder-kill-rejoin` harness scenarios;
[named filesystems](../reference/features/named-filesystems.md).

## ADR-30: `--cto bounded` stays the default

**Context**: ADR-20 built two close-to-open modes and left the default
to plan 30 M16, to be decided from real-S3 measurements. The EC2
campaigns measured both modes on AWS S3 (us-west-2) and on OVH (Milan)
with four nodes in one region.

**Decision**: `bounded` stays the default. `strict` remains a per-mount
opt-in (`--cto strict`, or `CONSTELLATION_CTO=strict`).

- **What strict costs.** Campaign 7 (`cb847f8`) timed 30 warm `stat`s:
  1.17 ms under `bounded` and 10.15 ms under `strict` on AWS, 1.07 ms
  and 10.19 ms on OVH. That is about 9× the per-op cost of `bounded`,
  roughly 0.3 ms more per `stat` (0.04 ms against 0.34 ms), the same on
  both backends. Under `strict` the kernel caches nothing (TTL 0), so
  each call reaches the daemon; a warm `bounded` `stat` is answered by
  the kernel. Campaign 4 (`edd3d5d`) found the same on cross-node opens:
  warm p50 0.15 ms against 0.39 ms, cold p99 44 ms against 77 ms. A lone
  sequencer pays nothing (campaign 6, one node: no difference).
- **What bounded gives up.** Nothing that the campaigns' correctness
  checks could see. Campaigns 7 and 8 passed every check under
  `bounded`:
  - concurrent 4-node first mounts (root owned by the mounting user,
    `mkdir` works);
  - the `O_CREAT` race and SQLite first touch;
  - exact lock counters after a holder kill, and the lock fence;
  - git under a `flock` turn lock: campaign 8 found 0 causal violations
    and 0 ref regressions in 568 checks on AWS and 246 on OVH;
  - 3 h soaks with faults, which converged byte for byte.

  Lock-coordinated sharing gets its cross-node coherence from the lock
  grant, which carries the releaser's frontier (ADR-25), not from the
  `cto` mode. Visibility under `bounded` was p50 28–34 ms and p99
  53–76 ms on AWS, and p50 about 210 ms and p99 250–350 ms on OVH.

**Consequences**: open- and stat-heavy workloads (builds, `find`,
`git status`, web serving) keep kernel caching and pay nothing for
close-to-open. Choose `strict` on the *reading* node when a reader must
see a `close()` on another node that it learned about out of band,
without a cluster lock between them. For example: a job on one node
writes output and signals a job on another node through a queue, an
HTTP call or `ssh`; a fleet serves files right after an uploader
elsewhere closes them. On one host, 12–16 of 80 `bounded` opens right
after another node's close saw the old content; `strict` saw none, and
campaign 4 found 0 stale reads in 1000 strict close-to-open iterations
on AWS and 300 on OVH. Strict costs one round trip to the sequencer on a
first open (one WAN round trip across continents) and about 0.3 ms per
call afterwards. With P2P off it guarantees only what is already in the
log.

**Rejected**: `strict` by default (its cost falls on every open and
`stat` of every workload, including the lock-coordinated ones that do
not need it, and it turns off kernel attribute caching). Switching modes
per directory automatically (not built; nothing in the measurements
called for it).

**See**: [Close-to-open modes](../reference/features/cto-modes.md#choosing-a-mode);
[RESULTS.md](../../bench/remote/RESULTS.md#plan-30-real-s3-results);
plan 30 [§7](../plans/v1/done/30-write-path-resilience-and-scale-out.md#7-close-out).
Amends ADR-20.

## ADR-31: The FUSE adapter keeps the kernel's lookup counts

**Decision**: the Linux FUSE adapter counts, per node id, the lookups its
replies hand the kernel (every successful `LOOKUP`, `CREATE`, `MKNOD`,
`MKDIR`, `SYMLINK`, `LINK` reply, counted before the reply is written) and
subtracts each `FORGET`'s count; it tells the view the kernel let go of an
inode (`Vfs::forget`) only when the count reaches zero. In doubt it keeps
the inode: a `FORGET` of more than was counted, or of a node id never
counted (except the root, whose reference comes from the mount), means a
reply's count was missed, and is logged rather than forwarded — a bounded
leak instead of a reap under a live reference. The counts cross a session
handover with the connection. The
view itself still keeps no lookup table: what it needs is "the platform
references this inode no more", and only the frontend can know.

**Why**: the view reaps an orphan it kept for the kernel's reference at
its `forget` (an unlinked file reopened through an `O_PATH` descriptor,
DESIGN §3 "Kernel references count as holds"), so a `FORGET` that gives
back only some of the kernel's lookups must not reach it. The kernel sends
such partial forgets for inodes it still holds: a dentry revalidation
whose `LOOKUP` names another inode than the dentry's forgets that answer's
one lookup, as does an entry the kernel fails to instantiate, and
`READDIRPLUS` force-forgets an entry it fails to link. The adapter used to
forward every `FORGET`, reasoning that the revalidation one names an inode
a name just led to, never an unlinked one; the `FORGET` is read later than
it is sent, though, and another worker can apply the `LOOKUP` and the
`UNLINK` of that inode's last name first. On two nodes of one filesystem
on S3 that answered `ESTALE` for 2 of 20 descriptors (plan 40 R2).

**Rejected**: no counts (plan 31 §6.11's choice: inode numbers needed no
table across a handover; the partial forgets do). Counts in the view
(every frontend would pay for one platform's protocol, and the view would
need the frontend's reply ordering to count right). Counting only while
`READDIRPLUS` is negotiated (the revalidation race exists without it).

**Consequences**: one shard lock and a hash-map update per entry reply and
per `FORGET`, about 32 bytes per inode the kernel holds; a reply the kernel
never processes keeps its inode until the session ends (a bounded leak,
never a premature reap). The handoff changed shape in place (the
maintainer's rule: no version bump): the first `daemon --upgrade` across it
rolls back to the old image, and the views take a remount to move.

**See**: `crates/frontend-fuse/src/refs.rs`; PROGRESS, "Fix: a partial
`FORGET` reaped an orphan the kernel still referenced";
[plan 40 §4.4](../plans/v1/done/40-readdirplus.md). Amends plan 31 §6.11.

## ADR-32: Logging never blocks a daemon thread

**Decision**: a daemon (`mount`, `serve`, a resumed `daemon --resume-from`)
never makes a thread wait for its log's sink. Every log line goes, under the
mutex the control ring already took, into the ring and into a bounded sink
queue as one `Arc<str>`; one writer thread (`cst-log-writer`) writes the
queue to stderr (`daemon.log`, a container's pipe, a harness `mount.log`) in
batches of up to 256 KiB. The queue is bounded in bytes
(`CONSTELLATION_LOG_QUEUE_BYTES`, 16 MiB by default): a line that does not
fit is dropped and counted, the incoming one (an ordinary line is admitted
within seven eighths of the bound, `WARN` and `ERROR` within all of it), and
one `log lines dropped` summary line, written outside `RUST_LOG`, marks the
gap once the queue is back under half. The writer starts only after the
daemonizer's fork; the queue is flushed with a bound at exit (1 s), before
the handover's `exec` (20 ms; what is left goes to the new image in a memfd) and
before an abort (500 ms), and a panic's message goes through the same queue.
The harness gives its daemons a 128 MiB queue and fails a run's verification
on any drop, so its log checkers never go silently blind.

**Why**: the 2026-10-17/18 investigation of delegations lost under a
co-tenant build on the same btrfs volume found five of the six core steps of
half a second or more spent in `LogWriter::write` (up to 12.55 s, one of
which lost a delegation by itself), and the holder's off-core heartbeat
thread blocked 7.25 s in stderr writes against a backup's 1.5 s takeover
window. A buffered `write(2)` to a busy btrfs waits for the page's writeback
(`folio_wait_bit_common`); `lazytime`/`noatime` do not remove that wait and
"logs on a fast disk" is advice an operator may not be able to follow (a
container's pipe, a single-volume host). The decision of 2026-10-14 (host
mitigations only, plan 41 §1) is reversed on that evidence: it was a
decision about which cost to accept, and a lost delegation is not one.

**Rejected**: a per-thread never-block mode for the threads that must not
stall (the evidence has the core, FUSE workers and tokio workers blocked
too). `tracing_appender::non_blocking` (one more allocation per line, a
bound in lines, a worker spawned before the fork, flushed only by a guard's
`Drop` that `exit` and `exec` skip, no level reserve, no in-log summary).
Dropping the oldest line (O(1) is the incoming one, it keeps the lines that
led into a stall, and it leaves one contiguous gap, marked where it
happened). Blocking, or waiting a bounded time, for `ERROR` (an error logged
by the core during a disk stall is exactly the case that cost a delegation).
`O_NONBLOCK` on fd 2 (a regular file ignores it; a pipe's lines split at
`EAGAIN`; the flags are shared with the parent). A separate logger process
(it would survive `kill -9`, but the in-process side still needs the queue
and it adds a process to supervise across the handover; a possible
follow-up).

**Consequences**: lines can be lost behind a stalled sink, counted
(`status` `log.dropped_lines`, `/metrics`) and marked in the log; so are the
lines of a write the sink refused (a full disk); a handover's `exec` loses
none: the unwritten queue goes to the new image in a memfd and is written
first (only a failed memfd falls back to a counted loss, plan 44 W6); the
in-memory ring `constellation log tail` reads keeps every line. A `kill -9`,
`SIGSEGV` or OOM kill loses what is queued (the lines of the last few
microseconds on a sink that keeps up; the harness flushes before its own
`kill -9` and reports what it could not as a partial tail). A stalled
`write(2)` in uninterruptible sleep still delays `execve` and process exit;
the flush bounds only our wait, as the logging thread's own write did before.
A panic's message is queued in order with the lines before it and no longer
appears on stderr ahead of them; a panic that then aborts the process from
inside the panic machinery (a panic in a `Drop` while unwinding) loses its
message if the writer had not written it yet. `CONSTELLATION_LOG_QUEUE_BYTES=0` keeps the
synchronous writer for A/B measurements and failing-before tests. The audit
trail (a synchronous, never-lossy file), the `SIGUSR2` backtrace handler, the
CSI driver, `chaos` and the harness's own logging are untouched.

**See**: `crates/engine/src/log_buffer.rs`; `log-sink-stall` and its control
arm ([TESTING.md](../how-to-guides/development/TESTING.md)); PROGRESS, "Fix:
logging never blocks a daemon thread (plan 44)";
[plan 44](../plans/v1/done/44-non-blocking-log-writer.md). Supersedes plan 41
§1's interim guidance.

## ADR-33: Commit is the configured group's acknowledgement (Vertical Paxos over S3)

**Amended 2026-11-14** (plan 43 / I1 oracle; decided by the maintainer on
2026-11-14): the I1 oracle's RootGroup step also judges an answer by the
group of the answerer's own epoch, not only by the lease holder's at the
answer. An answer is committed by this rule when all of these hold: the
answerer's journal holds the rid's root row `T` (the answer's outcome) whose
own audit row is of its epoch `e` with class `Group{on: Root}`; the lease
epoch is past `e`; the last configuration that landed in `e` lists at least
one backup; and every backup it lists holds `T`'s records, at `T`'s journal
position, as a copy of `e`: in its `backup_tail(e)` at or below
`backup_acked(e)`, in its `member_copy(e)`, or in its own journal as the
re-ship (a row of a later epoch). The row's own version is not read and no
role-epoch alternative exists; when the last configuration lists nobody, the
rule does not apply and the answer falls through to the other classes. Every
answer judged this way is an obligation the end of the run checks on every
configuration (not only under `strict_durability`): the archive carries the
rid with the answer's outcome, unless a `GroupAbandoned` names `e`; a run
that did not converge needs the rid held with that outcome in some journal,
tail or member copy instead (`root_group_by_epoch_archived`; counted as
`root_group_by_epoch_config`). Why: it aligns the oracle with plan 43 §4,
which defines RootGroup as the journal of the epoch-`e` holder plus the tail
of every backup listed at that version; the oracle read the current lease
holder instead, so it was narrower than the invariant (an answer released on
the listed backups' acks after a claimant sealed `e` and took the lease is
committed). Negative controls: the sim's `+acks-unpersisted` variant (the
rule refuses) and `+copies-lost-after-judged` (the obligation fires).

**Amended 2026-11-08** (plan 43 Q13): a self-sealed holder whose sealer's
claim cannot land re-claims at once, at the next epoch from its member copy;
one whose sealer's claim can still land waits the sealer's grace, not a TTL.

**Amended by [ADR-41](#adr-41-a-delegate-counts-the-roots-copy-only-through-rows-the-roots-tenure-has-committed-interim-rule-for-q16)
(2026-11-02)**: the root's copy in the group `{delegate, root}` counts only
through the rows its own tenure has committed, not its journaled cursor.

**Superseded in part by [ADR-40](#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay)
(2026-11-01)**: the rule stands; what changes is its enforcement. The
commit rule becomes a property of the configuration (two row states,
committed-when-answered and final-without-group, instead of five classes
decided per row); the *lone* exception shrinks to a singleton (a node with
write-eligible peers never answers from its disk alone: a sticky grant or
the archive instead); the epoch hold waits for one member; C3's verbatim
re-ship is redone under one stream per node, and C5's lone branch is
deleted rather than isolated. The C1 and C2 paragraphs below describe
what landed and stays.

**Status**: accepted by the maintainer on 2026-10-17 (plan 43 §11: every
recommendation, and the latency gates G1–G6), built in steps. Landed: C0
(the commit point named and checked), C1-1 to C1-4 (the root group's commit
holds across a listing and a removal; the class at journal time; the TTL
claimant's sealed tail and the inherited tail; member copies, committed
shadows and streams, tail identity: nothing committed is re-executed), C2's
C2a to C2g (the answer's source; a generation's end carries its cut; a
delegate acknowledges once its group holds the row; its fast path writes and
then waits; the end of a generation waits for its group; a lone root answers
other nodes from the archive; an op is settled before `EIO`, ADR-18's
amendment), C2g′ and C2h's scenarios (the settle's classifier and the ratchet
of plan 46 M0.3; the oracle `acked_at_or_below_cut`, I2c and
`member_copies_drained` have been strict on every configuration since plan 46
M1.2 step 16, with the sweep label `+report` as the opt-out). Not yet: C3–C5
as redone under plan 46 stages 1–2. Each milestone amends this record; C1's
rejected options are below.
DESIGN.md states each part in the milestone that makes it true (plan 43
§6).

**Decision**: an acknowledgement is given only for a **committed** row. A row
is committed when every member of the group in force when it was journaled
holds it (the root's holder and every backup the lease object lists; a
delegate and each recorded backup, or the root's appended row when none is
recorded), or when a log segment carrying it landed in S3 (the archive). The
lease object and the root's log are the configuration master, and the S3 slot
CAS is the second fence. A sequencer answers a client without its group only
when it is **lone** (no peer within the RTT budget) and answers its own node's
client: that answer is the one speculation the design keeps, counted, and the
only one a deposition may roll back. A non-stealable authority (an offline
designation, a continuation epoch's hold) acknowledges as final. A client is
answered `EIO` only for a request that is settled (committed, or abandoned by
the sequencer in force), and a committed row is re-shipped verbatim, under the
identity it was committed with, never executed again by rid.

**See**: [plan 43](../plans/v1/done/43-commit-rule.md) §3-§5 (the terms, the
invariants I1-I5 and the acknowledgement classes); the simulation's oracles
that check them ([TESTING.md](../how-to-guides/development/TESTING.md),
"Commit-rule oracles"); PROGRESS, "Plan 43 C0 — The commit point, named and
checked". Amends nothing yet; C1-C5 amend ADR-2, ADR-14, ADR-18, ADR-19,
ADR-21, ADR-22, ADR-23 and ADR-25 as plan 43 §6 lists.

**C1-2 and C1-3 (plan 43)**: the class a row's answer waits for is decided
when the row is journaled and stored with it (`RowClass`; the fast path's
rows carry the class the core published with its gate; the one change
after the fact is a row answered with the gate off, re-tagged `Lone`), and
every answer to a forwarder says whether it is committed. A claim of the
root lease by TTL carries the tail of the old group or waits for it
(ADR-21 amended): the claimant asks the lease's group (`SealTail`; a
member seals the epoch before it answers, so the group commits nothing
more of it) and the first member's answer is the tail it re-ships. Where
no member answers the claim waits, and only the operator's `repair
abandon` lets it go on without. The end of a delegation is the same
case (C2e): a generation whose latest `DelegGroup` record names backups is
ended only once one of them has sealed and the root has appended its whole
tail (older versions' backups are sealed once, never waited for), and when
none can answer it waits, `waiting_for_group`, until the operator's `repair
abandon --gen` ends it at the root's cursor and writes `GroupAbandoned`
into the log. A tenure that re-ships a tail names
the old group in its lease (`inherited_tail`) until the log carries the
rows, so that a successor's death does not take the last copies of rows
the old group acknowledged. The lease, the log and the seals are the only
evidence: no claim compares clocks beyond the observation rule of C7b.

**C1-4 (plan 43)**: nothing committed is re-executed. A deposed group tenure
keeps the rows its clients were told are committed as a **member copy** of
their epoch (a key range of the `backup_tail` keyspace of its own) instead of
queueing them for replay; a backup whose holder's lease moved on to a later
epoch keeps its tail the same way; a successor keeps the copy of the tail it
re-ships. A copy leaves only when the log carries the rows' identity (each
re-shipped transaction opens with `LogRecord::TailOf { epoch, jseq }`, kept
through any number of re-ships), when a marker's `TailFollowsThrough` says
the sealer's hold did not reach it (never committed), or, for the rows
nobody acknowledged, at the first marker of a newer epoch that announces no
tail of theirs, or, for a `DropHeld` no gate would ship (every claimant's
gate fences an undecided drop), at the first segment that names the tail
(M1.2 D1). A requester's shadow or hint answered as committed and a
subscriber's transaction streamed as committed survive a takeover of their
epoch and retire by the re-ship; only `repair abandon` strands them and
queues the copy, the one re-execution of a committed row. Rejected: replaying
the committed rows from the deposed holder and relying on the dedup by rid
(the replay races the retry of the same rid and the ops invoked between: two
queues for one op); keeping the member copy in the journal (a journal row is
shipped by its holder, and the successor already ships the row); dropping a
copy at any marker without a tail announcement (the successor may itself be
replaced before it ships, D2). The formats are append-only: `TailOf` and
`TailFollowsThrough` are new `LogRecord` variants, `TailFollows` stays
decodable. A node that sealed its own epoch for a claimant and then won the
next one reads its own tail back (876/S1): the gate re-journals its committed
own rows at the journal's end, and every own append of a delegate's row behind
the first of them goes with them, at any position (past the sealed `through`
included), so the tenure's order and each stream's `idx` order hold. A moved
append keeps the class it was journaled under (`Singleton`), never the tail's
`Group`: the root's group never committed it, and a `Group` row in a later
member copy would be queued for replay by rid on an abandon, the root
re-executing a delegate's row. A copy row the log covers while a row with
records stays above it is kept as a record-less hole, with its read hold
released, until the last such row retires (the member-copy twin of a backup's
hole, D6); removed outright it left a gap in the middle of a self-sealed copy,
so the copy's contiguous hold stopped below it, a self-claim's `through` with
it, and the gate dropped the rows past the gap, answered ones included
(`metered-shared` seed 218, where none had been answered). A tail answer that
is not contiguous is a bug, and the sim fails a seed that gives one
(`tail_answer_gaps`); a self-sealed claim whose own copy has a gap, and a claim
that fetched a gapped answer, end in every build, decided by the store in the append's own transaction
(which commits only when the hold reaches the tip) so that no role or tail is left to answer a later claimant truncated at the
gap (integrity over availability, as `reship_failed` does). The trade-off is a
possibly permanent stall: the copy keeps the gap, every claimant ends, and a
self-sealed holder has no `repair abandon` for it (the operator remedy is in
durability-and-failover.md, "A tail answer is not contiguous"). A copy that cannot be read is not
"no copy": the claim ends too (`member_copy_held`), and a `SealTail` answer from the copy
is no answer (`seal_unreadable`). Member copies keep the tail's holes: a successor's copy
of a sealed tail it re-ships holds a record-less row for every transaction of
the sealed prefix below its top moved row that it does not keep with records
(a hole, a delegate's row, a dedup, one the log carries or a drop-held
retired), and a backup's copy kept at the next epoch keeps holes and delegates'
rows as holes in `(shipped, acked]`, trimmed above its top row with records
(none: no copy). A
claimant that fetches the copy (`seal_tail_hold` case 3) then counts its
contiguous hold to the top, so its gate no longer drops the answered rows past
a missing hole (`metered-shared+links` seed 1238 with slow lease reads showed the
gapped answer). A hole that fills a copy's gap never replaces a row with
records, a retired row's hole still does (D2), and a row with records always
replaces a hole, whatever its class. Holes are never re-shipped and add no
identity. A filler that stands for a delegate's row (or a done or dedup row)
supersedes the claimant's own stored copy of that row in its backup tail
(`backup_append`): the delegate re-streams the row to the next root, and done
and dedup rows are carried elsewhere, which this relies on.

**C2c (plan 43)**: a delegate acknowledges once its group holds the row. The
generation's configuration is a log record, `DelegGroup { dir, gen, version,
backups }`, journaled by the root when the delegate's renewal asks for a
different backup (the request is the renewal's `backup`); with no record the
group is the delegate and the root, and the root's journaled append of the
row (`DelegateStreamAck.through`) is the second copy. The delegate learns its
group from its own replica's table only, never from a message: a
configuration counts once its master has it durably. While a change it asked
for is not recorded yet an acknowledgement needs the members of both versions,
and a backup leaves the record only once every index answered through it is at
or below the root's cursor or in the log. A delegate is **lone** when its
table records no backup, none is requested or appended to, and no peer — the
root included — is a backup candidate (linked, within the RTT budget, stable);
it then answers its own node's client from its disk and every other node's
forward from the root's append, and its fast path stays open only then. Its own
node's rows are answered from its disk only while its journal is within a
bounded lead of what the root holds (as many transactions as a stream batch
carries records, `delegation_stream_rows`); past the lead they wait for the
root's append too (2026-10-29: without the bound, its own node's create loop
ran the journal minutes ahead of a stream that carries one batch per round
trip, and every other node's forward, answered behind every earlier row,
starved until the client deadline answered `EIO`; rejected: answering
forwards from the delegate's disk, the speculation this ADR removed). The
lead is exact, not approximate: the core publishes the horizon (the committed
prefix plus the lead) with the class, and the fast path classes each row by
its own stream index against it under the writer lock, so what the fast path
journals between two core steps cannot pass the lead (the error only ever
goes toward the stronger class). The core's own ops are classed the same way
where they are journaled: the core decides an op's class from the journal as
it stands and then waits for the writer lock, and the fast path's rows go in
meanwhile, so the store classes the core's own row again by its place in the
stream against the committed prefix and horizon the core knew (which only lag
the truth), journals `DelegGroup` where the decision no longer holds, and the
core answers by the class the row was journaled with, parking it like any
`DelegGroup` row (2026-10-30: found by review; a rename the core decided
`Lone` was journaled past the lead and behind a create the fast path had
journaled `DelegGroup`). The lead flips a lone delegate between `Lone`
and `DelegGroup`, so a `Lone` row also waits for the gated rows before it:
while a gated row journaled for the delegate's own node's clients is
uncommitted, its later rows are `DelegGroup` too (2026-10-29: a create that
waited for the root, then a rename of it answered from the disk, and a root
crash drops the create at the strand and replays the rename, which fails on a
name never created; I5 allows this, the answer was `Lone`, but nothing is
gained by it; the same held for a delegate that turned lone after journaling
`DelegGroup` rows). The rule spans the node's generations, not one: a node
could hold two generations whose keys meet with neither ending (two ranges of a
split directory, or a range and a whole subtree; ranges are deleted, D5: an unlink of a file's primary
link moves the file's own keys to the generation of its next link), and a
takeover ends all of them together, so an open gated row of any of them holds
the `Lone` rows of the others (2026-10-30: found by review; a `setxattr` past
the lead, the unlink of the primary link, then a `removexattr` answered `Lone`
under the other generation, replayed alone at a root crash). Another node's
forward is not counted among those rows,
though holding the own rows behind it would be safe too: I5 allows rolling a
`Lone` answer back, so excluding forwards is a choice, made for cost. A
forward is `DelegGroup` by design, a delegate that serves remote nodes always
has one in flight, and holding its own rows behind every forward would take
the speculation from it altogether. The
class is fixed when the row is journaled, a retry's answer waits for its row
like the first answer did (D6), and the end of a generation drops the
uncommitted rows past its cut instead of replaying them (their clients were
never answered), keeping only a lone delegate's rows for replay. A generation
whose latest record names a backup is not ended before that backup answers its
seal: rows acknowledged through the group may be nowhere else (Q1, which C2e
completes with the operator's escape). A delegate's own copy is its journal,
whose commits reach the OS but not the disk: a process that held a generation
before a reboot may lack rows the group acknowledged, so it does not take the
generation up again (it records, synced, the boot of its first grant), and the
generation ends by the backup's tail or at the root's cursor; a restart on the
same boot finds the journal intact and renews (2026-10-30, C2e follow-up: the
renewal that ends the root's wait for the backup, and any renewal before the
grant ran out, used to hand such a delegate its generation back, its next rows
reusing indices the backup held). Rejected: counting a backup from the
renewal that names it, or from the root's uncommitted record (the record could
be lost at the root's deposition and the root would seal a different member
than the one clients were answered by); letting a retry's dedup answer leave at
once (it would acknowledge a row the generation's end may still drop). The
format is append-only: `DelegGroup` is a new `LogRecord` variant and the
table's persisted row is unchanged (a key of its own per generation).

**C2c follow-up and C3, in part (plan 43, 2026-10-31)**: a delegate's
committed answer is committed wherever it is held, and the delegate taking
the root over re-appends its own rows verbatim. A requester's shadow or hint
of a delegate's committed answer is a committed entry, as a root's is: a
root takeover does not roll it back (the delegate re-streams the row to the
next root, whose append takes the shadow out in place), and the takeover gate
takes the successor's own such shadow out only if the tail it re-applies
carries the row. A subscriber's stream entry of the root's append of a
delegate's row is committed as the root's own rows are, and the successor's
re-ship of such a row leads with its `TailOf` too, which the stream entry and
a deposed root's member copy retire by. A delegate that seals the root and
takes it over re-appends the rows of its own generations that the tail does
not carry after the tail, under their stream origin and in index order (C3
§5.4 item 3, without the member-copy move: the strand still rolls them back
first, and a generation the tail ends keeps the replay); they were executed
again by rid, and reached the log as root rows of the new tenure. (Found by
the `placement-hot` sweeps: I2c, I5.) Not yet: a deposed root rebuilt from
the log still queues the rows it appended for other generations as
`Records` replays (C3 §5.4 item 4). A deposed root's own journal copy of such
an append also retires once a later tenure's segment lands its outcomes under
another identity (the C3 follow-up of 2026-11-05 below).

**C3 follow-up (2026-11-05, seed 2560 of long-delegated-late-answers)**: a
root's journaled append of a delegate's row retires by its origin (a segment
that names `(gen, idx)`), strands at the generation's recall, and now also
retires when a segment of a later tenure carries every outcome the append
records (`Completed`, `Refused`) under another identity, by rid and without
the origin (`superseded_root_appends_tx`). It is rolled back, the segment's
records apply in its place, and nothing is queued: the log already holds the
rid's outcome and effect, so a replay could only be answered from the dedup,
and shipping the copy with this node's next tenure would land the rid twice
(I2) and apply its records over later state (log replay would diverge from
the replicas). The rule is the one a subscriber's stream entry of the same
append already had (`completed_streams`). An append with an outcome the log
lacks stays whole: it may be that outcome's only carrier. The log's first
outcome for a rid is the rid's, even where it disagrees with the append's (a
rescue by rid that refused what the delegate completed): that divergence is
L2b's, upstream, and plan 46 M1.2 D1(iii) (a cut that includes the group's
rows, appended with their origin) would end the non-verbatim landing itself.
Not changed: a delegate's own rows (epoch 0), member copies, backups' tails,
ADR-41's committed prefix.

**C2f (plan 43, 2026-10-31)**: a lone root answers other nodes from the
archive, and the fast path answers on its disk only where it is lone. The
class of a root's answer depends on who asked: a lone root (no listed or
doubted backup, no candidate, no eligible or unassessed peer, no epoch,
not `ack=s3`) answers its own node's client `Lone` and every other node's
forward, inbox op or retry `Archive`: the row is journaled `Archive`, so a
deposition keeps it as a member copy instead of queueing a replay beside the
requester's retry by rid (one identity per op), and the answer leaves once a
segment carries the row, `committed`. An answer parked for the root group
whose backup set empties while it waits is never released to another node on
the root's disk alone (no `Lone` re-tag for a remote): it waits for the
archive too; a continuation epoch's hold still answers at once (never a wait
for S3 there). A row of another node's op journaled `Lone` before this rule
is re-tagged `Archive` when another node asks for it again. Another node's
retry answered from an earlier execution waits for that execution's own row
in the log, not for the journal's tip (rows ship past a deferred one); a row
of a continuation epoch's hold is non-stealable only while the hold lasts;
and an answer parked for the log whose row was rolled back meanwhile (`repair
drop-held`) is aborted, not released, when the log covers its seq (C2g′: at
once, when the drain finds the dropped row's placeholder). An operator's
drop re-executes only this node's own rows; another node's unanswered row
is re-executed by that node's retry, in the dropped row's place, or
abandoned after 2 × TTL (C2g′, plan 46 M0.2: the row stays in the replay
queue as a placeholder, the drain holds what depends on it behind it, an op
arriving on its keys waits behind the queue, and the bound settles the rid
with C2g's record; a backed root's row is a placeholder only while its answer
is still parked for the group, which the core, where the drop now runs,
knows, and the retry takes the dropped row's place only while the dropping
node remains the sequencer). In a
continuation epoch's hold an answer to another node is the hold's
(non-stealable, uncommitted: a non-stealable answer is never said to be
committed, the maintainer's decision), its row re-tagged so. A node answers its own clients alone only while it is a
lone root or holds an epoch: the core says so with its gate, and says it no
longer may before the replica stops being the holder's. The FUSE fast
path's gate-off answer (`Ungated`) is given only where the core published
that the node is lone or holds an epoch; the gate off for any other reason (a
release, a handoff after the write) is in doubt, counted
(`ack.ungated_unexpected`) and resubmitted by rid. The cost is one S3 commit
on every write another node forwards to a lone root (plan 43 §11 Q2,
accepted). Rejected: answering the forward from the disk and keeping the
requester's replayable shadow (Layer A as it was: the answer rests on one
disk, and the deposed root's replay and the requester's retry are two copies
of one op, queued at once on two nodes).


**Plan 46 M1.1 step 4 (2026-11-05): the fast path carries the version, the
store no longer classes a row again by its place.** A delegate's fast path
publishes `(rule, version, through, horizon)`: under the writer lock the
store stamps the published rule only while the version it names is the one the
store records (the latest `DelegGroup` record applied), and, for a `Singleton`
rule, only while no gated row of the node's own that the published prefix does
not cover stands before it (the hysteresis, across the node's generations) and
the row's index is within the published horizon (the committed prefix plus the
lead: a lone delegate's own load stays bounded by what its stream carries until
step 6 takes the lead out of the commit). Anything else refuses the op
unwritten, and the core, which reads the configuration when it stamps the
row, decides it. A change of configuration between the publication and the
journal therefore reaches the core instead of being stamped with the version
of a rule that is no longer in force. The core's own op is stamped as it
decided, with one exception: it decides from the journal as it stood and
journals once it holds the writer lock, and the fast path's rows go in
meanwhile, so a `Singleton` row of the node's own clients that would land
behind an open gated row of the node's own is stamped `Group` at the same
version by the store, and the core reads the stamp back and waits for the
group (a `Singleton` row journaled behind a gated row is replayed without it
at a root's crash, after its client was answered). The core publishes the rule
it is about to stamp before it journals, so the fast path's rows that go in
while it waits carry the rule it decided and not a previous step's. The rows
a takeover re-journals (the predecessor's tail, the delegate's own rows)
carry the lease version of the successor, the configuration of the journal
they are rows of and not the commit configuration of the group that
committed them (step 5 must not read them as such), and the rows the root
appends of a delegate's stream carry the generation's applied `DelegGroup`
version (read in the journaling transaction, `Singleton` tag), never a
version-0 placeholder.

**Plan 46 M1.1 step 5 (2026-11-06): reconfiguration commits under old and
new, uniformly; the singleton transition is a lease bump.** A row keeps the
rule of the configuration it was journaled in, and a change of the
configuration commits its position under the old rule and the new one, every
later row under the new one. For the root, a configuration is the held
lease's backup set, acknowledgement policy and singleton flag
(`Lease::singleton`, new): when a landed change (a reconfiguration, a
singleton bump, an adopted re-read of one) replaces it, the replaced
configuration is closed at the journal's tip (`AckState::spans`), and nothing
past that tip is acknowledged before the closed configuration's own rule (its
backups' holds, or the archive) has committed the tip: `durable_jseq` is
capped by every closed configuration not yet covered, a singleton's closed
configuration never caps. For a delegate generation the same holds for the
`DelegGroup` record (`DelegateState::group_spans`): a row journaled under group
v1 is committed by v1's members, or the log, after v2 is applied (the root, for
a group with no backup). The singleton transition is the event-time test
(`backup_could_be_had`, which now counts a node that has sent the root a
request: a forward, a settle, an inbox batch, until a roster read or a directory snapshot issued after the request says otherwise) acting through the lease: when it
flips against the lease's flag the root issues a reconfiguration CAS of the
same backup set that moves the flag (`singleton_maintain`, in the event that
flipped it); the answer-alone rule needs the lease to say singleton, the test
to say singleton, and every closed configuration covered. Nothing is answered
alone from the trigger until the bump lands and the archive carries the
journal through it, on every path: the core's answers and the FUSE fast path's
alike (the published `lone_ok` is off while a closed configuration is
uncommitted, so a `Singleton` row journaled there waits like a gated one) (the
C8 model's conditions 1 to 3: peer to singleton waits for the archive,
singleton to peer from the event); the claim CAS of a tenure
stamps the flag from the claimant's test at that moment. The per-event flips
are gone: a gated row of a configuration that a change replaced is no longer
re-tagged `Lone` when the gate goes off (it is answered by its own rule once
the change that replaced it is covered); the re-tags that remain are the row of
the configuration in force answered on this disk alone (a row journaled before
the event's singleton test was assessed that the test then finds lone) and a row
of any version answered in an epoch's hold (a deposition replays it, as the answer said),
in the version the row was journaled in, never the placeholder 0
(`Meta::reclass_journal_tx`; the sim oracle judges every re-tag), and
a row journaled under the singleton's configuration is stamped `Singleton`
from the moment the lease says so though its answer waits for the closed
configuration. A claimant is in the roster (C8 condition 4): the admin leave
records the retirement in every lease, fencing the one the node held
(`Lease::fenced_for_retirement`) and marking the others
(`Lease::with_retired`), and `classify` refuses a claim by a node a lease
lists as retired, so a node retired while it was not root cannot claim either
(a lease object created after the leave is not covered: partitions' leases
exist from the filesystem's creation, and the node's own registry poll stops
it within seconds); the remaining loss is Q6's accepted window (a singleton's own
clients' rows journaled while its view had no peer, exported on return).
Rows a takeover re-journals carry the successor's version and are not read as
commit configurations by any of this (only the lease and the `DelegGroup`
records make a configuration).

## ADR-34: Kernel FUSE race workarounds

**Context**: three races in the Linux kernel's FUSE client, reproduced on
every distribution kernel from 5.10 to 7.3 by a draft patch series and on
Constellation by the `kernel-race-*` scenarios: (1) a write-through
`write(2)` unlocks its uptodate page before its `FUSE_WRITE` reaches the
daemon, and a drop of the page in that window lets a read fetch the
pre-write bytes, which the kernel then serves for an acknowledged write;
(2a) the kernel marks cached attributes valid before it stores them, so a
`stat` racing an install after a directory change copies the old values
once; (2b) a reply generated before a directory change but processed after
it cancels the change's invalidation for the attribute TTL. Until plan 42
every open dropped a file's pages (no `FOPEN_KEEP_CACHE`), which made
close-to-open hold for pages and repaired race 1 at the next open.

**Decision**: (W1) an open keeps the file's pages exactly when they are
known current: the engine answers the open with a stamp of the committed
content, the last dropping open saw the same stamp and its drop is known
complete, and nothing since could have made a page differ from what the
view answers (a data notification written or lost, a failed or short
write, a direct-I/O open, a read the race-1 bookkeeping cannot vouch for);
never under `--cto strict`. The engine reports what changes content under
a kernel without changing the stamp: an uncommitted session, a commit
through another view, a stranding rollback. (W2) the frontend follows every
drop it causes or can see coming and the pages reads fetched since; the
write the kernel's own serialization identifies as the one that may have
been in the window has those pages invalidated before it is answered, from
a repair lane with a bound that runs only while the write is alone on the
file. (W3b) a namespace reply is preceded by an attribute-only
notification for the directories it changed and the inodes it moved,
which makes the kernel reject a reply from before the change — for every
operation under `--cto strict`, where it costs no request, and in bounded
mode only for an inode an attribute reply may still be on its way to the
kernel for, tracked until the task's next request, a notice for the inode
or the task's exit, never by a clock (plan 42 F21: the notice invalidates
the whole attribute mask, so each one costs the next path walk a
`GETATTR`). (W3a) a
directory's attributes get no kernel lifetime under `--cto strict`; in
bounded mode the default is the view's TTL (plan 42 Q1, decided: `zero`
there made warm `git status` 2.6 to 7.9 times and `make -q` 2.8 to 4.2
times slower, so race 2a stays a documented transient exposure). Each workaround's `auto`
follows its fix's verdict (an override, a probe on a private mount at
start, a table of releases); W1 is independent of the kernel.

**Consequences**: reopen-heavy workloads read from the page cache instead
of the daemon. Where W3b is on unconditionally (strict), each namespace operation
writes one more 40-byte notification; narrowed, the tracking of attribute
replies costs a few lock round trips per attribute request and a bounded
table (a full one writes the notice instead). A write on a file whose pages are dropped constantly (every
open dropping, a reader beside the writer) may wait for a repair; the one
self-block, a repair waiting on the write's own last page, is answered
after a short grace. Directory TTL 0 costs a `GETATTR` per directory
component of every path walk (`default_permissions`): 2–11 times the FUSE
requests of stat-heavy walks, measured (hence `entry` in bounded mode). Residuals on an unfixed kernel:
plan 42 §5.9 and [kernel cache coherence](../reference/features/kernel-cache-coherence.md).

**Rejected**: the writeback cache (a durability and ordering model of its
own); `FUSE_EXPLICIT_INVAL_DATA` (a remotely appended file would read
zeros at the old end); a time-bounded record of notices (no kernel bound on
the window); re-invalidating the whole written range from the handler (it
deadlocks on the writer's own locked page) or after the reply (the
writer's read-back wins the race); TTL 0 for files' attributes; repairing
ambiguous reads; a wall-clock-only repair bound; holding the first
post-change directory reply.

**See**: [plan 42](../plans/v1/done/42-kernel-race-workarounds.md);
`crates/frontend-fuse/src/{pagecache,repair,kernel_fixes}.rs`,
`crates/engine/src/view/kernel_cache.rs`; PROGRESS, "Plan 42".

**Detection, and the moved inode (plan 42 §5.4, F16)**: `auto` follows a
fix's verdict, which is an override if set, else a probe's for 0001 and
0003, else the table of releases (empty until the patches are merged);
`Unknown` counts as not fixed, so a gap in detection keeps a workaround on.
The probes run once per process, after the first mount, on a mount of their
own (a tiny in-memory filesystem the daemon serves), so no view's namespace
is touched: 0001 by whether an inode notification waits for a held
`WRITE`'s reply, 0003 by whether a `GETATTR` reply held across a `mkdir`
is cached. 0002 has no deterministic probe. A kernel with 0003 drops only
the changed directories' notices: `fuse_rename_common` still updates or
invalidates the moved inode's `ctime` without bumping its `attr_version`,
the 2b pattern, so the moved inode's notice stays whatever the verdict
(`node.status` `dir_change_notify_on` true, `dir_change_notify_dirs_on`
false). Decided with the workarounds (plan 42 §10, Q5 and Q6). See
`crates/frontend-fuse/src/kernel_fixes.rs` and `pagecache.rs`
(`PageCacheConfig::dir_notice_modes`).

## ADR-35: Clocks: rate, not offset

**Context**: until plan 43 C7b the lease, the seal watch, the promises and
the fencing tokens compared a value one node wrote on its own clock (a
lease's wall expiry, a promise's end, a token's window) with another
node's clock, and were safe only while the clocks differed by less than
half the lease margin (±500 ms at the defaults). Measured in the simulation
at offsets of a few seconds: a claimant ahead of the holder took a live
lease by TTL and granted over the holder's grants, a backup ahead sealed
a live holder at every renewal, an executor behind ran a stale operation
after the next grant. A node's *rate* error, by contrast, is bounded by
its oscillator (tens of ppm; 1 000 ppm budgeted) and a wall clock can be
off by minutes. C7-H1 and C7a had already put every local duration on a
clock that cannot err the dangerous way.

**Decision**: safety needs a rate bound per node and causality (a message
or an S3 object is read after it was written), and no bound on the offset
between nodes. Three readings of a node's clock (`constellation_types::clock`):
HONOUR never under-counts elapsed time (what a holder may honour is measured
on it), WAIT never over-counts (what a waiter outwaits), WALL is for status,
logs and identity keys; each of the first two is scaled by the node's rate
budget `ρ`, so a window measured on one node is exact for any oscillator
within it. Every cross-node decision is then a duration measured on one node
from its own send or receipt, or an observation of one object:
- *The lease* (`LeaseState::observe`/`classify`): a claimant remembers the
  renewal key `(holder, epoch, holder_clock, holder_wait_ms, released)` and
  the instant on its wait clock it first read it, and claims by TTL once a
  read still shows the key one holder's TTL (`ttl_ms` in the body) later; a
  released or fenced lease is claimable at once. A cold claimant pays one
  full TTL from its first read (about 60 s at the defaults).
- *The seal watch*: the holder's beats and appends name its own wait-clock
  readings, and the backup places the lease's end on its own wait clock.
- *Promises*: made for one lease key and counted per key; no clock of
  another node is compared.
- *Fencing tokens* (phase 1): the executor honours a token from its own
  receipt for what the holder's window had left, on its honour clock; the
  confirmation of a copied grant is the holder's own send reading. A token
  with no receipt (an S3 inbox batch, the replay queue) is judged exactly
  or refused.
- A suspend the kernel counts short is covered by a pad of a second per
  detected suspend on HONOUR only.
- *The cut and barriers between a root and a delegate*: decided to be
  root-anchored, as of the root's own request and reply (plan 43 C7b's last
  commit, after C4); not landed, they still compare the two nodes' wall
  stamps.

**Consequences**: the fault-injecting harness takes any offset (up to a
day) and its checkers subtract the offset they injected; the simulation's
default mix draws a constant offset per node in `[-2 TTL, +2 TTL]` and wall
steps up to 10 s. A cold claim waits a TTL from its first read
where it waited for the holder's wall expiry. What stays offset-dependent,
and says so: the lock cut and barriers (until the root-anchored cut), the
absolute stamp of a token when the operation's delay is not below `2 ×
margin`, garbage collection against S3's `Last-Modified` (a horizon of a
week), and a lease body without `ttl_ms` (an older build's, a singleton's).

**Rejected**: estimating the offset from beats or ReadIndex round trips
(NTP-style) and correcting each compare (it needs P2P, which the S3-only
paths lack, a fresh estimate that a step breaks, and a round-trip bound: a
delay assumption in every compare instead of one); detecting an offset and
refusing to act (undetectable without P2P, a liveness outage, and an
undetected offset is still unsafe); having a holder that learns it was
sealed stop admitting local sections (the traced violations came from a TTL
claim, not from the sealed holder).

**See**: [DESIGN.md §5](DESIGN.md#5-write-authority-the-one-rule),
[plan 43](../plans/v1/done/43-commit-rule.md) (Appendix B, the clock
inventory), `crates/types/src/clock.rs`, `crates/authority/src/core/lease.rs`,
`crates/store-s3/src/heartbeat.rs`, `crates/meta/src/locks.rs`.

## ADR-36: A dentry copies its inode's attributes only while the inode has one name

**Context**: plan 28 §P6 gave every dentry (`0x02`) a copy of its inode's
attributes, so that a listing with attributes is one range scan, and plan 29
M3c kept the copies exact: every write of the inode record (`0x01`) rewrote
the copy under each of the inode's names in the same transaction. §P6 priced
that on "`nlink` is 1 for all but a rounding error of files". For an inode
with *n* names every `link`, `unlink`, `rename`, `chmod`, `utimes`, truncate
and write commit rewrote *n* keys, and building *n* links was O(n²): 7.4 ms
per `link()` at 2,000 names through the mount, one `stress-ng link` bogo-op
38.7 s and 773 MB of journal. The shape is real (pnpm's content store,
`cp -al` backup trees, dedup tools).

**Decision**: a dentry carries the copy only while its inode is a directory
or has exactly one name (`T = 1`). A non-directory with two or more names has
*remote* dentries, `ino` and `kind` (9 bytes), told apart from a full one
(57 bytes) by length; there is no primary name and no election. The form is
one function of the inode record, `DentryRecord::for_inode`, used by every
writer, local and replay, in the transaction that writes the record: a
1 → 2 transition rewrites the first name as remote, 2 → 1 writes the
survivor's copy, and at two names or more an inode record write touches no
dentry. A lookup or a `READDIRPLUS` entry of a remote name reads the inode
record (one point read); `MetaStore::lookup` keeps returning the attributes.
`fsck` reports a dentry of the wrong form (`dentry_form`); a repair is a
rebuild from the log.

**Consequences**: `link`, `unlink`, `rename` and every attribute or manifest
commit on an inode with *n* names cost O(1) keys, measured flat in *n* (0.86
to 0.92 times the single-name cost at 2,000 names). A listing of single-name
entries is byte for byte what it was, with no extra read; a listing with
attributes of hard-linked names pays one inode read per such entry (what
btrfs, ZFS, CephFS and Lustre pay for every entry), and `du` reads each
inode once. Two replicas with the same namespace hold the same dentry bytes
and root hash: `nlink` is in the namespace and the form is derived from the
result of its delta in the same transaction (plan 30 §M12's commutativity).
A state directory written before the change holds full dentries on
hard-linked inodes and is rebuilt (no compatibility shim).

**Rejected**: no copy at all (plan 28 §14.10's `nocopy`: every listing a
scan plus a point read per entry, 12,039 pack reads for a cold `ls -la` of
1,000 entries against 30); attributes in the dentry alone (`dentry-auth`:
doubles `getattr`); a copy for the first *K* names, a primary dentry, a copy
without `nlink`/`ctime`, or a threshold `T = 4` (each keeps an O(K) or
election path in `link`, `unlink`, `rename` and replay for a listing win on
a handful of names).

**Status**: decided by the maintainer 2026-10-22 (plan 45 §9, Q1–Q5, Q7);
built (plan 45 H1–H4).

**See**: [plan 45](../plans/v1/done/45-hard-links.md) §4 and
[§9](../plans/v1/done/45-hard-links.md#9-decided-by-the-maintainer-2026-10-22);
plan 28 [§P6](../plans/v1/done/28-s3-native-metadata-store.md#p6--key-encoding-the-most-load-bearing-table-in-this-plan);
`crates/mtree/src/record.rs` (`DentryRecord::for_inode`),
`crates/meta/src/store/ns.rs` (`put_inode_record`),
`crates/engine/src/mtree_read.rs` (`check_dentry_forms`). Amends plan 28 §P6.

## ADR-37: Name-ordered listings with keyed cookies, and `READDIRPLUS` entries that are lookups

**Context**: DESIGN §12 designed `READDIRPLUS` (attributes with each entry,
from the dentry copies plan 28 §P6 keeps for it) and stable readdir cursors
from phase 1, and nothing served either. A directory page re-read, hashed
and sorted the whole directory, quadratic over a full listing, and plus
pages (about four times fewer names per page) would have made that worse.
Every plus entry that carries a node id is a kernel lookup reference, so
getting the accounting wrong either reaps an inode the kernel still holds
or leaks an orphan (ADR-31).

**Decision**:
- *Listings*: a page is a name-ordered range scan of the directory's
  dentries, resumed after a name. An entry's cookie is a keyed hash of its
  name (SipHash-1-3, 62 bits by default, 31 on opt-in for 32-bit
  userspace) under a key derived, never rotated, from the master key under
  E2E and otherwise from `gossip_secret` (label `readdir/cookie-v1`); a
  filesystem with neither is refused at mount. A small per-node cache of
  recently served pages, keyed by directory and cookie (never by file
  handle), turns a cookie back into its name; a cookie no page holds costs
  one scan of the names. While a directory is open its pages are pinned
  (128 MiB per directory, 512 MiB per node by default, each open stream's
  last page always), and the pins cross a handover. Listings become name
  ordered: an entry created ahead of a running listing appears, one behind
  it does not, and a renamed name may appear twice. The remaining inexact
  case (a cookie whose name was removed and whose page is gone) answers
  `ENOENT`.
- *Plus entries*: `READDIRPLUS` is negotiated as `auto` by default
  (`CONSTELLATION_FUSE_READDIRPLUS`: `auto`, `always`, `off`). An entry is
  what `lookup(dir, name)` answers at that moment, waited for as
  `getattr` of the child waits, and counted as a lookup reference only
  once the page's reply succeeds. An entry the view cannot vouch for is
  name-only: under `--cto strict` on a node that is not a lone sequencer
  (zero TTL), a name changed between the page and its attribute read, `.`
  and `..`, and a pid-0 lister whose attribute-reply marks are full (plan
  42 F21). A hard-linked name's attributes cost one inode read (ADR-36).

**Consequences**: a full listing is O(n) and a page O(page) for plain and
plus pages alike (50 000 names: about 10 ms against about 900 ms for the
per-page re-read, on four file systems); `ls -l` of a kernel-cold
directory takes about one request per page instead of one per name;
`rm -rf`, `find -delete`, `telldir`/`seekdir` and a `daemon --upgrade`
mid-listing resume exactly while the directory is open. A cookie changes
nothing on the write path. The first upgrade across the change is a
remount (no compatibility shim). The counters (`readdir` block in node
status: `lost_cookies`, `cold_scans`, `pin_overflows`, and the plus
counters per mount) report the inexact and costly cases.

**Rejected**: cursors by position in a per-stream snapshot (memory per open
stream, lost at a handover or a restart); a per-handle hint cache (an
`nfsd` re-export or a second handle cannot resume); an NFS-style bad-cookie
error (a FUSE server cannot send one; `ENOENT` is POSIX's "position
invalid"); plus entries straight from the scan without the `getattr` wait
(they could install attributes older than what the node's clients have
seen); a notice per entry when the attribute-mark table is full (the
name-only entry costs the kernel one lookup instead).

**Status**: decided by the maintainer 2026-10-22 (plan 40 §9, the
questions marked resolved and the coder spec's decisions); built (P1–P8;
the default `auto` stands unless the R8 measurements fail it).

**See**: [plan 40](../plans/v1/done/40-readdirplus.md) §4.5, §4.9 and §9;
`crates/engine/src/view/{listing,cookie,plus}.rs`,
`crates/frontend-fuse/src/adapter.rs` (`ReaddirPlus`); PROGRESS, "Plan 40".

## ADR-38: Automatic directory hash-range splits are off by default

**Superseded by [ADR-40](#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay)
(plan 46 M1.2)**: the ranges are deleted by plan 46 D5 (done in M1.2
step 1), not kept as an expert setting: `CONSTELLATION_DELEGATION_SPLIT`,
`delegate --range` (clap refuses it), the `range` of the delegation
record and table (`DirOwner::Split`, `GenState`), `place_splits` and the
placement's split half, the model `hotdir`, the harness scenarios
`hash-range-split-merge`, `cross-range-rename` and `two-gens-ack-cost`,
the `shared-dir-split*` sims and the benchmark's configurations `b` and
`c`. It was the main source of a node holding several generations. The
text below is the decision as it stood; the evidence stands as the reason
for the deletion.

**Context**: plan 30 §M12 lets the root's placement split a hot shared
directory into 2 to 16 name-hash ranges (GIGA+) and delegate each range to
the node that dominates it, with `CONSTELLATION_DELEGATION_SPLIT` (20 %) as
the share that makes a node a candidate. The split was on by default. The
directory-split benchmark (`bench/dirsplit`, T1 to T5 with 2, 4 and 8
writers, a crossover sweep over the root's round trip of 2 to 60 ms at S3
20 and 80 ms, three repetitions per cell) measured what it buys.

**Decision**: the placement does not split directories by itself:
`CONSTELLATION_DELEGATION_SPLIT` defaults to `0` (`placement_split_pct`).
The split stays as an expert setting (`CONSTELLATION_DELEGATION_SPLIT=20`
turns the automatic split back on) and `constellation delegate --range`
splits by hand whatever the setting. Whole-directory and subtree
delegation, which the placement still does by itself, is the recommended
tool for writers far from the root.

**Evidence** ([results](../../bench/dirsplit/RESULTS.md)):
- With random names (creates, create and unlink, renames), a hand split
  ran at 0.01× to 0.91× the throughput of no split in every topology, at
  every writer count and every root round trip measured, usually below
  0.2×. At 4 writers: 0.06× in one AZ at S3 20 ms, 0.02× at S3 80 ms,
  0.34× with every node in its own region, 0.72× with the writers
  together and the root 60 ms away.
- The crossover sweep shows the gap narrowing as the root moves away
  (0.13× at 2 ms, 0.44× at 20 ms, 0.70× at 60 ms, S3 20 ms) but not
  closing, and a slower S3 widens it (0.04×, 0.15×, 0.38× at S3 80 ms).
- Why: a create of a random name lands in the writer's own range with
  probability 1/N, so most creates are forwarded to another delegate, and
  an op in one range waits for the other ranges' streams through the root's
  S3 log, about 145 ms at S3 20 ms and about 500 ms at S3 80 ms. A split
  adds a range-to-range ordering cost and removes nothing.
- The automatic placement never split a directory of random names (it
  delegates a range only to a node that dominates it) and measured the same
  as no split there.
- A split pays only when every writer's names hash into its own range
  (synthetic): 1.2× to 3.3× within one AZ, up to 60× far from the root. No
  application chooses names by their hash.
- Delegating the directory whole to one writer ran at 12× to 39×
  (writers together, root far away) and 26× to 209× (every node in its own
  region) the throughput of no delegation.

**Consequences**: a default mount never splits a directory, so the
costs above and the split-only behaviours do not apply to it: no read
delegation on a split directory (every lookup in it asks the name's
sequencer), and cross-range renames recalling both ranges. They matter
only to those who enable splits or split by hand. Turning splits off does
not by itself rule out a node holding two generations (a hand split, or a
whole directory beside a range): a row of one that depends on a row the
other ended without is never acknowledged, appended or drained
([ADR-39](#adr-39-a-delegates-group-acknowledgement-waits-for-the-rows-dependencies-on-its-other-generations),
[delegations](../reference/features/delegations.md#a-row-whose-cause-was-lost-with-its-generation)).

*No splits under `--cto strict`.* The listing of a split directory is
answered by one sequencer, whose position does not cover the other
ranges' streams, so a strict `readdir` can miss a name another range's
delegate just created
([cto-modes](../reference/features/cto-modes.md#known-gaps)). The
maintainer chose to forbid splits in strict mode rather than build a
fan-out (a ReadIndex at every range's delegate and at the root, the reader
waiting for all of them), for a feature that does not pay off on real
names. On a node with a strict mount the placement never splits a
directory, whatever `CONSTELLATION_DELEGATION_SPLIT` says (one warning at
mount), and a hand split (`constellation delegate --range`) is refused
with an error; whole-directory and subtree delegation stay allowed. The
check is the node's own mounts', so a file system with strict mounts on
other nodes leaves the setting off on the nodes that can hold the root
lease. The sims, harness scenarios and the
benchmark that cover splits set the knob explicitly
(`hash-range-split-merge`, the `shared-dir-split` sims, bench
configuration `b`); a sim checks that nothing splits by default. The
mechanism stays maintained, as an expert setting.

**Rejected**: keeping 20 as the default (a split that never paid off on
real names, and that a workload with name locality by chance could trigger
at a measured loss); removing plan 30 §M12 entirely (the synthetic case
shows a split can win, hand splits have users who know their naming, and
the sims and model that check ranges guard code shared with the recall and
cross-subtree paths); off by default with the knob kept (chosen).

**Status**: decided by the maintainer 2026-10-29 (the directory-split
benchmark's recommendation); built.

**See**: [bench/dirsplit/RESULTS.md](../../bench/dirsplit/RESULTS.md);
[Delegations](../reference/features/delegations.md#hot-shared-directories);
[configuration](../reference/configuration.md); plan 30 §M12 in
[PROGRESS](../plans/v1/PROGRESS.md); `crates/authority/src/core/mod.rs`
(`placement_split_pct`), `crates/authority/src/core/placement.rs`
(`place_splits`).

## ADR-39: A delegate's group acknowledgement waits for the row's dependencies on its other generations

**Superseded by [ADR-40](#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay)
(plan 46 M1.2)**: with one stream per delegate node there is one total
order and one group per node, so a dependency across generations of one
node cannot exist; `deleg_caps`, `deleg_note_xdeps`, the xgen counters
(`status.delegation.xgen_*`) and the cross-generation handling of plan
45's key move (the open-elsewhere clause and its store half
`gated_open_elsewhere_tx`) were deleted in plan 46 M1.2 step 12. The key
move itself stays: inode keys follow the owner of the primary link's
parent, and an unlink that moves them is an ordinary single-owner op. The rule
below is right for the state it was built for; the state is removed.
(`SessionState::deleg_covered` stays: it is the fast path's
covered-for-good watermark, not part of this rule.)

**Context**: one node can hold two generations (the ranges of a split
directory, or a whole directory beside a range of another), and every op
of the node carries the node's whole session as its `deps`, its own rows
in every generation included. A `DelegGroup` acknowledgement waited for
the row's own generation's group only
([ADR-33](#adr-33-commit-is-the-configured-groups-acknowledgement-vertical-paxos-over-s3)).
So a row of B could be acknowledged through B's backup while it depended
on a row of A that was not committed, and when A then ended below that
row (reclaimed at the root's cursor; the row strands and is replayed by
rid, or never), B's end had no right answer: appending the row puts it in
the log ahead of its cause, or without it (the root's drain of B's sealed
tail did, by the void rule), and ending B before it drops rows the backup
acknowledged (the live recall did, once the stream stopped at such a row).
Waiting for the dependency waits for ever: nothing is appended at a voided
position.

**Decision**: a `DelegGroup` acknowledgement of row `(B, k)` waits until
B's group holds it and every row of B up to `k` has its dependencies on
the node's other generations committed by the same rule, computed to a
fixpoint over the node's generations (`Core::deleg_caps`); a dependency
lost with its generation aborts the acknowledgement. Then every row from
the first one with a lost dependency on was never acknowledged, and both
the live end (the delegate stops the generation before the row, its
recall answers the row before, the root appends no such row) and the
sealed tail's drain end the generation before it. The dependencies
counted include those on a generation the node no longer holds whose
rows are still in its journal and whose end it has not applied from the
log (committed only once the log carries them), and a row whose
dependency is lost when the delegate reads it for a batch stops the
generation before it, before any member holds it. The dependency is the
whole session's, not narrowed to the keys the row touches or the rows
the op read: the narrowing would let a causal dependency through (a read
of `/a/x` that wrote `/b/marker` shares no key) and the cost of the whole
session is small (below).

**Evidence** (the simulation, release build; the harness on one box):
- `delegated-two-gens-one-backed` (deleted with the ranges, plan 46 D5;
  node 2 held `d1` backed and a range of
  `d2` unbacked, wrote in both at once, lost the root and died): with
  the rule off, 40 of 200 seeds answered a write the log never carried
  (`returned success but completed 0 times`); with it, none of 2,000.
- The cost in the simulation, `delegated-two-gens-backed` (the same node,
  both generations backed by one node, four writers per node, no fault),
  seeds 0 to 1,999: 2,306 of 189,551 delegated acknowledgements (1.2 %)
  waited for the other generation's row, 12 ms on average (27,721 ms in
  all, 0.77 % of the 3,609,653 ms the acknowledgements waited
  altogether), 1,017 ms at most.
- The cost on real processes, the harness's `two-gens-ack-cost` (b holds
  `/d1` and range 0/2 of `/d2`, both backed by c; four threads on b create
  150 files each, two per directory), three runs against the same
  scenario with the previous daemon: creates p50 11.2, 11.2, 11.7 ms
  against 11.5, 11.6, 11.3 ms, p99 18.1, 18.0, 17.9 ms against 19.4, 19.5,
  17.2 ms. No difference above the run-to-run spread.
- A node with one generation, or with generations whose writers do not
  overlap in time, pays nothing: the rows' dependencies on the other
  generation are committed before they are read.

**Consequences**: the acknowledgement of a row on a node that writes two
generations at once can take the slower of the two groups; `status.delegation`
counts those (`xgen_acks_delayed`, `xgen_ack_delay_ms`,
`xgen_ack_delay_max_ms`). The delegate records the dependencies of each
row as it reads it for a batch and forgets them once the log carries the
row. The drain of a sealed tail still waits for a dependency that is only
not here yet. `Lone` and non-stealable rows are unchanged.

**Amended (2026-11-18, fix 1810)**: the dependency wait of a stream holder
that holds no root tenure (`Core::stream_deps_reached`) counts a generation it
does not hold (neither a grant of its own nor an own stream) only below this
node's own unshipped appends of it (`Core::unshipped_append_cap`, the cap the
root's commit rule uses), not as far as its session's index, which those
appends raised: a restarted old root's appended rows may never reach the newer
tenure's log. A dependency on such a row is not reached whether or not a
segment of the newer tenure has been applied yet. A void generation is capped
too: the cap, not the void mark, decides until the strand has run. The
deposition's strand has a second trigger for the same reason (plan 46 M1.2 step
7, `Meta::strand_appended_below`): a node that holds no lease, hold or lost
mark and has applied an epoch above its appended rows' strands them (member
copies, index retracted), at `Core::start` from the persisted applied epoch and
at every applied foreign segment while the strand is owed, so a crash between
the segment's apply, or a failed strand, is repaired. A root appends only under
a holder epoch of 1 or more, so no appended row is exempt (epoch 0 included).
A failed strand never holds the fencing floor down.

See: [Delegations](../reference/features/delegations.md#a-row-whose-cause-was-lost-with-its-generation);
`crates/authority/src/core/delegate.rs` (`deleg_caps`, `deleg_note_xdeps`,
`deleg_drain_tail`).

## ADR-40: Every acknowledgement is committed or final; one stream per delegate node; no server-side replay

**Status**: decided by the maintainer on 2026-11-01; to be built in the
stages of [plan 46](../plans/v1/wip/46-committed-or-final.md). Each stage
amends this record with what landed.
D3 (a root answers alone only as a singleton) is implemented by
[ADR-50](#adr-50-a-root-answers-alone-only-when-one-roster-object-lists-no-write-eligible-peer);
D3(b), the root's own sticky grants, is
[ADR-55](#adr-55-a-root-with-peers-and-no-group-writes-the-subtrees-it-dominates-under-its-own-sticky-grant).

**Context**: six weeks after ADR-33, the acknowledgement and
ordering-node-change area had produced 55 bug rows (41 integrity), 239
`fix` commits in `crates/authority` and `crates/meta` since 2026-09-18, a
37 % induced-defect rate (19 of 51 closed rows were introduced by changes
in the area; 9 of 13 first reviews did not clear), 16 rows found by review
with no oracle firing (the sim never reached the states), and non-test
core code grown from 22.4k to 46.5k lines. The rules of ADR-33 and plan 43
are right. The bugs come from the structure that enforces them: (1) the
commit rule decided *per row* by a five-way class function over mutable
state (`AckClass`; rows 24, 29, 38, 39, 48, 51 of the review are the class,
the writer lock, the lead and the published horizon disagreeing by one
step); (2) an acknowledgement the *server* can take back, so the server
keeps a second executable copy of every op and member copies with four
drop rules exist to exempt committed rows from it (11 rows are copies
racing); (3) a delegate as a second sequencer whose configuration lives in
an uncommitted log tip, with one node running several generations whose
rows depend on each other (ADR-39's fixpoint; a fix series dropped
acknowledged rows twice); (4) authority state in messages (plan 43 C4, the
right fix, unbuilt). A survey of other systems (Lustre, CephFS, HDFS QJM,
Aurora, FoundationDB, Spanner, CockroachDB, TiKV, Calvin, Raft, NFSv4.1,
Speculator) found none that acknowledges and later rolls the
acknowledgement back: they acknowledge after a durable quorum, or the
*client* keeps and replays the request while the server only truncates,
or commit is a provable function of durable state; in all of them the
commit rule is a property of the configuration, fixed for a tenure.

**Decision**:
1. **Every acknowledgement is committed or final.** A row is either
   committed when answered (the configuration's group holds it, or the
   archive does) or final without a group (a non-stealable authority: a
   designee, a sticky grant, an epoch hold with one member). Nothing
   acknowledged is ever rolled back. The one exception is a **singleton**
   (no write-eligible peer in the roster), which answers from its disk:
   nobody else can take its lease while it lives, and its restart
   re-adopts its journal.
2. **The commit rule is a property of the configuration** (the lease for
   the root, the node stream's group record for a delegate), changed only
   by a reconfiguration that commits under old ∪ new. A row carries its
   configuration version; `RowCommit::{Group{version}, Final}` replaces
   the five classes and every per-row decision site.
3. **One stream per delegate node**, covering a set of subtrees:
   `DelegateNode { node, gen, dirs }`, `SubtreeReleased { node, gen, dir,
   at }` (a row in the delegate's stream), `StreamReleased`,
   `DelegateNodeGroup`, `DelegateNodeEnded` replace `Delegate`, `Recall`,
   `RecallCut`, `DelegGroup`. Hash-range splits and ADR-39's
   cross-generation machinery are deleted. **No delegate is lone**: a node
   is delegated only with a group within the RTT budget or under a
   non-stealable grant.
4. **Far writers hold sticky, non-stealable grants**, taken automatically
   by placement; the root takes them on the subtrees it writes itself
   (never on `/`) when it has write-eligible peers and no group. The root
   never times a sticky grant out: the holder releases (idle, default
   about 60 s; clean unmount; suspend, hibernate and shutdown through a
   systemd-logind delay inhibitor; planned network-down through a
   NetworkManager pre-down dispatcher; a cooperative handover;
   `constellation release <fs> [--wait]`), or the operator abandons. An
   optional self-fencing timeout is a setting, off by default. Placement
   is sticky (a long dwell; recall by request).
   *Amended by M1.3 step 14 (2026-11-16)*: the full set of causes that end a
   sticky stream is the holder's release (its own leave's `LeaveNote`
   counts as one), the operator's abandon, `RecallCause::Undelegate`,
   `RecallCause::Leave` (an operator's leave of the node, ADR-61) and
   `RecallCause::Epoch` (a continuation epoch opening, `recall_all`); a
   designation also ends by `online`.
5. **The epoch hold is a group {owner, one member}**: its answers wait for
   one member's acknowledgement of the stream-ahead; a one-member epoch's
   hold is final.
6. **The server never re-executes.** The replay queue, `core/replay.rs`,
   `meta/replay.rs`, the fold, `derive_replay_op`, `Origin::Replay`, the
   replay half of drop-held and `ack=local` (`AckPolicy::Local`) are
   deleted. The requester's in-doubt retry by rid is the one copy of an
   unacknowledged op (the root's own op parked at a deposition takes the
   same in-doubt path the delegate's fast path takes today; plan 46 §5.5).
   A rolled-back *acknowledged* row exists only on a singleton or after an
   operator's abandon or a self-fence, and the node that holds its data
   exports it as a conflict copy (a new op), never as a replay. Conflict
   copies stay the artifact.
7. **Stages**: 0 — plan 43's C2g, C2g′ (drop-held option B) and C2h's
   scenarios without the flex strict flags; 1 — the Stateright model
   first (two-week timebox; if not proven, C3 as written goes first), then
   classes at the configuration, one stream per node with C3's verbatim
   re-ship folded in, sticky grants and placement, the hold as a group;
   2 — delete server-side replay and `ack=local`; 3 — C4 as specified,
   then C7b-8's root-anchored cut.

**Consequences**: a far writer's local speed is conditional on a sticky
grant (automatic), and a node lost mid-write blocks its subtrees for
other writers until it returns or the operator abandons, the failure mode
already accepted for groups (plan 43 G4) and designees (ADR-6). The root's
first op in a new subtree of its own waits one archive round trip for
the grant record; its ops directly in `/` wait for the archive when it has
peers and no backup. One LAN round trip inside a continuation epoch. A
singleton that dies with unshipped rows while a new node joins and takes
the lease after the TTL finds its rows exported as conflict copies on
return. Same-AZ latency, G1–G6, failover times and the S3 request counts
are unchanged. About 10–14k lines go, in the area that produced the bugs.
Mixed versions stay unsupported; filesystems created before the record
change are recreated (no shims, no version bump). Plan 43's C3 as
specified, C5, C6, the G1 p90 nudge and C2h's flex strict flags are
superseded; C2g, C2g′, C2h's scenarios, C4 and C7b-8 continue. ADR-19,
ADR-21, ADR-23, ADR-33, ADR-38 and ADR-39 are amended or superseded in
part as marked on each.

**Landed, no lone delegate (plan 46 M1.2 step 13)**: no delegate answers
from its disk alone. The root grants a placed or manual delegation only to a
node with a group within `CONSTELLATION_BACKUP_RTT_BUDGET_MS` (the root's
own link to it within the budget, or a backup its stream records); a sticky
or designated grant is final and needs none. A writer with neither is
forwarded to the root (placement counts `place_skipped_far`) until a sticky
grant (M1.3): its own ops cost the round trip to the root instead of the
disk. The lead (`delegation_stream_rows` as a commit input and the
published horizon), the lone↔group hysteresis (the gated mark and the
store's demotion of a `Singleton` row), `deleg_lost_after_ack` and the
`LoneLead` oracle are deleted; the batch size stays. The root cannot see a
backup a far node could find among its own peers, so such a node is not
delegated at first (a recorded backup does count). `Config::lone_delegate`
(`AUTHORITY_SIM_LONE_DELEGATE=1`) is the negative control that grants and
answers lone, as the model's `lone_delegate`.

**Landed, the epoch hold as a group (plan 46 M1.4)**: an epoch with two or
more members is a group of its owner and one member (`GroupOn::Hold`, the
version the continuation epoch's number). The members acknowledge the
owner's stream-ahead (`StreamAheadAck`, once their store has committed it) and
the hold's answers, own and forwarded, wait for one acknowledgement: one LAN
round trip more than the answer from the owner's disk by design (the
S3-outage row of plan 46 §7); measured at the M1.4 exit, about 7 ms per op for a
serial writer on ext4, xfs, btrfs and tmpfs, the stream-ahead holdoff (5 ms)
plus the round trip and the member's commit (PROGRESS, "Plan 46 M1.4 exit").
A one-member epoch's hold stays `Final`. A delegate counts a
row the hold holds only through a member's acknowledged seq, and a member
keeps what it acknowledged as committed for the next claimant to carry
(ADR-51). Deleted: the hold's `Final` for multi-member epochs, the hold's
`NonStealable` answer (variant 3(i) for the hold; designations and sticky
grants keep theirs until stage 2), `config_committed_jseq`'s "journal counts
until M1.4" branch and the two `strict_commit` exemptions that named M1.4
(`delegated-epoch`, `locks-unlinked-delegated-blips`). The flex strict flags are on
by default on every flex configuration. `Config::hold_answers_uncommitted`
(`AUTHORITY_SIM_HOLD_ANSWERS_UNCOMMITTED=1`) is the negative control that
restores the old answer. The exit's I4 ceilings are listed in PROGRESS, "Plan
46 M1.4 exit".

**Rejected**:
- *Finish plan 43 as specified* (C3, C4, C5, C6, C7b-8): keeps five
  classes decided per row, the lead and the lone↔group flip, generations
  with cross-generation dependencies, the server-side replay queue (C5
  renames it) and member copies with four drop rules; 8–12 coder-weeks
  inside the densest bug cell at the observed 37 % induced-defect rate,
  with rows of the 29/39/51 shape still reachable afterwards.
- *A majority log among backups* (Raft/QJM): no two-node failover without
  S3 as witness (then it is B2 again), a WAN round trip when voters span
  continents (hard constraint 4), a second trust root; ADR-2's and the
  arbiter study's verdict, unchanged.
- *S3 Express One Zone as the log tier*: AWS-only, one AZ, a second
  bucket (hard constraints 1–2, ADR-27); even allowed, about 10 ms is ten
  LAN round trips.
- *Calvin-style deterministic ordering* (the log carries inputs with
  read/write sets, replicas execute): Calvin's own authors name the
  asynchronous replication of the sequencer log, the mode constellation
  would be in, as the failover problem; no gain over the verbatim
  re-ship of effects.
- *A client-owned replay list with `ack=local` kept as an opt-in*
  (Lustre/Ceph style for a lone root's own clients): correct, but it keeps
  a rollback-and-replay path, its persistence and its oracles alive for
  one opt-in that designations already cover for offline laptops; the
  requester's existing in-doubt retry covers every unacknowledged row
  once the root's own parked op takes the in-doubt path, so no list is
  needed.
- *Keeping lone delegates* (the lead, the flip): the source of rows 29,
  33, 39; a sticky grant gives the same latency with a final answer.
- *Hash-range splits as an expert setting* (ADR-38): the only source of
  multi-generation nodes that is not a hand action; measured to lose on
  real names.

**See**: [plan 46](../plans/v1/wip/46-committed-or-final.md) (the
diagnosis, the design, the milestones, the per-topology behaviour, the
open questions); [plan 43](../plans/v1/done/43-commit-rule.md) (the
rules, the invariants I1–I5, what continues); the arbiter study;
[DESIGN §4](DESIGN.md#4-metadata-plane) and [§9](DESIGN.md#9-failure-handling),
which change with the code in each stage. Public sources: CockroachDB's
parallel commits (the "never acknowledged before committed" property),
Lustre's recovery overview (transno, `last_committed`, the client replay
list), CephFS's `Server.cc` early replies and `clientreplay`, Ongaro's
Raft thesis §6.3 (client sessions), RFC 8881 §2.10.6 (sessions and the
reply cache), the Calvin paper (SIGMOD 2012), Speculator (SOSP 2005) and
Rethink the Sync (OSDI 2006).

## ADR-41: A delegate counts the root's copy only through rows the root's tenure has committed (interim rule for Q16)

**Status**: decided by the maintainer on 2026-11-02, as an interim rule
until plan 46 M1.2's member copy lands; M1.2 may revert it (below).
Amends [ADR-33](#adr-33-commit-is-the-configured-groups-acknowledgement-vertical-paxos-over-s3)
and plan 43 Q16.

**Kept at plan 46 M1.2 (2026-11-16)**: the member copy did not replace it
(`root_append_cap`, `root_committed`); no longer interim.

**Amended by [ADR-42](#adr-42-a-takeover-gate-whose-journal-work-is-done-serves-the-generations-it-inherits)
(2026-11-03)**: the push runs while the root is usable *or in a takeover
gate whose journal work is done*.

**Amended by plan 46 M1.1 and [ADR-50](#adr-50-a-root-answers-alone-only-when-one-roster-object-lists-no-write-eligible-peer)
(2026-11-10)**: the `u64::MAX` branch (a lone root's journal counts as
committed for the group `{delegate, root}`) is deleted. The root reports
`committed` only through rows its own configuration has committed, and with
no backup that is the archive. A lone root can be taken over at the lease's
expiry while paused, and the claimant adopts the archive alone, so a row the
delegate answered on the root's journal is lost when the delegate then fails
(the model's `root_journal_counts` knob violates `acked_never_lost`). Such a
delegate's answers wait for the archive until the root has a backup. A root
with a live delegate generation is no singleton (ADR-50), so the branch has
no root left to apply to.

**Amended by plan 46 M1.1 step 1 (2026-11-05, the maintainer's "M1.0
answers", plan 46 §11)**: the lone-journal branch of the Decision is
removed. `committed` counts the root's appended copy only once the root's
own configuration has committed it (`Core::config_committed_jseq`): shipped,
or held by every backup it gates on; a lone root (no backup listed, none to
be had), usable or in an ADR-42 gate, commits by the archive alone. "Only
taken over at the lease's expiry" does not make its journal a second copy: a
lone root paused past its expiry is taken over from the archive, and a row
the delegate answered on that journal is lost when the delegate then fails
(model `node_stream`: knob `root_journal_counts` violates
`acked_never_lost`). An epoch hold's journal counted until plan 46 M1.4 (step 3,
below, ADR-40's "Landed, the epoch hold as a group").
Cost: such a delegate's `DelegGroup` answers wait for the root's ship.

**Context**: with no backup recorded for its generation the group of a
delegate is `{delegate, root}`, and the delegate answered a row once the
root had *journaled its append* of it (`DelegateStreamAck.through`, plan 43
Q16: "the delegate cannot observe the root's own backup acknowledgements,
and does not need to: two copies are the single-failure contract"). The
second copy has to survive the failure the group is built for, the loss
of one member, and a root's journal does not always. A root whose backup
has sealed its epoch (the backup takes the lease at the marker) is deposed
without knowing it, for as long as the backup's seal takes to reach it. A
batch it appends in that window and acknowledges lands in a journal that
nothing recovers: the new holder's log does not carry the row, the
delegate's group counted it, and the requester was answered
(`delegated-backup` `+commit` seed 451: node 2 seals epoch 1 and takes the
lease at 2,785 ms; root 1 appends row 1 of generation 7 at 2,787 ms and
acknowledges it; the delegate answers at 2,796 ms; the lease's holder
lacks the row). The rows reach the log only when the deposed root's PUT
beats the marker, which is luck. Oracle I1 (no answer without a committed
row) found it in ten seeds of five configurations
(`delegated-backup`, `long-delegated-backup`, `placement-hot`,
`long-delegated-late-answers`, `delegated-two-gens-backlog`; the last
three and two of `long-delegated-backup` with slow lease reads). It is the window plan 43 C3 §5.4 item 4 names
(a deposed root's journal rows, recovered by C3's member copy); Q16
assumed that recovery.

**Decision**: the root's acknowledgement counts for the group `{delegate,
root}` only through the rows whose append **its own tenure has committed**:
- the row is shipped (`journal_acked_seq`, or in `ack.shipped_rows`), or
- the root holds the lease, it is not lost, and `last <= durable_jseq()`
  (every backup the root gates its own answers on holds it; `u64::MAX`
  for a lone root or an epoch hold, where the root's journal counts: a
  lone root can only be taken over at the lease's expiry, and nobody seals
  it).

A root with backups therefore acknowledges only once its backups hold the
append, so its successor is one of them, or has sealed one, and holds the
row. The wire carries both numbers: `DelegateStreamAck.through` stays the
appended cursor (the delegate's flow control: where it re-sends from, what
it drops from its journal window), and `committed` (at most `through`) is
the committed prefix (`Core::root_append_cap`). The delegate keeps it as
`DelegateState.root_committed` and uses it where it used the cursor: the
group's committed prefix (`deleg_group_through`) and the removal of a
backup from the record (`deleg_group_maintain`). It raises
`root_committed` before it drops an acknowledgement that appended nothing
new, so the root's push (below) is never lost to the echo checks. The root
pushes: after every event (`Core::root_stream_push`), a generation whose
committed prefix rose above the last one sent is sent an unsolicited
acknowledgement, on the round and request of the delegate's last batch,
while the root is usable; without it the delegate would wait for its own
next batch. A push that does not come is asked for (Consequences).
`holder_append_committed` and its use in C3 answers (`Lone` excludes a
lone tenure's appends) are unchanged.

**Q16's recorded alternative** (the root's committed cursor: three copies
on a LAN of three, about two round trips pipelined) was "recorded, not
planned"; this is that alternative, restricted to the root's own
tenure's commit rule, and not a new copy. The delegate still cannot see
the root's backups, and does not need to: it counts what the root says.

**Consequences**:
- A no-backup delegate's `DelegGroup` answers (another node's forwarded
  op, and its own client's op while the delegate is not lone) take one
  more root-to-backup round trip, pipelined with the root's own ship,
  plus the push's hop: the batch goes to the root, the root's append goes
  to its backup, the backup's acknowledgement raises the root's commit,
  and the root answers. A root with no backup listed but one that could be
  had (a candidate being brought up, a peer in budget) waits for the
  archive, as its own answers do. A lone root, an epoch hold, and
  a recorded delegate backup are unchanged. Measured (G1's harness,
  release, topology 3's delegate, p50 / p90): create 464 / 611 us to
  711 / 847, rename 455 / 579 to 965 / 1,089, unlink 439 / 555 to 998 /
  1,124, chmod 397 / 532 to 1,110 / 1,286; G1 (the holder plus 500 us)
  is then over for rename, unlink and chmod (p50 by 207, 244 and 374 us).
  The maintainer accepted the overrun as temporary, against plan 43's rule
  that a failing gate stops its milestone, until M1.2's member copy
  (below) or a cut of the cost. Most of it was not the rule's round trip
  but the root's cap: `root_append_cap` read the generation's
  `journal_origin` range from index 0, over the deleted keys of every row
  it had shipped, twice on the delegate's path and in every root step
  while a push was due. It now reads from past the committed prefix it
  sent (a row the tenure committed stays committed; a new round reads the
  whole range again), and G1 is met on every op: chmod 648 / 777 us,
  rename 700 / 848, unlink 682 / 825, with a p90 margin of 23 to 36 us.
  The rule's own price is about 0.23 ms (two hops and two steps); the
  push already leaves in the step of the backup's acknowledgement.
  PROGRESS, "Oracle I1: class A" and "Item A's cost".
- Where the delegate's own backup is the root's backup too (topology 3),
  the commit takes one local round trip more.
- The root's push is one-way and sent once per rise of the commit, and the
  delegate has no other word of it. A lost push, a root restarted or
  re-adopted between the acknowledgement and the commit (the new
  incarnation's generation has no last batch to push on, and the root is
  the same node, so nothing changes the delegate's round), and a round
  change of the delegate's (the push carries the old round and is dropped
  as stale) each left a quiet delegate's parked answer until its deadline
  and the settle, 9 to 12 s; the outcome was still correct, through the
  holder's committed row. Narrowed: a delegate whose stream has nothing to
  send, and for which an answer has waited a stream tick on a commit the
  root has not told it (`root_committed < streamed_through`), sends the
  root an empty batch on its round (`deleg_poke_root`), once per tick per
  generation while it waits. The commit awaited is the generation's own
  (a parked row above `root_committed`, its group counting the root's
  copy), or that of a generation an answer is held by through a
  dependency (`deleg_caps`: the ask goes to the generation awaited), or,
  once the recorded backup is gone, the one the removal of the backup
  from the record waits for (`deleg_group_maintain`: `acked_max <=
  root_committed`). The root already answers an empty batch with its
  cursor and its commit, on the delegate's round, and keeps it as the
  generation's last batch, so its pushes go on too; the delegate counts
  the answer like a push. The ask is tracked apart from the batch of rows
  in flight (`DelegateState.ask`): a row executed meanwhile streams at
  once, and the ask's answer, failure or timeout never touches the batch
  or the stream's back-off. A refusal, a failure or a timeout of the ask
  backs the asking off as the stream's does (200 ms doubling to 2 s), and
  an answer ends it. Nothing is sent while no answer waits on the root,
  nor while the push comes within the tick (the healthy path: one round
  trip after the batch's acknowledgement). When the ask arrives, the
  answer is released within a tick (50 ms) of the commit plus the round
  trip of the ask; after an ask that is lost, by the request timeout and
  the back-off; after a refusal, by up to 2 s. A stopped or lapsed
  delegate asks nothing (what it holds is the holder's to settle). What
  the sweeps show with every push dropped: the commit is raised by the ask
  hundreds to thousands of times per 1,000 seeds, and the answers that
  wait a second or more fall where the push was their only word
  (`delegated-backup`, `long-delegated-backup`); elsewhere those tails are
  other classes and do not move. Carrying `committed` on `DelegRenewed`
  instead would have reached the same cases at the renewal period (ttl /
  2, 2.5 s of the 5 s default), through the off-core renewal lane, and on
  the wire.
- No version bump, no shim: both ends change together (the project
  carries no compatibility for mixed versions).
- The sim's `+commit` oracle holds on the seeds that failed
  (`i1_a_delegate_counts_the_roots_copy_only_through_what_the_roots_tenure_committed`).

**May revert**: plan 46 M1.2 gives each delegate node one stream and a
member copy (C3's verbatim re-ship of a deposed root's rows, folded in),
so that the root's own tenure no longer has to commit a row before the
delegate may count it; M1.2 deletes the delegate's lone class and
`root_committed` with it, and M1.2 may return to the cursor if the member
copy covers the window.

See: [plan 43](../plans/v1/done/43-commit-rule.md) (§4 the oracle, Q16),
[plan 46](../plans/v1/wip/46-committed-or-final.md) M1.2;
`crates/authority/src/core/delegate.rs` (`root_append_cap`,
`root_stream_push`, `deleg_poke_root`, `on_delegate_stream`,
`on_delegate_stream_ack`, `deleg_group_through`).

## ADR-42: A takeover gate whose journal work is done serves the generations it inherits

**Status**: decided by the maintainer on 2026-11-03 (plan 46 M0.3, S5, option
(a)); interim until plan 46 M1.2. Amends
[ADR-41](#adr-41-a-delegate-counts-the-roots-copy-only-through-rows-the-roots-tenure-has-committed-interim-rule-for-q16)'s
push and plan 46 M0.3's S2.

**Amended by [ADR-44](#adr-44-a-takeover-gate-whose-journal-work-is-done-recalls-on-demand)
(2026-11-05)**: a shippable gate recalls on demand, drains and journals the cut
of a generation a pending op or settle needs ended; it still seals, reclaims,
outwaits and re-delegates nothing.

**Context**: a successor's takeover gate keeps its view closed for the
read-delegation quarantine (12.5 s in the sim) long after its journal work is
done (`PendingGate::shippable`: the marker landed, the predecessor's tail is
applied, the node's own delegate rows are re-appended, the replays have run,
the lock mirror is installed). It learned the delegation table only when it
opened, so it refused every delegate's batch at `through=0`, left renewals
unanswered (S2) and bounced settles on their keys. An op on another node's
subtree outlasted its deadline plus the settle window (9 s + 3 s) and was
answered `EIO`, and the op then took effect when the gate opened (I4
`+unsettled`: 216 of 1,000 `delegated-holder-cut` seeds, 77 of
`delegated-backup`, 26 of `placement-hot`, 81 of
`delegated-no-backup-root-near`, 185 of `long-delegated-backup`). The
quarantine protects keys the previous tenure may have read-delegated: the
grants of a superseded tenure or of a previous incarnation, which no table
this tenure holds lists, and a lone node's kernel caches. A live generation's
keys are not among them: every row of the generation touches only the keys it
owns (a delegate executes only what resolves to its generation; a cross-subtree
op ends it first), the root grants nothing on them after the `Delegate`
record, and a delegate executes nothing before a renewal granted after the
root's earlier grants on the subtree were recalled or outwaited and after that
root's quarantine (every *first* renewal waits for both).

**Decision**: once `shippable`, the gate takes on the table's generations of
other nodes (`delegation_sync` at level `RootSync::Gated`; its own are taken on
and ended at the open, as before):
- it appends and acknowledges their batches, with `committed` per ADR-41, and
  pushes rising commits (`root_stream_push`);
- it answers their renewals; a *first* renewal still waits for the read
  quarantine (`deleg_renew_waits_for_reads`, answered by
  `Timer::GrantQuarantine` while the gate is still pending);
- it redirects a settle on their keys to the delegate, when the generation is
  live, unrecalled, within its window, the delegate is reachable, the settle is
  not the delegate's own, and this tenure has granted the generation (else the
  settle is `Held`: a delegate that lapsed while the gate was not shippable
  answers `NotHolder { root }` and the two would bounce it).
It recalls, seals, reclaims and ends nothing while gated: `start_recall` and
`deleg_recall_plan` (`RecallPlan::Gated`) refuse inside a gate, `root_progress`
ends no generation (the open ends a drained one), `on_deleg_expiry` re-arms,
and the gate serves only a generation it took on from the table
(`GenState::inherited`, not recalled, not ended). A gate that is not shippable
or is releasing is unchanged. A settle of the gated root's own plans no recall
(`execute_local_outcome`): the gate ends its own generations at the open, and
`start_recall` does not know them.

**Two findings of the review, closed here**:
- *A key can enter a generation through a root-only row* (plan 45's key move):
  an inode's keys belong to the owner of its primary name's parent (the lowest
  `RDentry` key), so the unlink of the primary name, in a root directory, of a
  file also named in a delegated one resolved to the root alone, recalled
  nothing, and left the file in the delegation with the read delegations the
  root had made on it still live. `TouchSet::from_op_in_names` holds the name
  that becomes the primary one (for an unlink, the names a rename or an
  exchange moves, the name a rename overwrites, a stranded replay's records),
  applying the moves one after another to a per-inode name list, so an op that
  removes the primary and then the next name of one inode (a stranded replay's
  records) holds the third name too; the op is cross-subtree and the root recalls and re-delegates
  (`delegate_dir`'s read recalls then cover the file). It closes the same race
  for a usable root. Cost: only while a delegation exists, in `keys_of_op_in`
  and the FUSE fast paths, the inode's names are read in key order only until
  the outcome is decided. The first names of an inode are read through its
  per-inode primary row (the `primaries` keyspace: the lowest `RDentry` key of
  the inode, kept in the same transaction as every write of a name, with a
  flag that says the inode has exactly that one name): one point get, then one
  seek at the primary. One name is read unless the primary leaves (then two),
  and a single-name inode is answered by the row alone. The cost does not
  depend on how many names were unlinked before, which a scan from the start
  of the inode's range did, because a delete leaves a tombstone at the name's
  key that a forward scan steps over before the first live key (in a link
  order where the primary stays and the others go in key order, M1 and
  stress-ng, 8,192 links with a grant took 25 to 48 s against 0.7 to 1.9 s,
  and the unlinks of the names that sort below the primary made every later
  one pay for them too). The keys are
  unchanged (an implementation note, no decision change: `from_op_in_names`
  asks `names(ino, limit)` for a prefix, starting at one and doubling it
  until some fetched name survives the op's moves, and the
  simulation and the meta tests compare it with the full computation); the
  ops it makes cross-subtree are those of an inode with several
  names whose primary name leaves while another name is in a delegated
  subtree. A delegate no longer executes the unlink of the primary name of a
  file whose next name is in another generation of its own (the state a
  review follow-up of 5b6a6b1e built could not arise any more).
- *The gate could recall or end a generation once it knew one*: closed at the
  choke points above.

**Consequences**:
- Settles on another node's live generation are answered by its delegate
  within the window, a delegate's grant runs through its root's takeover
  instead of lapsing, and the gated root's own clients waiting for a
  delegate's row are answered once the row ships (`ship_landed` runs
  `answer_awaiting_log` when rows shipped inside a gate; without that call the
  op waited for the next appended batch, applied segment or inbox recheck). Windows of inherited
  generations start at `shippable`, not at the gate's opening (the bound is
  unchanged: any instant after the tenure began). The off-core lane stays off
  in the gate (a fenced root publishes no certificate).
- `committed` inside the gate: a lone gated root (no backup listed) counted its
  journal at once (`u64::MAX`, as a lone usable root under ADR-41) until plan
  46 M1.1 step 1 (ADR-41's amendment): it, like a backed one, raises it when
  the row ships (nothing is backed before the gate opens).
- New interaction found by the sweeps, fixed here (two I1 classes):
  - *Fix A.* Inside the gate the replica's `completed` also holds what the gate
    re-appended to its journal; `answer_awaiting_log` no longer answers an op of
    this node from it before it ships (I1: an inbox op answered from the
    re-shipped tail). The guard skips exactly the rids whose `Completed` or
    `Refused` row is still in the unshipped journal; the node's own ship answers
    the op: `ship_landed` calls `answer_awaiting_log` when rows shipped while the
    gate is pending (the other answers are the next appended batch, applied
    segment or sealed drain, the inbox recheck, `resolve_moot_waits` at the open
    and the op's deadline).
  - *Fix B.* A node that is a generation's root and its recorded backup
    acknowledges a backup append only through what the log holds
    (`root_log_floor`), not through its own unshipped appends of the stream
    (I1: a delegate answered a row its backup did not yet hold). The floor
    applies to a usable root and to a deposed root as well as a gated one: it
    holds whenever the node has unshipped holder appends of the generation,
    whether or not it still has the generation's `GenState` (a deposed root
    drops it in `deleg_on_lease_gone` and keeps its unshipped appends in the
    journal, and in `log_stream_idx`, until its recovery strands them). An
    earlier version of this change applied it only while the node held the
    `GenState`, which left the deposed root open; the usable root was never
    open. Cost, open: the floor reads the generation's unshipped holder
    appends from index 0 (`holder_appends`), which walks the deleted
    `journal_origin` keys of the generation's shipped history. The holder
    append tip only rises and a strand deletes journal rows without advancing
    the shipped watermark, so the tip is clamped to the journal's highest seq
    (every unshipped append has its last row in the journal above the
    watermark): the full scan runs only while this node holds unshipped holder
    appends, mainly a backup that became the root at a takeover, and not on a
    recovered, deposed holder that stays a follower. It never runs in
    `root_append_cap` (plan 43 G1). No lower bound for the scan could be shown
    safe from the state the core keeps (the backup's last acknowledgement and
    `committed_sent` both count rows that are still unshipped), so a bound
    needs new tracking of the generation's first unshipped append.
- What the gate still cannot answer, as before and by this decision: an op that
  needs a generation recalled or ended (a cross-subtree op, a generation whose
  delegate rebooted and is stopped), and a delegate that restarted in the gate
  (its first renewal waits for the quarantine). (The first class is closed by
  [ADR-44](#adr-44-a-takeover-gate-whose-journal-work-is-done-recalls-on-demand); the delegate
  restarted in the gate remains.) Over 1,000 seeds (`+commit`,
  before and after, without and with `AUTHORITY_SIM_LEASE_READS=0:0:800:1000`)
  the unsettled `EIO`s with a sequencer reachable fall from 252 / 470 to
  144 / 251 (`delegated-holder-cut`), 85 / 131 to 32 / 74 (`delegated-backup`),
  35 / 42 to 8 / 30 (`placement-hot`), 91 / 133 to 30 / 57
  (`delegated-no-backup-root-near`), 236 / 413 to 109 / 199
  (`long-delegated-backup`); the residual sampled (PROGRESS, "S5") is these
  classes, not the settle on a live delegate. The allowed count of "no
  sequencer in time, generation outwait, keys across generations" rises, and
  the classifier (`sim/reach.rs`) did not change: its input did. A gated
  renewal now publishes a later grant end, so `gen_end_due`'s `by_grant` moves
  later, and an op on a generation whose delegate is not in force becomes "no
  sequencer in time". That is a real outwait of the product, not a relabelling
  that hides I4 cases, and a real availability cost when a delegate dies inside
  the gate: the root cannot end its generation before the later window. The
  totals fall.
- No version bump, no shim.
- Residual, not new: a root grant on a directory whose entry names a multi-link
  inode with its primary link inside the subtree (ADR-36's dentry copy of a
  directory's attributes, and a remote-dentry lookup of a multi-link inode) is
  not recalled by the append of a delegate's row; a usable root's own grants
  have the same shape today. The gate adds the previous tenure's grants to this
  class for its span. A grant the previous root made only in memory is trusted
  through a delegate's `first: false` renewal (`until == 0` is the delegate's
  "never granted in this process"; a same-boot restart sends `first: true`
  again, conservatively).

**Rejected**: (b) a shippable gate recalls the generations (`DelegCut`): it
ends grants that plan 46's sticky grants are meant to keep, and it executes a
recall inside a view that is closed.
[ADR-44](#adr-44-a-takeover-gate-whose-journal-work-is-done-recalls-on-demand) takes the
on-demand form instead.

**May revert**: under plan 46 M1.2's one stream per node with a member copy and
sticky grants, the gate's inheritance of a node stream and its handling of
renewals are re-derived from the node's record. If M1.2's ownership walk or the
member copy makes the root's append unnecessary inside the gate, this rule goes
with `GenState`.

See: `crates/authority/src/core/delegate.rs` (`delegation_sync`,
`root_gated_shippable`, `gated_serves`, `on_delegate_stream`, `on_deleg_renew`,
`deleg_recall_plan`, `root_log_floor`), `holder.rs` (`gate_settle`),
`client.rs`, `crates/meta/src/replay.rs` (`TouchSet::from_op_in_names`);
[plan 46](../plans/v1/wip/46-committed-or-final.md) M0.3 S5; PROGRESS "S5".

## ADR-43: A generation number carries the epoch of the tenure that minted it

**Status**: decided by the maintainer on 2026-11-04 (plan 46 M0.3, the L4
follow-up). Amends the generation identity of
[ADR-23](#adr-23-delegated-sub-sequencers-over-one-log); the rule of ADR-41
and [ADR-42](#adr-42-a-takeover-gate-whose-journal-work-is-done-serves-the-generations-it-inherits)
(a gate inherits other nodes' generations *by number*) is unchanged.
Amended at plan 46 M1.2 close (2026-11-18): the orphan-rows paragraph states why a delegate's gated row never meets
an orphan cut of 0 answered (review M4).

**Context**: a root minted `max(its counter, table.max_gen() + 1)` from its own
view of the log. Two roots of different epochs whose views agree on `max_gen`
minted the same number. That happens whenever a root is deposed without
knowing it (a seal-based takeover, a suspend) and keeps granting, in two
directions: the deposed root's grant never ships and the successor then mints
the same number ("orphan first": the void its journaled end left met the
successor's grant, L4, placement-hot 6239, 15418), or the successor's grant is
in the log and the deposed root's lagging replica mints the same number for
another directory ("real first", placement-hot 16871: four nodes held the real
grant's rows and marks of the number when it was minted again). A probe on the
old mint counted it: 133 of 20,000 `placement-hot` seeds (knob
`AUTHORITY_SIM_LEASE_READS=0:0:800:1000`) and 0 to 5 of 2,000 in each delegated
configuration. Every per-generation key assumes the rule that the code states
("a generation number is a stream's identity, never reused across roots"): the
session void, the journal origin and the L1 mark, `deleg_idx`,
`deleg_stranded`, `deleg_held_boot`, `deleg_log_idx` and the void cut, the
delegate backup's tail, seal and acknowledgement, the read delegations' epoch.
With a reused number, state left by one grant is read as the other's: mostly
liveness (a stream gap, a delegate stopped, a backup sealed for good), and three
integrity paths (the origin-keyed retire, the L1 mark, the backup's tail and
acknowledgement). No sweep witnessed an integrity failure (no delegate executed a
row under a grant the log never carried), but the precondition of those paths
is reached often, and plan 46 M1.2 keeps `(gen, idx)` as the stream identity.

**Decision**: a generation number is minted by one tenure, in its own epoch's
block.
- `gen = epoch << 32 | n`, `epoch` the lease epoch of the S3 lease the minting
  root holds (`LeaseState::held_epoch`: one holder per lease epoch, every
  acquisition takes `epoch + 1`; a continuation-epoch hold has no such epoch and
  mints nothing, and `delegate_dir` refuses under one anyway), `n >= 1` from the
  node's persisted counter (`next_deleg_gen` in `local`, the value `gen + 1`).
- The counter is committed and `sync`ed before the number is returned, so before
  the grant leaves (the idiom of `kv_set_durable`). That sync is load-bearing: a
  node re-claiming its own lease keeps its epoch (`own` implies the previous
  epoch), so one epoch spans a crash and restart of its holder, and commits are
  `PersistMode::Buffer`: without it a host crash after the grant left could mint
  `n` again. The sim cannot witness this (a simulated crash keeps the `Meta`), so
  the meta test of the counter across a reopen covers persistence only.
- A root mints only in its own block; a number outside it, from any source, is
  refused (`MetaError::Invalid`, "outside epoch E's block"): `gen =
  max(counter, at_least, epoch << 32 | 1)`, and a `gen` whose epoch is not the
  minter's, because the counter or the log's floor `at_least = max_gen + 1`
  names a later tenure's number, is not minted (a legitimate holder of epoch `e`
  cannot see a block above `e`: epochs only rise and a higher epoch in the log
  deposes it; so the refusal is the deposed root's, and a rule of its own is not
  needed). `at_least` stays as the floor for a lost counter. A block is exhausted
  at `n = u32::MAX - 1`; an epoch above `GEN_MAX_EPOCH = 2^29 - 1` cannot mint
  (lease epochs grow by one per acquisition: unreachable).
- A re-adopted epoch continues its counter; a re-win after a loss is a new epoch
  (`epoch + 1`) and a new block; a replica rebuilt from a side replica keeps
  `local` and with it the counter. `max_gen` stays monotone in log order (`n`
  rises within a tenure, blocks rise with the epoch), so "the log's highest number
  floors the next mint" and `deps()`'s newest-first cap keep working.
- Number space. The numbers are large and sparse. `GEN_MAX_EPOCH` keeps every
  `BASE + gen` space of the code inside its own range: a delegate's backup tail
  (`DELEG_BACKUP_BASE + gen`, in `backup_tail` beside the member copies at
  `2 << 48 + epoch`) moves from `1 << 48` to `1 << 62`, because a number of epoch
  65,536 reached `2 << 48`, so a delegate's rows would have landed on member-copy
  slots and each side's clear would have deleted the other's (`backup_clear` now
  stops at the member copies' base; `deleg_backup_slot_never_meets_a_member_copy_slot`);
  the parked-wait ids (`1 << 62 + gen`) and the read delegations' epochs
  (`1 << 48 + gen`) stay below `2^63`. `tail_key` is fixed-width big-endian, a
  `Streams` entry and `Gen` are `u64`, the model crate's bitmask generations are
  its own abstract ones.
- The session's restart seeding walks the generations the store keeps a key of
  (`deleg_log_idx`, `deleg_void_cut`) and the live ones, not `1..=max_gen`, and
  voids a keyed generation the table does not list only at or below the table's
  highest (`seed_generations`): a key above it, which a deposed root's stranded
  appends leave behind (`retract_log_idx_tx` keeps the key while the strand rolls
  the table back below it), names a grant the log may yet carry, and is held, not
  voided. A generation the table ended before the open with no key left here (the
  rebuild window of a side replica that began after the end) is voided lazily, at
  the cut 0 the eager seeding gave it, when a root's check of a dependency on it
  says no (`Meta::reaches_deps`, `reaches_streams_deps`, and `deps_lost_deps`,
  which the executors ask first: `holder.rs` `mutate_request`, the delegate
  stream's append and drain; were only the reaches check to void, the first
  arrival of an op whose dependency is past the generation's real cut would pass
  `deps_lost`, be reached by the void and execute ahead of its cause; one table
  read, on that path only). Only a generation that ended before the open qualifies
  (`SessionState::ended_before_open`): the end of one this incarnation saw may be
  a streamed-ahead install the successor strands, and only the durable log voids
  those. The same rule holds for an end that only outstanding speculation carries,
  at the open and on the read path: a `Recall`/`RecallCut` among the records of a
  live `Shadow` or `Streamed` entry, for a generation with no `deleg_void_cut` key
  (`Meta::speculatively_ended_generations`), is not an end yet. Such an install
  wrote the table row without the void, and both the open's seeding (from the
  table the store holds) and a read's `void_ended_among` (from the current table)
  would otherwise void it, and the entry's strand relists the generation with
  nothing to lift the void (only a `Local` strand stages an unvoid): a dependency
  on rows of it the replica does not hold would pass `reaches_streams`, an op
  executing ahead of its cause (the seed-6239 class). The seeding treats such a
  generation as live, held through its log index, and `void_ended_among` skips it
  (the table and the set read in one snapshot); the durable `RecallCut` voids it at
  the record's cut. A stored table's `max_gen` also counts a streamed-ahead
  `Delegate`, so the bound `gen <= max_gen` can sit above the log's: a keyed number
  below such a grant of a later tenure is an orphan of an earlier one, and voiding
  it matches the orphan rule. (The first version voided any unlisted generation below `max_gen`; the
  sweep moved four seeds of `long-delegated-late-answers` 0..100 and the
  unsettled ceiling test failed.)
- The in-process rebuild (`replace_ns_from_rebuilt`: the driver's and the sim's
  retention and deposition rebuilds, nothing reopened) replaces `ns` wholesale, so
  a generation that ended inside its window would have no key here and the session
  would not be seeded again: a dependency on it would wait for the rest of the
  process, and after a restart the lazy void would meet it at cut 0 and report
  dependencies at or below its real cut as lost. The rebuild copies the side
  replica's `deleg_log_idx:*` and `deleg_void_cut:*` keys (raise-only, after the
  reset's strand), seeds the session from the store as an open does (the cut of an
  ended generation is set from the store, not raised over the session's: a deposed
  root's own stranded cut may sit above the log's) and takes the side replica's
  table, read before the commit, as the open-table snapshot. Not the table the
  store holds after it: the reset re-applies kept committed entries onto the
  rebuilt namespace, and a streamed-ahead `RecallCut` among them writes the table
  row without the void, which the restriction keeps out of `ended_before_open`.
- What the sweeps do not witness. The sim's nodes open one in-memory `Meta` and a
  simulated restart keeps it (`session().reset()` keeps the open-table snapshot,
  the empty one of the creation), so at a restart `ended_before_open` is false and
  the seeding runs on an empty store: the sim never exercises the restart's
  lazy void, and "the sweeps match main" says nothing about it; only the meta
  tests (`generation_epochs.rs`, the session unit tests) cover it. The sim does
  run the in-process rebuild, which refreshes the snapshot, so the restricted
  lazy void and the rebuild's key copy are reachable there, after a rebuild only.
- What an orphan number leaves behind keeps its own identity. An orphan number is
  below the successor's block and never listed. It is voided for good once the
  table passes it: on the root's forward path only after a restart or an
  in-process rebuild (the seeding, or the lazy void, meets it then); within an
  incarnation, only a read voids it (`void_ended_generations`), and not an end only
  outstanding speculation carries. The orphan-rows item is closed for the operator-abandon and the no-tail takeover cases
  (`OrphanProof`): an abandon of the root group of an epoch (`GroupAbandoned { gen: 0 }`) proves the log never grants a
  number of that epoch or an older one that it does not carry yet; a takeover marker that carries no tail
  (`TailFollowsThrough { prev_epoch, through: 0 }`, no other tail announced) proves it for numbers of `prev_epoch` only (its
  later segments are fenced, none of it is re-shipped, and only a tenure's own successor re-ships a tenure's tail; an older epoch's
  committed rows may still ride a tail a later claim fetches, D2; members may hold committed rows of that epoch, as after a
  claim without a tail, and drop them under member rule 2, and a committed entry's grant is never stranded, so stays listed).
  Only the first marker of an epoch carries the no-tail proof: a root that re-adopts its own lease after a restart keeps its
  epoch and ships a second marker whose no-tail record says nothing of the tail its tenure's first marker announced and its
  journal may still hold, so a replica honours the record on the first segment of an epoch only, and the claimant of a
  re-adoption never gets one. A covered number that the table no
  longer lists, that this replica holds no trace of in the log (no cut key, no log index) and that no outstanding speculation
  ends is ended as the log's `Recall` would, at what the log holds of it (0), after the cut loop (a generation the segment
  itself ends stays out by its cut key): its rows roll back and replay by rid (a delegate's gated row is dropped there instead, C2 §3.8. Such a row is never answered: the delegate honours a
  grant only once the root's configuration committed its `DelegateNode` (plan 46 M1.2 step 8b: a lone root streams
  nothing ahead, a backed root streams only rows its group holds as committed, an uncommitted streamed grant waits
  for the log), and a `DelegGroup` answer needs the root's committed prefix of its appends (ADR-41, amended) or the
  delegate's own backup under a `DelegateNodeGroup` record the delegate applies from its table, which follows the
  grant. Either way the grant is in the root's group or the archive, so the claim names a tail that carries it or the
  log lists the generation, and no orphan end at a cut of 0 meets an answered row. Witnesses:
  `acked_at_or_below_cut` strict in every configuration, the core test of step 8b, and
  `an_orphan_end_drops_a_delegates_gated_row_of_a_grant_it_never_honoured`. The L2b pin retired at the M1.2 close.) Candidates are the table's list before the
  strand, the numbers a live entry's records grant (a streamed `Delegate` whose `RecallCut` streamed too), the generations
  this node holds delegate rows of (`deleg_gens_awaiting_end`) and those of its live shadows and hints. Old-mint numbers are
  left alone. The claimant never applies its own marker as a segment, so its takeover strand runs the same rule with its
  marker's proof (`strand_for_takeover_carrying`), and marks the ended numbers stranded: a claimant that was the orphan's
  delegate otherwise kept its rows of it and shipped them as its first root rows, rows of a generation the log never granted,
  ahead of the stranded root rows they were executed on. For the same reason the gate's re-append of its own delegate rows
  after a re-applied tail skips a generation the table does not list. Restart seeding exception: a kept cut above `max_gen`
  voids at restart; cut keys come only from a durable end the log applied, a root's own journaled end (retracted on strand),
  a rebuild's copy of the side replica's keys, or this rule, so a streamed-ahead end (no key) stays live. The N4 case (a
  streamed-ahead `Delegate(g)` and `RecallCut(g)` both outstanding at a restart, then stranded) is closed when the strand is a
  covered marker's. The claimant's proof is persisted per epoch (`local["gate_orphan_proof"]`) before its marker can
  ship (a failed write withholds the marker: the gate stays pending and retries), and the strand of a re-adoption of the same epoch reads it back (an other epoch's is ignored; a re-adoption writes none),
  so a claimant that crashed between its marker and its strand still runs the rule; a backup-role read or write failure fails the claim or acquisition (never "no role, no tail"), and a marker's abandon comes from the gate's `gate_abandoned`, not the in-memory claim; a takeover that ships no marker (a released
  lease) computes and keeps no proof. A claimant's strand also takes out, with or without a tail, its own delegate rows of every
  generation the table does not list (plan 46 M0.4 review MUST-1): with no tail nothing older than its claim that the log
  does not carry ever ships, so such a generation's `Delegate` never reaches the log; the rows are queued for replay by rid
  (the replay dedups against the rid's outcome in the log, so a rid the log settled `Refused` never executes), the generation
  is ended at what the log holds of it and marked stranded. This closes the integrity side of a takeover that carries a tail
  below a grant: the grant's delegate, claiming later without a tail (its predecessor had no backup, or released), shipped
  those rows as root rows under an origin the log never granted, completing rids the log had refused
  (`a_claimant_without_a_tail_ships_none_of_its_rows_of_a_generation_the_log_never_listed`). Residuals, still open: a
  takeover that carries a tail (a grant past the sealed `through` never ships, but a replica cannot tell where the grant sat
  without per-row tail facts), so the stall and the N4 wait remain there on every replica until the generation's delegate
  claims the root (no row of it reaches the log: only the delegate's journal holds them past the sealed `through`, and its
  own claim now strands them; the delegate's replica shows their effects meanwhile); a rebuild window spanning the marker; a re-adoption whose crashed predecessor never landed its first marker (the
  re-adoption's marker is then the first of the epoch; its tail is re-shipped from the persisted backup role, and a
  re-adopted lease that names an inherited tail never gets a no-tail record); the persisted proof's read failing (read as
  none; the crash window is then open); and a sticky grant (plan 46 M1.2: a later tenure
  journals `Delegate` for an older number), which voids the no-tail rule's premise that a number is minted and journaled only by
  its epoch's tenure: the rule must be revisited before sticky grants land.
- Plan 46 M1.2: `DelegateNode.gen` is minted by the same rule; a sticky grant keeps
  its minting epoch across tenures (the number is the grant's identity, not the
  holder's ownership); `gen_epoch(gen) == my epoch` now says "granted by this
  tenure".
- No backward compatibility: a store's old small counter and old numbers are
  harmless (the block's start is the floor, an old number is below every block),
  and no old on-disk state needs reading. No shim, no version bump.

**Residual, outside the model**: a state directory wiped and then re-adopting its
own epoch (`own` needs only `prev.holder == me`) starts the counter at 0 and is
protected only by `at_least` from the log: the same class as a lost journal.

**Rejected**:
- (B) Identity at every consumer: key `journal_origin`, `deleg_idx`, `deleg_gated`,
  `deleg_log_idx`, `deleg_void_cut`, `deleg_streamed`, `deleg_held_boot`,
  `deleg_stranded`, the backup tail and seal, `dl.sealed` and `dl.backing` by
  `(gen, grant epoch)`, and carry the grant epoch in every origin, stream batch,
  backup append and dependency. It is this rule spread over ten key families and
  four wire paths.
- (B') Purge a number's state when its grant is applied: covers "orphan first"
  only; in "real first" the orphan state is created after the real grant and
  nothing tells the two apart by number.
- (C) Nothing beyond L4's unvoid at a grant: a latent integrity hole whose
  precondition is reached in about 0.7% of `placement-hot` seeds, moved unchanged
  into M1.2.

**Consequences**:
- Two tenures never mint the same number, in either direction; the sim's oracle
  ("no generation number is minted twice", `Report::gens_minted`) fails a seed that
  does, and fails seeds 16871, 1659 and 2958 on the old mint.
- Origins, dependencies, stream batches and backup appends carry a number of 5
  varint bytes (epochs below 8; 6 below 1,024, 7 below 131,072, 8 below 16.7
  million) where they carried 1. Measured in the sim, whose rows are tiny: the log's
  segments grow by 2.0% stored (2.5% decompressed) in `placement-hot+commit` and by
  7 to 12% stored in the delegated configurations (PROGRESS "ADR-43").
- One `fsync` per grant (grants are rare: placement windows are 30 s).
- A generation whose end only outstanding `Shadow`/`Streamed` speculation carries is held live by the open
  and by the read path until the durable `RecallCut` arrives or the entry strands: a watermark or dependency on
  it waits for the log, where it was refused or passed early. Cost: one scan of the outstanding speculation at the
  open, and on a read only when unreached generations exist. Open: a `Local`-only race, older than this
  change: a read that took its generations before the root journaled a `Local` end and its snapshot between that
  commit and the strand leaves a void applied after the strand's staged unvoid (under one snapshot a `Shadow` or
  `Streamed` strand cannot relist a generation the read voids: the entry is live, so the generation is in the set,
  or not yet installed, so the generation is still listed); and a crash between
  the skipped streamed `RecallCut`'s apply and `persist_void_cut` restarts with the end durable and no key, so the
  open voids at the log index, not the record's cut (over-refusal of dependencies between the two, no reordering).
- A latent bug on the base the branch moves from (f188c707): the rolled-back
  hole pass (`hole_tail_rolled_back_tx`) scanned the backup tail's keyspace up to
  `MEMBER_COPY_BASE`, which took in a delegate's rows at `1 << 48` to `2 << 48`,
  and decoded them as `BackupTx`; a `DelegateTx` with a `rid` misparses, which
  either errors (aborting the `backup_append` or strand transaction) or yields
  garbage that matches no identity. Moving the delegate's slots to `1 << 62` and
  stopping the pass and `backup_clear` at the member copies' base fixes it.
- The CLI's abandon wait line shows a number as `epoch:n (number)` and the
  daemon's log lines as `epoch:n` (`GenLabel`); `--gen` takes the number, and the
  daemon's control replies print the number alone.

**May revert**: never as a whole; under plan 46 M1.2's one stream per node the minting
site moves to the `DelegateNode` record, the rule does not.

See: `crates/meta/src/delegation.rs` (`next_delegation_gen`, `GEN_MAX_EPOCH`,
`gen_epoch`), `crates/authority/src/core/delegate.rs` (`delegate_dir`),
`crates/meta/src/session.rs` (`seed_generations`, `reaches_deps`),
`crates/meta/src/store/backup.rs` (`DELEG_BACKUP_BASE`); tests
`two_tenures_never_mint_the_same_generation_number`,
`crates/meta/tests/generation_epochs.rs`, sim
`regression_no_generation_number_is_minted_twice`;
[plan 46](../plans/v1/wip/46-committed-or-final.md) M0.3, §5.2; PROGRESS "ADR-43".

## ADR-44: A takeover gate whose journal work is done recalls on demand

**Status**: decided by the maintainer on 2026-11-05 (plan 46 M0.4 follow-up;
the spec reviewed before it landed); interim until plan 46 M1.3. Amends
[ADR-42](#adr-42-a-takeover-gate-whose-journal-work-is-done-serves-the-generations-it-inherits)'s "recalls, seals, reclaims and ends nothing".

**Context**: under ADR-42 an op that needs a generation of another node
recalled (keys across generations; a generation its delegate disowned or whose
delegate is unreachable or past its window) waited for the gate to open (the
12.5 s read quarantine plus the drain) before the root sent the recall. Its
requester's deadline and settle window (9 s + 3 s) ran out meanwhile: the
settle was `Busy` (S1 answers only keys the gate owns), the `EIO` went
unsettled, and the op took effect after the open. The stricter I4 classifier
(SHOULD-2 of the M0.4 review) counts 432 such `EIO`s as violations over 2,000
seeds of the delegated configurations.

**Decision**: a shippable gate (lease held, not lost, not releasing,
`PendingGate::shippable`, `journal_ship_epoch` in force) recalls, on demand,
exactly the generations an open root would recall for a pending op or settle it
is asked to execute or settle, and only among the generations of other nodes it
took on from the table (`GenState::inherited`, not ended, not a designation):
- what: every involved generation of a cross-subtree op (`redelegate` set, the
  re-grant waits for the open); the one a single-generation forward or settle
  falls under when the open root's S3 test would not redirect it (ended,
  recalling, past its window, delegate unreachable, or the delegate's own op or
  settle: for an inherited generation `grant_in_flight` is false, so a
  delegate's own request counts as disowned also while its first renewal only
  waits for the quarantine; M1.3's holder-initiated release replaces that
  test); every involved generation of the gated root's own op or settle that
  reaches `route` (as `execute_local_outcome` plans it for an open root). Entry
  points: `on_forward`'s fenced branch, `route` and `on_forward_backoff` for the
  gated root's own ops and settles and the takeover drain's halt for an inbox
  op. One function decides, `Core::gate_recall_on_demand`;
  `start_recall` refuses in a gate that is not shippable and, in one that is,
  any generation not inherited or this node's.
- when: at the first such request after `shippable`, and again on a later one
  while no recall is in flight. Never at `shippable`, a sync, an expiry, a
  renewal or a batch.
- not: no seal, no reclaim or outwait (`on_deleg_expiry` re-arms), no end of a
  generation it did not recall on demand (its own end at the open; a recall kept
  from a usable phase ends at the open), no renewal of a generation it recalls
  (left unanswered, S2), no re-delegation, no execution before the open (the
  forward stays `Busy`).
- the drain and the end: the gate takes the recalled generation's batches
  (`gated_takes_stream`), resends the recall (L3) for `gate_recalled` only, and
  once `cursor >= through` journals the end (`RecallCut { through: cursor }`,
  `void_stream`, `note_void_cut`, its own speculation stranded, the returned
  lock grants installed) inside the gate.
- the settle: `Held` (`recall_hold_ms`, no attempt spent; before: `Busy`) while
  the recall is in flight; once the cut is journaled the keys are the gate's and
  S1 answers: a rid with no outcome gets the journaled `Refused { ABANDONED }`
  once its row ships, a rid that took effect is `Held` until the open (M8). The
  gated root's own settle waits in `Backoff` (`ClientOp::gate_recall_wait`) and
  is routed as a settle again, not down the lease path.

**Integrity**: the recall, the drain and the cut are the open root's code paths
under the same lease; the cut is a journal row after the marker, the tail and
the gate's own rows and after every appended row of the generation (tail rows
are at or below `log_stream_idx`, the inherited cursor); a deposition strands it
like an open root's (the cut retracted, the void lifted, the successor inherits
the generation live and the stopped delegate answers again from
`handed_back`); ADR-43's orphan rule sees a durable end of a listed number; the
drained batches are acknowledged with `committed` per ADR-41 as ADR-42 already
does, and inherit the lone gate's exposure (M0.4 STAGE-1, not new). No new
acknowledgement class (I1); the op is never parked at the gate and a
delegate-executed copy is in the log before the cut (I2, I2c); `Abandoned` only
on the gate's own keys for a rid with no outcome here (I4); the cut is at the
cursor and the gate's speculation of the generation strands and replays (I5).
The read quarantine covers every key it covered: the ended generation's keys
join it, and the gate's view stays closed until the open.

**Consequences**: over 2,000 seeds the stricter classifier's unsettled-`EIO`
violations fall from 281/676 (long-delegated-late-answers, without/with slow
lease reads) to 15/152, 29/65 to 2/32 (placement-hot), 325/627 to 35/100
(delegated-holder-cut), 174/406 to 2/70 (long-delegated-backup); no failing
seed; I1, I2, I2c, I5 unchanged; I4 late landings fall. Residual: the gated
root's own op whose live delegate waits for its first renewal, a rid that took
effect (held until the quarantine), a gate that is not shippable while the recall drains (seed 1796: a
gate paused past its lease with the recall in flight; the end is journaled at the
next event once it is shippable again, else at the open; the seed stays open as a
liveness case), an unreachable delegate (`Held` until the open; the
lease path could not answer either), a refusal not shipped by the window's end.
Cost: none on an open root; in the gate one recall per needed generation, 12 to
20 s earlier than before; a cross-subtree op's subtree is re-granted at the open
and may be recalled once more by the op's retry (`deleg_gate_redelegated` counts it); a forwarded settle is `Held`
instead of `Busy`. Two S5 unit tests changed their expectation (a disowned and
an outwaited generation: recalled and `Held`, were `Busy`); the m03 witness
seed moved from 2 to 449 (2 and 260 are closed by this rule). No version bump,
no shim.

**Rejected**: wholesale recall in the gate (ADR-42 (b): ends grants sticky
grants keep); a cut held until the open with the settle answered from the drain
state (a root refusal journaled on a delegated key); `Held` until the open (no
I4 fix); redirecting a cross-subtree settle to a delegate (it cannot settle
keys outside its subtree).

**May revert**: under plan 46 M1.2/M1.3 the recall is a request the holder
answers with `SubtreeReleased`; the rule becomes "the subtrees the op needs
released", the end the journaled release, and `GenState::gate_recalled` goes
with `GenState`.

*Amended by plan 46 M1.2 step 10:* the recall is a `ReleaseRequest { gen,
dirs }`, one way; the delegate answers in its stream with a `StreamReleased`
(or `SubtreeReleased`) row, and the gate ends the generation once it has
appended that row (the drain `root_progress` waits for), the L3 resend
applying to the request. The gate's on-demand recall asks for every subtree
of the stream; a release of some subtrees only is the open root's
(`request_release`), the gate sequences nothing it has not taken whole.

See: `crates/authority/src/core/delegate.rs` (`gate_recall_on_demand`,
`gated_takes_stream`, `start_recall`, `on_release_resend`,
`root_progress`), `holder.rs` (`on_forward`'s fenced branch, `gate_settle`),
`client.rs` (`route`, `on_forward_backoff`, `settle_route`,
`ClientOp::gate_recall_wait`), `inbox.rs`; tests
`igr_a_shippable_gate_recalls_the_generation_a_cross_op_needs` (fail-before),
`igr_a_gate_recalls_nothing_unprompted`, sim
`s5_a_gated_root_serves_another_nodes_generation`,
`m03_the_configurations_without_an_unsettled_eio_run_strict`; plan 46 M0.4
follow-up; the M0.4 review STAGE-1 "ADR-42's in-gate class" (superseded by this
decision).

## ADR-45: An op sent to a non-stealable holder is never refused for good

**Status**: decided by the maintainer on 2026-11-09 (plan 46 M1.3 step 5, the
`sticky-ttl` I1 finding). Amended by
[ADR-47](#adr-47-an-executor-runs-a-forward-only-under-the-generation-it-was-routed-by):
the requester-side mechanism of the Decision and both known limits are
replaced; the I4 exception, the renewal back-off and `accepted_by_delegate`
stay. Amends invariant I4 ("an `EIO` told means the op did
not and will not happen") for one case, and the refusal rules of
[ADR-40](#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay)
for a non-stealable grant.

**Context**: the holder of a sticky grant or a designation is final for its
keys and is never recalled to execute an op (a refusal stands in for the
recall: `EROFS`, or `EXDEV` across subtrees, nothing journaled; the inbox drain
journals `Refused`). A requester that sent an op to the holder and heard no
answer cannot tell whether the holder ran it. The root, or the drain of its
inbox, then refused the same rid for good, and the holder's row reached the log
later: `Refused` and `Completed` for one rid (I1), found by `sticky-ttl` in 8 of
2,000 seeds (110, 624, 772, ...). The refuser cannot know the op was sent on;
only the requester can.

**Decision** (the requester-side mechanism below is replaced by ADR-47's
executor-side route fencing; it is kept as the history of the change):
the requester remembers that it sent an op to a designee (its
table lists the target, or the root redirected the op to it, the table listing
it or not) and does not accept such a refusal as the answer: the root's
unjournaled `EROFS`/`EXDEV` is asked again like a `Held`, and the op is not put
in the inbox when the root is out of reach. It ends by the holder's row (dedup),
the root's answer once the holder is reachable or its stream has ended, or, at
the op's deadlines, in doubt (the settle's unsettled `EIO`, bounded by
`settle_cap`). The sim counts that `EIO` apart (`unsettled_nonstealable_holder`,
named by rid) and does not treat it as an I4 violation; the late-landing oracles
are unchanged. A resubmission of a rid that went in doubt carries both
marks over (sent to a designee, redirected to one), per rid. Only the root's
designee redirect, which names the designee's generation, marks an op; a lease
holder's redirect (a deposed root naming the new one, a delegate naming the
root) does not. A root's own client op under a sticky grant whose holder is out of
reach waits on the grant instead of being refused.

A designee is never cached as the lease holder (`cached_holder`), by any
redirect: the mutation, strict-read and lock redirects each carry the
delegation's generation (`NotHolder.gen`, `ReadIndexOutcome::NotHolder.gen`,
`NotOwner.gen`) when the root names a delegate, and a requester that sees one
does not cache the target, even when its table does not list it. As a
structural guard that does not depend on every setter, `send_forward` marks an
op sent to any node other than the holder the holder signals last named
(`LeaseState::named_holder`: the lease objects read or won, a deposition's
successor, a log stream frame, the holder's own gen-0 replies and redirects;
the table's listing is no longer the only test). It is not the last lease
object read, which a deposition or a stream frame leaves behind: a node
deposed by B, or that learned B from a frame, forwards to B unmarked, so B's
designation refusal is its errno and not an unsettled `EIO`.

**Consequences**: an op under an unreachable non-stealable holder ends in doubt
where it ended `EROFS`: more `EIO`, later, for ops that may have run, and no
false `EROFS`. Ops that were never sent to the holder are refused as before. The
over-marking (a send to a holder that did not receive it) costs the errno, not
safety. Both known I1 limits of this decision are closed by ADR-47: the marks
kept with the in-doubt rids, which the core bounds (`MAX_IN_DOUBT_RIDS`, 10,000
per node), could be evicted, so that a refusal of an op a designee ran was no
longer held; and a requester whose route cache named Y, a former holder that B
had since made a designee (the idle requester, its S3 stalled, no frame or
redirect since), routed a fresh rid to Y unmarked, and B's later refusal of the
rid under the designation was final if Y ran it and the reply was lost (S7).
ADR-47 replaces the requester's marks with what the executors check: a forward
carries the generation it was routed by and the highest generation the rid ever
touched; a designee runs it only under the generation it was routed by, and the
root refuses for good only a rid that touched none. An evicted rid is
resubmitted with an unknown history, which only holds. The requester-side
machinery of this decision (the marks, `named_holder`, the reply hold, the
knob `refuse_forwarded_designation_ops`) is deleted; the negative controls are
now ADR-47's (`fence_accepts_unrouted`, `root_ignores_touched`).

A delegate's stream that the root refused (the root restarted or is
re-adopting after a slow lease read, and does not know the generation yet)
backs off for up to two seconds; the root's grant of the delegate's next
renewal ends the back-off and the rows go at once. Without it an op that a
delegate accepted, awaiting the commit of those rows, ran out its settle
(`sticky-ttl` with `AUTHORITY_SIM_LEASE_READS=0:0:800:1000`, seeds 532, 1705;
main fails 532 as well). The three seeds that surfaced it were not held
refusals: the failing ops were never refused. A delegate had executed and
answered each, and the requester awaited the log for its rows, which could not
reach a root that had restarted and not yet re-adopted its lease. In seed 907
the root did not hold the lease before the settle ran out at all (a restarted
node claims its own untracked lease at once only when the process that went
down still held it; one that was deposed or sealed before the restart is a cold
claimant for a TTL): no root existed to commit the rows. The sim
therefore judges the unsettled `EIO` of an op a delegate had answered
(`ClientOp::accepted_by_delegate`, named by rid) against a root, not against
the delegate the requester had already heard; a root in force that could take
the rows is still a violation.

**May revert**: never as a whole; ADR-47 has replaced the requester's mark
with the executors' checks.

See: `crates/authority/src/core/client.rs` (`on_holder_learned`,
`on_mutate_reply`), tests
`an_op_redirected_to_a_designee_the_table_lacks_is_not_put_in_the_inbox`,
`a_read_index_redirect_to_a_designee_is_not_cached_as_the_lease_holder`,
`a_lock_not_owner_naming_a_designee_is_not_cached_as_the_lease_holder`,
`a_granted_renewal_ends_the_streams_refusal_backoff`,
`an_unsettled_eio_of_an_op_a_delegate_accepted_is_named`,
[delegations](../reference/features/delegations.md).

## ADR-46: A restarted holder's writes wait for the read delegations its previous process granted

**Status**: decided by the maintainer on 2026-11-10 (architecture review
2026-11-10, design change 2; plan 46 M1.3). Amends the restart rules of
[ADR-40](#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay)
and the grant quarantine of the root (plan 30 M16) for the holder of a
delegation.

**Context**: a delegate (a sticky or designated holder, or a placed delegate)
grants read delegations for its subtree, in memory only. A restart loses the
table. The new process installs the node's streams from the replica's table,
and a non-stealable stream is honoured from the install, so its first write
executed and was acknowledged at once, while a reader still honoured a grant of
the previous process (up to the read TTL on its own clock) and served the older
state: a close-to-open violation, found by `check_cto` in 8 of 1,500 seeds of
the `sticky-holder-restarts` schedule on main (156, 159, 728, ...). Step 13's
abandon fences the end of a stream, not a holder that returns before it.

**Decision**: the holder's read grants are persisted before they are answered,
and a restarted holder executes nothing, and grants nothing, until what its
previous process granted is gone.

- A delegate's read grant is made only up to the horizon `deleg_read_grant_horizon_ms`
  (a boot stamp, synced) known durable; the write is made off the core, ahead
  of the grants (below). A read whose grant the durable horizon does not cover
  is answered with its position and no grant. The key
  is the root's `read_grant_horizon_ms` kept apart: the root's feeds every
  acknowledgement and the takeover gate, and a sticky holder's grants must not
  delay its node's root role.
- Every generation a restarted node installs while the loaded horizon has not
  passed is quarantined, whatever its kind (placed included: its predecessor's
  grants are capped only by the old `until`). Own writes park, as a recall
  wait; a forward is answered `Held` and journals nothing (the requester spends
  no attempt, DESIGN section 6); a settle passes; a strict read is answered
  with the position and no grant; the engine's fast path is closed (the view
  publishes the generation stopped); a release row waits too, so the root does
  not execute under a grant the end would not void. Nothing is refused: the
  cost is latency, at most one span (read TTL, margin and a second).
- A missing or unreadable key is a full span from the start. The sentinel
  `none` says every earlier grant passed; it is written by a graceful shutdown,
  at start when nothing is left, and by a timer at the horizon, whether or not
  a generation was installed (a node that rarely grants would otherwise pay a
  span at every reboot for grants nobody made). A node id claimed by the
  starting process (`first_mount`) settles the key at once: nobody can hold a
  grant of an id that did not exist. Rebuilding a store under an old id is not
  that: its key is absent and costs a span.
- **Early exit.** A quarantined generation asks every node that may hold one of
  its grants to drop them (`DelegReadVoid`, scope `Restart`; the reader drops
  the held ones of the stream's epoch and bumps its recall generation, so a
  reply of the dead process still in flight is not installed, but remembers
  nothing, because the same stream grants again). When all answered the
  quarantine is over before the horizon; one that does not answer (down, cut
  off) leaves the horizon in charge. **The audience is a safety boundary**: a
  reader the void misses keeps serving its old grant after the quarantine ended.
  It is the roster and the peer directory, and the directory counts only when
  a registry scan that read every record has filled it (read-only members are
  in the registry, not in the roster); until then nobody is asked and the
  horizon decides. Both Step 13's abandon and the early exit take it from the
  one function `Core::void_audience`, and an unknown audience makes the abandon
  wait its deadline instead of reading as "every reader answered".
- **The horizons are written ahead, off the core.** The sync of a horizon is
  not made on the core thread (on a loaded disk it takes seconds; locks moved
  off-core for that). A grant is made only up to the horizon known durable.
  Whenever the durable horizon is less than a grant's lifetime and a second
  ahead, the core asks (`Action::PersistGrantHorizon`, one in flight per kind,
  later needs coalesced) for a write of now, the lifetime, a second, and the
  second the write rounds up by (`Meta::persist_grant_horizon`); the next
  grants find it covered, so under continuous reading no read waits and the
  core never syncs. A delegate's read whose grant is not covered (the first
  of a cold lane, a failed write) is answered with its position and no
  grant: persist before grant holds because the check reads the durable
  value only. The root's strict read that finds nothing granted only for
  that reason (the first read after a quiet spell, which outlives the
  horizon by a second or two) is held, off the core, for the write the lane
  asked for and served as a new arrival when it lands, so it is granted
  with its read-ahead; answered with its position alone, as above, if the
  write failed, if too many are held, or when the write has not landed in
  100 ms (a loaded disk syncs in seconds; the hold costs a read no more
  than that, and the reads that arrive after it ran out are answered at
  once until the write lands). The 100 ms is the read's own: a read held
  again for a later write keeps its deadline, and a held read the timer
  was late for (a loaded core) is answered plain, never dropped. The hold
  is not limited to reads that carry read-ahead: an open after a pause
  (which needs the grant itself) and a lone stat send the same request, so
  the sequencer cannot tell them apart. Answering it plain and every
  lookup after it until the write landed (each a ReadIndex round trip) made
  a cold `ls -l` of 1000 files cost 20 to 90 calls instead of the 8 its
  read-ahead needs (`cto-scan-ahead`), and an open after a pause no
  delegation (`cto-recall-unreachable`). A
  restart after reading stops waits at most about two seconds more than the
  last grant needs.
- **Fallbacks fail closed.** After a read error a later write of a horizon
  (read, lock, floor, delegate) stores at least the fallback the caller waited
  for, and an unreadable promise holds the join gate and is not stored lower; an
  unreadable or malformed takeover claim mark arms the floor of the node's
  re-adopted lease.
- A timer that fires before its time (an event with a stale clock, plan 46
  M1.3 step 11) arms itself again; a stale `now` is earlier than real time, so
  the quarantine looks longer: the conservative direction.

**Consequences**: a crash of a holder with readers costs those readers one round
trip per open for as long as the void takes (milliseconds with all nodes up),
at most a span otherwise, and its own clients a parked write for the same time.
**A graceful upgrade pays too**: `daemon --upgrade` or a handoff of a holder
with strict readers in the last span keeps an unpassed stamp, so the new
process is quarantined for up to a span unless the void completes. The first
start of a node with a store from before this decision pays one span (no
compatibility shim). The persisted stamp carries the span it was written with,
so lowering the read TTL across a restart does not shorten the wait for a
stamp; an absent or corrupt key has no span to read and uses the new process's
(an absent key is a store that never granted under this build). A grant costs
no synced write on the core: the horizon is written ahead on a lane (above).
Measured per 30 s of strict reading at 1000 reads/s, with and without a
writer syncing every 10 ms on the same disk, on ext4, xfs and btrfs: the
synchronous version stalled the core 30 times (6 to 12 ms each, once 1.9 s),
the lane never (largest call 26 microseconds); tmpfs, no difference.
`sticky-holder-returns` runs at the default
read TTL again.

**Rejected**: persisting every grant (an fsync per grant, not per second);
bumping the epoch alone (the readers' grants are capped by the lease, not by
the epoch of a delegate); one key for root and delegates (the root's
acknowledgements would wait on a sticky holder's grants, and the early exit
cannot end the root's quarantine).

**May revert**: no. The negative-control knob `restart_skips_write_quarantine`
(`AUTHORITY_SIM_RESTART_SKIPS_WRITE_QUARANTINE=1`) restores the old behaviour;
`sticky-holder-restarts` fails with it (`check_cto`), and `sticky-holder-fresh`
runs the first-start path without the record.

See: `crates/authority/src/core/delegate.rs` (`deleg_restart_start`,
`deleg_restart_quarantined`, `deleg_restart_void_round`,
`on_deleg_restart_quarantine`, `deleg_read_index`),
`crates/meta/src/readdeleg.rs` (`note_deleg_grant_horizon`,
`load_deleg_grant_quarantine`, `settle_deleg_grant_horizon`, `void_restart`),
[delegations](../reference/features/delegations.md).

## ADR-47: An executor runs a forward only under the generation it was routed by

**Status**: decided by the maintainer on 2026-11-10 (architecture review
2026-11-10, design change 1; plan 46 M1.3). Supersedes the Decision of
[ADR-45](#adr-45-an-op-sent-to-a-non-stealable-holder-is-never-refused-for-good)
(the requester's marks) and both of its known I1 limits. ADR-45's exception to
I4, its renewal back-off and its `accepted_by_delegate` accounting stay.
Complements [ADR-46](#adr-46-a-restarted-holders-writes-wait-for-the-read-delegations-its-previous-process-granted):
a forward that passes the fence and meets a quarantined generation is answered
`Held` as ADR-46 says; a forward that fails the fence is answered `Fenced`
first, so the requester does not retry a wrong route for a whole quarantine.

**Context**: ADR-45 kept I1 (no rid both refused for good and executed) by
making the requester remember where it had sent a rid and disbelieve a refusal
of such a rid. That memory lives in the wrong place. It is bounded (the marks of
in-doubt rids are evicted past 10,000 per node, and an evicted rid's refusal
was final again), and it cannot cover a send the requester routed by a stale
table: an idle requester whose route cache named Y, a former holder that B had
since made a designee, sent a fresh rid to Y unmarked; Y ran it as a designee,
the reply was lost, and B's later refusal under the designation was final
(S7). Both limits are the same defect: the fact that decides whether a refusal
may be final was not available to the nodes that refuse or execute.

**Decision**: every forward carries two numbers, computed by the requester
from its own send history only, and the executors decide.

- `routed_gen`: the generation this send was routed by (0: to the lease
  holder).
- `touched_gen`: the highest non-zero generation the rid was ever sent under,
  or offered to locally under, on its node (0: never). It is monotone over the
  rid's life, raised before the message leaves, and kept across retries,
  redirects, settles, `Fenced` resends and the inbox's withdraw-then-forward.
  `TOUCHED_UNKNOWN` (`u64::MAX`) says it cannot be known.

The rules:

1. **Executor-side fence (`fence_forward`).** A node executes, or parks for
   execution, a forward under one of its generations `g` only if
   `routed_gen == g`; otherwise it answers `Fenced { gen: g }` and journals
   nothing. The rule is uniform: every generation kind (placed included), and
   the root's own generation: a root that is also a designee fences an
   unrouted forward like any delegate (an inbox-ever rid is rule 3's). The
   fence runs first among the
   delegate's gates, before the settle's park-drop and before ADR-46's
   `Held`, and again at every re-entry of a parked forward. The requester
   re-sends routed by the named generation (at most twice, then it decides the
   route afresh); a `Fenced` answer is not an attempt. (Amended 2026-11-22,
   WP6.1, `far-root-writes-shared` seed 1621 under slow lease reads: the
   resend routed by the generation is not made for a settle of an untouched
   inbox-ever rid; see rule 2.)
2. **The root refuses for good only an untouched rid.** For keys under a
   non-stealable generation whose holder it cannot reach, the root answers
   `EROFS` (unjournaled, final) only at `touched_gen == 0`. With
   `touched_gen != 0`, which includes `TOUCHED_UNKNOWN`, it answers
   `HolderUnreachable { gen }`: not final, nothing journaled; the requester
   asks again, and the op ends by the holder's row (dedup), by the root's later
   answer once the holder is reachable or its stream has ended, or, at the
   op's deadlines, in doubt (the settle's unsettled `EIO`, ADR-45's I4
   exception, now decided by the root from the request). The root's own client
   ops under such a grant follow the same rule. `EXDEV` for a cross-subtree op
   stays final: a non-stealable range shrinks only by the holder's own release
   or an end that appended its rows (so a run rid has an outcome at the root),
   or by the operator's abandon (operator I5, not I1). That covers a rid the
   holder ran, not the batch copy the root runs later: every final refusal of
   a rid that was ever in an inbox (amended 2026-11-13,
   `far-root-writes-shared+lost-chunk` seeds 617, 1477), an untouched one's
   `EROFS` and any one's `EXDEV`, is journaled (`Refused { rid, code }`, as the
   drain journals its own refusal of it) and answered once that row is
   committed, as a settle's refusal is: its batch may still be in the bucket,
   and a drain runs it once the generation ends or the range shrinks, so an
   unjournaled refusal was not final; the batch's run now dedups to the
   refusal (`root_journals_inbox_ever`, `inbox_ever_refusals_journaled`). The
   row observes no keys (ownership decides it, not the keys' state, as ADR-58
   C1's `ABANDONED`) and waits for neither the op's `deps` nor the replay
   queue; a settle of an untouched inbox-ever rid under a non-stealable grant
   is decided by the root too, and a gated root answers a settle from the
   rid's outcome before it redirects it to a live holder.
   *Amended 2026-11-22 (WP6.1, `far-root-writes-shared` seed 1621 with slow
   lease reads, I1; the requester-side half of that settle sentence).* The
   requester kept the settle exemption of its `Fenced` branch ("a settle
   executes nothing"), so a settle of an untouched inbox-ever rid that came
   back `Fenced` from a designee was resent to it routed by its generation.
   That raised `touched_gen` at the requester only, and the designee refused
   the settle for good (`ABANDONED`) beside the root's drain, which refused the
   batch's untouched copy (`EROFS`): two deciders of one rid. A `Fenced` reply
   to a settle of an untouched inbox-ever rid (`touched_gen == 0`) now sends
   the requester the route afresh, as for a non-settle: the cache entry is
   dropped and the rid is never resent to the designee by its generation
   (`inbox_ever_settle_rerouted`). The requester's view of who holds the
   lease is never the guard (it can name a node that lost the lease while a
   third node's drain holds the batch). The fence is the root's: a node that
   holds an unexpired lease does not fence a routed-0 settle of an untouched
   inbox-ever rid under its own generation. It decides the settle as the lease
   holder and the drainer of the batch copy, and dedups by rid against its own
   drain's outcome, so one outcome exists; an ex-holder, the designee only,
   still fences it. A settle that touched a generation before keeps the route
   rule and is resent to the designee by it. One sequencer decides an inboxed rid:
   a rid tombstoned before it went anywhere is decided by its receiver
   (ADR-68); a rid whose batch is live and untouched, by the drainer of that
   batch, the lease holder or its takeover gate (this rule); a touched one, by
   the holder of the generation in its stream (rule 4).
3. **Inbox-ever rids never run at a designee of a non-stealable generation.**
   A rid that was ever enqueued in the inbox (or whose send history is
   unknown) is forwarded only to the lease holder, or along the lease
   holder's redirect. A node that holds its keys under a non-stealable
   generation (the lease holder's own included) never runs it as a delegate:
   it refuses it as a row of that generation's stream, `Refused { rid, EROFS }`,
   after the stream's dedup, and answers `EROFS` once its group holds the row.
   The root learns the outcome from the log. Under a stealable generation the
   designee answers `Fenced`, and the lease holder may run it as the designee
   of its own placed generation (nobody refuses under a stealable grant for
   good). The root redirects a touched inbox-ever rid to a live non-stealable
   holder, so that the holder's stream decides it; an untouched one it
   refuses itself (rule 2). The root's own such op goes the same way
   (amended 2026-11-13, `far-root-writes-paused+lost-chunk` 1310: a requeued
   replay, touched by rule 5, was held for a grant that never ends): a touched,
   inbox-ever, non-settle op of the root's under a live non-stealable holder
   (the forward path's liveness test, `deleg_gen_reachable`) is forwarded to
   it (`local_redirect_to_live_holder`), one attempt per round, and held as
   before while the holder is out of reach. The holder dedups it or refuses it
   `EROFS` in its stream; an acknowledged stranded row ends as a conflict
   copy, the existing cost of this rule. This closes a race that predates ADR-45: a drain
   that read the batch before the requester's tombstone processed it
   afterwards and journaled `Refused` while the designee ran the direct
   forward.
   A node's own inbox-ever op under its own generation is withdrawn first
   (the tombstone) before it runs there, except a settle whose withdrawal is
   under way (amended 2026-11-15, `delegated-long-delegation-prod` seeds 54
   and 274): a settle writes its tombstones itself, so sending it to
   withdraw wrote nothing and brought it back to the same rule, for the rest
   of its window, until an unsettled `EIO`. It goes on to the root check of
   ADR-54/55, as `send_forward` already treats it.
   This costs no safety: a settle executes nothing. It refuses in the
   stream, and the batch's drain halts while the generation lives (or on
   lost deps) and dedups on that row, as for a peer's settle
   (`forward_is_fenced`).
4. **The drain halts.** The drain applies rule 2 to the op's own `touched_gen`
   (carried in the batch, appended last) and to the redirects its root
   recorded: an op under a non-stealable grant that is touched, or that the
   root redirected to a designee after the drain's read was issued, halts the
   batch (`Halt::Recall`, re-polled at the halted cadence, run when the
   generation ends, with dedup). It never journals `Refused`. The takeover
   gate's leftover batches are re-read from storage after the gate, not
   processed from the bytes kept across it.
5. **History that cannot be known counts as touched, and as inbox-ever.** A
   replay (the queue's entry carries no send history), an op resubmitted
   after the fast path left it in doubt, a rid of this node's earlier
   incarnation, and a rid at or below the watermark of an evicted in-doubt
   record carry `TOUCHED_UNKNOWN`; a rid of unknown send history reads as ever
   in an inbox. An unknown can only hold (an `EROFS` becomes an unsettled
   `EIO`); it can never make a refusal final. The watermark is kept only for
   this node's own rids.

**What this replaces in ADR-45**: the requester's marks (`sent_to_delegate`,
`redirected_to_designee`), `named_holder` and the reply hold, the in-doubt
designee set, and the knob `refuse_forwarded_designation_ops` are deleted;
the requester no longer remembers routes to disbelieve answers, it carries what
it sent. Of ADR-45's two known limits, S7 is closed by rule 1 (the stale
route reaches a node that was not routed by its generation and is fenced) and
the eviction limit by rule 5 (an evicted rid is resubmitted with an unknown
history, which only holds). The ADR-45 consequences on I4 remain: an op under
an unreachable non-stealable holder ends in doubt where it once ended `EROFS`.

**Argument**: no rid is both executed under a non-stealable generation `g`
and finally refused by a non-holder, unless the client resubmitted it after
hearing the refusal. A designee journals the rid only from a forward routed by
`g`, from its own client op (whose `touched_gen` was raised to `g` before
admission), or from a replay or fast-path resubmission (unknown). Only the
rid's own node sends it, and its `touched_gen` is a max over every send and
every local offer, so a send under `g` is never followed by a final refusal.
The sim oracle judges this directly: a refusal of an op a non-stealable
generation ran is a violation (check 1), and `EXDEV` is judged too.

**The holder's refusal (C9).** No rule I1 rests on reads a clock (the
stealable exception to rule 3 still compares the lease holder's honour clock,
`holds_unexpired`; nobody refuses for good under a stealable grant, so I1
does not rest on it). An earlier
form let the lease holder run an inbox-ever forward as the designee of its own
generation while its lease honour was current. That re-admitted the case rule 1
excludes for the root's own generation: a successor that had not yet appended
the deposed root's row refused the retry for good (no clock fault needed). With
a lease clock wrong beyond its rate budget, it also let a drain read issued
before the requester's tombstone refuse what the deposed root ran. Both are
closed by rule 3. The inbox drain's freshness (the late-landing bound) limits
how old the drain's bytes are, not how soon after a read the tombstone lands,
and closes neither.

**Premises**: a designee has applied the log through its grant before it
honours the generation (so its stream's dedup sees every earlier outcome of the
rid); a replay of an unacknowledged or foreign stranded row only settles.

**Consequences**: the cost is latency and errno, never safety. A forward
whose requester's table lags costs one `Fenced` hop. A final refusal of an
inbox-ever rid costs one journal row and one commit wait (an archive PUT on a
root without backups); with S3 cut it cannot commit and ends in doubt. Ops touched, replayed or
of unknown history under an unreachable designation wait and then end in doubt
where they ended `EROFS`; the share of replays that become conflict copies
quickly may shift. A halted batch blocks that requester's later batches until
the generation ends or is abandoned. Two `u64` per forward and one per inbox
op. An inbox-ever rid on the keys of the lease holder's own non-stealable
grant is refused (`EROFS`) where it once ran; a touched inbox-ever rid under a
live sticky holder is answered by that holder (its outcome, or `EROFS`) where
it once waited in doubt (`holder_inbox_refusals`, `inbox_ever_redirects`). **Operator note**: the inbox op gained a field with the inbox version
unchanged (no compatibility shim), so a batch written by the previous binary is
undecodable; drain the inboxes (quiet the writers) before a rolling restart,
or the ops in them end at their requesters' deadlines. Forwards on the wire
carry two new fields without an ALPN bump; mixed-version clusters do not
interoperate.

**Rejected**: keeping the requester's marks and adding a persisted record of
them (the memory would still be missing for a stale route, and for any node
other than the requester); refusing at the executor by the requester's
claimed history alone (the fence needs only the generation the executor owns).

**May revert**: no. The negative controls `fence_accepts_unrouted` (a delegate
runs an unrouted forward) and `root_ignores_touched` (the root and the drain
refuse a touched op) restore the old behaviour; the sim's check 1 or
`refused_and_completed` fails with each. `holder_runs_inbox_ever` (the lease
holder runs inbox-ever forwards under its own non-stealable generation again)
restores the pre-C9 behaviour. The window it opens is the root-designee's own
takeover gate, during which the lease holder still holds its generation. The
sim configuration `sticky-root-designee-inbox` reaches the gate by cutting S3
for node 1 when its lease claim lands (`CutS3OnClaim`): 87 of 2,000 seeds
reach it (`holder_inbox_refusals > 0`); before that fault, none did. Before the takeover gate's
drain left the job's S3 slot (the lease lapsed from gate to gate), the
control made 5 more seeds fail than without (seed 1728: the client's `Create`
returned `EEXIST` after the holder ran the forward and a successor refused the
retry; the others hang), and a pin test ran seed 1728 both ways. The drain no
longer costs the holder its lease, no successor follows the root-designee
without its rows, and tens of thousands of seeds with the control run clean, so the sim no
longer pins it. The core tests (T1, and T7 with two cores, the lease holder
and its successor; its control half shows the contradiction with the knob) carry the case
itself.

See: `crates/authority/src/core/delegate.rs` (`delegate_try_execute`),
`crates/authority/src/core/holder.rs` (`mutate_request`),
`crates/authority/src/core/client.rs` (`send_forward`, `on_mutate_reply`),
`crates/authority/src/core/inbox.rs`,
[delegations](../reference/features/delegations.md).

## ADR-48: Every protocol bound is derived in one module

**Status**: decided by the maintainer on 2026-11-10 (architecture review
2026-11-10, design change 4).

**Context**: a deadline, window or horizon that a safety argument rests on was
computed where it was used, and again wherever another part needed it: the
core, the daemon's configuration loader, the simulation driver, the oracle's
classifier and the test harness each held part of the arithmetic. The copies
drifted: the simulation ran client deadlines that were not twice its lease
TTL and a settle window by its own rule, its classifier capped the recall
back-off at a constant the product no longer used, the settle cap did not cover
the waits it caps, and the daemon applied derivations (the recall hold, the
backup heartbeat clamp, the delegation TTL default) that the simulation did
not. Each was a configuration the simulation tested and the product did not
run, or the reverse.

**Decision**: one pure module, `deadlines.rs`, takes the base knobs of the
configuration and computes every bound as a span in milliseconds; callers add
the span to the clock they used before (the wait or honour clock, never a wall
reading). The core, the daemon (through `normalize`), the simulation driver and
the classifier read the same values, and `Deadlines::check` states the
invariants between the bounds once; the simulation asserts them for every
configuration it runs. The classifier keeps its own
network terms (message delays, S3 latencies, lease-read costs) and takes only
the protocol windows from the module, so a wrong formula is not wrong in the
oracle and the product alike: a table test pins every value for three
configurations with hand-computed numbers, and the invariants relate the
bounds to one another. A table of the bounds at the defaults is generated from
the module into the configuration reference, and a test fails when it is
stale.

**Consequences**: a new bound is one function and, where it relates to another,
one invariant. A configuration that broke an invariant and ran (the
simulation's long-lease configurations ran client deadlines of 12 s against
leases of 30 s) now runs at the production ratios. The cost is a recomputation
of the table at each use (cheap integer arithmetic; the core builds it on use,
not once, because a promise can still clamp a knob under a core). Bounds that
depend on a runtime reading (a link's round trip, a lease's time left) stay
functions with that reading as a parameter.

**Rejected**: deriving the bounds in the classifier from its own network
model only (the same drift, in the other direction); a macro over `Config`
(the bounds mix knobs in formulas a reader must see); one shared constants
file (the formulas are the point, not the numbers).

**May revert**: no.

**Amendment (2026-11-18): D11b, and the daemon runs the check.**
- *Context.* `Deadlines::check` ran only in the simulation's tests; the daemon
  never called it. D11 (`settle_cap_span >= read_span`, a settle's cap outlasts
  one held release) is what the S4 closure rests on, and the S4 bound analysis
  showed that a release merged into a held note adds its own wait: two merged
  releases hold for up to `held_release_span = read_span + max(R + m, Kd)`
  (`Kd`: a strict mount's kernel drain). With
  `CONSTELLATION_READ_DELEGATION_TTL_MS` unbounded, that fails above
  R of about 40 s at the daemon defaults, and at the default R below a lease
  TTL of about 4.5 s, silently.
- *Decision.* D11b (`settle_cap_span >= held_release_span`, `Warn`) joins the
  check; the simulation waives it only for its R = 30 s configurations,
  which run no delegate streams (the deadline test asserts it). The daemon runs the check once, as it starts
  (`authority_driver::enforce_deadlines`; there is no reload):
  - it **cuts R** to the longest TTL that keeps D11 and D11b
    (`read_ttl_fitting_settle_cap`), with a warning naming both values, and
    refuses to start if none fits;
  - it **refuses to start** on any other `Refuse`-class violation, naming the
    invariant, except D2. D1 newly refuses a read-delegation TTL at or below
    the expiry margin and a write-delegation TTL
    (`CONSTELLATION_DELEGATION_TTL_MS`) at or below twice it, which the daemon
    ran before; no harness or deployed configuration sets either that low;
  - it logs `Warn`-class violations, and D2 as an error.
- *Why a cut and not a refusal for D11/D11b.* Refusing is the integrity-first
  default, but it would stop configurations the harness runs and tests:
  the harness's short-lease scenarios (`snapacct`, lease 1 s, the snapshot
  churn and the `gc-*` ones at 200 ms to 1 s) at the default R fail D11b. A cut keeps the invariant, so it gives up nothing the refusal
  would keep. R is a lifetime renewed while in use, and a shorter grant only
  costs renewals. D8 already cuts the lock TTL the same way. Warning only was
  rejected: it keeps the hazard.
- *Why D2 is not refused.* It fails at a lease TTL of 1 s or less with the
  default 500 ms forward timeout, which is where those same harness
  configurations run. Refusing it would stop them, and cutting the forward
  timeout below the settle window is not a narrow change. It stays an open
  item.
- *Scope.* A store whose previous process ran with a larger, uncut R records
  that larger span, so its first restart on this build can quarantine longer
  than the current `read_span`; transitional only. D11b covers one merged
  release. Three or more, a settle that began
  before the hold, and a redirected settle rest on the simulation's S4 tag.

See: `crates/authority/src/deadlines.rs`,
`crates/engine/src/authority_driver.rs` (`enforce_deadlines`),
[configuration reference](../reference/configuration.md#derived-timings),
[design](DESIGN.md#protocol-bounds).

## ADR-49: A late landing is bounded by what the executor itself can see

**Status**: decided by the maintainer on 2026-11-10 and 2026-11-11 (late-landing
analysis; decisions U1 to U6 below). Landed as the inbox freshness rule, the
settle-only replay, the stale-park drop and the concurrent tombstones; the
settle hold and the lapsed-honour routing (S3, S4) are not landed yet (see
[ADR-58](#adr-58-every-unsettled-eio-ends-a-settle-window-and-a-settles-refusal-waits-for-nothing)).
Complements [ADR-47](#adr-47-an-executor-runs-a-forward-only-under-the-generation-it-was-routed-by)
(the generation fence) and [ADR-40](#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay).

**Context**: invariant I4 says an operation whose client heard an `EIO` does not
take effect afterwards. The unsettled `EIO` (the op's settle reached no
sequencer, so no `Abandoned` row exists to dedup against) is the case that
needs help: a copy of the op that is still somewhere can execute after the
client was told. The simulation found such copies in four places: an inbox
batch read before the requester gave up and executed after, by a drain that
had held the bytes for seconds (a slow GET, a backlog of events, gate leftovers,
a halted batch); a replay by rid of a row nobody had acknowledged, which runs
once the client has been answered; a forwarded execution parked at a holder
or delegate that ran when its wait ended; and a poll result applied to the
wrong op. A second problem sat beside it: an unsettled `EIO` reported while a
sequencer that could have answered was reachable.

**Decision**: the bound is a rule in the executor, using only its own clock,
and not bookkeeping at the requester or the root.

- **Inbox freshness.** A drain runs an inbox op only from a GET it issued less
  than `settle_window / 2` ago on its own clock. Older bytes are discarded
  without journaling anything and the key is read again. The issue time
  travels with the read (poll, gate drain, leftovers, halted bytes, the root's
  own batch). The proof: the requester's tombstone is acknowledged at `T0`,
  its client hears the unsettled `EIO` no earlier than `T0 + settle_window`; a
  read that did not see the tombstone was issued before `T0`, so an execution
  after the `EIO` is more than `settle_window` after the issue, which the
  freshness rule forbids for any clock-rate error below 41 percent (the
  assumption the lease already makes).
- **Poll results are matched to their op**, and **a batch's key is recorded
  when its PUT is issued**, not when it is acknowledged, so a tombstone always
  knows every key the op may be in.
- **Replays of unacknowledged or foreign rows settle and never execute.** The
  replay drain decides from its own queue row (and the in-memory unacked set,
  which closes the gap before the mark is persisted): such a row is submitted
  as a settle, which finds the outcome or journals `Abandoned`. A row that
  looks acknowledged still executes (the client heard success; I5). A
  crashed process takes its clients with it, so I4 does not apply to them.
- **Stale parks are dropped.** An unexecuted forwarded park is dropped with
  `Busy` at tenure end, release and `force_lost` (a delegate's already ended
  with its generation), and runs on completion only if the last message of the
  rid arrived less than the freshness bound ago; otherwise it answers `Held`
  and a still-waiting requester re-sends.
- **The tombstones run alongside the settle.** A settle's inbox tombstones are
  written next to the settle itself, not in front of it. A settled answer needs
  no tombstone (the row at the sequencer in force is the witness), and a
  settle in flight races only with the drain at the same sequencer. What
  waits for the last tombstone's acknowledgement is only the unsettled `EIO`
  and the inbox settle route. The first tombstone starts a freshness bound
  after the first deadline, so the batch still reaches an executor meanwhile.
  Withdrawing first had made the settle send nothing for the whole tombstone
  time and raised the number of `EIO`s told while a sequencer was reachable.
- **A failed tombstone** (U1, option a): the client hears the unsettled `EIO`
  when the window ends, the answer is labelled `isolated-from-s3`
  (`settle_withdraw_failed`), and the tombstone is retried in the background
  (six attempts). The op may still land.
- **The settle hold** (S3; *decided, not landed*: ADR-58 found `holder.rs`
  still answering a settle `Busy` when fenced and `NotHolder{0}` with no ship
  epoch, and no `settles_window_reset` stat; rules 1 and 2 and S4 are built
  after ADR-58 C1 to C3 by their own task): a lease holder whose honour is
  current answers a settle `Held` and never `Busy` or `NotHolder{0}`, and a
  requester treats such a `Held` as a window reset up to the settle's cap. A requester whose
  honour has lapsed sends its settle to the cached holder or any connected peer,
  and a takeover claim contacts the previous holder with `SealTail` even when
  it fetches no tail.

- **A lock holder waits for its abandoned write's outcome** (2026-11-11). A
  tagged write whose caller stops waiting before the core's deadline (the
  `fsync_wait` soft timeout or interrupt, whose request goes on in the core)
  ends in doubt, and the executor judges a token of a grant that is live
  there exactly, whatever the token's window says. The window pin
  therefore does not bound it: the holder's next turn under the renewed
  grant could write and be acknowledged, and the abandoned write then
  execute over it. A new local turn under a grant now also waits while an
  op in doubt with a known rid is unfinished in this node's core, until the
  core finishes it (answers, settles or gives it up in doubt:
  `LockTables::end_hold`, called from `finish` and `finish_in_doubt`), at
  most the settle's own bound from the doubt (`attempts + settle_cap_span`,
  about 100 s at the defaults; an outwait extension of the settle, `Held`,
  never takes it further). That wait is the whole bound: a separate client
  deadline would end it while the root can still execute the write. Latency
  only. A non-blocking request in that time gets `EAGAIN` with no
  conflicting lock, as it does inside the token window: an accepted,
  bounded deviation (typically the rest of the core's attempt, seconds;
  the worst case is the bound above), because the alternative is a write
  landing over acknowledged ones; a blocking request polls, interruptibly.
  No deadlock: the wait holds nothing and the core's finish does not depend
  on it. Only a write made under a lock is covered; a write outside any
  lock has no tag and no hold (the residual below). The sim lock lane
  reports its abandoned writes with their rid as the engine does.

The invariant, now stated as one sentence: **an op whose client heard an
unsettled `EIO` never executes later**, with the residuals listed below.

**Known limits** (documented, not closed): a P2P message delayed more than
half the settle window (15 s with the defaults) and not overtaken by the
settle (U2: accepted; the sim asserts the bound per configuration); a failed
tombstone, above; a row a live delegate journaled before the `EIO` and
appended after an unrelated later op of the same node on root keys (exists
before this change, watched by a sweep). **Late-landing's earlier claim
that freshness closes R-IB2 was wrong.** R-IB2 needs only a read issued
shortly before the tombstone and an execution shortly after it, and no
freshness bound separates those; freshness works for I4 because the client's
`EIO` is at least a window after the tombstone. The case where a
lease-holder is also the designee of a generation (a clock fault beyond the
rate bound) stays open until route fencing (plan 46 C9, in progress; the
holder journals its refusal as a stream row) closes it.

**Decisions of the maintainer**: U1 a failed tombstone ends in an unsettled
`EIO`, labelled; U2 a transit delay beyond half the window is accepted; U3 no
relative time-to-live on `MutateRequest` (it can only bound lateness); U4
foreign stranded rows also only settle; U5 the settle hold excludes a lapsed
honour (a lapsed root may already be deposed); U6 a takeover claim contacts
the previous holder.

**Consequences**: latency and errno, never safety. An inbox op read late is
read again (stats `inbox_stale_reads_discarded`, `inbox_stale_relists`); a
held settle can lengthen the tail up to the cap (`settles_window_reset`). A
replayed unacknowledged row no longer executes; its requester's retry by rid is
the copy that does. The engine's `fsync_wait` cap may answer `EIO` before the
core's settle ends; the sim cannot see it, out of scope. For a write made under
a lock the holder's next turn waits for the core's finish (above); a write
outside any lock keeps this residual.

**Rejected**: a deadline stamp (`ttl_ms`) on every forward (a cross-node
clock; bounds lateness only); holding the unsettled `EIO` until a failed
tombstone lands (unbounded while S3 is down); withdraw-first (the settle sat
silent for the tombstones' time); a new `Superseded` message for the settle to
reach the successor (the existing `SealTail` and `NotHolder` suffice).

**May revert**: no.

See: `crates/authority/src/core/inbox.rs` (`execute_inbox_batch`,
`on_inbox_polled`, `on_inbox_withdrawn`), `crates/authority/src/core/client.rs`
(`client_deadline`, `settle_route`), `crates/authority/src/core/replay.rs`,
`crates/authority/src/core/holder.rs`, [delegations](../reference/features/delegations.md),
[forwarded mutations](../reference/features/forwarded-mutations.md).

## ADR-50: A root answers alone only when one roster object lists no write-eligible peer

**Status**: decided by the maintainer on 2026-11-10 (plan 46 D3, M1.3 step 10;
questions Q1 to Q6 of the step-10 spec accepted as recommended). Implements
the singleton rule of [ADR-40](#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay)
(D3) and amends [ADR-21](#adr-21-layered-durability-and-seal-based-failover)
(Layer A) and [ADR-41](#adr-41-a-delegate-counts-the-roots-copy-only-through-rows-the-roots-tenure-has-committed-interim-rule-for-q16)
(the lone root's other `Lone` answers). Numbers 47 to 49 belong to the route
fence, the deadlines and the late-landing records in flight.

**Context**: the M1.1 test was "no roster peer is linked within the RTT
budget". A root whose peers were all far, or all unlinked, answered its own
node's clients from its disk (`Singleton`), and a TTL takeover by one of them
rolled those answers back (`far-root-writes`: 70 acknowledged answers rolled
back in 2,000 seeds, 52 of them judged `Lone`). Membership was also held in
five views of the core, and a registry scan that returned `Ok` with one
unparseable or vanished record emptied the core's roster, which made a root
with linked, in-budget peers answer alone.

**Decision**: each node keeps one roster object (`core/roster.rs`), written by
its core alone from four inputs: the stamped registry reads (`seq`, `issued`,
`lapses`, `complete`), the directory snapshots, every message the node
receives (counted at the one door every peer message passes, and at an inbox
batch's admission) and the node's own lapses. An older read is ignored; an
incomplete read only adds the nodes it listed and marks the peer set unknown;
a complete read replaces the lists and drops a node heard from only if the
read was issued after the node's last message and does not list it (a
directory snapshot never drops one: it says nothing of a link being up); a node
the read lists as read-only is no evidence. Unknown means "has peers".

A root is a singleton (`Core::singleton_now`) only if its last complete read
lists no write-eligible node but itself, nothing newer is incomplete, no lapse
of its own is newer than the read, no unlisted node has messaged it or is
linked to it that the read cannot speak for, no candidate is being brought up,
and no other node holds a live delegate generation of its (S10-I4: such a
node is a peer whatever the roster says). The test is judged at the event,
from these inputs, never from a cache. The claim stamp, the lease's
configuration bump, `durable_jseq` and the fast path's `lone_ok` all read it,
so the flip is the same event that brought the peer. Every reader of
membership (backup candidacy, placement, promises, the inbox poll set, the
quarantine and abandon audience, status) asks the object.

**Consequences**:

- Zero rollbacks of an acknowledgement on a node that has peers. A singleton's
  unshipped rows can still come back as conflict copies when a node joins and
  the root dies before its core was told of it (the singleton's
  death-then-join contract, Q6 of plan 46): the window is one registry poll
  plus delivery, and ends at the joiner's first message to the root.
- **Interim cost (Q1)**: a root with any registered write-eligible peer,
  unmounted ones included, waits for the archive for all its own ops, not
  only those in `/`, unless [ADR-55](#adr-55-a-root-with-peers-and-no-group-writes-the-subtrees-it-dominates-under-its-own-sticky-grant)
  (plan 46 M1.3 step 9) lets it answer its own subtrees by delegation: done
  for the subtrees it dominates; `/` and other nodes' subtrees keep the wait.
  The remedy for a node that will not be mounted again is `leave`. The FUSE
  fast path answers alone only from a singleton's `lone_ok`, so a delegating
  root takes its own ops through the core meanwhile. The wait is one ship: a
  fast-path op whose row waits for the archive nudges the round, as a close
  or an fsync does (until 2026-11-15 it waited for the next poll round, one
  sync interval: about 200 ms in the harness, 500 ms by default).
- No roster freshness bound (Q2): a root cut from S3 cannot renew its lease,
  and the lease's TTL bounds that case; a bound would cost an offline single
  node its local answers.
- Read-only nodes do not end the singleton (Q6): they cannot claim the lease.
- A root with a live delegate generation is no singleton, so
  `DelegateStreamAck.archive_bound` holds for any root with no backup listed.
- The stale-view hole `epoch-holder-retired` closes: a link up after the
  roster read is a peer the read cannot speak for
  (`Roster::link_is_peer`) for the lone test. It is no backup candidate until
  a read lists it as write-eligible (it may be read-only, or a retired node's
  process), and a committed backup that a later complete read omits or lists as
  read-only is removed.
- M2.3 deletes only `AckPolicy::Local`.
- The doubt after a lapse ends with a registry read stamped after it, and the
  core asks for that read in the lapse's own event (`Action::RefreshRoster`,
  `Roster::take_lapse_reread`; counter `status.ack.lapse_rereads`) when the
  lapse alone keeps the node from being a singleton: at most one ask per second
  while unanswered, and each installed read that still misses a lapse asks
  again; an ask is repeated only at the next lapse or read event, else the
  periodic poll covers it. No
  rule or margin changes, only when the read is taken: before, the doubt
  lasted until the next 5 s poll.
- `status.roster` shows the installed read, whether it is complete, the nodes
  known and heard, and the verdict.

**Rejected**: a roster freshness timer; a join handshake (the joiner is not
write-eligible until the root acknowledges it: it needs a liveness rule for a
dead root); a roster stamp on the lease (no decision would read it).

**May revert**: no. The model (`crates/model/src/node_stream.rs`, chunk 12)
finds each planted bug (`roster_installs_old_read`, `roster_partial_shrinks`,
`singleton_while_partial`, `evidence_only_on_forward`,
`singleton_with_foreign_grant`), and the sim's oracles
(`singleton_after_peer_known`, `singleton_lag`) judge the product against the
oracle's own copy of the install rule; `AUTHORITY_SIM_PLANT_ROSTER_SHRINK=1`
(`Config::roster_installs_partial`) must fail `singleton-peer-join`.

See: `crates/authority/src/core/roster.rs`, `core/backup.rs`
(`singleton_now`, `note_heard`, `durable_jseq_held`),
`crates/store-s3/src/nodes.rs` (`RegistryScan::roster_read`),
[delegations](../reference/features/delegations.md).

## ADR-51: A takeover collects the tenure's kept rows before it serves

**Status**: decided by the maintainer on 2026-11-10 (plan 46 M1.4, kept rows,
design v2; questions Q1 to Q6 of the design accepted as recommended).
Implements the "committed rows survive a takeover" half of
[ADR-40](#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay)
and completes the member copy of
[ADR-21](#adr-21-layered-durability-and-seal-based-failover) for a hold.

**Context**: a row a hold owner answered under an epoch is committed because a
member kept it (`StreamAheadAck`). The members' kept copies were carried to the
successor only on some paths. A node that took the lease by the promise check
(TTL takeover by a non-member), a member that claimed, and a takeover over a
hold handed to a transferee (journaled one epoch up, under the transferee's
stream) each claimed from the log alone. The member's committed copy was then
stranded and replayed by rid while the claimant ran the same rid again, so a
committed row was executed twice or lost (`flex-tight` seeds 809, 1489, 279).
A first design triggered the fetch on a retirement fence only; the same loss
on plain takeovers showed that the fault was the trigger, not the lease shape.

**Decision**: collecting the kept rows is a phase of every marker takeover
(the previous holder is not 0 and did not release), not a predicate on the
lease shape.

- **One trigger.** The phase runs after the promise check passed (or was
  not needed) and before the claim's CAS, whatever the ack policy, slack,
  fence or inherited tail. Exemptions: the hold owner's own re-claim of the
  epoch it closed (its rows are in its journal; a member claimant or a
  transferee that closed a handed-over epoch is not exempt) and
  `Config::kept_fetch_skipped` (the negative control). A node with P2P off
  has no hold and runs no phase. A released lease has no marker and no phase.
- **Seal after the check, keyed on the tenure.** The promise check proves
  that no live epoch holds the tenure `(H, E)`; the seal deposes what is left.
  A member whose own open epoch carries the tenure, or that saw a newer renewal
  than the claimant's key, refuses (`EpochOpen`, `StaleKey`) and seals
  nothing; the attempt ends and the ops retry, unless the claimant says it
  held the epoch's hold of the tenure and closed it (`closed_hold`, from
  `hold_ended` with the closed flag, kept for a transferee as well as the
  carrier): a hold is one node's at a time, so none stands and the open epoch
  waits only for that claim to move the lease (`locks-blips` seed 545: the
  members waited for the lease to move and the transferee for the members).
  Otherwise it persists the seal
  of the tenure `(H, E)` (`Meta::sealed_tenures`): it refuses a batch that is
  `H`'s stream of epoch `E`, and a hold batch received in an open epoch
  whose carried lease is a sealed tenure that has not moved (the transferee's
  stream one epoch up). A successor's own streams of the same epoch numbers
  are not the tenure and are never refused. A refused hold owner is told
  and ends its hold as deposed once no member that did not seal has a link up,
  so its clients retry on the successor. The previous holder is asked with the
  plain seal even when the rules are met without it, so a live-but-expired
  holder deposes itself before the CAS and its lone answers roll back.
- **Collect by carrier.** The evidence of which nodes hold rows of the tenure
  is the epoch rows whose recorded carrier is exactly `(H, E)`; a row with no
  carrier is no evidence for any tenure. A hold over `(H, E)` journals at `E`
  (the carrier re-adopts) or at `E + 1` (a transferee), so both are
  collected, on every named member, together with a named backup tail
  and an inherited union (`kept: true` asks every member it names). The claim
  completes when every member the answers name has answered and the answerers
  meet every possible epoch (the previous holder, `f + 1` roster nodes, or all
  of them). The roster read must be complete and issued after the claimant
  first saw the lease; an older one waits for a fresh read inside the attempt.
- **Claim epoch skip.** The claim lands above every epoch a member sealed
  with rows (`E + 2` after a handed-over hold), so its identities never meet
  the transferee's `(E + 1, seq)` rows. Its marker names every epoch from `E`
  up to the claim with what the union carries of it
  (`TailFollowsThrough`).
- **Merge after the tail to head.** The union is merged after the claim read the
  log to head, per epoch in seq order from the first seq the log lacks (an
  inherited union's epoch starts where it ended), written as a sealed tail
  and re-shipped by the gate before the first write, in epoch order, in the
  one transaction with the strand; an identity an earlier epoch re-shipped is
  not journaled twice. Two sources that kept different transactions at one
  seq (compared by `TailOf` identity) end the attempt (`kept_diverged`);
  the operator's force takes the longest. A fetch that outlasted
  the promise window checks again before the CAS.
- **One abandon rule.** `LiveEntry::stranded_by_abandon(e, through_known,
  tail_idents)` strands a committed copy only if it is of an earlier epoch,
  or of `e` past the record's `through_known` and not named by the carried
  tail. The claimant's strand, a returning member's segment apply and the
  member copy rules all use it. Q1: the operator's `repair abandon --epoch`
  is accepted after partial answers: the claim completes with what
  answered, the marker writes `TailFollowsThrough` and `GroupAbandoned` with
  that `through_known`, and what the missing member kept above it replays by rid
  when the member returns (the alternative, retiring it, loses its rows
  silently).
- **The fence keeps the backups.** `fenced_for_retirement` keeps the retired
  holder's listed backups (the policy still becomes `Local`), so the claimant
  of a fenced `Backup` tenure also collects the group's tail.
- **A restarted session seeds `row_in_log`.** A session restarted over a
  persisted position counts that position as applied, so the merge's "first
  seq the log lacks" does not re-offer rows the log already carries.

**Consequences**:

- Every row a hold owner answered survives its holder's death, deposition or
  retirement while one member that kept it can be reached; a retired node's
  stream is no longer dropped. Writes lost with a retirement are only those
  no other node holds (an ungated, not yet committed row).
- A takeover of a tenure with a hold waits for the members the epoch rows
  name; a member that is down holds the claim (its rows were acknowledged).
  `status.lease.waiting_for_group` names the unanswered sources. The operator
  abandons (Q1) or retires the member. Divergence needs `--force`.
- A takeover costs one `SealTail` round trip when the previous holder
  answers; with `f = 0` the claimant is a member of every epoch and needs none.
- The fallbacks stay and are counted (`kept_uncarried_replayed`,
  `kept_past_gap`); the sim fails a run on a nonzero value under
  `strict_identity`.
- A hold streams to a subscriber outside its epoch only the rows its group
  has acknowledged, as committed (`stream_ahead`'s `gate_cap`). Streamed
  ahead of the ack, the copy was ungated, and the epoch marker of a takeover
  that reached the subscriber before the re-shipped tail stranded it into a
  replay of a row the group had answered (I5, flex-tight 1267). The
  subscriber's freshness lags by one member ack plus a stream hop. A writer
  on the subscriber always holds its row before its client is answered: the
  reply's records are installed as a shadow when its base is current, and
  otherwise (a stale base, which the longer lag makes more common) the op
  waits for the stream's copy (`adopt_streamed`, then `AwaitingLog`). A strict
  reader waits on its ReadIndex position, which the takeover's epoch also
  satisfies, so the wait ends when the hold is deposed. Only holds with a
  group (two or more members) are gated; a one-member hold answers from its
  owner's disk and streams as before. A node that leaves the roster is
  gated and never resent to (a resend is committed).

**Rejected**: triggering on the fence or the lease shape; sealing every stream
`(E, s)` and `(E + 1, s)` (it refused the successor's own streams for ever);
claiming at `E + 1` and deduplicating against the transferee's rows (identity
spaces collide); replaying a committed row by rid on a non-claimant; dropping
the retired node's streamed rows.

**May revert**: no. The verified flex model (`takeover` carries every node's
`kept`; `retire_drops_acked` is the planted bug) and the sim's
`kept_fetch_skipped` control, which must fail the `flex-tight` identity
seeds, pin it.

See: `crates/authority/src/core/kept.rs`, `core/seal_tail.rs`,
`crates/meta/src/store/spec.rs` (`stranded_by_abandon`), `lease.rs` of `replicix-objcas` (`fenced_for_retirement`),
[durability and failover](../reference/features/durability-and-failover.md).

Amended by the kept-union adoption fix (2026-11-18). The merge skips every copy the claimant's log already carries, so a log-carried seq in
the middle of the union left a gap in the stored tail, and the store's contiguous hold (`backup_acked`) stopped below the union's tip;
correctness then rested on the in-memory `bk.fetched`. `kept_install` now stores each epoch's union contiguous to its tip: record-less
filler spans (the shape of the holder's own sealed tail, which the re-ship skips) cover the seqs the log carries between copies, and
the store's own append decides whether the hold reaches the tip (`Replica::backup_append_contiguous`, the m12tail transaction-level check: the
merge runs inside the write transaction, so no kept-local copy of it can disagree with the store). It runs for each epoch before any role or
seal, and on `Gap` nothing is written, the error is logged, `kept_install_gaps` counts it (a sim-failing seed) and the attempt ends in every
build; an unreadable stored tail is counted apart (`kept_install_unreadable`). The gate no longer depends on `bk.fetched` for a union this
node's own lease names (`inherited_tail.kept`, an epoch below the lease's): `acquire_won` rebuilds the tails from the store (every epoch
from `t.epoch` below the lease's own with a record-bearing tail, `through = backup_acked`; a union spans up to four generations: the
previous tenure's two epochs and the named union's two), from the node's own lease whether or not an in-doubt takeover CAS had replaced
another node's lease behind it. An unreadable store is no stand-in: the lease's own
`through` is not used (it could re-ship a cut silently); the acquisition ends (`kept_readopt_unreadable`), before the CAS when the read
fails there (`acquire_cas`), and after it, as a re-adoption that is not adopted, when it fails in between; the next attempt reads the
lease again. Fault-injection tests: `a_kept_union_that_cannot_be_read_names_no_readoption_tails`,
`a_readoption_that_cannot_read_its_kept_union_ends_the_acquisition`. Fail-before tests:
`a_kept_union_over_a_seq_the_log_carries_is_held_to_its_tip`, `a_readopted_kept_claim_reships_the_rows_past_a_seq_the_log_carries`,
`a_readopted_two_epoch_kept_union_reships_both_epochs`, `an_in_doubt_kept_claim_is_rebuilt_from_its_own_lease`,
`a_readopted_union_over_a_second_generation_reships_every_epoch`. A seq no source covers and the log does not carry between two
copies (an abandoned or forced claim) cuts the union there (`fill_log_carried`, counted in `kept_past_gap`, and recorded: `GroupAbandoned { through_known }` in the marker and
`kept_abandoned`, also when `--force` cut a union every source answered, so the keepers queue the copies past the cut to replay by rid
instead of dropping them as never committed); the plain claim ends on the store's `Gap` at every attempt and retries (status:
`kept_force_wanted`; the operator's lever is `repair abandon --epoch --force`). A two-epoch union's lower epoch may be written before the upper one ends the attempt: no role, no seal,
idempotent on the retry, trimmed by the next higher-epoch segment. Residual, unchanged: `core/seal_tail.rs` answers a stored tail
only for the epoch and the one role that match, and a two-epoch install's role is the upper epoch's, so this node's stored copy of
the lower epoch is not answered to a later claimant of a union (member copies and the kept streams are); the role answers of a
single-epoch union are no longer cut once it is stored contiguous. Under an operator abandon of the other keepers this copy is the
last one: follow-up, per-epoch roles or answering from the lease's named union.

## ADR-52: A singleton answer leaves only on a fresh reading of a usable lease

**Status**: landed 2026-11-11, plan 46 M1.3 (the stale-clock re-check, lease6 triage F1).

**Context**: a core step decides on the `now` it read when it began. A step
that stalled between that read and its answer (a slow store write, a stopped
process) answered its own client from its disk alone after its lease was taken
over: the answer's class is `Singleton` (committed by this node's disk alone
under a time-bounded lease), the successor never saw the row, and the I1
oracle judged "expected singleton, committed by none" (280 of 2,000 seeds of
`delegated-core-stall-root-lease6+commit`). The next step of the stalled node
was already correct (its fresh `now` fails every lease check); only answers
given inside the stalled step were wrong. ADR-50 later took that configuration
off the singleton path (a root with a peer on its roster is not a singleton, so
it answers `Group` or `Archive`); what remains is a node truly alone by its
roster whose stalled step outlives a takeover by a peer that joined during the
stall. The core has not read the join (it waits in the stalled node's queue),
so the step still answers as a singleton.

**Decision**: where an answer of class `Singleton` leaves (the emission gate:
`Core::finish`, `Core::send_answer*`; the engine's FUSE fast path's
acknowledgement and its simulation copy), a clock read taken there must find
the lease usable with the margin (`LeaseState::usable`; an epoch hold needs no
time term). Otherwise the answer waits, parked on its own journal row: the
archive carrying the row releases it as the archive's answer, a later reading
that finds the lease usable (a landed renewal asks at once) releases it as the
singleton's it was, and a deposition ends it in doubt, retried by rid at the
successor. Only an answer with a row of its own is held; a refusal nothing
executed commits nothing. The fast path answers in doubt through the core
(which dedups the rid and applies the same gate); that includes the
acknowledgement of a row that waited under a durability gate and is re-tagged
a singleton's when the gate goes off (`local_ack_durable`, `Ungated`): the lease
is read before the re-tag and after it, the re-tag being a store write, and a
lease no longer usable leaves the op in doubt. A close (`flush_inode`) whose
lone row is found in doubt keeps its inputs (the published class is a
singleton's) and re-commits through the core as a gated close does, not `EIO`.
A hold reached after the node was deposed (`lease.lost`, before
`finish_recovery`) is in doubt at once and, as at a deposition, marks the rid
`replay.unacked` when its row is not gated, so that a refusal of the replay is
the client's answer, not a conflict copy. Execution on the stale clock
is not re-checked: S3 fences it (create-only log slots, the takeover marker)
and the strand replays it by rid; the harm was only the answer.

**Consequences**: a clock read per singleton answer; the answers of a stalled
singleton wait up to one renewal; a lost tenure's last answers are in doubt
instead of wrong. Counted as `answers_held_stale_lease` (and per emission
path) and `fast_acks_stale_lease`.

**Rejected**: re-checking at admission or before the write (the write is
fenced by S3, and the project rule is to enforce where the answer leaves); one
clock read per step after the last journal write (the read is cheap, measured
in `bench/commit-rule/RESULTS.md`).

**May revert**: no. `delegated-core-stall-root-lease6+commit` is strict again
(its exemption removed); it no longer reaches a singleton answer (ADR-50), so
it pins nothing here. The fail-before configuration is `singleton-stall-takeover`
(a lone root stalled at its next own `Submit` across a joining peer's claim;
`+nohold` is `Config::stale_lease_hold_off`, the parent's behavior, and must
fail I1).

A `Final` answer of the root's own sticky grant
([ADR-55](#adr-55-a-root-with-peers-and-no-group-writes-the-subtrees-it-dominates-under-its-own-sticky-grant))
is not a singleton answer: it depends on no lease (the grant is non-stealable
and survives a deposition), so the stale-lease hold does not apply to it.

See: `crates/authority/src/core/backup.rs` (`emission_hold_of`),
`crates/authority/src/core/readindex.rs` (`park_stale_lease`,
`complete_ready`), `crates/engine/src/view/write_gate.rs` (`fast_ack_target`).

## ADR-53: A row keeps its configuration's rule across its holder's own tenure gap

**Status**: decided by the maintainer on 2026-11-11 (plan 46 M1.4 step 6a;
the class-claim failures of the flex configurations). Completes the rule of
plan 46 M1.1 step 5 ("a row keeps the rule of the configuration it was
journaled in") for a gap in the holder's own tenure.

**Context**: the simulation's I1 oracle rejects an answer that claims a gated
rule (`Archive`, a `Root` group) which only a singleton or the final rule
judges. Replays (`flex-tight+oracles`, `flex+commit`) found two shapes. (a) A
node journals its own row `Archive` while a peer is about; S3 is down and the
answer parks. A continuation epoch closes and lets the lease go, which clears
the closed configurations (`ack.spans`) that held the answer back; the node
takes the same lease again, lone, at a higher `config_version`, and the
parked answer leaves in the same event claiming `Archive` for a row that
never shipped. (b) A node that holds no lease, not lost and with no hold,
reached the client deadline and read its own unshipped journal row as the
log's, answering `Archive`.

**Decision**: a row this node journaled under a configuration no longer in
force is answered only once that configuration's own rule has committed it:
for `Archive` and a `Root` group (whose acks do not survive the gap), the
archive. A node that holds no lease never reads its own unshipped row as the
log's.

- A tenure starts whenever the lease is held and was not before (the
  process's first, a re-take after the lease was let go or lost, a restart
  re-adopting the node's own lease) or is of another epoch. The tenure notes
  its start (`Ack.tenure_start`: the lease's `config_version` and the
  journal's tip). A gated root row (`Archive` or a `Root` group) at or below
  that tip, journaled under an older version, is an earlier tenure's: its
  group's acks do not survive the gap, so only the archive commits it.
- The test is the row's own state (`Core::unsettled_root_row`), never a flag
  of how the tenure came about. Every path asks it: `answer_need_of` (the
  retries and the deadline), `completed_row_settled` (the replay, the inbox,
  the release of a parked answer), and the emission gate where an answer
  leaves (the backstop, counted as `held_at_emission_root_row`). An earlier
  tenure's row waits for the archive; the rows of the tenure itself are
  answered by the tenure's own rule and do not wait behind them. (An
  earlier version of this ADR capped `durable_jseq` with a span ending at the
  last earlier row; a row held back for its data then blocked every answer of
  the resumed tenure, and a restart, which sees no gap, got no span at all.)
- `settled_outcome` of a node that holds no lease returns nothing for a row
  the journal carries and no applied segment does when the node is deposed or
  left a hold (as before), or when the row is a root row (not a delegation's,
  which commit by their group or the log); the settle path decides.

A true singleton's row stays ungated (its rule never gates): its answer after
a re-take does not wait for the archive.

**Consequences**: after an epoch's close, a lapse or a restart, the answers
of the earlier tenure's unshipped rows wait for the archive (while S3 is
unreachable they wait for it; the client's retries or its deadline settle
them). Unsettled `EIO`s of ops whose row is unshipped at the deadline settle
instead of answering.

**Rejected**: keeping the configuration and the spans across the gap (they
would outlive a journal another tenure rolled back and block forever); a span
at a tenure's start that caps the whole journal's answers.

**May revert**: no.

See: `crates/authority/src/core/backup.rs` (`sync_cfg_spans`,
`unsettled_root_row`), `crates/authority/src/core/client.rs`
(`settled_outcome`), [DESIGN](DESIGN.md) ("Acknowledgement and durability").

## ADR-54: Placement grants a far dominant writer a sticky subtree and recalls placed grants only after a long dwell

**Status**: decided by the maintainer on 2026-11-11 (plan 46 M1.3 step 7;
the order 7, 9, 8 and the budget-0 rule). Replaces the 30 s-window recall of
placed grants and completes plan 46 M1.2 step 13 (no lone delegate), which
forwarded a far writer.

**Context**: a writer with no peer within the backup RTT budget cannot hold a
placed grant (its answers would wait for no group), so step 13 forwarded it
and every one of its ops paid the round trip to the root. A sticky grant
answers `Final` at the holder with no group. The placement also recalled a
placed grant after one or two 30 s windows below its floor, which moved
subtrees on a burst.

**Decision**:

- **Kind.** `Core::place_kind_for` picks the grant for a dominant node:
  `Placed` when the node has a group within budget (as before); `Sticky` when
  it has none, its link is far, sticky placement is on and it holds no
  designation (a sticky stream of its own is grown); none otherwise (counted).
  A node is far when every round trip of `placement_far_dwell_ms` (30 s) was at
  least `max(budget + 1, placement_far_rtt_ms)` (20 ms), measured from every
  sample of a directory snapshot and cleared by one lower sample or a break.
  Between the budget and the far round trip lies the dead band: the node
  stays forwarded, so a LAN under load never gets a sticky grant. At a budget
  of 0 no group can exist and every connected eligible node is far, with no
  dwell. No grant is proposed over a pending designation (on the directory,
  over it or under it).
- **Recalls of placed grants.** Placement recalls only a `Placed` stream, for
  two reasons: the long dwell (the delegate's share or rate below the floor
  for `placement_dwell_ms`, now 5 minutes), and conversion (a placed grant to
  a node measured far with no recorded backup: recalled once, with no cooldown,
  so the next round grants it sticky; off with sticky placement). It never
  recalls a sticky or designated grant.
- **After a holder's release.** The release row of a holder's own release of a
  sticky subtree keeps the placement from granting it back to that node for one
  window (the window still counts its earlier ops); a stream released whole
  (an unmount, a suspension) quarantines every subtree it still held. Other
  nodes are not held back.
- **Settings.** `CONSTELLATION_DELEGATION_STICKY_PLACEMENT` (on whenever
  `CONSTELLATION_DELEGATION_PLACEMENT` is),
  `_FAR_RTT_MS` (20), `_FAR_DWELL_MS` (30000); `_DWELL_MS` default 300000.
- **Sticky grants and the other rules.** A sticky holder that dies blocks its
  subtree (`EROFS`, `EXDEV` across its boundary) until it returns or the
  operator abandons it; the answers are final and nothing is rolled back. An
  inbox-only writer into the subtree gets `EROFS` where fence rule C9 applies.

**Consequences**: far writers run at their own node's speed once a window and a
far dwell have passed; the first ops of a new subtree wait for the grant
record's archive once. A wrong choice (a near node judged far, a holder that
stops writing) costs availability, not integrity; the holder's release
(unmount, suspend) and the operator undo it. A cluster at a budget of 0 now
gets sticky grants for every dominant writer instead of forwarding.

**Rejected**: recalling sticky grants by the placement (the grant would no
longer be final); a new dominance threshold for far writers (the window already
smooths a burst); judging a link by its last sample (load inflates it).

**May revert**: yes, by `CONSTELLATION_DELEGATION_STICKY_PLACEMENT=off`.

## ADR-55: A root with peers and no group writes the subtrees it dominates under its own sticky grant

**Status**: decided by the maintainer on 2026-11-11 (plan 46 M1.3 step 9, D3(b);
the order 7, 9, 8). The numbering follows the landing order (ADR-54 is step 7,
ADR-56 step 8).

**Context**: after [ADR-50](#adr-50-a-root-answers-alone-only-when-one-roster-object-lists-no-write-eligible-peer)
a root with any write-eligible peer and no backup acknowledges its own ops at the
archive (an S3 PUT each). The root that writes most of the data paid that on
every op; its own subtrees are exactly the ones a sticky grant makes local.

**Decision**:

- **Placement proposes the root.** The walk that proposes a sticky subtree to a
  far dominant writer also considers the root itself, by the same dominance
  rule, and only while the root's own ops commit by the archive
  (`Core::root_commits_by_archive`: it holds the lease, its roster lists a
  write-eligible peer, the lease lists no backup, no epoch or takeover gate is
  open, the ack policy is not `s3`). Never `/` (R-I1: `delegate_dir` refuses any
  grant on the root directory, whoever asks); never beside a designation; not
  inside the quarantine of a release the root made itself. An operator's
  `delegate` never names the root.
- **The root is the holder of its own stream.** The grant is the usual
  `DelegateNode { node: root, gen, [(dir, Sticky)] }`, committed by the archive.
  The root executes under it once the archive carries the record (R-I3): its
  first op in the subtree parks (the stream is not honoured yet), the engine's fast path
  does not admit under it, and the next ops are answered `Final` at local speed
  (`root_own_answers`). The root's own path never executes a key of its live own
  stream and never refuses one (R-I4): an op the delegate executor did not take
  is held (`Held`, `root_own_holds`). Forwards are fenced as at any holder
  (ADR-47 rule 1, no exception for the lease holder).
- **Messages to itself are delivered inline.** The holder side of the stream
  and the root side are one node: every message the core would send to its own
  node is delivered in the same step (`Core::handle`, `self_sends`); no driver
  ever sees one (a debug assertion in both). The root's append of its own
  stream is not an append: the holder's row is in the journal already, with its
  origin `(gen, idx)`, and ships in the root's segment; only the root's cursor
  advances. The log's index of the stream stays the log's (it rises when a
  segment that carries the row is applied), which is where a re-stream after a
  deposition starts from. `Meta::apply_delegate_tx` also notes the index of a
  `Refused` row it skips because the rid is completed here (the cursor would
  have stalled at it).
- **One lock table for the root and its own stream.** The root and the
  generation of its own stream share one lock table, so a grant is one record
  there, whoever's it is. A grant that leaves the subtree with a batch
  (the file unlinked under its lock) becomes the root's by re-tagging that record to
  generation 0 in place, never shortening it (`Core::lock_install_leaving`);
  when the batch is acknowledged the stream drops only its generation's
  records (`LockTables::take_where_of_gen`), never the root's, and it leaves
  the outwait barriers on those inodes (`lk.barriers` is shared the same way:
  the batch only carries them to the backups). A delegate on another node
  drops all of its records and barriers on those inodes as before; the root
  has them. A deposed root that lives on as the holder of its own stream is
  such a delegate, and may still hold gen-0 records of its old tenure on
  those inodes until they expire; the drop leaves them.
- **One rule for the root's own stream across a deposition (M1, M1', M5, S1).**
  A far delegate executes on a state that reflects only the rows the log
  carries plus its own stream. The root as its own holder also sees its
  unshipped root rows; of those only the ones on the stream's keys matter (rows
  on other keys commute: the ship plan's own argument). The rule has four parts:
  - *R-H (honour).* The stream is honoured when, and only from when, (a) the
    archive carries its last `DelegateNode` record, and (b) no root row at or
    below that record is unshipped whose keys resolve to the stream (per key, by
    ownership: a held row in `/` does not park the subtree). After (b) holds
    once it holds for good: no root row under a live own generation enters the
    journal (R-I4), cross-boundary ops release the grant first, inbox ops are
    stream rows. Decided once per event from the ship state, cached per
    generation (`OwnGrant { record, honoured }`); the lease epoch is no input. A
    growth of the grant (a new record) is honoured again per generation. Part
    (b) is not defensive: the sim control is `far-root-writes-held-own` under
    `AUTHORITY_SIM_OWN_STREAM_HONOURS_ON_RECORD=1` (the deposed root resumes a
    stream row whose root-row premise the takeover rolled back).
  - *R-X (execute).* An own-stream op executes as a far delegate's: the stream
    is honoured (`Core::stream_honoured`) and its dependencies are reached.
    While the node holds a root tenure that is the streams part and "not lost"
    (`reaches_streams`, `deps_lost`: the root's session `applied` moves by
    segments only, and the root rows an op rests on are R-H's premise); a deposed
    root streams as any far holder and waits for the log to carry the whole
    position, because the root rows its deposition rolled back are held
    read-side until they are back (ADR-57).
  - *R-D (deposition).* Nothing own-specific: the stream's rows are holder rows,
    parked ops stay parked and are judged by R-X at the next event; a record the
    deposition stranded is dropped by `delegation_sync` as for any holder.
  - *R-J (journal).* A row of the stream (executed, `Refused`, release) is
    journaled only through R-X's gate. Not honoured: a forward parks, a settle
    parks, the inbox drain halts and polls again. The drain's `EROFS` arm also
    re-resolves the keys first and halts unless they are still the stream's.
  Liveness: a root row of the stream's keys still unshipped `own_first_op_wait`
  after the record is in the log (a held, poisoned row under its directories)
  makes the root release its own grant as the holder, with nothing executed
  (`root_own_released_unhonoured`); the quarantine keeps the placement from
  granting it again at once. Measured: `root_own_honour_wait_ms_max`. After the
  first honour an own op is answered at local speed whatever the load on `/`.
  The unhonoured release does not wait for the ops its honour parks: nothing
  executed under the stream, so those ops are not in flight, and counting them
  made the release (the drain, `sticky_release_progress`) and the ops wait for
  each other for good. They go to the root with the release, as any parked op
  of a subtree the release gives up does. When an own stream grows,
  `note_own_grant_row` sets `honoured` false again, so ops parked on its
  dependencies then go to the root with the release too: safe, because the
  release still waits for `streamed >= idx` and `release_subtrees` starts the
  read recalls.
  The ship plan keeps a stream's indexes contiguous in the log (M3): a held
  transaction of a stream holds every later one of it (oracle
  `stream_log_contiguous`).
- **A holder's reply says its grant is non-stealable (M2).** `MutateReply`
  carries `non_stealable`, set by the executor from its own state: the
  requester, whose table may not list the root's own grant yet (it is minted and
  used before a far requester reads the record), installs the shadow as a
  non-stealable holder's, not as an answer outside the commit rule. The oracle
  excuses nothing.
- **A deposed root keeps the grant.** The stream's rows are holder rows
  (`gen != 0`, not appended): the deposition strands the root's rows of older
  epochs and leaves them (R-I5); the node goes on as an ordinary holder and
  streams them to the next root (`root_own_resumed`). A root that is dead blocks
  its subtrees (`EROFS`, `EXDEV` across their boundary) until it returns or the
  operator runs `repair abandon`; that is D3's accepted cost.
- **Restart and claim.** A process that restarted holding a stream, and claims
  the lease again, does not execute as the holder before the claim (the lease
  object still naming it re-adopts it at the first forward); the claim ends its
  own stream at what it assigned. A grant record the archive has not carried is
  not honoured, also after a deposition and after a restart over the journal
  (the record's row is found in the journal again, M3). The root's release of its own stream
  is complete when its row has shipped; until then the holder state stays, to
  stream the row to the next root. That holds for the claim's release row too
  (ADR-60): it is the stream's pending release, journaled by the claim, and the
  state stays through the claim's end (one predicate, `release_row_unshipped`:
  an ending release row still in this journal and not in the log, which a
  strand or the row's shipping ends; it holds for a non-stealable stream, the
  root's own stream or a remnant, never for a stealable one, whose recall the
  root's expiry outwaits) and through a deposition. Once the row has shipped
  or left the journal, the state goes as the end would have dropped it: a
  claim's row ships in the root's own segment, no stream acknowledges it, and
  a kept state would otherwise hold the root's own leave for ever. A restart
  re-creates it: a node that holds no root tenure and whose journal holds
  its own unshipped end of a stream and that stream's unshipped release row
  (its replica applied the end, so the table no longer lists the stream)
  installs the stream again as a remnant (stopped, no subtree, holding the
  row), exempt from the fence for ended generations, which the end it
  journaled itself would trip; an end an applied segment carried installs
  nothing. Nothing executes under the kept or re-created state (`finding 996 B`: the new root otherwise waits for the
  stream's rows for ever, the holder having none left to send). A stream of the node's own that its local delegation table
  lists with no subtree left (the node's release row is in its own journal or the log, not necessarily shipped; the root before
  never appended it, so no root's step 10 ends it) is taken on and ended by the claim as well, at the same cut, after its own
  release row (this path is the node's own stream only; another node's is ended at the log's index by a usable root, below); without it the node's own leave waited for a
  generation nobody ended. Emptiness is judged from the local table, which runs ahead of the log through the node's own journal;
  that is safe because the cut covers every row the node assigned (`max(log_stream_idx, delegate_idx)`), the end is journaled
  after the release row, and the path runs only once the takeover has applied the log to its head. A stream of another node that the log lists with no subtree left (its holder's release row is in the log; the root that appended it was deposed or restarted before its end shipped, or the gate that appended it ended nothing) is taken on by the usable root as a recall already drained at the log's index and ended by the same step 10 (`root_progress`); the cut is the log's index, read fallibly (an unreadable index or group leaves the stream for a later sync, which the install-retry timer brings; an index of 0 is never ended, counted as `released_no_row` in `status`, and unreachable but for a corrupt stored index), which holds the holder's last row, so no previous root is sealed; the gate takes it on at the open, not before; the operator's leave of the node waits for that end, as the node's own leave does. A grow of such a stream that the log carries before the release row and the holder saw after it (WP6.2b) leaves a subtree listed at the holder: the holder installs nothing for it, protected by `handed_back` or the durable released-whole mark (cleared only by the segment that carries the end), not by `delegate_idx <= log_stream_idx` alone, so an end the successor streams ahead and that strands is safe. The takeover's table-wide lock quarantine covers a lock the holder granted under the stream. A re-adoption of the node's own lease
  that loses its CAS to an edit that leaves the tenure alone (a waiter's `wanted_by`) reads the lease again and writes against
  the new tag, at most `CLAIM_LOST_FAST_RETRIES` times; any other change of the object ends it unacquired with the TTL refusal.
  The loop-back is for the delegate family
  (stream, acknowledgement, renewal, release request, seal, recall, read-grant
  void); lock messages keep the driver's path.
- **The root releases its own grant only as its holder** (R-I6): after the long
  dwell without its share or rate (`place_root_own_released`), once the root is
  a singleton again (see the amendment below), at an unmount or suspension
  (step 7's release), by `undelegate`, `repair abandon`, the epoch's recall or
  Leave. Never by the placement as root, never by a TTL.
- **Cross-subtree ops (Q3).** An op across the boundary of the root's own sticky
  subtree releases the grant, as the holder, and runs on the root's keys after
  the release row, instead of `EXDEV` (`root_own_released_for_cross_own` and
  `_forwarded`: the root's own client's op, or another node's; an op that
  arrives while the same subtrees' release is under way waits for it and starts
  no second). Its wait (the drain bound, the archive append of the release row,
  two ticks) is `deadlines.rs`' `own_cross_release_wait`, below an op's
  attempts, as the first op's wait for the record is `own_first_op_wait`.
  Another node's non-stealable boundary stays `EXDEV`.
- **Inbox-only writers (Q4).** A rid enqueued while its requester had no P2P path
  to the root is refused `EROFS` in the stream of a non-stealable grant (fence
  C9), the root's own included: its drain of the requester's inbox refuses the
  op as a row of the stream and acknowledges the position (it does not halt on
  it); rids after the heal are forwarded routed by the grant and run. Counted
  (`holder_inbox_refusals`, apart as `root_own.inbox_refusals`). If the count is non-zero
  outside partitions in the harness smoke, the alternative (the root releases
  its grant and runs the op) is implemented; no wire or record change.
- **Settings.** `CONSTELLATION_DELEGATION_ROOT_STICKY` (on whenever sticky
  placement is; `off` restores the archive wait). Test-only faults:
  `root_sticky_on_slash`, `deposed_root_strands_own_stream`,
  `root_executes_under_own_grant`, `own_stream_honours_on_record`.

A delegation never runs or settles an op it may have run twice. An op this node
sent to the sequencer may have run there (its outcome parked for durability, or a
slow or lost reply). When a grant of its keys installs here, the op is not run, and
a settle does not journal an abandon for it: the root skips a delegate's copy of a
completed rid, so the copy would never be retired and the grant's stream would have
a hole. The op is asked at the root again (`ClientOp::may_run_here`,
`deleg_retry_asked_root`). The root answers a delegate's own op from the rid's
outcome if it has one, or, only if it has run nothing and holds nothing for the rid,
with `Held { yours: true }`; that word, and only the latest one, lets the delegate run
it. Under a partition from the root such an op ends at its deadline instead of
running (it is in doubt: the root may have run it).

**Session order across a deposition** (amended 2026-11-13, lcres ruling B):
a row of the root's own sticky stream held behind a lost chunk (M3 defers every
later row of that stream, related or not) lets the root's later rows outside the
subtree ship past it: the write-back relaxation of `durability-and-failover`.
Deposed, the root resumes the stream to its successor, whose segment carries
the row after its own. No order of the resume can change what shipped first.
The simulation's session-order check excuses exactly that pair: the resumed
row `A`, journaled at seq `a` by root `R` under epoch `e` (`Oracles::
own_stream_rows`), may follow a later op of the session only if that op is a
row of the same tenure `(e, R)` journaled above `a`; an op the successor
sequenced before it appended `A` still fails, and the excuse is pairwise (not
in `witness_order`). See ADR-59 part B.

**Consequences**: the root's own ops in its subtrees run at local speed after one
archive wait per grant (the record); ops in `/` and in other nodes' subtrees
still wait for the archive; a root's death blocks its own sticky subtrees (they
are no longer rolled back as replays); inbox-only writers into them get `EROFS`;
cross-subtree ops at the root's boundary release the grant first. ADR-50's
interim cost is gone for the subtrees the root writes. A `Final` answer of the
root's own grant is not a singleton answer (ADR-52): it depends on no lease.

**Rejected**: a `Final` class for root rows in a subtree without a stream
(rolled back at a deposition: it breaks I5); first-write grants (the placement's
dominance rule decides); a root-side TTL on its own grant (the grant would be
stealable).

**Amendment (2026-11-17: the grant needs an evident peer, and ends when the
root is a singleton again)**: the grant is made only while a peer is evident:
the roster lists another write-eligible node, another node has messaged this
one, a connected link is a peer's that the read lists or cannot speak for, a
backup candidate is being brought up, or another node holds a live generation
of this root (`Core::root_peer_evident`, `Roster::peer_evident`). It is never
made for a lapse of this node's own, an incomplete registry read or no read
alone, though those make the root "not a singleton" and so keep its own ops
waiting for the archive (`root_commits_by_archive` is unchanged: the commit
rule still treats an unknown peer set as possibly populated; only the grant is
stricter). A root that is a singleton again releases its own stream as its
holder, through the dwell release's path (`own_sticky_release`, counted in
`place_root_own_released_singleton`), without waiting for the dwell: a
singleton answers its own ops locally and gains nothing from the stream. The
reason: a grant made for a lapse alone outlived the lapse's window, and while
it lived every op's ownership check ([ADR-42](#adr-42-a-takeover-gate-whose-journal-work-is-done-serves-the-generations-it-inherits))
was on for a single node (15 to 24 s bogo-ops on btrfs). No integrity
invariant moves: no grant leaves the root's own ops on the archive wait (the
`ROOT_STICKY=off` path), and the release is the holder's existing one (I1
allows the local answer exactly while `singleton_now()` holds, which is the
condition of the release).

**May revert**: yes, by `CONSTELLATION_DELEGATION_ROOT_STICKY=off`.

See: `crates/authority/src/core/delegate.rs` (`delegate_dir_from`,
`own_honour_progress`, `stream_honoured`, `holder_root`, `own_sticky_release`, `deleg_recall_plan`),
`crates/authority/src/core/placement.rs` (`place_kind_for_root`),
`crates/authority/src/core/mod.rs` (`handle`, `take_self_sends`),
`crates/model` chunk 14.

## ADR-56: A sticky grant changes hands only by its holder's release, asked for a dominant writer

**Status**: decided by the maintainer on 2026-11-01 (plan 46 §11 Q4, amended) and
built as plan 46 M1.3 step 8 (the order 7, 9, 8). The numbering follows the
landing order ([ADR-54](#adr-54-placement-grants-a-far-dominant-writer-a-sticky-subtree-and-recalls-placed-grants-only-after-a-long-dwell)
is step 7, [ADR-55](#adr-55-a-root-with-peers-and-no-group-writes-the-subtrees-it-dominates-under-its-own-sticky-grant)
step 9).

**Context**: after ADR-54 a far writer holds a sticky subtree that the root never
takes back, so another node that comes to dominate the subtree is forwarded to
the holder (final, at the round trip) for as long as the holder keeps the grant.
A sticky grant may end only by its holder's release or an operator's action
(`sticky_ends_only_by_holder_or_operator`).

**Decision**: the root *asks* the holder.

- **When the root asks** (a pass of the placement tick, after the recalls of
  placed grants): for each subtree a live sticky stream holds, if another node
  dominates it over the placement window (the same share and ops floor as a
  grant), the grant has been with its holder for the minimum tenure (30 s;
  counted from the grant, the stream's last growth or the last change of hands
  of the directory, so a new root counts from when it learned the grant), and the
  node can be given the subtree (`place_eligible` and `place_kind_for` accept it;
  the root itself always can), the root sends `ReleaseRequest { why: Handover }`
  for that directory. One request per directory is in flight. It is a request: the
  stream is not recalled, its slot stays open, nothing is counted as the root
  ending a sticky grant. The resend timer repeats it as a handover, never as a
  recall of the stream. A request nobody answered within `handover_patience`
  (grace + 2 forward timeouts, a derived bound) is dropped, not escalated; the
  next tick may ask again.
- **When the holder releases** (H-I5): at once when none of its own ops is in
  flight in the subtree (a parked own op, or an op admitted by the engine's fast
  path), else once its own ops there have been idle for the grace (5 s). Ops
  forwarded by other nodes never count. The release is the holder's own, by step
  5's drain: the subtree leaves the fast path's view at the step that makes the
  command and the row goes only once a sample the driver took after that step
  shows no admitted op under it. A wait expires `handover_patience` after the
  root last asked. A designated stream ignores the request.
- **The grant** (H-I2): the root grants the subtree to the requester only after
  the holder's release row is in its log, and after the ops it held for the
  subtree have run, by the placement's kind rule (sticky for a far node, placed
  for one with a group, the root's own sticky grant for the root itself, else the
  root's keys). A grant the read delegations under the subtree or the quarantine
  refuse is retried every tick until the placement window runs out or the
  requester stops dominating. Forwards routed by the old holder's generation that
  arrive after its row are fenced there (ADR-47 rule 1) and re-routed.
- **The root as the holder or the requester** goes through the same paths as any
  other node: the root's request to its own stream is a message to itself
  delivered inline (ADR-55), and the grant to the root is its own sticky grant.
- **Read delegations** (close-to-open, [ADR-46](#adr-46-a-restarted-holders-writes-wait-for-the-read-delegations-its-previous-process-granted)):
  the holder's release row, and the grant to the requester, each wait for the read
  delegations under the subtree to be recalled. The requester keeps reading the
  subtree (every write is a lookup), so no read delegation is granted under it
  from the request on: not by the root path (under a subtree it asked its holder
  to hand over, or under its own stream's, released or not), not by a stream for a
  subtree it released, and not under the directory of a sticky grant whose
  read delegations are being recalled (as a growing stream already did). Found by
  the harness: without it the handover of a root's own subtree never completed.
- **Settings**: `CONSTELLATION_STICKY_HANDOVER_TENURE_MS` (30 s) and
  `CONSTELLATION_STICKY_HANDOVER_GRACE_MS` (5 s). Test-only faults:
  `handover_ends_sticky` (the root recalls the stream instead of asking),
  `handover_ignores_tenure`, `handover_grants_before_release`.

**Consequences**: no root-initiated end of a sticky grant is added; at most one
change of hands per tenure per subtree; a writer that moves is forwarded (final,
WAN round trip) for up to a window plus the tenure plus the grace; a holder that
keeps writing keeps its subtree; the engine no longer stops the fast path on a
handover request. The simulation checks `handover_tenure` and
`one_off_no_handover` strictly on every configuration. Found by the simulation:
a root's own client op that had been forwarded to the old holder is the root's
own stream's once the root is handed the subtree, not the root path's.

A deposition between the request and the row costs the requester one window on
the root's keys: the holder releases at once when it is quiet, so its row can be in
its journal before the new root exists; the new root has no handover to grant from
and appends the row to the root's keys (the holder is quarantined for a window), and
the ordinary proposal grants the requester on a later tick. H-I1 and H-I2 hold. A
holder answers a handover request only from the root it streams to.
A root that is not usable for one placement tick (the lease's time in doubt, a gate)
drops its pending requests with their bookkeeping and asks again on a later tick; a
sticky stream is never asked for a subtree by a recall, and never recalled by the
resend timer (the request is dropped, not escalated).
A handover to the root that meets a skip that passes (its own stream is releasing or
being recalled, the quarantine of a release of its own) waits for the window; one that
does not pass leaves the subtree on the root's keys (`place_handover_root_keys`, not
counted granted).
Where the table forgets a subtree: for a far holder at the append of its row; for the
root's own stream when the row is journaled (its replica applies it then), before it ships.
A read of a subtree a holder released is not answered by it (`deleg_read_index`
serves only subtrees the stream still holds, `my_generation_for`), so a reader that
routes by the old generation asks the root, which has the writes it made after a
`Fenced`: read-your-writes across the log round holds.
ADR-59 part B (not on main yet): a root record (the grant to the requester) is a
key-dependent of a stream row (the holder's release), so a `DropHeld` that names the
held stream rows retires the grant too. Part B's apply must run the root's handover
cleanup for a retired `DelegateNode` (drop `hands[D]`, nothing else is pending) and
`drop_delegate_state` on the requester if it installed from the journal copy;
`sticky-handover-ping-pong+lost-chunk` belongs in its sweep list.

**Deferred**: a placed grant moving by handover too (it keeps the 50 % leave
term and `CONSTELLATION_DELEGATION_LEAVE`); a request for a placed grant is
answered by the holder as a recall would be, after the drain.

**Rejected**: a root-side recall after a timeout (it breaks the guarantee that the
root never takes a sticky grant back); a first-write trigger (ping-pong).

**May revert**: the tenure can be raised to stop handovers in practice.

See: `crates/authority/src/core/placement.rs` (`place_handover_requests`,
`handover_tick`, `handover_grant`), `crates/authority/src/core/delegate.rs`
(`request_handover`, `root_release_appended`, `on_handover_request`,
`handover_progress`), `crates/model` (chunk 7, topologies H1 and H2).

## ADR-57: A node never answers a read from a state that lacks an acknowledged row it rolled back

**Status**: decided by the maintainer (a read of a held key fails with `EIO` after
the derived `read_hold_span`; it never blocks indefinitely and is never served
stale). Landed as the persisted read hold set, the per-row releases, the holds
of the rebuild and the takeover gate, and the hold phase of the session wait.
Complements [ADR-40](#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay)
(a delegate acknowledges only committed rows) and
[ADR-48](#adr-48-every-protocol-bound-is-derived-in-one-module) (the bound is
derived).

**Context**: a deposition, a segment's strand, a rebuild from the log and a
takeover gate take committed rows out of a node's namespace until a successor
re-ships them. Reads of their keys were held per call site, in memory, with a
5 s cap after which the read was answered without the row; a restart dropped
every hold, a delegate row's hold ended only with its generation (a sticky
generation lives long), the release guard probed a slot a delegate row never
has, and a rebuild and a gate held nothing (`sticky-root-designee-inbox` seed
745: a node read its own acknowledged rename's target absent 1 ms after its
deposition).

**Decision**: the rows a node takes out of its served state while the log lacks
them and their clients were told they are committed are recorded in the store
(`read_hold:{slot}:{first}`), in the transaction that takes them out, and leave
in the transaction that puts them back or makes them final: the drop rules of
the member copy, the generation's log index reaching the row, the row's rid completed here
(the log carries it under any identity, or this node ran the client's retry
itself: a delegate row this root appended that the delegate re-executed, an
own row the client retried), the generation's end (in the transaction that
applies the end, an orphan end, or a rebuild whose log ended it; a row of an
ended generation is not held), the tail re-apply of a takeover gate, an
operator's abandon. Every local
read checks the set at the session wait, whatever the session budget or the
read's mode; a read that touches it waits, up to `read_hold_span` (ADR-48:
the client deadline, the takeover window and a forward round), then fails with
`EIO`. No read is forwarded and none is answered stale. No read grant is made
over a held key. A recall drops only rows nobody was told were committed, so it
takes no hold (the sim asserts it: `recall_dropped_acked`).

The hold is indexed in memory before the strand commits, so that no reader
meets the rolled-back namespace without it; a dropped transaction's hold is
taken out at the thread's next flush or, at the latest, before a read is
refused (`Meta::reconcile_read_holds`). A read re-checks the hold epoch after
it read (`Meta::hold_raced`) and waits and reads again when a hold on its keys
came in between (lookup, getattr, open, readlink, xattrs, the readdirplus
entries; a listing page already begun is not re-read). A read waiting for a
held row ends with `EINTR` when its caller is interrupted. A lock grant waits
for its floor only (`session_wait_floor`): every read under the grant checks
the holds itself.

**Consequences**: read-your-writes and close-to-open hold across a deposition,
a rebuild and a restart. Reads of held keys pay the re-ship latency; others pay
one atomic load. A node with no live successor for a lease cycle fails reads of
held keys instead of serving them stale (`status.ack.read_holds_refused`). A
hold that is never released is a bug the sim's quiescence check finds
(`read_holds_gone`), not a degraded read. A node's own acknowledged write binds
its reads in every incarnation of the node (the sim's check).

A hold ends with the copy that carries it, so a copy that no claim will re-ship
must go: the rows past a sealed `through` (`TailFollowsThrough`) and, for a claim
that carries no tail at all (every `through` of its marker is 0), the rows of
the epochs below the ones its marker names, whose own claim never landed its
marker (`locks-unlinked-delegated-dcrash-pause` seeds 651, 3994, 5767). Every
replica drops them where it applies the marker (`member_rules_tx`); the
claimant, which never applies its own marker, runs the same rules at its gate,
in the re-ship's transaction (`StrandArgs::marker`). Before, those copies stayed
for good (a silent leak without the holds) and their holds failed reads of their
keys at the bound.

The rule is a stored fact, not only a segment-time rule: a marker with no tail
raises `local["member_settled_below"]` to the lowest epoch it names
(`note_log_tail_tx`), and a copy whose identity epoch is below it (and that no
marker named with a `through`) is settled wherever this replica meets it
(`log_settled_tx`): a namespace rebuilt from a log that carries the marker
adopts the fact (`adopt_log_tail_facts_tx`), so the rebuild's own strand keeps
no older copy and no hold (`locks-unlinked-delegated-dcrash-pause` seed 558's
rebuild lane). An acknowledged row the rule drops is counted
`read_holds_abandoned` and warned of: it only happens after a lossy claim.
The claimant's marker is persisted next to its orphan proof before it ships and
its gate strand uses that, not a recomputation. The model's `marker_keeps`
(`crates/model/src/backup.rs`) has the rule, and `tests/marker_parity.rs`
compares it with the product's on the marker cases.

The lazy reap of holds whose rid is completed never takes a hold whose
transaction has not committed (the strand that indexes the hold removes the
`completed` row in the same transaction, and a reader's snapshot still has it),
and re-checks the row inside its write transaction.

`copy_file_range` waits on its source's hold (it writes what a read of the
source answers as a new acknowledged write, so a stale read would be durable),
on the pool thread the copy runs on.

*Not covered*: a `read` on a file handle opened before a
deposition does not consult the holds (a read runs on an io_uring ring thread,
which must not wait): close-to-open holds (the open is the check), but
read-your-writes through an fd that stays open across a deposition does not,
for a rolled-back write manifest. Records without keys (`Snap*`, `SetQuota`)
are read through synthetic paths and `statfs`, which do not wait.

**Rejected**: serving stale at the bound (the old cap); forwarding the read to
the root (no data-carrying read RPC exists, and the root lacks a delegate's row
until the delegate re-streams it); blocking until released (a leak would be a
silent hang).

**May revert**: no.

See: `crates/meta/src/store/member.rs` (`hold_row_tx`, `release_*_tx`),
`crates/meta/src/session.rs` (the hold phase of `SessionState::wait_with_holds`),
`crates/authority/src/deadlines.rs` (`read_hold_span`, D16).

## ADR-58: Every unsettled EIO ends a settle window, and a settle's refusal waits for nothing

**Status**: decided by the maintainer on 2026-11-11 (plan 46 M1.4 exit: the
"root/job" and "takeover gate+job" classes of I4's unsettled `EIO`). Complements
[ADR-49](#adr-49-a-late-landing-is-bounded-by-what-the-executor-itself-can-see).

**Context**: the simulation reported unsettled `EIO`s told with a sequencer
reachable, labelled "root/job" or "takeover gate+job". The labels were
misleading: the classifier ORed the core's busy bits over the whole reachable
run, and a writing root almost always had a job in its slot at some moment. No
settle in the sample waited for the job slot or a busy core. Three mechanisms
caused them: (M1) the op's own row sat in the root's journal held behind a
chunk that exists nowhere (plan 30 section M4), where no sequencer can answer
the rid until the operator's `repair drop-held`; (M2) the settle's own
`Refused { rid, ABANDONED }` row was held behind the same chunk, because a
journaled refusal records the keys of the op it refused as observed keys and
the ship plan holds a transaction whose observed keys meet a held one; (M3) an
op already sent reached the lease path in an epoch that refuses writes
(frozen, or carrier-less), and `refuse_on_lease_path` told the unsettled `EIO`
at once with no settle, so the classifier's window reached back into the time
before the outage.

**Decision**:

- **C1, a settle's refusal observes nothing.** A refusal with
  `ABANDONED_CODE` ("this op did not happen") is journaled with no observed
  keys, at the root (`settle_refusal`) and in the inbox settle. It writes no
  namespace key and was evaluated against no state, so shipping it ahead of
  any transaction commutes; the reason errno refusals observe keys (the log's
  own prefix must explain the refusal) does not apply. It is journaled only
  when the dedup found no outcome for the rid, so the journal holds no row of
  the rid that a drop could roll back. A dropped-code settle refusal keeps its
  observed keys (conservative). The inbox settle's `InboxAck` is a
  max-watermark and can now ship ahead of an earlier, held inbox-drained row;
  that was already possible for any refusal or row on untainted keys, and the
  watermark's ordering is unaffected.
- **C2, no unsettled `EIO` without a settle window.** A sent op that settles
  and finds its node's epoch refusing writes starts its settle
  (`client_deadline`) instead of being told in doubt at once. A settle that
  comes back to the lease path of such an epoch waits in `Backoff`
  (`recall_hold_ms`, at least 50 ms) and is routed again; the deadline then
  tells the unsettled `EIO` after its window. `settle_route` sends the settle
  to the epoch's hold owner (the carrier) when this node reaches it. Never-sent ops keep `EROFS`; replays and
  best-effort ops are unchanged. The settle of this path is bounded at one
  settle window from the freeze (`SettleUntil::Window`: 30 s at the defaults,
  3 s in the sim), not at the client's deadline (twice the lease TTL after the
  submission, 120 s at the defaults, which an ordinary settle runs to): in a
  frozen or carrier-less epoch the in-doubt answer for an op in flight comes
  one settle window later (maintainer decision Q2). A window shorter than the
  epoch leaves an isolated requester's `EIO`, which the classifier allows as
  before.
- **C2 follow-up, a settle with no holder to ask asks the reachable nodes
  inside its window** (Q2's bound kept; the rule found by the re-review of the
  first round). A settle of this node's own op in an epoch that refuses
  writes used to send itself to the epoch's carrier only, and with none only
  backed off until the window ended; a requester that could not read the lease
  (its S3 cut) never learned who the sequencer was (flex 736). Now every
  `ForwardBackoff` tick (`recall_hold_ms`, at least 50 ms) sends the settle to
  one *main* candidate (`settle_ask_peers`): the node that last answered it
  `Held`, else the carrier, else the cached holder, on every tick; and, beside
  it, one *probe* (`settle_probe`) to the next other roster peer `reaches`
  says is up, each once before any is probed again. With no main candidate
  the peers take the ticks in turn. A probe's reply stands for the forward
  unless it is `NotHolder { 0 }` or `Busy`; `NotHolder { h }` redirects to
  `h` (the redirect budget, the attempts and the fence bounces are per
  candidate, so a dead one does not use up the retries the holder's forwards
  get once the epoch ends). A probe no answer reaches within a forward
  timeout marks its peer dead for the rest of the window. A settle with no
  cached holder on the lease path (the acquire retry of a node whose lease
  reads fail) asks a peer in place of the route on every other retry, the
  same way. The deadline stays `SettleUntil::Window`, plus one grace of a
  forward timeout (`settle_forward_graces`) for a second deadline that finds a
  forward in flight, or finds the settle idle in its backoff after the epoch
  that refused writes ended (it is sent at once). **Bound**: a settle no node
  answers ends at the window plus one forward timeout (30.5 s at the defaults,
  3.5 s in the sim;
  `a_frozen_settle_nobody_answers_ends_by_the_window_and_a_forward_timeout`);
  one a live sequencer answers `Held` with an outwait ends at
  `Deadlines::settle_cap_span` (69.5 s at the defaults), the bound every
  settle already has; never twice the lease TTL. Latency of the answers of
  such settles (`Stats::settle_frozen_answer_ms`, from the first ask, seeds
  0..1999 of the four flex configurations): p50 2.0 to 2.25 s, p90 3.0 to
  3.5 s, the longest past 3.75 s (a `Held` outwait, within the cap) of a 3 s
  window.
- **C3, `held-behind-lost-chunk`, an allowed class.** `MutateOutcome::Held`
  gains `lost_chunk`, set by a root whose answer waits for the durability of a
  row that the ship plan *holds* for a chunk that exists nowhere, or defers
  behind another node's pending upload whose uploader may never return
  (`Meta::rid_behind_lost_chunk`, from the last ship round, by the plan's
  blame on the remote-pending rows). A row that is merely deferred for this
  node's own upload ships by itself and does not count. A row a decided,
  unapplied drop releases is still reported behind a lost chunk, with
  `releasing`; `rid_behind_lost_chunk`, which the oracle reads, is unchanged.
  A settling requester that hears it (or that is the sequencer
  itself and finds the rid in its own plan) labels its unsettled `EIO`
  (`take_unsettled_lost_chunk`, stat `unsettled_held_lost_chunk`); the label
  is the last `Held`'s word. The oracle accepts it only against global truth,
  as for ADR-47's `HolderUnreachable`, and the verdict would have been a
  violation: the sim's chunk ledger has a chunk that exists nowhere at the
  `EIO`, and either (a) an operator's `repair drop-held` rolled the rid back at
  or after the `EIO` (a drop before it ran when a sequencer could settle the
  rid), or (b) the requester said so, some node's ship plan held the rid's
  transaction (or deferred it behind another node's pending upload) at the
  `EIO`, and the rid's outcome reached the log only after
  the first drop at or after the `EIO`, or never. A row that shipped by itself,
  before any drop, makes the label a lie. It is counted apart
  (`Report::unsettled_held_lost_chunk`), never a violation, with a ratcheting
  ceiling of its own: it does not share the old allowed classes' ceiling. The
  negative control is `AUTHORITY_SIM_LOST_CHUNK_LABEL_ALWAYS` (a requester
  labels every `Held`): with the real oracle it must not lower any violation
  count, and with `AUTHORITY_SIM_LOST_CHUNK_TRUST_LABEL` also set (an oracle
  that takes the requester's word) it does lower them: the checks above are
  what holds the line. An oracle unit test pins that a row deferred for the
  node's own upload never converts. The settle is not
  rolled back automatically (maintainer decision Q1): only the operator
  decides, since the chunk may come back.
- **C4, the classifier says what the core was busy with when it mattered.**
  `Verdict::Reachable` reports the busy bits at the reachable run's last
  instant and the OR over the run as `ever`.
- **C5, a settle held behind a lost chunk asks once more at its deadline**
  (2026-11-13). A settle whose last answer was a live root's `Held` behind a
  lost chunk (`Held::lost_chunk`, generation 0, the root still reachable)
  asks that root once more at its second deadline, unless the log already
  answers the rid, whether its next ask was due later (its backoff) or
  already in flight (that request is let go: the root answers the rid from
  its dedup), and the deadline moves one forward timeout for the answer
  (`ClientOp::final_ask`, once per settle; not capped by `settle_cap`, since
  it happens once). The operator's `drop-held` may have landed since the last
  answer: the root then answers the rid (its outcome or the settle's
  refusal) and the client hears that instead of the unsettled `EIO`. A root
  that still holds the row answers `Held` behind the lost chunk again, and
  that answer ends the settle in doubt at once, labelled (waiting out the
  moved deadline would let a drop land unasked), unless it says `releasing`. The final ask spends the
  frozen-epoch grace too, so the two do not stack. The rule keys on the
  root's own word, not on the negative control's label
  (`lost_chunk_label_always`).
  Amended (FX-3, 2026-11-27): `Held` gains `releasing`, set with `lost_chunk`
  by a root for a row that a drop decided and not yet applied releases: the
  drop names its transaction, or the row is held only through transactions it
  names (`Meta::rid_released_by_decided_drop`, from the last ship round like
  `lost_chunk`, or by a plan naming the rid now; every decided plan counts,
  its record shipped or not). `lost_chunk`, the label and the final ask's
  eligibility are unchanged. A final ask answered by a generation-0 `Held`
  that does not say `lost_chunk`, or says it with `releasing`, no longer ends
  the settle at its forward-timeout deadline: the deadline moves once, to one
  settle window after that answer, never past `settle_cap`, and the
  durability grace is spent (`durable_grace`; a C5b route has spent it
  already, so the two do not stack). Not for a settle that asked in an epoch
  refusing writes (`frozen_since`): C2's bound stands. A later `Held` behind
  the lost chunk without `releasing` (the drop was cancelled) ends the settle
  at once, labelled, as before. **Bound**: one forward timeout more for such
  a settle's unsettled `EIO` (500 ms at the defaults, 400 ms in the sim; not
  capped, once), and, when the final ask is
  answered so, at most one settle window after that answer and never past
  `settle_cap` (at most 3.4 s after the deadline in the sim, 30.5 s at the
  defaults). The worst case of any settle is unchanged. Counters
  `settle_final_asks`, `settle_final_asks_held`,
  `settle_final_asks_ended_hold`, `settle_final_asks_releasing`. Pinned by
  `flex-crash` seeds 1111, 1199, 1635
  (`fx3_settle_and_drop_held_agree_at_the_c5_boundary`; strict
  commit+identity+settle+durability) and by `flex-crash` seed 89
  (`adr58_c5_a_settle_held_behind_a_lost_chunk_asks_once_more_at_its_deadline`:
  the drop at t=23000, the deadline at t=23172 with the next ask, sent before
  the drop, in flight) and by
  `a_settle_held_behind_a_lost_chunk_asks_the_root_once_more_at_its_deadline`.
  Seeds: flex-crash 41 to 32 (89, 224, 292, 1190, 1199, 1361, 1378, 1635,
  1824 and 1907 settle; 384 now fails, an existing class, the requester
  itself the root whose own plan held the row, which this rule does not
  cover); flex, flex-tight, flex-backup and the `lost-chunk`,
  `far-root-writes*`, `sticky-handover-*` and `drop-held-chain*` labels
  unchanged.
- **C5b, the local twin of C5: a settle whose own hold ended is routed once
  more at its deadline** (2026-11-14). When the requester is itself the
  root, its own ship plan holds the row behind a lost chunk and it hears no
  `Held`. At a second deadline `rid_behind_lost_chunk` is read and
  remembered (`ClientOp::own_lost_chunk`). At a later second deadline, if
  that hold has ended (the operator's `drop-held` landed, or the chunk came
  back), the log does not answer the rid and `final_ask` is not spent, the
  settle is routed once more by `settle_route`, as at its first deadline
  (this node if it is still the root, else the holder that took over: the
  drop may have taken the lease), and the deadline moves one forward timeout
  for the answer. `final_ask` is shared with C5, so one settle gets one such
  move, and the frozen-epoch grace is spent too (no stacking; not capped by
  `settle_cap`; it requires an earlier extension of the settle, because the
  hold is read at a second deadline that did not end it). **No stacking**: a
  settle that spent the frozen-epoch grace (`forward_grace`) takes neither
  C5b nor C5 (the maintainer capped the frozen-epoch settle at one window,
  ADR-58 M3), and a C5b route spends the durability grace too
  (`durable_grace`), so the bound below holds in every order. The early
  S3-less deadline only starts a settle, never ends one, so it never takes
  C5 or C5b. The route goes out from `Backoff`, its first attempt marked
  sent, as C5's ask does. A row that is still held gets no route: it ends in
  doubt, labelled, at that deadline as before. "Hold ended" reads the held
  summary, which a `drop-held` clears whole: rows still held on other
  inodes read as not held until the next ship round re-plans them, so such
  an op may spend the extra forward timeout (the route answers it from the
  dedup, with a re-park or with `Held`; the label at its end reads the same
  summary). The route is the settle of ADR-58
  C2 again, deduplicated by rid: nothing executes that its first route would
  not, so ADR-49's late-landing rules, I1 and single apply are untouched.
  Nothing runs on the hot path. **Bound**: one forward timeout more, only
  for an op whose own hold ended (500 ms at the defaults, 400 ms in the
  sim). Counter `settle_local_final_routes`. The review had proposed a
  re-route with no added wait; in seed 384 the lease was gone by the
  deadline (released at t=23043, taken over by another node at t=23195, the
  deadline at t=23219), so the route goes to the new holder and needs the
  forward timeout for its answer. Pinned by `flex-crash` seed 384
  (`adr58_c5b_a_settle_whose_own_hold_ended_is_routed_once_more_at_its_deadline`;
  fails on the parent) and by
  `a_settle_whose_own_hold_ended_is_routed_once_more_at_its_deadline`.
  A C5b-routed settle answered `Held` behind a lost chunk ends through C5's
  branch (`final_ask` is shared) and counts in `settle_final_asks_held`.
  Seeds 0..1999: flex-crash 32 to 27 (9, 384, 485, 1079, 1247 settle, 89 still settles under C5); no
  seed fails that did not on the parent; flex, flex-tight, flex-backup, the
  `lost-chunk`, `far-root-writes*`, `far-placement-release`,
  `sticky-handover-*` and `drop-held-chain*` labels unchanged. Ceilings
  (seeds 0..99): `flex-crash` violations 1 to 0; its held-behind-lost-chunk
  ceiling (58) re-measured at 58, so it stays; no ceiling raised.

**Rejected**: rolling back the held dependents of a settled rid automatically
(it puts rollback in the settle path and pre-empts the operator); C1b, letting
`ABANDONED` refusals ship past an uncaptured held transaction (only on
evidence; none yet); shortening the carrier-less epoch's in-doubt answer to the
epoch's end (the classifier would have to treat such an epoch as isolation).

**Consequences**: latency and errno, never safety. The settle sends nothing the
rules of ADR-49 do not already cover, and executes nothing. An unsettled `EIO`
in a frozen epoch arrives up to a settle window later; a settle's refusal
behind a lost chunk is answered instead of held until the drop. Counters:
`settles_sent`, `unsettled_held_lost_chunk`, `settle_frozen_asks`,
`settle_forward_graces`, `settle_frozen_answer_ms`.

**Residuals** (seeds 0..1999, release, `+settle+oracles+unsettled`; main fails
flex 98, flex-crash 952, flex-tight 876, flex-backup 101 seeds, flex-crash
1834 and flex-tight 936 and 1079 and flex-backup 596 among them). After this
ADR: flex 20, flex-crash 73, flex-tight 98, flex-backup 55. Every one is an
unsettled `EIO` told with a sequencer reachable, except where named:

- flex: 215 490 685 736 757 821 934 974 1020 1078 1101 1278 1340 1489 1524
  1552 1754 1759 1884 1911.
- flex-crash: 124 197 201 215 225 246 253 267 353 360 384 441 472 490 501 582
  595 617 671 679 697 703 757 762 797 821 826 845 934 957 964 970 974 1017
  1020 1022 1025 1027 1075 1078 1084 1091 1101 1127 1154 1180 1229 1257 1258
  1278 1288 1313 1339 1388 1393 1402 1488 1489 1524 1555 1556 1699 1749 1754
  1776 1778 1884 1907 1911 1912 1921 1933, and 1834.
- flex-tight: 7 33 48 56 76 115 183 194 196 235 253 271 294 323 338 346 358
  383 390 414 446 449 462 464 468 474 476 522 525 594 603 615 655 675 679 689
  703 756 767 797 826 832 837 842 882 928 951 969 976 1002 1030 1049 1058 1061
  1077 1158 1180 1207 1225 1241 1264 1288 1313 1315 1352 1358 1359 1365 1429
  1503 1507 1524 1536 1557 1559 1592 1593 1614 1629 1638 1651 1654 1666 1693
  1695 1703 1707 1771 1778 1856 1860 1895 1901 1915 1933 1950, and 936 (class
  claim) and 1079 (I5), which fail on main too.
- flex-backup: 60 140 144 164 192 214 215 218 294 360 382 403 425 435 490 492
  560 576 630 719 736 753 757 821 833 882 934 947 974 997 1020 1021 1025 1246
  1289 1304 1340 1364 1373 1399 1502 1552 1559 1621 1631 1752 1759 1767 1781
  1884 1911 1924 1925 1933, and 596 (class D, `tail_done_skipped`), which
  fails on main too.

After the C2 follow-up (same sweeps; flex 20 to 7, flex-crash 73 to 56,
flex-tight 98 to 86, flex-backup 55 to 39; the guards `sticky-ttl`,
`long-delegated+unsettled`, `long-delegated-late-answers+commit` and
`delegated-root-deposed-delegate-dies` with `AUTHORITY_SIM_LEASE_READS=0:0:800:1000`
are as on main, 0, 0, 0 and 1 (seed 1678)):

- flex: 214 215 490 685 934 1340 1911.
- flex-crash: 201 215 225 246 253 267 353 360 384 441 490 501 582 595 617 679
  697 797 821 826 844 934 957 964 970 1017 1022 1027 1075 1084 1091 1127 1154
  1180 1257 1258 1278 1306 1339 1388 1393 1402 1429 1488 1489 1556 1699 1749
  1776 1778 1884 1907 1911 1912 1933, and 1834.
- flex-tight: 33 56 72 79 163 196 209 246 253 271 288 294 394 414 446 449 459
  462 464 468 525 581 655 675 679 742 745 756 782 792 797 826 832 837 912 922
  944 969 976 1002 1023 1030 1046 1049 1061 1101 1129 1157 1158 1164 1180 1225
  1253 1285 1306 1313 1335 1358 1372 1377 1380 1436 1507 1519 1614 1637 1666
  1693 1695 1730 1753 1771 1778 1802 1856 1879 1895 1915 1933 1950 1974, and
  91, 476 and 936 (class claim: an answer says group, the journal row is a
  singleton; 936 fails on main too, 476 failed an unsettled `EIO` there, 91
  passed), and 1267 (I5, see below).
- flex-backup: 60 164 192 214 218 382 403 425 435 490 492 560 576 630 719 833
  882 934 947 974 997 1021 1025 1246 1289 1340 1364 1373 1399 1502 1621 1752
  1767 1781 1911 1924 1925 1933, and 596.

The set moves with the schedule: the rule fixes 14, 20, 51 and 16 of main's
seeds and 1, 3, 39 and 0 seeds that passed on main now fail. The new ones are
all unsettled `EIO`s with a sequencer reachable for a few hundred ms of the
window (the same shape as the residuals), two class claims (91 and 476, the
shape of 936: a settle that main ended in doubt is now answered, and the
answer meets that older hole) and one I5; none is a new kind of failure. A
seed-level cause that was found and kept: a settle that main left idle in
`Backoff` or `AcquireRetry` while the epoch that refused writes ended answered,
by the lease path's deadline extension for a claim that falls due; the
follow-up's grace now sends such a settle at once, and the extension for a
claim stays as on main (widening it for settles in `Forwarded` or `Backoff` was
tried: flex-tight 98 to 113). The I5 of flex-tight 1267 is the
subscriber-stranding shape of a hold epoch (a subscriber outside the epoch
holds an acknowledged row ungated; a later epoch's marker that arrives before
the re-shipped tail strands it): a separate hole in the subscriber's side,
fixed on its own, that the schedule of this rule exposes; it is not caused by
settling. What is left is reachabilities of a few hundred ms, the lease-path
floor (`min_p2p_ms` 0 for `LeasePath`; flex-tight 196 reaches it for 190 ms),
and a root that comes up inside the last ticks.

Three causes. (1) *The window of a frozen epoch's settle* (the maintainer's
cap, M3): the `EIO` comes one settle window after the freeze, and some windows
end with the sequencer reachable for part of them, because the requester that
has no holder to ask and no S3 to read the lease from (flex 736: the epoch's
owner reachable for 2.7 s of the 3 s window, the requester routing through the
inbox) did not find it in time; the follow-up above asks the reachable nodes
and closes that shape. With the settle left to the client deadline
(twice the lease TTL) the same code fails 27 flex-crash seeds instead of 73
(201 225 353 384 441 582 595 617 697 797 957 970 1022 1075 1084 1127 1154 1257
1258 1402 1699 1749 1776 1834 1907 1912). Short reachabilities
(a lease claim done 100 to 150 ms after the requester's S3 came back, the root
reachable for a second) are most of the residuals, and flex-tight 76 (a lease
claim done 118 ms after S3 came back, in a 3 s window) is the live witness `m03_a_reachable_sequencers_requester_is_not_isolated`
pins; `sticky-leave-root-self+unsettled` 756 is another (ADR-61's root leave
exposes it: a lease claim done 110 ms after S3 came back, in a 3 s settle window, under a
suspend, a clock step and a reboot of the root). (2) *An `EIO` of a row that is not behind a lost chunk*, which the first
oracle absorbed on evidence of the whole run (a chunk lost and a drop
somewhere in it): flex-crash 201 and 353 are two (the requester said nothing,
no plan held the row at the `EIO`, no drop followed it, and the row shipped by
itself seconds later). They are violations now. (3) *Pre-existing*: flex-crash 1834, an I4 late landing
(rid 3:15 answered in doubt at tick 139, completed at segment 31), fails
identically on b4e9b722, before this ADR: it is class E of the M1.4 baseline
(an in-doubt op the operator's `drop-held` replayed after later ops), not a
consequence of C2.

**Amendment, 2026-11-13: the classifier floor** (decided by the maintainer;
I4's oracle, `crates/authority/tests/sim/reach.rs`). A sequencer counts for
I4 only if it was there for one of the product's own ask cycles. A root
reached over P2P must stay reachable for the old floor (the settle's retry
interval and a P2P round trip) plus one forward retry
(`Config::forward_backoff_ms`): 230 ms in the sim (50 + 2 × 15 + 150), 80 ms
before. A lease claim must be done with room for one lease-read retry before
the reachable run ends (the settle's retry interval and a lease read, 0
before). Both are derived from the configuration the run uses, never a
literal. A run that lasted the old floor but not the new one is
`no_sequencer_in_time` (causes "root run under one ask cycle" and "claim, no
room for a lease-read retry"), not a violation: the product could not have
asked, been answered and heard the answer inside it. The amendment relabels
only what was a violation: a run under the old floor is no run, as before,
and the reasons allowed before (a claim that cannot finish, a generation's
outwait, a dead holder's lease) rank ahead of the new causes. A delegate keeps
the old floor. No other oracle changes.

The ratchet (`m03_the_configurations_at_zero_violations_stay_there`) counts
the new causes in a column of their own, with no margin: flex-tight 1, the
count of seeds 0..99 measured on this commit (2 violations, 20 allowed in the
old classes, whose entry stays 18 on its margin; the violations entry goes
from 4 to 2). The live witness
`m03_a_reachable_sequencers_requester_is_not_isolated` moves from flex-tight
seed 196 (a lease claim done 190 ms after S3 came back, under the floor now) to seed 2 (root 3
reachable for the last 1.2 s of the window). Seeds 0..1999, release,
`+settle+oracles+unsettled`, against the parent: flex 3 to 3, flex-crash 43
to 41, flex-tight 85 to 62, flex-backup 10 to 10; no seed newly failing.

**Amendment, 2026-11-13: a holder whose lease is not usable is no root**
(decided by the maintainer 2026-11-14, "accept, counted": it turns violations
into allowed `EIO`s, so they have a ceiling column of their own). The
reachability history notes a holder as `Held::Lease` only while its own lease
is `usable()` at its latest step (`LeaseState::usable`: not lost, more than
the expiry margin left on its honour clock), and as `Held::LeaseLapsed`
otherwise. A lapsed holder admits nothing new by design (a forward wall step
lapses its lease, P4; a renewal late on a slow S3 leaves it inside the
margin): it answers a forward `NotHolder` or `Busy`, never from its dedup. It
still holds the lease (it re-adopts it on a restart, and the body is not
claimable before it runs out). An unsettled `EIO` that judging the lapsed
holder as a root, as before, finds reachable is `no_sequencer_in_time` with
its own cause, "holder's lease not usable", in a ratchet column of its own (no
margin: flex-tight 1, the count of seeds 0..99 measured on this commit, 0
elsewhere); every other verdict keeps its old label (a requester cut from the
lapsed holder is isolated, as before). The judgement is per step (the view the
holder published last), so a lease that lapses between steps counts as a root
until the next step: stricter than the product, never looser. Seeds (as above,
against the floor): flex-backup 10 to 2 (164, 382, 435, 560, 1502, 1621, 1781
and 1924: a holder lapsed by a forward wall step); flex, flex-crash and
flex-tight unchanged; the classifier floor's flex-tight entry goes from 1 to 0
(its one EIO was a lapsed holder's run, in the new column now).

**May revert**: no.

See: `crates/authority/src/core/holder.rs` (`settle_refusal`),
`crates/authority/src/core/inbox.rs` (the inbox settle),
`crates/authority/src/core/client.rs` (`refuse_on_lease_path`, `settle_route`,
`settle_hold_backoff`), `crates/authority/src/core/readindex.rs`
(`on_held_reply_timer`), `crates/meta/src/store/held.rs`.

## ADR-59: A directory's merged attributes order nothing (part A)

**Status**: decided by the maintainer on 2026-11-11 (parent-directory key
tainting; the `flex-crash+durability` seeds 26, 283, 860, 1258 and 1751).
Refines the ship rule of plan 30 M4. Part A is the ship rule and the drop's
dependency walk; part B (below) is the drop that redoes in place what does not
need the lost content.

**Context**: in those seeds Group-acknowledged namespace rows sat in the
holder's journal, held behind a seed (a `WriteManifest` naming a chunk whose
uploader was lost for good). `repair drop-held` rolled them back and replayed
them by rid; after a takeover some landed later and some were refused (an
`unlink` answered `ENOENT` after it was acknowledged). An acknowledged effect
was lost to an operator command. The false dependency entered through three
key sources, not one: the planner's `named.shared` (`inode(P)` of every
create, unlink, link and rename parent), and the captured before-images of
`inode(P)` and of `P`'s own name in its parent, which every directory carries
as an attribute copy and `put_inode_record` rewrites. One held transaction in
a directory held every later one in it, and the drop rolled all of them back.

**Decision (part A)**:

- **A key is written exclusively or by a merge.** A directory's `mtime`/`ctime`
  (`max`), `nlink` (`+=`) and the copy of them its name carries change by the
  commutative M12 merge whenever a child comes, goes or moves. The capture
  records, per key and transaction, whether every write of it was such a
  merge (`spec::MergeEntry`). `held::conflicts(access, taint)` is the one rule:
  two accesses of a key conflict unless neither is exclusive. The planner,
  the blame walk, the drop's dependency walk and the property test's model
  all call it. A create, unlink, link or rename of another name ships past
  a held operation in the same directory; an explicit `utimes`, `chmod`,
  `rmdir` or rename of the directory itself, and an operation on the same
  name, still wait. A refusal's observation of a merged directory orders
  nothing. No journaled answer and no record's effect is a function of a
  directory's times or link count (audit in the capture commit).
- **The publisher applies the shipped merge.** A transaction that merged a key
  a held one also merged is a `Foreign` row the substitution can no longer
  skip: the view applies its merge to the held row's before-image
  (`LogPrefixView::merge_shipped`), so the publish stays the log prefix
  instead of deferring for as long as anything in the directory is held. A
  shipped row the view cannot place (it wrote or merged a key an older
  outstanding row wrote exclusively) is a planner violation: counted
  (`Meta::publish_unplaced`), logged, a `debug_assert!`, and the publish
  defers.
- **The drop follows the rule.** `repair drop-held` walks the seeds and the
  held transactions that depend on them by the same rule, so a sibling that
  only merges the directory is no longer reached by it. Of what depends on
  the seeds by key, part B rolls back only what needs the lost content and
  redoes the rest in place (a rename, chmod or unlink of the damaged file, a
  create of a name it vacated). Only the node whose rows reach the log by
  right decides a drop of them (part B, D1); any other node's command is
  refused.

**Part B: a drop's partial rollback is a decision the log makes.** A first
implementation of the redo (the drop undoes only what needs the lost content
and redoes the rest in place) did not converge in the simulation: it made the
drop one local transaction, and every other copy of the dropper's state (the
members' copies of the rolled-back rows, the successor's re-ship gate, the
dropper's own sealed tail, a parked answer's snapshot, the kept merge's gap
rule) learned of it by its own rule, later, and some never. Those failures
(`drop-held-chain-backed` seeds 1714 and 1529, `flex-backup+durability` 1818)
are one class: what a partial rollback leaves behind on other nodes and in
parked state. Part B inverts the structure: **the drop decides nothing locally;
it journals one decision record, and every effect, the dropper's own included,
is the consequence of that record being in the log.**

- **D1, the decision is in the log.** `LogRecord::DropHeld { ino, chunks,
  rolled_back: [((epoch, jseq), rid)] }` (it replaces `RolledBack`) is an
  archive-class record with no keys: it ships in the next segment ahead of
  everything the seed holds, and its transaction changes no other state.
  **A named row is held until the apply.** Every row the record names is a
  held, unshipped row at the decision, and stays held in the dropper's journal
  until the apply strands it: the ship plan holds (never skips, which would
  break the order of the rows behind it) a transaction the pending plan names or
  whose identity the log retired, whatever else would release it, and the apply
  strands by journal row anything of the record it still finds.
  **Who decides (widened by the maintainer, 2026-11-13).** The node whose rows
  reach the log by right journals the record: the lease holder for root rows;
  the holder of a delegation stream's grant for that stream's rows, a deposed
  root's own sticky stream included (`far-placement+lost-chunk` 326: the
  deposed root kept its stream with the seed in it, and no node could decide),
  and a restart's remnant whose release row is still to ship, `rebooted` or
  not, and with no `lost_from` (`far-root-writes+lost-chunk-late` 996: its
  stream is the only path the rows and the release reach the log). A remnant
  marked `rebooted` may decide because the held row and every row after it
  never left its journal (the stream ships in order and stops at the held
  row, a remnant has no backup), so no copy at the record's index exists
  elsewhere to be overwritten; that holds for rows behind a hold only.
  Other stopped streams (a live holder's whole release, a lapsed or
  backup-sealed one, a gate-ended one) do not qualify.
  A stream holder's record is the stream's own row at the seed's index (the
  lowest rolled-back one), with `fills` for the stream's other rolled-back
  positions, and its identities are the stream positions
  `(deleg_epoch(gen), idx)` its copies are kept by. It reaches the log as the
  stream's rows do (the root appends it and counts its fills), and is fenced
  as they are: until the apply the stream sends none of the rows it names and
  nothing above it, a release of the stream waits for the apply, and a
  generation that ends without the record (its row stranded unshipped)
  cancels the drop. The holder applies it when the root's segment carrying it
  acknowledges its row (never the seed's, which shares the position), and
  journals the seeds' refusals as rows of its stream. The record and those
  refusals carry the stream's configuration (the archive's class at the
  generation's `DelegateNodeGroup` version), never the lease's, which a deposed
  holder no longer has (`far-root-writes-paused+lost-chunk` 435). The holder
  also decides `--remote` for its stream's rows: a delegate's row deferred on
  a chunk another node forwarded as pending and lost (`far-root-writes+lost-chunk`
  1051: only the sequencer could run the remote form, and the row waited for
  good). The sequencer's `--remote` is refused for a deferred row of a live
  stream it appended ("run it on that stream's holder"), so the two never both
  decide one inode's drop. (With no group, an ordinary stream row is `Lone`
  and the drop's rows `group(0, Archive)`: the drop takes effect from the log,
  D4.)
- **D2, retired idents never land.** A replica that applies it from the log
  (or ships it) records the identities as retired, holes its member and backup
  copies and strands what it was streamed of them. The takeover's re-ship gate
  skips a retired identity (`tail_retired`) and a `DropHeld` the log lacks
  (`tail_drop_fenced`: its dropper lost the lease before deciding, the drop
  never happened); any outcome of a rid, a refusal included, is done.
  **A retired copy is a hole wherever it is served**: the kept merge pushes a
  retired copy among the copies as the record-less span it covers (a member
  that applied the record serves it so), so its sources do not disagree about
  it and the rows above it are not past a gap; the backup tail keeps one hole
  per span, never shrinking a wider one a resend repeats.
- **D3, an answer is what the store says at its release.** A parked answer
  (`Reply`, `Finish`) is released from the rid's outcome read at that
  moment: `Executed` as it was parked releases as is, `Refused` releases the
  refusal, no outcome aborts. The apply settles every park of a rid it refused.
  **An answer a decided drop names waits for the apply or the fence**
  (`drop-held-chain-backed+commit` seeds 4, 7, 16 and 31, I1). The group holds
  a held row, so its acknowledgement can cover the row of a rid that a drop
  decided and has not yet applied. One `complete_ready` pass released such a
  `Finish` as `Ok` (`Group`), and the `DropApply` later in the same pass
  refused the rid: the client heard `Ok` while the log said `EIO`. The rule:
  no answer of a rid a pending plan names leaves this node. The plan names
  the rids it rolls back (`DropPlan::rids`: the record's `rolled_back` rids
  and those of every walked row it rolls back, extended by a follow-up), the
  queued replays it refuses and the rows it redoes in place
  (`redone_rids`); `Meta::drop_plan_names_rid` asks, failing closed (a plan
  it cannot read names every rid), and costs one atomic load on a node with
  no plan. **It is enforced at the emission gate** (`Core::emission_hold_of`,
  `EmissionHold::DropPlan`, where every `MutateReply` and every own client's
  answer leaves): the answer is parked, counted
  (`answers_held_drop_plan`), and its release asks again. The paths that
  decide early ask the same rule: `Core::completed_row_settled` (the
  release, `park_released`; the awaiting-log, reroute and inbox answers; a
  non-holder's `settled_outcome`) and the top of `Core::answer_need_of` (the
  in-doubt retries and the deadline, whatever branch the row's rule takes).
  Ordering the pass is not enough, because the acknowledgement can arrive
  passes before the record is archived. The apply refuses the rid and
  settles the park. The fence cancels the plan, the row stands, and the
  answer leaves by its own rule, so a held answer still settles (I4). An
  apply that fails (a store error) keeps the plan and the answers it holds
  (in doubt, never `Ok`), is counted (`drop_apply_errors`) and retried.
- **D4, local state follows the log.** The dropper strands the seed, redoes
  the rest, refuses the queued seeds and removes the pending rows only when
  it applies its own record from the log (the archive covers it). A dropper
  deposed before the record left has a journal that differs from the members'
  copies by the unshipped record alone, and its drop is cancelled; one deposed
  with the record's segment out keeps the drop and, if the segment lands,
  applies it from the log like every replica, journaling no refusal.
- **Drop contiguity (follow-up, the maintainer's option (a)).** A drop can roll
  back rows of a delegation stream (the root's own sticky stream: the seed's
  index, and the indices of the rows that read its bytes) and keep the later
  rows of that stream (redone in place, or independent). They then landed past
  a hole in the log's stream (`stream_log_contiguous`), and a successor's cursor
  waits at the hole for good: a deposed root's stream sends from an index that
  is gone. The record fills each rolled-back index:
  `DropHeld { .., fills: [(gen, idx)] }` is the log's no-op row at every stream
  position of a transaction it rolls back, a log fact like the rest of the
  record. Every reader of a stream's position in the log counts a fill (the
  persisted log index, `deleg_fill:` keys; the session's stream; the sim
  oracle), each **at its place in the stream's order**: once the stream reaches
  the index below it, since a row the drop redid below a fill lands after the
  record (seeds 956, 1005). Every reader that lowers a stream index (a strand
  of a row that leaves the journal unshipped) lowers it only to below the
  first position the log does not carry, so a fill is never taken back; the
  root's cursor of a delegate's stream passes fills; and a fill is the retire
  key of a delegate's own outstanding row at its position (stranded quietly:
  the root's queue owns the replay or the refusal). **A handover opens a new
  generation** (step 8): another node never continues a generation, since its
  old holder may hold a drop record the root has not appended, or rows below
  a fill, and only the old holder numbers its positions. Rejected: (b) rolling back the whole tail of
  the stream past the first rolled-back index, which rolls back acknowledged
  rows that do not need the lost bytes (I5).
- **What the record names, the apply refuses, and no more.** A replay of the
  damaged manifest that an earlier deposition queued here (the root's own,
  `gen` 0) is named by the decision's record by its rid (`queued`: no
  transaction, nothing retires), and only
  the named entries are refused at the apply. A drop with no journaled seed
  that refuses such an entry now journals a record and waits for the log like
  any other (D1; before, it refused and listed the rid with no record: seed
  1051's shape). A queued replay the drop leaves alone (a delegate's shadow,
  `gen` other than 0, or an entry queued after the decision) is counted
  (`queued_kept`) and warned of, and keeps the chunk's pending row and poison
  mark as an op in flight does, so the row it lands as is held at once.

A drop that is decided in the log whose dropper dies before applying it is
accepted (the maintainer, 2026-11-12): no successor completes it. Counted
(`drop_decided_unapplied`, derived from the log: the rids its `DropHeld` records
name that it ends with neither a `Refused` nor a `Completed` of) and documented
in the Consequences. A redone row
that does not apply as it ran at the apply (expected never) is rolled back by
a follow-up `DropHeld` (`drop_follow_ups`). The dropper's lease margin, the
`kept_diverged` special case and the escalation loop of the first
implementation are gone: D4 makes them unnecessary.

**Consequences**: the sim's real-time and session-order checks keep the log as
the witness: a tenure's rows are taken in the order it journaled them only
where nothing but that tenure's rows lies between them (`witness_order`),
because two names of one directory now ship out of journal order around a
held transaction. A transaction a takeover re-shipped from its predecessor's
tail was held by two tenures, the one that first journaled it (its `TailOf`
identity) and the one whose journal numbers it, and by the tenures in
between; it may precede the rows of those, not of a third. For a tenure in
between the oracle assumes what ADR-51's gate does and the log cannot verify:
the tenure adopted the row at its gate, before it served a row of its own, so
the row numbers below every row of that tenure; a tenure that did not have the
row served without it, and a conflicting row of it then fails the check (an
acknowledged effect invisible to it). The completion-only row's observed keys
stay exclusive (judgment (a)): a no-op completion is ordered as a write of what
it observed because the session-order check keeps a client's program order
across it (`flex+links` seeds 191 and 335 need a create invoked after a no-op
rename returned to stay behind it), not because anything depends on its state;
it is no counter-example to the matrix. A drop's acknowledged rolled-back op is
excused by the sim only if the drop attributed it to the damaged inode.
`Meta::set_parent_taint_conservative` (the sim's `+parent-taint-conservative`)
restores the previous classification and drop; the five seeds above must fail
with it and pass without. Kept rows (ADR-51): rows now ship ahead of an
unshipped one in the same directory more often, so the log has seqs above an
unshipped one; the kept merge dedups by `TailOf` identity and `row_in_log`
already, as it does for rows of different directories, and a session that
shipped a row ahead of a held one keeps it in the log across the epoch change
(`SessionState::closed`). A member that keeps an epoch owner's held seed has
the takeover re-ship it, and the rows behind it, once each and in order. A
takeover's identity dedup (a later epoch's tail carrying the re-ship of an
earlier epoch's row) is counted apart from a done rid (`tail_dedup`,
`tail_done`). A hole (the record-less span a backup is streamed for rows the
holder shipped ahead of a held one) is retired by the marker that follows its
epoch: nothing else carries it. A resend from the first boundary (a holder
that restarted) carries as one hole rows an earlier send had as transactions;
the backup's hole supersedes the copies it spans, or its contiguous hold would
end there and a successor drop the acknowledged rows past it.

Part B's consequences. In the lost-chunk labels the failure kind of the same
seeds shifted from `quiescence` to `stream_log_contiguous` as part B and its
fixes landed: the run's quiescence check returns before the oracles, so a seed
that stopped short of quiescence never reached the stream check; the fixes that
let it quiesce exposed the hole the drop had left all along (the contiguity
follow-up above closes it). The `kept_diverged` counter of
`drop-held-chain-backed` 1529 and `metered-shared+links` 259 and 266 is benign:
at one seq of the tenure the holder's sealed tail serves a hole (rows it shipped
ahead of a held one) and the claimant's own member copy a live transaction, both
of rows the log carries; the attempt ends and the next one completes once a ship
covers the copy. With a holder that dies right after that ship nothing covers
the claimant's copy and the claim needs `--force`. A merge rule that takes two
copies of logged rows as no divergence completes such a claim at once, but in
1529 the claimant's gate then meets its own predecessor-epoch backup tail rows
the log already carries, before they are trimmed (`tail_done`): open, with the
dead-holder test, for a follow-up. The merge skips every copy the log carries, whichever it keeps,
so nothing is re-shipped or lost; only the claim waits (pinned by
`a_hole_and_a_logged_copy_at_one_seq_only_delay_the_claim`).

A drop's effect waits for its record to be archived, one
archive round trip after an operator command, bounded by the existing
`drop_held_await`. The one residual: a dropper that dies after the record
shipped and before it applied the drop leaves no conflict copy and no
`Refused` row for the seed's rid (the lost write's surviving bytes are not
preserved as an artifact; the seed's rows are retired, so nothing lands); the
requester's retry by rid executes afresh from its own bytes, which is the better
artifact when it exists. A redone row told in doubt (a parked Archive or Group
answer whose settle window ended) lands when the operator's drop releases it,
as a queued replay lands when the drain runs it: the sim's late-landing check
exempts it past the log head at the apply (`redone_rids`; a redone row without
a rid is in `redone` only), and a client that retried under a new rid gets two
effects, as with a replay. A kept in-doubt create keeps its inode allocated
(`needs_lost_content` leaves it redone): a requester's retry under a new rid
allocates afresh. What the drop cannot avoid undoing and may have been
acknowledged (a seed's own acknowledged write; an operation that needs its
bytes) is listed (`acked_lost`), warned of per rid and counted
(`status.held.acked_lost_total`); the sim fails any acknowledged namespace op in
what a drop rolled back (`drop_rolled_back_independent_acked`, no excuse by
inode) and any acknowledged rolled-back rid the drop did not list
(`drop_acked_loss_invisible`).

**Rejected**: removing `named.shared` from the planner alone (the captured
before-images re-enter the same keys); treating a seed that changes the mode
as exclusive on it (`WriteManifest` carries no mode); shipping part B's redo
with part A (the oracle gate it needs does not converge).

**May revert**: no. `flex-crash+durability` seeds 26, 283, 860, 1258 and 1751
pin part A. Part B is pinned by `drop-held-chain-backed` seeds 1714, 1529 and
1818 and by the five seeds above under the strict gate; drop contiguity by
`far-root-writes+lost-chunk` 557 and 1005, `-paused` 464 and 1822, `-cross`
1333 and 1523 and `far-placement+lost-chunk` 96, 829, 956, 1469, 1778, 1910,
1932, 1943 and 1988 (`a_drop_fills_the_stream_indices_it_rolls_back`); a
stream holder's drop by `far-placement+lost-chunk` 326
(`a_stream_holder_drops_its_own_streams_held_rows`); D3's release rule by
`drop-held-chain-backed+commit` 4, 7, 16 and 31
(`regression_an_answer_a_decided_drop_names_waits_for_the_apply`,
`a_group_ack_does_not_release_an_answer_a_decided_drop_names`,
`a_stream_holders_plan_holds_its_clients_answer_through_the_deadline`).

See: `crates/meta/src/store/held.rs` (`conflicts`, `drop_held_knowing`),
`crates/meta/src/store/spec.rs` (`MergeEntry`, `local_before_images_from`),
[write-path hygiene](../reference/features/write-path-hygiene.md).

## ADR-60: A claim of the lease by a non-stealable holder is its release, and ends its stream after the stream's rows

**Status**: built as plan 46 M1.3 steps 12 and 6 (the spec: the 2026-11-13
remaining-steps spec, §1 and §4). The claim = release rule is the maintainer's
decision of 2026-11-06 (plan 46 M1.0 C11); this record fixes how it is
carried out in the log and adds what the idle release and the suspension
inhibitor do with ADR-55 Q5 and plan 46 §5.4.

**Context**: a sticky or designated holder that claims the root lease ends its
own generation at what it assigned, but wrote no row of its own: the log showed
a non-stealable stream ended with no release, and the sim excused it as "the
holder's own claim". The end (`DelegateNodeEnded`) is a keyless root row, so
when a row of the stream is held back from shipping (a chunk it names is lost
or pending) or the stream holds a decided drop whose record the log lacks
([ADR-59](#adr-59-a-directorys-merged-attributes-order-nothing-part-a), D1: a
generation that ends without the record cancels the drop), the end could ship
ahead of rows it covers.

**Decision**:

- The claim journals `StreamReleased { node, gen, through }` as the stream's
  next row (`Core::claim_releases`), through the same rule as every row of the
  stream; the end the root journals cuts at that row. The claim ends the
  stream; it does not convert it into a root-own stream and keep the grant
  (that would reverse C11 and ADR-55's restart rule: the root gets the subtree
  again by ADR-55 placement if it still dominates it).
- No row is journaled when the takeover gate replayed the stream's own rows by
  rid (the row would precede root rows the log lacks; counted in
  `claim_own_rows_halted_non_stealable`, which the sim fails), when the stream
  is not installed, when a release row is in the journal already, or when the
  stream cannot release by a row (a lost dependency; counted in
  `claim_release_rowless`). Rows the tenure has not committed are no reason for
  no row (`release_subtrees` goes rowless above its cap to protect a capped cut
  and the L2b seal; the claim's end caps nothing, its cut is the release row).
- **The gate-fence exemption.** A claim through a stranding takeover gate (a
  self-sealed holder re-claiming its own lease, `reappend_own_delegate_rows`)
  finds its generation marked ended at the gate and its rows re-appended as
  unshipped holder appends. The fence of `Meta::begin_local` (da4124cf, "the
  gate's ended generation executes nothing") refuses any delegate write of such
  a generation; the release row alone passes it: `Meta::delegate_release`
  journals through `PendingDelegate::set_release` and refuses every record that
  is not `StreamReleased` / `SubtreeReleased` (`MetaError::Invalid`, nothing
  written). `delegate_execute`, `delegate_refusal` and every other path stay
  fenced. Why a release-only row past the fence cannot do harm: (1) it executes
  no op, carries no rid and touches no namespace key, so nothing runs ahead of
  the gate's replay by rid, which is unchanged (exactly-once); (2) it is the
  stream's next row (`idx` assigned in `finish_local` as for any row) and the
  ship plan orders a stream's rows by index as an exclusive key (`held.rs`
  `Walk::step`), so it ships only after every lower row, held rows included,
  and no later row of any stream is shipped ahead of a held one because of it;
  (3) the end's cut is that row, which the log reaches when the held rows ship
  or a `DropHeld` fills them (causal cut and acked-at-or-below-cut unchanged);
  (4) it hands no lock or grant to a third node: the claimant is root and
  holder, and the stream is `stopped` from the row on. Without it the claim's
  end was rowless (seed 226 of `far-root-writes+lost-chunk-late`). The
  exemption is in the type: `set_release` checks the records and the flag is
  private. A routing note for (1): the row's local apply drops `by_dir` for the
  claimant's own stream, so routing changes at the journal, not at the log. A
  release row the log does not carry yet when the next takeover gate strands
  (the claimant died inside its wait) goes back verbatim with the other own
  rows (`reappend_own_rows_tx`: it has no rid, so it is not halted for want of
  an outcome). `Meta::delegate_release`'s other caller, `release_subtrees`,
  never reaches the exemption on a gate-ended generation: `stopped` is set from
  `deleg_ended_at_gate` both at the strand event and at install, and a stopped
  stream is released rowless there.
- The end waits (`Core::claim_end`, re-checked on every event and on the
  holder's release timer) while the stream holds a pending drop or one of its
  rows is held back from shipping (`journal_held_back`), at most
  `drop_held_await`. When the bound runs out the end proceeds as before and
  `claim_end_unordered` counts it: a lost chunk's row that nothing resolves is
  an operator's `repair drop-held`, not a reason to keep the subtree blocked.
- From its release row on the claimed stream is stopped (the holder executes
  nothing in it, its parked ops go back to the ordinary route), and the
  placement does not grow it: `delegate_dir` refuses to grow the root's own
  stream while it is released, stopped, partially released (transient) or its
  claim's end waits (`far-placement-release` seeds 200 and 975 were ops held for
  good in a grown, stopped stream; DESIGN rule 5). A ship plan that cannot be
  read is a wait. The wait that runs out ahead of held-back rows is counted
  (`claim_end_rows_outrun`; sound: the cut is bookkeeping, the release row
  cannot overtake a held row of its stream, and main ends there too); one that
  runs out ahead of a pending drop is a sim violation (ADR-59 D1 would cancel
  the drop). No knob skips the wait, so the sim has no negative control for it.
- The sim no longer excuses an end by the holder's claim
  (`sticky_ends_only_by_holder_or_operator`); the knob `claim_ends_silently` is
  the old behaviour as a negative control.
- A claimed stream's end that runs out leaves the holder state until its
  release row ships: the end of the wait journals the end, and the state stays
  while the row is in the journal and not in the log (ADR-55, restart and
  claim; `Core::release_row_unshipped`). The bound itself is unchanged.
- **The idle release** lives in the core (`Core::idle_release_progress`), not
  an engine module: the engine has no idle state the core lacks. A held sticky
  subtree whose holder's own ops have not touched it for
  `CONSTELLATION_STICKY_IDLE_RELEASE_MS` (60 s, `0` disables) is released by the
  holder's own command, with step 5's drain and row; the idle test is ADR-56's
  H-I5 (no parked own op, none the fast path admitted, the time counted from the
  last own op; a subtree never touched starts its clock at the first look; reads
  are no activity). It covers the root's own streams (ADR-55 Q5, "until they go
  idle"). The oracle is unchanged: the release is the holder's.
- **The suspension inhibitor**: the Linux node takes a logind delay inhibitor
  when a system bus answers and holds it until every lifecycle subscriber
  reports the `Suspending` it was given applied (`LifecycleSource::applied`),
  within the delay logind allows.
- `constellation release [FS] [--dirs ..] [--wait]` (`sticky.release`) is the
  operator's form; `--wait` returns once the root's acknowledgement covers the
  row, and fails with the reason ("drop pending" among them) at the core's
  bound.

**Rejected**: converting a claimant's far sticky stream into a root-own stream
and keeping the grant; an engine `sticky.rs` with its own idle tracker (a second
idle rule, a second drain); folding an abandon into the leave of a dead sticky
holder (step 14: the refusal names `repair abandon`).

**May revert**: the wait bound can shrink to zero (the end then proceeds at
once, as before), and the idle release is off with `CONSTELLATION_STICKY_IDLE_RELEASE_MS=0`.

See: `crates/authority/src/core/delegate.rs` (`claim_releases`, `claim_end`,
`idle_release_progress`), `crates/platform/src/linux_logind.rs`,
`crates/cli/src/main.rs` (`release_command`),
[delegations](../reference/features/delegations.md).

## ADR-61: A node leaves the roster only after the log has ended every grant it holds

**Status**: built as plan 46 M1.3 step 14 (the spec: the 2026-11-13
remaining-steps spec, §2). "Leave ends grants first" is the maintainer's
decision of 2026-11-06 (plan 46 M1.0 review, SHOULD-2); M1.2 step 11 built it
for placed grants and this record extends it to the non-stealable kinds and
fixes where it was short.

**Context**: the roster-only singleton test ([ADR-50](#adr-50-a-root-answers-alone-only-when-one-roster-object-lists-no-write-eligible-peer))
counts a generation of another node that has not ended
(`Core::singleton_now`), whatever the roster says (since ADR-50 and plan 46
M1.3 step 14, a node off the roster is still counted while the log lists a live
generation of it). What the invariant protects is the subtree that a live
generation of a node that is gone keeps: a sticky or designated stream has no
expiry and is no one's to steal, so the subtree is unavailable until `repair
abandon --node N --force`, and the root stays non-singleton for good. It is
also the guard should that count ever be narrowed to the roster. The model's
property is `no_live_grant_off_roster` (`Leave` is enabled only once the root's
`DelegateNodeEnded` shows).

**Decision**:

- **A holder's own leave** (`Control::ReleaseGrants`) releases every stream and
  is answered when the root has acknowledged the release row **and the log has
  ended the stream** (its table keeps a released stream, with no subtree, until
  the root's `DelegateNodeEnded` reaches it). Answering at the acknowledgement
  left the root's generation live for the readers' recall or the root's journal
  after the node was retired (sim `sticky-leave` seed 71, the first run of the
  new oracle on main).
- **The root acknowledges a leaving node's note only when it lists no live
  generation of the node**, and recalls the ones it lists (`RecallCause::Leave`;
  the node releases a stream it never installed by a rowless release, the root
  ends it). A grant journaled before the root had the note reaches the node's
  table after the node answered its leave, so the node would be retired with a
  live grant (`sticky-leave` with the idle release on, an operator's regrant
  racing the leave, seeds 209 and 292 of the first run); the node sends the note
  again until it is acknowledged.
- The recall on a leave note has its own cause, `RecallCause::LeaveNote`, and
  counter (`deleg_leave_note_recalls`): a delayed note of a leave that was
  aborted reaches the root too and recalls what the node installed; it is
  neither an operator's act nor another cause.
- **An admin leave** (`Control::EndGrantsOf`) of a node holding a non-stealable
  grant it has not been heard on within `abandon_heard_window` is refused at
  once: `node N holds a sticky grant on <dirs>; run repair abandon --node N
  first`. A sticky or designated generation has no expiry (`arm_gen_expiry`
  arms none), so waiting would end at the leave's deadline with "run the leave
  again". A holder heard lately may be alive: it is recalled, and releases. The
  leave does not fold an abandon into itself (the abandon's `--force` is the
  operator's word that the node is down). A leave that runs out of time with a
  non-stealable stream of the node still live says the same.
- **A dead root** (the lease holder as this node read it) is never retired by a
  node that is not the root. Since ADR-55 a root holds its own sticky streams,
  a dead root's stay live in the log, and a follower's table can be behind it
  (a paused follower answered "holds no delegation of its own" and retired a
  root that held one). The follower refuses (naming the abandon when its table
  lists a sticky stream of the root, else saying no node has taken over, and
  that a released lease is taken by a write on any node); the
  operator runs the leave on the root that takes over, whose generations are
  the log's, and again if it is refused. The sim's `sticky-leave-root`
  asks any node when none holds the lease. When the dead root carries a
  frozen continuation epoch (ADR-22) no node can take over, because the
  members publish no promise while it is open. A member of that epoch then
  fences the root with `leave --node-id`: its leases are fenced (no
  tombstone), the member leaves the epoch, and the leave answers that the
  node is fenced and not retired yet. The operator retires it on the root
  that takes over, as above. Consequence: two commands, and the node stays
  on the roster, fenced, until the second. The core is unchanged.
- The recall an admin leave starts is `RecallCause::Leave`, an operator's action
  of the standing of `undelegate`: `sticky_ends_only_by_holder_or_operator`
  allows it (the one oracle relaxation of the step).
- `LeaveError::LiveDesignation` is `LeaveError::LiveGrant { node_id, kind,
  dirs }`. The core's refusal of a sticky grant reaches the operator as its own
  text.
- **A self-leave under a pending drop can abort at its deadline.** A pending
  drop holds every release of its stream until its record is in the log
  ([ADR-59](#adr-59-a-directorys-merged-attributes-order-nothing-part-a) part
  B), so the holder's release, and with it the leave, waits; at `leave_wait`
  the leave aborts (`leave_self_abort`), the node takes grants again and tells
  the root. That is the intended behaviour: load may cost a leave its
  latency, never integrity. The operator runs the leave again.
- **The leave is a log row** (`NodeLeaving`, WP6.3). A root marks a leaving
  node by journaling it and acknowledges the note only once the row is
  durable; every un-mark (the node's take-back, the lapse, the node's return
  under a new incarnation, an operator's failed leave, a root's own aborted
  leave) is a `leaving: false` row; every root, a successor included, refuses grants to a node the
  row lists. A holder with no root to tell takes a released lease itself
  (never a live one, never in an epoch) and answers as root once its own row is
  durable. Why a row: a mark in a root's memory dies with its tenure. A root
  acknowledged a leave note from memory, idled the lease away, and the
  successor (the sim's sticky idle driver, production placement) granted the
  node a sticky subtree that the node was retired with: `no_live_grant_off_roster`
  on `sticky-s4-leave` (15 of 2,000 seeds with the idle release on) and
  `sticky-leave` (1). No acknowledged write was lost and two holders never
  existed (a leaving node installs no grant); the cost is availability of the
  subtree and the root's singleton count, an integrity-latent defect. Only the
  node's own take-back ends the request it is for (it writes `false(R)` with
  the request itself and raises the take-back floor, so a delayed note of `R` is
  stale for good). The lapse and the incarnation return are not the node's
  word: they raise nothing and write a `false` row below every request the leave
  can still send (the lapse: the node's own take-back floor, 0 if none, capped
  below the mark's request, which is the highest seen and may be a release
  note's, above the note's own). The incarnation return is the other kind: it
  ends the leave of a dead incarnation, and writes `false(mark.req)` itself,
  so a delayed note of that incarnation stays stale and marks nothing, while
  every request of the new incarnation is above it. The lapse writes below
  every request because the leaving node sends the same
  request with every note, and a note found stale marks nothing, so the node
  would stay un-marked for the rest of its leave while counting it told (the sim's retire delay is shorter than the lapse and does
  not see it; `AUTHORITY_SIM_LEAVE_SUSPEND_MS` does). A node's own row, as a
  root running its own leave, carries an `op_id()` like a note, never the
  driver's control id (those start at `1 << 48`, above every request of an
  incarnation: a row taken back at one made every later note of the node
  stale on every other root). A leaving node forgets that its leave is told
  when its own lag is seen, so it counts it told again only on the ack of a
  root that has the mark durable; the note it sends again carries a new
  request, so an ack of the old note queued before the node was suspended
  matches nothing. The node's own note that came under an
  operator's mark is kept, and the mark falls back to it when the operator's
  leave fails. A root's abort whose take-back row did not journal keeps it
  and journals it again at its next look. The lapse reads the log's rows for a
  sender it has no mark of at most once per resend interval. A note that marks nothing
  is refused, not acknowledged, and the lapse clocks restart when the root's own
  lag ends or it is usable again: its deaf time is not the leaver's silence. An
  incarnation return un-marks only a mark or row of an earlier incarnation. The
  lapse of a mark is a message: a node heard, with no leaving note, a whole
  `leave_note_lapse` window after its last note (or after the tenure first saw
  its row) is not leaving and its row is taken back. A suspended node's
  self-leave, or one during a continuation epoch, takes no lease: it fails at
  its deadline with "run the leave again". The `NodeLeaving { true }` row of a
  node that retired stays in the log for good. The sim's knob
  `AUTHORITY_SIM_RETIRE_DELAY_MS` keeps the node up after its leave, so a
  successor can grant in the window the row closes; the pin
  `a_delayed_retirement_does_not_outlive_a_successors_grant` fails without it.
  This supersedes the "lease released: answered without a root" shortcut of
  plan 46 M1.2's harness triage (see PROGRESS.md).
- **The sim** drives leaves (`FaultKind::LeaveNode`; configurations
  `sticky-leave`, `sticky-leave-admin`, `sticky-leave-root`,
  `sticky-leave-root-self`: a root's own leave while it holds its own sticky
  stream) and judges
  `no_live_grant_off_roster` at each retirement against the root's generations
  and at the end of the run against the generations the root lists (as the singleton test counts them, empty streams included); the knob `leave_keeps_grants`
  (`AUTHORITY_SIM_LEAVE_KEEPS_GRANTS=1`) retires without ending grants and must
  fail it. The harness scenario is `sticky-leave`.

The sim dates the abandon the leave driver runs (as `AbandonNode` does), and
its end-of-run allowance for acknowledged rids the log never completed is
tightened for every abandon configuration. A rid is excused only when its
judged answer is `Final` (the holder's own disk) or `Group`, for a row
`(g, idx)` of a generation the log shows `GroupAbandoned`, with `idx` above
the cut of its `DelegateNodeEnded`; and, for `Group`, only when the operator's
abandon found every node of the group (the delegate, or a delegate whose
generation is stopped, and each strict member the root listed) gone. The
delegations reference says it: "every row the delegate answered through the
group and the root never appended is lost" and "rows only that group held are
lost". The group is read at the abandon, from the root's current listing, not
from each row's own configuration: a deviation, sound while the operator
forces only after confirming those nodes down. The session checks (`read_your_writes`, `monotonic_reads`) exempt the
same rids and no others.

One more I2 (c) allowance follows the abandon (decided by the maintainer on
2026-11-15, seed 1667 of `delegated-backup-and-delegate-die-abandon`). An op
that was still in a dead requester's S3 inbox when the abandon cut its row off
runs afterwards, by rid, as a new row of the root (origins `(0, 0)`); the log
then completes a rid whose answer named a row of the abandoned generation, and
the identity check cannot match. The `Group` answer of that abandoned row (the
rid and its origin; another answer of the same rid is not covered) is not
counted as `non_verbatim` but in `Report::i2c_abandon_rerun` (the
`SWEEP-ORACLES` and `SWEEP-ORACLE-TOTALS` lines print it as
`i2c-abandon-rerun`) when all of these hold: its answer is excused by the
abandon as above (`Group` class with every node of the group confirmed gone,
`g` abandoned, `idx` above the cut); the log completes it in a segment after
the one holding `GroupAbandoned` of `g`; that segment's origins are only
`(0, 0)`; and no client ever saw the rid return. A row at or below the cut, a
group not confirmed gone, a completion before the abandon, a delegate origin
in the completing segment and a returned rid each still count as I2 (c).

**A root's own leave** (`ReleaseGrants` on the root, holding its own sticky
stream, ADR-55; sim `sticky-leave-root-self`, 1,352 of 2,000 seeds failed
before this, 1,339 with the idle release on, most aborted at their deadline): the release row of its last own live generation
ends that generation inline, in the step of the batch that carries it, before
the root's inline acknowledgement of the batch reaches the holder side. The
holder side read its root as nobody then (`Core::holder_root` named this node
only while an own stream was live), started a new round, and dropped the
acknowledgement as stale; the release was never acknowledged and the leave
waited for it. `holder_root` names the node also while the release of one of
its own streams is unacknowledged and it holds the lease. A second cause had
the same effect: back from a suspend, the root refused its own batch for a
moment (not usable), and its own rows, the release row among them, shipped in
its segments before the batch went again; a row that left the journal is never
streamed, so the root's cursor stayed below the release row and the generation
stayed live. The root's own rows are in its journal, so its append of them is
bookkeeping: once the release row has shipped and the root is usable, it
appends them as the batch would have (`root_own_rows_caught_up`): the lock
grants the release handed back are installed again first (the root's table is
the holder's, so they are nowhere else, and the generation is inside its
window), then the cursor, the release and the end, and what a batch's append
does after (grants taken back from the handoff, answers waiting on the log,
parked executions). It waits while a row between the cursor and the release
row is still in the journal (held back from shipping). Nothing is acknowledged earlier than before: the
release still completes only once its row has shipped (`own_release_progress`),
the end cuts at the release row, which the log carries, and the leave still
waits for every own generation to end. A third: a root that held no own stream
answered its leave at once, and while it flushed the placement granted it one,
a live generation of a node retired next (seed 853). A leaving root grants
itself nothing, as no root grants a leaving node anything: no own grant, no
placement of its own, and no handover asked for itself. Main before step 14 had the same gap (the core test
`a_roots_own_leave_ends_its_own_sticky_stream_and_is_answered` fails on
afc9b5f1); it had no driver for the sim's form.

**Takeover seeding** (the supervisor's decision of 2026-11-15): a root that
has just taken over has heard nothing of the holders of the generations it
inherited, and its links' `last_seen` may not either. Read as gone, a live
sticky holder's admin leave was refused naming `repair abandon`, and an
abandon without `--force` accepted it, losing the acknowledged rows of a
live holder. A generation the root inherited (`GenState::inherited`) counts
its delegate and its strict members as heard at the inheritance
(`GenState::granted`: the takeover, or the later sync that found it), so a
live holder counts as heard for at least `abandon_heard_window` from the
takeover: the abandon refuses without `--force` (saying the root took the
generation over and has not heard from the node since) and the admin leave
recalls the holder. Only the discriminator reads it (`deleg_group_heard_lately`,
`gone_non_stealable_dirs_of`); the status shows what the root heard. A previous
root of the generation is not seeded (the seal's own rule covers it). The cost:
an operator who knows a holder is down abandons with `--force` in that window,
or waits it out.

**Rejected**: an admin leave that abandons the dead holder itself (the
abandon's word that the node is down is the operator's); answering the
holder's own leave at its release row's acknowledgement.

**May revert**: the end-of-log wait of the self-leave can go back to the
acknowledgement alone; the roster-only singleton test then reads a peer's
generation as no peer for the readers' recall.

See: `crates/authority/src/core/delegate.rs` (`on_control_end_grants_of`,
`leave_waits_progress`), `crates/engine/src/leave.rs`,
`crates/model/src/node_stream.rs` (`no_live_grant_off_roster`),
[delegations](../reference/features/delegations.md).

## ADR-62: The history oracle takes an `EROFS` answer as a step with no effect

**Status**: decided by the maintainer on 2026-11-15.

**Context**: the simulation's history oracle has two checkers of one client
history: the exact, log-witnessed check, which skips a call answered `EROFS`
(`NsRet::Erofs`: a frozen or lease-less epoch's refusal before the op ran, or
a refusal journaled for good), and the generic tester (Stateright's
`LinearizabilityTester` and the memoized search, on histories of at most 80
events), whose sequential spec (`NsSpec`) never answers `EROFS`. Since the sim
client stopped resending a refused rid (its retry is a new op under a fresh
rid, as the engine's) and returns the refused call `EROFS`, every short history
with such a return failed the generic tester: 267 of 2,000 seeds of
`locks-blips-tight-single`, a lone node that reboots inside an S3 cut and
refuses writes until it holds the lease again. The product's answers are the
same as before plan 46 M1.2, and no refused rid is in the log.

**Decision** (the maintainer's, 2026-11-15): in the generic tester, a call
answered `EROFS` is a valid step in any state and changes nothing
(`NsSpec::is_valid_step`). This is the witnessed check's rule. It is no
looser than the model before the client change, where the refused call stayed
open under its rid and could still take effect: now it may take none. A refused
rid that ran anyway leaves an effect that no step explains, and the history
fails (the negative control
`an_erofs_return_is_a_step_with_no_effect_and_its_effect_fails`).
`locks-blips-tight-single` joins the zero-violation ratchet with its seeds
0..99 measurement as the ceilings, no margin, and seeds 9 and 11 are pinned
(`a_lone_nodes_erofs_after_its_reboot_linearizes`).

**Rejected**: keeping the refused call unreturned (an in-doubt op on the
thread that invokes the retry: not a valid concurrent history); answering it
with a spec state (`EROFS` is the epoch's or the table's, never the
namespace's).

See: `crates/authority/tests/sim/history.rs` (`NsSpec::is_valid_step`),
`crates/authority/tests/sim/run.rs` (the client's `EROFS` branch),
[TESTING](../how-to-guides/development/TESTING.md), "The checker design".

## ADR-63: Direct streams carry no per-message signature

**Status**: decided by the maintainer on 2026-11-18, after a security review.

**Context**: every direct P2P request and reply was a `Signed` envelope: an
Ed25519 signature on each message, verified by the peer (about 100 us of a
~275 us backup round trip and ~30% of the daemons' worker CPU). On a direct
stream the signature proved nothing the connection did not: QUIC with TLS 1.3
raw public keys gives `conn.remote_id()`, the peer's Ed25519 key proved in the
handshake, and the code already required the signer to equal it. Nothing
consumed a stream signature but the direct peer (a forwarded message is
re-signed by its forwarder, nothing persists the envelope, no payload carries
a proof), and the envelope had no nonce or channel binding, so replay never
depended on it.

**Decision**: on the direct ALPN, a frame is a 4-byte length and the postcard
`Payload`, with no author and no signature (`write_payload` / `read_payload`):
`request`, `request_liveness`, the pool's ping probe, the log stream
(`LogSubscribe`, `LogFrame`, `LogEnd`), `ChunkRequest` / `ChunkResponse`, and
every reply `handle_stream` writes. Gossip keeps `Signed`: other peers forward
it, so the transport peer is not its author.
- **Identity.** The connection's key is the author of its frames. The server
  keeps `claimed_node_id` against the node enrolled under that key, so a peer
  still cannot act for another node. The client asserts
  `conn.remote_id() == expect` where it used to check the reply's author; the
  dialed id is pinned by the handshake, so a dial whose id does not match its
  address fails.
- **Revocation.** `handle_conn` re-checks the allowlist on every stream and
  closes a connection whose key left it (one set lookup), again once the
  stream holds a permit, and `serve_log_stream` checks before every log frame
  and resets the stream on a miss. Before, a removed key kept its open
  connections served for anything that named no node (`Ping`, `ChunkRequest`,
  `SegmentPublished`). Re-checking beat closing tracked connections in
  `set_allowed`: not every connection is tracked (the liveness lane's are not).
  The guarantee is "re-checked on every stream and every log frame", not "no
  window": a handler already running finishes. A registry scan that did not
  read every record only adds keys (`refresh_registry_scan`); a failed GET is
  not a revocation, and only a complete scan removes a key.
- **Never 0-RTT.** 0-RTT early data is replayable, and an unsigned frame would
  be replayable bare. iroh's TLS config enables early data and has no switch to
  turn it off, so this is enforced in constellation: nothing calls
  `into_0rtt`, and a clippy `disallowed-methods` entry (`clippy.toml`) fails the
  build if something does. A peer that sent early data anyway would only replay
  itself, and session tickets are single-use.
- **Two decoders.** The stream and gossip decoders stay distinct: gossip
  refuses a bare `Payload`, with no "try one, fall back to the other".
- **ALPN** `constellation/4`; `/3` joins `OLDER_ALPNS` and is refused by name.
  Mixed-version clusters are not supported (no compatibility shim).
- **Known and out of scope.** `EpochActivate` is not bound to its proposer,
  on gossip or on a stream; recorded as an open item in PROGRESS.
- **Latency note.** A forward from the root waits for the root's next ship round
  (its deps carry its whole journal). A forward that the delegate parks behind
  unshipped root rows (`send_forward`: `deps.pending` set and a journal position at
  the ship epoch) asks for that round at once (`Core::ship_wanted_now`): the
  driver delivers its zero-wait `Poll` straight onto its channel, not through the
  timer wheel's millisecond tick. Every other nudge keeps the wheel. The immediate
  round is limited to these forwards because a round started at once for every
  nudge ran the root's segment build ahead of the op's own backup acknowledgement
  and reply (topology 3 delegate ops, topology 2 forwards, topology 3 forward
  write). Scheduling only: the rows shipped, their order and the one-round-in-
  flight-plus-one rule are unchanged (vfix, 2026-11-24).

**Rejected**: a faster signature backend (about 25-45 us, keeps the cost);
a per-connection MAC (about 95 us saved, proves nothing the QUIC AEAD does
not); verifying only what is later relayed or stored (nothing on a stream is,
so it reduces to this decision).

See: `crates/net/src/message.rs` (`write_payload`, `read_payload`),
`crates/net/src/peers.rs` (`handle_conn`, `handle_stream`),
[p2p-relays](../reference/features/p2p-relays.md), "Trust model", and
[security-audit-2026-09](../security-audit-2026-09.md).

## ADR-65: A journal read error is never "drained"

**Status**: decided on 2026-11-19, from a review of every emptiness test of the journal.

**Context**: the question "is the journal empty?" gates the release of the
lease, a handoff, a forward and a publish. Seven sites answered a read error
(EIO, a checksum, `Poisoned` after a failed flush) as "empty" (`unwrap_or(true)`,
`unwrap_or(0)`): the release CAS's guard, `round_release` (the epoch flush
release and the idle release), `release_after_recalls`, the handoff decline,
three client forwards and `publish_now`. A transient error on rows
`take_journal` had skipped (deferred or held) or that landed after the ship
released the lease over acknowledged, unshipped rows: the loss `flex-tight`
seed 485 recorded (I1/I5). A persistent error already failed closed, because
`take_journal` fails.

**Decision**: a read error is the answer that blocks. At a decision that gives
the lease away or lets an op or a snapshot pass, `Err` takes the path of
"rows remain": the release guard fails the CAS without sending it (reported as
a conflict, never as a release in doubt, so a failed re-read keeps the lease),
the handoff decline fails, a round that meets it releases nothing (no release,
no `EpochFlushed`, no handoff pause, no nudge) and ends as any round that had
nothing to release, so its waiters and barriers are not failed by it, a forward
takes the lease path, `publish_now` fails ("reading the journal"). The reads
of the node's own generations (`journal_own_gens`) fail closed too: the
takeover gate stays closed and retries, the ADR-55 keep of the holder state
stays, the restart's own-end remnants are retried. Counted
(`Stats::journal_read_errors`) and warned: the core's reads (`journal_drained`,
the takeover gate's strand, `check_own_release_shipped`, the delegation sync's
remnants). Warned only: the driver's guard (it has no `Stats`). Neither
counted nor warned: the forwards in `core/client.rs` and `publish_now`, which
only return or act on the error. Callers that only report a count keep their
meaning.

**Consequence**: a persistent fault keeps the holder renewing a lease it can
no longer release or hand off. The end state (surface the fault, stop renewing
after a bound so the successor's TTL gate strands the rows and replays them)
needs its own decision and is an open item in PROGRESS.

See: `Core::journal_drained` (`crates/authority/src/core/jobs.rs`),
`release_guard` (`crates/engine/src/authority_driver.rs`),
`Meta::fail_journal_emptiness_reads_for_tests`.

## ADR-64: A release cuts first: the holder's stop is a stream row, and settles are answered there

**Status**: built as plan 46 M1.3 step 15b (S4). Amends ADR-60 (the re-append
takes the cut row), ADR-42 and ADR-44 (a shippable takeover gate answers a
settle on cut keys) and ADR-46 (a restarted holder's cut is re-driven, and its
release waits for the quarantine). The maintainer's decisions of 2026-11-18:
RC-1 (a), the rowless remainder stays held, and RC-2, the gate answers.

**Context**: S4 is a settle that the root cannot answer because the delegate
that held its keys has not yet said where its stream stops. A holder that must
recall read delegations before it releases (the root granted reads under its
subtrees) held its release note back until the recalls were done. The hold was
unbounded when releases merged into one, stretched by a suspend of the holder,
and D11 (the settle cap against the hold) is a check of the configuration, not
a bound the daemon enforces. A settle on the subtree meanwhile waited past its
cap and the client saw an unsettled `EIO`: the plan's D-3. The plan's first
design was a `DelegCut` message ahead of the note; a message is not ordered
with the stream's rows, which is how the root learns what the holder
executed, so the cut is a row.

**Decision**:

- **The record.** `ReleaseCut { node, gen, dirs, at }` is a row of the
  delegate's own stream. The delegation table marks the subtrees cut (a
  replicated mark, persisted with the table row; it changes no other view and
  is cleared by the release row, the stream's release or end, or a regrant).
- **The holder's view.** `Meta::delegate_cut` journals the row as the stream's
  next transaction and writes a node-local key in the same transaction. The
  holder's `delegation_table` is the fold less its own cut subtrees: it stops
  resolving, granting and executing there from the commit. The raw fold has a
  distinct name and two callers. The store fence refuses an execution that
  touches a cut subtree (counted `deleg_exec_in_cut`, which the sim fails).
- **Who answers what.** A holder whose release must wait for read delegations
  journals the cut at once, hands its lock grants back into a pending cut and
  parks on the recalls. The cut ships under the ordinary stream rule: nothing
  in the stream is held for the reads. The root answers a settle on keys under
  a cut as soon as the cut row is appended (from what it holds, the dedup else
  `Refused ABANDONED`), not when the release row is. It sends no settle to the
  stopped holder, and its own client's settle is answered the same way. A
  settle parked on the generation's recall is woken by the cut row, from a
  stream batch or from a segment a successor root applies.
- **R5b, the requester wakes at the cut (round 7).** A requester's own settle
  that waits out a retry (a backoff, or a forward to the stopped holder) is
  routed again at once when it applies a segment carrying a `ReleaseCut` row
  over its keys (`Core::settles_cut_seen`, from the foreign-segment apply,
  beside the successor root's `root_cut_seen`). R5 changed only where the next
  retry went, not when: the retry came a backoff later, after the root's idle
  release and the successor's takeover had closed the window the cut opened.
  A settle is the rid's own question, answered by dedup, so asking early is
  what its retries do anyway. Counted `settles_woken_at_cut`.
- **The stream's round follows the root's link (round 7).** A delegate starts
  a new stream round (clearing the batch in flight, the back-off its failed
  batches raised, and the root's old acknowledgements, and streaming from the
  log cursor) when the root's node changes, as before, and now also when the
  link to the same root comes back up after a spell down
  (`Core::deleg_on_peers`, from `Event::Peers`). A root that reboots as the
  same node, with the same lease holder, was no new root to the sync, and the
  back-off the outage raised (up to 2 s) carried past its return: a cut row
  sent while it was away waited it out. The link is the signal the code has
  for "seen back": the lease epoch of a takeover of its own lease is not
  distinct, and the takeover marker arrives only after the root is serving.
  Rows are deduplicated by cursor and rid at the root, as after a failover.
- **The root tells its delegate to stream (round 8).** A root that takes a
  generation on from a predecessor (its sync inherits it, and the gate or the
  usable root takes the delegate's stream) sends the delegate one
  `PeerMsg::DelegateStreamResume { gen }` (one way; `Core::on_delegate_stream_resume`).
  The delegate, if the sender is its root and the generation is its own, starts
  a new stream round at once (the round 7 path: the batch in flight dropped,
  the back-off and the refusal back-off cleared, streaming from the log
  cursor), and takes the message as the evidence of the root's link. Before,
  a restarted root refused the delegate's batches (the cut row among them)
  until it held its lease and the generation, and the delegate then waited out
  the refusal back-off (four stream ticks) or, with its peers view still
  showing the root down, sent nothing until its next peers tick. It is a new
  wire variant (`Payload::DelegateStreamResume`, appended); a plain addition,
  with no compatibility shim (the project needs none). Not
  `DelegateStreamAck`: the restarted root does not know the delegate's stream
  round, and an acknowledgement outside its round is stale. Counted
  `deleg_stream_resumes_sent` (at most one per generation taken on,
  `deleg_inherited`), `deleg_stream_resumes`, `deleg_stream_resumes_stale`.
- **R5b completed (round 8).** Three gaps of the requester's wake at the cut
  (`sticky-s4-root-restart`): (a) the settle's phase: it also wakes a settle in
  `AcquireRetry` (its forwards ran out on the restarted root's `Busy`, the
  acquisition was refused, and the acquire back-off, up to a second, ran past
  its deadline) and one in `WaitingLease`; (b) the cut row and the release row
  of the subtree arrive in one segment, the release clears the cut mark in the
  apply, and a check made after it found nothing at the cut: the waiting
  settles whose keys are at the cut, or delegated to a generation among the
  segment's `ReleaseCut` rows, are noted before the apply
  (`Core::settles_waiting_cut`); (c) the route: the requester's peers view
  still called the returned root's link down (its outage record stands until
  the next peers tick), so the woken settle went to a lease read and a
  back-off. The root whose segment carried the cut is reachable for that one
  forward when the lease names it (`settle_route_to`'s `alive`); every earlier
  branch of the route is unchanged, and a forward to a node that is in fact
  cut off fails or times out into the retry as any forward does. Counted
  `settles_woken_at_cut_phase`, `settles_woken_at_cut_released`,
  `settles_cut_forwarded_alive`. No timer, window, ceiling, tag or oracle
  moved.
- **R5b by the cut's subtrees (round 9, review 3).** The wake of round 8
  selected the waiting settles by the generation of the segment's `ReleaseCut`
  rows. A generation holds several subtrees released in turn (the merge shape),
  so the cut of `d4` woke the settles of `d5`; with the acquire waits woken
  too, the extra trip changed the requester's lease observation, and the one
  deadline extension of a lease-path settle (`claim_due` from the first sight
  of the lease body, fixed once at the second deadline) ended 0.6 to 0.8 s
  earlier, before the restarted root answered: about 300 more unsettled `EIO`s
  in the second before the root's return on `sticky-s4-root-restart` than the
  tree of round 7 had. The snapshot taken before the apply now selects by the
  rows' `(gen, dir)` pairs (`Core::settles_waiting_cut`): a settle is woken
  when its keys resolve to a subtree the segment cuts, or to a cross-subtree
  set that involves one. The post-apply test (`settle_at_cut`) is gone for the
  same reason. The acquire waits stay woken (without them seeds 403, 822 and
  1321 fail: the settle sleeps the acquire back-off past the cut row).
- **A settle backing off is resolved by this node's own acquisition (round 9).**
  `resolve_moot_waits` took `AwaitingLog`, `InboxWaiting` and `AcquireRetry`
  once this node's acquisition opened its view. A settle woken out of
  `AcquireRetry` and answered `Busy` by the fenced root sits in `Backoff`
  instead (`sticky-s4-merge` seed 73: 450 ms of back-off past the second
  deadline while this node held the lease and ran as the root). The resolver
  now takes this node's own settle in `Backoff` too. It is the back-off
  timer's own transition (`on_forward_backoff`: view open, then
  `resolve_in_doubt_then_execute`, then `finish`), moved earlier, so it sees no
  state the timer cannot; every way into `Backoff` ends there. Not added:
  `Forwarded` (a reply or a timeout moves it to `Backoff`, and the resolver runs
  after every event) and a non-settle op (its lost dependencies are checked
  first). Counted `settles_backoff_resolved`.
- **F2c kept, with its cost (round 9).** "The root whose segment carried the
  cut is alive" is taken from a segment delivered by the stream or polled from
  S3 alike. A polled segment proves that the root shipped it, not that this
  node has a P2P path to it, so a requester cut off from the root over P2P with
  S3 up spends one forward timeout per cut segment before the inbox. Taking
  `alive` from the stream only was measured: it reopens seeds 375 and 980 of
  `sticky-s4-root-restart` (the restarted root's segment reaches the requester
  by the S3 poll before the stream is subscribed again, the forward never goes
  and the settle waits on the stale outage record to its deadline). Open: on a
  polled segment send the forward and keep the inbox route, or take `alive` from
  a polled segment only while the outage is older than the shipper's last P2P
  contact.
- **Evidence of round 9 (2,000 seeds per cell, a313f1db; `SWEEP-S4-EIO`
  lines).** Fix arm, failing/tagged seeds and unsettled `EIO`s:
  `sticky-s4-root-restart` 0/0 and 906 (round 7: 7/7 and 923; control 263/263
  and 1,162; `CUT_ROW_WITHHELD` 250/250; `ROOT_IGNORES_CUT` 11/11),
  `sticky-s4-merge` 0/0 and 186 (round 7: 185; control 24/24 and 201;
  withheld 14/14; ignores 14/14), `sticky-s4-suspend` 0/0 and 675 (control
  51/51 and 741); the three `+unsettled` lanes keep only untagged seeds (287,
  1191, 1537 on merge, 287 on root-restart, 55 of the known suspend class), with
  the same controls firing (tagged 263, 24, 51). Merge-lane confirmation on
  one main (bb97ccc6), seeds 0 to 5,999: fix 539 `EIO`s, 0 tagged seeds;
  round 7 543, 2 tagged (4309, 4859); fix more on 22 seeds, fewer on 27,
  two-sided sign test p = 0.57. 203-label equivalence at 300 seeds: identical
  but `locks-writer-hold-delegated-unsettled-own-clock` 234 (the round-8
  finding, a pre-existing lock-plane class).
- **The release row after the reads.** When the recalls are clear the holder
  journals the release row (`SubtreeReleased` or `StreamReleased`), which
  carries the note. Executions on the cut subtrees wait for it, as before.
  `constellation release --wait` waits for the release row, not the cut. A
  cut that covers every subtree left in the stream releases the stream.
- **RC-2, a shippable gate answers (amends ADR-42/44).** ADR-42 redirected a
  settle on a delegate's keys to the delegate. For cut keys the takeover gate,
  when it is shippable, answers it under its own epoch instead: the delegate
  appends nothing more there, so the answer is final whatever sequences it.
- **ADR-46.** A holder that journaled a cut and restarted before its release
  row installs its stream (not as a remnant: that would make the cut row the
  release), rebuilds one pending cut from the node-local key, and parks the
  release on the quarantine of the previous process's read delegations. Nothing
  executes under the cut subtrees meanwhile.
- **ADR-60.** The claim of the lease releases the whole stream by its own row
  and drops the pending cuts, counted. A stranding takeover gate re-appends a
  cut row it lacks verbatim: the release-only predicate takes every
  release-class record, and the fence exemption is unchanged.
- **Exclusions.** The root's own stream (ADR-55) is never cut: its release is
  the release row. No cut is taken while a drop is pending (ADR-59), and a
  generation the takeover gate ended is left to the claim. ADR-56's `Grow`
  guard still waits for the release row.
- **Review of 2026-11-19 (round 5).** A due cut whose row cannot be journaled
  (a lost dependency, a capped append, a stopped stream) ends the stream rowless
  with every other subtree and pending cut, so the reads under all of them are
  recalled first and the note is held, as `release_subtrees`' rowless branch
  holds it; the other pending cuts join its note. A release of the whole stream
  (a row or a rowless end) takes the pending cuts into its note, and a due cut
  finds the stream released already: none journals a row after the stream's
  release. A generation the takeover gate ended takes today's path (the held
  row), not a cut. A restarted holder that cut whole decides a drop of its held
  rows as a remnant does (`DelegateState::cut_remnant`). The own-cut keys fail
  closed: a key that cannot be read or parsed counts every subtree of its stream
  as cut, and the flag that makes the table read them is lowered with the last
  key. A stealable holder's whole cut never journals its release row when its
  state is dropped first (as a stealable held release on main): the subtree
  stays cut until the root's reclaim, and the settles were answered at the cut.
- **RC-1 (a), rowless releases keep the held note.** A release that cannot
  write a cut row (a stream already stopped, a lost dependency, a capped cut)
  keeps today's held release. It is counted (`deleg_release_rowless_held`) and
  the S4 tag stays strict for it: an unsettled `EIO` that rests on a stream
  whose release waited on read recalls fails the run. A durable rowless cut is
  built only if a sweep shows one. So S4 is closed by construction for the
  releases that write a row (the evidence of round 6 below: the suspend control
  carries it, the merge control fires on 2 of 2,000 seeds), and open, counted
  and under a strict tag for the rest.
- **The knob.** `Config::release_cut` (default on; the sim's control
  `AUTHORITY_SIM_NO_RELEASE_CUT=1`) false restores the held release.
- **ADR-48 / D11.** D11 no longer carries S4. It stays for the parked settle's
  `Held` outwait.
- **A whole release ends grows it did not see (WP6.2, 2026-11-22).** The
  holder applies its own release rows from its journal ahead of the log, so a
  `StreamReleased` empties its view of the stream at once while the stream
  lives until the root's `DelegateNodeEnded`. A root that grew the stream
  (`DelegateNode` on a live generation) before it appended the release row
  ends the whole generation, the grown subtrees included, at the holder's
  release, which was decided on a view without them. The holder's table then
  folded the grow back in, the generation was installed again, and it
  answered a Final row past the root's cut (sim `sticky-s4-merge` and
  `sticky-s4-root-restart`, seed 1264, idle release:
  `acked_at_or_below_cut`). The rule: a holder that released its whole stream
  takes up none of its subtrees again while the stream is live; a grow its
  release did not see ends with the stream, at the root's `DelegateNodeEnded`.
  - *Holder.* The `handed_back` entry that `release_subtrees` makes for a
    whole release (and that the install gate refuses a generation by) is kept
    while the table lists the *stream*, not while it lists a subtree of it
    (`DelegationTable::gens`, as `release_first` and `installed_gens`
    already are). Lock requests for the generation go to the root until its
    end is applied, as the field's contract always said. A restart loses the
    entry, and the table here can list the grown subtrees until the log's
    end is applied (the holder's own rows are not re-folded when a segment
    is applied, so its table differs from every other replica's from the
    segment that carries the grow until the one that carries the end).
    **WP6.2b, the durable released-whole mark:** the holder's own
    journal-time apply of `StreamReleased` writes the node-local key
    `deleg_released_whole:<gen>` in the row's transaction (`Meta::delegate_release`
    sets a thread-local, as the own-cut key's, so it is written only by the
    holder's own journaling and never by a root's append or a replica's apply
    of the row). A restart reads it in place of the earlier guard's journal
    scan: a marked stream, not installed, is the remnant of its release (no
    subtree), installed stopped holding the row if the row is still to ship,
    and otherwise not installed and handed back in memory (lock requests go
    to the root). A mark that cannot be read installs nothing for the stream
    now and syncs again (a counter of its own, not the journal read's). The
    mark is cleared only where the log's segment ends the stream (`apply_segment`'s
    end loop, which also runs for an end the root's stream installed first and
    the segment skips, and its orphan ends; the rebuild clears the marks of
    generations the rebuilt log ended). Never at a journal-time end or a
    streamed-ahead one, either of which can strand and leave the stream live
    under a successor, with the grown subtrees: the case that needs the mark
    without a restart (the end streamed ahead drops the stream from the
    table, the process forgets its hand-back, the end strands). A recall
    answered rowless for a stream never installed here writes the mark in a
    local transaction, synced, before it answers (its hand-back was memory
    only, and a commit reaches the OS, not the disk, so a reboot before the
    log's end would lose it; a failed write or sync answers nothing and the
    root's repeat tries again; a repeat finds the mark and only syncs; the
    test `a_restart_after_a_never_installed_recall_does_not_take_the_grant_up`
    was red without it). The other rowless releases write none: their causes
    are durable (a generation the takeover gate ended, a reboot, a remnant)
    and the restart installs those stopped. Evidence:
    `a_restart_after_the_release_row_is_logged_does_not_take_the_grown_subtree_up`
    (red on the parent: the grown subtree honoured after the restart, the
    stream answering rows past the root's cut). Generation numbers carry
    their minting epoch (`epoch << 32 | n`) and a grant number is not
    minted twice for the log, so a stale mark (a stream the log never ends
    here) is read only for a stream the table lists and never installs a
    different grant. A deferred remnant (an epoch active, a commit wait) is
    not handed back: the install gate reads `handed_back`, and its release
    row must still ship. The root's own stream (ADR-55) is released by the same journal-time
    apply and ended by the root's own journal, which ships through the ack
    of its rows and not through a segment: that ack clears the mark of every
    generation whose `DelegateNodeEnded` it carries (the shipped rows are
    read only while a mark exists). **Left behind, by design:** a mark for a
    generation this node never sees ended (a recall answered for a grant
    the root never ships, so the log carries no end of it here) stays. There
    is no open-time collection: at open, a never-installed recall's
    generation may not be in the table yet, and dropping its mark would
    reopen the gap. It costs one key, and their number is bounded by the
    number of such recalls; it is read only for a stream the table lists.
    **Liveness of a marked stream the log still lists** (the recalling root
    was deposed before its end shipped, or a rebuild lacked the release
    row): the holder forwards its own ops, the root treats that as disowned
    and recalls again, and the rowless answer ends it. That is on demand,
    not at a lapse: a non-stealable (sticky) stream has no lapse to wait
    for.
    **Follow-up (recorded, not cosmetic):** the holder's
    table still diverges from the log's fold until the end; its routing
    (the hand-back above) and the table it carries into a takeover read
    it. The cheaper variant is to skip the table's add of a grow while the
    generation's mark is set, which equals the log's fold and stays off the
    segment apply's hot path; re-folding the holder's rows on segment apply
    was rejected as the fix (it needs the journal scan for the window before
    the row is logged).
  - *Root.* No new code. A grow is refused once the root knows of a release or
    a recall (`delegate_dir` on `g.recall`), and appending a whole release
    sets the recall to `Drained`, so no grow follows `StreamReleased` in the
    log. The release the root cannot see yet (decided on the holder's view
    before its row arrives) cannot be closed at the root without a handshake,
    and needs none: the holder never serves the grow.
  - *Rejected: the root keeps the grown subtrees live.* It conflicts with the
    fold, in which `StreamReleased` follows the grow in log order, so every
    replica's table (the root's included) already returns the grown subtrees
    to the root. It would split the core's `GenState` from its own table,
    reverse step 10's "`StreamReleased` releases every subtree", and delegate
    subtrees to a holder that streams nothing, with no expiry for a sticky
    stream: they would be lost.
  - *Reach.* A whole release decided on a view lacking a grow the root already
    journaled, then the holder's state dropped after the root's
    acknowledgement and before the segment carrying the grow. Idle release,
    `constellation release` of everything, unmount, suspend and a handover of
    everything the holder holds reach it in principle. The holder's own leave
    (`leave_self`), the root's recalls (`delegate_dir` refuses grows during a
    recall), the root's own stream and a claim of the lease have their own
    guards.
  - *Invariants.* I1, I2, I2c and I5 lose a copy rather than gain one; I4 is
    unchanged (an op under a grown subtree is forwarded to the root and
    decided once). No ADR-55 or ADR-60 behaviour changes.

**Evidence** (round 6, the tag rebuilt; 2,000 seeds per label on the final tree). The strict S4 tag is one predicate on both
arms: a held-release span (the control) or a cut span per subtree (the fix) overlapped the `EIO`'s window, and the requester,
judged against the root alone from the span's start (`Question::new`: the keys are the root's all along), was not `allowed`.
It does not use the oracle's owner timeline, so a cut row that never reached the root cannot hide behind a delegate owner. The
one excuse is named and counted (`cut row unshippable`: the holder itself had no usable root from the span's start to the
`EIO`); it excused nothing that would have fired. The control carries it: `sticky-s4-suspend` fails 51 of 2,000 seeds (2.55 %),
all 51 scored by the predicate, and 50 of the 51 are clean on the fix (the 51st, seed 304, is the known "itself" class);
`sticky-s4-merge` fails 25 seeds by the predicate (33 by the round-5 count of any `EIO` under a held span; the 8 others, seeds
78, 540, 571, 849, 1043, 1230, 1525 and 1898, are `EIO`s of a requester with no usable root) and is about 0.55 % by like class
(11 of the 16 delegate-owner or reachable seeds are clean on the fix), under the spec's 1 % bar; it was not re-shaped. By the
stricter count of seeds left with no unsettled `EIO` at all, 14 of the 25 are clean (0.70 %). The tag fires on the fix arm with
either negative control (`Config::cut_row_withheld`, the cut row kept off the stream until the reads clear; and
`Config::root_ignores_cut`): `sticky-s4-suspend` 51 of 2,000 seeds each, `sticky-s4-merge` 16 and 15. **S4 is closed for the
suspend control and open for the merge control**: on the fix, `sticky-s4-suspend` is 0 of 2,000, `sticky-s4-merge` fires on 2
of 2,000 seeds (841 and 1725, plain and `+unsettled`). Seed 1725 is the same `EIO` on both arms (rid node 3 seq 58, 20,720 ms:
the root rebooted over 17.2 to 19.5 s and the holder's `d5` cut was journaled at 17.7 s, so the cut row could not reach the root
before it returned); the cut changes nothing there. Seed 841 is a lease-claim-class `EIO` (the claim finishes at 18,139 ms, the
`EIO` is told at 19,236 ms) that only the fix has. What the other `EIO`s left on the fix under a cut span or on a control seed
are, by class (not "the requester's isolation" as a whole): requester with no usable root, claim of the lease or a root run
under one ask cycle (108, 246, 748, 891, 956, 1186, 1198, 1429, 1970); generation outwait (807, 1977; not under a cut span in
1977); designation-held `EIO`s with the requester isolated or the root down, identical on both arms and under no cut span on
the fix (23, 633, 774, 842, 1438, 1810, and 1043, 1230, 1898 under a span with no usable root); isolated (197, 432, 475);
and the control's own I4 (287, 1537), which are not S4. Seeds 1044, 1183 and 1612 of `sticky-s4-suspend` are generation
outwaits of the takeover generation near 27 to 31 s, under no cut span, and the control has none in them (a schedule shift).
`delegated-strict` (2,777 cut spans in 1,465 seeds, 17 rowless held releases, `cut_rowless_after` 0), `sticky-leave` and
`sticky-holder-restarts-placed` ran 2,000 seeds each on the final tree with no failure. The 211 configurations compared against
the base in round 5 ran 2,000 seeds each with no new failure class (the other labels of the 300-seed set stay at 300).

**Evidence, round 7.** The two firing seeds of round 6 are closed by R5b and the stream round above: `sticky-s4-merge` is 0 of
2,000 on the fix (the control 24, the two negative controls 16 and 14), `sticky-s4-suspend` 0 (control and controls 51). A new label,
`sticky-s4-root-restart` (the merge configuration with the root rebooted for 2.3 s over `d5`'s release), fails 259 of 2,000 seeds on
the control, 27 of 300 on the tree without the stream round, and 7 of 2,000 on the fix: the root is back at about 20 s and the
requesters' 3 s windows end at 20.3 to 20.7 s, so a refused stream (the root's gate has not the table yet) and the refusal's
back-off use the rest. Not excused; it is the root's boot against a fixed window.

**Evidence, round 8.** The seven seeds round 7 left on `sticky-s4-root-restart` (60, 375, 403, 646, 772, 980, 1321) had four separate
delays: a refused or silent re-send of the cut row to the returned root, the requester's settle in `AcquireRetry`, the cut and release rows in
one segment, and the requester's view of the root's link. `sticky-s4-root-restart` is now 0 of 2,000 on the fix (the control 265, all
tagged), and `sticky-s4-merge`, `sticky-s4-suspend`, `delegated-strict`, `sticky-leave` and `sticky-holder-restarts-placed` stay at 0 (the
negative controls still fire: merge 13 and 14, suspend 51 and 51). The `+unsettled` lanes keep their untagged I4 seeds of earlier rounds
(merge now also 73, 1191, 1234, by schedule: the same class, a short reachable span, no tag).

**Evidence, round 9.** The excuse of the S4 tag is one predicate on both arms: an `EIO` under a span is excused as "row unshippable"
only if no root appended the span's row by the `EIO` and the holder had no root to ship it to for one round trip; both facts are
printed per `EIO`. The harness reads "appended" from the lease holder's table history, which keeps a table only when its signature
changes, so a cut that arrives alone is not recorded yet (it shows once the release row changes the set); recording it is a follow-up
of the harness, and with it repaired no verdict of the three lanes changed (a prototype, 2,000 seeds each). On the fix, 2,000 seeds:
`sticky-s4-root-restart` 906 `EIO`s (round 7: 923), 0 tagged; `sticky-s4-suspend` 675 (675); `sticky-s4-merge` 186 against round 7's
185, and on 6,000 seeds 539 against 543 (22 seeds worse, 27 better, sign test p = 0.57), 0 tagged against 2. The negative controls
fire: root-restart 250 (cut row withheld) and 11 (cut ignored), merge 14 and 14, suspend 51 and 51. The table was built on a313f1db;
the root-restart fix arm was re-verified identical on bb97ccc6 and the merge confirmation was run there.

**Rejected**: the message form (`DelegCut`, unordered with the rows); bounding
the hold (D11', releases merge without bound); un-merging held notes (the
s4bound study); closing S4 on evidence (the maintainer, 2026-11-18).

See: `crates/meta/src/delegation.rs`, `crates/meta/src/store/local.rs`
(`delegate_cut`), `crates/authority/src/core/delegate.rs` (`release_subtrees`,
`release_after_cut`), `crates/authority/src/core/client.rs`, `holder.rs`
(`gate_settle`), `crates/model/src/node_stream.rs`, and
[delegations](../reference/features/delegations.md).

## ADR-66: A write-through close retries like an fsync

**Status**: decided on 2026-11-20 by the maintainer, after the `stress-ng-fs-faults`
harness scenario showed `close()` answering `EIO` under load. Supersedes the
close exclusion of plan 39 (`done/39-fsync-durability.md`, "Unchanged:
background uploads ... `close()`").

**Context**: plan 39 made `fsync` wait out a transient S3 failure like an NFS
`hard` mount (capped backoff, the opt-in soft timeout, the kernel's request
timeout, a killed caller's interrupt) and left `close()` outside it: a
write-through close gave up after the drain's three PUT tries, 50 ms apart,
and answered `EIO` for data that was queued and committed, and that a retry a
second later would have uploaded. Under host load (`--cpu 24`) a PUT that
takes seconds is enough. An application cannot recover from an `EIO` at
`close()`: the descriptor is gone and the data is not durable.

**Decision**: a write-through `flush` (the application-visible `close()`) that
publishes runs its whole publication under the `fsync` retry loop
(`FsyncWaits::run`): the manifest commit and, on a node that forwards it (a
non-sequencer, a file a delegate owns, the window after a continuation epoch
closed), the drain before the forward, then the drain after it. A transient
failure is retried after the capped backoff (a publication that failed
re-attaches its write state, so repeating it is safe), a permanent one (access
denied, a lost chunk) answers `EIO` at once, and the wait ends at the soft
timeout (`--fsync-timeout`), at the kernel's FUSE request timeout (the cap) or
when the caller is killed. The wait runs on the `fsync` pool, not on a
frontend worker, with the caller's fencing scope handed over to it (the token
is the one resolved before the close dropped its locks); the scope, and with it
the op's in-flight count under the grant, ends at the commit, not after the
drain that follows it (that drain only uploads the chunks of a committed
manifest and carries no token), so a recalled grant's release is not held
through an outage once the commit is done. `FLUSH` registers
its request for `FUSE_INTERRUPT` as an `fsync` does (killable, not
interruptible); it is counted as a bounded deferral from the start, in every
mode, and takes no lock-wait entry of a ring queue. A frontend that cannot
answer from another thread keeps the old bounded drain (three tries). A close
that ends early answers `EIO`, never `EINTR`, and the data stays pending, so
the next `fsync` or the background rounds finish it.

`RELEASE` is not part of this: the kernel sends it as a background request,
never interrupts it and ignores its reply, so waiting there would hold a
`max_background` slot and a pool thread through an outage and delay the
orphan reap and lock-idle for nothing. The release's own flush still drains:
a release that has chunks to drain (an `mmap` write, a write after the last
flush) publishes and drains them as before, with the bounded drain (three
tries), and what that leaves is the background uploader's. The same holds
for a close that runs inline on a frontend that cannot answer from another
thread: it keeps the old bounded drain, and keeps its fencing scope through
that drain (the scope ends before the answer, not at the commit as on the
pool thread).

A cluster-lock mount whose close parks for its caller's lapsed grant ends that
park only on a fatal signal (the close's token is the killable one): an
`EINTR` from `close()` is no use to its caller (cluster-locks.md).

**Cost**: during a long S3 outage a process that exits, or a shell that closes a
file, can block in `close()` until S3 returns or the timeout or the kernel cap
ends the wait. This is what `fsync` already does, and what an NFS `hard` mount
does for every operation; an operator who prefers `EIO` sets `--fsync-timeout`.
`--write-mode back` is unaffected (its close does not drain). Closes now share
the `fsync` pool (1024 threads, FIFO), so a close storm in an outage can queue
an `fsync` that needs no S3; `node.status.fsync` and the "fsync timed out /
failed" log lines count closes too; and every `FLUSH` takes the `Interrupts`
mutex to register and unregister.

**Rejected**: a longer fixed retry count (a different give-up, the same
`EIO`); retrying in the background only (the close would then claim durability
it lacks, or answer before the upload as `back` does); the unbounded retry for
`RELEASE` (above).

See: `crates/engine/src/fsync_wait.rs`, `crates/engine/src/view/durable.rs`
(`close_run`, `close_publication`), `crates/engine/src/view/ops.rs` (`flush`),
`crates/frontend-fuse/src/adapter.rs`.

## ADR-67: An epoch flush keeps its own re-claimed tenure nobody wants, and a sole writer's lease

**Status**: decided on 2026-11-21, after the `stress-ng-fs-faults` scenario
answered `EROFS` on its canary create.

**Context**: a continuation epoch's close lets the node's lease go locally;
its flush re-claims the lease and, with no lock grant live, released it
again. The next S3 cut then formed an epoch with no carried lease, and every
write in such an epoch is refused `EROFS` (ADR-62) until S3 returns; that
epoch's own flush acquired a fresh lease and released it, so the loop went on
for every cut after the first epoch that closed without a live grant. A lone
node went read-only for each S3 blip, and for a whole outage. Only the epoch
flush gave a lease away unasked: an ordinary idle holder releases it when
someone wants it.

**Decision**: the flush keeps the lease (and reports the epoch flushed) in two
more cases, besides live grants, the takeover floor and a pending takeover's
gate: the lease is this node's own pre-cut lease, re-claimed after the close
(`LeaseState::resumed_tenure`, set by the acquisition that replaced an object
the close let go, from this node), and no node wants it and the node does not
release when idle; or this node is the only write-eligible node on a complete
roster read and, again, no node wants the lease. An unread or partial roster counts as having peers. After the
flush the ordinary rules apply: an idle release, a handoff to a wanter, the
release at unmount. Nothing is added to the release side, and the flush of
`leave`, a suspension and an unmount releases as before.

**Consequence**: a node holds its lease, with its renewals, through idle
periods after a cut where it used to give it away; a node that joined unseen
asks for the lease and gets the usual handoff.

**Rejected**: retrying the canary create in the harness (the refusal is a
real liveness bug, not a flake); relaxing `EROFS` in lease-less epochs (an
epoch with no lease has no authority to order writes, ADR-62 stands).

See: `Core::round_release` and `Core::epoch_tenure_resumed`
(`crates/authority/src/core`), the sim test
`a_lone_node_keeps_its_lease_through_an_epoch_flush`.

## ADR-68: An inbox op is rerouted to P2P when the link to the holder is up

**Status**: decided on 2026-11-21, after the
`locks-blips-tight-delegated+unsettled` floor seeds (63, 404, 1505, 1818, 1923)
were traced to one requester-side cause. A refinement of the rule ADR-24 and
the forwarded-mutations reference already state ("an op waiting in the inbox is
re-sent over P2P once the holder is reachable again"), made true for the cases
where it was not.

**Context**: after the holder restarts, the requester's `reaches(holder)` still
carries the outage verdict (the link is not `connected` yet), so the op, often a
settle, goes to the holder's S3 inbox. The holder polls only the inboxes of
requesters it sees as not connected and has already dialled this one: it never
reads the batch. The requester's own way out, the 300 ms inbox recheck, needs an
S3 lease read, which it cannot make while its S3 path is down, and an op still
queued for the submitter was never rerouted at all. The op ended `EIO` at its
settle deadline. Separately the submit attempt counter never advanced
(`inbox_kick` always built attempt 1), so a failing batch PUT was retried every
200 ms for ever and never reached the lease path after six attempts.

**Decision**: `Core::inbox_reroute_if_linked` runs when the peer links change
and after every batch PUT. With the inbox and forwarding on, ops waiting, the
holder named by the last lease read another node whose lease is not claimable,
its link connected and `reaches` true, it forwards over P2P: every durable op
waiting under that epoch, and every queued op of the epoch that was never put
in a batch. The batch PUT in flight is never touched while it is outstanding,
and a queued op whose PUT failed (its key kept, the batch possibly landed) stays
queued: withdrawing it needs the S3 path that just failed. The forward is the
existing `send_forward`, which writes a tombstone for every batch the rid was
put in before the forward leaves and forwards only after all of them succeeded.
A tombstone that fails forwards nothing and returns the op to waiting on its
batch (`InboxState::rerouting`), not to the lease path, which a node without S3
cannot take; if that tombstone had landed after all, the inbox deadline (lease
path, resolved by rid) or the settle resolves the op. The submit attempt count
is carried across the retry (`InboxState::next_attempt`).

**Why it executes once**: every batch the rid was in is tombstoned before any
forward; a drain that reads a tombstone runs nothing; a holder that ran the
batch before the tombstone answers the later forward from `completed` by rid;
stale bytes are not run (`inbox_read_fresh`); ADR-47's `touched_gen` stops a
designee/root split; co-batched ops are re-submitted and the holder dedups by
rid. The op is live in exactly one place at any time.

An op whose own batch may be live is never rerouted keyless. A batch PUT that
fails without a verdict (timeout, 5xx) may have landed, and its retry reuses the
batch number; a newly queued op joins the retry, the store compares op sets, and
the answer is `Conflict` although the occupant is this node's own earlier batch.
The requester therefore remembers the ambiguous PUT at `(epoch, n)`
(`InboxState::ambiguous`); a `Conflict` at that same `(epoch, n)` keeps the key
for every op of the ambiguous attempts, so they stay queued with a key (never
rerouted keyless) and any forward or settle tombstones `n` first. A `Conflict`
without an ambiguous attempt at that number is another writer's key and is
dropped as before. The memory ends with an acknowledged PUT, the conflict at its
own `(epoch, n)` that used it, or a record for a different `(epoch, n)` replacing
it. The give-up to the lease path does not end it (the batch may still be at `n`
and a given-up op can be enqueued again under the same epoch); it only prunes
the rids that cannot come back (neither a live op nor parked in doubt, since a
resubmitted op returns with its parked keys).

**Addendum (2026-11-21): a replay returns what it took.** An op answered in
doubt parks its batch keys (`in_doubt_batches`) for the client's resubmission.
The replay drain submits the same rid as `Origin::Replay` and takes the parked
keys; a replay that then ended in doubt, or finished, before it tombstoned them
parked nothing, so the client's later resubmission was keyless, not
`inbox_ever` and `touched_gen` 0, and was forwarded over P2P while its batch
was live. Under a live non-stealable designation of another node the root's
drain of the batch journaled a refusal while the designee executed the op. A
replay leaving `clients` now re-parks (`Core::repark_replay`) whenever a client
resubmission can still come: the rid goes back into `in_doubt_rids`,
`in_doubt_touched` is raised to the replay's `touched_gen`, the batches the
replay still holds are merged into `in_doubt_batches[rid]` (an entry is always
made, so the resubmission is `inbox_ever`), and the in-doubt cap applies. The
op is live in exactly one place: the replay while it runs, then the parked
record the resubmission inherits and tombstones before any forward. A client
that joined the replay and heard the outcome gets nothing parked.

**Amendment (2026-11-22, WP6.1): a reroute acts only on a lease view at least
as new as the node's own.** "Every batch the rid was in is tombstoned before
any forward" holds for a non-settle. A settle is not tombstoned before its
forward (its own withdrawal runs beside it, ADR-47), so its batch stays live
while it travels. A reroute that follows a late lease read can therefore put a
second decider beside the drain of that batch (`far-root-writes-shared` seed
1621 with slow lease reads: node 3 held epoch 2 and its takeover gate drained
its epoch-1 batch, and a read 800 to 1000 ms late, holder 1 at epoch 1, sent
the settle to the sticky designee, which refused it beside the drain's own
refusal). Neither the recheck's forward arm nor `inbox_reroute_if_linked` acts
while the node holds or is acquiring the lease, while its takeover gate is
open, or when the view's epoch is below the highest epoch the node knows (its
own, or `ship.max_epoch`). A node that holds the lease and gets a read naming
another holder takes Round 3b's lease path (a read of an older epoch of
the node's own tenure already took that path through the first arm),
which waits for its own takeover gate's drain; the rid's outcome is that
drain's, by dedup. The read's regression of the cached holder is undone
(unless the read names a successor of the node's own epoch), so the acquire
retry does not forward to it either. A stale read on any other
node waits for a fresh one. A read whose epoch lies above the batch's but
below the epoch the node knows still resubmits the op under the read's epoch,
as before; that batch is read by the next drain and the next recheck sees a
fresh view. The late read
that overwrote `last_seen` (`LeaseState::note_object`) is the same cause as
WP6.5 and is not changed here. Tombstone-before-forward, `rerouting` and the
ambiguous-PUT rule are untouched.

**Rejected**: a holder that reads every requester's inbox once per tenure
(fixes the seeds, but the extra reads shifted other configurations past their
ceilings); trying P2P first whenever the holder's lease was re-claimed after the
outage began (not needed once the reroute exists).

See: `crates/authority/src/core/inbox.rs` (`inbox_reroute_if_linked`,
`on_inbox_withdrawn`, `inbox_retry`).

## ADR-69: An op whose causal past overflows the stream table is held at its requester

**Status**: decided on 2026-11-23, after the `ovfdeps` review of the
`deps_overflow_to_root` path. It amends decision 4 of plan 30 ("an op whose
deps exceed the cap goes to the root, which reads its own log and needs no
tracking"), which the code never implemented as written and which would not
have been sound if it had.

**Context**: a write's `deps` name at most 8 delegation streams
(`STREAMS_CAP`). When the requester's causal past named more, the table came
out empty and the op was forwarded to the delegate, or run by this node as the
delegate, which waited for nothing: its row could reach the log ahead of rows
it causally follows (sim `marker-order`, 10 of 60 seeds with the table
lowered to one stream). Sending the op to the root would not repair it: the
root orders only after the rows it has appended, and a delegate acknowledges
before the root appends them.

**Decision**: an op whose causal past names more streams than the table holds,
past what the log this replica applied already carries, is held at its
requester until 8 or fewer remain. It is never sent with a truncated table,
and not to the root either.

- The entries at or below the log's index of a generation are covered by
  `deps.seq` at every executor and are left out, only when the table would
  overflow (a table that fits is carried as it always was). The index is
  `SessionState::shipped`: raised at a segment's apply (stream fills
  included) and at the acknowledgement of this node's own shipped rows,
  after `applied_seq` covers the segment, and seeded at the open below this
  node's lowest unshipped journal row of the generation. It is never the
  persisted log index (which counts a root's appended rows, takeover tails
  and adopted rows that are not in the log) nor `streams` (which counts
  executed and appended rows).
- The hold is on a snapshot of the causal past taken when the op first
  overflows (`ClientOp::wide`), compacted at each `ForwardBackoff` tick
  (`delegation_stream_tick_ms`), not retaken: new generations arriving every
  tick cannot starve it. It is released when 8 or fewer entries remain, with
  `seq = max(snapshot, applied_seq now)` and `pending = max(snapshot,
  current)`. An entry of a generation that ended below it is lost with the
  generation (`deps_lost`): the op takes its deps afresh. An entry of a
  generation that ended, at or below its cut, is left out with the log's.
- An op held behind this node's own replays (they land at rows the snapshot
  cannot name) lets its snapshot go once they have settled and takes the
  session afresh, which snapshots again if it still overflows. That happens
  once per replay hold, so the hold stays monotone.
- The release goes through the backoff (`on_forward_backoff`), as an op held
  for lost deps does, not back through `submit_as`: the op carries real deps
  and the root or the lease path checks `reaches_streams`. A never-sent op
  released there is sent to the cached holder or run at the root after a
  recall, so each released op may cost a delegation recall. Known follow-up:
  route it as `submit_as` does (own delegation, forward to the delegate).
- Every re-entry of a client op passes `hold_for_lost_deps`, which holds it.
  The rows a queue entry recorded for the op (`queued_owed`) are part of the
  snapshot. Replays (`Origin::Replay`) and settles are never held: a takeover
  gate replays while the root's session holds unshipped tails, and a held
  replay would never ship them.
- At its deadline an op that was never sent is answered never executed; one
  forwarded before and held on a retry is in doubt and settles, as any.
- The other places the table truncated count what they still drop
  (`floor_truncated`, `floor_join_truncated`): an `observed` that does not
  fit folds the older generations into `frontier`; `frontier()`,
  `floor_join`, `lock_release_floor` and the recorded rows of a stranded op
  leave out the log's entries first.
- The stat `deps_overflow_to_root` is `deps_overflow_holds`: it is 0 on a
  cluster that never names more than 8 unshipped streams.

**Consequences**: a root with 9 or more busy delegates holds its own clients'
ops for about one ship cadence each. If that shows in latency, raising
`STREAMS_CAP` is the lever, as a separate change.

See: `crates/meta/src/session.rs` (`deps`, `deps_wide`, `compact_wide`,
`note_shipped`), `crates/authority/src/core/client.rs` (`hold_for_lost_deps`).

## ADR-70: A Clean cache commit does not fdatasync; its entry is untrusted until a background sync confirms it

**Status**: decided on 2026-11-30, after the P2P chunk bench (B's `fdatasync` on
every received chunk cost 773 to 195 MiB/s on NVMe btrfs) and the Fable review
of the sync rule. It amends the "durable cache insert (`fdatasync`, then
rename)" of the flush path for `Clean` commits only.

**Context**: a `Clean` entry is a copy of S3 or of a peer, never the copy an
acknowledgement, a pending row or a commit rests on, so its commit does not need
to wait for the device. Dropping the sync alone would be a regression: a
writeback error after the commit (EIO, or ENOSPC on a thin volume) is reported
only to the descriptor that wrote the file, and once the pages are evicted
Admit-mode reads, passthrough and zero-copy would serve the wrong bytes with
no hash. Today's sync detects exactly that.

**Decision**:

- A commit that leaves an entry `Dirty` or `Pinned` syncs inline, as before,
  and fsyncs the directory that received the rename. A `Clean` commit does
  neither.
- A `Dirty` commit or insert onto an existing entry that is not synced rewrites
  the chunk from the caller's bytes, `fdatasync`s it and renames it over the
  entry's file under the state lock (inside `DiskCache`), so a pending row
  never rests on an unsynced file. A `Pinned` promotion of such an entry does no
  inline I/O: the background pass confirms it.
- An unsynced `Clean` entry is untrusted: every disk read hashes it and sets no
  trust bit, and passthrough and zero-copy refuse it (`Resident::verified` is
  `verified && synced`). The memory tier may keep the bytes hashed in flight.
- The commit keeps the spill's writer descriptor (open before the first write,
  so it reports every writeback error since) in a bounded queue. A background
  thread `fdatasync`s it: success marks the entry synced; an error drops the
  entry, its memory copy and its file, counts it and logs at error level. A full
  queue closes the descriptor and leaves the entry unsynced; the fetch path
  never waits. The bound reuses the serve budget (16), no new knob.
- A scanned entry (restart), an entry the queue turned away and a promotion
  without a descriptor are unsynced with no kept descriptor: the first disk
  read `fdatasync`s a reopened descriptor and only then hashes; a failed sync
  drops the entry. Pending chunks (`restore_dirty`) are marked synced: their
  rows were enrolled after a sync.

**Rejected**: accepting the silent-writeback risk with a counter (a regression
against today's detection); a periodic `syncfs` that clears trust bits (leaves a
window and a re-hash can still read good pages from memory); re-verifying on
every read (passthrough and zero-copy reads never reach the daemon).

**Consequences**: a chunk read from disk inside the probation window is hashed
(one blake3 pass), and passthrough waits for the pass; measured per file system
in PROGRESS.md. `DiskCache::sync_stats()` counts confirmations and failures.

See: `crates/fs-core/src/cache.rs` (`Durability`, `SyncCtx`, `commit_spill_in`,
`read_disk`).

## ADR-71: The lock checker skips a held write that landed past an end the root set, and counts it

**Status**: an oracle relaxation, approved by the maintainer on 2026-11-30.

**Context**: `LockGhost::check_landings` judged a held delegate write by its
local commit time alone: inside another node's conflicting critical section, or
after another node's newer turn was acknowledged. On
`locks-writer-hold-delegated-unsettled` (the renewal settle off by design) it
fired on writes that were never acknowledged and never reached the log: the
delegate was cut off, the root ended the generation itself (a reclaim of an
unrenewed delegation, an outwait, or an end for a forward), the next holder
was granted and acknowledged, and only then the held write committed locally,
past the end, where the delegate's own session voided it; the root refused its
replay and the client was told `LockLapsed`. Four seeds in 60,000 on main
(12914, 13059, 13421, 24342) and two more (41931, 59476) on the R4 tree. The
settled label is clean on all six. No acknowledged write was lost: no delegate
answers from its own disk alone, an answer waits for the root's append, and
the root appends no row past its end.

**Decision**: a landing is skipped when all of these hold: its client was
never answered `Accepted`; its row `(gen, idx)` lies past the cut the log
carries for the generation (`idx > through` of its `DelegateNodeEnded`, not an
operator's abandon) and its rid is not executed in the replayed log; and the
root set the end, which means that no release note of the delegate (or of the
root's own holder) for the generation reached the root before the root applied
the end. A note that arrives after the end did not cause it. Where a release
note came first, the end is taken as the delegate's whatever cut it named,
because the root writes its own cursor as the cut, which for a sealed release
can lie below the cut the delegate reported. Every skip is counted
(`LockCounters::held_landings_voided`), and those the judgement would have
failed (`held_violations_voided`) apart, both printed in `SWEEP-HELD`; the
pins assert the second. A reported cut that misses a pinned write (the
release-settle control) is still judged, as is an accepted write, a row inside
the log and a generation with no end in the log.

Deviation from the diagnosis: only release notes are tracked as delegate-reported
cuts, not a renewal's stream head, a lock position or a lock release floor. A
generation a root reclaims ends at its cursor, which is those heads' last
value, so the omission is on the safe side only if the reclaim path is the
one that ended it; the sweeps below show no landing that the base failed on a
generation with a reported cut being voided.

**Rejected**: forking JuiceFS (Go) — its metadata layer assumes an always-on
service; retrofitting offline-first would fight the architecture. Composing
existing tools (JuiceFS + sync glue) — cannot deliver conflict prevention.
Go — weaker fit: no iroh equivalent (libp2p is heavier, ~70% hole-punch vs
~90%+), and the FUSE/S3/embedded-DB crates in Rust are excellent.

## ADR-2: Metadata plane = S3 CAS + local replicas + leases, P2P as fast path

**Decision**: S3 conditional writes are the only linearizable arbiter; every
node has a full local metadata replica; subtree leases give holders
local-speed writes; iroh accelerates forwarded mutations,
handoff/invalidation, and segment delivery but is never required for
correctness. An empty `MutateReply`, refusal, timeout, or unreachable holder
makes the requester use the S3-backed lease path.
**Rejected**: central metadata service — load-bearing extra infrastructure;
if it's unreachable nothing can lock even though S3 is fine; and the offline
machinery is needed anyway, making the service redundant. Pure gossip/CRDT —
CRDTs cannot express locks (locks are consensus); merge-based systems produce
exactly the syncthing conflicts this project exists to prevent. Raft among
nodes — a 2-of-3 quorum cannot distinguish "laptop offline" from "partition",
and a minority node with S3 access must not be fenced out of reads.

## ADR-3: Content-addressed chunks, not 1:1 path mirror

**Decision**: fixed-size chunks (4 MiB default; per-FS setting, recorded
per file in its manifest so per-path overrides stay possible without
migration) keyed by plaintext blake3; namespace lives in
metadata.
**Rejected**: 1:1 object-per-path (s3fs/rclone/mountpoint style) — renames
become O(size) copies (explicit goal violation), no dedup, no atomic
multi-file ops, multi-writer correctness much harder.
**Consequence accepted**: the bucket is opaque; access control is at
bucket/prefix granularity via IAM credentials only — per-subtree IAM
scoping is not supported (ADR-7).

## ADR-4: Consistency default = close-to-open; strict and relaxed opt-ins

**Rejected**: strict-everywhere (every op pays RTTs; nobody needs it by
default) and relaxed-default (reintroduces conflicts; violates "correctness
first, user opts out").

**Amended by plan 30**: close-to-open now comes in two modes per mount,
`--cto bounded` (the default) and `--cto strict` (ADR-20). Cross-node
`flock`/`fcntl` locks are on by default whenever P2P is on (ADR-25),
rather than being part of an opt-in strict mode. The relaxed mode has
not been built.

## ADR-5: Scale envelope 1–10M files with a format that reaches 100M+

**Decision**: implement/test for 1–10M files, 1–5 TB, 3–10 nodes; partition
the log per subtree (automatic, invisible) and type all manifest entries so
larger scale needs no bucket-format migration.
**Rejected**: all-in-RAM small design (user census already at 10M files);
full 100M+ design now (partial replicas, leveled compaction ≈ 2–3× surface
for problems we don't have).

**Amended by plans 29 and 30**: plan 29 M0a removed the per-subtree log
partitions (automatic split and merge, cross-partition renames); there is
one log. Plan 30 scales writes out with delegated sub-sequencers over
that one log instead (ADR-23).

## ADR-6: Offline designation, not exclusive checkout

**Decision**: `offline <path>` names a *designee* that stays writable when
disconnected; while the designee is reachable everyone writes (foreign
flushes ack through the designee); designation is not a lock.
**Rejected**: checkout-as-lock (original sketch) — blocks other nodes even
while the designee is online, which the use case explicitly does not want.
The ack-through-designee protocol is what makes "everyone writes until the
designee leaves" conflict-free.

## ADR-7: Access control = bucket IAM; no internal user management

**Decision**: bucket credentials are the only identity; no user DB, ACL
mapping, share tokens, or gateway. uid/gid/mode are plain attributes
(NFS-style). Node registry is self-enrollment gated by bucket write.
**Rejected**: internal users + wrapped-key sharing + gateway (earlier
design) — a second identity system to administer; the user chose IAM.
**Rejected**: materialized `exports/` subtree shares (plain-object copies
under an IAM-scopable prefix) — duplicates data, complicates GC, and
presign/ expiry semantics do not fit the content-addressed model well
enough to be worth building.
**Consequence accepted**: no cryptographic isolation between holders of the
same bucket credentials; permissions are cooperative.

## ADR-8: Encryption default = SSE; E2E is a passphrase mode

**Decision**: by default the provider is trusted (SSE + TLS) so credentials
alone fully mount; optional per-FS E2E mode (argon2id KEK → wrapped DEKs in
the bucket keyring) for zero-trust storage.
**Rejected**: E2E-by-default (earlier choice) — incompatible with
"credentials alone = full use" (ADR-7); node-key-wrapped keyrings — an
open self-enrollment registry makes per-node wrapping meaningless.

## ADR-9: Local metadata store = SQLite behind an engine trait

**Decision**: SQLite (WITHOUT ROWID tables, WAL). Benchmarked at census scale
(20.2M records, desktop machine): 1.60 GB (79 B/row), 578K dentry lookups/s,
521K readdir scans/s — DB latency ≈ 2 µs vs ~10 µs FUSE overhead; plus SQL
tooling for fsck/inspect and single-file backup. Engine trait keeps LMDB
(787K/s lookups, 2.5 GB, mmap RSS) as a drop-in read-optimized alternative.
**Rejected**: redb (7× slower load, 4.3 GB, 59K/s lookups at this scale);
fjall/LSM (most compact at 0.66 GB and fastest load, but 4K/s untuned point
reads disqualify it for a lookup-heavy FS); RocksDB (C++ dependency and
tuning burden; fjall represented the LSM class). Bench: `bench/dbbench`.

## ADR-10: Chunk identity = uncompressed plaintext hash

**Decision**: compression (ZFS-style inheritable attribute, zstd all levels,
pluggable codec registry, self-describing object headers) and encryption are
storage encodings, invisible to identity.
**Rejected**: hashing stored bytes — would break dedup across settings
changes, force recompression on attribute change, and make peer serving
depend on encoding agreement.

## ADR-11: Format reservations instead of features

**Decision**: known future mechanisms are *reserved manifest entry types*
(`pack`, `cdc`, `slice-overlay`, inline-manifest prefixes), deliberately
unimplemented. Reserving costs bytes; retrofitting costs migrations. Each
can later coexist with existing data forever (e.g. packed and loose chunks
side by side) — enabling one is a code change, never a repack of history.

**Packfiles** (`pack` = pack hash + offset + length): the tiny-object fix.
The census maps ~10M mostly-small files to ~10M S3 objects of a few KB
median — each paying full per-request latency and cost (a cold directory of
1,000 small files = 1,000 GETs at full TTFB), making GC/fsck LISTs walk 10M+
keys, and interacting badly with storage classes that bill per-object
minimums (S3-IA counts every object as ≥128 KB). Bundling small chunks into
~64 MiB objects (git/borg/restic style) turns those into a handful of ranged
GETs, and packing locality becomes read locality for the prefetcher; dedup
is untouched (chunks stay individually addressed).
**Why deferred**: the write path needs batch/spool/seal, and — the real
cost — GC becomes *compaction*: rewriting packs as their chunks die, a whole
background subsystem with write-amplification tuning (where restic's `prune`
complexity lives). At 10M objects the pain is bounded; not worth it yet.

**CDC chunking** (`cdc`, content-defined boundaries via FastCDC-class
rolling hash, min/avg/max bounds): the content-shift fix. POSIX has no
byte-granular insert (`FALLOC_FL_INSERT_RANGE` is block-aligned only), so
"inserting" means the application rewrites the file with everything after
the edit shifted — a plain overwrite from the FS's view. With fixed 4 MiB
chunks, an in-place 1-byte overwrite of a 1 GB file syncs ~4 MiB, but a
rewrite containing a 1-byte shift changes every downstream boundary — all
256 chunks hash differently, ~1 GB uploads, dedup against the previous
version drops to zero. Content-anchored boundaries land in the same places
relative to the *content* and resynchronize a few chunks past the edit, so
the same rewrite uploads ~2–3 chunks (the local write I/O is identical
either way; CDC saves upload and storage, which is why backup tools that
only ever see whole new file versions rely on it).
**Why deferred**: it complicates offset→chunk mapping (cumulative-length
table + binary search instead of `offset / 4 MiB`), the RMW write path
(re-chunk the edit region), and sparse handling — and it only pays for
shift-heavy rewrites of large files (VM images, mbox, DB files), which the
reference corpus barely contains. If added, it becomes a per-path
inheritable attribute like compression, so only subtrees that need it pay.

The two compose (restic's architecture): CDC decides where chunks *end*,
packfiles decide how chunks are *stored* — hence two independent entry
types.

**Slice overlays** (`slice-overlay`): append small overwrites as
(offset, bytes) deltas on a base manifest instead of rewriting whole
chunks — a random-write amplification fix for the same large-mutable-file
workloads; same verdict.

## ADR-12: Safety never depends on failure detection

Heartbeats and RTT measurements drive UX and source selection only. Every
write requires an unexpired authority chain (lease TTL, delegation ack,
epoch promise) — correctness is preserved under arbitrary partitions,
including the all-writers-on-LAN continuation epoch (all-members rule, not
majority; see DESIGN.md §5.3).

**Amended by plan 30**: heartbeats and silence now also drive liveness
decisions: a backup seals and takes over after holder silence (ADR-21),
and with `epoch_slack > 0` a TTL takeover needs heartbeat promises
(ADR-22). Neither makes safety depend on detection: a seal, a log-slot
CAS or an unexpired promise is what fences, and a false suspicion costs
only availability. The all-members rule becomes `N − f` members with
promises (ADR-22).

## ADR-13: Optional iroh relays; default remains registry-direct

**Decision**: keep iroh `RelayMode::Disabled` as the Constellation default.
Peers dial addresses published in the S3 node registry (LAN/VPN topologies).
Operators may opt into n0 public relays or self-hosted relays via
`CONSTELLATION_P2P_RELAY` so nodes with no mutual L3 path (NAT, internet-only
EC2 private IPs vs off-VPN laptops) can still form the P2P fast path.

**Rejected**: enabling n0 relays by default — would send encrypted traffic
through third-party infrastructure without an explicit operator choice, and
most Constellation fleets already share a VPC/VPN where direct dialing works.
Global pkarr/DNS address publishing (iroh `N0` preset) — the registry remains
the only peer directory and trust root (DESIGN.md §8).

**Consequence**: all nodes that need to talk over relays must share the same
relay policy (same public map, or the same custom URL list + optional token).
Allowlist enrollment is unchanged: a relay only carries bytes between already
enrolled endpoints. A single self-hosted relay (with or without one shared
admission token for all tenants) is the same security shape as n0's public
relays — tenant isolation is registry/IAM/E2E crypto, not relay tokens.
Multiple `shared_token` values are an admission OR-list, not per-tenant
overlays; partition capacity with separate relay URLs when needed. Details:
[P2P relays — shared relays and multi-tenancy](../reference/features/p2p-relays.md#shared-relays-and-multi-tenancy).

## ADR-14: Forward mutations to the lease holder instead of moving the lease

**Decision**: a node without the partition lease sends its mutation to the
holder. The holder validates and journals the operation as the sole
sequencer, then returns the accepted records for the requester to shadow
locally. S3 lease CAS, epochs, and log fencing remain the authority.

**Rejected**: handoff-only operation — alternating writers move the lease on
every burst and pay flush plus CAS latency. Multi-appender or CRDT metadata —
either weakens the single ordered history or requires conflict semantics the
filesystem is designed to avoid. Per-node partitions — path placement would
leak into the namespace and cross-node operations would become distributed
transactions.

**Amended by plan 30**: forwarding is exactly-once (ADR-18), the
requester's shadow is recoverable speculation (ADR-19), what an
acknowledgement means depends on the durability layer (ADR-21), a
requester with no P2P path forwards through the S3 inbox (ADR-24), and
a forward goes to the owning sequencer, which may be a delegate
(ADR-23).

## ADR-15: Holder-driven placement, no election

**Decision**: the current holder computes
`cost(candidate) = sum(ops_writer * RTT(candidate, writer))` over recent
writers and offers the lease to the lowest-cost direct-path writer when the
improvement passes hysteresis and dwell limits. The holder already owns the
right to sequence the transition, so no election protocol is needed.

**Rejected**: CPU load or S3 distance as placement inputs — forwarding cost is
the latency between writers and sequencer; S3 shipping remains asynchronous,
and CPU is not currently the limiting signal. A distributed election adds
failure and tie-breaking states without adding authority.

**Amended by plan 30**: this still places the root lease. Placement of
subtrees on their dominant writers, by the root, is ADR-23.

## ADR-16: Scratch directories are explicit and node-private

**Decision**: only directories marked `user.constellation.scratch=1` contain
node-private entries. Their local create/write/unlink operations produce no
shared metadata. Renaming a regular file out is the explicit Publish boundary;
unsupported boundary crossings fail rather than partially sharing state.

**Rejected**: implicit deferred-create based on filename or write pattern —
applications and peers could not tell whether a path was shared, crash
recovery would have to infer intent, and close or rename could unexpectedly
publish temporary files.

## ADR-17: Segment payload push is an accelerator; S3 remains the source

**Decision**: `SegmentPublished` includes compressed segment bytes when they
fit the gossip budget. Receivers may apply the payload immediately, while the
same segment is still committed and recoverable from S3.

**Rejected**: treating gossip delivery as the commit or only copy — offline
and P2P-disabled nodes would lose history, retries would need a new durable
protocol, and ADR-2's single S3 authority would no longer hold.

**Superseded by ADR-20 (plan 30 M7)**: `SegmentPublished` gossip no longer
carries segment bytes; it is a hint to tail now. Followers receive the
log over direct streams from the holder (`LogSubscribe`), and S3 remains
the source. The rejection above still holds.

---

The ADRs below come from plan 30 ([write-path resilience and
scale-out](../plans/v1/done/30-write-path-resilience-and-scale-out.md)).
Each gives the context, the decision, its consequences, the alternatives
rejected, and where it lives. The plan's §2 hard constraints (portable
S3 only, one bucket, single-node degradation, no WAN round trip on every
write, safety independent of failure detection) bind all of them.

## ADR-18: Exactly-once forwarding with request ids

**Context**: before plan 30, a forwarded mutation whose reply timed out
was re-executed through the lease path. If the holder had executed it,
the second execution saw its own effect: `O_EXCL` create, `mkdir` and
`link` returned `EEXIST`, and `unlink`, `rmdir` and `rename` returned
`ENOENT` (plan 30 bug A). Lock-file protocols such as git's `index.lock`
failed and left stale locks behind. A slow holder (suspend, I/O stall,
WAN jitter) was enough to trigger it.

**Decision**: apply RIFL (SOSP'15) to forwarding.
- Every `MutateOp` gets a request id `Rid { node, incarnation, seq }` at
  the top of `mutate_op_rebasable` and keeps it on every path: local,
  forwarded, retried, replayed or sent through the inbox.
  `incarnation` is persisted node-locally and bumped at every mount
  before serving.
- Executing an op appends `LogRecord::Completed { rid }` in the same
  transaction as the op's records, and a shipped segment never splits a
  transaction. Replay records the rid's outcome in a node-local
  `completed` keyspace on every replica.
- The sequencer answers a rid it already executed from an in-memory map
  of recent outcomes or from `completed`, and never executes it again.
- A timeout, transport error or `Busy` leaves the op *in doubt*. The
  requester retries the same rid: the same holder (three attempts with
  backoff), then a redirected holder, then the lease path. After tailing
  to head, the lease path looks the rid up in `completed`. Only an
  explicit refusal ends an op without executing it.
- Coverage rule: an in-doubt op may be resolved only against a
  `completed` table that has seen every segment since the op was first
  sent. Log GC keeps every segment younger than
  `CONSTELLATION_COMPLETION_RETENTION_S` (default 900 s), whatever the
  head commit says. The client deadline (twice the lease TTL) keeps an
  in-doubt op far inside that window; an op still in doubt at its
  deadline fails with `EIO`, never with a re-execution — *settled* first
  since plan 43 C2 (below).

**Consequences**: every mutation carries a rid, and every executed op
adds one small `Completed` record to its segment. A definitive refusal
is an outcome too: it is journaled as `Refused { rid, errno }` (plan 30
M13 for the inbox, M9 for P2P forwards and delegates), so a second
execution of the rid answers the same errno instead of re-evaluating
the op against a state that may have changed. A transient refusal (a
stale manifest base) is not recorded; the requester rebases and retries
under a new rid. The same identity makes stranded-op replay (ADR-19),
backup re-shipping (ADR-21), inbox drains (ADR-24) and delegate replay
(ADR-23) exactly-once without further machinery.

**Amended (plan 43 C2g, 2026-11-01; §5.3 item 5, §11 Q9, Q15, Q21 (b),
(e), (j))**: an op settles before its client hears `EIO`. Its own attempts
end a settle window before the deadline (a quarter of it, derived: no knob);
then a *settle* of the rid — a `settle` flag on the forward, the inbox op and
the lease path, not a new op — goes the op's ordinary route from its one
client entry. Every sequencer treats it like the op it carries (ownership,
recall, a delegate's grant, the takeover gate), never waits for its `deps`,
and answers the rid's outcome, or journals `Refused { rid, ABANDONED_CODE }`
(`ABANDONED_CODE = Code::Canceled`: no new portable code, the errno table has
no hole) and answers `MutateOutcome::Abandoned` once the row is committed.
Every dedup site maps the refusal to `Abandoned`; the engine answers `EIO`.
A settled `EIO` means the op did not and will not take effect: any other
copy executes only at a later sequencer in force for its keys, which holds
the refusal first (its `completed`, a takeover's re-shipped tail, a
delegation's drained stream). No answer within the window is the unsettled
`EIO` (in doubt, as before; counted). An op that never left its node is
settled there at once. An answer in a continuation epoch's hold is the
hold's, uncommitted (C2f): its settled `EIO` is as strong as the hold.
*Amended (plan 46 M1.2 step 13)*: the window is the least. A root that holds
the settle for a generation's outwait says how long (`Held { outwait_ms }`)
and the client moves its second deadline past it, capped at the settle's
start plus two windows, a reclaim horizon and a seal window (67 s after it
with the defaults instead of 30 s: 37 s more).
Rejected: a second full deadline for the settle (240 s to an `EIO`), and a
`MutateOp::Abandon` (it would reach the fast path, the replay queue and the
inbox format).

**Rejected**: a longer forward timeout (it narrows the window but cannot
close it, and makes a dead holder cost more). Idempotent op rewriting,
such as turning a retried `O_EXCL` create into "succeed if it exists"
(wrong when another client created the name in between). Holder-side
dedup without durable completions (a takeover loses the dedup state,
which is exactly when retries happen).

**See**: plan 30 §M2; [Forwarded
mutations](../reference/features/forwarded-mutations.md#exactly-once-identity-and-in-doubt-handling);
[`crates/meta/src/rid.rs`](../../crates/meta/src/rid.rs),
[`crates/meta/src/record.rs`](../../crates/meta/src/record.rs),
[`crates/authority/src/core/client.rs`](../../crates/authority/src/core/client.rs),
[`crates/authority/src/core/holder.rs`](../../crates/authority/src/core/holder.rs);
model `crates/model/tests/today_bugs.rs`.

## ADR-19: The replica is a log prefix plus explicit speculation

**Context**: a requester applied an accepted forwarded op to its replica
at once, and a holder executed ahead of shipping. If the holder died
before shipping and another node took over, those effects never reached
the log but stayed in replicas for good (plan 30 bug B). A requester
could publish them in a commit that a fresh node then bootstrapped from.
A requester that became the next holder validated new ops against the
phantom state and answered `EEXIST` for a name that never existed.

**Superseded in part by [ADR-40](#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay)
(plan 46 stage 2)**: the capture and before-images stay (recovery still
rolls back from them), but the server's *replay by rid* of stranded ops
goes. An unacknowledged stranded op has one copy, its requester's retry;
an acknowledged row is never stranded on a node with write-eligible peers,
and a singleton's or an operator-abandoned row becomes a conflict copy
exported by the node that holds its data, not a replay.

**Decision**: every effect a node applies ahead of the durable log is
*speculation*, captured with its before-images so it can be taken back.
- The one funnel every `ns` write goes through records the before-image
  of each key (and the usage delta) in a node-local `spec` keyspace, in
  the same transaction. Kinds: a requester's shadow, an `Exists` hint, a
  holder's unshipped transaction (`Local`), and, while older speculation
  is outstanding, a tailed segment kept as redo material. Pre-S3
  streamed records (ADR-21) and delegate transactions (ADR-23) are
  speculation too.
- Speculation retires when the log confirms it: a shadow on its
  `Completed { rid }`, a hint when the applied position passes its
  floor, a local transaction when it ships.
- A segment from a later epoch *strands* older-epoch speculation, and a
  deposition strands a holder's unshipped journal. Recovery rolls back
  to the earliest stranded entry, redoes what still stands, and replays
  the stranded ops **by rid** through the current sequencer. ADR-18
  makes the replay exactly-once. A replay the log no longer admits is a
  genuine conflict, materialized as a `.constellation-conflict/` copy.
- A takeover gate keeps a new holder's view closed until it has shipped
  an epoch marker (which fences the old epoch in the log) and executed
  its queued replays. A new holder never validates against phantom
  state.
- Commits are log prefixes. Only the lease holder publishes (plan 30
  M4), and it substitutes the earliest before-image for every key its
  unshipped journal touched. A node with outstanding shadows or hints
  does not publish.

**Consequences**: deposed-holder reintegration no longer classifies a
stranded branch against a side replica: it is rollback plus replay by
rid, and only true overlaps become conflict copies. Holder capture costs
a before-image write per journaled transaction. It passed the milestone's
10% performance gate and stays on. `CONSTELLATION_HOLDER_CAPTURE=0` was
the internal fallback, which rebuilt a deposed holder from the shared log
instead; it was removed on 2026-10-31 (plan 43) because the off path no
longer kept the invariants: in the simulation it lost and duplicated
acknowledged writes, for a root and for a delegation. Capture is always
on; the rebuild remains for the rows a deposition's strand leaves. The Stateright model's `commits_are_log_prefixes` and
`converged_at_quiescence` properties hold under the `Recovery` variant.

**Rejected**: rebuilding the replica from the head commit after every
takeover (correct but O(namespace) per failover, and a requester would
still lose its own acknowledged writes). Deferring a requester's shadow
until the segment arrives (read-your-writes then waits on S3 shipping).
Recording speculation outside the funnel (every new write path would be
a new place to forget it).

**See**: plan 30 §M3, §M4;
[Forwarded mutations — speculation and stranded-op recovery](../reference/features/forwarded-mutations.md#speculation-and-stranded-op-recovery);
[`crates/meta/src/store/spec.rs`](../../crates/meta/src/store/spec.rs),
[`crates/meta/src/store/ns.rs`](../../crates/meta/src/store/ns.rs),
[`crates/authority/src/core/replay.rs`](../../crates/authority/src/core/replay.rs);
model `crates/model/tests/holder_side.rs`.

## ADR-20: Positions, session guarantees, and two close-to-open modes

**Context**: reads had no freshness barrier. `open()` did no
revalidation, so close-to-open was really bounded staleness, and every
session anomaly (a node not seeing its own refused create's winner, for
example) needed its own point fix. Cross-node visibility after a write
burst measured p50 16 s and p99 21 s on EC2 (plan 30 M7 later found
that this run largely measured the benchmark, whose pollers started
only after the writer finished; the M16 EC2 campaigns re-measured it
with concurrent pollers at p50 28–34 ms on AWS and about 210 ms on OVH,
see [RESULTS.md](../../bench/remote/RESULTS.md#plan-30-real-s3-results)).
Follower delivery rode
gossip payloads (ADR-17), which were capped in size and fell back to S3
for anything larger.

**Decision**:
- **Positions.** Every mutation reply carries the position it was
  evaluated at: the log sequence, plus the unshipped journal position
  `(epoch, jseq)` when it had one, plus per-delegation stream positions
  (ADR-23). A node keeps an `observed` watermark of positions whose
  effects it has not installed locally (a refusal, an `Exists` without a
  hint, an op that waited for the log).
- **Session guarantees.** Every FUSE read (`lookup`, `getattr`,
  `readlink`, `open`, the first `readdir` chunk, `getxattr`,
  `listxattr`) waits until the replica reaches `observed`, unless
  speculation already covers the keys it reads. The wait is bounded by
  `CONSTELLATION_SESSION_WAIT_MS` (2 s); on timeout the read answers from
  the replica and is counted as degraded. This gives read-your-writes
  and monotonic reads per node.
- **Direct log streams.** The holder serves its shipped segments to
  subscribers over direct QUIC streams (`LogSubscribe`), applied through
  the tail path with fencing. Gossip carries only hints, membership and
  digests. A lost or slow stream falls back to S3 tailing. This
  supersedes ADR-17.
- **Two close-to-open modes**, per mount (`--cto`):
  - `bounded` (the default): an open reads the local replica, which
    follows the log within the visibility bound; the session guarantees
    still hold per node.
  - `strict`: an open, lookup or first listing on a node that is not the
    sequencer sees every close another node completed before it began.
    It asks the owning sequencer for a position (**ReadIndex**) and waits
    for its replica to reach it. The answer may carry a short **read
    delegation** on the inode, under which later opens are local until
    the sequencer recalls it. The sequencer recalls every delegation on
    what a mutation touched before it acknowledges the mutation.
    Delegations are capped by the lease and time-bounded with the
    lease's margin, so a partitioned reader loses them by itself.

**Consequences**: a node never answers a read from a state older than
one its client has already seen. Strict mode costs nothing on a single
node, about one round trip on a first open on a LAN, and one WAN round
trip for a write-then-open cycle across continents, the minimum strict
close-to-open allows at that distance. A writer whose file is delegated
to a silent reader waits up to the delegation's TTL plus the lease
margin (6 s at the defaults). With P2P off there is no ReadIndex: a
strict open tails S3 to head, so the sequencer's own unshipped writes
are visible only after its next ship. The default stays `bounded`,
decided from the EC2 measurements in ADR-30. The first
visibility root causes found were a ship blocked behind the whole upload
pass, an `fsync` drain behind the bulk upload queue, and the kernel's 1 s
cache TTL; all three are fixed.

**Rejected**: revalidating every `open()` against S3 (an S3 round trip
per open, and S3 is not where a sequencer's unshipped writes are).
Revalidating against a reader's own replica alone (a reader cannot know
what it has not received without asking the sequencer). Installing the sequencer's
inode record as a hint in the ReadIndex answer (a later segment of an
older write could regress it; a per-read position floor is used
instead). A relay tree for log streams (not needed at the tested scale;
the holder serves every subscriber and drops slow ones to S3).

**See**: plan 30 §M6–§M8;
[Close-to-open modes](../reference/features/cto-modes.md);
[`crates/meta/src/session.rs`](../../crates/meta/src/session.rs),
[`crates/meta/src/readdeleg.rs`](../../crates/meta/src/readdeleg.rs),
[`crates/authority/src/core/readindex.rs`](../../crates/authority/src/core/readindex.rs),
[`crates/authority/src/core/stream.rs`](../../crates/authority/src/core/stream.rs);
models `crates/model/src/positions.rs`, `crates/model/src/cto.rs`.

## ADR-21: Layered durability and seal-based failover

**Context**: an acknowledgement existed only on the holder until S3 had
the records. A holder that died before shipping stranded what it had
acknowledged (bug B, fixed by ADR-19 as replay), and every writer waited
out the lease TTL (30–60 s) before anyone could take over. The fix had
to respect the topology: a synchronous copy on a peer across an ocean
would put a WAN round trip on every write (plan 30 §2, constraint 4).

**Superseded in part by [ADR-40](#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay)
(plan 46 stages 1–2)**: Layer A (`Local`, an acknowledgement resting on
the holder's disk, replayed by rid after a takeover) survives only for a
singleton. Layer A answers alone only as a singleton whose roster lists no
write-eligible peer ([ADR-50](#adr-50-a-root-answers-alone-only-when-one-roster-object-lists-no-write-eligible-peer)). A node with write-eligible peers and no backup in budget
answers under a sticky non-stealable grant (final) or waits for the
archive; `AckPolicy::Local` and `ack=local` go. Layers B and C are
unchanged.

**Decision**: durability comes in layers, matched to the topology.
- **Layer A (always, no added latency).** Requesters keep what they
  were acknowledged and replay it by rid after a takeover (ADR-18,
  ADR-19). The lease's `ack_policy` is `Local`.
- **Layer B (only when a peer is within an RTT budget).** The holder
  picks up to `CONSTELLATION_BACKUPS` (1) backups among write-eligible
  peers whose measured RTT is within `CONSTELLATION_BACKUP_RTT_BUDGET_MS`
  (5 ms), preferring the one connected longest. It streams whole journal
  transactions to them and acknowledges only what every backup listed
  in the committed lease object holds (`ack_policy = Backup`). Appends
  are pipelined, which group-commits whatever is journaled meanwhile.
  A backup that stops acknowledging is removed by a lease CAS before
  the holder acknowledges anything further without it; a new backup is
  streamed the unshipped tail and CASed in once it has caught up.
- **Seal-based failover.** A backup that hears nothing from the holder
  for `CONSTELLATION_BACKUP_TAKEOVER_MS` (1.5 s) persists and fsyncs
  "epoch *e* sealed" and refuses further epoch-*e* appends. The old holder can then
  collect no write-all acknowledgement, so it can acknowledge nothing
  more. The backup CASes the lease to epoch *e*+1, tails S3 to head,
  re-ships its backup tail deduplicated by rid, and opens.
- **Layer C (opt-in): `ack=s3`.** `fs create --ack-policy s3` (its
  default is `CONSTELLATION_ACK`) acknowledges a mutation only once its
  segment is CAS-created in the log, group-committed per sync round.
  The policy is the filesystem's, for every mount and tenure (M16: a
  per-mount `--ack` could only apply to the tenures its own mount
  acquired, since an acknowledgement is the sequencer's; a `--ack s3`
  requester forwarding to a `local` holder got local acknowledgements.
  It was removed rather than honoured per request).
  Any peer may then take over a silent holder before the TTL: the next
  log slot's create-if-absent CAS fences the old holder. `--fsync-mode
  s3` is the older, per-`fsync` form of the same guarantee.
- **Observers.** Under `Backup` and `S3` the holder does not answer a
  read or an op from state that includes acknowledged-but-not-yet-durable
  effects of other clients, so no client ever observes an effect that a
  failover could roll back.
- **Pre-S3 streaming.** Backup-acknowledged transactions are streamed to
  log subscribers ahead of S3, as speculation (ADR-19), so visibility
  does not wait for the bucket.

**Consequences**: a single node and a cluster of distant peers behave as
before (Layer A, TTL failover). A cluster with a peer in budget adds one
LAN round trip per acknowledgement and fails over in about 1.5 s (as
measured on the test host) with nothing acknowledged lost. `ack=s3` adds
one S3 round trip per group commit and needs P2P for its fast takeover;
with P2P off it gives durability but TTL failover. Safety never depends
on the timeouts (ADR-12): the seal and the log-slot CAS are the fences.
A fast takeover cannot be gated by an epoch's promises, so a
continuation epoch never carries an `S3` lease, and carries a `Backup`
lease only when every listed backup is a member (ADR-22).

The durability contract (M16) is plan 30 §3's single-failure one.
"Persisted" means committed to the node's fjall store
(`PersistMode::Buffer`): it survives a crash of the process, and the
kernel writes it back within seconds, but a power loss or kernel crash
can drop the last commits. What *safety* rests on is synced before it
is acted on — a promise and the epoch join gate, the epoch's persisted
state, a seal, the read-grant horizon — so a power loss makes a node
forget work, never a promise. Backup appends are committed, not synced:
a `Backup` acknowledgement survives any failure of the holder (power
loss included, as long as a backup's OS keeps its copy until the
takeover re-ships it) and any failure of a backup (the holder still
has it), but not a power loss of the holder and every backup together.
That is a correlated failure, outside the contract; `ack=s3` covers it.
An fsync per append would put a disk flush on every Layer B
acknowledgement, the latency the layer exists to avoid. One backup
survives one failure.

**Rejected**: a synchronous backup regardless of distance (a WAN round
trip on every write). A majority quorum of replicas (Raft-style) inside
the cluster (it cannot tell a sleeping laptop from a partition, ADR-2,
and adds a second arbiter beside S3). Failover by failure detection
alone (a false suspicion would create two writers; the seal makes a
false suspicion cost only availability). A per-backup snapshot on
addition (streaming the unshipped tail is enough and needs no extra
format).

**See**: plan 30 §3 and §M9;
[Durability and failover](../reference/features/durability-and-failover.md);
[`crates/authority/src/core/backup.rs`](../../crates/authority/src/core/backup.rs),
[`crates/meta/src/store/backup.rs`](../../crates/meta/src/store/backup.rs),
`lease.rs` of `replicix-objcas`
(`AckPolicy`); model `crates/model/src/backup.rs`.

## ADR-22: Flexible-quorum continuation epochs with promises

**Context**: with one bucket (ADR-27), a continuation epoch is the only
way to keep writing through a bucket outage without an offline
designation. The rule was that the epoch must contain *every*
write-eligible node (DESIGN.md §5.3), because any missing node might
still reach S3 and take an expired lease. As the node count grows, an
epoch becomes impossible to form: one sleeping laptop blocks everyone.

**Decision**: a per-filesystem slack `f` (`epoch_slack`, set with
`fs create --epoch-slack` or `fs set epoch-slack`, default 0).
- An epoch needs `N − f` members of the write-eligible roster.
- A *promise* is a node's persisted word that it is in no open epoch and
  joins none for a while, a duration on its own wait clock, made for one
  lease key (plan 43 C7b: it names the key, so no clock of another node
  is compared). It is written to `heartbeat/<node>` after being persisted
  locally, and only on demand: when a would-be taker asks over P2P, when
  the node's own observation of a foreign lease key ran out and nobody
  can ask it, or when its slack changes.
- A node joins an epoch only once its own last issued promise has run
  out on its wait clock, and publishes no promise while its epoch is
  open.
- An S3 takeover of an expired lease that another node held needs at
  least `f` *other* roster nodes with evidence for the lease key it
  claims (a heartbeat naming the key, or a P2P grant to a request sent
  after its own observation of the key ran out). A taker's `f` promisers
  and an epoch's `N − f` members must share a node, which would have to
  be in no open epoch after the key's lease had ended and yet a member of
  an epoch that formed before.
- The promise TTL is at most a quarter of the lease TTL, so members'
  promises run out well before the leases an epoch wants to carry.
- A taker honours the largest slack any roster node advertises, so a
  change of `f` is safe while it propagates.

**Consequences**: with `f = 0` nothing changes and no heartbeat object
is ever written; a TTL takeover costs one `heartbeat/` LIST. With
`f = 1` a three-node cluster keeps writing through a bucket outage with
one node missing, and the steady state writes no heartbeat at all.
The price: a TTL takeover by a node that reaches S3 now needs `f`
promises, so `f` close to `N` can block TTL failover while a crashed
holder stays away (`fs set` refuses `f ≥ N` and warns when
`f > N − 2`); an admin `leave --node-id` fences the retired node's
leases (on a member of a frozen epoch that the dead carrier carries it
fences without retiring, and the root that then takes over retires it:
ADR-61). Writes inside an epoch are acknowledged on the hold owner's disk
alone. A member that can still reach S3 declines to join. A node that
enrolls during an epoch is a known gap.

**Rejected**: majority epochs without promises (a minority node with S3
access could legally take an expired lease: two writers). A steady
heartbeat refresh (it costs PUTs forever for an event that may never
happen). A second bucket as a witness (ADR-27).

**Amendment (capture under an epoch hold)**: the hold owner's epoch
journal is speculation in ADR-19's sense — captured with before-images,
under the epoch its flush will ship under: the carried lease's epoch
for the carrier, the next epoch for a member that took the hold over
(what its flush CAS on the carried object grants; nothing else can
touch that object while the epoch is open). Since M5 the hold had set
the capture epoch to 0 and journaled uncaptured, so the ship plan after
the close, unable to tell what depended on a transaction deferred on a
member's chunk, deferred everything after it: one member away with the
only copy of a chunk stalled the whole cluster's log at its pre-epoch
head. Now the plan skips exactly that transaction and its dependents
(a refusal counts as depending on the keys it observed), the publisher
substitutes, a deposed hold owner rolls back and replays by rid, and a
member gone for good is an operator decision: `repair drop-held <ino>
--remote` drops the write into a conflict copy whose refusal ships —
members' streamed copies and the requester's shadow roll back on it.
Consequences on the rules above: a member's streamed copy of a
transaction the tenure shipped past without naming is rolled back
(it was dropped), never confirmed; a stream-ahead a member already holds
is not installed again; a handoff whose flush cannot drain the journal
is declined (the deferred rows would bounce between epochs); a round
that shipped nothing does not follow itself at once.

**Amendment (2026-11-18: the release record is written off the core step)**:
the rule of 670e57d3 stands: the lease a release CAS is about to replace
is durable in `local["lease_released"]` before the CAS goes out. The
write (the key, then a sync of the whole journal, 70-394 ms on a loaded
disk) no longer runs inside the core's step, where it stalled the node's
events and the lapse measure: the core sends `Action::PersistReleaseRecord`
and parks the job (`Phase::PersistRelease`), the driver writes and syncs
on the blocking pool, and the CAS goes out in the step of
`Event::ReleaseRecordPersisted`, which re-enters the release. Writes of
the key are serialised (one in flight, latest wins), and the waiting
phase counts as a lease CAS in flight. A crash at any point leaves
either no record and no CAS, or a record without a CAS (the conservative
side: the node owes a move it did not need to); never a CAS without a
record. The sync's duration is not exempted from the step lapse (the
core is as blind during it as during any stall), it is moved out of the
step.

**Amendment (2026-11-18: a release in doubt whose re-read fails stays fenced until a read resolves it)**:
56085d00 made a release CAS that failed without an answer re-read the
lease: landed completes the release, ours keeps the lease, another's
deposes, and, as a matter of liveness only, a re-read that failed too gave
the lease up at once. That left the object naming a node that held
nothing, and a continuation epoch that formed in the same cut carried a
lease no node claimed: it refused writes, and the peers' settles found no
sequencer (the I4 count of `locks-unlinked-delegated-blips+unsettled`,
seeds 64, 391, 1477). The give-up was never an integrity rule; the
integrity rules are the three the release keeps (fenced until the lease's
state is known, no hold on a lease that may be released, the record before
the CAS), and this amendment keeps all of them.

The rule: a re-read that fails too does not give the lease up. The node
stays the named holder, `releasing` (every fence of a release in flight
holds unchanged: nothing new is admitted, no grant or delegation is
renewed, no epoch hold is adopted, an activation carrying the lease owes
the move), and looks for the lease's state until it is known. It re-reads
its own on a backoff and asks every reachable peer to read the lease
(`LeaseProbe`/`LeaseProbeReply`), and answers the forwards it is asked
`Held`, never `Busy` or `NotHolder`, executing nothing.

What ends the wait (amended 2026-11-19, the maintainer's decision: the fence
is safe):
- The release landed (an own or a peer's read shows the lease released by
  this node): complete it.
- Another holder, a later epoch or no object (an own or a peer's read):
  deposed. Final either way: the tag such a read shows differs from the one
  the failed PUT carries, so nothing of this node's can undo it.
- The node's own re-read shows the lease standing, the first one included
  (the maintainer's rule: only the node's own CAS lifts the fence): the node
  enters the wait if it is not in it and renews the lease with a CAS on the tag that read returned (`Phase::ReleaseRenew`) and the
  fence is lifted, the held lease and its renewed tag kept, when that CAS
  lands. The renewal moves the lease object, so a lease a continuation epoch
  carried is no longer the one the node holds: no hold is adopted on it
  (`epoch_hold_after_kept_release` matches the carried lease), the epoch closes
  on the lease's move and the node goes on as the S3 holder. A conflict reads again; no answer leaves the wait as it was.
- A peer's read that shows the lease standing decides nothing. It informs the
  wait (the node keeps answering `Held` and looking) and never lifts the
  fence or adopts the epoch hold.

Why a read that shows the lease standing is not enough: the failed PUT is
still a request in flight, not a request that was dropped. A send error can
follow written bytes; a request orphaned by a closed connection can be
delivered when the path heals, seconds after a later request of the same node
was served, and S3 applies it if its precondition (the held tag) still holds.
A peer's read says nothing about this node's path, and it is used exactly when
the node's path is cut while the peers' is not. The simulation's
`Fault::TimeoutThenApplied` (error now, applied later) shows it: with the
peer's read lifting the fence (248abc82) seeds of `flex-tight-late-applied`
end with an epoch hold on one node and a usable S3 lease on another (I1);
with a lifted fence on the node's own read alone, 11 of 1,500 do. A CAS of the
node's own changes the object's version, so the failed PUT can never apply
after it. This holds for every own read of a release in doubt, the first one
made at once after the failed CAS too: it is served earlier than any other and
the late PUT is the likelier still to be on its way
(`flex-tight-late-applied-nocut`, where the first re-read succeeds, fails "two
authorities at once" without the renewal). Where the node may not wait (a
shutdown, an epoch hold, no honour left) it gives the lease up instead of
keeping it. A release that failed with a conflict was answered: no late PUT
is behind it, and its re-read keeps the lease on the read alone. A renewal
sent before a give-up may have landed without its answer: the give-up covers
its expiry (`PromiseState::given_up_renewed`), so an epoch carrying it has a
given-up lease, refuses writes and is owed its move.

The bound: the wait ends at the first conclusive read, or when the held
lease's honour runs out (`honour_left <= expiry_margin`), where the old
give-up runs unchanged (the `given_up` mark, the owed move, `EROFS` if the
epoch now refuses writes). A read handled after that end (a late core, a late
reply) does not count: it gives up too. A shutdown flush gives up at once,
queued before the wait or after it, as does a release that runs under an epoch
hold. The record is durable before the CAS and nothing is written during the
wait, so a crash restarts on the conservative side. The retry interval is
`deadlines::release_reread_retry_ms`.

The cost, all of it latency, none of it bounded by more than one lease TTL
(the honour end), and none of it a different kind of cost: a node whose
release CAS is in doubt and whose own S3 path stays cut while a peer's does
not (or whose peers all fail their reads, or which has no reachable peer, or
whose CAS the driver refused locally because a write landed before it) waits
up to the honour end instead of one failed read. While it waits the job slot
is taken (operator flushes and the handoff's answer queue behind it), no
backup reconfiguration starts (`lease_cas_in_flight`), the root's lease reads
are not open (`releasing`), no lock grant is renewed under an unmarked
release, and the forwards are answered `Held`. A peer's read that shows the
lease standing no longer shortens the wait: the three seeds this amendment
was made for (`locks-unlinked-delegated-blips+unsettled` 64, 391 and 1477, in
the pin `regression_a_release_in_doubt_waits_and_asks_the_peers`) end through
the node's own re-read and renewal. Seed 1045 is not on this path (its
re-read succeeded and found the release landed).

The probe's framing: `LeaseProbe` carries a bare payload on an
unsigned stream, and its `requester` is bound to the connection's
enrolled key like every claim field (`claimed_node_id`): a probe naming
another node than its sender is dropped before the service sees it.

**Amendment (2026-11-19: the single-authority oracle's definition)**:
the sampler's `single_authority` means that at most one live node *could
acknowledge a write now*, the definition of the model
(`crates/model/src/flex.rs`). An epoch hold always could; an S3 holder
could while its lease is usable on its own clock. The model has no
release. One state is outside the definition: the release CAS is out
(`Core::release_cas_out`: `releasing`, job in `Release` or
`ReleaseReread`). From the send on S3 may already have let go, so a peer
may claim at once (this ADR, 670e57d3), and the releaser is fenced
(`open_for_new_mutation` is false, the fast path refuses, forwards get
`Busy`/`Held`, no delegation is renewed). Such a node is not counted
(`Report::fenced_release_samples` counts the samples left out), and the
exclusion rests on the fence, and the sampler checks the published flags on
every sample: a node with its CAS out whose published view still admits new
mutations is called a split brain on its own. That check compares the node's
published flags with each other (on the real core the release implies the
fence, so it cannot fire; `plant_release_admits` only changes the published
bit): it pins the plumbing, not the behaviour. That the fence holds is argued
from the core (`fenced()`) and covered by the core tests. Paused nodes are not excluded. Flush and `PersistRelease`, before
the CAS, still count. The false positive it removes: flex-tight seed 366,
a paused releaser whose CAS had landed while a peer claimed and formed an
epoch. No protocol rule changes. Testing: `docs/how-to-guides/development/TESTING.md`.

**See**: plan 30 §M10;
[Durability and failover — flexible continuation epochs](../reference/features/durability-and-failover.md#flexible-continuation-epochs);
[`crates/authority/src/core/promise.rs`](../../crates/authority/src/core/promise.rs),
[`crates/store-s3/src/heartbeat.rs`](../../crates/store-s3/src/heartbeat.rs),
[`crates/net/src/epoch.rs`](../../crates/net/src/epoch.rs);
model `crates/model/src/flex.rs`. Amends ADR-12's all-members rule.

## ADR-23: Delegated sub-sequencers over one log

**Superseded in part by [ADR-40](#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay)
(plan 46 stage 1)**: a grant goes to a *node* and covers a set of
subtrees under one stream, one group and one cut (`DelegateNode`,
`SubtreeReleased`, `DelegateNodeGroup`, `DelegateNodeEnded` replace
`Delegate { dir, node, gen }`, `Recall`, `RecallCut`, `DelegGroup`); no
delegate is lone; placement is sticky (a long dwell, recall by request)
and far writers hold non-stealable grants released by the holder. The
one lease, one log, the ownership walk, cross-subtree recall instead of
2PC, and the HLC-stamped shared parents stay.

**Context**: one lease and one sequencer for the whole namespace capped
throughput at one node's store writer, and every other writer paid a
round trip to it (a WAN round trip across continents). Only one node
ever ran at local speed. The earlier per-subtree log partitions (removed
in plan 29 M0a) had needed a linked two-record commit, with its own
recovery rule, for every rename across partitions.

**Decision**: keep one root lease in S3 and one log, and let the root
delegate subtrees to their dominant writers over P2P.
- `Delegate { dir, node, gen }` and `RecallCut { dir, gen, through }`
  records keep a replicated delegation table (the end of a generation
  carries its cut: plan 43 C2). Delegations never overlap, and there is
  no sub-delegation. A grant lasts `CONSTELLATION_DELEGATION_TTL_MS`
  (5 s), is renewed by the delegate, and is capped by the root's lease.
- A dentry belongs to the delegation containing its parent; an inode's
  keys belong to the delegation containing its primary link's parent.
  An op whose keys span two owners is cross-subtree.
- The delegate validates against its replica (authoritative for the
  subtree, since every write there goes through it), journals as
  speculation (ADR-19), acknowledges under its own durability layer (a
  backup chosen by RTT to the delegate, or Layer A), and streams its
  transactions in order to the root.
- The root appends a delegate's stream in order, after checking the
  generation, without re-validating. A forward carries `deps` (the
  delegate stream positions the requester has observed), and the root
  appends a transaction only once everything in its `deps` is in its
  replica, so no replica ever holds a record whose causes are missing.
- Cross-subtree ops (renames and hard links across delegations, `rmdir`
  or rename of a delegated root) go to the root, which **recalls** the
  involved delegations first: the delegate drains its stream and stops,
  or is outwaited by its grant's TTL. The root then executes the op
  alone. There is no two-phase commit.
- **Placement** generalizes ADR-15: the root sees every op's origin and
  delegates the *topmost* directory that one node dominates (at least
  70% of its ops over a 30 s window, above a rate floor), recalling
  when the share stays under 50% for a dwell. This follows Ceph's
  finding (Mantle, SC'15) that metadata load should move to its
  dominant writer rather than be spread.
- **Hot shared directories** (plan 30 M12): parent attributes merge
  commutatively (HLC timestamps with `max`, `nlink` as deltas), creates
  and unlinks hold their parent *shared*. (A directory could also be
  split into up to 16 name-hash ranges, GIGA+; plan 46 D5 deleted that, ADR-38.)
- Offline designations are non-stealable delegations: the same
  machinery without TTL expiry.

**Consequences**: a node writing its own subtree runs at local speed and
S3 request counts do not change, since there is still one log. The
cost moves to cross-subtree ops (a recall round trip, or a TTL wait if
the delegate is gone) and to the root, which must stay reachable to
append streams. The root lease stays put while any delegation or lock
grant is live. No delegation exists inside a continuation epoch.
(Hash-range splits of a hot directory, once part of this decision,
measured slower on real names and were deleted by plan 46 D5, ADR-38.)

**Rejected**: per-subtree partitions with their own logs (ADR-5's
original plan; cross-partition ops need distributed commit).
Multi-appender logs or CRDT metadata (ADR-14). Two-phase commit for
cross-subtree ops (recall is simpler and cross-subtree ops are rare in
the target workloads). Spreading load across sequencers by hashing
(it destroys locality; every writer would pay a hop). Leaseless
optimistic commits (ADR-28).

**See**: plan 30 §M11–§M12;
[Delegations](../reference/features/delegations.md);
[`crates/authority/src/core/delegate.rs`](../../crates/authority/src/core/delegate.rs),
[`crates/authority/src/core/placement.rs`](../../crates/authority/src/core/placement.rs),
[`crates/meta/src/delegation.rs`](../../crates/meta/src/delegation.rs),
[`crates/meta/src/hlc.rs`](../../crates/meta/src/hlc.rs);
model `crates/model/src/delegation.rs` (the model `hotdir.rs` went with the splits, plan 46 D5).
Amends ADR-5, ADR-14 and ADR-15.

**Amended (a stuck core and delegations, plan 41)**: both ends of a
delegation's renewal are steps of an authority core, and a core stuck in
one step (a metadata-store write behind a slow journal write) renewed or
answered nothing, so a delegation was reclaimed and lapsed with both nodes
alive. Two lanes beside the cores keep it: the delegate's, which sends the
renewals the stuck core cannot (`deleg_lane`, registered with the core and
counted as a late answer, honoured from the lane's own send), and, at the
root, its P2P service answering the renewal itself while the root's driver
is stuck (`deleg_lane::answer_root`): the generation's window lives in one
shared table (`DelegWindows`), extended by a `max` by the core and the
answerer alike, and **closed inside the core's step** by whatever ends or
shortens it or after which the core would grant no more (a recall, a seal,
the end, an epoch, the lease gone); the expiry decision reads the clock
inside the table's guard and closes in the same critical section, so a
window extended after a step took its `now` is re-armed, never reclaimed on
the stale read. The answer rests on the lease certificate the core publishes
at the end of every step (usability, the cap by the lease, the freshness rule
of a tenure that can be taken over early, the lease mark) and on a lock side
that has nothing to hand over; it carries no lock content, and the delegate
applies it only as an extension of a grant it already serves. Every
extension is one the core could have made then. Checked by the delegation
model (`Stall`, `LaneRenew`; the lane extending a closed slot, or without the
cap, violates `recall_safety`, the design is clean), the simulator
(`delegated-core-stall-root*`) and the harness (`delegate-store-stall` with
the root stalled). A root with a backup answers only within
`backup_takeover_ms` of a proof of liveness, and a stuck core makes none: the
lane proves its own with one read of the lease object, off the core, dated at
its send and judged by holder and epoch as the core judges its own (plan 41
D3; ADR-25's amendment has the argument). Same pattern for lock grants:
ADR-25's amendment.

## ADR-24: The hybrid S3 inbox for writes without a P2P path

**Context**: with P2P off, or with no path to the holder, every write
from a non-holder had to move the lease through S3. Alternating writers
then ping-ponged it, which capped a P2P-off cluster at 41–57 ops/s and
disturbed the holder's own work for every sporadic write.

**Decision**: a requester with no P2P path to the holder forwards
through the bucket, and moves the lease only when its demand is
sustained.
- "No P2P path" means P2P is disabled, the holder is not in the peer
  directory, or an outage to it (a failed dial, or a transport error
  that evicted the connection) has lasted longer than
  `CONSTELLATION_INBOX_P2P_GRACE_MS` (3 s) with nothing heard since. A
  slow reply on an open connection is never an outage.
- Ops, with their rids, are batched into CAS-created objects
  `inbox/<epoch>/<node>/<n>`. The holder polls each requester's next
  batch with one GET on an adaptive schedule (hot after a hit, a warm
  ceiling for a minute, then the sync loop's idle ceiling) and polls
  nobody it is P2P-connected to.
- Outcomes ride the log: `Completed { rid }`, or `Refused { rid, errno }`,
  plus an `InboxAck`. The requester already tails the log, so it reads
  its outcome there. Recording refusals (later extended to every
  definitive refusal, ADR-18) is required here because a successor's
  drain and a requester's re-submission can both re-read the same rid.
- A requester whose inbox-answered ops in a 10 s window reach 8, or
  whose round trips add up to 1.5 s over at least five ops (the single
  slowest left out), *escalates*: it asks for the lease through the
  ordinary `wanted_by` path and keeps using the inbox until the lease
  arrives. (Plan 30 M13 shipped 20 ops and 3 s; M5 retuned them.)

**Consequences**: a sporadic write from a non-holder costs a few S3
round trips and leaves the lease alone. A create storm still moves the
lease, as before, because Linux serializes creates in one directory:
each op is one sequential inbox round trip, and no batch can form. An
idle P2P-off cluster costs the holder one GET per requester per cold
interval. Cluster locks and `cto=strict` ReadIndex do not use the inbox
(ADR-25, ADR-20). `CONSTELLATION_INBOX=off` restores the pre-plan-30
behaviour.

**Rejected**: the inbox as a full replacement for lease movement. Plan
30 M13 measured it: under a per-directory create storm the inbox cannot
batch and loses to moving the lease. Polling every requester at a fixed
fast rate (S3 cost grows with node count while idle). Unrecorded
refusals on the inbox path: the Stateright model found both a drain
without rid dedup and undeduplicated refusals executing an op whose
caller had been told `EEXIST`.

**See**: plan 30 §M13;
[Forwarded mutations — the inbox](../reference/features/forwarded-mutations.md#the-inbox-forwarding-without-p2p);
[`crates/authority/src/core/inbox.rs`](../../crates/authority/src/core/inbox.rs),
[`crates/store-s3/src/inbox.rs`](../../crates/store-s3/src/inbox.rs);
model `crates/model/tests/inbox.rs`.

**Amendment (2026-11-17: an ended escalation does not move the lease)**:
a link outage that has ended must not move the root's lease; real sustained
demand still does, after the wanted grace. The harness (`delegate-partition`,
under host load) showed the root handing its lease to a delegate whose inbox
escalation had asked while the link was down. Three rules follow.
- An escalation never asks over P2P. Its acquisition asks through S3 only
  (`wanted_by`), which the holder honours after the wanted grace. A P2P
  `LeaseRequest` is served at once, and the first thing heard on a healed
  link was that ask, which the "holder reachable again" rule could not beat.
- A `wanted_by` registration is withdrawn when the escalation ends (the demand
  fell off, or the holder is reachable over P2P again), and only a name the
  escalation itself registered. The withdrawal waits for its own registration
  swap and for any acquisition in flight, skips when a new escalation began,
  swaps on the tag it read (a renewal that wins makes it read again), and is
  tried again with a backoff, a bounded number of times, when S3 fails. The
  holder takes the body's `wanted_by` as it reads it and does not carry over a
  name the body dropped.
- A name an inbox batch gave (`wants_lease`, no S3 record) expires at half
  the wanted grace (and no more than the escalation window) after the last
  batch, with the grace it started. A single batch of a detour cannot then
  carry the grace to its end by itself; the one window left is a holder round
  that releases between the end of a long escalation and the landing of its
  withdrawal (one S3 read and one swap). The durable signal of sustained demand
  is the body registration: it stands until withdrawn, and the escalation's
  acquisition adds it again within `escalate_retry_ms` when it is missing; a
  note that lapses between sparse batches cannot starve a genuine wanter.
- A registration is tracked by a generation. A withdrawal acts only on the
  generation it started with: an answer that comes after a newer registration
  (a new escalation that began, registered and maybe ended meanwhile) leaves
  that registration's state alone, and its own escalation's end withdraws it.
  An escalation that finds its name already listed (a registration whose
  answer timed out and landed late) claims it, unless another acquisition of
  the node owns it; after a registration that timed out in doubt the
  withdrawal reads again, after a wait, until a read shows a lease tag other
  than the one the in-doubt swap was made against (the swap is conditional on
  that tag, so it usually can no longer land), at most eight times, before it
  calls the name gone. The hole is usually closed when the tag moves within
  that bound (a holder renews within half a TTL). It is narrowed otherwise: a
  swap that lands after the bound leaves the name until a later escalation
  claims it. A tag can also repeat (an S3-compatible ETag is the MD5 of the
  body, so a `wanted_by` add and its remove between two renewals restore it;
  a renewal always changes the bytes), and the wait may then end early. In
  both cases the effect is one unwanted lease move after a wanted grace, with
  no integrity loss: the settle writes nothing, and an equal ETag means an
  equal holder, epoch and expiry.

Who holds the lease is still decided by CAS and TTL alone; none of this writes
a holder field.
See [DESIGN.md, leases are sticky](DESIGN.md#one-log-one-root-lease),
[Forwarded mutations — the inbox](../reference/features/forwarded-mutations.md#the-inbox-forwarding-without-p2p),
`crates/authority/src/core/inbox.rs` (`withdraw_wanted`, `noted_ttl`).

## ADR-25: Cluster locks are leased grants from the owning sequencer

**Context**: `flock` and `fcntl` were node-local, so SQLite or any other
lock-based application on two nodes could corrupt data. DESIGN.md's
strict mode (cross-node byte-range locks) had never been built.

**Decision**: `--locks cluster`, the default whenever P2P is on.
- The owning sequencer of a file (the lease holder, or the delegate of
  its subtree or range) grants whole-file shared or exclusive *grants*
  to nodes; byte ranges and lock owners are resolved on the node under
  its grant.
- Grants are leased (`CONSTELLATION_LOCK_TTL_MS`, 20 s), capped by the
  sequencer's own authority, and use read delegations' time discipline:
  the node honours a grant until `sent + ttl − margin`, the sequencer
  outwaits it until `granted + ttl + margin`.
- A node whose grant lapsed fails I/O on the files it holds locks on
  with `EIO` until they are unlocked or a new grant arrives (NFSv4's
  fencing rule), and fences the lock's *owner* (its process and the
  processes it started) on every file of the mount until the owner's
  locks are gone: an application guarding other files with the lock
  (git) must not write on without it. The TTL is long (20 s) so that
  lapses are rare; a crashed holder costs its waiters `ttl + margin`.
  Renewed half-way through its window, a grant is sure to survive a
  *stop* of its holder (a partition, a frozen or dead process: nothing
  in it runs) only up to `(ttl − margin) / 2` (9.5 s), and one up to
  `ttl − margin` (19 s) only right after a renewal, never a whole TTL.
  A stall of the authority core alone (a metadata-store write behind a
  slow journal write) is no longer such a stop: see the amendment below.
- Each mutation of a lock owner carries a fencing token (Chubby's
  sequencer, Kleppmann's argument): its grants, the end of the window
  its node honours them for and what that window had left when the
  operation left the node. A sequencer that holds the grant (its
  minter) judges it exactly, live or ended; any other refuses it once
  its own wall clock reaches the end or its honour clock reaches its own
  receipt plus what was left (plan 43 C7b), so an operation admitted
  before a lapse and delayed past it never lands: safe with either the
  offset below the margin or the operation's one-way delay below
  `2 × margin`. A
  window, not only an id, because the sequencer executing a write often
  did not mint the lock (a delegated subtree under a root-owned lock
  file): checking the window costs no round trip to the minter and no
  revocation broadcast.
- A conflicting request recalls the other grants; a recalled node
  flushes the file's dirty data before it releases. The next grant
  carries a position the new holder waits for, and it drops its kernel
  cache of the file, so lock-protected read-modify-write works across
  nodes. The position covers every file, not only the locked one: a
  release carries the releaser's session frontier (every reply its
  clients got, and a root holder's unshipped journal), the owner joins
  it into every later grant of the file, and the new holder makes it
  its session watermark (EC2 campaign 4 B-1: git's refs under an
  `flock` turn file).
- Grants are cached after the last unlock, so an uncontended re-lock
  costs nothing.
- After a fast takeover, the successor waits out a grace period and
  accepts reclaims; after a TTL takeover every old grant has already
  lapsed. Locks never go through the S3 inbox.
- The grant table moves with a delegated subtree. The handoff rides a
  renewal reply, which the delegation's recall can overtake or which can
  be lost, so the root keeps a copy of what it handed. It re-sends the
  copy with every renewal and takes it back into its own table if the
  delegation ends without returning it. A grace period left at the root
  would not follow the subtree to its next delegate. So a delegation's
  first renewal also carries what is left of any root grace over its
  subtree, for example after a takeover of a released lease.

**Consequences**: lock users get correct cross-node exclusion by
default; workloads that never lock pay one atomic load per I/O; a single
node pays about 10–30 µs per lock/unlock pair. A blocked lock wait
cannot be interrupted (fuser 0.18 delivers no `FUSE_INTERRUPT`), there
is no deadlock detection, and a process's `flock` and `fcntl` locks on
the same file conflict with each other. With P2P off the mode is
`local`, and an explicit `--locks cluster` fails the mount.

**Rejected**: `local` as the default (silent corruption for the
applications that lock). Locks through the S3 inbox (one S3 round trip
per lock operation and renewals as S3 writes would make SQLite unusable
and fence I/O whenever S3 is slow). A separate lock server (ADR-2).
Byte-range state at the sequencer (more traffic for no benefit: ranges
are resolved where the processes are). A reclaim grace after a TTL
takeover (unnecessary: grants are capped by the lease they came from).

**See**: plan 30 §M14;
[Cluster locks](../reference/features/cluster-locks.md);
[`crates/authority/src/core/locks.rs`](../../crates/authority/src/core/locks.rs),
[`crates/meta/src/locks.rs`](../../crates/meta/src/locks.rs),
[`crates/cli/src/locks.rs`](../../crates/cli/src/locks.rs);
model `crates/model/src/locks.rs`. Amends ADR-4.

**Amended (close and release)**: the kernel drops nothing at close for
the locks it forwards: `FLUSH` (every `close(2)`, waited for) drops the
closing process's POSIX locks, and `RELEASE` (the description's last
close) its OFD and `flock` locks. `RELEASE` is sent after `close(2)`
returned, in the background, so a request served before it saw a closed
description's lock (`EAGAIN` where local file systems grant). A
non-blocking request or a test whose only conflicts are such locks now
waits for their `RELEASE`, for at most
`CONSTELLATION_LOCK_CLOSE_WAIT_MS` (100 ms) from the `FLUSH`, and never
more than that from the request itself (closes of the description's
other descriptors keep coming in a shell loop that holds the lock), and
a non-blocking request refused only because an earlier turn's
operations are still in flight under the grant (the release's
publication, or an op whose tag ends just after its answer) waits for
them as a blocking one does, within the same bound. A mount served by
a single worker takes no wait for a closed description: the kernel's
queue order serves the `RELEASE` first, and the wait would hold the
worker it needs. Rejected:
dropping OFD and `flock` locks at `FLUSH` (a `dup`'s close would drop
them while the description stays open); waiting for every `RELEASE` in
flight (a `dup`'s close is followed by none, and the daemon cannot tell
the last close from the others). See
[Close and release](../reference/features/cluster-locks.md#close-and-release).

**Amended (concurrent operations)**: a new turn on a node waits only
for what the earlier turn counts as done and may still land at the
minter after the new turn's writes — a close's (`FLUSH`, `RELEASE`)
publication of the file under the grant, and an operation tagged with
the grant that ended in doubt, pinned from the moment it is found in
doubt, before its answer. It no longer waits for every tagged operation
in flight: the fencing token is per process, so another thread's
operation (or, through xcheckfs, any mirrored application's) carried
the grant, and under load a non-blocking lock nobody held waited for it
past `CONSTELLATION_LOCK_CLOSE_WAIT_MS` and answered `EAGAIN`. An
operation still waiting for its answer is concurrent with the unlock;
the release still waits for it. What makes the narrowing safe beyond
that: the node commits one file's publications one at a time (its
operation lock), so a new turn's commit of the file is never sent
before an earlier one was answered, and a stale commit replayed later
is refused by its manifest base. Residual: an operation of the same
process that ended in doubt, on any file, still pins the grant for up
to its window, and a non-blocking request answers `EAGAIN` meanwhile.
Rejected: an unbounded wait for every
tagged operation (correct answers, but `F_SETLK` would stall behind an
unrelated `fsync`, for as long as an S3 outage lasts).

**Amended (a publication ends with its commit)**: a close's publication,
which a new turn on the node waits for, ends when its manifest commit is
answered, as the turn rule above says; under `--write-mode through` on
the sequencer the close then waits for the file's chunks to reach S3,
and that wait no longer counts. Nor does it hold the file's operation
lock: the lock orders the file's publications (one commit at a time)
and an mtime set against them, and that order is settled at the commit.
The upload is what the closing caller waits for, as `through` promises;
whoever needs the chunks in S3 next (an `fsync`, a lock release's flush,
the next `through` close) drains the file's pending chunks itself.
Before, both lasted through the upload: a non-blocking lock of the next
turn behind a close waited up to `CONSTELLATION_LOCK_CLOSE_WAIT_MS` and
answered `EAGAIN` with no lock in the way when an upload took longer,
and every read, write and close of the file queued one upload per close
(xcheckfs `lock_traffic_concurrent_with_io`, four threads opening,
writing and closing one file, timed out at 60 s on a loaded host). The
release ordering is unchanged: a recalled grant's release runs its own
flush first, which drains the file's pending chunks (sharing the
close's uploads in flight) and syncs the journal before the grant
moves.

**Amended (renewals on a fast tenure, plan 41 L0)**: a root whose tenure
can be taken over before its lease expires (a listed backup, or
`ack=s3`) extends a window it promised (a lock grant's renewal, its own
grants' included; a reclaim; a delegation's renewal) only as a new grant
is made: within `backup_takeover_ms` of the send of an S3 request that
proved the tenure, on a lease marked as granting. The successor's grace
covers no more. Renewals had checked only that the lease was usable, so
a root its backups had sealed, still reachable from lock holders, kept
renewing (its own grants and its peers') until it noticed the
deposition, up to `lock_ttl` past the successor's grace, and its
delegates kept granting in a subtree the successor reclaimed (the
model's `fast_takeover_renewals_without_the_probe_violate`). A renewal
decided on stale liveness is applied to the owner's table and its answer
held behind one lease read, sent once the read shows the tenure still
holds (a proof sent after the decision covers it) and refused
(`NotOwner { 0 }`; a delegation's answer dropped) if it shows a
successor. A root that cannot reach S3 therefore renews nothing: cut
longer than about `(ttl − margin) / 2`, its tenure's grants lapse even
while its backups acknowledge (before, they lasted until the lease
ran out). After a fast takeover, the successor outwaits an inherited
delegation `backup_takeover_ms` longer than the reclaim horizon, as its
lock quarantine adds that window. A lone node, and any `Local` tenure
without backups, is unchanged: no read, no wait. Rejected: answering `NotOwner { 0 }` at
once (each holder would re-read the lease from S3 and send again, the
same round trip, for every holder); a shorter TTL instead of the read
(a window still decided without a proof). See
[Leases, renewal and fencing](../reference/features/cluster-locks.md#leases-renewal-and-fencing).

**Amended (the token at the write, load review F1)**: an executor
checks the fencing token where the write happens: inside the
operation's own store transaction, with the store's writer lock held,
on its clock read there. The check before the operation stays, as an
early refusal. Before, that earlier check was the only one. It ran
before the operation waited for the writer lock: a FUSE thread behind
a slow journal write, or a core step that took its `now` before it
waited. A grant could end during the wait, the next holder be granted
and write, and the stale write then land and be answered `OK`. For
data, that was the next holder's read-modify-write rebased over it
(`commit_manifest_with_rebase`), silently losing an acknowledged
write. Then the order between the check and the next grant: a write
that passed the check *pins* its grants until it commits, which can
still take seconds. A position the node reports as covering what it
executed (a grant's floor or position, an outwait's cut, a delegate's
stream head, a delegate's release cut) first waits for the pinned
writes under grants no longer live in its table — ended there, or, for another sequencer's grant,
past its token's window (earlier, no cut it reports can settle a
barrier that needs the write, so a delegate's renewal does not wait for
every commit in flight). They hold the writer lock, so taking it once is
the wait. A write that checks later is refused (the grant ended at its
minter, or its window is over elsewhere). So every write that passed
a check is under the next holder's floor. That held only for outwaits
and same-node releases. A release after an operation tagged with the
grant ended in doubt has no position for that operation, which may
still be committing at its executor. Such a grant is not released
while that op is unresolved (its `Completed` or refusal not yet in the
node's replica): the node drops it and its owner outwaits it, whose
barrier waits for the cut. An owner's own grant that runs out unreleased while
one of its operations tagged with it is in flight or in doubt leaves
the same barrier. The FUSE fast path also re-checks its lease, or its
delegation, inside the transaction. One that ran out sends the op
through the core rather than journaling a row a takeover would strand.
Rejected: re-checking only with a fresh clock after the lock is taken
(the commit can still outlast the window or follow the next grant);
holding the lock table's mutex across the commit (every lock operation
would wait for disk writes); bounding the commit's duration (a blocked
`write(2)` has no bound). See
[The fencing token](../reference/features/cluster-locks.md#the-fencing-token).

**Amended (renewals off the core, plan 41)**: the renewal of a grant was a
step of the node's authority core, and the core's step writes the metadata
store synchronously, so a store write that waits seconds on the device (a
FUSE writer's slow journal write holding the writer lock, the core's
priority write behind it; the xcheckfs run of 2026-10-13: 18 s and 24 s on
one node) lapsed the node's grants and fenced its lock owner with `EIO`
although nothing was wrong with the node but a slow disk. A **renewal lane**
beside the core now extends windows from memory alone — the lock tables
the FUSE threads already share — under a **certificate** the core publishes
at the end of every step, before the driver dispatches the step's actions
(`Core::lock_lane_view`, `crates/authority/src/lane.rs`). It renews this
node's own grants at its own owner table (one `LockTables` critical
section, `renew_own`) and sends `LockRenew` for the grants it holds at an
owner, applying `Ok` answers from the send as the core does; it never
grants, reclaims, refuses, releases, drops a grant, routes, touches the
store or logs, and reports every result to the core, which decides the rest.
It runs always (so every lock workload exercises it).

*What it may judge*: own grants only under the certificate — the root lease
held, usable and not fenced, no continuation epoch, no delegation (checked
live), not resuming, no unmarked release or final mirror — `now` below the
lease's usable end, and, for a tenure that can be taken over early, an S3
proof of liveness within `backup_takeover_ms` and a marked lease (the L0
freshness rule); held grants at a remote owner without such conditions
(routing is liveness only: a wrong owner answers `NotOwner`, which the core
handles), until the driver has been stuck `CONSTELLATION_LOCK_LANE_MAX_STALL_MS`
(120 s).

*The argument*: every extension at `t` is one the core could have made at
`t`. One process, one clock; the lane extends a record only if it is live
under the tables' mutex and every core decision that ends a record is one
critical section of the tables (`forget_outwaited_if_expired`,
`drop_held_if_lapsed`, `renew_own`: plan 41 L1), so it precedes or follows
an extension, never straddles it; the authority facts are time-bounded and
enforced by the lane (the cap, the freshness window) or withdrawn by the
certificate of the step that changes them, published before the step's
actions (a release's CAS, an epoch's recall) go out, so any extension
precedes the change and the successor's grace covers it.

*Checked by*: the lock model (`Stall`, `LaneRenewOwn`; the lane ignoring the
cap, ignoring a fast tenure's freshness, or — together — keeping its
certificate through a release and reviving dropped records, each violates
`mutual_exclusion`; the design with stalls, backups, TTL and released
takeovers is clean), the simulator on every lock configuration
(`locks-core-stall*`), the unit tests of the lane and of the certificate
(`lock_lane_core_tests`), and the harness (`lock-stall-lone-node`,
`lock-store-stall-holder`, `lock-store-stall-past-lease`).

*The root's own proof of liveness (plan 41 D3)*: a tenure that can be taken
over early answers only within `backup_takeover_ms` of an S3 request that
proved it live, and a stuck core makes none. While the core is stuck (and
not hung), the lanes that find only that proof stale (the lock lane's own
renewals, the delegation answerer) ask for a read of the lease object,
off the core, at most one started per stagger (a quarter of the window),
overlapping, the next following a stagger after the last while a renewal
waits (amended 2026-10-31, below); a read that names
this node at the certificate's epoch is a proof as of its **send**, judged
by the unchanged freshness rule at the answer; any other reading withdraws
the epoch's proof and ends its answers. A successor takes the tenure only
by a lease CAS and quarantines from its marker, so a read served before
the CAS, and an answer within the window of its send, is covered exactly
as the core's own proof is.

*Amendment (2026-10-31): the proof's reads overlap.* One read per window
made the proof as likely to fail as one lease GET is to miss the window,
twice or three times in a row: when the GET's round trip nears
`backup_takeover_ms` (a slow S3), a root whose core stalled lost its
delegates' grants although it held its lease throughout (the simulator's
`delegated-core-stall-root-backup` under lease GETs of 0.8 to 1 s against a
1 s window: 249 of 2,000 seeds). Now a read is started at most once per
*stagger*, a quarter of the window: a renewal that arrives within a stagger
of the newest read joins it and a later one starts the next; while renewals
wait, the next read follows a stagger after the last whether or not another
renewal arrives (`RootProbe::follow_up`); a read that proves nothing hands
its renewals to the next one still out, and one that proves the tenure live
also wakes the older reads' renewals. At most four reads are out at once, a
GET per stagger at most and only while the core is stuck and a renewal
waits (a window at most after the last one asked). The argument is
unchanged: each read is dated at its own send and judged by the same rule,
so more reads change how often a proof is had, never what it proves. Not
closed: a GET slower than the window every time proves nothing, by design;
the residue is a grant renewed a few hundred ms late (1 of 2,000 seeds), and
a proof that does not ride the lease GET (the backup's answers to the
holder's off-core beats) is the follow-up.

*Not covered, on purpose*: a **stalled owner's** peers' grants (answering
their renewals off the core, and the restart horizon's lead: follow-up L5);
`ack=s3` holders, deposed on the core's silence;
a stall past the root lease (the grants end at its usable end); a hung core
(past the bound). *Rejected*: asynchronous store writes in the core (a
rewrite of the step discipline), bounding the core's blocking (timeouts
on a write that cannot be abandoned), a second lease renewer (it races
the core's CAS tags), and the journal's `write(2)` outside the store's
single-writer lock (vendored fjall change 10, plan 41 §4 D8: decided on
2026-10-22, withdrawn by the maintainer on 2026-10-23 after its review). A
commit can drop the lock across its `write(2)` only by publishing before its
bytes reach the OS, which lets the shipper or a backup read a commit a crash
then loses; restoring that order removes every gain, since a later commit
may depend on the stuck one and the kernel's inode lock serializes the
journal's writes anyway (the core's 12 s stall waited 62 µs for the lock).
The same pattern, for delegations, is `deleg_lane` / `DelegWindows` (the
delegate's renewal lane, and the root's answer off its core, plan 41 R).

**Amended (latency, not errors, across a failover; plan 43 C7-F)**: a lock
request or a lapsed grant used to fail where the owner could not act yet: a
non-blocking request in a grace got `EAGAIN`, one at a stale owner (cut from
S3, its lease not over) `ENOLCK` after three `Busy` answers, one at an
unreachable owner `ENOLCK` once its attempts were spent, and a grant that
lapsed across a root failover fenced its owner with `EIO` from the lapse
whether or not anyone else was granted the lock (25 of 50 reads of the
harness's in-process locker at a 20 s lease). The maintainer decided
(plan 43 §11 Q18, 2026-10-18; C7-F F-c) that these cost latency:
- *F-b*: a request for a lock nobody holds waits out the grace, the new
  tenure's floor, a barrier, a delegate's short authority, a stale owner and
  an unreachable one (asked again as a fresh request, routed to the
  successor once the lease names it), all under one bound from the
  request's start, `lock_owner_wait_max_ms = ttl + margin +
  acquire_retry_max + lock_grace_wait_max` (112.5 s at the defaults), then
  `EAGAIN`; a signal ends it with `EINTR`; a conflicting grant still
  answers `EAGAIN` at once. The wait holds no frontend thread.
- *F-c*: a grant that lapses while local locks or an unpublished write rest
  on it is *lapsing*: the I/O that would be fenced is parked and asked again
  once the verdict is in, the holder sends late renewals, and the owner
  admits one only where it can prove no conflicting grant was issued since
  (a *settled* record in its table or in a bounded memory of outwaited
  records that every change letting another node act on the inode forgets,
  or, at a fast successor, the old root's *final mirror* of the lease body
  it replaced). Refused, or unanswered within the same bound, the fence
  applies from the end of the grant's window as before.

Checked by the lock model (`late_reclaim` and the three naive variants
`late_admit_unknown`, `late_admit_nonfinal`, `late_lapsed_unsuperseded`,
each violating mutual exclusion), the simulator and the harness
(`s3-cut-holder-failover-with-locks`). *Rejected*: reclaiming an unknown late
grant inside a grace (the old owner may have outwaited it and granted
another node the successor never heard of). Plan 43 C4 moves grants into
the log and replaces the final mirror with it. See
[Cluster locks](../reference/features/cluster-locks.md); PROGRESS, "a stale
or unreachable owner is a wait" and "a lapsed lock holder parks instead of
failing".

## ADR-26: Exact chunk-location reconciliation replaces bloom digests

**Context**: peers learned each other's cached chunks from bloom-filter
digests (~1% false positives). Bloom deltas are add-only, so an evicted
chunk stayed advertised until its bucket's next snapshot, and every false
positive cost a peer round trip before the fetch fell back to S3.

**Decision**: every node keeps an exact mirror of each peer's published
chunk set (clean or pinned chunks, keyed by the first 8 bytes of the
hash). Pushed deltas (`CacheSetDelta`) keep mirrors current, a small
summary heartbeat (`CacheSummary`) detects drift, and range-based set
reconciliation (Negentropy-style additive range fingerprints over
aligned 16-ary hash-prefix ranges) repairs any gap over a direct stream.
`CONSTELLATION_COOP_DIGEST=exact` is the default; `bloom` stays
available.

**Consequences**: zero false-positive peer fetches by construction (the
`peer_false_positives` counter makes this checkable). Removals propagate
within one publish tick (250 ms). By design, steady-state digest traffic
is a ~150-byte summary per interval plus a few bytes per changed chunk.
That is not yet confirmed by measurement: the only comparison run
(`coop-digest-compare`: 3 nodes, heavy churn, a 1 s digest interval
instead of the default 30 s) measured about 2.4 kB/s of fleet digest
traffic in exact mode against about 0.65 kB/s for blooms, with zero
false positives in both and fewer stale misses in exact mode. The bloom
code therefore stays until a production-interval measurement settles
it. The cost is
receiver memory: 8–12 bytes per peer chunk, which exceeds the bloom
mode's 4 MiB-per-peer cap beyond ~350k chunks per peer; a peer with more
than 8M chunks is not mirrored. An initial sync costs about 7 bytes per
key. Upload existence hints ask the exact mirrors too, so they no longer
spend HEADs on bloom false positives. The protocol carries no safety
state: a wrong mirror only costs a declined fetch.

**Rejected**: the `negentropy` crate (40-byte items, a sealed vector
that re-seals on every change, and symmetric union-sync rather than an
asymmetric mirror with removals). Rendezvous hashing (it decides where a
chunk *should* be, not where it is). Keeping blooms as the default (the
false positives are exactly what the counter was built to eliminate).

**See**: plan 30 §M15;
[Cooperative cache membership](../reference/features/cooperative-cache.md);
[`crates/net/src/reconcile.rs`](../../crates/net/src/reconcile.rs),
[`crates/cli/src/coop/exact.rs`](../../crates/cli/src/coop/exact.rs).

## ADR-27: Portable S3 only, and one bucket

**Context**: plan 28 §P12 proposed an optional latency tier on S3
Express One Zone: a directory bucket for the hot commit chain and WAL,
with single-digit-millisecond latency and appendable objects. That tier
is AWS-only, lives in one availability zone, costs about 7× as much to
store, and needs a second bucket. Plan 30 also considered buckets in
several providers or regions, for disaster recovery or as a quorum.

**Decision**: Constellation relies only on what every mainstream S3
implementation offers: GET, PUT, LIST and DELETE, plus `If-None-Match: *`
and `If-Match` on PUT. `fs create` preflights exactly these (it refuses a
backend without create-if-absent), and `doctor` probes them. Nothing
AWS-only is used: no S3 Express One Zone, no conditional DELETE, no
`RenameObject`. A filesystem lives in one bucket (under one prefix).
There is no second bucket for disaster recovery and no quorum across
buckets. Plan 28 §P12 is retired.

**Consequences**: the same binary runs on AWS S3, MinIO, R2, OVH and the
floci test backend, and every protocol can be tested against an
in-memory object store. Latency has to come from elsewhere: forwarding
to a sequencer and P2P delivery (ADR-14, ADR-20), delegated
sub-sequencers for locality (ADR-23), and durability layers matched to
the topology (ADR-21). With one bucket, a bucket outage is survived by
authority that already exists: held leases until their TTL, offline
designations, and continuation epochs (ADR-22). Durability beyond the
provider's own is the operator's business (bucket replication,
versioning); `doctor` reports versioning but nothing relies on it.

**Rejected**: an optional Express tier. It would be the only fast path
on AWS, untested everywhere else, and it adds a second bucket's failure
modes. Multi-bucket quorums (CASPaxos or Disk Paxos across providers):
every write would pay the slowest provider's round trip, and operators
would have to run several buckets for one filesystem.

**See**: plan 30 §2 (constraints 1 and 2) and §5; plan 28
[§P12](../plans/v1/done/28-s3-native-metadata-store.md#p12--optional-latency-tier-s3-express-one-zone)
(retired);
[`crates/store-s3/src/store.rs`](../../crates/store-s3/src/store.rs)
(`preflight`, `probe_conditional_writes`);
[Write-path hygiene](../reference/features/write-path-hygiene.md).

## ADR-28: Leaseless optimistic commits stay deferred

**Context**: plan 28 §P3 sketched writers committing without a lease:
CAS-create the next commit and, on a lost race, rebase structurally or
re-execute. That would remove the sequencer (and forwarding) entirely.

**Decision**: keep the lease-and-sequencer design. Plan 30 scales it out
with delegated sub-sequencers (ADR-23) instead of making commits
optimistic.

**Consequences**: a portable conditional PUT takes 28–190 ms depending
on distance to the bucket. The optimistic systems that work
(FoundationDB, Aurora DSQL, Tango, Aria) rely on a commit path in the low
milliseconds. At S3 latency, every conflicting write would pay one or
more S3 round trips, and a hot directory would livelock on retries.
Leases and forwarding keep the common case at local or LAN speed.

Revisit only if all of these hold:
- a real workload has no write locality, so ADR-23's placement cannot
  find a dominant writer or a hash-range split for it, and forwarding
  latency to the root dominates;
- a portable conditional PUT reaches the low milliseconds across the
  deployments that matter (ADR-27 still rules out an AWS-only tier);
- the structural rebase of plan 28 §P3 can run without the lease's
  fencing, including against a deposed holder's late batch.

**Rejected**: building §P3 now. It is the larger bet, and the benefit
appears only on workloads that ADR-23 does not already cover.

**See**: plan 30 §5; plan 28
[§P3](../plans/v1/done/28-s3-native-metadata-store.md#p3--concurrency-optimistic-commit-with-structural-rebase-leases-demoted).

## ADR-29: A state dir is taken over only from a process the kernel has already killed

**Context**: `mount` takes `daemon.lock` (`flock`) to decide between
becoming the daemon and attaching to the one that holds it. EC2
campaign 6 (finding B-1) showed that a held lock is not proof of a
daemon that will answer: a `kill -9`ed lease holder lingered as a zombie
whose last thread was stuck in the kernel, so its file table — the lock
and the `control.sock` listener — stayed alive, and every remount
attached to a listener nobody served and waited forever.

**Decision**: a lock holder is pinged before anything is asked of it,
every wait on it is bounded, and a holder that does not answer is
classified from `/proc`, not from a timeout. Only a process the kernel
itself reports as killed — thread-group leader a zombie and SIGKILL
pending, or every remaining thread past `exit_mm` — is taken over: its
lock inode is moved aside (the zombie keeps its lock on it) and the
mount becomes the daemon on a fresh lock. A holder that can still run
(sleeping, stopped by SIGSTOP, busy, or a zombie leader with live
threads) is never taken over; the mount fails within the attach timeout,
naming the pid and its state.

**Consequences**: a rejoining node never blocks its startup on a dead
predecessor, and the mutual exclusion the lock provides (one writer of
`meta.db` per state dir) is preserved without a liveness guess: the
only process displaced is one that can never run user code again. A
holder that is alive but wedged needs an operator (`kill -9`; if it then
lingers, abort its FUSE connection under
`/sys/fs/fuse/connections/*/abort`), and the next mount takes over.

**Rejected**: taking over on a timeout alone (a stopped or busy daemon
would be displaced while it could still write `meta.db`); never taking
over (the campaign's node could not rejoin until its kernel state was
resolved by hand).

**See**: `crates/cli/src/daemon_lock.rs`; the `stale-daemon-lock` and
`holder-kill-rejoin` harness scenarios;
[named filesystems](../reference/features/named-filesystems.md).

## ADR-30: `--cto bounded` stays the default

**Context**: ADR-20 built two close-to-open modes and left the default
to plan 30 M16, to be decided from real-S3 measurements. The EC2
campaigns measured both modes on AWS S3 (us-west-2) and on OVH (Milan)
with four nodes in one region.

**Decision**: `bounded` stays the default. `strict` remains a per-mount
opt-in (`--cto strict`, or `CONSTELLATION_CTO=strict`).

- **What strict costs.** Campaign 7 (`cb847f8`) timed 30 warm `stat`s:
  1.17 ms under `bounded` and 10.15 ms under `strict` on AWS, 1.07 ms
  and 10.19 ms on OVH. That is about 9× the per-op cost of `bounded`,
  roughly 0.3 ms more per `stat` (0.04 ms against 0.34 ms), the same on
  both backends. Under `strict` the kernel caches nothing (TTL 0), so
  each call reaches the daemon; a warm `bounded` `stat` is answered by
  the kernel. Campaign 4 (`edd3d5d`) found the same on cross-node opens:
  warm p50 0.15 ms against 0.39 ms, cold p99 44 ms against 77 ms. A lone
  sequencer pays nothing (campaign 6, one node: no difference).
- **What bounded gives up.** Nothing that the campaigns' correctness
  checks could see. Campaigns 7 and 8 passed every check under
  `bounded`:
  - concurrent 4-node first mounts (root owned by the mounting user,
    `mkdir` works);
  - the `O_CREAT` race and SQLite first touch;
  - exact lock counters after a holder kill, and the lock fence;
  - git under a `flock` turn lock: campaign 8 found 0 causal violations
    and 0 ref regressions in 568 checks on AWS and 246 on OVH;
  - 3 h soaks with faults, which converged byte for byte.

  Lock-coordinated sharing gets its cross-node coherence from the lock
  grant, which carries the releaser's frontier (ADR-25), not from the
  `cto` mode. Visibility under `bounded` was p50 28–34 ms and p99
  53–76 ms on AWS, and p50 about 210 ms and p99 250–350 ms on OVH.

**Consequences**: open- and stat-heavy workloads (builds, `find`,
`git status`, web serving) keep kernel caching and pay nothing for
close-to-open. Choose `strict` on the *reading* node when a reader must
see a `close()` on another node that it learned about out of band,
without a cluster lock between them. For example: a job on one node
writes output and signals a job on another node through a queue, an
HTTP call or `ssh`; a fleet serves files right after an uploader
elsewhere closes them. On one host, 12–16 of 80 `bounded` opens right
after another node's close saw the old content; `strict` saw none, and
campaign 4 found 0 stale reads in 1000 strict close-to-open iterations
on AWS and 300 on OVH. Strict costs one round trip to the sequencer on a
first open (one WAN round trip across continents) and about 0.3 ms per
call afterwards. With P2P off it guarantees only what is already in the
log.

**Rejected**: `strict` by default (its cost falls on every open and
`stat` of every workload, including the lock-coordinated ones that do
not need it, and it turns off kernel attribute caching). Switching modes
per directory automatically (not built; nothing in the measurements
called for it).

**See**: [Close-to-open modes](../reference/features/cto-modes.md#choosing-a-mode);
[RESULTS.md](../../bench/remote/RESULTS.md#plan-30-real-s3-results);
plan 30 [§7](../plans/v1/done/30-write-path-resilience-and-scale-out.md#7-close-out).
Amends ADR-20.

## ADR-31: The FUSE adapter keeps the kernel's lookup counts

**Decision**: the Linux FUSE adapter counts, per node id, the lookups its
replies hand the kernel (every successful `LOOKUP`, `CREATE`, `MKNOD`,
`MKDIR`, `SYMLINK`, `LINK` reply, counted before the reply is written) and
subtracts each `FORGET`'s count; it tells the view the kernel let go of an
inode (`Vfs::forget`) only when the count reaches zero. In doubt it keeps
the inode: a `FORGET` of more than was counted, or of a node id never
counted (except the root, whose reference comes from the mount), means a
reply's count was missed, and is logged rather than forwarded — a bounded
leak instead of a reap under a live reference. The counts cross a session
handover with the connection. The
view itself still keeps no lookup table: what it needs is "the platform
references this inode no more", and only the frontend can know.

**Why**: the view reaps an orphan it kept for the kernel's reference at
its `forget` (an unlinked file reopened through an `O_PATH` descriptor,
DESIGN §3 "Kernel references count as holds"), so a `FORGET` that gives
back only some of the kernel's lookups must not reach it. The kernel sends
such partial forgets for inodes it still holds: a dentry revalidation
whose `LOOKUP` names another inode than the dentry's forgets that answer's
one lookup, as does an entry the kernel fails to instantiate, and
`READDIRPLUS` force-forgets an entry it fails to link. The adapter used to
forward every `FORGET`, reasoning that the revalidation one names an inode
a name just led to, never an unlinked one; the `FORGET` is read later than
it is sent, though, and another worker can apply the `LOOKUP` and the
`UNLINK` of that inode's last name first. On two nodes of one filesystem
on S3 that answered `ESTALE` for 2 of 20 descriptors (plan 40 R2).

**Rejected**: no counts (plan 31 §6.11's choice: inode numbers needed no
table across a handover; the partial forgets do). Counts in the view
(every frontend would pay for one platform's protocol, and the view would
need the frontend's reply ordering to count right). Counting only while
`READDIRPLUS` is negotiated (the revalidation race exists without it).

**Consequences**: one shard lock and a hash-map update per entry reply and
per `FORGET`, about 32 bytes per inode the kernel holds; a reply the kernel
never processes keeps its inode until the session ends (a bounded leak,
never a premature reap). The handoff changed shape in place (the
maintainer's rule: no version bump): the first `daemon --upgrade` across it
rolls back to the old image, and the views take a remount to move.

**See**: `crates/frontend-fuse/src/refs.rs`; PROGRESS, "Fix: a partial
`FORGET` reaped an orphan the kernel still referenced";
[plan 40 §4.4](../plans/v1/done/40-readdirplus.md). Amends plan 31 §6.11.

## ADR-32: Logging never blocks a daemon thread

**Decision**: a daemon (`mount`, `serve`, a resumed `daemon --resume-from`)
never makes a thread wait for its log's sink. Every log line goes, under the
mutex the control ring already took, into the ring and into a bounded sink
queue as one `Arc<str>`; one writer thread (`cst-log-writer`) writes the
queue to stderr (`daemon.log`, a container's pipe, a harness `mount.log`) in
batches of up to 256 KiB. The queue is bounded in bytes
(`CONSTELLATION_LOG_QUEUE_BYTES`, 16 MiB by default): a line that does not
fit is dropped and counted, the incoming one (an ordinary line is admitted
within seven eighths of the bound, `WARN` and `ERROR` within all of it), and
one `log lines dropped` summary line, written outside `RUST_LOG`, marks the
gap once the queue is back under half. The writer starts only after the
daemonizer's fork; the queue is flushed with a bound at exit (1 s), before
the handover's `exec` (20 ms; what is left goes to the new image in a memfd) and
before an abort (500 ms), and a panic's message goes through the same queue.
The harness gives its daemons a 128 MiB queue and fails a run's verification
on any drop, so its log checkers never go silently blind.

**Why**: the 2026-10-17/18 investigation of delegations lost under a
co-tenant build on the same btrfs volume found five of the six core steps of
half a second or more spent in `LogWriter::write` (up to 12.55 s, one of
which lost a delegation by itself), and the holder's off-core heartbeat
thread blocked 7.25 s in stderr writes against a backup's 1.5 s takeover
window. A buffered `write(2)` to a busy btrfs waits for the page's writeback
(`folio_wait_bit_common`); `lazytime`/`noatime` do not remove that wait and
"logs on a fast disk" is advice an operator may not be able to follow (a
container's pipe, a single-volume host). The decision of 2026-10-14 (host
mitigations only, plan 41 §1) is reversed on that evidence: it was a
decision about which cost to accept, and a lost delegation is not one.

**Rejected**: a per-thread never-block mode for the threads that must not
stall (the evidence has the core, FUSE workers and tokio workers blocked
too). `tracing_appender::non_blocking` (one more allocation per line, a
bound in lines, a worker spawned before the fork, flushed only by a guard's
`Drop` that `exit` and `exec` skip, no level reserve, no in-log summary).
Dropping the oldest line (O(1) is the incoming one, it keeps the lines that
led into a stall, and it leaves one contiguous gap, marked where it
happened). Blocking, or waiting a bounded time, for `ERROR` (an error logged
by the core during a disk stall is exactly the case that cost a delegation).
`O_NONBLOCK` on fd 2 (a regular file ignores it; a pipe's lines split at
`EAGAIN`; the flags are shared with the parent). A separate logger process
(it would survive `kill -9`, but the in-process side still needs the queue
and it adds a process to supervise across the handover; a possible
follow-up).

**Consequences**: lines can be lost behind a stalled sink, counted
(`status` `log.dropped_lines`, `/metrics`) and marked in the log; so are the
lines of a write the sink refused (a full disk); a handover's `exec` loses
none: the unwritten queue goes to the new image in a memfd and is written
first (only a failed memfd falls back to a counted loss, plan 44 W6); the
in-memory ring `constellation log tail` reads keeps every line. A `kill -9`,
`SIGSEGV` or OOM kill loses what is queued (the lines of the last few
microseconds on a sink that keeps up; the harness flushes before its own
`kill -9` and reports what it could not as a partial tail). A stalled
`write(2)` in uninterruptible sleep still delays `execve` and process exit;
the flush bounds only our wait, as the logging thread's own write did before.
A panic's message is queued in order with the lines before it and no longer
appears on stderr ahead of them; a panic that then aborts the process from
inside the panic machinery (a panic in a `Drop` while unwinding) loses its
message if the writer had not written it yet. `CONSTELLATION_LOG_QUEUE_BYTES=0` keeps the
synchronous writer for A/B measurements and failing-before tests. The audit
trail (a synchronous, never-lossy file), the `SIGUSR2` backtrace handler, the
CSI driver, `chaos` and the harness's own logging are untouched.

**See**: `crates/engine/src/log_buffer.rs`; `log-sink-stall` and its control
arm ([TESTING.md](../how-to-guides/development/TESTING.md)); PROGRESS, "Fix:
logging never blocks a daemon thread (plan 44)";
[plan 44](../plans/v1/done/44-non-blocking-log-writer.md). Supersedes plan 41
§1's interim guidance.

## ADR-33: Commit is the configured group's acknowledgement (Vertical Paxos over S3)

**Amended 2026-11-14** (plan 43 / I1 oracle; decided by the maintainer on
2026-11-14): the I1 oracle's RootGroup step also judges an answer by the
group of the answerer's own epoch, not only by the lease holder's at the
answer. An answer is committed by this rule when all of these hold: the
answerer's journal holds the rid's root row `T` (the answer's outcome) whose
own audit row is of its epoch `e` with class `Group{on: Root}`; the lease
epoch is past `e`; the last configuration that landed in `e` lists at least
one backup; and every backup it lists holds `T`'s records, at `T`'s journal
position, as a copy of `e`: in its `backup_tail(e)` at or below
`backup_acked(e)`, in its `member_copy(e)`, or in its own journal as the
re-ship (a row of a later epoch). The row's own version is not read and no
role-epoch alternative exists; when the last configuration lists nobody, the
rule does not apply and the answer falls through to the other classes. Every
answer judged this way is an obligation the end of the run checks on every
configuration (not only under `strict_durability`): the archive carries the
rid with the answer's outcome, unless a `GroupAbandoned` names `e`; a run
that did not converge needs the rid held with that outcome in some journal,
tail or member copy instead (`root_group_by_epoch_archived`; counted as
`root_group_by_epoch_config`). Why: it aligns the oracle with plan 43 §4,
which defines RootGroup as the journal of the epoch-`e` holder plus the tail
of every backup listed at that version; the oracle read the current lease
holder instead, so it was narrower than the invariant (an answer released on
the listed backups' acks after a claimant sealed `e` and took the lease is
committed). Negative controls: the sim's `+acks-unpersisted` variant (the
rule refuses) and `+copies-lost-after-judged` (the obligation fires).

**Amended 2026-11-08** (plan 43 Q13): a self-sealed holder whose sealer's
claim cannot land re-claims at once, at the next epoch from its member copy;
one whose sealer's claim can still land waits the sealer's grace, not a TTL.

**Amended by [ADR-41](#adr-41-a-delegate-counts-the-roots-copy-only-through-rows-the-roots-tenure-has-committed-interim-rule-for-q16)
(2026-11-02)**: the root's copy in the group `{delegate, root}` counts only
through the rows its own tenure has committed, not its journaled cursor.

**Superseded in part by [ADR-40](#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay)
(2026-11-01)**: the rule stands; what changes is its enforcement. The
commit rule becomes a property of the configuration (two row states,
committed-when-answered and final-without-group, instead of five classes
decided per row); the *lone* exception shrinks to a singleton (a node with
write-eligible peers never answers from its disk alone: a sticky grant or
the archive instead); the epoch hold waits for one member; C3's verbatim
re-ship is redone under one stream per node, and C5's lone branch is
deleted rather than isolated. The C1 and C2 paragraphs below describe
what landed and stays.

**Status**: accepted by the maintainer on 2026-10-17 (plan 43 §11: every
recommendation, and the latency gates G1–G6), built in steps. Landed: C0
(the commit point named and checked), C1-1 to C1-4 (the root group's commit
holds across a listing and a removal; the class at journal time; the TTL
claimant's sealed tail and the inherited tail; member copies, committed
shadows and streams, tail identity: nothing committed is re-executed), C2's
C2a to C2g (the answer's source; a generation's end carries its cut; a
delegate acknowledges once its group holds the row; its fast path writes and
then waits; the end of a generation waits for its group; a lone root answers
other nodes from the archive; an op is settled before `EIO`, ADR-18's
amendment), C2g′ and C2h's scenarios (the settle's classifier and the ratchet
of plan 46 M0.3; the oracle `acked_at_or_below_cut`, I2c and
`member_copies_drained` have been strict on every configuration since plan 46
M1.2 step 16, with the sweep label `+report` as the opt-out). Not yet: C3–C5
as redone under plan 46 stages 1–2. Each milestone amends this record; C1's
rejected options are below.
DESIGN.md states each part in the milestone that makes it true (plan 43
§6).

**Decision**: an acknowledgement is given only for a **committed** row. A row
is committed when every member of the group in force when it was journaled
holds it (the root's holder and every backup the lease object lists; a
delegate and each recorded backup, or the root's appended row when none is
recorded), or when a log segment carrying it landed in S3 (the archive). The
lease object and the root's log are the configuration master, and the S3 slot
CAS is the second fence. A sequencer answers a client without its group only
when it is **lone** (no peer within the RTT budget) and answers its own node's
client: that answer is the one speculation the design keeps, counted, and the
only one a deposition may roll back. A non-stealable authority (an offline
designation, a continuation epoch's hold) acknowledges as final. A client is
answered `EIO` only for a request that is settled (committed, or abandoned by
the sequencer in force), and a committed row is re-shipped verbatim, under the
identity it was committed with, never executed again by rid.

**See**: [plan 43](../plans/v1/done/43-commit-rule.md) §3-§5 (the terms, the
invariants I1-I5 and the acknowledgement classes); the simulation's oracles
that check them ([TESTING.md](../how-to-guides/development/TESTING.md),
"Commit-rule oracles"); PROGRESS, "Plan 43 C0 — The commit point, named and
checked". Amends nothing yet; C1-C5 amend ADR-2, ADR-14, ADR-18, ADR-19,
ADR-21, ADR-22, ADR-23 and ADR-25 as plan 43 §6 lists.

**C1-2 and C1-3 (plan 43)**: the class a row's answer waits for is decided
when the row is journaled and stored with it (`RowClass`; the fast path's
rows carry the class the core published with its gate; the one change
after the fact is a row answered with the gate off, re-tagged `Lone`), and
every answer to a forwarder says whether it is committed. A claim of the
root lease by TTL carries the tail of the old group or waits for it
(ADR-21 amended): the claimant asks the lease's group (`SealTail`; a
member seals the epoch before it answers, so the group commits nothing
more of it) and the first member's answer is the tail it re-ships. Where
no member answers the claim waits, and only the operator's `repair
abandon` lets it go on without. The end of a delegation is the same
case (C2e): a generation whose latest `DelegGroup` record names backups is
ended only once one of them has sealed and the root has appended its whole
tail (older versions' backups are sealed once, never waited for), and when
none can answer it waits, `waiting_for_group`, until the operator's `repair
abandon --gen` ends it at the root's cursor and writes `GroupAbandoned`
into the log. A tenure that re-ships a tail names
the old group in its lease (`inherited_tail`) until the log carries the
rows, so that a successor's death does not take the last copies of rows
the old group acknowledged. The lease, the log and the seals are the only
evidence: no claim compares clocks beyond the observation rule of C7b.

**C1-4 (plan 43)**: nothing committed is re-executed. A deposed group tenure
keeps the rows its clients were told are committed as a **member copy** of
their epoch (a key range of the `backup_tail` keyspace of its own) instead of
queueing them for replay; a backup whose holder's lease moved on to a later
epoch keeps its tail the same way; a successor keeps the copy of the tail it
re-ships. A copy leaves only when the log carries the rows' identity (each
re-shipped transaction opens with `LogRecord::TailOf { epoch, jseq }`, kept
through any number of re-ships), when a marker's `TailFollowsThrough` says
the sealer's hold did not reach it (never committed), or, for the rows
nobody acknowledged, at the first marker of a newer epoch that announces no
tail of theirs, or, for a `DropHeld` no gate would ship (every claimant's
gate fences an undecided drop), at the first segment that names the tail
(M1.2 D1). A requester's shadow or hint answered as committed and a
subscriber's transaction streamed as committed survive a takeover of their
epoch and retire by the re-ship; only `repair abandon` strands them and
queues the copy, the one re-execution of a committed row. Rejected: replaying
the committed rows from the deposed holder and relying on the dedup by rid
(the replay races the retry of the same rid and the ops invoked between: two
queues for one op); keeping the member copy in the journal (a journal row is
shipped by its holder, and the successor already ships the row); dropping a
copy at any marker without a tail announcement (the successor may itself be
replaced before it ships, D2). The formats are append-only: `TailOf` and
`TailFollowsThrough` are new `LogRecord` variants, `TailFollows` stays
decodable. A node that sealed its own epoch for a claimant and then won the
next one reads its own tail back (876/S1): the gate re-journals its committed
own rows at the journal's end, and every own append of a delegate's row behind
the first of them goes with them, at any position (past the sealed `through`
included), so the tenure's order and each stream's `idx` order hold. A moved
append keeps the class it was journaled under (`Singleton`), never the tail's
`Group`: the root's group never committed it, and a `Group` row in a later
member copy would be queued for replay by rid on an abandon, the root
re-executing a delegate's row. A copy row the log covers while a row with
records stays above it is kept as a record-less hole, with its read hold
released, until the last such row retires (the member-copy twin of a backup's
hole, D6); removed outright it left a gap in the middle of a self-sealed copy,
so the copy's contiguous hold stopped below it, a self-claim's `through` with
it, and the gate dropped the rows past the gap, answered ones included
(`metered-shared` seed 218, where none had been answered). A tail answer that
is not contiguous is a bug, and the sim fails a seed that gives one
(`tail_answer_gaps`); a self-sealed claim whose own copy has a gap, and a claim
that fetched a gapped answer, end in every build, decided by the store in the append's own transaction
(which commits only when the hold reaches the tip) so that no role or tail is left to answer a later claimant truncated at the
gap (integrity over availability, as `reship_failed` does). The trade-off is a
possibly permanent stall: the copy keeps the gap, every claimant ends, and a
self-sealed holder has no `repair abandon` for it (the operator remedy is in
durability-and-failover.md, "A tail answer is not contiguous"). A copy that cannot be read is not
"no copy": the claim ends too (`member_copy_held`), and a `SealTail` answer from the copy
is no answer (`seal_unreadable`). Member copies keep the tail's holes: a successor's copy
of a sealed tail it re-ships holds a record-less row for every transaction of
the sealed prefix below its top moved row that it does not keep with records
(a hole, a delegate's row, a dedup, one the log carries or a drop-held
retired), and a backup's copy kept at the next epoch keeps holes and delegates'
rows as holes in `(shipped, acked]`, trimmed above its top row with records
(none: no copy). A
claimant that fetches the copy (`seal_tail_hold` case 3) then counts its
contiguous hold to the top, so its gate no longer drops the answered rows past
a missing hole (`metered-shared+links` seed 1238 with slow lease reads showed the
gapped answer). A hole that fills a copy's gap never replaces a row with
records, a retired row's hole still does (D2), and a row with records always
replaces a hole, whatever its class. Holes are never re-shipped and add no
identity. A filler that stands for a delegate's row (or a done or dedup row)
supersedes the claimant's own stored copy of that row in its backup tail
(`backup_append`): the delegate re-streams the row to the next root, and done
and dedup rows are carried elsewhere, which this relies on.

**C2c (plan 43)**: a delegate acknowledges once its group holds the row. The
generation's configuration is a log record, `DelegGroup { dir, gen, version,
backups }`, journaled by the root when the delegate's renewal asks for a
different backup (the request is the renewal's `backup`); with no record the
group is the delegate and the root, and the root's journaled append of the
row (`DelegateStreamAck.through`) is the second copy. The delegate learns its
group from its own replica's table only, never from a message: a
configuration counts once its master has it durably. While a change it asked
for is not recorded yet an acknowledgement needs the members of both versions,
and a backup leaves the record only once every index answered through it is at
or below the root's cursor or in the log. A delegate is **lone** when its
table records no backup, none is requested or appended to, and no peer — the
root included — is a backup candidate (linked, within the RTT budget, stable);
it then answers its own node's client from its disk and every other node's
forward from the root's append, and its fast path stays open only then. Its own
node's rows are answered from its disk only while its journal is within a
bounded lead of what the root holds (as many transactions as a stream batch
carries records, `delegation_stream_rows`); past the lead they wait for the
root's append too (2026-10-29: without the bound, its own node's create loop
ran the journal minutes ahead of a stream that carries one batch per round
trip, and every other node's forward, answered behind every earlier row,
starved until the client deadline answered `EIO`; rejected: answering
forwards from the delegate's disk, the speculation this ADR removed). The
lead is exact, not approximate: the core publishes the horizon (the committed
prefix plus the lead) with the class, and the fast path classes each row by
its own stream index against it under the writer lock, so what the fast path
journals between two core steps cannot pass the lead (the error only ever
goes toward the stronger class). The core's own ops are classed the same way
where they are journaled: the core decides an op's class from the journal as
it stands and then waits for the writer lock, and the fast path's rows go in
meanwhile, so the store classes the core's own row again by its place in the
stream against the committed prefix and horizon the core knew (which only lag
the truth), journals `DelegGroup` where the decision no longer holds, and the
core answers by the class the row was journaled with, parking it like any
`DelegGroup` row (2026-10-30: found by review; a rename the core decided
`Lone` was journaled past the lead and behind a create the fast path had
journaled `DelegGroup`). The lead flips a lone delegate between `Lone`
and `DelegGroup`, so a `Lone` row also waits for the gated rows before it:
while a gated row journaled for the delegate's own node's clients is
uncommitted, its later rows are `DelegGroup` too (2026-10-29: a create that
waited for the root, then a rename of it answered from the disk, and a root
crash drops the create at the strand and replays the rename, which fails on a
name never created; I5 allows this, the answer was `Lone`, but nothing is
gained by it; the same held for a delegate that turned lone after journaling
`DelegGroup` rows). The rule spans the node's generations, not one: a node
could hold two generations whose keys meet with neither ending (two ranges of a
split directory, or a range and a whole subtree; ranges are deleted, D5: an unlink of a file's primary
link moves the file's own keys to the generation of its next link), and a
takeover ends all of them together, so an open gated row of any of them holds
the `Lone` rows of the others (2026-10-30: found by review; a `setxattr` past
the lead, the unlink of the primary link, then a `removexattr` answered `Lone`
under the other generation, replayed alone at a root crash). Another node's
forward is not counted among those rows,
though holding the own rows behind it would be safe too: I5 allows rolling a
`Lone` answer back, so excluding forwards is a choice, made for cost. A
forward is `DelegGroup` by design, a delegate that serves remote nodes always
has one in flight, and holding its own rows behind every forward would take
the speculation from it altogether. The
class is fixed when the row is journaled, a retry's answer waits for its row
like the first answer did (D6), and the end of a generation drops the
uncommitted rows past its cut instead of replaying them (their clients were
never answered), keeping only a lone delegate's rows for replay. A generation
whose latest record names a backup is not ended before that backup answers its
seal: rows acknowledged through the group may be nowhere else (Q1, which C2e
completes with the operator's escape). A delegate's own copy is its journal,
whose commits reach the OS but not the disk: a process that held a generation
before a reboot may lack rows the group acknowledged, so it does not take the
generation up again (it records, synced, the boot of its first grant), and the
generation ends by the backup's tail or at the root's cursor; a restart on the
same boot finds the journal intact and renews (2026-10-30, C2e follow-up: the
renewal that ends the root's wait for the backup, and any renewal before the
grant ran out, used to hand such a delegate its generation back, its next rows
reusing indices the backup held). Rejected: counting a backup from the
renewal that names it, or from the root's uncommitted record (the record could
be lost at the root's deposition and the root would seal a different member
than the one clients were answered by); letting a retry's dedup answer leave at
once (it would acknowledge a row the generation's end may still drop). The
format is append-only: `DelegGroup` is a new `LogRecord` variant and the
table's persisted row is unchanged (a key of its own per generation).

**C2c follow-up and C3, in part (plan 43, 2026-10-31)**: a delegate's
committed answer is committed wherever it is held, and the delegate taking
the root over re-appends its own rows verbatim. A requester's shadow or hint
of a delegate's committed answer is a committed entry, as a root's is: a
root takeover does not roll it back (the delegate re-streams the row to the
next root, whose append takes the shadow out in place), and the takeover gate
takes the successor's own such shadow out only if the tail it re-applies
carries the row. A subscriber's stream entry of the root's append of a
delegate's row is committed as the root's own rows are, and the successor's
re-ship of such a row leads with its `TailOf` too, which the stream entry and
a deposed root's member copy retire by. A delegate that seals the root and
takes it over re-appends the rows of its own generations that the tail does
not carry after the tail, under their stream origin and in index order (C3
§5.4 item 3, without the member-copy move: the strand still rolls them back
first, and a generation the tail ends keeps the replay); they were executed
again by rid, and reached the log as root rows of the new tenure. (Found by
the `placement-hot` sweeps: I2c, I5.) Not yet: a deposed root rebuilt from
the log still queues the rows it appended for other generations as
`Records` replays (C3 §5.4 item 4). A deposed root's own journal copy of such
an append also retires once a later tenure's segment lands its outcomes under
another identity (the C3 follow-up of 2026-11-05 below).

**C3 follow-up (2026-11-05, seed 2560 of long-delegated-late-answers)**: a
root's journaled append of a delegate's row retires by its origin (a segment
that names `(gen, idx)`), strands at the generation's recall, and now also
retires when a segment of a later tenure carries every outcome the append
records (`Completed`, `Refused`) under another identity, by rid and without
the origin (`superseded_root_appends_tx`). It is rolled back, the segment's
records apply in its place, and nothing is queued: the log already holds the
rid's outcome and effect, so a replay could only be answered from the dedup,
and shipping the copy with this node's next tenure would land the rid twice
(I2) and apply its records over later state (log replay would diverge from
the replicas). The rule is the one a subscriber's stream entry of the same
append already had (`completed_streams`). An append with an outcome the log
lacks stays whole: it may be that outcome's only carrier. The log's first
outcome for a rid is the rid's, even where it disagrees with the append's (a
rescue by rid that refused what the delegate completed): that divergence is
L2b's, upstream, and plan 46 M1.2 D1(iii) (a cut that includes the group's
rows, appended with their origin) would end the non-verbatim landing itself.
Not changed: a delegate's own rows (epoch 0), member copies, backups' tails,
ADR-41's committed prefix.

**C2f (plan 43, 2026-10-31)**: a lone root answers other nodes from the
archive, and the fast path answers on its disk only where it is lone. The
class of a root's answer depends on who asked: a lone root (no listed or
doubted backup, no candidate, no eligible or unassessed peer, no epoch,
not `ack=s3`) answers its own node's client `Lone` and every other node's
forward, inbox op or retry `Archive`: the row is journaled `Archive`, so a
deposition keeps it as a member copy instead of queueing a replay beside the
requester's retry by rid (one identity per op), and the answer leaves once a
segment carries the row, `committed`. An answer parked for the root group
whose backup set empties while it waits is never released to another node on
the root's disk alone (no `Lone` re-tag for a remote): it waits for the
archive too; a continuation epoch's hold still answers at once (never a wait
for S3 there). A row of another node's op journaled `Lone` before this rule
is re-tagged `Archive` when another node asks for it again. Another node's
retry answered from an earlier execution waits for that execution's own row
in the log, not for the journal's tip (rows ship past a deferred one); a row
of a continuation epoch's hold is non-stealable only while the hold lasts;
and an answer parked for the log whose row was rolled back meanwhile (`repair
drop-held`) is aborted, not released, when the log covers its seq (C2g′: at
once, when the drain finds the dropped row's placeholder). An operator's
drop re-executes only this node's own rows; another node's unanswered row
is re-executed by that node's retry, in the dropped row's place, or
abandoned after 2 × TTL (C2g′, plan 46 M0.2: the row stays in the replay
queue as a placeholder, the drain holds what depends on it behind it, an op
arriving on its keys waits behind the queue, and the bound settles the rid
with C2g's record; a backed root's row is a placeholder only while its answer
is still parked for the group, which the core, where the drop now runs,
knows, and the retry takes the dropped row's place only while the dropping
node remains the sequencer). In a
continuation epoch's hold an answer to another node is the hold's
(non-stealable, uncommitted: a non-stealable answer is never said to be
committed, the maintainer's decision), its row re-tagged so. A node answers its own clients alone only while it is a
lone root or holds an epoch: the core says so with its gate, and says it no
longer may before the replica stops being the holder's. The FUSE fast
path's gate-off answer (`Ungated`) is given only where the core published
that the node is lone or holds an epoch; the gate off for any other reason (a
release, a handoff after the write) is in doubt, counted
(`ack.ungated_unexpected`) and resubmitted by rid. The cost is one S3 commit
on every write another node forwards to a lone root (plan 43 §11 Q2,
accepted). Rejected: answering the forward from the disk and keeping the
requester's replayable shadow (Layer A as it was: the answer rests on one
disk, and the deposed root's replay and the requester's retry are two copies
of one op, queued at once on two nodes).


**Plan 46 M1.1 step 4 (2026-11-05): the fast path carries the version, the
store no longer classes a row again by its place.** A delegate's fast path
publishes `(rule, version, through, horizon)`: under the writer lock the
store stamps the published rule only while the version it names is the one the
store records (the latest `DelegGroup` record applied), and, for a `Singleton`
rule, only while no gated row of the node's own that the published prefix does
not cover stands before it (the hysteresis, across the node's generations) and
the row's index is within the published horizon (the committed prefix plus the
lead: a lone delegate's own load stays bounded by what its stream carries until
step 6 takes the lead out of the commit). Anything else refuses the op
unwritten, and the core, which reads the configuration when it stamps the
row, decides it. A change of configuration between the publication and the
journal therefore reaches the core instead of being stamped with the version
of a rule that is no longer in force. The core's own op is stamped as it
decided, with one exception: it decides from the journal as it stood and
journals once it holds the writer lock, and the fast path's rows go in
meanwhile, so a `Singleton` row of the node's own clients that would land
behind an open gated row of the node's own is stamped `Group` at the same
version by the store, and the core reads the stamp back and waits for the
group (a `Singleton` row journaled behind a gated row is replayed without it
at a root's crash, after its client was answered). The core publishes the rule
it is about to stamp before it journals, so the fast path's rows that go in
while it waits carry the rule it decided and not a previous step's. The rows
a takeover re-journals (the predecessor's tail, the delegate's own rows)
carry the lease version of the successor, the configuration of the journal
they are rows of and not the commit configuration of the group that
committed them (step 5 must not read them as such), and the rows the root
appends of a delegate's stream carry the generation's applied `DelegGroup`
version (read in the journaling transaction, `Singleton` tag), never a
version-0 placeholder.

**Plan 46 M1.1 step 5 (2026-11-06): reconfiguration commits under old and
new, uniformly; the singleton transition is a lease bump.** A row keeps the
rule of the configuration it was journaled in, and a change of the
configuration commits its position under the old rule and the new one, every
later row under the new one. For the root, a configuration is the held
lease's backup set, acknowledgement policy and singleton flag
(`Lease::singleton`, new): when a landed change (a reconfiguration, a
singleton bump, an adopted re-read of one) replaces it, the replaced
configuration is closed at the journal's tip (`AckState::spans`), and nothing
past that tip is acknowledged before the closed configuration's own rule (its
backups' holds, or the archive) has committed the tip: `durable_jseq` is
capped by every closed configuration not yet covered, a singleton's closed
configuration never caps. For a delegate generation the same holds for the
`DelegGroup` record (`DelegateState::group_spans`): a row journaled under group
v1 is committed by v1's members, or the log, after v2 is applied (the root, for
a group with no backup). The singleton transition is the event-time test
(`backup_could_be_had`, which now counts a node that has sent the root a
request: a forward, a settle, an inbox batch, until a roster read or a directory snapshot issued after the request says otherwise) acting through the lease: when it
flips against the lease's flag the root issues a reconfiguration CAS of the
same backup set that moves the flag (`singleton_maintain`, in the event that
flipped it); the answer-alone rule needs the lease to say singleton, the test
to say singleton, and every closed configuration covered. Nothing is answered
alone from the trigger until the bump lands and the archive carries the
journal through it, on every path: the core's answers and the FUSE fast path's
alike (the published `lone_ok` is off while a closed configuration is
uncommitted, so a `Singleton` row journaled there waits like a gated one) (the
C8 model's conditions 1 to 3: peer to singleton waits for the archive,
singleton to peer from the event); the claim CAS of a tenure
stamps the flag from the claimant's test at that moment. The per-event flips
are gone: a gated row of a configuration that a change replaced is no longer
re-tagged `Lone` when the gate goes off (it is answered by its own rule once
the change that replaced it is covered); the re-tags that remain are the row of
the configuration in force answered on this disk alone (a row journaled before
the event's singleton test was assessed that the test then finds lone) and a row
of any version answered in an epoch's hold (a deposition replays it, as the answer said),
in the version the row was journaled in, never the placeholder 0
(`Meta::reclass_journal_tx`; the sim oracle judges every re-tag), and
a row journaled under the singleton's configuration is stamped `Singleton`
from the moment the lease says so though its answer waits for the closed
configuration. A claimant is in the roster (C8 condition 4): the admin leave
records the retirement in every lease, fencing the one the node held
(`Lease::fenced_for_retirement`) and marking the others
(`Lease::with_retired`), and `classify` refuses a claim by a node a lease
lists as retired, so a node retired while it was not root cannot claim either
(a lease object created after the leave is not covered: partitions' leases
exist from the filesystem's creation, and the node's own registry poll stops
it within seconds); the remaining loss is Q6's accepted window (a singleton's own
clients' rows journaled while its view had no peer, exported on return).
Rows a takeover re-journals carry the successor's version and are not read as
commit configurations by any of this (only the lease and the `DelegGroup`
records make a configuration).

## ADR-34: Kernel FUSE race workarounds

**Context**: three races in the Linux kernel's FUSE client, reproduced on
every distribution kernel from 5.10 to 7.3 by a draft patch series and on
Constellation by the `kernel-race-*` scenarios: (1) a write-through
`write(2)` unlocks its uptodate page before its `FUSE_WRITE` reaches the
daemon, and a drop of the page in that window lets a read fetch the
pre-write bytes, which the kernel then serves for an acknowledged write;
(2a) the kernel marks cached attributes valid before it stores them, so a
`stat` racing an install after a directory change copies the old values
once; (2b) a reply generated before a directory change but processed after
it cancels the change's invalidation for the attribute TTL. Until plan 42
every open dropped a file's pages (no `FOPEN_KEEP_CACHE`), which made
close-to-open hold for pages and repaired race 1 at the next open.

**Decision**: (W1) an open keeps the file's pages exactly when they are
known current: the engine answers the open with a stamp of the committed
content, the last dropping open saw the same stamp and its drop is known
complete, and nothing since could have made a page differ from what the
view answers (a data notification written or lost, a failed or short
write, a direct-I/O open, a read the race-1 bookkeeping cannot vouch for);
never under `--cto strict`. The engine reports what changes content under
a kernel without changing the stamp: an uncommitted session, a commit
through another view, a stranding rollback. (W2) the frontend follows every
drop it causes or can see coming and the pages reads fetched since; the
write the kernel's own serialization identifies as the one that may have
been in the window has those pages invalidated before it is answered, from
a repair lane with a bound that runs only while the write is alone on the
file. (W3b) a namespace reply is preceded by an attribute-only
notification for the directories it changed and the inodes it moved,
which makes the kernel reject a reply from before the change — for every
operation under `--cto strict`, where it costs no request, and in bounded
mode only for an inode an attribute reply may still be on its way to the
kernel for, tracked until the task's next request, a notice for the inode
or the task's exit, never by a clock (plan 42 F21: the notice invalidates
the whole attribute mask, so each one costs the next path walk a
`GETATTR`). (W3a) a
directory's attributes get no kernel lifetime under `--cto strict`; in
bounded mode the default is the view's TTL (plan 42 Q1, decided: `zero`
there made warm `git status` 2.6 to 7.9 times and `make -q` 2.8 to 4.2
times slower, so race 2a stays a documented transient exposure). Each workaround's `auto`
follows its fix's verdict (an override, a probe on a private mount at
start, a table of releases); W1 is independent of the kernel.

**Consequences**: reopen-heavy workloads read from the page cache instead
of the daemon. Where W3b is on unconditionally (strict), each namespace operation
writes one more 40-byte notification; narrowed, the tracking of attribute
replies costs a few lock round trips per attribute request and a bounded
table (a full one writes the notice instead). A write on a file whose pages are dropped constantly (every
open dropping, a reader beside the writer) may wait for a repair; the one
self-block, a repair waiting on the write's own last page, is answered
after a short grace. Directory TTL 0 costs a `GETATTR` per directory
component of every path walk (`default_permissions`): 2–11 times the FUSE
requests of stat-heavy walks, measured (hence `entry` in bounded mode). Residuals on an unfixed kernel:
plan 42 §5.9 and [kernel cache coherence](../reference/features/kernel-cache-coherence.md).

**Rejected**: the writeback cache (a durability and ordering model of its
own); `FUSE_EXPLICIT_INVAL_DATA` (a remotely appended file would read
zeros at the old end); a time-bounded record of notices (no kernel bound on
the window); re-invalidating the whole written range from the handler (it
deadlocks on the writer's own locked page) or after the reply (the
writer's read-back wins the race); TTL 0 for files' attributes; repairing
ambiguous reads; a wall-clock-only repair bound; holding the first
post-change directory reply.

**See**: [plan 42](../plans/v1/done/42-kernel-race-workarounds.md);
`crates/frontend-fuse/src/{pagecache,repair,kernel_fixes}.rs`,
`crates/engine/src/view/kernel_cache.rs`; PROGRESS, "Plan 42".

**Detection, and the moved inode (plan 42 §5.4, F16)**: `auto` follows a
fix's verdict, which is an override if set, else a probe's for 0001 and
0003, else the table of releases (empty until the patches are merged);
`Unknown` counts as not fixed, so a gap in detection keeps a workaround on.
The probes run once per process, after the first mount, on a mount of their
own (a tiny in-memory filesystem the daemon serves), so no view's namespace
is touched: 0001 by whether an inode notification waits for a held
`WRITE`'s reply, 0003 by whether a `GETATTR` reply held across a `mkdir`
is cached. 0002 has no deterministic probe. A kernel with 0003 drops only
the changed directories' notices: `fuse_rename_common` still updates or
invalidates the moved inode's `ctime` without bumping its `attr_version`,
the 2b pattern, so the moved inode's notice stays whatever the verdict
(`node.status` `dir_change_notify_on` true, `dir_change_notify_dirs_on`
false). Decided with the workarounds (plan 42 §10, Q5 and Q6). See
`crates/frontend-fuse/src/kernel_fixes.rs` and `pagecache.rs`
(`PageCacheConfig::dir_notice_modes`).

## ADR-35: Clocks: rate, not offset

**Context**: until plan 43 C7b the lease, the seal watch, the promises and
the fencing tokens compared a value one node wrote on its own clock (a
lease's wall expiry, a promise's end, a token's window) with another
node's clock, and were safe only while the clocks differed by less than
half the lease margin (±500 ms at the defaults). Measured in the simulation
at offsets of a few seconds: a claimant ahead of the holder took a live
lease by TTL and granted over the holder's grants, a backup ahead sealed
a live holder at every renewal, an executor behind ran a stale operation
after the next grant. A node's *rate* error, by contrast, is bounded by
its oscillator (tens of ppm; 1 000 ppm budgeted) and a wall clock can be
off by minutes. C7-H1 and C7a had already put every local duration on a
clock that cannot err the dangerous way.

**Decision**: safety needs a rate bound per node and causality (a message
or an S3 object is read after it was written), and no bound on the offset
between nodes. Three readings of a node's clock (`constellation_types::clock`):
HONOUR never under-counts elapsed time (what a holder may honour is measured
on it), WAIT never over-counts (what a waiter outwaits), WALL is for status,
logs and identity keys; each of the first two is scaled by the node's rate
budget `ρ`, so a window measured on one node is exact for any oscillator
within it. Every cross-node decision is then a duration measured on one node
from its own send or receipt, or an observation of one object:
- *The lease* (`LeaseState::observe`/`classify`): a claimant remembers the
  renewal key `(holder, epoch, holder_clock, holder_wait_ms, released)` and
  the instant on its wait clock it first read it, and claims by TTL once a
  read still shows the key one holder's TTL (`ttl_ms` in the body) later; a
  released or fenced lease is claimable at once. A cold claimant pays one
  full TTL from its first read (about 60 s at the defaults).
- *The seal watch*: the holder's beats and appends name its own wait-clock
  readings, and the backup places the lease's end on its own wait clock.
- *Promises*: made for one lease key and counted per key; no clock of
  another node is compared.
- *Fencing tokens* (phase 1): the executor honours a token from its own
  receipt for what the holder's window had left, on its honour clock; the
  confirmation of a copied grant is the holder's own send reading. A token
  with no receipt (an S3 inbox batch, the replay queue) is judged exactly
  or refused.
- A suspend the kernel counts short is covered by a pad of a second per
  detected suspend on HONOUR only.
- *The cut and barriers between a root and a delegate*: decided to be
  root-anchored, as of the root's own request and reply (plan 43 C7b's last
  commit, after C4); not landed, they still compare the two nodes' wall
  stamps.

**Consequences**: the fault-injecting harness takes any offset (up to a
day) and its checkers subtract the offset they injected; the simulation's
default mix draws a constant offset per node in `[-2 TTL, +2 TTL]` and wall
steps up to 10 s. A cold claim waits a TTL from its first read
where it waited for the holder's wall expiry. What stays offset-dependent,
and says so: the lock cut and barriers (until the root-anchored cut), the
absolute stamp of a token when the operation's delay is not below `2 ×
margin`, garbage collection against S3's `Last-Modified` (a horizon of a
week), and a lease body without `ttl_ms` (an older build's, a singleton's).

**Rejected**: estimating the offset from beats or ReadIndex round trips
(NTP-style) and correcting each compare (it needs P2P, which the S3-only
paths lack, a fresh estimate that a step breaks, and a round-trip bound: a
delay assumption in every compare instead of one); detecting an offset and
refusing to act (undetectable without P2P, a liveness outage, and an
undetected offset is still unsafe); having a holder that learns it was
sealed stop admitting local sections (the traced violations came from a TTL
claim, not from the sealed holder).

**See**: [DESIGN.md §5](DESIGN.md#5-write-authority-the-one-rule),
[plan 43](../plans/v1/done/43-commit-rule.md) (Appendix B, the clock
inventory), `crates/types/src/clock.rs`, `crates/authority/src/core/lease.rs`,
`crates/store-s3/src/heartbeat.rs`, `crates/meta/src/locks.rs`.

## ADR-36: A dentry copies its inode's attributes only while the inode has one name

**Context**: plan 28 §P6 gave every dentry (`0x02`) a copy of its inode's
attributes, so that a listing with attributes is one range scan, and plan 29
M3c kept the copies exact: every write of the inode record (`0x01`) rewrote
the copy under each of the inode's names in the same transaction. §P6 priced
that on "`nlink` is 1 for all but a rounding error of files". For an inode
with *n* names every `link`, `unlink`, `rename`, `chmod`, `utimes`, truncate
and write commit rewrote *n* keys, and building *n* links was O(n²): 7.4 ms
per `link()` at 2,000 names through the mount, one `stress-ng link` bogo-op
38.7 s and 773 MB of journal. The shape is real (pnpm's content store,
`cp -al` backup trees, dedup tools).

**Decision**: a dentry carries the copy only while its inode is a directory
or has exactly one name (`T = 1`). A non-directory with two or more names has
*remote* dentries, `ino` and `kind` (9 bytes), told apart from a full one
(57 bytes) by length; there is no primary name and no election. The form is
one function of the inode record, `DentryRecord::for_inode`, used by every
writer, local and replay, in the transaction that writes the record: a
1 → 2 transition rewrites the first name as remote, 2 → 1 writes the
survivor's copy, and at two names or more an inode record write touches no
dentry. A lookup or a `READDIRPLUS` entry of a remote name reads the inode
record (one point read); `MetaStore::lookup` keeps returning the attributes.
`fsck` reports a dentry of the wrong form (`dentry_form`); a repair is a
rebuild from the log.

**Consequences**: `link`, `unlink`, `rename` and every attribute or manifest
commit on an inode with *n* names cost O(1) keys, measured flat in *n* (0.86
to 0.92 times the single-name cost at 2,000 names). A listing of single-name
entries is byte for byte what it was, with no extra read; a listing with
attributes of hard-linked names pays one inode read per such entry (what
btrfs, ZFS, CephFS and Lustre pay for every entry), and `du` reads each
inode once. Two replicas with the same namespace hold the same dentry bytes
and root hash: `nlink` is in the namespace and the form is derived from the
result of its delta in the same transaction (plan 30 §M12's commutativity).
A state directory written before the change holds full dentries on
hard-linked inodes and is rebuilt (no compatibility shim).

**Rejected**: no copy at all (plan 28 §14.10's `nocopy`: every listing a
scan plus a point read per entry, 12,039 pack reads for a cold `ls -la` of
1,000 entries against 30); attributes in the dentry alone (`dentry-auth`:
doubles `getattr`); a copy for the first *K* names, a primary dentry, a copy
without `nlink`/`ctime`, or a threshold `T = 4` (each keeps an O(K) or
election path in `link`, `unlink`, `rename` and replay for a listing win on
a handful of names).

**Status**: decided by the maintainer 2026-10-22 (plan 45 §9, Q1–Q5, Q7);
built (plan 45 H1–H4).

**See**: [plan 45](../plans/v1/done/45-hard-links.md) §4 and
[§9](../plans/v1/done/45-hard-links.md#9-decided-by-the-maintainer-2026-10-22);
plan 28 [§P6](../plans/v1/done/28-s3-native-metadata-store.md#p6--key-encoding-the-most-load-bearing-table-in-this-plan);
`crates/mtree/src/record.rs` (`DentryRecord::for_inode`),
`crates/meta/src/store/ns.rs` (`put_inode_record`),
`crates/engine/src/mtree_read.rs` (`check_dentry_forms`). Amends plan 28 §P6.

## ADR-37: Name-ordered listings with keyed cookies, and `READDIRPLUS` entries that are lookups

**Context**: DESIGN §12 designed `READDIRPLUS` (attributes with each entry,
from the dentry copies plan 28 §P6 keeps for it) and stable readdir cursors
from phase 1, and nothing served either. A directory page re-read, hashed
and sorted the whole directory, quadratic over a full listing, and plus
pages (about four times fewer names per page) would have made that worse.
Every plus entry that carries a node id is a kernel lookup reference, so
getting the accounting wrong either reaps an inode the kernel still holds
or leaks an orphan (ADR-31).

**Decision**:
- *Listings*: a page is a name-ordered range scan of the directory's
  dentries, resumed after a name. An entry's cookie is a keyed hash of its
  name (SipHash-1-3, 62 bits by default, 31 on opt-in for 32-bit
  userspace) under a key derived, never rotated, from the master key under
  E2E and otherwise from `gossip_secret` (label `readdir/cookie-v1`); a
  filesystem with neither is refused at mount. A small per-node cache of
  recently served pages, keyed by directory and cookie (never by file
  handle), turns a cookie back into its name; a cookie no page holds costs
  one scan of the names. While a directory is open its pages are pinned
  (128 MiB per directory, 512 MiB per node by default, each open stream's
  last page always), and the pins cross a handover. Listings become name
  ordered: an entry created ahead of a running listing appears, one behind
  it does not, and a renamed name may appear twice. The remaining inexact
  case (a cookie whose name was removed and whose page is gone) answers
  `ENOENT`.
- *Plus entries*: `READDIRPLUS` is negotiated as `auto` by default
  (`CONSTELLATION_FUSE_READDIRPLUS`: `auto`, `always`, `off`). An entry is
  what `lookup(dir, name)` answers at that moment, waited for as
  `getattr` of the child waits, and counted as a lookup reference only
  once the page's reply succeeds. An entry the view cannot vouch for is
  name-only: under `--cto strict` on a node that is not a lone sequencer
  (zero TTL), a name changed between the page and its attribute read, `.`
  and `..`, and a pid-0 lister whose attribute-reply marks are full (plan
  42 F21). A hard-linked name's attributes cost one inode read (ADR-36).

**Consequences**: a full listing is O(n) and a page O(page) for plain and
plus pages alike (50 000 names: about 10 ms against about 900 ms for the
per-page re-read, on four file systems); `ls -l` of a kernel-cold
directory takes about one request per page instead of one per name;
`rm -rf`, `find -delete`, `telldir`/`seekdir` and a `daemon --upgrade`
mid-listing resume exactly while the directory is open. A cookie changes
nothing on the write path. The first upgrade across the change is a
remount (no compatibility shim). The counters (`readdir` block in node
status: `lost_cookies`, `cold_scans`, `pin_overflows`, and the plus
counters per mount) report the inexact and costly cases.

**Rejected**: cursors by position in a per-stream snapshot (memory per open
stream, lost at a handover or a restart); a per-handle hint cache (an
`nfsd` re-export or a second handle cannot resume); an NFS-style bad-cookie
error (a FUSE server cannot send one; `ENOENT` is POSIX's "position
invalid"); plus entries straight from the scan without the `getattr` wait
(they could install attributes older than what the node's clients have
seen); a notice per entry when the attribute-mark table is full (the
name-only entry costs the kernel one lookup instead).

**Status**: decided by the maintainer 2026-10-22 (plan 40 §9, the
questions marked resolved and the coder spec's decisions); built (P1–P8;
the default `auto` stands unless the R8 measurements fail it).

**See**: [plan 40](../plans/v1/done/40-readdirplus.md) §4.5, §4.9 and §9;
`crates/engine/src/view/{listing,cookie,plus}.rs`,
`crates/frontend-fuse/src/adapter.rs` (`ReaddirPlus`); PROGRESS, "Plan 40".

## ADR-38: Automatic directory hash-range splits are off by default

**Superseded by [ADR-40](#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay)
(plan 46 M1.2)**: the ranges are deleted by plan 46 D5 (done in M1.2
step 1), not kept as an expert setting: `CONSTELLATION_DELEGATION_SPLIT`,
`delegate --range` (clap refuses it), the `range` of the delegation
record and table (`DirOwner::Split`, `GenState`), `place_splits` and the
placement's split half, the model `hotdir`, the harness scenarios
`hash-range-split-merge`, `cross-range-rename` and `two-gens-ack-cost`,
the `shared-dir-split*` sims and the benchmark's configurations `b` and
`c`. It was the main source of a node holding several generations. The
text below is the decision as it stood; the evidence stands as the reason
for the deletion.

**Context**: plan 30 §M12 lets the root's placement split a hot shared
directory into 2 to 16 name-hash ranges (GIGA+) and delegate each range to
the node that dominates it, with `CONSTELLATION_DELEGATION_SPLIT` (20 %) as
the share that makes a node a candidate. The split was on by default. The
directory-split benchmark (`bench/dirsplit`, T1 to T5 with 2, 4 and 8
writers, a crossover sweep over the root's round trip of 2 to 60 ms at S3
20 and 80 ms, three repetitions per cell) measured what it buys.

**Decision**: the placement does not split directories by itself:
`CONSTELLATION_DELEGATION_SPLIT` defaults to `0` (`placement_split_pct`).
The split stays as an expert setting (`CONSTELLATION_DELEGATION_SPLIT=20`
turns the automatic split back on) and `constellation delegate --range`
splits by hand whatever the setting. Whole-directory and subtree
delegation, which the placement still does by itself, is the recommended
tool for writers far from the root.

**Evidence** ([results](../../bench/dirsplit/RESULTS.md)):
- With random names (creates, create and unlink, renames), a hand split
  ran at 0.01× to 0.91× the throughput of no split in every topology, at
  every writer count and every root round trip measured, usually below
  0.2×. At 4 writers: 0.06× in one AZ at S3 20 ms, 0.02× at S3 80 ms,
  0.34× with every node in its own region, 0.72× with the writers
  together and the root 60 ms away.
- The crossover sweep shows the gap narrowing as the root moves away
  (0.13× at 2 ms, 0.44× at 20 ms, 0.70× at 60 ms, S3 20 ms) but not
  closing, and a slower S3 widens it (0.04×, 0.15×, 0.38× at S3 80 ms).
- Why: a create of a random name lands in the writer's own range with
  probability 1/N, so most creates are forwarded to another delegate, and
  an op in one range waits for the other ranges' streams through the root's
  S3 log, about 145 ms at S3 20 ms and about 500 ms at S3 80 ms. A split
  adds a range-to-range ordering cost and removes nothing.
- The automatic placement never split a directory of random names (it
  delegates a range only to a node that dominates it) and measured the same
  as no split there.
- A split pays only when every writer's names hash into its own range
  (synthetic): 1.2× to 3.3× within one AZ, up to 60× far from the root. No
  application chooses names by their hash.
- Delegating the directory whole to one writer ran at 12× to 39×
  (writers together, root far away) and 26× to 209× (every node in its own
  region) the throughput of no delegation.

**Consequences**: a default mount never splits a directory, so the
costs above and the split-only behaviours do not apply to it: no read
delegation on a split directory (every lookup in it asks the name's
sequencer), and cross-range renames recalling both ranges. They matter
only to those who enable splits or split by hand. Turning splits off does
not by itself rule out a node holding two generations (a hand split, or a
whole directory beside a range): a row of one that depends on a row the
other ended without is never acknowledged, appended or drained
([ADR-39](#adr-39-a-delegates-group-acknowledgement-waits-for-the-rows-dependencies-on-its-other-generations),
[delegations](../reference/features/delegations.md#a-row-whose-cause-was-lost-with-its-generation)).

*No splits under `--cto strict`.* The listing of a split directory is
answered by one sequencer, whose position does not cover the other
ranges' streams, so a strict `readdir` can miss a name another range's
delegate just created
([cto-modes](../reference/features/cto-modes.md#known-gaps)). The
maintainer chose to forbid splits in strict mode rather than build a
fan-out (a ReadIndex at every range's delegate and at the root, the reader
waiting for all of them), for a feature that does not pay off on real
names. On a node with a strict mount the placement never splits a
directory, whatever `CONSTELLATION_DELEGATION_SPLIT` says (one warning at
mount), and a hand split (`constellation delegate --range`) is refused
with an error; whole-directory and subtree delegation stay allowed. The
check is the node's own mounts', so a file system with strict mounts on
other nodes leaves the setting off on the nodes that can hold the root
lease. The sims, harness scenarios and the
benchmark that cover splits set the knob explicitly
(`hash-range-split-merge`, the `shared-dir-split` sims, bench
configuration `b`); a sim checks that nothing splits by default. The
mechanism stays maintained, as an expert setting.

**Rejected**: keeping 20 as the default (a split that never paid off on
real names, and that a workload with name locality by chance could trigger
at a measured loss); removing plan 30 §M12 entirely (the synthetic case
shows a split can win, hand splits have users who know their naming, and
the sims and model that check ranges guard code shared with the recall and
cross-subtree paths); off by default with the knob kept (chosen).

**Status**: decided by the maintainer 2026-10-29 (the directory-split
benchmark's recommendation); built.

**See**: [bench/dirsplit/RESULTS.md](../../bench/dirsplit/RESULTS.md);
[Delegations](../reference/features/delegations.md#hot-shared-directories);
[configuration](../reference/configuration.md); plan 30 §M12 in
[PROGRESS](../plans/v1/PROGRESS.md); `crates/authority/src/core/mod.rs`
(`placement_split_pct`), `crates/authority/src/core/placement.rs`
(`place_splits`).

## ADR-39: A delegate's group acknowledgement waits for the row's dependencies on its other generations

**Superseded by [ADR-40](#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay)
(plan 46 M1.2)**: with one stream per delegate node there is one total
order and one group per node, so a dependency across generations of one
node cannot exist; `deleg_caps`, `deleg_note_xdeps`, the xgen counters
(`status.delegation.xgen_*`) and the cross-generation handling of plan
45's key move (the open-elsewhere clause and its store half
`gated_open_elsewhere_tx`) were deleted in plan 46 M1.2 step 12. The key
move itself stays: inode keys follow the owner of the primary link's
parent, and an unlink that moves them is an ordinary single-owner op. The rule
below is right for the state it was built for; the state is removed.
(`SessionState::deleg_covered` stays: it is the fast path's
covered-for-good watermark, not part of this rule.)

**Context**: one node can hold two generations (the ranges of a split
directory, or a whole directory beside a range of another), and every op
of the node carries the node's whole session as its `deps`, its own rows
in every generation included. A `DelegGroup` acknowledgement waited for
the row's own generation's group only
([ADR-33](#adr-33-commit-is-the-configured-groups-acknowledgement-vertical-paxos-over-s3)).
So a row of B could be acknowledged through B's backup while it depended
on a row of A that was not committed, and when A then ended below that
row (reclaimed at the root's cursor; the row strands and is replayed by
rid, or never), B's end had no right answer: appending the row puts it in
the log ahead of its cause, or without it (the root's drain of B's sealed
tail did, by the void rule), and ending B before it drops rows the backup
acknowledged (the live recall did, once the stream stopped at such a row).
Waiting for the dependency waits for ever: nothing is appended at a voided
position.

**Decision**: a `DelegGroup` acknowledgement of row `(B, k)` waits until
B's group holds it and every row of B up to `k` has its dependencies on
the node's other generations committed by the same rule, computed to a
fixpoint over the node's generations (`Core::deleg_caps`); a dependency
lost with its generation aborts the acknowledgement. Then every row from
the first one with a lost dependency on was never acknowledged, and both
the live end (the delegate stops the generation before the row, its
recall answers the row before, the root appends no such row) and the
sealed tail's drain end the generation before it. The dependencies
counted include those on a generation the node no longer holds whose
rows are still in its journal and whose end it has not applied from the
log (committed only once the log carries them), and a row whose
dependency is lost when the delegate reads it for a batch stops the
generation before it, before any member holds it. The dependency is the
whole session's, not narrowed to the keys the row touches or the rows
the op read: the narrowing would let a causal dependency through (a read
of `/a/x` that wrote `/b/marker` shares no key) and the cost of the whole
session is small (below).

**Evidence** (the simulation, release build; the harness on one box):
- `delegated-two-gens-one-backed` (deleted with the ranges, plan 46 D5;
  node 2 held `d1` backed and a range of
  `d2` unbacked, wrote in both at once, lost the root and died): with
  the rule off, 40 of 200 seeds answered a write the log never carried
  (`returned success but completed 0 times`); with it, none of 2,000.
- The cost in the simulation, `delegated-two-gens-backed` (the same node,
  both generations backed by one node, four writers per node, no fault),
  seeds 0 to 1,999: 2,306 of 189,551 delegated acknowledgements (1.2 %)
  waited for the other generation's row, 12 ms on average (27,721 ms in
  all, 0.77 % of the 3,609,653 ms the acknowledgements waited
  altogether), 1,017 ms at most.
- The cost on real processes, the harness's `two-gens-ack-cost` (b holds
  `/d1` and range 0/2 of `/d2`, both backed by c; four threads on b create
  150 files each, two per directory), three runs against the same
  scenario with the previous daemon: creates p50 11.2, 11.2, 11.7 ms
  against 11.5, 11.6, 11.3 ms, p99 18.1, 18.0, 17.9 ms against 19.4, 19.5,
  17.2 ms. No difference above the run-to-run spread.
- A node with one generation, or with generations whose writers do not
  overlap in time, pays nothing: the rows' dependencies on the other
  generation are committed before they are read.

**Consequences**: the acknowledgement of a row on a node that writes two
generations at once can take the slower of the two groups; `status.delegation`
counts those (`xgen_acks_delayed`, `xgen_ack_delay_ms`,
`xgen_ack_delay_max_ms`). The delegate records the dependencies of each
row as it reads it for a batch and forgets them once the log carries the
row. The drain of a sealed tail still waits for a dependency that is only
not here yet. `Lone` and non-stealable rows are unchanged.

**Amended (2026-11-18, fix 1810)**: the dependency wait of a stream holder
that holds no root tenure (`Core::stream_deps_reached`) counts a generation it
does not hold (neither a grant of its own nor an own stream) only below this
node's own unshipped appends of it (`Core::unshipped_append_cap`, the cap the
root's commit rule uses), not as far as its session's index, which those
appends raised: a restarted old root's appended rows may never reach the newer
tenure's log. A dependency on such a row is not reached whether or not a
segment of the newer tenure has been applied yet. A void generation is capped
too: the cap, not the void mark, decides until the strand has run. The
deposition's strand has a second trigger for the same reason (plan 46 M1.2 step
7, `Meta::strand_appended_below`): a node that holds no lease, hold or lost
mark and has applied an epoch above its appended rows' strands them (member
copies, index retracted), at `Core::start` from the persisted applied epoch and
at every applied foreign segment while the strand is owed, so a crash between
the segment's apply, or a failed strand, is repaired. A root appends only under
a holder epoch of 1 or more, so no appended row is exempt (epoch 0 included).
A failed strand never holds the fencing floor down.

See: [Delegations](../reference/features/delegations.md#a-row-whose-cause-was-lost-with-its-generation);
`crates/authority/src/core/delegate.rs` (`deleg_caps`, `deleg_note_xdeps`,
`deleg_drain_tail`).

## ADR-40: Every acknowledgement is committed or final; one stream per delegate node; no server-side replay

**Status**: decided by the maintainer on 2026-11-01; to be built in the
stages of [plan 46](../plans/v1/wip/46-committed-or-final.md). Each stage
amends this record with what landed.
D3 (a root answers alone only as a singleton) is implemented by
[ADR-50](#adr-50-a-root-answers-alone-only-when-one-roster-object-lists-no-write-eligible-peer);
D3(b), the root's own sticky grants, is
[ADR-55](#adr-55-a-root-with-peers-and-no-group-writes-the-subtrees-it-dominates-under-its-own-sticky-grant).

**Context**: six weeks after ADR-33, the acknowledgement and
ordering-node-change area had produced 55 bug rows (41 integrity), 239
`fix` commits in `crates/authority` and `crates/meta` since 2026-09-18, a
37 % induced-defect rate (19 of 51 closed rows were introduced by changes
in the area; 9 of 13 first reviews did not clear), 16 rows found by review
with no oracle firing (the sim never reached the states), and non-test
core code grown from 22.4k to 46.5k lines. The rules of ADR-33 and plan 43
are right. The bugs come from the structure that enforces them: (1) the
commit rule decided *per row* by a five-way class function over mutable
state (`AckClass`; rows 24, 29, 38, 39, 48, 51 of the review are the class,
the writer lock, the lead and the published horizon disagreeing by one
step); (2) an acknowledgement the *server* can take back, so the server
keeps a second executable copy of every op and member copies with four
drop rules exist to exempt committed rows from it (11 rows are copies
racing); (3) a delegate as a second sequencer whose configuration lives in
an uncommitted log tip, with one node running several generations whose
rows depend on each other (ADR-39's fixpoint; a fix series dropped
acknowledged rows twice); (4) authority state in messages (plan 43 C4, the
right fix, unbuilt). A survey of other systems (Lustre, CephFS, HDFS QJM,
Aurora, FoundationDB, Spanner, CockroachDB, TiKV, Calvin, Raft, NFSv4.1,
Speculator) found none that acknowledges and later rolls the
acknowledgement back: they acknowledge after a durable quorum, or the
*client* keeps and replays the request while the server only truncates,
or commit is a provable function of durable state; in all of them the
commit rule is a property of the configuration, fixed for a tenure.

**Decision**:
1. **Every acknowledgement is committed or final.** A row is either
   committed when answered (the configuration's group holds it, or the
   archive does) or final without a group (a non-stealable authority: a
   designee, a sticky grant, an epoch hold with one member). Nothing
   acknowledged is ever rolled back. The one exception is a **singleton**
   (no write-eligible peer in the roster), which answers from its disk:
   nobody else can take its lease while it lives, and its restart
   re-adopts its journal.
2. **The commit rule is a property of the configuration** (the lease for
   the root, the node stream's group record for a delegate), changed only
   by a reconfiguration that commits under old ∪ new. A row carries its
   configuration version; `RowCommit::{Group{version}, Final}` replaces
   the five classes and every per-row decision site.
3. **One stream per delegate node**, covering a set of subtrees:
   `DelegateNode { node, gen, dirs }`, `SubtreeReleased { node, gen, dir,
   at }` (a row in the delegate's stream), `StreamReleased`,
   `DelegateNodeGroup`, `DelegateNodeEnded` replace `Delegate`, `Recall`,
   `RecallCut`, `DelegGroup`. Hash-range splits and ADR-39's
   cross-generation machinery are deleted. **No delegate is lone**: a node
   is delegated only with a group within the RTT budget or under a
   non-stealable grant.
4. **Far writers hold sticky, non-stealable grants**, taken automatically
   by placement; the root takes them on the subtrees it writes itself
   (never on `/`) when it has write-eligible peers and no group. The root
   never times a sticky grant out: the holder releases (idle, default
   about 60 s; clean unmount; suspend, hibernate and shutdown through a
   systemd-logind delay inhibitor; planned network-down through a
   NetworkManager pre-down dispatcher; a cooperative handover;
   `constellation release <fs> [--wait]`), or the operator abandons. An
   optional self-fencing timeout is a setting, off by default. Placement
   is sticky (a long dwell; recall by request).
   *Amended by M1.3 step 14 (2026-11-16)*: the full set of causes that end a
   sticky stream is the holder's release (its own leave's `LeaveNote`
   counts as one), the operator's abandon, `RecallCause::Undelegate`,
   `RecallCause::Leave` (an operator's leave of the node, ADR-61) and
   `RecallCause::Epoch` (a continuation epoch opening, `recall_all`); a
   designation also ends by `online`.
5. **The epoch hold is a group {owner, one member}**: its answers wait for
   one member's acknowledgement of the stream-ahead; a one-member epoch's
   hold is final.
6. **The server never re-executes.** The replay queue, `core/replay.rs`,
   `meta/replay.rs`, the fold, `derive_replay_op`, `Origin::Replay`, the
   replay half of drop-held and `ack=local` (`AckPolicy::Local`) are
   deleted. The requester's in-doubt retry by rid is the one copy of an
   unacknowledged op (the root's own op parked at a deposition takes the
   same in-doubt path the delegate's fast path takes today; plan 46 §5.5).
   A rolled-back *acknowledged* row exists only on a singleton or after an
   operator's abandon or a self-fence, and the node that holds its data
   exports it as a conflict copy (a new op), never as a replay. Conflict
   copies stay the artifact.
7. **Stages**: 0 — plan 43's C2g, C2g′ (drop-held option B) and C2h's
   scenarios without the flex strict flags; 1 — the Stateright model
   first (two-week timebox; if not proven, C3 as written goes first), then
   classes at the configuration, one stream per node with C3's verbatim
   re-ship folded in, sticky grants and placement, the hold as a group;
   2 — delete server-side replay and `ack=local`; 3 — C4 as specified,
   then C7b-8's root-anchored cut.

**Consequences**: a far writer's local speed is conditional on a sticky
grant (automatic), and a node lost mid-write blocks its subtrees for
other writers until it returns or the operator abandons, the failure mode
already accepted for groups (plan 43 G4) and designees (ADR-6). The root's
first op in a new subtree of its own waits one archive round trip for
the grant record; its ops directly in `/` wait for the archive when it has
peers and no backup. One LAN round trip inside a continuation epoch. A
singleton that dies with unshipped rows while a new node joins and takes
the lease after the TTL finds its rows exported as conflict copies on
return. Same-AZ latency, G1–G6, failover times and the S3 request counts
are unchanged. About 10–14k lines go, in the area that produced the bugs.
Mixed versions stay unsupported; filesystems created before the record
change are recreated (no shims, no version bump). Plan 43's C3 as
specified, C5, C6, the G1 p90 nudge and C2h's flex strict flags are
superseded; C2g, C2g′, C2h's scenarios, C4 and C7b-8 continue. ADR-19,
ADR-21, ADR-23, ADR-33, ADR-38 and ADR-39 are amended or superseded in
part as marked on each.

**Landed, no lone delegate (plan 46 M1.2 step 13)**: no delegate answers
from its disk alone. The root grants a placed or manual delegation only to a
node with a group within `CONSTELLATION_BACKUP_RTT_BUDGET_MS` (the root's
own link to it within the budget, or a backup its stream records); a sticky
or designated grant is final and needs none. A writer with neither is
forwarded to the root (placement counts `place_skipped_far`) until a sticky
grant (M1.3): its own ops cost the round trip to the root instead of the
disk. The lead (`delegation_stream_rows` as a commit input and the
published horizon), the lone↔group hysteresis (the gated mark and the
store's demotion of a `Singleton` row), `deleg_lost_after_ack` and the
`LoneLead` oracle are deleted; the batch size stays. The root cannot see a
backup a far node could find among its own peers, so such a node is not
delegated at first (a recorded backup does count). `Config::lone_delegate`
(`AUTHORITY_SIM_LONE_DELEGATE=1`) is the negative control that grants and
answers lone, as the model's `lone_delegate`.

**Landed, the epoch hold as a group (plan 46 M1.4)**: an epoch with two or
more members is a group of its owner and one member (`GroupOn::Hold`, the
version the continuation epoch's number). The members acknowledge the
owner's stream-ahead (`StreamAheadAck`, once their store has committed it) and
the hold's answers, own and forwarded, wait for one acknowledgement: one LAN
round trip more than the answer from the owner's disk by design (the
S3-outage row of plan 46 §7); measured at the M1.4 exit, about 7 ms per op for a
serial writer on ext4, xfs, btrfs and tmpfs, the stream-ahead holdoff (5 ms)
plus the round trip and the member's commit (PROGRESS, "Plan 46 M1.4 exit").
A one-member epoch's hold stays `Final`. A delegate counts a
row the hold holds only through a member's acknowledged seq, and a member
keeps what it acknowledged as committed for the next claimant to carry
(ADR-51). Deleted: the hold's `Final` for multi-member epochs, the hold's
`NonStealable` answer (variant 3(i) for the hold; designations and sticky
grants keep theirs until stage 2), `config_committed_jseq`'s "journal counts
until M1.4" branch and the two `strict_commit` exemptions that named M1.4
(`delegated-epoch`, `locks-unlinked-delegated-blips`). The flex strict flags are on
by default on every flex configuration. `Config::hold_answers_uncommitted`
(`AUTHORITY_SIM_HOLD_ANSWERS_UNCOMMITTED=1`) is the negative control that
restores the old answer. The exit's I4 ceilings are listed in PROGRESS, "Plan
46 M1.4 exit".

**Rejected**:
- *Finish plan 43 as specified* (C3, C4, C5, C6, C7b-8): keeps five
  classes decided per row, the lead and the lone↔group flip, generations
  with cross-generation dependencies, the server-side replay queue (C5
  renames it) and member copies with four drop rules; 8–12 coder-weeks
  inside the densest bug cell at the observed 37 % induced-defect rate,
  with rows of the 29/39/51 shape still reachable afterwards.
- *A majority log among backups* (Raft/QJM): no two-node failover without
  S3 as witness (then it is B2 again), a WAN round trip when voters span
  continents (hard constraint 4), a second trust root; ADR-2's and the
  arbiter study's verdict, unchanged.
- *S3 Express One Zone as the log tier*: AWS-only, one AZ, a second
  bucket (hard constraints 1–2, ADR-27); even allowed, about 10 ms is ten
  LAN round trips.
- *Calvin-style deterministic ordering* (the log carries inputs with
  read/write sets, replicas execute): Calvin's own authors name the
  asynchronous replication of the sequencer log, the mode constellation
  would be in, as the failover problem; no gain over the verbatim
  re-ship of effects.
- *A client-owned replay list with `ack=local` kept as an opt-in*
  (Lustre/Ceph style for a lone root's own clients): correct, but it keeps
  a rollback-and-replay path, its persistence and its oracles alive for
  one opt-in that designations already cover for offline laptops; the
  requester's existing in-doubt retry covers every unacknowledged row
  once the root's own parked op takes the in-doubt path, so no list is
  needed.
- *Keeping lone delegates* (the lead, the flip): the source of rows 29,
  33, 39; a sticky grant gives the same latency with a final answer.
- *Hash-range splits as an expert setting* (ADR-38): the only source of
  multi-generation nodes that is not a hand action; measured to lose on
  real names.

**See**: [plan 46](../plans/v1/wip/46-committed-or-final.md) (the
diagnosis, the design, the milestones, the per-topology behaviour, the
open questions); [plan 43](../plans/v1/done/43-commit-rule.md) (the
rules, the invariants I1–I5, what continues); the arbiter study;
[DESIGN §4](DESIGN.md#4-metadata-plane) and [§9](DESIGN.md#9-failure-handling),
which change with the code in each stage. Public sources: CockroachDB's
parallel commits (the "never acknowledged before committed" property),
Lustre's recovery overview (transno, `last_committed`, the client replay
list), CephFS's `Server.cc` early replies and `clientreplay`, Ongaro's
Raft thesis §6.3 (client sessions), RFC 8881 §2.10.6 (sessions and the
reply cache), the Calvin paper (SIGMOD 2012), Speculator (SOSP 2005) and
Rethink the Sync (OSDI 2006).

## ADR-41: A delegate counts the root's copy only through rows the root's tenure has committed (interim rule for Q16)

**Status**: decided by the maintainer on 2026-11-02, as an interim rule
until plan 46 M1.2's member copy lands; M1.2 may revert it (below).
Amends [ADR-33](#adr-33-commit-is-the-configured-groups-acknowledgement-vertical-paxos-over-s3)
and plan 43 Q16.

**Kept at plan 46 M1.2 (2026-11-16)**: the member copy did not replace it
(`root_append_cap`, `root_committed`); no longer interim.

**Amended by [ADR-42](#adr-42-a-takeover-gate-whose-journal-work-is-done-serves-the-generations-it-inherits)
(2026-11-03)**: the push runs while the root is usable *or in a takeover
gate whose journal work is done*.

**Amended by plan 46 M1.1 and [ADR-50](#adr-50-a-root-answers-alone-only-when-one-roster-object-lists-no-write-eligible-peer)
(2026-11-10)**: the `u64::MAX` branch (a lone root's journal counts as
committed for the group `{delegate, root}`) is deleted. The root reports
`committed` only through rows its own configuration has committed, and with
no backup that is the archive. A lone root can be taken over at the lease's
expiry while paused, and the claimant adopts the archive alone, so a row the
delegate answered on the root's journal is lost when the delegate then fails
(the model's `root_journal_counts` knob violates `acked_never_lost`). Such a
delegate's answers wait for the archive until the root has a backup. A root
with a live delegate generation is no singleton (ADR-50), so the branch has
no root left to apply to.

**Amended by plan 46 M1.1 step 1 (2026-11-05, the maintainer's "M1.0
answers", plan 46 §11)**: the lone-journal branch of the Decision is
removed. `committed` counts the root's appended copy only once the root's
own configuration has committed it (`Core::config_committed_jseq`): shipped,
or held by every backup it gates on; a lone root (no backup listed, none to
be had), usable or in an ADR-42 gate, commits by the archive alone. "Only
taken over at the lease's expiry" does not make its journal a second copy: a
lone root paused past its expiry is taken over from the archive, and a row
the delegate answered on that journal is lost when the delegate then fails
(model `node_stream`: knob `root_journal_counts` violates
`acked_never_lost`). An epoch hold's journal counted until plan 46 M1.4 (step 3,
below, ADR-40's "Landed, the epoch hold as a group").
Cost: such a delegate's `DelegGroup` answers wait for the root's ship.

**Context**: with no backup recorded for its generation the group of a
delegate is `{delegate, root}`, and the delegate answered a row once the
root had *journaled its append* of it (`DelegateStreamAck.through`, plan 43
Q16: "the delegate cannot observe the root's own backup acknowledgements,
and does not need to: two copies are the single-failure contract"). The
second copy has to survive the failure the group is built for, the loss
of one member, and a root's journal does not always. A root whose backup
has sealed its epoch (the backup takes the lease at the marker) is deposed
without knowing it, for as long as the backup's seal takes to reach it. A
batch it appends in that window and acknowledges lands in a journal that
nothing recovers: the new holder's log does not carry the row, the
delegate's group counted it, and the requester was answered
(`delegated-backup` `+commit` seed 451: node 2 seals epoch 1 and takes the
lease at 2,785 ms; root 1 appends row 1 of generation 7 at 2,787 ms and
acknowledges it; the delegate answers at 2,796 ms; the lease's holder
lacks the row). The rows reach the log only when the deposed root's PUT
beats the marker, which is luck. Oracle I1 (no answer without a committed
row) found it in ten seeds of five configurations
(`delegated-backup`, `long-delegated-backup`, `placement-hot`,
`long-delegated-late-answers`, `delegated-two-gens-backlog`; the last
three and two of `long-delegated-backup` with slow lease reads). It is the window plan 43 C3 §5.4 item 4 names
(a deposed root's journal rows, recovered by C3's member copy); Q16
assumed that recovery.

**Decision**: the root's acknowledgement counts for the group `{delegate,
root}` only through the rows whose append **its own tenure has committed**:
- the row is shipped (`journal_acked_seq`, or in `ack.shipped_rows`), or
- the root holds the lease, it is not lost, and `last <= durable_jseq()`
  (every backup the root gates its own answers on holds it; `u64::MAX`
  for a lone root or an epoch hold, where the root's journal counts: a
  lone root can only be taken over at the lease's expiry, and nobody seals
  it).

A root with backups therefore acknowledges only once its backups hold the
append, so its successor is one of them, or has sealed one, and holds the
row. The wire carries both numbers: `DelegateStreamAck.through` stays the
appended cursor (the delegate's flow control: where it re-sends from, what
it drops from its journal window), and `committed` (at most `through`) is
the committed prefix (`Core::root_append_cap`). The delegate keeps it as
`DelegateState.root_committed` and uses it where it used the cursor: the
group's committed prefix (`deleg_group_through`) and the removal of a
backup from the record (`deleg_group_maintain`). It raises
`root_committed` before it drops an acknowledgement that appended nothing
new, so the root's push (below) is never lost to the echo checks. The root
pushes: after every event (`Core::root_stream_push`), a generation whose
committed prefix rose above the last one sent is sent an unsolicited
acknowledgement, on the round and request of the delegate's last batch,
while the root is usable; without it the delegate would wait for its own
next batch. A push that does not come is asked for (Consequences).
`holder_append_committed` and its use in C3 answers (`Lone` excludes a
lone tenure's appends) are unchanged.

**Q16's recorded alternative** (the root's committed cursor: three copies
on a LAN of three, about two round trips pipelined) was "recorded, not
planned"; this is that alternative, restricted to the root's own
tenure's commit rule, and not a new copy. The delegate still cannot see
the root's backups, and does not need to: it counts what the root says.

**Consequences**:
- A no-backup delegate's `DelegGroup` answers (another node's forwarded
  op, and its own client's op while the delegate is not lone) take one
  more root-to-backup round trip, pipelined with the root's own ship,
  plus the push's hop: the batch goes to the root, the root's append goes
  to its backup, the backup's acknowledgement raises the root's commit,
  and the root answers. A root with no backup listed but one that could be
  had (a candidate being brought up, a peer in budget) waits for the
  archive, as its own answers do. A lone root, an epoch hold, and
  a recorded delegate backup are unchanged. Measured (G1's harness,
  release, topology 3's delegate, p50 / p90): create 464 / 611 us to
  711 / 847, rename 455 / 579 to 965 / 1,089, unlink 439 / 555 to 998 /
  1,124, chmod 397 / 532 to 1,110 / 1,286; G1 (the holder plus 500 us)
  is then over for rename, unlink and chmod (p50 by 207, 244 and 374 us).
  The maintainer accepted the overrun as temporary, against plan 43's rule
  that a failing gate stops its milestone, until M1.2's member copy
  (below) or a cut of the cost. Most of it was not the rule's round trip
  but the root's cap: `root_append_cap` read the generation's
  `journal_origin` range from index 0, over the deleted keys of every row
  it had shipped, twice on the delegate's path and in every root step
  while a push was due. It now reads from past the committed prefix it
  sent (a row the tenure committed stays committed; a new round reads the
  whole range again), and G1 is met on every op: chmod 648 / 777 us,
  rename 700 / 848, unlink 682 / 825, with a p90 margin of 23 to 36 us.
  The rule's own price is about 0.23 ms (two hops and two steps); the
  push already leaves in the step of the backup's acknowledgement.
  PROGRESS, "Oracle I1: class A" and "Item A's cost".
- Where the delegate's own backup is the root's backup too (topology 3),
  the commit takes one local round trip more.
- The root's push is one-way and sent once per rise of the commit, and the
  delegate has no other word of it. A lost push, a root restarted or
  re-adopted between the acknowledgement and the commit (the new
  incarnation's generation has no last batch to push on, and the root is
  the same node, so nothing changes the delegate's round), and a round
  change of the delegate's (the push carries the old round and is dropped
  as stale) each left a quiet delegate's parked answer until its deadline
  and the settle, 9 to 12 s; the outcome was still correct, through the
  holder's committed row. Narrowed: a delegate whose stream has nothing to
  send, and for which an answer has waited a stream tick on a commit the
  root has not told it (`root_committed < streamed_through`), sends the
  root an empty batch on its round (`deleg_poke_root`), once per tick per
  generation while it waits. The commit awaited is the generation's own
  (a parked row above `root_committed`, its group counting the root's
  copy), or that of a generation an answer is held by through a
  dependency (`deleg_caps`: the ask goes to the generation awaited), or,
  once the recorded backup is gone, the one the removal of the backup
  from the record waits for (`deleg_group_maintain`: `acked_max <=
  root_committed`). The root already answers an empty batch with its
  cursor and its commit, on the delegate's round, and keeps it as the
  generation's last batch, so its pushes go on too; the delegate counts
  the answer like a push. The ask is tracked apart from the batch of rows
  in flight (`DelegateState.ask`): a row executed meanwhile streams at
  once, and the ask's answer, failure or timeout never touches the batch
  or the stream's back-off. A refusal, a failure or a timeout of the ask
  backs the asking off as the stream's does (200 ms doubling to 2 s), and
  an answer ends it. Nothing is sent while no answer waits on the root,
  nor while the push comes within the tick (the healthy path: one round
  trip after the batch's acknowledgement). When the ask arrives, the
  answer is released within a tick (50 ms) of the commit plus the round
  trip of the ask; after an ask that is lost, by the request timeout and
  the back-off; after a refusal, by up to 2 s. A stopped or lapsed
  delegate asks nothing (what it holds is the holder's to settle). What
  the sweeps show with every push dropped: the commit is raised by the ask
  hundreds to thousands of times per 1,000 seeds, and the answers that
  wait a second or more fall where the push was their only word
  (`delegated-backup`, `long-delegated-backup`); elsewhere those tails are
  other classes and do not move. Carrying `committed` on `DelegRenewed`
  instead would have reached the same cases at the renewal period (ttl /
  2, 2.5 s of the 5 s default), through the off-core renewal lane, and on
  the wire.
- No version bump, no shim: both ends change together (the project
  carries no compatibility for mixed versions).
- The sim's `+commit` oracle holds on the seeds that failed
  (`i1_a_delegate_counts_the_roots_copy_only_through_what_the_roots_tenure_committed`).

**May revert**: plan 46 M1.2 gives each delegate node one stream and a
member copy (C3's verbatim re-ship of a deposed root's rows, folded in),
so that the root's own tenure no longer has to commit a row before the
delegate may count it; M1.2 deletes the delegate's lone class and
`root_committed` with it, and M1.2 may return to the cursor if the member
copy covers the window.

See: [plan 43](../plans/v1/done/43-commit-rule.md) (§4 the oracle, Q16),
[plan 46](../plans/v1/wip/46-committed-or-final.md) M1.2;
`crates/authority/src/core/delegate.rs` (`root_append_cap`,
`root_stream_push`, `deleg_poke_root`, `on_delegate_stream`,
`on_delegate_stream_ack`, `deleg_group_through`).

## ADR-42: A takeover gate whose journal work is done serves the generations it inherits

**Status**: decided by the maintainer on 2026-11-03 (plan 46 M0.3, S5, option
(a)); interim until plan 46 M1.2. Amends
[ADR-41](#adr-41-a-delegate-counts-the-roots-copy-only-through-rows-the-roots-tenure-has-committed-interim-rule-for-q16)'s
push and plan 46 M0.3's S2.

**Amended by [ADR-44](#adr-44-a-takeover-gate-whose-journal-work-is-done-recalls-on-demand)
(2026-11-05)**: a shippable gate recalls on demand, drains and journals the cut
of a generation a pending op or settle needs ended; it still seals, reclaims,
outwaits and re-delegates nothing.

**Context**: a successor's takeover gate keeps its view closed for the
read-delegation quarantine (12.5 s in the sim) long after its journal work is
done (`PendingGate::shippable`: the marker landed, the predecessor's tail is
applied, the node's own delegate rows are re-appended, the replays have run,
the lock mirror is installed). It learned the delegation table only when it
opened, so it refused every delegate's batch at `through=0`, left renewals
unanswered (S2) and bounced settles on their keys. An op on another node's
subtree outlasted its deadline plus the settle window (9 s + 3 s) and was
answered `EIO`, and the op then took effect when the gate opened (I4
`+unsettled`: 216 of 1,000 `delegated-holder-cut` seeds, 77 of
`delegated-backup`, 26 of `placement-hot`, 81 of
`delegated-no-backup-root-near`, 185 of `long-delegated-backup`). The
quarantine protects keys the previous tenure may have read-delegated: the
grants of a superseded tenure or of a previous incarnation, which no table
this tenure holds lists, and a lone node's kernel caches. A live generation's
keys are not among them: every row of the generation touches only the keys it
owns (a delegate executes only what resolves to its generation; a cross-subtree
op ends it first), the root grants nothing on them after the `Delegate`
record, and a delegate executes nothing before a renewal granted after the
root's earlier grants on the subtree were recalled or outwaited and after that
root's quarantine (every *first* renewal waits for both).

**Decision**: once `shippable`, the gate takes on the table's generations of
other nodes (`delegation_sync` at level `RootSync::Gated`; its own are taken on
and ended at the open, as before):
- it appends and acknowledges their batches, with `committed` per ADR-41, and
  pushes rising commits (`root_stream_push`);
- it answers their renewals; a *first* renewal still waits for the read
  quarantine (`deleg_renew_waits_for_reads`, answered by
  `Timer::GrantQuarantine` while the gate is still pending);
- it redirects a settle on their keys to the delegate, when the generation is
  live, unrecalled, within its window, the delegate is reachable, the settle is
  not the delegate's own, and this tenure has granted the generation (else the
  settle is `Held`: a delegate that lapsed while the gate was not shippable
  answers `NotHolder { root }` and the two would bounce it).
It recalls, seals, reclaims and ends nothing while gated: `start_recall` and
`deleg_recall_plan` (`RecallPlan::Gated`) refuse inside a gate, `root_progress`
ends no generation (the open ends a drained one), `on_deleg_expiry` re-arms,
and the gate serves only a generation it took on from the table
(`GenState::inherited`, not recalled, not ended). A gate that is not shippable
or is releasing is unchanged. A settle of the gated root's own plans no recall
(`execute_local_outcome`): the gate ends its own generations at the open, and
`start_recall` does not know them.

**Two findings of the review, closed here**:
- *A key can enter a generation through a root-only row* (plan 45's key move):
  an inode's keys belong to the owner of its primary name's parent (the lowest
  `RDentry` key), so the unlink of the primary name, in a root directory, of a
  file also named in a delegated one resolved to the root alone, recalled
  nothing, and left the file in the delegation with the read delegations the
  root had made on it still live. `TouchSet::from_op_in_names` holds the name
  that becomes the primary one (for an unlink, the names a rename or an
  exchange moves, the name a rename overwrites, a stranded replay's records),
  applying the moves one after another to a per-inode name list, so an op that
  removes the primary and then the next name of one inode (a stranded replay's
  records) holds the third name too; the op is cross-subtree and the root recalls and re-delegates
  (`delegate_dir`'s read recalls then cover the file). It closes the same race
  for a usable root. Cost: only while a delegation exists, in `keys_of_op_in`
  and the FUSE fast paths, the inode's names are read in key order only until
  the outcome is decided. The first names of an inode are read through its
  per-inode primary row (the `primaries` keyspace: the lowest `RDentry` key of
  the inode, kept in the same transaction as every write of a name, with a
  flag that says the inode has exactly that one name): one point get, then one
  seek at the primary. One name is read unless the primary leaves (then two),
  and a single-name inode is answered by the row alone. The cost does not
  depend on how many names were unlinked before, which a scan from the start
  of the inode's range did, because a delete leaves a tombstone at the name's
  key that a forward scan steps over before the first live key (in a link
  order where the primary stays and the others go in key order, M1 and
  stress-ng, 8,192 links with a grant took 25 to 48 s against 0.7 to 1.9 s,
  and the unlinks of the names that sort below the primary made every later
  one pay for them too). The keys are
  unchanged (an implementation note, no decision change: `from_op_in_names`
  asks `names(ino, limit)` for a prefix, starting at one and doubling it
  until some fetched name survives the op's moves, and the
  simulation and the meta tests compare it with the full computation); the
  ops it makes cross-subtree are those of an inode with several
  names whose primary name leaves while another name is in a delegated
  subtree. A delegate no longer executes the unlink of the primary name of a
  file whose next name is in another generation of its own (the state a
  review follow-up of 5b6a6b1e built could not arise any more).
- *The gate could recall or end a generation once it knew one*: closed at the
  choke points above.

**Consequences**:
- Settles on another node's live generation are answered by its delegate
  within the window, a delegate's grant runs through its root's takeover
  instead of lapsing, and the gated root's own clients waiting for a
  delegate's row are answered once the row ships (`ship_landed` runs
  `answer_awaiting_log` when rows shipped inside a gate; without that call the
  op waited for the next appended batch, applied segment or inbox recheck). Windows of inherited
  generations start at `shippable`, not at the gate's opening (the bound is
  unchanged: any instant after the tenure began). The off-core lane stays off
  in the gate (a fenced root publishes no certificate).
- `committed` inside the gate: a lone gated root (no backup listed) counted its
  journal at once (`u64::MAX`, as a lone usable root under ADR-41) until plan
  46 M1.1 step 1 (ADR-41's amendment): it, like a backed one, raises it when
  the row ships (nothing is backed before the gate opens).
- New interaction found by the sweeps, fixed here (two I1 classes):
  - *Fix A.* Inside the gate the replica's `completed` also holds what the gate
    re-appended to its journal; `answer_awaiting_log` no longer answers an op of
    this node from it before it ships (I1: an inbox op answered from the
    re-shipped tail). The guard skips exactly the rids whose `Completed` or
    `Refused` row is still in the unshipped journal; the node's own ship answers
    the op: `ship_landed` calls `answer_awaiting_log` when rows shipped while the
    gate is pending (the other answers are the next appended batch, applied
    segment or sealed drain, the inbox recheck, `resolve_moot_waits` at the open
    and the op's deadline).
  - *Fix B.* A node that is a generation's root and its recorded backup
    acknowledges a backup append only through what the log holds
    (`root_log_floor`), not through its own unshipped appends of the stream
    (I1: a delegate answered a row its backup did not yet hold). The floor
    applies to a usable root and to a deposed root as well as a gated one: it
    holds whenever the node has unshipped holder appends of the generation,
    whether or not it still has the generation's `GenState` (a deposed root
    drops it in `deleg_on_lease_gone` and keeps its unshipped appends in the
    journal, and in `log_stream_idx`, until its recovery strands them). An
    earlier version of this change applied it only while the node held the
    `GenState`, which left the deposed root open; the usable root was never
    open. Cost, open: the floor reads the generation's unshipped holder
    appends from index 0 (`holder_appends`), which walks the deleted
    `journal_origin` keys of the generation's shipped history. The holder
    append tip only rises and a strand deletes journal rows without advancing
    the shipped watermark, so the tip is clamped to the journal's highest seq
    (every unshipped append has its last row in the journal above the
    watermark): the full scan runs only while this node holds unshipped holder
    appends, mainly a backup that became the root at a takeover, and not on a
    recovered, deposed holder that stays a follower. It never runs in
    `root_append_cap` (plan 43 G1). No lower bound for the scan could be shown
    safe from the state the core keeps (the backup's last acknowledgement and
    `committed_sent` both count rows that are still unshipped), so a bound
    needs new tracking of the generation's first unshipped append.
- What the gate still cannot answer, as before and by this decision: an op that
  needs a generation recalled or ended (a cross-subtree op, a generation whose
  delegate rebooted and is stopped), and a delegate that restarted in the gate
  (its first renewal waits for the quarantine). (The first class is closed by
  [ADR-44](#adr-44-a-takeover-gate-whose-journal-work-is-done-recalls-on-demand); the delegate
  restarted in the gate remains.) Over 1,000 seeds (`+commit`,
  before and after, without and with `AUTHORITY_SIM_LEASE_READS=0:0:800:1000`)
  the unsettled `EIO`s with a sequencer reachable fall from 252 / 470 to
  144 / 251 (`delegated-holder-cut`), 85 / 131 to 32 / 74 (`delegated-backup`),
  35 / 42 to 8 / 30 (`placement-hot`), 91 / 133 to 30 / 57
  (`delegated-no-backup-root-near`), 236 / 413 to 109 / 199
  (`long-delegated-backup`); the residual sampled (PROGRESS, "S5") is these
  classes, not the settle on a live delegate. The allowed count of "no
  sequencer in time, generation outwait, keys across generations" rises, and
  the classifier (`sim/reach.rs`) did not change: its input did. A gated
  renewal now publishes a later grant end, so `gen_end_due`'s `by_grant` moves
  later, and an op on a generation whose delegate is not in force becomes "no
  sequencer in time". That is a real outwait of the product, not a relabelling
  that hides I4 cases, and a real availability cost when a delegate dies inside
  the gate: the root cannot end its generation before the later window. The
  totals fall.
- No version bump, no shim.
- Residual, not new: a root grant on a directory whose entry names a multi-link
  inode with its primary link inside the subtree (ADR-36's dentry copy of a
  directory's attributes, and a remote-dentry lookup of a multi-link inode) is
  not recalled by the append of a delegate's row; a usable root's own grants
  have the same shape today. The gate adds the previous tenure's grants to this
  class for its span. A grant the previous root made only in memory is trusted
  through a delegate's `first: false` renewal (`until == 0` is the delegate's
  "never granted in this process"; a same-boot restart sends `first: true`
  again, conservatively).

**Rejected**: (b) a shippable gate recalls the generations (`DelegCut`): it
ends grants that plan 46's sticky grants are meant to keep, and it executes a
recall inside a view that is closed.
[ADR-44](#adr-44-a-takeover-gate-whose-journal-work-is-done-recalls-on-demand) takes the
on-demand form instead.

**May revert**: under plan 46 M1.2's one stream per node with a member copy and
sticky grants, the gate's inheritance of a node stream and its handling of
renewals are re-derived from the node's record. If M1.2's ownership walk or the
member copy makes the root's append unnecessary inside the gate, this rule goes
with `GenState`.

See: `crates/authority/src/core/delegate.rs` (`delegation_sync`,
`root_gated_shippable`, `gated_serves`, `on_delegate_stream`, `on_deleg_renew`,
`deleg_recall_plan`, `root_log_floor`), `holder.rs` (`gate_settle`),
`client.rs`, `crates/meta/src/replay.rs` (`TouchSet::from_op_in_names`);
[plan 46](../plans/v1/wip/46-committed-or-final.md) M0.3 S5; PROGRESS "S5".

## ADR-43: A generation number carries the epoch of the tenure that minted it

**Status**: decided by the maintainer on 2026-11-04 (plan 46 M0.3, the L4
follow-up). Amends the generation identity of
[ADR-23](#adr-23-delegated-sub-sequencers-over-one-log); the rule of ADR-41
and [ADR-42](#adr-42-a-takeover-gate-whose-journal-work-is-done-serves-the-generations-it-inherits)
(a gate inherits other nodes' generations *by number*) is unchanged.
Amended at plan 46 M1.2 close (2026-11-18): the orphan-rows paragraph states why a delegate's gated row never meets
an orphan cut of 0 answered (review M4).

**Context**: a root minted `max(its counter, table.max_gen() + 1)` from its own
view of the log. Two roots of different epochs whose views agree on `max_gen`
minted the same number. That happens whenever a root is deposed without
knowing it (a seal-based takeover, a suspend) and keeps granting, in two
directions: the deposed root's grant never ships and the successor then mints
the same number ("orphan first": the void its journaled end left met the
successor's grant, L4, placement-hot 6239, 15418), or the successor's grant is
in the log and the deposed root's lagging replica mints the same number for
another directory ("real first", placement-hot 16871: four nodes held the real
grant's rows and marks of the number when it was minted again). A probe on the
old mint counted it: 133 of 20,000 `placement-hot` seeds (knob
`AUTHORITY_SIM_LEASE_READS=0:0:800:1000`) and 0 to 5 of 2,000 in each delegated
configuration. Every per-generation key assumes the rule that the code states
("a generation number is a stream's identity, never reused across roots"): the
session void, the journal origin and the L1 mark, `deleg_idx`,
`deleg_stranded`, `deleg_held_boot`, `deleg_log_idx` and the void cut, the
delegate backup's tail, seal and acknowledgement, the read delegations' epoch.
With a reused number, state left by one grant is read as the other's: mostly
liveness (a stream gap, a delegate stopped, a backup sealed for good), and three
integrity paths (the origin-keyed retire, the L1 mark, the backup's tail and
acknowledgement). No sweep witnessed an integrity failure (no delegate executed a
row under a grant the log never carried), but the precondition of those paths
is reached often, and plan 46 M1.2 keeps `(gen, idx)` as the stream identity.

**Decision**: a generation number is minted by one tenure, in its own epoch's
block.
- `gen = epoch << 32 | n`, `epoch` the lease epoch of the S3 lease the minting
  root holds (`LeaseState::held_epoch`: one holder per lease epoch, every
  acquisition takes `epoch + 1`; a continuation-epoch hold has no such epoch and
  mints nothing, and `delegate_dir` refuses under one anyway), `n >= 1` from the
  node's persisted counter (`next_deleg_gen` in `local`, the value `gen + 1`).
- The counter is committed and `sync`ed before the number is returned, so before
  the grant leaves (the idiom of `kv_set_durable`). That sync is load-bearing: a
  node re-claiming its own lease keeps its epoch (`own` implies the previous
  epoch), so one epoch spans a crash and restart of its holder, and commits are
  `PersistMode::Buffer`: without it a host crash after the grant left could mint
  `n` again. The sim cannot witness this (a simulated crash keeps the `Meta`), so
  the meta test of the counter across a reopen covers persistence only.
- A root mints only in its own block; a number outside it, from any source, is
  refused (`MetaError::Invalid`, "outside epoch E's block"): `gen =
  max(counter, at_least, epoch << 32 | 1)`, and a `gen` whose epoch is not the
  minter's, because the counter or the log's floor `at_least = max_gen + 1`
  names a later tenure's number, is not minted (a legitimate holder of epoch `e`
  cannot see a block above `e`: epochs only rise and a higher epoch in the log
  deposes it; so the refusal is the deposed root's, and a rule of its own is not
  needed). `at_least` stays as the floor for a lost counter. A block is exhausted
  at `n = u32::MAX - 1`; an epoch above `GEN_MAX_EPOCH = 2^29 - 1` cannot mint
  (lease epochs grow by one per acquisition: unreachable).
- A re-adopted epoch continues its counter; a re-win after a loss is a new epoch
  (`epoch + 1`) and a new block; a replica rebuilt from a side replica keeps
  `local` and with it the counter. `max_gen` stays monotone in log order (`n`
  rises within a tenure, blocks rise with the epoch), so "the log's highest number
  floors the next mint" and `deps()`'s newest-first cap keep working.
- Number space. The numbers are large and sparse. `GEN_MAX_EPOCH` keeps every
  `BASE + gen` space of the code inside its own range: a delegate's backup tail
  (`DELEG_BACKUP_BASE + gen`, in `backup_tail` beside the member copies at
  `2 << 48 + epoch`) moves from `1 << 48` to `1 << 62`, because a number of epoch
  65,536 reached `2 << 48`, so a delegate's rows would have landed on member-copy
  slots and each side's clear would have deleted the other's (`backup_clear` now
  stops at the member copies' base; `deleg_backup_slot_never_meets_a_member_copy_slot`);
  the parked-wait ids (`1 << 62 + gen`) and the read delegations' epochs
  (`1 << 48 + gen`) stay below `2^63`. `tail_key` is fixed-width big-endian, a
  `Streams` entry and `Gen` are `u64`, the model crate's bitmask generations are
  its own abstract ones.
- The session's restart seeding walks the generations the store keeps a key of
  (`deleg_log_idx`, `deleg_void_cut`) and the live ones, not `1..=max_gen`, and
  voids a keyed generation the table does not list only at or below the table's
  highest (`seed_generations`): a key above it, which a deposed root's stranded
  appends leave behind (`retract_log_idx_tx` keeps the key while the strand rolls
  the table back below it), names a grant the log may yet carry, and is held, not
  voided. A generation the table ended before the open with no key left here (the
  rebuild window of a side replica that began after the end) is voided lazily, at
  the cut 0 the eager seeding gave it, when a root's check of a dependency on it
  says no (`Meta::reaches_deps`, `reaches_streams_deps`, and `deps_lost_deps`,
  which the executors ask first: `holder.rs` `mutate_request`, the delegate
  stream's append and drain; were only the reaches check to void, the first
  arrival of an op whose dependency is past the generation's real cut would pass
  `deps_lost`, be reached by the void and execute ahead of its cause; one table
  read, on that path only). Only a generation that ended before the open qualifies
  (`SessionState::ended_before_open`): the end of one this incarnation saw may be
  a streamed-ahead install the successor strands, and only the durable log voids
  those. The same rule holds for an end that only outstanding speculation carries,
  at the open and on the read path: a `Recall`/`RecallCut` among the records of a
  live `Shadow` or `Streamed` entry, for a generation with no `deleg_void_cut` key
  (`Meta::speculatively_ended_generations`), is not an end yet. Such an install
  wrote the table row without the void, and both the open's seeding (from the
  table the store holds) and a read's `void_ended_among` (from the current table)
  would otherwise void it, and the entry's strand relists the generation with
  nothing to lift the void (only a `Local` strand stages an unvoid): a dependency
  on rows of it the replica does not hold would pass `reaches_streams`, an op
  executing ahead of its cause (the seed-6239 class). The seeding treats such a
  generation as live, held through its log index, and `void_ended_among` skips it
  (the table and the set read in one snapshot); the durable `RecallCut` voids it at
  the record's cut. A stored table's `max_gen` also counts a streamed-ahead
  `Delegate`, so the bound `gen <= max_gen` can sit above the log's: a keyed number
  below such a grant of a later tenure is an orphan of an earlier one, and voiding
  it matches the orphan rule. (The first version voided any unlisted generation below `max_gen`; the
  sweep moved four seeds of `long-delegated-late-answers` 0..100 and the
  unsettled ceiling test failed.)
- The in-process rebuild (`replace_ns_from_rebuilt`: the driver's and the sim's
  retention and deposition rebuilds, nothing reopened) replaces `ns` wholesale, so
  a generation that ended inside its window would have no key here and the session
  would not be seeded again: a dependency on it would wait for the rest of the
  process, and after a restart the lazy void would meet it at cut 0 and report
  dependencies at or below its real cut as lost. The rebuild copies the side
  replica's `deleg_log_idx:*` and `deleg_void_cut:*` keys (raise-only, after the
  reset's strand), seeds the session from the store as an open does (the cut of an
  ended generation is set from the store, not raised over the session's: a deposed
  root's own stranded cut may sit above the log's) and takes the side replica's
  table, read before the commit, as the open-table snapshot. Not the table the
  store holds after it: the reset re-applies kept committed entries onto the
  rebuilt namespace, and a streamed-ahead `RecallCut` among them writes the table
  row without the void, which the restriction keeps out of `ended_before_open`.
- What the sweeps do not witness. The sim's nodes open one in-memory `Meta` and a
  simulated restart keeps it (`session().reset()` keeps the open-table snapshot,
  the empty one of the creation), so at a restart `ended_before_open` is false and
  the seeding runs on an empty store: the sim never exercises the restart's
  lazy void, and "the sweeps match main" says nothing about it; only the meta
  tests (`generation_epochs.rs`, the session unit tests) cover it. The sim does
  run the in-process rebuild, which refreshes the snapshot, so the restricted
  lazy void and the rebuild's key copy are reachable there, after a rebuild only.
- What an orphan number leaves behind keeps its own identity. An orphan number is
  below the successor's block and never listed. It is voided for good once the
  table passes it: on the root's forward path only after a restart or an
  in-process rebuild (the seeding, or the lazy void, meets it then); within an
  incarnation, only a read voids it (`void_ended_generations`), and not an end only
  outstanding speculation carries. The orphan-rows item is closed for the operator-abandon and the no-tail takeover cases
  (`OrphanProof`): an abandon of the root group of an epoch (`GroupAbandoned { gen: 0 }`) proves the log never grants a
  number of that epoch or an older one that it does not carry yet; a takeover marker that carries no tail
  (`TailFollowsThrough { prev_epoch, through: 0 }`, no other tail announced) proves it for numbers of `prev_epoch` only (its
  later segments are fenced, none of it is re-shipped, and only a tenure's own successor re-ships a tenure's tail; an older epoch's
  committed rows may still ride a tail a later claim fetches, D2; members may hold committed rows of that epoch, as after a
  claim without a tail, and drop them under member rule 2, and a committed entry's grant is never stranded, so stays listed).
  Only the first marker of an epoch carries the no-tail proof: a root that re-adopts its own lease after a restart keeps its
  epoch and ships a second marker whose no-tail record says nothing of the tail its tenure's first marker announced and its
  journal may still hold, so a replica honours the record on the first segment of an epoch only, and the claimant of a
  re-adoption never gets one. A covered number that the table no
  longer lists, that this replica holds no trace of in the log (no cut key, no log index) and that no outstanding speculation
  ends is ended as the log's `Recall` would, at what the log holds of it (0), after the cut loop (a generation the segment
  itself ends stays out by its cut key): its rows roll back and replay by rid (a delegate's gated row is dropped there instead, C2 §3.8. Such a row is never answered: the delegate honours a
  grant only once the root's configuration committed its `DelegateNode` (plan 46 M1.2 step 8b: a lone root streams
  nothing ahead, a backed root streams only rows its group holds as committed, an uncommitted streamed grant waits
  for the log), and a `DelegGroup` answer needs the root's committed prefix of its appends (ADR-41, amended) or the
  delegate's own backup under a `DelegateNodeGroup` record the delegate applies from its table, which follows the
  grant. Either way the grant is in the root's group or the archive, so the claim names a tail that carries it or the
  log lists the generation, and no orphan end at a cut of 0 meets an answered row. Witnesses:
  `acked_at_or_below_cut` strict in every configuration, the core test of step 8b, and
  `an_orphan_end_drops_a_delegates_gated_row_of_a_grant_it_never_honoured`. The L2b pin retired at the M1.2 close.) Candidates are the table's list before the
  strand, the numbers a live entry's records grant (a streamed `Delegate` whose `RecallCut` streamed too), the generations
  this node holds delegate rows of (`deleg_gens_awaiting_end`) and those of its live shadows and hints. Old-mint numbers are
  left alone. The claimant never applies its own marker as a segment, so its takeover strand runs the same rule with its
  marker's proof (`strand_for_takeover_carrying`), and marks the ended numbers stranded: a claimant that was the orphan's
  delegate otherwise kept its rows of it and shipped them as its first root rows, rows of a generation the log never granted,
  ahead of the stranded root rows they were executed on. For the same reason the gate's re-append of its own delegate rows
  after a re-applied tail skips a generation the table does not list. Restart seeding exception: a kept cut above `max_gen`
  voids at restart; cut keys come only from a durable end the log applied, a root's own journaled end (retracted on strand),
  a rebuild's copy of the side replica's keys, or this rule, so a streamed-ahead end (no key) stays live. The N4 case (a
  streamed-ahead `Delegate(g)` and `RecallCut(g)` both outstanding at a restart, then stranded) is closed when the strand is a
  covered marker's. The claimant's proof is persisted per epoch (`local["gate_orphan_proof"]`) before its marker can
  ship (a failed write withholds the marker: the gate stays pending and retries), and the strand of a re-adoption of the same epoch reads it back (an other epoch's is ignored; a re-adoption writes none),
  so a claimant that crashed between its marker and its strand still runs the rule; a backup-role read or write failure fails the claim or acquisition (never "no role, no tail"), and a marker's abandon comes from the gate's `gate_abandoned`, not the in-memory claim; a takeover that ships no marker (a released
  lease) computes and keeps no proof. A claimant's strand also takes out, with or without a tail, its own delegate rows of every
  generation the table does not list (plan 46 M0.4 review MUST-1): with no tail nothing older than its claim that the log
  does not carry ever ships, so such a generation's `Delegate` never reaches the log; the rows are queued for replay by rid
  (the replay dedups against the rid's outcome in the log, so a rid the log settled `Refused` never executes), the generation
  is ended at what the log holds of it and marked stranded. This closes the integrity side of a takeover that carries a tail
  below a grant: the grant's delegate, claiming later without a tail (its predecessor had no backup, or released), shipped
  those rows as root rows under an origin the log never granted, completing rids the log had refused
  (`a_claimant_without_a_tail_ships_none_of_its_rows_of_a_generation_the_log_never_listed`). Residuals, still open: a
  takeover that carries a tail (a grant past the sealed `through` never ships, but a replica cannot tell where the grant sat
  without per-row tail facts), so the stall and the N4 wait remain there on every replica until the generation's delegate
  claims the root (no row of it reaches the log: only the delegate's journal holds them past the sealed `through`, and its
  own claim now strands them; the delegate's replica shows their effects meanwhile); a rebuild window spanning the marker; a re-adoption whose crashed predecessor never landed its first marker (the
  re-adoption's marker is then the first of the epoch; its tail is re-shipped from the persisted backup role, and a
  re-adopted lease that names an inherited tail never gets a no-tail record); the persisted proof's read failing (read as
  none; the crash window is then open); and a sticky grant (plan 46 M1.2: a later tenure
  journals `Delegate` for an older number), which voids the no-tail rule's premise that a number is minted and journaled only by
  its epoch's tenure: the rule must be revisited before sticky grants land.
- Plan 46 M1.2: `DelegateNode.gen` is minted by the same rule; a sticky grant keeps
  its minting epoch across tenures (the number is the grant's identity, not the
  holder's ownership); `gen_epoch(gen) == my epoch` now says "granted by this
  tenure".
- No backward compatibility: a store's old small counter and old numbers are
  harmless (the block's start is the floor, an old number is below every block),
  and no old on-disk state needs reading. No shim, no version bump.

**Residual, outside the model**: a state directory wiped and then re-adopting its
own epoch (`own` needs only `prev.holder == me`) starts the counter at 0 and is
protected only by `at_least` from the log: the same class as a lost journal.

**Rejected**:
- (B) Identity at every consumer: key `journal_origin`, `deleg_idx`, `deleg_gated`,
  `deleg_log_idx`, `deleg_void_cut`, `deleg_streamed`, `deleg_held_boot`,
  `deleg_stranded`, the backup tail and seal, `dl.sealed` and `dl.backing` by
  `(gen, grant epoch)`, and carry the grant epoch in every origin, stream batch,
  backup append and dependency. It is this rule spread over ten key families and
  four wire paths.
- (B') Purge a number's state when its grant is applied: covers "orphan first"
  only; in "real first" the orphan state is created after the real grant and
  nothing tells the two apart by number.
- (C) Nothing beyond L4's unvoid at a grant: a latent integrity hole whose
  precondition is reached in about 0.7% of `placement-hot` seeds, moved unchanged
  into M1.2.

**Consequences**:
- Two tenures never mint the same number, in either direction; the sim's oracle
  ("no generation number is minted twice", `Report::gens_minted`) fails a seed that
  does, and fails seeds 16871, 1659 and 2958 on the old mint.
- Origins, dependencies, stream batches and backup appends carry a number of 5
  varint bytes (epochs below 8; 6 below 1,024, 7 below 131,072, 8 below 16.7
  million) where they carried 1. Measured in the sim, whose rows are tiny: the log's
  segments grow by 2.0% stored (2.5% decompressed) in `placement-hot+commit` and by
  7 to 12% stored in the delegated configurations (PROGRESS "ADR-43").
- One `fsync` per grant (grants are rare: placement windows are 30 s).
- A generation whose end only outstanding `Shadow`/`Streamed` speculation carries is held live by the open
  and by the read path until the durable `RecallCut` arrives or the entry strands: a watermark or dependency on
  it waits for the log, where it was refused or passed early. Cost: one scan of the outstanding speculation at the
  open, and on a read only when unreached generations exist. Open: a `Local`-only race, older than this
  change: a read that took its generations before the root journaled a `Local` end and its snapshot between that
  commit and the strand leaves a void applied after the strand's staged unvoid (under one snapshot a `Shadow` or
  `Streamed` strand cannot relist a generation the read voids: the entry is live, so the generation is in the set,
  or not yet installed, so the generation is still listed); and a crash between
  the skipped streamed `RecallCut`'s apply and `persist_void_cut` restarts with the end durable and no key, so the
  open voids at the log index, not the record's cut (over-refusal of dependencies between the two, no reordering).
- A latent bug on the base the branch moves from (f188c707): the rolled-back
  hole pass (`hole_tail_rolled_back_tx`) scanned the backup tail's keyspace up to
  `MEMBER_COPY_BASE`, which took in a delegate's rows at `1 << 48` to `2 << 48`,
  and decoded them as `BackupTx`; a `DelegateTx` with a `rid` misparses, which
  either errors (aborting the `backup_append` or strand transaction) or yields
  garbage that matches no identity. Moving the delegate's slots to `1 << 62` and
  stopping the pass and `backup_clear` at the member copies' base fixes it.
- The CLI's abandon wait line shows a number as `epoch:n (number)` and the
  daemon's log lines as `epoch:n` (`GenLabel`); `--gen` takes the number, and the
  daemon's control replies print the number alone.

**May revert**: never as a whole; under plan 46 M1.2's one stream per node the minting
site moves to the `DelegateNode` record, the rule does not.

See: `crates/meta/src/delegation.rs` (`next_delegation_gen`, `GEN_MAX_EPOCH`,
`gen_epoch`), `crates/authority/src/core/delegate.rs` (`delegate_dir`),
`crates/meta/src/session.rs` (`seed_generations`, `reaches_deps`),
`crates/meta/src/store/backup.rs` (`DELEG_BACKUP_BASE`); tests
`two_tenures_never_mint_the_same_generation_number`,
`crates/meta/tests/generation_epochs.rs`, sim
`regression_no_generation_number_is_minted_twice`;
[plan 46](../plans/v1/wip/46-committed-or-final.md) M0.3, §5.2; PROGRESS "ADR-43".

## ADR-44: A takeover gate whose journal work is done recalls on demand

**Status**: decided by the maintainer on 2026-11-05 (plan 46 M0.4 follow-up;
the spec reviewed before it landed); interim until plan 46 M1.3. Amends
[ADR-42](#adr-42-a-takeover-gate-whose-journal-work-is-done-serves-the-generations-it-inherits)'s "recalls, seals, reclaims and ends nothing".

**Context**: under ADR-42 an op that needs a generation of another node
recalled (keys across generations; a generation its delegate disowned or whose
delegate is unreachable or past its window) waited for the gate to open (the
12.5 s read quarantine plus the drain) before the root sent the recall. Its
requester's deadline and settle window (9 s + 3 s) ran out meanwhile: the
settle was `Busy` (S1 answers only keys the gate owns), the `EIO` went
unsettled, and the op took effect after the open. The stricter I4 classifier
(SHOULD-2 of the M0.4 review) counts 432 such `EIO`s as violations over 2,000
seeds of the delegated configurations.

**Decision**: a shippable gate (lease held, not lost, not releasing,
`PendingGate::shippable`, `journal_ship_epoch` in force) recalls, on demand,
exactly the generations an open root would recall for a pending op or settle it
is asked to execute or settle, and only among the generations of other nodes it
took on from the table (`GenState::inherited`, not ended, not a designation):
- what: every involved generation of a cross-subtree op (`redelegate` set, the
  re-grant waits for the open); the one a single-generation forward or settle
  falls under when the open root's S3 test would not redirect it (ended,
  recalling, past its window, delegate unreachable, or the delegate's own op or
  settle: for an inherited generation `grant_in_flight` is false, so a
  delegate's own request counts as disowned also while its first renewal only
  waits for the quarantine; M1.3's holder-initiated release replaces that
  test); every involved generation of the gated root's own op or settle that
  reaches `route` (as `execute_local_outcome` plans it for an open root). Entry
  points: `on_forward`'s fenced branch, `route` and `on_forward_backoff` for the
  gated root's own ops and settles and the takeover drain's halt for an inbox
  op. One function decides, `Core::gate_recall_on_demand`;
  `start_recall` refuses in a gate that is not shippable and, in one that is,
  any generation not inherited or this node's.
- when: at the first such request after `shippable`, and again on a later one
  while no recall is in flight. Never at `shippable`, a sync, an expiry, a
  renewal or a batch.
- not: no seal, no reclaim or outwait (`on_deleg_expiry` re-arms), no end of a
  generation it did not recall on demand (its own end at the open; a recall kept
  from a usable phase ends at the open), no renewal of a generation it recalls
  (left unanswered, S2), no re-delegation, no execution before the open (the
  forward stays `Busy`).
- the drain and the end: the gate takes the recalled generation's batches
  (`gated_takes_stream`), resends the recall (L3) for `gate_recalled` only, and
  once `cursor >= through` journals the end (`RecallCut { through: cursor }`,
  `void_stream`, `note_void_cut`, its own speculation stranded, the returned
  lock grants installed) inside the gate.
- the settle: `Held` (`recall_hold_ms`, no attempt spent; before: `Busy`) while
  the recall is in flight; once the cut is journaled the keys are the gate's and
  S1 answers: a rid with no outcome gets the journaled `Refused { ABANDONED }`
  once its row ships, a rid that took effect is `Held` until the open (M8). The
  gated root's own settle waits in `Backoff` (`ClientOp::gate_recall_wait`) and
  is routed as a settle again, not down the lease path.

**Integrity**: the recall, the drain and the cut are the open root's code paths
under the same lease; the cut is a journal row after the marker, the tail and
the gate's own rows and after every appended row of the generation (tail rows
are at or below `log_stream_idx`, the inherited cursor); a deposition strands it
like an open root's (the cut retracted, the void lifted, the successor inherits
the generation live and the stopped delegate answers again from
`handed_back`); ADR-43's orphan rule sees a durable end of a listed number; the
drained batches are acknowledged with `committed` per ADR-41 as ADR-42 already
does, and inherit the lone gate's exposure (M0.4 STAGE-1, not new). No new
acknowledgement class (I1); the op is never parked at the gate and a
delegate-executed copy is in the log before the cut (I2, I2c); `Abandoned` only
on the gate's own keys for a rid with no outcome here (I4); the cut is at the
cursor and the gate's speculation of the generation strands and replays (I5).
The read quarantine covers every key it covered: the ended generation's keys
join it, and the gate's view stays closed until the open.

**Consequences**: over 2,000 seeds the stricter classifier's unsettled-`EIO`
violations fall from 281/676 (long-delegated-late-answers, without/with slow
lease reads) to 15/152, 29/65 to 2/32 (placement-hot), 325/627 to 35/100
(delegated-holder-cut), 174/406 to 2/70 (long-delegated-backup); no failing
seed; I1, I2, I2c, I5 unchanged; I4 late landings fall. Residual: the gated
root's own op whose live delegate waits for its first renewal, a rid that took
effect (held until the quarantine), a gate that is not shippable while the recall drains (seed 1796: a
gate paused past its lease with the recall in flight; the end is journaled at the
next event once it is shippable again, else at the open; the seed stays open as a
liveness case), an unreachable delegate (`Held` until the open; the
lease path could not answer either), a refusal not shipped by the window's end.
Cost: none on an open root; in the gate one recall per needed generation, 12 to
20 s earlier than before; a cross-subtree op's subtree is re-granted at the open
and may be recalled once more by the op's retry (`deleg_gate_redelegated` counts it); a forwarded settle is `Held`
instead of `Busy`. Two S5 unit tests changed their expectation (a disowned and
an outwaited generation: recalled and `Held`, were `Busy`); the m03 witness
seed moved from 2 to 449 (2 and 260 are closed by this rule). No version bump,
no shim.

**Rejected**: wholesale recall in the gate (ADR-42 (b): ends grants sticky
grants keep); a cut held until the open with the settle answered from the drain
state (a root refusal journaled on a delegated key); `Held` until the open (no
I4 fix); redirecting a cross-subtree settle to a delegate (it cannot settle
keys outside its subtree).

**May revert**: under plan 46 M1.2/M1.3 the recall is a request the holder
answers with `SubtreeReleased`; the rule becomes "the subtrees the op needs
released", the end the journaled release, and `GenState::gate_recalled` goes
with `GenState`.

*Amended by plan 46 M1.2 step 10:* the recall is a `ReleaseRequest { gen,
dirs }`, one way; the delegate answers in its stream with a `StreamReleased`
(or `SubtreeReleased`) row, and the gate ends the generation once it has
appended that row (the drain `root_progress` waits for), the L3 resend
applying to the request. The gate's on-demand recall asks for every subtree
of the stream; a release of some subtrees only is the open root's
(`request_release`), the gate sequences nothing it has not taken whole.

See: `crates/authority/src/core/delegate.rs` (`gate_recall_on_demand`,
`gated_takes_stream`, `start_recall`, `on_release_resend`,
`root_progress`), `holder.rs` (`on_forward`'s fenced branch, `gate_settle`),
`client.rs` (`route`, `on_forward_backoff`, `settle_route`,
`ClientOp::gate_recall_wait`), `inbox.rs`; tests
`igr_a_shippable_gate_recalls_the_generation_a_cross_op_needs` (fail-before),
`igr_a_gate_recalls_nothing_unprompted`, sim
`s5_a_gated_root_serves_another_nodes_generation`,
`m03_the_configurations_without_an_unsettled_eio_run_strict`; plan 46 M0.4
follow-up; the M0.4 review STAGE-1 "ADR-42's in-gate class" (superseded by this
decision).

## ADR-45: An op sent to a non-stealable holder is never refused for good

**Status**: decided by the maintainer on 2026-11-09 (plan 46 M1.3 step 5, the
`sticky-ttl` I1 finding). Amended by
[ADR-47](#adr-47-an-executor-runs-a-forward-only-under-the-generation-it-was-routed-by):
the requester-side mechanism of the Decision and both known limits are
replaced; the I4 exception, the renewal back-off and `accepted_by_delegate`
stay. Amends invariant I4 ("an `EIO` told means the op did
not and will not happen") for one case, and the refusal rules of
[ADR-40](#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay)
for a non-stealable grant.

**Context**: the holder of a sticky grant or a designation is final for its
keys and is never recalled to execute an op (a refusal stands in for the
recall: `EROFS`, or `EXDEV` across subtrees, nothing journaled; the inbox drain
journals `Refused`). A requester that sent an op to the holder and heard no
answer cannot tell whether the holder ran it. The root, or the drain of its
inbox, then refused the same rid for good, and the holder's row reached the log
later: `Refused` and `Completed` for one rid (I1), found by `sticky-ttl` in 8 of
2,000 seeds (110, 624, 772, ...). The refuser cannot know the op was sent on;
only the requester can.

**Decision** (the requester-side mechanism below is replaced by ADR-47's
executor-side route fencing; it is kept as the history of the change):
the requester remembers that it sent an op to a designee (its
table lists the target, or the root redirected the op to it, the table listing
it or not) and does not accept such a refusal as the answer: the root's
unjournaled `EROFS`/`EXDEV` is asked again like a `Held`, and the op is not put
in the inbox when the root is out of reach. It ends by the holder's row (dedup),
the root's answer once the holder is reachable or its stream has ended, or, at
the op's deadlines, in doubt (the settle's unsettled `EIO`, bounded by
`settle_cap`). The sim counts that `EIO` apart (`unsettled_nonstealable_holder`,
named by rid) and does not treat it as an I4 violation; the late-landing oracles
are unchanged. A resubmission of a rid that went in doubt carries both
marks over (sent to a designee, redirected to one), per rid. Only the root's
designee redirect, which names the designee's generation, marks an op; a lease
holder's redirect (a deposed root naming the new one, a delegate naming the
root) does not. A root's own client op under a sticky grant whose holder is out of
reach waits on the grant instead of being refused.

A designee is never cached as the lease holder (`cached_holder`), by any
redirect: the mutation, strict-read and lock redirects each carry the
delegation's generation (`NotHolder.gen`, `ReadIndexOutcome::NotHolder.gen`,
`NotOwner.gen`) when the root names a delegate, and a requester that sees one
does not cache the target, even when its table does not list it. As a
structural guard that does not depend on every setter, `send_forward` marks an
op sent to any node other than the holder the holder signals last named
(`LeaseState::named_holder`: the lease objects read or won, a deposition's
successor, a log stream frame, the holder's own gen-0 replies and redirects;
the table's listing is no longer the only test). It is not the last lease
object read, which a deposition or a stream frame leaves behind: a node
deposed by B, or that learned B from a frame, forwards to B unmarked, so B's
designation refusal is its errno and not an unsettled `EIO`.

**Consequences**: an op under an unreachable non-stealable holder ends in doubt
where it ended `EROFS`: more `EIO`, later, for ops that may have run, and no
false `EROFS`. Ops that were never sent to the holder are refused as before. The
over-marking (a send to a holder that did not receive it) costs the errno, not
safety. Both known I1 limits of this decision are closed by ADR-47: the marks
kept with the in-doubt rids, which the core bounds (`MAX_IN_DOUBT_RIDS`, 10,000
per node), could be evicted, so that a refusal of an op a designee ran was no
longer held; and a requester whose route cache named Y, a former holder that B
had since made a designee (the idle requester, its S3 stalled, no frame or
redirect since), routed a fresh rid to Y unmarked, and B's later refusal of the
rid under the designation was final if Y ran it and the reply was lost (S7).
ADR-47 replaces the requester's marks with what the executors check: a forward
carries the generation it was routed by and the highest generation the rid ever
touched; a designee runs it only under the generation it was routed by, and the
root refuses for good only a rid that touched none. An evicted rid is
resubmitted with an unknown history, which only holds. The requester-side
machinery of this decision (the marks, `named_holder`, the reply hold, the
knob `refuse_forwarded_designation_ops`) is deleted; the negative controls are
now ADR-47's (`fence_accepts_unrouted`, `root_ignores_touched`).

A delegate's stream that the root refused (the root restarted or is
re-adopting after a slow lease read, and does not know the generation yet)
backs off for up to two seconds; the root's grant of the delegate's next
renewal ends the back-off and the rows go at once. Without it an op that a
delegate accepted, awaiting the commit of those rows, ran out its settle
(`sticky-ttl` with `AUTHORITY_SIM_LEASE_READS=0:0:800:1000`, seeds 532, 1705;
main fails 532 as well). The three seeds that surfaced it were not held
refusals: the failing ops were never refused. A delegate had executed and
answered each, and the requester awaited the log for its rows, which could not
reach a root that had restarted and not yet re-adopted its lease. In seed 907
the root did not hold the lease before the settle ran out at all (a restarted
node claims its own untracked lease at once only when the process that went
down still held it; one that was deposed or sealed before the restart is a cold
claimant for a TTL): no root existed to commit the rows. The sim
therefore judges the unsettled `EIO` of an op a delegate had answered
(`ClientOp::accepted_by_delegate`, named by rid) against a root, not against
the delegate the requester had already heard; a root in force that could take
the rows is still a violation.

**May revert**: never as a whole; ADR-47 has replaced the requester's mark
with the executors' checks.

See: `crates/authority/src/core/client.rs` (`on_holder_learned`,
`on_mutate_reply`), tests
`an_op_redirected_to_a_designee_the_table_lacks_is_not_put_in_the_inbox`,
`a_read_index_redirect_to_a_designee_is_not_cached_as_the_lease_holder`,
`a_lock_not_owner_naming_a_designee_is_not_cached_as_the_lease_holder`,
`a_granted_renewal_ends_the_streams_refusal_backoff`,
`an_unsettled_eio_of_an_op_a_delegate_accepted_is_named`,
[delegations](../reference/features/delegations.md).

## ADR-46: A restarted holder's writes wait for the read delegations its previous process granted

**Status**: decided by the maintainer on 2026-11-10 (architecture review
2026-11-10, design change 2; plan 46 M1.3). Amends the restart rules of
[ADR-40](#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay)
and the grant quarantine of the root (plan 30 M16) for the holder of a
delegation.

**Context**: a delegate (a sticky or designated holder, or a placed delegate)
grants read delegations for its subtree, in memory only. A restart loses the
table. The new process installs the node's streams from the replica's table,
and a non-stealable stream is honoured from the install, so its first write
executed and was acknowledged at once, while a reader still honoured a grant of
the previous process (up to the read TTL on its own clock) and served the older
state: a close-to-open violation, found by `check_cto` in 8 of 1,500 seeds of
the `sticky-holder-restarts` schedule on main (156, 159, 728, ...). Step 13's
abandon fences the end of a stream, not a holder that returns before it.

**Decision**: the holder's read grants are persisted before they are answered,
and a restarted holder executes nothing, and grants nothing, until what its
previous process granted is gone.

- A delegate's read grant is made only up to the horizon `deleg_read_grant_horizon_ms`
  (a boot stamp, synced) known durable; the write is made off the core, ahead
  of the grants (below). A read whose grant the durable horizon does not cover
  is answered with its position and no grant. The key
  is the root's `read_grant_horizon_ms` kept apart: the root's feeds every
  acknowledgement and the takeover gate, and a sticky holder's grants must not
  delay its node's root role.
- Every generation a restarted node installs while the loaded horizon has not
  passed is quarantined, whatever its kind (placed included: its predecessor's
  grants are capped only by the old `until`). Own writes park, as a recall
  wait; a forward is answered `Held` and journals nothing (the requester spends
  no attempt, DESIGN section 6); a settle passes; a strict read is answered
  with the position and no grant; the engine's fast path is closed (the view
  publishes the generation stopped); a release row waits too, so the root does
  not execute under a grant the end would not void. Nothing is refused: the
  cost is latency, at most one span (read TTL, margin and a second).
- A missing or unreadable key is a full span from the start. The sentinel
  `none` says every earlier grant passed; it is written by a graceful shutdown,
  at start when nothing is left, and by a timer at the horizon, whether or not
  a generation was installed (a node that rarely grants would otherwise pay a
  span at every reboot for grants nobody made). A node id claimed by the
  starting process (`first_mount`) settles the key at once: nobody can hold a
  grant of an id that did not exist. Rebuilding a store under an old id is not
  that: its key is absent and costs a span.
- **Early exit.** A quarantined generation asks every node that may hold one of
  its grants to drop them (`DelegReadVoid`, scope `Restart`; the reader drops
  the held ones of the stream's epoch and bumps its recall generation, so a
  reply of the dead process still in flight is not installed, but remembers
  nothing, because the same stream grants again). When all answered the
  quarantine is over before the horizon; one that does not answer (down, cut
  off) leaves the horizon in charge. **The audience is a safety boundary**: a
  reader the void misses keeps serving its old grant after the quarantine ended.
  It is the roster and the peer directory, and the directory counts only when
  a registry scan that read every record has filled it (read-only members are
  in the registry, not in the roster); until then nobody is asked and the
  horizon decides. Both Step 13's abandon and the early exit take it from the
  one function `Core::void_audience`, and an unknown audience makes the abandon
  wait its deadline instead of reading as "every reader answered".
- **The horizons are written ahead, off the core.** The sync of a horizon is
  not made on the core thread (on a loaded disk it takes seconds; locks moved
  off-core for that). A grant is made only up to the horizon known durable.
  Whenever the durable horizon is less than a grant's lifetime and a second
  ahead, the core asks (`Action::PersistGrantHorizon`, one in flight per kind,
  later needs coalesced) for a write of now, the lifetime, a second, and the
  second the write rounds up by (`Meta::persist_grant_horizon`); the next
  grants find it covered, so under continuous reading no read waits and the
  core never syncs. A delegate's read whose grant is not covered (the first
  of a cold lane, a failed write) is answered with its position and no
  grant: persist before grant holds because the check reads the durable
  value only. The root's strict read that finds nothing granted only for
  that reason (the first read after a quiet spell, which outlives the
  horizon by a second or two) is held, off the core, for the write the lane
  asked for and served as a new arrival when it lands, so it is granted
  with its read-ahead; answered with its position alone, as above, if the
  write failed, if too many are held, or when the write has not landed in
  100 ms (a loaded disk syncs in seconds; the hold costs a read no more
  than that, and the reads that arrive after it ran out are answered at
  once until the write lands). The 100 ms is the read's own: a read held
  again for a later write keeps its deadline, and a held read the timer
  was late for (a loaded core) is answered plain, never dropped. The hold
  is not limited to reads that carry read-ahead: an open after a pause
  (which needs the grant itself) and a lone stat send the same request, so
  the sequencer cannot tell them apart. Answering it plain and every
  lookup after it until the write landed (each a ReadIndex round trip) made
  a cold `ls -l` of 1000 files cost 20 to 90 calls instead of the 8 its
  read-ahead needs (`cto-scan-ahead`), and an open after a pause no
  delegation (`cto-recall-unreachable`). A
  restart after reading stops waits at most about two seconds more than the
  last grant needs.
- **Fallbacks fail closed.** After a read error a later write of a horizon
  (read, lock, floor, delegate) stores at least the fallback the caller waited
  for, and an unreadable promise holds the join gate and is not stored lower; an
  unreadable or malformed takeover claim mark arms the floor of the node's
  re-adopted lease.
- A timer that fires before its time (an event with a stale clock, plan 46
  M1.3 step 11) arms itself again; a stale `now` is earlier than real time, so
  the quarantine looks longer: the conservative direction.

**Consequences**: a crash of a holder with readers costs those readers one round
trip per open for as long as the void takes (milliseconds with all nodes up),
at most a span otherwise, and its own clients a parked write for the same time.
**A graceful upgrade pays too**: `daemon --upgrade` or a handoff of a holder
with strict readers in the last span keeps an unpassed stamp, so the new
process is quarantined for up to a span unless the void completes. The first
start of a node with a store from before this decision pays one span (no
compatibility shim). The persisted stamp carries the span it was written with,
so lowering the read TTL across a restart does not shorten the wait for a
stamp; an absent or corrupt key has no span to read and uses the new process's
(an absent key is a store that never granted under this build). A grant costs
no synced write on the core: the horizon is written ahead on a lane (above).
Measured per 30 s of strict reading at 1000 reads/s, with and without a
writer syncing every 10 ms on the same disk, on ext4, xfs and btrfs: the
synchronous version stalled the core 30 times (6 to 12 ms each, once 1.9 s),
the lane never (largest call 26 microseconds); tmpfs, no difference.
`sticky-holder-returns` runs at the default
read TTL again.

**Rejected**: persisting every grant (an fsync per grant, not per second);
bumping the epoch alone (the readers' grants are capped by the lease, not by
the epoch of a delegate); one key for root and delegates (the root's
acknowledgements would wait on a sticky holder's grants, and the early exit
cannot end the root's quarantine).

**May revert**: no. The negative-control knob `restart_skips_write_quarantine`
(`AUTHORITY_SIM_RESTART_SKIPS_WRITE_QUARANTINE=1`) restores the old behaviour;
`sticky-holder-restarts` fails with it (`check_cto`), and `sticky-holder-fresh`
runs the first-start path without the record.

See: `crates/authority/src/core/delegate.rs` (`deleg_restart_start`,
`deleg_restart_quarantined`, `deleg_restart_void_round`,
`on_deleg_restart_quarantine`, `deleg_read_index`),
`crates/meta/src/readdeleg.rs` (`note_deleg_grant_horizon`,
`load_deleg_grant_quarantine`, `settle_deleg_grant_horizon`, `void_restart`),
[delegations](../reference/features/delegations.md).

## ADR-47: An executor runs a forward only under the generation it was routed by

**Status**: decided by the maintainer on 2026-11-10 (architecture review
2026-11-10, design change 1; plan 46 M1.3). Supersedes the Decision of
[ADR-45](#adr-45-an-op-sent-to-a-non-stealable-holder-is-never-refused-for-good)
(the requester's marks) and both of its known I1 limits. ADR-45's exception to
I4, its renewal back-off and its `accepted_by_delegate` accounting stay.
Complements [ADR-46](#adr-46-a-restarted-holders-writes-wait-for-the-read-delegations-its-previous-process-granted):
a forward that passes the fence and meets a quarantined generation is answered
`Held` as ADR-46 says; a forward that fails the fence is answered `Fenced`
first, so the requester does not retry a wrong route for a whole quarantine.

**Context**: ADR-45 kept I1 (no rid both refused for good and executed) by
making the requester remember where it had sent a rid and disbelieve a refusal
of such a rid. That memory lives in the wrong place. It is bounded (the marks of
in-doubt rids are evicted past 10,000 per node, and an evicted rid's refusal
was final again), and it cannot cover a send the requester routed by a stale
table: an idle requester whose route cache named Y, a former holder that B had
since made a designee, sent a fresh rid to Y unmarked; Y ran it as a designee,
the reply was lost, and B's later refusal under the designation was final
(S7). Both limits are the same defect: the fact that decides whether a refusal
may be final was not available to the nodes that refuse or execute.

**Decision**: every forward carries two numbers, computed by the requester
from its own send history only, and the executors decide.

- `routed_gen`: the generation this send was routed by (0: to the lease
  holder).
- `touched_gen`: the highest non-zero generation the rid was ever sent under,
  or offered to locally under, on its node (0: never). It is monotone over the
  rid's life, raised before the message leaves, and kept across retries,
  redirects, settles, `Fenced` resends and the inbox's withdraw-then-forward.
  `TOUCHED_UNKNOWN` (`u64::MAX`) says it cannot be known.

The rules:

1. **Executor-side fence (`fence_forward`).** A node executes, or parks for
   execution, a forward under one of its generations `g` only if
   `routed_gen == g`; otherwise it answers `Fenced { gen: g }` and journals
   nothing. The rule is uniform: every generation kind (placed included), and
   the root's own generation: a root that is also a designee fences an
   unrouted forward like any delegate (an inbox-ever rid is rule 3's). The
   fence runs first among the
   delegate's gates, before the settle's park-drop and before ADR-46's
   `Held`, and again at every re-entry of a parked forward. The requester
   re-sends routed by the named generation (at most twice, then it decides the
   route afresh); a `Fenced` answer is not an attempt. (Amended 2026-11-22,
   WP6.1, `far-root-writes-shared` seed 1621 under slow lease reads: the
   resend routed by the generation is not made for a settle of an untouched
   inbox-ever rid; see rule 2.)
2. **The root refuses for good only an untouched rid.** For keys under a
   non-stealable generation whose holder it cannot reach, the root answers
   `EROFS` (unjournaled, final) only at `touched_gen == 0`. With
   `touched_gen != 0`, which includes `TOUCHED_UNKNOWN`, it answers
   `HolderUnreachable { gen }`: not final, nothing journaled; the requester
   asks again, and the op ends by the holder's row (dedup), by the root's later
   answer once the holder is reachable or its stream has ended, or, at the
   op's deadlines, in doubt (the settle's unsettled `EIO`, ADR-45's I4
   exception, now decided by the root from the request). The root's own client
   ops under such a grant follow the same rule. `EXDEV` for a cross-subtree op
   stays final: a non-stealable range shrinks only by the holder's own release
   or an end that appended its rows (so a run rid has an outcome at the root),
   or by the operator's abandon (operator I5, not I1). That covers a rid the
   holder ran, not the batch copy the root runs later: every final refusal of
   a rid that was ever in an inbox (amended 2026-11-13,
   `far-root-writes-shared+lost-chunk` seeds 617, 1477), an untouched one's
   `EROFS` and any one's `EXDEV`, is journaled (`Refused { rid, code }`, as the
   drain journals its own refusal of it) and answered once that row is
   committed, as a settle's refusal is: its batch may still be in the bucket,
   and a drain runs it once the generation ends or the range shrinks, so an
   unjournaled refusal was not final; the batch's run now dedups to the
   refusal (`root_journals_inbox_ever`, `inbox_ever_refusals_journaled`). The
   row observes no keys (ownership decides it, not the keys' state, as ADR-58
   C1's `ABANDONED`) and waits for neither the op's `deps` nor the replay
   queue; a settle of an untouched inbox-ever rid under a non-stealable grant
   is decided by the root too, and a gated root answers a settle from the
   rid's outcome before it redirects it to a live holder.
   *Amended 2026-11-22 (WP6.1, `far-root-writes-shared` seed 1621 with slow
   lease reads, I1; the requester-side half of that settle sentence).* The
   requester kept the settle exemption of its `Fenced` branch ("a settle
   executes nothing"), so a settle of an untouched inbox-ever rid that came
   back `Fenced` from a designee was resent to it routed by its generation.
   That raised `touched_gen` at the requester only, and the designee refused
   the settle for good (`ABANDONED`) beside the root's drain, which refused the
   batch's untouched copy (`EROFS`): two deciders of one rid. A `Fenced` reply
   to a settle of an untouched inbox-ever rid (`touched_gen == 0`) now sends
   the requester the route afresh, as for a non-settle: the cache entry is
   dropped and the rid is never resent to the designee by its generation
   (`inbox_ever_settle_rerouted`). The requester's view of who holds the
   lease is never the guard (it can name a node that lost the lease while a
   third node's drain holds the batch). The fence is the root's: a node that
   holds an unexpired lease does not fence a routed-0 settle of an untouched
   inbox-ever rid under its own generation. It decides the settle as the lease
   holder and the drainer of the batch copy, and dedups by rid against its own
   drain's outcome, so one outcome exists; an ex-holder, the designee only,
   still fences it. A settle that touched a generation before keeps the route
   rule and is resent to the designee by it. One sequencer decides an inboxed rid:
   a rid tombstoned before it went anywhere is decided by its receiver
   (ADR-68); a rid whose batch is live and untouched, by the drainer of that
   batch, the lease holder or its takeover gate (this rule); a touched one, by
   the holder of the generation in its stream (rule 4).
3. **Inbox-ever rids never run at a designee of a non-stealable generation.**
   A rid that was ever enqueued in the inbox (or whose send history is
   unknown) is forwarded only to the lease holder, or along the lease
   holder's redirect. A node that holds its keys under a non-stealable
   generation (the lease holder's own included) never runs it as a delegate:
   it refuses it as a row of that generation's stream, `Refused { rid, EROFS }`,
   after the stream's dedup, and answers `EROFS` once its group holds the row.
   The root learns the outcome from the log. Under a stealable generation the
   designee answers `Fenced`, and the lease holder may run it as the designee
   of its own placed generation (nobody refuses under a stealable grant for
   good). The root redirects a touched inbox-ever rid to a live non-stealable
   holder, so that the holder's stream decides it; an untouched one it
   refuses itself (rule 2). The root's own such op goes the same way
   (amended 2026-11-13, `far-root-writes-paused+lost-chunk` 1310: a requeued
   replay, touched by rule 5, was held for a grant that never ends): a touched,
   inbox-ever, non-settle op of the root's under a live non-stealable holder
   (the forward path's liveness test, `deleg_gen_reachable`) is forwarded to
   it (`local_redirect_to_live_holder`), one attempt per round, and held as
   before while the holder is out of reach. The holder dedups it or refuses it
   `EROFS` in its stream; an acknowledged stranded row ends as a conflict
   copy, the existing cost of this rule. This closes a race that predates ADR-45: a drain
   that read the batch before the requester's tombstone processed it
   afterwards and journaled `Refused` while the designee ran the direct
   forward.
   A node's own inbox-ever op under its own generation is withdrawn first
   (the tombstone) before it runs there, except a settle whose withdrawal is
   under way (amended 2026-11-15, `delegated-long-delegation-prod` seeds 54
   and 274): a settle writes its tombstones itself, so sending it to
   withdraw wrote nothing and brought it back to the same rule, for the rest
   of its window, until an unsettled `EIO`. It goes on to the root check of
   ADR-54/55, as `send_forward` already treats it.
   This costs no safety: a settle executes nothing. It refuses in the
   stream, and the batch's drain halts while the generation lives (or on
   lost deps) and dedups on that row, as for a peer's settle
   (`forward_is_fenced`).
4. **The drain halts.** The drain applies rule 2 to the op's own `touched_gen`
   (carried in the batch, appended last) and to the redirects its root
   recorded: an op under a non-stealable grant that is touched, or that the
   root redirected to a designee after the drain's read was issued, halts the
   batch (`Halt::Recall`, re-polled at the halted cadence, run when the
   generation ends, with dedup). It never journals `Refused`. The takeover
   gate's leftover batches are re-read from storage after the gate, not
   processed from the bytes kept across it.
5. **History that cannot be known counts as touched, and as inbox-ever.** A
   replay (the queue's entry carries no send history), an op resubmitted
   after the fast path left it in doubt, a rid of this node's earlier
   incarnation, and a rid at or below the watermark of an evicted in-doubt
   record carry `TOUCHED_UNKNOWN`; a rid of unknown send history reads as ever
   in an inbox. An unknown can only hold (an `EROFS` becomes an unsettled
   `EIO`); it can never make a refusal final. The watermark is kept only for
   this node's own rids.

**What this replaces in ADR-45**: the requester's marks (`sent_to_delegate`,
`redirected_to_designee`), `named_holder` and the reply hold, the in-doubt
designee set, and the knob `refuse_forwarded_designation_ops` are deleted;
the requester no longer remembers routes to disbelieve answers, it carries what
it sent. Of ADR-45's two known limits, S7 is closed by rule 1 (the stale
route reaches a node that was not routed by its generation and is fenced) and
the eviction limit by rule 5 (an evicted rid is resubmitted with an unknown
history, which only holds). The ADR-45 consequences on I4 remain: an op under
an unreachable non-stealable holder ends in doubt where it once ended `EROFS`.

**Argument**: no rid is both executed under a non-stealable generation `g`
and finally refused by a non-holder, unless the client resubmitted it after
hearing the refusal. A designee journals the rid only from a forward routed by
`g`, from its own client op (whose `touched_gen` was raised to `g` before
admission), or from a replay or fast-path resubmission (unknown). Only the
rid's own node sends it, and its `touched_gen` is a max over every send and
every local offer, so a send under `g` is never followed by a final refusal.
The sim oracle judges this directly: a refusal of an op a non-stealable
generation ran is a violation (check 1), and `EXDEV` is judged too.

**The holder's refusal (C9).** No rule I1 rests on reads a clock (the
stealable exception to rule 3 still compares the lease holder's honour clock,
`holds_unexpired`; nobody refuses for good under a stealable grant, so I1
does not rest on it). An earlier
form let the lease holder run an inbox-ever forward as the designee of its own
generation while its lease honour was current. That re-admitted the case rule 1
excludes for the root's own generation: a successor that had not yet appended
the deposed root's row refused the retry for good (no clock fault needed). With
a lease clock wrong beyond its rate budget, it also let a drain read issued
before the requester's tombstone refuse what the deposed root ran. Both are
closed by rule 3. The inbox drain's freshness (the late-landing bound) limits
how old the drain's bytes are, not how soon after a read the tombstone lands,
and closes neither.

**Premises**: a designee has applied the log through its grant before it
honours the generation (so its stream's dedup sees every earlier outcome of the
rid); a replay of an unacknowledged or foreign stranded row only settles.

**Consequences**: the cost is latency and errno, never safety. A forward
whose requester's table lags costs one `Fenced` hop. A final refusal of an
inbox-ever rid costs one journal row and one commit wait (an archive PUT on a
root without backups); with S3 cut it cannot commit and ends in doubt. Ops touched, replayed or
of unknown history under an unreachable designation wait and then end in doubt
where they ended `EROFS`; the share of replays that become conflict copies
quickly may shift. A halted batch blocks that requester's later batches until
the generation ends or is abandoned. Two `u64` per forward and one per inbox
op. An inbox-ever rid on the keys of the lease holder's own non-stealable
grant is refused (`EROFS`) where it once ran; a touched inbox-ever rid under a
live sticky holder is answered by that holder (its outcome, or `EROFS`) where
it once waited in doubt (`holder_inbox_refusals`, `inbox_ever_redirects`). **Operator note**: the inbox op gained a field with the inbox version
unchanged (no compatibility shim), so a batch written by the previous binary is
undecodable; drain the inboxes (quiet the writers) before a rolling restart,
or the ops in them end at their requesters' deadlines. Forwards on the wire
carry two new fields without an ALPN bump; mixed-version clusters do not
interoperate.

**Rejected**: keeping the requester's marks and adding a persisted record of
them (the memory would still be missing for a stale route, and for any node
other than the requester); refusing at the executor by the requester's
claimed history alone (the fence needs only the generation the executor owns).

**May revert**: no. The negative controls `fence_accepts_unrouted` (a delegate
runs an unrouted forward) and `root_ignores_touched` (the root and the drain
refuse a touched op) restore the old behaviour; the sim's check 1 or
`refused_and_completed` fails with each. `holder_runs_inbox_ever` (the lease
holder runs inbox-ever forwards under its own non-stealable generation again)
restores the pre-C9 behaviour. The window it opens is the root-designee's own
takeover gate, during which the lease holder still holds its generation. The
sim configuration `sticky-root-designee-inbox` reaches the gate by cutting S3
for node 1 when its lease claim lands (`CutS3OnClaim`): 87 of 2,000 seeds
reach it (`holder_inbox_refusals > 0`); before that fault, none did. Before the takeover gate's
drain left the job's S3 slot (the lease lapsed from gate to gate), the
control made 5 more seeds fail than without (seed 1728: the client's `Create`
returned `EEXIST` after the holder ran the forward and a successor refused the
retry; the others hang), and a pin test ran seed 1728 both ways. The drain no
longer costs the holder its lease, no successor follows the root-designee
without its rows, and tens of thousands of seeds with the control run clean, so the sim no
longer pins it. The core tests (T1, and T7 with two cores, the lease holder
and its successor; its control half shows the contradiction with the knob) carry the case
itself.

See: `crates/authority/src/core/delegate.rs` (`delegate_try_execute`),
`crates/authority/src/core/holder.rs` (`mutate_request`),
`crates/authority/src/core/client.rs` (`send_forward`, `on_mutate_reply`),
`crates/authority/src/core/inbox.rs`,
[delegations](../reference/features/delegations.md).

## ADR-48: Every protocol bound is derived in one module

**Status**: decided by the maintainer on 2026-11-10 (architecture review
2026-11-10, design change 4).

**Context**: a deadline, window or horizon that a safety argument rests on was
computed where it was used, and again wherever another part needed it: the
core, the daemon's configuration loader, the simulation driver, the oracle's
classifier and the test harness each held part of the arithmetic. The copies
drifted: the simulation ran client deadlines that were not twice its lease
TTL and a settle window by its own rule, its classifier capped the recall
back-off at a constant the product no longer used, the settle cap did not cover
the waits it caps, and the daemon applied derivations (the recall hold, the
backup heartbeat clamp, the delegation TTL default) that the simulation did
not. Each was a configuration the simulation tested and the product did not
run, or the reverse.

**Decision**: one pure module, `deadlines.rs`, takes the base knobs of the
configuration and computes every bound as a span in milliseconds; callers add
the span to the clock they used before (the wait or honour clock, never a wall
reading). The core, the daemon (through `normalize`), the simulation driver and
the classifier read the same values, and `Deadlines::check` states the
invariants between the bounds once; the simulation asserts them for every
configuration it runs. The classifier keeps its own
network terms (message delays, S3 latencies, lease-read costs) and takes only
the protocol windows from the module, so a wrong formula is not wrong in the
oracle and the product alike: a table test pins every value for three
configurations with hand-computed numbers, and the invariants relate the
bounds to one another. A table of the bounds at the defaults is generated from
the module into the configuration reference, and a test fails when it is
stale.

**Consequences**: a new bound is one function and, where it relates to another,
one invariant. A configuration that broke an invariant and ran (the
simulation's long-lease configurations ran client deadlines of 12 s against
leases of 30 s) now runs at the production ratios. The cost is a recomputation
of the table at each use (cheap integer arithmetic; the core builds it on use,
not once, because a promise can still clamp a knob under a core). Bounds that
depend on a runtime reading (a link's round trip, a lease's time left) stay
functions with that reading as a parameter.

**Rejected**: deriving the bounds in the classifier from its own network
model only (the same drift, in the other direction); a macro over `Config`
(the bounds mix knobs in formulas a reader must see); one shared constants
file (the formulas are the point, not the numbers).

**May revert**: no.

**Amendment (2026-11-18): D11b, and the daemon runs the check.**
- *Context.* `Deadlines::check` ran only in the simulation's tests; the daemon
  never called it. D11 (`settle_cap_span >= read_span`, a settle's cap outlasts
  one held release) is what the S4 closure rests on, and the S4 bound analysis
  showed that a release merged into a held note adds its own wait: two merged
  releases hold for up to `held_release_span = read_span + max(R + m, Kd)`
  (`Kd`: a strict mount's kernel drain). With
  `CONSTELLATION_READ_DELEGATION_TTL_MS` unbounded, that fails above
  R of about 40 s at the daemon defaults, and at the default R below a lease
  TTL of about 4.5 s, silently.
- *Decision.* D11b (`settle_cap_span >= held_release_span`, `Warn`) joins the
  check; the simulation waives it only for its R = 30 s configurations,
  which run no delegate streams (the deadline test asserts it). The daemon runs the check once, as it starts
  (`authority_driver::enforce_deadlines`; there is no reload):
  - it **cuts R** to the longest TTL that keeps D11 and D11b
    (`read_ttl_fitting_settle_cap`), with a warning naming both values, and
    refuses to start if none fits;
  - it **refuses to start** on any other `Refuse`-class violation, naming the
    invariant, except D2. D1 newly refuses a read-delegation TTL at or below
    the expiry margin and a write-delegation TTL
    (`CONSTELLATION_DELEGATION_TTL_MS`) at or below twice it, which the daemon
    ran before; no harness or deployed configuration sets either that low;
  - it logs `Warn`-class violations, and D2 as an error.
- *Why a cut and not a refusal for D11/D11b.* Refusing is the integrity-first
  default, but it would stop configurations the harness runs and tests:
  the harness's short-lease scenarios (`snapacct`, lease 1 s, the snapshot
  churn and the `gc-*` ones at 200 ms to 1 s) at the default R fail D11b. A cut keeps the invariant, so it gives up nothing the refusal
  would keep. R is a lifetime renewed while in use, and a shorter grant only
  costs renewals. D8 already cuts the lock TTL the same way. Warning only was
  rejected: it keeps the hazard.
- *Why D2 is not refused.* It fails at a lease TTL of 1 s or less with the
  default 500 ms forward timeout, which is where those same harness
  configurations run. Refusing it would stop them, and cutting the forward
  timeout below the settle window is not a narrow change. It stays an open
  item.
- *Scope.* A store whose previous process ran with a larger, uncut R records
  that larger span, so its first restart on this build can quarantine longer
  than the current `read_span`; transitional only. D11b covers one merged
  release. Three or more, a settle that began
  before the hold, and a redirected settle rest on the simulation's S4 tag.

See: `crates/authority/src/deadlines.rs`,
`crates/engine/src/authority_driver.rs` (`enforce_deadlines`),
[configuration reference](../reference/configuration.md#derived-timings),
[design](DESIGN.md#protocol-bounds).

## ADR-49: A late landing is bounded by what the executor itself can see

**Status**: decided by the maintainer on 2026-11-10 and 2026-11-11 (late-landing
analysis; decisions U1 to U6 below). Landed as the inbox freshness rule, the
settle-only replay, the stale-park drop and the concurrent tombstones; the
settle hold and the lapsed-honour routing (S3, S4) are not landed yet (see
[ADR-58](#adr-58-every-unsettled-eio-ends-a-settle-window-and-a-settles-refusal-waits-for-nothing)).
Complements [ADR-47](#adr-47-an-executor-runs-a-forward-only-under-the-generation-it-was-routed-by)
(the generation fence) and [ADR-40](#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay).

**Context**: invariant I4 says an operation whose client heard an `EIO` does not
take effect afterwards. The unsettled `EIO` (the op's settle reached no
sequencer, so no `Abandoned` row exists to dedup against) is the case that
needs help: a copy of the op that is still somewhere can execute after the
client was told. The simulation found such copies in four places: an inbox
batch read before the requester gave up and executed after, by a drain that
had held the bytes for seconds (a slow GET, a backlog of events, gate leftovers,
a halted batch); a replay by rid of a row nobody had acknowledged, which runs
once the client has been answered; a forwarded execution parked at a holder
or delegate that ran when its wait ended; and a poll result applied to the
wrong op. A second problem sat beside it: an unsettled `EIO` reported while a
sequencer that could have answered was reachable.

**Decision**: the bound is a rule in the executor, using only its own clock,
and not bookkeeping at the requester or the root.

- **Inbox freshness.** A drain runs an inbox op only from a GET it issued less
  than `settle_window / 2` ago on its own clock. Older bytes are discarded
  without journaling anything and the key is read again. The issue time
  travels with the read (poll, gate drain, leftovers, halted bytes, the root's
  own batch). The proof: the requester's tombstone is acknowledged at `T0`,
  its client hears the unsettled `EIO` no earlier than `T0 + settle_window`; a
  read that did not see the tombstone was issued before `T0`, so an execution
  after the `EIO` is more than `settle_window` after the issue, which the
  freshness rule forbids for any clock-rate error below 41 percent (the
  assumption the lease already makes).
- **Poll results are matched to their op**, and **a batch's key is recorded
  when its PUT is issued**, not when it is acknowledged, so a tombstone always
  knows every key the op may be in.
- **Replays of unacknowledged or foreign rows settle and never execute.** The
  replay drain decides from its own queue row (and the in-memory unacked set,
  which closes the gap before the mark is persisted): such a row is submitted
  as a settle, which finds the outcome or journals `Abandoned`. A row that
  looks acknowledged still executes (the client heard success; I5). A
  crashed process takes its clients with it, so I4 does not apply to them.
- **Stale parks are dropped.** An unexecuted forwarded park is dropped with
  `Busy` at tenure end, release and `force_lost` (a delegate's already ended
  with its generation), and runs on completion only if the last message of the
  rid arrived less than the freshness bound ago; otherwise it answers `Held`
  and a still-waiting requester re-sends.
- **The tombstones run alongside the settle.** A settle's inbox tombstones are
  written next to the settle itself, not in front of it. A settled answer needs
  no tombstone (the row at the sequencer in force is the witness), and a
  settle in flight races only with the drain at the same sequencer. What
  waits for the last tombstone's acknowledgement is only the unsettled `EIO`
  and the inbox settle route. The first tombstone starts a freshness bound
  after the first deadline, so the batch still reaches an executor meanwhile.
  Withdrawing first had made the settle send nothing for the whole tombstone
  time and raised the number of `EIO`s told while a sequencer was reachable.
- **A failed tombstone** (U1, option a): the client hears the unsettled `EIO`
  when the window ends, the answer is labelled `isolated-from-s3`
  (`settle_withdraw_failed`), and the tombstone is retried in the background
  (six attempts). The op may still land.
- **The settle hold** (S3; *decided, not landed*: ADR-58 found `holder.rs`
  still answering a settle `Busy` when fenced and `NotHolder{0}` with no ship
  epoch, and no `settles_window_reset` stat; rules 1 and 2 and S4 are built
  after ADR-58 C1 to C3 by their own task): a lease holder whose honour is
  current answers a settle `Held` and never `Busy` or `NotHolder{0}`, and a
  requester treats such a `Held` as a window reset up to the settle's cap. A requester whose
  honour has lapsed sends its settle to the cached holder or any connected peer,
  and a takeover claim contacts the previous holder with `SealTail` even when
  it fetches no tail.

- **A lock holder waits for its abandoned write's outcome** (2026-11-11). A
  tagged write whose caller stops waiting before the core's deadline (the
  `fsync_wait` soft timeout or interrupt, whose request goes on in the core)
  ends in doubt, and the executor judges a token of a grant that is live
  there exactly, whatever the token's window says. The window pin
  therefore does not bound it: the holder's next turn under the renewed
  grant could write and be acknowledged, and the abandoned write then
  execute over it. A new local turn under a grant now also waits while an
  op in doubt with a known rid is unfinished in this node's core, until the
  core finishes it (answers, settles or gives it up in doubt:
  `LockTables::end_hold`, called from `finish` and `finish_in_doubt`), at
  most the settle's own bound from the doubt (`attempts + settle_cap_span`,
  about 100 s at the defaults; an outwait extension of the settle, `Held`,
  never takes it further). That wait is the whole bound: a separate client
  deadline would end it while the root can still execute the write. Latency
  only. A non-blocking request in that time gets `EAGAIN` with no
  conflicting lock, as it does inside the token window: an accepted,
  bounded deviation (typically the rest of the core's attempt, seconds;
  the worst case is the bound above), because the alternative is a write
  landing over acknowledged ones; a blocking request polls, interruptibly.
  No deadlock: the wait holds nothing and the core's finish does not depend
  on it. Only a write made under a lock is covered; a write outside any
  lock has no tag and no hold (the residual below). The sim lock lane
  reports its abandoned writes with their rid as the engine does.

The invariant, now stated as one sentence: **an op whose client heard an
unsettled `EIO` never executes later**, with the residuals listed below.

**Known limits** (documented, not closed): a P2P message delayed more than
half the settle window (15 s with the defaults) and not overtaken by the
settle (U2: accepted; the sim asserts the bound per configuration); a failed
tombstone, above; a row a live delegate journaled before the `EIO` and
appended after an unrelated later op of the same node on root keys (exists
before this change, watched by a sweep). **Late-landing's earlier claim
that freshness closes R-IB2 was wrong.** R-IB2 needs only a read issued
shortly before the tombstone and an execution shortly after it, and no
freshness bound separates those; freshness works for I4 because the client's
`EIO` is at least a window after the tombstone. The case where a
lease-holder is also the designee of a generation (a clock fault beyond the
rate bound) stays open until route fencing (plan 46 C9, in progress; the
holder journals its refusal as a stream row) closes it.

**Decisions of the maintainer**: U1 a failed tombstone ends in an unsettled
`EIO`, labelled; U2 a transit delay beyond half the window is accepted; U3 no
relative time-to-live on `MutateRequest` (it can only bound lateness); U4
foreign stranded rows also only settle; U5 the settle hold excludes a lapsed
honour (a lapsed root may already be deposed); U6 a takeover claim contacts
the previous holder.

**Consequences**: latency and errno, never safety. An inbox op read late is
read again (stats `inbox_stale_reads_discarded`, `inbox_stale_relists`); a
held settle can lengthen the tail up to the cap (`settles_window_reset`). A
replayed unacknowledged row no longer executes; its requester's retry by rid is
the copy that does. The engine's `fsync_wait` cap may answer `EIO` before the
core's settle ends; the sim cannot see it, out of scope. For a write made under
a lock the holder's next turn waits for the core's finish (above); a write
outside any lock keeps this residual.

**Rejected**: a deadline stamp (`ttl_ms`) on every forward (a cross-node
clock; bounds lateness only); holding the unsettled `EIO` until a failed
tombstone lands (unbounded while S3 is down); withdraw-first (the settle sat
silent for the tombstones' time); a new `Superseded` message for the settle to
reach the successor (the existing `SealTail` and `NotHolder` suffice).

**May revert**: no.

See: `crates/authority/src/core/inbox.rs` (`execute_inbox_batch`,
`on_inbox_polled`, `on_inbox_withdrawn`), `crates/authority/src/core/client.rs`
(`client_deadline`, `settle_route`), `crates/authority/src/core/replay.rs`,
`crates/authority/src/core/holder.rs`, [delegations](../reference/features/delegations.md),
[forwarded mutations](../reference/features/forwarded-mutations.md).

## ADR-50: A root answers alone only when one roster object lists no write-eligible peer

**Status**: decided by the maintainer on 2026-11-10 (plan 46 D3, M1.3 step 10;
questions Q1 to Q6 of the step-10 spec accepted as recommended). Implements
the singleton rule of [ADR-40](#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay)
(D3) and amends [ADR-21](#adr-21-layered-durability-and-seal-based-failover)
(Layer A) and [ADR-41](#adr-41-a-delegate-counts-the-roots-copy-only-through-rows-the-roots-tenure-has-committed-interim-rule-for-q16)
(the lone root's other `Lone` answers). Numbers 47 to 49 belong to the route
fence, the deadlines and the late-landing records in flight.

**Context**: the M1.1 test was "no roster peer is linked within the RTT
budget". A root whose peers were all far, or all unlinked, answered its own
node's clients from its disk (`Singleton`), and a TTL takeover by one of them
rolled those answers back (`far-root-writes`: 70 acknowledged answers rolled
back in 2,000 seeds, 52 of them judged `Lone`). Membership was also held in
five views of the core, and a registry scan that returned `Ok` with one
unparseable or vanished record emptied the core's roster, which made a root
with linked, in-budget peers answer alone.

**Decision**: each node keeps one roster object (`core/roster.rs`), written by
its core alone from four inputs: the stamped registry reads (`seq`, `issued`,
`lapses`, `complete`), the directory snapshots, every message the node
receives (counted at the one door every peer message passes, and at an inbox
batch's admission) and the node's own lapses. An older read is ignored; an
incomplete read only adds the nodes it listed and marks the peer set unknown;
a complete read replaces the lists and drops a node heard from only if the
read was issued after the node's last message and does not list it (a
directory snapshot never drops one: it says nothing of a link being up); a node
the read lists as read-only is no evidence. Unknown means "has peers".

A root is a singleton (`Core::singleton_now`) only if its last complete read
lists no write-eligible node but itself, nothing newer is incomplete, no lapse
of its own is newer than the read, no unlisted node has messaged it or is
linked to it that the read cannot speak for, no candidate is being brought up,
and no other node holds a live delegate generation of its (S10-I4: such a
node is a peer whatever the roster says). The test is judged at the event,
from these inputs, never from a cache. The claim stamp, the lease's
configuration bump, `durable_jseq` and the fast path's `lone_ok` all read it,
so the flip is the same event that brought the peer. Every reader of
membership (backup candidacy, placement, promises, the inbox poll set, the
quarantine and abandon audience, status) asks the object.

**Consequences**:

- Zero rollbacks of an acknowledgement on a node that has peers. A singleton's
  unshipped rows can still come back as conflict copies when a node joins and
  the root dies before its core was told of it (the singleton's
  death-then-join contract, Q6 of plan 46): the window is one registry poll
  plus delivery, and ends at the joiner's first message to the root.
- **Interim cost (Q1)**: a root with any registered write-eligible peer,
  unmounted ones included, waits for the archive for all its own ops, not
  only those in `/`, unless [ADR-55](#adr-55-a-root-with-peers-and-no-group-writes-the-subtrees-it-dominates-under-its-own-sticky-grant)
  (plan 46 M1.3 step 9) lets it answer its own subtrees by delegation: done
  for the subtrees it dominates; `/` and other nodes' subtrees keep the wait.
  The remedy for a node that will not be mounted again is `leave`. The FUSE
  fast path answers alone only from a singleton's `lone_ok`, so a delegating
  root takes its own ops through the core meanwhile. The wait is one ship: a
  fast-path op whose row waits for the archive nudges the round, as a close
  or an fsync does (until 2026-11-15 it waited for the next poll round, one
  sync interval: about 200 ms in the harness, 500 ms by default).
- No roster freshness bound (Q2): a root cut from S3 cannot renew its lease,
  and the lease's TTL bounds that case; a bound would cost an offline single
  node its local answers.
- Read-only nodes do not end the singleton (Q6): they cannot claim the lease.
- A root with a live delegate generation is no singleton, so
  `DelegateStreamAck.archive_bound` holds for any root with no backup listed.
- The stale-view hole `epoch-holder-retired` closes: a link up after the
  roster read is a peer the read cannot speak for
  (`Roster::link_is_peer`) for the lone test. It is no backup candidate until
  a read lists it as write-eligible (it may be read-only, or a retired node's
  process), and a committed backup that a later complete read omits or lists as
  read-only is removed.
- M2.3 deletes only `AckPolicy::Local`.
- The doubt after a lapse ends with a registry read stamped after it, and the
  core asks for that read in the lapse's own event (`Action::RefreshRoster`,
  `Roster::take_lapse_reread`; counter `status.ack.lapse_rereads`) when the
  lapse alone keeps the node from being a singleton: at most one ask per second
  while unanswered, and each installed read that still misses a lapse asks
  again; an ask is repeated only at the next lapse or read event, else the
  periodic poll covers it. No
  rule or margin changes, only when the read is taken: before, the doubt
  lasted until the next 5 s poll.
- `status.roster` shows the installed read, whether it is complete, the nodes
  known and heard, and the verdict.

**Rejected**: a roster freshness timer; a join handshake (the joiner is not
write-eligible until the root acknowledges it: it needs a liveness rule for a
dead root); a roster stamp on the lease (no decision would read it).

**May revert**: no. The model (`crates/model/src/node_stream.rs`, chunk 12)
finds each planted bug (`roster_installs_old_read`, `roster_partial_shrinks`,
`singleton_while_partial`, `evidence_only_on_forward`,
`singleton_with_foreign_grant`), and the sim's oracles
(`singleton_after_peer_known`, `singleton_lag`) judge the product against the
oracle's own copy of the install rule; `AUTHORITY_SIM_PLANT_ROSTER_SHRINK=1`
(`Config::roster_installs_partial`) must fail `singleton-peer-join`.

See: `crates/authority/src/core/roster.rs`, `core/backup.rs`
(`singleton_now`, `note_heard`, `durable_jseq_held`),
`crates/store-s3/src/nodes.rs` (`RegistryScan::roster_read`),
[delegations](../reference/features/delegations.md).

## ADR-51: A takeover collects the tenure's kept rows before it serves

**Status**: decided by the maintainer on 2026-11-10 (plan 46 M1.4, kept rows,
design v2; questions Q1 to Q6 of the design accepted as recommended).
Implements the "committed rows survive a takeover" half of
[ADR-40](#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay)
and completes the member copy of
[ADR-21](#adr-21-layered-durability-and-seal-based-failover) for a hold.

**Context**: a row a hold owner answered under an epoch is committed because a
member kept it (`StreamAheadAck`). The members' kept copies were carried to the
successor only on some paths. A node that took the lease by the promise check
(TTL takeover by a non-member), a member that claimed, and a takeover over a
hold handed to a transferee (journaled one epoch up, under the transferee's
stream) each claimed from the log alone. The member's committed copy was then
stranded and replayed by rid while the claimant ran the same rid again, so a
committed row was executed twice or lost (`flex-tight` seeds 809, 1489, 279).
A first design triggered the fetch on a retirement fence only; the same loss
on plain takeovers showed that the fault was the trigger, not the lease shape.

**Decision**: collecting the kept rows is a phase of every marker takeover
(the previous holder is not 0 and did not release), not a predicate on the
lease shape.

- **One trigger.** The phase runs after the promise check passed (or was
  not needed) and before the claim's CAS, whatever the ack policy, slack,
  fence or inherited tail. Exemptions: the hold owner's own re-claim of the
  epoch it closed (its rows are in its journal; a member claimant or a
  transferee that closed a handed-over epoch is not exempt) and
  `Config::kept_fetch_skipped` (the negative control). A node with P2P off
  has no hold and runs no phase. A released lease has no marker and no phase.
- **Seal after the check, keyed on the tenure.** The promise check proves
  that no live epoch holds the tenure `(H, E)`; the seal deposes what is left.
  A member whose own open epoch carries the tenure, or that saw a newer renewal
  than the claimant's key, refuses (`EpochOpen`, `StaleKey`) and seals
  nothing; the attempt ends and the ops retry, unless the claimant says it
  held the epoch's hold of the tenure and closed it (`closed_hold`, from
  `hold_ended` with the closed flag, kept for a transferee as well as the
  carrier): a hold is one node's at a time, so none stands and the open epoch
  waits only for that claim to move the lease (`locks-blips` seed 545: the
  members waited for the lease to move and the transferee for the members).
  Otherwise it persists the seal
  of the tenure `(H, E)` (`Meta::sealed_tenures`): it refuses a batch that is
  `H`'s stream of epoch `E`, and a hold batch received in an open epoch
  whose carried lease is a sealed tenure that has not moved (the transferee's
  stream one epoch up). A successor's own streams of the same epoch numbers
  are not the tenure and are never refused. A refused hold owner is told
  and ends its hold as deposed once no member that did not seal has a link up,
  so its clients retry on the successor. The previous holder is asked with the
  plain seal even when the rules are met without it, so a live-but-expired
  holder deposes itself before the CAS and its lone answers roll back.
- **Collect by carrier.** The evidence of which nodes hold rows of the tenure
  is the epoch rows whose recorded carrier is exactly `(H, E)`; a row with no
  carrier is no evidence for any tenure. A hold over `(H, E)` journals at `E`
  (the carrier re-adopts) or at `E + 1` (a transferee), so both are
  collected, on every named member, together with a named backup tail
  and an inherited union (`kept: true` asks every member it names). The claim
  completes when every member the answers name has answered and the answerers
  meet every possible epoch (the previous holder, `f + 1` roster nodes, or all
  of them). The roster read must be complete and issued after the claimant
  first saw the lease; an older one waits for a fresh read inside the attempt.
- **Claim epoch skip.** The claim lands above every epoch a member sealed
  with rows (`E + 2` after a handed-over hold), so its identities never meet
  the transferee's `(E + 1, seq)` rows. Its marker names every epoch from `E`
  up to the claim with what the union carries of it
  (`TailFollowsThrough`).
- **Merge after the tail to head.** The union is merged after the claim read the
  log to head, per epoch in seq order from the first seq the log lacks (an
  inherited union's epoch starts where it ended), written as a sealed tail
  and re-shipped by the gate before the first write, in epoch order, in the
  one transaction with the strand; an identity an earlier epoch re-shipped is
  not journaled twice. Two sources that kept different transactions at one
  seq (compared by `TailOf` identity) end the attempt (`kept_diverged`);
  the operator's force takes the longest. A fetch that outlasted
  the promise window checks again before the CAS.
- **One abandon rule.** `LiveEntry::stranded_by_abandon(e, through_known,
  tail_idents)` strands a committed copy only if it is of an earlier epoch,
  or of `e` past the record's `through_known` and not named by the carried
  tail. The claimant's strand, a returning member's segment apply and the
  member copy rules all use it. Q1: the operator's `repair abandon --epoch`
  is accepted after partial answers: the claim completes with what
  answered, the marker writes `TailFollowsThrough` and `GroupAbandoned` with
  that `through_known`, and what the missing member kept above it replays by rid
  when the member returns (the alternative, retiring it, loses its rows
  silently).
- **The fence keeps the backups.** `fenced_for_retirement` keeps the retired
  holder's listed backups (the policy still becomes `Local`), so the claimant
  of a fenced `Backup` tenure also collects the group's tail.
- **A restarted session seeds `row_in_log`.** A session restarted over a
  persisted position counts that position as applied, so the merge's "first
  seq the log lacks" does not re-offer rows the log already carries.

**Consequences**:

- Every row a hold owner answered survives its holder's death, deposition or
  retirement while one member that kept it can be reached; a retired node's
  stream is no longer dropped. Writes lost with a retirement are only those
  no other node holds (an ungated, not yet committed row).
- A takeover of a tenure with a hold waits for the members the epoch rows
  name; a member that is down holds the claim (its rows were acknowledged).
  `status.lease.waiting_for_group` names the unanswered sources. The operator
  abandons (Q1) or retires the member. Divergence needs `--force`.
- A takeover costs one `SealTail` round trip when the previous holder
  answers; with `f = 0` the claimant is a member of every epoch and needs none.
- The fallbacks stay and are counted (`kept_uncarried_replayed`,
  `kept_past_gap`); the sim fails a run on a nonzero value under
  `strict_identity`.
- A hold streams to a subscriber outside its epoch only the rows its group
  has acknowledged, as committed (`stream_ahead`'s `gate_cap`). Streamed
  ahead of the ack, the copy was ungated, and the epoch marker of a takeover
  that reached the subscriber before the re-shipped tail stranded it into a
  replay of a row the group had answered (I5, flex-tight 1267). The
  subscriber's freshness lags by one member ack plus a stream hop. A writer
  on the subscriber always holds its row before its client is answered: the
  reply's records are installed as a shadow when its base is current, and
  otherwise (a stale base, which the longer lag makes more common) the op
  waits for the stream's copy (`adopt_streamed`, then `AwaitingLog`). A strict
  reader waits on its ReadIndex position, which the takeover's epoch also
  satisfies, so the wait ends when the hold is deposed. Only holds with a
  group (two or more members) are gated; a one-member hold answers from its
  owner's disk and streams as before. A node that leaves the roster is
  gated and never resent to (a resend is committed).

**Rejected**: triggering on the fence or the lease shape; sealing every stream
`(E, s)` and `(E + 1, s)` (it refused the successor's own streams for ever);
claiming at `E + 1` and deduplicating against the transferee's rows (identity
spaces collide); replaying a committed row by rid on a non-claimant; dropping
the retired node's streamed rows.

**May revert**: no. The verified flex model (`takeover` carries every node's
`kept`; `retire_drops_acked` is the planted bug) and the sim's
`kept_fetch_skipped` control, which must fail the `flex-tight` identity
seeds, pin it.

See: `crates/authority/src/core/kept.rs`, `core/seal_tail.rs`,
`crates/meta/src/store/spec.rs` (`stranded_by_abandon`), `lease.rs` of `replicix-objcas` (`fenced_for_retirement`),
[durability and failover](../reference/features/durability-and-failover.md).

Amended by the kept-union adoption fix (2026-11-18). The merge skips every copy the claimant's log already carries, so a log-carried seq in
the middle of the union left a gap in the stored tail, and the store's contiguous hold (`backup_acked`) stopped below the union's tip;
correctness then rested on the in-memory `bk.fetched`. `kept_install` now stores each epoch's union contiguous to its tip: record-less
filler spans (the shape of the holder's own sealed tail, which the re-ship skips) cover the seqs the log carries between copies, and
the store's own append decides whether the hold reaches the tip (`Replica::backup_append_contiguous`, the m12tail transaction-level check: the
merge runs inside the write transaction, so no kept-local copy of it can disagree with the store). It runs for each epoch before any role or
seal, and on `Gap` nothing is written, the error is logged, `kept_install_gaps` counts it (a sim-failing seed) and the attempt ends in every
build; an unreadable stored tail is counted apart (`kept_install_unreadable`). The gate no longer depends on `bk.fetched` for a union this
node's own lease names (`inherited_tail.kept`, an epoch below the lease's): `acquire_won` rebuilds the tails from the store (every epoch
from `t.epoch` below the lease's own with a record-bearing tail, `through = backup_acked`; a union spans up to four generations: the
previous tenure's two epochs and the named union's two), from the node's own lease whether or not an in-doubt takeover CAS had replaced
another node's lease behind it. An unreadable store is no stand-in: the lease's own
`through` is not used (it could re-ship a cut silently); the acquisition ends (`kept_readopt_unreadable`), before the CAS when the read
fails there (`acquire_cas`), and after it, as a re-adoption that is not adopted, when it fails in between; the next attempt reads the
lease again. Fault-injection tests: `a_kept_union_that_cannot_be_read_names_no_readoption_tails`,
`a_readoption_that_cannot_read_its_kept_union_ends_the_acquisition`. Fail-before tests:
`a_kept_union_over_a_seq_the_log_carries_is_held_to_its_tip`, `a_readopted_kept_claim_reships_the_rows_past_a_seq_the_log_carries`,
`a_readopted_two_epoch_kept_union_reships_both_epochs`, `an_in_doubt_kept_claim_is_rebuilt_from_its_own_lease`,
`a_readopted_union_over_a_second_generation_reships_every_epoch`. A seq no source covers and the log does not carry between two
copies (an abandoned or forced claim) cuts the union there (`fill_log_carried`, counted in `kept_past_gap`, and recorded: `GroupAbandoned { through_known }` in the marker and
`kept_abandoned`, also when `--force` cut a union every source answered, so the keepers queue the copies past the cut to replay by rid
instead of dropping them as never committed); the plain claim ends on the store's `Gap` at every attempt and retries (status:
`kept_force_wanted`; the operator's lever is `repair abandon --epoch --force`). A two-epoch union's lower epoch may be written before the upper one ends the attempt: no role, no seal,
idempotent on the retry, trimmed by the next higher-epoch segment. Residual, unchanged: `core/seal_tail.rs` answers a stored tail
only for the epoch and the one role that match, and a two-epoch install's role is the upper epoch's, so this node's stored copy of
the lower epoch is not answered to a later claimant of a union (member copies and the kept streams are); the role answers of a
single-epoch union are no longer cut once it is stored contiguous. Under an operator abandon of the other keepers this copy is the
last one: follow-up, per-epoch roles or answering from the lease's named union.

## ADR-52: A singleton answer leaves only on a fresh reading of a usable lease

**Status**: landed 2026-11-11, plan 46 M1.3 (the stale-clock re-check, lease6 triage F1).

**Context**: a core step decides on the `now` it read when it began. A step
that stalled between that read and its answer (a slow store write, a stopped
process) answered its own client from its disk alone after its lease was taken
over: the answer's class is `Singleton` (committed by this node's disk alone
under a time-bounded lease), the successor never saw the row, and the I1
oracle judged "expected singleton, committed by none" (280 of 2,000 seeds of
`delegated-core-stall-root-lease6+commit`). The next step of the stalled node
was already correct (its fresh `now` fails every lease check); only answers
given inside the stalled step were wrong. ADR-50 later took that configuration
off the singleton path (a root with a peer on its roster is not a singleton, so
it answers `Group` or `Archive`); what remains is a node truly alone by its
roster whose stalled step outlives a takeover by a peer that joined during the
stall. The core has not read the join (it waits in the stalled node's queue),
so the step still answers as a singleton.

**Decision**: where an answer of class `Singleton` leaves (the emission gate:
`Core::finish`, `Core::send_answer*`; the engine's FUSE fast path's
acknowledgement and its simulation copy), a clock read taken there must find
the lease usable with the margin (`LeaseState::usable`; an epoch hold needs no
time term). Otherwise the answer waits, parked on its own journal row: the
archive carrying the row releases it as the archive's answer, a later reading
that finds the lease usable (a landed renewal asks at once) releases it as the
singleton's it was, and a deposition ends it in doubt, retried by rid at the
successor. Only an answer with a row of its own is held; a refusal nothing
executed commits nothing. The fast path answers in doubt through the core
(which dedups the rid and applies the same gate); that includes the
acknowledgement of a row that waited under a durability gate and is re-tagged
a singleton's when the gate goes off (`local_ack_durable`, `Ungated`): the lease
is read before the re-tag and after it, the re-tag being a store write, and a
lease no longer usable leaves the op in doubt. A close (`flush_inode`) whose
lone row is found in doubt keeps its inputs (the published class is a
singleton's) and re-commits through the core as a gated close does, not `EIO`.
A hold reached after the node was deposed (`lease.lost`, before
`finish_recovery`) is in doubt at once and, as at a deposition, marks the rid
`replay.unacked` when its row is not gated, so that a refusal of the replay is
the client's answer, not a conflict copy. Execution on the stale clock
is not re-checked: S3 fences it (create-only log slots, the takeover marker)
and the strand replays it by rid; the harm was only the answer.

**Consequences**: a clock read per singleton answer; the answers of a stalled
singleton wait up to one renewal; a lost tenure's last answers are in doubt
instead of wrong. Counted as `answers_held_stale_lease` (and per emission
path) and `fast_acks_stale_lease`.

**Rejected**: re-checking at admission or before the write (the write is
fenced by S3, and the project rule is to enforce where the answer leaves); one
clock read per step after the last journal write (the read is cheap, measured
in `bench/commit-rule/RESULTS.md`).

**May revert**: no. `delegated-core-stall-root-lease6+commit` is strict again
(its exemption removed); it no longer reaches a singleton answer (ADR-50), so
it pins nothing here. The fail-before configuration is `singleton-stall-takeover`
(a lone root stalled at its next own `Submit` across a joining peer's claim;
`+nohold` is `Config::stale_lease_hold_off`, the parent's behavior, and must
fail I1).

A `Final` answer of the root's own sticky grant
([ADR-55](#adr-55-a-root-with-peers-and-no-group-writes-the-subtrees-it-dominates-under-its-own-sticky-grant))
is not a singleton answer: it depends on no lease (the grant is non-stealable
and survives a deposition), so the stale-lease hold does not apply to it.

See: `crates/authority/src/core/backup.rs` (`emission_hold_of`),
`crates/authority/src/core/readindex.rs` (`park_stale_lease`,
`complete_ready`), `crates/engine/src/view/write_gate.rs` (`fast_ack_target`).

## ADR-53: A row keeps its configuration's rule across its holder's own tenure gap

**Status**: decided by the maintainer on 2026-11-11 (plan 46 M1.4 step 6a;
the class-claim failures of the flex configurations). Completes the rule of
plan 46 M1.1 step 5 ("a row keeps the rule of the configuration it was
journaled in") for a gap in the holder's own tenure.

**Context**: the simulation's I1 oracle rejects an answer that claims a gated
rule (`Archive`, a `Root` group) which only a singleton or the final rule
judges. Replays (`flex-tight+oracles`, `flex+commit`) found two shapes. (a) A
node journals its own row `Archive` while a peer is about; S3 is down and the
answer parks. A continuation epoch closes and lets the lease go, which clears
the closed configurations (`ack.spans`) that held the answer back; the node
takes the same lease again, lone, at a higher `config_version`, and the
parked answer leaves in the same event claiming `Archive` for a row that
never shipped. (b) A node that holds no lease, not lost and with no hold,
reached the client deadline and read its own unshipped journal row as the
log's, answering `Archive`.

**Decision**: a row this node journaled under a configuration no longer in
force is answered only once that configuration's own rule has committed it:
for `Archive` and a `Root` group (whose acks do not survive the gap), the
archive. A node that holds no lease never reads its own unshipped row as the
log's.

- A tenure starts whenever the lease is held and was not before (the
  process's first, a re-take after the lease was let go or lost, a restart
  re-adopting the node's own lease) or is of another epoch. The tenure notes
  its start (`Ack.tenure_start`: the lease's `config_version` and the
  journal's tip). A gated root row (`Archive` or a `Root` group) at or below
  that tip, journaled under an older version, is an earlier tenure's: its
  group's acks do not survive the gap, so only the archive commits it.
- The test is the row's own state (`Core::unsettled_root_row`), never a flag
  of how the tenure came about. Every path asks it: `answer_need_of` (the
  retries and the deadline), `completed_row_settled` (the replay, the inbox,
  the release of a parked answer), and the emission gate where an answer
  leaves (the backstop, counted as `held_at_emission_root_row`). An earlier
  tenure's row waits for the archive; the rows of the tenure itself are
  answered by the tenure's own rule and do not wait behind them. (An
  earlier version of this ADR capped `durable_jseq` with a span ending at the
  last earlier row; a row held back for its data then blocked every answer of
  the resumed tenure, and a restart, which sees no gap, got no span at all.)
- `settled_outcome` of a node that holds no lease returns nothing for a row
  the journal carries and no applied segment does when the node is deposed or
  left a hold (as before), or when the row is a root row (not a delegation's,
  which commit by their group or the log); the settle path decides.

A true singleton's row stays ungated (its rule never gates): its answer after
a re-take does not wait for the archive.

**Consequences**: after an epoch's close, a lapse or a restart, the answers
of the earlier tenure's unshipped rows wait for the archive (while S3 is
unreachable they wait for it; the client's retries or its deadline settle
them). Unsettled `EIO`s of ops whose row is unshipped at the deadline settle
instead of answering.

**Rejected**: keeping the configuration and the spans across the gap (they
would outlive a journal another tenure rolled back and block forever); a span
at a tenure's start that caps the whole journal's answers.

**May revert**: no.

See: `crates/authority/src/core/backup.rs` (`sync_cfg_spans`,
`unsettled_root_row`), `crates/authority/src/core/client.rs`
(`settled_outcome`), [DESIGN](DESIGN.md) ("Acknowledgement and durability").

## ADR-54: Placement grants a far dominant writer a sticky subtree and recalls placed grants only after a long dwell

**Status**: decided by the maintainer on 2026-11-11 (plan 46 M1.3 step 7;
the order 7, 9, 8 and the budget-0 rule). Replaces the 30 s-window recall of
placed grants and completes plan 46 M1.2 step 13 (no lone delegate), which
forwarded a far writer.

**Context**: a writer with no peer within the backup RTT budget cannot hold a
placed grant (its answers would wait for no group), so step 13 forwarded it
and every one of its ops paid the round trip to the root. A sticky grant
answers `Final` at the holder with no group. The placement also recalled a
placed grant after one or two 30 s windows below its floor, which moved
subtrees on a burst.

**Decision**:

- **Kind.** `Core::place_kind_for` picks the grant for a dominant node:
  `Placed` when the node has a group within budget (as before); `Sticky` when
  it has none, its link is far, sticky placement is on and it holds no
  designation (a sticky stream of its own is grown); none otherwise (counted).
  A node is far when every round trip of `placement_far_dwell_ms` (30 s) was at
  least `max(budget + 1, placement_far_rtt_ms)` (20 ms), measured from every
  sample of a directory snapshot and cleared by one lower sample or a break.
  Between the budget and the far round trip lies the dead band: the node
  stays forwarded, so a LAN under load never gets a sticky grant. At a budget
  of 0 no group can exist and every connected eligible node is far, with no
  dwell. No grant is proposed over a pending designation (on the directory,
  over it or under it).
- **Recalls of placed grants.** Placement recalls only a `Placed` stream, for
  two reasons: the long dwell (the delegate's share or rate below the floor
  for `placement_dwell_ms`, now 5 minutes), and conversion (a placed grant to
  a node measured far with no recorded backup: recalled once, with no cooldown,
  so the next round grants it sticky; off with sticky placement). It never
  recalls a sticky or designated grant.
- **After a holder's release.** The release row of a holder's own release of a
  sticky subtree keeps the placement from granting it back to that node for one
  window (the window still counts its earlier ops); a stream released whole
  (an unmount, a suspension) quarantines every subtree it still held. Other
  nodes are not held back.
- **Settings.** `CONSTELLATION_DELEGATION_STICKY_PLACEMENT` (on whenever
  `CONSTELLATION_DELEGATION_PLACEMENT` is),
  `_FAR_RTT_MS` (20), `_FAR_DWELL_MS` (30000); `_DWELL_MS` default 300000.
- **Sticky grants and the other rules.** A sticky holder that dies blocks its
  subtree (`EROFS`, `EXDEV` across its boundary) until it returns or the
  operator abandons it; the answers are final and nothing is rolled back. An
  inbox-only writer into the subtree gets `EROFS` where fence rule C9 applies.

**Consequences**: far writers run at their own node's speed once a window and a
far dwell have passed; the first ops of a new subtree wait for the grant
record's archive once. A wrong choice (a near node judged far, a holder that
stops writing) costs availability, not integrity; the holder's release
(unmount, suspend) and the operator undo it. A cluster at a budget of 0 now
gets sticky grants for every dominant writer instead of forwarding.

**Rejected**: recalling sticky grants by the placement (the grant would no
longer be final); a new dominance threshold for far writers (the window already
smooths a burst); judging a link by its last sample (load inflates it).

**May revert**: yes, by `CONSTELLATION_DELEGATION_STICKY_PLACEMENT=off`.

## ADR-55: A root with peers and no group writes the subtrees it dominates under its own sticky grant

**Status**: decided by the maintainer on 2026-11-11 (plan 46 M1.3 step 9, D3(b);
the order 7, 9, 8). The numbering follows the landing order (ADR-54 is step 7,
ADR-56 step 8).

**Context**: after [ADR-50](#adr-50-a-root-answers-alone-only-when-one-roster-object-lists-no-write-eligible-peer)
a root with any write-eligible peer and no backup acknowledges its own ops at the
archive (an S3 PUT each). The root that writes most of the data paid that on
every op; its own subtrees are exactly the ones a sticky grant makes local.

**Decision**:

- **Placement proposes the root.** The walk that proposes a sticky subtree to a
  far dominant writer also considers the root itself, by the same dominance
  rule, and only while the root's own ops commit by the archive
  (`Core::root_commits_by_archive`: it holds the lease, its roster lists a
  write-eligible peer, the lease lists no backup, no epoch or takeover gate is
  open, the ack policy is not `s3`). Never `/` (R-I1: `delegate_dir` refuses any
  grant on the root directory, whoever asks); never beside a designation; not
  inside the quarantine of a release the root made itself. An operator's
  `delegate` never names the root.
- **The root is the holder of its own stream.** The grant is the usual
  `DelegateNode { node: root, gen, [(dir, Sticky)] }`, committed by the archive.
  The root executes under it once the archive carries the record (R-I3): its
  first op in the subtree parks (the stream is not honoured yet), the engine's fast path
  does not admit under it, and the next ops are answered `Final` at local speed
  (`root_own_answers`). The root's own path never executes a key of its live own
  stream and never refuses one (R-I4): an op the delegate executor did not take
  is held (`Held`, `root_own_holds`). Forwards are fenced as at any holder
  (ADR-47 rule 1, no exception for the lease holder).
- **Messages to itself are delivered inline.** The holder side of the stream
  and the root side are one node: every message the core would send to its own
  node is delivered in the same step (`Core::handle`, `self_sends`); no driver
  ever sees one (a debug assertion in both). The root's append of its own
  stream is not an append: the holder's row is in the journal already, with its
  origin `(gen, idx)`, and ships in the root's segment; only the root's cursor
  advances. The log's index of the stream stays the log's (it rises when a
  segment that carries the row is applied), which is where a re-stream after a
  deposition starts from. `Meta::apply_delegate_tx` also notes the index of a
  `Refused` row it skips because the rid is completed here (the cursor would
  have stalled at it).
- **One lock table for the root and its own stream.** The root and the
  generation of its own stream share one lock table, so a grant is one record
  there, whoever's it is. A grant that leaves the subtree with a batch
  (the file unlinked under its lock) becomes the root's by re-tagging that record to
  generation 0 in place, never shortening it (`Core::lock_install_leaving`);
  when the batch is acknowledged the stream drops only its generation's
  records (`LockTables::take_where_of_gen`), never the root's, and it leaves
  the outwait barriers on those inodes (`lk.barriers` is shared the same way:
  the batch only carries them to the backups). A delegate on another node
  drops all of its records and barriers on those inodes as before; the root
  has them. A deposed root that lives on as the holder of its own stream is
  such a delegate, and may still hold gen-0 records of its old tenure on
  those inodes until they expire; the drop leaves them.
- **One rule for the root's own stream across a deposition (M1, M1', M5, S1).**
  A far delegate executes on a state that reflects only the rows the log
  carries plus its own stream. The root as its own holder also sees its
  unshipped root rows; of those only the ones on the stream's keys matter (rows
  on other keys commute: the ship plan's own argument). The rule has four parts:
  - *R-H (honour).* The stream is honoured when, and only from when, (a) the
    archive carries its last `DelegateNode` record, and (b) no root row at or
    below that record is unshipped whose keys resolve to the stream (per key, by
    ownership: a held row in `/` does not park the subtree). After (b) holds
    once it holds for good: no root row under a live own generation enters the
    journal (R-I4), cross-boundary ops release the grant first, inbox ops are
    stream rows. Decided once per event from the ship state, cached per
    generation (`OwnGrant { record, honoured }`); the lease epoch is no input. A
    growth of the grant (a new record) is honoured again per generation. Part
    (b) is not defensive: the sim control is `far-root-writes-held-own` under
    `AUTHORITY_SIM_OWN_STREAM_HONOURS_ON_RECORD=1` (the deposed root resumes a
    stream row whose root-row premise the takeover rolled back).
  - *R-X (execute).* An own-stream op executes as a far delegate's: the stream
    is honoured (`Core::stream_honoured`) and its dependencies are reached.
    While the node holds a root tenure that is the streams part and "not lost"
    (`reaches_streams`, `deps_lost`: the root's session `applied` moves by
    segments only, and the root rows an op rests on are R-H's premise); a deposed
    root streams as any far holder and waits for the log to carry the whole
    position, because the root rows its deposition rolled back are held
    read-side until they are back (ADR-57).
  - *R-D (deposition).* Nothing own-specific: the stream's rows are holder rows,
    parked ops stay parked and are judged by R-X at the next event; a record the
    deposition stranded is dropped by `delegation_sync` as for any holder.
  - *R-J (journal).* A row of the stream (executed, `Refused`, release) is
    journaled only through R-X's gate. Not honoured: a forward parks, a settle
    parks, the inbox drain halts and polls again. The drain's `EROFS` arm also
    re-resolves the keys first and halts unless they are still the stream's.
  Liveness: a root row of the stream's keys still unshipped `own_first_op_wait`
  after the record is in the log (a held, poisoned row under its directories)
  makes the root release its own grant as the holder, with nothing executed
  (`root_own_released_unhonoured`); the quarantine keeps the placement from
  granting it again at once. Measured: `root_own_honour_wait_ms_max`. After the
  first honour an own op is answered at local speed whatever the load on `/`.
  The unhonoured release does not wait for the ops its honour parks: nothing
  executed under the stream, so those ops are not in flight, and counting them
  made the release (the drain, `sticky_release_progress`) and the ops wait for
  each other for good. They go to the root with the release, as any parked op
  of a subtree the release gives up does. When an own stream grows,
  `note_own_grant_row` sets `honoured` false again, so ops parked on its
  dependencies then go to the root with the release too: safe, because the
  release still waits for `streamed >= idx` and `release_subtrees` starts the
  read recalls.
  The ship plan keeps a stream's indexes contiguous in the log (M3): a held
  transaction of a stream holds every later one of it (oracle
  `stream_log_contiguous`).
- **A holder's reply says its grant is non-stealable (M2).** `MutateReply`
  carries `non_stealable`, set by the executor from its own state: the
  requester, whose table may not list the root's own grant yet (it is minted and
  used before a far requester reads the record), installs the shadow as a
  non-stealable holder's, not as an answer outside the commit rule. The oracle
  excuses nothing.
- **A deposed root keeps the grant.** The stream's rows are holder rows
  (`gen != 0`, not appended): the deposition strands the root's rows of older
  epochs and leaves them (R-I5); the node goes on as an ordinary holder and
  streams them to the next root (`root_own_resumed`). A root that is dead blocks
  its subtrees (`EROFS`, `EXDEV` across their boundary) until it returns or the
  operator runs `repair abandon`; that is D3's accepted cost.
- **Restart and claim.** A process that restarted holding a stream, and claims
  the lease again, does not execute as the holder before the claim (the lease
  object still naming it re-adopts it at the first forward); the claim ends its
  own stream at what it assigned. A grant record the archive has not carried is
  not honoured, also after a deposition and after a restart over the journal
  (the record's row is found in the journal again, M3). The root's release of its own stream
  is complete when its row has shipped; until then the holder state stays, to
  stream the row to the next root. That holds for the claim's release row too
  (ADR-60): it is the stream's pending release, journaled by the claim, and the
  state stays through the claim's end (one predicate, `release_row_unshipped`:
  an ending release row still in this journal and not in the log, which a
  strand or the row's shipping ends; it holds for a non-stealable stream, the
  root's own stream or a remnant, never for a stealable one, whose recall the
  root's expiry outwaits) and through a deposition. Once the row has shipped
  or left the journal, the state goes as the end would have dropped it: a
  claim's row ships in the root's own segment, no stream acknowledges it, and
  a kept state would otherwise hold the root's own leave for ever. A restart
  re-creates it: a node that holds no root tenure and whose journal holds
  its own unshipped end of a stream and that stream's unshipped release row
  (its replica applied the end, so the table no longer lists the stream)
  installs the stream again as a remnant (stopped, no subtree, holding the
  row), exempt from the fence for ended generations, which the end it
  journaled itself would trip; an end an applied segment carried installs
  nothing. Nothing executes under the kept or re-created state (`finding 996 B`: the new root otherwise waits for the
  stream's rows for ever, the holder having none left to send). A stream of the node's own that its local delegation table
  lists with no subtree left (the node's release row is in its own journal or the log, not necessarily shipped; the root before
  never appended it, so no root's step 10 ends it) is taken on and ended by the claim as well, at the same cut, after its own
  release row (this path is the node's own stream only; another node's is ended at the log's index by a usable root, below); without it the node's own leave waited for a
  generation nobody ended. Emptiness is judged from the local table, which runs ahead of the log through the node's own journal;
  that is safe because the cut covers every row the node assigned (`max(log_stream_idx, delegate_idx)`), the end is journaled
  after the release row, and the path runs only once the takeover has applied the log to its head. A stream of another node that the log lists with no subtree left (its holder's release row is in the log; the root that appended it was deposed or restarted before its end shipped, or the gate that appended it ended nothing) is taken on by the usable root as a recall already drained at the log's index and ended by the same step 10 (`root_progress`); the cut is the log's index, read fallibly (an unreadable index or group leaves the stream for a later sync, which the install-retry timer brings; an index of 0 is never ended, counted as `released_no_row` in `status`, and unreachable but for a corrupt stored index), which holds the holder's last row, so no previous root is sealed; the gate takes it on at the open, not before; the operator's leave of the node waits for that end, as the node's own leave does. A grow of such a stream that the log carries before the release row and the holder saw after it (WP6.2b) leaves a subtree listed at the holder: the holder installs nothing for it, protected by `handed_back` or the durable released-whole mark (cleared only by the segment that carries the end), not by `delegate_idx <= log_stream_idx` alone, so an end the successor streams ahead and that strands is safe. The takeover's table-wide lock quarantine covers a lock the holder granted under the stream. A re-adoption of the node's own lease
  that loses its CAS to an edit that leaves the tenure alone (a waiter's `wanted_by`) reads the lease again and writes against
  the new tag, at most `CLAIM_LOST_FAST_RETRIES` times; any other change of the object ends it unacquired with the TTL refusal.
  The loop-back is for the delegate family
  (stream, acknowledgement, renewal, release request, seal, recall, read-grant
  void); lock messages keep the driver's path.
- **The root releases its own grant only as its holder** (R-I6): after the long
  dwell without its share or rate (`place_root_own_released`), once the root is
  a singleton again (see the amendment below), at an unmount or suspension
  (step 7's release), by `undelegate`, `repair abandon`, the epoch's recall or
  Leave. Never by the placement as root, never by a TTL.
- **Cross-subtree ops (Q3).** An op across the boundary of the root's own sticky
  subtree releases the grant, as the holder, and runs on the root's keys after
  the release row, instead of `EXDEV` (`root_own_released_for_cross_own` and
  `_forwarded`: the root's own client's op, or another node's; an op that
  arrives while the same subtrees' release is under way waits for it and starts
  no second). Its wait (the drain bound, the archive append of the release row,
  two ticks) is `deadlines.rs`' `own_cross_release_wait`, below an op's
  attempts, as the first op's wait for the record is `own_first_op_wait`.
  Another node's non-stealable boundary stays `EXDEV`.
- **Inbox-only writers (Q4).** A rid enqueued while its requester had no P2P path
  to the root is refused `EROFS` in the stream of a non-stealable grant (fence
  C9), the root's own included: its drain of the requester's inbox refuses the
  op as a row of the stream and acknowledges the position (it does not halt on
  it); rids after the heal are forwarded routed by the grant and run. Counted
  (`holder_inbox_refusals`, apart as `root_own.inbox_refusals`). If the count is non-zero
  outside partitions in the harness smoke, the alternative (the root releases
  its grant and runs the op) is implemented; no wire or record change.
- **Settings.** `CONSTELLATION_DELEGATION_ROOT_STICKY` (on whenever sticky
  placement is; `off` restores the archive wait). Test-only faults:
  `root_sticky_on_slash`, `deposed_root_strands_own_stream`,
  `root_executes_under_own_grant`, `own_stream_honours_on_record`.

A delegation never runs or settles an op it may have run twice. An op this node
sent to the sequencer may have run there (its outcome parked for durability, or a
slow or lost reply). When a grant of its keys installs here, the op is not run, and
a settle does not journal an abandon for it: the root skips a delegate's copy of a
completed rid, so the copy would never be retired and the grant's stream would have
a hole. The op is asked at the root again (`ClientOp::may_run_here`,
`deleg_retry_asked_root`). The root answers a delegate's own op from the rid's
outcome if it has one, or, only if it has run nothing and holds nothing for the rid,
with `Held { yours: true }`; that word, and only the latest one, lets the delegate run
it. Under a partition from the root such an op ends at its deadline instead of
running (it is in doubt: the root may have run it).

**Session order across a deposition** (amended 2026-11-13, lcres ruling B):
a row of the root's own sticky stream held behind a lost chunk (M3 defers every
later row of that stream, related or not) lets the root's later rows outside the
subtree ship past it: the write-back relaxation of `durability-and-failover`.
Deposed, the root resumes the stream to its successor, whose segment carries
the row after its own. No order of the resume can change what shipped first.
The simulation's session-order check excuses exactly that pair: the resumed
row `A`, journaled at seq `a` by root `R` under epoch `e` (`Oracles::
own_stream_rows`), may follow a later op of the session only if that op is a
row of the same tenure `(e, R)` journaled above `a`; an op the successor
sequenced before it appended `A` still fails, and the excuse is pairwise (not
in `witness_order`). See ADR-59 part B.

**Consequences**: the root's own ops in its subtrees run at local speed after one
archive wait per grant (the record); ops in `/` and in other nodes' subtrees
still wait for the archive; a root's death blocks its own sticky subtrees (they
are no longer rolled back as replays); inbox-only writers into them get `EROFS`;
cross-subtree ops at the root's boundary release the grant first. ADR-50's
interim cost is gone for the subtrees the root writes. A `Final` answer of the
root's own grant is not a singleton answer (ADR-52): it depends on no lease.

**Rejected**: a `Final` class for root rows in a subtree without a stream
(rolled back at a deposition: it breaks I5); first-write grants (the placement's
dominance rule decides); a root-side TTL on its own grant (the grant would be
stealable).

**Amendment (2026-11-17: the grant needs an evident peer, and ends when the
root is a singleton again)**: the grant is made only while a peer is evident:
the roster lists another write-eligible node, another node has messaged this
one, a connected link is a peer's that the read lists or cannot speak for, a
backup candidate is being brought up, or another node holds a live generation
of this root (`Core::root_peer_evident`, `Roster::peer_evident`). It is never
made for a lapse of this node's own, an incomplete registry read or no read
alone, though those make the root "not a singleton" and so keep its own ops
waiting for the archive (`root_commits_by_archive` is unchanged: the commit
rule still treats an unknown peer set as possibly populated; only the grant is
stricter). A root that is a singleton again releases its own stream as its
holder, through the dwell release's path (`own_sticky_release`, counted in
`place_root_own_released_singleton`), without waiting for the dwell: a
singleton answers its own ops locally and gains nothing from the stream. The
reason: a grant made for a lapse alone outlived the lapse's window, and while
it lived every op's ownership check ([ADR-42](#adr-42-a-takeover-gate-whose-journal-work-is-done-serves-the-generations-it-inherits))
was on for a single node (15 to 24 s bogo-ops on btrfs). No integrity
invariant moves: no grant leaves the root's own ops on the archive wait (the
`ROOT_STICKY=off` path), and the release is the holder's existing one (I1
allows the local answer exactly while `singleton_now()` holds, which is the
condition of the release).

**May revert**: yes, by `CONSTELLATION_DELEGATION_ROOT_STICKY=off`.

See: `crates/authority/src/core/delegate.rs` (`delegate_dir_from`,
`own_honour_progress`, `stream_honoured`, `holder_root`, `own_sticky_release`, `deleg_recall_plan`),
`crates/authority/src/core/placement.rs` (`place_kind_for_root`),
`crates/authority/src/core/mod.rs` (`handle`, `take_self_sends`),
`crates/model` chunk 14.

## ADR-56: A sticky grant changes hands only by its holder's release, asked for a dominant writer

**Status**: decided by the maintainer on 2026-11-01 (plan 46 §11 Q4, amended) and
built as plan 46 M1.3 step 8 (the order 7, 9, 8). The numbering follows the
landing order ([ADR-54](#adr-54-placement-grants-a-far-dominant-writer-a-sticky-subtree-and-recalls-placed-grants-only-after-a-long-dwell)
is step 7, [ADR-55](#adr-55-a-root-with-peers-and-no-group-writes-the-subtrees-it-dominates-under-its-own-sticky-grant)
step 9).

**Context**: after ADR-54 a far writer holds a sticky subtree that the root never
takes back, so another node that comes to dominate the subtree is forwarded to
the holder (final, at the round trip) for as long as the holder keeps the grant.
A sticky grant may end only by its holder's release or an operator's action
(`sticky_ends_only_by_holder_or_operator`).

**Decision**: the root *asks* the holder.

- **When the root asks** (a pass of the placement tick, after the recalls of
  placed grants): for each subtree a live sticky stream holds, if another node
  dominates it over the placement window (the same share and ops floor as a
  grant), the grant has been with its holder for the minimum tenure (30 s;
  counted from the grant, the stream's last growth or the last change of hands
  of the directory, so a new root counts from when it learned the grant), and the
  node can be given the subtree (`place_eligible` and `place_kind_for` accept it;
  the root itself always can), the root sends `ReleaseRequest { why: Handover }`
  for that directory. One request per directory is in flight. It is a request: the
  stream is not recalled, its slot stays open, nothing is counted as the root
  ending a sticky grant. The resend timer repeats it as a handover, never as a
  recall of the stream. A request nobody answered within `handover_patience`
  (grace + 2 forward timeouts, a derived bound) is dropped, not escalated; the
  next tick may ask again.
- **When the holder releases** (H-I5): at once when none of its own ops is in
  flight in the subtree (a parked own op, or an op admitted by the engine's fast
  path), else once its own ops there have been idle for the grace (5 s). Ops
  forwarded by other nodes never count. The release is the holder's own, by step
  5's drain: the subtree leaves the fast path's view at the step that makes the
  command and the row goes only once a sample the driver took after that step
  shows no admitted op under it. A wait expires `handover_patience` after the
  root last asked. A designated stream ignores the request.
- **The grant** (H-I2): the root grants the subtree to the requester only after
  the holder's release row is in its log, and after the ops it held for the
  subtree have run, by the placement's kind rule (sticky for a far node, placed
  for one with a group, the root's own sticky grant for the root itself, else the
  root's keys). A grant the read delegations under the subtree or the quarantine
  refuse is retried every tick until the placement window runs out or the
  requester stops dominating. Forwards routed by the old holder's generation that
  arrive after its row are fenced there (ADR-47 rule 1) and re-routed.
- **The root as the holder or the requester** goes through the same paths as any
  other node: the root's request to its own stream is a message to itself
  delivered inline (ADR-55), and the grant to the root is its own sticky grant.
- **Read delegations** (close-to-open, [ADR-46](#adr-46-a-restarted-holders-writes-wait-for-the-read-delegations-its-previous-process-granted)):
  the holder's release row, and the grant to the requester, each wait for the read
  delegations under the subtree to be recalled. The requester keeps reading the
  subtree (every write is a lookup), so no read delegation is granted under it
  from the request on: not by the root path (under a subtree it asked its holder
  to hand over, or under its own stream's, released or not), not by a stream for a
  subtree it released, and not under the directory of a sticky grant whose
  read delegations are being recalled (as a growing stream already did). Found by
  the harness: without it the handover of a root's own subtree never completed.
- **Settings**: `CONSTELLATION_STICKY_HANDOVER_TENURE_MS` (30 s) and
  `CONSTELLATION_STICKY_HANDOVER_GRACE_MS` (5 s). Test-only faults:
  `handover_ends_sticky` (the root recalls the stream instead of asking),
  `handover_ignores_tenure`, `handover_grants_before_release`.

**Consequences**: no root-initiated end of a sticky grant is added; at most one
change of hands per tenure per subtree; a writer that moves is forwarded (final,
WAN round trip) for up to a window plus the tenure plus the grace; a holder that
keeps writing keeps its subtree; the engine no longer stops the fast path on a
handover request. The simulation checks `handover_tenure` and
`one_off_no_handover` strictly on every configuration. Found by the simulation:
a root's own client op that had been forwarded to the old holder is the root's
own stream's once the root is handed the subtree, not the root path's.

A deposition between the request and the row costs the requester one window on
the root's keys: the holder releases at once when it is quiet, so its row can be in
its journal before the new root exists; the new root has no handover to grant from
and appends the row to the root's keys (the holder is quarantined for a window), and
the ordinary proposal grants the requester on a later tick. H-I1 and H-I2 hold. A
holder answers a handover request only from the root it streams to.
A root that is not usable for one placement tick (the lease's time in doubt, a gate)
drops its pending requests with their bookkeeping and asks again on a later tick; a
sticky stream is never asked for a subtree by a recall, and never recalled by the
resend timer (the request is dropped, not escalated).
A handover to the root that meets a skip that passes (its own stream is releasing or
being recalled, the quarantine of a release of its own) waits for the window; one that
does not pass leaves the subtree on the root's keys (`place_handover_root_keys`, not
counted granted).
Where the table forgets a subtree: for a far holder at the append of its row; for the
root's own stream when the row is journaled (its replica applies it then), before it ships.
A read of a subtree a holder released is not answered by it (`deleg_read_index`
serves only subtrees the stream still holds, `my_generation_for`), so a reader that
routes by the old generation asks the root, which has the writes it made after a
`Fenced`: read-your-writes across the log round holds.
ADR-59 part B (not on main yet): a root record (the grant to the requester) is a
key-dependent of a stream row (the holder's release), so a `DropHeld` that names the
held stream rows retires the grant too. Part B's apply must run the root's handover
cleanup for a retired `DelegateNode` (drop `hands[D]`, nothing else is pending) and
`drop_delegate_state` on the requester if it installed from the journal copy;
`sticky-handover-ping-pong+lost-chunk` belongs in its sweep list.

**Deferred**: a placed grant moving by handover too (it keeps the 50 % leave
term and `CONSTELLATION_DELEGATION_LEAVE`); a request for a placed grant is
answered by the holder as a recall would be, after the drain.

**Rejected**: a root-side recall after a timeout (it breaks the guarantee that the
root never takes a sticky grant back); a first-write trigger (ping-pong).

**May revert**: the tenure can be raised to stop handovers in practice.

See: `crates/authority/src/core/placement.rs` (`place_handover_requests`,
`handover_tick`, `handover_grant`), `crates/authority/src/core/delegate.rs`
(`request_handover`, `root_release_appended`, `on_handover_request`,
`handover_progress`), `crates/model` (chunk 7, topologies H1 and H2).

## ADR-57: A node never answers a read from a state that lacks an acknowledged row it rolled back

**Status**: decided by the maintainer (a read of a held key fails with `EIO` after
the derived `read_hold_span`; it never blocks indefinitely and is never served
stale). Landed as the persisted read hold set, the per-row releases, the holds
of the rebuild and the takeover gate, and the hold phase of the session wait.
Complements [ADR-40](#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay)
(a delegate acknowledges only committed rows) and
[ADR-48](#adr-48-every-protocol-bound-is-derived-in-one-module) (the bound is
derived).

**Context**: a deposition, a segment's strand, a rebuild from the log and a
takeover gate take committed rows out of a node's namespace until a successor
re-ships them. Reads of their keys were held per call site, in memory, with a
5 s cap after which the read was answered without the row; a restart dropped
every hold, a delegate row's hold ended only with its generation (a sticky
generation lives long), the release guard probed a slot a delegate row never
has, and a rebuild and a gate held nothing (`sticky-root-designee-inbox` seed
745: a node read its own acknowledged rename's target absent 1 ms after its
deposition).

**Decision**: the rows a node takes out of its served state while the log lacks
them and their clients were told they are committed are recorded in the store
(`read_hold:{slot}:{first}`), in the transaction that takes them out, and leave
in the transaction that puts them back or makes them final: the drop rules of
the member copy, the generation's log index reaching the row, the row's rid completed here
(the log carries it under any identity, or this node ran the client's retry
itself: a delegate row this root appended that the delegate re-executed, an
own row the client retried), the generation's end (in the transaction that
applies the end, an orphan end, or a rebuild whose log ended it; a row of an
ended generation is not held), the tail re-apply of a takeover gate, an
operator's abandon. Every local
read checks the set at the session wait, whatever the session budget or the
read's mode; a read that touches it waits, up to `read_hold_span` (ADR-48:
the client deadline, the takeover window and a forward round), then fails with
`EIO`. No read is forwarded and none is answered stale. No read grant is made
over a held key. A recall drops only rows nobody was told were committed, so it
takes no hold (the sim asserts it: `recall_dropped_acked`).

The hold is indexed in memory before the strand commits, so that no reader
meets the rolled-back namespace without it; a dropped transaction's hold is
taken out at the thread's next flush or, at the latest, before a read is
refused (`Meta::reconcile_read_holds`). A read re-checks the hold epoch after
it read (`Meta::hold_raced`) and waits and reads again when a hold on its keys
came in between (lookup, getattr, open, readlink, xattrs, the readdirplus
entries; a listing page already begun is not re-read). A read waiting for a
held row ends with `EINTR` when its caller is interrupted. A lock grant waits
for its floor only (`session_wait_floor`): every read under the grant checks
the holds itself.

**Consequences**: read-your-writes and close-to-open hold across a deposition,
a rebuild and a restart. Reads of held keys pay the re-ship latency; others pay
one atomic load. A node with no live successor for a lease cycle fails reads of
held keys instead of serving them stale (`status.ack.read_holds_refused`). A
hold that is never released is a bug the sim's quiescence check finds
(`read_holds_gone`), not a degraded read. A node's own acknowledged write binds
its reads in every incarnation of the node (the sim's check).

A hold ends with the copy that carries it, so a copy that no claim will re-ship
must go: the rows past a sealed `through` (`TailFollowsThrough`) and, for a claim
that carries no tail at all (every `through` of its marker is 0), the rows of
the epochs below the ones its marker names, whose own claim never landed its
marker (`locks-unlinked-delegated-dcrash-pause` seeds 651, 3994, 5767). Every
replica drops them where it applies the marker (`member_rules_tx`); the
claimant, which never applies its own marker, runs the same rules at its gate,
in the re-ship's transaction (`StrandArgs::marker`). Before, those copies stayed
for good (a silent leak without the holds) and their holds failed reads of their
keys at the bound.

The rule is a stored fact, not only a segment-time rule: a marker with no tail
raises `local["member_settled_below"]` to the lowest epoch it names
(`note_log_tail_tx`), and a copy whose identity epoch is below it (and that no
marker named with a `through`) is settled wherever this replica meets it
(`log_settled_tx`): a namespace rebuilt from a log that carries the marker
adopts the fact (`adopt_log_tail_facts_tx`), so the rebuild's own strand keeps
no older copy and no hold (`locks-unlinked-delegated-dcrash-pause` seed 558's
rebuild lane). An acknowledged row the rule drops is counted
`read_holds_abandoned` and warned of: it only happens after a lossy claim.
The claimant's marker is persisted next to its orphan proof before it ships and
its gate strand uses that, not a recomputation. The model's `marker_keeps`
(`crates/model/src/backup.rs`) has the rule, and `tests/marker_parity.rs`
compares it with the product's on the marker cases.

The lazy reap of holds whose rid is completed never takes a hold whose
transaction has not committed (the strand that indexes the hold removes the
`completed` row in the same transaction, and a reader's snapshot still has it),
and re-checks the row inside its write transaction.

`copy_file_range` waits on its source's hold (it writes what a read of the
source answers as a new acknowledged write, so a stale read would be durable),
on the pool thread the copy runs on.

*Not covered*: a `read` on a file handle opened before a
deposition does not consult the holds (a read runs on an io_uring ring thread,
which must not wait): close-to-open holds (the open is the check), but
read-your-writes through an fd that stays open across a deposition does not,
for a rolled-back write manifest. Records without keys (`Snap*`, `SetQuota`)
are read through synthetic paths and `statfs`, which do not wait.

**Rejected**: serving stale at the bound (the old cap); forwarding the read to
the root (no data-carrying read RPC exists, and the root lacks a delegate's row
until the delegate re-streams it); blocking until released (a leak would be a
silent hang).

**May revert**: no.

See: `crates/meta/src/store/member.rs` (`hold_row_tx`, `release_*_tx`),
`crates/meta/src/session.rs` (the hold phase of `SessionState::wait_with_holds`),
`crates/authority/src/deadlines.rs` (`read_hold_span`, D16).

## ADR-58: Every unsettled EIO ends a settle window, and a settle's refusal waits for nothing

**Status**: decided by the maintainer on 2026-11-11 (plan 46 M1.4 exit: the
"root/job" and "takeover gate+job" classes of I4's unsettled `EIO`). Complements
[ADR-49](#adr-49-a-late-landing-is-bounded-by-what-the-executor-itself-can-see).

**Context**: the simulation reported unsettled `EIO`s told with a sequencer
reachable, labelled "root/job" or "takeover gate+job". The labels were
misleading: the classifier ORed the core's busy bits over the whole reachable
run, and a writing root almost always had a job in its slot at some moment. No
settle in the sample waited for the job slot or a busy core. Three mechanisms
caused them: (M1) the op's own row sat in the root's journal held behind a
chunk that exists nowhere (plan 30 section M4), where no sequencer can answer
the rid until the operator's `repair drop-held`; (M2) the settle's own
`Refused { rid, ABANDONED }` row was held behind the same chunk, because a
journaled refusal records the keys of the op it refused as observed keys and
the ship plan holds a transaction whose observed keys meet a held one; (M3) an
op already sent reached the lease path in an epoch that refuses writes
(frozen, or carrier-less), and `refuse_on_lease_path` told the unsettled `EIO`
at once with no settle, so the classifier's window reached back into the time
before the outage.

**Decision**:

- **C1, a settle's refusal observes nothing.** A refusal with
  `ABANDONED_CODE` ("this op did not happen") is journaled with no observed
  keys, at the root (`settle_refusal`) and in the inbox settle. It writes no
  namespace key and was evaluated against no state, so shipping it ahead of
  any transaction commutes; the reason errno refusals observe keys (the log's
  own prefix must explain the refusal) does not apply. It is journaled only
  when the dedup found no outcome for the rid, so the journal holds no row of
  the rid that a drop could roll back. A dropped-code settle refusal keeps its
  observed keys (conservative). The inbox settle's `InboxAck` is a
  max-watermark and can now ship ahead of an earlier, held inbox-drained row;
  that was already possible for any refusal or row on untainted keys, and the
  watermark's ordering is unaffected.
- **C2, no unsettled `EIO` without a settle window.** A sent op that settles
  and finds its node's epoch refusing writes starts its settle
  (`client_deadline`) instead of being told in doubt at once. A settle that
  comes back to the lease path of such an epoch waits in `Backoff`
  (`recall_hold_ms`, at least 50 ms) and is routed again; the deadline then
  tells the unsettled `EIO` after its window. `settle_route` sends the settle
  to the epoch's hold owner (the carrier) when this node reaches it. Never-sent ops keep `EROFS`; replays and
  best-effort ops are unchanged. The settle of this path is bounded at one
  settle window from the freeze (`SettleUntil::Window`: 30 s at the defaults,
  3 s in the sim), not at the client's deadline (twice the lease TTL after the
  submission, 120 s at the defaults, which an ordinary settle runs to): in a
  frozen or carrier-less epoch the in-doubt answer for an op in flight comes
  one settle window later (maintainer decision Q2). A window shorter than the
  epoch leaves an isolated requester's `EIO`, which the classifier allows as
  before.
- **C2 follow-up, a settle with no holder to ask asks the reachable nodes
  inside its window** (Q2's bound kept; the rule found by the re-review of the
  first round). A settle of this node's own op in an epoch that refuses
  writes used to send itself to the epoch's carrier only, and with none only
  backed off until the window ended; a requester that could not read the lease
  (its S3 cut) never learned who the sequencer was (flex 736). Now every
  `ForwardBackoff` tick (`recall_hold_ms`, at least 50 ms) sends the settle to
  one *main* candidate (`settle_ask_peers`): the node that last answered it
  `Held`, else the carrier, else the cached holder, on every tick; and, beside
  it, one *probe* (`settle_probe`) to the next other roster peer `reaches`
  says is up, each once before any is probed again. With no main candidate
  the peers take the ticks in turn. A probe's reply stands for the forward
  unless it is `NotHolder { 0 }` or `Busy`; `NotHolder { h }` redirects to
  `h` (the redirect budget, the attempts and the fence bounces are per
  candidate, so a dead one does not use up the retries the holder's forwards
  get once the epoch ends). A probe no answer reaches within a forward
  timeout marks its peer dead for the rest of the window. A settle with no
  cached holder on the lease path (the acquire retry of a node whose lease
  reads fail) asks a peer in place of the route on every other retry, the
  same way. The deadline stays `SettleUntil::Window`, plus one grace of a
  forward timeout (`settle_forward_graces`) for a second deadline that finds a
  forward in flight, or finds the settle idle in its backoff after the epoch
  that refused writes ended (it is sent at once). **Bound**: a settle no node
  answers ends at the window plus one forward timeout (30.5 s at the defaults,
  3.5 s in the sim;
  `a_frozen_settle_nobody_answers_ends_by_the_window_and_a_forward_timeout`);
  one a live sequencer answers `Held` with an outwait ends at
  `Deadlines::settle_cap_span` (69.5 s at the defaults), the bound every
  settle already has; never twice the lease TTL. Latency of the answers of
  such settles (`Stats::settle_frozen_answer_ms`, from the first ask, seeds
  0..1999 of the four flex configurations): p50 2.0 to 2.25 s, p90 3.0 to
  3.5 s, the longest past 3.75 s (a `Held` outwait, within the cap) of a 3 s
  window.
- **C3, `held-behind-lost-chunk`, an allowed class.** `MutateOutcome::Held`
  gains `lost_chunk`, set by a root whose answer waits for the durability of a
  row that the ship plan *holds* for a chunk that exists nowhere, or defers
  behind another node's pending upload whose uploader may never return
  (`Meta::rid_behind_lost_chunk`, from the last ship round, by the plan's
  blame on the remote-pending rows). A row that is merely deferred for this
  node's own upload ships by itself and does not count. A row a decided,
  unapplied drop releases is still reported behind a lost chunk, with
  `releasing`; `rid_behind_lost_chunk`, which the oracle reads, is unchanged.
  A settling requester that hears it (or that is the sequencer
  itself and finds the rid in its own plan) labels its unsettled `EIO`
  (`take_unsettled_lost_chunk`, stat `unsettled_held_lost_chunk`); the label
  is the last `Held`'s word. The oracle accepts it only against global truth,
  as for ADR-47's `HolderUnreachable`, and the verdict would have been a
  violation: the sim's chunk ledger has a chunk that exists nowhere at the
  `EIO`, and either (a) an operator's `repair drop-held` rolled the rid back at
  or after the `EIO` (a drop before it ran when a sequencer could settle the
  rid), or (b) the requester said so, some node's ship plan held the rid's
  transaction (or deferred it behind another node's pending upload) at the
  `EIO`, and the rid's outcome reached the log only after
  the first drop at or after the `EIO`, or never. A row that shipped by itself,
  before any drop, makes the label a lie. It is counted apart
  (`Report::unsettled_held_lost_chunk`), never a violation, with a ratcheting
  ceiling of its own: it does not share the old allowed classes' ceiling. The
  negative control is `AUTHORITY_SIM_LOST_CHUNK_LABEL_ALWAYS` (a requester
  labels every `Held`): with the real oracle it must not lower any violation
  count, and with `AUTHORITY_SIM_LOST_CHUNK_TRUST_LABEL` also set (an oracle
  that takes the requester's word) it does lower them: the checks above are
  what holds the line. An oracle unit test pins that a row deferred for the
  node's own upload never converts. The settle is not
  rolled back automatically (maintainer decision Q1): only the operator
  decides, since the chunk may come back.
- **C4, the classifier says what the core was busy with when it mattered.**
  `Verdict::Reachable` reports the busy bits at the reachable run's last
  instant and the OR over the run as `ever`.
- **C5, a settle held behind a lost chunk asks once more at its deadline**
  (2026-11-13). A settle whose last answer was a live root's `Held` behind a
  lost chunk (`Held::lost_chunk`, generation 0, the root still reachable)
  asks that root once more at its second deadline, unless the log already
  answers the rid, whether its next ask was due later (its backoff) or
  already in flight (that request is let go: the root answers the rid from
  its dedup), and the deadline moves one forward timeout for the answer
  (`ClientOp::final_ask`, once per settle; not capped by `settle_cap`, since
  it happens once). The operator's `drop-held` may have landed since the last
  answer: the root then answers the rid (its outcome or the settle's
  refusal) and the client hears that instead of the unsettled `EIO`. A root
  that still holds the row answers `Held` behind the lost chunk again, and
  that answer ends the settle in doubt at once, labelled (waiting out the
  moved deadline would let a drop land unasked), unless it says `releasing`. The final ask spends the
  frozen-epoch grace too, so the two do not stack. The rule keys on the
  root's own word, not on the negative control's label
  (`lost_chunk_label_always`).
  Amended (FX-3, 2026-11-27): `Held` gains `releasing`, set with `lost_chunk`
  by a root for a row that a drop decided and not yet applied releases: the
  drop names its transaction, or the row is held only through transactions it
  names (`Meta::rid_released_by_decided_drop`, from the last ship round like
  `lost_chunk`, or by a plan naming the rid now; every decided plan counts,
  its record shipped or not). `lost_chunk`, the label and the final ask's
  eligibility are unchanged. A final ask answered by a generation-0 `Held`
  that does not say `lost_chunk`, or says it with `releasing`, no longer ends
  the settle at its forward-timeout deadline: the deadline moves once, to one
  settle window after that answer, never past `settle_cap`, and the
  durability grace is spent (`durable_grace`; a C5b route has spent it
  already, so the two do not stack). Not for a settle that asked in an epoch
  refusing writes (`frozen_since`): C2's bound stands. A later `Held` behind
  the lost chunk without `releasing` (the drop was cancelled) ends the settle
  at once, labelled, as before. **Bound**: one forward timeout more for such
  a settle's unsettled `EIO` (500 ms at the defaults, 400 ms in the sim; not
  capped, once), and, when the final ask is
  answered so, at most one settle window after that answer and never past
  `settle_cap` (at most 3.4 s after the deadline in the sim, 30.5 s at the
  defaults). The worst case of any settle is unchanged. Counters
  `settle_final_asks`, `settle_final_asks_held`,
  `settle_final_asks_ended_hold`, `settle_final_asks_releasing`. Pinned by
  `flex-crash` seeds 1111, 1199, 1635
  (`fx3_settle_and_drop_held_agree_at_the_c5_boundary`; strict
  commit+identity+settle+durability) and by `flex-crash` seed 89
  (`adr58_c5_a_settle_held_behind_a_lost_chunk_asks_once_more_at_its_deadline`:
  the drop at t=23000, the deadline at t=23172 with the next ask, sent before
  the drop, in flight) and by
  `a_settle_held_behind_a_lost_chunk_asks_the_root_once_more_at_its_deadline`.
  Seeds: flex-crash 41 to 32 (89, 224, 292, 1190, 1199, 1361, 1378, 1635,
  1824 and 1907 settle; 384 now fails, an existing class, the requester
  itself the root whose own plan held the row, which this rule does not
  cover); flex, flex-tight, flex-backup and the `lost-chunk`,
  `far-root-writes*`, `sticky-handover-*` and `drop-held-chain*` labels
  unchanged.
- **C5b, the local twin of C5: a settle whose own hold ended is routed once
  more at its deadline** (2026-11-14). When the requester is itself the
  root, its own ship plan holds the row behind a lost chunk and it hears no
  `Held`. At a second deadline `rid_behind_lost_chunk` is read and
  remembered (`ClientOp::own_lost_chunk`). At a later second deadline, if
  that hold has ended (the operator's `drop-held` landed, or the chunk came
  back), the log does not answer the rid and `final_ask` is not spent, the
  settle is routed once more by `settle_route`, as at its first deadline
  (this node if it is still the root, else the holder that took over: the
  drop may have taken the lease), and the deadline moves one forward timeout
  for the answer. `final_ask` is shared with C5, so one settle gets one such
  move, and the frozen-epoch grace is spent too (no stacking; not capped by
  `settle_cap`; it requires an earlier extension of the settle, because the
  hold is read at a second deadline that did not end it). **No stacking**: a
  settle that spent the frozen-epoch grace (`forward_grace`) takes neither
  C5b nor C5 (the maintainer capped the frozen-epoch settle at one window,
  ADR-58 M3), and a C5b route spends the durability grace too
  (`durable_grace`), so the bound below holds in every order. The early
  S3-less deadline only starts a settle, never ends one, so it never takes
  C5 or C5b. The route goes out from `Backoff`, its first attempt marked
  sent, as C5's ask does. A row that is still held gets no route: it ends in
  doubt, labelled, at that deadline as before. "Hold ended" reads the held
  summary, which a `drop-held` clears whole: rows still held on other
  inodes read as not held until the next ship round re-plans them, so such
  an op may spend the extra forward timeout (the route answers it from the
  dedup, with a re-park or with `Held`; the label at its end reads the same
  summary). The route is the settle of ADR-58
  C2 again, deduplicated by rid: nothing executes that its first route would
  not, so ADR-49's late-landing rules, I1 and single apply are untouched.
  Nothing runs on the hot path. **Bound**: one forward timeout more, only
  for an op whose own hold ended (500 ms at the defaults, 400 ms in the
  sim). Counter `settle_local_final_routes`. The review had proposed a
  re-route with no added wait; in seed 384 the lease was gone by the
  deadline (released at t=23043, taken over by another node at t=23195, the
  deadline at t=23219), so the route goes to the new holder and needs the
  forward timeout for its answer. Pinned by `flex-crash` seed 384
  (`adr58_c5b_a_settle_whose_own_hold_ended_is_routed_once_more_at_its_deadline`;
  fails on the parent) and by
  `a_settle_whose_own_hold_ended_is_routed_once_more_at_its_deadline`.
  A C5b-routed settle answered `Held` behind a lost chunk ends through C5's
  branch (`final_ask` is shared) and counts in `settle_final_asks_held`.
  Seeds 0..1999: flex-crash 32 to 27 (9, 384, 485, 1079, 1247 settle, 89 still settles under C5); no
  seed fails that did not on the parent; flex, flex-tight, flex-backup, the
  `lost-chunk`, `far-root-writes*`, `far-placement-release`,
  `sticky-handover-*` and `drop-held-chain*` labels unchanged. Ceilings
  (seeds 0..99): `flex-crash` violations 1 to 0; its held-behind-lost-chunk
  ceiling (58) re-measured at 58, so it stays; no ceiling raised.

**Rejected**: rolling back the held dependents of a settled rid automatically
(it puts rollback in the settle path and pre-empts the operator); C1b, letting
`ABANDONED` refusals ship past an uncaptured held transaction (only on
evidence; none yet); shortening the carrier-less epoch's in-doubt answer to the
epoch's end (the classifier would have to treat such an epoch as isolation).

**Consequences**: latency and errno, never safety. The settle sends nothing the
rules of ADR-49 do not already cover, and executes nothing. An unsettled `EIO`
in a frozen epoch arrives up to a settle window later; a settle's refusal
behind a lost chunk is answered instead of held until the drop. Counters:
`settles_sent`, `unsettled_held_lost_chunk`, `settle_frozen_asks`,
`settle_forward_graces`, `settle_frozen_answer_ms`.

**Residuals** (seeds 0..1999, release, `+settle+oracles+unsettled`; main fails
flex 98, flex-crash 952, flex-tight 876, flex-backup 101 seeds, flex-crash
1834 and flex-tight 936 and 1079 and flex-backup 596 among them). After this
ADR: flex 20, flex-crash 73, flex-tight 98, flex-backup 55. Every one is an
unsettled `EIO` told with a sequencer reachable, except where named:

- flex: 215 490 685 736 757 821 934 974 1020 1078 1101 1278 1340 1489 1524
  1552 1754 1759 1884 1911.
- flex-crash: 124 197 201 215 225 246 253 267 353 360 384 441 472 490 501 582
  595 617 671 679 697 703 757 762 797 821 826 845 934 957 964 970 974 1017
  1020 1022 1025 1027 1075 1078 1084 1091 1101 1127 1154 1180 1229 1257 1258
  1278 1288 1313 1339 1388 1393 1402 1488 1489 1524 1555 1556 1699 1749 1754
  1776 1778 1884 1907 1911 1912 1921 1933, and 1834.
- flex-tight: 7 33 48 56 76 115 183 194 196 235 253 271 294 323 338 346 358
  383 390 414 446 449 462 464 468 474 476 522 525 594 603 615 655 675 679 689
  703 756 767 797 826 832 837 842 882 928 951 969 976 1002 1030 1049 1058 1061
  1077 1158 1180 1207 1225 1241 1264 1288 1313 1315 1352 1358 1359 1365 1429
  1503 1507 1524 1536 1557 1559 1592 1593 1614 1629 1638 1651 1654 1666 1693
  1695 1703 1707 1771 1778 1856 1860 1895 1901 1915 1933 1950, and 936 (class
  claim) and 1079 (I5), which fail on main too.
- flex-backup: 60 140 144 164 192 214 215 218 294 360 382 403 425 435 490 492
  560 576 630 719 736 753 757 821 833 882 934 947 974 997 1020 1021 1025 1246
  1289 1304 1340 1364 1373 1399 1502 1552 1559 1621 1631 1752 1759 1767 1781
  1884 1911 1924 1925 1933, and 596 (class D, `tail_done_skipped`), which
  fails on main too.

After the C2 follow-up (same sweeps; flex 20 to 7, flex-crash 73 to 56,
flex-tight 98 to 86, flex-backup 55 to 39; the guards `sticky-ttl`,
`long-delegated+unsettled`, `long-delegated-late-answers+commit` and
`delegated-root-deposed-delegate-dies` with `AUTHORITY_SIM_LEASE_READS=0:0:800:1000`
are as on main, 0, 0, 0 and 1 (seed 1678)):

- flex: 214 215 490 685 934 1340 1911.
- flex-crash: 201 215 225 246 253 267 353 360 384 441 490 501 582 595 617 679
  697 797 821 826 844 934 957 964 970 1017 1022 1027 1075 1084 1091 1127 1154
  1180 1257 1258 1278 1306 1339 1388 1393 1402 1429 1488 1489 1556 1699 1749
  1776 1778 1884 1907 1911 1912 1933, and 1834.
- flex-tight: 33 56 72 79 163 196 209 246 253 271 288 294 394 414 446 449 459
  462 464 468 525 581 655 675 679 742 745 756 782 792 797 826 832 837 912 922
  944 969 976 1002 1023 1030 1046 1049 1061 1101 1129 1157 1158 1164 1180 1225
  1253 1285 1306 1313 1335 1358 1372 1377 1380 1436 1507 1519 1614 1637 1666
  1693 1695 1730 1753 1771 1778 1802 1856 1879 1895 1915 1933 1950 1974, and
  91, 476 and 936 (class claim: an answer says group, the journal row is a
  singleton; 936 fails on main too, 476 failed an unsettled `EIO` there, 91
  passed), and 1267 (I5, see below).
- flex-backup: 60 164 192 214 218 382 403 425 435 490 492 560 576 630 719 833
  882 934 947 974 997 1021 1025 1246 1289 1340 1364 1373 1399 1502 1621 1752
  1767 1781 1911 1924 1925 1933, and 596.

The set moves with the schedule: the rule fixes 14, 20, 51 and 16 of main's
seeds and 1, 3, 39 and 0 seeds that passed on main now fail. The new ones are
all unsettled `EIO`s with a sequencer reachable for a few hundred ms of the
window (the same shape as the residuals), two class claims (91 and 476, the
shape of 936: a settle that main ended in doubt is now answered, and the
answer meets that older hole) and one I5; none is a new kind of failure. A
seed-level cause that was found and kept: a settle that main left idle in
`Backoff` or `AcquireRetry` while the epoch that refused writes ended answered,
by the lease path's deadline extension for a claim that falls due; the
follow-up's grace now sends such a settle at once, and the extension for a
claim stays as on main (widening it for settles in `Forwarded` or `Backoff` was
tried: flex-tight 98 to 113). The I5 of flex-tight 1267 is the
subscriber-stranding shape of a hold epoch (a subscriber outside the epoch
holds an acknowledged row ungated; a later epoch's marker that arrives before
the re-shipped tail strands it): a separate hole in the subscriber's side,
fixed on its own, that the schedule of this rule exposes; it is not caused by
settling. What is left is reachabilities of a few hundred ms, the lease-path
floor (`min_p2p_ms` 0 for `LeasePath`; flex-tight 196 reaches it for 190 ms),
and a root that comes up inside the last ticks.

Three causes. (1) *The window of a frozen epoch's settle* (the maintainer's
cap, M3): the `EIO` comes one settle window after the freeze, and some windows
end with the sequencer reachable for part of them, because the requester that
has no holder to ask and no S3 to read the lease from (flex 736: the epoch's
owner reachable for 2.7 s of the 3 s window, the requester routing through the
inbox) did not find it in time; the follow-up above asks the reachable nodes
and closes that shape. With the settle left to the client deadline
(twice the lease TTL) the same code fails 27 flex-crash seeds instead of 73
(201 225 353 384 441 582 595 617 697 797 957 970 1022 1075 1084 1127 1154 1257
1258 1402 1699 1749 1776 1834 1907 1912). Short reachabilities
(a lease claim done 100 to 150 ms after the requester's S3 came back, the root
reachable for a second) are most of the residuals, and flex-tight 76 (a lease
claim done 118 ms after S3 came back, in a 3 s window) is the live witness `m03_a_reachable_sequencers_requester_is_not_isolated`
pins; `sticky-leave-root-self+unsettled` 756 is another (ADR-61's root leave
exposes it: a lease claim done 110 ms after S3 came back, in a 3 s settle window, under a
suspend, a clock step and a reboot of the root). (2) *An `EIO` of a row that is not behind a lost chunk*, which the first
oracle absorbed on evidence of the whole run (a chunk lost and a drop
somewhere in it): flex-crash 201 and 353 are two (the requester said nothing,
no plan held the row at the `EIO`, no drop followed it, and the row shipped by
itself seconds later). They are violations now. (3) *Pre-existing*: flex-crash 1834, an I4 late landing
(rid 3:15 answered in doubt at tick 139, completed at segment 31), fails
identically on b4e9b722, before this ADR: it is class E of the M1.4 baseline
(an in-doubt op the operator's `drop-held` replayed after later ops), not a
consequence of C2.

**Amendment, 2026-11-13: the classifier floor** (decided by the maintainer;
I4's oracle, `crates/authority/tests/sim/reach.rs`). A sequencer counts for
I4 only if it was there for one of the product's own ask cycles. A root
reached over P2P must stay reachable for the old floor (the settle's retry
interval and a P2P round trip) plus one forward retry
(`Config::forward_backoff_ms`): 230 ms in the sim (50 + 2 × 15 + 150), 80 ms
before. A lease claim must be done with room for one lease-read retry before
the reachable run ends (the settle's retry interval and a lease read, 0
before). Both are derived from the configuration the run uses, never a
literal. A run that lasted the old floor but not the new one is
`no_sequencer_in_time` (causes "root run under one ask cycle" and "claim, no
room for a lease-read retry"), not a violation: the product could not have
asked, been answered and heard the answer inside it. The amendment relabels
only what was a violation: a run under the old floor is no run, as before,
and the reasons allowed before (a claim that cannot finish, a generation's
outwait, a dead holder's lease) rank ahead of the new causes. A delegate keeps
the old floor. No other oracle changes.

The ratchet (`m03_the_configurations_at_zero_violations_stay_there`) counts
the new causes in a column of their own, with no margin: flex-tight 1, the
count of seeds 0..99 measured on this commit (2 violations, 20 allowed in the
old classes, whose entry stays 18 on its margin; the violations entry goes
from 4 to 2). The live witness
`m03_a_reachable_sequencers_requester_is_not_isolated` moves from flex-tight
seed 196 (a lease claim done 190 ms after S3 came back, under the floor now) to seed 2 (root 3
reachable for the last 1.2 s of the window). Seeds 0..1999, release,
`+settle+oracles+unsettled`, against the parent: flex 3 to 3, flex-crash 43
to 41, flex-tight 85 to 62, flex-backup 10 to 10; no seed newly failing.

**Amendment, 2026-11-13: a holder whose lease is not usable is no root**
(decided by the maintainer 2026-11-14, "accept, counted": it turns violations
into allowed `EIO`s, so they have a ceiling column of their own). The
reachability history notes a holder as `Held::Lease` only while its own lease
is `usable()` at its latest step (`LeaseState::usable`: not lost, more than
the expiry margin left on its honour clock), and as `Held::LeaseLapsed`
otherwise. A lapsed holder admits nothing new by design (a forward wall step
lapses its lease, P4; a renewal late on a slow S3 leaves it inside the
margin): it answers a forward `NotHolder` or `Busy`, never from its dedup. It
still holds the lease (it re-adopts it on a restart, and the body is not
claimable before it runs out). An unsettled `EIO` that judging the lapsed
holder as a root, as before, finds reachable is `no_sequencer_in_time` with
its own cause, "holder's lease not usable", in a ratchet column of its own (no
margin: flex-tight 1, the count of seeds 0..99 measured on this commit, 0
elsewhere); every other verdict keeps its old label (a requester cut from the
lapsed holder is isolated, as before). The judgement is per step (the view the
holder published last), so a lease that lapses between steps counts as a root
until the next step: stricter than the product, never looser. Seeds (as above,
against the floor): flex-backup 10 to 2 (164, 382, 435, 560, 1502, 1621, 1781
and 1924: a holder lapsed by a forward wall step); flex, flex-crash and
flex-tight unchanged; the classifier floor's flex-tight entry goes from 1 to 0
(its one EIO was a lapsed holder's run, in the new column now).

**May revert**: no.

See: `crates/authority/src/core/holder.rs` (`settle_refusal`),
`crates/authority/src/core/inbox.rs` (the inbox settle),
`crates/authority/src/core/client.rs` (`refuse_on_lease_path`, `settle_route`,
`settle_hold_backoff`), `crates/authority/src/core/readindex.rs`
(`on_held_reply_timer`), `crates/meta/src/store/held.rs`.

## ADR-59: A directory's merged attributes order nothing (part A)

**Status**: decided by the maintainer on 2026-11-11 (parent-directory key
tainting; the `flex-crash+durability` seeds 26, 283, 860, 1258 and 1751).
Refines the ship rule of plan 30 M4. Part A is the ship rule and the drop's
dependency walk; part B (below) is the drop that redoes in place what does not
need the lost content.

**Context**: in those seeds Group-acknowledged namespace rows sat in the
holder's journal, held behind a seed (a `WriteManifest` naming a chunk whose
uploader was lost for good). `repair drop-held` rolled them back and replayed
them by rid; after a takeover some landed later and some were refused (an
`unlink` answered `ENOENT` after it was acknowledged). An acknowledged effect
was lost to an operator command. The false dependency entered through three
key sources, not one: the planner's `named.shared` (`inode(P)` of every
create, unlink, link and rename parent), and the captured before-images of
`inode(P)` and of `P`'s own name in its parent, which every directory carries
as an attribute copy and `put_inode_record` rewrites. One held transaction in
a directory held every later one in it, and the drop rolled all of them back.

**Decision (part A)**:

- **A key is written exclusively or by a merge.** A directory's `mtime`/`ctime`
  (`max`), `nlink` (`+=`) and the copy of them its name carries change by the
  commutative M12 merge whenever a child comes, goes or moves. The capture
  records, per key and transaction, whether every write of it was such a
  merge (`spec::MergeEntry`). `held::conflicts(access, taint)` is the one rule:
  two accesses of a key conflict unless neither is exclusive. The planner,
  the blame walk, the drop's dependency walk and the property test's model
  all call it. A create, unlink, link or rename of another name ships past
  a held operation in the same directory; an explicit `utimes`, `chmod`,
  `rmdir` or rename of the directory itself, and an operation on the same
  name, still wait. A refusal's observation of a merged directory orders
  nothing. No journaled answer and no record's effect is a function of a
  directory's times or link count (audit in the capture commit).
- **The publisher applies the shipped merge.** A transaction that merged a key
  a held one also merged is a `Foreign` row the substitution can no longer
  skip: the view applies its merge to the held row's before-image
  (`LogPrefixView::merge_shipped`), so the publish stays the log prefix
  instead of deferring for as long as anything in the directory is held. A
  shipped row the view cannot place (it wrote or merged a key an older
  outstanding row wrote exclusively) is a planner violation: counted
  (`Meta::publish_unplaced`), logged, a `debug_assert!`, and the publish
  defers.
- **The drop follows the rule.** `repair drop-held` walks the seeds and the
  held transactions that depend on them by the same rule, so a sibling that
  only merges the directory is no longer reached by it. Of what depends on
  the seeds by key, part B rolls back only what needs the lost content and
  redoes the rest in place (a rename, chmod or unlink of the damaged file, a
  create of a name it vacated). Only the node whose rows reach the log by
  right decides a drop of them (part B, D1); any other node's command is
  refused.

**Part B: a drop's partial rollback is a decision the log makes.** A first
implementation of the redo (the drop undoes only what needs the lost content
and redoes the rest in place) did not converge in the simulation: it made the
drop one local transaction, and every other copy of the dropper's state (the
members' copies of the rolled-back rows, the successor's re-ship gate, the
dropper's own sealed tail, a parked answer's snapshot, the kept merge's gap
rule) learned of it by its own rule, later, and some never. Those failures
(`drop-held-chain-backed` seeds 1714 and 1529, `flex-backup+durability` 1818)
are one class: what a partial rollback leaves behind on other nodes and in
parked state. Part B inverts the structure: **the drop decides nothing locally;
it journals one decision record, and every effect, the dropper's own included,
is the consequence of that record being in the log.**

- **D1, the decision is in the log.** `LogRecord::DropHeld { ino, chunks,
  rolled_back: [((epoch, jseq), rid)] }` (it replaces `RolledBack`) is an
  archive-class record with no keys: it ships in the next segment ahead of
  everything the seed holds, and its transaction changes no other state.
  **A named row is held until the apply.** Every row the record names is a
  held, unshipped row at the decision, and stays held in the dropper's journal
  until the apply strands it: the ship plan holds (never skips, which would
  break the order of the rows behind it) a transaction the pending plan names or
  whose identity the log retired, whatever else would release it, and the apply
  strands by journal row anything of the record it still finds.
  **Who decides (widened by the maintainer, 2026-11-13).** The node whose rows
  reach the log by right journals the record: the lease holder for root rows;
  the holder of a delegation stream's grant for that stream's rows, a deposed
  root's own sticky stream included (`far-placement+lost-chunk` 326: the
  deposed root kept its stream with the seed in it, and no node could decide),
  and a restart's remnant whose release row is still to ship, `rebooted` or
  not, and with no `lost_from` (`far-root-writes+lost-chunk-late` 996: its
  stream is the only path the rows and the release reach the log). A remnant
  marked `rebooted` may decide because the held row and every row after it
  never left its journal (the stream ships in order and stops at the held
  row, a remnant has no backup), so no copy at the record's index exists
  elsewhere to be overwritten; that holds for rows behind a hold only.
  Other stopped streams (a live holder's whole release, a lapsed or
  backup-sealed one, a gate-ended one) do not qualify.
  A stream holder's record is the stream's own row at the seed's index (the
  lowest rolled-back one), with `fills` for the stream's other rolled-back
  positions, and its identities are the stream positions
  `(deleg_epoch(gen), idx)` its copies are kept by. It reaches the log as the
  stream's rows do (the root appends it and counts its fills), and is fenced
  as they are: until the apply the stream sends none of the rows it names and
  nothing above it, a release of the stream waits for the apply, and a
  generation that ends without the record (its row stranded unshipped)
  cancels the drop. The holder applies it when the root's segment carrying it
  acknowledges its row (never the seed's, which shares the position), and
  journals the seeds' refusals as rows of its stream. The record and those
  refusals carry the stream's configuration (the archive's class at the
  generation's `DelegateNodeGroup` version), never the lease's, which a deposed
  holder no longer has (`far-root-writes-paused+lost-chunk` 435). The holder
  also decides `--remote` for its stream's rows: a delegate's row deferred on
  a chunk another node forwarded as pending and lost (`far-root-writes+lost-chunk`
  1051: only the sequencer could run the remote form, and the row waited for
  good). The sequencer's `--remote` is refused for a deferred row of a live
  stream it appended ("run it on that stream's holder"), so the two never both
  decide one inode's drop. (With no group, an ordinary stream row is `Lone`
  and the drop's rows `group(0, Archive)`: the drop takes effect from the log,
  D4.)
- **D2, retired idents never land.** A replica that applies it from the log
  (or ships it) records the identities as retired, holes its member and backup
  copies and strands what it was streamed of them. The takeover's re-ship gate
  skips a retired identity (`tail_retired`) and a `DropHeld` the log lacks
  (`tail_drop_fenced`: its dropper lost the lease before deciding, the drop
  never happened); any outcome of a rid, a refusal included, is done.
  **A retired copy is a hole wherever it is served**: the kept merge pushes a
  retired copy among the copies as the record-less span it covers (a member
  that applied the record serves it so), so its sources do not disagree about
  it and the rows above it are not past a gap; the backup tail keeps one hole
  per span, never shrinking a wider one a resend repeats.
- **D3, an answer is what the store says at its release.** A parked answer
  (`Reply`, `Finish`) is released from the rid's outcome read at that
  moment: `Executed` as it was parked releases as is, `Refused` releases the
  refusal, no outcome aborts. The apply settles every park of a rid it refused.
  **An answer a decided drop names waits for the apply or the fence**
  (`drop-held-chain-backed+commit` seeds 4, 7, 16 and 31, I1). The group holds
  a held row, so its acknowledgement can cover the row of a rid that a drop
  decided and has not yet applied. One `complete_ready` pass released such a
  `Finish` as `Ok` (`Group`), and the `DropApply` later in the same pass
  refused the rid: the client heard `Ok` while the log said `EIO`. The rule:
  no answer of a rid a pending plan names leaves this node. The plan names
  the rids it rolls back (`DropPlan::rids`: the record's `rolled_back` rids
  and those of every walked row it rolls back, extended by a follow-up), the
  queued replays it refuses and the rows it redoes in place
  (`redone_rids`); `Meta::drop_plan_names_rid` asks, failing closed (a plan
  it cannot read names every rid), and costs one atomic load on a node with
  no plan. **It is enforced at the emission gate** (`Core::emission_hold_of`,
  `EmissionHold::DropPlan`, where every `MutateReply` and every own client's
  answer leaves): the answer is parked, counted
  (`answers_held_drop_plan`), and its release asks again. The paths that
  decide early ask the same rule: `Core::completed_row_settled` (the
  release, `park_released`; the awaiting-log, reroute and inbox answers; a
  non-holder's `settled_outcome`) and the top of `Core::answer_need_of` (the
  in-doubt retries and the deadline, whatever branch the row's rule takes).
  Ordering the pass is not enough, because the acknowledgement can arrive
  passes before the record is archived. The apply refuses the rid and
  settles the park. The fence cancels the plan, the row stands, and the
  answer leaves by its own rule, so a held answer still settles (I4). An
  apply that fails (a store error) keeps the plan and the answers it holds
  (in doubt, never `Ok`), is counted (`drop_apply_errors`) and retried.
- **D4, local state follows the log.** The dropper strands the seed, redoes
  the rest, refuses the queued seeds and removes the pending rows only when
  it applies its own record from the log (the archive covers it). A dropper
  deposed before the record left has a journal that differs from the members'
  copies by the unshipped record alone, and its drop is cancelled; one deposed
  with the record's segment out keeps the drop and, if the segment lands,
  applies it from the log like every replica, journaling no refusal.
- **Drop contiguity (follow-up, the maintainer's option (a)).** A drop can roll
  back rows of a delegation stream (the root's own sticky stream: the seed's
  index, and the indices of the rows that read its bytes) and keep the later
  rows of that stream (redone in place, or independent). They then landed past
  a hole in the log's stream (`stream_log_contiguous`), and a successor's cursor
  waits at the hole for good: a deposed root's stream sends from an index that
  is gone. The record fills each rolled-back index:
  `DropHeld { .., fills: [(gen, idx)] }` is the log's no-op row at every stream
  position of a transaction it rolls back, a log fact like the rest of the
  record. Every reader of a stream's position in the log counts a fill (the
  persisted log index, `deleg_fill:` keys; the session's stream; the sim
  oracle), each **at its place in the stream's order**: once the stream reaches
  the index below it, since a row the drop redid below a fill lands after the
  record (seeds 956, 1005). Every reader that lowers a stream index (a strand
  of a row that leaves the journal unshipped) lowers it only to below the
  first position the log does not carry, so a fill is never taken back; the
  root's cursor of a delegate's stream passes fills; and a fill is the retire
  key of a delegate's own outstanding row at its position (stranded quietly:
  the root's queue owns the replay or the refusal). **A handover opens a new
  generation** (step 8): another node never continues a generation, since its
  old holder may hold a drop record the root has not appended, or rows below
  a fill, and only the old holder numbers its positions. Rejected: (b) rolling back the whole tail of
  the stream past the first rolled-back index, which rolls back acknowledged
  rows that do not need the lost bytes (I5).
- **What the record names, the apply refuses, and no more.** A replay of the
  damaged manifest that an earlier deposition queued here (the root's own,
  `gen` 0) is named by the decision's record by its rid (`queued`: no
  transaction, nothing retires), and only
  the named entries are refused at the apply. A drop with no journaled seed
  that refuses such an entry now journals a record and waits for the log like
  any other (D1; before, it refused and listed the rid with no record: seed
  1051's shape). A queued replay the drop leaves alone (a delegate's shadow,
  `gen` other than 0, or an entry queued after the decision) is counted
  (`queued_kept`) and warned of, and keeps the chunk's pending row and poison
  mark as an op in flight does, so the row it lands as is held at once.

A drop that is decided in the log whose dropper dies before applying it is
accepted (the maintainer, 2026-11-12): no successor completes it. Counted
(`drop_decided_unapplied`, derived from the log: the rids its `DropHeld` records
name that it ends with neither a `Refused` nor a `Completed` of) and documented
in the Consequences. A redone row
that does not apply as it ran at the apply (expected never) is rolled back by
a follow-up `DropHeld` (`drop_follow_ups`). The dropper's lease margin, the
`kept_diverged` special case and the escalation loop of the first
implementation are gone: D4 makes them unnecessary.

**Consequences**: the sim's real-time and session-order checks keep the log as
the witness: a tenure's rows are taken in the order it journaled them only
where nothing but that tenure's rows lies between them (`witness_order`),
because two names of one directory now ship out of journal order around a
held transaction. A transaction a takeover re-shipped from its predecessor's
tail was held by two tenures, the one that first journaled it (its `TailOf`
identity) and the one whose journal numbers it, and by the tenures in
between; it may precede the rows of those, not of a third. For a tenure in
between the oracle assumes what ADR-51's gate does and the log cannot verify:
the tenure adopted the row at its gate, before it served a row of its own, so
the row numbers below every row of that tenure; a tenure that did not have the
row served without it, and a conflicting row of it then fails the check (an
acknowledged effect invisible to it). The completion-only row's observed keys
stay exclusive (judgment (a)): a no-op completion is ordered as a write of what
it observed because the session-order check keeps a client's program order
across it (`flex+links` seeds 191 and 335 need a create invoked after a no-op
rename returned to stay behind it), not because anything depends on its state;
it is no counter-example to the matrix. A drop's acknowledged rolled-back op is
excused by the sim only if the drop attributed it to the damaged inode.
`Meta::set_parent_taint_conservative` (the sim's `+parent-taint-conservative`)
restores the previous classification and drop; the five seeds above must fail
with it and pass without. Kept rows (ADR-51): rows now ship ahead of an
unshipped one in the same directory more often, so the log has seqs above an
unshipped one; the kept merge dedups by `TailOf` identity and `row_in_log`
already, as it does for rows of different directories, and a session that
shipped a row ahead of a held one keeps it in the log across the epoch change
(`SessionState::closed`). A member that keeps an epoch owner's held seed has
the takeover re-ship it, and the rows behind it, once each and in order. A
takeover's identity dedup (a later epoch's tail carrying the re-ship of an
earlier epoch's row) is counted apart from a done rid (`tail_dedup`,
`tail_done`). A hole (the record-less span a backup is streamed for rows the
holder shipped ahead of a held one) is retired by the marker that follows its
epoch: nothing else carries it. A resend from the first boundary (a holder
that restarted) carries as one hole rows an earlier send had as transactions;
the backup's hole supersedes the copies it spans, or its contiguous hold would
end there and a successor drop the acknowledged rows past it.

Part B's consequences. In the lost-chunk labels the failure kind of the same
seeds shifted from `quiescence` to `stream_log_contiguous` as part B and its
fixes landed: the run's quiescence check returns before the oracles, so a seed
that stopped short of quiescence never reached the stream check; the fixes that
let it quiesce exposed the hole the drop had left all along (the contiguity
follow-up above closes it). The `kept_diverged` counter of
`drop-held-chain-backed` 1529 and `metered-shared+links` 259 and 266 is benign:
at one seq of the tenure the holder's sealed tail serves a hole (rows it shipped
ahead of a held one) and the claimant's own member copy a live transaction, both
of rows the log carries; the attempt ends and the next one completes once a ship
covers the copy. With a holder that dies right after that ship nothing covers
the claimant's copy and the claim needs `--force`. A merge rule that takes two
copies of logged rows as no divergence completes such a claim at once, but in
1529 the claimant's gate then meets its own predecessor-epoch backup tail rows
the log already carries, before they are trimmed (`tail_done`): open, with the
dead-holder test, for a follow-up. The merge skips every copy the log carries, whichever it keeps,
so nothing is re-shipped or lost; only the claim waits (pinned by
`a_hole_and_a_logged_copy_at_one_seq_only_delay_the_claim`).

A drop's effect waits for its record to be archived, one
archive round trip after an operator command, bounded by the existing
`drop_held_await`. The one residual: a dropper that dies after the record
shipped and before it applied the drop leaves no conflict copy and no
`Refused` row for the seed's rid (the lost write's surviving bytes are not
preserved as an artifact; the seed's rows are retired, so nothing lands); the
requester's retry by rid executes afresh from its own bytes, which is the better
artifact when it exists. A redone row told in doubt (a parked Archive or Group
answer whose settle window ended) lands when the operator's drop releases it,
as a queued replay lands when the drain runs it: the sim's late-landing check
exempts it past the log head at the apply (`redone_rids`; a redone row without
a rid is in `redone` only), and a client that retried under a new rid gets two
effects, as with a replay. A kept in-doubt create keeps its inode allocated
(`needs_lost_content` leaves it redone): a requester's retry under a new rid
allocates afresh. What the drop cannot avoid undoing and may have been
acknowledged (a seed's own acknowledged write; an operation that needs its
bytes) is listed (`acked_lost`), warned of per rid and counted
(`status.held.acked_lost_total`); the sim fails any acknowledged namespace op in
what a drop rolled back (`drop_rolled_back_independent_acked`, no excuse by
inode) and any acknowledged rolled-back rid the drop did not list
(`drop_acked_loss_invisible`).

**Rejected**: removing `named.shared` from the planner alone (the captured
before-images re-enter the same keys); treating a seed that changes the mode
as exclusive on it (`WriteManifest` carries no mode); shipping part B's redo
with part A (the oracle gate it needs does not converge).

**May revert**: no. `flex-crash+durability` seeds 26, 283, 860, 1258 and 1751
pin part A. Part B is pinned by `drop-held-chain-backed` seeds 1714, 1529 and
1818 and by the five seeds above under the strict gate; drop contiguity by
`far-root-writes+lost-chunk` 557 and 1005, `-paused` 464 and 1822, `-cross`
1333 and 1523 and `far-placement+lost-chunk` 96, 829, 956, 1469, 1778, 1910,
1932, 1943 and 1988 (`a_drop_fills_the_stream_indices_it_rolls_back`); a
stream holder's drop by `far-placement+lost-chunk` 326
(`a_stream_holder_drops_its_own_streams_held_rows`); D3's release rule by
`drop-held-chain-backed+commit` 4, 7, 16 and 31
(`regression_an_answer_a_decided_drop_names_waits_for_the_apply`,
`a_group_ack_does_not_release_an_answer_a_decided_drop_names`,
`a_stream_holders_plan_holds_its_clients_answer_through_the_deadline`).

See: `crates/meta/src/store/held.rs` (`conflicts`, `drop_held_knowing`),
`crates/meta/src/store/spec.rs` (`MergeEntry`, `local_before_images_from`),
[write-path hygiene](../reference/features/write-path-hygiene.md).

## ADR-60: A claim of the lease by a non-stealable holder is its release, and ends its stream after the stream's rows

**Status**: built as plan 46 M1.3 steps 12 and 6 (the spec: the 2026-11-13
remaining-steps spec, §1 and §4). The claim = release rule is the maintainer's
decision of 2026-11-06 (plan 46 M1.0 C11); this record fixes how it is
carried out in the log and adds what the idle release and the suspension
inhibitor do with ADR-55 Q5 and plan 46 §5.4.

**Context**: a sticky or designated holder that claims the root lease ends its
own generation at what it assigned, but wrote no row of its own: the log showed
a non-stealable stream ended with no release, and the sim excused it as "the
holder's own claim". The end (`DelegateNodeEnded`) is a keyless root row, so
when a row of the stream is held back from shipping (a chunk it names is lost
or pending) or the stream holds a decided drop whose record the log lacks
([ADR-59](#adr-59-a-directorys-merged-attributes-order-nothing-part-a), D1: a
generation that ends without the record cancels the drop), the end could ship
ahead of rows it covers.

**Decision**:

- The claim journals `StreamReleased { node, gen, through }` as the stream's
  next row (`Core::claim_releases`), through the same rule as every row of the
  stream; the end the root journals cuts at that row. The claim ends the
  stream; it does not convert it into a root-own stream and keep the grant
  (that would reverse C11 and ADR-55's restart rule: the root gets the subtree
  again by ADR-55 placement if it still dominates it).
- No row is journaled when the takeover gate replayed the stream's own rows by
  rid (the row would precede root rows the log lacks; counted in
  `claim_own_rows_halted_non_stealable`, which the sim fails), when the stream
  is not installed, when a release row is in the journal already, or when the
  stream cannot release by a row (a lost dependency; counted in
  `claim_release_rowless`). Rows the tenure has not committed are no reason for
  no row (`release_subtrees` goes rowless above its cap to protect a capped cut
  and the L2b seal; the claim's end caps nothing, its cut is the release row).
- **The gate-fence exemption.** A claim through a stranding takeover gate (a
  self-sealed holder re-claiming its own lease, `reappend_own_delegate_rows`)
  finds its generation marked ended at the gate and its rows re-appended as
  unshipped holder appends. The fence of `Meta::begin_local` (da4124cf, "the
  gate's ended generation executes nothing") refuses any delegate write of such
  a generation; the release row alone passes it: `Meta::delegate_release`
  journals through `PendingDelegate::set_release` and refuses every record that
  is not `StreamReleased` / `SubtreeReleased` (`MetaError::Invalid`, nothing
  written). `delegate_execute`, `delegate_refusal` and every other path stay
  fenced. Why a release-only row past the fence cannot do harm: (1) it executes
  no op, carries no rid and touches no namespace key, so nothing runs ahead of
  the gate's replay by rid, which is unchanged (exactly-once); (2) it is the
  stream's next row (`idx` assigned in `finish_local` as for any row) and the
  ship plan orders a stream's rows by index as an exclusive key (`held.rs`
  `Walk::step`), so it ships only after every lower row, held rows included,
  and no later row of any stream is shipped ahead of a held one because of it;
  (3) the end's cut is that row, which the log reaches when the held rows ship
  or a `DropHeld` fills them (causal cut and acked-at-or-below-cut unchanged);
  (4) it hands no lock or grant to a third node: the claimant is root and
  holder, and the stream is `stopped` from the row on. Without it the claim's
  end was rowless (seed 226 of `far-root-writes+lost-chunk-late`). The
  exemption is in the type: `set_release` checks the records and the flag is
  private. A routing note for (1): the row's local apply drops `by_dir` for the
  claimant's own stream, so routing changes at the journal, not at the log. A
  release row the log does not carry yet when the next takeover gate strands
  (the claimant died inside its wait) goes back verbatim with the other own
  rows (`reappend_own_rows_tx`: it has no rid, so it is not halted for want of
  an outcome). `Meta::delegate_release`'s other caller, `release_subtrees`,
  never reaches the exemption on a gate-ended generation: `stopped` is set from
  `deleg_ended_at_gate` both at the strand event and at install, and a stopped
  stream is released rowless there.
- The end waits (`Core::claim_end`, re-checked on every event and on the
  holder's release timer) while the stream holds a pending drop or one of its
  rows is held back from shipping (`journal_held_back`), at most
  `drop_held_await`. When the bound runs out the end proceeds as before and
  `claim_end_unordered` counts it: a lost chunk's row that nothing resolves is
  an operator's `repair drop-held`, not a reason to keep the subtree blocked.
- From its release row on the claimed stream is stopped (the holder executes
  nothing in it, its parked ops go back to the ordinary route), and the
  placement does not grow it: `delegate_dir` refuses to grow the root's own
  stream while it is released, stopped, partially released (transient) or its
  claim's end waits (`far-placement-release` seeds 200 and 975 were ops held for
  good in a grown, stopped stream; DESIGN rule 5). A ship plan that cannot be
  read is a wait. The wait that runs out ahead of held-back rows is counted
  (`claim_end_rows_outrun`; sound: the cut is bookkeeping, the release row
  cannot overtake a held row of its stream, and main ends there too); one that
  runs out ahead of a pending drop is a sim violation (ADR-59 D1 would cancel
  the drop). No knob skips the wait, so the sim has no negative control for it.
- The sim no longer excuses an end by the holder's claim
  (`sticky_ends_only_by_holder_or_operator`); the knob `claim_ends_silently` is
  the old behaviour as a negative control.
- A claimed stream's end that runs out leaves the holder state until its
  release row ships: the end of the wait journals the end, and the state stays
  while the row is in the journal and not in the log (ADR-55, restart and
  claim; `Core::release_row_unshipped`). The bound itself is unchanged.
- **The idle release** lives in the core (`Core::idle_release_progress`), not
  an engine module: the engine has no idle state the core lacks. A held sticky
  subtree whose holder's own ops have not touched it for
  `CONSTELLATION_STICKY_IDLE_RELEASE_MS` (60 s, `0` disables) is released by the
  holder's own command, with step 5's drain and row; the idle test is ADR-56's
  H-I5 (no parked own op, none the fast path admitted, the time counted from the
  last own op; a subtree never touched starts its clock at the first look; reads
  are no activity). It covers the root's own streams (ADR-55 Q5, "until they go
  idle"). The oracle is unchanged: the release is the holder's.
- **The suspension inhibitor**: the Linux node takes a logind delay inhibitor
  when a system bus answers and holds it until every lifecycle subscriber
  reports the `Suspending` it was given applied (`LifecycleSource::applied`),
  within the delay logind allows.
- `constellation release [FS] [--dirs ..] [--wait]` (`sticky.release`) is the
  operator's form; `--wait` returns once the root's acknowledgement covers the
  row, and fails with the reason ("drop pending" among them) at the core's
  bound.

**Rejected**: converting a claimant's far sticky stream into a root-own stream
and keeping the grant; an engine `sticky.rs` with its own idle tracker (a second
idle rule, a second drain); folding an abandon into the leave of a dead sticky
holder (step 14: the refusal names `repair abandon`).

**May revert**: the wait bound can shrink to zero (the end then proceeds at
once, as before), and the idle release is off with `CONSTELLATION_STICKY_IDLE_RELEASE_MS=0`.

See: `crates/authority/src/core/delegate.rs` (`claim_releases`, `claim_end`,
`idle_release_progress`), `crates/platform/src/linux_logind.rs`,
`crates/cli/src/main.rs` (`release_command`),
[delegations](../reference/features/delegations.md).

## ADR-61: A node leaves the roster only after the log has ended every grant it holds

**Status**: built as plan 46 M1.3 step 14 (the spec: the 2026-11-13
remaining-steps spec, §2). "Leave ends grants first" is the maintainer's
decision of 2026-11-06 (plan 46 M1.0 review, SHOULD-2); M1.2 step 11 built it
for placed grants and this record extends it to the non-stealable kinds and
fixes where it was short.

**Context**: the roster-only singleton test ([ADR-50](#adr-50-a-root-answers-alone-only-when-one-roster-object-lists-no-write-eligible-peer))
counts a generation of another node that has not ended
(`Core::singleton_now`), whatever the roster says (since ADR-50 and plan 46
M1.3 step 14, a node off the roster is still counted while the log lists a live
generation of it). What the invariant protects is the subtree that a live
generation of a node that is gone keeps: a sticky or designated stream has no
expiry and is no one's to steal, so the subtree is unavailable until `repair
abandon --node N --force`, and the root stays non-singleton for good. It is
also the guard should that count ever be narrowed to the roster. The model's
property is `no_live_grant_off_roster` (`Leave` is enabled only once the root's
`DelegateNodeEnded` shows).

**Decision**:

- **A holder's own leave** (`Control::ReleaseGrants`) releases every stream and
  is answered when the root has acknowledged the release row **and the log has
  ended the stream** (its table keeps a released stream, with no subtree, until
  the root's `DelegateNodeEnded` reaches it). Answering at the acknowledgement
  left the root's generation live for the readers' recall or the root's journal
  after the node was retired (sim `sticky-leave` seed 71, the first run of the
  new oracle on main).
- **The root acknowledges a leaving node's note only when it lists no live
  generation of the node**, and recalls the ones it lists (`RecallCause::Leave`;
  the node releases a stream it never installed by a rowless release, the root
  ends it). A grant journaled before the root had the note reaches the node's
  table after the node answered its leave, so the node would be retired with a
  live grant (`sticky-leave` with the idle release on, an operator's regrant
  racing the leave, seeds 209 and 292 of the first run); the node sends the note
  again until it is acknowledged.
- The recall on a leave note has its own cause, `RecallCause::LeaveNote`, and
  counter (`deleg_leave_note_recalls`): a delayed note of a leave that was
  aborted reaches the root too and recalls what the node installed; it is
  neither an operator's act nor another cause.
- **An admin leave** (`Control::EndGrantsOf`) of a node holding a non-stealable
  grant it has not been heard on within `abandon_heard_window` is refused at
  once: `node N holds a sticky grant on <dirs>; run repair abandon --node N
  first`. A sticky or designated generation has no expiry (`arm_gen_expiry`
  arms none), so waiting would end at the leave's deadline with "run the leave
  again". A holder heard lately may be alive: it is recalled, and releases. The
  leave does not fold an abandon into itself (the abandon's `--force` is the
  operator's word that the node is down). A leave that runs out of time with a
  non-stealable stream of the node still live says the same.
- **A dead root** (the lease holder as this node read it) is never retired by a
  node that is not the root. Since ADR-55 a root holds its own sticky streams,
  a dead root's stay live in the log, and a follower's table can be behind it
  (a paused follower answered "holds no delegation of its own" and retired a
  root that held one). The follower refuses (naming the abandon when its table
  lists a sticky stream of the root, else saying no node has taken over, and
  that a released lease is taken by a write on any node); the
  operator runs the leave on the root that takes over, whose generations are
  the log's, and again if it is refused. The sim's `sticky-leave-root`
  asks any node when none holds the lease. When the dead root carries a
  frozen continuation epoch (ADR-22) no node can take over, because the
  members publish no promise while it is open. A member of that epoch then
  fences the root with `leave --node-id`: its leases are fenced (no
  tombstone), the member leaves the epoch, and the leave answers that the
  node is fenced and not retired yet. The operator retires it on the root
  that takes over, as above. Consequence: two commands, and the node stays
  on the roster, fenced, until the second. The core is unchanged.
- The recall an admin leave starts is `RecallCause::Leave`, an operator's action
  of the standing of `undelegate`: `sticky_ends_only_by_holder_or_operator`
  allows it (the one oracle relaxation of the step).
- `LeaveError::LiveDesignation` is `LeaveError::LiveGrant { node_id, kind,
  dirs }`. The core's refusal of a sticky grant reaches the operator as its own
  text.
- **A self-leave under a pending drop can abort at its deadline.** A pending
  drop holds every release of its stream until its record is in the log
  ([ADR-59](#adr-59-a-directorys-merged-attributes-order-nothing-part-a) part
  B), so the holder's release, and with it the leave, waits; at `leave_wait`
  the leave aborts (`leave_self_abort`), the node takes grants again and tells
  the root. That is the intended behaviour: load may cost a leave its
  latency, never integrity. The operator runs the leave again.
- **The leave is a log row** (`NodeLeaving`, WP6.3). A root marks a leaving
  node by journaling it and acknowledges the note only once the row is
  durable; every un-mark (the node's take-back, the lapse, the node's return
  under a new incarnation, an operator's failed leave, a root's own aborted
  leave) is a `leaving: false` row; every root, a successor included, refuses grants to a node the
  row lists. A holder with no root to tell takes a released lease itself
  (never a live one, never in an epoch) and answers as root once its own row is
  durable. Why a row: a mark in a root's memory dies with its tenure. A root
  acknowledged a leave note from memory, idled the lease away, and the
  successor (the sim's sticky idle driver, production placement) granted the
  node a sticky subtree that the node was retired with: `no_live_grant_off_roster`
  on `sticky-s4-leave` (15 of 2,000 seeds with the idle release on) and
  `sticky-leave` (1). No acknowledged write was lost and two holders never
  existed (a leaving node installs no grant); the cost is availability of the
  subtree and the root's singleton count, an integrity-latent defect. Only the
  node's own take-back ends the request it is for (it writes `false(R)` with
  the request itself and raises the take-back floor, so a delayed note of `R` is
  stale for good). The lapse and the incarnation return are not the node's
  word: they raise nothing and write a `false` row below every request the leave
  can still send (the lapse: the node's own take-back floor, 0 if none, capped
  below the mark's request, which is the highest seen and may be a release
  note's, above the note's own). The incarnation return is the other kind: it
  ends the leave of a dead incarnation, and writes `false(mark.req)` itself,
  so a delayed note of that incarnation stays stale and marks nothing, while
  every request of the new incarnation is above it. The lapse writes below
  every request because the leaving node sends the same
  request with every note, and a note found stale marks nothing, so the node
  would stay un-marked for the rest of its leave while counting it told (the sim's retire delay is shorter than the lapse and does
  not see it; `AUTHORITY_SIM_LEAVE_SUSPEND_MS` does). A node's own row, as a
  root running its own leave, carries an `op_id()` like a note, never the
  driver's control id (those start at `1 << 48`, above every request of an
  incarnation: a row taken back at one made every later note of the node
  stale on every other root). A leaving node forgets that its leave is told
  when its own lag is seen, so it counts it told again only on the ack of a
  root that has the mark durable; the note it sends again carries a new
  request, so an ack of the old note queued before the node was suspended
  matches nothing. The node's own note that came under an
  operator's mark is kept, and the mark falls back to it when the operator's
  leave fails. A root's abort whose take-back row did not journal keeps it
  and journals it again at its next look. The lapse reads the log's rows for a
  sender it has no mark of at most once per resend interval. A note that marks nothing
  is refused, not acknowledged, and the lapse clocks restart when the root's own
  lag ends or it is usable again: its deaf time is not the leaver's silence. An
  incarnation return un-marks only a mark or row of an earlier incarnation. The
  lapse of a mark is a message: a node heard, with no leaving note, a whole
  `leave_note_lapse` window after its last note (or after the tenure first saw
  its row) is not leaving and its row is taken back. A suspended node's
  self-leave, or one during a continuation epoch, takes no lease: it fails at
  its deadline with "run the leave again". The `NodeLeaving { true }` row of a
  node that retired stays in the log for good. The sim's knob
  `AUTHORITY_SIM_RETIRE_DELAY_MS` keeps the node up after its leave, so a
  successor can grant in the window the row closes; the pin
  `a_delayed_retirement_does_not_outlive_a_successors_grant` fails without it.
  This supersedes the "lease released: answered without a root" shortcut of
  plan 46 M1.2's harness triage (see PROGRESS.md).
- **The sim** drives leaves (`FaultKind::LeaveNode`; configurations
  `sticky-leave`, `sticky-leave-admin`, `sticky-leave-root`,
  `sticky-leave-root-self`: a root's own leave while it holds its own sticky
  stream) and judges
  `no_live_grant_off_roster` at each retirement against the root's generations
  and at the end of the run against the generations the root lists (as the singleton test counts them, empty streams included); the knob `leave_keeps_grants`
  (`AUTHORITY_SIM_LEAVE_KEEPS_GRANTS=1`) retires without ending grants and must
  fail it. The harness scenario is `sticky-leave`.

The sim dates the abandon the leave driver runs (as `AbandonNode` does), and
its end-of-run allowance for acknowledged rids the log never completed is
tightened for every abandon configuration. A rid is excused only when its
judged answer is `Final` (the holder's own disk) or `Group`, for a row
`(g, idx)` of a generation the log shows `GroupAbandoned`, with `idx` above
the cut of its `DelegateNodeEnded`; and, for `Group`, only when the operator's
abandon found every node of the group (the delegate, or a delegate whose
generation is stopped, and each strict member the root listed) gone. The
delegations reference says it: "every row the delegate answered through the
group and the root never appended is lost" and "rows only that group held are
lost". The group is read at the abandon, from the root's current listing, not
from each row's own configuration: a deviation, sound while the operator
forces only after confirming those nodes down. The session checks (`read_your_writes`, `monotonic_reads`) exempt the
same rids and no others.

One more I2 (c) allowance follows the abandon (decided by the maintainer on
2026-11-15, seed 1667 of `delegated-backup-and-delegate-die-abandon`). An op
that was still in a dead requester's S3 inbox when the abandon cut its row off
runs afterwards, by rid, as a new row of the root (origins `(0, 0)`); the log
then completes a rid whose answer named a row of the abandoned generation, and
the identity check cannot match. The `Group` answer of that abandoned row (the
rid and its origin; another answer of the same rid is not covered) is not
counted as `non_verbatim` but in `Report::i2c_abandon_rerun` (the
`SWEEP-ORACLES` and `SWEEP-ORACLE-TOTALS` lines print it as
`i2c-abandon-rerun`) when all of these hold: its answer is excused by the
abandon as above (`Group` class with every node of the group confirmed gone,
`g` abandoned, `idx` above the cut); the log completes it in a segment after
the one holding `GroupAbandoned` of `g`; that segment's origins are only
`(0, 0)`; and no client ever saw the rid return. A row at or below the cut, a
group not confirmed gone, a completion before the abandon, a delegate origin
in the completing segment and a returned rid each still count as I2 (c).

**A root's own leave** (`ReleaseGrants` on the root, holding its own sticky
stream, ADR-55; sim `sticky-leave-root-self`, 1,352 of 2,000 seeds failed
before this, 1,339 with the idle release on, most aborted at their deadline): the release row of its last own live generation
ends that generation inline, in the step of the batch that carries it, before
the root's inline acknowledgement of the batch reaches the holder side. The
holder side read its root as nobody then (`Core::holder_root` named this node
only while an own stream was live), started a new round, and dropped the
acknowledgement as stale; the release was never acknowledged and the leave
waited for it. `holder_root` names the node also while the release of one of
its own streams is unacknowledged and it holds the lease. A second cause had
the same effect: back from a suspend, the root refused its own batch for a
moment (not usable), and its own rows, the release row among them, shipped in
its segments before the batch went again; a row that left the journal is never
streamed, so the root's cursor stayed below the release row and the generation
stayed live. The root's own rows are in its journal, so its append of them is
bookkeeping: once the release row has shipped and the root is usable, it
appends them as the batch would have (`root_own_rows_caught_up`): the lock
grants the release handed back are installed again first (the root's table is
the holder's, so they are nowhere else, and the generation is inside its
window), then the cursor, the release and the end, and what a batch's append
does after (grants taken back from the handoff, answers waiting on the log,
parked executions). It waits while a row between the cursor and the release
row is still in the journal (held back from shipping). Nothing is acknowledged earlier than before: the
release still completes only once its row has shipped (`own_release_progress`),
the end cuts at the release row, which the log carries, and the leave still
waits for every own generation to end. A third: a root that held no own stream
answered its leave at once, and while it flushed the placement granted it one,
a live generation of a node retired next (seed 853). A leaving root grants
itself nothing, as no root grants a leaving node anything: no own grant, no
placement of its own, and no handover asked for itself. Main before step 14 had the same gap (the core test
`a_roots_own_leave_ends_its_own_sticky_stream_and_is_answered` fails on
afc9b5f1); it had no driver for the sim's form.

**Takeover seeding** (the supervisor's decision of 2026-11-15): a root that
has just taken over has heard nothing of the holders of the generations it
inherited, and its links' `last_seen` may not either. Read as gone, a live
sticky holder's admin leave was refused naming `repair abandon`, and an
abandon without `--force` accepted it, losing the acknowledged rows of a
live holder. A generation the root inherited (`GenState::inherited`) counts
its delegate and its strict members as heard at the inheritance
(`GenState::granted`: the takeover, or the later sync that found it), so a
live holder counts as heard for at least `abandon_heard_window` from the
takeover: the abandon refuses without `--force` (saying the root took the
generation over and has not heard from the node since) and the admin leave
recalls the holder. Only the discriminator reads it (`deleg_group_heard_lately`,
`gone_non_stealable_dirs_of`); the status shows what the root heard. A previous
root of the generation is not seeded (the seal's own rule covers it). The cost:
an operator who knows a holder is down abandons with `--force` in that window,
or waits it out.

**Rejected**: an admin leave that abandons the dead holder itself (the
abandon's word that the node is down is the operator's); answering the
holder's own leave at its release row's acknowledgement.

**May revert**: the end-of-log wait of the self-leave can go back to the
acknowledgement alone; the roster-only singleton test then reads a peer's
generation as no peer for the readers' recall.

See: `crates/authority/src/core/delegate.rs` (`on_control_end_grants_of`,
`leave_waits_progress`), `crates/engine/src/leave.rs`,
`crates/model/src/node_stream.rs` (`no_live_grant_off_roster`),
[delegations](../reference/features/delegations.md).

## ADR-62: The history oracle takes an `EROFS` answer as a step with no effect

**Status**: decided by the maintainer on 2026-11-15.

**Context**: the simulation's history oracle has two checkers of one client
history: the exact, log-witnessed check, which skips a call answered `EROFS`
(`NsRet::Erofs`: a frozen or lease-less epoch's refusal before the op ran, or
a refusal journaled for good), and the generic tester (Stateright's
`LinearizabilityTester` and the memoized search, on histories of at most 80
events), whose sequential spec (`NsSpec`) never answers `EROFS`. Since the sim
client stopped resending a refused rid (its retry is a new op under a fresh
rid, as the engine's) and returns the refused call `EROFS`, every short history
with such a return failed the generic tester: 267 of 2,000 seeds of
`locks-blips-tight-single`, a lone node that reboots inside an S3 cut and
refuses writes until it holds the lease again. The product's answers are the
same as before plan 46 M1.2, and no refused rid is in the log.

**Decision** (the maintainer's, 2026-11-15): in the generic tester, a call
answered `EROFS` is a valid step in any state and changes nothing
(`NsSpec::is_valid_step`). This is the witnessed check's rule. It is no
looser than the model before the client change, where the refused call stayed
open under its rid and could still take effect: now it may take none. A refused
rid that ran anyway leaves an effect that no step explains, and the history
fails (the negative control
`an_erofs_return_is_a_step_with_no_effect_and_its_effect_fails`).
`locks-blips-tight-single` joins the zero-violation ratchet with its seeds
0..99 measurement as the ceilings, no margin, and seeds 9 and 11 are pinned
(`a_lone_nodes_erofs_after_its_reboot_linearizes`).

**Rejected**: keeping the refused call unreturned (an in-doubt op on the
thread that invokes the retry: not a valid concurrent history); answering it
with a spec state (`EROFS` is the epoch's or the table's, never the
namespace's).

See: `crates/authority/tests/sim/history.rs` (`NsSpec::is_valid_step`),
`crates/authority/tests/sim/run.rs` (the client's `EROFS` branch),
[TESTING](../how-to-guides/development/TESTING.md), "The checker design".

## ADR-63: Direct streams carry no per-message signature

**Status**: decided by the maintainer on 2026-11-18, after a security review.

**Context**: every direct P2P request and reply was a `Signed` envelope: an
Ed25519 signature on each message, verified by the peer (about 100 us of a
~275 us backup round trip and ~30% of the daemons' worker CPU). On a direct
stream the signature proved nothing the connection did not: QUIC with TLS 1.3
raw public keys gives `conn.remote_id()`, the peer's Ed25519 key proved in the
handshake, and the code already required the signer to equal it. Nothing
consumed a stream signature but the direct peer (a forwarded message is
re-signed by its forwarder, nothing persists the envelope, no payload carries
a proof), and the envelope had no nonce or channel binding, so replay never
depended on it.

**Decision**: on the direct ALPN, a frame is a 4-byte length and the postcard
`Payload`, with no author and no signature (`write_payload` / `read_payload`):
`request`, `request_liveness`, the pool's ping probe, the log stream
(`LogSubscribe`, `LogFrame`, `LogEnd`), `ChunkRequest` / `ChunkResponse`, and
every reply `handle_stream` writes. Gossip keeps `Signed`: other peers forward
it, so the transport peer is not its author.
- **Identity.** The connection's key is the author of its frames. The server
  keeps `claimed_node_id` against the node enrolled under that key, so a peer
  still cannot act for another node. The client asserts
  `conn.remote_id() == expect` where it used to check the reply's author; the
  dialed id is pinned by the handshake, so a dial whose id does not match its
  address fails.
- **Revocation.** `handle_conn` re-checks the allowlist on every stream and
  closes a connection whose key left it (one set lookup), again once the
  stream holds a permit, and `serve_log_stream` checks before every log frame
  and resets the stream on a miss. Before, a removed key kept its open
  connections served for anything that named no node (`Ping`, `ChunkRequest`,
  `SegmentPublished`). Re-checking beat closing tracked connections in
  `set_allowed`: not every connection is tracked (the liveness lane's are not).
  The guarantee is "re-checked on every stream and every log frame", not "no
  window": a handler already running finishes. A registry scan that did not
  read every record only adds keys (`refresh_registry_scan`); a failed GET is
  not a revocation, and only a complete scan removes a key.
- **Never 0-RTT.** 0-RTT early data is replayable, and an unsigned frame would
  be replayable bare. iroh's TLS config enables early data and has no switch to
  turn it off, so this is enforced in constellation: nothing calls
  `into_0rtt`, and a clippy `disallowed-methods` entry (`clippy.toml`) fails the
  build if something does. A peer that sent early data anyway would only replay
  itself, and session tickets are single-use.
- **Two decoders.** The stream and gossip decoders stay distinct: gossip
  refuses a bare `Payload`, with no "try one, fall back to the other".
- **ALPN** `constellation/4`; `/3` joins `OLDER_ALPNS` and is refused by name.
  Mixed-version clusters are not supported (no compatibility shim).
- **Known and out of scope.** `EpochActivate` is not bound to its proposer,
  on gossip or on a stream; recorded as an open item in PROGRESS.
- **Latency note.** A forward from the root waits for the root's next ship round
  (its deps carry its whole journal). A forward that the delegate parks behind
  unshipped root rows (`send_forward`: `deps.pending` set and a journal position at
  the ship epoch) asks for that round at once (`Core::ship_wanted_now`): the
  driver delivers its zero-wait `Poll` straight onto its channel, not through the
  timer wheel's millisecond tick. Every other nudge keeps the wheel. The immediate
  round is limited to these forwards because a round started at once for every
  nudge ran the root's segment build ahead of the op's own backup acknowledgement
  and reply (topology 3 delegate ops, topology 2 forwards, topology 3 forward
  write). Scheduling only: the rows shipped, their order and the one-round-in-
  flight-plus-one rule are unchanged (vfix, 2026-11-24).

**Rejected**: a faster signature backend (about 25-45 us, keeps the cost);
a per-connection MAC (about 95 us saved, proves nothing the QUIC AEAD does
not); verifying only what is later relayed or stored (nothing on a stream is,
so it reduces to this decision).

See: `crates/net/src/message.rs` (`write_payload`, `read_payload`),
`crates/net/src/peers.rs` (`handle_conn`, `handle_stream`),
[p2p-relays](../reference/features/p2p-relays.md), "Trust model", and
[security-audit-2026-09](../security-audit-2026-09.md).

## ADR-65: A journal read error is never "drained"

**Status**: decided on 2026-11-19, from a review of every emptiness test of the journal.

**Context**: the question "is the journal empty?" gates the release of the
lease, a handoff, a forward and a publish. Seven sites answered a read error
(EIO, a checksum, `Poisoned` after a failed flush) as "empty" (`unwrap_or(true)`,
`unwrap_or(0)`): the release CAS's guard, `round_release` (the epoch flush
release and the idle release), `release_after_recalls`, the handoff decline,
three client forwards and `publish_now`. A transient error on rows
`take_journal` had skipped (deferred or held) or that landed after the ship
released the lease over acknowledged, unshipped rows: the loss `flex-tight`
seed 485 recorded (I1/I5). A persistent error already failed closed, because
`take_journal` fails.

**Decision**: a read error is the answer that blocks. At a decision that gives
the lease away or lets an op or a snapshot pass, `Err` takes the path of
"rows remain": the release guard fails the CAS without sending it (reported as
a conflict, never as a release in doubt, so a failed re-read keeps the lease),
the handoff decline fails, a round that meets it releases nothing (no release,
no `EpochFlushed`, no handoff pause, no nudge) and ends as any round that had
nothing to release, so its waiters and barriers are not failed by it, a forward
takes the lease path, `publish_now` fails ("reading the journal"). The reads
of the node's own generations (`journal_own_gens`) fail closed too: the
takeover gate stays closed and retries, the ADR-55 keep of the holder state
stays, the restart's own-end remnants are retried. Counted
(`Stats::journal_read_errors`) and warned: the core's reads (`journal_drained`,
the takeover gate's strand, `check_own_release_shipped`, the delegation sync's
remnants). Warned only: the driver's guard (it has no `Stats`). Neither
counted nor warned: the forwards in `core/client.rs` and `publish_now`, which
only return or act on the error. Callers that only report a count keep their
meaning.

**Consequence**: a persistent fault keeps the holder renewing a lease it can
no longer release or hand off. The end state (surface the fault, stop renewing
after a bound so the successor's TTL gate strands the rows and replays them)
needs its own decision and is an open item in PROGRESS.

See: `Core::journal_drained` (`crates/authority/src/core/jobs.rs`),
`release_guard` (`crates/engine/src/authority_driver.rs`),
`Meta::fail_journal_emptiness_reads_for_tests`.

## ADR-64: A release cuts first: the holder's stop is a stream row, and settles are answered there

**Status**: built as plan 46 M1.3 step 15b (S4). Amends ADR-60 (the re-append
takes the cut row), ADR-42 and ADR-44 (a shippable takeover gate answers a
settle on cut keys) and ADR-46 (a restarted holder's cut is re-driven, and its
release waits for the quarantine). The maintainer's decisions of 2026-11-18:
RC-1 (a), the rowless remainder stays held, and RC-2, the gate answers.

**Context**: S4 is a settle that the root cannot answer because the delegate
that held its keys has not yet said where its stream stops. A holder that must
recall read delegations before it releases (the root granted reads under its
subtrees) held its release note back until the recalls were done. The hold was
unbounded when releases merged into one, stretched by a suspend of the holder,
and D11 (the settle cap against the hold) is a check of the configuration, not
a bound the daemon enforces. A settle on the subtree meanwhile waited past its
cap and the client saw an unsettled `EIO`: the plan's D-3. The plan's first
design was a `DelegCut` message ahead of the note; a message is not ordered
with the stream's rows, which is how the root learns what the holder
executed, so the cut is a row.

**Decision**:

- **The record.** `ReleaseCut { node, gen, dirs, at }` is a row of the
  delegate's own stream. The delegation table marks the subtrees cut (a
  replicated mark, persisted with the table row; it changes no other view and
  is cleared by the release row, the stream's release or end, or a regrant).
- **The holder's view.** `Meta::delegate_cut` journals the row as the stream's
  next transaction and writes a node-local key in the same transaction. The
  holder's `delegation_table` is the fold less its own cut subtrees: it stops
  resolving, granting and executing there from the commit. The raw fold has a
  distinct name and two callers. The store fence refuses an execution that
  touches a cut subtree (counted `deleg_exec_in_cut`, which the sim fails).
- **Who answers what.** A holder whose release must wait for read delegations
  journals the cut at once, hands its lock grants back into a pending cut and
  parks on the recalls. The cut ships under the ordinary stream rule: nothing
  in the stream is held for the reads. The root answers a settle on keys under
  a cut as soon as the cut row is appended (from what it holds, the dedup else
  `Refused ABANDONED`), not when the release row is. It sends no settle to the
  stopped holder, and its own client's settle is answered the same way. A
  settle parked on the generation's recall is woken by the cut row, from a
  stream batch or from a segment a successor root applies.
- **R5b, the requester wakes at the cut (round 7).** A requester's own settle
  that waits out a retry (a backoff, or a forward to the stopped holder) is
  routed again at once when it applies a segment carrying a `ReleaseCut` row
  over its keys (`Core::settles_cut_seen`, from the foreign-segment apply,
  beside the successor root's `root_cut_seen`). R5 changed only where the next
  retry went, not when: the retry came a backoff later, after the root's idle
  release and the successor's takeover had closed the window the cut opened.
  A settle is the rid's own question, answered by dedup, so asking early is
  what its retries do anyway. Counted `settles_woken_at_cut`.
- **The stream's round follows the root's link (round 7).** A delegate starts
  a new stream round (clearing the batch in flight, the back-off its failed
  batches raised, and the root's old acknowledgements, and streaming from the
  log cursor) when the root's node changes, as before, and now also when the
  link to the same root comes back up after a spell down
  (`Core::deleg_on_peers`, from `Event::Peers`). A root that reboots as the
  same node, with the same lease holder, was no new root to the sync, and the
  back-off the outage raised (up to 2 s) carried past its return: a cut row
  sent while it was away waited it out. The link is the signal the code has
  for "seen back": the lease epoch of a takeover of its own lease is not
  distinct, and the takeover marker arrives only after the root is serving.
  Rows are deduplicated by cursor and rid at the root, as after a failover.
- **The root tells its delegate to stream (round 8).** A root that takes a
  generation on from a predecessor (its sync inherits it, and the gate or the
  usable root takes the delegate's stream) sends the delegate one
  `PeerMsg::DelegateStreamResume { gen }` (one way; `Core::on_delegate_stream_resume`).
  The delegate, if the sender is its root and the generation is its own, starts
  a new stream round at once (the round 7 path: the batch in flight dropped,
  the back-off and the refusal back-off cleared, streaming from the log
  cursor), and takes the message as the evidence of the root's link. Before,
  a restarted root refused the delegate's batches (the cut row among them)
  until it held its lease and the generation, and the delegate then waited out
  the refusal back-off (four stream ticks) or, with its peers view still
  showing the root down, sent nothing until its next peers tick. It is a new
  wire variant (`Payload::DelegateStreamResume`, appended); a plain addition,
  with no compatibility shim (the project needs none). Not
  `DelegateStreamAck`: the restarted root does not know the delegate's stream
  round, and an acknowledgement outside its round is stale. Counted
  `deleg_stream_resumes_sent` (at most one per generation taken on,
  `deleg_inherited`), `deleg_stream_resumes`, `deleg_stream_resumes_stale`.
- **R5b completed (round 8).** Three gaps of the requester's wake at the cut
  (`sticky-s4-root-restart`): (a) the settle's phase: it also wakes a settle in
  `AcquireRetry` (its forwards ran out on the restarted root's `Busy`, the
  acquisition was refused, and the acquire back-off, up to a second, ran past
  its deadline) and one in `WaitingLease`; (b) the cut row and the release row
  of the subtree arrive in one segment, the release clears the cut mark in the
  apply, and a check made after it found nothing at the cut: the waiting
  settles whose keys are at the cut, or delegated to a generation among the
  segment's `ReleaseCut` rows, are noted before the apply
  (`Core::settles_waiting_cut`); (c) the route: the requester's peers view
  still called the returned root's link down (its outage record stands until
  the next peers tick), so the woken settle went to a lease read and a
  back-off. The root whose segment carried the cut is reachable for that one
  forward when the lease names it (`settle_route_to`'s `alive`); every earlier
  branch of the route is unchanged, and a forward to a node that is in fact
  cut off fails or times out into the retry as any forward does. Counted
  `settles_woken_at_cut_phase`, `settles_woken_at_cut_released`,
  `settles_cut_forwarded_alive`. No timer, window, ceiling, tag or oracle
  moved.
- **R5b by the cut's subtrees (round 9, review 3).** The wake of round 8
  selected the waiting settles by the generation of the segment's `ReleaseCut`
  rows. A generation holds several subtrees released in turn (the merge shape),
  so the cut of `d4` woke the settles of `d5`; with the acquire waits woken
  too, the extra trip changed the requester's lease observation, and the one
  deadline extension of a lease-path settle (`claim_due` from the first sight
  of the lease body, fixed once at the second deadline) ended 0.6 to 0.8 s
  earlier, before the restarted root answered: about 300 more unsettled `EIO`s
  in the second before the root's return on `sticky-s4-root-restart` than the
  tree of round 7 had. The snapshot taken before the apply now selects by the
  rows' `(gen, dir)` pairs (`Core::settles_waiting_cut`): a settle is woken
  when its keys resolve to a subtree the segment cuts, or to a cross-subtree
  set that involves one. The post-apply test (`settle_at_cut`) is gone for the
  same reason. The acquire waits stay woken (without them seeds 403, 822 and
  1321 fail: the settle sleeps the acquire back-off past the cut row).
- **A settle backing off is resolved by this node's own acquisition (round 9).**
  `resolve_moot_waits` took `AwaitingLog`, `InboxWaiting` and `AcquireRetry`
  once this node's acquisition opened its view. A settle woken out of
  `AcquireRetry` and answered `Busy` by the fenced root sits in `Backoff`
  instead (`sticky-s4-merge` seed 73: 450 ms of back-off past the second
  deadline while this node held the lease and ran as the root). The resolver
  now takes this node's own settle in `Backoff` too. It is the back-off
  timer's own transition (`on_forward_backoff`: view open, then
  `resolve_in_doubt_then_execute`, then `finish`), moved earlier, so it sees no
  state the timer cannot; every way into `Backoff` ends there. Not added:
  `Forwarded` (a reply or a timeout moves it to `Backoff`, and the resolver runs
  after every event) and a non-settle op (its lost dependencies are checked
  first). Counted `settles_backoff_resolved`.
- **F2c kept, with its cost (round 9).** "The root whose segment carried the
  cut is alive" is taken from a segment delivered by the stream or polled from
  S3 alike. A polled segment proves that the root shipped it, not that this
  node has a P2P path to it, so a requester cut off from the root over P2P with
  S3 up spends one forward timeout per cut segment before the inbox. Taking
  `alive` from the stream only was measured: it reopens seeds 375 and 980 of
  `sticky-s4-root-restart` (the restarted root's segment reaches the requester
  by the S3 poll before the stream is subscribed again, the forward never goes
  and the settle waits on the stale outage record to its deadline). Open: on a
  polled segment send the forward and keep the inbox route, or take `alive` from
  a polled segment only while the outage is older than the shipper's last P2P
  contact.
- **Evidence of round 9 (2,000 seeds per cell, a313f1db; `SWEEP-S4-EIO`
  lines).** Fix arm, failing/tagged seeds and unsettled `EIO`s:
  `sticky-s4-root-restart` 0/0 and 906 (round 7: 7/7 and 923; control 263/263
  and 1,162; `CUT_ROW_WITHHELD` 250/250; `ROOT_IGNORES_CUT` 11/11),
  `sticky-s4-merge` 0/0 and 186 (round 7: 185; control 24/24 and 201;
  withheld 14/14; ignores 14/14), `sticky-s4-suspend` 0/0 and 675 (control
  51/51 and 741); the three `+unsettled` lanes keep only untagged seeds (287,
  1191, 1537 on merge, 287 on root-restart, 55 of the known suspend class), with
  the same controls firing (tagged 263, 24, 51). Merge-lane confirmation on
  one main (bb97ccc6), seeds 0 to 5,999: fix 539 `EIO`s, 0 tagged seeds;
  round 7 543, 2 tagged (4309, 4859); fix more on 22 seeds, fewer on 27,
  two-sided sign test p = 0.57. 203-label equivalence at 300 seeds: identical
  but `locks-writer-hold-delegated-unsettled-own-clock` 234 (the round-8
  finding, a pre-existing lock-plane class).
- **The release row after the reads.** When the recalls are clear the holder
  journals the release row (`SubtreeReleased` or `StreamReleased`), which
  carries the note. Executions on the cut subtrees wait for it, as before.
  `constellation release --wait` waits for the release row, not the cut. A
  cut that covers every subtree left in the stream releases the stream.
- **RC-2, a shippable gate answers (amends ADR-42/44).** ADR-42 redirected a
  settle on a delegate's keys to the delegate. For cut keys the takeover gate,
  when it is shippable, answers it under its own epoch instead: the delegate
  appends nothing more there, so the answer is final whatever sequences it.
- **ADR-46.** A holder that journaled a cut and restarted before its release
  row installs its stream (not as a remnant: that would make the cut row the
  release), rebuilds one pending cut from the node-local key, and parks the
  release on the quarantine of the previous process's read delegations. Nothing
  executes under the cut subtrees meanwhile.
- **ADR-60.** The claim of the lease releases the whole stream by its own row
  and drops the pending cuts, counted. A stranding takeover gate re-appends a
  cut row it lacks verbatim: the release-only predicate takes every
  release-class record, and the fence exemption is unchanged.
- **Exclusions.** The root's own stream (ADR-55) is never cut: its release is
  the release row. No cut is taken while a drop is pending (ADR-59), and a
  generation the takeover gate ended is left to the claim. ADR-56's `Grow`
  guard still waits for the release row.
- **Review of 2026-11-19 (round 5).** A due cut whose row cannot be journaled
  (a lost dependency, a capped append, a stopped stream) ends the stream rowless
  with every other subtree and pending cut, so the reads under all of them are
  recalled first and the note is held, as `release_subtrees`' rowless branch
  holds it; the other pending cuts join its note. A release of the whole stream
  (a row or a rowless end) takes the pending cuts into its note, and a due cut
  finds the stream released already: none journals a row after the stream's
  release. A generation the takeover gate ended takes today's path (the held
  row), not a cut. A restarted holder that cut whole decides a drop of its held
  rows as a remnant does (`DelegateState::cut_remnant`). The own-cut keys fail
  closed: a key that cannot be read or parsed counts every subtree of its stream
  as cut, and the flag that makes the table read them is lowered with the last
  key. A stealable holder's whole cut never journals its release row when its
  state is dropped first (as a stealable held release on main): the subtree
  stays cut until the root's reclaim, and the settles were answered at the cut.
- **RC-1 (a), rowless releases keep the held note.** A release that cannot
  write a cut row (a stream already stopped, a lost dependency, a capped cut)
  keeps today's held release. It is counted (`deleg_release_rowless_held`) and
  the S4 tag stays strict for it: an unsettled `EIO` that rests on a stream
  whose release waited on read recalls fails the run. A durable rowless cut is
  built only if a sweep shows one. So S4 is closed by construction for the
  releases that write a row (the evidence of round 6 below: the suspend control
  carries it, the merge control fires on 2 of 2,000 seeds), and open, counted
  and under a strict tag for the rest.
- **The knob.** `Config::release_cut` (default on; the sim's control
  `AUTHORITY_SIM_NO_RELEASE_CUT=1`) false restores the held release.
- **ADR-48 / D11.** D11 no longer carries S4. It stays for the parked settle's
  `Held` outwait.
- **A whole release ends grows it did not see (WP6.2, 2026-11-22).** The
  holder applies its own release rows from its journal ahead of the log, so a
  `StreamReleased` empties its view of the stream at once while the stream
  lives until the root's `DelegateNodeEnded`. A root that grew the stream
  (`DelegateNode` on a live generation) before it appended the release row
  ends the whole generation, the grown subtrees included, at the holder's
  release, which was decided on a view without them. The holder's table then
  folded the grow back in, the generation was installed again, and it
  answered a Final row past the root's cut (sim `sticky-s4-merge` and
  `sticky-s4-root-restart`, seed 1264, idle release:
  `acked_at_or_below_cut`). The rule: a holder that released its whole stream
  takes up none of its subtrees again while the stream is live; a grow its
  release did not see ends with the stream, at the root's `DelegateNodeEnded`.
  - *Holder.* The `handed_back` entry that `release_subtrees` makes for a
    whole release (and that the install gate refuses a generation by) is kept
    while the table lists the *stream*, not while it lists a subtree of it
    (`DelegationTable::gens`, as `release_first` and `installed_gens`
    already are). Lock requests for the generation go to the root until its
    end is applied, as the field's contract always said. A restart loses the
    entry, and the table here can list the grown subtrees until the log's
    end is applied (the holder's own rows are not re-folded when a segment
    is applied, so its table differs from every other replica's from the
    segment that carries the grow until the one that carries the end).
    **WP6.2b, the durable released-whole mark:** the holder's own
    journal-time apply of `StreamReleased` writes the node-local key
    `deleg_released_whole:<gen>` in the row's transaction (`Meta::delegate_release`
    sets a thread-local, as the own-cut key's, so it is written only by the
    holder's own journaling and never by a root's append or a replica's apply
    of the row). A restart reads it in place of the earlier guard's journal
    scan: a marked stream, not installed, is the remnant of its release (no
    subtree), installed stopped holding the row if the row is still to ship,
    and otherwise not installed and handed back in memory (lock requests go
    to the root). A mark that cannot be read installs nothing for the stream
    now and syncs again (a counter of its own, not the journal read's). The
    mark is cleared only where the log's segment ends the stream (`apply_segment`'s
    end loop, which also runs for an end the root's stream installed first and
    the segment skips, and its orphan ends; the rebuild clears the marks of
    generations the rebuilt log ended). Never at a journal-time end or a
    streamed-ahead one, either of which can strand and leave the stream live
    under a successor, with the grown subtrees: the case that needs the mark
    without a restart (the end streamed ahead drops the stream from the
    table, the process forgets its hand-back, the end strands). A recall
    answered rowless for a stream never installed here writes the mark in a
    local transaction, synced, before it answers (its hand-back was memory
    only, and a commit reaches the OS, not the disk, so a reboot before the
    log's end would lose it; a failed write or sync answers nothing and the
    root's repeat tries again; a repeat finds the mark and only syncs; the
    test `a_restart_after_a_never_installed_recall_does_not_take_the_grant_up`
    was red without it). The other rowless releases write none: their causes
    are durable (a generation the takeover gate ended, a reboot, a remnant)
    and the restart installs those stopped. Evidence:
    `a_restart_after_the_release_row_is_logged_does_not_take_the_grown_subtree_up`
    (red on the parent: the grown subtree honoured after the restart, the
    stream answering rows past the root's cut). Generation numbers carry
    their minting epoch (`epoch << 32 | n`) and a grant number is not
    minted twice for the log, so a stale mark (a stream the log never ends
    here) is read only for a stream the table lists and never installs a
    different grant. A deferred remnant (an epoch active, a commit wait) is
    not handed back: the install gate reads `handed_back`, and its release
    row must still ship. The root's own stream (ADR-55) is released by the same journal-time
    apply and ended by the root's own journal, which ships through the ack
    of its rows and not through a segment: that ack clears the mark of every
    generation whose `DelegateNodeEnded` it carries (the shipped rows are
    read only while a mark exists). **Left behind, by design:** a mark for a
    generation this node never sees ended (a recall answered for a grant
    the root never ships, so the log carries no end of it here) stays. There
    is no open-time collection: at open, a never-installed recall's
    generation may not be in the table yet, and dropping its mark would
    reopen the gap. It costs one key, and their number is bounded by the
    number of such recalls; it is read only for a stream the table lists.
    **Liveness of a marked stream the log still lists** (the recalling root
    was deposed before its end shipped, or a rebuild lacked the release
    row): the holder forwards its own ops, the root treats that as disowned
    and recalls again, and the rowless answer ends it. That is on demand,
    not at a lapse: a non-stealable (sticky) stream has no lapse to wait
    for.
    **Follow-up (recorded, not cosmetic):** the holder's
    table still diverges from the log's fold until the end; its routing
    (the hand-back above) and the table it carries into a takeover read
    it. The cheaper variant is to skip the table's add of a grow while the
    generation's mark is set, which equals the log's fold and stays off the
    segment apply's hot path; re-folding the holder's rows on segment apply
    was rejected as the fix (it needs the journal scan for the window before
    the row is logged).
  - *Root.* No new code. A grow is refused once the root knows of a release or
    a recall (`delegate_dir` on `g.recall`), and appending a whole release
    sets the recall to `Drained`, so no grow follows `StreamReleased` in the
    log. The release the root cannot see yet (decided on the holder's view
    before its row arrives) cannot be closed at the root without a handshake,
    and needs none: the holder never serves the grow.
  - *Rejected: the root keeps the grown subtrees live.* It conflicts with the
    fold, in which `StreamReleased` follows the grow in log order, so every
    replica's table (the root's included) already returns the grown subtrees
    to the root. It would split the core's `GenState` from its own table,
    reverse step 10's "`StreamReleased` releases every subtree", and delegate
    subtrees to a holder that streams nothing, with no expiry for a sticky
    stream: they would be lost.
  - *Reach.* A whole release decided on a view lacking a grow the root already
    journaled, then the holder's state dropped after the root's
    acknowledgement and before the segment carrying the grow. Idle release,
    `constellation release` of everything, unmount, suspend and a handover of
    everything the holder holds reach it in principle. The holder's own leave
    (`leave_self`), the root's recalls (`delegate_dir` refuses grows during a
    recall), the root's own stream and a claim of the lease have their own
    guards.
  - *Invariants.* I1, I2, I2c and I5 lose a copy rather than gain one; I4 is
    unchanged (an op under a grown subtree is forwarded to the root and
    decided once). No ADR-55 or ADR-60 behaviour changes.

**Evidence** (round 6, the tag rebuilt; 2,000 seeds per label on the final tree). The strict S4 tag is one predicate on both
arms: a held-release span (the control) or a cut span per subtree (the fix) overlapped the `EIO`'s window, and the requester,
judged against the root alone from the span's start (`Question::new`: the keys are the root's all along), was not `allowed`.
It does not use the oracle's owner timeline, so a cut row that never reached the root cannot hide behind a delegate owner. The
one excuse is named and counted (`cut row unshippable`: the holder itself had no usable root from the span's start to the
`EIO`); it excused nothing that would have fired. The control carries it: `sticky-s4-suspend` fails 51 of 2,000 seeds (2.55 %),
all 51 scored by the predicate, and 50 of the 51 are clean on the fix (the 51st, seed 304, is the known "itself" class);
`sticky-s4-merge` fails 25 seeds by the predicate (33 by the round-5 count of any `EIO` under a held span; the 8 others, seeds
78, 540, 571, 849, 1043, 1230, 1525 and 1898, are `EIO`s of a requester with no usable root) and is about 0.55 % by like class
(11 of the 16 delegate-owner or reachable seeds are clean on the fix), under the spec's 1 % bar; it was not re-shaped. By the
stricter count of seeds left with no unsettled `EIO` at all, 14 of the 25 are clean (0.70 %). The tag fires on the fix arm with
either negative control (`Config::cut_row_withheld`, the cut row kept off the stream until the reads clear; and
`Config::root_ignores_cut`): `sticky-s4-suspend` 51 of 2,000 seeds each, `sticky-s4-merge` 16 and 15. **S4 is closed for the
suspend control and open for the merge control**: on the fix, `sticky-s4-suspend` is 0 of 2,000, `sticky-s4-merge` fires on 2
of 2,000 seeds (841 and 1725, plain and `+unsettled`). Seed 1725 is the same `EIO` on both arms (rid node 3 seq 58, 20,720 ms:
the root rebooted over 17.2 to 19.5 s and the holder's `d5` cut was journaled at 17.7 s, so the cut row could not reach the root
before it returned); the cut changes nothing there. Seed 841 is a lease-claim-class `EIO` (the claim finishes at 18,139 ms, the
`EIO` is told at 19,236 ms) that only the fix has. What the other `EIO`s left on the fix under a cut span or on a control seed
are, by class (not "the requester's isolation" as a whole): requester with no usable root, claim of the lease or a root run
under one ask cycle (108, 246, 748, 891, 956, 1186, 1198, 1429, 1970); generation outwait (807, 1977; not under a cut span in
1977); designation-held `EIO`s with the requester isolated or the root down, identical on both arms and under no cut span on
the fix (23, 633, 774, 842, 1438, 1810, and 1043, 1230, 1898 under a span with no usable root); isolated (197, 432, 475);
and the control's own I4 (287, 1537), which are not S4. Seeds 1044, 1183 and 1612 of `sticky-s4-suspend` are generation
outwaits of the takeover generation near 27 to 31 s, under no cut span, and the control has none in them (a schedule shift).
`delegated-strict` (2,777 cut spans in 1,465 seeds, 17 rowless held releases, `cut_rowless_after` 0), `sticky-leave` and
`sticky-holder-restarts-placed` ran 2,000 seeds each on the final tree with no failure. The 211 configurations compared against
the base in round 5 ran 2,000 seeds each with no new failure class (the other labels of the 300-seed set stay at 300).

**Evidence, round 7.** The two firing seeds of round 6 are closed by R5b and the stream round above: `sticky-s4-merge` is 0 of
2,000 on the fix (the control 24, the two negative controls 16 and 14), `sticky-s4-suspend` 0 (control and controls 51). A new label,
`sticky-s4-root-restart` (the merge configuration with the root rebooted for 2.3 s over `d5`'s release), fails 259 of 2,000 seeds on
the control, 27 of 300 on the tree without the stream round, and 7 of 2,000 on the fix: the root is back at about 20 s and the
requesters' 3 s windows end at 20.3 to 20.7 s, so a refused stream (the root's gate has not the table yet) and the refusal's
back-off use the rest. Not excused; it is the root's boot against a fixed window.

**Evidence, round 8.** The seven seeds round 7 left on `sticky-s4-root-restart` (60, 375, 403, 646, 772, 980, 1321) had four separate
delays: a refused or silent re-send of the cut row to the returned root, the requester's settle in `AcquireRetry`, the cut and release rows in
one segment, and the requester's view of the root's link. `sticky-s4-root-restart` is now 0 of 2,000 on the fix (the control 265, all
tagged), and `sticky-s4-merge`, `sticky-s4-suspend`, `delegated-strict`, `sticky-leave` and `sticky-holder-restarts-placed` stay at 0 (the
negative controls still fire: merge 13 and 14, suspend 51 and 51). The `+unsettled` lanes keep their untagged I4 seeds of earlier rounds
(merge now also 73, 1191, 1234, by schedule: the same class, a short reachable span, no tag).

**Evidence, round 9.** The excuse of the S4 tag is one predicate on both arms: an `EIO` under a span is excused as "row unshippable"
only if no root appended the span's row by the `EIO` and the holder had no root to ship it to for one round trip; both facts are
printed per `EIO`. The harness reads "appended" from the lease holder's table history, which keeps a table only when its signature
changes, so a cut that arrives alone is not recorded yet (it shows once the release row changes the set); recording it is a follow-up
of the harness, and with it repaired no verdict of the three lanes changed (a prototype, 2,000 seeds each). On the fix, 2,000 seeds:
`sticky-s4-root-restart` 906 `EIO`s (round 7: 923), 0 tagged; `sticky-s4-suspend` 675 (675); `sticky-s4-merge` 186 against round 7's
185, and on 6,000 seeds 539 against 543 (22 seeds worse, 27 better, sign test p = 0.57), 0 tagged against 2. The negative controls
fire: root-restart 250 (cut row withheld) and 11 (cut ignored), merge 14 and 14, suspend 51 and 51. The table was built on a313f1db;
the root-restart fix arm was re-verified identical on bb97ccc6 and the merge confirmation was run there.

**Rejected**: the message form (`DelegCut`, unordered with the rows); bounding
the hold (D11', releases merge without bound); un-merging held notes (the
s4bound study); closing S4 on evidence (the maintainer, 2026-11-18).

See: `crates/meta/src/delegation.rs`, `crates/meta/src/store/local.rs`
(`delegate_cut`), `crates/authority/src/core/delegate.rs` (`release_subtrees`,
`release_after_cut`), `crates/authority/src/core/client.rs`, `holder.rs`
(`gate_settle`), `crates/model/src/node_stream.rs`, and
[delegations](../reference/features/delegations.md).

## ADR-66: A write-through close retries like an fsync

**Status**: decided on 2026-11-20 by the maintainer, after the `stress-ng-fs-faults`
harness scenario showed `close()` answering `EIO` under load. Supersedes the
close exclusion of plan 39 (`done/39-fsync-durability.md`, "Unchanged:
background uploads ... `close()`").

**Context**: plan 39 made `fsync` wait out a transient S3 failure like an NFS
`hard` mount (capped backoff, the opt-in soft timeout, the kernel's request
timeout, a killed caller's interrupt) and left `close()` outside it: a
write-through close gave up after the drain's three PUT tries, 50 ms apart,
and answered `EIO` for data that was queued and committed, and that a retry a
second later would have uploaded. Under host load (`--cpu 24`) a PUT that
takes seconds is enough. An application cannot recover from an `EIO` at
`close()`: the descriptor is gone and the data is not durable.

**Decision**: a write-through `flush` (the application-visible `close()`) that
publishes runs its whole publication under the `fsync` retry loop
(`FsyncWaits::run`): the manifest commit and, on a node that forwards it (a
non-sequencer, a file a delegate owns, the window after a continuation epoch
closed), the drain before the forward, then the drain after it. A transient
failure is retried after the capped backoff (a publication that failed
re-attaches its write state, so repeating it is safe), a permanent one (access
denied, a lost chunk) answers `EIO` at once, and the wait ends at the soft
timeout (`--fsync-timeout`), at the kernel's FUSE request timeout (the cap) or
when the caller is killed. The wait runs on the `fsync` pool, not on a
frontend worker, with the caller's fencing scope handed over to it (the token
is the one resolved before the close dropped its locks); the scope, and with it
the op's in-flight count under the grant, ends at the commit, not after the
drain that follows it (that drain only uploads the chunks of a committed
manifest and carries no token), so a recalled grant's release is not held
through an outage once the commit is done. `FLUSH` registers
its request for `FUSE_INTERRUPT` as an `fsync` does (killable, not
interruptible); it is counted as a bounded deferral from the start, in every
mode, and takes no lock-wait entry of a ring queue. A frontend that cannot
answer from another thread keeps the old bounded drain (three tries). A close
that ends early answers `EIO`, never `EINTR`, and the data stays pending, so
the next `fsync` or the background rounds finish it.

`RELEASE` is not part of this: the kernel sends it as a background request,
never interrupts it and ignores its reply, so waiting there would hold a
`max_background` slot and a pool thread through an outage and delay the
orphan reap and lock-idle for nothing. The release's own flush still drains:
a release that has chunks to drain (an `mmap` write, a write after the last
flush) publishes and drains them as before, with the bounded drain (three
tries), and what that leaves is the background uploader's. The same holds
for a close that runs inline on a frontend that cannot answer from another
thread: it keeps the old bounded drain, and keeps its fencing scope through
that drain (the scope ends before the answer, not at the commit as on the
pool thread).

A cluster-lock mount whose close parks for its caller's lapsed grant ends that
park only on a fatal signal (the close's token is the killable one): an
`EINTR` from `close()` is no use to its caller (cluster-locks.md).

**Cost**: during a long S3 outage a process that exits, or a shell that closes a
file, can block in `close()` until S3 returns or the timeout or the kernel cap
ends the wait. This is what `fsync` already does, and what an NFS `hard` mount
does for every operation; an operator who prefers `EIO` sets `--fsync-timeout`.
`--write-mode back` is unaffected (its close does not drain). Closes now share
the `fsync` pool (1024 threads, FIFO), so a close storm in an outage can queue
an `fsync` that needs no S3; `node.status.fsync` and the "fsync timed out /
failed" log lines count closes too; and every `FLUSH` takes the `Interrupts`
mutex to register and unregister.

**Rejected**: a longer fixed retry count (a different give-up, the same
`EIO`); retrying in the background only (the close would then claim durability
it lacks, or answer before the upload as `back` does); the unbounded retry for
`RELEASE` (above).

See: `crates/engine/src/fsync_wait.rs`, `crates/engine/src/view/durable.rs`
(`close_run`, `close_publication`), `crates/engine/src/view/ops.rs` (`flush`),
`crates/frontend-fuse/src/adapter.rs`.

## ADR-67: An epoch flush keeps its own re-claimed tenure nobody wants, and a sole writer's lease

**Status**: decided on 2026-11-21, after the `stress-ng-fs-faults` scenario
answered `EROFS` on its canary create.

**Context**: a continuation epoch's close lets the node's lease go locally;
its flush re-claims the lease and, with no lock grant live, released it
again. The next S3 cut then formed an epoch with no carried lease, and every
write in such an epoch is refused `EROFS` (ADR-62) until S3 returns; that
epoch's own flush acquired a fresh lease and released it, so the loop went on
for every cut after the first epoch that closed without a live grant. A lone
node went read-only for each S3 blip, and for a whole outage. Only the epoch
flush gave a lease away unasked: an ordinary idle holder releases it when
someone wants it.

**Decision**: the flush keeps the lease (and reports the epoch flushed) in two
more cases, besides live grants, the takeover floor and a pending takeover's
gate: the lease is this node's own pre-cut lease, re-claimed after the close
(`LeaseState::resumed_tenure`, set by the acquisition that replaced an object
the close let go, from this node), and no node wants it and the node does not
release when idle; or this node is the only write-eligible node on a complete
roster read and, again, no node wants the lease. An unread or partial roster counts as having peers. After the
flush the ordinary rules apply: an idle release, a handoff to a wanter, the
release at unmount. Nothing is added to the release side, and the flush of
`leave`, a suspension and an unmount releases as before.

**Consequence**: a node holds its lease, with its renewals, through idle
periods after a cut where it used to give it away; a node that joined unseen
asks for the lease and gets the usual handoff.

**Rejected**: retrying the canary create in the harness (the refusal is a
real liveness bug, not a flake); relaxing `EROFS` in lease-less epochs (an
epoch with no lease has no authority to order writes, ADR-62 stands).

See: `Core::round_release` and `Core::epoch_tenure_resumed`
(`crates/authority/src/core`), the sim test
`a_lone_node_keeps_its_lease_through_an_epoch_flush`.

## ADR-68: An inbox op is rerouted to P2P when the link to the holder is up

**Status**: decided on 2026-11-21, after the
`locks-blips-tight-delegated+unsettled` floor seeds (63, 404, 1505, 1818, 1923)
were traced to one requester-side cause. A refinement of the rule ADR-24 and
the forwarded-mutations reference already state ("an op waiting in the inbox is
re-sent over P2P once the holder is reachable again"), made true for the cases
where it was not.

**Context**: after the holder restarts, the requester's `reaches(holder)` still
carries the outage verdict (the link is not `connected` yet), so the op, often a
settle, goes to the holder's S3 inbox. The holder polls only the inboxes of
requesters it sees as not connected and has already dialled this one: it never
reads the batch. The requester's own way out, the 300 ms inbox recheck, needs an
S3 lease read, which it cannot make while its S3 path is down, and an op still
queued for the submitter was never rerouted at all. The op ended `EIO` at its
settle deadline. Separately the submit attempt counter never advanced
(`inbox_kick` always built attempt 1), so a failing batch PUT was retried every
200 ms for ever and never reached the lease path after six attempts.

**Decision**: `Core::inbox_reroute_if_linked` runs when the peer links change
and after every batch PUT. With the inbox and forwarding on, ops waiting, the
holder named by the last lease read another node whose lease is not claimable,
its link connected and `reaches` true, it forwards over P2P: every durable op
waiting under that epoch, and every queued op of the epoch that was never put
in a batch. The batch PUT in flight is never touched while it is outstanding,
and a queued op whose PUT failed (its key kept, the batch possibly landed) stays
queued: withdrawing it needs the S3 path that just failed. The forward is the
existing `send_forward`, which writes a tombstone for every batch the rid was
put in before the forward leaves and forwards only after all of them succeeded.
A tombstone that fails forwards nothing and returns the op to waiting on its
batch (`InboxState::rerouting`), not to the lease path, which a node without S3
cannot take; if that tombstone had landed after all, the inbox deadline (lease
path, resolved by rid) or the settle resolves the op. The submit attempt count
is carried across the retry (`InboxState::next_attempt`).

**Why it executes once**: every batch the rid was in is tombstoned before any
forward; a drain that reads a tombstone runs nothing; a holder that ran the
batch before the tombstone answers the later forward from `completed` by rid;
stale bytes are not run (`inbox_read_fresh`); ADR-47's `touched_gen` stops a
designee/root split; co-batched ops are re-submitted and the holder dedups by
rid. The op is live in exactly one place at any time.

An op whose own batch may be live is never rerouted keyless. A batch PUT that
fails without a verdict (timeout, 5xx) may have landed, and its retry reuses the
batch number; a newly queued op joins the retry, the store compares op sets, and
the answer is `Conflict` although the occupant is this node's own earlier batch.
The requester therefore remembers the ambiguous PUT at `(epoch, n)`
(`InboxState::ambiguous`); a `Conflict` at that same `(epoch, n)` keeps the key
for every op of the ambiguous attempts, so they stay queued with a key (never
rerouted keyless) and any forward or settle tombstones `n` first. A `Conflict`
without an ambiguous attempt at that number is another writer's key and is
dropped as before. The memory ends with an acknowledged PUT, the conflict at its
own `(epoch, n)` that used it, or a record for a different `(epoch, n)` replacing
it. The give-up to the lease path does not end it (the batch may still be at `n`
and a given-up op can be enqueued again under the same epoch); it only prunes
the rids that cannot come back (neither a live op nor parked in doubt, since a
resubmitted op returns with its parked keys).

**Addendum (2026-11-21): a replay returns what it took.** An op answered in
doubt parks its batch keys (`in_doubt_batches`) for the client's resubmission.
The replay drain submits the same rid as `Origin::Replay` and takes the parked
keys; a replay that then ended in doubt, or finished, before it tombstoned them
parked nothing, so the client's later resubmission was keyless, not
`inbox_ever` and `touched_gen` 0, and was forwarded over P2P while its batch
was live. Under a live non-stealable designation of another node the root's
drain of the batch journaled a refusal while the designee executed the op. A
replay leaving `clients` now re-parks (`Core::repark_replay`) whenever a client
resubmission can still come: the rid goes back into `in_doubt_rids`,
`in_doubt_touched` is raised to the replay's `touched_gen`, the batches the
replay still holds are merged into `in_doubt_batches[rid]` (an entry is always
made, so the resubmission is `inbox_ever`), and the in-doubt cap applies. The
op is live in exactly one place: the replay while it runs, then the parked
record the resubmission inherits and tombstones before any forward. A client
that joined the replay and heard the outcome gets nothing parked.

**Amendment (2026-11-22, WP6.1): a reroute acts only on a lease view at least
as new as the node's own.** "Every batch the rid was in is tombstoned before
any forward" holds for a non-settle. A settle is not tombstoned before its
forward (its own withdrawal runs beside it, ADR-47), so its batch stays live
while it travels. A reroute that follows a late lease read can therefore put a
second decider beside the drain of that batch (`far-root-writes-shared` seed
1621 with slow lease reads: node 3 held epoch 2 and its takeover gate drained
its epoch-1 batch, and a read 800 to 1000 ms late, holder 1 at epoch 1, sent
the settle to the sticky designee, which refused it beside the drain's own
refusal). Neither the recheck's forward arm nor `inbox_reroute_if_linked` acts
while the node holds or is acquiring the lease, while its takeover gate is
open, or when the view's epoch is below the highest epoch the node knows (its
own, or `ship.max_epoch`). A node that holds the lease and gets a read naming
another holder takes Round 3b's lease path (a read of an older epoch of
the node's own tenure already took that path through the first arm),
which waits for its own takeover gate's drain; the rid's outcome is that
drain's, by dedup. The read's regression of the cached holder is undone
(unless the read names a successor of the node's own epoch), so the acquire
retry does not forward to it either. A stale read on any other
node waits for a fresh one. A read whose epoch lies above the batch's but
below the epoch the node knows still resubmits the op under the read's epoch,
as before; that batch is read by the next drain and the next recheck sees a
fresh view. The late read
that overwrote `last_seen` (`LeaseState::note_object`) is the same cause as
WP6.5 and is not changed here. Tombstone-before-forward, `rerouting` and the
ambiguous-PUT rule are untouched.

**Rejected**: a holder that reads every requester's inbox once per tenure
(fixes the seeds, but the extra reads shifted other configurations past their
ceilings); trying P2P first whenever the holder's lease was re-claimed after the
outage began (not needed once the reroute exists).

See: `crates/authority/src/core/inbox.rs` (`inbox_reroute_if_linked`,
`on_inbox_withdrawn`, `inbox_retry`).

## ADR-69: An op whose causal past overflows the stream table is held at its requester

**Status**: decided on 2026-11-23, after the `ovfdeps` review of the
`deps_overflow_to_root` path. It amends decision 4 of plan 30 ("an op whose
deps exceed the cap goes to the root, which reads its own log and needs no
tracking"), which the code never implemented as written and which would not
have been sound if it had.

**Context**: a write's `deps` name at most 8 delegation streams
(`STREAMS_CAP`). When the requester's causal past named more, the table came
out empty and the op was forwarded to the delegate, or run by this node as the
delegate, which waited for nothing: its row could reach the log ahead of rows
it causally follows (sim `marker-order`, 10 of 60 seeds with the table
lowered to one stream). Sending the op to the root would not repair it: the
root orders only after the rows it has appended, and a delegate acknowledges
before the root appends them.

**Decision**: an op whose causal past names more streams than the table holds,
past what the log this replica applied already carries, is held at its
requester until 8 or fewer remain. It is never sent with a truncated table,
and not to the root either.

- The entries at or below the log's index of a generation are covered by
  `deps.seq` at every executor and are left out, only when the table would
  overflow (a table that fits is carried as it always was). The index is
  `SessionState::shipped`: raised at a segment's apply (stream fills
  included) and at the acknowledgement of this node's own shipped rows,
  after `applied_seq` covers the segment, and seeded at the open below this
  node's lowest unshipped journal row of the generation. It is never the
  persisted log index (which counts a root's appended rows, takeover tails
  and adopted rows that are not in the log) nor `streams` (which counts
  executed and appended rows).
- The hold is on a snapshot of the causal past taken when the op first
  overflows (`ClientOp::wide`), compacted at each `ForwardBackoff` tick
  (`delegation_stream_tick_ms`), not retaken: new generations arriving every
  tick cannot starve it. It is released when 8 or fewer entries remain, with
  `seq = max(snapshot, applied_seq now)` and `pending = max(snapshot,
  current)`. An entry of a generation that ended below it is lost with the
  generation (`deps_lost`): the op takes its deps afresh. An entry of a
  generation that ended, at or below its cut, is left out with the log's.
- An op held behind this node's own replays (they land at rows the snapshot
  cannot name) lets its snapshot go once they have settled and takes the
  session afresh, which snapshots again if it still overflows. That happens
  once per replay hold, so the hold stays monotone.
- The release goes through the backoff (`on_forward_backoff`), as an op held
  for lost deps does, not back through `submit_as`: the op carries real deps
  and the root or the lease path checks `reaches_streams`. A never-sent op
  released there is sent to the cached holder or run at the root after a
  recall, so each released op may cost a delegation recall. Known follow-up:
  route it as `submit_as` does (own delegation, forward to the delegate).
- Every re-entry of a client op passes `hold_for_lost_deps`, which holds it.
  The rows a queue entry recorded for the op (`queued_owed`) are part of the
  snapshot. Replays (`Origin::Replay`) and settles are never held: a takeover
  gate replays while the root's session holds unshipped tails, and a held
  replay would never ship them.
- At its deadline an op that was never sent is answered never executed; one
  forwarded before and held on a retry is in doubt and settles, as any.
- The other places the table truncated count what they still drop
  (`floor_truncated`, `floor_join_truncated`): an `observed` that does not
  fit folds the older generations into `frontier`; `frontier()`,
  `floor_join`, `lock_release_floor` and the recorded rows of a stranded op
  leave out the log's entries first.
- The stat `deps_overflow_to_root` is `deps_overflow_holds`: it is 0 on a
  cluster that never names more than 8 unshipped streams.

**Consequences**: a root with 9 or more busy delegates holds its own clients'
ops for about one ship cadence each. If that shows in latency, raising
`STREAMS_CAP` is the lever, as a separate change.

See: `crates/meta/src/session.rs` (`deps`, `deps_wide`, `compact_wide`,
`note_shipped`), `crates/authority/src/core/client.rs` (`hold_for_lost_deps`).

## ADR-71: The lock checker skips a held write that landed past an end the root set, and counts it

**Status**: an oracle relaxation, approved by the maintainer on 2026-11-30.

**Context**: `LockGhost::check_landings` judged a held delegate write by its
local commit time alone: inside another node's conflicting critical section, or
after another node's newer turn was acknowledged. On
`locks-writer-hold-delegated-unsettled` (the renewal settle off by design) it
fired on writes that were never acknowledged and never reached the log: the
delegate was cut off, the root ended the generation itself (a reclaim of an
unrenewed delegation, an outwait, or an end for a forward), the next holder
was granted and acknowledged, and only then the held write committed locally,
past the end, where the delegate's own session voided it; the root refused its
replay and the client was told `LockLapsed`. Four seeds in 60,000 on main
(12914, 13059, 13421, 24342) and two more (41931, 59476) on the R4 tree. The
settled label is clean on all six. No acknowledged write was lost: no delegate
answers from its own disk alone, an answer waits for the root's append, and
the root appends no row past its end.

**Decision**: a landing is skipped when all three hold: its client was never
answered `Accepted`; its row `(gen, idx)` lies past the cut the log carries for
the generation (`idx > through` of its `DelegateNodeEnded`, not an operator's
abandon); and the end is not a cut the delegate reported: none of its release
notes for the generation named that cut or named no cut at all (a note that
reached the root after the end, naming another cut, did not set it), so the
root set the end. Every
skip is counted (`LockCounters::held_landings_voided`, printed in `SWEEP-HELD`),
never silent. A reported cut that misses a pinned write (the release-settle
control) is still judged, as is an accepted write, a row inside the log and a
generation with no end in the log.

**Rejected**: dropping the check for the unsettled label (it is the only
sim-level proof of the release settle's class); classifying the label as not
clean at scale and pinning a seed as a control (the failure is the oracle's
over-approximation, not a product effect).

See: `crates/authority/tests/sim/locks.rs` (`check_landings`, `GenEnds`),
`crates/authority/tests/sim/run.rs` (the call), the pins
`landing_tests` and `locks_writer_hold_delegated_unsettled_voids_a_write_past_the_roots_own_end`.
