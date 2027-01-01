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
  genuine conflict, materialized as a `.constellation-conflict/` copy. The copy
  is visible, empty, before its content step: a user who opens it that early
  and writes after the content arrived replaces the export in that file,
  which is accepted. It carries the source's `user.*` xattrs only: another
  namespace can give access or privilege the source's ancestors withheld.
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

**Amendment (2026-12-23: no command releases another node's lease)**:
`fsck --repair --force-release` is gone. A release says that the log has
everything the tenure acknowledged, so the next claim skips the promise
check, the group's tail and the marker, and `fsck` cannot know that. The one
state in which only it seemed to help, fewer than `f` nodes left to promise,
is the one where that check tells a dead holder from one working in an epoch.
What the operator can do is in one place, "No node takes the lease over" in
[Durability and failover](../reference/features/durability-and-failover.md#no-node-takes-the-lease-over),
and the messages point there. An `f` above 0 with few nodes leads there: for
them the default, 0, is the right value.

**Note (2026-12-26: an epoch of one and a node added)**: with `f = N − 1` the
root alone is an epoch, and what it passes on in it no group holds: a successor
may refuse a change of another node's subtree that its holder has answered. No
other registered node can succeed such a root, one promise is missing; an added
node gives it. So no node is added until the root is back (same page).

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
every lease of that lease epoch, so an epoch carrying it has a given-up lease,
refuses writes and is owed its move.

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
another node the successor never heard of). A node that releases its lease
with grants live and claims that very body again also proves it, by the table it
had at the release: nobody can have held the lease in between (a hold it takes
in a continuation epoch, which writes no body, ends that; `released_table`
in the model; the naive variant that does not compare the body violates).
Plan 43 C4 moves grants into the log and replaces the final mirror with it. See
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

**Amended 2026-12-24**: "any member has every committed row" holds for a member
that still has what it stored. One whose stored tail has a gap does not hand it to a
claimant as the tail, nor claims on it: it carries the tail of a member without a
gap. Before, its marker named the end below the gap, and the other members
dropped the acknowledged rows above as never committed. In a kept fetch (ADR-51) such a
member answers what it has and says which change it lacks (`short`). It counts as an
answerer, and hands over what it stored above that change as well, marked
(`loose`). The fetch is complete with the rows of another listed backup or of
the holder, or when the answers and the log together have every number up to the last
row that a member with a gap stored. Any member's copy counts for that, if it is of the
same tenure (holder and epoch); two copies of one number that are of different changes end
the attempt (a copy that a node made from the reply to its own request may lack the
outcome: the fuller one is carried). The marked rows are carried only as far as they follow on. The price is a
wait while the missing change is on a silent member, and one without end if all have
answered and none has it: the rows above it may have been acknowledged, so no claim
leaves them out by itself. A backup that lost the end of its tail (its own power
failed) has no gap to see, and answers as if it were whole. That is open:
the work planned on a power failure of the holder and a backup together is to close it.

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

**Amended 2026-12-01** (b677): a deposition whose recovery moves committed
rows of its own tenure `e` into the member copy of `e` ends that tenure like a
seal does, in the same store transaction as the strand (the persisted backup
seal rises to `e`, never lowers, and the copy gets record-less spans for the
rows it did not keep, so it is contiguous). The epoch is never revived: the
next claim of the lease is a takeover above the seal that re-ships the copy
verbatim before its first write. Before, the node re-adopted its own lease at
the same epoch from a journal that no longer held the rows the group had
acknowledged, and its next segment's `through` retired the members' copies of
them. A node never takes an epoch hold at or below its own seal, never ships a
segment of an epoch it holds the member copy of (the tripwire ends the tenure
and counts `ship_over_own_member_copy`), and a takeover lands above every
epoch the node sealed.

The same transaction persists a mark naming the epoch it sealed (only when the
seal rose there, so no claimant's seal had been answered for it). While the
lease still names that epoch and no sealer's key is recorded, the node claims
the next epoch at once, by a CAS on the lease's own tag instead of waiting an
observation TTL: it is the lease's only holder and is fenced by its own seal,
and a claimant that read the same tag races the CAS, which S3 decides. The
mark is cleared when the claim lands, when a sealer is answered for the epoch,
or when the lease is seen above it; an unreadable or surviving mark only
makes the claim wait its TTL, never claim wrongly.

**Amended 2026-12-24** (ownleaseback): a self-sealed holder that takes its own
lease back with no rows of its own epoch keeps naming the older tail that the
lease named, unless the log is proved to carry it, and its gate re-ships that
tail from its own store. And no marker says that there is no tail while the
backup tail stored on the claimant still has a row that the log lacks. Before,
the lease lost the name of the tail: a claimant whose upload was cut twice, and
which a competitor sealed each time without getting the lease, uploaded the
marker "no tail"; every member dropped its copy, and the rows of the dead
holder were left in a store that no lease named. In doubt the tail is named:
that costs a later claimant a question, or a second upload of rows that the log
skips. The backup watch, which reads the lease between two such claims, keeps
every stored tail while the lease is the node's own; it discarded the tails of
all epochs when the role was of another epoch than the one the lease named. If
the named tail is neither stored nor proved to be in the log, the holder asks
the members that the lease names before it claims, and waits for them as any
other claimant does (`status` names them, and an operator can abandon the tail).
With P2P off a node can ask nobody. For the tail of a group's own tenure it
waits, until an operator abandons it; for the kept rows of a hold, which exist
with P2P only, it claims, leaves the marker silent, and no renewal drops the
name. (If that node then starts again and re-adopts the lease at the same epoch,
the next renewal does drop it: after a restart the rows may be in its journal.)
Still open: a lease has room for one tail. Taken back with rows
of its own epoch *and* an older tail, it names only one of the two; and when the
named tail is proved to be uploaded and the stored one is of a newer epoch, it
names this node alone, not the other members that keep that one.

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

**C1-1, when a doubt ends (2026-12-23)**: a conflict on a lease write proves
that the object had another version when S3 answered, not that the write never
lands: the store's client sends a request again after a server error (5xx, 408,
409, 429), the answer is the last one's, and an earlier one lands once the
object has the version it names again. A waiter that registers in the lease gives it
another tag, and when it withdraws, the old body and with it the old tag are
back. So a lease write that was not answered with success stays in doubt until
S3 is seen with a version that it can no longer replace: another renewal, claim
or `config_version`, never merely another tag. Until then
- the version a reconfiguration would leave stays a constraint on
  acknowledgements;
- a holder whose release is in doubt stays fenced, until a renewal of its own
  lands or the lease has run out;
- a clear of an inherited mark is sent again over the body read, and no lock or
  delegation is granted.

The price: when S3 goes away right after a release got no answer or a conflict,
and a continuation epoch forms, nobody can tell whether the release landed. The
holder waits, fenced, until its lease has run out and then gives it up; nobody
holds the epoch from then on. The node that gave up refuses every write at once
(`EROFS`; `status.epoch.writes_stopped` and one log line say why). The other
members don't know it: a write there is sent to that node again and again for up
to 2 x TTL, and then ends in an error whose outcome is unknown. So the whole
group writes nothing until S3 is back, however long that takes. Nothing
acknowledged is lost, and writing starts again without an operator once S3 is
back: the node that gave up closes the epoch and claims its lease again, and a
write still waiting on another member goes through.

A holder of the epoch itself doesn't wait, as no renewal may go out there, nor
does a node whose lease has run out by its own clock before the first read. If
the lease read is the held one but for the nodes waiting for it, it sends the
release again over that read, three times at most; else, and after that, it gives
the lease up. The body read becomes the held one first, so the next read is judged
against the body the last release replaces. Of several releases under way only
one can land: a released lease is no version any of them names.

So does a shutdown outside an epoch whose release met a conflict, as S3 has just
answered: another node registered in the lease, perhaps to follow this one. Given
up there, the lease would have to run out first. After a release that got no
answer a shutdown still gives up at once.

A node whose release is in doubt when an epoch opens, and which doesn't hold that
epoch, can't renew either. As long as it reaches S3 it ends the doubt the same
way: at each look (after 250 ms, then 500 ms at the default forward timeout) it
releases the lease it reads, if that is the held one but for its names, and goes
on waiting otherwise. Once one lands, the lease is free and the node closes the
epoch. Without S3 the price above stays.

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
through any number of re-ships; judged by that exact identity or by the log's
own outcome for the row's rid, at every segment, at put time and at a rebuild,
never by the highest identity named: a tail is re-journaled in order but
shipped in no order), when a marker's `TailFollowsThrough` says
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
to say singleton, and every closed configuration covered. The journal position
of a flip is kept until the lease's configuration changes; a test that turns
back before any change ends the flip only once every row is answered alone
again, so never while a listing is out, in doubt or waiting to be sent (a later
flip then marks its own position). Nothing is answered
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
  voided. A live generation is also held through this node's own journal rows of it
  right above the log's index (`read_generation_seeds`): their effects are in the
  store, and a write that a client bases on one after the restart must name it. A
  generation the table ended before the open with no key left here (the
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
- The log never delivers a claimant's own marker to it, and the takeover gate that
  acts on it may never run (the node ends first, and the next epoch is another
  one). A claimant has to be where a node is that applied the marker, so it does the
  same thing, in the same order, with the same code (`Meta::apply_segment_tx`):
  strand, note what the log says, orphan and abandon rules, member rules. When the
  marker lands, only the position moves and the marker is kept
  (`Meta::ack_own_marker`): what it says is not noted before the strand, which would
  take a row of the own journal for settled. The kept markers are applied, oldest
  first, by the first segment of another epoch, by the next gate and by a rebuild,
  each before its own work (`Meta::apply_own_markers_tx`). An ordinary segment looks
  for none, and no commit is published while one waits. That wait ends: every claim
  has a gate, and an own marker that turns up in the log after it is applied before
  the next publish.
- The gate does not apply the marker of its own claim this way, but around the tail
  it re-ships, and differs in what is this node's alone to do as the holder. It
  drops own rows no archive or client ever had an answer for, instead of keeping a
  copy. It puts the tail in the place of committed entries, which a replica keeps
  until the log carries them, and queues a streamed one that the tail does not name:
  this node may hold the only copy. It queues own rows of a generation the log lists no grant of, which this
  node would ship ungranted. A generated test compares all a node stores
  (`own_marker_tests.rs`).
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
stay. Amended by
[ADR-75](#adr-75-an-eio-from-a-forwarded-write-may-still-land-a-holder-dark-from-its-commit-past-the-requesters-deadline)
(such an `EIO` may still land). Amends invariant I4 ("an `EIO` told means the op did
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

**Amendment (the gate-stopped holder).** A node that holds a non-stealable
stream as a delegate and then takes the lease runs a takeover gate, which marks
the stream ended at the gate (`deleg_ended_at_gate`) and stops it: the counter
is the log's index of the stream, the rows above it leave the journal and
replay by rid as root rows, and the gate ends the generation once it opens
(after the read-delegation quarantine). The old comment that "the next root"
ends it holds for a stealable stream only: a node deposed before its gate
opened leaves the next root a live non-stealable generation that only its
holder may end, so an op of another node under it was held for ever
(`HolderUnreachable` answers, each refreshing ADR-77's hold; sim
`sticky-s4-root-restart+s3ack` at the lease-reads arm, seeds 166, 215, 1128).
The holder ends it, by the existing release: a node that does not hold the
lease, whose stream is non-stealable, stopped, marked ended at the gate
(the mark read failing closed) and still holds subtrees, queues a whole
release of it (every event, level-triggered on the durable mark: a restart
installs the stream stopped again, a command that ran out of time is made
again; reason `deposed`). It goes once the stream is drained as any release's
is (nothing in flight, not refused, `streamed_through` at the counter, no cap
or lost dependency), rowless at the cut the counter names, to the lease holder
it learned; a stopped stream's release is rowless and whole. An op parked in
the stopped stream is not in flight: the stream takes no op up again, so a
release that waited for one waited for ever, and the subtree was blocked for
all nodes (sim `root-busy-backup-gap` at the lease-reads arm, seed 22). The
parked attempt never ran (an earlier one of the same rid is a row, which the
drain waits for), and the release hands it to the root: this node's own is asked
there with what it follows, another node's is told who the root is. The note is
offered again, with a back-off, to the root the holder names until the root
ends the generation (the first note may reach a node that is not the lease
holder yet), never to the node itself: on its own tenure the gate is the only
end, so a node that regained the lease does not release. The root takes a
note as it takes any rowless release: it ends the generation only once its
cursor has reached the cut (`Drained(cut)`), never past a row it lacks; the
rows the strand took out of the stream are not in it, so the cut cannot end
the generation past a row the holder still owes (they replay by rid, and the
dedup by rid makes a retried op of the requester run once). The root does not
end, abandon or expire a live non-stealable generation by itself, and ADR-77's
hold is unchanged: the op is answered once the generation ends.

**Amendment (one outcome per inbox rid, 2026-12-22).** A root that is told a
rid was refused may have answered its client, so no stream row may run that
rid afterwards. Nothing at the append can undo an execution, so the safety
rests on this chain, which keeps the row from existing:

1. *Sent to a designee first.* A requester raises `touched_gen` before a
   forward leaves (`send_forward`), and its inbox batch carries it
   (`inbox.rs`, the batch's `touched_gen`). The root's drain halts, and never
   refuses `EROFS`, a touched op under a non-stealable grant
   (`inbox_halts_touched`). Pins:
   `a_batch_after_a_forward_says_what_the_op_touched`,
   `the_inbox_drain_halts_a_touched_op_under_a_designation`.
2. *In the inbox first.* `inbox_enqueue` marks the record `inbox_ever` before
   any batch is written; a later forward tombstones the batch first and says
   `inbox_ever`, and a designee of a non-stealable generation refuses it
   unexecuted. Pin:
   `a_designee_refuses_an_inbox_ever_forward_whatever_its_route`.
3. *The requester forgot* (a restart, a replay, an older incarnation, an
   evicted record): the rid is `TOUCHED_UNKNOWN` and `inbox_ever`, so both
   rules above apply. Pin:
   `a_batch_after_a_forward_says_what_the_op_touched` (the forgotten case).
4. *The executor is new* (a designee or root that started from a commit): both
   decisions read the message's own fields, never a local history.

Should a row arrive all the same, `apply_delegate_tx` appends nothing from it
on: the generation's cursor stops there, an error names the rid, `status`
counts it (`append_over_refusal`), and the operator ends the generation with
`repair abandon`. The drain does not wait for the ex-holder's stream: no
known execution needs it, and the wait would cost every takeover. The two
must-fail controls that break rules 1 and 4 (`root_ignores_touched`,
`fence_accepts_unrouted`) turn the stop off, so their oracles still see the
row; with it on they hang instead.

A holder's own refusal of a rid (a settle's `ABANDONED`, an inbox-ever
forward's `EROFS`) can lose to the drain's: the log then holds the first code,
and the holder, which answers another node only from the log (ADR-87), answers
that code.

A drain's refusal covers only `EROFS`. Other codes it logs for an inbox rid
are the op's own verdict at the root, which holds the subtree again only after
the stream's rows are in the log (release and end append them first).

**Amendment (the end of a released stream is a fence, 2026-12-22).** A release
without a row reports the index of the stream's last execution as its end and
hands the subtrees' lock grants back with it. A write still queued for the
store's writer lock would journal above that end. So the end is read by
`Meta::end_stream_at_release`: under the writer lock it fences the generation
(`begin_local` refuses every later execution into it, unwritten, and the op
goes through the core), writes the synced released-whole mark, then reads the
index. A whole release row fences too. The fence is per process; the mark
keeps a restarted process from taking the stream up again. A failed mark
releases nothing and leaves no fence: no end is reported and no grant is
handed back, so a write that arrives then is one of the stream's, and the
release that does happen ends past it. A release of a part of a stream does
not fence.

Worst case, the core blocks for the one transaction that holds the writer lock
and then one fsync of the store, on each rowless release (a capped, stopped or
lost-dependency stream: rare). Neither is bounded by a timeout: a stalled disk
stalls the core here as at every other journal write.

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

**Amendment (2026-12-21): the read-delegation TTL is cut for D10 too.** After
the D11b cut, `read_ttl_fitting_settle_cap` cuts R to `attempts - m - 2001`, so
that an op's attempts outlast the read span, but never below the smaller of the
configured TTL and the default 5000 ms, nor to the expiry margin or less. A
shorter grant only costs renewals. D10 stays `Warn` and is never a refusal:
short-lease configurations cannot meet it without cutting R below the default.
It binds only where D11b leaves more room than D10, such as a long
write-delegation TTL over a short lease.

See: `crates/authority/src/deadlines.rs`,
`crates/engine/src/authority_driver.rs` (`enforce_deadlines`),
[configuration reference](../reference/configuration.md#derived-timings),
[design](DESIGN.md#protocol-bounds).

## ADR-49: A late landing is bounded by what the executor itself can see

> **Amended by [ADR-88](#adr-88-no-error-is-told-while-a-copy-of-the-write-may-still-take-effect-phase-1-core-fences-and-journaled-refusals)
> (phase 1)**: the bound on late runs is no longer the executors' freshness
> rules alone. Every executor judges a forward by its echo (U2/U3's accepted
> residual of a delayed forward: the root, stealable delegates and the lease
> holder included), a copy of a rid its requester decided is discarded once the
> rid is below the requester's published floor, and the outcome row a settle or
> a late copy dedups to is kept while the rid is not dead (U1's "the settle
> finds no row" at 900 s). The rest of U1-U3 (the unsettled `EIO` itself) stands
> until the doubt wait (phase 3).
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
  (six attempts). The op may still land. A settle takes a forward's tombstone
  over only while its PUT is outstanding
  ([ADR-80](#adr-80-a-settle-takes-over-only-a-withdrawal-tombstone-that-is-in-flight)).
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
  deadline would end it while the root can still execute the write.
  *Amended by [ADR-86](#adr-86-a-lock-grant-is-rotated-when-a-write-under-it-ends-in-doubt)
  (2026-12-09)*: the bound was not the settle's own (a withdrawal's give-up
  re-bases the cap, a durable grace and a final ask extend it, ADR-77 and
  plan 43 C7b do not cap it, and the inbox moves the first deadline), so the
  wait is now level: it lasts while the core has the op, with no time end,
  and covers the inodes the op mutates as well as the grant. The bound
  above is kept only for a doubt whose rid the core never registered. And
  the core's finish was not the end of the hazard: a batch whose tombstone
  failed and a forward delayed in transit can still execute exactly under
  the still-renewed grant, so the in-doubt finish now rotates the grant. Latency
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
unsettled `EIO` never executes later**, with the residuals listed below (the simulation judges it by
when the rid runs:
[ADR-81](#adr-81-the-simulation-judges-an-unsettled-eios-rid-by-when-it-runs-not-only-by-its-order)).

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
(2026-12-24: a link newer than the read in hand is evidence like a message,
from the snapshot that shows it until such a read. Before, it counted only
while the link was up: one late request took the evidence back, and a root
that had been told of the peer answered alone again. The cost: after such a
link the root's answers wait for the archive until the next successful
registry read.)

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
  member copy rules all use it. A copy of `e` may begin with rows of an older epoch
  that its holder had taken over. The marker may speak of such a row by its place in
  `e` or by its own epoch, and it stays if either is covered, by `TailFollowsThrough`
  or by `through_known`, also when another epoch is given up, or none
  (`member::CarriedEnds`). (Before, the marker could say that the claim carries `e`
  whole and nothing under the older epoch's own name, because the only node named for
  that one was retired or given up. The members then dropped the row, or queued it to
  run again on top of later changes.) Q1: the operator's `repair abandon --epoch`
  is accepted after partial answers: the claim completes with what
  answered, the marker writes `TailFollowsThrough` and `GroupAbandoned` with
  that `through_known`, and what the missing member kept above it replays by rid
  when the member returns (the alternative, retiring it, loses its rows
  silently).
- **Open: a first try that comes back after its repeat.** A change can sit unconfirmed at
  one backup only. If that node is down at a takeover, the claim goes on without the change,
  the client asks again, and the request runs a second time in the new tenure, behind what
  was confirmed meanwhile. If the lease still names the old tail when a later claim meets
  the node that is back, that claim carries the first try, and the confirmed second one is
  then skipped as done: a confirmed change is replaced by an older one. A rule that leaves
  out what lies above the end of the old epoch needs a proof of that end, and a backup that
  lost its last rows in a power cut answers as if it had them all. So the rule waits until a
  backup can say that it lost none.
- **A hole takes free seqs only.** A record-less span (a hole) says of its seqs
  that they left the journal it was copied from, not that the log has them: a
  deposition moves committed rows out of the journal into the node's member copy.
  A second seal of that copy starts with one hole for all that is gone. No two
  rows of a copy lie over each other: a hole is stored only where the copy has
  nothing, and a row with records takes its seqs from the holes. A claimant drops
  what lies under a hole as a late copy, so a tail in which one lies over a row (a
  copy stored before this rule) is not held: the claim ends and tries again, with
  another member's copy if one answers. `status` names the node, says to keep it,
  and names the rows; it offers no abandon, which would give them up. A claim
  concludes "nobody has anything" only when every member it asked said so: one that
  is silent, or whose copy is in doubt, may have something. Two cases stay
  open in which a claim leaves out confirmed rows of an older tail: the older group
  answers before the holder of the tenure after it, or that holder died before it
  took the older tail over.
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

**Amended 2026-12-26**: of the copies of one place that a claim gathers, the one
with the row counts, never the hole. A hole only says that its source has no row
there. A claim that lost its lease write leaves the tail it had gathered in its own
store, with the holes. If the next attempt heard another node that had such a row,
the hole won twice: in the merge, where the claimant's own copy came first, and in the
store, which took the row for a late copy and still said that it holds the tail. The
claim went on without a confirmed change and without a word. Now the merge takes the
row (`merge_copies`), and so does the store where it adopts a tail
(`backup_adopt`), in both directions: a hole of the new tail does not
replace a stored row either. A wider hole keeps what is left of it. A row that the
log has, or that a `DropHeld` took back, stays a hole. The stream of a living holder
keeps the opposite rule: its journal had the row, and has it no longer. A claim also
no longer counts a hole beside a live row as a divergence. Not covered: a row for
which every copy that answers has only a hole; and, as before, a change that its
client has run again under another identity, whose outcome has been trimmed since:
an old copy of it that a claim gets is journaled late.

**Amended 2026-12-24**: the tail that a claim collected stays with it when a
segment of an epoch between the tail's and the claim's arrives. Before, that ended
its hold on the tail as it does for a backup, and the takeover went on without the
confirmed changes. The claim notes durably which tail it carries before it writes
the lease (`claim_tail`), so this holds after a restart too.

**Known limit** (open): a claim that collected a tail which its lease names as a plain
one, and rows of the epoch after it, and that starts again between its lease write and
its upload, finds only the later of the two in its store. The confirmed changes of the
older one are then left out; the members' copies stay. It takes two takeovers in a row
and that restart. The ignored test
`a_restart_finds_both_tails_that_a_claim_collected` shows it.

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
the store's own append decides whether the hold reaches the tip (`Replica::backup_adopt`, the m12tail transaction-level check: the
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
`kept_force_wanted`; no command forces it: `repair abandon --epoch` takes no `--force`). A two-epoch union's lower epoch may be written before the upper one ends the attempt: no role, no seal,
idempotent on the retry, trimmed by the next higher-epoch segment. Residual, unchanged: `core/seal_tail.rs` answers a stored tail
only for the epoch and the one role that match, and a two-epoch install's role is the upper epoch's, so this node's stored copy of
the lower epoch is not answered to a later claimant of a union (member copies and the kept streams are); the role answers of a
single-epoch union are no longer cut once it is stored contiguous. Under an operator abandon of the other keepers this copy is the
last one: follow-up, per-epoch roles or answering from the lease's named union.

**Amendment (2026-12-24)**: a plain claim does not go on past a number that no
answer covers and the log lacks, when a copy has rows above it. A copy is
contiguous when it is kept, so such rows were committed over the missing one.
Before, a debug build stopped at an assertion, and a release build made the
claim without the rows above: a second backup that nobody had restarted, with a
copy trimmed too far, was enough. The attempt now ends before anything is
written, and the next one asks again (`kept_gap_waits`). `status` names the
number, the nodes with rows above it and those that have not answered. It
offers no `repair abandon`: that gives up the rows above the gap as well.

**Amendment (2026-12-26)**: a row that the log carries under its name
(`TailOf`) with the same records is not journaled again, also when its outcome
is gone. The outcome of a request is trimmed some time after its requester is
done with it (900 s by default), the name and the fingerprint of the records
stay. The gate asked for the outcome too. If a lease still named the tail of
the epoch before after that time, the next takeover read that tail again, and a
member that had not yet applied the log answered with its old copy of a row.
The gate then took the row for a new one: an old rename or write took effect a
second time, over newer ones. The name is looked up in the claimant's own store,
which has applied the log up to the claimant's own marker, so nothing of an
older epoch comes after it.

The name alone proves nothing: a holder that lost the end of its journal in a
power loss can give a number out again in the same epoch. A row whose name the
log has with other records is journaled, unless its outcome may have been
trimmed (`Meta::outcome_trimmed`). Then nobody can tell whether the log had it.
Written, it could take effect twice; left out, a confirmed change could be
lost. So the gate stays shut, `status` names the epoch and the rows, and
`reship.tail_diverged` counts (`tail_row_unproven` in the core). It takes a
power loss, a number given out twice and a lease that names the old tail for
longer than the retention, so it should be rare. No command ends it: the data
folders have to be kept. A node that never takes up an epoch again of which it
may have lost rows would rule the case out.

Not covered:
- A request that the log has only from another row, a retry that ran under a
  name of its own. Once that outcome is trimmed, nothing in the log shows that
  the first row is done.
- A row that this node itself appended for a delegate goes by its outcome alone
  when it is journaled again. If the log has it from a re-ship and the outcome
  is trimmed, it is journaled once more.
- A row without an outcome (a grant, a release, a leave) counts as in the log by
  its name alone. If the number was given out twice, it can be left out.
- A member drops its copy of a row by the name alone. If the number was given
  out twice, it drops the copy of the change that the log lacks.
- A store loaded from a commit without the log's facts does not know the names.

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
lone row is found in doubt asks for its commit through the core by its rid, as
a gated close does, not `EIO` (ADR-110).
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
the order 7, 9, 8 and the budget-0 rule). Amended by [ADR-87](#adr-87-under-acklocal-another-nodes-write-is-acknowledged-only-once-it-is-in-the-bucket-or-on-a-group): the answers are
final only to the holder's own clients. Replaces the 30 s-window recall of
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
  operator abandons it; its own clients' answers are final and nothing is rolled back. An
  inbox-only writer into the subtree gets `EROFS` where fence rule C9 applies.

**Consequences**: a far writer's own writes run at its node's speed once a window and a
far dwell have passed (another node's writes into its subtree wait for the archive or
an epoch group, ADR-87); the first ops of a new subtree wait for the grant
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
the order 7, 9, 8). Amended by [ADR-87](#adr-87-under-acklocal-another-nodes-write-is-acknowledged-only-once-it-is-in-the-bucket-or-on-a-group): a peer's forward under the stream is not
answered at local speed. Amended by [ADR-132](#adr-132-a-root-that-a-peer-could-back-takes-no-sticky-grant-of-its-own):
only a root that no peer can back takes the grant. The numbering follows the landing order (ADR-54 is step 7,
ADR-56 step 8).

**Context**: after [ADR-50](#adr-50-a-root-answers-alone-only-when-one-roster-object-lists-no-write-eligible-peer)
a root with any write-eligible peer and no backup acknowledges its own ops at the
archive (an S3 PUT each). The root that writes most of the data paid that on
every op; its own subtrees are exactly the ones a sticky grant makes local.

**Decision**:

- **Placement proposes the root.** The walk that proposes a sticky subtree to a
  far dominant writer also considers the root itself, by the same dominance
  rule, and only while no peer could be its backup ([ADR-132](#adr-132-a-root-that-a-peer-could-back-takes-no-sticky-grant-of-its-own))
  and the root's own ops commit by the archive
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
  (`root_own_answers`) to the root's own clients; a peer's forward under the stream
  waits until the root has shipped and applied its row, or its epoch group holds it
  (ADR-87). The root's own path never executes a key of its live own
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
  unshipped root rows; of those only the ones on the stream's keys matter for the
  honour (rows on other keys commute: the ship plan's own argument). That holds
  for applying them, not for what a program saw: an op waits for the others too
  ([ADR-101](#adr-101-an-own-stream-op-waits-for-every-peer-append-its-client-could-have-read)).
  The rule has four parts:
  - *R-H (honour).* The stream is honoured when, and only from when, (a) the
    archive carries its last `DelegateNode` record, and (b) no root row at or
    below that record is unshipped whose keys resolve to the stream (per key, by
    ownership: a held row in `/` neither delays the honour nor ends the grant;
    ops do wait for it, ADR-101). After (b) holds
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
  after the release row, and the path runs only once the takeover has applied
  the log to its head. A stream of another node that the log lists with no
  subtree left (its holder's release row is in the log; the root that appended
  it was deposed or restarted before its end shipped, or the gate that appended
  it ended nothing) is taken on by the usable root as a recall already drained
  at the log's index and ended by the same step 10 (`root_progress`); the cut is
  the log's index, read fallibly (an unreadable index or group leaves the stream
  for a later sync, which the install-retry timer brings; an index of 0 is never
  ended, counted as `released_no_row` in `status`, and unreachable but for a
  corrupt stored index), which holds the holder's last row, so no previous root
  is sealed; the gate takes it on at the open, not before; the operator's leave
  of the node waits for that end, as the node's own leave does. A grow of such a
  stream that the log carries before the release row and the holder saw after it
  (WP6.2b) leaves a subtree listed at the holder: the holder installs nothing
  for it, protected by `handed_back` or the durable released-whole mark (cleared
  only by the segment that carries the end), not by `delegate_idx <=
  log_stream_idx` alone, so an end the successor streams ahead and that strands
  is safe. The takeover's table-wide lock quarantine covers a lock the holder
  granted under the stream. A re-adoption of the node's own lease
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

**Consequences** (until a backup comes up, [ADR-132](#adr-132-a-root-that-a-peer-could-back-takes-no-sticky-grant-of-its-own)): the root's own ops in its subtrees run at local speed after one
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

**Amended (2026-12-22, an own-stream op waits for the appends it rests on)**:
no op of a stream runs on another node's row that only this node's journal
holds. Before, a root with its tenure counted a peer's row as reached as soon
as it had appended it. A deposition takes the append back but keeps the own
stream's answered row, so the new root met an answered row without its cause: it
refused the stream until the peer's row arrived, and if the peer's stream ended
without that row, the answered op was lost.

- *In the log* means both: this replica's index of the row's stream has reached
  the row, **and** no append of the stream up to it is left unshipped in this
  node's journal. Neither is proof alone: the append itself raises the index,
  and a strand empties the journal (it lowers the index in the same
  transaction). An append that the root's group holds, under its own tenure,
  counts too.
- *An op waits for* the rows its `deps` name, and for any append that touches
  what it acts on, however new. The `deps` of this node's own op name, beside
  what the session names, every append of another node's stream that the store
  holds unshipped when the op is submitted (a row is readable only once it is
  applied, so the op's client can have read those). They count against the cap of
  the `deps` as any stream does ([ADR-69](#adr-69-an-op-whose-causal-past-overflows-the-stream-table-is-held-at-its-requester) holds an op past it). A newer
  append does not hold the op, so a peer that never stops writing does not either.
- *The root's own rows outside every stream* count like appends: a deposition
  takes them back too, and whoever read one can write in the subtree. An op waits
  for those that changed a name or an inode and were journaled before it
  (`deps.pending`). A refusal or a record of the lease's holds nobody.
- *If a strand takes such a row back*, the op waits until the row returns. If the
  log ends the row's stream without it, the op is refused for good at once
  (`EIO`, journaled), and does not run on `deps` taken afresh. A row of the root's
  own that a strand took back returns by its rid (`Meta::stranded_causes`): the op
  waits until the log has it, and is refused if the log refused it. (A peer's op is sent back, as any executor does: its requester
  replays its own rows first. A replay is not refused, for this node may have
  acknowledged it: it takes its `deps` afresh, as a replay anywhere does.)
- *When the tenure ends*, the root's own rows stay visible until the strand runs,
  and nothing closes the own stream. So those of a tenure that is over hold every
  own-stream op, whatever its `deps` name (no more are added to them). After the
  strand they are in the replay queue or in the member copy (ADR-57): an own op
  waits, on the fast path too, until each is back (`Meta::taken_back_ahead`), for
  its client can have read one before. Both are on disk, so this holds after a
  restart. A
  replay itself does not wait: the queue runs in the journal's order. What
  only the root's group vouches for is not remembered as shipped: with the
  group's proof gone, the row counts again.
- *An op that already has an outcome* is answered with it and waits for nothing.
- *At the ship*: a row that waits for its chunks (ADR-94) keeps back every
  journaled row of another stream whose `deps` name it, as it already keeps back
  its own stream's later rows and whatever shares a key with it (`store::held`).
  Before, such a row shipped ahead of its cause when the two shared no key.
- *Where*: one rule, `Meta::stream_premise`, judged where the row is journaled
  (`Meta::begin_local`, under the store's writer lock), whoever executes. The
  core asks it first and parks the op. The fast path is stricter: any unshipped
  append or change of the root's own sends the op to the core. Refusals, releases and cuts run no op and do
  not wait; any other row of the stream that comes without its op is refused. A
  peer's op waits at most as long as any parked forward may and is then sent back
  to its requester, which asks again until its own deadline.
- *What gets slower, and when*: the root's own ops in its own sticky subtree,
  while a peer writes in **another** subtree, or anybody changes something
  through the root outside every subtree: they wait for the latest such row to
  reach S3, even when the two are unrelated. The measured cost, and why
  the rule is not narrower, are in ADR-101. A root with a backup has no own
  stream (its ops wait for the backup), so the rule never applies there. (By the
  rule, a peer that forwards ops into the root's subtree and also has a stream of
  its own waits in the same way; not measured.)
- *When S3 is unreachable* and a peer has written since the last ship, own ops
  wait until S3 is back, their premise is settled by a new root, or their deadline passes;
  before, they were answered at once. An op whose deadline passes is refused for
  good (`EIO`) without having run, and never runs later. Each waiting op holds
  its caller's thread until then.
- *Seen in* `status.held.waiting` (how many ops wait, the oldest change that is not
  in the log, and what repairs it) and `status.delegation.deps_waits`. An op that
  fails at its deadline logs a warning with the change and the repair; the error
  itself can only be `EIO`.
- *Rejected*: ending the peer's stream by a forced abandon (it cannot be made
  safe); holding an op while **any** append is unshipped (under a steady peer
  there always is one); waiting only for the rows the op itself touches or
  names (ADR-101).

*What stays exposed*:

- A row answered before the upgrade, on an append that had not shipped, until
  that append ships.
- A client that reads a row in a **peer's stream** at the root, and writes only **after** a
  deposition stranded the row, or the log ended the row's stream without it: that
  lowers the session, so nothing orders the write after the row. Every write that takes its `deps` from the session is
  affected, not only the own stream. The peer still has the row and streams it
  again, unless its stream has ended without it.
- Such a read is meant to wait for the row's commit (`Meta::durability_pending`).
  It does not when its wait runs out of budget (a default read is then served, a
  strict one fails), or between the loss of the lease and the strand.
- A row of the root's own journal (an op outside every stream) records no `deps`.
  It ships ahead of a row that waits for its chunks, also when its client had
  read that row at the root. (To record them would keep every later op of the
  root's back behind one chunk that does not come: ADR-59 lets them pass.)
- An op submitted after a strand whose cause, read before it, is refused at the
  replay (a conflict copy keeps the content): it runs then, for nothing says that
  its client read that row. (One submitted before the strand is refused.)
- A replay in the own stream names the rows recorded when it first ran. One that
  first ran outside every stream recorded none, and waits for none.
- **Open defect**, in every stream and not only the own one: an op that was
  waiting elsewhere (sent to a root that is gone, or held for the
  cap of its `deps`) when a row it names was lost, and comes to the own stream
  after that. It takes its `deps` afresh (`Core::hold_for_lost_deps`), which
  forgets the row, and its client can have read the row before it submitted the
  op: the effect is then in the log without its cause.
- A deposed root asked to seal a peer's stream answers "nothing held" while the
  append is still in its journal, because the seal reads the copies and the
  strand has not run (`Core::on_deleg_seal`). No own-stream op answered under
  this rule rests on that row; the reads and older rows above can.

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
ADR-59 part B: a drop never takes a handover back. A drop rolls back only rows that
need the lost content (a manifest, a truncation); a release row or a grant that
depends on such a row is redone in place. And the holder, the root's own stream
included, journals its release row for a handover only after its held rows: the
release waits for the drop. The root's cleanup for a retired release row
(`handover_after_drop`) guarded a case that a drop does not have; it is removed
(2026-12-22). `+lost-chunk-held` sweeps requests for a handover that meet a held row
(428 of 500 seeds have one).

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
  the rid that a drop could roll back. *Amended 2026-12-23 (ADR-109)*: an op in
  a directory whose delegation has ended, while the end is not in the log, may
  have run at the delegate, and the delegate may go on with its stream after a
  takeover. There, and for a file that the root does not have, the refusal
  observes the directory's row of the delegation table and ships after the end;
  it still waits for nothing else. A dropped-code settle refusal keeps its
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
  inside its window** ([ADR-78](#adr-78-a-client-settle-on-the-lease-path-keeps-probing-reachable-nodes)
  extends the probe to a settle on the lease path of an open epoch) (Q2's bound kept; the rule found by the re-review of the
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

**Amendment, 2026-11-28 to 2026-12-01: three oracle corrections, O1 to O3**
(approved by the user; each makes the judgement of a run's reachable window
stricter about what the requester could do in it, never looser about
integrity; the oracle is the sim's, no product code). They sit in `judge_runs`
and the reachability history (`sim/reach.rs`):

- **O1, slow replies hold a root's answers back.** `FaultKind::SlowReplies`
  holds every answer of the lease holder back by its delay (the bus tells the
  oracle). A root or delegate run counts only if its floor still fits after
  what the delay holds back: the least over the asks of the run, a forward
  timeout `T` apart, of `k * T` plus the delay in force when ask `k` is
  answered; a delay that lifts soon after the run began is credited at most
  `T`. A run held back past its floor but not past the run itself ends `no
  sequencer in time` under the ask-cycle cause, in the floor column, where it
  used to end `isolated`.
- **O2, a requester that was the sequencer for a moment needs the ask cycle
  too.** `Via::Itself` had floor 0; it now has the root's floor.
- **O3, a claim by TTL waits for its promise check.** A takeover of a live
  lease by TTL passes only if `f` other roster nodes promise; a node in an
  open epoch, retired or flushing its journal refuses. The claim is done no
  earlier than the first instant `f` other nodes could promise (an upper bound
  on what the product's check can count).

The class counts after them, and the classes the user accepted (F 8, F-cl 2,
G 0, and the tracked settle-ask/inbox class, 4, to be fixed in M1.5), are in
plan 46 section 12 and PROGRESS, "M1.4 exit, close records".

**Amendment, 2026-12-08: a root fenced in release doubt is no root until it
could resolve it** (`Q-ORACLE-DOUBT-ROOT`; decided by the user 2026-12-08,
counted in a column of its own; a relaxation of the oracle, no product change).
A lease holder whose release CAS got no answer and whose re-read failed stays
fenced (`release_unresolved`, ADR-85): it executes nothing until a lease read
and a renewal CAS of its own land, or it gives up at its honour end. I4 counted
it as a reachable root as soon as its S3 path healed. In the late-applied labels
at slow lease reads (0.8 to 1 s per GET) the path heals 355 to 952 ms before
the give-up, less than one lease read, so the node could never sequence in the
span the oracle credited (diagnosis: seeds 169, 1144, 1204, 899, 1597, 582 and
the lock label's 106). The rule, for the I4 judgement of an unsettled `EIO`
only (`Reach::classify_unsettled`): when main's judgement finds a sequencer
reachable while a holder's release was in doubt in the window, the window is
judged again with every lease holder in doubt fenced (no root) until its S3
path has been up for one allowance since the later of its cut-to-up
transition and its doubt's start: the cap of the look back-off
(`deadlines::release_reread_retry_ms`, 400 ms in the simulation), a lease read
(`2 x s3_latency_hi + the slow reads' extra`) and a CAS (`2 x s3_latency_hi`):
1,560 ms at lr, 560 ms without slow reads. The ask-cycle floor of 2026-11-13
then applies to the run that starts there, so the effective excuse is the
allowance plus `root_floor_ms` (about 230 ms): about 1,790 and 790 ms. A
sequencer found by the fenced judgement is the verdict (still a violation, as
for 1204, where the lease path was reachable earlier); none found, the `EIO` is
`no_sequencer_in_time` with the cause "holder fenced in release doubt". A
holder that stays in doubt past the allowance with its path up is a root again
(a violation). An epoch holder is never fenced (the product gives a release in
doubt up at once under an epoch hold; a view saying both fails the run).
Partial S3 faults (scripted rules) are no cut: the path counts as up, the
strict side. R2X's dark holder, the S4 sub-window and the rows' roots keep
main's judgement. Ratchet column: none of the configurations of
`m03_the_configurations_at_zero_violations_stay_there` measures any (seeds
0..99); the sweeps count it per seed (`SWEEP-DOUBTROOT`). Measured on the
prototype (2,000 seeds, flex-tight* at lr): 58 of 424 failing seeds' first
violations relabelled, 41 seeds passing outright; at plain 2 of 58 (late-applied
seed 319, nocut seed 1755: the holder's doubt covered most of the root's run, the
rest was under the ask-cycle floor).

**Amendment, 2026-12-20: a root run counts only if the root could commit its
settle answer** (decided by the user 2026-12-20; a refinement of the oracle,
no product change; seed 865, diagnosis in the job notes). A restarted root
decided and journaled the `Abandoned` refusal of a settle in 6 ms, but its
reply stayed `Held` for the archive commit, which queued behind a renewal
round in flight on a slow S3 (0.8 to 1 s per request); the root crashed 436 ms
into the run the oracle counted (floor 230 ms: the ask cycle only). The rule
(`judge_runs`, `crates/authority/tests/sim/reach.rs`): a `Via::Root(n)` run
`[from, to]` counts toward "a sequencer was reachable" only if `to - from` is
at least the ask-cycle floor, the slow-replies hold-back, and the slowest S3
request of the run's configuration (`s3_latency_hi_ms`: the answer's commit is
a write, which the slow lease reads do not slow), plus, when `n`'s latest view
since its last attach (the current incarnation's; none yet counts as idle) has
`BUSY_JOB` at `from`, that job's slowest request (`s3_latency_hi_ms +
lease_read_extra_ms`: it may be a lease read or renewal). No new constant. At
lr that drops root runs under 0.36 s, or under 1.4 s with a job. A shorter run
is `no_sequencer_in_time` (cause "root run under one settle commit"; the
ratchet counts it with the floor causes). Safety: the rule only drops runs too
short for the product to commit a settle answer; an unsettled `EIO` is
availability only, and the journaled `Abandoned` row dedups any later copy, so
the op cannot take effect twice. Consequence, stated: a busy root alive about
0.4 to 1.4 s at lr that never answers is unflagged (the job may have lasted
the run); an idle root alive 0.36 s or more, and a busy one alive 1.4 s or
more, still are flagged. A window with a dropped root run and a release in
doubt is judged again with the fence, as before, so a lease path only the
fence uncovers (seed 634) stays a violation. Delegates, lease-path and
`Itself` runs, and the ceilings are unchanged.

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
  (or ships it) records what was dropped ("What was dropped" below), holes its member
  and backup copies and strands what it was streamed of it. The record in the pre-S3 stream
  does none of this, also when the stream says it is committed: if the holder dies
  before the log has it, the drop never happened, and a member that had given the
  row up at once answered the next claim without it, or left out another member's
  copy of it: a confirmed change was lost. What the holder streams after it applied
  the drop lands on the dropped row at most until the segment is there, which takes
  that row out from under it. The takeover's re-ship gate
  skips a retired identity (`tail_retired`) and a `DropHeld` the log lacks
  (`tail_drop_fenced`: its dropper lost the lease before deciding, the drop
  never happened); any outcome of a rid, a refusal included, is done.
  **A retired copy is a hole wherever it is served**: the kept merge pushes a
  retired copy among the copies as the record-less span it covers (a member
  that applied the record serves it so), so its sources do not disagree about
  it and the rows above it are not past a gap; the backup tail keeps one hole
  per span, never shrinking a wider one a resend repeats.
  **What was dropped is known by its request, not by its number.** A root that lost
  the end of its journal in a power cut gives those numbers again, and a member may
  have the rows of before. By number alone, a dropped change came back from a copy that
  had it under another number, and a confirmed change went without a word because
  another one with its number was dropped. So one function (`dropped::drop_says_tx`)
  is asked with the row, wherever a row is held, shipped, taken in or left out:
  - *Dropped*: a drop in the log names its request, and the row is from before the drop,
    by its number, or it writes content that the drop gave up. (What the drop took along
    the dropper runs again under the same request, but only once the log has the drop.)
  - *Another change*: it shares a number with a dropped change and has another request,
    or one of the two requests is missing. It is never shipped from that copy, for what
    came later was made without it. It is kept aside with its content (`kept-aside`),
    with an ERROR.
  In a delegate's stream only the number and the request count: the record has the lowest
  index that it takes out.
  **All numbers of a dropped change are done.** `DropHeld` names a transaction by its
  first number. `DropHeldSpans`, right after it in the same transaction, says how far
  each reaches. A claim takes these numbers for present, or it would wait for changes
  that nobody has. A log or a store from before that has the first number only, and no
  request beside it (an empty value): it is read as it was, and such a claim waits. A
  program that does not know `DropHeldSpans` stops at the segment. So all nodes are
  updated together, and there is no way back after the next `drop-held`.
  A takeover that checks the end of the tail it claims (`tail_claim_short`) passes over a
  number that a drop in the log names, with a warning, and goes on with the ones above it.
  **What a drop took out is named until the log has its outcome.** The dropper runs again
  what the drop took along, and makes the copy of the lost write, but it may be gone for good
  before that. So every node that has the drop from the log, or from a checkpoint, remembers each
  request that the drop names (`dropped_along/{rid}`), and with it the change, if it had a copy
  that the drop took out (not of the lost write itself). For a row of a delegate's stream it does
  so when it applies the drop, not when the stream ends: the root's drop names such a row by its
  number in the root's journal, and `fills` says which place of the stream that is. The first
  outcome of the request in the log ends it. If a later root's log has none (for the drop of a
  stream's holder: once the stream has ended), the change is kept aside with an ERROR; a node
  without a copy keeps the request alone, until one comes (from the replay queue too, where nobody can tell
  whether it is older than the drop). A copy that waits is counted with
  the rows that this node holds for others, so it does not leave with it: the refusal names the node
  that is to run the change again. That wait ends without the requester: if it does not come back,
  the dropper settles the request (`drop_held_await`, at most the client deadline), and the copy is
  kept aside as refused. So a claim that takes the dropped numbers for present never goes through
  without a word. A clean drop leaves no trace, and if the
  change is run again after all, the entry goes. Outcomes are trimmed after a while: where
  one may have been, the node says that the change may be in the log, not that it is missing.
  A transaction without a request is not named by anyone. It changes no file: each one that does
  completes a request, its op's or one of its own (`spec::runs_again`, `Meta::finish_local`). So
  these are grants, their ends and notes on requests.
  **Still open**: after a power cut, an older copy of such a change that lies above the
  drop's number is taken for the one that was run again, and is shipped. Only the number
  of the process that gave a row its number can tell them apart.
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
follow-up above closes it). A claim can meet, at
one seq of the tenure, a hole in the holder's sealed tail (rows it shipped
ahead of a held one) and a live transaction in the claimant's own member copy,
both of rows the log carries. The merge counted that as a divergence
(`kept_diverged`) and the claim waited until a ship covered the copy; with a
holder that died right after that ship it needed `--force`. Since the
amendment of 2026-12-26 to ADR-51 the row wins over the hole, and the claim
goes on (pinned by
`a_hole_and_a_logged_copy_at_one_seq_do_not_delay_the_claim`).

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

**Note (2026-12-02)**: the sim's refusal excuse for a drop-held's own-stream
observers (`dropped_observers`) was never wired at run level, so it excused
nothing; it was removed and the check stays as strict as it was. Only the
`strict_durability` subtraction of `observed_dropped` remains.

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
  `claim_release_rowless`). A row that could not be written is tried again and
  the end waits for it, at most `drop_held_await`, then the end is rowless and
  counted. The stream's kind is what the raw table lists, with this node's own
  cuts still in it; with no subtree listed the kind is unknown and taken for
  non-stealable, for the row and for the expiry (none is armed). Rows the
  tenure has not committed are no reason for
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
- **A stream with a hole** (a rebuild of the holder's replica took a row that
  the log lacks, and queued its operation to run again) has no other end than one
  below the hole: the root takes no row above it, and its index cannot be given
  out again, for the root or a backup may have the first row. The holder ends it
  itself (`Core::deleg_find_row_lost`), without a row and with the group's seal,
  as at a capped cut: a recorded backup that has the row gives it. What it
  answered above the end runs again by rid. A holder that claims the lease puts none of
  the rows above the hole into the log (`Core::gens_with_a_hole`): the gate
  strands them with or without a predecessor's tail, and the claim has no
  release row.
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
  once: `node N holds a sticky grant on <dirs>: start it, ...; only then run
  repair abandon --node N first`. (It says what is lost if N never comes back:
  an operator read only the command before.) A sticky or designated generation has no expiry (`arm_gen_expiry`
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
waits for every own generation to end. The same rows with no release pending
(the lease in doubt in an S3 outage; met by sim
`far-root-own-appends-dark+lost-chunk` seeds 720 and 817 once the drop they
wait for first takes effect, and needing no drop) stopped the stream
for good: each later batch had a gap at the cursor, and a release that waits
for the drain, or an op that waits for that release, waited for ever. The
root counts such rows with its next batch, which goes even when it is empty
(`root_own_rows_counted`): those the log carries, up to the first row still in
the journal and to a pending release's rows, which stay the rule above's. A
third: a root that held no own stream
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

**Amendment (a leave takes nothing answered with it)**: a self-leave also
succeeds only once nothing of the node's own is left that the log lacks: its
journal, its chunks, answered operations waiting to run again, and operations
another node answered. The mounts' mutations are held back for that last look.
Before the retirement is sent the node notes durably that it may be retired;
while S3 has not said how it ended, the node runs no mutation, joins no epoch
and acknowledges no row for another node, since a takeover would not ask a
retired node for it.

**Open**: rows the node acknowledged for others *before* that note, as a
backup, a delegate's backup or an epoch member. The leave neither waits for
them nor counts them. If their owner then loses its disk before it ships them,
acknowledged rows are lost. Waiting alone does not close it, because a writing
owner sends more: the node must first get out of its owners' backup sets.
Until then an operator leaves only with the writers stopped and no journal
backlog on any node.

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
- **The cut's wake under slow lease reads (W2 round 1, plan 46 WP6.6).** With
  every lease GET answering 0.8 to 1.0 s late (`AUTHORITY_SIM_LEASE_READS`),
  R5b's assumption that the segment carrying the cut row is applied when it
  arrives failed in two ways, both leaving a requester's settle to run out
  while the root was reachable (`s4_release_read_recall`, liveness only: the
  op never ran). (1) The requester's own acquisition owned the stream cursor
  during its lease read, so the cut segment sat buffered until the read
  answered, after the root had handed off. An acquisition in `Phase::Get`
  with its read out now leaves the cursor free, as its `LeaseRequest` wait
  already did: the read touches no replica state, and `acquire_classified`
  reads what it decides from at the answer. The initial `Get` (no read out)
  and every phase past the decision keep the cursor; a stream apply during
  the read asserts that no gate is pending. (2) Once this node's acquisition
  opened its view, an op still in `LearnHolder` was routed by the late read,
  which named the old root. `resolve_moot_waits` now takes it (it leaves the
  phase for `WaitingLease` first, as `lease_path` does, so the read it cannot
  cancel routes nothing), and `on_holder_learned` reads again when the body
  is older than the last lease sighting (which includes this node's own tenure).
  Counted `stream_applied_in_acquire_read`, `learn_holder_waits_resolved`,
  `learn_holder_stale_reads`. No timer, window, ceiling, tag, oracle or
  answer rule moved. Two shapes remain (a restarted root's takeover gate that
  cannot ship, and a root that hands off or idle-releases the instant its last
  generation ends); W2 stays open.
- **The renewal's re-read beside the job slot (W2 C3).** A root in a shippable
  takeover gate journals the refusal that answers a settle at a cut
  (`GateSettle::Answer`, RC-2), and the answer leaves only when the refusal's
  segment lands. The renewal of the lease is a chain of the one job slot: a
  swap that loses to a waiter's `wanted_by` edit is followed by a re-read of
  the lease object, a retry swap and, if that loses too, a final re-read. With
  lease reads of 0.8 to 1.0 s (`AUTHORITY_SIM_LEASE_READS`; the conflict
  verify of a lost swap reads too) the chain held the slot for seconds, and
  nothing shipped meanwhile (`sticky-s4-root-restart` and `-merge`, the
  restarted root: seeds 427, 660). The re-read now goes beside the slot, like
  the takeover drain (`S3For::GateDrain`), and the round ships under
  `journal_ship_epoch` while it is out. What authorises a ship is unchanged
  (held, not lost, usable on the honour clock), and a ship of a holder
  that was deposed meanwhile is harmless as before: the segment is
  create-if-absent at the sequence, so it lands below the successor's marker
  (the successor tails it) or conflicts and nothing is acknowledged. The
  rule that makes it safe is a reservation: while the lane is out
  everything that waited behind the old phase keeps waiting, in order
  (`Core::renew_lane_out`: no acquisition, handoff, flush or tail-to-head
  starts, no marker, drain or gate opening, no release, no reconfiguration,
  mark or second renewal, and the drain's own renewal clock is not armed).
  The only thing newly allowed is a round that tails its own stream and ships.
  The answer keeps the old outcomes (an older read is read again by
  `held_gen`; our tenure at the held epoch is adopted, and unless it is the
  final probe the retry swap is the slot's next op, on the adopted tag and
  flagged as the retry; another holder deposes, and a round is nudged at once
  to recover; a failed read leaves the next round to swap again). An answer of
  a tenure that ended meanwhile is dropped (op id, held epoch). ADR-52's parks
  are released only where they were: by a landed swap, or by the final probe's
  adoption; the issue of the lane releases nothing. No new segment starts
  beside the re-read once a quarter of the TTL or less is left (the bound
  `renew_waits_for_own_cas` already uses), so that the retry swap does not
  wait behind a slow PUT. It cannot cure a refusal journaled after the lease
  fell into its expiry margin (the lease is not usable and nothing may ship),
  which only a shorter chain does. Counted `renew_rereads_beside_slot`,
  `ships_during_renew_reread`, `renew_lane_stale_reads`, `renew_lane_deposed`,
  `renew_lane_read_errors`, `renew_ships_held_by_quarter`,
  `renew_lane_late_answers` (`SWEEP-C3`). No timer, window, ceiling, oracle or
  answer rule moved.
- **A holder acquires its own usable lease without reading it (W2 C4).**
  An acquisition of a node that holds its lease, not released, not lost, not
  releasing, not an epoch's, usable on the honour clock, sealed at no epoch
  of that tenure and with no release in doubt, read the lease object only to
  classify it `Plan::Held`, and held the job slot for the read: a second
  under slow lease reads, in which the rows journaled meanwhile did not ship
  (`sticky-s4-merge` seed 956: a delegate's cut row sat unshipped, and the
  requester's settle, woken by that segment, came back after the root had
  begun a handoff). The read decides nothing the fast path does not decide at
  the same instant: `new_mutation_epoch` and `journal_ship_epoch` authorise
  local execution and shipping on held, usable and unfenced with no read, and
  a deposition is found by the next swap or the segment's create-if-absent as
  for any write. The acquisition now ends at once (a pending takeover gate
  goes on to `acquire_gate`, as `Plan::Held` did), placed immediately before
  the read, after every early-out (retired, leave, mode, lost, renew-instead,
  handoff pause, epoch, claim offer). Each other state still reads: a gate
  that only fences (its re-claim needs the read), an unread seal or a seal at
  the tenure's epoch (a deposition's seal is written with it), a release in
  doubt, a released or releasing lease. It releases no ADR-52 park and copies
  no claim-path state (the claim's leftover group wait and abandon are
  cleared, as the classification clears them). Counted
  `acquire_held_without_read` and `acquire_held_without_read_gate`.
- **A root keeps its lease for the settles it sent into a generation that
  has ended (W2 C4, R6).** The round that ships a generation's cut and release
  rows goes on, in the same job, to its release decision, and with the last
  generation ended the plan 30 M11 rule that kept an idle root's lease is
  gone: the root idle-releases (or serves a handoff) in that instant, and the
  requester, which can only react to that very segment (R5b), asks again to a
  releasing root (`Busy`) or to nobody. The root now records every answer to a
  peer's settle on keys under a live generation of another node that is not an
  outcome (the redirect, the park behind the generation's recall,
  `HolderUnreachable`, the gate's redirect, and `NotHolder{0}` while its
  lease is between renewals), and, once that generation has ended, keeps the
  lease while such a settle is still to come: its window (the settle window
  from the last such answer; an over-estimate, the requester's own deadline is
  not known here) is open, its rid has no outcome here (a delegate's answer or
  the root's journaled refusal ends it: any successor answers by dedup), its
  requester's link is up, and the root would answer it now (held, not lost,
  not releasing, no gate, not sealed, usable). The hold is consulted in three
  places only: the idle release and handoff to a wanter in `round_release`,
  S3 handoff requests (an epoch hold's transfer is not held back: there is no
  S3 to fall back on in an epoch) and `begin_handoff`. The poll, at most a
  quarter TTL while the node holds, sees it end. Not by the epoch flush,
  leave, flush or unmount, seal-tail answers, a deposition, a renewal or a
  ship. A wanter's hand-over waits at most one settle window after a
  generation's end, and one stream delivery and a round trip in the common
  case. The requester's settle in `LearnHolder` is woken at the cut as the
  other waits are, and its lease read carries its op id: a late answer of a
  read the settle has since replaced routes nothing. Counted
  `releases_held_for_cut_settles`, `handoffs_declined_for_cut_settles`,
  `cut_settles_back_under_hold`, `cut_settle_holds_expired`,
  `cut_settles_busy_releasing` (0 in the pinned seeds) and
  `learn_holder_woken_at_cut`. A settle that never reached the root in its
  window (the requester's own table sent it to the delegate only) is not known
  to the root and is not covered. Nor are the root's own settles (its own
  client op whose settle waits on a delegate's generation): the root may
  idle-release at the cut with one outstanding, and that settle then goes the
  lease path (a known gap, tracked in TRIAGE). One requester's entries are
  bounded (`OWED_SETTLES_PER_REQUESTER`); past it the root hands over as before
  and counts `cut_settles_owed_capped`.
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

**Ownership reads** (2026-12-21, revised 2026-12-22): the rule holds for the
reads that decide who sequences an op: the delegation table's row, and the
dentry, parent and name rows that place the op's keys under a subtree. A failed
read had answered "no delegations" or "no such name", so a root could sequence
in a subtree another node holds. The rows of one decision are read in one
snapshot (`delegation::OwnershipView`), and a failure takes the place of the
whole answer. Then:

- *A caller that can refuse, refuses at once* (`Meta::ownership_read`): the
  root's and the delegate's fast paths send the op to the core, a strict read is
  routed, the store's cut fence answers `NotAdmitted`, the grant's last check
  refuses the grant, `status` and `delegations` report the error. None of them
  waits: they run under the delegation gate, a lock or a write, or on a clock
  that would be old after a wait.
- *The core's step has no such answer* (most of its callers recall, forget, void
  or grant on what the table lists), so it reads again (`Meta::must_read`), for a
  transient I/O error only. Once a read of a step failed, the step may finish
  only while its clock reading is younger than half the expiry margin: it decides
  on that reading, and what it honours stops a margin before its end. The age
  counts from the reading, so the failed read's own latency counts and steps on
  one reading share the bound; it is checked before a read answers and before the
  step's actions leave. A shutdown, a handover or a suspend therefore waits for
  it no longer than that. A wait outside a step has the same length.
- *Nothing waits under a gate*: debug builds assert it (`NoWait`: the delegation
  gate, a local write transaction, a snapshot being decided on, the open).
- *Any other error, or the bound passed, is a store fault*
  (`crates/meta/src/store/store_fault.rs`): a row that does not decode, or a
  store that only a reopen clears, does not heal in the process. The store is
  fenced (no admission, no journaled row, no successful sync; the outcome of a
  sync that fails so is unknown, as of any failed sync), the fault (row
  and error) is recorded in `store-fault.json` in the store's directory, and the
  process aborts, as for a panicked authority driver. The renewal, heartbeat and
  answer lanes beside the core stop with the process, within about two seconds:
  the record and the log's last lines are each waited for with a bound. What a
  lane answers until then is what the node of a crash an instant later would
  have answered.
- *The next open refuses the store while the fault stands*: it reads the
  recorded row again, at every start. A row that reads again (the disk was
  repaired, or only the reopen was missing) clears the record, which stays as
  history (a count and the latest times, in `status.delegation.reads`). From the
  third fault within an hour on, a start is refused for a while even so: 30 s,
  doubled per fault up to 10 minutes. A table that
  cannot be read refuses the open with or without a record.

Consequence: a broken disk costs the node's availability, never a wrong owner.
No command repairs such a store: its disk is repaired or restored, or the store
is removed and rebuilt from the log, which loses what the node had not shipped.
A key that names no parent still ends the walk at the root: in one snapshot that
inode is unlinked, and no subtree covers it.

**Other reads a decision rests on** (2026-12-22): the same rule for every read
of the store whose default runs an op twice, lets an answer leave before its
row is held, inverts two ops, drops data, or forgets a promise. A caller that
can refuse gets the error: a forward is answered `Busy`, a parked answer stays
parked, a backup's batch is not sent, a segment is not applied, a claim ends, a
namespace op returns its errno. A predicate answers with the side that blocks:
an unreadable replay queue holds the op and the lock's release, an unreadable
drop plan is not a cancelled one. Only the core's steps that cannot refuse (the
cursor and the fencing floor of a start, what the node promised, lost or owes,
a stream's own rows) read again, as above, and a lasting failure is a store
fault. So that nothing holds unseen, a failed read whose caller holds or
refuses is counted and logged with the others, and a row that stays unreadable
past the bound of a waiting read, by the next open's own check, is a store
fault too (`Meta::held_read`). A row that is legitimately absent is no failure;
a value that is there and does not decode is one. A spilled payload whose body is
missing is an error, not an empty one. Tests:
`fail_reads_on_this_thread_for_tests` fails one named read.

**Writes** (2026-12-24): a write or a sync of the store that fails is a store
fault at once, whatever the error. fjall then refuses every later write until
the store is opened again, and the node went on without: it gave what its store
held for current, kept its lease and renewed it, so that the other nodes waited
too, and calls that waited for the store hung. fjall reports every such failure
at one place (`Database::on_poison`), whichever thread met it.

- The record is written into a file that the open has made for it, since a
  full disk may take no new one. Without a record (btrfs and xfs took none in a
  test) the process stops all the same, and `status` names the full disk.
- *The dead mount stays.* The reaper unmounts what a daemon left behind; the
  programs would go on in the directory below, and what they wrote there would
  look stored until the next mount hides it. The daemon therefore tells its
  reaper why it stops (a signal: it needs no disk). The next mount on the
  path replaces the dead one.
- *What the kernel already holds stays readable*, as after every end of a daemon
  (a crash, `kill -9`): a program that has a file open or mapped gets the pages
  that were in memory without an error, however old they are by then, and with
  FUSE passthrough the whole chunk file it has open. Whatever
  has to ask the daemon fails. To drop those pages before the abort can block on
  a page whose read or write waits for the stopping daemon, and would not help
  after a `kill -9`; it is left open for all ends of a daemon together.
- *The reaper starts the daemon again*, with the pauses of a repeated fault (30 s,
  doubled up to 10 minutes), until the store opens, somebody else starts it, or the
  dead mounts are gone; after 10 tries it gives up and says so in its log and in
  `status`. A daemon that stops again within an hour of such a start goes on with
  that count, and none is started while less than 64 MB are free: a disk that stays
  full or broken makes no loop. It repeats the command line of the `mount`, and mounts the
  views again that `view.mount` had added. Only for a daemon in the background: one
  in the foreground has a supervisor. It never starts one on a missing or empty
  state directory (its disk is not mounted), where a new store would hide the
  changes that are not shipped. The repeated `mount` checks that too, as the registry
  may be lost or the disk go away in between: the reaper tells it the state directory
  and the node id of the daemon that stopped, and it refuses any other directory
  before it writes anything, and a store that is not that node's. Only
  what was mounted at the stop comes back: a view that the user has unmounted, before
  or since, does not, and the repeated `mount` learns which are left. A view returns onto
  its own dead mount, known by its connection and not by its number, or, if a failed start
  has unmounted it, into a directory that is empty and no mount point. Such a loss is
  not the user's wish, so the starts go on. If only views of `view.mount` are left, nothing
  is started, as no command mounts them. The view of a clone with a name
  (`--rw --clone-name`) opens the clone that is there; making it again would fail at every
  start. An ephemeral view (`--rw --ephemeral`) is not mounted again: it would come back as
  a fresh clone, without what was written in it. `status` names each view that did not come
  back, and why: until its dead mount is gone, or, without one, until a daemon that
  somebody started by hand serves. The store opens before the first mount is touched, so
  a start that fails on the store leaves the dead mounts in place.
- A reaper that cannot see who holds `daemon.lock` (the daemon is in another pid
  namespace, or its `/proc/<pid>/fdinfo` cannot be read) takes nothing over and starts
  nothing: a dead mount then stays until `umount`.
- Until the process ends, whoever asks the store waits: a caller that got an
  error could go on without it. What is read meanwhile is what a node that
  crashed a moment later would have given.
- The next start clears the record once it has begun a new journal. A start that
  still cannot write is refused, and the record stays.
- Only the store the node runs on has this rule (`Meta::serve_a_node`). Nobody is
  served from the side store of a rebuild or from a tool's: the rebuild fails and
  deletes its store, and the node tries again later. What a rebuild left when its
  process died is deleted at the next start, before the store opens: it may be what
  fills the disk, and all of it comes from S3. Only a node's start clears the
  record, so that `status` goes on naming the reason after a tool has run.
- A failure while the store is closed at the end of a shutdown is only
  reported: the node serves nothing any more, and the next open replays the rows.

*Rejected*: an error for every call while the process stays, which has to be
right at every read, lane and lock, and whatever is missed gives old contents;
handing over to a new process on the same mounts, which loses the unsynced
writes and the cluster locks of open files without an error.

See: `FaultState::stop`, `Meta::stop_when_unwritable`
(`crates/meta/src/store/store_fault.rs`), `keep_mounts_of_this_daemon`
(`crates/cli/src/daemon_lock.rs`), the harness scenario `store-write-fails`.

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
generation the root reclaims ends at its cursor, which is those heads' last
value, so the omission is on the safe side only if the reclaim path is the
one that ended it; the sweeps in PROGRESS.md show how many voided landings the
check would have failed, per label.

**Rejected**: dropping the check for the unsettled label (it is the only
sim-level proof of the release settle's class); classifying the label as not
clean at scale and pinning a seed as a control (the failure is the oracle's
over-approximation, not a product effect).

See: `crates/authority/tests/sim/locks.rs` (`check_landings`, `GenEnds`),
`crates/authority/tests/sim/run.rs` (the call), the pins
`landing_tests` and `locks_writer_hold_delegated_unsettled_voids_a_write_past_the_roots_own_end`.

## ADR-72: Chunk serving is budgeted in bytes, and a fetch with no S3 alternative is served first

**Status**: decided on 2026-11-29, after the P2P chunk-transfer review. It
replaces the 4-per-requester / 16-total count of chunk serves.

**Context**: a count of serves bounds memory only for one chunk size (4
serves are 16 MiB at 4 MiB chunks and 256 MiB at 64 MiB ones), and it does
not follow the link: at 20 ms, four 1 MiB fetches cap a peer at about 200
MiB/s. The serving slot was also dropped before the body was written, so
nothing bounded the bodies a slow reader held in memory. And the requester's
own limit covered demand and prefetch reads only: an epoch member's fetch of
a chunk that is in no S3 object yet, and a chunk handed off for upload, took
no slot and so could not wait for one in any order.

**Decision**:

- The holder charges each serve the file system's chunk size to the
  requesting key (one budget for every connection of that key), from before
  the cache read until the body is written or the write gives up
  (`ServedChunk` carries the charge to the stream handler). Admission:
  charged(key) + chunk <= 64 MiB, and global + chunk <= 256 MiB unless the
  key has nothing charged (so one more key is always served one chunk: the
  bound is 256 MiB plus one chunk per further key). One serve, the read and
  the write, is bounded by the chunk request timeout; past it the stream is
  reset and the charge released. A key holds at most four inbound
  connections; one more closes the oldest.
- The requester keeps no more than a byte budget in flight to one holder:
  B = clamp(2 x rate x RTT, min(4 x chunk, 64 MiB), 64 MiB), with rate the
  source's aggregate rate (not one stream's goodput, which falls as slots
  rise), further limited to half of what the rate moves in the chunk request
  timeout (floored at one chunk). With no rate or round trip yet, or one that
  is zero, infinite or missing, B is the four-chunk floor. Slots are
  floor(B / chunk) clamped to 1..16, so the requester's window never exceeds
  the holder's per-key budget at any chunk size (a 64 MiB chunk gets one slot
  and is never `Busy` for good).
- Slots are handed out by class: a fetch with no S3 alternative (an epoch
  member's, a handoff's) first, then demand reads, then prefetch; first come
  first served inside a class. Every peer request takes a slot, hedges, epoch
  members and handoffs included. Prefetch is not served strictly last: one
  prefetch is admitted after every window of demand admissions, and at once
  when no demand waits (served strictly last it starved behind 16 outstanding
  reads until its wait ran out, and the daemon lost a fifth of its
  throughput). A demand read that starts waiting for a chunk whose prefetch is
  queued moves that prefetch up to demand, keeping its place in line. A
  fetch with no alternative is first and is held to the window like the
  others; the window can be four chunks where the holder admits sixteen, so a
  read of that class can wait out its bound behind our own demand traffic on
  a slow link, where the holder would have served it.
- A prefetch for which a peer was too busy to ask (our window full until the
  bound, or the holder answering `Busy` until it) is dropped and counted
  (`prefetch_dropped`), never sent to S3, and is not hedged to S3 while the
  holder answers `Busy`: readahead exists to save time and must not cost a
  GET. The rule is for readahead nobody waits for: a prefetch that a demand
  read comes to wait for (the read claims it) is that read's fetch from then
  on, and hedges, falls back to S3 and is never dropped, like any demand
  read. It is also not absolute in time: a `Busy` reply that comes after the
  hedge deadline finds the hedge already fired, and that hedge goes to S3. A
  prefetch the selector itself sends to S3 is a different thing and is
  unchanged, as is a demand read, which keeps its S3 fallback. A hedge,
  epoch-member or handoff request that gives up on our own window is counted
  apart (`peer_window_timeouts`), not as a miss of the peer.
- At most four chunk streams per peer run on the control connection at any
  time (the holder serves each connection's streams from 32 permits that its
  renewals, heartbeats and settles share), and a body longer than the file
  system's chunk size plus its E2E envelope is refused before it is allocated.
- Peer bytes never mark a chunk S3-proven, and a spill claiming a peer as its
  source is refused. (Until 2026-12-22 a spill written by an S3 GET did mark
  it. A GET does not say whether GC has condemned the chunk, so only this
  node's own PUT or a judged probe does now, and the proof expires: DESIGN
  §14, rule 3.)

**Rejected**: tuning the counts per chunk size (a table that rots); a floor
of 16 MiB in flight (quadruples a 1 MiB file system's window and passes the
5 s request timeout on a slow link); a Busy-and-retry loop for the classes
with no alternative (they have nowhere else to go, so they must queue).

**Consequences**: holder memory per requesting key is bounded at 64 MiB of
chunk bytes (plus the copy `protect_peer_chunk` makes while a serve runs and
the transport's send buffers), and 256 MiB plus one chunk per further key in
all. A file system with small chunks now serves up to 64 at once per
requester where it served 4: more parallel reads on the holder's cache, the
same memory.

See: `crates/engine/src/coop.rs` (`try_serve_slot`, `peer_gate`),
`crates/engine/src/coop/gate.rs`, `crates/net/src/peers.rs` (`handle_stream`,
`register_inbound`), `crates/net/src/endpoint.rs` (`MAX_CONTROL_CHUNK_STREAMS`).

## ADR-73: Chunk bodies travel on connections of their own, K = 2 per peer

**Status**: decided on 2026-11-30, after the P2P chunk-transfer review (the
measurements are in the p2pconn and p2pbench reports of that review).

**Context**: one QUIC connection tops out at about 1.0-1.1 GiB/s whatever the
chunk size, because its driver task is one serial pipeline (a second
connection on the same endpoint pair gives x1.9, a fourth x2.7), and while
chunk bodies share the control connection the p99 of a control RPC is 7-12 ms
at 16 outstanding chunks against 0.2-0.8 ms when they do not. The control
connection is also the one thing `connection_alive`, the probe and the evict
hook mean by "the peer's connection": the fence, epoch and lease messages stay
on it, so spreading them would make that ambiguous.

**Decision**: chunk bodies go on up to two lanes per peer, dialed lazily (the
first chunk request dials one, a concurrent second the other) and only while
the control slot holds an open connection, on their own ALPN
(`constellation/4/chunks`, its own router entry, not an older version).

- A lane carries chunk requests and pings; the holder closes the connection
  on any other request without reaching the service (an allow-list), checks
  the registry allowlist with `is_allowed` (never `check`, which would arm the
  refresh cooldown) at accept, per stream and after the permit wait, tracks
  it, raises no restart suspicion for it, and holds at most K per key (the
  oldest goes).
- A lane never changes control-plane state. A fetch it carries writes nothing
  to the peer directory (`connected`, `last_seen`, `rtt_ms`); its failure
  never empties or closes the control slot, bumps the peer's dial epoch or
  runs the evict hook; its dial has no stuck timer, dial watch or version
  probe; a lane lost with a local address closes without the hook. It still
  counts where it should: the source selector (a failed fetch is an error of
  that peer) and the control probe (a fetch dropped unfinished still triggers
  it, judged on the control connection's own silence).
- A lane is judged by its own probe: a fetch dropped unfinished (a hedge won,
  a timeout) starts a single-flight probe of that lane, and only a lane silent
  for the probe window is closed, alone. A lane found closed is dropped and the
  fetch retried once on the control connection inside the same timeout. A
  failed lane dial backs off 100 ms to 2 s per (peer, lane), and does not read
  as a version mismatch or a dial stall.
- `evict`, `close_all` and `reset_using` close the lanes (they are tracked)
  and empty the lane map; a dial begun before one never installs. An idle lane
  (no fetch for the path idle timeout) is closed by the requester, under the
  lane lock. The holder's endpoint keeps every path pinged, so an idle lane
  would otherwise live for ever.
- Peer bytes never prove that S3 holds a chunk, on a lane or anywhere (ADR-72).

**Rejected**: all connections the same ALPN (the holder could not allow-list,
cap or skip the restart probe for them); K as a knob (the knee is measured, and
"no tuned configs"); a lane's failure as outage evidence (a busy or dead lane
says nothing new about reachability, and it turned a settle's late window into
an outage); more than two lanes (x2.7 at four costs about +0.9 core per lane
per side; the UDP socket's drops rise).

**Consequences**: a peer pulling chunks holds up to three connections to its
holder instead of one, and a holder without the lane ALPN is served on the
control connection as before, at one connection's rate.

See: `crates/net/src/endpoint/lanes.rs`, `crates/net/src/endpoint.rs`
(`request_chunk`, `Pool::probe`), `crates/net/src/peers.rs` (`BulkHandler`).

## ADR-74: A non-stealable holder runs a peer's forward only inside a renewal window

**Status**: decided on 2026-12-03, as an interim fence; the wire echo
([ADR-76](#adr-76-a-non-stealable-holder-runs-a-peers-forward-only-inside-its-requesters-echoed-budget))
replaced it, except that the renewal window stays as a second condition in
both modes (ADR-87); its refusal is `AwaitingArchive`, a wait.

**Context**: a non-stealable generation (a sticky grant, a designation) is
honoured whatever the root says or the clock does
([ADR-45](#adr-45-an-op-sent-to-a-non-stealable-holder-is-never-refused-for-good),
[ADR-47](#adr-47-an-executor-runs-a-forward-only-under-the-generation-it-was-routed-by)).
A holder that stalled (a suspend, a backlog behind a partition) therefore ran
the forwards queued meanwhile as if they were fresh, after their requesters had
told the client the unsettled `EIO` ADR-45 allows and moved on: the rid landed
after the requester's later ops (I4 `unacked_fails_never_lands_late`, sim
`sticky-s4-suspend+unsettled`, 56 of 2000 seeds). The holder has no way to
know that a rid was given up: the requester cannot reach it (that is why it
gave up), and the root may not decide a rid a non-stealable holder may have
run.

**Decision (D1)**: the holder uses the one local fact it has, the root's word.
A peer's non-settle forward runs only while the root answered a renewal of the
generation that the holder sent after its install and within
`ns_forward_fresh = w - m` of now (the requester's shortest residual after a
send is the settle window `w`; honour clock, no cross-node clock). Otherwise
the holder answers `Fenced` and parks and journals nothing. A park is judged
again when it is released (its age on the honour clock, which counts a
suspend, and the same test). Settles, the holder's own ops, the unexpired lease
holder, stealable generations and rids the holder already decided (answered
their outcome) are exempt, and the restart quarantine's `Held` stays first.
The window is derived from `w`, not from the ttl the root answered with.

**Cost, accepted**: availability. A holder with no renewal answered inside the
window refuses its peers' forwards and those ops end in doubt at the
requester. That includes a holder cut from the root but reachable by its peers
and every sticky holder during a root failover or takeover that outlasts
`w - m` (29 s at the defaults; the lease TTL is up to 60 s plus the takeover
gate, so peers' writes into sticky subtrees may end in doubt during a slow
failover). The holder's own clients keep writing. The simulation renews
non-stealable generations every second (`ns_renew_period_ms`, simulation only)
so a fresh holder shows no gap; production renews at half the ttl.

**Not closed** (and so I4 is not recorded as closed for non-stealable holders):
a forward delayed in the network past the window while the holder keeps
renewing; a wake backlog read after the first renewal answer; a forward run
before the `EIO` whose row ships after it (a holder outage longer than the
requester's remaining budget with the reply lost).

**Follow-up (D2, not now)**: a wire echo. Every holder reply carries the
holder's honour stamp and boot; a forward carries the latest stamp heard, the
requester's elapsed wait since and its remaining budget; the holder runs it
only if `(honour_now - stamp) - elapsed < budget - margin`, else `Fenced` with
a fresh stamp. It closes the three holes and gives the availability back. The
freshness test is one function (`ns_fresh`), which the echo replaces.

## ADR-75: An EIO from a forwarded write may still land: a holder dark from its commit past the requester's deadline

> **Amended by [ADR-88](#adr-88-no-error-is-told-while-a-copy-of-the-write-may-still-take-effect-phase-1-core-fences-and-journaled-refusals)
> (phase 1)**: the guidance "treat `EIO` on a write as unknown" stands in
> phase 1 (the unsettled `EIO` is unchanged); phase 1 removes the `EIO`s the
> core made up for rows that stand (`eio_unless_recorded`, the shadow install),
> and journals every final refusal, so an `EIO` that remains is the unsettled
> one. ADR-88 supersedes this record when the doubt wait lands.
**Status**: decided on 2026-12-03. Amends invariant I4 for one case, as
[ADR-45](#adr-45-an-op-sent-to-a-non-stealable-holder-is-never-refused-for-good)
did. No product change; the simulation counts the case apart. `ack=local`
only; under `ack=s3` see
[ADR-77](#adr-77-under-acks3-an-unsettled-end-for-a-non-stealable-holders-row-is-held-while-the-root-is-alive-and-undecided).
Since [ADR-87](#adr-87-under-acklocal-another-nodes-write-is-acknowledged-only-once-it-is-in-the-bucket-or-on-a-group) a peer's row is answered only from the bucket or an epoch group,
and ADR-77's hold applies in both modes. The class remains for ADR-77's
silence, which goes to doubtfence.

**Context** (R2): under
[ADR-40](#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay)
a non-stealable holder's row was final once journaled (from the OS
buffers, not after an fsync). A holder that runs a
peer's forward, loses the answer and goes dark before the row leaves it can be
neither outwaited nor overruled: the root may not decide a rid such a holder
may have run
([ADR-47](#adr-47-an-executor-runs-a-forward-only-under-the-generation-it-was-routed-by),
rule 2). The requester answers `EIO` at its deadline (ADR-45's unsettled
non-stealable-holder class), the application goes on, and the row lands when
the holder returns, after the application's later ops (I4
`unacked_fails_never_lands_late`). The fence of
[ADR-74](#adr-74-a-non-stealable-holder-runs-a-peers-forward-only-inside-a-renewal-window)
bounds when a forward may run, not when its row lands, and nothing on main
bounds how close to the requester's deadline the run may be. No rule at
execution time closes it: the holder cannot know that its answer was lost.

**Decision**:

- An `EIO` from a forwarded write under a designated or sticky subtree means
  "outcome unknown; it may still take effect later", as on an NFS soft mount.
  It does not mean "failed". An application cannot tell it from an `EIO` whose
  op was settled, so the guidance below covers every `EIO` on a write.
- The simulation classifies exactly this case as `r2-dark-holder`
  (`check::r2_dark_holder`), counts it apart from I4, and keeps every other
  late landing a violation. All of these must hold, from the run's history
  alone (no fault flag):
  - the requester's first in-doubt answer of the rid is its unsettled `EIO`
    of the non-stealable-holder class, checked against the delegation history;
  - exactly one node H, not the requester and never a root over the run to the
    `EIO`, ran the requester's own forward of the rid, before the `EIO`, with
    the op's keys under H's non-stealable generation that routed it from the
    run until the row was seen elsewhere, and the row that completed the rid
    in the log is of that generation;
  - H was dark to every other node (the link cut, H down or suspended, or the
    peer down) from one stream-ship step after the run until within one ask
    cycle `F` of the `EIO` (the classifier's root floor, 2026-11-13), and that
    window is not empty;
  - no answer carrying the rid's outcome reached the requester between the run
    and the `EIO`;
  - no store but H's and not the log held the outcome before H was back.

  A suspended peer does not make H dark (the network still queues for it), one
  instant with a link up breaks the darkness, and a link to any node, involved
  or not, keeps the landing a violation. The cases where H came back within
  `F` before the `EIO` are counted again as the F tail: the requester's next
  ask would have reached H, so that tail is ask-cycle granularity, not the
  outage, and it should go to zero if a requester re-asks when a holder's link
  comes up. A run that arms no such fault must classify none (a ceiling of 0).
- The window, in production terms: `A` = 2 x lease TTL (120 s), `w` = `A`/4
  (30 s, the op's attempts end at 90 s). The holder must go dark
  within one stream-ship step (milliseconds) of journaling the peer's forward,
  with that answer lost, and stay unreachable from every peer until within one
  ask cycle of the requester's deadline: up to `A` after the submit. A power
  loss or panic right after the fsync, followed by a reboot longer than the
  requester's remaining deadline, fits. A holder that is partitioned but
  running keeps serving its own clients: they see the op applied while the
  requester was told `EIO`. The unforced simulation census hit the case 0 times
  in about 38,000 seeds. Forced (the holder dark for 0.5 to 20 s after a lost
  answer), 23 % of the fired runs landed late (701 of 2,987); of the fired
  runs with 12 s of darkness or more, 669 of 744 (about 90 %) landed late.
  That census drew the lengths from a weak mix of seed and rid, which the
  simulation has since fixed.
- Guidance for applications:
  - Treat `EIO` on a write as unknown, not failed.
  - Before a non-idempotent retry (`create`/`O_EXCL`, `mkdir`, `rename`,
    `link`, `unlink`, append), read the state again and make the retry
    conditional, or make the op idempotent (unique temporary names, then a
    rename over). A retry is a new request and is not deduplicated against the
    first.
  - A retry of the same keys goes to the same holder, which already holds the
    first op, so it is ordered after it and sees its effect (`EEXIST`,
    `ENOENT`). What can be reordered is the application's other work, under
    other owners, done after the `EIO`: the first op may land after it. That
    is the hazard, and it is also why an idempotent overwrite at a fixed
    offset is safe (its retry runs after the first at the holder).
  - Operators: the holder's journal ships the row when it returns. If it never
    does, `repair abandon` ends the stream, and an op whose row was past the
    root's cursor then never applies.

**Consequences**: no product, availability or latency change. The simulation
gains one counted class, with the F tail counted within it. The follow-up that
removes the exception is first-to-land-wins doubt tombstones (the plan item
after this one): costly, because it drops ADR-40's finality for peer rows
until they land and needs provisional rows and their rollback.

**See**: `crates/authority/tests/sim/check.rs` (`r2_dark_holder`),
`oracle.rs` (`end_of_run`) and `reach.rs` (`dark_throughout`).

**Amendment (2026-12-22): a change may land behind an unrelated one.** After
an unsettled `EIO` a change may still arrive after a later, unrelated one. A
simulation oracle change; no product change.

- **Excused** (I4 `unacked_fails_never_lands_late`): an op in doubt that ran
  once, before its `EIO`, whose outcome had not reached the requester by then,
  landing behind later ops of that requester which share no name and no inode
  with it, a directory above one that the other creates, changes, moves or
  removes included. Every overtaking op is judged, and the keys come from the
  log alone. A holder linked to some node during its darkness, which the class
  above refuses, can therefore be excused by this rule.
- **Not excused**: an op that runs after the `EIO` (ADR-81); one whose outcome
  had reached the requester by the `EIO` (an answer as above, or, for an op a
  peer ran, the row in the requester's own store); one behind a later op that
  shares a key or such a directory; one whose run was not seen before the
  `EIO`, or whose keys the log does not give in full.
- The `r2-dark-holder` class is unchanged, and excuses its landing whatever the
  later op shares. The classes counted apart are judged without this rule.
- **Limits**: a later op that rests on a read of the op in doubt is not seen as
  sharing. "Reached the requester" covers the answers on the peer links and,
  for an op a peer ran, the requester's store as sampled after each of its
  events; an outcome arriving another way is not seen.

## ADR-76: A non-stealable holder runs a peer's forward only inside its requester's echoed budget

> **Amended by [ADR-88](#adr-88-no-error-is-told-while-a-copy-of-the-write-may-still-take-effect-phase-1-core-fences-and-journaled-refusals)
> (phase 1)**: the scope is every executor, not a non-stealable holder: the
> root and every generation of the node are bound by the echo, the lease-holder
> exemption and the "root is exempt" limit below are gone, and the root judges
> a park again at its release (a retry that re-attaches refreshes the bound).
> Journal replays and best-effort atime batches are exempt.
**Status**: decided on 2026-12-03 (D2 of [ADR-74](#adr-74-a-non-stealable-holder-runs-a-peers-forward-only-inside-a-renewal-window)).

**Context**: ADR-74 asked the root's word ("a renewal was answered within
`w - m`") as a proxy for "the input this holder reads is not older than its
requester's patience". The proxy is wrong both ways: a fresh renewal says
nothing about how long one forward waited (a message held in the network, a
backlog read after a wake: unsafe), and a holder cut from the root refuses
forwards whose requesters are waiting right now (availability).

**Decision**: the echo measures the forward itself, with one clock per side
and no cross-node comparison.

- Every `MutateReply` carries the sender's stamp: its node, its clock's id and
  its honour reading. It is set in one place, where the core's step returns, so
  that no reply site can forget it; a reply a driver builds for itself (a local
  error, a timeout) carries none, and a requester never takes a stamp from it.
- A requester keeps the latest stamp it holds from each node, with its wait
  reading when the reply was handled (never earlier than the arrival). Every
  forward carries that stamp, the wait elapsed since, and a budget. The budget
  is what the requester's code guarantees from that send on: for a client op
  (`Client`, `System`) that is not settling, the settle window `w` (its
  attempts end `w` before its deadline and the settle runs at least `w`, on
  every path that starts one); for a best-effort op, none (it ends in doubt at
  once); for a replay, the rest of its deadline up to `w` and no promise (its
  client heard `InDoubt` before the replay existed). A settle carries none.
- The requester keeps the promise at the one place that answers `InDoubt`
  (`finish_in_doubt`): no in-doubt answer before the latest send-time wait plus
  budget it put on the wire; an op that ends early is held to it (counted by
  policy; `Client` must stay 0).
- The holder, for a peer's non-settle forward under a non-stealable generation
  while it is not the unexpired lease holder, runs it only before `stamp +
  elapsed + budget - m` on its own honour clock, and judges that instant on a
  reading taken right before the run (a step can take seconds), not on the
  step's. Otherwise it answers `Stale` and parks and journals nothing:
  `Challenge` (no usable echo: the reply brings a stamp, the requester sends
  again at once, at most twice, no attempt spent) or `Expired` (the forward
  outlived its budget: an attempt is spent). A parked forward keeps its bound
  and is judged again at release; a park with none, where the rule now applies,
  is answered `Stale`. An echo is invalid if it names another node or another
  clock (a restart), a reading from this node's future, an elapsed time longer
  than this clock shows since the stamp, or a budget above this node's settle
  window.
- Settles, the holder's own ops, the unexpired lease holder, stealable
  generations and rids the holder already decided (answered their outcome) are
  exempt, and the restart quarantine's `Held` stays first.
- In both modes (ADR-87) the holder's answer to a peer waits for the archive, which needs the
  root, so the echo (a bound on the time to the run) is not enough: ADR-74's
  renewal window stays there as a second condition.

**Why it holds**: the requester heard the stamp at wait `r0` and sent at `s`
(`e = s - r0`, budget `b`). `e` is at most the real time between the stamp and
the send (wait never over-counts), the holder's honour reading advances at
least as much as real time, and the requester answers in doubt no earlier than
`s + b`. The holder runs only if its reading is below `stamp + e + b - m`, so
the run is at least `m` before the requester's earliest in-doubt answer.
A delay anywhere between (a held message, a stall, a suspend) is inside the
holder's reading. No clock offset is compared and no skew bound is needed.

**Limits** (stated, not closed):

- R2 ([ADR-75](#adr-75-an-eio-from-a-forwarded-write-may-still-land-a-holder-dark-from-its-commit-past-the-requesters-deadline)):
  a forward the holder runs in time whose row lands after the in-doubt
  answer (a holder outage longer than the remaining budget after the run, the
  reply lost, a restart slower than that, a loaded ship path). The echo cannot
  close it (the decision at the run cannot see the holder's future); it needs a
  separate decision.
- "m before" is `m` less a sub-second suspend the host does not count and less
  the step lag between the last reading and the journal write
  (`echo_ran_late` counts a run that outlasted `run_by + m`).
- A requester that restarts inside its budget (at most `w`) forgets its
  promise; a forward sent just before may run after its later ops. Not new
  (the interim had it), and the simulation does not judge it.
- A holder cut from the root now accepts peers' final rows without the bound
  ADR-74 gave (`w - m` since a renewal): more unlanded rows of peers on one
  disk, and more of R2's exposure.
- ~~The root (the lease holder) is exempt~~: closed by
  [ADR-88](#adr-88-no-error-is-told-while-a-copy-of-the-write-may-still-take-effect-phase-1-core-fences-and-journaled-refusals)
  (the root judges a forward by its echo, and a park again at its release).

**Cost**: one challenge round trip per requester and holder process, and per
stamp older than about `(b - m) / (2 rho)` (rate bounds only); none in steady
state, since every reply refreshes the stamp.

**Consequences**: a holder cut from the root, and every sticky holder during a
root failover, keep serving peers' writes. The simulation's renewal cap
(`ns_renew_period_ms`) stays for now so that sweeps compare the echo with the
interim on identical schedules.

See: `crates/authority/src/core/delegate.rs` (`echo_gate`, `stale_park`,
`delegate_execute_now`), `crates/authority/src/core/client.rs` (`forward_echo`,
`finish_in_doubt`), `crates/engine/src/echo_wire.rs`.

## ADR-77: Under ack=s3 an unsettled end for a non-stealable holder's row is held while the root is alive and undecided

**Status**: decided by the maintainer on 2026-12-06 (option B of the
`Q-S3-INBOX-LATE` diagnosis). A product change under `ack=s3`; it applies in
both modes since [ADR-87](#adr-87-under-acklocal-another-nodes-write-is-acknowledged-only-once-it-is-in-the-bucket-or-on-a-group). Amends the
"every unsettled `EIO` ends a settle window" of
[ADR-58](#adr-58-every-unsettled-eio-ends-a-settle-window-and-a-settles-refusal-waits-for-nothing)
and the "or in doubt at its deadlines" of
[ADR-47](#adr-47-an-executor-runs-a-forward-only-under-the-generation-it-was-routed-by),
and bounds the scope of
[ADR-75](#adr-75-an-eio-from-a-forwarded-write-may-still-land-a-holder-dark-from-its-commit-past-the-requesters-deadline)
(`ack=local` only).

**Context**: under `ack=s3` a non-stealable holder H (a sticky or designated
grant) does not answer a peer's forward before the root has appended and
archived its row, so the answer parks at H. Run a peer's forward, then cut H
from the root for longer than the requester's deadline and settle window: the
requester's retries and settle go only to the root, which answers `Held`,
`Busy` and `HolderUnreachable` (it holds the op under ADR-47 and cannot reach
H), the settle window ends and the application is told `EIO`. The row lands
0.5 to 4 s later, once the cut heals, after the application's later ops (I4
`unacked_fails_never_lands_late`). H need not be dark and no crash is needed,
so ADR-75's power-loss argument does not cover it, and asking H again cannot
help (its dedup answer waits for the same archive). The mechanism is the same
as ADR-75's; only the exposure is wider.

**Decision**: under `ack=s3` the unsettled end of a settle is not told while
a sequencer is alive and has not decided the rid.

- A client op (not a replay) keeps `ns_open_sends`: forwards it routed by a
  generation (a stealable delegate's too: any holder may have run it), or
  offered to one of its own node's, that the answering node has not refused
  `Stale` or `Fenced` (a refusal that ran nothing: only the reply to the
  counted forward lowers it). Timeouts never lower it. It also holds for an
  op whose history is unknown.
- Its settle keeps `undecided_at`: the last time a node other than the touched
  generation's holder gave a non-final answer (`Busy`, `Held`, `NotHolder`,
  `Fenced`, `HolderUnreachable`), and the holder's own `Held` (its parked
  answer, for any op, not only the root's own). `Stale` is a holder's word and
  counts for nothing, and neither does a `Held` that says the row waits behind
  a lost chunk (and not that the wait ends): that stays ADR-58 C5's labelled
  end. A final answer ends the op as ever.
- At the second deadline and in `finish_in_doubt` (after the ADR-76 promise
  and the F1 tombstone holds) the end is held while the log does not answer
  the rid and `now < undecided_at + window` (one settle window): the
  deadline moves there, whether or not it moved, and an op that sits idle (no
  timer, or on the lease path) asks the root again, routed 0, spending no
  attempt. The label of the held class stays set.
- The retry rule: a settle the hold applies to keeps forwarding at the backoff
  cadence until its deadline and spends no attempt (`retry_or_lease`), so a
  silent forward, a lost reply or a `Busy` never sends it to the lease path,
  where nothing asks again before the hold ends with the root alive.
- A held settle that is on the lease path nevertheless (its attempts were
  spent before the hold applied, or the hold had run out when the settle
  began) is asked by ADR-78's tick: the root only, routed 0, with ADR-78's
  probe (the phase, the retry timer and the attempts stay, one in flight, the
  tick's cadence); no node is asked while no root is reached. Its answers
  refresh the hold as the idle re-ask's do. The tick does not read or set the
  final ask's once-per-silence flag: the end still waits one settle window
  past the root's last answer, and the tick asks for as long as the settle
  waits on the lease path.
- The final ask: before a silence-ended `EIO`, a root still reached is asked
  once more and the end waits one forward timeout (as ADR-58 C5 does); any
  answer refreshes the hold.
- The root's own op, parked under `root_holds_touched` (its keys under a
  holder's non-stealable generation, this node holding the lease): while the
  holder is not linked the op holds as a remote requester does on
  `HolderUnreachable` (the cut itself); once it is linked the park is replaced
  by a settle to it, at every route and spending no attempt (the holder's
  stream decides the rid: its outcome, or a refusal that every later run
  dedups to), and only its answers hold from then on, `Held` included. A live
  park with a linked holder never holds. The settle redirect applies to the
  root's replays too (they are journaled as a refusal at the holder; the hold
  itself is for client ops only).
- The root answers `Held` while a settle's answer waits for the archive
  (`park_reply`'s timer), so a requester asking it is told it is alive. After
  `repair abandon` the generation ends in the log, the keys are the root's
  and the settle is answered with its outcome or a refusal: final.
- Not capped by `settle_cap` and with no time bound or count cap: either
  brings the late landing back. The bounds are the final answer, the abandon,
  a root silent for a settle window, and (reads only) the FUSE interrupt.
- One predicate (`ns_rows_wait_for_root`) serves the commit rule of the
  grant, the renewal window of its answers and this hold.
- Counted once per op: `unsettled_held_for_holder_commit`; one `warn!` per op
  names `repair abandon`. A new invariant `D22` warns when the settle window is
  below two forward timeouts and the margin, so one lost reply does not end
  the hold.

**Consequences**: an application write under a designated or sticky subtree
may now block for the length of the holder-to-root cut instead of ending in
`EIO` at its deadline (about twice the lease TTL), until the cut heals, the
operator abandons the generation, or the root falls silent. Writes also block
for the length of an S3 outage under `ack=s3`: the root answers `Held` while
its answer waits for the archive. The dispatch thread and the admission slot
are held meanwhile: the engine waits for the core's reply without a timeout
outside an `fsync` scope, and a FUSE interrupt does not free a write there.

**Not closed**:

- *Silence*: a root outage, or a requester-to-root cut, longer than one
  settle window during the hold still ends in `EIO`, and the row can land
  after it (the cell has root reboots and a 2<->3 cut).
- *A linked holder that stays silent* (the root's own op, or any requester's):
  the silence window ends the hold, as for a silent root.
- *The lease-path settle that asks nobody* (a settle whose attempts were spent
  before it started, seed 1543 of `sticky-s4-idle+unsettled+s3ack+part2-1_4000_12000`
  at lr) is a separate class both trees have; the hold does not apply to it.
  [ADR-78](#adr-78-a-client-settle-on-the-lease-path-keeps-probing-reachable-nodes)
  closes it, and its tick leaves a settle the hold applies to alone.
- *The inbox hold* (`client.rs`, inbox-ever ops) is not changed.
- Silence: handed to doubtfence.

**Amended 2026-12-12 (`sticky-holder-root-cut-requester-too` seed 160;
two gaps of this ADR, both older than ADR-88).** A holder cut from its root
that is linked and answering could still lose the hold:

- *F1n, the holder.* A settle's refusal to another node that waits for the
  log (a non-stealable holder refuses a settle that has no outcome for good,
  as a row of its stream) was parked with no hold-interval timer, so its
  requester never heard `Held`: no hold began and the settle ended in doubt
  while the holder was alive. The parked refusal now arms `HeldReply` at
  `recall_hold_ms` as a retry's parked answer does (`arm_held_reply`). `Held`
  is not an outcome: the answer still waits for the log row, nothing runs or
  answers earlier (ADR-87).
- *R, the requester.* The final ask and the idle re-ask asked only the root,
  routed 0, reached or not. While the root is not reached they now ask the
  holder of the generation the op touched, routed by it, if that holder is
  reached (`hold_ask_target`); a reached root is asked as before. The holder's
  `Held` refreshes the hold through `note_undecided`, which already counts it.
  ADR-47 §4.2 (rule 3, inbox-ever rids): a rid ever in an inbox is not
  retried at a delegate. R keeps it. Only the hold's asks use it, and the
  hold exists only for a settle (`undecided_at` is set only for one); a
  settle executes nothing, so what the holder does with the rid is its dedup
  or its refusal as a row of its stream (`refuses_in_stream`, Fence C9.2,
  rule 3's own path for an inbox-ever forward), never a run. The route is the
  op's `touched_gen` (a rid that touched no generation is not asked: 0 is
  never routed; `hold_ask_target` checks that the op is a settle, so an op
  that is not one can never be routed to a delegate by it), so the ask is the
  route rule ADR-47 already gives a settle
  that touched a generation, and `routed_gen == g` passes the holder's
  fence (rule 1). No second decider of the rid appears: the holder's row is
  the stream's, the root learns it from the log (rule 3), and the batch's
  drain halts while the generation lives (rule 4).

- *Two notes on scope.* The idle re-ask (`rearm_hold_ask`) keeps its
  fallback to the root, routed 0, when `hold_ask_target` names nobody (the
  root and the holder both unreached): a send that costs no attempt, where
  `hold_final_ask` now returns false and the hold's end is decided. And F1n's
  condition (`settle_like && from != 0`) also arms `Held` for the in-stream
  refusal of a non-settle inbox-ever forward (`refuses_in_stream`): benign,
  `Held` is not an outcome, and wider than "a settle's refusal".

Cost: latency only. A held settle waits at most as long as the holder keeps
saying `Held`; no constant, timer or oracle changes.

See: `crates/authority/src/core/client.rs` (`note_undecided`,
`holder_commit_hold`, `hold_for_holder_commit`, `finish_in_doubt`,
`client_deadline_until`), `crates/authority/src/core/delegate.rs`
(`ns_rows_wait_for_root`), `crates/authority/src/deadlines.rs` (`D22`).

## ADR-78: A client settle on the lease path keeps probing reachable nodes

**Status**: decided by the maintainer on 2026-12-07 (diagnosis and review of
`Q-SETTLE-LEASE-ASK`, class A). Generalises the C2 follow-up of
[ADR-58](#adr-58-every-unsettled-eio-ends-a-settle-window-and-a-settles-refusal-waits-for-nothing)
beyond frozen epochs, and leaves
[ADR-77](#adr-77-under-acks3-an-unsettled-end-for-a-non-stealable-holders-row-is-held-while-the-root-is-alive-and-undecided)'s
hold as it is.

**Context**: a client's settle (the op's own retries after its first
deadline, reset to attempts 0) that reaches the lease path (`LearnHolder`,
`WaitingLease`, `AcquireRetry`) asked no node again until the acquire retry
(0.8 to 2 s), and then only the cached holder: a stale lease read (the cached
holder is gone and the read is served before a later write), `Busy` answers
that spent the attempts, or a stale holder's `NotHolder { 0 }` left a root that
was reachable and would have answered unasked, and the op was told an unsettled
`EIO` (I4: an unsettled `EIO` is allowed only to a requester cut off from every
sequencer). Availability only: a settle is never an execution (it is answered
from the dedup or refused), every forward of the rid was answered, no row
landed late. Of the failures of the three `unsettled+s3ack+part2` cells on
17fb53af it is the sticky lr cell's class A (about 5 to 10 of 14); the
designated cells' failures are a root in its takeover gate answering `Busy`
(not this) or a delegate's `Held` (not this).

**Decision**: while a client settle (`Origin::Client`, `Policy::Client`) waits
in a lease-ish phase, a tick (`Timer::SettleAsk`) probes one reachable node per
delay beside the lease path, and its second deadline asks once more.

- The probe is the ADR-58 probe (`c.probe`, `settle_probe_to`): the phase, the
  retry timer, the attempts and the acquisition are untouched. The tick's
  probe stands for the forward only when its answer is an outcome (`Accepted`,
  an errno, `Exists`, `Abandoned`), and only in a phase that waits for one
  (`Forwarded`, `Backoff`, `LearnHolder`, `WaitingLease`, `AcquireRetry`): a
  lease won meanwhile resolves the op once and the late answer is dropped.
  Every other answer (`Busy`, `NotHolder`, `Held`, a refusal) is only heard,
  because adopting it moved the op out of `WaitingLease` or `AcquireRetry`,
  where the deadline's claim extension and the cut's wake expect it. What is
  heard is not lost: a `NotHolder { h }`'s `h`, or the node that answered
  `Held`, is asked first at the next tick (`ask_hint`) when it is reachable.
  The ADR-58 frozen-path probes still adopt every answer. The probe's request
  is unmapped with the op's late requests (it leaked in `by_req`).
- The tick is armed where a settle enters a lease-ish phase (`lease_path`, the
  holder-learn read, the acquire retry). The first probe goes at once; later
  ones at `forward_backoff_ms * k`, capped at `forward_timeout_ms` (k counts
  the probes sent since the last answer a probe adopted), and a re-entry never
  probes sooner than the delay after the last one. A probe younger than a
  forward timeout stands in for the next.
- While a root is reached the tick asks it alone, a forward backoff apart
  (amended 2026-12-20, Q-SETTLE-ASK-CAP): the root is the first reached of
  the epoch's carrier, the held-by node (generation 0) and the cached holder
  (`settle_root`). The tick neither rotates to a peer nor grows `ask_k` then
  (it is reset to 0 at each such ask), the delay is a backoff however long the
  settle has gone on, less a spread by rid of a quarter at most, so settles
  that entered together do not ask in step, and the final ask goes to the root
  too. A root that answers for only a short window (the oracle's floor is
  about 230 ms) meets an ask within about a backoff of it, but for a probe in
  flight to the root (up to a forward timeout; a probe in flight to another
  node is dropped for the root's ask, its late answer unadopted). Seed 716 of
  `sticky-s4-merge+unsettled` at lr: the delay had grown to about 400 ms and
  the ask went to a peer.
  - A tick due more than a backoff away (a delay grown while no root
    answered) is re-armed when a root becomes reachable (Q-SETTLE-REARM,
    2026-12-20; seed 512 of `sticky-s4-root-restart+unsettled` at lr: a tick
    armed at about 360 ms fired 190 ms after the new root's gate had opened,
    and the `EIO` came before the refusal committed). After every event the
    core compares the reached ones of the epoch's carrier and the cached
    holder (not this node) with those it last saw; when one is new, every
    settle on the tick's path (`settle_tick_base_fits`, held or not) whose
    armed tick is due more than a backoff from now (one due sooner is left
    alone) restarts at a backoff: `ask_k` 0, due a backoff after its last ask
    less its rid spread (the tick's own formula), and no sooner than that
    spread from now. The in-flight guard and the young-probe guard of the
    tick are unchanged (the tick re-checks `settle_tick_base_fits` and the
    hold when it fires), and the final ask and the deadlines are untouched. A
    held-by node (generation 0) is not a trigger (it is set as the settle
    leaves the lease path, where the tick is armed anew on the way back). The
    check reads the links and takes no outage mark off (`reach_verdict`;
    `reaches` does, and called after every event it moved the whole
    simulation). Cost: one such check of two nodes per event and a scan of the
    ops when a root is newly reached. A node triggers the re-arm at most once
    per forward timeout (`settle_rearmed`), so a root that flaps keeps the
    delays growing between triggers; the extra asks are bounded by one per
    grown settle per node per forward timeout. Burst: the settles that were
    re-armed together ask within a quarter of a backoff of one another (their
    rid spread, `rid.seq` modulo a quarter of a backoff plus one; equal
    sequence numbers of different nodes coincide), where their grown delays
    had spread them wider; the in-flight guard keeps each to one ask.
  - A node a probe's `NotHolder { h }` named, when reachable, is asked next
    instead of the root (`ask_hint`), so a stale root is not asked alone.
  - A node that answered a settle's routed-0 ask `NotHolder { 0 }` (a probe's,
    or the settle's own forward's, not a delegate's miss) is not the root for
    a forward timeout (`not_root`, one entry per node) while another candidate
    is reached, so a stale cached or held-by node does not hold the tick. The
    carrier is exempt from `NotHolder { 0 }` (a takeover answers it so,
    mid-way) until that has gone on for a forward timeout: then it is denied,
    and asked once per forward timeout, the rotation between, so a carrier
    that is no root cannot pin the tick. A carrier that names another node
    (`NotHolder { h }`) is denied at once: no takeover answers so. A probe to
    a reached node younger than a backoff is not dropped for another target:
    its answer is heard. When all the
    candidates are denied the rotation below runs; a held settle, which has no
    rotation, asks the denied candidate when it is the only one reached.
  - Cost: about 22 more asks (probes, not counting replies) per 3 s window
    for each settle, and per node one ask per settling op per backoff, spread
    by rid within a quarter of a backoff but not capped; a held settle that
    runs to `settle_cap` asks the root for its whole length. The answer's
    meaning is unchanged: a tick answer other than an outcome is only heard,
    so the client never decides or executes from it while the holder may
    still commit. With no root reached the rotation below and the growing
    delay are as before, and nothing is sent to a node out of reach.
- The rotation is the carrier, the cached holder, then the roster's peers, each
  filtered by `reaches` at the time and asked once before any again. No node is
  excluded from the rotation for an earlier `NotHolder { 0 }` (a node
  mid-takeover answers it and is the root a second later; as the root it is
  denied for a forward timeout unless it is the carrier, see above) and none is written off as dead (a healed
  partition is the case).
- The tick does not probe peers where the settle is ADR-77's (`hold_applies`:
  that hold keeps its own retry rule and final ask, and a peer's `Busy` must not
  refresh its `undecided_at`); it asks such a settle on the lease path the root
  only, routed 0, by the same probe (in-flight guard, cadence, phase, retry
  timer and attempts as above): the root is the epoch's carrier, the held-by
  node (generation 0) or the cached holder, the first one reached and not denied
  (a root a takeover demoted is asked when the carrier is out of reach, and
  while the carrier is reached it is the root), and none is
  asked while no root is reached (the holder of the touched generation, and a
  node that only answered undecided, are not asked in its place); with no root
  reached the tick's delay still grows, and with one reached it is a backoff,
  as above. A hold's own ask moves the settle off
  the lease path, where the tick does not run. A hold that ran out before
  the settle began left it silent for the whole window while the root came back.
  The tick does not run in an epoch that refuses writes (ADR-58 C2's own path),
  for a settle with an inbox batch, on a node that holds the lease or the epoch
  hold (`lease.held`, `epoch_held()`: its own acquisition resolves the op), with
  peer-to-peer or forwarding off, or for `System`, replay and best-effort ops.
- The final ask: at the second deadline, if no C5, C5b, hold or frozen grace
  was taken (`final_ask`, `forward_grace`, `hold_final_asked` and `hold_since`
  clear), the log does not answer the rid and a node is reachable, one probe
  is sent and the deadline moves one forward timeout; a tick probe still in
  flight is adopted as the final ask's (it stops being the tick's, so its
  answer counts in full). Once per settle; it shares `final_ask` with C5, so a
  `Held` answer to it may extend the settle by one window under `settle_cap`
  (ADR-58 C5, FX-3 (c)): a node that still has the op is waited for.

**Bound**: `settle_until` as before plus one forward timeout (30.5 s at the
defaults, 3.5 s in the sim), or up to `settle_cap` when the last ask is
answered `Held`. A root that stays `Busy` ends the settle there. An isolated
requester sends nothing (every send checks `reaches`). Messages: at most one
probe per delay, about 60 per settle at the defaults (about 22 more asks per 3 s
window and settle while a root is reached: a backoff apart, not a growing delay).

**Consequences**: a settle that can reach a sequencer is answered by it, or
asks it again at the end, before the application hears `EIO`; the lease path
and its acquisition run as before (no extra lease reads or acquire jobs).

**Not covered**:

- *Settles on the inbox route*: a settle that holds an inbox batch
  (`inbox_keys` non-empty: `InboxQueued`, `InboxWaiting`, `InboxWithdraw`, and
  the lease-ish phases after them) gets no tick, except one the inbox reroute
  sent to the lease path
  ([ADR-84](#adr-84-a-settle-the-inbox-reroute-sent-to-the-lease-path-keeps-probing),
  seed 1381 of `sticky-s4-idle+unsettled+part2-1_4000_12000` at lr). Other
  inbox settles on the lease path are still not probed.
- *A sequencer reachable for less than the tick's delay*: the tick can miss
  it (since Q-SETTLE-ASK-CAP the delay is one backoff while a root is reached,
  so only a root reached for less than that, or just after a tick armed at a
  grown delay); the final ask asks the root when one is reached, else the
  rotation's next node. Seed 2052 of
  `locks-unlinked-delegated-blips+unsettled` (strict) is one: the lease path
  could answer for 190 ms, and the settle ended with an unsettled EIO. The base
  has the class on 5 of seeds 0..1,499 of that configuration, this tree on 2.
- *Class B*: a root in a takeover gate answers a settle `Busy` for the whole
  window (Q-SETTLE-GATE-BUSY; closed by
  [ADR-79](#adr-79-a-takeover-gate-holds-a-settle-it-cannot-answer-yet)). *Class C*: a delegate's archive-wait `Held`
  outlasts the window under `ack=s3`.
- ADR-77's retry arm still sends without a `reaches` check, and
  `note_undecided` counts a non-sequencer peer's `NotHolder` for the frozen
  path's probes too.

See: `crates/authority/src/core/client.rs` (`on_settle_ask`, `arm_settle_ask`,
`settle_ask_next`, `settle_root`, `settle_probe_to`, `settle_final_ask_general`,
`on_mutate_reply`'s probe arm), `crates/authority/src/core/qsla_tests.rs`.

## ADR-79: A takeover gate holds a settle it cannot answer yet

**Status**: decided by the maintainer on 2026-12-07 (option 1 of the
`Q-SETTLE-GATE-BUSY` diagnosis; option 2, counting such a root as no
sequencer in the oracle, was rejected as a relaxation). Takes over the
"Class B" item that
[ADR-78](#adr-78-a-client-settle-on-the-lease-path-keeps-probing-reachable-nodes)
left out.

**Context**: a root that took the lease over keeps its view closed in its
takeover gate until the read-delegation quarantine has passed
(`complete_gate`: the marker, the tail, then `ack_floor(false, delegations)`
= T + R + 2m + H: 14.5 s at the defaults, 13 s in the sim, then the inbox
drain). A settle it could not answer there (`gate_settle` is `None`: keys
under another node's generation that the gate cannot serve yet, the
designee's own settle, a cross-subtree op needing a recall) was answered
`Busy`. The requester spent its attempts, went to the lease path, and its
window (30 s at the defaults, 3 s in the sim) could end before the gate
opened: an unsettled `EIO` while a sequencer was reachable (I4). A gated root
settling its own op ended it at its window the same way. On 5ab198b4 this was
29 of the 30 failures of the three `unsettled+s3ack` cells at 2,000 seeds
(all of `delegated-designated+unsettled+s3ack+part2-1_4000_12000`'s 11, 11
and 7 in plain, idle and lr). Availability only: the gate executes and
journals nothing for such a settle, and no row landed late.

**Decision**:

- The gate answers such a settle `Held` with its outwait (`MutateOutcome::
  gate_held`, `Held { gate: true, outwait_ms: Some(left) }`, now
  `kind: Gate` (ADR-83), `left` = what is
  left of the quarantine, 0 once it has passed or while the marker, tail or
  drain run: an estimate). The plan's own hold (`GateSettle::Held`, the
  gate's journal work not done) carries it too. The recall, re-adoption and
  release-doubt holds keep their own answers and come first.
- The requester holds its second deadline at `now + left + w`, never earlier
  and never past its settle cap (`settle_outwait`, shared with the outwait of
  plan 46 M1.2 step 13). Every answer rolls it again, so an unknown remainder
  needs no constant. No attempt is spent, so the settle stays off the lease
  path while it is held.
- A gate's `Held` says nothing of who holds the lease: the requester does not
  name the node holder from it (`name_holder`), and ADR-78's tick hears it as
  it hears `Busy` (no adoption, no `ask_hint`: the rotation moves on), only
  moving the deadline. A frozen-path probe (ADR-58 C2) hears it the same way. This holds
  for a gate answering keys it owns too (`GateSettle::Held`), whose node
  usually is the root: the requester's lock renewals then keep going to the
  holder it had cached.
  Other `Held` answers with an outwait (step 13's) heard by a probe are
  unchanged. (Amended by
  [ADR-82](#adr-82-a-roots-decided-answer-waiting-only-for-its-commit-holds-a-settle-capped):
  a probe applies those outwaits too.)
- (Amended by
  [ADR-83](#adr-83-a-releasing-root-holds-a-settles-deadline-and-is-otherwise-its-busy)'s
  claim rule: an outwait no longer takes or spends the claim; it owes it in
  any phase and the firing judges it. The text below is the original rule.)
  A settle waiting on the lease (`WaitingLease`, `AcquireRetry`) whose
  deadline has not had its one-shot claim extension (plan 43 C7b,
  `on_client_deadline_timer`: this node's claim of the lease plus one acquire
  retry) keeps it when a gate's outwait moves the deadline: the later of the
  two at once if this node can claim later than the hold ends, else owed to
  the moved deadline (`claim_owed`), which may fire after the wait has ended
  where the extension would not apply, and cleared at that firing (taken
  or forfeited). Capped by the settle cap both ways, also when the moved
  deadline fires while the settle still waits on the lease (the plan 43 C7b
  extension there is otherwise uncapped), and recorded in `settle_until`, so
  a later move only lengthens it. Once; a claim the cap leaves no room for
  moves nothing (`gate_outwait_claims_kept` counts the moves). Without it the move lost the
  extension the parent took (`flex-tight+unsettled` seed 707,
  `flex-tight-late-applied-shortcut+unsettled` seed 700, at lr).
- A root in its own gate holds its own settle the same way at each second
  deadline (`settles_held_for_own_gate`), after ADR-77's hold and before the
  park aborts and C5b's local route: an own row behind a lost chunk waits for
  the gate too before its labelled end.
- One predicate decides both (`Core::gate_settle_outwait`): a gate that is not
  fence-only (Brehold: only an epoch's close or a re-claim ends one), a held
  lease, not lost, not releasing, and inside its term (`holds_unexpired`).
  Otherwise `Busy` as before. An epoch hold's tenure (`lease.held` `None`)
  keeps answering `Busy`.
- Both ack modes: the gate and its fenced answer do not depend on it.

**A deposed gated root that does not know it yet** (a fast takeover by a
peer while it was silent, its gate still standing) passes the predicate and
holds settles that reach it. It executes and journals nothing, so this is not
an integrity question. It is bounded:

- it stops at the first of: learning the loss (its renewal CAS fails, or a
  lease read or the new root's frames name another holder: `lost`), and its
  own term (`holds_unexpired`, at most one lease TTL after its last renewal);
- meanwhile the requester does not cache it as holder and ADR-78's tick does
  not pin it, so a requester that knows the new root asks it and is answered
  (`gbusy_a_deposed_gated_root_does_not_capture_the_settle`). On the forward
  path there is no rotation: the retry after a `Held` goes to the cached
  holder, else to the node that answered (`held_by`), so a requester with no
  cached holder, or one whose cache still names the deposed node, asks only
  it until that node learns the loss or its term ends: up to one lease TTL
  (60 s at the defaults) of the 69.5 s cap. The settle then ends by its last
  gate `Held` and a window, plus one forward timeout
  (`gbusy_a_deposed_gated_roots_term_bounds_the_capture`);
- in seed 239 of the designated cell node 2 was deposed at 5,107 ms and knew
  it at 5,981 ms (`the root lease is gone`); its gate at 12,432 ms is its next
  tenure's (epoch 4, from 6,917 ms).

**Bound**: the settle ends by its settle cap (`2w + H + T + max(2F, seal) +
drt` from its start: 69.5 s at the defaults, 14.9 s in the sim), plus one
forward timeout when it is on the lease path then (ADR-78's final ask, ADR-58
C5's and the frozen grace are once-only and uncapped): 70 s and 15.3 s. A
settle held in `Backoff` at the cap ends at the cap. Not past it: the gate
hold is capped, unlike ADR-77's.

**Consequences**:

- A settle that reaches a gated root waits for the gate instead of its window:
  at the defaults a gate that starts anywhere in a 30 s window ends by about
  44.5 s plus its marker and drain time, under the cap; in the sim (window
  3 s, floor 13 s) up to about 12 s more.
- *A gate that cannot finish* (its marker or drain stuck, S3 away after the
  claim) now holds every such settle, and the plan's own held settles, to the
  cap (69.5 s) instead of the window (30 s), under both ack modes. The FUSE
  request is held as long.
- Messages: one ask per `recall_hold_ms` (250 ms) per settle while the gate
  stands, each running `gate_settle`'s ownership lookups and
  `gate_recall_on_demand` (54 to 78 asks per settle in the sim's replays), in
  place of `Busy` retries at the backoff cadence.
- ADR-77: `note_undecided` counts a gate's `Held` from the touched
  generation's holder (a delegate that took the root over), where it skipped
  that holder's `Busy`: such a hold is refreshed, and ADR-77's hold is
  uncapped. The direction is a longer hold, never a shorter one.
- Counters: `gate_settles_busy`, `gate_settles_held_outwait`,
  `settles_held_for_own_gate`, `settles_in_doubt_at_cap`,
  `gate_outwait_claims_kept` (`SWEEP-GBUSY`).

**Not covered**:

- *A gate that outlasts the cap*: `settle_cap_span` does not include
  `ack_floor`. In the sim a gate that starts more than about 1.9 s into the
  settle (window 3 s + floor 13 s > 14.9 s) still ends it unsettled at the cap.
  The cap is a ceiling other bounds are built on (the lock doubt hold, D5,
  D11, D11b), and an invariant `w + ack_floor <= settle_cap_span` fails on the
  sim's own configuration. Measured by `settles_in_doubt_at_cap`.
- *A rid that took effect at the gated root* (`gate_settles_held_executed`):
  its plain `Held` lasts until the quarantine with no outwait, so the
  requester's window can end first. Usually the requester's log answers it
  (`settled_outcome`). A separate follow-up.
- *An archive-wait `Held`* (seed 691 of
  `sticky-s4-idle+unsettled+s3ack+part2-1_4000_12000` at lr): the gate refused
  the rid at once, but under `ack=s3` its answer waits for the archive and is
  a plain `Held` past the window. Closed by
  [ADR-82](#adr-82-a-roots-decided-answer-waiting-only-for-its-commit-holds-a-settle-capped).
- *Flex continuation epochs* (the `flex-tight*` configurations at lr): a
  gated requester whose own-gate hold outlasts the window ADR-58 C2 excuses
  for a settle that asked in a frozen epoch, and stops while its gate stands
  but no longer passes the predicate (`flex-tight-late-applied-all+unsettled`
  seed 309); a root that answers a plain `Held` from a fence-only gate, which
  this rule excludes (seed 837 of `flex-tight-late-applied+unsettled`). Not
  holding a settle that once asked in a frozen epoch (`frozen_since`) would
  cure 309 but undo the own-gate hold for the designated cell's own settles,
  which carry the same mark.
- *A releasing root's `Busy`* (seed 917 of the `ack=local` sticky cell at lr):
  excluded on purpose. Closed by
  [ADR-83](#adr-83-a-releasing-root-holds-a-settles-deadline-and-is-otherwise-its-busy).

**Numbers**: the 2,000-seed figures above (29 failures) are main's. The
prototype (no fence-only or expiry guard, no shared helper, no probe arm, the
gate's `Held` cached) took them to 0 on 2,000 seeds of the three `s3ack`
cells; the landed tree did the same against a counter-only base. Its other
sweep figures are in the landing report.

See: `crates/authority/src/core/holder.rs` (`gate_settle_outwait`,
`on_forward`'s fenced branch, `GateSettle::Held`),
`crates/authority/src/core/client.rs` (`settle_outwait`, the probe arm, the
own-gate rule in `client_deadline_until`), `crates/meta/src/mutate.rs`
(`MutateOutcome::Held::gate`, now `kind: Gate`), `crates/authority/src/core/gbusy_tests.rs`.

## ADR-80: A settle takes over only a withdrawal tombstone that is in flight

**Status**: decided 2026-12-07. Corrects the implementation of
[ADR-49](#adr-49-a-late-landing-is-bounded-by-what-the-executor-itself-can-see)
("the tombstones run alongside the settle"); the decision itself is unchanged.

**Context**: a settle that begins while a P2P forward is withdrawing the op's
inbox batch takes the forward's tombstone over instead of writing a second
one. It decided that a tombstone was in flight from the op's phase
(`InboxWithdraw`). The failure arm of that tombstone's answer sends the op
down the lease path in the same step, still in that phase; in an epoch that
refuses writes (a continuation epoch) the lease path refuses at once and the
settle begins there. It then took over a PUT whose answer had already been
handled, wrote no tombstone, gave up at the end of its window
(`settle_withdraw_failed`) and told the client an unsettled `EIO` while the
batch was live. A takeover gate drained the batch seconds later and ran the
op (`flex-tight-late-applied` seed 511 at lr, I4
`unacked_fails_never_lands_late`). ADR-49's U1(a) accepts a landing after a
tombstone that *failed* for a whole window with S3 cut; here none was written
while S3 was reachable.

**Decision**: "in flight" is a level fact. The requester records each
withdrawal tombstone's PUT by rid and key when it is issued, and ends the
record with that PUT's answer (whatever becomes of the client) or with the
client. A settle takes over only a tombstone in that record, of its own rid.
A settle that begins in the withdrawal's phase with nothing in flight leaves
the phase and writes its own tombstones as any settle does: a freshness bound
after its first deadline, the unsettled `EIO` waiting a window past the last
acknowledgement. No trade-off: the change only writes the tombstone ADR-49
requires. The in-doubt answer on this path can come up to one freshness bound
later than before (the settle's first tombstone waits that bound; before, the
adopted answer was given up a window after the settle began), within the
existing settle bounds.

See: `crates/authority/src/core/client.rs` (`settle_withdraw_first`,
`issue_tombstone`), `crates/authority/src/core/inbox.rs`
(`InboxState::tombstones_in_flight`, `on_inbox_withdrawn`),
`crates/authority/src/core/tests.rs` (`late_landing_inbox`).

## ADR-81: The simulation judges an unsettled EIO's rid by when it runs, not only by its order

**Status**: decided 2026-12-08. A simulation oracle change; no product change.
Brings the I4 check up to
[ADR-49](#adr-49-a-late-landing-is-bounded-by-what-the-executor-itself-can-see)'s
rule.

**Context**: plan 43 stated I4 for an unsettled `EIO` as an order: a later
execution of the rid lands before every op the requester's clients invoked
after the answer. The simulation's check (`check::no_late_landing`) judges
exactly that, so it flags a late run only when a later op of the requester
landed first. ADR-49 made the rule "an op whose client heard an unsettled `EIO`
never executes later", with named residuals, but the check was not changed. A
takeover gate's drain that ran a rid 3.4 s after its `EIO`, with no later op of
the requester landing before it, went unflagged (`flex-tight-late-applied-all`
seed 113 at lr, before
[ADR-80](#adr-80-a-settle-takes-over-only-a-withdrawal-tombstone-that-is-in-flight)).

**Decision**: the simulation also judges when the rid runs.

- From the first unsettled `EIO` of a rid (the one the core counts as
  `client_unsettled_eio`) every store change is watched (I4
  `unsettled_eio_never_executes_later`, `check::no_late_execution`). The
  holders are the stores that hold the rid's run, or a copy of it: its
  completion in the holder's backup tail, a delegate backup tail or a member
  copy (a deposed root rolls its unshipped row back, its backup keeps it and
  the successor re-ships it). A store that starts to hold the run while there
  is no holder and the archive's applied prefix has no completion of the rid
  ran it then: a violation. While there is a holder, a store that gains a
  copy becomes one (a backup's streamed copy outlives the root's rollback); a
  copy that first appears while there is none does not count. A store
  applying a row the archive already holds, re-shipping a copy or replaying
  its journal at a restart is not a run.
- A refusal is no run and no copy: a refused row in a copy or in the archive
  neither holds the rid nor ends the watch.
- Failing closed: when no store held the run or a copy at the `EIO`, the
  archive had no completion, and the log completes the rid, it ran after the
  `EIO` even if no store change showed it.
- A run excused only by a copy (every holder held a copy, none the run) is
  counted (`SWEEP-I4-COPY`), not judged.
- A run before the `EIO` whose row lands after it stays the "maybe happened"
  case: plan 43's ordering check judges it, unchanged (ADR-49's known limit
  of a delegate row; [ADR-75](#adr-75-an-eio-from-a-forwarded-write-may-still-land-a-holder-dark-from-its-commit-past-the-requesters-deadline);
  [ADR-77](#adr-77-under-acks3-an-unsettled-end-for-a-non-stealable-holders-row-is-held-while-the-root-is-alive-and-undecided)'s
  silence). So do in-doubt answers that are not unsettled `EIO`s.
- Excused as before, nothing more: U1(a)'s `isolated-from-s3` rid is counted
  apart (`i4_isolated_from_s3` now counts a labelled rid late by either
  rule); R2X's classified rids are judged apart; a run after the client
  submitted the rid again, strictly between the `EIO` and the run (the
  simulation's dedup probe), is the client's own; a rid `repair drop-held`
  rolled back is the operator's replay when the log completes it past the
  drop's head or not at all. A run that is rolled back later and never lands
  is still a violation.

**Residuals** (known, accepted):

- *In-flight copies* (false positive): a run whose only copy before the
  `EIO` was in a message (a stream or backup batch) whose sender rolled back
  before the `EIO`, delivered after it, reads as a fresh run. No store shows
  it; a sweep hit of this shape is triaged as such.
- *Stale copies* (masking): a store that keeps an old epoch's backup tail
  (a dark or partitioned one does not trim it) stays a holder, and a fresh
  run elsewhere is excused by it. Counted in `SWEEP-I4-COPY`.

**Consequences**: I4 is stricter wherever `strict_settle` is on. No product,
latency or availability change. The simulation is about 5 percent slower on
the `flex-tight` cells (the watch reads each store after each step).

See: `crates/authority/tests/sim/check.rs` (`no_late_execution`),
`crates/authority/tests/sim/oracle.rs` (`EioWatch`, `holds_run`,
`holds_copy`, `eio_watch_start`, `eio_note_store`, `end_of_run`).

## ADR-82: A root's decided answer waiting only for its commit holds a settle, capped

**Status**: decided 2026-12-08 (`Q-ARCHIVE-HELD-WINDOW`, seed 691 of
`sticky-s4-idle+unsettled+s3ack+part2-1_4000_12000` at lr; reviewed). A
product change, both ack modes. Closes the "archive-wait `Held`" item of
[ADR-79](#adr-79-a-takeover-gate-holds-a-settle-it-cannot-answer-yet).

**Context**: a root answers a peer's settle from its dedup or with its
refusal, and that answer waits for its commit (`durable`): under `ack=s3` the
archive. Meanwhile the requester hears `Held` every hold interval with no
outwait, which keeps it asking the same node (no attempt spent) but does not
move its second deadline, so a commit wait longer than the settle window ends
in an unsettled `EIO` while the root that holds the decided answer is
reachable (I4). In seed 691 root 3, in its takeover gate, refused the rid at
21,822 ms; a job round stalled 1.75 s on slow lease reads and nothing
shipped; the window ended at 24,811 ms. ADR-77's hold did not apply (no
forward routed by a generation). Availability only.

**Decision**:

- A decided answer of the root's own (generation 0) parked for its commit
  (`ParkedWhat::Reply` with `durable`) answers `Held` with an outwait of 0
  (unknown: each answer rolls the requester's second deadline one window,
  never earlier, never past the settle cap, `settle_outwait`).
- Only while this node's lease is usable for it
  (`Core::commit_wait_holds_settle`): a held lease inside its term
  (`holds_unexpired`: not lost, no epoch hold), not releasing (a releasing
  root answers new asks with ADR-83's hold, which sends the requester on to
  the lease path; a commit wait would keep it asking here), and not a
  fence-only gate (it never ships: the park could only end with the term). A
  pending or shippable takeover gate is included (691 is one).
- Not for a row behind a lost chunk (ADR-58 C3/C5's labelled end), and step
  13's outwait stays the one value for an execution parked for a settle.
- The requester applies an outwait only to a settle; non-settle forwards are
  unchanged. ADR-78's tick probe now applies a sequencer's own outwait too
  (heard, not adopted; `ask_hint` as before).
- `durable` is wider than the archive: a dedup answer resting on a
  delegate's row the log does not hold yet, an earlier tenure's row
  (`unsettled_hold_of`), and the requester's own chunk upload. The hold
  applies to all of them: the answer is decided in each.
- Counted per reply: `settles_held_for_commit`.

**Bound**: every move this hold makes is capped by the settle cap
(`2w + H + T + max(2F, seal) + drt`: 69.5 s at the defaults, 14.9 s in the
sim); the settle then ends there plus one forward timeout on the lease path.
A deadline armed later by another rule (plan 43 C7b's claim for an op that
met no outwait) is kept, never pulled back (ADR-83's never-shorten rule). The
requester stays in `Backoff` on this root and spends nothing (as before), so
a root that is deposed without knowing it holds the settle at most to the end
of its own term; under an S3 outage the root can neither archive nor renew,
so the hold also ends within one lease term, and the settle then ends at its
window as before.

**Integrity**: none. The answer is decided and journaled; the hold runs and
journals nothing, and only makes the unsettled `EIO` later (never earlier).
ADR-77's uncapped hold, where it applies, is unchanged (`settle_outwait`
never shortens a deadline).

**Consequences**: a settle may now wait up to the settle cap (69.5 s instead
of the 30 s window) for a slow archive, a delegate's stream or its own
upload, while the root's lease is usable; the FUSE request is held that long.

**Not covered**: a delegate's commit wait (`gen != 0`); the root's own settle
parked for its commit (`ParkedWhat::Finish`); `gate_settles_held_executed`
(ADR-79 S7).

See: `crates/authority/src/core/readindex.rs` (`on_held_reply_timer`),
`crates/authority/src/core/holder.rs` (`commit_wait_holds_settle`),
`crates/authority/src/core/client.rs` (the probe arm),
`crates/authority/src/core/avail2_tests.rs`.

## ADR-83: A releasing root holds a settle's deadline and is otherwise its Busy

**Status**: decided 2026-12-08 (`Q-RELEASING-BUSY`, seed 917 of
`sticky-s4-idle+unsettled+part2-1_4000_12000` at lr; reviewed). A product
change, both ack modes. Closes the "releasing root's `Busy`" item of
[ADR-79](#adr-79-a-takeover-gate-holds-a-settle-it-cannot-answer-yet) and
amends its claim rule.

**Context**: a root whose lease release is in its final section
(`releasing`: the release CAS and its re-read) answers every forward `Busy`.
In seed 917 root 2's idle release ran from 32,180 to 34,178 ms under slow
lease reads; node 3's settle spent its attempts on `Busy`, its tick probes
heard `Busy`, and its window ended (EIO at 35,632 ms) while root 2 was a
sequencer until 34,274. Availability only.

**Decision**:

- A releasing root (`Core::releasing_holds_settle`: a held lease inside its
  term) answers a peer's settle (`req != 0`) `Held` of the releasing kind
  (`HoldKind::Releasing`, outwait 0). Non-settle forwards stay `Busy`; the
  recall, re-adoption and release-in-doubt holds come first, unchanged.
- The requester moves its second deadline by it (`settle_outwait`, capped)
  and otherwise treats it exactly as the `Busy` it replaces: an attempt
  spent (`retry_or_lease`), then the lease path, where a release that has
  landed is claimed; no holder named, no `held_by`, no lost-chunk label, no
  durability grace (FX-3 (c)), and ADR-77's `note_undecided` hears it as a
  `Busy`. ADR-78's tick hears it as a gate's `Held`.
- `Held::gate` became `Held::kind` (`Plain`, `Gate`, `Releasing`); no wire
  compatibility is kept.
- **The claim rule** (amends ADR-79): an outwait never spends plan 43 C7b's
  one-shot claim extension. It moves the deadline to `now + d + w` (capped)
  only; if the one-shot is not spent, the moved deadline owes it
  (`claim_owed`) in any phase, and the op is marked `outwaited` (sticky). At
  a firing an owed claim is judged with the lease as this node sees it then:
  taken while `claim_due + acquire_retry_max_ms` is still ahead; an op that
  met no outwait keeps C7b exactly (waiting on the lease, `claim_due` ahead,
  uncapped). Every claim after an outwait is capped by the settle cap, also
  one taken at a later firing after an owed claim was forfeited. The move
  itself still goes at once to the claim seen then, when that is later than
  the hold, without spending the one-shot (as ADR-79 did): judged only at
  the firing, the claim was lost where the lease is seen released or fenced
  by then (`flex-tight-late-applied-shortcut+unsettled` seed 700 and the
  `s3ack` sticky cell's seed 1760 at lr). With a renewed lease observation
  the firing's claim can be later still.
- **Never shorten** (amends every outwait: step 13, ADR-79, ADR-82, this
  ADR, and FX-3 (c)'s move): `extend_settle_deadline` compares a new
  deadline with the later of `settle_until` and the armed timer, so no move
  makes a deadline earlier. A settle sent down the lease path from the inbox
  is re-armed there with the ordinary deadline, which `settle_until` did not
  record; the first releasing `Held` moved it earlier and the settle ended
  in doubt (seed 1606 of `sticky-s4-idle+unsettled+part2-1_4000_12000` at lr:
  armed for 29.8 s, moved to 24.8 s; main answers it at 27.8 s). That re-arm
  is now clamped to the settle cap for a settle (and recorded in
  `settle_until`), so the rule keeps no deadline past the cap that an
  outwait could have pulled back.
- Counted per reply: `settles_held_releasing`; claims taken by an owed
  firing: `gate_outwait_claims_kept`.

**Bound**: every move an outwait makes, and every claim after one, is
capped by the settle cap; the settle ends there plus one forward timeout, as
ADR-79. Kept beyond it only what is armed past the cap by a rule that makes
no outwait: plan 43 C7b's uncapped claim for an op that met no outwait (as
on main). The inbox's lease-path re-arm is clamped to the cap for a settle.
The lock doubt hold's sizing (attempts + `settle_cap_span`) therefore holds
for every settle an outwait or the inbox re-arm touched; C7b's own case is
unchanged from main. The releasing node is asked again at the tick;
`holds_unexpired` ends the hold within one term if the release never
resolves.

**Integrity**: none. A releasing root executes and journals nothing for the
settle, before (`Busy`) and now (`Held`), and does not touch the release.

**Not covered**: the release in doubt (`release_unresolved`) keeps its plain
`Held` (follow-up `Q-RELEASE-UNRESOLVED-HELD`: in the prototype holding those
settles halved the `flex-tight*` lr failures, with its own fix-only class;
closed by [ADR-85](#adr-85-a-root-in-doubt-about-its-release-holds-a-settles-deadline-capped));
the root's own settle while releasing.

See: `crates/authority/src/core/holder.rs` (`releasing_holds_settle`, the
fenced branch), `crates/authority/src/core/client.rs` (`settle_outwait`,
`on_client_deadline_timer`, the releasing arm), `crates/meta/src/mutate.rs`
(`HoldKind`), `crates/authority/src/core/avail2_tests.rs`.

## ADR-84: A settle the inbox reroute sent to the lease path keeps probing

**Status**: decided 2026-12-08 (`Q-SETTLE-INBOX-ASK`, seed 1381 of
`sticky-s4-idle+unsettled+part2-1_4000_12000` at lr; reviewed). A product
change, both ack modes. Narrows the "settles on the inbox route" item of
[ADR-78](#adr-78-a-client-settle-on-the-lease-path-keeps-probing-reachable-nodes).

**Context**: ADR-78's tick and final ask skip a settle that holds an inbox
batch. In seed 1381 node 2's settle waited on an inbox batch while root 1 was
unreachable; when the link came back the inbox reroute forwarded it to root 1,
which was re-acquiring after a suspend and answered `NotHolder { 0 }`. The
settle went to the lease path with its batches live, its own acquisition stalled
on slow lease reads, and nobody asked root 1, in force from 18,675 to 20,259 ms:
an unsettled `EIO` at 20,371 (I4). Availability only.

**Decision**:

- A settle with inbox batches that its own withdrawal owns
  (`ClientOp::settle_withdrawing`: `settle && withdraw.is_some()`, the test
  `send_forward` already uses to send a settle beside its batches with no
  tombstone first) is admitted to ADR-78's tick and final ask once the inbox
  reroute has sent it to the lease path:
  - the mark `ClientOp::inbox_rerouted` is set where `inbox_reroute_if_linked`
    forwards a settle that has a withdrawal and batches, and cleared only by
    `inbox_enqueue` (the op waits on a batch again);
  - `lease_path` entered by any route but an inbox wait (`from_inbox`) while
    the mark is set sets `ClientOp::inbox_ask_ok`, which is never cleared;
  - `settle_ask_fits`: `inbox_keys.is_empty() || (settle_withdrawing() &&
    inbox_ask_ok)`.
- What sends it there: `NotHolder` (also after a redirect), `Busy`, a forward
  timeout or failure and a releasing root's `Held` once the attempts are spent,
  a retry whose lease read finds nobody to forward to. A plain or a gate's `Held` keeps the settle
  asking the node that holds it from `Backoff` (not the lease path); the mark
  outlives that wait.
- Everything else is ADR-78's: the rotation, delays, adoption of outcomes
  only, the final ask's one forward timeout. The probe is the reroute
  forward's own message (settle, `inbox_ever`, `touched_gen`, routed by no
  generation). No change at `send_forward`.
- A probe adopted while the settle's route waits for its tombstones drops
  that wait (`route_waiting`): the op has its answer, and the last
  acknowledgement must not send it round its route or into an inbox batch
  again. The withdrawal's tombstones still run.
- The tick may probe while this node acquires the lease; the reroute does not
  forward then (WP6.1). Safe for a settle: it runs nothing, a lease won
  meanwhile resolves the op in a phase that adopts no answer, and the node's
  own gate drains only after recovering its predecessor's rows.
- Why this narrow: the reroute is when the requester learns a sequencer is
  reachable over P2P again while its settle is tied to the inbox, and its first
  probe follows the reroute's own forward. Probing every settle with a
  withdrawal (prototype) cured the same seed but moved the schedules of about
  17 % of the `flex-tight*` seeds: 185 fix-only failures against 224 cured.
- Counters: `settle_lease_asks_inbox`, `settle_final_asks_inbox`,
  `settle_inbox_asks_adopted` (an outcome adopted while a batch was live).

**Bound**: unchanged from ADR-78: one probe per delay, the final ask's one
forward timeout once. The F1 wait (no unsettled `EIO` before a window after the
last tombstone's acknowledgement, not capped) is checked first at the second
deadline, so the final ask cannot end a settle earlier. A settle that returns
from an inbox wait keeps being probed up to its cap (the from-inbox clamp and
never-shorten rule of
[ADR-83](#adr-83-a-releasing-root-holds-a-settles-deadline-and-is-otherwise-its-busy)
are untouched).

**Integrity**: none. A probe executes nothing. An answer that ends the op is an
outcome from the dedup (a committed row) or a refusal the root journals before
it answers (`settle_refusal`; an inbox-ever rid's designation refusal,
`root_journals_inbox_ever`); a batch drained later dedups on that row and a
successor recovers it before its gate drains. A settle back on the lease path
after an inbox wait (the flag is sticky) also has its own newer batch live
beside the probe, a batch its withdrawal does not own: safe too, a settle's
batch only answers or refuses the rid, and `send_forward` already sends a
settle beside it with no tombstone. Main already relies on this with
a batch live: the reroute's own forward, a root's redirect followed beside the
batches, and ADR-78's tick after a withdrawal gave up (`settle_withdraw_gave_up`
empties `inbox_keys` with the batch possibly live). A designee owning the keys
answers the probe `Fenced` (routed by no generation); the tick only hears it,
the final ask follows it as any settle's answer (ADR-47).

**Not covered**: an inbox settle on the lease path that the reroute did not
send there (an inbox wait's end, the settle's own route); a settle that began
during a non-settle op's reroute withdrawal; batches without the settle's
withdrawal; a requester whose link view lags a short root run (seed 1705,
`Q-SETTLE-LINK-LAG`); a release in doubt's plain `Held` reached by a probe
(seed 1036 of `flex-tight-late-applied+unsettled`, plain: the rule makes it
fail, `Q-RELEASE-UNRESOLVED-HELD`; closed by
[ADR-85](#adr-85-a-root-in-doubt-about-its-release-holds-a-settles-deadline-capped)).

See: `crates/authority/src/core/client.rs` (`settle_ask_fits`, `lease_path`,
`ClientOp::settle_withdrawing`, the probe arm of `on_mutate_reply`),
`crates/authority/src/core/inbox.rs` (`inbox_reroute_if_linked`,
`inbox_enqueue`), `crates/authority/src/core/inbask_tests.rs`.

## ADR-85: A root in doubt about its release holds a settle's deadline, capped

**Status**: decided 2026-12-08 (`Q-RELEASE-UNRESOLVED-HELD`; seeds 1547 of
`flex-tight-late-applied+unsettled` and 1508 of
`flex-tight-late-applied-shortcut+unsettled` at lr, 1036 of
`flex-tight-late-applied+unsettled`; reviewed). A product change at the
holder only, both ack modes. Closes the release-in-doubt item of
[ADR-83](#adr-83-a-releasing-root-holds-a-settles-deadline-and-is-otherwise-its-busy)'s
"Not covered" and the seed 1036 item of
[ADR-84](#adr-84-a-settle-the-inbox-reroute-sent-to-the-lease-path-keeps-probing)'s.

**Context**: a root whose release CAS got no answer and whose re-read failed
waits, fenced, for a read of the lease (`release_unresolved`, the 2026-11-18
amendment of ADR-22). It answers every forward a plain `Held`: the requester
keeps asking it from `Backoff` and spends nothing, but its second deadline
does not move, so a settle ends at its window while the root is still in
doubt, which lasts up to the honour end of its lease (one term). In seed 1547
root 3's release CAS timed out at 17,697 ms and its re-read failed under an
S3 cut; it answered node 1's settle a plain `Held` every ~220 ms and the
settle was told an unsettled `EIO` at 22,318 (I4); root 3 gave up at its
honour end at 23,006 and node 2 held the lease from 22,228. On 44368f85 this
was 488 of the 976 I4 failures of the five `flex-tight*` labels at lr (2,000
seeds each). Availability only.

**Decision**:

- The fenced branch of a forward answers, in this order: the recall hold, the
  re-adoption hold, the release in doubt, the gate's outwait (ADR-79), the
  releasing hold (ADR-83), else `Busy`. In the release-in-doubt arm a peer's
  settle (`settle`, `req != 0`) is answered `Held` of the plain kind with an
  outwait of 0 (`MutateOutcome::held_outwait`) while the node's term has not
  run out (`Core::unresolved_release_holds_settle`: `release_unresolved` and
  `holds_unexpired`, which is false without a held lease, for a lost one and
  under an epoch hold). Otherwise, and for every non-settle forward, the plain
  `Held` with no outwait, as before.
- Only the outwait is new. The kind stays plain, so the requester does what it
  did (asks the node again from `Backoff`, spends no attempt, names it holder,
  pins ADR-78's hint from a probe, FX-3 (c) at a final ask, ADR-77's
  `note_undecided`) and moves its second deadline to `now + w`, never earlier,
  never past the settle cap, with ADR-83's claim rule (`settle_outwait`). The
  requester code is unchanged (ADR-82 gave the plain kind's outwait to the
  `Held` arm and the probe arm).
- Not the gate kind and not ADR-83's `Busy` parity: both change how the
  requester routes every op that meets the node (no holder named, the tick's
  rotation moved; v1 also sent settles to a lease path the node may still
  hold), not only settles about to end. In the prototype they left 24 and 41
  fix-only failures against 10 for this rule, and `Busy` parity raised lease
  reads 2 % in one label.
- Counted per reply: `release_unresolved_settles_held`.

**Bound**: every move is capped by the settle cap (`2w + H + T + max(2F,
seal) + drt`: 69.5 s at the defaults, 14.9 s in the sim; as re-based once by a
withdrawal give-up), plus one forward
timeout when the settle is on the lease path then (ADR-79's bound); the
outwait is 0 and relative, so the hold needs no shared clock. One node's hold
lasts at most its doubt: the honour end of the held lease less the margin
(the reread timer gives up there), a shutdown or an epoch hold ends it at
once; then the node answers `NotHolder` (given up, landed, deposed) or answers
the settle (kept, its renewal CAS landed). Consecutive roots in doubt (each
acquires, releases at once and is in doubt again) chain up to the cap.

**Integrity**: none. The node is fenced: it executes and journals nothing for
the settle, before and after (only the reply's outwait changed). The requester
only ends its settle later, never earlier; a later end can only give ADR-80's
tombstones more room and remove late landings.

**Consequences**: a settle that meets a root in doubt waits for the doubt, up
to the cap, instead of its window; the FUSE request is held that long. The
sim's proportions flatter the cure: its cap span is 2.5 terms (14.9 s against
a 6 s TTL), so a settle that waits out one doubt has ~9 s left to find the
successor; at the defaults the cap span is about 1.16 terms (69.5 s against
60 s), so one doubt run to its honour end leaves under 10 s, less than a
takeover gate's quarantine: in production a single root in doubt can hold a
settle for most of the cap and still end it in `EIO` (main ends the same
settle in `EIO` at its window). The lock doubt hold (`attempts +
settle_cap_span` from the engine's in-doubt answer) covers a settle ended by
its cap. The once-only extensions past the cap (final asks, a withdrawal
give-up's re-base, C7b) are as before ADR-85: ADR-85 adds none. It ends more
settles at the cap: in the landing, one lock-tagged settle ended 1 ms past its
span (timer lag), against 13 per 1,000 seeds already on the base in
`locks-root-own-unlinked-partition`.

**Not covered**:

- Two other `Held`s a node in doubt sends with no outwait: the re-ask of a rid
  whose answer is parked at the node (`reattach_parked` returns before the
  fenced branch, and the parked reply's outwait comes from
  `commit_wait_holds_settle`, false while releasing), and the M12 early return
  for keys delegated to the node itself (before the fenced branch).
- The oracle counts a root in doubt as a reachable sequencer once its path to
  S3 heals, while by design it stays fenced until a read and a renewal CAS of
  its own land (`Q-ORACLE-DOUBT-ROOT`): part of the remaining failures (and of
  main's, seeds 1547, 1508). Since addressed in the simulation by ADR-58's in-doubt
  amendment.
- A release that landed while the node in doubt has not seen it yet keeps the
  settle asking that node (and ADR-78's tick pins its hint on the node) until
  it learns or gives up; a successor is found only through this node's own
  lease reads. The fix would be on the requester (no hint pinned on a plain
  `Held` with an outwait of 0 from a node the lease object no longer names).
- The root's own settle while in doubt.

**Numbers**: the prototype (this rule, 0cac5329) against 44368f85, 2,000 seeds:
`flex-tight*` lr 424 vs 978 failures (10 fix-only, 564 base-only), plain 58 vs
62 (0 fix-only), the five qsla cells unchanged (the rule never fires there);
lease GETs +0.13 % over the flex lr labels. The landing's figures are in its
report.

See: `crates/authority/src/core/holder.rs` (the fenced branch,
`unresolved_release_holds_settle`), `crates/authority/src/core/release_doubt.rs`,
`crates/authority/src/core/client.rs` (`settle_outwait`, the `Held` arm, the
probe arm), `crates/meta/src/mutate.rs` (`MutateOutcome::held_outwait`),
`crates/authority/src/core/relunr_tests.rs`.

## ADR-86: A lock grant is rotated when a write under it ends in doubt

**Status**: decided by the maintainer on 2026-12-09 (`Q-LOCK-DOUBT-HOLD-SPAN`,
option U-c: stop the abandoned write from landing). A product change in the
lock tables, the core's client and lock code, and one field on the renewal
message. Amends [ADR-49](#adr-49-a-late-landing-is-bounded-by-what-the-executor-itself-can-see)'s
lock rule.

**Context**: ADR-49 made a new local turn wait for a tagged write left in
doubt until the core finishes it, at most `attempts + settle_cap_span` from
the doubt, on the premise that the core's finish comes before that bound and
that nothing of the write can execute after the finish. Both were false. A
settle runs past the bound: a withdrawal's give-up re-bases its cap (up to
`f + w` more), a durable grace and a final ask extend it, ADR-77's hold and
plan 43 C7b's claim are not capped, and the inbox moves the first deadline.
An engine give-up at once (an interrupt, the soft timeout, the kernel cap)
starts the wait at the submit, so the wait lapsed while the core still held
the op. And two copies of the write can still execute after the core ends it
in doubt: an inbox batch whose tombstone failed (U1) and a forward delayed in
transit to the root or a stealable holder, which no echo binds (U2). Every
P2P request is its own stream, so renewals and later writes overtake a stuck
one. The executor judges such a copy exactly while the grant is live at its
owner, and the node keeps the grant live by renewing it for its next turn:
the copy landed over the next turn's acknowledged write.

**Decision**:

- **The wait is level.** The core registers its own tagged client ops with
  the lock table at the submit and unregisters them at its two removal
  sites. A doubt noted for a registered op holds new owners back while the
  core has the op, with no time end, on the grant's lineage and on every
  inode the op mutates. A doubt of an op the core never registered keeps the
  timed bound. A registration the core no longer has is a bug, checked at
  every step (`lock_holds_orphaned_max`, a debug assertion).
- **The in-doubt finish rotates the grant.** Before the in-doubt answer
  leaves, the core notes the doubt itself and marks every grant the tag
  names (through the lineage: the held grant's current id, possibly
  another file's, since a tag names one grant per minter). Every owner waits
  on the op's inodes and on every inode the op's lock owners hold a lock on
  (the whole files its process works on: for SQLite the database, `-shm`
  and `-wal`; registered at the submit, with each token grant's own inode)
  until each grant is held here under a newer id. The same inodes are held
  while the core still has the op. A grant that leaves the
  node unrotated (released, dropped unreleased, lapsed), or had left it
  before the in-doubt end, may still be live at its owner up to its window:
  its gates then stand for a token memory (`TTL + 2 × margin`) from when its
  absence is first seen. An owner that already holds a lock on the inode
  waits too, for any new range or a stronger mode (decided by the maintainer
  on 2026-12-09; closes `Q-LOCK-COHOLDER-GATE` for the doubt path): a late
  copy of the doubted write replaces the file's whole manifest or its
  attributes, which no byte range of the write bounds, so narrowing by
  overlap was not sound. A re-assert or downgrade of a range the owner
  already holds goes on: it gives no new write turn.
- **The rotation rides the renewal.** Once no op of the core's own tagged
  with the grant is sent and unfinished (ops not yet sent are held for the
  rotation or tagged after it), and the grant is not lapsing, its next
  renewal carries `rotate`, also while the grant is being released (a
  wanted rotation keeps a recalled grant renewed, unpinned or not). The tick polls
  while a rotation is wanted. It is sent again when its answer has not come
  within a forward timeout, so two may be out (or one delivered twice);
  the owner mints for the first only (below). After a rename from a
  rotation sent again, the node still renews at once and holds its new ops
  until a renewal answer confirms the id while no rotation request of the
  grant's lineage is out to another owner (one out to the owner that
  answered cannot mint over its answer; one out to a takeover's successor
  could). "Out" is read from what the core has in flight, renewals and their
  late entries and its own results held for a lease read, so a request that
  ended any way (an answer, a transport failure, a restart, the aging below)
  is simply gone (a late entry stops counting as out when it ages, after
  `LATE_RENEW_MS`, 60 s). A release begun after the rotation left holds its
  flush for the answer. Only an answer to a rotation request clears it (a
  re-sent one is answered with the record's id): a timeout, a relearn, the
  aging or another renewal's answer says nothing about the mint. The grant
  stays renewed meanwhile, recalled or not, so the rotation is sent again
  until it is answered or the grant goes. The owner does not mint
  under a final mirror nor on an epoch re-claim's renewal-only route. A
  recalled grant is rotated too, in place, and stays recalled (its recall
  is sent again for the new id), as `lock_grant` upgrades a recalled grant:
  its release waits for the node's owners under it, who may be waiting at
  this very gate, so waiting for the release would wait on itself.
- **The owner re-affirms under a new id.** For the node's live record
  (recalled or not), outside a grace and with its tenure floor known, the owner mints
  a new id over the record (`LockTables::grant` removes the record and mints
  in one critical section), settles the tagged writes pinned under the old id
  and answers with the new id. A request naming an id the record no longer
  has (a copy or a re-sent request whose first one minted, or an id
  replaced meanwhile) is done: the owner settles the tagged writes and
  answers with the record's id, unminted (`lock_rotations_stale`), since a
  second mint would kill the id the first answer handed out, under which
  the node may already write. Otherwise it renews as usual. The node
  renames its held grant in place, as for any renewal answered under a newer
  id: local locks, unpublished writes and the release in flight continue,
  the old id joins the lineage, nothing is fenced or tainted, and a lapsing
  grant resumes. That holds whatever node minted the new id (a moved
  delegation, a takeover).
- **Writes wait in the core while the rotation is pending.** An own tagged
  op is tagged with each grant's current id at the submit (a tag the engine
  built before a rename), and one naming a grant whose rotation is wanted is
  held, with nothing sent (registered as the core's, so its caller giving up
  holds its files), until the grant is renamed or gone here (or, renamed by a
  rotation sent twice, until a renewal confirms the id), then submitted
  under the current id; so is one held at the core's gate behind the doubted
  op, which that op's finish lets go. An own write under an id whose grant
  left the node unrotated after a doubt (released, dropped, lapsed) is held
  until that id's gate ends, a token memory, after which its record cannot
  live at the owner (it is then refused there): sent earlier, it could be
  judged exactly before or after a copy of the doubted op. A grant is not
  released either while a doubt's gate stands on its file: the doubted op
  may carry another file's token (a cross-file token), live at its owner,
  and a copy of it land on this file after the next holder's writes (model
  test seed 93). The grant stays renewed meanwhile; the recall waits for the
  gate (the rotation, or a token memory). The hold does not cover the
  gated file's grant lapsing instead (its renewals failing) while the
  token grant is live at another owner: that file's owner outwaits it and
  may grant the file elsewhere, and its executor, which does not hold the
  other owner's record, judges the token by its window alone (up to a lock
  TTL from the send), so a copy can still land there within that window.
  For a writer holding a lock on that file this is closed by
  [ADR-91](#adr-91-an-own-write-holds-its-files-releases-and-a-holders-write-names-its-files-grant)
  (Q-LOCK-CROSSFILE-INFLIGHT): its write names the file's grant and is
  refused once that grant lapsed; a writer holding no lock on the file makes
  no exclusion claim (ADR-91's accepted case). A grant being released holds
  its flush for the rotation too, whether or not one left yet, and stays renewed
  meanwhile, recalled or not, so the rotation goes out and is re-sent: a
  flush under the old id could land before a copy of the doubted op, which
  would then overwrite what the unlocking owners wrote (model seed 206). The
  recall waits for it: one rotation round trip after the grant's own ops in
  flight end (each at its deadline, or for an `ack=s3` op held by ADR-77,
  when that hold ends: no time bound, on purpose; see below), plus a
  forward timeout per re-send;
  nothing in it waits for a local unlock (the release began after the last
  one), and a grant whose owner stays unreachable lapses, which ends the
  wait. So no copy under the dying id (an inbox
  batch would be refused) leaves the node, and the grant's in-flight ops
  drain for the rotation to go out.

**Why it is enough**: from the mint, the old id has no record at its owner.
A copy with no receipt is refused, and one with a receipt is long past its
window: the window ends within a lock TTL of the write, and the finish comes
at least the attempts later. A copy that passed its check at the write just
before the mint is in its transaction, and the answer waits for it, so the
next turn's writes under the new id execute after it, or it never runs.
Residual: a renewal of the old id delayed past the mint, installed at a
table that still has an unconfirmed record or reclaims it in a grace, would
confirm the old copy again. That takes a transit delay longer than the
attempts: ADR-49's accepted transit residual. Likewise a rotation request
out to another owner and delayed in transit past its late entry's aging
(60 s), then minted there: an id it renamed to was confirmed meanwhile by
the owner the node now renews with, and the late mint kills it (writes
under it refused). A release flush is never let go on the aging alone.

A request naming an id the record no longer has includes an older id after
a takeover: a successor whose non-final mirror predates the mint has the
pre-mint id, and its answer to a rotation or renewal of the minted id
(`own_grant`) renames the holder back to it, as a plain renewal does. That
is safe because the mirror's record is unconfirmed: the renewal that
confirms it is sent after the doubt's finish, which comes at least the
attempts after the doubted op's token window, so a no-receipt copy tagged
with it fails `confirms()` and a receipt copy is past its window. It rests
on the attempts being at least the window.

**Consequences**: latency only, and only after a write under a lock already
ended in `EIO` (in doubt). Every connection of that node to the files of the
writer's process waits:
for SQLite in WAL mode, `SQLITE_BUSY` (or a blocking wait) on that node's
connections to that database until the doubted write settles, from seconds
up to about 90 s at the defaults (the rest of its attempts and its settle),
longer under a C7b claim or ADR-77's hold, then one rotation round trip.
Nothing in it waits for a local unlock, so it cannot wait on itself: the
hold ends with the core's finish, the gate with the rotation (sent also for
a recalled grant) or, for a grant gone from the node, a token memory; every
state that puts a rotation off ends on its own (a renewal answered or timed
out, a lapse decided, a grace or a re-claim over, a tenure's floor known, a
final mirror's tenure ended). Another node's lock request on a doubted
grant's file waits for the recall: the release's flush waits for the
rotation, one round trip after the grant's own in-flight operations end
(each at its deadline; an op ADR-77 holds unsettled, for an S3 outage or a
holder-to-root cut, ends only with that hold: then so does the recall's
wait, see ADR-77's Consequences), plus a forward timeout per lost request.
The busy wait is not capped on purpose: such an op may already be executed
and parked at the holder, and a flush under the new id could then land
before its row, the overwrite this ADR exists to stop. It
needs no local unlock, and an unreachable owner ends it by the grant's
lapse. Counters: `locks.coholder_gate_waits`,
`locks.coholder_gate_wait_ms_max`, `lock_rotations_recalled`. New owners on the inodes involved wait for one renewal round trip
after the grant's in-flight operations end (the node's own new writes under
the grant wait meanwhile; a continuing writer's operation that stays in
flight delays it, up to that operation's own bounds; under ADR-87's archive
waits (`AwaitingArchive`, `Held` of kind `Archive`) those bounds are the
holder-to-root cut or the S3 outage, so the rotation and every new tagged
write under the grant wait that long: latency only), for a token memory
when the grant left the node unrotated, and before the finish while the
core has the op (the settle's real overruns, unbounded under ADR-77 (both modes since
[ADR-87](#adr-87-under-acklocal-another-nodes-write-is-acknowledged-only-once-it-is-in-the-bucket-or-on-a-group)), ADR-87's archive waits and C7b).
With the owner unreachable they wait until the grant lapses on the node. A
recalled grant is released as before, dropped unreleased as a doubted one.
The cost may fall on another file's lock. Counters: `lock_rotations_wanted`,
`lock_rotations_sent`, `lock_rotations_served`, `lock_rotations_deferred`,
`lock_rotations_done`, `lock_rotations_abandoned`, `lock_rotation_pending_ms_max`,
`lock_rotation_open_ms_max`, `lock_rotations_restart`,
`lock_rotations_stale`, `lock_rotation_deferred_ops`, `lock_holds_orphaned_max`, `locks.doubt_gate_waits`,
`locks.doubts_evicted` (`SWEEP-LOCKSPAN`).

An in-process restart of the core rotates the grants of the ops the earlier
core had and gates their files, as at an in-doubt end (`lock_rotations_restart`).
The restarted core arms its renewal tick for the grants it finds, counts the
earlier core's renewals as unanswered, keeps the earlier core's rotations as
sent (due again at once, a release's flush still waiting for them) and asks
again for the flush of a release that core began.

**Rejected**: gating only co-holders whose new range overlaps what the
doubted write wrote (the core sees no written extents: a data write is a
whole-manifest commit, a `Setattr` is inode-wide); dropping the grant at the withdrawal's give-up (a no-op while
the writer still holds its lock, it skips the release's flush, and it misses
the delayed forward); acting at the give-up (it misses U2 and parks, and a
give-up settle that is answered later needs nothing); a larger timed bound
(still not the settle's real end, and it does nothing after the finish).

**May revert**: no.

See: `crates/meta/src/locks.rs` (`register_op`, `rotate_doubted`,
`take_rotations_due`, `rotation_pending`, `local_set`'s gate),
`crates/authority/src/core/locks.rs` (`lock_rotate`, `lock_rotate_doubted`,
`lock_release_deferred`, the renewal tick), `crates/authority/src/core/client.rs`
(`submit_as`, `finish_in_doubt`, `holds_lock_op`),
`crates/authority/src/core/lockspan_tests.rs`.

## ADR-88: No error is told while a copy of the write may still take effect (phase 1: core fences and journaled refusals)

**Status**: decided by the maintainer on 2026-12-09. Phase 1 of 4 of the
"doubtfence" fix: the core-side fences and the journaled refusals, which
change no caller-visible wait. The later phases are the caller side (async
FUSE and the transport), the doubt wait (no unsettled `EIO` for a client or
system op) and per-mount incarnations; this record grows with each. Amends
[ADR-49](#adr-49-a-late-landing-is-bounded-by-what-the-executor-itself-can-see),
[ADR-75](#adr-75-an-eio-from-a-forwarded-write-may-still-land-a-holder-dark-from-its-commit-past-the-requesters-deadline)
and
[ADR-76](#adr-76-a-non-stealable-holder-runs-a-peers-forward-only-inside-its-requesters-echoed-budget)
as far as phase 1 goes, and plan 30 M2's age-only retention.

**Rule** (the whole fix; phase 1 delivers its first half): no caller is told
that a write failed while any copy of it, or its data, may still take effect.
Before an error answers, the rid's decider has journaled the refusal, and the
refusal is kept while any copy can still run. A copy that never executed
anywhere may be fenced; a journal replay of an executed or acknowledged row is
never fenced.

**Context** (phase 1's part):

- Seed 438 of `sticky-leave+settle`: the root answered a forward's cross-subtree
  `EXDEV` with no row of the rid in any journal (ADR-47 rule 2 journaled only a
  rid that had been in an inbox). The requester relayed the final answer, the
  designation ended, and a delayed copy of the same rid then ran. The same
  held for `EROFS` of an untouched rid, for `EAGAIN` of a stale base, and for
  the answers `eio_unless_recorded` and the shadow install made up (`EIO` for a
  row that stands and may land).
- `completed` rows and `recent` outcomes were dropped by age (900 s) and at the
  requester's `acked_through`, while a copy of the rid could still arrive
  (a forward delayed in a queue, a batch in an inbox, a settle at a dark
  holder): the dedup that makes a refusal final then found nothing, and the
  copy ran or was refused anew beside an executed row.
- ADR-76's echo bound a non-stealable delegate only. The root and the stealable
  delegates ran a forward whatever the requester had promised, so a copy delayed
  past its budget could run after its requester had answered the rid in doubt.

**Decision** (phase 1):

- **DF2, the answer equals the decider's row.**
  - Every final refusal of a forward is journaled before it is answered
    (`root_journals_refusal = !root_holds_touched`): the root's row 8 is gone,
    the designation's `EXDEV` and an untouched `EROFS` are `Refused` rows, the
    answer waits for their commit as any refusal's does, and a later copy of
    the rid dedups to them. A root's own op journals its refusal when it was
    ever sent anywhere. `EAGAIN` of a stale base is journaled too.
  - `held_unless_recorded` (was `eio_unless_recorded`): a class the store
    cannot record (the `Lone` re-tag failed) answers a non-final `Held`, not
    `EIO`. A peer asks again, spending no attempt. This node's own op stays
    registered, marked as one that may have run, and asks again at its backoff;
    at its deadline it ends in doubt as on main, until the doubt wait (phase 3).
    The same at the parked replies' re-tag sites in `readindex.rs`.
  - A shadow install that fails after the sequencer accepted the op no longer
    answers `EIO`: the op waits for its row in the log and answers `Accepted`
    from it (`AwaitingLog`), in doubt at its deadline as on main.
  - **The S-check**, at both ends. At the executor's answer funnel
    (`send_answer_committed`): a final answer with no row of its rid is
    `Held` (a refusal's row is journaled then, `unjournaled_final_refusals`), and
    one whose kind or code disagrees with the row is `Held`
    (`answer_row_mismatch`, an `error!`, asserted in debug). At the requester's
    funnel (`finish`): a refusal is not delivered for a rid that executed by a
    row that stands for this node: the applied log's row
    (`requester_answer_mismatch_log`: two deciders, an `error!`, ceiling 0), or
    one of this node's own unshipped journal (or `recent`) while it holds the
    lease (`requester_answer_withheld_own_row`: a holder cut off from the lease
    object that has not learned of its deposition yet; the answer is delivered
    once the recovery rolls the row back; a wait, no ceiling). Narrower than
    "own journal, shadow or applied log": a deposed holder's rows, a
    delegate's own stream rows and shadows are what a deposition or a
    generation's end rolls back, so they do not count.
- **DF0, refusals outlive copies.**
  - The requester publishes a floor and pins. The floor of `(node,
    incarnation)` is the highest seq with every seq at or below it reported
    (decided, never sent, or run locally); a pin is a seq at or below it that a
    copy of may still run: an op the core still has (reported early by the
    engine, a cancelled caller's), a decided rid until its last forward's echo
    budget has passed (`ClientOp::promised`, on the requester's wait clock, which
    never over-counts), and a rid whose inbox batch is not known to be
    resolved (until its outcome is in the log). At most 4,096 seqs are pinned;
    past that the floor is held back instead of listing more.
  - Forwards carry the floor (`acked_through`) and the pins as ranges
    (`DoubtFence`, at most 256 ranges: past that the floor is held back too,
    so a forward's pins stay under an eighth of a frame). A receiver files them
    under the rid's requester incarnation, so a requester sends them only with
    its own current incarnation's rids: a forward of another node's rid (a
    settle of a stranded row, a placeholder or a dropped entry) or of an
    earlier incarnation's (a restarted node's replay) carries none (`0`, no
    pins), which is not recorded. The lease holder journals `RequesterFloor` when either
    changed, at most once per settle window per requester (its own included),
    so every replica learns them from the log. The row is journaled only while
    the tenure takes new mutations (as an inbox ack): one journaled after a
    release's drain would ship nowhere. A deposed holder's floor row kept as a
    member copy is dropped when a newer epoch names its tail, like an undecided
    `DropHeld`: the next forward publishes the floor again, and a floor a
    replica lacks keeps rows, it never drops one.
  - A replica merges the floors it hears (`FloorPins::merge`): a seq any of
    them killed is dead for good (the higher floor, with the pins the lower one
    did not kill), whatever order they arrive in. A decided rid is pinned again
    only by a journal replay, which no floor fences, or by a client's retry by
    rid, which dedups to the rid's row (every final answer has one) or, with
    none (the rid ended in doubt), is discarded as dead and ends in doubt
    again: the retry's pin at the requester does not revive it where a floor
    killed it (a double apply of a pruned rid otherwise). A floor only seen
    on a forward is not durable: a restart forgets it, and only a logged one
    is remembered. A logged floor that cannot be read is no answer: the
    executor holds the copy (a forward `Held`, a batch halted for its next
    drain, a replay entry not retired; `floor_read_held`), never takes it for
    live. A deposed holder's tail drop removes the member copy of the floor
    row only: the floor is applied to the node-local `req_floor:*` keys when
    it is journaled, and nothing but the monotone merge writes them. A
    namespace rebuild merges the rebuilt replica's floors into the store's
    (the rows below its adopted position are not applied again).
  - A store drops an outcome row (`completed`, `recent`) only if the rid is dead
    (at or below the floor and not pinned) and the retention has passed. A
    requester with no published floor keeps its rows; so do rows of this node's
    own unshipped journal. `recent`'s per-requester cap evicts only dead
    outcomes and otherwise grows (`recent_over_cap`).
  - An executor that meets a copy of a dead rid with no row discards it
    without running or journaling it: a forward is answered `Fenced`, a batch
    op is skipped (its position acknowledged), a park is dropped on release. A
    client settle for a dead rid with no row is `Held` and nothing is
    journaled (`settle_below_floor`): settles carry no echo, so no pin covers a
    settle copy sent after the op's last forward, and the network can deliver
    one after the floor passed it; its requester has decided, so the discard
    is safe and the count is not a violation (its sweep ceiling stays 0, see
    TESTING.md). A foreign or unacknowledged replay entry of a dead rid is
    retired (`replay_retired_below_floor`) and the queue head moves on; its
    requester makes no conflict copy of it, as main does for an `Abandoned`
    entry, and placeholder and drop-held settles are journal replays, settled
    as on main.
  - **A requester pins what it may still replay.** Its floor passes a rid when
    the caller is answered, which can be before the log has the outcome: the
    requester keeps the op (a shadow, an unshipped row of its own, an entry of
    its replay queue) and runs it again by rid if the holder's journal is lost.
    Those rids are pinned (`Meta::refresh_replayable`, `Core::publish_floor`)
    until the log brings the outcome, so no store trims an outcome its
    requester could still ask for, however long the requester sleeps or is cut
    off. The pins are the rows themselves: they survive a restart of the
    requester in the floors already logged, and they need no bound of their
    own, since past `MAX_PINS` the floor is held back. Whoever hears a floor
    held back below an earlier one keeps the earlier one's pins
    (`FloorPins::merge`). Every publication reads the rows recorded since the
    last one, in one read transaction; all of them are read again only after a
    segment was applied or the queue changed.
  - **The one exception: an outcome that may have been trimmed.** Versions
    before the pin above logged floors that kill a rid its requester may still
    replay. For such a rid "no outcome" has two readings, never ran and ran
    long ago, and running it would put an old value over a newer one. Each
    store therefore keeps, per requester incarnation, the highest seq whose
    outcome it trimmed (`store::trims`), moved in the transaction that trims.
    A rid above the mark never ran and runs. A rid at or below it, killed by a
    floor and without an outcome, is not run by any executor
    (`MetaError::OutcomeTrimmed`, in `execute_tagged`). The mark alone is not
    enough: a trim skips pinned rids, so a lower rid may be pending below it;
    the floor's pins say which. A store loaded from a commit or written by an
    older version does not know what was trimmed and takes every rid a floor
    killed for one that may have been, if its requester incarnation may have
    begun before that: the engine reads which from the mount records at the next
    mount, or at once in a rebuild (`Meta::scope_trims`). An incarnation that
    began later has all its outcomes in the log after the load. With pinned floors the exception never
    applies, so O7 stands as it is.

    The refusal is no outcome: the rid may have a `Completed` in the log that
    the executor trimmed and its requester has not applied yet. The executor
    logs `LogRecord::Unvouched { rid }` in its place, and its answer decides
    nothing. The requester looks once its log has reached that row. If the
    outcome came before it, the op is done and forgotten. If not, nothing can
    tell any more, and it keeps the op: content as a conflict copy, any other op
    whole in `status.held.set_aside[]`. The next `fsync` of what it touched
    reports it, and later ops go on; until the row arrives only those on its
    keys wait. No replica runs the rid after the row. `Refused { EALREADY }`, as
    first built, put two outcomes of one rid into the log (O6) and failed the
    `fsync` of a write that had landed.
- **DF4, the echo at every executor.** `echo_governs` covers the root and every
  generation of the node, stealable or not, with no lease-holder exemption.
  The root judges a peer's forward at arrival and again, on a fresh reading,
  right before it runs it; a forward it parks keeps the instant its first
  judgement allowed (`run_by`) and is judged again at the release, and a retry
  that re-attaches to the park refreshes it. Exempt: settles, decided rids,
  journal replays, best-effort atime batches (budget 0, max-merge), and the
  restart quarantine's `Held`.
- **Stamps before the first forward (DF4's first contact).** A requester
  keeps a stamp it receives, whatever carried it, with its own WAIT reading at
  receipt: the proof of [ADR-76](#adr-76-a-non-stealable-holder-runs-a-peers-forward-only-inside-its-requesters-echoed-budget)
  needs only that the mint precedes the receipt, so the gate is unchanged and
  only the ways to receive a stamp grow. Every log frame carries its sender's
  own stamp; a subscription, a delegate's renewal and stream batch and a
  backup's acknowledgement carry theirs; the root keeps them (before it judges
  the message: a refused or dropped message's stamp was received) and relays,
  in each frame, the stamps it received directly from other nodes, once per
  subscriber, at most 64 (the freshest), none heard longer ago than the relay
  window (`relay_cap_ms`: a heartbeat and a quarter, at most half a settle
  window). Only the stamp crosses, never when the root heard it: the
  requester's elapsed time counts from its own receipt, so a relayed pair loses
  the time the root held it, which only moves `run_by` earlier (`Expired` at
  worst, never later). A held pair's quality is fixed at receipt and does not
  decay with its age, which is why the window is applied at the root only. Held
  with an origin: a stamp received from its minter (a reply, a carrier, a
  frame's own) replaces a relayed one and is replaced by a later reading of
  its clock (no pair is kept for being the most optimistic: a suspend the host
  did not count, `clock.rs` P2, would then stay in the pair for good); a
  relayed one fills an absent entry or replaces a relayed one of its clock with
  a larger reading, never a direct one, and one of another clock (a restart
  this node cannot order) only from the node that relayed the one held. Only a
  stamp received directly is relayed. The simulation audits every bound forward
  in true time against its requester's promise (`echo_bound_true_time`).
  An expiry of an echo built from a frame's or a relay's stamp is sent again at
  once like a challenge (nothing ran; the reply's stamp binds the resend, so a
  second expiry spends an attempt as before). Residual first-contact challenges: a forward before the first frame of a
  just-learned holder that was not a backup (S3 acquire), a delegate that
  renewed outside the window before a requester subscribed, a minter restart.
- **Oracles.** O2 (a final refusal a requester is sent has the decider's row
  before it leaves), O6 (a rid with both an executed and a refusal row in the
  log: the existing `refused_and_completed`), O7 (a journal replay is never
  `Fenced`, and never skipped by a drain: no batch position of one is
  acknowledged without an outcome of its rid in the log), all strict on every
  configuration; `SWEEP-DOUBT` per seed through a locked file
  (`AUTHORITY_SIM_DOUBT_FILE`). The floor a node last published is in
  `status.ack` (`floor_lag`, `floor_pins`).

**Rejected**: a tombstone that refuses a row a holder already ran; a wall-clock
TTL; keeping `eio_unless_recorded`'s `EIO` "because the requester retries" (it
finishes on any `Errno`); dropping rows of a requester with no floor by age (no
fact says its rids are dead); delta-encoded pins (ranges are as small for a
steady stream and need no per-peer state).

**Cost**: one `RequesterFloor` row per requester per settle window when its
floor moved; outcome rows of rids above their floor, pinned ones and those of
requesters that publish none are kept past the 900 s retention (150 B per row
per replica; the rows of a crashed incarnation above its last published floor
stay until a later phase ends the incarnation in the log); a designation's
refusal waits one commit before it is answered; a peer's first forward to a
root (or to a stealable delegate) is challenged once (the reply brings the
stamp), which is one round trip more at every first contact, so after every
takeover and every new delegate too: about 5% of the root-bound forwards in
the sweeps (2.9 a seed, against 55 the root judged), except where a stamp was
received first (above); a forward a root parks past its requester's budget is
`Stale` and sent again. A relayed stamp costs its forward the time the root
held it (at most the relay window) of its budget; wire: 24 bytes per stamp on
a frame, a subscription, a renewal, a stream batch and an acknowledgement, at
most 64 on a frame.

**Accepted cost, deferred to phase 4** (review SHOULD-5): the per-incarnation
state is never pruned: `Core::floor_journaled`, `Meta::floors` and the `local`
keys `req_floor:*` grow by one entry per `(node, incarnation)` that ever
published (the incarnation is bumped at every mount), and the in-memory
outcomes of a crashed incarnation above its last floor live until the holder
restarts (counted by `recent_over_cap`). A later incarnation of the same node
implies every rid of an earlier one above its floor is dead, which bounds all
three; phase 4 (dead requesters and incarnations) does it, with the log row
that ends an incarnation.

**Not yet closed** (later phases): the unsettled `EIO` itself (P1, P4, P5, P9,
P10), a pending caller's interrupt and the FUSE worker waits, `ENOTCONN` after a
departure, dead requesters and incarnations. An op in `Err(Intr)` is not
reported decided early: the core pins any op it still has.

See: `crates/authority/src/core/holder.rs` (`root_journals_refusal`, the root's
echo gate and the below-floor discard), `crates/authority/src/core/backup.rs`
(`held_unless_recorded`, `s_check_answer`), `crates/authority/src/core/delegate.rs`
(`echo_governs`, `echo_exempt`, `echo_gate`), `crates/authority/src/core/client.rs`
(`AckTracker`, `publish_floor`, `journal_floor`, `mark_decided`),
`crates/meta/src/floor.rs`, `crates/meta/src/store/floor.rs`,
`crates/authority/src/core/doubtfence_tests.rs`.

## ADR-89: A commit refused under a held grant is renewed through, not kept aside

**Context**: an owner replaces a node's record on an inode whenever it
answers a lock request of that node with a grant (an upgrade of a shared
grant to exclusive, a re-grant), and notes the old id as continued by the
new one. When that answer did not reach the node, or reached it after the
request had timed out, failed at the transport or been re-sent (it was
dropped as superseded), the node went on honouring the old id. Its commits
under it were refused at the owner (`LockLapsed`), and the engine re-sent a
refused commit only when the grant's window had moved since the token was
taken. Before the next renewal (up to half a TTL) nothing had moved, so a
close's or a release flush's content became a conflict copy, the release
went on, and the next lock holder read the file without the unlocking
owner's writes: a lost update at the file's name, with no fault and no
lapse (Q-UPGRADE-DROP; model test seed 7; review 6 MUST-K). It needs no
doubt, so it is not part of ADR-86, which neither causes nor widens it.

**Decision**:
- A lock request this node gives up waiting for (timed out, failed at the
  transport, replaced by a re-send) keeps its send time, so a late answer
  is installed over a grant held here from the same minter
  (`lock_late_reply`), as a pushed grant's request already was; an
  answered request is kept too, in its own bounded map (a copy delivered
  twice is served twice, and the later answer is the owner's record). The
  install continues the grant whenever the answer is the same minter's
  newer id covering the held mode (`install_held`: local locks, the
  recalled, releasing and written flags kept, the old id joining the
  lineage, so ops in flight or in doubt under it still hold the release),
  whatever the held record names as its owner (a grant a takeover's
  successor renamed in place keeps the earlier owner there). An answer
  older than the installed grant of that minter is refused by the newest-id
  check and its op asks again. An answer that finds no grant held here is
  not installed: the owner outwaits its record (installing it held recalls
  up).
- A commit refused for its token under grants the node still holds and
  honours (not lapsing), not renewed since: their renewal is urged
  (`LockTables::urge_renewal`, by the core on its own refusal, and by the
  engine on every look while it waits, a renewal already in flight
  counting too; the urge makes the grant renewable for that renewal even
  recalled with no local lock left, `urged`), and the engine waits for the
  answer (`reissue_after_refusal`, one bound for the whole wait, a lapse
  wait inside it included): a rename (the owner's continuation of the old
  id) or a moved window, and the commit goes again under a fresh rid and a
  token naming the owner's id (`refresh_tag` follows the lineage); the
  grant no longer honoured (`Lost`, or its window over), the caller's
  signal, or the lapse wait's own bound (`owner_wait_max` and its slack),
  and it stays refused: only then does its content become a conflict copy.
  Counter: `refused_renewed_reissues`.

**Why it is enough**: the owner answers a renewal of a replaced id with
the record's id (`own_grant`, the continuation note), so the renewal is
the one round trip that tells the node the id it must write under, whether
the replacing answer was lost, reordered or duplicated. A conflict copy
remains for a grant that truly ended here: a lapse, a `Lost` answer, an
owner unreachable past the bound, which the lapse contract already
covers (the application hears `EIO`). A takeover whose non-final mirror
lacks the id is handled the same way: the successor's answer renames the
grant (its mirror record) or says it is lost.

**Consequences**: latency only: a refused commit under a held grant waits
for its renewal's answer (one round trip; at most the lapse wait's bound)
before it is sent again or kept aside. Renewal traffic rises only on
refusals. Q-LOCK-CROSSFILE-INFLIGHT (an own op in flight on a file under
another file's live token, not doubted, landing after that file's release)
is closed by
[ADR-91](#adr-91-an-own-write-holds-its-files-releases-and-a-holders-write-names-its-files-grant):
the reissue names only the lineage its op captured, and the op holds its
file's release while it waits.

**Amendment (Q-LOCK-DUP-WAITER, 2026-12-11)**: a re-send that crossed its
grant is dropped at the holder's renewal. A requester re-sends a parked
request on its retry timer; when the grant that answers the first send is
on the wire at that moment (and is recalled for another waiter), the
re-send parks behind that waiter. After the holder's release the owner
pushed the re-send its own grant, which reached a node that no longer
wanted it: not installed (the rule above), unreleased, outwaited (`TTL +
margin`), and the outwait's barrier then held every other node until a cut
past it (`capped_grants_hand_a_lock_over_within_a_round_trip`, seed 20 of
its heavy delegated configuration on the ADR-88 tree: 7.5 s idle). Now a
renewal the owner honours proves its node held the grant as of the
renewal's send (the holder's own honour reading, the clock the parked
requests carry): that node's requests parked on the inode, in a mode the
grant covers (an exclusive grant covers both modes, a shared one only
shared) and sent before that reading, are dropped, and a pending RPC among
them is answered `Waiting`. The readings are compared only under one clock
id: a request carries its sender's clock id (`LockRequest.clock`, stored on
the parked request), as a renewal does, so a renewal that an earlier
incarnation sent and a stream delayed drops no request of the next one,
whose clock reads otherwise. Safety: liveness only. No grant, record, fence
or barrier changes; a dropped request names no grant, so nothing executed
under one is affected. A client of that node that still needs the lock is
served by the held grant while it is honoured, and otherwise asks again on
its own retry, keeping its place (`waited_ms`). A request the grant does not
cover (an upgrade) or sent after the renewal is kept. Counted in
`Stats::lock_crossed_waiters_dropped`.

## ADR-87: Under ack=local another node's write is acknowledged only once it is in the bucket or on a group

**Status**: decided by the maintainer on 2026-12-09 (the ack contract
check; O1-O5 and the r1 review decisions the same day). Amends
[ADR-54](#adr-54-placement-grants-a-far-dominant-writer-a-sticky-subtree-and-recalls-placed-grants-only-after-a-long-dwell),
[ADR-55](#adr-55-a-root-with-peers-and-no-group-writes-the-subtrees-it-dominates-under-its-own-sticky-grant),
[ADR-74](#adr-74-a-non-stealable-holder-runs-a-peers-forward-only-inside-a-renewal-window),
[ADR-75](#adr-75-an-eio-from-a-forwarded-write-may-still-land-a-holder-dark-from-its-commit-past-the-requesters-deadline),
[ADR-76](#adr-76-a-non-stealable-holder-runs-a-peers-forward-only-inside-its-requesters-echoed-budget)
and
[ADR-77](#adr-77-under-acks3-an-unsettled-end-for-a-non-stealable-holders-row-is-held-while-the-root-is-alive-and-undecided);
and the designations' "final" answers (DESIGN 5.2, delegations.md "Offline
designations").

**Context**: under `ack=local`, three sequencers answered another node's
forward `Final` from their own journal, before the row left the node and
from the OS buffers: a sticky holder, a designee, and the root's own sticky
stream. A one-member continuation epoch did the same.

When the holder's machine was lost, writes another node had been told
were done were lost with it. Then:
- the requester's shadow diverged;
- the designee reused the lost indexes;
- the rid was replayed after the requester's later work;
- `repair abandon` discarded the rows.

`--fsync-mode s3` did not cover forwarded writes.

**Decision**:
- A non-stealable holder answers its own node's clients `Final`, as
  before. It answers every other node only once the row is in the bucket,
  or, in a continuation epoch of two or more members, once the epoch's
  group holds it (`ns_rows_wait_for_root(asker)`). A reply names no index
  past its own row. For the root's own sticky stream the group's word is
  capped just below the first row that has neither shipped nor been
  acknowledged by a member (by journal sequence), counted in stream
  indexes: the root's own stream journals its rows unappended, so the cap
  that serves a delegate's appended rows does not see them.
- ADR-74's renewal window and ADR-77's hold apply in both modes. The
  renewal window does not apply to the root's own generation: the root
  renews nothing to itself, so inside an epoch hold it would refuse every
  peer for the hold's length. The window is judged before the kept echo
  bound (`run_by`) at every gate, a park's release included (`echo_gate`):
  the bound limits the time to the run, not to the answer. A journal replay
  of an executed or acknowledged row is exempt from it on purpose, as from
  the echo ([ADR-88](#adr-88-no-error-is-told-while-a-copy-of-the-write-may-still-take-effect-phase-1-core-fences-and-journaled-refusals),
  DF4): it runs what the log already holds, and refusing it would leave a
  row in doubt that no later copy resolves. Nothing reads `run_by` to run
  without `echo_gate` (the root's re-judgement before a run and a stale
  park's check only refuse).
- A holder that cannot reach its root, and a root in a one-member epoch
  asked for a new op by another node, answer `AwaitingArchive` and run
  nothing. The requester keeps asking that holder, probes the root, and
  waits without a cap while it hears it. It alternates the two: a send to
  the holder, then a send to the root, and a root that answers
  `NotHolder` naming the holder again neither spends an attempt nor moves
  the op toward the lease path. The wait
  ends on the holder's answer, on an abandon (seen by the probe, the log
  or the holder), or after one silent window.
- In a one-member epoch, an answer to another node that rests on a
  journaled row waits for the archive. The owner says `Held` of kind
  `Archive`, and the requester waits without a cap while it hears it. A
  settle the root's own client sent, and any refusal such a client is
  owed, waits in the same way, because a refusal that says "will not
  happen" rests on a committed row.
- A root without any other write-eligible node answers its own client from
  its disk, but not with the refusal of an op that was sent before: another
  copy of it, at the earlier holder or in an inbox, runs at the next holder
  if that has no row of the refusal. Such a refusal waits for the archive
  too, and the op ends in doubt if the archive does not get the row by its
  deadline, or if the row cannot be written. An op that was never sent has
  no other copy and is refused at once.
- `--fsync-mode s3` (and any `Durable` fsync) also waits until every write
  this node was answered for by another sequencer is in the bucket, as
  acknowledged. The wait has two phases (`BarrierPhase`): the journal
  phase as before, then the forwarded phase, which survives a deposition
  and is judged at each applied segment.
  - Shadows, hints, its own ops adopted from a stream and pending replays of
    acknowledged writes are covered.
  - A write that was replayed as a conflict copy or refused is reported
    by the next fsync of the inode: the divergence is recorded with the
    write's rid (`fwd_diverged`) and survives a restart.
    So is one that this node answered itself as the holder and whose row
    its tenure did not ship; one whose reply never left is not. Whoever has the
    file open when the node learns of the refusal gets `EIO` at the next fsync or
    close as well, in both modes.
  - The snapshot is fixed when the fsync starts.
  - A refused or conflicted write fails the fsync with a permanent error.
- `repair abandon` of a sticky or designated stream needs `--force`.
- A node under `ack=s3` refuses to adopt an epoch hold on every path: a
  fresh adoption, a transfer from another member and the restore of a persisted
  hold at restart. In a mount mixing `ack=local` and `ack=s3` nodes, a member
  that offers its hold to an `ack=s3` node is refused and stays without the
  hold, so its writes wait for the bucket (availability only).
- A `--fsync-mode s3` barrier drops each forwarded write from its snapshot once
  it is judged in the bucket, so a completion record that is pruned meanwhile
  cannot hold the barrier. A write that a replay settled as already satisfied
  (for example an unlink refused for a missing name) does not fail it.

**Cost**:
- Latency: a write another node forwards into a sticky or designated
  subtree, or into the root's own sticky subtrees, waits for one archive
  commit more (the root's ship plus the holder's apply). In the simulation
  p50 and p90 are below 64 ms, with about 1 % over 1 s under partitions.
  In a continuation epoch of two or more members it waits for one member's
  acknowledgement instead. The holder's own writes do not wait.
- Availability: such writes wait, rather than succeed, in two cases. The
  first is while the holder is cut from its root, or the root fails over
  past the renewal window: they wait until the holder renews. The second
  is a one-member epoch: they wait for the hold's end, which is the S3
  outage. In an epoch of two or more they continue.
- A `Held` (plain, gate or releasing) from the node a non-settle op waits for
  keeps that wait fresh, as a `Held` of kind `Archive` does: the node ran the op
  and holds its answer, or holds it for another reason, and is alive. This only
  makes the wait longer; every outer bound is unchanged.
- A late `Held` or `AwaitingArchive` from the node an op waits for, answering
  a settle forward that timed out, refreshes the wait and adopts nothing else,
  and a wait gone stale is kept so that it can be revived: a holder suspended
  for a few seconds that comes back keeps its op. A `Held` of any kind from
  that node refreshes the wait the same way in time, for a settle as for any
  op. The refresh is the whole of it: no bound is added.
- The requester of a write that waits probes the lease holder in turn, whatever
  its table lists for the op's keys, unless a newer generation: a table that
  lists an older one, or none, trails the log (its S3 is down) and would never
  show an abandon. When the
  lease holder it has cached is unreachable (a root lost for good while the
  sticky holder, which cannot renew, keeps answering `AwaitingArchive`), the
  probe takes the lease path, so the normal acquisition claims the lease if it
  can be claimed. With no lease holder cached it asks a reachable peer, in
  turn, which names the lease holder; with no peer it asks the holder again.
- A mount mixing `ack=local` and `ack=s3` nodes: a member that offers its
  epoch hold to an `ack=s3` node is refused, nothing tells the giver, and it
  stays without the hold (fail-safe, availability only; telling the giver is a
  follow-up).
- `--fsync-mode s3` after a forwarded write waits until that write is in
  the bucket and applied here.
- An op whose holder keeps answering `Held` of any kind (a parked answer, or a
  gate or a release the holder is holding for another reason) waits without a
  cap while it hears it, one settle window after the last answer. The exits are
  the holder's final answer, `repair abandon --force`, the holder's silence for
  a window, and killing the client.
- Locks: a tagged write that waits keeps the lock hold of [ADR-86](#adr-86-a-lock-grant-is-rotated-when-a-write-under-it-ends-in-doubt) on its
  inodes.

**Rejected**:
- `ack=s3` as the default (plan 46 D4): it also costs the holder's own
  writes.
- Answering a peer from the holder's disk plus the root's append alone:
  that is two copies, one of them on the holder that fails.

**Not closed** (handed over):
- An abandoned holder, or any holder whose renewals are silent, still
  serves strict reads from its own replica under a grant that has no time
  bound, until it applies the abandon from the log. A peer's create that the
  root completed after the abandon can then be missed by a read at that node
  (close-to-open). The hazard is on main and ackfix does not change it; the
  simulation pins it as an expected failure (sticky-holder-abandoned-s3less,
  seed 498, slow lease reads). It goes to the freshreads item: such a holder
  waits instead of serving the read. Closed by
  [ADR-90](#adr-90-a-non-stealable-holder-reads-only-inside-its-last-renewals-window).
- The first renewal window after a cut: an op sent to the holder inside it
  runs there, the holder parks the answer without telling the requester, and
  the requester can end in doubt by ADR-77's silence, so the row can land after
  an unsettled `EIO` (the late-landing class). It is as on main and ackfix does
  not make it worse. The simulation counts it (`unsettled_eio_landed`); it goes
  to doubtfence (ADR-88, phase 3).
- ADR-77's silence: a requester cut from the root and from the holder for
  a settle window ends in `EIO`, and the row can land after it. It now
  applies in both modes and to the epoch-of-one wait. It goes to
  doubtfence: a durable doubt tombstone before any `EIO`.
- A root with a backup, and an epoch group, answer other nodes on their
  group. A correlated loss of the group goes to backuploss: the requester
  drops its shadow and reports the write lost (loss, never wrong data).

**Verification**: the simulation judges every final answer of a
non-stealable generation against the bucket (`peer_answer_in_bucket`), and
its negative control `AUTHORITY_SIM_NS_REMOTE_FINAL=1` restores main's
answer so the loss cells must fire (docs/how-to-guides/development/TESTING.md,
"ack=local contract oracles").

See: `crates/authority/src/core/delegate.rs` (`ns_rows_wait_for_root`,
`ns_peer_stale`, `group_word_cap`), `crates/authority/src/core/holder.rs`,
`crates/authority/src/core/backup.rs` (`epoch_of_one`),
`crates/authority/src/core/client.rs` (`ArchiveWait`),
`crates/authority/src/core/jobs.rs` (`BarrierPhase`),
`crates/authority/src/core/ackfix_tests.rs`,
`crates/authority/src/core/ackfix_req_tests.rs`,
`crates/authority/src/core/ackfix_barrier_tests.rs`,
`crates/authority/tests/sim/ackfix.rs`.

### ADR-87 amendment A: a dedup answer from a root row of the node's own journal waits for that row's commit

**Status**: decided on 2026-12-11 (Q-STALE-ROOT-ANSWER). An amendment, not a new
number: it is ADR-87's commit rule for final answers, applied to a path that
skipped it; ADR-88 is doubtfence's.

**Context**: a root that holds its own sticky stream (ADR-55) answers a
retry routed by that stream's generation on the delegate path. When the
rid's outcome was decided by the root itself (a settle its takeover gate
answered, an op it ran as the root), the outcome is a root row (`gen` 0) of
its own journal. The delegate path's dedup took any row that is not a stream
row for one the log carries and answered at once: to another node and to
its own client, holding the lease or deposed. A deposition's strand rolls an
unshipped root row back, and a takeover that completed without the node's
tail (ADR-51 R2, the holder dead or its rows lost) never ships it, so a
requester could be told `Abandoned` (the op never takes effect) while
nothing refuses the rid any more, or `Accepted` for a write the log never
carries. Simulation seed 1618 (`sticky-claim+s3ack`, slow lease reads) and
the directed label `stale-root-gate-crash+s3ack`. The emission gate did not
hold it: it held delegation rows and an earlier tenure's root rows only. The
lease-honour clock was not involved (the node had already lost its lease).

**Decision** (invariant I-SR): a final answer leaves a node only if the row it
rests on is committed by the asker's rule:
1. In the log (applied, or archive-covered by this node's own shipped
   watermark), for any asker.
2. Else, while the node holds the tenure (its lease, not lost, or an epoch
   hold), by that tenure's rule for the asker, exactly as the root path's own
   dedup answers it. The delegate path now shares the root path's code:
   `Core::holder_reply` for another node (the row's own seq for a remote, an
   earlier tenure's row by the archive (ADR-53), the `completed` snapshot,
   the requester's own-chunk blockers, the read-delegation quarantine) and
   `Core::own_completed_answer` for its own client (`answer_need_of`; a
   settle's refusal by the remote rule).
3. A node that holds no tenure (deposed, lapsed into a release, restarted, a
   hold ended) never answers from a row of its own journal. Another node hears
   `Stale { NoTenure }` naming the stream: it asks that node no more (its
   cached holder and the hold's `held_by` are dropped, so a held settle's next
   route reads the lease or hears the new root) and caches no holder. It is
   counted apart from the expiries (`echo_stale_no_tenure`). Not a `Held`: a requester hears a `Held` as a live sequencer that
   has not decided and holds its settle for it with no cap (ADR-77's
   `undecided_at`, ADR-87's `archive_wait`), and this node can decide nothing
   until its recovery; a `Stale` counts for neither, so the answer adds no wait
   without a bound. A root reply is `Busy`, as `abort_durable_parks` answers.
   Its own client is in doubt (retried by rid, on the lease path), as a
   deposition leaves a parked `finish`. What ends the wait: the deposition's recovery (the row stranded, or the successor's
   re-ship applied), a newer epoch's segment, its own late segment landing,
   or a re-acquisition (then rule 2). If none comes, the requester ends at its
   settle window: availability only.
4. The emission gate checks the same rule for every path (`EmissionHold::RootRow`,
   `Core::root_row_hold`): parked on the row's first seq at a node with a
   tenure, not given at one without. One `completed_entry` read decides most
   answers (a log row, or one shipped). The asker rule for this node's own
   client is the row's (`Core::row_answers_remote`): a refusal of this
   node's own rid journaled with the `Archive` class (a settle's refusal, told `Abandoned` or as the dropped
   errno, and the designation's refusal of an own rid,
   `journal_inbox_ever_refusal`) is committed by the remote rule, whatever
   outcome it is told as; `finish`, the replay drain and a released park ask
   it so. (An own op's executed outcome or errno refusal is journaled `Lone`
   and stays the own client's lone answer.)
5. The replay drain forgets an entry on such a row only once the row commits
   by rule 2 (a settle's refusal by the remote rule): a deposition's strand
   neither keeps nor re-queues a stranded own settle refusal, and the entry
   is then the only thing that carries the rid
   (`sr12_the_replay_drain_keeps_an_own_entry_until_its_root_refusal_commits`).

After a deposition, the strand and the successor's re-ship can both reach the
rid: a retry between them journals a fresh refusal in the stream, and the
re-ship's root refusal then lands too. Both say the same thing, and the root's
append skips a completed rid, so the rid keeps one outcome kind
(`sr4_a_strand_then_the_successors_reship_leave_one_outcome`).

**Consequences**: such an answer waits for what the first answer waited for
(the ship, or the group); at a node with no tenure it waits for the recovery.
There are no new timers, constants, fsyncs or S3 traffic. Two existing tests
encoded the old answer and now wait for the archive:
- `a_parked_inbox_ever_run_dedups_to_the_drains_outcome`;
- the hold-label test `an_answer_that_waited_for_no_copy_is_not_relabelled_by_a_hold`,
  whose fixture now ships its row.

**Verification**: `crates/authority/src/core/stale_root_tests.rs` (both ack
modes, holding, deposed, own client, the gate on every path); the simulation's
`a_deposed_root_does_not_answer_from_its_unshipped_root_row_seed_1618` and the
directed label `stale-root-gate-crash+s3ack`, whose floor is
`stale_root_dedups`. The label's ceiling is `stale_root_gate_holding = 0`.
Its negative control is `Config::deleg_dedup_root_rows_unawaited` (variant
`+rootrows-unawaited`), which restores main's answer and fails I1r.

See: `crates/authority/src/core/delegate.rs` (`answer_from_own_root_row`),
`crates/authority/src/core/holder.rs` (`holder_reply`),
`crates/authority/src/core/client.rs` (`own_completed_answer`),
`crates/authority/src/core/backup.rs` (`root_row_hold`),
`crates/authority/src/core/replay.rs` (the drain's forget).

### ADR-87 amendment B: an open `Held` from the node of a stale archive wait revives it

**Status**: decided on 2026-12-19 (Q-STALE-WAIT-HELD, sweep seed 1671,
`sticky-holder-root-cut-requester-too`). An amendment to 2.2.3 ("Answers while
`archive_wait` is fresh"): a wait goes stale a settle window after its node was
last heard (the node crashed), and was then refreshed by nothing but
`AwaitingArchive`. A node that came back and answered `Held` (plain, gate or
releasing) to the op's open send left `heard` where it was: the backoff went on
preferring the cached lease holder, which was cut off, asked the node again
only once before the deadline, and told the op in doubt while a live holder
answered.

**Decision**: an open, current `Held` of kind plain, gate or releasing from
`archive_wait.node`, carrying `archive_wait.gen`, refreshes a stale kept wait
as it refreshes a fresh one (the late-answer rule of 3.1 already does it for a
settle). Open and current: the reply is to the op's current send (a late or
superseded request never gets here). Only `heard` moves, and only when all of
these hold:
- the wait is undecided and has a generation (a decided wait, recorded at
  generation 0, and the root's epoch hold are asked by nothing, so reviving
  them would only move deadlines);
- the generation is still the one that owns the op's keys: no void cut, no
  newer owner, and the table still names the node (a void or a newer owner
  drops the wait);
- the wait was first heard (`since`) less than `settle_cap_span` ago, so that a
  node that comes and goes cannot hold the op for ever. This bounds only the
  revival of a wait that went stale; a wait that stays fresh is as ever (no
  cap, 2.2.3). The first hearing is kept while the same node and generation
  keep answering.
A `NotHolder` or `Fenced` from the node drops the stale wait, as it drops a
fresh one. Nothing from another node or generation moves the wait.

**Consequences**: the wait is fresh again, so the next backoff asks the node
again by the path its role has: `archive_resend` for a requester that is not
the open root (the seed's requester; it alternates with a probe of the cached
lease holder, bounded by the wait's freshness), `root_archive_resend` for the
open root (bounded by `settle_cap_span` at the resend interval). Both judge the
void cut and the generation again at send time, and neither executes the op
here. The settle, execution and deadline paths are unchanged (deadlines move
only to one settle window after the last hearing, as for a fresh wait). A node
that stays silent lets the wait go stale again.

**Verification**: `ackfix_req_tests.rs` (`u12r`, root and non-root, `u12s` to
`u12z`: each guard has a test that fails without it).

## ADR-90: A non-stealable holder reads only inside its last renewal's window

**Context**: (closes the first "Not closed" bullet of
[ADR-87](#adr-87-under-ackslocal-another-nodes-write-is-acknowledged-only-once-it-is-in-the-bucket-or-on-a-group))
the holder of a sticky or designated stream honours it whatever
the root says (DESIGN 5.2: a designee writes while isolated), so
`DelegateState::until` is unbounded and no timer lapses it. Its own strict
reads (`--cto strict`) were answered from its replica under that same grant.
`repair abandon --force` is the first end of such a stream with no holder to
agree to it: the root recalls the read grants the holder made to readers,
refuses the stream's renewals and journals the end. A holder cut off from the
root and from the log never learns of the end, and went on answering its own
node's reads from a replica that missed what the root completed for a peer
afterwards (close-to-open; `an_abandoned_holder_serves_no_strict_read_past_its_last_renewal`,
10 of the first 150 seeds of the dense `sticky-holder-abandoned-s3less`
cell). No earlier decision chose that the holder's own read path skips the
log's end (`void_cut`): it was an omission, and `void_cut` alone would not
close it, since a holder cut from the log never applies it.

**Decision**:
1. A holder's strict reads are honoured only while its honour clock is below
   `read_until`, the end a stealable delegate's `until` has: `sent + ttl - m`
   of the latest renewal the root granted (0 at the install and at a restart;
   raised by every granted answer, in time, late, or off the core). `until`
   stays unbounded for the stream's writes. The argument that a stealable
   delegate stops before the root's window `receipt + ttl + extra` is reused;
   no constant or knob is added. A holder that is the lease holder reads its
   own stream as the root reads (usable lease, not fenced, fresh liveness).
2. Past the window the read waits for the stream's next renewal (the read asks
   for none: that would move the renewal timer, and with it the schedule of the
   holder's other ops). A granted renewal answers it from the replica. A stopped
   stream, a table that dropped it, or the log's end (`void_cut`) sends it to
   the root. The read's own ReadIndex deadline ends it with `EIO`, never
   degraded (see the user's decision below). The same holds for every read of
   keys under a stream of this node's that the log has ended while the node
   still holds the stream's rows (the strand has not run; the table already
   resolves the keys to the root): it ends `EIO` at its deadline, and the
   root's position answer to it carries `eio_on_timeout`: the engine ends the
   read `EIO` when its wait for the position times out (the replica, cut from
   the log, may never reach it), not degraded. No read delegation is installed
   from such an answer. A read of the same keys after the strand is an ordinary
   reader's.
3. A peer's ReadIndex at a holder past its window gets no position and no
   grant: the holder answers as a lapsed stealable delegate does, with the
   root as the holder (`NotHolder`), which answers fresh once it ends the
   stream. Not `Busy`: a peer whose table still names the holder would retry it
   until its deadline and read degraded. A read grant the holder makes is
   capped by `read_until`, so none outlives the root's window. A reader that
   applied the abandon's void for a stream asks the root, not that stream's
   holder.
4. The root's abandon closes the stream's window slot (the answerer off the
   core extends nothing) and journals the end only once its wait clock reaches
   the window table's `renewed_until` for the stream: the end of the latest
   window any renewal of this or an earlier tenure gave (it is seeded at an
   inheritance with the reclaim horizon and the takeover slack, and only
   raised). Not `until`, which seals and prev-root clears assign. The readers'
   void wait and its deadline run as before; the end waits for the later.
5. (Q-ABREAD-PEER-WAIT-EIO, user decision of 2026-12-16.) A peer's strict
   read of keys under another node's sticky or designated stream that the
   reader's table gives to the stream when the read begins does not degrade
   at the ReadIndex budget: it keeps asking the holder, and the root once redirected, by the
   read's retry timer, and is answered by the holder's position inside its
   renewal window or by the root once the stream's end or a takeover gate
   has passed. It waits up to the bound of the restart quarantine and the
   takeover gate's read horizon (`read_span`, `R + m + 2000`: what a read
   grant of the previous process or root can outlive; user decision of
   2026-12-16) from its start, and ends `EIO` then, never degraded. No new
   constant. The read is latched when it begins (or at a
   budget that finds its keys under such a stream): from then on a void note
   (`DelegReadVoid`, sent before the log's end is applied here) or a table
   change does not end it early (the root may still answer fresh) and never
   turns it into a read from the replica, which may trail what the holder
   acknowledged, as the Rejected list says. It ends `EIO` at the bound, the
   position it is answered with carries `eio_on_timeout` (the session wait
   never degrades), and a failed tail to head ends it `EIO` too. A read
   that waits in a tail to head (no sequencer, no P2P, or a lease holder without fresh liveness) keeps its bound:
   its deadline stays armed for what is left of `read_span`. Keys that were
   never under such a stream, when the read began or at one of its budgets
   (a stealable (placed) delegation, the root), end at the budget as every
   strict read does (since item 6: `EIO`). With a read budget above `read_span` the first
   deadline is `read_span`.
6. (Q-STRICT-READ-EIO.) Every strict read
   (`--cto strict`) that gets no answer within the ReadIndex budget ends
   `EIO` (`Unserved`), never degraded, whatever its keys are under, and
   every position answer carries `eio_on_timeout`: its session wait that
   times out ends `EIO` too, as does the session wait of a strict read the
   sequencer answered for itself or a held delegation covered. A strict
   read the core never answers (the request cannot be sent, or its reply is
   dropped) ends `EIO` as well: nothing proves the replica fresh. A strict
   read is never answered from a replica that has not reached the position
   it is owed, so the close-to-open promise has no exemption for timed-out
   reads; the sim oracles (`cto`, `session`) exempt a timed-out read of a
   bounded mount only. The read delegation and read-ahead of a position are
   still installed for a read outside a non-stealable stream. The rule is
   about the daemon's answers, and covers the other metadata reads of a
   `strict` mount too (user decision of 2026-12-18): `getattr`, `readlink`,
   the attributes a lookup returns (`.`, `..`, the child), the extended
   attributes and the later chunks of a listing wait as a strict read does
   and end `EIO` when the wait times out. The waits that are not reads (an
   unlink's replay, a lock grant's floor) keep the session wait. The kernel's
   own caches are as before (entries have a zero TTL under `strict`).
   A strict wait is longer than the session wait (user decision of
   2026-12-18): it lasts up to `read_span` (the daemon's derived value, no
   new constant; at least `CONSTELLATION_SESSION_WAIT_MS`), so that a replica
   that is only slow (the sequencer's own read while its replica applies a
   backlog, a strict `open` elsewhere while a `--write-mode back` upload
   runs: the position covers the close, the manifest ships after the upload)
   is waited for and served, and ends `EIO` only past the span, never
   stale. The cost is availability for a node cut from the sequencer or whose
   replica is stuck, and latency up to `read_span` for such a read (a read
   that would have degraded at the session wait now waits longer first).
   `bounded` mounts are unaffected. The status counter `cto.degraded` is no
   longer raised. A strict wait ends with the op's interrupt (`EINTR`), not
   only a held row's. `CONSTELLATION_SESSION_WAIT_MS=0` disables the session
   wait, and a strict read then does not wait: strict plus a zero session wait
   gives up the no-stale guarantee of the replica-position wait (the
   ReadIndex round still runs; the read is served at once from the replica,
   whatever its position).

**User decision (2026-12-12)**: with `--cto strict`, a holder past its read
window that cannot reach its root answers strict reads with `EIO`, never
`Degraded`. A degraded strict read is answered from the replica with no error
(`cto.degraded` rises only), which is the contract for an ordinary reader cut
from the sequencer, but a holder's replica can also hold rows the log voided,
so a degraded read there could show state that never existed in the log. No
stale data is served on this path (user decision of 2026-12-13: a strict read
at a holder that can show stale or voided state answers `EIO`, never stale
data). The cost is availability: an offline designee under `strict` can read
nothing under its subtree past the window, and since under `--cto strict`
every path step is a strict `lookup` (the entry TTL is 0), it also cannot
`open`, `create` or `mkdir` by path under it, nor open an existing file for
write by path; only files already open still write. `bounded` mounts are
unaffected. The root's own stream is read by the same rule when its node has no
usable lease (a fenced or unusable lease: the safe direction): its reads end
`EIO` as the holder's do, and a peer's ReadIndex at it is the root's.

**Rejected**:
- Answering degraded at the deadline (relabels the stale read: the oracles
  exempt degraded reads).
- `Busy` for a peer's ask at an unfresh holder (a fresh read becomes degraded
  at the peer).
- Answering a peer's read of such keys degraded at the budget while the
  holder is unrenewed (a holder restart or a root takeover gate longer than
  the budget): the replica can trail what the abandoned or restarted
  holder acknowledged. Rejected for that reason (item 5 waits instead).
- Ending the abandon at the root's own clock `until`: a seal or a prev-root
  clear lowers it below the window of a renewal granted just before.

**Consequences**: steady state costs one comparison on the route. A peer's strict reads under
a holder that is unrenewed (a restart, a root failover or takeover gate)
wait for the holder or the root, up to `read_span` (the quarantine bound), instead of
degrading after 2 s; past the bound they fail `EIO`. `read_index_degraded`
falls and `read_index_unserved` may rise on the holder-restart and root-failover
cells. A holder cut
from its root, or a root failover longer than half a ttl less the margin past
the last answer, fails its strict reads under the subtree after the ReadIndex
budget (2 s) each, until a renewal is granted. The first own strict read after
an install or a restart waits one renewal round trip. `repair abandon` of a
stream renewed within the last `d + m` waits out the window (the control
command is answered at the end; the CLI call waits for it, bounded by the
window, and a repeated command for the same streams takes over the wait: the
earlier command is answered with an error, "taken over by a repeated command for
the same streams", and the repeat gets the answer; a command that names only part
of a waiting stream set is refused, "an abandon of generation G is already
waiting for its read delegations").
If the root is deposed or fails over during the wait, the command is answered
with an error ("this node is no longer the root; run the command again on the
root") when the abandon's timer next fires, at the latest at the end of the
window (the reclaim horizon plus a takeover's slack); a crashed root drops the
CLI's connection, which errors.

**Oracle bound (user decision of 2026-12-13)**: the simulation's
`abandon_ends_waits` bound (one settle window plus the classifier's root floor
`F`, counted from the abandon) is extended, for an abandoned NON-STEALABLE
(sticky or designated) generation only, by the holder's read window: the
reclaim horizon `d + m` plus the takeover slack `backup_takeover_ms` (the most
`inherit_slack_ms` can be; the fallback floor of a stream with no window slot,
`now + d + m + slack`, is within it), since the end now waits for it. A placed
or manual generation keeps the old bound. Latency only: no integrity oracle is
relaxed. The negative control `holder_reads_unbounded` keeps the old bound.
`holder_reads_unbounded` is a test knob (`Config` is not deserialized: the
production driver does not read it) that restores the bug in every read path:
a core test asserts that no source outside the core mentions it.

**Verification**: `crates/authority/src/core/abread_tests.rs`; the simulation's
`an_abandoned_holder_serves_no_strict_read_past_its_last_renewal` (ten seeds of
the dense cell, with the count of reads refused and none answered degraded at
the holder), `an_abandoned_holder_that_reaches_its_root_answers_no_read_degraded`
and seed 498; the sweep of the sticky and designated cells, fix against the
parent.

**Locks (Q-ABREAD-LOCK-TWIN)**: the same window caps the locks. A
non-stealable holder grants and renews a lock of its subtrees only until
`deleg_lock_until` (used by `lock_route_for`): none once the log ended the
stream (`void_cut`) or while no renewal was granted (`read_until` 0); the
root's own stream (usable lease) is capped as the root's other grants are
(`lock_cap_ms`: the lease's end less the margin, or the ttl in an epoch hold);
any other holder, `min(until, read_until)`. It does not read
`holder_reads_unbounded`. Without authority the holder answers `NotOwner { 0 }`
(a blocking request is not parked either) and its own clients wait; no write is
refused (availability only, as for reads).

Why every lock minted before the window's end lapses inside the abandon's
outwait. A grant's end at the holder is `now + min(lock_ttl, cap) + m` with
`cap = read_until - now - m`, so it is never later than `read_until = sent +
ttl - m` (a request whose cap is below the minimum grant, `min(2m, K)`, gets
nothing: the delegation's renewal is asked for and the request waits; a cap
at or below zero, the last margin, is refused outright, and the signed cap
does not wrap). The grantee counts from its own send (a peer) or
holds the record in the holder's table (the holder's own client: no ttl of its
own from the answer). Every renewal, late admission, parked waiter's wake and
own-client request takes the same route and re-reads the cap
(`lock_serve`, `lock_serve_again`, the renewal path, `lock_route_op`); the
other users of `deleg_mine_until` only test that the stream is served. The
abandon's floor is `renewed_until`, the root's window of that renewal
(`receipt + ttl` plus the inherit slack), not earlier than `read_until`; the
root's lock grace and barrier start from the ended generation after it. A
write under a lapsed lock is refused where it is checked: a tagged write is
judged against its grant's window at the sequencer
(`check_tag_at_write`), and the stream's rows after the abandon are void.

Clocks: the chain spans the grantee's, the holder's and the root's clocks, each
read by its own monotonic reading; only rates enter, within the budget of
DESIGN (each oscillator within 0.1 %, paid by the margin). The bound is
`2 * epsilon * (ttl + lock_ttl) <= m` (the one margin covers the holder-to-root
hop over `ttl` and the grantee-to-holder hop over `lock_ttl`, each alone and
both; `each_margin_covers_the_clock_drift_of_its_own_hop` asserts it); with the defaults (a 20 s ttl and lock
ttl) that is 80 ms, which the margin (the budget for this drift) must cover.

Costs: an offline designee cannot take a new cluster lock, nor renew one, past
its window (its held locks lapse); a root's own stream's locks end with its
lease like its other grants.

**Amendment, 2026-12-22: an abandoned node is granted nothing until it is
heard from.** `repair abandon` frees the subtree of a holder that is gone, but
the root granted it back to the same node when asked: by an operator's
`delegate --sticky`, or with no command at all by the next designation sync (the
designation still names the node). The subtree was blocked again, and a peer's
op waited on the new generation (the simulation's `sticky-peer-lost` seed 589,
idle release on: for the rest of the run). The rule: after an abandon ended a
stream of node N, the root grants N nothing, whoever asks (an operator, a
designation, the placement, a handover), until it has heard from N since that
end: a message from it, or a successful exchange on its link (`link_heard`). No
timer is added. An operator's command is refused with the reason and what ends
it, and is not queued. Contact and not a new incarnation is the proof, because a
node abandoned by mistake may never restart: it is granted to again at its first
contact, and its rows past the cut are rolled back and replayed by rid, as for
any abandoned holder that returns.
- *Limit, a late message.* A message N sent before the abandon and that is
  delivered after it counts as contact, so a grant to a node that is gone stays
  possible. It costs waiting only: the generation has no holder and executes
  nothing, and a second abandon ends it.
- *A new root.* The mark is not in the ending root's memory alone: every node
  that applies the log's `GroupAbandoned { gen }` beside the generation's end
  keeps it, so the next root refuses the same grants until it has heard from N
  itself. No row or field is added. A later grant to N in the log, which a root
  that has heard from it wrote, ends the mark. A node that applied the rows before its last
  restart, or started from a checkpoint past them, has no mark: as root it
  grants to N as before, at the cost of the wait above.

See: `crates/authority/src/core/delegate.rs` (`deleg_read_route`,
`own_read_fresh`, `abandon_floor`), `crates/authority/src/core/readindex.rs`
(`read_route`, `on_read_index_deadline`), `crates/model/src/cto.rs`.

## ADR-91: An own write holds its files' releases, and a holder's write names its file's grant

**Context**: a mutation's fencing token names, per minting sequencer, one
grant: the one whose window ends first among those its caller's locks are
under ([ADR-86](#adr-86-a-lock-grant-is-rotated-when-a-write-under-it-ends-in-doubt)).
That grant may be another file's. Every per-grant safeguard (release
ordering, pins, the doubt notes and their rotation, the replay pins, the
seed-93 gate) is keyed on the token's grants, so an own write of file F
tagged only with file A's grant was invisible to every check on F's grant.
F's grant could be released (H1) or lapse and be outwaited (H2) while the
write was in flight, F granted elsewhere, and the write then land under A's
live grant, judged exactly at its owner, after the next holder's writes
(Q-LOCK-CROSSFILE-INFLIGHT; ADR-86 and ADR-89 noted it open).

**Decision**:
- **R1, the release hold, per inode.** A node does not release, nor
  downgrade in place, a grant held on inode F while: (a) a scope of one of
  its own ops has counted a mutation of F (every scope, holder or not; a
  scope exists only while the node holds a local lock, and counts only
  once its tag is in hand, after any wait for a lapsing grant); (b) a scope
  that ended in doubt before the core had its op left a pin on F (cleared
  by the op's registration, its doubt's resolution, or its token's window
  end, the doubt hold for an untagged op); (c) the core has an own client
  op, tagged or not, that mutates F (`TouchSet::mutated`); (d) an own
  queued tagged replay mutates F, up to its tokens' window, after which the
  grant is dropped unreleased (outwaited), as a replay by grant already was
  (an untagged replay can land at any time whatever the grant: it neither
  holds the release nor makes it drop unreleased). The
  release polls these (`RELEASE_WAIT_POLL_MS`) and each end wakes it.
  While R1 holds, the grant stays renewed for at most ADR-86's settle bound
  (`attempts + settle_cap_span`) from the hold's first poll; then renewal
  stops, the grant lapses (`TTL + margin` for the next node) and R2 refuses
  a late copy. A scope does not start counting F once F's release is under
  way with no local lock left on it, and an op that reaches the core then is
  registered but not counted toward the hold (a stream of unlocked writes
  cannot hold a recall).
- **R2, the file token.** A mutation's tag names, beside the one token per
  minter, the grant held here on every inode it mutates on which one of its
  caller's lock owners holds a lock (`current_tag_for`), captured at the
  scope's first sight of the inode with its lineage. The core refuses
  (`LockLapsed`, nothing sent, nothing registered) an own op whose tag lacks
  a token of the current lineage of such a grant, or when no grant is held
  on such an inode at all (its lock stays, fenced). The owners are those the
  op was tagged for (each token carries the set it was minted for, a local
  field, never on the wire); owners it cannot know count as any lock on the
  inode (fail closed). A holder's untagged own op is not refused: the engine
  always tags it (`current_tag_for`), the core cannot tell. An op that was
  asked before under its rid is not refused here (amended 2026-12-23): it may
  have run, and the engine issues a refused op again under a new rid, over
  whatever was written since. It is settled instead: the program is told the
  recorded outcome, or `EIO` at the deadline, and it does not run again
  (`Stats::lapsed_submits_settled`). An earlier copy of it may still land, so it
  is registered all the same (`register_asked_op`): its files' grants are not
  released while it is asked for. A reissue names only the captured lineage: once
  the file's held grant is another lineage (it lapsed and the file was
  locked again), the reissue is refused. Every receiver checks every token;
  a tag holds at most (minters) + (inodes mutated under a lock), 1 to 3 for
  every op kind.
- **A replaced id is dead (I1).** An owner's grant to a node that already
  holds a record on the inode (a re-affirmation, an upgrade), and an install
  of a record over the same node's under another id, replace the record under
  a new id and note the old id as ended, as a release does, until the
  continuing record's end plus the token memory. Each note also raises its
  minter's ended-floor: an id of that minter with no record and an older seq
  than an ended one is refused too (its own note evicted, a lineage whose
  newest record was released), except an id whose record moved to a delegate
  (a move is not an end: the table judges it by its window as before). A
  token naming a dead id is refused (`LockLapsed`) at every executor of the
  table, never judged by its window alone: judged so, it passed after the
  continuing record was released, while the owner could grant the file
  elsewhere. The holder's reissue (`refresh_tag`), and every send of the op
  (a resend, a settle's probe, a persisted replay: each names its grants
  under their current ids) lands under the newer id. The notes and the floor
  are not mirrored: a taker whose takeover floor is armed (the marker
  landed) judges ids exactly until the predecessor's grants have lapsed (the
  time new lock grants wait): an id of another minter, or of an earlier
  incarnation of its own node, with no record in its table is refused (it
  holds every live record through the mirror; a lagging mirror refuses, which
  fails closed). The mirror is a versioned snapshot of the table, so it may
  list a record the predecessor released since (the inode then granted on):
  installed unconfirmed, such a record admits no token by its window while
  the floor is armed. A renewal carries no tenure, so one delivered while
  armed cannot be told from one sent before the takeover (the holder may
  have released the grant since): it keeps the record alive and confirms
  nothing. This holds for a renewal of a known record, for a late admission
  (`admit_late`), for a copy moved in from a delegate and for a reclaim of an
  id the table does not know (each installs unconfirmed). A renewal is stamped as it leaves and
  never resent (a timed-out request is replaced at the next tick), and the
  delay bound `m` covers the receiver's queueing: both are premises of the
  claim that a renewal delivered after the floor confirms nothing stale. Tokens under such a record are refused until the floor ends (a
  refused token is reissued, then judged by the window again: an
  availability cost only, up to the floor's length after a takeover).
  The same refusal covers the node's own ids minted before the arming (a
  node that takes its tenure back without a restart: the counter is
  recorded). A record moved to a delegate is spared by the floor until the
  inode comes back (installed or granted anew): then every id of it that is
  not returned live is noted ended. A late copy of an older id of a minter
  over its newer record notes the older id and keeps the newer. A restart
  empties the table and the floor: the restarted
  owner claims its own lease as a takeover (`lease.rs`: an own lease it does
  not track is claimed with the gate and the marker), so the same grace
  applies; its grant ids are seeded above every earlier incarnation's
  (`locks_start`: `incarnation << 40`: at most 2^40 grants per incarnation;
  the incarnation is synced to disk at every mount, before any grant), so an
  id never repeats.
- **The publication fence, and the stamp (M2 option A).** Data written
  under F's grant is published only through the plan 30 M14 discard check
  (`take_discard`), at every gated publication (`syncfs` included). That
  check is local, and the commit after it remote: a grant that lapses
  while the commit is in transit is caught only by a token the commit
  carries. So a write session is stamped with the grant held here on F by
  any write made while a local lock is on F, if none is stamped yet
  (`WriteState.under`; unlocked bytes written before it share its fate).
  A grant can also end after a change passed its fence and before its bytes are
  staged: it waited for F's operation lock, or was throttled. They would carry no
  stamp, and a publication past its own check would commit them. So the stamp is
  taken where they are staged, and a change that finds a taint there, or a local
  lock that no grant covers, fails with `EIO` and stages nothing
  (`LockTables::stage_under`). Nor may it take the stamp of F's next grant, which a
  second program here may have brought meanwhile: once the stamp is chosen, the
  owner fence is asked again (`caller_fenced`). It names the change's own program,
  so what the second one writes is not refused. A page's writeback has no program to
  ask about; its check is F's quarantine, whose sequence number shows that a grant
  ended in between, whatever came after it (ADR-92).
  Amended 2026-12-24: it was any write while the grant was held. A grant
  outlives the last unlock, so a write by a program without a lock was
  stamped too; made after the last flush of a release, it was discarded at
  the next one with all that was written since, at nearly every handover of
  the lock. Any local lock counts, not only the writer's own: one program can
  write for another that holds the lock. A page of a mapping is stamped while
  the grant is held, lock or not: its stores may be older than the unlock.
  Such a page is sent whole, with this node's older bytes around what was
  stored; without the stamp it could take back the next holder's writes. (A
  `write(2)` is sent before it returns, with its own bytes only.) Still open:
  a page stored without a lock and written back between a release's last
  flush and the grant's end is discarded, and one written back after the
  grant's end is published whole. A write running in one thread while
  another thread unlocks counts as either. A grant that lapses, or whose last
  flush failed, still taints F, and that discard takes the whole session,
  stamped or not.
  The publication itself (`flush_inode`, the one path of every close,
  release, `fsync`, `O_SYNC` write, `syncfs`, release flush and rename out
  of scratch) names the current id of the stamp's lineage as a file token,
  whoever calls it and whatever locks remain, and counts F for R1: in the
  caller's scope, or in a scope of its own when no local lock is left
  (`ClusterLocks::flush_scope`). A stamp whose lineage F's held grant no
  longer is discards the data (`EIO`); it never falls back to another
  token. The stamp stays with the session through a failed flush and a
  rebase retry, and the commit's tag, so its replay, carries it. Dirty
  write state does not survive a restart (staging is cleared at start).
  A grant that ends without its release (`drop_held`, a lapse, a loss)
  taints F, and so does a release whose flush failed every attempt
  (Q-LOCK-ENDHELD-TAINT); a release otherwise drops nothing dirty (its
  flush ran first), and an end of a core hold is no grant end.
- **Covered by [ADR-92](#adr-92-a-page-dirtied-under-a-grant-is-published-under-it-or-never): kernel-buffered writes (Q-LOCK-KERNEL-BUFFERED).**
  The mount negotiates no writeback cache, so a `write(2)` reaches the
  node before it returns, under the fence and the stamp. A store into a
  shared writable `mmap` does not: its page stays dirty in the kernel
  until `msync`, `fsync`, `munmap`, the close or the kernel's flusher
  writes it back (a `WRITE` flagged `FUSE_WRITE_CACHE`), possibly after
  the unlock and after F's grant was released or lapsed. ADR-92 writes
  such pages back under the grant at a release and quarantines the file
  at every other end.
- **Replays from before file tokens (M6).** The first incarnation of a node
  whose ops carry file tokens is recorded at its first start
  (`file_tokens_since`). An own tagged replay of an earlier incarnation is
  held for a token memory (`TTL + 2 × margin`) from the core's start, at
  the drain and at the takeover gate; by then its grants are dead at their
  owners and it is refused as any replay whose grant died. The incarnation
  is the rid's, so a replay re-persisted across further restarts stays
  unmarked; no record format changes. A downgrade followed by an upgrade
  keeps the recorded incarnation, so replays the older binary queued in
  between count as marked: a rollback is outside what this covers.
- **Accepted, no exclusion claim.** A write by a process holding no lock on
  the file it writes (a non-holder) is held by R1 but carries no file
  token: it may land after that file's grant lapsed. Locks order only their
  holders. A victim of an unlink that the executor resolves differently
  from the submitter is a namespace effect that advisory locks do not
  order; it is not covered either.

**Consequences**: a recall of F waits for this node's own ops on F, normally
one round trip; during an ADR-77/87 hold up to the settle bound (about 90 s
at the defaults), then the grant lapses. A holder's op in flight when its
file's grant lapses is refused (`LockLapsed`) and goes through ADR-89's
reissue or ends in `EIO`. On a doubt, the file's grant is rotated too. At
the upgrade, own tagged replays queued before it are refused after a token
memory instead of possibly landing. Counters: `file_token_refusals`,
`ino_release_waits`, `replays_held_unmarked`.

**Verification**: `crates/authority/src/core/lockspan_tests.rs`
(`xfile_*`), `crates/engine/src/view/owner_fence_tests.rs`
(`xfile_x7_*`), `crates/engine/src/view/flush_stamp_tests.rs`
(`xfile_stamp_*`); mutation rows in TESTING.md.

See: `crates/meta/src/locks.rs` (`register_op`, `ino_begin`, `ino_end`,
`release_held_by_ino`, `file_tokens`, `due_renewals`),
`crates/engine/src/locks.rs` (`current_tag_for`, `reissue_look`,
`flush_scope`), `crates/engine/src/view/flush.rs` (`stage_under`,
`flush_stamp`, `publish_inode`),
`crates/authority/src/core/locks.rs` (`on_lock_flushed`,
`replay_unmarked_held`).

## ADR-92: A page dirtied under a grant is published under it, or never

**Context**: the mount negotiates no writeback cache (`FUSE_WRITEBACK_CACHE`
is not set at `init`), so a `write(2)` reaches the node before it returns,
under ADR-91's fence and stamp. A store into a shared writable `mmap` does
not: `fuse_file_mmap` links the mapping's file to the inode for writeback,
and the page stays dirty in the kernel until `msync`, `fsync`, `munmap`, the
close or the flusher writes it back, as a `WRITE` flagged `FUSE_WRITE_CACHE`
carrying no lock owner and any process's pid. That can be after the holder
unlocked and after this node released or lost the file's grant. The late
`WRITE` was then stamped with whatever grant was held when it arrived (none,
or the next local turn's) and published over the next holder's writes
(Q-LOCK-KERNEL-BUFFERED, ADR-91 "Not covered").

**Kernel facts** (Linux v7.0 `fs/fuse/file.c`, `inode.c`, `mm/truncate.c`):

- K1: no writeback cache, so `write(2)` is synchronous; pages stay dirty only
  through a shared writable mapping, written back as `WRITE` +
  `FUSE_WRITE_CACHE`.
- K2: `FUSE_NOTIFY_INVAL_INODE(ino, 0, 0)` is `invalidate_inode_pages2_range`
  over the file: per folio it locks, unmaps (a PTE-dirty page makes the folio
  dirty), waits for writeback, **launders** a dirty one (`fuse_launder_folio`:
  a `WRITE_CACHE`, then `folio_wait_writeback`; the daemon's notify
  `write(2)` blocks until the daemon answered it) and drops it. The walk is
  serial and not a snapshot: folios ahead of it stay mapped writable and take
  stores without a fault. A store to the folio being walked waits in
  `page_mkwrite` on its lock and refaults a fresh folio afterwards (a
  non-holder store after the unmap). `EBUSY` comes only from GUP or direct-I/O
  pins.
- K3: a `WRITE_CACHE` answered with an error ends in `mapping_set_error` (the
  next `fsync`, `msync` or close reports `EIO`); the folio is **not** re-dirtied
  but stays **clean and uptodate with the refused bytes** until something
  drops it, and a later partial store writes the whole page back, refused
  bytes included. Only a delivered whole-file invalidation clears that.
- K4: `munmap` (`fuse_vma_close`) and a close (`fuse_flush`) write back before
  the lock is dropped (`locks_remove_posix`), because the daemon never sets
  `FOPEN_NOFLUSH` nor answers `FLUSH` with `ENOSYS`; an explicit `F_UNLCK`
  writes nothing back.
- K5: a mapping keeps its `struct file`, so no `RELEASE` while a shared mapping
  lives: "no write handle open in this kernel" implies "no dirty page" (not "no
  page holding refused bytes"). `MAP_PRIVATE` and read-only mappings never
  dirty page-cache folios; a read-write passthrough open is refused, so a
  writable mapping of a passthrough handle is impossible.
- K6: no FUSE notification writes back without dropping: the whole-file
  invalidation is the only lever the daemon has.

**Options**: A (chosen) launder at a clean end, quarantine and refuse at every
other end. B (rejected): `FOPEN_DIRECT_IO` for read-write opens without
`FUSE_DIRECT_IO_ALLOW_MMAP`: safe, but read-write handles lose the page cache
and a shared mapping of one fails (SQLite WAL `-shm`, LMDB). C (impossible):
no folio dirty time is exported and the writeback has no owner; the only fact
is "dirty at T means dirtied before T".

**Decision**: **I-KB**: a page dirtied in the kernel while this node held gF
on F is published only under gF's lineage (stamp and the file token), or never.
A `WRITE_CACHE` published otherwise carries bytes dirtied after gF's end by a
process holding no local lock on F: ADR-91's accepted non-holder case.

- **Release (clean end).** `flush_for_lock`, inside ADR-91's `fixed_tag_scope`
  and `publishing` guards, first marks the grant (`mark_launder`: `None` when a
  local lock is on F), then runs a `Release` launder (`FrontendEvents::launder`,
  below) with a launder phase set for F, then confirms the mark when the launder
  was delivered or nothing could be dirty (`confirm_launder`). The laundered
  `WRITE_CACHE`s arrive on FUSE workers while gF is held: stamped gF, joined
  into the session the flush then publishes. Then the unchanged M14 fence
  (`take_discard`: a lapse during the launder discards the laundered bytes with
  the rest), flush, drain, barrier. The core's `LockFlushed` carries
  `kernel: Clean | Unlaundered`.
- **Two-phase mark.** `HeldGrant` counts `turns` (bumped with every local lock
  taken under it, in the critical section of the insert), `laundered` (the
  `turns` the launder was confirmed at) and `relaunders`. `end_held` returns
  `Ended | Stays | Relaunder`: a release with `laundered != Some(turns)` is
  `Relaunder` (flush and launder again, its own cap of `LOCK_FLUSH_ATTEMPTS`,
  not a flush attempt); at the cap it ends with the inode quarantined. An end
  without a release (`drop_unreleased`) with an unconfirmed mark ends
  quarantined. `NotDelivered` never discards a held grant's `write(2)` data:
  the flush still publishes it under gF, the core retries up to
  `LOCK_FLUSH_ATTEMPTS` (the same count), and at the last attempt ends with
  `end_release_kq` (quarantined, and tainted: what was published was
  published under gF, but what the walk still in the kernel writes back after
  the last publication is staged and stamped with it, and the next publication
  point discards it).
- **Quarantine (kq).** Per inode, in the lock table, never evicted, counted in
  `tracked`. Set in `taint()` (so on every taint path in the same critical
  section: lapse, loss, `drop_held*`, the lapse found by `take_discard`, an
  unflushed release, the fenced close), by a capped or unconfirmed end, and at
  a handover. `take_discard` removes the taint, never kq. Every set and every
  clear takes the next `kq_seq` (monotonic, never reset). A page writeback
  (`OpCtx::page_writeback`, from `FUSE_WRITE_CACHE`) under `--locks cluster`
  is refused with `EIO` while the inode is quarantined, before it stages
  anything ((a): the other staged `write(2)` data of F survives), and again if
  F's quarantine was set or cleared meanwhile ((b), looked at before F's operation
  lock is free, or a publication waiting for it would commit them: F's staged writes are
  discarded with it; judged by F's own last change, `kq_ino_seq` (a record of at most `ENDED_KEPT` files; the oldest go and
  raise a floor every file reads at least, so an evicted file never reads as
  unchanged), never by another inode's: a set-then-clear of F needs a `Clear` invalidation begun
  after the set, which is held back while this writeback is in flight on F;
  counted `kq_race_discards`). The kernel keeps the
  refused folio clean (K3) until the clear drops it. Every description open on
  the file reports the `EIO` at its next close or `fsync`.
- **Clearing.** A delivered whole-file invalidation (`Clear`: never answered
  `Clean`), begun at `kq_seq = s`, clears only if no set came since (`kq_clear`),
  no fenced owner still has a local lock on the file (`captured_on`: its writes
  are fenced per inode anyway) and no pre-handover writer is left. The jobs run
  on a pool of two threads (`KqClearer`, not a FUSE worker or the invalidation
  thread), one per inode, with exponential backoff from `INVAL_WAIT` up to
  eight times the invalidation hold-back bound after an undelivered one. They
  are level-triggered: the last captured owner's unlock or close, the last write
  handle released, the last pre-handover writer gone, and an idle thread's look
  at the table (re-derived from it, so no kick can be lost). A lock grant on a
  quarantined file runs the clear inline (bounded like its invalidation); the
  plain invalidation is never used meanwhile. If it stays set (a captured
  owner, or undelivered), the new holder's mapping writebacks get `EIO` until it
  clears: counted `kq_holder_refusals`, accepted (Q1).
- **The launder.** `FrontendEvents::launder(ino, purpose) -> Laundered`
  (`Clean | Delivered | NotDelivered`; the default `NotDelivered`, the
  fail-closed answer) runs on the invalidation thread, queued like the
  other notifications and held back while an op on the inode is in flight; one
  held back past the bound is `NotDelivered`. FUSE writes
  `inval_inode(ino, 0, 0)`; `Release` with no write handle (the page-cache
  table's count, which an inode with write handles never leaves) is `Clean` and
  writes nothing; `ENOENT` is `Delivered` only without write handles. The
  waiter is progress-based: it goes on while `WRITE_CACHE` writes of the inode
  keep being answered, gives a page writeback still in flight one more wait,
  and otherwise gives up after `INVAL_WAIT` (`NotDelivered`). An ordinary op
  of the file in flight (an unlocked `write(2)` the walk waits behind, held in
  the view's staging admission by the release's own session) is not progress
  and is never waited for: that would be waiting for oneself, and the release's
  flush that frees the staging comes after the launder. The walk is finite,
  so the wait is bounded by the file's size; and a hard bound of eight times the
  hold-back bound caps the whole wait whatever moves (another writer's answered
  writebacks of the file are progress of the file, not of this walk): past it
  the answer is `NotDelivered`. No view registered (the
  session ended, the connection aborted) is `Delivered`: no kernel holds pages.
  Mounting `--locks cluster` with `CONSTELLATION_KERNEL_INVALIDATE=0` is refused.
- **Admission.** A page writeback of an inode in a release's launder phase skips
  the view's staging wait. The phase is the node's (kept with the invalidation
  thread's state, seen by every view), and a release launders once, in the
  first view's flush (`LockFlushers::flush`), not once per view: the walk
  writes into every view's kernel, each view's later flush publishes what
  landed in it. Staging is freed mid-session by seals (sequential
  runs, zero chunks, and, at half of the node's staging, whole dirty chunks of
  the session), but not for a view limit below that half, a partial tail chunk,
  or a seal that fails with `NoSpace`: there the release would wait for the
  staging only its own flush frees. The overrun is bounded by the file's dirty
  kernel pages, already in RAM.
- **Handover.** Under `--locks cluster`, every inode with write handles in the
  predecessor's handle table that the predecessor names as locked (a local
  lock was ever inserted on it, or a grant, quarantine or taint is in force)
  starts quarantined with `handover_writers` set; each release of such a
  handle decrements it, and the quarantine clears only at zero and after a
  delivered invalidation. A predecessor-era lock holder's later stores stay
  refused until its descriptors and mappings are gone. Every other inode's
  pages are non-holder stores, published as in a process without a handover.
  The set is exported once, sealing the lock table (no local lock enters
  until the handover is abandoned); past 65536 locked inodes, with cluster
  locks off, with a poisoned table or in a snapshot without the field, the
  predecessor names none and all write handles are quarantined. The record
  of inserted inodes lives in the table of local locks, whose only insertion
  path writes it. The seeding happens in
  `View::import_handles`, which the engine calls on the view it just built
  from the same dependencies as any other (`open_view`: cluster locks included
  when the node runs them), before any request.

**Why it is sufficient.** `begin_release` needs no local lock, and a lock at
the mark gives `None`. A holder's stores precede its unlock, which precedes the
mark, so the pages are dirty when the walk unmaps them and are laundered under
gF. A turn after the mark bumps `turns`: no confirmation, or a confirmation
then `Relaunder`. (A grant being released is recalled, and a recalled grant
admits no new owner, `local_set`; so a turn after the mark is in practice
excluded by the table, and `turns` is the guard that keeps it so should that
rule change; an idle, non-recalled release is marked recalled first
(`idle_before`) and has the same property.) A store not under a lock after the walk passed its folio is a
non-holder store.

**Proof notes (no deadlock).** The waiters on a launder are the release (a
blocking-pool thread) and the clear jobs, never a FUSE worker or the
invalidation thread. The walk waits on folio locks (held by in-flight reads,
readahead and write-through `WRITE`s), writeback (`WRITE_CACHE`) and
`i_mmap`; FUSE workers' replies release all of them. (i) The read path
(`View::read`: `admit!`, `lock_read_gate`, `lock_owner_gate`, then
`do_read_zc`) waits on a lapsing-grant park, whose verdict comes from the
core's lapse tick, and on the file's `inode_ops` lock, which only write,
flush and discard ops hold and which none of them keeps while it waits for the
kernel or for a release; it never waits on `publishing`, `fixed_tag_scope` or
the release thread (neither `View::read` nor `View::write` calls
`begin_close`, `ClusterLocks::publishing` or `fixed_tag_scope`). (ii) The write path of a page writeback likewise:
`lock_fenced` and `lock_discard_tainted_for_write` park only on a lapsing
verdict, admission is exempt in the launder phase, and `inode_ops` is taken
after both. (iii) `flush_for_lock` holds no `inode_ops`, write-shard or
meta-table lock during the launder: `launder_for_release` runs before
`flush_inode`, whose `inode_ops` hold it then takes (grep `inode_ops` over
`view/lock_gate.rs`: none). Residual: all workers
stuck elsewhere gives no progress, so `NotDelivered`: the data is published
under gF, the file quarantined; the invalidation thread stays in the kernel
until a worker answers (the module doc's window; the zombie reaper covers a
kill).

**Known corner.** A page a holder has pinned (GUP or direct I/O, e.g. an
`O_DIRECT` read into the mapping) survives the walk as `EBUSY` and may be
dirtied through the pin. A holder's pin dirtying under a held lock is covered
by `turns`; one after the holder unlocked is a non-holder store.

**Costs.** A release with a write handle costs one invalidation plus the dirty
writeback, and drops the clean pages too (Q4); without one, a channel round
trip. A `drop_unreleased` with an unconfirmed mark costs one invalidation and a
quarantine even when nothing was mapped (Q1). A page writeback while
quarantined gets `EIO` briefly, a new holder included. Page writes on non-lock
paths add a relaxed load; `write(2)` and `--locks off`/`local` are unchanged (no
grant, no quarantine, no launder).

**Consequences**: a shared mapping's store made under a lock reaches the file
under that lock's grant at a release, or the writeback answers `EIO` once the
grant ended without its release. Counters (`status.locks`): `kernel_launders`,
`kernel_launder_failed`, `kq_set`, `kq_cleared`, `writeback_refused`,
`kq_holder_refusals`, `kq_race_discards`, `release_relaunders`,
`release_unlaundered`.

**Verification**: `crates/engine/src/view/kbuf_tests.rs` (K1-K18, a fake
kernel), `crates/meta/src/locks.rs` (`kq_tests`),
`crates/authority/src/core/tests.rs` (`adr92_*`),
`crates/frontend-fuse/src/notify.rs` and `pagecache.rs`, the harness scenario
`lock-mmap-late-writeback` (real kernel, two and three nodes); mutation rows in
TESTING.md.

See: `crates/vfs/src/events.rs` (`FrontendEvents::launder`),
`crates/engine/src/kernel_inval.rs` (`launder_and_wait`),
`crates/engine/src/locks.rs` (`KqClearer`, `ClusterLocks::launder`),
`crates/engine/src/view/lock_gate.rs` (`launder_for_release`,
`writeback_quarantine`), `crates/meta/src/locks.rs` (`mark_launder`,
`end_held`, `kq_*`), `crates/authority/src/core/locks.rs` (`on_lock_flushed`),
`crates/frontend-fuse/src/notify.rs` (`launder_outcome`).

## ADR-93: A mount's incarnation and ino range come from the registry (Q-INCARNATION-REUSE)

**Status**: decided by the maintainer in December 2026. Option A (a registry
mount record) with W (the width fixes); the replay fence R of the same
spec was not built (see "Not built"). Changed in December 2026: a directory
behind its record is refused whatever it holds (it was admitted when it held no
unshipped work). Amends the incarnation rule of plan 30
§M2 and the incarnation sentence of ADR-88.

**Context**: the incarnation (the second field of every `Rid`, and the seed
of op ids, delegate rounds and lock grant ids) was the state directory's own
counter, bumped once per mount (`Meta::bump_incarnation`). Everything keyed
on the rid relied on "the pair (incarnation, seq) never repeats", which holds
only while the directory never goes backwards. A directory put back to an
older copy (a backup, a volume snapshot, a PV that failed over to a lagging
replica; the process that ran after the copy was taken is gone with what it
minted) repeated the incarnations of that lost process, and the ino counter
repeated its inos:

- H1/H2: a new write with a rid the lost process had used was answered with
  the old outcome (`completed`, `recent`, the inbox drain all dedup by rid
  alone): an acknowledged write that never ran, or one that ran twice.
- H3: the lost process's requester floors killed the new process's rids.
- H4/H5: op ids, delegate rounds, lock grant ids and "older incarnation"
  tests read the lost process's values as current.
- H6: the per-directory ino cursors and the node counter handed out inos the
  lost process had used. A durable create of an ino a replica holds is skipped
  as the same record applied again (`replay.rs`), so the second file silently
  does not exist there.
- H8/H9: narrower limits inside one directory. System rids wrapped their
  counter (`& u32::MAX`) after 2^32 ops in one mount; op ids keep 22 bits of
  the incarnation, grant ids saturated at 2^24 (a `debug_assert` guarded it).

**Decision**:

- **A mount record** `mounts/<node>.json` per node id holds the latest
  incarnation and `ino_hwm`, the counter below which that id may have handed
  out inos. A mount reads it and replaces it by a conditional PUT (create, or
  `If-Match`) with `incarnation = max(record, local) + 1` and a range
  `[lo, lo + INO_RESERVE)` where `lo` is the larger of `ino_hwm` and the local
  counter, rounded up to the ino block size. The PUT lands before anything is
  minted under the new values; a lost reply is recognised by the record's
  nonce (`Verify::Body`), a lost race re-reads. A conditional PUT is
  linearizable, so each mount sees every earlier mount's record: its
  incarnation is above every one any earlier process of the node id minted
  under, and its range is disjoint from every range any of them drew from,
  whatever the state directory holds. A crash between the PUT and the local
  write burns an incarnation and a range, never repeats one.
- **The record is compared first.** Right after a start has opened an existing store,
  before anything changes the store or the bucket by what the other one says (the
  rebuild after a pruned log, the purge of the scratch rows, the settling of a leave,
  the retirement of an old id), it reads the record and refuses a directory without
  its nonce. That is not only an older copy: the nodes of two file systems have the
  same ids, and with a wrong disk at its path a node opens the other one's store. The
  rebuild used to put its own tree there before the refusal, and the other file system
  then shipped it. The commands that open the store without a daemon (`gc`, `fsck`,
  `export`) compare it first too: they read the log into the store, retire its node and
  delete it. `gc` and `fsck` hold `daemon.lock` while they run, and remove no store but
  the one they loaded for themselves. Nothing says whose replica it is that no node
  claimed: they refuse it, and a mount loads it again if it holds no change of its own.
  A node id without a registry record is not taken for an empty directory that can be
  deleted either.
- The state directory adopts the grant in one synced transaction
  (`Meta::adopt_mount`): the incarnation, the ino counter at `lo`, the range's
  top, and **no per-directory cursors** (the copy's cursors point into blocks
  the lost process used). It refuses a grant that is not above the directory's
  own. A block draw never crosses the top (`InoReserveExhausted`); a running
  mount extends the range through the same record (`INO_RESERVE` inos each
  time, more for a tree clone that draws many blocks at once), ahead of the
  draw that would cross it. An extension fails, and the create with it, when
  the record shows another process mounted the node id.
- **W.** An incarnation is refused at `INC_LIMIT` (2^22 - 1, the width an op
  id keeps); the grant-seed saturation and the masks are gone, so nothing
  saturates below the limit. A mount that cannot be granted an incarnation
  or an ino range re-enrolls under a new node id automatically: the old id is
  tombstoned (`leave_node`), the directory moves to a freshly claimed id, and
  its counters restart. The mount refuses instead (nothing changes) while the
  directory holds work under the old id (an unshipped journal row, a queued
  replay, a pending upload), which a mount cannot flush. System rids carry the
  mount's incarnation with a flag bit in `Rid::incarnation` and the full 64-bit
  counter in `seq`, so they neither wrap inside a mount nor meet across mounts
  (they keep their own `recent` bucket, one per mount).
- **A transaction that no client gave a rid** (a manifest commit, a snapshot row)
  is replayed under one made of its journal seq and of the mount that journaled it
  (`LOCAL_REPLAY_FLAG`), not of the seq alone. The journal's counter goes back with
  the rows a power loss took, so a later holder took a new, acknowledged change for
  the lost one that the log has. It is fixed when the transaction is journaled, and
  journaled with it as its completion. Whoever has the row (after a restart, a root
  that appended a delegate's row, a successor, a member of an abandoned group) runs
  it by that rid and makes none up. Rows of a delegate and rows without a lease are
  covered, too.
- **Every write of the record carries a nonce** the state directory stores
  (synced) before the write is sent and keeps after it (`Meta::note_mount_write`,
  confirmed by `adopt_mount` or an extension). A record whose nonce the
  directory neither wrote nor began to write is a later writer's: the
  directory was restored from a copy, or another process mounted the node id
  since. The directory's own crash between the PUT and its local write
  leaves the record's nonce as *pending*, so it is not taken for a restore.
  Every write has a nonce of its own and the unconfirmed ones are a set
  (oldest first, without a bound: any of them may still land, and one dropped
  before that would make the directory's own record look foreign and refuse
  the true directory for good): a write that landed
  behind a lost reply is never forgotten by the next attempt (an S3 brownout
  over three mounts would otherwise refuse a current directory), and a nonce
  still names one write, so a backup taken while some are pending does not own
  the record a later mount writes (reusing the pending nonce had blinded
  that). A confirmation drops the confirmed nonce and the older ones, and a
  write the registry refused for good (the version it was based on had moved, so
  no copy of the request can land) drops its own; a rejection with any other
  status does not, since an earlier attempt of the same request may have been
  the one that lands. The ones noted after a confirmed one may still be in
  flight. The set grows by one per mount attempt, and for a running mount by at
  most one a second: extensions are asked for by one thread at a time, and a
  failed one is not repeated at once. The nonces are read again after every read
  of the record, so what an extension of the mount before noted meanwhile
  counts. An extension confirms the nonce
  the record holds (the extender returns it), not whatever is pending.
- **The nonce is the admission test, for a directory without one too.** A
  record that exists was written by the directory that holds its nonce, since
  the note is synced there before the PUT. So a directory that holds a node id
  and no nonce beside a record of that id is a copy from before the node's
  first mount, and is refused. The legitimate first mounts are told apart by
  the record, not by the directory: an id that was claimed and never mounted
  (an interrupted registration, a re-enrollment, which claims a new id) has no
  record, and a first mount whose write is in doubt left its nonce in the
  directory. An empty directory claims a new id (the highest ever registered
  plus one, tombstones included), and nothing sets one from outside: no option,
  no CSI parameter. The error for a directory that carries an id and never
  mounted says that, not that a newer copy exists.
- **A record that went back is not a newer copy.** The directory keeps its last
  64 confirmed nonces. A record that holds one of them, and not the last, or
  that is gone while the directory has a confirmed one, shows a bucket restored
  or failed over to an older state (`StoreError::MountRecordWentBack`). It is
  refused too, because the bucket cannot show any more whether a newer directory
  exists; but the advice for an older copy (a fresh directory, an abandon) would
  throw away the node's only good directory. `constellation repair mount-record`
  writes a record with a fresh nonce of this directory over exactly the version
  just read, in these two cases alone, on the operator's word
  (`--no-newer-directory`). It repairs the record, not the rest of a bucket that
  went back. Repairing without being asked was rejected: the same evidence is
  there when an old copy meets a bucket that went back even further.
- **A local directory bucket answers only for what is on disk.**
  `object_store` publishes a file there by a rename or a link and, by default,
  syncs nothing, so a log segment or a chunk counted as shipped, the node let
  go of its own copy, and a power loss took both. The engine's local store
  (`local_dir.rs`) turns `object_store`'s `fsync` on (file before the name is
  published, then its directory) and adds what that leaves out. Before it says
  an object is there (a write, a create-only write that found it, a `HEAD`) it
  syncs the file and every directory up to the bucket's root, since another
  writer may have made a directory, or the object, and not synced it yet; a
  delete syncs the directories too, so a deleted object does not come back;
  and opening the bucket syncs the names leading to it, within its file
  system. After a failed `fsync` the process refuses every further write and
  `HEAD` until it is started again, because the kernel reports a lost write
  once. A `GET` syncs too, except of the content-addressed data (`chunks/`,
  `packs/`, `blobs/`): a node that reads its own log segment back retires the
  journal rows in it. `LIST` claims nothing about the disk. All prefixes, no
  option to turn it off. A mount record's nonce is still confirmed only by a
  write of this mount that returned, never by a read.
- **Upgrade note.** The binary that preceded the nonce (never deployed) wrote
  records without local nonces; no backward compatibility is kept for it. The
  conditional-update probe uses the bucket prefix `mount-probes/`: a deployment
  whose IAM policy is scoped to `mounts/` fails every mount closed until that
  prefix is allowed too.
- **A directory behind the record is refused, whatever it holds**
  (`StoreError::StateDirBehind`, before anything is written, the store probed, a
  claim made or a generation installed). With unshipped work (unshipped journal rows, queued
  replays, speculative effects or pending uploads, `Meta::unshipped_work`), the
  lost process may have executed it (H7). Without any, the directory is still
  not the one that ran last, and two things go wrong if it mounts:
  - It resumes the node's own delegated generations from disk. A sticky or
    designated one is honoured whatever the root says, and the counter its
    stream positions `(generation, index)` come from is the directory's own:
    applying the log does not raise it. So the copy answers rows at positions
    the original used. The root takes the first row it sees at a position and
    acknowledges the other as appended: an acknowledged write is lost without
    an error, and the replicas differ.
  - Its mount moves the record on, so the original, which may hold rows it
    acknowledged and nobody else has, is refused from then on.

  This holds for a copy taken while the node was down, with everything shipped.
  The operator mounts the newest directory, or, if that is gone for good, a
  fresh one; the how-to has the steps, with what an abandon of the old id's
  sticky grants gives up. The alternative for unshipped rows, quarantining them
  into conflict copies, was not built: a journal row names inos, parents and
  before-images of the lost tree, and turning it into a conflict copy needs a
  new record kind and its own oracle; refusing is the same safety at no new
  mechanism.
- **Who meets the refusal.** Any volume, disk image or backup of a node that is
  put back after the node mounted again: the daemon exits with the message. A
  restart, a crash, a power loss and a container restart on the same volume do
  not: the directory holds the record's nonce at every step. The CSI driver
  keeps a node-owned engine's directory on the host, and an `emptyDir` engine
  that lost its directory enrolls under a new id. Before, such a copy without
  work mounted at a fresh holder epoch (its lease epoch sealed), which guarded
  the holder's positions but not the generations'.
- **The record needs a store that enforces `If-Match`.** A backend that returns
  `NotImplemented` for a conditional update fails the mount, except the
  engine's local file backend (`Backend::LocalFile`, explicit), which records
  unconditionally; and the mount probes at start that the store refuses an
  update over a version that is not the object's
  (`probe_conditional_update`, on objects under `mount-probes/`, not the
  `mounts/` listing's prefix), failing closed otherwise. A reply that never
  came (5xx, timeout) is resolved by reading the record back: ours is adopted,
  anything else fails the mount and costs at most an incarnation.
- **Range boundaries.** The room for a block is checked again under the writer
  lock (`Meta::write_tx_with_ino_room`) and `allocate_ino` asks again for what
  the counter now needs, a bounded number of times, so an operation never fails
  because a writer that went first took the last block. A node id within the
  last sixteenth of its incarnations or ino space with nothing unshipped
  re-enrolls at that mount; with unshipped work it warns and keeps mounting,
  so the directory can ship before the limit.
- **Extension calls block a runtime thread.** The ino extender runs the
  registry call on a scoped thread that `block_on`s the runtime handle, from
  the thread that needs the inos; with every runtime worker blocked this way
  the call cannot be driven. Deferred, not built: creators are bounded by the
  mount's worker threads and the call is rare (once per `INO_RESERVE` inos),
  and a hang is a stall, never a corruption.
- **40-bit counters.** The per-incarnation op id and grant id counters assert
  (release builds too) that they do not carry into the incarnation's bits; the
  incarnation itself is bounded at mount (`INC_LIMIT`, inclusive) by the
  registry and by `Meta::adopt_mount`, so the `debug_assert`s on it are defence
  in depth.
- **Audits.** System rids (`SYSTEM_RID_FLAG | incarnation`) publish no floor,
  before and after (`forward_floor` publishes for the node's own incarnation
  only), so their `completed` rows were never prunable and still are not: the
  per-mount key adds no row. Pack and object names are content addresses
  (blake3 of the body, `Create`-only), inbox batch numbers come from a LIST plus
  create-if-absent, and the dirty-sequence counter is local ordering only, so no
  name in the bucket derives from a counter a restored directory repeats.
  `reclaim_ino_counter` only raises `next_ino` for inos under the node's own
  prefix that were handed out below the range's start. A re-enrolled
  directory forgets everything keyed by the old id's incarnations that is not
  also keyed by node id (`file_tokens_since`, the record nonces); the lock table
  and requester floors are in memory or keyed by node id. Re-enrolment
  tombstones the old id with `leave_node`, without the leave driver's checks
  (a lease still naming the old id lapses by its TTL as for any dead holder).

**Rejected**:

- *Admit a directory that is behind when it holds no unshipped work*, at a
  fresh holder epoch: decided first, and withdrawn (see above). Dropping its
  sticky generations at the mount would not repair it: the copy may not know a
  grant made after it was taken, and the original would still be refused.
- *A wide random mount nonce in every id* (option C): about 3,000 lines for
  no more coverage; it leaves inos and the journal untouched.
- *Recover from detected rollback only*: a copy taken after the lost process
  persisted its counter and before it minted is undetectable; the registry
  record needs no detection.

**Not built, and open** (listed for the operator and in the plan's triage):

- **R, a floor fence on journal replays (H7), is not built.** (ADR-88 now has a
  narrower rule, for rids whose outcome may have been trimmed.) The spec's R
  fenced a queued replay of an earlier incarnation whose rid is at or below
  the logged floor and has no `completed` row. That cannot tell an op the lost
  process executed (row pruned after the retention) from an acknowledged op
  that never ran: the requester decides (floors) a rid when it answers it,
  which for an acknowledged stranded op is before the replay, so a legitimate
  queued replay has exactly that shape. Fencing it would lose an acknowledged
  write, which ADR-88's rule ("a journal replay of an executed or acknowledged
  row is never fenced", oracle O7) forbids.
- **A copy taken within the current incarnation (the record's last write is the
  copy's own nonce) is not recognised as a copy.** This is the usual backup of
  a node that has been up since its last mount, restored after a failure: no
  mount or range extension of the lost process followed the copy, so the record
  shows nothing newer. The new mount is still granted a fresh incarnation and
  range (H1-H6 closed), but H7 (a queued replay the lost process executed after
  the copy and whose `completed` row was pruned), the holder-epoch position
  reuse (the restart re-adopts its own lease epoch) and the stream positions of
  the node's own generations are not covered for it. The
  safe options, with their costs, are written up in the plan's triage
  (mount-time log witness: the log's own-node segments past the copy's journal;
  a node-identity lease; a fresh holder epoch at every mount; restore only by
  fresh state directory); none is decided.
- **Two live processes of one node id, and a process resumed from a VM memory
  snapshot.** Neither mounts, so nothing at mount covers them. A node-identity
  lease (the mount record renewed by CAS, a renewal that fails aborts the
  process, a new mount waits a lease term before minting) would; it has an
  availability cost (a mount wait, and writes pause when S3 is unreachable for
  longer than the term) and is deferred with the doubtfence admission fence
  that needs the same mechanism. Until then: never run two copies of a state
  directory, and do not resume a node from a memory snapshot (see the
  operator note on restoring a state directory).
- **With the record gone, a copy from before the node's first mount passes.** It
  has no confirmed nonce, and an id that was claimed and never mounted looks the
  same. It takes a record deleted by hand, or lost with a bucket that went back
  before the node's first mount. The registry is the authority; the bucket must
  not be edited.
- **No tool reads a refused directory's journal.** `inspect`, `status` and `log`
  ask a daemon, which does not start on it, read-only or not; `export` retires
  the node and deletes the directory.

**Consequences**: a mount reads and writes one more S3 object (a GET and a
conditional PUT, one round trip each; a mount already needs S3 for the
registry). Ino locality restarts per mount: each directory's first child after
a mount draws a fresh block, bounded as before. One node id spends about 2^20
inos of its 2^40 space per mount, so about a million mounts and extensions
before it re-enrolls. A node that wipes its state directory gets a new id
from the daemon, and the old id stays registered, a node that is down, until it
is retired. A restored
directory that is behind is refused, so a restore costs a fresh directory and
a new node id unless it is the newest copy.

**Verification**: `crates/store-s3/src/mount.rs` (T1: restored directory,
lost reply, concurrent adopters, limits, extension), `crates/meta/src/store/mount.rs`
(T2: restored directory, cursors dropped, reservation bound, extension; T4's
premise), `crates/engine/src/mount_adopt.rs` and `forward.rs` (T6: re-enrol at
the limit, system-rid counter), the sim labels `restore-old-state-dir` and
`restore-old-state-dir-b` (node 2 restarts over an older copy of its state
directory; the existing `inode_numbers_unique` oracle and the acknowledged-write
oracles judge it; a copy that is behind takes the refusal and node 2 stays
down), `crates/authority/src/mount.rs` (the refusal; the true directory over a
crash and a power loss at every step),
`crates/engine/src/mount_start_tests.rs` (whole engine starts: an empty
directory, each refusal with the bucket compared byte by byte, the repair) and
`crates/authority/src/core/coldcopy_tests.rs` (a cold copy against the node's
own generation, with the real cores, and the loss when it is admitted). Mutation rows in TESTING.md.

See: `crates/store-s3/src/mount.rs`, `crates/meta/src/store/mount.rs`,
`crates/engine/src/mount_adopt.rs`, `crates/engine/src/mount_record.rs`,
`crates/engine/src/backend.rs` (`LocalDirStore`), `crates/engine/src/forward.rs`
(`next_system_rid`), `crates/meta/src/rid.rs` (`INC_LIMIT`).

## ADR-94: A row leaves the node only with chunks S3 holds then

**Context**: a row's chunks were known to be in S3 when the row was made, or
when their upload was acknowledged. Bucket GC deletes a chunk that no log row
names, and a row that has not shipped is in no log. A node away for longer
than the horizon, or for one GC grace with a row that reuses an old chunk,
published manifests that name deleted chunks. The bytes were often gone from
its cache too, because an uploaded chunk is evictable.

**Decision**:
- One gate at the two places where rows leave (the ship plan and a delegate's
  stream) asks for a proof of each chunk a row names that is good at that
  moment. Without one, the chunk is enrolled as a pending upload again. That
  is the ship plan's own reason to defer a transaction, so nothing new
  decides what waits behind it.
- The chunks of a base are exempt only if the base is what the replica held
  just before the row and the replica was tailed to the log's head within the
  last half grace. A clone is exempt likewise if its snapshot's row is in the
  log.
- A segment's PUT is given up at the end of the grace of its oldest proof,
  read on the HONOUR clock, which counts a suspend. A PUT that lands all the
  same is found by a tail; before its rows are acknowledged, their chunks are
  judged once more.
- A proof that has run out is replaced by one `HEAD` per distinct chunk, in
  parallel within the bound on concurrent uploads, and rows ship as the
  answers come in. An unchanged condemned pointer does not renew it: a delayed
  delete of an older round could have landed since, and after an outage it had
  the whole outage to do so.
- A node that forwards or streams rows says under which condemned pointer it
  proved their chunks. That is the rule for a report of durable chunks
  (ADR-96), with the same limits: the sender's proof is good when it sends, and
  the recipient's own read, still young, finds the same publication, which
  does not list the chunk. It is weaker than a `HEAD`. It stays because its
  window is short and a `HEAD` per file is what it avoids, but its premise must
  be true, not assumed: this lands after GC has stopped deleting chunks
  (ADR-95), and deletes come back only with a design in which a key leaves the
  condemned list only once it is tombstoned or its ETag has changed. Where the
  premise does not hold (`gc::unlisted_chunks_are_safe`), the rule is off.
- The cache holds the chunks a row adds from before the row's transaction
  commits until the row is in the log, those of a forwarded operation until
  the log has its rid, and those of a stranded row while replays are queued.
  Holds are in memory; a mount takes them again.

**Consequences**: no S3 request is added while rows ship promptly, except
that a sequencer or a sender of forwards reads the pointer at most once per
half of a proof's life while such rows arrive. (A read stamps what a peer
proved only while it has half its life left: with less, the proof could run
out before the row ships, and each chunk would cost a `HEAD`.) A node back from an outage sends one `HEAD`
per distinct chunk that its unshipped rows add, and a few reads of the pointer.
Measured with 20,000 one-chunk files and 50 ms per request: 20,000 `HEAD`s, 3
reads of the pointer, and all rows in the log after 9.5 s. Rows that name no
such chunk do not wait for it (1.8 s for one behind all the others). A
write into a cache that is full of held chunks waits for a ship and gets
`ENOSPC` only when none makes progress for half a TTL. A row whose chunk is
neither in S3 nor anywhere here is held for good, with an error in the log
and a line in `status` (`held.unconfirmed`, `held.inodes`).

**Not covered**: `SnapCreate` and `SnapCreate2`; the given-up PUT whose node
loses its disk (DESIGN §14); a chunk of a base that another node replaced
during the outage and that is in neither S3 nor the cache (the row is held,
never shipped).

**Not proved**: that no delete lands after the check. A delayed one can hit a
chunk whatever this gate asks; that needs deletes that cannot hit a re-used
object.

**Rejected**: one read of the pointer that renews every proof if no round has
published since. It costs one request after an outage in place of one per
chunk, and misses a late delete that a `HEAD` finds.

See: `crates/meta/src/store/ship_gate.rs`, `crates/engine/src/ship_gate.rs`,
`crates/engine/src/s3_proof.rs`.

## ADR-95: GC deletes nothing until each class is proved safe

**Status**: decided December 2026, a stop-gap against reproduced data loss.

**Context**: a GC round decides that an object is unneeded and later sends a
DELETE. Nothing ties that DELETE to what the round saw: the object store has
no conditional DELETE we may rely on (ADR-27), a DELETE can land late, and a
writer can name the object again in between. Tests reproduce the loss for
chunks, blobs, packs and snapshot objects. They also reproduce it for log
retention: a holder's segment `PUT` is still on its way while another node
takes over and writes on, retention frees the slot, the `PUT` then succeeds,
and the holder drops journal rows that no replica will apply. A commit slot
freed by commit retention can be taken by a late publish in the same way.

**Decision**: only an object that a test proved safe to delete may be
deleted. No class has that proof, so GC, compaction and `fsck --repair`
delete no chunk, blob, pack (body or `.idx`), snapshot object, log segment
or commit. A round marks, counts and reports what waits. The only switch is
`gc::deletes_enabled` in the engine; there is deliberately no variable or
key, so no deployment can turn it on. A class is switched on by the change
that proves its DELETE safe, with the test that fails without that proof.

**A second line.** The object store every command and mount opens
(`engine/src/guard.rs`) refuses, whoever calls it, any DELETE and any
replacing `PUT`, multipart upload or copy under `chunks/`, `blobs/`,
`packs/`, `snaps/`, `log/` and `commits/`, logs it and counts it
(`status`, `gc.refused_writes`). So these objects are only ever created: a
chunk upload is one create-only `PUT`, and a snapshot object has a key of
its own per creation (`snaps/<id>/<hash of the body>.json`). Which
`path@name` is taken is decided by the replicated rows alone; a snapshot
delete (user, schedule expiry, prune, CSI) drops the row and nothing else,
so no late `DELETE` or `PUT` of an old creation can meet a new one. An
object an older version wrote at `snaps/<id>.json` stays and is read; with a
row of that name it is that row's object, also if their creation times
differ. A replica refuses a second create of a name it still has a row for. No
legitimate replace of a kept object exists. `fsck --repair` only uploads a
chunk that is missing.

**The condemned pointer.** A round of an older version that stopped between
condemning and clearing leaves chunks, packs or blobs listed. In this step publishers
ignore the lists of a class that is off, a round publishes empty ones, and
a node also replaces the chunk pointer when it starts: an empty list with a
`grace_ms` field and the next epoch, by CAS, never removed. A missing
pointer is created; that is safe only while no chunk is deleted.

**DELETEs that remain**:

- *Inbox batches* (the holder after it ran one, a takeover's drain, a
  requester abandoning one of an older epoch). A batch is a request, never
  the only copy of acknowledged work: the requester keeps the operation
  until it sees the outcome and sends it again under a new epoch. This is a
  reason, not a proof. A commit carries no inbox position, so a node that
  starts from one can run a consumed batch again, whether the batch was
  kept or a late duplicate `PUT` re-created a deleted one; that is a known
  defect with its own fix. Keeping every batch would make each takeover run
  them all again, so this DELETE stays on.
- *This node's own hold* (`holds/<node>.json`, withdrawn when nothing is
  held). Holds only protect data from GC, and GC deletes none. To be
  revisited before any class is switched on: a late withdrawal can remove
  the next hold.
- *Probe objects* the store checks write under keys of their own.

No command deletes a whole file system or bucket prefix.

`fsck` also removes temporary files in the node's local cache.

**`fsck --repair` never deletes what it quarantines.** It copies a corrupt
log segment to `quarantine/`, reports it and leaves it in its slot. A freed
slot is dangerous in its own right, so this rule stays when deletes come
back. The copy's key names its bytes and is only ever created, so no copy
replaces another. A segment that could not be fetched is not judged at all:
fsck retries, reports it as not checked and exits non-zero, as for a listed
segment that is gone. It also reports a readable segment in `quarantine/`
whose slot is empty, which an older version's repair could leave; it does
not put it back. There is no repair for a truly corrupt segment. Unreferenced
objects that wait are a count (`waiting_orphans`), not issues. fsck does not
read bucket lifecycle rules (the object store interface has no request for
them): **the bucket must have none that expires or deletes objects**.

**Before any class is switched on**, `fs restore-gc-pointer` must ask the
registered nodes whether they are stopped. It looks for a held lease or a recent
heartbeat, but heartbeats are written on demand only, so it does not see a node
that runs without a lease. Today that does no harm: the pointer only announces
deletions, and there are none.

**Rejected**: relying on the GC horizon or completion retention (clocks,
which a suspended machine outlives); shipping one class's fix at a time
while the others keep deleting.

**Upgrading**: stop constellation on all nodes, upgrade them all, then
start them. Do not run old and new versions side by side: an older binary
still deletes. Slots that an older version freed stay vacant, and a process
paused since before the upgrade could still land a segment in one; stopping
every node ends those processes. From then on no slot is freed. A holder
writes to the slot after the last one it read from the log: a takeover reads
to the head, and checks for a pruned gap, before its first segment, and a
restarted node re-reads the log before it ships what its journal still
holds. The one case without the gap check is a node re-claiming a lease that
still names it, which trusts its own replica's position; do not restore a
node's state from an older copy.

**Consequences**: the bucket grows without bound with every overwrite,
unlink, snapshot, shipped segment and commit. Every pack index is read by a
mount (a round warns from 10000), a round reads LISTs that only lengthen,
and `fsck` reads the whole log. Snapshot reclaim estimates promise space
that is not freed. Binaries older than this decision still delete, so every
node that can run GC must be upgraded.

## ADR-96: A proof that S3 holds a chunk expires, and a peer's report is one only under the same condemned pointer

**Status**: decided December 2026.

**Context**: a write skipped the upload of a chunk once S3 had been known to
hold it, for ever. Bucket GC deletes what no manifest names and tells no
cache, so a file deleted, collected and written again was published naming a
chunk the bucket lacked. A peer's report acknowledged rows in the same way,
although it does not say when S3 answered.

**Decision**

- A proof is this node's own PUT, or a hit that the condemned pointer judged,
  stamped before the request on the HONOUR clock. It is good for less than
  half the grace that every GC round waits. `fs create` writes the pointer
  with that grace; no round lowers it, and one with a shorter TTL waits it.
- Without a good proof the chunk is a pending upload again.
- Where chunks are deleted, a missing pointer is an error, never "no round has
  run", and only `fs restore-gc-pointer` puts it back, with every node stopped.
  While deletes are off (ADR-95) a node or a round writes it, and gives an old
  pointer its grace; until then a proof lives half the node's own TTL. The
  delete switch decides which of the two holds.
- While no chunk is deleted, an upload that finds its chunk in S3 relies on it
  without reading the pointer, and does not write it again. The read only told
  a chunk that a round may delete from one that stays; now all stay, listed or
  not. Where chunks are deleted (`ChunkStore::resurrecting`) the read is back,
  with the re-upload it asks for.
- An older version's round, seen by a newer pointer without a grace, ends every
  proof of the node that sees it. That limits the harm and does not make old
  and new versions safe side by side: ADR-95's upgrade rule stands (stop every
  node, upgrade all, and never run an older `gc run` on the bucket).
- A peer's report names the pointer the peer had read before its request. It is
  a proof if this node's own last read found the same publication (epoch,
  publication time and, where both have it, ETag), that one does not list the
  chunk, and the read is still young enough. The proof is stamped with the
  start of **this node's read**. Anything else costs the `HEAD`.
- A chunk that only an open session or a scratch file names is evictable only
  under a good proof, and a watch renews these proofs.

**Depends on ADR-95.** The rule for reports is as safe as a `HEAD` only while
no DELETE can hit a chunk that the current pointer does not list. A model with
two collectors refutes that premise for the GC described in DESIGN §14: a
delayed DELETE of the older round can land after a newer list has dropped the
chunk. If it lands between the peer's PUT and this node's decision, a `HEAD`
finds the chunk gone and the report rule does not. ADR-95 makes the premise true,
because no chunk is deleted at all. The design that brings deletes back must
restore it: a chunk leaves the list only once it is a tombstone or its ETag has
changed. The code ties the two together (`gc::unlisted_chunks_are_safe`): with
chunk deletes switched on and without that list rule, a report costs the `HEAD`
again. The watch over unpublished chunks depends on it in the same way. This
decision must not be deployed without ADR-95.

**Open.** A proof is judged when a row is made or acknowledged, not again when
the row ships. A row that waits longer than the proof lives (an outage, a
suspended machine) can name a chunk deleted meanwhile. Only ADR-95, not this
decision, keeps that from losing data today.

**Rejected**: stamping a report at its arrival (a report delayed past a newer
publication would pass just before that round's delete); comparing the epoch
alone (a restored pointer starts again at 0); trusting the peer's clock; a
`HEAD` per reported chunk (up to 2.75 per chunk measured, against none
before); a proof that survives a restart (nothing says what ran meanwhile).

**Verification**: `crates/engine/src/s3_proof.rs` (the rule, and each rejected
variant as a test that fails under it), `crates/engine/src/upload.rs` (reports),
`crates/engine/src/view/pending_row_tests/{gc_tests,claim_tests}.rs` (two nodes
and a GC round), `crates/store-s3/src/gc.rs` (pointer and grace), harness
`small-file-write-path` (request ceilings).

See: `crates/engine/src/s3_proof.rs`, `crates/engine/src/chunk_claims.rs`,
`crates/store-s3/src/gc.rs`.

## ADR-97: A commit carries what the log says beside the namespace

**Status**: accepted, December 2026. The first of two parts: it protects a
file system whose commits have carried the facts from the first one on. See
"Not protected yet".

**Context**: a new mount, and a node that rebuilds itself after a gap in the
log, start from the head commit and the log after it. The commit held the
namespace only. What the segments up to it say of the *requests* was lost: the
outcome of each rid (`completed`), the position up to which the log has each
requester's inbox batches (`inbox_ack`), the requesters' floors, the applied
journal position with its epoch, and the stream and tail facts (`member_*`,
`deleg_log_idx`, `deleg_void_cut`, `deleg_fill`, `retired`). Such a node
answered a request the log had completed as a new one once it held the lease:

- a batch still in the inbox of the epoch it ended, or created late by a retry
  of its PUT after it was deleted, was run again;
- so was a forward sent again over P2P by a requester that never got the
  answer, and a journal row a requester replayed;
- an old value then came back over a newer one whose writer had been answered;
- a late segment of a superseded epoch, right after the commit, was applied.

A node that had tailed the log was not affected.

**Decision**:

- A commit has a second root, `log`: a tree of those facts, read in the same
  snapshot as the namespace and labelled with the same applied position. The
  outcomes are kept 256 consecutive rids to an entry, and a publish reads and
  writes the entries that changed since the last commit that landed.
- The facts are the *log's*, not the store's. What the publisher's unshipped
  journal says is left out. (A requester's floor may be ahead of the log: it is
  the requester's own word that it has decided those rids, which nothing takes
  back, and a holder acts on one it has only seen on a forward.) While its claim marker or a `DropHeld` is
  unshipped it makes no commit: their effects are in the store already and
  cannot be told apart. This ends with the next ship round. The marker is the
  first row of the claim. A `DropHeld` writes no key, so no held row holds it
  back but one without before-images, and a journal with such a row was never
  published. The log keeps all segments after the last commit meanwhile, and
  mounts replay them. `status` shows the wait (`held.publish_waits_drop`).
- Every replica that holds the same log knows the same facts, however the rows
  reached it. A backup that installed a holder's rows ahead of the log takes
  the floors and the `unvouched` rows from the segment that carries them, and a
  holder that ships its predecessor's tail again notes, as the rows ship, which
  transactions of the tail the log names now.
- A load puts the facts in before it replays the log, and replays the log as a
  tail applies it, fencing included.
- **Not known is never taken for never happened.** A store records whether it
  knows the facts whole (`log_facts`): a new store does, one loaded from a
  commit without facts does not, nor does a store from before this change. The
  record is itself one of the facts, so every commit such a node makes, and
  every node that starts from one, says the same (`held.log_facts_unknown` in
  `status`). A load writes it last, with the position.
- **Unreadable is an error, not "unknown".** A facts tree that S3 fails to
  deliver stops the bootstrap, which is retried. If one that the newest commit
  names is gone, malformed, of another position or of a newer format, the load
  goes back to the newest retained commit whose facts can be read and replays
  the log from there; without one it fails. It does not go back to a commit
  that names none.
- A row of the publisher that does not decode stops no commit. The commit goes
  without it and says that its facts are not whole, until the row is gone
  (`held.log_facts_unreadable`). If it is an outcome, the commit says of its rid
  that nobody runs it again (`unvouched`, ADR-88).
- A publish edits the facts tree of its parent. If another commit takes the
  slot, the batch is not spliced onto it, for a garbage collection that starts
  from that commit may let go of the nodes the two trees share: the next
  attempt builds the facts whole. Facts built whole are spliced.

**Bounds**: a commit holds the outcomes the publisher's `completed` holds,
which its prune limits: a row goes once the retention has passed *and* the
requester's logged floor says that its rid is dead (ADR-88); without a floor
the outcome stays. The floor is one of the facts, so a client's copy of a
trimmed rid is discarded as dead, and a journal replay of it is refused by the
trim mark, which is another of the facts. The floors (one per requester and incarnation) and
the inbox positions (one per epoch and requester that used the inbox in it)
are never removed, in the store or in the commit. A publish reads all of them
and writes the tree nodes of those that changed.

**Not protected yet**: a file system whose commits were made before this
change. Its facts are marked as unknown, but no request is refused for that
yet: a node that starts from one of its commits can still run an answered
request again. The second part (an anchor that bounds which requests may be
from before the facts, and `Held` for them) closes that.

A requester that was away for longer than the retention is protected, wherever
the commits have facts: it pins the ops it may still replay, so no store trims their
outcomes, and where an older version did, the op is not run (ADR-88, "The one
exception"). What a store trimmed is one of the facts, so a node that starts
from its commit knows it too; one that starts from a commit without facts takes
every op a floor killed for one that may have run, of the requester
incarnations that existed then.

**Rejected**: rebuilding the facts from the retained log (retention is not
bounded by them); relying on the 900 s for which `completed` is kept (nothing
bounds a late PUT or a stopped requester); shipping the facts as log records.

**Verification**: `crates/engine/src/shipper.rs` (`a_fresh_node_*`,
`a_rebuilt_node_*`, `a_commit_with_unreadable_facts_is_passed_over`,
`a_node_that_does_not_know_the_facts_never_publishes_them_as_known`),
`crates/meta/src/store/facts_tests.rs`, and the sim labels `fresh-taker` and
`fresh-taker-inbox`, whose fresh nodes start from a commit; after every
simulated run each commit's facts are compared with those of the log replayed
to its position.

See: `crates/meta/src/store/facts.rs`, `crates/engine/src/mtree_publish.rs`,
`crates/engine/src/mtree_read.rs`, `crates/engine/src/shipper.rs`.

## ADR-98: An open epoch gives way only to a proposal that names it as closed

**Status**: decided on 2026-12-22 (chunk epochlate). Amends
[ADR-22](#adr-22-flexible-quorum-continuation-epochs-with-promises) and the
carrier's replacement of an open epoch (chunk epoch-liveness-gap).

**Context**: a member of an open epoch took the carrier's next proposal in its
place, on the ground that a node proposes only while it is in no open epoch,
so it had closed that one. That holds when the proposal is *sent*. Handled
late, after its proposer gave it up and formed a later epoch, it replaced that
later epoch, under which the proposer acknowledges past its lease's end. With
the abort that followed, the member was in no epoch.

A merely promised epoch was also given up for any proposal with a smaller id,
although its proposer may count the ack and activate it. That needs no late
frame: a node pings its peers before it proposes, may ack another node's
proposal meanwhile, and then put its own over it.

Either way one member was outside an active epoch without knowing it. It could
take the lease beside the hold (two authorities). With three nodes, ops the
hold owner had answered were lost too: their rows were on the third node, and
the claimant did not wait for it, because with `f = 0` a claim is complete on
the claimant's own evidence
([ADR-51](#adr-51-a-takeover-collects-the-tenures-kept-rows-before-it-serves)),
which assumes that it knows of every epoch that carried the tenure.

**Decision**:

- A proposal names the epoch its proposer closed last (`EpochPropose.closed`),
  and says what it carried. Only an epoch whose end is on the proposer's disk
  is named.
  A member replaces an active or frozen epoch only if that is the very epoch
  it is in; the earlier conditions stay (the proposer is its carrier, this
  node does not own the hold). A closed epoch never opens again, so the proof
  does not age.
- A refusal names the epoch the member is in (`EpochAck.open`). If the
  proposer's own rows say that it closed that one, it asks once more and names
  it. This covers a restart, and a member that missed an epoch in between. If
  they do not, the proposal is given up as before.
- An acked promise stands until its activation, or the abort of that very id.
  Only a node's own proposal, which nobody else can activate, gives way to one
  with a smaller id; its proposer then tells the members that acked.
- A node makes a proposal only while it is in no open epoch, checked again
  after the pings under the machine's lock. A proposal for an epoch that has
  ended on this node's disk is refused, also when its abort came in first. An
  epoch id is used once: a new one is larger than any this node has a row for,
  whatever its clock says, and has a random part, as a node that lost its
  store knows none of the ids it used.
- The row comes first. The promise, together with the end of the epoch it
  replaces, is one synced transaction before the ack; an activation and an
  end are synced before the machine moves. A step that cannot be written is
  not taken. An abort goes out once the proposal's end is on disk.
- After a failed sync a row may or may not be there at the next start. The
  node then takes no further step in any epoch, and answers no question about
  one, until it is restarted (`status.epoch.fault` says why). Rows that cannot
  be read at start, a carrier that does not decode, and one that is not what
  the active epoch's row says are store faults
  ([ADR-65](#adr-65-a-journal-read-error-is-never-drained)): the node does not run on them.
- The join gate is taken under the machine's lock, directly before the
  promise. Taken before it, a close in between gave the gate back and left the
  node promised with the gate open.
- Of two proposers that collide, the one with the smaller id asks again after
  1 s instead of 5 s.

**Consequences**: one more round trip to a member that is in an epoch older
than the proposer's last one. Two nodes that propose at once may both be
refused, and the epoch then forms at the next attempt. The P2P protocol
version goes up: nodes of different versions do not talk.

A member that hears neither an activation nor an abort is
[ADR-99](#adr-99-a-member-leaves-a-promised-epoch-only-on-an-answer).

**Rejected**: ordering proposals by the time in their ids (a proposer's clock
may step back); refusing every proposal while an epoch is open (the carrier
would be left without members after a second cut).

See: `crates/net/src/epoch.rs` (`propose`, `persist_promise_proposed`),
`crates/engine/src/epoch.rs` (`handle_propose_checked`, `maybe_propose`,
`closed_since`), the sim labels `late-proposal`, `late-proposal-promised` and
`two-proposers`, each also with `-3`.

## ADR-99: A member leaves a promised epoch only on an answer

**Status**: decided on 2026-12-22 (chunk epochlate). Amends
[ADR-22](#adr-22-flexible-quorum-continuation-epochs-with-promises) and
[ADR-51](#adr-51-a-takeover-collects-the-tenures-kept-rows-before-it-serves);
rests on
[ADR-98](#adr-98-an-open-epoch-gives-way-only-to-a-proposal-that-names-it-as-closed).

**Context**: a member that acked an epoch and never heard its activation (one
lost message is enough) closed the epoch at its first S3 round. The epoch may
be active, with a holder that acknowledges in it past its lease's end. The
member then took the lease beside it, or promised it to a third node. Its row
of the epoch said "promised, no carrier", and ADR-51 read that as "carried
nothing": with three nodes the claimant did not wait for the member that held
the rows, and ops the holder had answered were lost.

**Decision**:

- A member that is promised and has heard nothing asks the other members, every
  round (`EpochQuery`). It leaves, or joins, on an answer only:
  - a member is in the epoch: this node takes the activation from it;
  - a member was in it and it is over, or its proposer (or a member that was
    told) says that it was never activated: this node leaves;
  - the proposer was retired, by its record in the registry (a node missing
    from a roster may have been enrolled since that was read), or says that
    it lost its store: this node leaves once every other member that is not
    retired has heard nothing. Each of them, and this node before it asks,
    first bars the epoch on disk: it takes no activation from the proposer any
    more, so "heard nothing" stays true.
- Otherwise it waits, S3 back or not, and takes no lease and promises none.
  `status.epoch.waits_for` names the nodes, `status.epoch.unblock` the
  command. On such a member `leave --node-id` of a node it waits for fences
  that node's leases and stops waiting for it, since there may be no root to
  retire it. Without `--force` only once the node is gone (silent for
  `abandon_heard_window`): a fence can't be taken back, and a node that lives
  ends the wait by its answer.
- The lease object proves nothing: one that has moved or was released may be
  ahead of a conditional write still under way. One exception: a lease held by
  a node *outside* the epoch, which no epoch without it can carry. The member
  then leaves, and its row stays unresolved.
- An unresolved row (promised, or left like that) is evidence that the epoch
  carried any tenure of any of its members: one that acked after this node
  left may have brought a later one than it knew of. The node goes on asking
  about it, and an answer resolves it. So is a row that a build before this
  one closed without a carrier, except at the epoch's proposer.
  A holder asked for its own tenure that cannot read these rows does not
  answer: "no epoch" would tell the claimant to ask nobody.
- A member acknowledges the hold owner's rows only once the activation of the
  epoch it is in is on its disk (looked up by id: the core may not have heard
  yet that another epoch replaced the one it knows). So "heard nothing" also means "acknowledged nothing", across
  restarts. The owner sends the rows again until they are acknowledged.
- A proposer that restarts before it activated drops its own promise: only it
  could have activated the epoch.
- `Action::EpochClose` names the epoch it was decided for, and whether that was
  merely promised then. It closes no other, and none whose state has changed.
- The activation carries the holder's lease as it was at the ack. A round that
  was under way may renew it after that, and the lease may then be released
  before the activation arrives. A released lease can be claimed without
  promises, so the holder takes no hold on it: it compares the lease *epoch* of
  the released lease and the carried one, not their ends. The renewed end can
  even be the earlier one, after a backward step of the clock. This node may
  take the lease again at the same lease epoch; that ends the release, in
  memory and, in the write of the claim's gate fact, on disk.
- The members leave an epoch once the lease is past the one it carries, so no
  write of the holder may take it there. The claim in the ack has the latest
  end that any lease CAS of this node may still give the object: a renewal or a
  claim, answered or not, also one sent before the last epoch closed
  (`LeaseState::reach`). Every such CAS raises that end when it is issued. It
  goes down again only if the driver did not send the CAS, or once the object
  has another end than the one the CAS replaces. Another tag is not enough: the
  tag is a hash of the body, and a waiter that registers in the lease and
  withdraws brings the old body back. Once the epoch
  shows as open, the driver sends no CAS any more that moves the lease on: no
  renewal, no claim, no renewal to end a release in doubt; the ack reads the
  claim after that. (The core may hear of the epoch later, so its own checks do
  not suffice.) An object that still has the end from before such a renewal is
  the carried lease too, for the members and for the holder's own re-claim.
- An activation may come before the core has the answer for a CAS that was not
  sent. The node takes no hold then, since that CAS may be under way as far as
  the core knows, and takes it as soon as the answer is there. S3 is not needed
  for that.
- So while a node is in an epoch the lease it acked is either the carried one
  or released, also for a restart, which knows nothing of the claim. A holder
  with a release in doubt stays fenced until the epoch is over.

**Consequences**: a lost activation costs one question at the next round. If
the proposer dies after the members acked and before any of them heard of the
activation, the members wait for it or for an operator, also when S3 is back,
as they do for a lone dead node with unshipped changes. That includes a member
that holds the S3 lease itself. While a member has an unresolved row, a claim
it makes for a lease of one of that epoch's members waits for all of them.
Right after an upgrade that holds for old epochs too, until their proposers
have answered: a takeover may wait that long.
The P2P protocol is `constellation/5`; `/4` is refused by name.

**Rejected**: leaving after a time (the holder in the epoch has no time limit);
a holder that leaves because the object names it (a read does not rule out a
conditional write under way, and rows of delegates' streams acknowledged in
the epoch would need their own proof).

See: `crates/net/src/epoch.rs` (`resolve_promise`), `crates/engine/src/epoch.rs`
(`resolve_promised`, `handle_query`), `crates/meta/src/store/misc.rs`
(`EpochEnd`, `epochs_possibly_carrying`), `crates/authority/src/core/jobs.rs`
(`epoch_carrier_checked`), the sim labels `lost-activation`,
`lost-activation-3` and `lost-activation-4`.

## ADR-101: An own-stream op waits for every peer append its client could have read

**Status**: proposed in December 2026. The rule is implemented (ADR-55, amendment
of 2026-12-22); its cost without a backup is for the maintainer to accept.

**Context**: a root with its own sticky stream (ADR-55) answers its ops at local
speed, and such an answer is final. It also serves its clients the rows it
appended for its peers and the changes it made outside every stream, before they
are in S3. When it is deposed, those rows are taken back and its own answered
stream rows stay. An own op that rests on such a row is then an effect without
its cause, or is lost with the peer's stream.

**Decision**: an own-stream op runs only when every append of another node's
stream, and every change of the root's own outside the streams, that this node
held unshipped at the op's submission is in the log, and no unshipped append
touches what the op acts on. It does not matter whether the op and the row have a
key in common. One that comes after the submission and touches nothing of the op
does not hold it. The details are in ADR-55.

**Rows on other keys**: ADR-55 said that the root's own rows on other keys commute
with the stream's. That holds for applying them, in either order. It does not
hold for what a program saw: one that saw `/a` and then wrote in the subtree has
ordered the two, whatever their keys. ADR-55's honour rule keeps its scope by
keys, because it decides whether the stream may run at all.

**A change that was taken back** comes again by its request id, or the log refuses
it. An own op waits until that is decided. It runs if the change is back. It is
refused if the change was refused and the op was submitted before the refusal:
its program could have read the change. *Submitted* means here and below that the
op had reached the node's core; what a program or the kernel still holds is not. The op is judged by the journal position
it named at its submission (`ClientOp::rests_on`), also when it waited and takes
its `deps` afresh; a peer's op carries that position with it. A refusal whose
place in the journal of the tenure is not known counts as later than every op.

**A queued replay** may have been answered, so it is not refused for such a
change. It waits for the changes queued ahead of it, not for its own or a later
one, which run after it. Before this change a replay in the root's own stream
never ran: the stream asked the root whether the op had run, and the root, which
is the same node, held the op for the stream. The op came back only with a
restart, and until then this node's later ops that waited for it ended with
`EIO`. A change that the log says is not run again (`Unvouched`) counts as
refused.

**A change is queued once.** A replay can have run while its entry is still in the
queue: its client asked for it, or the process died between the run and the
forgetting. If its row is then taken back, the entry keeps its place and stands for
the last run (`enqueue_replay_as_tx`; `local` has the place of each rid). Before, the
change was queued a second time, at the end. A truncation between the two entries took
the second for a later commit of the file, which would carry the final size, and did
nothing: an acknowledged truncation was lost without an error. An entry whose change
was accepted is forgotten only if the log or a row of this node has the change
(`Meta::forget_accepted_replay`). Running a replay and forgetting its entry are two
transactions on purpose: the entry has to outlive a row that can end without being
queued, such as one under a delegation that ends.

**A replay whose row is taken back** goes to its old place in the queue. A replay
leaves the queue when it ran: at once on a node that works alone, and at the answer
if another node ran it. The row can still be taken back: by a drop, a lost lease, or
the end of the node or delegate that answered. That row takes over the entry's place
(`Meta::forget_replay`), so the replay is queued again ahead of the changes that were
behind it. Before, it was queued last: of two writes of the same bytes the older one
ran last, and the newer one, acknowledged, was lost without an error.

A later replay can be under way then, waiting for the lease or for a change it
needs. It is not given up: the drain submits the one ahead of it, and the later
one waits for that (`Core::replay_waits_its_turn`), whatever wakes it: every path
that runs or sends a replay asks this first. It waits only for entries nearer to the
head of the queue, so two replays never wait for each other, and the one under way
changes only towards the head. As in the drain, an entry that cannot run now (its
requester has to ask again, say) holds only those on its keys. A client that joined
the later replay hears its outcome as before.

A client can ask again for a change that is queued (a commit in doubt, ADR-110). It
keeps the place of its entry: what is queued behind it waits for it, and it waits
neither for that nor for a new change (`Core::gated`). Otherwise the two waited for
each other until one of them ran into its deadline.

An op that waited at the gate can leave this node when the lease is lost. A change can
have been queued on its keys meanwhile, one made and acknowledged before it. It stays
at the gate until that has run (`Core::release_gated`). Before, it was sent to the new
holder at once, and the older change ran after it. It does
not wait for a change that a delegate which is still there had answered: the delegate
streams that one itself, and the op names it and goes on, to the delegate too.

A later replay that was already sent is not called back. If it stays without an
answer, it waits as above before it is sent again.

A replay runs even if a change before it was refused (it was acknowledged). First
it waits for the others that are queued ahead of it: one refused change no longer
lets it run before those (`Meta::stranded_causes`).

**Known limit**: a position is one node's, not one program's. An op submitted after
the refusal runs, also if its program read the change before. The log then holds
the op without the change it was based on. In a running tenure only
`repair drop-held` does this, and it says so in its documentation. A file system
does not learn what a program remembers. To refuse every op until the tenure ends
does not help: the same op of the same program runs in the next tenure. (Before this rule
it ran in both.)

**With nothing pending** the rule costs an own op one atomic load and a comparison
with zero (`Meta::causes_pending`): no lock, no read of the journal. The mark is
raised when such a row is journaled, and taken back by the first look that finds
none left. (An op whose `deps` name another node's stream still has the store's
index of it read, as before.)

**Which rows count** is one function, `may_have_been_seen` in `store/premise.rs`.
Today: every one, whoever wrote it. When no read at the root shows another node's
uncommitted row, only the rows of the root's own programs are left, and a peer
that died before an upload no longer stops the subtree.

**Why not only the op's own keys**: the narrower rule makes an op wait only for
unsafe rows that its own transaction touches or names. That is enough only if no
client can learn of an unsafe row in another way, because a program that saw
such a row acts on it under any key. The rule that a read never shows an
uncommitted change (ADR-102, proposed, not in force) closes most ways, not all.
Judged from the text and code of that proposal; the combination was not tested.

| Way to learn of an unsafe row at the root | With ADR-102 |
|---|---|
| lookup, attributes, open, readlink, xattrs, `read`, `copy_file_range`, listing pages, strict or not, under a lock or not | closed |
| `stat` of a directory: its times and link count | open, on purpose |
| a code given before an op runs | open |
| `statfs`, quota use, the control calls that list or create (snapshots, quotas, policies) | open |
| an op's refusal (`EEXIST`, `ENOENT`, `ENOTEMPTY`) | closed only while the refusal waits for the whole watermark; a rule by keys has to keep that, or count what the refusal read |

One open way is enough to lose the cause of an answered op, so the wide rule
stays. To narrow it, every open row must be closed, or counted among the op's
dependencies.

**Cost, without a backup**: two real daemons, S3 emulated at 30 ms ± 20, a WAN
link, a create on the peer every 5 ms in another subtree; 4 runs of 300 ops of
each kind, medians of the runs, p50 / p90 / p99:

| The root's own op | without the rule | with it |
|---|---|---|
| 4 KiB write + fsync | 3.2 / 3.4 / 4.8 ms | 3.3 / 103 / 142 ms |
| create | 0.15 / 0.18 / 0.20 ms | 0.19 / 92 / 136 ms |

17 % of the own ops waited (before: none), and the same sequence of ops took
about three times as long. With no active peer no op waited: the medians did not
change, and the p99 of write + fsync was 4.1 ms before and 4.5 ms with the rule.
With a backup the root has no own stream, no op waited, and nothing changed.
These runs had no change through the root outside the subtrees; by the rule each
costs the own ops behind it the same wait (not measured).

**When a chunk does not come**: a row that waits for its chunks stays unshipped
until the upload is done or an operator drops the row
(`repair drop-held --remote`). A stream's rows are sent only after their upload,
so this is above all a file that a peer without a stream there wrote back through
the root, and that peer died before the upload. Until the row is gone every op in
the root's own subtree waits to its deadline and ends in `EIO`, whatever it acts
on. `status.held.waiting` names the row and the command.

**What the wait is made of**: S3 time. An append asks for a ship at once, and so
does an op that starts to wait (`Core::ship_for_waiter`); one ship serves every op
that waits. A running round goes on until the journal is empty, and a waiting op is judged
again in the step in which the segment lands; there is no back-off to remove. An
append that comes while a segment PUT runs waits for the rest of that PUT and
then for its own. A round's wait for the chunk upload is not a part that counts:
cut from 250 ms to 1 ms, the p99 of write + fsync stayed at 140 ms.

**Later**: segment PUTs that overlap, so that an append does not wait for the PUT
before it. That would take out the first part of the wait, not the op's own PUT.
It is not designed. The log is read in sequence order today, so the design must
say what a segment means whose predecessor never landed, and nothing may count as
shipped before every segment below it is.

**Rejected**: the rule by keys, as above; no rule, because an answered op could
lose its cause.

**May revert**: only to a narrower rule that closes every way in the table.
`CONSTELLATION_DELEGATION_ROOT_STICKY=off` takes away the own stream, and the
rule and its cost with it: the root's own ops then wait for the archive.

See: `crates/meta/src/store/premise.rs`, `Core::stream_turn` and
`Core::fresh_deps` in `crates/authority/src/core/`.

## ADR-106: Staged bytes carry a checksum in memory

**Status**: decided on 2026-12-22 (chunk stagesync).

**Context**: `write()` puts bytes into a staging file that is never synced;
the flush reads them back and hashes what it reads. When the kernel's
writeback of these pages fails, it drops them, and the read returns what the
disk held before, or zeros, without an error. Those bytes got a valid hash,
were uploaded and replaced the file's good content, while `fsync` and close
answered success. Shown on ext4, xfs and btrfs with a device that fails
writes (harness `staging-writeback-lost`).

**Decision**: a 64-bit checksum (xxh3) per 4 KiB block, in memory, taken from
the writer's bytes before they go to the file.

- Every read of the staging file is one function, which compares. A block that
  was not written since its chunk got its slot has no checksum; asking for it
  is refused, not answered with zeros.
- The file is written in whole blocks. A smaller write completes its block
  from the checked old bytes, never from unchecked ones.
- A mismatch, or a read the disk refuses, is `EIO`. The write session stays,
  so every `fsync` and close of every descriptor answers `EIO`, not only the
  first: the bytes are still not published.
- Staging also holds copies of committed chunks (a read of a dirty chunk puts
  them there). A damaged copy is taken from the store again, with no error to
  anyone; only the count and the log tell of the disk. With the store out of
  reach too, it counts as lost: `EIO`, and the last close drops the session.
- The first mismatch of a session, and the first loss of written bytes, are
  each logged as an error; a session with a mismatch is counted
  (`cache.staging_damaged_files`); `node.status` names the latest 16 files
  (`cache.staging_damaged_latest`) and says that the disk is suspect.

**Out of `EIO`**: the state belongs to the open write session, not to the file,
and is stored nowhere.

- The program writes the lost bytes again (each damaged 4 KiB block whole, or
  up to the end of the file): `fsync` publishes the file. Or it cuts them off
  (`truncate`, `O_TRUNC`): the rest is published.
- A program that does neither gets `EIO` as long as it keeps the file open.
  At the last close the session is dropped, with a second error in the log.
  The file is then its last committed content, readable and writable; one that
  never had any is empty. An operator therefore stops the program that holds
  the file, truncates it, or writes it again from a good copy. Deleting it
  works as for any file; a descriptor still open on it answers `EIO` once its
  lost bytes were met (its `fsync` alone reads nothing back).
- Committed content is the bytes, and the size with them: an `ftruncate` or
  `O_TRUNC` among writes that are not published is published with them
  ([ADR-108](#adr-108-a-truncate-is-decided-before-it-cuts-and-a-close-publishes-only-its-own-bytes)),
  so it goes with a dropped session, and the file is its last committed
  content, size included. One made before the first write is committed at
  once: a file grown and then written is, after the last close, of the new
  size with zeros where the lost bytes were. A time set with `futimens` is
  committed at once as well, so old bytes may carry the new time, which a
  comparison by size and time (rsync) takes for up to date.
  The program did get `EIO`.
- A program that only reads keeps the session, and the `EIO`, as long as it
  has the file open, also for writers that come later.
- If a close fails for another reason and the damage is found after it (by a
  `syncfs`), no descriptor is left to report to: that `syncfs` answers `EIO`
  and the session is dropped.
- If the file's cluster lock grant ends first, the session is discarded, as any
  is then: another node may have written the file. `EIO` stays until the last
  close even if the program writes everything again; what it writes is
  published all the same.
- A remount or a restart ends the session like the last close, except that
  nothing logs the drop: the staging directory is emptied before the mount is
  served, and the count in `node.status` starts at zero.
- A handover to a new process is refused while such a file is open, naming the
  inode: the new process would answer `fsync` with success. (Usually its
  `syncfs` step has answered `EIO` before.)

**Also to know**: a write can answer `EIO` for another chunk of its file, when
staging is half full and the write seals a damaged one; its own bytes are
staged, and writing the lost ones again still ends it. A `syncfs` that met a
damaged file publishes the other files but does not wait for the journal, so
each `syncfs` answers `EIO` until the file is closed or healed. The kernel
answers a page fault on lost bytes with `SIGBUS`.

Nothing staged survives a restart (the staging directory is emptied before the
mount is served), so no bytes without a checksum are ever trusted.

**Consequences**: 8 bytes of memory per 4 KiB staged (2 MiB per GiB, bounded
by the staging budget), one checksum when written and one when read back. A
write smaller than a block reads the block first. A damaged block goes
unnoticed with a probability of 2^-64. Measured on xfs, 15 pairs of runs: a
streaming write takes 4.8 % longer (95 %: 1.4 to 8.5; 40 µs per MiB), new
4 KiB files and random 4 KiB overwrites are unchanged (0.975 and 0.999).

**Rejected**:

- Asking the kernel for the file's writeback error after the read
  (`sync_file_range`, or `fdatasync`): on ext4 a failed delayed allocation in
  the background zeroes the pages without recording an error, and both calls
  then answer success (seen). On btrfs the pages are released before the error
  is recorded.
- `fdatasync` before trusting: the same gap, and it writes to the disk what is
  about to be deleted (15 to 45 times the time of a chunk's staging).
- CRC-32: about 20 µs per MiB cheaper, and misses one damaged block in 2^32.
- Larger blocks: a small write reads and hashes a whole one (16 KiB: 2 to 6
  times the time of a 4 KiB overwrite).

See: `crates/engine/src/staging.rs` (`read_block_run`, `write_in_chunk`),
`crates/engine/src/view/staged_damage_tests.rs`,
`crates/harness/src/scenarios/staginglost.rs`.

## ADR-108: A truncate is decided before it cuts, and a close publishes only its own bytes

**Status**: decided on 2026-12-22 (chunk truncfix).

**Context**: `ftruncate`, `truncate` and `O_TRUNC` cut the file's write
session first and asked the sequencer afterwards. When that failed, for
whichever reason, the caller got the error, and the next close published the
cut file with success: bytes an `fsync` had answered for were gone. And a
session that was open while another node cut the file brought the cut part back
at its close: as zeros up to the length it had found, and a chunk it had sealed
for eager upload with the old bytes themselves. The same chunk also replaced
what another node had published in it, where the session had written nothing.

**Decision**:

- A truncate either cuts the session and asks nobody, if there are writes that
  are not published, or it asks the sequencer and there is no session until the
  answer. So there is never a cut to take back, and a request whose outcome is
  unknown leaves nothing here that depends on it.
- A file with unpublished writes that no open handle can write (what a failed
  last close left) is published first: no close would publish the cut.
- An accepted truncate is done. If the file has another length by the time the
  answer is here, that is a later change of another node's, and is left alone:
  the answer comes only once this node has the truncate's record (counted if it
  ever does not, `truncates_answered_early`). A truncate that made the file
  longer still needs its manifest made longer: the close of a descriptor that
  can write does it, also for a truncate that comes after that close has
  published, and without one the truncate itself. If that fails, the caller gets
  the error, the size is committed all the same, and the added part reads as
  zeros on every node. If the file has got other content by then, that is newer
  and stands, whatever its length.
- A close brings in the bytes its session wrote and the length they and its
  extensions reach. Everything else is the manifest's its commit checks,
  recomposed at each conflict. For a sealed chunk that is known from the hash
  of the base it was sealed over, so nothing is read unless that has changed.
  If a chunk it needs cannot be read, of the new base or of the one the session
  was opened on, the close fails and the session stays.
- A chunk of zeros is a hole on the session's own account only if the session
  wrote or punched all of it.
- A truncate in a session removes only the content it was made on. What another
  node has published since stays, with the session's writes laid over it, as in
  any conflict. If the truncate has removed published bytes and the file has
  changed from the cut on meanwhile, nobody can tell old bytes from new ones: a
  manifest names chunks, not who wrote which byte. The other node's file stays
  then, the session's becomes a conflict copy, and the close or `fsync` fails
  with `EIO`.

**Consequences**: a truncate among unpublished writes is durable with the next
`fsync` or close, not by itself, and other nodes see it then: that call commits
the cut and the writes as one record and answers once it is committed, as any
`fsync` does. The truncate itself costs no request. Without unpublished writes
it is one request, as before; one that cuts an idle file leaves no session and
no second commit. One that makes a file longer that nobody here has open for
writing is two.
After a cut elsewhere, the session's own reads keep their length until the
close, as they keep other changes of the size.

**Open**: another node's truncate to a larger size changes no manifest before
that node closes the file, so a close here meanwhile does not notice it and
publishes the size it knows. No bytes are wrong, but the extension is lost.
The other way round, a cut elsewhere that leaves the manifest as it is (not
below the length from before the extension) is undone when the longer manifest
is committed: at once for a truncate by path, at the close for a file that is
open for writing here. The cut part comes back as zeros.

**Corrected on 2026-12-24** (chunk trunctwice): when an accepted truncate found
another length, this node cut the file again, in a session of its own. With
another node's `fsync` between the truncate and its answer (6 of 480 attempts
to hit it, no fault injected) the session stayed, as nobody had the file open:
this node showed its own length, and the next program here that closed the file
after opening it for writing, or a `daemon --upgrade`, published that cut over
whatever had been written since. A daemon with the fault may still hold such a
session: unmount and mount to get to a fixed version, both end it without
publishing it; the handover of `--upgrade` publishes every session first.

**Corrected on 2026-12-24** (chunk foreigncut): the session's truncate was made
on whatever the file had at the commit. Bytes that another node had written past
the cut after the truncate, and was told are durable, became zeros or were cut
off, and both nodes heard success. Now the truncate keeps the manifest it was
made on, and a commit that meets another one compares the two from the cut on,
by chunk, and by bytes in the chunk the cut is in and in the last one of a file
that got shorter (at most four chunks are read, only at a conflict). If the old
chunk cannot be read any more, that counts as changed. A loss remains: if the
other node writes past the cut exactly the bytes that were there before, they
look like the old ones and go with the cut, without an error. Noticing that
takes a content's identity beyond its bytes. Two limits cost no other node's
bytes, but the truncate may do less than its program asked for, without an
error: of two truncates in one session only the lower counts, with the content
it was made on, so a later and higher one need not remove what another node
published between them; and a truncate after a commit in doubt, made while this
node's replica was at a content that is neither from before that commit nor what
it published, may leave the session's own bytes past the cut. Two programs that take a lock for their turn do
not get here: the lock moves on only once what was written under it is published.

**Rejected**: keeping the cut bytes until the answer comes (a request in doubt
has none, and every later write would have to work with both outcomes);
rewriting only chunks of a manifest that got shorter (one that was cut and
written again to the same length does not show it).

See: `crates/engine/src/view/shards.rs` (`begin_truncate`, `lock_for_change`,
`sealed_over_another_base`), `crates/engine/src/view/flush.rs`
(`sealed_again`, `commit_manifest_with_rebase`), the tests
`refused_truncate_tests`, `published_size_tests` and `sealed_chunk_tests`, and
the harness scenario `fsync-truncate-fails`.

## ADR-109: A delegation's end reaches the log after its rows

**Status**: accepted.

**Context**: a stream's end carries its cut, and every node that applies it
counts the stream's rows up to the cut as present: the delegate and the group give
up their copies, an op that depends on one runs, and a takeover no longer asks for
them. The ship plan lets later records pass one that waits for a chunk
([ADR-59](#adr-59-a-directorys-merged-attributes-order-nothing-part-a)), and the
end passed the rows of its own stream. If the root then died, nobody had the rows
any more, and changes that programs had been told were done were gone, without a
message. In the same way a stream's rows could pass its grant.

**Decision**:

- The end waits in the ship plan while a row of its stream does. The rows of a
  stream, and what names them, wait while its grant does.
- The delegation table is one row, and the ship plan goes by row. So a later grant,
  release or end of any directory waits too, and with a release the later rows of
  its stream. That was so before for an end behind a release row that waited.
- So a grant too waits for every end, release or cut (ADR-64) before it that waits,
  wherever the directories are, and while one waits the root makes no grant, to
  itself neither. One rule without positions: the log has a directory where it was
  before the moves that have not shipped, and an ended one that the root has
  removed since is still there. "Only in, above or below an ended directory" would
  need the place of directories that no longer exist here. Only delegations are
  paused: the work goes through the root, and locks are granted as ever. While
  nothing waits it costs nothing: a grant right after an end ships with it. The placement asks again at its rounds.
- What the root does below such a directory waits in the ship plan too. In the log
  the stream is live, so if the root loses its lease, the next one may let the
  holder go on, and its next rows would follow the root's unchecked: two creates of
  one name. Below means here, or in the log until every move has shipped: while an
  end is not in the log, each move notes where what it moved was, in its own
  transaction. Without that note an operation deep in a directory moved out since
  would pass, which shares no key with the move; and to find the place in the
  before-images would take reading everything unshipped for each operation. The
  transaction records the table as observed (`store/ended_dirs.rs`), for the ship
  plan as any other dependency. So does
  the refusal of an op that nobody has an outcome of (a settle's `Abandoned`,
  which otherwise waits for nothing, ADR-58): the holder may have run the op.
  What an op removes counts as well: the directory itself (`rmdir`, or a rename
  over it), and a file in it whose name elsewhere goes. While a refusal waits,
  the root takes no later request of that node from its inbox in S3, in any
  directory.
  What names only files that the root does not have waits for every end that
  waits: the root removed them itself, or the holder made them in rows that never
  arrived, so nothing says which directory they were in.
- None of this can wait in a circle: whatever waits, waits for something earlier
  in the root's journal: an end for the rows of its own stream, and for the
  releases and ends of others before it. A requester is not kept: the root says
  that it has decided and waits for the log, and the requester's program hears
  `EIO` at the latest at the settle's cap (`settle_cap`, 69.5 s after its attempts
  at the defaults), as for any refusal that the log does not get.

**When an end waits**: a delegate does not stream a row before its chunks are
uploaded. But the ship asks again whether S3 has them, and it may not: bucket GC
deletes a chunk that no log row names, during an outage for example. An end also
waits for a write that another node sent to the root, in a directory the root
held as its own stream, and for one sent to a delegate that has become the root
since. If the writer crashed before its upload and does not come back, this lasts:

- nothing is delegated, no directory and to no node: where nobody holds a stream,
  the work goes on through the root;
- the root goes on there, but what has to be in the log for its answer (an
  `fsync`, a request of another node when there is no backup) waits;
- a stream that lives goes on. Once it releases a directory, that record and its
  later rows wait too, and so does what the root then does in that directory.
  Answers that a backup is enough for do not wait; what has to be in the log (no
  backup, a node that leaves) does;
- a node that keeps its uploads back on a metered network uploads what an end waits
  for all the same, if it can tell by itself (`Meta::files_ends_wait_for`): the
  root, and the holder of the stream once it gave the directory back. A third node
  that sent its write to one of them can't, and there is no message for it. Its
  chunk stays there, though the node runs, until the network changes, a program
  there calls `fsync`, or the node leaves or unmounts.

A grant made just before the root learned that the end would wait is kept back
with it. It takes effect as any grant does, once it is committed: for a root with
backups when they have it, and they pass the end and the grant on in order; for a
root without any, and for its grant to itself, when the log has it. Until then its
node does nothing under it, also after a restart. What is done in the directory
goes on through the root once the root has taken the grant back, which it does by
itself for a placed or manual grant (its node never renews it) and for its own. A
sticky or designated one to another node stays, and operations there wait or fail
with `EROFS`, until the end ships or the operator takes the grant back
(`undelegate`).

`status` names the directories, the node that held them and the files with a missing
chunk (`held.waiting_ends`). The wait ends by itself when the node that wrote is
back: its row is not in the log, so it still keeps the chunk, asks S3 for it again
and uploads it. Only if that node is gone for good, `repair drop-held` of the file
ends the wait, and the end ships after it.

**Consequences**: a takeover meanwhile finds the stream live in the log and
recovers it as any other; before, it found it ended and the change missing.

One missing chunk can delay work in directories that have nothing to do with it:
those that other nodes give back while the end waits. That is the price of the
table being one row; with a row for each directory only the ended one would wait.
Nothing is lost by it, and without a missing chunk nothing waits longer than its
own rows.

**Rejected**: an end that ships at once and lists the rows that are missing.
Every rule that treats an ended stream as final (the copies given up, what a
takeover collects) would need an exception for them, and a root that died after
the end had shipped would leave them without a way back.

See: `crates/meta/src/store/held.rs` (`Place`),
`crates/meta/src/store/ended_dirs.rs`, `crates/meta/src/delegation.rs`
(`write_table_tx`), `crates/meta/tests/delegation_rows.rs`,
`Core::delegation_end_waits`.

## ADR-110: A manifest commit in doubt is asked for before anything else is committed

**Status**: decided on 2026-12-23.

**Context**: when the commit of a close or an `fsync` ended in doubt, the same
bytes were committed again under a new rid, by the same call (the holder's own
commit) or by the next one (every other `EIO`). That was meant to be harmless:
the base check refuses the duplicate, and the rebase lays the bytes over
whatever is there. But the first commit may have landed and another node may
have written over it since. Then the rebase put the old bytes over newer ones
that had been acknowledged.

**Decision**: an op that may have run is never issued again under a new rid
before its outcome is known.

- The holder's own manifest commit has a client rid, like every other op.
- A write session whose commit is in doubt keeps that commit with its rid. The
  next publication asks for that rid first, with the same op: it is told the
  outcome, or the op runs now if it never did.
- The requester's floor ([ADR-88](#adr-88-no-error-is-told-while-a-copy-of-the-write-may-still-take-effect-phase-1-core-fences-and-journaled-refusals))
  passes the rid, but lists it as pinned until the engine reports it, so the
  sequencer keeps the outcome and still answers the rid. That goes for every
  rid: a caller that gave up waiting may have missed the answer. (The holder's
  own commit in doubt that cannot be handed to the core yet, in a frozen epoch
  or with S3 away, is not done, and holds back the whole floor until it is.)

What becomes of a commit in doubt:

| What the next publication hears | The commit | What happens |
|---|---|---|
| accepted | landed | Only what was written, punched or cut since is published, over the manifest that landed, at that manifest's length. Nothing since: done. |
| a refusal (`Abandoned`, a conflict, an errno, its token lapsed) | never ran, never will | The whole session is committed under a new rid. |
| nothing: no sequencer answers, this node may not ask, or S3 lacks a chunk | unknown | `EIO`; the session and the rid stay, and the next publication asks again. |
| its outcome was trimmed | decided, nobody knows how | `EIO` once; the session as it is now becomes a conflict copy. |
| (not asked) the grant it was written under ended | unknown | The same. |

The rid is reported, and its pin ends, with the first, second, fourth and fifth
case, and when the session goes: discarded, its file deleted and closed, the
node unmounted. The pins are in memory only; a new mount has a new incarnation.

**Consequences**: a file whose commit is in doubt cannot be published until
somebody knows what became of it. While there is an open commit, a session also
records what it changes since then; without one it costs nothing more.

A pin costs the sequencer one outcome row for as long as the file stays in
doubt. A floor lists at most 256 ranges of pins. With more doubts than that
(256 files in doubt at once, with other ops between them), it waits below the
first one it cannot list, and the outcomes of all later ops of that node are
kept until enough doubts are settled: a row of about 60 bytes per op, some
200 MB an hour at 1,000 ops a second. That is growth, never a lost outcome.

**Rejected**: comparing the content published now with that of the first
commit: the same bytes written once more, after the other node's, would look
like the old ones.

See: `crates/engine/src/view/commit_doubt.rs`, its tests
`commit_doubt_tests`, and `View::finish_flush`.

## ADR-113: The copy a row may still need stays, also when nobody here can name the chunk

**Status**: decided on 2026-12-23 (chunk adoptevict). Extends ADR-94.

**Context**: A row holds the chunks it adds in this node's cache until it is in
the log (ADR-94), also a row another node forwarded or one adopted from its
backup. If the writer is gone for good, this copy may be the last one, and this
node uploads it. But a file of more than eight chunks (32 MiB by default) names
them through a list, and a row can arrive before its list. Then only the list
was held, and reading it later changed nothing: the cache could evict the
chunks before their upload. The rows were held back and `status` named the lost
chunk, but the data was gone.

**Decision**:

- A forwarded row holds the chunks its sender reported as not in S3 yet. They
  are pending rows here, so no list is needed.
- An adopted row comes without such a report. Until its list has been read, no
  copy is evicted that this process has neither read from S3 nor proven there.
  Bytes from a peer and files found at a restart are such copies.
- Once the list is read, at the start of the next upload pass, every chunk that
  the row adds becomes a pending row, in the transaction that ends the wait. What
  the version before the row names is left out: its chunks are in S3, or have
  rows of their own. That is the version this replica held just before the row,
  whatever the record says, and if its list cannot be read, no chunk is left out.
  So a restart, or other lists that take long to read, cannot lose them. The row holds its
  chunks by name then, as that of a small file does, until it is in the log, and
  everything else may go. A list that is recorded as lost ends the wait too:
  without it nobody can say what the file's chunks are.
- Until then the list's own pending row stays, also when S3 has the list. It
  stands for the chunks nobody here can name, so whoever asks the pending rows
  whether a file, or this node, has everything in S3 gets a no: an `fsync`, the
  final flush, `status.pending`. An `fsync` of the file reads the list first, and
  waits as long as S3 does not answer. A list that its writer still has to
  upload and will report is awaited, as that file's chunks are.
- A list whose object in S3 is damaged is not lost: nothing is given up by
  itself. But no wait helps either, so an `fsync` of the file fails with `EIO` at
  once, and an unmount and a leave stop at once. They and
  `status.held.unread_lists` name the file and the object, and say to keep all
  nodes' state directories. A leave names chunks that are lost before it: for
  those there is a repair.
- On a metered network that holds uploads back, the background pass does not
  read lists either, so the wait lasts until uploads go on or somebody calls
  `fsync` on the file.
- `status.held.inodes[].written_by` and the error in the log name the nodes that
  wrote a lost chunk: one that is only away may still have it.

**What it costs**: S3 is asked once for each chunk that an adopted row adds, as
before, and up to two lists are read. The requests run in parallel, next to the
uploads and within the same maximum. A restart with a large clean cache asks nothing
about it. While a list is unknown, a cache
full of unseen copies refuses a write as any full cache does: after waiting for
rows to ship, as long as they do.

**What it rests on**: a chunk that was seen in S3 is still there. GC deletes no
chunk today (ADR-95). A design that deletes them again must have an adopted
row's chunks proven anew before their copies go.

**Not covered**: an acknowledgement of a row says nothing about its chunks. A
backup or an epoch member stores the row and answers; it does not look whether
it has the chunks, and does not fetch them. So a chunk that never came here, or
was evicted before its row arrived, is lost with the writer's disk. That concerns
closes under `--write-mode back` and every close inside a continuation epoch; an
`fsync` waits for S3 in both.

Nor is there a repair for a damaged list yet. A node that has a good copy and
uploads it finds an object of that name and takes it for good, and `repair
drop-held` refuses, because nothing is recorded as lost. Until then an `fsync` of
the file fails, the node cannot leave, and each unmount of it ends with an error.
The command that asks every node is to put a good copy back, and only if there is
none to give the change up.

See: `crates/meta/src/store/ship_gate.rs` (`hold_row`, `hold_listed`),
`crates/fs-core/src/cache.rs` (`keep_unseen`), the tests `adopted_copy_tests`.

## ADR-116: A lock is given only over a current copy of the file

**Status**: decided on 2026-12-23 (chunk grantinval).

**Context**: a program that takes a lock reads what the previous holder wrote.
For that the node's replica has to be at the grant's position, and the kernel
must not have older pages of the file: a read of a cached page never asks the
daemon. Both were waited for, but

- only by the request that the grant came for. The grant was in the table
  before that, and any other process of the node took a lock under it at once;
- with a bound (the session budget, then 1 s), after which the lock was given
  all the same, with a warning at most;
- "sent" counted as "dropped", also when the kernel could not be told (the
  session is handed over, the write failed).

So a program could read old bytes under its lock, silently.

**Decision**:

- A grant is not ready when it comes in. It gives a new lock only once a request
  has seen the replica reach its position and then every kernel of the node drop
  the file's pages. Any request can do that, whoever the grant came for. An owner
  that re-asserts or downgrades a range it holds goes on.
- Only a delivered invalidation counts: every kernel's walk over the file's pages
  ran. One that is not delivered is tried again.
- A view that is added may have old pages (a mount that is handed over): no
  grant stays ready, and an invalidation that began before does not count. A
  view without a kernel cache (the control service's) is never asked.
- A blocking request waits up to 60 s in all, as long as a read may wait for a
  chunk, and then fails `ENOLCK`; a signal ends it at any time. A non-blocking
  one waits for the session budget and 1 s, then fails `EAGAIN`; not on the
  thread that serves the kernel's requests, which the kernel may need for writing
  the file's dirty pages back.
- The grant of a refused request gives no lock to anyone until it is ready. If
  another node waits for it, it goes back at once, else when one asks. A recalled
  grant is not kept longer for a request that still waits: that one notices at
  once, and asks for the next grant.
- The requests under one grant share its invalidation: one at a time for each
  file, so a file whose pages the kernel does not let go keeps one thread only.
- A delegation that ended while the replica was away is looked up again during
  the wait: its rows do not come any more.
- The invalidation for a lock waits for the requests on the file that began
  before it, and not for later ones: overlapping reads would hold it back for
  ever.
- It goes out from threads of its own, so a grant behind a slow read delays no
  other notification. A release's launder (ADR-92) would give up behind it, and
  the pages written under that lock would be refused.

**Consequences**: one invalidation for each grant, as before, and none for later
locks under it. (A new grant is one with a new id: also after a recall, or when
the owner grants anew what it could have renewed.) A second process of the node waits for it too. A lock can now
fail where it was given over old data: if the replica is behind, or a request
that began before it on the same file takes longer than 60 s.

**A holder that is away.** A sticky or designated holder keeps its delegation
while it is away, and may have changes that nobody else has. If the position of a
lock names them, the lock is refused until that node is back, or the operator
gives its changes up (`repair abandon`). The log line and
`status.locks.awaited_holders` name the node and its directories. They say only
that its changes have not come here: if this node is merely behind, an abandon
would throw away what a running node acknowledged. This needs more
than a laptop that sleeps: it vanished before the changes that it reported with
its last renewal reached the bucket (they are uploaded within a ship interval),
and then a holder of the same lock did not answer until its lock lapsed, so that
the next lock waits for whatever any node may have acknowledged. It is that one
file then. It is every file only if a takeover from the group follows, whose
floor is for the whole file system, or if it all happened just after a takeover.

**Rejected**: to wait only for what concerns the locked file, so that a holder
that is away blocks fewer locks. One lock often guards other files. If several
nodes take turns with git under an `flock` on one turn file, the last holder
changed `refs/heads/master`, and the turn file not at all. Without the rest of
the position the next holder would read the old `master` under the lock, commit on
top of it, and lose the other's commit.

**Positions that nobody can reach** any more are not waited for: the root leaves
out a delegation whose grant never came to the log (its group was given up); a
position of an older tenure that the log had reached before the takeover's marker
counts as reached, though the marker announces a tail.

The first rests on two things. A delegate acts only under a grant that is
committed (plan 46 M1.2 step 8b), in the log or in the root's group. And past the
takeover's gate the root's replica has every such grant that will ever come: the
claim read the log to its head and carried the group's tail, or was told to go on
without it. What an abandon gives up is then missing for the lock's next holder
too: it may read files without changes that the previous holder had seen, until
the delegate's rows have run again.

One gap is left. If a delegate owns the lock (the file is in its directory), and
a release from before the group was given up named such a delegation, the grant
names it still. A blocking request on that file then fails `ENOLCK` after 60 s, a
non-blocking one `EAGAIN` after about 3 s, until the log has any later delegation
(`constellation delegate` of any directory makes one). To close it, every replica
would have to keep the proof that the group was given up, and know when the tail
that may come after it has ended: too much for a case that needs an operator's
`repair abandon` first.

The wait can be a cycle: a request that the kernel's answer depends on may itself
wait for the lock's owner. It then ends with the bound. It is not recognised
earlier, as the daemon does not know whom a request in the kernel waits for.

**Rejected**: the common notification thread (above); giving the lock and
reading past the page cache (a descriptor that is open and a mapping do not ask
the daemon); waiting without a bound (the cycle); a shorter bound (a read may
wait that long in a short outage of the store, and its lock would fail for
nothing).

**The simulator does not cover this**: it has no page cache, and its clients take
their locks with `local_set`, past the check. The harness scenario
`lock-two-processes` does, with two real nodes and two lock owners on one of
them: contents read under the lock, and a grant given back that the other node
waits for.

See: `crates/meta/src/locks.rs` (`local_set_when_ready`, `confirm_ready`),
`crates/engine/src/locks.rs` (`make_ready`), `crates/engine/src/kernel_inval.rs`
(`drop_pages_for_lock`) and the tests `grant_ready_tests`.

## ADR-118: An ack for an epoch names the leases that the member sealed

**Status**: decided on 2026-12-23. Amends
[ADR-22](#adr-22-flexible-quorum-continuation-epochs-with-promises),
[ADR-51](#adr-51-a-takeover-collects-the-tenures-kept-rows-before-it-serves) and
[ADR-99](#adr-99-a-member-leaves-a-promised-epoch-only-on-an-answer).

**Context**: the proposer asks the members for their acks one after the other,
which takes up to two seconds each. An ack said which lease the member holds
and the highest lease epoch it knows of. Two orders gave a lease two holders:

- Node 1 acks with its lease shortly before the lease's end. The lease ends,
  node 2 takes it, S3 goes away for node 2 as well, and its write, which landed,
  gets no answer. Node 2 acks: it holds nothing and knows of nothing later. The
  epoch carries node 1's lease, and node 1 serves in it. S3 is back for node 2
  first, which finds itself the holder and serves too.
- Node 2 acks an epoch. Its core has not heard of that yet when a third node
  asks it to seal node 1's lease. It seals it, and the epoch carries it.

With an epoch slack of 1 or more the first one also needs a promise to run out
while the acks are collected.

**Decision**:

- A seal is of a tenure as of one body of the lease, the one that the claimant
  read (`LeaseBody`: lease epoch, configuration version, end on the holder's
  wait clock). A renewal, a re-claim, a reconfiguration and a fence make it
  greater. A write that only registers a waiter or a retired node leaves it equal,
  so equal counts as sealed. The claimant replaces exactly the body it read, so
  once S3 has a greater one, its claim can't land. A claimant seals the tenure at
  itself first, so this covers its own claim with no answer too.
- The ack names the holders among the members whose lease this node sealed, with
  the last body of each. The holder's claim names the body it has in S3, as
  confirmed.
- A node in an epoch that may carry a tenure does not seal it (`EpochOpen`), and
  the store decides that, in the transaction that writes the seal: the engine
  joins the epoch outside the core. The join closes the gate, writes the row and
  then reads the seals, so one of the two sees the other. A closed gate without
  a row is a join under way and refuses as well. Except for a claimant that had
  the hold of the epoch and closed it.
- A node that can't read its seals acks nothing and proposes nothing.
- A seal ends once this node has seen a renewal or a re-claim of the tenure in
  S3, that is, a greater body with another end: the claim it was made for came
  too late, the tenure goes on, and an epoch may carry it. Before, a holder that
  was asked just before it took its lease back refused the rows of the next
  epoch's hold for good. In an epoch of two nobody else could acknowledge them,
  so it never closed, and nobody could take over.
  - The read that shows the greater body may be old: no body comes back, so the
    one that the claim replaces is gone for good.
  - Another backup set, a mark or a waiter ends no seal. They leave the renewal
    key, and a claimant whose claim lost to one goes on with the answers that it
    has for that key.
  - A seal for a claim after a fence never ends: the version of the fence is above
    that of every body of the tenure that it ended. The same holds for the seal of an
    older tenure whose tail the lease names: each claim adds one to the version.
  - A claimant raises the seal that it has itself to the body that it claims.

**Consequences**: no request to S3 and no message more.

**Open**: the second order is closed. The first one, and a seal from before the
ack whose claim may still land, need a rule for what the epoch does then. A
member that has not yet seen the greater body still refuses the rows.

**Rejected**: a second check where the holder takes the hold (it can't know
what another node sealed; by its clock alone it would refuse an activation that
comes a little late, and nobody could write in that epoch).

See: `crates/types/src/lease.rs`, `crates/meta/src/store/backup.rs`
(`seal_tenure`), `crates/meta/src/store/misc.rs` (`joined_may_carry`),
`crates/engine/src/epoch.rs` (`my_ack`).

## ADR-122: A lost lock message is said again by whoever knows that it was lost

**Status**: decided on 2026-12-24 (chunk recallrepeat).

**Context**: an owner recalled a lock grant once. When the link broke for a
fraction of a second, the recall, the answer that brought the grant, or the
release could be lost, and nobody said it again. The next node got the lock only
when the owner had outwaited the grant: lock TTL plus margin, up to 19 s for a
break of 200 to 500 ms.

**Decision**:

- The holder's answer to a recall (`LockRecalled`) says whether the holder can
  deal with it: it has the grant, or releases it now. If it can't, or the recall
  did not arrive, the owner recalls again after a request's limit
  (`forward_timeout_ms`), then after twice that, and so on while the grant
  lasts. A grant that its holder has is recalled once.
- A holder that is recalled a second time for a grant that never came releases
  it, although an operation still waits for the lock. The wait before the second
  recall only keeps an answer in flight from being thrown away. What makes the
  release safe is the refusal: under the table's lock, the holder checks that it
  has no grant and records that the id, lower ids of the same minter and answers
  to every request sent so far are refused. It is recorded before the release
  goes out and kept for two lock TTLs and a margin. The operation asks again.
- The owner may answer a request that is older than such a release with a new
  grant. The holder refuses that answer too, and says so: the grant is released
  with its first recall. Left to a second recall, it was released only after the
  operation's next request, so the answer to that request was refused as well,
  and so on, with the link up all the while: one file's lock went round like
  that for 14 s.
- Only an id that is newer than one *this process* released on the file, from
  the same minter, is released like that. A restarted node can't tell what the
  process before it did under a grant, and the ids of two owners have no order.
- A release goes one way, so only its sender can learn that it was lost. It
  sends it again at the same pace, until the owner has outwaited the grant. The
  position is worked out anew each time, and nothing is sent while a change made
  under the grant waits for its replay. An owner that heard it before takes only
  the position from it, and recalls a newer grant of that node, if there is one.

**Consequences**: nothing more is sent for a recall that arrives and finds its
grant. After a break, a grant is recalled again about five times at most with the
default lock TTL. `lock_recalls_sent_again` and `lock_releases_sent_again` count
the repeats.

**Open**: still outwaited is the first grant of a file on a node, if its answer
is lost: there is no earlier release that proves the id new. So is one whose
owner changed in between, and one lost by a node that restarted.

**Rejected**: recalling again when the link comes back. Only the sender of a
release may have seen the break, and a request can run out of time over a link
that never went down.

## ADR-130: A record that is not found is no proof that the node left

**Status**: decided on 2026-12-24 (chunk ghostleft).

**Context**: a running node reads its own registry record every 5 s, because
another node may have retired it (`leave --node-id`): it must stop writing then,
or two histories would grow. A record that was not found counted as retired as
well, for an operator who deletes it by hand. The node marked its store with
`left=1`, which nothing takes back.

But a store answers 404 for much more: the bucket is missing or being restored,
the endpoint is a different one, a proxy has no such page. One such answer made a
healthy node give up its state directory for good, with every change that S3 did
not have yet, and every node of the cluster at the same time. The question how a
leave ended took a 404 for "retired" too, and so did a leave itself.

**Decision**:

- Only a record that says `retired` marks a store with `left=1`.
- A record that is not found, while a listing of the registry made in the same
  round (or, for a leave, after the read) succeeded, shows another node's record
  and has no object for this node, was removed. The node stops writing, as
  before, but its store is not marked. It does not start writing again by itself:
  it is mounted again once the record is back.
- A record that another claim made (`claim`, a random value written with the
  record and noted in the state directory by a mount) is not the node's, whatever
  it says: node ids are small numbers, and another file system's bucket has the
  same ones. The node stops as above, and a leave neither writes over such a
  record nor takes it for its own.
- Everything else proves nothing: an empty listing, one that failed, one that has
  the object after all. The node goes on, warns once, and asks again in the next
  round. A leave stays unsettled, with the node's writes held back, and so does
  one that finds the record removed: it says that nothing tells how it ended, and
  that the state directory must be kept.

**Consequences**: an operator removes a node with `leave --node-id`, which writes
`retired`; the node stops within one round, also when the listing fails. A record
deleted by hand still stops it if any other node is registered. The only node of
a file system whose record was deleted goes on until its next mount, which
refuses a missing record. The registry no longer reserves its number meanwhile: a
new directory claims the same one. What keeps the two apart is the mount record
(`mounts/<id>.json`, [ADR-93](#adr-93-a-mounts-incarnation-and-ino-range-come-from-the-registry-q-incarnation-reuse)),
which shows that another directory mounted as that node: the new directory is
refused. The old node stops when it reads the new claim. If the mount record was
deleted too, nothing keeps the new directory out, and only that stop is left.

**Rejected**: asking several times before a 404 counts. A missing bucket gives the
same answer for hours.

## ADR-132: A root that a peer could back takes no sticky grant of its own

**Status**: accepted on 2026-12-25 (chunk rootsticky), with the cost under
"Consequences". Amends
[ADR-55](#adr-55-a-root-with-peers-and-no-group-writes-the-subtrees-it-dominates-under-its-own-sticky-grant).

**Context**: ADR-55 is about a root whose peers are too far away to back it. Its
condition was wider: no backup is listed at this moment. That is also so for the
few seconds between a backup's removal and its return. The placement runs every
3 s, so a busy root could take a grant in such a gap, and nothing took it back
when the backup was listed again. The root then confirmed its programs' changes
in that subtree on its own disk alone, for as long as it stayed busy there, with
a healthy backup beside it and `status` saying `backup`. If the root died, the
changes it had confirmed last were missing until it came back.

**Decision**:

- The root takes a grant of its own only if no peer can be its backup: its
  configuration selects none (`CONSTELLATION_BACKUPS=0`, an RTT budget of 0, no
  P2P), or every peer it knows of has measured beyond the budget that decides on
  backups (`CONSTELLATION_BACKUP_RTT_BUDGET_MS`) for a whole far dwell (30 s). A
  peer that is linked has to measure so now, one that is down when it was last
  heard. A peer that was not measured so, or that no complete registry read speaks
  for, counts as near. In a gap between two backups the root's changes wait for the
  bucket.
- A peer that is down keeps its verdict. That is safe because it can't become a
  backup while it is down: it has to be linked and within the budget first, and
  the next rule covers that. When it comes back it is measured anew.
- A peer can come near while the root holds such a grant. In the event in which
  the root brings up a backup, before it lists it, the stream is marked. From then
  on its changes are confirmed only once they are in the bucket, a retry of an
  earlier change too, and the holder releases the grant (reason `backup`) and
  tries again when a release runs out of time. After that a change waits for the
  backup, as anywhere else.
- The mark is never taken back. It isn't derived from the state of the backup,
  because that can be forgotten while the backup may still be listed: the lease
  runs out with the change under way, the candidate times out, a continuation
  epoch opens, another node takes the lease. The mark is on the disk before the
  lease lists a backup, so a restarted holder finds it, also when another node is
  the root by then. A mark that can't be read counts as set; one that can't be
  written keeps the backup from being listed.
- So a listed backup never lacks a change that was confirmed on the root's disk.
  All of those were journaled before the mark, and a backup is listed only once
  it holds the journal up to a later point. The fast path journals outside the
  core: it reads the rule again after its commit, before it answers. If the rule
  is still the old one there, the change was journaled before the mark.
- `status` names each stream whose holder confirms changes on its own disk only.

**Consequences**: the changes of a root whose near backup is switched off wait for
the bucket until it is back or has left, and so do those of a new root whose far
peer was down before it could measure it, and those within 30 s of a far peer's
return. A root whose peers are all beyond the budget confirms on its own disk as
before (ADR-55), also between the budget (5 ms) and the threshold for another
node's sticky grant (20 ms). An existing grant isn't given up when a peer
becomes unlinked or unmeasured, only when a backup comes into play.

Measured on two nodes near each other, S3 at 50 ms: the backup stopped for some
seconds and back, then the root cut off and killed 0.4 s later. Before, the new
root lacked about 2,500 to 3,600 confirmed directories in three runs of three;
after, none in three.

The accepted cost, on the same nodes: nothing measurable while the backup is
there. While it is away without having left, each change on the root waits for
the bucket: a new directory takes 53 ms instead of 0.08 ms, 8 writers make 18
small files per second instead of 49, and a checkout of 100 files takes 17.3 s
instead of 13.7 s. When the backup returns, one change takes about 0.5 s.

In the simulator, 100 seeds per row: the root of a busy group has short breaks to
its peers, is then cut off from them and the bucket, and dies for good 0.4 s
later. "Lost": a change confirmed while a backup was listed is in no log and on no
living node. The other failing seeds wait without end.

| Cut at | Changes per client | Before: failing | of these lost | After: failing |
|---|---|---|---|---|
| 6.5 s | 60 | 74 | 0 | 0 |
| 8.6 s | 60 | 83 | 30 | 0 |
| 8.6 s | 150 | 87 | 25 | 0 |
| 9.6 s | 60 | 81 | 25 | 0 |
| 9.6 s | 150 | 88 | 34 | 0 |

**Rejected**: answering by the backup's rule under the grant. It would be a second
way to confirm a stream's rows, for the seconds until the release. Refusing the
grant for every peer below 20 ms: one between 5 and 20 ms never becomes a backup,
so its root would wait for the bucket for good and gain nothing by it.

## ADR-133: A holder whose backup was sealed goes on once the root confirms it

**Status**: decided on 2026-12-24.

**Context**: a member that sealed its copy of a stream takes no further row. The
holder heard "sealed" and stopped for good, since the root was draining the
stream and would end it. That is so for a placed grant: a stopped one is not
renewed, and the root reclaims it. A sticky or designated stream never lapses.
A root that takes over asks the root before it for its copy, which seals it, and
then goes on with the stream. If the holder had picked that very node as its
backup, it stopped, nobody ended the stream, and its directories took no write
from any node. But the holder can't just go on: whoever asked the backup for its
copy may be ending the stream, for an operator who abandons it, and "sealed"
does not say which.

**Decision**, for sticky and designated streams:

- On "sealed" the holder drops that node as its backup, never picks it again for
  this generation, and is *held*: it runs nothing more. What arrives waits, and so
  does what waited for the log or the root.
- It asks the root at once. The hold ends with the grant of a renewal that was
  sent after "sealed", also if the answer is later than the request timeout. The
  answer to an earlier renewal does not count.
- The grant must come from a node that was the root when it answered. A deposed
  one that does not know it yet may still grant, while its successor abandons the
  stream. So the lease must name that node, at the same epoch, before the renewal
  goes out and in a read sent after the answer came (`deleg_root_vouched`).
- A refusal that ends the generation stops the holder, as before. A root refuses
  so while an abandon of the stream waits. Any other refusal and a lost answer leave
  the stream held, and the holder asks again.
- This also holds for a stream that the holder granted itself as a root. It may
  have been deposed since. If it is still the root, it asks itself, and its own
  lease has to be read and named like any other root's.
- If nobody holds the lease, the holder takes it: only a root can confirm the
  stream. Reads of the lease that don't get a held stream further back off, up to 2 s.
- Then the holder picks another backup, or has none. The group record follows by
  the rules for any change of the group.
- A release goes through while the stream is held: the waiting operations have
  not run, and go to the root with it.

A placed grant stops as before. `status` shows both:
`status.delegation.sticky.streams[].awaits_root` and `.sealed_backups`, and the
counters `backups_sealed`, `seal_holds_lifted` and `sealed_backups_replaced`.

**Consequences**: a renewal and a read of the lease for each sealed backup.
Without the store the lease can't be read, so a held stream stays held until S3
is back, and in a continuation epoch.

**Limits**, as before this change:

- A holder that is cut off and has not heard "sealed" goes on answering its own
  clients from its disk, also after a forced abandon.
- An abandon that is given up after the root refused the holder a renewal has
  stopped a holder that is alive. It stays stopped until the stream is released at
  the root's request or abandoned.

**Rejected**:

- The root ends the stream when it finds the holder stopped: that is a recall of
  every directory of the stream, for a backup that was only asked for its copy.
- The holder goes on at once: an abandoned stream would answer clients for rows
  that the log never gets.
- A usable root as the only condition: it may be deposed for
  `backup_takeover_ms` before it stops granting.

## ADR-138: A takeover puts no grant, end or leave into the log a second time

**Problem**: a root that holds a change back (its chunk is not uploaded) ships
later rows ahead of it. Which ones, only the session of each node knew: after a
restart a node knew the root's position in the log and nothing above it. When
such a node took over with a copy of the root's rows, it put the rows shipped
ahead into the log again. An operation of a client is recognised by its outcome.
A grant, a release, an end or a leave has none, so it took effect again, after
whatever had followed it: a folder went back from its present holder to an
earlier one, or was released under its holder, and the confirmed changes that
only the present holder had could be lost.

**Decision**: the store of each node keeps, in the transaction that applies or
ships a segment, which rows of an epoch the log has above the epoch's position
(`member_ahead:{epoch}:{first}` -> `last`). The rows go again once the position
passes them; what is left of an epoch that is over stays. A metadata commit
carries them. A takeover re-ships no row that is in the log by the session, by
the position, or by these ranges, nor a row without an outcome that the log
named as a re-ship (`TailOf`) or that lies at or below what the log has of its
delegate's stream. If the ranges cannot be read, the takeover fails
and is tried again: unreadable is never "not in the log".

A node that keeps a copy of a row that shipped ahead drops it, also once the
row's outcome is trimmed. The number alone is not enough for that: a holder that
lost the end of its journal gives numbers out again. So the store also keeps the
hash of each row that shipped ahead (`member_ahead_row:{epoch}:{seq}:{hash}`),
until the epoch's position passes it. The node that ships a segment takes the
hashes from the segment, so they do not depend on what its journal still has.
Only this node's copies are asked against them: a takeover does not read them,
and a commit does not carry them. The copy goes if the log has its records under
its numbers. One that a node made from the answer to its own request can lack
the outcome, an inbox position or an access time; what it has decides. A copy
that cannot be shown to be the same row stays, and so does any at a node that
loaded a commit from after the row. The hashes of an epoch that ended above its
position stay for good.

With 1 million rows ahead of a held one, a commit carries what it did before;
the store is 289 instead of 209 MB; and when the position passes all of them at
once, that one transaction holds the writer lock for 1.2 s and takes up to 200
MB more memory (0.12 s for 100,000 rows).

A store that was loaded from a commit without these facts does not know what
came before: `status` says so, and a takeover warns.

A deposed holder that finds a segment of its own in the log after its rows were
taken back (one with a `DropHeld`, ADR-59) applies it like another node's: the
rows are in the log, so they are in effect there and are known. A row of it that
the node's journal still has (of its own stream, or journaled without a lease)
was never taken back: it retires, as shipped, and is not applied again.

A power loss could take a drop from its node after others had heard of it. The node
then gave the numbers in its journal to new changes. Whoever hears of a drop retires
the numbers that it names for good, so a backup kept an empty row for such a change,
confirmed it, and lacked it at its takeover. So the transaction that journals a drop is
synced, and nobody can read it before: neither the stream, a backup, an upload nor the
answer to the operator has a drop that is not on the disk of the node that decided it,
the holder of the lease or of a stream. The upload of a segment with a drop is preceded
by one more sync, for what was journaled behind the drop. This rests on a disk that
keeps what it has synced. A sync that fails is a store fault (ADR-65): the node stops,
and nobody has heard of the drop. Whether it is on the disk is not known then; if it is,
it goes out after the next start. The node's other changes wait for the sync of a drop,
as long as it takes. Changes and segments without a drop are not synced more than before.

A new holder never uploads the drop of the one before it. If the log does not have the
drop, the held write goes on with the new holder, unless that one had heard of the
decided drop: then it has taken the write back, as the operator asked, and the log has
neither.

A row that the node's own journal still has is not journaled a second time: it
stays, or moves to its place in the order of the tails if a row has to go ahead
of it or if the members know it only by its name.

A tenure carries a tail over once: the transaction that does it notes the tenure,
the epochs and how far each tail goes (`tails_carried`). The same tails again in the
same tenure are left out, with a warning and a count in `status`
(`reship.tails_read_again`), and the gate goes on as after a restart without a tail;
other tails keep it shut. A crash before that transaction leaves no note, so the
tail is carried over then.

Every node applies the log as it is: a second copy that gets there all the same
is not dropped, because a reader that skips a row the others apply diverges from
them. It is told in the node's log with its epoch and number and counted in
`status` (`held.control_rows_again`), and it stops a test build.

**Rejected**: an identity in each such record, or making each of them harmless
when said twice (a grant and a release are only wrong because of what followed);
a check in the fold (the log would mean something else to each version of it).

## ADR-140: A change the log does not have is kept on the node that had it

**Status**: decided on 2026-12-25 (chunk asidecut).

**Context**: a node that holds another copy of a change (a backup's tail, a
member copy) removes it when a claim leaves it out, when the holder says it has
shipped its number, or when a later epoch moves on. If the log does not have the
change, that was its end, without a word, although a program may have been told
it succeeded: a holder that lost the end of its journal answers again under the
same numbers, and a backup whose copy was short takes over.

**Decision**: every removal of a stored row is judged against the log. A row
with a change that the log does not have moves to a list in the node's store,
its *kept changes*, in the same transaction. A row the holder says it shipped,
and that this node has not read in the log yet, is only marked: every reader of
the copy passes over it, and it is removed once the node has read that far. No
row is written a second time; `status.kept_aside` shows how many rows wait and
the space they take. Nothing applies the list
by itself. `status.kept_aside` shows the count, the size and the number still
waiting, `constellation kept-aside` lists the entries and exports a file's
content. An entry goes only when this node's own table says that the
log has its request as done, which can be wrong after reused numbers. It is no
proof that every node has the change: see the known faults in
[ADR-144](#adr-144-a-backup-answers-only-for-what-this-bring-up-sent-it).

The list has no limit: one would delete again. A warning is logged once it
passes 1 GiB (or a tenth of the free space, if that is less), and a store that
stops on a full disk names it.

An entry refers to content by its chunks and holds no file data. **Before chunk
deletion in the bucket is turned on, the list must count as a root**; a chunk not
yet uploaded is never evicted locally.

Another node's committed change that no claim carried, and that this node holds
only as a streamed entry, is put on the same list when the replay drain takes it
out of the queue: it is not run (nothing says that nothing newer was made), and
no refusal is logged for its request, so a node that still has the change can
ship it. The entry holds names and records, not file data. The bytes are in the
bucket only if their writer uploaded them; `kept-aside` says for each entry
whether they are there. Nothing deletes chunks today (ADR-95), so none is held.
A live delegate's row can pass through the list: it ends when the delegate's
row is appended. A change that did ship can stay listed, when the log brings its
outcome and its requester's floor before the drain next looks; nothing is lost
by that, and the entry does not end by itself.

**Consequences**: the list also holds changes that no program was told of. A
node's state directory must be kept while it holds any: every place that
deletes one (the CSI plugin, `fs export`, a replica no node claimed) counts
them as content of the store, and `--force` or the forced-delete annotation
remain the operator's own decision. They do not hold up an unmount or a leave.
An operator removes entries by their ids with `kept-aside --settled`, once the command
has each in full in a file outside constellation
([ADR-152](#adr-152-a-late-delete-or-rename-is-kept-aside-not-run)). A node that has left runs no daemon, so its list
cannot be read until a later version; keep its folder. This does not stop a
change being lost from the log: it keeps it on the node it was on. Changes of a
node's own that its power loss destroyed are not covered, nor is a node that
never held a copy.

This is not `status.held.set_aside`, which lists replayed operations that
were refused.

**Open**: a change that was answered and is then refused on replay, and for
which no conflict copy is made (a rename, an exchange, an xattr change), took
no effect and is only logged. The list does not cover it: it is kept once
ADR-105 keeps refused changes as records. The sim counts and prints these;
with ADR-105 they become failures. Likewise open: a row under a number a
`DropHeld` retired, given out again with another change, is listed where it
gives way to the retired one, and not where it goes any other way.
Likewise a change that names no request: it can only be compared by its
number, or with a re-send of the same transaction. A row left out by a claim,
or of an older tenure's tail, that the log carries in the ordinary way before
this node has read it can then stay listed although nothing was lost. The sim
runs have shown no such row.

**Rejected**: replaying the entries (a later change could hit something else);
a size limit.

## ADR-144: A backup answers only for what this bring-up sent it

**Status**: decided on 2026-12-27.

**Context**: a holder can lose the end of its journal in a power cut, take its
own lease again in the same epoch and give the same numbers to other changes.
Its backup answered with everything it had stored, so the new changes were
never sent to it and were confirmed at once.

**Decision**: an append under another candidacy than the last one (also the
first after a restart of the backup) begins a new bring-up. The backup's answer
reaches only as far as this bring-up's rows do, in order, or the log does. A
new row over a stored row of another change means that the holder lost
everything from there on: all stored rows from that number on are removed, and
those the log does not have are kept aside
([ADR-140](#adr-140-a-change-the-log-does-not-have-is-kept-on-the-node-that-had-it)).
A stored hole does not cover a new row. What the backup holds still counts for
a claim as before, up to what the log says: if a segment has another change under any
number of a stored one, the rows stored from there on are kept aside too. (The log can be
first to tell when the way between the two nodes is cut.) A number that the log lacks,
that `drop-held` retired or that a hole covers says nothing of the rows above it.
The holder's word that it shipped a number may come before the log is read here. It hides
rows only if nothing is stored above them that this bring-up did not send, or once the
row after them comes, which takes the place of whatever is old above.

**Consequences**: after a restart of the holder or of the backup the holder
sends its journal that is not uploaded once more, and confirmations that rest
on this backup wait until it has arrived; a backup that does not get there
within the acknowledgement timeout is dropped as before.
Six tests changed with this rule
(`a_gap_between_stored_rows_is_asked_for`,
`a_late_append_after_a_restart_leaves_no_gap_in_the_store`,
`a_restarted_backup_answers_for_its_tail_once_the_log_reaches_it`,
`a_stored_gap_is_not_counted_and_the_rows_above_it_are_kept`,
`a_waiting_row_is_stored_when_its_gap_closes`,
`a_waiting_span_that_shipped_in_part_is_stored`): the answer now reaches the old
value once the rows are sent again, except in the last of the six: there the
answer is the same, and the stored hole begins at 6 instead of 4 (rows 4 and 5
are in the log). A seventh,
`a_stale_dismissal_never_wipes_a_readded_backups_tail`, expected an answer to a
late append of the bring-up before; rule 1 drops it.
**What this rests on**: a number that the log has is not given again. A
restarted holder takes its own lease again only after it has read the log up to
the first segment number that has none, and a segment of its own with rows its
journal lacks stops that (`own_journal_rows`): no lease, no new change. This
takes for granted that the node's store comes back as a prefix of what was
written to it, and that no segment above the node's cursor has been removed
(ADR-95: no production build deletes log segments). A segment that carries a
`DropHeld` record is applied like another node's when the journal does not hold it
(`own_drop_segment`), and doesn't stop the node. Its numbers are not given again
because the node has them on its disk before it uploads it
([ADR-138](#adr-138-a-takeover-puts-no-grant-end-or-leave-into-the-log-a-second-time)). An
epoch hold restored at a start reads nothing from S3 first; nothing is uploaded
during an epoch. Without this premise a backup would count its rows up to what
the log has and confirm a new change under such a number without holding it.

**Known**: a backup remembers only the one bring-up before the current one, and
forgets it when its role begins anew. An older append that arrives that late is
taken for a new bring-up; the live one is then not answered, and confirmations
that rest on this backup stop until the holder's acknowledgement timeout drops
it.

`status.kept_aside.numbers_given_again` counts the findings; it stays 0 unless
a holder loses power. A delegate's own stream is not covered, nor are copies
taken from the pre-S3 stream. Not covered yet, each on top of a power loss and an append
that did not arrive: a backup that reads a checkpoint instead of the segment; one that stops between
applying the segment and trimming its tail; a claimant that has read the log and fetches
such a tail from a node that has not; and a stored row without a request (a grant, for
example) under the number, which cannot be told from the new one; and
a backup that hides the old row for the holder's next one and then fails to store that.

**Known faults that this decision does not cure**: all need a holder that lost the end
of its journal in a power cut and used the same numbers again in the same epoch. All are
older than this decision. All but the third were seen on
a mount.

1. A confirmed write can be lost. The node whose program made one of the lost changes goes
   on showing it, for example a new file that no other node has. An append and `fsync` on
   that file succeeds, but the data does not reach the nodes that are running. The file
   disappears, or stays on that node only, when the node takes the lease over; `status`
   then counts the change as superseded, not as lost. After that node had taken over and
   published, a node that started from the bucket showed the file with the data, and the
   ones already running did not. A change made on a third node, neither holder nor backup,
   may stay in that node's view even after another node has taken over (by reading,
   untested).
2. New confirmed changes can be missing on one node. A node that had received the old
   changes by the pre-S3 stream takes the log's new changes under the same numbers for
   those it already has, and skips them. It never shows them, also not after a restart or
   after it has taken the lease over itself, and says nothing.
3. A new confirmed change can be lost at a takeover (found by reading, not seen in a run).
   The holder's backup can have the old change in its backup copy and the new one from the
   stream. If it then takes the lease over, the old one can win, and the new one is lost
   without a message.
4. A change that the log never had can be marked as done. A node that had received the old
   change by the pre-S3 stream takes the log's new change under that number for its proof.
   When it applies the next claim, it can note the old change's request as done in the log.
   The change then leaves the kept changes without a message, or never gets there, and a
   program that asks again is told that it succeeded (the first was seen on a mount, the
   others in tests). A metadata commit carries the mark to nodes that start from it (by
   reading).
5. A power cut during an S3 outage can also lose an answered change when another node takes
   the lease over afterwards. In an outage the answer goes out once one member's store has
   the change. The members have it from the stream only, not as a backup's row; the node
   that takes over drops it for the new one under the same number, or never had it. The
   kept changes don't name it, nor does `status`. An `fsync` on a node that is not
   the holder doesn't protect against this: it doesn't force the holder's journal to disk
   (files lost after such an `fsync` were seen on this version and on the one before).

In the runs with the first two: after that node had taken over and published, a node
that started from the bucket showed the extra files too, lacked two files that a lost
rename and a lost removal had left on the nodes already running, and had their new
changes. An empty data folder did not cure it. Before that node had published, a new
node was right.

The version before this decision left the nodes different in the same way in the same
kind of run, and named none of the changes. In one of those runs a file whose `fsync`
had been answered before the power cut was afterwards on one node only. From the same
stores this version keeps that change aside on that node and names it, in the log and in
`status` (two replays; the version before named nothing in one). It does not put the
file back: the other nodes, and new ones, never show it. The copy kept aside is in that
node's data folder: emptying it loses the change.

After a takeover a set-aside change can leave the list although other nodes couldn't
carry it out, without a message; the list isn't a complete inventory of what was lost.
After a power cut, compare the files with a backup. In a run the new
holder sent an old rename of its own whose folder was among the lost changes: the log
shows the request as done, but only that node has the new name. The version before sends
the same rename and lists nothing.

**Rejected**: refusing the holder (it would stand still).

## ADR-145: A commit is checked against the log, not against a node

**Status**: decided on 2026-12-29.

**Context**: `fsck` compares a metadata commit with the replica of the node it
runs on. A node whose view is wrong publishes a commit that is just as wrong,
and finds it right. Other nodes and snapshots start from that commit.

**Decision**: `fsck --from-log` takes nothing from a node or from a commit. It
replays the log from segment 1 up to the position that the commit names into an
empty store in a folder of its own, by the same step as every node that starts
from the log, and compares the result with the commit's tree, entry by entry.

- It only reads: the store it gets refuses every PUT, copy and DELETE. It takes
  no lease, registers no node and does not talk to a daemon, so it can run while
  nodes work. Commits and segments are never replaced, so what it reads stays.
- "Different" and "can't be checked" are separate results. If a segment is
  missing or can't be read, nothing is said about the part before it.
- Times are a result of their own. The times of the top folder are not compared
  if nothing else of it differs: a store gives it the time at which it was made,
  and the log does not have that.
- Changes to files that the log never had are listed and don't change the
  result: every node skips them in the same way.
- Whether the parts of the commit fit each other is a result of its own: a wrong
  number of links can be the log's by chance, and then nothing differs.
- The commit's log facts (answered requests, floors, delegations) are not
  compared yet, and the output says so.

**Consequences**: a check reads the whole history, one GET for each segment, and
the commit's tree, about three GETs for every 100 files. It needs local space for
the metadata, about 0.8 GB for a million files. The comparison keeps no list of
files or of differences. Memory still grows a little with the number of files;
what holds it was not looked into: at most 176 MB with 100,000 files, 775 MB with
a million and 986 MB with three million. These numbers are from a bucket in a
local folder. Against real S3 a check takes longer, because the tree is read one
request after another; that was not measured. It shows that a commit is wrong, not why, and
repairs nothing.

**Rejected**: starting from an older commit (it can be wrong too); comparing with
another node's replica (it can have started from the wrong commit); building the
whole tree again and comparing hashes (it holds everything in memory and names no
files).

## ADR-150: The writer of a dropped change keeps it as a copy, and never runs it again

**Problem**: `repair drop-held` (ADR-59) gives up a held change whose content the
dropper cannot find, and makes a conflict copy with zeros where it is missing. The
writer may only be away and still have all of it. When it came back, the log told
it that the change was dropped, and its store forgot the change, and with it the
only name of the content. A writer that was the holder before keeps its confirmed
changes for its successor and not in its replay queue; one whose change was
streamed back, or that has a stream of its own, holds it there. All of these forgot
it silently. And between the drop and the refusal that follows it in the log, a
writer that had the change in its queue could run it at the next holder, over what
the file had by then.

**Decision**: each node keeps, in the transaction that applies the drop, which
changes it took back (`dropped_rid/{rid}`: the drops that name it; `dropped_at/`: the
file and the chunks that a drop gave up) and, for itself, whether the entry below was
made (`dropped_kept/{rid}`). A metadata commit carries the first two. A content write of this node's own that names
such a chunk goes into the replay queue as refused, from wherever it was held. It
never runs again. Once the log refused its request id, the drain makes the usual
conflict copy. If the log has the change after all, the entry goes. Other changes
that the drop rolled back are the dropper's to run again.

The mark is in the same transaction as the entry, so one change makes one copy, on
however many of these paths it is found, also after a restart. A power loss can take
the writer's store back to before the drop, after its copy reached the log. Then it
makes a second, identical copy. That is accepted: nothing is lost by it, and conflict
copies of other changes do the same.

A copy with missing parts, the writer's or the dropper's, has a name that ends in
`.incomplete`, and `status` lists it. The missing chunks are looked for until the
copy is made; while S3 does not answer, it is not made. After that it stays as
it is, also if a chunk turns up. The node that made it keeps the manifest as it was
written and the names of the missing chunks. Only deleting the copy ends that: the
row goes at the node's next start, or when it makes another incomplete copy. Nothing
completes a copy, and taking its content elsewhere changes nothing. The row takes a
few hundred bytes, and 32 for each chunk that was missing or not uploaded yet (8 KiB
for 256 chunks). `status` lists the copy as long as the row can be of use
(`held.copies_with_zeros`).

The dropper has the drop on its own disk before anybody hears of it (ADR-138). That rests
on a disk that keeps what it has synced.

**Rejected**: a queue entry that can still run until the refusal is in the log (the
file may have other content by then); a wait in the dropper for the writer (it may
never come back; the command already asks the operator to name it as gone).

## ADR-152: A late delete or rename is kept aside, not run

**Status**: decided on 2026-12-29. Replaced by ADR-105 once a change carries what it
acted on.

**Context**: a node that holds the lease alone answers its programs from its own disk.
If it dies before the upload, another node takes over without those changes. When the
first node comes back, it sent each of them to the new holder, or ran it itself once
it had the lease again. A delete or a rename says a name and not which file: a file
that the new holder had made under that name was deleted or replaced, on every node,
and nobody was told. This needs no outage: a node that dies right after the answer is
enough.

**Decision**: a queued change that could take away or replace something newer runs only
on the node whose queue has it, only while that node has the lease or the hold itself
(or the delegation, see below), and only if no other node can have had either since the
change was made. Otherwise the node has the request refused for good in the log, so
that no copy of it runs anywhere, and keeps it aside with its paths and what is left to
do by hand.

- These changes are: delete, rmdir, rename, exchange, truncate, a file published over a
  name, a commit that states no content it was based on, and a delete, a hold or a
  release of a snapshot, which is known by path and name only. A create, mkdir, symlink,
  mknod or link is one of them only where nothing but its log record is left (a
  given-up group's copy, or a change that this node took over from a copy and could not
  ship before it lost the lease again, also one of its own programs): as a request it is refused if the name is taken, as a record
  it would replace what has the name.
- Where it can't be read whether a change is late, it waits. It is neither run nor
  refused.
- The two with content are not kept aside. They run as if they replaced nothing, and
  become a conflict copy if there is something.
- To another node such a change goes only as the question what became of it. That runs
  nothing, whatever that node knows of the lease.
- What can't be told counts as late: a change that another node had accepted, one from a
  group's copy, and one of a delegated directory whose delegation has ended.
- In a directory that is delegated to this node, a change made there runs while that
  delegation lasts, whoever has the lease: nobody else changes these names. A node that
  takes the lease itself runs them before it ends its own delegations.
  A change that is taken from the queue may have been sent to the root before. So the
  node first asks the root what became of it, also for a change that must not be sent.
  The question runs nothing, refuses nothing and leaves a copy that waits at the root
  alone, and the root doesn't take the delegation back for it. Only when the root answers that nobody carried it out does the
  change run here. A copy of it that reaches the root or its inbox later changes
  nothing: while the delegation lasts the root runs nothing in it, and when the node gives
  it back it ends only behind the row of the change, which carries the request's number.
  When it ends without the node (a placed one by its time, a sticky one by `repair
  abandon`), a late copy can run at the root first. Then the number alone keeps the
  change from being made twice.
  A copy that reaches the root before the change has run makes it take a placed
  delegation back. Either that copy is carried out, once, or the change is late, as any
  change of a delegation that has ended. After `repair drop-held` that is a size change
  of the damaged file. It is a delete, a rename or an exchange only if that did not
  apply again as before without the dropped write. What writes content becomes a
  conflict copy instead.
- A node keeps since which epoch nobody else has had the lease, and counts each time the
  hold of a continuation epoch leaves it or comes to it, because that does not change
  the number of the epoch.
- A change that its program still waits for is not affected. It was not answered.
- Rows that a claim ships again from a backup's copy are not affected. A holder in
  between says in the log that it carried nothing, and that ends the copy.

**Consequences**: a node that was alone all the time runs everything as before. After a
takeover by another node, these changes no longer finish by themselves, even where
nobody has touched the name. A program that saves by writing a temporary file and
renaming it leaves the new content under the temporary name.

While a node keeps one, `export` is refused without `--force` and the Kubernetes plugin
keeps the node's pod and folder. So `kept-aside --settled ID... --to FILE` removes the
ones that an operator has dealt with, of these and of the
[kept changes](#adr-140-a-change-the-log-does-not-have-is-kept-on-the-node-that-had-it).
The file is written first, in full, and is synced and read back. The removal compares
the stored bytes with what was saved, so a change that came to the list meanwhile, or
that the log has said something about, stays. There is no form for all of them, and no
way around content that can't be read. In a pod no file lasts, and the removal of the
last kept change is what lets the plugin delete the pod: there the archive goes to
standard output, and a second call removes the changes for the checksum of what arrived.

**Rejected**: comparing the name with what the change meant (a new form of the stored
rows and of the messages: ADR-105); letting the new holder judge (it would need to know
the whole history of the lease); comparing it on the node itself once it has the lease
again (that needs no message, but the node would have to take the lease before it asks
what became of the change, which costs a handover per return, and the second late save
of a name would still be kept aside).

## ADR-163: A direct request names the node it is for

**Status**: accepted.

The registry maps a node number to a P2P key, and a request goes to whoever has that key.
Two records can carry one key: a node whose data folder is replaced gets a new number, and
the record of its dead predecessor stays. What a holder sent to the dead number then
reached the new node. That one acknowledged the holder's rows, and the lease named the dead
number as the backup. When the holder died, the new node did not find itself in the lease
and dropped the rows. A confirmed change was lost, or the claim waited for the dead node.

So the first frame of every direct stream carries the number it is for
(`message::write_request`), and a node with another number does nothing with it and answers
`NotThisNode` (`message::read_request`). For the one that asked, that is an error, as for a
node that cannot be reached, never "I hold nothing". The connection stays, because it is
also the one to the node that has the key now. The check is in the two places where a stream
is read, before any handler. So it covers every message on direct streams, those added later
too, and none of them needs a field of its own. Messages that answer on a stream of their
own (`StreamAheadAck`, for one) are counted for the node that they name, which the sender's
key has to match.

Two requests name nobody: a chunk request, whose answer is checked against the hash, and the
ping by which the pool probes a connection. Gossip has no addressee.

Where the key alone tells who a peer is (its gossip link, the sender of a request), the
newer of two records counts: that is the node that runs. Two records can still carry one
key. If the older of the two nodes is the one that runs, the others drop the messages that
it sends on its own (`SealTail`, `StreamAheadAck`), as they could before: its claim can
wait, and a hold can stall, until the newer record is gone. Nothing is lost by that.

A lease can still list a number that was replaced: from before the update, or because the
holder died before it had dropped that backup. In the first case the replaced node may lack
changes that were confirmed in its name. Started again, it finds itself in the lease and
takes it over without them. So the advice of a claim that waits says not to start a node
whose P2P key a newer live node has, and names the holder of the lease first, whose own
folder has the changes (`GroupWait::start`). The holder is named even if it was replaced
itself, for the same reason.

Limits. The registry shows a replacement only while both records carry one key. The advice
of a node that waits for the answer to a proposed epoch (`wait_advice`) does not look at it,
nor does the advice for a delegation that waits for its group (`deleg_wait_advice`, `status`).
And the replaced node can be the one that is needed: when it has every confirmed change and
the old holder is gone for good, or when it was a member of a continuation epoch or had its
hold, and has the only sound copy of those rows. The advice does not end such a wait. It
says to keep every folder and to report it.

All nodes have to be updated together. The frame begins with a byte that begins no message,
so a node with this change and one without it cannot take each other's requests for other
ones: every request between them fails, and this node's log says that the peer may run
another version.

**Rejected**: a number in each message that counts as a confirmation (the next such message would
need it again); leaving out dead numbers when a backup is chosen (whether a number is dead
is only known once it does not answer); a guard by which a replaced node does not take the
lease over on the strength of a listing. It may also have every confirmed change, and
starting it is then the way out when the old holder is gone for good. It cannot tell the two
cases apart, so the guard would block that too. New false confirmations no longer arise, so
it would serve only leases that listed the replaced node before the update.

## ADR-173: A save that failed gives way to a newer version

**Status**: decided on 2027-01-01.

**Context**: when a close or an `fsync` cannot publish what was written, the node keeps
it and tries again at the next close or `fsync` of the file, a suspend, `umount --check`
and the unmount. Without that, the unmount would lose the writes. And when a commit finds
that the file has changed, it lays the bytes that its session wrote over the version that
is current. Without that, two programs on two nodes that write different parts of a file
at the same time would lose all but the last close.

Together the two destroyed newer versions. Node 2 could not save a file, and its program
got the error. Later node 1 saved the file again and was told so. Then somebody opened and
closed the file on node 2, or the machine went to sleep: the old bytes were laid over the
new version, and every node read a mixture. There was no error and no conflict copy. It
took no outage: a full cache disk on node 2 was enough. Writes of a killed program did the
same without anybody touching the file, as soon as their node was connected again. And
what a failed save had left of a file that another node deleted vanished without a trace.

**Decision**: the rebase is for writes whose program can still be told. Writes are *given
up* once

- a call that was to publish them has ended without doing it: it answered an error, a
  signal interrupted it, or its program died while it waited. This includes calls that no
  program hears of, such as a suspend, `umount --check` or a lock's release; or
- no descriptor here can write the file any more: pages of a mapping that arrive then, and
  what is still unpublished when the last such descriptor is released. No program waits
  for a release, and the close of a killed one may never come to the daemon.

Writes that are given up are published only if the file's content is still the one they
were made on. The sequencer checks that in the transaction of the commit, as for every
manifest commit, so nothing can get in between.

If the content is another one, or another node has deleted or replaced the file, they go
into a conflict copy: the whole file as the program saw it, which is its writes over the
version they were made on. The copy is queued on this node's disk. That needs no S3, and
it survives a restart. Then the kept writes end. The call that tried answers `EIO`, and so
does every other description that had the file open, once. The log names the file and the
reason. If the copy cannot be queued, the writes stay, the call fails, and the next one
tries again.

This also happens without a call, when the node applies another node's change of the file.
Otherwise this node would go on reading the old writes over the newer version, and an
append would be put at the wrong end. Not if the failed commit is in doubt, as it is when
the connection to the sequencer broke while it was under way, or if the writes were made
under a cluster lock: that is settled by the next call, and until then this node reads its
old writes. `status` lists the file all that time.

**A later change on the same node**:

- A truncate never joins given-up writes. They are settled first, with one try to publish
  them: they are published, or there is a newer version and they go into a conflict copy.
  If the try fails for another reason (S3 is away), they go into a conflict copy as they
  are, although perhaps nobody has saved anything newer. Then the sequencer makes the
  truncate. Joined, the two gave way together, and what the program wrote next was laid
  over the newer version without the truncate. A shell's `>` does just that: it closes a
  duplicated descriptor after the truncate and before the write. Writes that came through
  the descriptor that cuts are still owed their `EIO` then, unless the file is emptied:
  what they put before the new length is not in the file.
- The truncate gives up nothing before the sequencer has made it. If it fails, writes that
  were left to it are still kept, and nobody's `EIO` is cleared. A conflict copy made for
  it stays. Only the error of writes that gave way for the truncate is cleared by it, never
  that of writes discarded for a lock.
- If no copy can be made either, because a chunk cannot be read, a truncate to 0 while a
  descriptor can write drops the writes, which is the way to get rid of them, and the log
  names the file. To another length it fails with `EIO` and cuts nothing. By its path alone the file
  is not cut while the writes can neither be published nor give way, as before.
- A write without a truncate joins them, and they are published or give way together, with
  `EIO`. Settling them at each open for writing would make the open wait for S3.
- A program that got an error for a save (`EIO`, or the one that the save met, such as no
  space left on the device), and that goes on writing through the same descriptor after
  the save gave way, writes to the newer version, at its old place. That part can be in
  the file although the next `fsync` answers `EIO`: that may be about the save before, and
  the error doesn't tell which. What it wrote before the save gave way went into the
  conflict copy with it. This decision doesn't prevent such writes to the newer version,
  except an append (`O_APPEND`). The kernel puts it at the length that it remembers, which
  is the failed save's until it has been notified. A shell's `>>` closes a duplicated
  descriptor before it writes; that close makes the old save give way, and the line went
  over the newer version. The close can't wait for the notification, which can be held up
  by the call itself. So an append fails with `EIO` if it is not at the file's end as this
  node knows it, or if the newer version has not arrived here yet. That holds until the
  file's last close here, longer if the kernel has not been notified by then, and after an
  upgrade in place. Open the file again, then append; right after the first error that can
  fail once more. A program that keeps its descriptor and never asks for the length gets
  `EIO` for every further append. If the newer version came as a refusal and is then
  changed back to an older one, appends fail until that close too. The same holds for
  writes that went because their lock ended, or whose cut is unclear. An append that is
  asked for write by write (`RWF_APPEND`) is not recognised. Without a failed save,
  appends of two nodes to one file still overwrite each other: as on NFS, appending is not
  atomic across nodes. One gap of microseconds is left: if another program's last close of
  the file, and the notification, come between the two steps of an open (the kernel checks
  the permission, then asks this node), that open can still append at the old length.
- Duplicated descriptors and child processes share one open file description, and the
  closes of some have a result that nobody reads. So if the writes that gave way came
  through it, each of its closes answers `EIO`, until an `fsync` through it has. Other
  descriptions that are open then hear of it once, as of writes lost to a lock. That can be
  one that saves the whole file afterwards: it gets an `EIO` for the older save, though its
  own is in the file.
- A queued conflict copy counts as a change of the file it is of. So calls on the file wait
  until the copy is made, and the copies are made one after another. They need not wait,
  as nothing of the copy was ever in the file; that is left for later.

| The file meanwhile | Kept writes |
|---|---|
| unchanged, or only renamed | published |
| saved or cut by another node | conflict copy |
| deleted or replaced by another node | conflict copy, once no descriptor here has it open |
| deleted on this node, where the kept writes could be read | they go with the file |

`status` lists given-up writes as unpublished, now also pages that arrived after the close.

A commit in doubt is still asked for first ([ADR-110](#adr-110-a-manifest-commit-in-doubt-is-asked-for-before-anything-else-is-committed)).
If it landed, only what was written since is left, and that counts as given up only if a
call failed after it was written.

**What is merged as before**:

- Different parts of a file that is open on two nodes, written and not closed yet.
- A call that **still waits**, for example for S3, while another node saves a newer
  version, and then succeeds: see below.

**A call that still waits after a try that failed**: the wait can be long, as a node that
was cut off for minutes closes its files once it is connected again. If the content is
another one by then, the two versions are compared at the places where the waiting writes
go (written bytes, punched chunks, what was put behind the old end).

- Nothing changed there: the other node wrote other parts, and the file then holds the
  changes of both, as before.
- Something changed there, or the file now ends before such a place: the newer version
  stays, and the waiting writes go into a conflict copy. The call answers `EIO`.
- A chunk that has to be compared cannot be read: nothing is published and nothing is
  decided. If the call ends with an error, its writes are kept and give way to the newer
  version at the next try, as above.

Chunks with the same hash are not read. Before, two programs that each saved the whole
file got a mixture of both, were both told that their save succeeded, and there was no
conflict copy.

**Limits**:

- The base check compares content. If another node saves the same bytes again that the
  kept writes were made on, the sequencer sees no change. The node that has the kept
  writes notices it when that record arrives, by its time. If it tries again before that,
  or if the other node's clock is behind, the kept writes are published over it.
- If no try of the waiting call has failed, for example because one single upload takes
  that long, its bytes are laid over the newer version as before. Two programs that save
  the same file on two nodes at the same time need a lock, also without an outage. The
  same holds if an earlier commit of the call turns out to have landed: what was written
  since counts as not tried yet.
- An append behind the old end is merged with a version that is as long as the old one,
  though what is before the append has changed.
- A page of a mapping counts as written whole. So two programs that change different bytes
  of one page can get a conflict copy where nothing was lost. Comparing byte by byte would
  not be enough: the page's other bytes would also have to be kept out of the file.
- A file that another node only makes longer, without writing, counts as unchanged.
- Kept writes are in the node's process only, until they are published or queued as a copy.

**Rejected**: giving up writes at the first try that fails inside a waiting call, without
looking at the places (two programs that write different parts of a file would get
conflict copies after each short fault of S3); dropping kept writes when the file is
deleted elsewhere (many editors save by replacing the file, so that is a newer version
too).

See: `crates/engine/src/view/give_way.rs` and its tests `kept_save_tests`.

## ADR-170: The end of a delegation drops only changes that nobody was told are saved

**Status**: accepted.

When the log ends a delegation, the former delegate takes out what it still has of it. A
change whose answer was to wait for a second copy was dropped then, without a word: its
program had no answer yet and would ask again. But that was judged by how the change was to
be answered, which is noted when it is made. Once the second copy exists, the program has
its answer, and the note says the same as before.

An ordinary end covers every answered change: the root had journaled it, or the end waited
for the group's copy. Three cases it does not:

- The change is within the end's cut, so the root had it, but the log lacks it. A claimant
  went on without it, or an operator gave it up.
- An operator gave up rows with the end. That can take the grant itself, so that the
  delegation ends at 0, although the delegate is alive and has answered.
- The change rests on one of another delegation that the log lacks, as when that one ended
  without it because an operator gave its rows up. The stream stops below such a change, so
  the end is an ordinary one, but the group's copy may have answered it, and those after it.

**Decision**: whether a program may have been told is decided by the end of the delegation,
at the moment the change is taken out. In the three cases above, and where the cut can't be
read, the change goes into the replay queue as any other does. There it is checked by its
request against the log, so it never runs twice, and a late delete or rename is kept aside
([ADR-152](#adr-152-a-late-delete-or-rename-is-kept-aside-not-run)). The node logs each
one. What lies past the cut of an ordinary end is dropped as before.

Such a change runs again late, and what it needs may be gone or its name taken: then it is
refused for good. A file, an empty one too, becomes a conflict copy. A change without a file
of its own (a rename, a delete, an extended attribute, the mode of a directory) left only a
line in the log of the node. It is now listed as a kept change with the reason, if its
program may have been told that it is done. The entry leaves the replay queue in the same
write that lists it, so at any time one of the two is on disk, and the change has one line
also if a copy of its row was kept before. This holds for every refused replay, not only for
those of an ended delegation, with one exception: another mode for something that is gone by
then has only the line in the log.

**Rejected**: a note at each answer (one more write per change of a delegate); running every
change again (one that nobody was told of would run beside its program's own retry).
