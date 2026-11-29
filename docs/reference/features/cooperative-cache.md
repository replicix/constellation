# Cooperative cache membership

How nodes learn which chunks their peers hold, so a local cache miss
can be fetched from a nearby peer instead of S3. Reading from a peer is
an optimization: S3 stays the source of truth, every peer chunk is
hash-verified, and a peer that declines or fails costs latency only.

## Table of Contents

- [Modes](#modes)
- [Exact mode protocol](#exact-mode-protocol)
  - [Keys and fingerprints](#keys-and-fingerprints)
  - [Pushed deltas and summaries](#pushed-deltas-and-summaries)
  - [Reconciliation sessions](#reconciliation-sessions)
  - [Message budget](#message-budget)
  - [Memory](#memory)
- [False-positive accounting](#false-positive-accounting)
- [Upload existence hints](#upload-existence-hints)
- [Freshly written chunks](#freshly-written-chunks)
- [Environment variables](#environment-variables)
- [Status and metrics](#status-and-metrics)
- [Comparing the modes](#comparing-the-modes)

## Modes

`CONSTELLATION_COOP_DIGEST` selects the membership protocol:

| Mode | What peers exchange | Lookup precision |
|---|---|---|
| `exact` (default) | pushed adds/removes, a summary heartbeat, range-based set reconciliation on any gap | exact (8-byte keys; collisions ~n/2^64 per lookup) |
| `bloom` | per-hash-prefix bloom snapshots plus add-only deltas (plans 06/14) | ~1% false positives; removals stay advertised until the bucket's next snapshot |

Every node of a fleet should use the same mode. An exact node ignores
bloom digests and a bloom node declines reconciliation rounds, so a
mixed pair simply does not use each other as sources.

## Exact mode protocol

Implemented in `crates/net/src/reconcile.rs` (pure protocol) and
`crates/cli/src/coop/exact.rs` (publishing, mirrors, session driver).
Each node keeps its own *published set* (its clean or pinned chunks)
and one *mirror* of every peer's published set.

### Keys and fingerprints

- A chunk's key is the first 8 bytes of its hash, big-endian.
- A key range is an aligned prefix `(bits, path)`. Splitting a range
  gives its 16 children. Keys are uniform hashes, so prefixes are
  balanced without Negentropy's item-count boundaries.
- A range's fingerprint is `blake3(count ‖ Σk ‖ Σmix(k))[..16]`, where
  the sums are wrapping 64-bit and `mix` is the splitmix64 finalizer.
  The sums are additive, so a set maintains them in O(1) per insert or
  removal. Sets are sharded by key prefix (~64 keys per shard, cached
  sums), so any range's fingerprint costs at most a sum over shard
  accumulators or a scan of one small shard.

### Pushed deltas and summaries

- Every 250 ms a node folds its cache's membership journal into its
  published set. It gossips the net change as `CacheSetDelta`: sorted
  adds and removes, varint-gap-coded, at most 2048 keys per message.
  Each delta carries the owner's `seq` and the root fingerprints before
  and after it.
- A receiver applies a delta. If its mirror's root equals the delta's
  base, the mirror stays exact. Otherwise it still applies the delta
  (each key's newest state wins) and schedules a reconciliation session.
  Out-of-order and duplicate deltas are dropped by `seq`.
- Every digest interval a node gossips `CacheSummary`: incarnation,
  `seq`, root fingerprint and count (about 150 bytes). A receiver whose
  mirror does not match schedules a session.
- More than 8 delta messages' worth of change in one tick, such as a
  cache rebuild, is published silently. `seq` advances and a summary
  goes out at once, and peers reconcile.

### Delta-log replay

Most gaps are a few lost or reordered deltas that the owner still has.
Each node keeps its recently published deltas in a log, bounded in
bytes (3 MiB by default, which is what one repair can fetch: some four
minutes of 1 % churn on an 8M-chunk cache) and in age (10 minutes). When a mirror learns it is behind (a
summary that does not match, a delta applied off its base, or the
liveness sweep), the first repair step is a `ReplayRequest`: "send me your deltas after `seq` N",
where N is the last `seq` the mirror was known to be exact at. The owner
answers `ReplayReply` with the consecutive deltas from N + 1 up to its
current `seq`, paged at 48 KiB of delta bytes (a larger backlog takes
more requests, at most 64; a backlog beyond that is refused at once). The mirror applies them in order and
accepts the result only if its count and root fingerprint equal the
owner's summary at the last replayed `seq`, so the mirror is exactly the
owner's set, never a guess. A delta only says which keys are present or
absent, so deltas already applied by gossip, or applied out of order,
are applied again harmlessly.

Replay is refused, and the mirror runs a reconciliation session instead,
when: the owner restarted (new incarnation, no log), the log was cut by
the size or age bound before N + 1, the change was published silently
(more than 8 delta messages in one tick: no deltas exist, and the log
is emptied), the backlog is more than 64 pages (about 3 MiB), the mirror has no exact point yet (initial sync), or the
fingerprint check fails. Replay costs the missed deltas' own bytes: for
100k changes on an 8M-chunk peer about 0.77 MB against 26 MB for a
session, and no fingerprint walk. A node answers replay only in exact
mode; a peer that cannot answer it (bloom mode, replay off, an older
version, whose decoder does not know the message) makes the request fail or come back unavailable, and the
session runs, as for every digest message.

### Reconciliation sessions

The mirror holder sends `ReconcileRequest` rounds directly to the owner
over QUIC. Each query is a range with the mirror's fingerprint and count
for that range. For each query the owner answers:

- nothing, if the range is equal;
- `Items`, its exact keys in the range, which *replace* the mirror's
  keys there. It does this when it holds at most 32 keys in the range,
  or when the mirror holds none (initial sync) and the keys fit;
- `Children`, the fingerprint and count of each of the 16 children. The
  initiator settles the equal and empty children locally and queries
  the rest next round.

The walk is depth first: the next request takes the ranges just
queued, so an `Items` answer lands in the mirror within a few rounds.
(A breadth-first walk had to finish a whole level first; on an 8M-chunk
peer with a gap of 50k or more changes a level did not fit in one
session's 256 rounds, no `Items` answer was ever reached and every
session repeated the last one. It converges now: a 100k-change gap takes
3 sessions and about 26 MB.) Each applied answer is exact on its own, so
a session cut short by the round cap leaves a mirror nearer the owner,
and the next one settles what is done with no answer and continues.

A session starts at the root when no difference is known. It starts
deeper (16 or 256 ranges) when a summary already showed a difference on
a large set. A session ends when every range is settled or after 256
rounds. A session that straddled owner changes leaves a nearly current
mirror and schedules another session. That session only walks the
ranges that changed. Sessions to one peer are at least 500 ms apart,
at most 4 run at once, and each round has a 5 s timeout. No session is
ever on a read or write path.

A liveness sweep every digest interval probes peers whose mirror has not
been confirmed for two intervals. The probe is one replay request from
the mirror's last exact point (or, with no such point, one root query),
about 200 bytes each way when in sync. So a broken gossip mesh costs
freshness, not exactness, and a new peer is synced even before its
first summary arrives.

### Message budget

| Message | Bound |
|---|---|
| `CacheSummary` | ~150 bytes |
| `CacheSetDelta` | ≤ 2048 keys, ≤ ~21 KiB (inside the 31 KiB gossip content limit) |
| `ReplayRequest` | an incarnation and a `seq`, ~30 bytes on a direct stream |
| `ReplayReply` | ≤ 48 KiB of deltas plus the owner's summary (the first delta is always sent, so a page is never empty; under the 64 KiB frame) |
| `ReconcileRequest` | ≤ 512 ranges, ~19 KiB |
| `ReconcileReply` | ≤ 48 KiB of answers; the owner stops early and reports `processed`, and the rest is re-sent (always under the 64 KiB stream frame) |

Rounds per session are about `log16(n / 32)`, plus one per 48 KiB of
differing keys. An initial sync costs about 7 bytes per key: roughly
7 MB for a 1M-chunk (4 TiB) peer, paged over about 150 rounds.

### Memory

A mirror costs ~8–12 bytes per peer chunk plus 48 bytes per shard. A
peer advertising more than 8M chunks (64 MiB of keys) is not mirrored:
it is treated as unknown, like the bloom mode's 4 MiB-per-peer cap. For
comparison, a bloom mode receiver holds at most 16 KiB × 256 buckets per
peer. Past ~350k chunks per peer (1.4 TiB at 4 MiB) exact mirrors use
more memory than blooms.

## False-positive accounting

A holder that does not serve a requested chunk says why:

| Decline | Meaning | Counted as |
|---|---|---|
| `Busy` | serving budget exhausted, coop off, local read error | `peer_misses` only |
| `RecentlyRemoved` | the holder dropped the chunk within `max(10 s, 2 × digest interval)`, or dropped it and has not published that yet | `peer_stale_misses` (a propagation race) |
| `Absent` | the holder does not have it and did not drop it recently | `peer_false_positives` |

The accounting works the same in both modes, so the counters compare
them fairly. In exact mode an `Absent` also removes that key from the
mirror and schedules a session.

`Busy` is a queueing signal, not a miss. A holder charges each serve the
file system's chunk size to the requesting key, from the cache read until
the body is written, and serves a key up to 64 MiB at a time (256 MiB over
all keys; a key with nothing being served is always admitted one chunk). A
requester keeps no more than a byte budget in flight to one holder: four
chunks until it has measured the peer, then twice the bandwidth-delay
product of the peer's aggregate rate, between four chunks and 64 MiB and
never more than half of what the rate moves in a request timeout. A burst
(a demand read plus its readahead) waits for one of those slots, in this
order: a fetch with no S3 alternative (an epoch member's read, a chunk
handed off for upload), then demand reads, then prefetch (one prefetch
per window of demand admissions, and at once when no demand waits; a demand
read that waits for a chunk's queued prefetch moves it up). A prefetch for
which the peer was too busy to ask is dropped (`prefetch_dropped`), never
sent to S3 (unless a demand read has come to wait for it, which makes it a demand
read's fetch, or its hedge deadline had already passed). If a holder still
answers `Busy` (its global budget is shared with other requesters), the
requester retries with a short backoff (2 ms doubling to 20 ms). Both waits
are bounded by the selector's S3 ETA, the number the peer was ranked
against. Only once that runs out does the fetch go to S3, which stays the
final fallback: a read never fails without trying it. A serve that does not
finish inside the chunk request timeout (5 s) is reset and its charge
released, and a key holds at most four inbound connections.

## Upload existence hints

Plan 14's peer upload hint (`CONSTELLATION_EXISTENCE_PEER_HINT`) asks
"does any live peer's cache hold this hash?" before an upload, and a hit
selects a confirming HEAD. It now asks the exact mirrors, so it no
longer spends HEADs on bloom false positives. The semantics are
unchanged: a peer's cache membership is a hint, never proof that S3 has
the object. The node's local existence bloom of its own uploads stays a
bloom (`CONSTELLATION_EXISTENCE_BLOOM_BYTES`). It is not exchanged
between peers, it is RSS-capped, and a false positive there costs one
HEAD.

## Freshly written chunks

A file another node has just written becomes visible here over the log
stream (or the pre-S3 stream) within milliseconds of its close, but the
writer's delta advertising its chunk is gossiped on the 250 ms tick and
usually arrives later. Until it does, no mirror lists a holder. So every
manifest this node applies from another node leaves a hint for 30 s: its
chunk hashes and the node that wrote them, the node of the request id in
the transaction's `Completed` record (the requester whose close uploaded
them, whoever sequenced it). A fetch of a chunk that no mirror lists
asks that node first, with S3 as the hedge and the last resort. A hint
that turns out wrong (the writer evicted the chunk) costs one declined
request; it is counted in `fresh_hint_misses`, not as a false positive,
and does not penalize the peer. Without it, every read of a file another
node had just written cost one S3 GET: 0.19 s per small file from
us-west-2 to a bucket in Milan (EC2 campaign 6).

The selector learns a source's goodput only from transfers of at least
64 KiB. A small file's "goodput" is latency noise (10 bytes in half a
millisecond is 20 KB/s), and it used to price a LAN peer's next 4 MiB
ETA at minutes, so after the first small file read from a peer every
later read went to S3.

## Environment variables

| Variable | Default | Meaning |
|---|---|---|
| `CONSTELLATION_COOP` | `on` | cooperative cache on/off |
| `CONSTELLATION_COOP_DIGEST` | `exact` | `exact` or `bloom` |
| `CONSTELLATION_DIGEST_INTERVAL_S` | `30` | summary heartbeat and liveness sweep (exact); bloom snapshot rotation (bloom) |
| `CONSTELLATION_DIGEST_TTL_S` | `4 × interval` | a mirror or bloom unconfirmed for this long is not used for lookups |
| `CONSTELLATION_COOP_REPLAY_LOG_BYTES` | `3145728` | bytes of recent deltas kept for peers to replay; `0` turns replay off (this node keeps no log and does not try to replay from others) |

## Status and metrics

The control API's `status` reply (JSON, under `coop`) and `constellation
status` expose the counters below. `/metrics` exports a subset:
`peer_hits`, `peer_misses`, `peer_false_positives`, `peer_stale_misses`,
`peer_errors`, `hedges`, `digest_bytes_sent`, `digest_bytes_received`,
`digest_cpu_us`, `reconcile_rounds`, `replay_hits`, `replay_misses`,
`replay_bytes` and `peer_set_entries`, as `constellation_coop_*`.

- `digest_mode`
- `peer_false_positives`, `peer_stale_misses`, `peer_misses`
- `digest_bytes_sent`, `digest_bytes_received`, `digest_messages`: all
  digest-plane traffic in either mode, measured as the payload size
  plus its framing: the signed envelope for gossip, the 4-byte length for a
  direct stream. Gossip fan-out is not included.
- `digest_cpu_us`: time spent building, applying and answering digests
- `reconcile_sessions`, `reconcile_rounds`, `reconcile_failures`,
  `reconcile_cpu_us`: the exact-mode sessions this node initiated. The
  CPU counter covers both sides of the rounds this node took part in.
- `replay_hits`, `replay_misses`, `replay_bytes`: repairs finished by
  delta-log replay, repairs that tried it and fell back to a session
  (log cut, silent burst, fingerprint mismatch, transport error), and
  the wire bytes of replay requests and replies. A restarted owner or a
  mirror with no exact point is not a miss (replay is not tried), and
  neither is a current mirror's liveness probe (an empty reply with a
  matching summary).
  `replay_log_bytes` is the size of this node's own log.
- `local_set_entries`, `peer_set_entries`, `peer_set_bytes`
- `fresh_hint_hits`, `fresh_hint_misses`: fetches of a chunk no mirror
  listed yet, from the node that wrote it
  ([Freshly written chunks](#freshly-written-chunks))

## Comparing the modes

Whether exact mode also costs less digest traffic than blooms is not
settled yet. The only comparison so far ran at a 1 s digest interval
under heavy churn and measured about 2.4 kB/s of fleet digest traffic
in exact mode against about 0.65 kB/s for blooms (both with zero false
positives). The bloom code stays until a run at the production interval
settles it ([ADR-26](../../explanation/DECISIONS.md#adr-26-exact-chunk-location-reconciliation-replaces-bloom-digests)).

The harness scenario `coop-digest-compare` runs the same seeded churn
workload in both modes and prints, per mode, fleet digest bytes/s,
false-positive and stale fetches, peer hits, and reconciliation CPU per
round. `coop-exact-churn` asserts the exact-mode invariants on their
own:

- zero false-positive peer fetches;
- real peer hits;
- after quiescence, every node's mirrors hold exactly its peers'
  published sets.
