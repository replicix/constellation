# Lease placement

Placement moves sequencing toward the nodes that write. There are two
levels since plan 30:

- **Subtree placement** (plan 30 M11–M12, on by default): the root
  lease holder delegates a subtree to the node that dominates its writes. That node then
  sequences it at local speed. This is the main mechanism; it is
  described in [Delegations](delegations.md#automatic-placement) and
  summarized [below](#subtree-placement).
- **Root lease placement** (ADR-15): the holder offers the root lease
  itself to the writer that minimizes the forwarding latency of
  everything still sequenced by the root.

## Table of Contents

- [Terminology](#terminology)
- [Subtree placement](#subtree-placement)
- [Root lease placement](#root-lease-placement)
  - [Cost function](#cost-function)
  - [Inputs and candidates](#inputs-and-candidates)
  - [Migration thresholds](#migration-thresholds)
  - [What stops the root lease from moving](#what-stops-the-root-lease-from-moving)
- [Configuration and status](#configuration-and-status)
- [Troubleshooting](#troubleshooting)
- [References](#references)

## Terminology

- **Root lease**: the one S3 lease; its holder appends the log and
  sequences everything not delegated.
- **Delegation**: a subtree sequenced by another node
  for the root (see [Delegations](delegations.md)).
- **Writer weight**: operations attributed to a node in the recent window.
- **Medoid**: an actual writer node minimizing weighted RTT to all writers.
- **Dwell**: minimum time between two placement moves.

## Subtree placement

The root sees every op's origin node (from its rid) and directory. Over a
sliding window (30 s by default) it:

- takes the **topmost** directory below `/` that one node dominates (at
  least 70% of the subtree's ops, and at least 200 ops in the window), if
  that node is connected, on the roster and not leaving;
- grants a node with a group within the backup RTT budget a **placed**
  delegation, which has a TTL and can be recalled;
- grants a *far* node (every round trip of a 30 s dwell at least 20 ms;
  every connected node when the budget is `0`) a **sticky** subtree, which
  placement never recalls. A node in between is forwarded;
- grants the root itself a sticky subtree while its own ops would otherwise
  wait for the archive (a write-eligible peer is evident and it has no
  backup) and no peer could be its backup
  ([ADR-132](../../explanation/DECISIONS.md#adr-132-a-root-that-a-peer-could-back-takes-no-sticky-grant-of-its-own));
- recalls a placed delegation when the delegate's share stays below 50%, or
  the subtree's rate below half the floor, for a 5-minute dwell, and keeps the
  directory in a 30 s cool-down;
- asks the holder of a sticky subtree to release it when another node
  dominates it, once the grant has been held for 30 s (*handover*);
- keeps a subtree its holder released on its own from being granted straight
  back to it for one window.

It never delegates the root directory and never recalls a manual delegation
or a designation. A sticky grant ends only by its holder's release or an
operator's action: the holder releases an idle subtree (60 s), at an unmount,
before a suspension, and on `constellation release`. See
[Delegations: automatic placement](delegations.md#automatic-placement) and
[hot shared directories](delegations.md#hot-shared-directories), and
[ADR-54](../../explanation/DECISIONS.md#adr-54-placement-grants-a-far-dominant-writer-a-sticky-subtree-and-recalls-placed-grants-only-after-a-long-dwell),
[ADR-55](../../explanation/DECISIONS.md#adr-55-a-root-with-peers-and-no-group-writes-the-subtrees-it-dominates-under-its-own-sticky-grant),
[ADR-56](../../explanation/DECISIONS.md#adr-56-a-sticky-grant-changes-hands-only-by-its-holders-release-asked-for-a-dominant-writer).

## Root lease placement

### Cost function

The current holder evaluates each eligible candidate `c` with:

```text
cost(c) = Σ writer_ops(w) × rtt(c, w)
```

Writer counts are kept in twelve five-second buckets: a rolling window
of about 60 seconds. The holder counts the ops it accepted from each
requester and its own ops, both those that went through the authority
core and those its FUSE fast path executed (the driver drains a count
of the latter after every core event). The holder evaluates every 5 s.

### Inputs and candidates

Each node gossips `PeerRtts { node_id, rtts }`, where `rtts` is a vector of
`(peer_id, rtt_ms)` samples. The holder combines those vectors with recent
writer counts.

A migration candidate must:

- have written during the current window;
- have a direct iroh path from the current holder; and
- have RTT information to every weighted writer.

CPU load and S3 distance are not inputs. There is no election: the current
holder computes the recommendation and sends `LeaseOffer`; S3 CAS still
commits the holder change.

### Migration thresholds

Placement recommends a move only when:

- `best_cost < 0.7 × current_cost` (30% or greater improvement);
- the improvement is at least 5 ms of RTT-weighted cost in absolute
  terms, so co-located writers do not trade the lease on sub-millisecond
  jitter;
- the move also pays off over the last two buckets (5–10 s): the
  candidate wrote there, and its cost over them is below 0.7 × the
  holder's; and
- at least 60 seconds have elapsed since the previous successful migration.

The offered node claims the lease only if its own clients wrote in the
last 3 s, and a claim the holder declines does not add the node to the
lease's `wanted_by`. The claim goes to the holder over P2P before
anything touches S3. The holder judges it again when it arrives: it
declines while its own clients wrote more than the claimant's in the
last 3 s (the burst that made the offer has ended, and the holder is
now the writer). After a decline it makes no new offer for 30 s, so the
decision settles instead of cycling. A declined claim costs no S3
request. A lease request of any kind that waited in the holder's job
queue longer than its requester waits (5 s) is declined when it reaches
the slot, never served late. A round's ship loop yields to a waiting
job after the segment in flight, so a request gets the slot within one
segment PUT even under sustained writes. The old holder then keeps its
own writes paused for at least eight observed S3 round trips (and at
least 2 s), long enough for the successor's claim to land, instead of
taking the lease straight back.
Without these, a minute of history could hand the lease from a holder
that had just started writing to a node whose burst had ended; that
node never wrote again, the holder's next close had to take the lease
back through S3, and every writer and reader stalled for two handoffs'
S3 round trips (3–5 s at 300 ms per request; `visibility-s3-latency`).

These thresholds prevent small RTT changes or short bursts from moving the
lease repeatedly.

### What stops the root lease from moving

The holder declines a handoff, and does not release the lease when idle,
while any delegation generation or cluster-lock grant is live: both are
capped by the root lease and would have to be recalled first. So a
`LeaseOffer` has no effect while delegations or lock grants exist.

## Configuration and status

Root lease placement is enabled by default. Disable it before mounting:

```bash
export CONSTELLATION_LEASE_PLACEMENT=off
```

`0` and `false` are equivalent. Forwarding remains enabled; only automatic
root lease offers stop. Subtree placement has its own switch,
`CONSTELLATION_DELEGATION_PLACEMENT`, and its thresholds are the
`CONSTELLATION_DELEGATION_*` knobs (see
[Configuration](../configuration.md#delegation-and-placement)).

`constellation status` exposes `placement_reason` for the root lease,
for example:

```text
migrate 3 -> 7: cost 2400 -> 900
```

The value is the most recent recommendation, not a guarantee that the offered
node completed its S3 lease claim. Subtree placement reports under
`delegation.placement` (the busiest subtrees as `(dir, node, node_ops,
subtree_ops)`) and the `delegation.place_*` counters.

## Troubleshooting

If the root lease never moves, check that the candidate has recent
writes, a direct (not relay) path, complete RTT samples, enough cost
improvement, and that the 60-second dwell has elapsed, and that no
delegation or lock grant is live.

If leases still move frequently with placement disabled, inspect
`handed the lease to a peer`; that is the requester's fallback handoff
path (a requester with no P2P path escalating from the S3 inbox, or a
lease-path fallback), not placement.

Lines can be missing from `daemon.log` when the disk under it stalled (a
`log lines dropped` line, or `log.dropped_lines` and `log.longest_write_ms`
in `constellation status`): the daemon's log writer never blocks the
authority core or the heartbeat, so a stalled log disk is not why a lease
moved (unless the queue is off, `CONSTELLATION_LOG_QUEUE_BYTES=0`).

## References

- [Delegations](delegations.md)
- [Forwarded mutations](forwarded-mutations.md)
- [Diagnose lease thrash](../../how-to-guides/operations/diagnose-lease-thrash.md)
- [Configuration](../configuration.md)
- [ADR-15](../../explanation/DECISIONS.md#adr-15-holder-driven-placement-no-election),
  [ADR-23](../../explanation/DECISIONS.md#adr-23-delegated-sub-sequencers-over-one-log)
- [`crates/engine/src/placement.rs`](../../../crates/engine/src/placement.rs) (root lease),
  [`crates/authority/src/core/placement.rs`](../../../crates/authority/src/core/placement.rs) (subtrees)
