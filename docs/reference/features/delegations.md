# Delegations

Delegated sub-sequencers (plan 30 M11–M12). The root lease holder can
hand a subtree to another node (hash-range splits of a directory were
deleted by plan 46 D5, [ADR-38](../../explanation/DECISIONS.md#adr-38-automatic-directory-hash-range-splits-are-off-by-default)). That node then sequences every mutation there at local speed and
streams the results to the root, which appends them to the one log.
There is still one lease in S3 and one log; delegations are a table
inside the root's authority, maintained over P2P.

## Table of Contents

- [Terminology](#terminology)
- [Details](#details)
  - [The delegation table](#the-delegation-table)
  - [Ownership](#ownership)
  - [How a delegate executes](#how-a-delegate-executes)
  - [The append path and dependencies](#the-append-path-and-dependencies)
  - [Grants, renewal and expiry](#grants-renewal-and-expiry)
  - [Cross-subtree operations and recall](#cross-subtree-operations-and-recall)
  - [Automatic placement](#automatic-placement)
  - [Hot shared directories](#hot-shared-directories)
  - [Offline designations](#offline-designations)
  - [Failures](#failures)
  - [What stays with the root](#what-stays-with-the-root)
- [Commands](#commands)
- [Configuration](#configuration)
- [Status](#status)
- [Compatibility](#compatibility)
- [Troubleshooting](#troubleshooting)
- [FAQ](#faq)
- [References](#references)

## Terminology

- **Root**: the node holding the root lease in S3. It is the only node
  that appends to the log.
- **Delegate**: a node that sequences a set of subtrees for the root, as one
  stream.
- **Generation (`gen`)**: one node stream's lifetime, numbered by the
  tenure that grants it: `gen = epoch << 32 | n`, shown as `epoch:n` (the
  lease epoch of the root that minted it and that node's counter within the
  tenure), so two tenures never mint the same number
  ([ADR-43](../../explanation/DECISIONS.md#adr-43-a-generation-number-carries-the-epoch-of-the-tenure-that-minted-it)).
  A recall ends a generation; a re-delegation starts a new one, and a grant
  to a node whose generation is live grows it. The
  numbers are large and sparse; the CLI's line for a generation that
  cannot end shows one as `epoch:n (number)`, the daemon's log lines as
  `epoch:n`, and `--gen` takes the number.
- **Owner**: the node that sequences a key: the delegate whose stream's
  subtrees contain it, else the root.
- **Cross-subtree op**: an operation whose keys have two owners, such
  as a rename between two delegated subtrees.
- **Recall**: the root taking a delegation back. The root asks the holder to
  release the subtrees (it answers with a row of its stream), or the root
  waits out the grant.
- **`deps`**: the delegate stream positions a requester has observed,
  carried with its forwarded ops so the root never appends an effect
  before its causes.
- **Placement**: the root's automatic choice of what to delegate to
  whom.

## Details

### The delegation table

A grant goes to a **node** and covers a set of subtrees under one stream
`(gen, idx)`, with one group and one cut (plan 46 stage 1,
[ADR-40](../../explanation/DECISIONS.md#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay)).
Five log records maintain a replicated delegation table; none touches an
inode or a dentry:

| Record | Written by | Meaning |
|---|---|---|
| `DelegateNode { node, gen, dirs }` | the root | Generation `gen` of `node` opens with its first record; a later record of the same generation *grows* the live stream's set. Each of `dirs` is a `SubtreeGrant { dir, kind }`, `kind` being `Placed`, `Sticky` or `Designated`. A delegate learns a growth from its table, never from a message. |
| `DelegateNodeGroup { node, gen, version, backups }` | the root | The stream's configuration at `version` (rising from 1; no record is version 0 and no backup, a group of the delegate and the root), journaled while the generation lives when the delegate asks for a different backup. |
| `DelegateNodeEnded { node, gen, through }` | the root | The generation ended and its stream is cut at `through`; every later row of it is void. See [The generation's end](#the-generations-end-and-its-cut). |
| `SubtreeReleased { node, gen, dir, at }` | the delegate, as a row of its own stream | The holder releases the subtree `dir`; `at` is the last stream index that touched it, so the root sequences ops in `dir` only after appending through `at`. The rest of the set stays delegated. |
| `ReleaseCut { node, gen, dirs, at }` | the delegate, as a row of its own stream | The holder stops executing under `dirs` while it recalls the read delegations there; its release row follows. The root answers a settle on keys under `dirs` at this row, not at the release row ([ADR-64](../../explanation/DECISIONS.md#adr-64-a-release-cuts-first-the-holders-stop-is-a-stream-row-and-settles-are-answered-there)). |
| `StreamReleased { node, gen, through }` | the delegate, as a row of its own stream | The holder releases every subtree (an unmount, a suspension, `constellation release`); `through` is the stream's last index. The generation lives on, with an empty set, until the root's `DelegateNodeEnded`. |

The table (`DelegationTable`: one `NodeStream` per `(node, gen)` and an index
from each subtree's directory) is these records applied in log order. It is
stored in the namespace (so a bootstrapped replica learns it from the head
commit), and every node resolves ownership against its own copy. The records
replaced `Delegate`, `Recall`, `RecallCut` and `DelegGroup`, which kept one
generation per directory (plan 46 M1.2 step 8a). No reader of the old records
is left: a file system written before is recreated.

- Delegations never overlap: a directory under a delegation, or one
  with a delegated descendant, cannot be delegated. There is no
  sub-delegation.
- A node holds one stream at a time: a grant to a node whose stream is live
  grows it in place (the same generation), and a node's two subtrees are
  one total order, so a rename between them is an ordinary op of the stream.
  A recalled stream is ended before the node's next grant opens another.
- A stream never mixes grant kinds: it holds stealable grants (`Placed`, or
  a manual `delegate`), or sticky grants, or designations. A grant of
  another kind is refused while the stream is live (a sticky grant to a node
  that holds stealable ones: `undelegate` them first). A designation on a node
  holding a stealable stream recalls that stream first and is made once it
  has ended.
- The root directory itself is never delegated.
- No delegation is made inside a continuation epoch. When an epoch
  opens, the root recalls every live generation; delegation resumes
  after the epoch closes.
- Delegation needs P2P. With P2P off, or `CONSTELLATION_DELEGATION=off`,
  no `DelegateNode` record is ever written.

### Ownership

- A dentry `(parent, name)` belongs to the innermost delegation that
  contains `parent`.
- An inode's own keys (attributes, xattrs, reverse links) belong to the
  delegation that contains its **primary link's** parent.
- An operation whose keys resolve to two owners is cross-subtree. An
  exclusive hold on a directory resolves to the directory itself, so an
  `rmdir` or rename of a delegated root is cross-subtree too.
- Ownership is a local ancestor walk; there is no lookup service.

A forward goes to the owner. A node with a stale table that sends an op
to the wrong node gets `NotHolder` with the right owner, and follows up
to two redirects (a delegate names the root, the root names a delegate).

Routing uses the links the authority core sees. A node with no link to
the delegate sends the op to the root. The root redirects to the
delegate only while its own link to it is up; otherwise it recalls the
generation (see [Cross-subtree operations and recall](#cross-subtree-operations-and-recall)).
The driver sends the core its links every second, and again as soon as
a peer enrols or leaves or a link goes up or down. A newly enrolled peer
is probed at once, so its link shows within a round trip. Before, a
peer could be invisible to the core for up to a second after it
enrolled, and a write into a delegation made to it in that second was
recalled (`startup-link-lag`). `p2p.peers[].core_connected` in
`constellation status` shows the core's view of each link.

A network can work in one direction only. The holder's messages then arrive
while this node's requests to it fail, and operations can end with `EIO`.
Once requests have failed for longer than `CONSTELLATION_INBOX_P2P_GRACE_MS`
although the node is heard, the log warns once and `status` has a line for as
long as it lasts (`p2p.peers[].heard_unanswering`): "node N hears from node H
but gets no answer to its requests". A slow answer or trouble with S3 doesn't
cause it. Check the network between the two nodes first. If `p2p.dial_stalled`
is true, this node's own endpoint is the likelier cause. Only a request that fails
shows the fault: on a node that sends none, a `status` without the line doesn't
say that the network works in both directions.

### How a delegate executes

A delegate validates each op against its own replica. That replica is
authoritative for the subtree because every mutation under it goes
through the delegate. It then:

1. journals the transaction as speculation (see
   [Forwarded mutations](forwarded-mutations.md#speculation-and-stranded-op-recovery)),
   with the generation's next stream index and the requester's `deps`;
2. acknowledges once its **group** holds the row (plan 43 C2,
   [ADR-33](../../explanation/DECISIONS.md#adr-33-commit-is-the-configured-groups-acknowledgement-vertical-paxos-over-s3)):
   - With no backup recorded for the generation the group is the delegate
     and the root: the answer leaves when the root has appended the row and
     its own tenure has *committed* the append (shipped, or held by every
     backup it gates on; a lone root's journal does not count, so with no
     backup the answer waits for the archive, plan 46 M1.1) — the root's
     `DelegateStreamAck.committed` reaches the row's index, `through` being
     the appended cursor that only paces the stream
     ([ADR-41](../../explanation/DECISIONS.md#adr-41-a-delegate-counts-the-roots-copy-only-through-rows-the-roots-tenure-has-committed-interim-rule-for-q16)).
     The delegate sends the row at once rather than on the stream tick; a
     node's op costs one round trip to the root, and one more from the
     root to its backup when it has one, or the root's next ship when it
     has none (the root pushes the commit as it rises).
   - With a backup recorded (a `DelegateNodeGroup` record naming it) the group
     is the delegate and that backup, chosen by RTT to the delegate, exactly
     like the root's (see [Durability and failover](durability-and-failover.md)).
     The root is never the delegate's backup. The delegate counts the backup
     only once *its own replica's table* records it — the record is
     committed in the log — never from a message; until a change it asked
     for is recorded, an acknowledgement needs the members of both versions;
     and a backup leaves the record only once every index answered through it
     is at or below the root's cursor or in the log.
   - **No delegate answers from its disk alone** (plan 46 M1.2 step 13; the
     lone delegate, its lead and its hysteresis are gone). The root grants a
     placed or manual delegation only to a node with a group within budget:
     a recorded backup, or the root itself when its link to the node is within
     `CONSTELLATION_BACKUP_RTT_BUDGET_MS` (judged by the link's best round trip over the last placement tick, so one slow sample from load or a rejoin does not refuse it, while a link slow throughout does; the first exchange after a link comes up, which dials the connection, is not a sample; a link not measured yet counts; a budget of 0 admits no peer, whatever the link measures). A
     writer with neither, a far writer (no peer, the root included, within the
     budget), is not given a placed grant: `constellation delegate` without
     `--sticky` refuses it, and placement grants a dominant one a **sticky**
     subtree once its link has measured far for a whole far dwell (every
     round trip of `CONSTELLATION_DELEGATION_FAR_DWELL_MS`, 30 s, at least
     `CONSTELLATION_DELEGATION_FAR_RTT_MS`, 20 ms;
     [ADR-54](../../explanation/DECISIONS.md#adr-54-placement-grants-a-far-dominant-writer-a-sticky-subtree-and-recalls-placed-grants-only-after-a-long-dwell)).
     Until then, and in the dead band between the budget and the far round
     trip (a LAN under load), its ops are forwarded to the root as a
     non-delegated writer's are (`place_skipped_far`). A budget of 0 admits
     no peer, so every connected eligible dominant writer is far and gets a
     sticky subtree; `CONSTELLATION_DELEGATION_STICKY_PLACEMENT=off` keeps
     the forwards. A placed grant to a node measured far after the grant
     (with no recorded backup) is recalled once the far dwell has passed
     (`place_converted`, no cooldown) and granted sticky. A sticky holder
     that dies blocks its subtree (`EROFS`, and `EXDEV` for an op across its
     boundary) until it returns, releases or the operator abandons it, and a
     writer that reaches the root only through the inbox gets `EROFS` where
     fence rule C9 applies. Sticky and designated grants are final to their
     holder's own clients and need no group; another node's op under them waits
     for the archive (or its epoch group). A delegate whose links later leave the
     budget answers nothing until its group holds the row: only latency
     degrades, never an acknowledged row. `delegation_stream_rows` (256) is
     the size of a stream batch.

     What a far writer pays until a sticky grant: its own creates cost a
     forward to the root, one WAN round trip (`harness run ack-latency`
     topology 5, `CONSTELLATION_HARNESS_LOAD=net-wan`: create p50 122 ms, p90
     145 ms; its other ops are answered from the requester's speculation as any
     forward's, tens of microseconds, and `write` + `fsync` 3.1 ms), where the
     deleted lone delegate answered them from its own disk in microseconds.
     Topologies 1, 3 and 5 of the harness do not delegate to a far node (3's
     delegate has the root within the budget and already waited for the
     root's append; 5 runs with the placement off), so their numbers did not
     move: 3's delegate create p50 693 to 672 us, rename 752 to 764 us, write
     3.74 to 3.75 ms (btrfs), 672 to 667 us create, 796 to 790 us write
     (tmpfs); topology 1's single-node ops are 30 to 130 us and vary by up to
     45 % between two runs of the same binary (its `write` + `fsync` p50 3.12
     to 3.11 ms on btrfs, 122 to 129 us on tmpfs).
   - A designation's rows are non-stealable and answer at once; `ack=s3` waits
     for the log.

   The class an answer waits for is fixed when the row is journaled. A
   retry of a rid whose earlier row is still uncommitted waits for that row
   exactly as the first answer did. An acknowledgement that waits for the log
   (`ack=s3`, or a backup that lags) counts the log by its index of the
   generation — the highest row a segment this replica applied carries —
   never by "the row left this journal", which a strand does too. A row that
   has left the journal without the log carrying it (a recall's or a
   takeover's strand, a rebuild) was dropped: its acknowledgement is aborted
   (`Busy`, the requester retries by rid; `deleg_acks_dropped`), and so is
   every park for a row past the cut of a generation that ends here;
3. streams its transactions to the root in index order
   (`DelegateStream`, one batch in flight per generation).

The delegate's own FUSE writes under its delegation take the local fast
path whatever the delegation's group is (plan 43 C2d): the write runs on the
FUSE thread and journals its row with the class the core has published for
the generation by the time the row is journaled, under the store's writer
lock, not when the op was admitted (`Core::report_deleg_durable`: `Final` for
a stream of non-stealable grants, otherwise `Group` at the applied
`DelegateNodeGroup` version, or `Group` on the archive under `ack=s3`). A
`Final` row is answered at once; a row that
waits is answered once the core's commit point for the generation covers its
stream index (`Meta::session().wait_deleg_durable`: the log carries it, or
every member of the group, and of a requested change, holds it — the same
predicate the core path's parks wait on; a row once covered stays durable
after the generation is withdrawn). If the generation is stopped,
lapsed, lost its backup or ended before that, or the wait runs out
(the 30 s durability wait budget), the op is in doubt: it goes back
through the core under its rid, which answers from the row's commit or
re-executes it at the new owner. The indexes the group has
committed, whatever the class is now, count as answered for the group's
reconfiguration (`acked_max`): a backup leaves the record only once the
root's cursor or the log covers them. Its journal rows retire when a root
segment carries them. If
the generation ends first, the rows past the cut are stranded: rolled back
and — rows that waited for a group, whose clients were never answered —
dropped, their clients retrying by rid
(`speculation.deleg_dropped`). The strand runs when the segment carrying
the generation's end is applied; the root's stream can install the end, and
a new generation of the same node, ahead of it. A node does not install a
generation while its journal still holds rows of a generation the table no
longer lists whose end it has not applied from the log
(`deleg_install_waits_end`): until the strand, those rows are in its
replica, and an op of the new generation executed on them (a chmod of the
file a row past the cut created) would reach the root, which counts a
dependency on the ended generation as void, and the log would carry a
change of an inode it never created. The segment that ends the old
generation syncs the table again and installs the new one, and a timer
syncs it again every second while an install waits (the segment's records
are not the only way the wait ends: a journal that could not be read waits
too). The end counts as applied once the cut it carries is kept
(`deleg_void_cut`), which applying the segment does also when the record
was installed from the stream before and not applied again.
`status.delegation.install_waiting` lists a waiting
install with what it waits for, `install_waits` and `install_wait_ms` count
them, and a warning goes out after 5 s of waiting and every minute after.
In the simulation's sweeps without a partition the wait is rare and short
(`long-delegated-backup`: 7 waits in 500 seeds, 33 ms at most), so it
covers every new generation of the node rather than only those whose keys
could meet the ended one's rows.

A stream keeps its order: if the content of one change is not in S3 yet, that
change and all after it stay at the holder. `status.delegation.standing` lists a
stream of this node whose next change the root has not taken for 10 s or more,
with how many changes wait behind it and, if that is the cause, the file and the
node that uploads it; a warning goes out after a minute. Without a backup of the
stream, what a non-stealable holder told its own programs was done since then is
on its disk alone
([ADR-87](../../explanation/DECISIONS.md#adr-87-under-acklocal-another-nodes-write-is-acknowledged-only-once-it-is-in-the-bucket-or-on-a-group)).
If another node uploads the file, start that node. If it does not come back,
follow [When changes or contents are stuck](../../how-to-guides/operations/stuck-changes.md). A root that holds a subtree itself takes its own changes at once: they
are not listed here while they wait in its journal for S3.

A delegate
refusal is journaled into the stream like any other outcome, and waits for
its commit like an acceptance.

### The append path and dependencies

The root appends a delegate's stream in index order after checking that
the generation is live and was granted to the sender. It does not
re-validate the operations. It journals them with the delegate's origin,
so the segment carries it and every replica, the delegate included,
learns the generation's applied index.

Stream batches (`DelegateStream`) and renewals (`DelegRenew`) are one-way
messages, and so are the root's answers (`DelegateStreamAck`,
`DelegRenewed`): the receiving node acknowledges a message once it is
queued for its authority core, so no request slot waits for the root's
core and no answer is lost to a request timeout. The stream
acknowledgement is cumulative (`through`: the root holds the
generation's stream through that index, whichever batch it answers), so
an answer to a batch the delegate already gave up on and re-sent still
counts, answers that overtake each other never move the delegate's
cursor back, and duplicates change nothing. One batch is in flight per
generation; one not answered within the request timeout is sent again
from the acknowledged cursor after a backoff (4 ticks, doubling to
2 s), and the root, which skips the rows it holds, answers it with the
same cursor. Every batch and renewal carries the delegate's stream
round: its incarnation and a fresh id at the install and at every change
of root. An answer counts only from the root the generation streams to,
in the round it answers, so an old root's answer (or one from an
earlier tenure of the same node, or one to the delegate's previous
incarnation, whose request ids the new one reuses) never credits the
new root with rows it does not have. The root counts a batch from the
generation's delegate as a sign of life, as it counts a renewal: while
the delegate streams, re-sends included, the root neither outwaits the
grant nor seals the delegate's backup. Before, a root that answered
later than the 2 s batch timeout (1 s for a renewal) had every answer
thrown away; the delegate re-sent a batch the root already held every
2.5 s, and the root sealed the generation as silent at the very cursor
the delegate was streaming from (`stress-ng-fs-nodes`: the delegate's
writes waited 100–220 s). Most of that lateness was the delegate's own
core falling behind the holder's log: every tailed segment rewound its
whole unappended stream. A segment now goes under a delegate's
transactions only where it overlaps them (see
[Forwarded mutations](forwarded-mutations.md#speculation-and-stranded-op-recovery)).

A forward carries `deps`: for each delegate stream, the highest
acknowledged position the requester has observed. The root appends a
transaction only once everything in its `deps` is in its replica, and a
delegate executes an op only once its `deps` are in *its* replica. So
no replica ever contains a record whose causes are missing: data
written in `D1` and then a marker written in `D2` are never seen in the
wrong order (`marker-order`). A requester tracks at most 8 streams (the ones
the log it applied does not carry yet); if its causal past names more, it holds
the op until 8 or fewer remain (`deps_overflow_holds`, ADR-69): never sent
with a truncated table, and not to the root, which orders only after the rows
it appended. A
dependency on a generation that has ended is void, except one past the
generation's cut (the transaction was acknowledged but never appended,
so it is being replayed by rid): an op with such a dependency is not
executed (a delegate or the root answers `Held`; an inbox op stays in
the inbox and its requester withdraws it), and the requester re-sends
it with fresh `deps` once its own replays have landed. The same goes for
a row already executed: a delegate holding two generations whose row of one followed its row of the other, and the
other then ended below that row, never streams the dependent row
(`deleg_lost_deps_stopped`). The generation stops before it, a recall is
answered at the row before, and the root ends it there, so the row
strands with the rest of the stream and is replayed by rid after its
cause. The root does not append a streamed row with such a dependency
either (`deleg_append_deps_lost`): the void rule would count it as
satisfied and the log would carry it ahead of its cause. (A backup's
sealed tail is still drained by the void rule.) A node holds its
new writes while it has stranded ops of its own to replay, so its
writes stay in the order it issued them. An op that is itself one of
the stranded ops (a fast-path write a deposition rolled back after its
acknowledgement wait had already ended in doubt, resubmitted by rid) is
held only for the replays queued ahead of it, and it carries the
delegate rows its own entry recorded (as its replay would): held for the
ones behind, it and the replay drain would wait for each other until the
client deadline. `status` counts the checks that held an op for replays
(`deps_lost_holds`) and the drain ticks that stopped at a head that is such
an op (`replays_waiting_on_client`); both stay small. Which generations a replica
holds, and which have ended, is rebuilt when it reopens its store
(from the delegation table's highest generation and live rows, and the
log's per-generation index): a watermark naming a generation that
ended before a restart — a lock grant's floor carries the releaser's
frontier — is reached at once, instead of every read waiting out the
session budget for the rest of the process.

Replies from a delegate carry `(gen, idx)` in their position, so the
session guarantees of [Close-to-open modes](cto-modes.md) cover
delegated writes too.

A reply the requester cannot install at once (the delegate evaluated
the op behind its own transactions the log does not have yet, such as
a close right after the requester's create) waits for that
transaction. When the root has a backup, the root streams its journal,
its appends of the delegate streams included, to every node ahead of
S3 (see [Durability and failover](durability-and-failover.md)); the
requester's op is answered as soon as that stream installs the root's
append of it, one LAN round trip or two, not an S3 round trip. A node's
dependency on the root's journal (the `deps` of its next forward) is
likewise reached through that stream, so the root's own writes into a
delegated directory do not wait for its ship either. Status:
`ack.awaited_log_streamed_deleg`.

### Grants, renewal and expiry

- A grant lasts `CONSTELLATION_DELEGATION_TTL_MS` (by default the lock
  grant TTL, 20 s, and at least 5 s: lock grants under a delegation never
  outlive it, and at 5 s a lock in a delegated subtree was honoured for
  under 3 s and lapsed on any slow step). The delegate
  renews it at half its TTL (`DelegRenew`); the root answers with a new
  grant capped by the root's own lease (`expires − margin`), so a grant
  never outlives the lease it came from. A renewal not answered within
  the request timeout is sent again; a grant that comes later still
  counts, from its own renewal's send, for up to a minute.
- A sticky or designated grant has no TTL end, and is still renewed by the
  delegate's core at the same pace (the off-core lane below does not renew
  it). The renewal bounds the holder's strict reads and lock grants
  ([ADR-90](../../explanation/DECISIONS.md#adr-90-a-non-stealable-holder-reads-only-inside-its-last-renewals-window))
  and, with the requester's echoed budget
  ([ADR-76](../../explanation/DECISIONS.md#adr-76-a-non-stealable-holder-runs-a-peers-forward-only-inside-its-requesters-echoed-budget)),
  the peers' forwards it runs
  ([ADR-74](../../explanation/DECISIONS.md#adr-74-a-non-stealable-holder-runs-a-peers-forward-only-inside-a-renewal-window)):
  a holder cut from the root refuses them after `ns_forward_fresh` (29 s at
  the defaults), while its own clients keep writing.
- A delegate's renewal is a step of its authority core, and a core stuck
  in one step (a priority metadata write waiting for the store's writer
  lock behind a FUSE thread's slow journal write, a blocking log write)
  sends none. Past the renewal slack (about `ttl/2 + margin`) the root
  reclaimed a delegation whose node was alive. So while the driver has
  made no progress for a quarter of the renewal period (500 ms at most,
  100 ms at least) and for no longer than `CONSTELLATION_HOLDER_STALL_MS`
  (15 s: past that it is hung, not slow), the heartbeat thread (the
  holder's off-core liveness thread, with its own runtime and connection)
  sends each renewal that is due, from a certificate the core publishes
  when it changes (the generation, its root and round, when a renewal is
  next due, the period; per step the driver compares it in place under
  one lock, allocating nothing unless it changed), counting a renewal the
  core dispatched as sent only once the driver dispatched it. The lane
  sends its own message (`DelegRenewOffCore`), which carries no backup and
  no stream head. It registers each request with the core first, on the
  urgent lane, and the core counts the answer as it counts any late one:
  honoured from the lane's send. The lane never sets a grant's honoured
  end, its lapse, the parked ops or the execution, and it logs nothing per
  send. `CONSTELLATION_DELEG_LANE=off` turns it off (for A/B runs). Why
  this is safe:
  1. The lane stamps `sent` before it hands the request to the transport,
     the root grants from its receipt (`granted ≥ sent`) and reclaims no
     earlier than `granted + ttl + margin`, and the core honours `sent +
     ttl − margin`: the delegate stops at least two margins before the
     root's earliest reclaim, the same inequality as an in-time renewal.
  2. Only the core decides: the answer goes through `on_deleg_renewed` and
     its root and round checks; a refusal on a lane request is dropped, as
     any late refusal is, and the log ends the generation.
  3. The root grants by the same rules (no grant once a recall or a
     reclaim has begun, its freshness hold, the cap of its own lease), but
     it learns less from the lane's renewal than from the core's: it
     extends the grant and answers, and notes **no stream head and no
     backup**. Both need the core. The head is what the delegate executed
     by the renewal's stamp; the core settles its tagged writes before it
     reports it, and the FUSE fast path keeps executing rows while the core
     is stuck, so a lane could only report a head that is too old. The root
     takes the as-of time of its lock cut, and a new tenure's wait for a
     head, from the core's renewals alone; a lock barrier under the
     subtree therefore settles when the core renews, not on the lane's
     word (liveness only: a holder outwaited meanwhile is granted on
     after). The backup is the node the root seals when the delegate goes
     silent and whose acknowledgements clients were given; a certificate
     one step old must not unname the one the core just chose.
  4. The certificate is the state after the last finished step. A step in
     progress that stops the generation (a refusal, a strand) can be
     followed by at most one lane renewal per period from the old
     certificate: the root's `until` moves one period later for a
     generation the delegate no longer executes in. That costs liveness
     only; the generation still ends through the log or a recall.
  5. Bound: no lane renewal once the driver is stuck past the hung bound,
     so a hung delegate's subtree is reclaimed at most that bound plus
     `ttl + margin` after the hang began.
  The lane follows the grant the root named: the answers reach the node's
  P2P service off the core, which notes the granted ttl per generation and
  round with the node it came from, and the lane renews at a quarter of it
  (not below 250 ms) where that is shorter than the core's period, counting
  only the answers of the root its certificate names. The root caps every
  grant by what is left of its own lease (`expires − margin`) outside a
  continuation-epoch hold: a lease renewal that runs late (a slow or
  throttled S3 lease PUT, the root's own core stuck behind the same slow
  disk, which is correlated with the delegate's stall) or a grant inherited
  from an old root after a failover leaves a grant of a second or so, and a
  period of half the previous full grant would come after the root's
  reclaim. (With a 60 s lease, a 20 s grant and a 1 s margin this needs the
  lease renewal about 9 s late; rare, not never.) Only the lane's period
  follows it; the core still decides everything. A lane request that fails at
  the transport is reported to the core (on the urgent lane, behind its
  registration), which drops it from its pending renewals, as it does a core
  renewal's failure.
  **The root's side: its answer off the core.** The root answers every
  renewal from its core too (`DelegRenewed`), and a root core stuck in a
  step answers nothing: the delegate lapsed at `sent + ttl − margin` and
  the root reclaimed at `until`, though both nodes were alive
  (`delegate-store-stall` with the root's store stalled, which reported
  `KNOWN-GAP root core stuck`). While the root's driver has been stuck
  for the same time as the delegate's lane waits (a quarter of half the
  grant, 100 to 500 ms) and no longer than `CONSTELLATION_HOLDER_STALL_MS`,
  the root's P2P service, which receives the renewal on the shared
  runtime, answers it itself: as the RPC reply of the request (no send
  waits on the root's runtime), `DelegRenewedOffCore { ttl_ms }`, after
  extending the generation's window in the **shared window table**
  (`DelegWindows`, the one place a generation's `until` lives; the core
  reads it through `gen_until`). The request is still queued to the core
  unchanged, which answers it in full when it runs (a second extension is
  a `max`) and does the bookkeeping the off-core answer skipped
  (`Event::DelegRenewAnsweredOffCore`: statistics, the lease's activity
  stamp, the expiry timer, the lease renewal a short grant calls for). The
  delegate applies the reply only as an **extension of a grant it already
  serves**, honoured from the request's own send, never as a first grant,
  and with no lock content: no handoff, grace, floor, cut or barrier. For
  its own request that was in flight it also arms the next renewal from the
  send (the full answer, later, is a late one: its lock content is
  installed as ever). A renewal that reached the root just before its core
  got stuck was queued to that core (nothing looked stuck yet) and nobody
  answers it off the core; so a delegate sends a renewal the root has not
  answered within a quarter of a grant period plus 250 ms once more
  (`Core::deleg_resend_ms`; the first request is kept for a late answer),
  and that second one arrives while the core is stuck. The service that
  answers is a task of the shared runtime, so the core's driver runs on a
  thread of its own (`cst-authority`, polled by `Handle::block_on`): a step
  waiting behind a slow journal write used to block a worker of that
  runtime and the tasks queued on it, the service's among them, and a
  renewal that reached the root during the stall was read only when the
  stall ended (about half of the `delegate-store-stall` runs with the root
  stalled). The window table and the certificate are what make it the
  root's own answer:
  1. *The window is one critical section.* Extensions (the core's and the
     answerer's) are a `max` and commute. Whatever ends a window, or
     after which the core would grant no more, **closes the generation's
     slot inside the core's step**, at the transition: a recall begins, a
     seal is sent, the generation ends, an epoch opens, the lease is gone
     (`DelegWindows::close*`; a closed slot is extended by the core only,
     which reopens it). The expiry decision (`close_if_expired`) reads the
     clock inside the table's guard and closes in the same section, so a
     window the answerer extended after the step took its `now` (a step
     that waited in the store) is re-armed, never sealed or reclaimed on
     the stale read.
  2. *The root rule is the core's.* The answerer decides from the lease
     certificate the core publishes at the end of every step, before the
     driver dispatches its actions (`RootLease`: the lease epoch and its
     end on the honour clock, the margin, the grant, the freshness facts
     of `renew_hold`: whether the tenure may be taken over early, the
     send of the latest S3 request that proved it live, the window, the
     lease mark): usable (held, not lost, no gate or release in flight, no
     continuation epoch), the cap (a grant never outlives the lease's end
     less the margin: `ttl = min(grant, cap)`, nothing at or below 0) and
     the freshness rule (a tenure that can be taken over before its lease
     expires answers only within `backup_takeover_ms` of a proof of
     liveness, and only with a marked lease), each judged against the
     honour clock at the answer. A release, a takeover gate or an epoch
     learned in a running step is published as no certificate before the
     action that makes it effective goes out; the rest the freshness window
     (fast tenures) or the cap (`Local`) bounds, exactly as for the lock
     lane. A root with a backup, the usual delegation root, answers within
     1.5 s of a proof of liveness, and a core that is stuck makes no S3
     request to prove it: see *The root proves its own liveness* below.
  3. *The lock side is settled.* The generation is answered only if the
     core sent it a granting answer in this tenure and since then no lock
     handoff is pending, no outwait barrier is out and the subtree's floor
     is what that answer carried (`Window::settled`), and the delegate
     applies the reply only while it is serving and the root's core has
     granted it in the current round (a root change starts a new round:
     the new root's core grants first); so no answer without lock content
     is ever the delegate's first grant or leaves a handoff behind. A
     refusal by the core after an off-core grant of the same request still
     ends the generation at the delegate.
  4. *The delegate honours from its own send*, which is no later than the
     answer: it stops at `sent + ttl − margin`, the root's window runs to
     `answer + ttl + (margin)`.
  `CONSTELLATION_DELEG_ROOT_LANE=off` turns the answerer off (A/B runs).
  **The root proves its own liveness** (plan 41 D3). A tenure that can be
  taken over before its lease expires (it lists a backup, or acks at
  `ack=s3`) answers only within `backup_takeover_ms` (1.5 s) of the send of
  an S3 request that proved it live, and a core stuck in a step makes none:
  the answerer found its proof stale 1.5 s into every stall and answered
  nothing more (the backed pair of `delegate-store-stall` lost its
  delegation to stalls past the grant's slack, `KNOWN-GAP root core
  stuck`). Now a renewal refused **only** for stale liveness (every other
  rule holds: slot open and settled, lease marked, lease left below the
  margin; and the driver is stuck and not hung, so never while the core
  runs and never past `CONSTELLATION_HOLDER_STALL_MS`) asks the root's
  `RootProbe` for one read of the lease object, which the P2P service
  performs on a task of its own through the driver's own `LeaseStore` (so
  the own-S3 watch counts it). A read is started at most once per
  *stagger*, a quarter of the freshness window: a renewal that arrives
  within a stagger of the newest read joins it, a later one starts the next,
  and while renewals wait the next read follows a stagger after the last
  one whether or not another renewal arrives; a read that proves nothing
  hands its renewals on to the next one still out. So up to four reads
  overlap (one out a whole window is abandoned), each a separate chance to
  come back within the window: with one read per window, a lease GET whose
  round trip neared the window (a slow S3) left a delegate two or three
  chances before its grant ran out, and two misses in a row lapsed it
  (`delegated-core-stall-root-backup` under slow lease reads, 249 of 2,000
  seeds; [ADR-25](../../explanation/DECISIONS.md#adr-25-cluster-locks-are-leased-grants-from-the-owning-sequencer),
  amended 2026-10-31). A read serves every renewal, of every delegation
  and of the lock lane's own grants, that waits on it. The read is judged as the core judges
  a `LeaseGet` of its own (`note_s3_liveness`, `on_renew_probe`): holder
  and epoch only, never an expiry against a clock (plan 43 C7). Naming this
  node at the certificate's epoch, not released, it is a proof of liveness
  **as of its send** (the honour reading taken before the request left),
  and the unchanged freshness rule judges it at the answer: a read slower
  than the window justifies nothing. Another holder, a later epoch or no
  lease is a deposition: the epoch's earlier proof is withdrawn, the
  answerer refuses it from then on (`deposed`) and no more reads are made
  for it. A failed or timed-out read, an older body or a released lease
  prove nothing. The core is told of every read on the urgent lane
  (`Event::RootProbed`) and treats it as its own: a proof extends its
  `last_s3_fresh`, a deposition deposes it when it runs. Why a read is a
  proof: a successor takes the tenure only by a lease CAS (a TTL claim, a
  seal, an `ack=s3` takeover) and quarantines what the root may have
  answered from its marker on, `marker + backup_takeover_ms + ...`; a read
  served at or after its send that still names this root precedes that CAS,
  so an answer decided within the window of the send ends inside the
  quarantine: the argument of the core's own proof, with the read's send
  where the request's send stood. A takeover that lands after the read is
  covered by the quarantine; one that landed before it shows in it. The
  proof only feeds the freshness rule: a certificate the core withdrew (a
  release, an epoch, a gate) is not revived by it. `CONSTELLATION_ROOT_PROBE=off`
  turns the read off (A/B runs). Status: `root_probes` (reads),
  `root_probes_live`, `root_probes_deposed`, `root_probes_withheld`
  (renewals refused a read of their own: one was sent within the window, or
  the epoch is deposed).
  Status: `delegation.root_answers_off_core`, `root_answers_deferred` (by
  reason: `hung`, `lease`, `generation`, `node`, `closed`, `unsettled`,
  `stale_liveness`, `unmarked`, `cap`, `deposed`) on the root,
  `off_core_answers_applied` on the delegate. A receive path that is a task
  of the root's shared runtime is held up with it: a runtime blocked for
  seconds answers nothing off the core either (the harness's runtime-hog
  arm measures it; not fixed here).
  Not covered, and told apart by the core when it gives a grant up (a lapse, a
  refusal after the grant ran out, or the log ending the generation after it
  ran out; each is also counted in `grants_lost`):
  - A freeze of the whole process, no thread of which runs, from a renewal's
    due time to the grant's loss. The heartbeat thread stamps when its next
    tick is due; the driver, waking first after a freeze, reads the missed
    tick, and hands the core the freeze only if the shared runtime's own lag
    probe missed the same interval (the whole process, not the heartbeat
    thread held up alone, in a log line or on a mutex, which is a failure of
    the lane's thread, not a freeze). If it began no later than a second
    after the renewal fell due and lasted to within a round trip of the
    grant's end, the loss is counted in `lapses_during_freeze` (with
    `last_freeze_ms` and `last_freeze_gen`). A freeze that ended in time to
    renew in, or began after the lane had its chance, or is far from the
    loss, explains nothing. The root cannot see the delegate's freeze: a
    reclaim that follows one is explained by the delegate's counter for the
    same grant (the reclaim point is the delegate's lapse point).
  - A root that did not answer: a renewal the delegate had sent by the time the
    lane would have acted (a due time plus a second, the freeze's own rule,
    so that a late lane's renewal is never taken for one sent in time) stayed
    unanswered until the grant ran out. The root answers renewals from its
    core, which this lane does not cover; counted in `lapses_root_silent`
    (with `last_silent_gen`) as a diagnosis, not an excuse. The one such case
    measured was the root's core, and the delegate's, blocked in the same
    instant in a shared log sink (plan 44's class), not a slow S3 put.
  A delegate that sent nothing in time, or whose lane's request never got to
  the root, is counted in neither: that is the lane's or the transport's failure.
  The heartbeat thread can still block in a log write (plan 44's non-blocking
  writer is to address it); that is the second case, or a failure.
- The delegate honours a grant until `sent + ttl − margin` on its own
  clock; the root considers it live until `granted + ttl + margin` on
  its clock (the same discipline as read delegations and lock grants).
- The root reclaims a grant nobody renewed (a crashed delegate) by
  itself, and grants no renewal once a recall or reclaim has begun.
- The delegate's grant lapses when it cannot get it renewed by the
  root's earliest reclaim: at `until + 2 × margin` (`until` is `sent +
  ttl − margin`, the root reclaims at `granted + ttl + margin` with
  `granted ≥ sent`, so the delegate lapses first, by the request's
  one-way delay), or the reclaim horizon (`ttl + margin`) after the
  install for a grant it never got renewed. The root is then dead or
  cut off. Lapsed, the generation executes and parks nothing (it still
  streams what it holds), and its ops, the ones parked on a renewal
  first, take the ordinary route: to a live root, which recalls the
  generation first, else the inbox and the lease path. An op of this
  node's own that already executed and waits for the root's append stays
  parked until the root's end of the generation (the lapse point and a
  few round trips of the link, a request timeout at most): a root alive
  behind a slow link outwaits the generation, then commits the row with
  the tail, and an op sent down the lease path meanwhile would hear `EIO`
  before its row landed. Past that point the root is silent for good and
  the op takes the lease path. An op of this node's own in doubt in a
  lapsed generation settles no earlier than that point and a settle
  window; the root's own settle, parked for a generation it outwaits, is
  held until the outwait ends (at most the settle's cap, below). A requester's
  settle parked at the root for such a generation is answered `Held` with
  the outwait that is left (`outwait_ms`) and the requester's second deadline
  moves to that end plus a settle window, never earlier, never past the
  settle's start plus two settle windows, one reclaim horizon and two forward
  timeouts. The settle window is therefore the least a client waits for the
  unsettled `EIO`: with the defaults (lease TTL 60 s) the worst case is 67 s
  after the settle began instead of 30 s (37 s more), and only while a live root
  reports holding the settle; an isolated requester keeps the plain window.
  It keeps asking for a renewal
  every request timeout: a link that recovers before the root reclaims
  gets the grant back, and only a refusal or the log ends the
  generation. Status: `lapsed`. A lapse is always safe: it only gives up
  execution while the grant is not honoured anyway.
- An acknowledgement from a stream that ended before the root appended
  it is tentative: the row is stranded and the requester replays the op
  by rid.
- Every renewal carries the stream index the delegate has executed and
  when it sent the renewal, on its clock. The root keeps the latest of
  each generation: a lock owner that waited a holder out learns from
  them how far every stream went, and a granting answer carries the
  root's resulting cut to the delegate (see [Cluster
  locks](cluster-locks.md#coherence-from-one-holder-to-the-next)).

### Cross-subtree operations and recall

Cross-subtree operations go to the root: renames and hard links across
delegations, and `rmdir` or rename of a delegated root. So does any op
the root receives for a key under a live delegation (for example, from a
node with a stale table, or from the S3 inbox).

Before executing such an op, the root asks the holders of the involved
streams to **release** the subtrees the op touches (and only those; the
rest of each stream stays live):

1. it sends `ReleaseRequest { gen, dirs }`, and sends it again, under a new
   request id, until the release row is in its log or the grant expires:
   the first resend after a request's timeout, each next one twice as long
   after the one before, up to 2 s (`ReleaseResend`; none inside a takeover
   gate, ADR-42). A request that waits past the grant's horizon becomes a
   recall of the whole stream, which the grant's expiry bounds;
2. the delegate stops executing under those subtrees, hands back their lock
   grants, and journals `SubtreeReleased { dir, at }` per subtree (or one
   `StreamReleased` when its set is empty) as the next row of its stream,
   `at` being the stream's index then: behind everything it executed under
   them. The grants ride the stream batches that carry the row (the release
   note), each batch re-measuring what is left of their records, until the
   root has acknowledged the row. A request it gets again is answered with
   the same note (a lost batch is not a lost hand-back);
3. the root appends the stream through the row, and only then sequences the
   subtrees itself: its replica's table forgets them with the row. If the
   delegate is unreachable, the root waits for the grant to expire (if the
   delegate recorded a backup in its `DelegateNodeGroup` record, the root
   first asks the backup to seal and does not end the generation until it
   has appended the backup's whole tail; see "Failures"). A delegate that
   cannot journal a row (a row of its stream lost a dependency, the stream
   is past what its own holder tenure committed, or it never installed the
   grant) says so in the note (`end_at`), and the stream ends at that cut.
   When the cut may sit below rows the generation's recorded backup group
   acknowledged, the note says so (`seal`): the delegate capped it below its
   own unshipped appends (a re-ship the group answered), or it answers for a
   stream it never installed or restarted without. The root then seals the
   group before it ends the generation: the end waits for one strict member's
   answer (its tail appended verbatim, or "holds nothing") and for the root's
   cursor to reach the cut (given up a whole backup-takeover window after the
   group's answer: a row only the delegate held was never acknowledged), and
   the stream is not handed to the backup again. A note repeated by later
   batches is not a new request. A cut that is exact (a lost dependency, a
   plain stop) carries no `seal` and ends the stream at once;
4. a release of every subtree of a stream (a recall: the placement, an
   `undelegate`, an epoch, a takeover gate's on-demand recall) ends the
   generation: the root journals `DelegateNodeEnded { through }`, which
   carries its cut (below); later stream records of it are refused. A
   release of some subtrees does not end the stream.

The root then executes the op itself. There is no two-phase commit.
After a cross-subtree op the root delegates the released subtrees to the
same node again (they grow its live stream, or open a new one if it ended).

#### A grant waits for what is held back under it

The node that gets a directory executes on what the log says of it. A row can
stay in the root's journal while later ones ship: its content is not in the
bucket yet, is lost, or has to be looked for again (what proves that a chunk is
there wears out, in an outage for instance). So the root grants no directory to
another node while such a row, of its own or of any stream it appended, changed
something under it, and whoever asked for the grant asks again. A grant that is
journaled already when a row starts to wait stays behind it in the ship plan
(`meta::store::held`). Grants of other directories go on, and so do the root's
grants to itself: it has the row. The wait ends when the content is confirmed or
uploaded again; for lost content it ends with the file's repair. `status.delegation.grants_waiting` names the directory, the node that is
to get it and the reason.

#### A stream that an epoch stopped

A continuation epoch stops every stream of its members, and a root that is usable
in the epoch recalls them all. If there was none, a placed stream runs out by its
TTL, and the holder of a sticky or designated one releases it itself once the epoch
is over (`Core::deleg_release_over`). The placement or the designation then grants
the directory again.

#### The generation's end and its cut

`through` is the highest stream index of the generation the root had
appended to its journal before the record (its cursor; further when the
root held the generation itself, inherited at a takeover, for its own rows
ship after the record). Every row of the generation past it is void: never
in the log, never to be acknowledged. Every replica reads the cut from the
record when it applies it from the log, instead of inferring it from what
it holds of the generation (a delegate's own head holds its unappended
rows too, which the record voids): it voids the generation there, lowers
what it observed of it to the cut, and keeps the cut (`deleg_void_cut`, a
node-local key written with the record) so that a restart seeds the same
cut. A root that journaled the record and is deposed before it ships drops
the kept cut with the stranded row, since the log never carries that
record. A holder that released its stream whole keeps a node-local key,
`deleg_released_whole`, written in the transaction of its own `StreamReleased`
row (or, for a recall answered rowless for a stream it never installed, in a
transaction of its own, synced, before the answer) and cleared where the log's
segment ends the generation (for a root's own stream, at the ack of its shipped
end): a restart that finds it takes the stream up as the
remnant of its release and never with a subtree a later grow added. A root's
acknowledgement of the release row is its journal's, not the log's: the holder
keeps the stream (stopped, no subtree) and the release note, its lock hand-back
included, until the log has the row
(`status.delegation.release_waiting`: generation, row, ms waited). Meanwhile it
asks the root for its cursor, backing off to 2 s; a new root, or one whose cursor
is below what it had acknowledged (the same node in a later tenure), gets the
rows and the release again (`deleg_root_lost_rows`, `deleg_release_repended`). A
holder asked for a stream it has no state for, whose journal holds rows of it
that the log lacks, answers with the end those rows reach and takes the stream
up for them (`deleg_release_rows_restreamed`); it tells the root to wait for them
only if they can go now, else the root ends the stream without them and they are
replayed by rid. The note says `locks_unknown` when there may be lock grants in
the subtrees that it does not name: the holder lost the stream's state (that
case, and a restart). One that is sent again (`resent`), because the root is
another or the link to it broke, may have reached a root that granted there
itself. The root that granted the stream, in the same process and tenure, knows
that it was that one and what it granted. Any other takes such a note as
`locks_unknown`. The root then installs the grants named and makes
no new one in those subtrees for one lock TTL plus the margin (21 s by default),
reclaims admitted (`lock_unknown_fences`). The nodes of a cluster are all stopped
for the upgrade that brings this field: a holder and a root of different versions
do not read each other's release notes, and the stream stands still. A delegate
that applies the record ends the generation here, and the
acknowledgements it parked for a row past the cut are aborted (`Busy`: the
requester retries by rid at the generation's new owner); a park at or below
the cut releases once the log's index of the generation reaches it — the
archive's, never "the row left this journal", which a recall's strand does
too.

The record reaches the other tables later than it ends the
generation at the root, under an S3 cut only after the cut. Until then
the recalled delegate answers lock requests and renewals for the subtree
`NotOwner` naming the root that recalled it, and a node that hears it
asks that root for the subtree's locks (see [Cluster
locks](cluster-locks.md#delegations)).

### Automatic placement

Placement is on by default (`CONSTELLATION_DELEGATION_PLACEMENT`). The
root sees every op's origin (its rid) and directory, keeps a sliding
window (`CONSTELLATION_DELEGATION_WINDOW_MS`, 30 s) of ops per directory
and node, and evaluates it every tenth of the window:

- **Delegate** the *topmost* directory `D` below `/` such that one node
  wrote at least `CONSTELLATION_DELEGATION_DOMINANCE` (70%) of the ops
  under `D`, the subtree saw at least `CONSTELLATION_DELEGATION_MIN_OPS`
  (200) ops in the window, and the node is connected, write-eligible,
  not the root and holds no other whole delegation. Walking up while the
  condition holds gives one delegation over a writer's whole working
  set, not a swarm of leaves. This follows Ceph's finding (Mantle,
  SC'15): move metadata to its dominant writer rather than spreading it.
- **Grant a far writer a sticky subtree**: see the far-writer paragraph
  above. Placement never recalls a sticky grant.
- **Hand a sticky subtree to its dominant writer** ([ADR-56](../../explanation/DECISIONS.md#adr-56-a-sticky-grant-changes-hands-only-by-its-holders-release-asked-for-a-dominant-writer)):
  when another node dominates a subtree a sticky stream holds, and the grant has
  been with its holder for the tenure, the root asks the holder
  (`ReleaseRequest` with `why: Handover`, not a recall); the holder releases by its
  own row when none of its own ops is in flight there, or they have been idle for
  the grace (forwarded ops never count); the root grants the subtree to the
  requester after that row. Until then the writer's ops are forwarded to the holder
  (final, at the round trip: the "forwarded-latency phase"); after, they are local.
  A request nobody answers is dropped after `grace + 2F`, never escalated.
  `status.delegation.handovers` counts requests, grants, drops and the holder's
  side. A placed grant is not moved this way (it keeps the long-dwell recall).
- **Grant the root itself a sticky subtree** ([ADR-55](../../explanation/DECISIONS.md#adr-55-a-root-with-peers-and-no-group-writes-the-subtrees-it-dominates-under-its-own-sticky-grant)): while the
  root's own ops commit by the archive (it has an evident write-eligible peer,
  listed, heard or linked, never only a lapse or an unread roster, and no
  backup) and no peer could back it (every one has measured beyond the backup RTT budget for a far dwell, now or when last heard, or the
  configuration selects no backup;
  [ADR-132](../../explanation/DECISIONS.md#adr-132-a-root-that-a-peer-could-back-takes-no-sticky-grant-of-its-own)), the same rule proposes the root for a subtree it dominates, never
  `/`. The root is then the holder of its own stream: its ops in the subtree
  are answered `Final` at local speed after one archive wait for the grant
  record (the first op parks for it; `status.ack.classes.final` counts the
  rest), except that an op waits until the rows of other nodes' streams this node
  had appended, and its own changes outside the streams, when it was submitted have
  shipped (while a peer writes in another subtree, or anybody through the root
  outside the subtrees, the root's own ops wait for S3; if S3 stays away, they fail with `EIO`
  at their deadline without having run), and its messages to itself are delivered in the same step. Ops in `/`
  and in other nodes' subtrees still wait for the archive. The root releases
  its own grant only as the holder: after the long dwell below the floor, as soon
  as it is a singleton again, once it brings up a backup (from then on a change in
  the stream is confirmed only when it is in the bucket, until the release), at an
  unmount or suspension, by `undelegate`, `repair abandon` or an op across its
  boundary (which releases it and runs on the root's keys instead of `EXDEV`).
  `CONSTELLATION_DELEGATION_ROOT_STICKY=off` keeps the archive wait. A root
  that is deposed but alive keeps the grant and streams it to the next root; one
  that dies for good blocks its own sticky subtrees (`EROFS`, `EXDEV`) until it
  returns (see Troubleshooting). A writer that reaches the root only through the
  inbox, during a partition, gets `EROFS` in the root's stream where fence rule
  C9 applies (`holder_inbox_refusals`, apart for the root's own stream as
  `root_own.inbox_refusals`). The stream is honoured, and so
  executes anything, only once the archive carries its grant record and no row
  of the root's own journal on its keys is still unshipped (a row that was
  journaled before the grant under its directories and is held back); a
  deposition rolls such a row back while the stream's rows stay. Rows on other
  keys, in `/` included, do not delay it, and after the first honour an op in
  the stream is answered at local speed whatever the load on `/`. An unshipped
  row that outlasts the first-op bound after the record is in the log makes the
  root release the grant as its holder (the core counter `root_own_released_unhonoured`). A
  restarted root that claims its lease
  again ends its own stream at what it assigned (its rows stay in the journal and
  ship in the new tenure's first segment), also a stream of its own whose local
  table lists no subtree (the release row is in its own journal or the log, not
  necessarily shipped; no root before appended it), safe from the local view
  because the cut covers every row it assigned; a takeover gate that finds a
  predecessor's backup tail ends the stream at the log and replays the halted
  rows by rid (step 12). A stream of another node that the log lists with no subtree left (its holder released them all and the root that appended the release row lost the lease before it ended the stream) is ended by the usable root at the log's index, once the takeover is open (the gate ends nothing); the holder's leave and the operator's leave of the node wait for that end. The lease is not released over a release row of the
  root's own stream that has not shipped: when S3 is unreachable the flush
  before the release fails and the release does not happen, and the subtree
  stays blocked at the successor until the row ships (the cost D3 accepts).
- **Recall** a placed delegation when, for a whole dwell
  (`CONSTELLATION_DELEGATION_DWELL_MS`, 5 minutes), the delegate's share
  stayed below `CONSTELLATION_DELEGATION_LEAVE` (50%) or the subtree's
  rate below half the floor. Entering at 70% and leaving at 50% is the
  hysteresis.
- **Cool down** a recalled directory for
  `CONSTELLATION_DELEGATION_COOLDOWN_MS` (30 s) before it can be placed
  again, so it never ping-pongs.

Manual delegations and designations are never recalled by placement.
This placement is separate from the root lease's own placement (see
[Lease placement](lease-placement.md)), which moves the root lease
itself.

### Hot shared directories

Several writers creating files in one directory (plan 30 M12):

- **Commutative parent attributes.** Each node runs a hybrid logical
  clock (HLC); inode timestamps are HLC stamps, and a parent's `mtime`
  and `ctime` merge by `max`. A parent's `nlink` changes by deltas
  implied by the record (mkdir and rmdir ±1). Timestamps still increase
  (pjdfstest passes). The record format did not change.
- **Shared parent holds.** A create, unlink or link holds `(parent,
  name)` exclusively and the parent *shared*; `rmdir`, renaming the
  parent and `setattr` on it hold the parent exclusively. So creates of
  different names in one directory no longer serialize on the parent,
  on the requester or at the sequencer.
- **No name-hash ranges.** A directory used to be splittable into 2, 4, 8
  or 16 ranges of its names' hashes, each its own generation
  (GIGA+, ADR-38). The benchmark showed a split at 0.01× to 0.91× the
  throughput of none on real names, and it was the main reason a node held
  several generations; plan 46 D5 deleted it (`CONSTELLATION_DELEGATION_SPLIT`,
  `delegate --range`, the `range` of the table). A delegation is a
  directory's whole subtree. The tool for writers far from the root is
  delegating the directory **whole** to the writer that works in it: in the
  benchmark ([results](../../../bench/dirsplit/RESULTS.md)) it ran at 12×
  to 39× (writers together, root far away) and 26× to 209× (every node in
  its own region) the throughput of no delegation, and 0.9× to 3.6× within
  one AZ. The placement does this by itself when one node dominates the
  directory (70%), and `constellation delegate` does it by hand.

### Offline designations

An offline designation (`constellation offline <path>`) is a
non-stealable delegation to the designee: the same machinery, without
TTL expiry. While the designee is reachable, other nodes' writes under
the path are forwarded to it. An op under a designation that reaches the
root is refused with `EROFS`, and a cross-subtree op involving one with
`EXDEV`; a designation is never recalled to execute one. `--ro`
designations create no delegation.

The same holds for a sticky grant (plan 46 M1.3), with one exception to
"an unreachable holder only ever refuses". An op that was already sent to
a designee and whose answer did not come may have run there, and the node
that would refuse it cannot know that. The requester therefore carries what
it sent, and the executors decide (route fencing):

- A forward carries the generation it was routed by (`routed_gen`, 0 for the
  lease holder) and the highest generation the rid ever touched
  (`touched_gen`, 0 for none; unknown for a replay, a rid resubmitted after
  the fast path left it in doubt, and a rid whose in-doubt record was
  evicted).
- A designee (any delegate, the root's own generation included) runs a
  forward only if it was routed by its generation; otherwise it answers
  `Fenced` and journals nothing, and the requester re-sends routed by that
  generation (twice at most, then it chooses the route afresh).
- The root, finding the holder out of reach, refuses for good with `EROFS`
  only an op with `touched_gen == 0`. An op that touched a generation gets
  `HolderUnreachable`: not final, nothing journaled; the requester asks again
  and waits for the holder's word (its row for the rid, its release or the
  end of its stream). `EXDEV` stays final.
- A rid that was ever put in the inbox is forwarded only to the lease holder
  (or along its redirect), and a designee of a non-stealable generation, the
  lease holder's own included, never runs it: it refuses it `EROFS` as a row
  of its stream, after its dedup. The root sends a touched one to a live
  holder so that its stream decides it, and refuses an untouched one itself.
  The inbox drain halts a batch whose op touched a generation (or that the
  root redirected to a designee) instead of refusing it; it runs when the
  generation ends, with dedup.

At the op's deadlines the client hears the unsettled `EIO` ("in doubt",
retryable by rid), bounded by the settle's cap. This is an exception to "an
`EIO` told means the op did not and will not happen" (invariant I4) for an
unreachable non-stealable holder: if the holder ran the op, its row lands
after the `EIO`. Without it the client would be told `EROFS` for an op that
ran (I1). The simulation counts these separately
(`SWEEP-NONSTEALABLE-IN-DOUBT`, `unsettled_nonstealable_holder`) and never as
a violation, and judges every refusal of an op a non-stealable generation ran
([ADR-47](../../explanation/DECISIONS.md#adr-47-an-executor-runs-a-forward-only-under-the-generation-it-was-routed-by),
which replaced the requester's marks of
[ADR-45](../../explanation/DECISIONS.md#adr-45-an-op-sent-to-a-non-stealable-holder-is-never-refused-for-good)).

The inbox drain also keeps the late-landing rule
([ADR-49](../../explanation/DECISIONS.md#adr-49-a-late-landing-is-bounded-by-what-the-executor-itself-can-see)):
it runs an inbox op only from a GET issued less than half a settle window ago
on its own clock, matches each poll result to its op, and records a batch's key
when its PUT is issued. A settle writes its tombstones alongside itself (the
first one a freshness bound after the first deadline); only the unsettled `EIO`
and the inbox route wait for the last acknowledgement, and a failed tombstone
ends in an `EIO` labelled `isolated-from-s3`, retried in the background (six
attempts). A replay of an unacknowledged or foreign row settles and never
executes, and a stale park is dropped at the end of its tenure, at release or
at `force_lost`. An op whose client heard an unsettled `EIO` never executes
later. Route fencing (plan 46 C9, in progress) will close the remaining case
of a lease holder that is also the designee; freshness does not.
Until the holder journals its own refusals (planned), a drain read issued
before a requester's tombstone, with a deposed root redirecting beyond the
lease margin, remains a known limit.

A sticky holder's release is its own decision (`Control::StickyRelease`):
it holds new ops under the subtree for at most 5 s while it drains, waits
until the root has appended through its last row, then journals the
release row. On a hot subtree the drain may not finish; the command then
gives up at its wait limit with an error and the grants stay, and a
reissued command starts a new hold. A stream the holder's reboot stopped
cannot be released by a row: every release of it times out until the
operator ends the stream (`undelegate`) or abandons it. A refusal of a
renewal that the usable root marks as for good (an abandon, a recall, the
end of the stream) stops a sticky stream like any other; one that only
says the root cannot grant now (it is not usable) does not.

What starts a release (plan 46 M1.3 step 6; every one is the holder's own
command, with the drain and the row above):

- an operator's `constellation release [FS] [--dirs PATH ...] [--wait]`
  (control method `sticky.release`). Without a file system it acts on every
  registered file system that has a running node here; `NAME:/path` or
  `--dirs` name subtrees (default: all). With `--wait` it returns once the
  root's acknowledgement covers the release row, and exits non-zero when that
  does not happen within the core's bound (`leave_wait`); the message says
  why, for example "drop pending": a drop the holder decided holds every
  release of its stream until its record is in the log (ADR-59 part B), and
  the command can be run again. The NetworkManager dispatcher script
  (`packaging/networkmanager/50-constellation-release`) calls it before a
  planned network change;
- a clean unmount. It hands back placed grants as well: nobody renews them
  once the node is gone, and if the root goes too, its successor can end them
  only with that root's word. From its start on, the node takes no new grant (one
  that still arrives is given back unused), and as the root it makes none. A
  designation stays: only `constellation online` ends it. The release is done
  once the log has it, rows that were still here first. If the root has left,
  the node takes the released lease itself to write the end, which can make the
  unmount longer: the takeover of the lease has to finish first (up to 40 s if
  it hangs; then the lease runs out by itself, and another node waits for that).
  A root that is unmounting as well still takes a release while its last flush
  runs. If nobody takes the release in time, the unmount goes on, is not a clean
  one, names the directories and asks to keep the state directory. It does not
  wait when nobody can take it: the bucket is away (and no root answers, or an
  epoch is on), or the root has left on a store without `If-Match`, where no other
  node can have the lease. An end that was written here and is not in the log then
  stays in the journal, and the next mount sends it. It holds no change, and it
  names its own generation, so it does nothing to a later grant. (Without
  `If-Match` it waits there until the last root takes the lease again, for a
  change of its own: `status` shows one record of journal backlog on this node and
  no error.) If the grant was a placed one the unmount is a clean one, also a
  later one that still finds the end there (its log notes that): should the node
  never come back, the
  root ends the grant once its term is over, when the directory is next needed:
  about 20 s after the node was last heard, or after the root started again (up to
  26 s were seen). A sticky one has no term: the
  others cannot write there until the node is mounted again, so the unmount is not
  a clean one and names the directories;
- a suspension or a shutdown: the node takes a delay inhibitor from
  systemd-logind and holds it until its suspension sequence has released the
  grants (within logind's `InhibitDelayMaxSec`; `packaging/systemd` raises
  it). Without a system bus (a container, a host without systemd) nothing is
  taken. `CONSTELLATION_LOGIND=0` leaves logind alone;
- idleness: a subtree whose holder's own ops have not touched it for
  `CONSTELLATION_STICKY_IDLE_RELEASE_MS` (60 s; `0` disables) is released.
  The test is the handover's (ADR-56 H-I5): no parked own op and none the fast
  path admitted, with the time counted from the last own op; an op forwarded
  from another node is no activity of the holder's. It covers the root's own
  streams too ([ADR-55](../../explanation/DECISIONS.md#adr-55-a-root-with-peers-and-no-group-writes-the-subtrees-it-dominates-under-its-own-sticky-grant),
  "until they go idle"); the quarantine of
  [ADR-54](../../explanation/DECISIONS.md#adr-54-placement-grants-a-far-dominant-writer-a-sticky-subtree-and-recalls-placed-grants-only-after-a-long-dwell)
  then keeps the placement from granting it back at once;
- a handover (ADR-56), the root's own dwell and cross-subtree ops
  (ADR-55), and a leave;
- a deposition: a holder that claimed the root lease and was deposed before
  its takeover gate opened releases its stopped stream to the next root, and
  repeats the note until that root ends the generation (release reason
  `deposed`;
  [ADR-47's amendment](../../explanation/DECISIONS.md#adr-47-an-executor-runs-a-forward-only-under-the-generation-it-was-routed-by)).

Reads do not count as activity (H-I5 as specified): a read-mostly far holder
loses its local path every idle period; that costs latency only.

A holder that claims the root lease releases its non-stealable stream by
the claim itself ([ADR-60](../../explanation/DECISIONS.md#adr-60-a-claim-of-the-lease-by-a-non-stealable-holder-is-its-release-and-ends-its-stream-after-the-streams-rows)):
`StreamReleased` is journaled as the stream's next row, and the end the root
journals (`DelegateNodeEnded`) cuts at it. The end waits, for at most
`drop_held_await`, while the stream holds a drop whose record the log lacks or
one of its rows is held back from shipping (a chunk it names is lost or
pending). Counters: `claim_released`, `claim_release_rowless`,
`claim_end_waits`, `claim_end_unordered` (the wait ran out), and
`claim_own_rows_halted_non_stealable` (the takeover gate replayed the
stream's own rows by rid; the sim fails it).

**Leave ends grants first.** A node leaves the roster (`constellation leave`) only after the log has ended
every grant it holds
([ADR-61](../../explanation/DECISIONS.md#adr-61-a-node-leaves-the-roster-only-after-the-log-has-ended-every-grant-it-holds)):

- its own leave releases its streams, and is answered when the root has
  appended the release rows and journaled the end of each stream, and this
  node's journal holds no row of any stream of its own that the log lacks (a root
  deposed before it ships them leaves the only copy with the leaving node; the
  error of a leave that runs out of time names the streams and rows). The root's
  own leave does the same with its own sticky streams (ADR-55): it appends
  their release rows itself, ends them, and is answered once the rows have
  shipped. Under a
  pending drop (ADR-59 part B) the release waits for the drop's record, and a
  leave that waits past `leave_wait` aborts: the node takes grants again and
  the leave is run again;
- its own leave also succeeds only when nothing is left that would be gone
  with the node: changes not in the log, chunks not uploaded, answered
  operations waiting to run again (rows the log cut off with the end of
  their stream), and operations another node answered that the log does not
  show yet. The bulk is flushed while the mounts go on writing. Then their
  mutations wait, not run, while the node drains and looks again, for at
  most as long as a write waits for a foreign holder (two lease periods).
  If something is still left, or S3 does not answer, the leave fails and
  names it with counts, the waiting mutations go on and the node stays a
  member. Once the node has left, they fail with `EIO`, still not run.
  If S3 does not
  answer the retirement itself, nobody knows whether the node has left:
  `status` says `leave: outcome unknown, waiting for S3`, writes wait (as long
  as for a foreign holder) and then fail with `EIO`, and the node asks until
  S3 answers. Meanwhile it vouches for no other node's rows: as a backup or an
  epoch member it answers nothing, and their owner drops it like an
  unreachable backup. It then has left, or it is a member again and a late arrival of
  the old retirement is refused. A restart in between settles this first, and
  does not mount without S3.
  `--force` skips none of this. For a chunk that is lost, follow
  [When changes or contents are stuck](../../how-to-guides/operations/stuck-changes.md);
- its own leave waits, too, for what it holds for other nodes: as the root's
  backup, a delegate's backup, a member of an earlier group or a member of a
  continuation epoch it acknowledged rows on which their owners answered
  clients, and it may have the only other copy. From the leave's start it takes no more rows of the root, which drops
  it from the lease once the log or another backup has what rested on it; the
  delegates drop it once the log says that it leaves, and the root answers the
  leave only when no lease and no group names the node. The leave then waits
  until the log has every row it holds (`status` says `leaving, waits for N
  rows of node X`). The owner may go on without a backup, so its answers wait
  for the log meanwhile. A leave that runs out of time, or finds S3 silent for
  30 s, fails with the counts: the node stays a member, and its owners take it
  back as a backup without a restart. Copies whose owner is gone are never
  dropped silently: the leave is refused until a node has taken over (a write
  on this one has it do so) and shipped them. `constellation export` of a node
  that does not run counts them too, and refuses without `--force`; and a node
  id that is used up is not replaced while the directory holds such rows. After
  its own leave a node's directory holds none. A node that others retired still
  counts what its store does not know to be in the log, even if it is by now: a
  stopped node cannot tell;
- a node in a continuation epoch does not begin to leave, and one that leaves
  neither proposes an epoch nor joins one (S3 away during a leave: with
  `epoch_slack` 0 no epoch forms until the leave gives up, 30 s after it began
  to ask S3, and its first upload of what is queued comes before that). The
  leave waits until the log has all it held, when it began, of the streams it
  acknowledged as a member (noted on disk once per lease epoch, before the first
  acknowledgement, which waits for it).
  A member that acknowledged nothing can leave while the hold's owner is gone
  and nobody has taken over. The other members still name it, so a takeover
  waits for its answer, which never comes, also if it is started again. Nothing is
  lost, but no safe command to end that wait exists yet: the wait stays, report it;
  An epoch the node promised to and never heard of again counts as open until
  another member says what became of it
  ([ADR-99](../../explanation/DECISIONS.md#adr-99-a-member-leaves-a-promised-epoch-only-on-an-answer)):
  `status` names the nodes it waits for, and `leave --node-id N` here gives up
  one that is gone for good;
- `leave --node-id N` is for a node that is gone. What only that node has is
  lost with it, and no other node can say what that is: if it can come back,
  start it and run the leave there. The root refuses without `--force` a node
  that is linked or was heard from within `abandon_heard_window`, and one it
  can't judge: its own links are younger than that window, it does not know
  who its peers are, or the node publishes no P2P address. That is judged by
  P2P alone: a node that runs and reaches **only S3** (cut off from its peers)
  looks dead. Retired, it loses every change it had accepted and not shipped
  yet, so make sure that it is down;
- `leave --node-id N` on the root of a node that is gone: a sticky or
  designated grant has no expiry, so a holder the root has not heard from
  within `abandon_heard_window` (the window of `repair abandon` below) is
  refused at once with `node N holds a sticky grant on <dirs>: start it, with
  its own data folder, ...`. If N never comes back, the changes only it had,
  answered ones too, are at stake: follow
  [When changes or contents are stuck](../../how-to-guides/operations/stuck-changes.md), and run the leave again once N is back. A sticky or designated stream always needs `--force` (see
  below). Without `--force` the abandon of a placed generation refuses only
  while the root heard from the delegate or a member lately; `--force` is the operator's word that
  the node is down. A holder heard lately is asked to release, as a live node
  is. A root that took over only just has not heard from a live holder yet:
  a generation it inherited counts its holder and its strict members as heard
  at the takeover, so for `abandon_heard_window` after it the leave asks the
  holder to release and the abandon without `--force` refuses (saying that
  the root took the generation over and has not heard from the node since);
- a root that is gone is not retired by a node that is not the root: it
  refuses until a node has taken over (with the lease released it says so: a
  write on any node takes it; ADR-55 gives a root its own sticky
  streams, and a follower's table can be behind the log), and the leave is run
  on the new root, where the abandon comes first as above. When the gone
  root carries a frozen continuation epoch no node can take over: a member
  of the epoch runs the leave first, which fences the root's leases and
  leaves the epoch without retiring it (it answers "fenced, not retired
  yet"), and the leave is then run on the root that takes over;
- when the root and its listed backups are all gone for good, nobody can take
  over: the claim waits for rows only they had, and the leave of the root is
  refused on any survivor. No safe command to end that wait exists yet: the wait
  stays, report it;
- `leave --node-id N` also waits until neither the root's lease nor a
  delegate's group names the node. Whichever node runs it reads the lease in S3
  just before the retirement and refuses, with `--force` too, while that names
  N as a backup or as a member whose copy a takeover may need. The lease does
  not name the members of a continuation epoch: with delegation off, only the
  node whose own takeover waits for N's rows knows, and refuses, so run it
  there. Nor does the check see a root that lists N after it: `--force` for a
  node that still runs is not safe with delegation off. The rows it acknowledged for a node that is
  gone too are lost with it, and nobody can count them;
- the leave is a log row (`NodeLeaving`, WP6.3). A root marks a leaving node
  by journaling `NodeLeaving { node, req, leaving: true }` and acknowledges
  the node's note only once that row is durable and it lists no live
  generation of the node. Every undoing is a `leaving: false` row: the node's
  take-back, an operator's leave that fails, a root's own aborted leave, the
  node's return under a newer incarnation, and the lapse (a node heard
  after a whole `leave_note_lapse` window with no note of its leave: a
  message that is no leaving note; being heard once and then silent never
  lapses it, and an operator's mark never does). Every root, a successor
  included, refuses a grant (the operator's, the placement's, a handover's, a
  designation's) to a node whose latest row says it leaves. A delayed
  leaving note older than a take-back row is stale on every root and is
  refused, not acknowledged. Only the node's own take-back writes `false` with
  its request and makes that request stale; the lapse writes `false` below
  every request the leave can still send (the node's take-back floor, 0 if
  none), so the node's next note of the same request marks it again; the
  incarnation return ends the leave of a dead incarnation and writes
  `false(mark.req)` (or the log's row request, when that is higher), so a
  delayed note of that incarnation stays stale. The row of a node's own leave
  as the root carries an `op_id()`, like a note's request, never the driver's
  control id. A leaving node that sees its own lag forgets that it is told
  and its note: the next one carries a new request, so a root's ack of the
  old note, queued before the node was suspended, does not count the leave
  told again. A root's abort whose take-back row
  did not journal journals it again at the next look, and an operator's
  failed leave falls back to the node's own note when one came under it;
- a node with no root to tell (the lease it read is released or held by
  nobody) takes the released lease itself, with a `leave-acquire`
  acquisition, and answers as the root once its own row is durable. The
  acquisition never asks a live holder to hand the lease over, never takes an
  expired lease that was not released, and does not run in a continuation
  epoch; it is queued at most once per `leave_resend` (`stats.leave_acquires`).
  A suspended node's self-leave, or one during a continuation epoch, fails at
  its deadline with "run the leave again". The `NodeLeaving { true }` row of a
  node that retired stays in the log for good.

A designee answers its own clients' rows at once, and another node's once the
bucket (or its epoch group) holds them. Its commits reach the OS, not
the disk, so a power loss can drop the end of its journal. Nothing ends
the designation then (it renews nothing and the root never reclaims it):
after the reboot the designee journals on from what its disk kept. Its
stream therefore sends a row only once a sync has put it on the disk (one
sync per batch that holds rows no sync covered yet, a full flush of the
store done off the core thread; `status.delegation.designee_syncs`, and
`designee_sync_failures` for a sync that failed, after which the stream
backs off and asks again), so the root's cursor never passes what a restart
finds, and the next rows never take an index the root already appended
(the root skips an index at or below its cursor as appended: the log and
the designee would part). Only the designee's own clients' rows can be lost so.
Another node's op is answered only once the bucket holds its row, so a
forward whose row was lost was never answered, and its requester retries
it by rid (its own retry; nothing is replayed by a server).

### Failures

- **Delegate crashes, no backup recorded**: the root reclaims the grant after
  `ttl + margin` and ends the generation. Every row the delegate answered to
  another node is in the root's journal (the answer waited for the append);
  the clients of the rows it had not answered retry by rid through the root.
- **A lone root restarts while its delegate generations are stopped**: the
  root does not reclaim its lease on its own; a restarted or released root is
  re-claimed on demand. A delegate whose renewal was refused has stopped its
  generation, and an op it executed and parked on its stream row hears in
  doubt at its first client deadline. That settle is the demand: it
  re-adopts the lease (or claims a released one) and the op is answered from
  the log, so the cost is latency of at most one deadline and no `EIO` when
  the log answers. Measured in 2000-seed sweeps (`long-delegated` with slow
  lease reads, `delegated-epoch`): about 27 ops, no failing seed. A proactive
  re-claim was evaluated and dropped (no invariant at stake).
- **Delegate or holder restarts (crash or upgrade), and returns**: the
  read delegations its previous process granted live on in the readers, up to
  the read TTL, and the new process has forgotten them. A delegate persists a
  horizon for its read grants (`deleg_read_grant_horizon_ms`, synced before the
  grant is answered, so about one write per second of continuous strict
  reading), and a restarted holder whose horizon has not passed is
  **quarantined** ([ADR-46](../../explanation/DECISIONS.md#adr-46-a-restarted-holders-writes-wait-for-the-read-delegations-its-previous-process-granted)):
  its own writes wait, a forward is answered `Held` (the requester retries
  and spends no attempt), a strict read gets its position and no grant, and a
  release row waits. It ends when every node it asked has dropped the grants
  of the previous process (a `DelegReadVoid` with scope `Restart`, a few
  round trips with all nodes up), or when the horizon passes: one read TTL, the
  expiry margin and a second (6 s at the defaults) at most. A graceful upgrade
  of a holder with readers pays the same. A store without the key (a node from
  before this decision, a rebuilt store under an old id) waits that span once;
  a node that claimed its id at this start does not. The wait is measured from
  the stamp the previous process wrote, which carries the span it was written
  with, so lowering `CONSTELLATION_READ_DELEGATION_TTL_MS` across a restart
  does not shorten it.
- **A rebuild of the holder's replica takes a row that the log lacks** (the
  replica is rebuilt when the log was pruned past it, or after a deposition
  whose rows cannot be rolled back): the row's operation is queued to run again,
  but the stream has a hole, and the root takes no row above it. The holder
  notices the missing row, also at its start, stops the stream and releases it
  below the hole (`deleg_rows_lost_stopped`). The root ends it once a recorded
  backup, which may have the row, has answered its seal. Then every operation the
  holder had answered above the end runs again, in order. Until the end is in
  the log, `status` on the holder names the directories and the row
  (`status.delegation.sticky.streams[].lost_row`), and on the root
  `waiting_for_group` names the wait for a backup. `undelegate` answers with
  that reason instead of waiting for it.
- **Delegate crashes, with a recorded backup**: the root has the backup seal,
  drains what it holds, and continues (`delegate-crash-backup`). The
  generation is **not ended before** a member of the latest recorded group
  has answered its seal **and** the root has appended that member's sealed
  tail to its end: every row the delegate answered through the group is on
  every member, so one member's tail is the group's, and it may be nowhere
  else. A tail the root cannot append to its end yet (a row whose
  dependencies the log has not brought, a row of a newer tenure) is kept and
  appended again after every event; the generation stays `Sealing` meanwhile.
  Backups that only an older version of the group named (the delegate
  switched backups) are sealed too, once, but never waited for: their rows
  are covered by the cursor or by the later members, and a removed backup is
  usually a dead one. A recorded backup that holds nothing of the generation
  (chosen before the delegate appended anything) answers so, and the
  generation ends at the root's cursor.
- **The holder is alive and its backup was sealed**: that node takes no further
  row of the stream. A placed grant stops, and the root reclaims it. A sticky or
  designated stream never lapses, so its holder is held instead
  ([ADR-133](../../explanation/DECISIONS.md#adr-133-a-holder-whose-backup-was-sealed-goes-on-once-the-root-confirms-it)):
  it runs nothing more until the root has granted a renewal sent after that, and
  a read of the lease shows that this node was still the root when it did. Then
  it goes on with another backup, or with none. If the root is ending the stream
  (`repair abandon`), it says so and the holder stops. While S3 is away the lease
  can't be read, and the stream stays held. `status` on the holder shows it
  (`status.delegation.sticky.streams[].awaits_root`, `.sealed_backups`). A holder
  that is cut off and has not heard that its backup was sealed goes on answering
  its own clients.
- **Delegate reboots or dies with its strict backup (a double fault)**: a
  delegate that went down after its strict backup went silent, or before it
  could have noticed, leaves the operations on its generation unsettled: the
  client hears the unsettled `EIO` (in doubt, retryable by rid) until a member
  of the group answers or the operator ends the generation. There is no
  "sync on a strict backup's silence" (the delegate would flush its rows to
  the log when the backup goes quiet): it was weighed and not built, and this
  `EIO` is the documented cost of the double fault. The simulation measures
  it (`unsettled_silence`, `SWEEP-UNSETTLED-SILENCE`, by whether a member went
  silent before the delegate went down, and for how long) in the
  configurations `delegated-backup-dies-then-delegate-reboots` and its
  `-early` and `-mid` variants. Their ceilings in the ratchet
  (`m03_the_configurations_at_zero_violations_stay_there`) may only go down.
- **Delegate and its recorded backup both gone**: the generation cannot end,
  and the writes under its subtree wait for it (the root recalls before it
  executes in a subtree; nothing is answered from the missing tail).
  `constellation status` shows `delegation.gens[].waiting_for_group` for the
  generation and, under `delegation.waiting`, when the root last heard from
  the delegate (`delegate_heard_ms`: a renewal, a stream batch, a recall's
  answer, any other message, or an exchange on its link), and the members
  of its group with when each was last asked, lost (transport), answered and
  heard from at all (`heard_ms`). The root keeps the last time it heard from
  each node after the link drops, so a node cut from the root only still
  shows when it was last heard. `status` also prints the command below. `deleg_seal_waits` counts the windows and the log
  warns once a minute. The wait ends by itself as soon as a member answers
  (it may be a restarted node: its disk holds the tail) or the delegate
  renews (it is alive and holds every row it acknowledged; the seal is given
  up and the grant goes on; a delegate that rebooted since it was granted the
  generation never renews it, see "Delegate restarts" below). A root that has just taken the lease learns the
  generations from the delegation table, so the wait starts with the first
  write after the claim (the simulation's end-of-run write does that). If
  the members do not come back, change nothing, keep every data folder, don't restart or unmount anything until you have saved the logs, and follow
  [When changes or contents are stuck](../../how-to-guides/operations/stuck-changes.md). About the command that ends a generation
  (`repair abandon TARGET --gen G`), which gives data up:
  It runs on the **root** (the node whose `status` lists the generation under
  `delegation.gens`; elsewhere it is refused), and only for a generation
  that waits. It is refused while a member's tail is in hand and not yet
  appended (the group answered: it is not lost, and ending the generation
  would drop the rows of that very tail). It is also refused while the root
  has heard from the delegate or from a member of the latest group within
  `CONSTELLATION_DELEGATION_TTL_MS`: such a node may be alive and cut from
  the root only, holding rows its clients were told are committed. A root
  that took the generation over counts the delegate and the strict members as
  heard at the takeover (it has not heard from them yet, which says nothing
  of whether they are alive). The root
  alone cannot tell a dead node from a partitioned one; `--force` overrides
  that refusal. A forced
  abandon is logged at WARN with the node that was heard from and when, and
  counted (`groups_abandoned_forced`):
  `delegation.waiting` shows which members were heard from lately. It ends the generation at the root's cursor and journals
  `GroupAbandoned { epoch: 0, gen, through_known }` in the same transaction
  as the `DelegateNodeEnded` (`through_known`: the highest index of the
  group the root knew of): the log records that the decision was an
  operator's. **Consequence:** every row the delegate
  answered through the group and the root never appended is lost — the
  clients were told it was committed. They are not replayed, and a delegate
  that comes back drops them (its recall strand). An op still in a dead
  requester's inbox runs after the abandon, by rid, as a new row of the root.
  Don't use it: wait, and report it.
  Afterwards, never start a node whose changes were given up with its data
  folder: it could bring them back over newer contents. Keep the folder, and
  mount that node with a new one.
- **A sticky or designated holder that is gone**: its grant is never taken
  back by a TTL, so its subtree stays `EROFS` (at the root) and `EXDEV`
  (across it) until the holder returns or the operator ends the stream on
  the root. Don't end it yourself: change nothing, keep every data folder, don't restart or unmount anything until you have saved the logs, and follow
  [When changes or contents are stuck](../../how-to-guides/operations/stuck-changes.md). About the command (`repair abandon TARGET --node N
  [--gen G] [--force]`), which gives data up:

  (`--gen G` alone names one stream; `--node N` every live stream the root
  lists for node N, and a placed one that is not waiting for its group is
  left to its TTL and named in the answer.) A sticky or designated stream is
  refused without `--force`, whatever the root heard: its holder may be alive
  and cut off, still answering its own clients from rows the log does not
  have, and the abandon gives up every write the holder acknowledged to its
  own clients past the root's cursor. Writes it acknowledged to other nodes
  are in the bucket or on the epoch's group, and are kept. `--force` overrides that refusal. For a placed
  generation the refusals and `--force` are those of a generation waiting
  for its group, and it is refused for the
  node it runs on (`constellation release` is that). Before it ends the
  stream, the root recalls, else waits out, the read delegations the holder
  granted (plan 46 Q5, C11: no read is served under a stream's grant after
  its end): it tells every other node to drop them and ends the stream once
  they answered, or `read_delegation_ttl_ms` plus the expiry margin after the
  command (6 s at the defaults), and not before the end of the window of the
  holder's last renewal (its strict reads are served from its own replica only
  inside that window, [ADR-90](../../explanation/DECISIONS.md#adr-90-a-non-stealable-holder-reads-only-inside-its-last-renewals-window):
  at most `delegation_ttl_ms` after the stream's last renewal, plus the
  takeover slack after a fast takeover), so the command answers after that at
  the latest. The wait rests on the holder granting nothing after the command:
  the root refuses the stream's renewals meanwhile (a holder that comes back
  stops), and a returned sticky or designated holder grants no read
  delegation until the root has granted a renewal sent after its install.
  A root that is not usable for a moment (a late lease renewal) keeps the
  command waiting; only losing the lease ends it with an error. Then it ends the stream at the root's cursor and journals
  `GroupAbandoned { gen }`. **Consequence:** rows only the holder held, past
  the cursor, are lost to the log; a holder that comes back replays them by
  rid, and the ones the log refuses (the name is someone else's now) become
  `.constellation-conflict/` copies. That replay needs the node's state
  directory: deleting the directory loses those writes for good, however safe
  the abandon itself is. But do not start the node with it once the stream is
  ended: the replay could bring them back over newer contents. Keep the
  directory, and mount that node with a new one. The
  command answers once the end of the stream is on the root's disk and as safe
  as an acknowledged mutation, so a power loss cannot bring the stream back;
  "the outcome is unknown" means that it still can: look at `constellation
  delegations` before you act on it. The root then grants that node nothing
  (`delegate` is refused, a designation is not delegated) until it has heard
  from the node again
  ([ADR-90](../../explanation/DECISIONS.md#adr-90-a-non-stealable-holder-reads-only-inside-its-last-renewals-window),
  amendment of 2026-12-22). With `--force`, a holder that is alive
  but cut off from the root may still answer its own strict reads (`--cto
  strict`) until the end of its last renewal's window, which the command
  waits for; after that they fail with `EIO` (`cto.unserved`) until the log's
  end reaches it. It may still answer readers that did not get the void request
  inside that window: confirm that it is down. Under `--cto strict` every path
  step is a strict lookup, so a holder past its window also fails `open`,
  `create` and `mkdir` by path under its subtree with `EIO`; only files it
  already has open still write.
- **A peer reading under a sticky or designated stream whose holder is
  unrenewed** (a restart, a root failover or takeover gate): with `--cto
  strict` its reads wait for the holder's or the root's answer, longer than
  the 2 s read budget, up to `read_span` (the restart quarantine and takeover
  gate bound, `R + m + 2000`: [derived
  timings](../configuration.md#derived-timings)); they then fail with `EIO` (`cto.unserved`),
  never degraded from the peer's replica ([ADR-90](../../explanation/DECISIONS.md#adr-90-a-non-stealable-holder-reads-only-inside-its-last-renewals-window),
  item 5). Reads of other keys are unchanged.
- **A backup that says it holds nothing**: it is sealed, and the generation
  ends at the root's cursor, because with write-all a member that holds
  nothing proves nothing was acknowledged through the group. The exceptions
  are storage faults on the backup (a read error is no answer at all: the
  root asks again; an append it cannot persist or read back is not answered
  either, and a delegate keeps the group it knew when its table's record
  cannot be read; nor does a backup whose persisted seal flag cannot be
  read, after a restart, take or acknowledge the old delegate's appends:
  it does not answer them), a disk lost or re-provisioned under the same node id,
  and a stream cleared by a generation's end that its delegate's disk
  outlived; none is detected here.
- **The delegate's backup is new or lost rows**: the delegate re-sends
  only what it has not seen in the log. The backup's acknowledgement
  covers every row it has from the log (its applied stream index), plus
  the rows it holds contiguously above that. When the backup is behind
  the log, its answer is short; the delegate then appends again on the
  stream tick, not on every answer. A node that stops backing the root
  discards only the root's tail, never the delegate streams it backs.
- **Delegate partitioned from the root**: it stops at `sent + ttl −
  margin`, before the root may reclaim; its unstreamed rows past the cut are
  stranded: the ones nobody was answered for are dropped (their clients retry
  by rid).
- **Delegate's core stalled behind a slow disk** (a store write that holds
  the writer lock for seconds on a loaded btrfs or network volume, a log
  write blocked the same way): the delegate keeps its grant for as long as
  the stall is below `CONSTELLATION_HOLDER_STALL_MS` (15 s), because the
  off-core lane renews it meanwhile (above); its writes wait for the stall
  and nothing else, and the delegation is not lost. Before, a stall longer
  than the renewal slack (about `ttl/2 + margin`: 3.5 s at a 5 s ttl, 11 s
  at the 20 s default) lost it: the root reclaimed, the delegate lapsed,
  and every later write in the subtree went through the root, 4 to 12 times
  slower, until something delegated it again (`delegate-store-stall`). A
  stall past the hung bound is the delegate being hung, not slow: the lane
  stops there and the root reclaims, as for a dead delegate.
- **Root's core stalled behind a slow disk**: the root's P2P service
  answers the delegates' renewals itself while the core is stuck below the
  same bound ("The root's side" above), so the generations are neither
  reclaimed nor lapsed; a root hung past the bound is a dead one, and a
  lease that ends during the stall ends the grants at its cap.
- **Delegate restarts or is handed off** (a crash and remount, `daemon
  --upgrade`, a K5 engine-pod handoff: the same node identity and
  journal): it re-adopts the generations the table names for it when
  it starts, renews them at once, and re-streams its unappended rows
  from the log's index. Its writes wait for that first renewal (one
  round trip), not for the root to reclaim the grant, which used to
  hold them for about the grant's ttl (`delegate-handoff-renewal`). For
  that, a planned handoff (`daemon --upgrade`, the local handoff of an
  engine pod) closes every P2P connection with a close frame after its
  drain and before the `exec` or exit, so the root's answer travels over a
  fresh connection to the successor; before, the root answered into its
  pooled connection to the dead incarnation until its 2 s restart probe
  evicted it, and the first write after every resume waited 2.0-2.7 s.
  After a crash nothing says goodbye, and the probe still bounds the
  wait. A generation that ended meanwhile is refused at the renewal and
  dropped when the log says so. This holds for a restart on the same
  **boot** only. A delegate's commits reach the OS, not the disk, so a
  power loss or a kernel crash can drop the end of its journal: rows it
  acknowledged through its backup, or that the root's cursor covers.
  Granted again, its next rows would take their indices, overwriting
  the backup's acknowledged rows, or being skipped by the root as already
  appended. So before it uses its first grant of a generation, a delegate
  records (synced) the boot it holds it on, and a process that finds the
  generation recorded on another boot does not take it up again: it does
  not renew (`deleg_rebooted_holder`), and the root ends the generation
  by its backup's sealed tail, or at its cursor when there is no backup.
  A boot that cannot be named (no boot id) is never the same boot. A
  designee is exempt (it renews nothing, so the rule would not stop it,
  and nothing ends a designation): its stream sends only rows a sync has
  put on its disk, so the root's cursor never passes what it finds after
  a reboot and its next rows never reuse an index the root appended (see
  [Offline designations](#offline-designations)).
- **Root dies and the delegate is no backup** (no backup in budget, or
  the root dropped it before it died): only a TTL takeover replaces the
  root. The delegate's grant lapses unrenewed (above), its writes take
  the lease path, and it takes the root over once the lease is
  claimable, then ends the generation itself: within the lease TTL plus
  the 3 s a non-backup waits (`delegate-root-loss-ttl`). Before, its
  writes parked on renewals the dead root never answered, and nothing
  started the takeover (`fsync`s stuck for minutes on kind). A third
  node whose op a delegate accepted waits for the root's append; it
  takes the root over the same way (see
  [Durability and failover](durability-and-failover.md#layer-b-a-backup-within-the-rtt-budget)).
  With the delegate a listed backup, the seal-based failover applies
  (`delegate-root-loss`, `delegate-root-blackhole`).
- **Root fails over**: generations of the old root are inherited by the
  new one. The initial grant is capped by the old root's lease, so an
  inherited grant is already dead at a TTL takeover and the successor
  may reclaim at once. After a fast failover the delegates re-stream to
  the new root from the index the log already has
  (`root-failover-with-delegates`). The backup that takes over
  re-journals the predecessor's appends of delegate streams under their
  delegation origin, in the predecessor's order; if it was itself a
  delegate, its own rows of the generation, which the gate's strand took out
  ahead of the tail, go back into the journal after the tail, verbatim and
  under their stream origin `(gen, idx)`, in index order
  (`Core::reappend_own_delegate_rows`): the root's append of its own stream,
  the row the group committed and the client was answered for, not a
  re-execution by rid. A row the tail carries already is skipped by origin; a
  row of a generation the tail ends, or one that does not continue the
  stream, was never committed and its client retries by rid. The generation
  still ends at that gate, and its stream counter is then the log's index of
  it, past the re-appended rows, so the node never executes in it again.
  The strand, the tail and the re-append are one store transaction
  (`Meta::reship_epochs_at_takeover`): a crash leaves the rows where they
  were or put back, never queued for a replay by rid under a new identity.
  The mark of the end is also the gate's fence: the node's own writes in its subtree execute on the
  store directly, admitted by a mirror of the delegation table that lags the
  core by an event. A write admitted before the strand and reaching the
  store's writer lock after it is refused there (the store's `NotAdmitted`,
  nothing written) and goes through the core, whose gate parks it until the
  re-append is done. The mark is never cleared (generations are not reused).
  If the node crashes or loses the lease before its gate opens, it comes back
  as a stopped delegate that answers a recall at the log's index of the
  stream, and the next root ends it there. A generation the successor inherits is learned when its takeover gate
  opens, whichever round that is in.
  A deposed root's appends of a delegate's stream that never shipped are
  not the log's: when they leave its journal (the rebuild, a strand) the
  index it holds of the generation goes back below them, so if it takes
  the root over again it inherits the generation at the log's index and
  the delegate re-streams them.
- While any generation is live, the root does not release its lease when
  idle and declines a cooperative handoff.

#### A row whose cause was lost with its generation

Status: the cross-generation acknowledgement rule of
[ADR-39](../../explanation/DECISIONS.md#adr-39-a-delegates-group-acknowledgement-waits-for-the-rows-dependencies-on-its-other-generations)
was deleted in plan 46 M1.2 step 12.

A node holds one stream (since step 9 a grant to a node whose stream is
live grows it in place: two subtrees of one node are one generation, and a
rename between them is an ordinary op of that stream; a node that holds only
designations takes no grant the root can reclaim, and designating on a node
that holds a stealable stream recalls that stream first, a stream never
mixing grant kinds). Every row of the node's ops is therefore in one total
order with one group, and nothing is acknowledged past the stream's cut
without being in the sealed tail: a row has no dependency on an uncommitted
row of another stream of its node, so the acknowledgement waits for its own
group only (`Core::deleg_committed_prefix`; the FUSE fast path waits on the
same watermark, `DelegDurable::through`). What is left is a dependency on a
generation of another node, or on one that ended: a row whose dependency is
lost already when it is read for a batch (`deps_lost`: its generation ended
below it) stops the generation before it there, before any member holds it
(nothing at or past it goes to the backup or the root), and one lost
later aborts the acknowledgement (`Busy`, the requester retries by rid)
and stops the generation before the row (`deleg_lost_deps_stopped`). A
stop at or below a row already answered under the group would drop an
answered write: it must not happen, and is logged as an error and counted
(`deleg_lost_after_ack`, which the simulation asserts to be 0).

Both ends of the generation stop at such a row:

- The live path: the delegate never streams such a row, and its recall
  answers the row before it (read from the journal when the stream has
  not reached the row, `Meta::delegate_deps_from`); the root does not
  append one either (`deleg_append_deps_lost`; the delegate backs off 4
  stream ticks, `deleg_stream_no_progress`, and a recall drains at once
  whatever the back-off).
- The sealed tail: when the delegate is gone too and the root ends the
  generation by its backup's tail, the drain stops at the first row with a
  lost dependency (`deleg_append_deps_lost`) and ends the generation there.
  A dependency that is only not here yet (its generation not ended)
  still waits (`deleg_drain_deps_waits`).

**Tests.** Core `deleg_windows_tests::a_sealed_tail_never_appends_a_row_whose_dependency_was_lost`
(the drain); the simulation's `delegated-two-dirs-one-backed` (one node
holds two subtrees backed, writes in both at once, loses the root and
dies: no acknowledged write is lost) and the causal-cut oracle.

### What stays with the root

- Cross-subtree operations, and everything not under a delegation.
- Appending to the log, publishing commits, GC.
- Writes from a requester whose observed stream set is full.

## Commands

| Command | Meaning |
|---|---|
| `constellation delegate TARGET --to NODE [--sticky]` | delegate the directory `TARGET` to node `NODE`. Run it on the root lease holder. Refused if the directory overlaps a live delegation, is the root, or `NODE`'s stream is being recalled or holds designations or sticky grants only (and, for `--sticky`, if it holds grants that can be reclaimed: `undelegate` them first); a node that holds a delegation takes the directory into that stream (plan 46 M1.2 step 9). A sticky grant (plan 46 M1.3 step 4) is non-stealable like a designation: no TTL end, no placement recall, `EROFS` at the root and `EXDEV` across its boundary while its holder is out of reach, and its stream is `Final`. It ends by its holder's release or an operator action (`undelegate`) |
| `constellation undelegate TARGET` | recall the delegation on a directory. Refused for a designation, which only `constellation online` releases. If the holder does not answer, the delegation ends without it, and the changes that only it has are given up |
| `constellation delegations TARGET` | list the live table: directory, path, node, generation, kind |

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `CONSTELLATION_DELEGATION` | on | delegate and accept delegations |
| `CONSTELLATION_DELEGATION_TTL_MS` | lock TTL (20 s), at least `5000` | grant lifetime |
| `CONSTELLATION_DELEG_LANE` | on | the off-core renewal lane for a stuck core; `off` for A/B runs |
| `CONSTELLATION_DELEG_ROOT_LANE` | on | the root's off-core answer to a delegate's renewal while its core is stuck; `off` for A/B runs |
| `CONSTELLATION_ROOT_PROBE` | on | the root's own read of its lease object when its proof of liveness is stale (a root with a backup); `off` for A/B runs |
| `CONSTELLATION_DELEGATION_PLACEMENT` | on | automatic placement of dominated subtrees |
| `CONSTELLATION_DELEGATION_WINDOW_MS` | `30000` | placement window |
| `CONSTELLATION_DELEGATION_MIN_OPS` | `200` | rate floor per window |
| `CONSTELLATION_DELEGATION_DOMINANCE` | `70` | percent to be given a subtree |
| `CONSTELLATION_DELEGATION_LEAVE` | `50` | percent below which a placed delegation is recalled |
| `CONSTELLATION_DELEGATION_DWELL_MS` | `300000` | recall dwell |
| `CONSTELLATION_DELEGATION_STICKY_PLACEMENT` | on | a dominant far writer is granted a sticky subtree |
| `CONSTELLATION_DELEGATION_ROOT_STICKY` | on | the root itself is granted a sticky subtree it dominates while its own ops commit by the archive, a peer is evident and none could be its backup, and releases it once it is a singleton again or brings up a backup ([ADR-55](../../explanation/DECISIONS.md#adr-55-a-root-with-peers-and-no-group-writes-the-subtrees-it-dominates-under-its-own-sticky-grant)); off: its own ops wait for the archive. Needs sticky placement |
| `CONSTELLATION_STICKY_HANDOVER_TENURE_MS` | `30000` | a sticky grant is handed to a dominant writer only after it has been with its holder this long |
| `CONSTELLATION_STICKY_HANDOVER_GRACE_MS` | `5000` | a holder asked to hand a subtree over releases it at once when none of its own ops is in flight there, else once they have been idle this long (`0`: only when nothing is in flight) |
| `CONSTELLATION_STICKY_IDLE_RELEASE_MS` | `60000` | a holder releases a sticky subtree its own ops have not touched for this long (`0`: never; the root's own streams too) |
| `CONSTELLATION_DELEGATION_FAR_RTT_MS` | `20` | a link is far when every round trip of the far dwell is at least this |
| `CONSTELLATION_DELEGATION_FAR_DWELL_MS` | `30000` | how long a link must measure far |
| `CONSTELLATION_DELEGATION_COOLDOWN_MS` | `30000` | cool-down after a recall |

For the millisecond knobs `0` means the default. For `_MIN_OPS`,
`_DOMINANCE` and `_LEAVE` it is a value: `LEAVE=0` never recalls a placed delegation for its
share (only for its rate), `DOMINANCE=0` gives a subtree to its top
writer whatever the share, and `MIN_OPS=0` drops the rate floor. See
[Configuration](../configuration.md#delegation-and-placement).

## Roster and the singleton (ADR-50)

A root answers its own node's clients from its disk alone only when its
**roster object** lists no write-eligible node but itself
([ADR-50](../../explanation/DECISIONS.md#adr-50-a-root-answers-alone-only-when-one-roster-object-lists-no-write-eligible-peer)).
A root with any registered write-eligible peer, however far, unlinked or
unmounted, waits for the archive (or its backup's copy) for every op of its
own, except the ops under the subtrees it holds as its own sticky grant
([ADR-55](../../explanation/DECISIONS.md#adr-55-a-root-with-peers-and-no-group-writes-the-subtrees-it-dominates-under-its-own-sticky-grant)), which it answers `Final` at local speed.
A node that is registered and will not be
mounted again is retired with `leave`: until then the root stays off the
singleton path (`constellation status` shows `roster.write_eligible`,
`roster.heard`, whether the read is `complete` and the verdict
`roster.singleton`, and `ack.classes.archive_waits` counts the waits). A root
that holds a live generation for another node is no singleton either, and its
`DelegateStreamAck` is archive-bound when no backup is listed. The cost is
latency only: the archive wait of one S3 PUT per op batch.

## Status

`constellation status` (JSON, under `delegation`) shows `enabled`, the
table, `mine` (this node's generations, each row ending with the class its
own clients' answers wait for: `singleton`, `group`, `archive_waits` or
`final`; the rule the core last published to the fast path, so it can
lag the next answer's by one core event), `gens` (as the root: `[dir, node, gen,
cursor, until_ms, recall, ended, waiting_for_group]`; `waiting_for_group` says
the generation cannot end for want of its group's tail, see "Failures"),
`waiting` (the members of each such generation and when each was last asked,
lost and heard from), `kinds`, `backups`, and
`placement`: the busiest subtrees as `(dir, node, node_ops,
subtree_ops)`. Counters include `executed`, `fast_path_executed`, `lapsed`,
`fast_path_routed` (ops the root's fast path sent through the core because
a live delegation owned their keys, or because a row it appended for another
node had not shipped), `fast_path_fenced` (ops the delegate's
fast path sent through the core because its generation ended at this
node's takeover gate while the op waited for the store's writer lock),
`forwarded_to_delegate`, `deps_waits` (ops held for a row they depend on; at a root,
also its own-stream ops while a peer's appended row has not shipped, ADR-55),
`streamed_txs`, `appended_txs`, `append_skipped` (records of an appended
row the root's tolerant apply could not apply: the row is journaled as
streamed all the same, and the count must stay 0), `cross_subtree`, `recalls_sent`,
`recalls_drained`, `recalls_expired`, `reclaimed`, `ended`,
`renewals_off_core` (renewals the off-core lane sent while the core was
stuck in a step), `root_answers_off_core` and `root_answers_deferred` (the
root's own answers off its stuck core, and why it declined), `off_core_answers_applied`,
`grants_lost` (every grant the node gave up), of which
`lapses_during_freeze` with `last_freeze_ms` and `last_freeze_gen` (the
node's whole process was frozen) and `lapses_root_silent` with
`last_silent_gen` (a renewal sent in time was never answered by the root)
are classified: see "Grants, renewal and expiry",
`redelegated`, `deps_overflow_holds` (ops held for their deps overflow, ADR-69; 0 unless more than 8 unshipped streams are named), `refused_designated`, `released_no_row` (syncs that left another node's released stream unended because the log holds no row of it; 0 in a healthy cluster), `root_own`
(the root's own sticky grants, ADR-55: `granted`, `released_by_dwell`,
`released_for_cross_own` and `released_for_cross_forwarded` (ops across a
boundary that released the grant, by the root's own client or another node),
`answers` in its own stream, `holds` by its root path, `archive_waits_elsewhere`
(the root's own client ops in `/` or in other nodes' subtrees that waited for
the archive),
`commit_waits` and the longest in `commit_wait_ms_max`, `resumed_rows` streamed
to a later root after a deposition, `self_sends` delivered inline, `skipped`
candidates (of which `skipped_no_peer`: no peer was evident, only a lapse, an
incomplete read or no read; `skipped_backup`: a peer could back the root),
`released_singleton` (streams the root released as their holder because it is a
singleton again, also counted in `released_by_dwell`), `released_backup`
(releases of an own stream that its holder began because a backup had come up) and `inbox_refusals`), and the
placement's `place_evaluations`, `place_delegated`, `place_recalled`,
`place_skipped_cooldown`,
`place_skipped_unreachable` and `place_skipped_designated` (a node that holds
designations only, or has one pending, takes no placed grant).

Each `table` row says the grant's `kind`: `placed`, `sticky` or `designated`.
`delegation.sticky` (plan 46 M1.3 step 17) shows the non-stealable streams:
`streams` (the root lists every live one it granted, a holder the ones it
holds: `node`, `gen`, `dirs`, `paths`, `kind`, `age_ms` since the grant or the
install, `mine`, and `disk_only`: this node holds it and confirms its own
programs' changes there on its own disk, before they are in the bucket; and,
on the lease holder only, when it serves and does not reach the grant's holder,
`blocked`: `unreachable_ms` (since it last heard from the holder; if it never did,
since it first saw its own links),
`waiting_requests` (requests of this node waiting for an outcome from the
holder; there can be more after a restart) and `todo`, which `status` prints first, as a `BLOCKED:` line naming
the folder and its node), `ended` (how many times each reason ended a stream part,
every reason listed in a fixed order, zeros included) and `last_end` (`reason`,
`gen`, `dirs`, `ago_ms`). The reasons, recorded by the holder when its release
row is journaled: `idle` (the idle release), `unmount`, `suspend`, `command`
(`sticky.release`, also the network dispatcher's), `handover` (ADR-56),
`leave` (the holder's own leave), `claim` (ADR-60), `cross-own` (the root's own
grant released for an op across its boundary), `dwell` (the placement's release
of it), `singleton` (the root is a singleton again), `backup` (the root brought up a
backup, ADR-132), `unhonoured` (the
root's own grant was never honoured) and `deposed` (the holder was deposed before
its takeover gate opened and released the stream the gate stopped, ADR-47); and by the root when it ends the
generation: `abandon` (`repair abandon`), `undelegate`, `epoch` (a
continuation epoch's recall) and `leave-operator` (an operator's leave of the
holder). Nothing is recorded for a release that gave up or still waits.

## Compatibility

A file system written before plan 46 M1.2 step 1 (the removal of hash-range
splits: the `Delegate` record and the delegation table row carried a range)
must be reformatted. Decoders refuse leftover bytes, so a log, segment or
table of the old shape fails loudly instead of decoding as something else.

## Troubleshooting

### A writer's subtree is never delegated

Check `delegation.placement`: the writer needs 70% of the subtree's ops
and the subtree at least 200 ops per 30 s window. It must be connected
to the root over P2P and write-eligible, and must not hold designations
only (`place_skipped_designated`). A recently recalled directory waits out the cool-down
(`place_skipped_cooldown`).

### A rename between two directories is slow

It is cross-subtree: the root recalls both delegations first. If one
delegate is unreachable, the rename waits for its grant to expire
(`recalls_expired`).

### Writes under a subtree fail with `EROFS` or `EXDEV`

The subtree is designated offline to another node that is unreachable
(`EROFS`), or the op crosses into a designated subtree (`EXDEV`). See
`constellation designations`.

### The root's own subtree blocks after the root died

The root held a sticky grant on the subtree ([ADR-55](../../explanation/DECISIONS.md#adr-55-a-root-with-peers-and-no-group-writes-the-subtrees-it-dominates-under-its-own-sticky-grant)) and died for good
(or stays unreachable): the other nodes get `EROFS` in it, and `EXDEV` for an
op across its boundary, as for any sticky holder that is gone. Its rows are
final on its disk and are not rolled back; wait for it to return (it streams
them to the next root). If it does not, follow
[When changes or contents are stuck](../../how-to-guides/operations/stuck-changes.md). A forced `repair abandon` of that node would
give up its rows: the root's own
clients' rows past the stream's cut are replayed by rid or become conflict
copies, the operator's accepted cost. What the root answered to other nodes
is in the bucket and is kept.

### Lost nodes

A node that holds a sticky or designated grant, and does not answer, keeps its
directories: only it knows its last changes. Start it, with its own state directory. Do
not delete that directory.

The exception is a node that was replaced by a newer one: never start it again with its
old state directory, and keep that directory. See
[Do not start a replaced node again](durability-and-failover.md#do-not-start-a-replaced-node-again).

If it does not come back (also with its disk broken or gone), change nothing, keep every
data folder that exists, don't restart or unmount anything until you have saved the logs, and follow [When changes or contents are stuck](../../how-to-guides/operations/stuck-changes.md). Do not end its grant
yourself: that gives up every change that only that node had, those it confirmed to its
own programs included, `fsync` or not. The details of the command are under
[Failures](#failures).

### A generation is `waiting_for_group`

The delegate is silent, or it released its stream rowless asking for the
group's seal (capped below its unshipped appends, held on another boot and not
installed again, or restarted after a reboot; a generation the delegate never
held ends at its cut with no seal; a sticky or designated holder's release included: those
grants have no expiry to end the wait), and no member of its recorded backup
group has handed over the tail the root needs to end the generation (see
"Failures"). The wait for the seal has no time bound: it needs one live strict
member of the group, which is asked again every backup-takeover window, and
with none reachable only the operator's `abandon-group` (below) ends it. Writes
under the subtree wait. Bring the delegate or its backup back (their disks
hold the tail). The delegate comes first if the backup was replaced: do not start
[a replaced node](durability-and-failover.md#do-not-start-a-replaced-node-again) again.
The advice in the log and in `status` does not look at that. If they do not come back, follow
[When changes or contents are stuck](../../how-to-guides/operations/stuck-changes.md).

The wait that remains is inherent: a delegate that rebooted since its grant
acknowledged rows through its group before its journal was synced, so rows
above its journal may exist only on the group. When its strict backup is down
too, the outcome of an operation on that generation is unknown until the backup
returns or the operator acts, and a client waiting on it gets an `EIO` once its
settle deadline passes. After a member has answered, the root waits one
`forward_timeout_ms` for the delegate's stream to reach the release's cut
(none when the delegate never installed the generation).

### The daemon stopped with a store fault

The log ends with `store fault: aborting`, and the next start refuses the
store and names the row it could not read (`store-fault.json` in the metadata
store's directory records it). The daemon stops rather than guess who owns a
subtree ([ADR-65](../../explanation/DECISIONS.md#adr-65-a-journal-read-error-is-never-drained)).
Repair the disk, or restore the state directory's data, and start again: every
start reads the row again, and clears the record once it can. From the third
such stop within an hour on, the next start is also delayed, by 30 s to 10
minutes: the error says for how long. No command repairs
the store itself, and a start that only ships what the store still holds is not
available yet. Removing it makes the next start rebuild it from the log, and
loses the changes and file contents this node had not shipped.
`status.delegation.reads` counts the failed reads of a running daemon
(`errors`, `last_error`), and the stops of this store so far (`store_faults`,
`last_store_fault`, `last_store_fault_ms`): when one is not zero, check the
disk.

### The daemon stopped because its store takes no writes

The log ends with `writing the store: ...`, and `constellation status` says so
until the node has started again. Most often the disk of the state directory is
full. The daemon stops because it could no longer tell current contents from old
ones. Its mounts stay and answer with an error (`Transport endpoint is not
connected`), so that no program writes into the directory below.

Restart every program that has a file of the mount open or mapped. It keeps the
dead mount's files, and goes on seeing the parts that were in its memory or in
the kernel's cache without an error, although another node may have changed them
since; with FUSE passthrough that is the whole file. What it writes there is
refused with an error; a program that writes through a mapping learns of it only
from `msync` or `fsync`. That is so after every end of a daemon, also a crash or a
`kill -9`.

Free space on that disk, or repair it. A daemon that `mount` put into the
background is then started again by itself: its reaper repeats the `mount` 30 s
after the stop, and after a failed start again, with pauses that double up to 10
minutes. While less than 64 MB are free on that disk it only looks again, which
counts as a try. After 10 tries, about an hour, it gives up and says so; a daemon
that stops again within an hour of such a start goes on with that count.
`constellation status` says how the last start went and when the next one follows,
and `reaper.log` in the state directory has them all. Mounting by hand is
possible at any time and ends the reaper's starts, and so does unmounting the
dead mounts. The reaper never starts a daemon while the state directory is away
or empty, nor on another one than before (when the registry was lost, say), and not
when the passphrase was typed at the terminal or the daemon ran with `--foreground`.
Then mount again with the same state directory. A view mounted with
`--rw --ephemeral` does not come back: `status` says so, and where in the filesystem
its clone is left. A view with `--rw --clone-name` opens its clone again (by its path, as any subtree). A view you have
unmounted stays unmounted, and none is mounted over a directory that is no longer empty;
`status` names every other view that did not come back, and why. Delete nothing in the state directory: it holds the changes and
file contents this node has not shipped. What an `fsync` had confirmed is there after
the start.

### The root lease never moves

A live delegation (or a lock grant) keeps the root lease where it is.
Recall the delegations, or turn placement off, to let it move.

## FAQ

- **Does delegation change S3 traffic?** No. There is still one log;
  delegates make no S3 request for their writes, and the root's log
  PUTs carry them. Measured request counts per file were unchanged.
- **Does a single node pay anything?** No: with no peers nothing is ever
  delegated.
- **How much faster is it?** On one host, two writers in two
  directories went from about 610 files/s with a single sequencer to up
  to 950 delegated. The gain is largest when the root is far away:
  delegated writes stop paying a round trip to it.

## References

- Plan 30 §M11–§M12 ([plan](../../plans/v1/done/30-write-path-resilience-and-scale-out.md))
- [ADR-23](../../explanation/DECISIONS.md#adr-23-delegated-sub-sequencers-over-one-log)
- [`crates/authority/src/core/delegate.rs`](../../../crates/authority/src/core/delegate.rs),
  [`crates/authority/src/core/placement.rs`](../../../crates/authority/src/core/placement.rs),
  [`crates/meta/src/delegation.rs`](../../../crates/meta/src/delegation.rs),
  [`crates/meta/src/hlc.rs`](../../../crates/meta/src/hlc.rs)
- Model: `crates/model/src/delegation.rs`;
  harness: `delegated-subtrees`, `cross-subtree-rename`,
  `delegate-crash`, `marker-order`, `root-failover-with-delegates`,
  `auto-placement`, `shared-dir-multi-writer`, `delegate-root-loss`,
  `delegate-root-blackhole`, `delegate-root-loss-ttl`,
  `delegate-handoff-renewal`, `delegate-store-stall`
- [Lease placement](lease-placement.md), [Forwarded mutations](forwarded-mutations.md),
  [Cluster locks](cluster-locks.md)
