# Durability and failover

What a write's acknowledgement means, where acknowledged writes live
until S3 has them, and how the cluster keeps writing when the lease
holder or the bucket goes away (plan 30 M9–M10). Durability comes in
layers matched to the topology: nothing is added where no peer is near,
a synchronous backup is used where one is, and waiting for S3 is
opt-in.

## Table of Contents

- [Terminology](#terminology)
- [Choosing a mode](#choosing-a-mode)
- [Details](#details)
  - [What "on disk" means](#what-on-disk-means)
  - [Layer A: requesters keep what they were acknowledged](#layer-a-requesters-keep-what-they-were-acknowledged)
  - [Layer B: a backup within the RTT budget](#layer-b-a-backup-within-the-rtt-budget)
  - [Seal-based failover](#seal-based-failover)
  - [Sticky and designated holders](#sticky-and-designated-holders)
  - [Layer C: `ack=s3`](#layer-c-acks3)
  - [No client observes a tentative effect](#no-client-observes-a-tentative-effect)
  - [Pre-S3 streaming](#pre-s3-streaming)
  - [`--fsync-mode` and `--write-mode`](#--fsync-mode-and---write-mode)
  - [fsync during an S3 outage](#fsync-during-an-s3-outage)
  - [What to alert on](#what-to-alert-on)
  - [When to use `--write-mode back`](#when-to-use---write-mode-back)
  - [Flexible continuation epochs](#flexible-continuation-epochs)
  - [Epochs and fast takeovers](#epochs-and-fast-takeovers)
  - [Known limits](#known-limits)
- [Configuration](#configuration)
- [Status](#status)
- [Troubleshooting](#troubleshooting)
- [FAQ](#faq)
- [References](#references)

## Terminology

- **Holder**: the node with the root lease, which sequences and ships
  the log. A delegate (see [Delegations](delegations.md)) plays the same
  role for its subtree and picks its own backup the same way.
- **Tenure**: one holder's time under one lease epoch.
- **Acknowledgement policy** (`ack_policy` on the lease object):
  `Local`, `Backup` or `S3`. It is recorded on each tenure: `S3` when
  the filesystem's policy is `s3` (`fs create --ack-policy s3`), else
  `Backup` or `Local` depending on whether a backup is in budget.
- **Backup**: a peer that holds a synchronous copy of the holder's
  unshipped journal.
- **Seal**: a backup's persisted "epoch *e* is sealed": it refuses every
  further epoch-*e* append, so the old holder can acknowledge nothing
  more.
- **Continuation epoch**: a group of nodes that keeps writing during a
  bucket outage by moving leases among themselves over P2P.
- **Epoch slack (`f`)**: how many write-eligible nodes a continuation
  epoch may form without.
- **Promise**: a node's persisted word, published in
  `heartbeat/<node>`, that it joins no continuation epoch before a given
  time.

## Choosing a mode

| Topology | Policy | Added ack latency | Holder crashes and comes back before a takeover | Holder away past a takeover | Failover |
|---|---|---|---|---|---|
| Single node | `Local` | none | nothing lost | n/a | n/a |
| Only distant peers | `Local` | the holder waits for the archive for a write in `/` or in another node's subtrees, and answers at local speed in its own sticky subtrees ([Sticky and designated holders](#sticky-and-designated-holders); it takes them only while every peer has measured beyond the backup RTT budget for 30 s, now or when last heard, not in a gap between two backups); one S3 commit for a write another node forwards | nothing lost | nothing answered from the bucket is lost; the holder's own unshipped sticky writes stay on its disk and reach the log when it returns | lease TTL (60 s default); the holder's sticky subtrees refuse other writers until it returns or `repair abandon` |
| A peer within the RTT budget | `Backup` (automatic) | one round trip to the backup | nothing lost | nothing lost, but under `--write-mode back` the file content not uploaded yet stays on the holder's disk | detection + one CAS (≈ 1.5 s in the harness; 2.3–4.7 s from `kill -9` to a new holder on EC2, with one unexplained 60 s first failover on a fresh filesystem; see [RESULTS.md](../../../bench/remote/RESULTS.md#failover-time)) |
| `fs create --ack-policy s3`, any topology | `S3` | one S3 round trip per group commit | nothing lost | nothing lost | detection + one CAS (needs P2P) |
| S3 unreachable, a continuation epoch of two or more members | the epoch's hold (a group of the owner and one member) | one LAN round trip more than before plan 46 M1.4 (an answer waits for one member's `StreamAheadAck`); measured 0.25 to 0.44 ms at the median for a serial writer's own ops on four file systems, two nodes (see below) | nothing lost: an answer is given only once a member's store holds the row (another node's write into a sticky or designated subtree is answered on the same group) | no row lost: the member keeps the rows it acknowledged and the next claimant carries them; file content written since the last `fsync` is on the writer's disk alone until it is uploaded, in an epoch and under `--write-mode back` | as in the epoch: the hold is never deposed except by `leave` (retire); see [Flexible continuation epochs](#flexible-continuation-epochs) |
| S3 unreachable, an epoch of one member | the epoch's hold, final | none for its own node's clients; another node's write waits for the hold's end (`AwaitingArchive`) | nothing lost | nothing lost | as above |

There is no `backup` setting: `Backup` is chosen automatically when a
peer is in budget and the filesystem's policy is not `s3`. "Nothing
lost" is for the failures named in the column; power loss is covered in
[What "on disk" means](#what-on-disk-means).

## Details

### What "on disk" means

A node's metadata store commits to OS buffers (fjall
`PersistMode::Buffer`), not to stable storage. A commit survives a crash
of the process, but a power loss or kernel crash of that machine can
drop the commits the OS had not yet written back (Linux writes dirty
pages back within about 30 s by default) unless something synced them:
an `fsync()` on the mount, an orderly shutdown, or one of the syncs
below.

**Safety state is always synced.** Every write whose loss would break a
safety rule, not just lose work, is forced to stable storage before the
node acts on it:

- a promise, before its `heartbeat/` PUT, and the epoch join gate (a
  member publishes no promise);
- a continuation epoch's persisted state (the promise to a proposer,
  its membership, the hold) whenever it changes;
- a backup's seal (and a delegate backup's), before the backup refuses
  an append, starts its takeover, or acknowledges the seal (a delegate
  backup that cannot read its seal flag back takes no append and answers
  none);
- the read-grant and lock-grant horizons a restarted holder quarantines on,
  written as boot stamps (plan 43 C7a): the end on the wall clock, the span
  ahead of the write, the boot id and the raw clock's end, so that a restart
  on the same boot reads the time left on the raw clock and one after a reboot
  waits the span;
- a delegate's record of the boot on which it holds a generation's grant,
  before it uses the grant: a process that finds the record on another boot
  (a power loss may have dropped rows it acknowledged) does not take the
  generation up again, and the root ends it by its group (see
  [Delegations](delegations.md#failures));
- a designee's journal, before its stream sends the rows (one sync per
  batch that holds rows no sync covered yet, off the core thread): nothing
  ends a designation after a power loss, and the designee journals on from
  what its disk kept, so the root's cursor must never pass that, or the
  designee's next rows
  would take indices the root already appended and be skipped (see
  [Delegations](delegations.md#offline-designations)).

So a power loss can make a node forget work, never a promise it made.

**The durability contract, per layer.** What an acknowledged mutation
survives before its segment is in the bucket:

| Policy | Survives | Can be lost |
|---|---|---|
| `Local` | everything short of losing the bucket for a forwarded op (the holder answers it once its segment is in the bucket, plan 43 C2); a holder process crash for its own clients' writes | the holder's *own* clients' unshipped writes, if the holder machine loses power or its kernel crashes (they are lost together with the clients that wrote them) |
| `Backup` | the rows: any failure of the holder (process, kernel, power; [known fault](../../explanation/DECISIONS.md#adr-144-a-backup-answers-only-for-what-this-bring-up-sent-it): not if it lost power and starts again before a backup has taken over), any failure of a backup (the holder still has it, and removes the backup by lease CAS), a backup's process crash at any time | file content closed under `--write-mode back` and not uploaded yet, with the disk of the node that wrote it; and writes acknowledged within the OS write-back window if the holder **and every backup** lose power (or their kernels crash) together: a correlated failure, such as one power domain. Also if **one** backup loses power and takes over while the holder and the other backups are silent, or answer late: it cannot tell that the end of its copy is missing, and the holder and the others drop their rows that are not in the bucket yet when its takeover is in the log. The holder need not have lost power, being off is enough; [the order in which the nodes start](#after-a-power-cut-which-node-to-start-first) decides. A backup commits an append before acknowledging it but does not fsync it (an fsync per append would put a disk flush on every acknowledgement, the latency Layer B exists to avoid) |
| `S3` | everything short of losing the bucket | nothing |
| `Final` (a sticky holder, a designee, the root's own stream; `ack=local`) | everything for another node's writes (answered from the bucket or an epoch group); a holder process crash for its own clients' writes | the holder's own clients' unshipped writes, if its machine loses power or its kernel crashes (they were answered from the OS buffers) |
| `Hold` (a continuation epoch of two or more members) | the owner's failure (a member holds the row; not the content of a file it wrote since that file's last `fsync`, see [Known limits](#known-limits)) | [known fault](../../explanation/DECISIONS.md#adr-144-a-backup-answers-only-for-what-this-bring-up-sent-it): changes that the owner's disk had not written when its power went, if it starts again ([fsync during an S3 outage](#fsync-during-an-s3-outage)); the owner and the members losing power together (handled by backuploss: the write is reported lost, never wrong) |
| `Final` (a continuation epoch of one member) | as `Final` above for its own clients' writes | another node's writes are not answered until the hold ends |

**Commands.** `snapshot create`, `delete`, `hold` and `release`, `clone`,
`quota set`, `prune run` and a run of the snapshot scheduler answer by the
same table: their rows are waited for as a mutation's are, "already exists"
and "does not exist" included, since the row such an answer rests on may not
be safe yet either. `undelegate` and `repair abandon --gen` or `--node`
also sync this node's disk first, whatever the policy (`--epoch` answers
before the waiting claim goes on and has nothing to wait for). A command that waited for 30 s answers "the
outcome is unknown" (`Unavailable` over the control protocol): the change is
recorded on the holder and may take effect, or be lost with it. The message
names the command that shows which. Repeating the command waits for the same
row.

Plan 30 §3's "nothing lost" for `Backup` is the single-failure
contract: one machine, whatever happens to it ([known fault](../../explanation/DECISIONS.md#adr-144-a-backup-answers-only-for-what-this-bring-up-sent-it):
a holder that lost power and starts again before a backup has taken over). Use `ack_policy = s3`, or
`fsync()` with `--fsync-mode s3` (which also waits for writes this node
forwarded), for writes that must survive a
correlated power loss.

#### After a power cut: which node to start first

At risk are changes that a backup confirmed, that are not in the bucket yet, and
that a disk had not written when its power went (at most the OS write-back
window). A node that comes back does not know that the end of its journal, or of
its copy, is missing. The first one that runs decides: what only the other one
has is dropped when that one reads the log. This needs no bucket outage: every
confirmed change that was not in the log yet at the power cut can be among them.

**An `fsync` with `--fsync-mode local` does not protect against this.** It forces only
the disk of the node that it runs on, so that node can have the only copy, and the file
is lost for the others if that node is the one still missing when the first one starts.
The whole file can be missing. Or it is there but **empty, with size 0 and without an
error**, because its creation was in the log and the write was not. Both were seen in
runs with the bucket reachable, in either order of the start.

If the bucket was reachable the whole time, the contents are then with the node that
started **later**: its state directory lists the change, and the contents themselves are
in the bucket. (After a bucket outage nothing may list it, see the
[known fault](#fsync-during-an-s3-outage).) When both nodes run again:

1. on that node, `constellation kept-aside <fs>`: look for `create <path>` and `write <path>`
2. there too, `constellation kept-aside <fs> --export <id> --to <new file>`, with the id
   of the `write` entry. In the runs this gave back every byte.

The node that started first says "nothing pending". The list is not complete: a change
that nobody had synced can be missing on both disks, and then nothing names it. Compare
the files with a backup, sizes included. See [Kept changes](#kept-changes).

**Before you start any of the nodes, copy the whole state directory of each.** No
command shows which disk has more, and none reads the changes from a copy: the
copies keep them for a recovery by hand. Do not mount a copy beside its node, or
after it
([Restore a node's state directory](../../how-to-guides/operations/restore-a-state-directory.md)).

The node that held the lease last is the *holder*. With one backup:

| what happened | start first |
|---|---|
| the holder's process ended, or it was shut down; its machine kept its power until its disk had everything | the holder. Hold the backup back until it runs: a backup that starts without it takes over within a few seconds |
| only the holder lost power | the backup, which ran on, has every change. Leave the holder off until `status` on the backup shows that it has the lease (`lease.held` is `true`; it takes a few seconds, and needs the bucket). If the holder starts before that, it goes on with what its own disk kept |
| both lost power | no order is right in every case. The holder first loses what only the backup has, and gives the journal numbers of the lost changes to new ones. The backup first loses what only the holder has, and gives no number twice; prefer it if you know nothing more |

If a backup has taken over already, leave the old holder off until its state
directory is copied.

**If the holder's machine lost power or crashed and it came back as holder**, every other node that stayed on
may show old file contents, whatever its `status` says. Do not open, change or save
files on those nodes, and keep their state directories: such a directory can have the
only copy of changes that the node confirmed in the last seconds before the power cut
(up to about 30 s with default kernel settings); starting the node again doesn't bring
them back, `kept-aside` doesn't list all of them, and `fsck --from-log` doesn't notice
that they are missing. Some of them say so
([`status.old_contents`](#old-contents-on-a-node)). One that does not may show them all
the same: this was seen after a power cut during an S3 outage, with `status` saying
"nothing pending".

**An unmount that did not finish** says to start the node again. Do not, if another node
was the holder, its machine lost power or crashed while this node ran, and it has been the
holder again since: started again, this node can become the holder, with old contents.
Keep its state directory: it can have the only copy of changes that this node confirmed in
the last seconds before the power cut (up to about 30 s with default kernel settings);
starting the node again doesn't bring them back, `kept-aside` doesn't list all of them,
and `fsck --from-log` doesn't notice that they are missing. In every other case start it
again: it may have the only copy of what it did not upload (after a power cut, in the
order of the table below).

### Layer A: requesters keep what they were acknowledged

Always on, and free for the holder's own writes. A holder whose roster
object lists no write-eligible node but itself is a *lone* sequencer (a
singleton, [ADR-50](../../explanation/DECISIONS.md#adr-50-a-root-answers-alone-only-when-one-roster-object-lists-no-write-eligible-peer)):
it answers its own node's clients once the op is on its disk, and those
writes that never shipped come back when it returns, through the rollback and
a replay by rid (see
[Forwarded mutations](forwarded-mutations.md#speculation-and-stranded-op-recovery)).
Lone is judged as of the event that answers. A holder with a write-eligible
peer on the roster, however far, unlinked or unmounted, is not lone: it waits
for the archive (or for the backup it brings up) and never answers another
node from its disk alone; its own clients' writes under its own sticky or
designated grants are final on its disk ([ADR-54](../../explanation/DECISIONS.md#adr-54-placement-grants-a-far-dominant-writer-a-sticky-subtree-and-recalls-placed-grants-only-after-a-long-dwell),
[ADR-55](../../explanation/DECISIONS.md#adr-55-a-root-with-peers-and-no-group-writes-the-subtrees-it-dominates-under-its-own-sticky-grant)),
the accepted cost of `ack=local` (a node that will not be mounted again is retired with `leave`).
Read-only nodes do not count. An incomplete roster read means peers unknown,
which means peers. Lone is also
judged on a directory taken after the node's own last lapse (a pause, a
process freeze, a held runtime) was handed to its core: the links a root held
before it stopped cannot show that no peer came up while it was stopped, and
the snapshots that show it are queued behind the event that resumes it. After
a lapse, even a true singleton waits for the archive until the core receives a
registry read taken after it (the core asks for one in the lapse's own event,
`status.ack.lapse_rereads`; the sim answers at once when asked, else its ticker
does within 500 ms), plus one housekeeping pass (50 ms), and the FUSE fast path
does not answer alone while a lapse the lag probe reports has not been handed to the
core (a row it journaled `Lone` is then in doubt, answered through the core by
rid). Before the first snapshot nothing is known either. The cost is latency
for a singleton right after a lapse, never a wrong answer. In particular
the ops a tenure's acquisition releases, which run in the acquisition's own
event, wait for the archive when a peer is linked: one segment ship instead
of one disk write. (Before, those were answered on the disk alone in a
tenure's first 2 s, and a takeover that cut the holder off before it shipped
rolled them back with a peer that could have held them linked all along.)
Another node's forwarded op is answered only once the segment carrying it
is in the bucket (plan 43 C2: one S3 commit of latency, nothing of it on
the holder's disk alone): the holder journals its row `Archive`, a
deposition keeps the row as a member copy instead of replaying it, and a
requester that heard nothing retries the op by rid at the next holder,
which executes it once. `status.ack.lone` says whether a node answers as
a lone sequencer. Failover waits for the lease TTL.

### Layer B: a backup within the RTT budget

**Selection.** (The 2 s paces the choice of a candidate only; a linked peer
younger than that already keeps the holder from answering alone, see
[Layer A](#layer-a-requesters-keep-what-they-were-acknowledged).)
Candidates are write-eligible peers that are connected,
whose measured RTT to the holder is within
`CONSTELLATION_BACKUP_RTT_BUDGET_MS` (5 ms), and whose link has been up
for at least 2 s. The one connected longest is preferred, up to
`CONSTELLATION_BACKUPS` (1). Backups are added one at a time, at most
one reconfiguration every 3 s, except that an empty set is filled at
once. No candidate means no backup and `Local`, so a cluster whose
peers are all far away never pays a synchronous round trip.

**Append path.** The holder streams whole journal transactions to each
backup (`BackupAppend`), up to 8 appends in flight, acknowledged
cumulatively. Transactions journaled while every slot is busy ride the
next append, which is the group commit. The backup refuses appends from
a sealed epoch or an older holder, stores them in its `backup_tail`
keyspace, and replies. It trims its copy as segments ship. An idle
backup gets a heartbeat append every `CONSTELLATION_BACKUP_HEARTBEAT_MS`
(300 ms). Heartbeats never wait on S3: they continue while a slow lease
renewal leaves the lease inside its expiry margin (nothing new is
admitted then), and stop only once the lease has actually expired.
The renewal itself never waits behind the log either: a sync round
ships until the journal is empty, which under sustained writes and slow
S3 can take longer than the lease lasts, so a renewal that comes due
between two segments goes out before the next one. (It used to wait
for the round's end; the lease lapsed under a live, writing holder, and
its backup, which stops hearing heartbeats at expiry, sealed it.)

**Acknowledgement.** Under `Backup`, the holder answers a mutation
(accepted *or refused*: a refusal was evaluated against the same
unshipped state) only once every backup listed in the *committed* lease
object holds the journal through the position it was evaluated at. The
op has already executed; only its reply waits. The holder's FUSE fast
path executes its own writes the same way and then waits for their rows
to be durable before it answers. If the lease is lost during that wait
(or the wait runs out), the write is in doubt: it is resubmitted through
the authority core under the same rid, in one event that marks the rid in
doubt and submits it (`SubmitInDoubt`), so the core never sees the op
without its mark. The core then answers it from `completed` wherever the
rid already has an outcome, and executes it only if it has none. If a
deposition also queued the write's row for replay by rid, the replay and
the resubmission are the same op: whichever runs first decides it, and
the other finds that outcome and does not run again.

A stranded row that nobody acknowledged (the deposed node's own, or another
node's) is not replayed as an execution: the replay drain submits it as a
settle, which finds the rid's outcome or makes the sequencer in force journal
`Abandoned`, so the requester's retry by rid is the copy that executes. An
acknowledged row is still replayed (I5). A client that heard an unsettled `EIO`
therefore never sees its op execute later
([ADR-49](../../explanation/DECISIONS.md#adr-49-a-late-landing-is-bounded-by-what-the-executor-itself-can-see)).

**Reconfiguration.** A backup that makes no acknowledgement progress for
`CONSTELLATION_BACKUP_ACK_TIMEOUT_MS` (1 s), or whose link goes down, is
removed by a lease CAS that bumps `config_version`. Until that CAS
lands, waiting acknowledgements still need it. A new backup is first
streamed the unshipped journal, and is CASed into the lease only once
it has caught up. A reconfiguration CAS whose answer is lost (a timeout:
it may have landed) leaves the holder unsure which version S3 holds:
until it next adopts one from S3 (a renewal, a re-read), an
acknowledgement satisfies both — the held version's rule, and every node
the CAS lists (or the log). A holder whose held lease is `Local` then
acknowledges nothing on its own disk alone: a candidate the CAS may have
listed can seal it and take over with only its tail and the log. The same
holds while the CAS that lists a `Local` holder's first backup is still
out (its answer can take the S3 client's retry budget, and the candidate
may be dropped meanwhile).

A backup counts toward an acknowledgement only from the acknowledgements
of appends that carried a `config_version` listing it. A candidate that
is not listed yet drops its tail on any lease read that does not list it,
so what it acknowledged before its listing landed proves nothing about
what it keeps once listed; the holder sends it an append at the new
version as soon as the listing lands, and acknowledgements parked behind
the listing wait for that one round trip. A backup whose hold an append
created (it had dropped its tail, or never had one) says so in its
answer, and the holder restarts its count and its stream from that hold.
While a removal CAS is out, or its answer is lost, an acknowledgement
also needs the staying set — and the log, when no backup stays — whatever
the held version lists: the version S3 may hold is the one that lists
only the staying backups, which a claimant of the lease fetches nothing
from. The wait for the log lasts the CAS's flight (or, with its answer
lost, until the next lease version is adopted from S3).

A backup is removed only once every change answered so far is in the log,
or on every backup that stays. That holds across a lapse of the holder's
lease too: a holder that lost S3 and renews the same epoch still names the
backup that has the answered changes. If the holder then dies, the
claimant asks that backup for them. So while S3 takes no uploads and the
last backup is away, the backup stays in the lease and new changes wait.
The wait ends when the uploads are through (then the backup is removed) or
when the backup answers again: after a lapse the holder streams to it
again, and once it holds everything answered it simply stays. `status`
shows the wait as `ack.removal_waits` (the backups, the last answered
journal row, how long), with a line on stderr, and the holder logs one
warning when it begins. If the holder dies during the wait, the takeover
waits for the named backup.

### Seal-based failover

A backup that has heard nothing from its holder for
`CONSTELLATION_BACKUP_TAKEOVER_MS` (1.5 s):

1. re-reads the lease, and continues only if it still names that holder
   and epoch, still lists this backup, and the holder was not heard
   while it was read — unless the lease it read has expired: a holder
   stops acting a margin before its expiry, so what reached the backup
   then was sent before (the backlog of a stall of the backup's own
   runtime), and waiting another window would miss the claim grace
   below. A lease that has not expired and lists the backup continues
   only if the holder's silence, measured in the backup's attentive
   time (its own lapses discounted), is still a window or more;
   otherwise the holder is given a window again, no later than the
   lease's expiry, where the lease is read again ("Silence under host
   load" below). A backup the lease no longer lists was removed by
   a live holder (which stops appending once the removal lands, so the
   backup hears silence): it gives its role and tail up **without
   sealing**, and the holder may invite it back as a candidate in the
   same epoch. That is what happens across a `daemon --upgrade` or a K5
   handoff of the backup node: the holder drops it during the restart
   gap and brings it back once its link to the new incarnation is
   connected again (5-23 s here, or longer: the P2P link recovery
   after a peer restart is slow, an open bug; then the
   reconfiguration rate limit and the catch-up), instead of
   running without a backup for the rest of its epoch;
2. **seals**: persists and fsyncs "epoch *e* sealed", and answers
   every later epoch-*e* append with `sealed`;
3. takes the lease at epoch *e*+1 by CAS, tails S3 to head, and ships an
   epoch marker at the next log slot (a create-if-absent, which fences
   any late segment of the old holder);
4. re-applies its backup tail, deduplicated by rid, as its own journal
   (the marker records the takeover with a `TailFollowsThrough` record:
   the epoch and how far the sealed hold reached);
5. opens its view.

A node that answers an append with `sealed` (it sealed that epoch,
possibly in an earlier life) is dropped and never invited again for the
epoch, and no acknowledgement waits for it as a backup that could be
had.

**The TTL path carries the tail too (plan 43 C1-3).** A lease is also
claimed by anyone, once it ran out unrenewed and the backups' claim grace
has passed. Its group (the holder and the backups it lists) may hold rows
it acknowledged that nobody shipped, and a claim from the log alone would
lose them. So a claimant of a `Backup` lease first asks the group:

1. it sends `SealTail` for the lease's epoch and configuration version to
   the holder and to every listed backup;
2. a member persists and syncs a seal of the epoch (its group commits
   nothing more of it) and answers with what it holds, in batches. A
   backup answers its contiguous tail; a holder deposes itself (it
   acknowledges nothing of that epoch again; its unshipped rows are kept
   as a *member copy*, which also answers any later `SealTail` of the
   epoch) and answers its journal. Write-all makes any one member's
   answer complete;
3. the first member to answer is the one the tail is pulled from; the
   claim then goes on as a takeover that carries it (`TailFollowsThrough` in
   its marker), conditioned on the lease it read: a holder that renewed or
   reconfigured meanwhile fails the CAS, and the claim starts over;
4. a listed backup that holds the tail needs no fetch: it seals its role
   and claims at the expiry; a holder that sealed itself never revives
   the epoch, it claims its own lease at the next epoch with its member copy
   as the tail: at once when the lease sits at no key a sealer read (every
   CAS of a sealer it answered fails; any other claimant races on the same
   tag, and S3's If-Match decides), after the sealer's grace
   (`backup_claim_grace_ms`) when it sits at one, after a TTL when the holder
   has restarted and forgot its sealers. A holder whose renewal has landed
   with a newer key than the claimant read refuses the seal.
   At that self-reclaim the takeover gate journals the holder's rows again, in
   the order in which they ran: its committed own rows and the delegates' rows that
   it appended. The tails say where each row goes, and no row moves ahead of one
   that preceded it in the holder's journal. A moved row keeps its class
   (`Singleton`, not the tail's `Group`), what it rests on in other streams, and its
   name (`TailOf`), unless the claim's marker says that this name was never
   committed: then it is a row of the new tenure like any other.
   A moved change of a delegate may no longer apply, because what it stood on was
   confirmed nowhere and is gone. If a group confirmed it, or if that is not
   known, the takeover stays shut (`status.reship.gate_shut` says why) and the log names
   the row. Otherwise it goes back to its stream with what rests on it, and the
   delegate sends it again (`status.reship.appends_returned`).
   `stream_other_content`, `rows_left_ahead` and `tails_read_again` there must stay 0.

A member whose store cannot be read (what it holds, its tail, its seal, or
whether its journal holds rows of the epoch) does not answer a seal at all.
It neither hands over an empty tail nor says it holds nothing. A backup whose
seal cannot be read after a restart acknowledges no append until the read
succeeds.

**If no member answers, the claim waits** rather than claim without the
tail (`status.lease.waiting_for_group`; a warning once a minute; the
writes behind it wait for the lease). Start the group's nodes
([A claim waits for a lost group's tail](#a-claim-waits-for-a-lost-groups-tail)).
If they do not come back, change nothing, keep every data folder, don't restart or unmount anything until you have saved the logs, and follow
[When changes or contents are stuck](../../how-to-guides/operations/stuck-changes.md). (`repair abandon --epoch E` would make the claim go on without
the tail, with `GroupAbandoned` in its marker; the rows that group acknowledged would then be
lost, and a node whose changes were given up must never be started with its data folder again:
it could bring them back over newer
contents.) A
generation of a delegation whose delegate and recorded backup are both gone
waits the same way, and ends only by a member's tail or by
`abandon --gen G` on the root (see [Delegations](delegations.md#failures)).
The same command ends the streams of a sticky or designated holder that is
gone for good (`abandon --node N`). It needs `--force` for such a stream,
whatever the root heard of the holder: the holder may be alive and cut off,
still answering its own clients from rows the log does not have, and the
abandon gives up every write it acknowledged to its own clients past the
root's cursor (should it come back after all, it replays them, and keeps aside
those that could hit something newer:
[ADR-152](../../explanation/DECISIONS.md#adr-152-a-late-delete-or-rename-is-kept-aside-not-run)).
Writes it acknowledged to other nodes are in the bucket or on the
epoch's group, and are kept. Report it first, and confirm from elsewhere that the node is down for good. After the read delegations that
holder granted are recalled from the other nodes, or waited out
(`read_delegation_ttl_ms` plus the expiry margin), the root ends them at its
cursor.

**An inherited tail stays reachable.** A takeover that re-ships a
predecessor's tail journals its rows as its own, and until their segments
are in the log they are on its disk and in the old group's copies only.
The lease it writes names that group (`inherited_tail`) until the first
renewal or reconfiguration after its journal shipped through them; a
claimant of such a lease fetches from the listed backups (which caught up
with the whole unshipped journal) or from the holder and the old group.
The old members keep their copies as *member copies* until the log carries
the rows, which it says by the identity every re-shipped transaction opens
with (`TailOf`: the journal that first held it): not until a marker or a
lease read says something about the epoch. Without it, a successor that
died before shipping would take the last copies of acknowledged rows with
it. A holder that was sealed before that upload and takes its own lease back
names the group again, and uploads the rows from its own copy; if it has no
copy, it asks the group first.

**Nothing committed is re-executed (plan 43 C1-4).** A row whose client was
told it is committed (the group or the archive held it) is not replayed by
anyone who held it. A deposed holder rolls such rows back and keeps them as
a member copy (`status.ack.member_copies`); its clients' retries by rid find
them done in the successor's re-ship, or execute once if the group did not
hold them (a marker that reaches only through *n* drops the copy's rows past
*n*). A requester's shadow or hint answered as committed, and a transaction a
subscriber was streamed as committed, are not rolled back when the tenure
ends: they retire when the re-ship reaches them
(`status.speculation.committed_rolled_back` stays 0). Only an operator's
`repair abandon` strands them and hands the member copy to the replay
queue, the one way a committed row is re-executed.

The 1.5 s window does not adapt to S3 latency, and does not need to:
nothing on the heartbeat path touches S3 (the backup channel is P2P
only, the renewal is never starved by the ship loop, the liveness
heartbeat does not wait for the core at all), and backups are
chosen within `CONSTELLATION_BACKUP_RTT_BUDGET_MS` (5 ms), so the window
is several hundred times the link's RTT. Scaling it with the P2P RTT
would change nothing inside the budget. `slow-s3-no-seal` (1.5 s per S3
request, three minutes of writes from every node) checks that no live
holder is sealed. It does adapt to the host (see *Silence under host
load* below): the seal is safe at any threshold, so a longer window
costs only failover time, and only while a host has shown that it
stalls.

**What "heard" means: liveness off the core's step.** The holder's
appends come from its authority core, and a core step can take seconds
on an overloaded node (CPU, disk, and the metadata writes of a busy
mount all queue in front of it): its backups used to take that for death
and seal a live holder about 1.5 s in (`stress-ng-fs-nodes`, three nodes
of 44 stress-ng stressors each). So, besides the appends, the holder's
driver sends each listed backup (and a candidate being brought up) a
`HolderAlive` heartbeat every `CONSTELLATION_BACKUP_HEARTBEAT_MS`, off
the core's step (and off the daemon's shared runtime: see *Silence
under host load* below). It stops when the lease expires, when the driver
stops, and when the driver loop has made no progress for
`CONSTELLATION_HOLDER_STALL_MS` (15 s; a core step, or anything else the
driver does between waits for work): that long is a hung authority, and
its backups then seal it a takeover window later. A dead process or a
cut link stops it at once, so a crash still fails over in about 1.5 s.
A backup counts a heartbeat like an append, from the moment it
**arrived**, not from when its own core got to it: the P2P bridge
records the latest arrival of each holder's heartbeats and appends (per
holder and epoch, off the core's step), and the driver hands those
arrivals to the core immediately before it evaluates the seal watch. A
backup whose own steps take seconds therefore never reads its backlog as
the holder's silence (one sealed a live holder at `silent_ms=21872`
while the holder was sending to it). Heartbeats and lock and delegation
renewals (and the answers to a delegate's and a lock holder's own
renewals) also reach the driver on a lane of their own, served before
everything else, the driver's internal channel included. The timers
that keep a grant this node holds come next, ahead of the internal
channel: a delegate's renewal and lapse, and a lock holder's renewal
tick. A backlog of log-stream frames therefore never lapses a
delegation or a lock grant. A renewal's timeout stays on the internal
channel, so an answer queued when it fires is taken first. An owner's expiry of a grant it handed out (a
lock grant, a delegation) is handled after the renewals queued there
when it fired. The other timers that measure a peer's silence (request
and renewal timeouts, grant expiries, the log-stream watchdog) are still
handled after the ordinary peer requests that were queued before they
fired, for at most 500 ms of them, after which the timer goes back once
behind whatever else is due. A non-holder's log-stream frames stay on
the driver's internal channel in arrival order with replies and the
other timers;
the frames it has not applied yet are bounded by the holder's
per-subscriber budget (32 MiB), past which its subscription stops
reading and the holder drops it to S3 tailing, as it would anyway. The heartbeat goes out every interval whatever earlier
beats are still waiting for their answers (each waits up to 5 s; at most
as many in flight per peer as fit in that wait), so one slow answer
never silences it past the 1.5 s takeover window.

**Silence under host load.** A busy host can hold up a daemon's shared
runtime for seconds — every worker inside a blocking store call, or
simply not scheduled — without stopping the process.
`snapsched-write-overhead` sealed a live holder `silent_ms=1501` in that
way: the holder had logged nothing for 2.5 s, no slow step, no stuck
driver, because its heartbeat was a task of that runtime, and so were
the timer that sent it and the QUIC connection's driver that carried it.
Three things make such lag cost latency only:

- *The holder's heartbeat runs on a thread of its own*, with a runtime of
  its own, and sends on a P2P connection of its own (the liveness lane:
  dialed, and so driven, by that runtime), so it leaves the process
  whatever the shared runtime is doing. It still stops for a hung
  authority: when the driver loop has not woken for
  `CONSTELLATION_HOLDER_STALL_MS` since the heartbeat sent it an echo on
  its prompt lane (any wake-up answers it, so an echo queued behind a
  busy lane does not stop a working driver; a step stuck that long, a
  frozen runtime, or one starved to a slice every few seconds that
  serves nobody all fail it), when one wake-up of the loop has lasted
  that long, or when the shared runtime has run nothing for that long
  (its lag probe, below, has not ticked). Its backups then seal it a
  window later — up to four, if its beats had lately come late. What
  can hold one core step that long: a metadata write waiting for the
  store's writer lock behind a busy mount's writers, the journal's
  fsync on a stalled disk, and, under cluster locks, the wait before a
  lock position is reported for a fenced write that passed its token
  check under a grant that has since ended and is still committing
  (`Meta::settle_tagged_writes`; it holds the writer lock until it
  commits). Each is latency up to the bound; a step held past it is a
  hung authority, and its tenure is sealed, as it was before the
  heartbeat left the runtime. `status` shows how close a node's steps
  come to the bound: `ack.longest_step_ms` (and `longest_step_kind`, its
  event) since the mount, `ack.recent_longest_step_ms` over the last
  minute or two. A backup
  whose appends fail at the transport while its heartbeat answers come
  on the liveness lane is unreachable on the data lane: it is removed at
  the ordinary acknowledgement timeout, not kept the slow-backup grace.
- *A watcher does not count silence across its own lapses.* A task of
  the shared runtime (the lag probe) wakes every 50 ms and notes how
  late it woke; a lapse of at least an eighth of the takeover window
  (187 ms) is the node's own, and the driver tells the core before it
  handles anything else (a probe that is itself overdue counts as a
  lapse in progress). Beats that reached the node during a lapse are
  stamped only when its runtime gets to them — after the seal watch's
  timer, often — so silence counts from the lapse's end; but never from
  later than one window plus the lapses' own length after the holder
  was last heard, so a node that lags again and again still acts on a
  dead holder. Before the holder's first beat or append (or a read of the
  lease object) has told a backup its lease's expiry, the reach is a flat
  half window, lapses included: its read then comes at most 1.5 windows
  after the holder's last word in wall time, inside the claim grace past
  an expiry it could not know of.
- *A holder whose beats came late lately gets a longer window.* Each beat
  carries its number and the holder's send time. A beat later than its
  schedule — sent late (the holder's process was held up: its host), or
  heard late on the way there (what the watcher's own lapses held up is
  not counted: those are discounted above) — by at least the lag
  threshold lengthens the window by twice its lateness for a minute, up
  to four windows (6 s at the defaults). A beat is credited as heard no
  later than its send time plus the expiry margin, so one held for
  seconds in a retransmit queue does not keep a holder that died
  meanwhile.

Each beat also names the expiry of the lease it beats for, and the
beats stop there; so does every `BackupAppend`, which carries the expiry
of the lease the holder holds when it builds the append (the same source
as the beats'; 0 when it holds none, which a backup takes as unknown).
The backup takes the latest of what its beats and appends named and its
own last read of the lease object: all lower bounds (an epoch's expiry
only moves later), so they end the discount early, never late. The
daemon's peer service notes the expiry a beat names with the beat's
arrival stamp (and the one an append names with the append's), so the
backup knows the latest expiry any of them named even when its core is
seconds behind on the messages themselves. Within the expiry margin of
that expiry the watch counts plain silence again and reads the lease, as
it always did: silence there may be the lease ending (a holder cut from
S3 that could not renew), and a listed backup must then seal and claim
within the 3 s (twice the window) during which nobody else may claim a
`Backup` lease past its expiry — its tail holds what the holder
acknowledged but did not ship. The margin decides when the watch
*reads*, not whether an unexpired lease is *sealed* (next paragraph).

Once that expiry has passed, the watch reads the lease at once, however
recently it heard the holder (it also looks at the expiry itself, not
only a window after the last word). After a lapse of the backup's own
across the expiry, its P2P handlers stamp the holder's backlog of beats
and appends at the lapse's end, and the driver hands those stamps to the
core before the watch's timer: a window counted from them ended past the
claim grace, and another node's claim took the lease over from a log
without the backup's tail. The lease object decides: expired and still
listing the backup, its epoch is sealed (also when the holder was heard
during the read: that is the backlog, the holder stops acting a margin
before its expiry); unexpired and still listing it, the holder's silence
is judged in the backup's attentive time (its own lapses discounted, a
window plus their length at most; the window is the plain T here, without
the late-beat extension, which the margin ends), and a holder heard
within a window of that is given a window again, no later than the
lease's expiry, where the watch reads again and an expired lease is
sealed; moved on, the role ends. So a backup frozen with its holder's
lease at the margin does not seal it: on 2026-10-16 `snapsched` under a
host load of 43, the holder's core was held up 6.7 s (no renewal, its
10 s lease inside the margin) while the backup's runtime lapsed 2.9 s
with the liveness lane to it broken, and the backup, counting plain
silence (`silent_ms=3226 attentive_ms=3226`), sealed a live holder. A
seal is only ever delayed by this (ADR-12), and inside the margin the
worst case moves from at once to at the expiry, at most the margin (1 s)
later and still inside the claim grace. The appends close what used to
remain: with the liveness lane broken for the whole tenure and the
backup never having read the lease during it, no beat named the expiry,
and a backup lapsing across it counted plain silence from its last
credit, past the claim grace (the holder cut from S3 for a TTL and a
lapse of the backup's own at the expiry were all it took). A backup is
listed, and holds a role to watch for, only once an append has reached
it, and the holder sends one at least every heartbeat interval, so for
any tenure that sent it an append the expiry is known to within the
holder's last renewal. What remains is a tenure that sent this node no
append and no beat: it has nothing of the holder's to lose (the holder
acknowledges nothing a listed backup has not held), and a backup that
restarted mid-tenure starts by reading the lease. A backup that knows no
expiry when it reads still reads the lease within 1.5 windows of the
holder's last word, as before; what it reads bounds the seal by the
lease's expiry while the backup keeps lapsing, where it used to seal at
once, so it can take up to the lease's remaining TTL to fail over a dead
holder (still inside the claim grace past that expiry).

So a dead holder's backup reads the lease to seal it **at most five
windows (7.5 s at the defaults) into the silence, counted in the time the
backup itself was running** — the window, the lateness extension (three
windows at most, within a minute of a late beat), and one window more if
the backup lapsed meanwhile; the time it spent held up comes on top,
since it could not act then anyway — and exactly one window (1.5 s, as
before) when neither side has shown lag in the last minute; then the
lease read, the seal's fsync and the takeover follow as before. In wall
time that is about `(T + window) / (1 − f)` for a backup held up a
fraction `f` of the time: twice as long at half time, ten times at 90 %
(such a node is a poor successor anyway). The TTL path (60 s plus the backups' grace) is unaffected. Under
`ack=s3` the same rules apply to the subscribers that watch the holder
(below). None of it is a safety input: the seal and the log-slot CAS
fence at any window, and nothing the holder does — its strict-read
freshness rule, its grants — relies on the window being short.

The heartbeat also tells the holder whether its backups are alive: a
backup answers it with whether its own authority driver is progressing
(waiting for work, or in a wake-up that started within half of
`CONSTELLATION_BACKUP_SLOW_MAX_MS`). Such a backup that is slow to
acknowledge (a loaded node whose core takes seconds over a step) is kept
for up to `CONSTELLATION_BACKUP_SLOW_MAX_MS` (10 s) without
acknowledgement progress, and an append waits that long for its answer.
Before, an append's answer was abandoned after
`CONSTELLATION_BACKUP_ACK_TIMEOUT_MS` (1 s) and the backup dropped for
making no progress: under `stress-ng-fs-nodes` the holder dropped and
re-added candidates every second or two and had no backup most of the
time, so every acknowledgement waited for S3. A backup that does not
answer the heartbeat (dead, cut off), that answers that its driver is
stuck, or that answers appends short (alive but stuck), still goes after
the ack timeout. A candidate that times out is not brought up again for
a while — the reconfiguration rate limit doubled per consecutive timeout
(6 s, 12 s, ... at most a minute) — so another peer goes first and the
holder does not re-stream the journal from zero to the same loaded node
every few seconds; a candidate that makes it into the set starts over,
and so does one that has not timed out for a minute past its last
backoff.

A backup the holder dropped (a candidate that timed out, a committed
backup reconfigured out) used to keep watching and seal the live holder
1.5 s later, harmlessly but for good (a sealed node is never invited back
for the epoch). The holder now keeps telling it for 10 s that it was
dropped (`HolderAlive` with `listed: false`), and the backup drops its
role and tail instead. The dismissal names the **candidacy** it ends:
each bring-up of a backup gets a fresh one (time-based, so a restarted
holder's never repeats), carried in every `BackupAppend`, and a backup
applies a dismissal only to the candidacy it is backing under. A node
dropped and brought up again within the 10 s is therefore never wiped by
the old candidacy's dismissal still in flight — the holder counts the new
candidacy's acknowledgements from zero, and those stand for the tail the
backup holds now. A lost dismissal leaves the old behaviour.

A backup that restarts with its role persisted does not count its own
downtime as the holder's silence: silence counts from the moment its
P2P link to the holder is up. Until then it re-reads the lease every
`CONSTELLATION_BACKUP_TAKEOVER_MS` and seals and takes over only a lease
that has expired (a holder that stopped renewing).

Why it is safe: the old holder needs every listed backup to acknowledge
anything it acknowledges, so after the seal it can acknowledge nothing,
whether it is dead, slow, or only cut off from this backup. A backup's
takeover CAS and the holder's CAS removing that backup are on the same
lease version, so exactly one wins. None of the timeouts decides safety;
they only decide when to try.

**What a seal's successor waits for.** The old holder's *clients* may
still honour what it granted: a strict-read delegation, a lock grant, a
write delegation. A successor that took a lease over by a seal or an
`ack=s3` takeover, and whose predecessor served strict reads or locks
(the lease's `granted_delegations` mark, set before the first answer, or
at once on a takeover that itself waits out such a predecessor's grants:
see below),
therefore acknowledges no mutation, and grants no new lock, until its own
marker time plus the takeover window plus the grant's TTL plus two expiry
margins: the read-delegation TTL (plus the write delegations' reclaim
horizon when some were live) for acknowledgements, the longer of the
read-delegation and lock TTLs for new lock grants (about 8.5 s and
23.5 s at the defaults, plus the reclaim horizon when write delegations
were live). The bound counts only the successor's own elapsed time. It is
never shortened to the old lease's expiry read against the successor's
clock: that expiry is a stamp of the old holder's clock, and a successor
whose clock runs ahead of it by more than the lease has left would read it
as past and wait for nothing while the old holder's grants were still
honoured. Nor does the successor's reading of that expiry decide whether
the takeover was a fast one: a seal or an `ack=s3` takeover is, whatever
its clock says. (Since plan 43 C7b the same holds for a TTL takeover that
is not permitted: the claimant waited a holder's TTL of its own wait clock
from its first read of the lease's current renewal key, so the old holder's
window is over in true time and no floor is needed.)

**The seal watch judges the holder's lease on the backup's own clock** (plan 43
C7b). A backup places where the holder's lease ends on its own wait clock from
what the holder's beats and appends name, as readings of the holder's own wait
clock: when each was sent and where its lease ends. The end is the highest end
named plus the least `arrival − sent` among the latest arrivals of that holder
clock (the arrival stamped least late, as for the successor's cap below); a
restarted holder is a new clock and starts afresh. A lease the backup read
whose renewal no beat or append named is alive until its first sight plus the
holder's TTL. So a backup whose wall clock is ahead of the holder's no longer
reads a live holder's lease as past at every renewal and seals it (the sim's
`backup-locks-ahead`, a backup 8 s ahead, measures it), and one behind seals at
the holder's end, not later.
One wall hint is left, for a backup that has heard nothing of the holder since
it started: until a beat or an append has placed the end, the end is the
earlier of its first sight plus the TTL and the lease object's wall expiry
mapped onto the wait clock. It decides when to read the lease and when an
object counts as ended, in the direction where a mistake is safe (a seal is
fenced by the log slot's CAS and the successor's floor); it never decides a
claim. A backup that restarted while the holder died, with a wall seconds
behind, seals after a node that watched the holder has claimed by TTL; the tail
it holds is no longer lost, because a TTL successor of a backed lease fetches
the tail (plan 43 C1-3; the sim's `backup-strict` seeds 551 and 909 are the
witnesses).

**The cold-claim wait.** A node claims a live-looking lease by TTL only after
it has watched the lease's renewal key unchanged for the holder's TTL on its
own wait clock (`DESIGN.md` §5; the body's `ttl_ms`). The crash-to-claim time
of a node that read the lease before the crash is the old one (the holder's
last renewal plus a TTL, less the time since that read); one that first reads
it after the crash waits one TTL from that read (about 60 s at the defaults),
the price of judging by a duration only this node measured, which no offset
between it and the holder can change. A lease marked released or fenced is
claimable at once, a listed backup's seal is not delayed, and under
`ack=s3` the permit's window ("no renewal for `backup_takeover_ms`") counts
from the first read of the key too, at most 1.5 s at the defaults. Node
restarts forget the observation (a restarted claimant is a cold one).

**The old holder's own heartbeat can end the wait earlier.** Everything
the old holder answered or granted is capped by its lease (strict answers
only while the lease is usable, grants and renewals to the expiry less a
margin, their holders honouring them from their own send less another
margin), so nothing it answered is honoured once its own clock reads the
expiry of the lease it held. Its off-core heartbeat (every
`backup_heartbeat_ms`, to its backups, or to its stream subscribers under
`ack=s3`) carries the holder's **wait clock** when it was sent, the end
of the lease it holds on that clock and the guard (below) on it too,
with the id of that clock (a restarted holder is a new process with a new
clock) (no wall expiry: since plan 43 C7b nothing the heartbeat or an append
carries is a stamp of the holder's wall clock). The lease
object itself carries the same end on the holder's wait clock
(`holder_wait_ms`), beside the end it honours on its honour clock
(`holder_expires_ms`) and the clock id (`holder_clock`) it was written
under. Each beat is stamped on arrival with the successor's wait clock:
each beat says the holder's clock read the one value no later than the
successor's read the other. The successor therefore ends its wait at the earlier of
the bound and `X + min(arrival − sent) + one margin`, where `X` is the
latest of the expiry of the lease it replaced, the expiries the beats
named, and what the beats named as the holder's *guard*, and `min` is over
the beats sent within 250 margins of `X` (so the two clocks' rates, within
1 000 ppm, cannot drift apart by more than half a margin over the span);
if that has passed when its marker lands, there is no wait at all. The
wait, and the quarantines and graces it sets, run on the successor's **wait
clock** (plan 43 C7-H1): a forward step of its wall clock does not end them
early and a backward one does not lengthen them. The
guard is what the holder itself waits out and its lease does not cap: its
own takeover floor (which can be longer than its lease: 23.5 s against a
20 s lease at the defaults), a released takeover's lock grace, a
restart's quarantine, a subtree grace, the grants it made under a
continuation epoch's hold (a lock or delegation ttl can be longer than the
lease's); while its takeover gate is pending the guard is unknown, and one
such beat heard in an epoch disables the cap for the whole epoch (the
successor takes the maximum over the beats). The cap uses the beat's
arrival stamp on the successor's clock, never the credit the seal watch
gives it (`min(arrival, sent + margin)`, an instant of the holder's
clock). It is a difference on one clock added to a stamp of the other, so
it needs a bounded clock *rate*, not a bounded offset. The successor keeps
the beats' terms per holder clock id (at most two) and takes the latest
`X + min(arrival − sent)` over the ids, so an earlier incarnation's beats
still count and two clocks' values are never mixed; `X` takes the replaced
lease's own wait-clock end for the clock id that wrote it, and a replaced lease
none of the beats' clocks wrote has no cap (the bound). A holder's wall
step does not disturb the beats' differences: the holder's wait clock
ignores a wall step in both directions and never over-counts real time, so
`end − sent` never under-estimates the time the lease has left, whatever the
holder's wall clock did between its last lease renewal and the seal. (The
honour clock would not do: it counts a forward step as elapsed time that
the clocks of the holder's grantees, which did not step, never saw. The
beats and the lease's end were on it in the first two commits of plan 43
C7-H1, and a forward step of the holder after its last renewal made the cap
early by the step for grants made before it, until the holder's next
renewal: a step over about three margins gave two nodes a conflicting lock,
or a reader a stale strict answer. Stamping them on the wait clock closed
it.) The only cost is conservative: a holder suspended or paused between
its last renewal and the seal leaves a later cap. Counting from the
last renewal the successor saw instead would be unsafe: the holder's other
proofs of S3 liveness (segment runs and puts, a lease read) are invisible
to the successor, and the holder answers within the takeover window of
any of them. The beats are in memory: a successor that restarted has none
and waits the bound.

A tenure that waits out its predecessor's grants is one its own successor
must wait out, even if it serves nothing first. The claim CAS of a
takeover that arms a floor (a seal or an `ack=s3` takeover of a marked
tenure) therefore writes the new lease already marked, and so does the
claim of a released lease that says its tenure left lock grants behind (a
release marks its lease exactly when the lock table holds a grant record,
live or expired but still renewable, a grant moved toward a delegate or a
grace; the taker of a released lease so marked grants no lock for a grace
of its own, the taker of an unmarked one grants at once, and the mark of
the lease being released is not carried over). A
second seal inside the first successor's floor, before it had granted
anything itself, found an unmarked lease and armed no floor, and the grants
the first floor protected (those of the tenure before, which the lock
mirror had not carried) were open to conflicting ones. A handoff that
left nothing live behind releases an unmarked lease, however the tenure
before it was marked: a seal of its taker waits for nothing.

A claim CAS cannot know every duty its tenure stands on. A node that
re-claims its own released lease waits out the grants it let go (no
takeover, so nothing inherited: the claim writes an unmarked lease, and the
dropped grants are in no table to be mirrored to a backup listed later); a
restarted node waits out its previous incarnation's grants; a `Local`
tenure admits reclaims that no mirror carries to a backup added after them.
Each is F-a0's hole once that tenure lists a backup, is cut from S3 and is
sealed before its next mark CAS: the sealer arms no floor and grants over
grants still honoured. A tenure therefore marks its lease when it becomes
sealable with such a duty live: in the claim CAS under `ack=s3`, else in
the reconfiguration CAS that lists its first backup, a duty being a live or
revivable lock record, a live write delegation, a grace or quarantine, a
floor, a read grant or read quarantine, or a grant made under an epoch's
hold. While that
reconfiguration is out, lock renewals and reclaims are held; they go once the lease is marked.
A tenure with nothing of the kind live at its first listing (the start-up
and handoff case) stays unmarked, so a seal of it still waits for nothing.

A mark inherited or written for a duty does not outlive it. Once the
tenure's floor has passed and nothing it stood on is live (no grant record,
live or expired, no grace or quarantine, no read grant, no delegation, no
answer held) and the tenure has granted and answered nothing itself, its
housekeeping clears the mark by CAS, so a seal of it arms no floor and a
chain of seals stops paying one each. Marks the tenure made for its own
grants and answers, and `strict_mounts`', are not cleared. Nothing is
granted, renewed or served while the clear is out, a clear whose outcome is
unknown is read back before anything is answered, and the next grant or
renewal marks again before it is answered, so a seal racing the clear only
over-waits (it replaced the marked version) or finds nothing live.

The cost: a takeover in the last seconds of the old lease waits the whole
bound where it used to wait only until the expiry, unless the old holder
was beating, and so does a takeover after the lease ran out of a holder
cut from S3 but alive on P2P (its backup seals at the expiry it reads,
which used to be a TTL takeover with no wait at all) — except that the
holder, alive, beat until its lease ended, so the successor's wait ends
about one margin after it: in the harness, the first acknowledged write
and the first new lock grant come about a second after the takeover
instead of 8.5 s and 23.5 s after it. A holder that died or lost P2P
mid-lease sent no beats after that, but the lease it held still ends where
it ends: the successor's wait is the earlier of the bound and the end of
that lease as the last beats placed it, so a crash with more than the
bound left on a 60 s lease still waits the bound (8.5 s and 23.5 s at the
defaults) and one in the lease's last seconds waits only until it ends.
While the wait lasts, a non-blocking lock request on a free file waits for
the grace meanwhile, on a thread of the mount's pool, and is granted at its
end (`EAGAIN` only after 112.5 s with the defaults, `EINTR` on a signal;
with a holder cut from S3 the wait begins at the stale owner and lasts 37
to 61 s at the production lease; see [Cluster
locks](cluster-locks.md#waiting-for-a-grace)); a request that a
ring-transport mount has no queue entry to wait on is answered at once,
as before. Only a tenure that served strict reads or locks costs its
successor anything.

The successor keeps the lease through its takeover gate and until both
waits have passed: it does not idle-release it to a node that wants it,
nor serve a peer's handoff request or a continuation epoch's flush
release. An operator's flush (`leave`, a suspension) and a shutdown
(unmount, stop, the in-place upgrade's handover) are parked *before they
start*: nothing is uploaded, shipped or published for them until the gate
and the floor are over (the rounds still ship, and the node serves as
before), then the flush runs and releases. So a `leave` or an unmount
right after a seal takes up to the floor's remainder longer (23.5 s, or
29.5 s with write delegations, at the defaults; 8.5 s and 14.5 s with
locks off; about a margin after a holder that was beating to the end of its
lease). The in-place upgrade waits for it *before it detaches the
views*, which keep serving meanwhile: only the drain that follows stalls
the applications, as without a seal; and it waits out a floor in full,
so that the lease is not released inside it and the new image starts with
none to carry (should it start inside one, it restores it: the floor is
persisted, below). The floor is never given up on.
A takeover gate that stays pending is: after a fixed 40 s cap (the gate
only) a shutdown or `stop` ends without releasing, and the lease lapses by
its TTL, which outlasts the floor, so the next holder takes it over by TTL
or seal; a `leave` or a suspension reports that the release did not happen
and the node, which keeps renewing, releases the lease at an idle round
once the gate is over. Releasing inside the floor would hand the lease to
a node that starts without it (a released lease is no fast takeover), and
a lease released inside the gate left the log naming the releaser root of
delegations its delegates could no longer use.

A shutdown that has rows to ship and finds its lease too close to the end to
ship under it (within the expiry margin: the renewal was late) renews it first,
in the same epoch. When the CAS loses, the lease is read once: with nothing but
another node's wish for the lease (`wanted_by`) or this node's own change of the
backup set or a mark added, the CAS goes once more and keeps both. It renews a
lease that is due for renewal also before it waits for a delegate it is
recalling: only a root with a usable lease can take the delegate's last rows.
(Where that renewal fails with time left on the lease, it goes on under it.) In
every other case nothing is shipped: the rows stay on
this node's disk for its next start, and the unmount does not answer clean.

A node that stops with changes that only its disk has writes a note of it into
its registry record: `status` on the other nodes shows it under `unsent_nodes`,
with the time and the number of changes. It counts the node's
[kept changes](#kept-changes) apart: nobody sends those. A crash, or S3 being away as the node
stops, can leave such changes without this note. The node takes the note back
once it runs again and the changes are in S3; a node that is retired meanwhile
keeps it. The next start of the node (also the one of an in-place upgrade) warns
that it carried these changes over and is sending them, and logs a line once S3
has them. While they cannot be sent it says so after a minute, and then every
ten. If one of them had to be run again (it may be a conflict copy now), the note
stays until a moment in which none of the daemon's own operations (access times,
snapshots) waits for S3: on a node that never has such a moment it stays,
although the changes are in S3.

The floor survives a restart (plan 43 C7a, Appendix B row 14). It counts
from the marker and used to live in memory, so a successor that stopped
inside it re-adopted its own lease with none and answered, granted and
acknowledged inside the predecessor's window. Now the three ends of the floor
(the read-grant horizon and the lock-grant horizon, which a restart waits out
as the quarantines of its own grants, and the floor itself, which keeps the
lease from being released) are written, as boot stamps, when the marker lands;
a restart on the same boot reads the time left on the raw clock, a reboot
waits the span written. A fast takeover of a tenure that granted also records
the epoch its claim writes (`takeover_floor_pending`) *before* the claim CAS
goes out, and removes it once the three are durable: the window between the
CAS and the marker has no stamp to read, and a successor restarted in it
re-adopts its own lease at that epoch, which owes the floor, counted from the
re-adoption's own marker and with no beat cap (the predecessor's beats are
gone). The cost is one synchronous write before such a claim CAS (an fsync) and
two when the marker lands; a takeover by TTL records and removes the mark too.

`ack_floor_waits` counts the waits, and the log line "took a lease over by
seal or ack=s3 from a tenure that served strict reads or locks" carries
the wait in `wait_ms`.

A node that is not listed as a backup must wait 3 s (twice the takeover
time) past a `Backup` lease's expiry before it may claim it, so a listed
backup gets there first. A new tenure starts with no backups and picks
them again. A write-back file whose chunks never reached S3 before the
holder died is held (see [Write-path hygiene](write-path-hygiene.md)),
not published naming missing chunks.

Without a listed backup (none in budget, or the holder dropped it
before it died), the dead holder is replaced by a TTL takeover, which
the lease path starts. A node with an op the holder (or a delegate
whose stream the holder appends) already accepted, and that waits
longer than `CONSTELLATION_INBOX_P2P_GRACE_MS` (3 s) for the log to
carry it, reads the lease from the sync round and takes it over once it
is claimable ("ops wait for a root whose lease ran out: taking the root
over"). A lease it last saw live is not read again before the expiry it
showed, so a slow but live holder costs about one read per renewal, and
a suspended node reads nothing. A live holder's lease is never
claimable, and nothing is asked of a live holder: the takeover neither
registers in `wanted_by` nor requests a handoff, even when its own read
finds the holder renewed. Such an op used to wait for its client
deadline (2 × TTL) and end in doubt first. A delegate's own writes take
the lease path once its unrenewed grant lapses (see
[Delegations](delegations.md#failures)). A delegate whose generation the
root reclaimed meanwhile takes a new generation only once the segment
ending the old one has stranded its rows past the cut (replayed by rid),
even when the root's stream brought the end and the new grant earlier: an
op of the new generation never executes on a row the log will not carry.

A holder that is deposed (paused or partitioned past its lease while a
backup or another node took over) answers no application mutation with
`EIO` for that: a mutation issued on it before its recovery has run is
forwarded to the new holder after the recovery, behind the node's own
stranded writes, never refused (see
[Forwarded mutations](forwarded-mutations.md#speculation-and-stranded-op-recovery)).

### Sticky and designated holders

A *sticky* grant (placement's, for a far writer or for the root's own
subtrees, or `delegate --sticky`) and a designation (`constellation offline`)
are non-stealable: no TTL, seal or takeover moves the subtree away from its
holder ([Delegations](delegations.md#automatic-placement)). Its own clients'
writes are final on its disk, so failover does not apply to the subtree; it
ends one of these ways:

- the holder releases it: idle (60 s without an op of its own), clean
  unmount, suspension or shutdown, `constellation release`, a handover to the
  dominant writer, its own leave, or its claim of the root lease
  ([ADR-60](../../explanation/DECISIONS.md#adr-60-a-claim-of-the-lease-by-a-non-stealable-holder-is-its-release-and-ends-its-stream-after-the-streams-rows)).
  A release that has to recall read delegations first writes `ReleaseCut`,
  where the holder stops executing and the root answers settles
  ([ADR-64](../../explanation/DECISIONS.md#adr-64-a-release-cuts-first-the-holders-stop-is-a-stream-row-and-settles-are-answered-there));
- the operator ends it: `undelegate`, `online` for a designation, or
  for a holder that does not come back, see
  [When changes or contents are stuck](../../how-to-guides/operations/stuck-changes.md) ([Delegations](delegations.md#failures));
- a continuation epoch opens: the root recalls every live stream.

While the holder is down or out of reach, other nodes' writes under the
subtree fail (`EROFS`, `EXDEV` across it). A write another node forwarded to it
may end in an `EIO` that means "outcome unknown": it may still take effect
([ADR-75](../../explanation/DECISIONS.md#adr-75-an-eio-from-a-forwarded-write-may-still-land-a-holder-dark-from-its-commit-past-the-requesters-deadline)).
The settle of such a write is held while the root answers it as alive and
undecided
([ADR-77](../../explanation/DECISIONS.md#adr-77-under-acks3-an-unsettled-end-for-a-non-stealable-holders-row-is-held-while-the-root-is-alive-and-undecided)).

### Layer C: `ack=s3`

A filesystem created with `fs create --ack-policy s3` (or with
`CONSTELLATION_ACK=s3` in the environment of `fs create`) makes every
acknowledgement wait until the record's segment is CAS-created in the
log. Sync rounds group-commit whatever is waiting. No backups are used.

The lease then records `ack_policy = S3`, and any peer may take it over
when the holder falls silent for `CONSTELLATION_BACKUP_TAKEOVER_MS`,
before the TTL: every acknowledged record is in a log slot below the
taker's epoch marker, and the marker's create-if-absent fences the old
holder. Silence is read from the holder's log stream (it heartbeats the
stream), so fast takeover needs P2P. With P2P off, `ack=s3` still gives
S3 durability but fails over at the TTL. The stream's frames, its
heartbeat included, come from the holder's core: a single 1.5 s step (a
busy host) used to silence it and hand the lease to the first
subscriber that looked. The holder's off-core heartbeat (see *Silence
under host load* above) now also goes to its subscribers, a beat counts
like a frame on a live subscription, and silence is measured as for the
seal watch (not across the watcher's own lapses, a longer window after
late beats); without a live subscription the link decides, as before.

The policy is the filesystem's, fixed at creation, and every mount runs
with it. There is no per-mount `--ack`: what an acknowledgement means is
decided by the sequencer that gives it (the tenure's `ack_policy`), so a
per-mount setting could only ever apply to the tenures its own mount
acquired, and a node asking for `s3` while forwarding to a `local`
holder would have got `local` acknowledgements. `CONSTELLATION_ACK` is
only `fs create`'s default; a mount whose environment sets it to
something else logs a warning and uses the filesystem's policy.

### No client observes a tentative effect

Under `Backup` and `S3`, the holder's reads, and its answers to other
clients' ops, wait for any unshipped rows they would observe to become
durable. So no client of any node sees an effect that a failover could
roll back: for example, a holder never refuses another node's
`create f2` with `EEXIST` because of a rename it has acknowledged but
could still lose.

### Pre-S3 streaming

Under `Backup`, once a batch is backup-acknowledged the holder streams it
to its log-stream subscribers ahead of S3 (`StreamAhead`), backups
included, at most every 5 ms. Subscribers apply it as speculation, which
retires when the segment arrives and is rolled back if a takeover
strands it. Visibility no longer waits for S3.
`CONSTELLATION_PRE_S3_STREAMING=0` turns it off.

The stream stops before a transaction whose manifest names a chunk that
is not in S3 yet (a write-back close, see below): a subscriber could
fetch its bytes from nowhere, since dirty chunks are never served. That
transaction and what follows it reach subscribers with the segment,
whose ship waits for the chunks, or with a later stream once they are
up. The node that forwarded such a manifest is the exception: it has the
bytes, so it is streamed past it. A batch that arrives before the
segment it follows (the two travel on different streams) waits for that
segment instead of being dropped. So does one that does not follow what
the subscriber holds (it arrived while a job had the replica's cursor,
or an earlier batch was lost): the holder streams each transaction only
once, so dropping it left the subscriber behind the stream, seeing every
later write through S3 until the writer paused. It waits until a segment
closes the gap and is installed then.

A continuation epoch's hold owner streams its journal the same way, as
it grows (its writes are acknowledged on its disk alone), to the members
that keep following its log stream. The chunk rule is lifted there: no
chunk can reach S3 before the close, and the members serve one another
their dirty chunks while the epoch is open. A member that (re)subscribes
gets the epoch journal from its start again. See
[Flexible continuation epochs](#flexible-continuation-epochs).

### `--fsync-mode` and `--write-mode`

These are older, per-mount knobs that combine with the policies above:

- `--fsync-mode local` (default): `fsync()` (and `fdatasync()`) uploads
  every chunk of the file still queued on this node — whoever wrote it,
  through whichever descriptor, including writers that already closed it
  under `--write-mode back` — forces the node's metadata store to disk and
  nudges the shipper. Concurrent `fsync`s share the store's journal sync:
  each waits for one whose flush of the journal came after the call (at
  most the one in flight and the next), so the journal sees one sync for
  many callers and commits do not queue behind each of them (finding 14).
  The file's data is then in the bucket; its latest
  manifest is as durable as the ack policy makes this node's journal: if this node and
  its backup lose power together, the file can be missing or empty afterwards
  ([which node to start first](#after-a-power-cut-which-node-to-start-first)).
  `--fsync-mode s3`: `fsync()` also waits until the journal up to the call
  (the file's records) is in the bucket, and every write this node was
  answered for by another sequencer (a sticky or designated holder, a placed
  delegate, the root, its backup group included) is in the log it applied,
  as acknowledged. It is the per-call form of Layer C: `--fsync-mode s3` is
  `ack=s3` for the calls that use it. A write that was refused or became a
  conflict copy after it was acknowledged, by another sequencer or by this node
  itself as the holder of the lease, fails the fsync with `EIO`. The fsync waits
  as long as that write's sequencer cannot reach the bucket.
- In both modes a change that was acknowledged can still be refused later. This
  does not happen in normal operation: a lease that is released or handed over
  ships everything first. It takes a crash, a long pause or an outage in which
  another node took over before the change was in the bucket, and then normally
  another node that changed the same thing meanwhile. The change is then undone,
  what was written is kept as a conflict copy, and the node logs an error. Each
  description that had the file open when the node learned of it gets `EIO` at its
  next `fsync()` or `close()`, once; for a create or a hard link, that is the new or
  the linked file as well. A program that closed the file before is not told, nor
  one that opened it after under `local`. Under `s3` the loss is also on record
  until an `fsync()` has reported it, across a restart: the first `fsync()` of the
  file by any program fails, also of one that opened it later, and a description
  that heard of it at its `close()` can hear of it again there. An `fsync()` of a
  directory reports a name lost in it only under `s3`.
- Before plan 39b the two modes were asymmetric: under `local`, an
  `fsync` only uploaded the chunks of writes it published itself, so
  `open` + `fsync` of a file closed under `back` (a PostgreSQL
  checkpointer's pattern) returned with the chunks only on this node's
  disk. Linux's `fsync(2)` covers "all modified in-core data of the
  file"; now both modes do.
- A size set by `ftruncate()` or `O_TRUNC` among writes that are not published
  yet is published with them: the next `fsync()` or close commits both in one
  record and answers only once that is committed, as for any write. The
  truncate alone promises nothing after a crash, as on a local file system.
- A truncate that returns an error can have taken effect: the file then has the
  new size, as after any request whose answer was lost.
- A `close()` that fails keeps the file's writes on the node, not published.
  **Until they are published they exist only in the node's process: a crash, a
  kill or a power cut loses them, and nothing names them afterwards.** The log
  names the file, and `status` lists it in `unpublished` (path, size, since
  when, the last error) and counts it as pending. An `fsync()`,
  the close of a descriptor that can write, a suspend, `umount --check` and the unmount
  try again. **If another node has saved a newer version or deleted the file by then,
  that stays.** The kept writes, over the version they were made on, go into a file under
  `.constellation-conflict/`. The call that tried fails with `EIO`, as does the next
  `fsync()` or `close()` of every other descriptor that had the file open, once. The log
  names the file, and `status` lists the copies made since the start (`conflict_copies`).
  A program that writes on through the same descriptor after an error must open the file
  again. What it writes before the save gave way goes into the conflict copy with it.
  What it writes afterwards goes into the newer version, at its old place, and can be
  there even if its next `fsync()` fails with `EIO`, which may be about the older save.
  Duplicated descriptors and child processes count as the descriptor that wrote: each of
  their `close()` calls fails, until an `fsync()` of any of them has.
  If a file leaves the list in `unpublished` and nobody has published it here, another
  node has saved (or deleted) it since. This node's version is then in
  `.constellation-conflict/`, and a later `sync FILE` succeeds, because the file is the
  newer version by then.
  The copies are made one after another, a few in a second, and calls on a file wait for
  its copy: after many failed saves at once that can take minutes.
  Until the next of these tries this node can go on reading its own old writes, if the
  connection to the other node broke while it was saving them; `status` lists the file
  all that time.
  A call that still waits for S3, after a try that failed, gives way too if another node
  has changed the same part of the file meanwhile, or cut it before that part: it fails
  with `EIO`, and its version is the conflict copy. If the other node changed other
  parts, the file then holds both changes.
  The same goes for pages of a mapping that arrive after the file was closed, and for a
  program killed while it waited ([ADR-173](../../explanation/DECISIONS.md#adr-173-a-save-that-failed-gives-way-to-a-newer-version)).
  If they
  still cannot be published (a chunk they build on cannot be read), `umount`
  and `leave` are refused, unless forced, and name the first few files. An
  unmount that is forced, or that cannot be refused (`fusermount`, a signal),
  loses the writes: `umount` fails and names the files, the log names all. (Of
  a view still in use, `umount --no-wait` cannot say it.) Deleting the file,
  emptying it through a descriptor (`: > file`) or writing its damaged chunk
  whole ends it. A `truncate()` by its path is refused with `EIO`, and cuts
  nothing. While S3 is away, a program that empties or cuts a file whose last save
  failed leaves that save in a conflict copy, also if no other node has a newer version.
- **While it waits** (plan 39), `fsync()` behaves like an NFS `hard`
  mount in every mode: see [fsync during an S3 outage](#fsync-during-an-s3-outage).
- `--write-mode through` (default): `close()` waits for the file's chunk
  uploads. `back`: `close()` returns once the uploads are queued durably
  on local disk. `fsync`, `O_SYNC`, `O_DSYNC`, `--fsync-mode s3` and a
  cluster lock's release always act as `through`. `constellation
  write-mode TARGET MODE` switches a running mount; switching to
  `through` drains the queue first.

What a `close()` has done when it returns, by mode and node:

| | Sequencer (lease holder, or the file's delegate) | Any other node |
|---|---|---|
| `through` | chunks in S3; manifest journaled and acknowledged under the ack policy | chunks in S3; manifest forwarded, committed at the sequencer and acknowledged |
| `back` | chunks queued on this node's disk; manifest journaled and acknowledged | chunks queued on this node's disk; manifest forwarded, committed at the sequencer and acknowledged, naming the chunks still uploading here |
| S3 round trips in the close, small new file | `through` 1, `back` 0 | `through` 1, `back` 0 |

In every mode the log never names a chunk S3 lacks: a `back` manifest is
shipped (and streamed ahead to other nodes) only once its chunks are up.
For a non-owner's `back` close the sequencer enrolls the chunks the
forward names as pending uploads it awaits from that node, before it
executes the op; the node reports them once they are up, and the
sequencer checks S3 itself if the report never comes (2 s, doubling to
16 s).

### fsync during an S3 outage

Plan 39. What an `fsync` waits for is the mode's (above); how it waits is
the same in every mode:

- **Transient failures are waited out.** A timeout, a refused or reset
  connection, a DNS failure, a 5xx, a 429/`SlowDown`, a lost conditional
  write, an expired token the credential provider will renew: the attempt
  (the inode's chunk drain with its peer handoff, the journal barrier, a
  forwarded commit left in doubt) is retried after a backoff of 100 ms
  doubling to 5 s, with jitter, until it succeeds. No `EIO` for a blip or
  an outage, however long — the NFS `hard` contract. `fio --end_fsync=1`
  under 800 ms S3 cuts (`fio-blips`) no longer sees `EIO`.
- **Permanent failures are `EIO` at once**: `AccessDenied`, `NoSuchBucket`,
  `InvalidRequest`/`InvalidArgument`, a disabled or deleted KMS key, a
  pending chunk this node lost. The data stays pending and every later
  `fsync` of the file tries again, returning `EIO` while the condition
  lasts — never a false success.
- **Killable, not interruptible** — again NFS `hard`. A signal the process
  handles or ignores (a timer, `SIGINT` with a handler, `SIGTERM` caught
  for a clean shutdown) leaves the `fsync` waiting: no `EINTR`, which
  applications that treat any `fsync` failure as fatal would act on
  without any outage. A signal that kills the process (`SIGKILL`, or an
  unhandled `SIGTERM`/`SIGINT`) ends the wait within about 100 ms and the
  process dies; the data stays pending and keeps uploading in the
  background. The same holds for an `O_SYNC`/`O_DSYNC` write, which
  answers `EIO` rather than `EINTR` when its wait is cut short.
- **Opt-in bound**: `mount --fsync-timeout 30s` (`CONSTELLATION_FSYNC_TIMEOUT`)
  ends a wait with `EIO` after that long, data pending — nfs(5)'s `soft`,
  with its warning: only when responsiveness matters more than integrity to
  the application. A host with the kernel's FUSE request timeout set
  (`fs.fuse.default_request_timeout`/`max_request_timeout`) caps every wait
  just below it, because the kernel would otherwise abort the connection.
- **Never a false success.** No failure drops data; every `fsync` drains
  whatever of the file is still queued on this node, so the one after a
  failed `fsync` (or a failed close, or an `O_SYNC` write that failed)
  waits for it again, in both modes. A queued chunk that is gone from the
  node's disk cache and not in the bucket either (a torn or replaced
  disk) cannot be uploaded by anyone: the `fsync` fails `EIO`, and so does
  every later `fsync` of the file until it is rewritten or removed.
- **Chunks another node still has to upload.** On the node that
  sequenced a `back` close made elsewhere (the lease holder), the file's
  chunks the writer had not uploaded yet are part of the file as that
  node sees it: an `fsync` there waits until they are in the bucket (the
  writer's report, or the node's own S3 check), with the same hard-mount
  policy. `CONSTELLATION_REMOTE_CHUNK_WAIT_S` does not end that wait with
  a success; `--fsync-timeout` ends it with `EIO`. A node that neither
  wrote the file nor sequenced the close does not see the writer's queue
  and does not wait for it.
- **An unlinked file that is still open**: an `fsync` of it uploads its
  queued chunks like any other file's (a deleted file's data is still the
  file's until its last descriptor closes); garbage collection reclaims
  them afterwards.
- **Inside a continuation epoch** (S3 away; a single node enters one within
  about a second) an `fsync` still waits for the file's chunks to reach the
  bucket — through a peer that can reach S3 (chunk handoff, after
  `CONSTELLATION_CHUNK_HANDOFF_AFTER_MS`), or once S3 returns — in both
  modes (plan 39b). The epoch lets `close()` and every other mutation go
  on without S3, its writes as durable as their nodes; an `fsync` asks for
  more than that. Until plan 39b a `--fsync-mode local` `fsync` returned
  there with the chunks only on this node.
- **Known fault: a power cut of the holder can lose a change that was
  `fsync`ed on another node** (`--fsync-mode local`), during an outage and also with the
  bucket reachable, for a change that is not in the log yet. That `fsync` forces its own
  node's store to disk, not the holder's journal, which gives the change its number. A
  holder that lost the end of its journal and starts again uses those numbers for new
  changes. With the bucket reachable, a backup keeps the old change aside and lists
  it. After an outage the node that takes the lease over later drops it, and
  nothing names it: not the log, not `status`, not `kept-aside`. `--fsync-mode s3`
  returns only once the change is in the bucket, so it waits until the outage is over
  (not tested for this case). See fault 5 in
  [ADR-144](../../explanation/DECISIONS.md#adr-144-a-backup-answers-only-for-what-this-bring-up-sent-it).
- **`fsync` of a directory** (`fsyncdir`) is the same barrier for its
  entries: their mutations committed, the local store synced, under
  `--fsync-mode s3` the journal shipped and the writes forwarded to this
  directory acknowledged in the log, as for a file. A directory has no chunks, so
  there is nothing to upload; it does not upload its files' chunks either
  (`fsync` each file for that, as on Linux). Before plan 39 it was a
  silent no-op.

Visible as `status.fsync` (`waiting`, `longest_wait_ms`, `retries`,
`timeouts`, `permanent_errors`, `interrupted`, …) and `constellation_fsync_*`
on `/metrics`; a wait past 10 s logs "fsync: S3 unreachable, still trying"
once per inode, and "done waiting" when it ends.

### What to alert on

These are the numbers of `node.status` that say data or an acknowledged change
was lost, damaged, refused or given up. All are on `/metrics` and in
`stats.subscribe`; alert on any that is not 0. When one is, **keep the node and
its state directory**: what is missing elsewhere may still be there. Then look
at `constellation status` and the daemon's log.

| Metric (`constellation_...`) | What happened, and what to do |
|---|---|
| `staging_damaged_files_total` | The local disk lost bytes of files staged for upload, so it is probably failing: write the files `status` names (`cache.staging_damaged_latest`) again and replace the disk. Nothing damaged was uploaded. |
| `gc_unpublished_chunks_lost` | Neither the chunk cache nor S3 has some chunks of files still open for writing or in scratch: check the disk under the state directory and write those files again. |
| `held_transactions` | Changes wait behind chunks that were lost before their upload: find the files in `status` (`held.inodes`), and bring back the node or disk that has the chunks. Otherwise follow [When changes or contents are stuck](../../how-to-guides/operations/stuck-changes.md). |
| `held_acked_lost_total` | `repair drop-held` undid operations for good that may have been confirmed to a program: repeat the operations its output listed (`acked_lost`). This one survives a restart, so alert on an increase. |
| `held_set_aside` | Acknowledged operations did not run, or may not have, and will not run again: compare each in `status` (`held.set_aside`) with the file system and do what its `reason` says. |
| `ack_read_holds_refused_total` | Reads got `EIO` because an acknowledged change they need has not come back: bring back the nodes that are down, one of them has it (`ack.read_holds` in `status` falls to 0 when it is back). |
| `ack_read_holds_abandoned_total` | An operator's `repair abandon` gave up acknowledged changes: check the files that were being changed at that time and repeat what is missing. |
| `speculation_committed_rolled_back_total` | After an operator's `repair abandon`, acknowledged changes were taken back and run again: keep the node up until `speculation.pending_replay` in `status` is 0, then look for conflict copies. |
| `speculation_answered_lost_total` | Changes that programs had been told were saved, or may have been, are gone: a takeover took them back, and the node does not run them again. This can happen if the lease is lost twice in a row before the upload. Counted only if this node itself takes the lease next, not if another node does: 0 does not prove that nothing was lost. Find each one in the daemon's log, compare it with the files, make it again if it is missing, and report it with the log. |
| `speculation_replay_conflicts_total` | A change, acknowledged or in doubt, could not be run again after a failover and was kept as a copy: compare the copies in `.constellation-conflict/` with the files and merge them by hand. |
| `speculation_copies_stalled` | Such a copy could not be made for 10 s or more: keep the node up and restore its connection to S3 and to the other nodes; it retries by itself. |
| `speculation_refused_settles_stalled` | Changes refused after a `repair drop-held` have waited 10 s or more for their copy: do the same. |
| `locks_writeback_refused_total` | Pages written through a memory map were refused because the file's lock had ended first; the program got `EIO` at `fsync` or close: have it take the lock and write again, and check in `status` (`locks`) why the lock ended. |
| `delegation_append_over_refusal_total` | A delegate's change was refused by the log and its delegation is stopped: keep the delegate, find the generation in `status` (`delegation.gens`) and report it as a bug before you use `repair abandon`, which can lose the change. |

Except for `held_acked_lost_total`, the `_total` numbers count from the
daemon's start: a restart clears the alert, not the cause. The others show the
state now.

These must stay 0 too. When one does not, report it, with the node's log and the
output of `constellation status`:

| Metric (`constellation_...`) | What happened, and what to do |
|---|---|
| `delegation_append_skipped_total` | A delegate's change is in the log but could not be applied on this node, so the nodes' copies may differ: keep the state directories of this node and the delegate. |
| `reship_tail_diverged_total` | This node holds the lease, but its takeover waits on a tail that does not apply, so it takes no new changes: keep its state directory and stop it, so that another node can fetch the tail and take the lease. |
| `delegation_reads_errors_total` | Reads of the node's own store failed (`delegation.reads.last_error` in `status`): check the disk of the state directory. |

### When to use `--write-mode back`

For bulk imports of many small files — `tar x`, `rsync`, `cp -r`,
unpacking a build tree — where waiting for S3 at every `close()` makes
the import S3-latency bound (one round trip per file, 50–400 ms on real
buckets). Switch it on for the import and back afterwards:

```bash
constellation write-mode myfs back
tar xf big.tar -C /mnt/myfs/dst
constellation write-mode myfs through   # drains the queue first
```

What `back` gives up, and what it keeps:

- **Durability.** Until the upload drains, the bytes exist only on the
  writing node's disk (its chunk cache, fsynced with the metadata). A
  crash or reboot of that node loses nothing: the queue is journaled and
  uploads on the next mount. Losing the node's disk for good before the
  drain loses those files' content: their manifests stay held on the
  sequencer (`status.writeback.remote_chunks_awaited`, the file reads
  `EIO` there after `CONSTELLATION_REMOTE_CHUNK_WAIT_S`). Keep every
  data folder, don't restart or unmount anything until you have saved the logs, and follow [When changes or contents are stuck](../../how-to-guides/operations/stuck-changes.md).
- **Visibility.** Other nodes see the new content once the chunks are
  up and the manifest ships (bounded close-to-open: that much later than
  under `through`). The writing node sees it at once. On the sequencer
  a read waits for the chunk rather than failing. Unrelated changes the
  same node makes afterwards can become visible first (the ship plan
  defers only what depends on the pending file, as for the sequencer's
  own write-back since plan 30 M7; under a sticky grant a delegation stream
  is one order, so every later row of that subtree's stream waits too, while
  the node's changes outside the subtree ship). That holds across a
  deposition: a root's own sticky stream row that waited reaches the log
  through the successor once the stream resumes, after rows the root shipped
  past it (ADR-55).
- **`--cto strict`.** An `open` elsewhere still sees every completed
  close's manifest (the sequencer has it); reading the content waits for
  the upload on the sequencer, and elsewhere reads the file as it was
  until the manifest arrives there (the ReadIndex wait is bounded by
  `CONSTELLATION_SESSION_WAIT_MS`, then degrades). Applications that
  need a completed `close()` to be readable everywhere at once should
  not use `back`, or should `fsync`.
- **`fsync`.** One on a file with unflushed writes flushes them as
  `through` would (upload, then commit). One after the `close()` — from
  any descriptor or process on the writing node — uploads the chunks the
  close left queued before it returns, in both `--fsync-mode`s (plan
  39b), and tells the sequencer they are up, so a reader there does not
  wait for them even if the writer dies right after. An `fsync` on the
  sequencer waits for the writer's queue (see [fsync during an S3
  outage](#fsync-during-an-s3-outage)); on any other node it does not
  see it: the queue belongs to the writing node until it drains.
- **Metered networks** (`CONSTELLATION_PROFILE_UPLOADS=unmetered-only`).
  The upload queue waits for an unmetered network, but an op that cannot
  finish without its node's chunks does not. When a node that is not the
  sequencer forwards a `back` close, the sequencer ships the close's
  records only once that node's chunks are up, and with them every later
  op that depends on the close (a `chmod`, `rename` or `unlink` of the
  same file: the ship plan defers it with the close). Its answer to any
  forwarded op names the files whose chunks on the node the op waits for,
  and says whether anything else brings the op's records back to the node
  first. A backed sequencer's pre-S3 stream does, so the chunks stay held
  — unless the stream stops before the op at a chunk the node does not
  have (the sequencer's own write-back, another node's forwarded close):
  then only the log brings it, and it is answered as below. When nothing
  does (no backup: no peer within the RTT budget, the first seconds of a
  tenure, `CONSTELLATION_BACKUPS=0`; or `ack=s3`, where the
  acknowledgement itself waits for the records to land; or a delegate)
  and the node must wait for the records (the answer came on state it
  has not applied yet, or the acknowledgement waits), it uploads those
  files' chunks at once. If the log also waits for another node's chunks,
  the op waits for that node's uploads too. (A root with a write-eligible
  peer on its roster and no backup yet answers its own closes from the
  archive as well, whose segment names their chunks only once they are up:
  its first closes upload on a metered network too, until a backup is
  listed.) An op still waiting
  `CONSTELLATION_OWN_RECORD_WAIT_MS` (10 s) after the sequencer said its
  stream would carry the records uploads the chunks anyway (the stream
  stalled: its backup was lost, say). Before, such an op waited out its
  120 s deadline and failed in doubt.

  The same holds for what the node *reads* after an op. A close answered
  at once keeps its chunks held, and its records wait on the sequencer.
  A later op whose answer the node has to catch up with (a refusal, or
  an op that completes through the log) makes every later read wait
  until the node's log reaches the sequencer's state at that op, which
  includes the held close. The node does not wait for, or upload, the
  rows of its own ops that its replica already carries: the answer names
  which of the sequencer's unshipped transactions through that state are
  the node's own, and the node excuses those whose effects it has (the
  close it installed when it was answered; a refusal, which changes
  nothing). Its reads then wait only for everything else through that
  state: another node's op that ships on its own arrives with the log;
  one that the sequencer holds back behind this node's chunks (another
  node's `chmod` of the held file) is named in the answer, and the node
  uploads those chunks, again only when nothing else would bring those
  records to it first. So does an op of its own it does not have yet
  (the op itself, waiting for the log; an earlier incarnation's). Before,
  such reads waited out `CONSTELLATION_SESSION_WAIT_MS` again and again
  until the wait was abandoned (4–10 s `open`, `rename` and `chmod`
  calls on AWS); and for a while after that fix every such answer made
  the node upload the held close, which defeated the hold on a metered
  network. A stranded op the node replays after a takeover uploads its
  chunks at once even when the sequencer says its stream carries the
  transaction: the stream may have carried it before the node's recovery
  rolled it back, and it does not resend.
- **Unmounting.** The last view's unmount drains the queue: the daemon
  uploads every pending chunk and ships the journal (then publishes a
  last commit, which the next lease holder does instead should it stall)
  before it exits. `constellation umount` waits for that by
  default and reports its progress; when it returns successfully the
  data is in the bucket and the daemon has exited, so nothing that
  happens to the node afterwards (a `kill -9`, a reboot, losing its
  disk) loses it. A drain that cannot finish (the bucket unreachable
  until `CONSTELLATION_SHUTDOWN_STALL_S`, a lost queued chunk, no lease
  to ship the journal under) makes `umount` fail, naming what stays queued on the node for its next
  mount. `umount --no-wait`, or a Ctrl-C while it waits, leaves the
  drain running in the background with the durability described above
  until it is done; a `mount` issued meanwhile waits for the drain to
  end and then serves the rest of the queue. A large backlog (gigabytes
  queued on a host whose uploads fell behind) takes as long to drain as
  to upload. See [what `umount` waits
  for](named-filesystems.md#what-umount-waits-for).
- **Correctness is unchanged**: rebases, exactly-once forwarding,
  conflict detection, locks (a lock's release flushes through) and
  failover behave as under `through`.

### Flexible continuation epochs

When S3 is unreachable, nodes that can still reach each other over P2P
may form a continuation epoch: leases move among the members over P2P,
writes journal locally, and everything flushes when S3 returns. With the
default `epoch_slack = 0`, an epoch must contain every write-eligible
node, because a missing node might still reach S3 and take an expired
lease.

With `epoch_slack = f > 0` (`fs create --epoch-slack f`, or
`constellation fs set epoch-slack TARGET f`):

- An epoch needs `N − f` members of the write-eligible roster.
- A *promise* is a node's persisted word that it is in no open epoch and
  joins none for a while (a duration on its own wait clock), made for one
  lease key (the lease's renewal key, which moves with each renewal of
  the holder). It is written to `heartbeat/<node>` only after it is
  persisted locally, naming the key, and only on demand: when a would-be
  taker asks over P2P (the request names the key), when the node's own
  observation of a foreign lease key ran out and nobody can ask it (it
  then re-reads the lease every 5 s), or when its slack changes. A steady
  cluster writes no heartbeats.
- A node joins an epoch only once its last issued promise has run out on
  its own wait clock, and issues no promise while its epoch is open.
- Raising `f` at runtime (`fs set epoch-slack`) on a mount whose
  promise TTL exceeds a quarter of the lease TTL (never checked at mount
  while `f` was 0) clamps the TTL to lease TTL / 4, with an error in the
  log; a mount that starts with `f > 0` and an invalid TTL refuses to
  mount.
- An S3 takeover of a lease another node held needs at least `f`
  *other* roster nodes with evidence for the key being claimed: a
  heartbeat naming exactly that key, or a P2P grant answering a request the
  taker sent after its own observation of the key had run out. The taker
  reads `heartbeat/` and asks every roster peer over P2P, waiting up to
  1 s for replies (a lease claimable at once, a fenced one, asks nobody:
  its heartbeats decide). Otherwise it refuses and retries later.
- The promise TTL (`CONSTELLATION_PROMISE_TTL_S`, default a quarter of
  the lease TTL) must be at most a quarter of the lease TTL.
- A taker honours the largest slack any roster node advertises, so a
  change of `f` is safe while it propagates (about a minute).

Why it is safe: a taker's `f` promisers and an epoch's `N − f` members
share at least one node. The taker claims a key only after its own
observation of it has run out, which is at least a lease TTL of real time
after the holder sent it, when every key up to it has ended; the promiser's
evidence was produced after that, when it was in no open epoch and joined
none before its promise ran out. So no epoch carrying that key can have
formed after the evidence, and one that formed before it would have had
the promiser as a member, which publishes nothing. Only rate bounds and
causality are used; there is no offset between the nodes' clocks to bound.

**The epoch hold's answers (plan 46 M1.4).** Inside an epoch the owner of
the hold streams its journal ahead to every member, and a member
acknowledges a batch (`StreamAheadAck`) only after its store has committed
it, as a backup does. In an epoch of two or more members the hold is a group
of the owner and one member: a row is answered, to the owner's own clients
and to the members' forwards alike, once a member has acknowledged it. That
is, by design, one LAN round trip over the answer from the owner's disk
that the hold gave before (the S3-outage row of the table above). **Measured
(`ack-latency` topology 10, two nodes, loopback, 100 samples, four runs per
tree and file system):** a serial writer's create, rename, unlink and chmod
in the hold take 0.25 to 0.44 ms at the median (at most 0.53 ms at p99) on
ext4, xfs, btrfs and tmpfs alike, against 0.04 to 0.1 ms from the owner's
disk before the hold's group, and the forwards of a member 1.6 to 2.6 ms
(at most 2.9 ms at p99). The M1.4 exit measured about 7 ms for both: the
stream-ahead holdoff (`stream_ahead_holdoff_ms`, 5 ms: a batch goes at once
only if none went within the last 5 ms) sat in front of the member's copy
that the answer now waits for. In an open hold with a group the owner now
sends a batch at once whenever no batch awaits a member's acknowledgement;
with one in flight the next goes when its acknowledgement arrives or the
holdoff elapses, whichever is first, so concurrent writers still share a
batch. The answer needs any one member's acknowledgement, but the send-at-once
needs every member's last batch acknowledged: in an epoch of three or more
nodes one slow member turns the speedup off and a serial writer pays the
holdoff again. Only the send time changed: the
answer still waits for the member's acknowledgement. The holdoff keeps
batching everywhere else (backups, subscribers outside the epoch).
An epoch of one
member has nobody to wait for: its hold is final for its own node's clients
and answers them at once. Another node's write waits for the hold's end: the
owner answers `AwaitingArchive` (nothing ran) or, for a row it journaled,
`Held`, and the requester keeps asking, without a cap, while it hears it
([ADR-87](../../explanation/DECISIONS.md#adr-87-under-acklocal-another-nodes-write-is-acknowledged-only-once-it-is-in-the-bucket-or-on-a-group)). The
owner sends a batch no member has acknowledged again after
`hold_resend_ms` (250 ms). A member that never answers (a partition, a
stopped process) parks the epoch's answers until the client's settle
deadline or the hold's end; only latency degrades, never an error from a
row that was answered. A member keeps the rows it acknowledged as
committed, and whoever claims the lease next carries them (the sealed-tail
re-ship). The hold is never deposed except by `leave` (retire): the members
then abandon the epoch.

Operational rules:

- Use `fsync` for file content that must survive the loss of the node that
  wrote it: a close in an epoch leaves the content on that node alone, and the
  `fsync` waits until it is in the bucket, uploaded here or by a peer.
- **With few nodes, `f > 0` is a trap: leave it at 0.** Once fewer than `f`
  nodes besides the taker can promise (with two nodes and `f = 1`: as soon as
  the holder is gone), no node takes over by itself: see
  [No node takes the lease over](#no-node-takes-the-lease-over).
  `fs set epoch-slack` refuses `f ≥ N` and warns when `f > N − 2`.
- When S3 goes away while a holder gives its lease back, and a continuation
  epoch forms, the group takes no writes until S3 is back: only S3 can tell
  whether the lease was given back. `status.epoch.writes_stopped` on that node
  says so; writes there get `EROFS`, those on the other members wait up to twice
  the lease TTL and then fail with an unknown outcome. Nothing acknowledged is
  lost, and no command is needed once S3 is back.
- When S3 is back, the node that has the epoch's hold closes the epoch, and then
  the others do. If that takes longer than a lease TTL,
  `status.epoch.close_waits_for` on them names the node whose lease the epoch
  carries. Start the members that are down, and read the `status` of each: if a
  process stopped between giving the hold up and closing the epoch, no node takes a
  write after that, and `status.epoch.writes_stopped` on that node says so. This may
  not end by itself, not even with a restart. **Keep every node and its data
  folder**, and do not run `leave`: confirmed changes may be on one node only.
- A member that acked a continuation epoch and heard neither that it became
  active nor that it was dropped asks the other members, and until one that
  knows answers it takes no lease over, also when S3 is back.
  `status.epoch.waits_for` names the nodes it waits for, normally the one
  that proposed the epoch; `status.epoch.unblock` and, once a minute, the log
  name the epoch, those nodes and what helps. Start that node, and any other
  member of the epoch that is down, but
  [none that was replaced](#do-not-start-a-replaced-node-again): each may know the answer, and a leave gives up
  the acknowledged changes that only the node had. If the node runs, restore the
  connection to it; if its `status.epoch.fault` is set, look into that first, and
  don't retire it. Only if it is gone for good, with its data, and the others are
  up, run `constellation leave --node-id` for it on a root, or, if
  there is none, on the waiting member: there it fences the node's leases
  without retiring it, and the leave is run again on the root that takes over.
  A node heard from within `abandon_heard_window` is not fenced without
  `--force`. Unshipped writes that only the lost node held are lost, also
  acknowledged ones, as at any leave
  ([ADR-99](../../explanation/DECISIONS.md#adr-99-a-member-leaves-a-promised-epoch-only-on-an-answer)).
- After an upgrade from a version without this rule, a takeover may wait until
  the node that proposed an old epoch has answered what that epoch carried.
- If a node cannot write its record of an epoch, `status.epoch.fault` says so,
  and the node takes no part in epochs until it is restarted. A record it
  cannot read at start is a store fault: the node stops and names it.
- A node that holds delegations leaves them first. A self-leave releases
  the node's streams and waits until the root holds the release rows; the
  admin form (`leave --node-id`) is run on the node that holds the root
  lease, which recalls the retired node's streams and, if it does not answer,
  ends them at the delegation TTL before the registry entry goes (another
  node refuses a node the delegation table lists a stream for). A leave that
  is not answered in time is run again.
- Retiring a node gives up the unshipped writes that only its disk held:
  rows it acknowledged as holder or as an epoch's hold owner that no other
  node kept and that never reached S3 are lost, as they would be if its disk
  were gone. A row it answered as committed is not one of them: a member kept
  it, and the successor's takeover collects the members' kept copies of the
  tenure before it serves
  ([ADR-51](../../explanation/DECISIONS.md#adr-51-a-takeover-collects-the-tenures-kept-rows-before-it-serves)).
  Only a retired node's stranded rows that were never committed are dropped
  (`replays_of_retired_dropped`) instead of replayed through the successor,
  so no fragment of them surfaces. This covers ops the retired node
  sequenced for others too; ops it forwarded to a live holder are that
  holder's and are kept.
- The epoch's hold moves between members over P2P in **numbered transfers**
  and recovers from a lost answer. A member that asks for the hold and is
  given it writes a durable record of the transfer before it uses it; the
  giver writes its own before it lets go. If the answer is lost (the
  request timed out first, a connection broke, the asking node restarted),
  the giver, which holds nothing, offers the same transfer again when its
  recipient asks, and prompts it to ask at the giver's ordinary round (a
  `EpochHoldNudge`, which carries no state). The recipient takes the hold
  once, never one it already passed. The cost is availability only: when the giver or
  the recipient of a hold in flight is gone for good and is not the epoch's
  carrier, the epoch stays open until that node returns or the operator
  retires the epoch's carrier (`leave --node-id` of the node whose lease the
  epoch carries), which makes the other members abandon the epoch. That
  retires a node that may be healthy; retiring the missing giver or
  recipient does not end the epoch, because the remaining members cannot
  tell whether it still holds the hold.
- A takeover of a tenure that an epoch's hold carried waits for the members
  the epoch rows name (`status.lease.waiting_for_group`). A member that is
  down holds the claim: start it. (`repair abandon --epoch` is accepted after
  partial answers; what the member kept above the recorded cut replays by rid when
  it returns. Do neither that nor retire the member to end the wait: both can lose the
  rows only it kept. Follow
  [When changes or contents are stuck](../../how-to-guides/operations/stuck-changes.md).)
- An epoch carries a lease only if the holder's claim was usable
  (outside the lease margin) when it acked. With the default half-TTL
  renewal, an outage that starts just before a renewal leaves the holder
  about `TTL/2 − margin` for a formation; short TTLs can miss it.
- An epoch whose claim resolution carried no lease has no hold owner, so
  no write can execute under it: its members refuse writes with `EROFS`
  (as a frozen epoch does) rather than letting them time out as `EIO`.
  That includes a write submitted before the epoch activated (or froze)
  that is still waiting for the lease (reading the lease object,
  acquiring, or backing off between attempts) and was never sent to a
  holder: it is refused `EROFS` at the activation, where it used to wait
  for the 2 × TTL (120 s) deadline and fail `EIO`. A write that was sent
  to a holder is answered as at a freeze (below). (The 20 s bound for a
  node without S3 does not apply in an epoch, and is not needed there:
  nothing waits for the lease in it.)
  Once S3 is back, any member closes it, frozen or not (nothing was
  written under it), and the lease is decided by CAS again.
- An open epoch's members probe S3 at the sync interval
  (`CONSTELLATION_SYNC_INTERVAL_MS`, 500 ms) at first, backing off to
  four times it (2 s) while nothing changes, and return to the sync
  interval as soon as an S3 request succeeds after a failure (S3 is
  back). A member with nothing to ship (an epoch carrying no lease, or
  one carrying another member's) used to go idle and probe only every
  `CONSTELLATION_SYNC_IDLE_MAX_MS` (10 s), so it kept refusing writes
  with `EROFS` up to 10 s after S3 returned; now that ends within 2 s
  and the close's few S3 requests. A frozen epoch that stays open with
  S3 reachable (a dead member waiting for `leave`) costs each member
  one probe round every 2 s: about 30 tail reads a minute, and as many
  lease reads on a member of an epoch carrying another member's lease.
- A node that closed an epoch while holding a lease that still stands,
  and has not re-claimed it yet, claims that lease for a new epoch as
  if it held it (until the lease would expire, less the margin). The
  close lets the lease go locally; claiming nothing, an epoch formed in
  that window (an S3 cut starting just after the last one ended, often
  while the re-claim's CAS was in flight) carried no lease and refused
  every write with `EROFS` on the node whose lease had been standing
  all along (`stress-ng-fs-faults`). An epoch carrying it makes the node
  hold the lease again, as before the close, with its epoch hold: writes
  and locks go on, and the next close re-claims it. If the re-claim's
  CAS was answered in doubt (S3 cut while it was in flight), the node
  claims the object that CAS may have written (same lease epoch, the
  later expiry), usable only while the earlier object is. If a CAS of
  its own is still out, or one in doubt wrote another lease epoch, the
  claim is carried only by an epoch of that node alone.
- If S3 is cut again after the hold owner closed but before its
  re-claim lands, the other members are still in the last epoch (they
  wait for the carried lease to move, below), and a member of an open
  epoch joins no other. So a member accepts one proposal in place of
  its open epoch: from that epoch's carrier, a member of it that has
  closed it (it proposes only when it is in no open epoch), once the
  epoch was activated here, and only if this member does not own the
  epoch's hold itself. It goes from one epoch to the next without
  closing, so it promises and takes over nothing in between. If that
  proposal is aborted (another member refused it), the member closes
  although the carried lease has not moved: no hold of the old epoch
  remains (its carrier closed it), and the carrier's claim on the lease
  its close let go ends at that lease's expiry, so the member is like
  any closed node. The new
  epoch resolves its claims as any other does, and the closed carrier's
  claim is the lease its close let go. Before, no epoch could form until
  the re-claim, and with a 6 s lease the lease and its lock grants could
  lapse inside two back-to-back cuts (fenced I/O).
- A lease being released is a different state from one an epoch's close
  let go. The close sends no release: the lease stays in S3 as this
  node's, and nobody can take it without a CAS on that object or the
  promises of the members, so an epoch may carry it (above). A release
  CAS, once it lands, makes the lease anyone's without promises, so no
  hold stands on a lease being released or released. A node still
  claims a lease it is releasing (the release may fail, and an epoch
  carrying nothing refuses every write), but an activation carrying a
  lease it is releasing, or one it has released or given up with the
  release in doubt since (it acked before the release began: a paused
  node handles its events late), adopts no hold. The node owes the
  epoch's close instead, and that obligation is persisted. Once S3 is
  back it closes the epoch, and re-claims the lease if the release did
  not land. If the release ends with the lease kept (a failed handoff
  flush that kept it), it holds the epoch after all and the obligation is
  dropped. A release in doubt that ends with the node's own re-read and a
  renewal CAS of its own keeps the lease but moves it, so no hold is adopted:
  the epoch closes on the lease's move. A release in doubt whose own re-read fails too does not give
  the lease up: the node stays its named holder, fenced as for any release
  in flight, re-reads on a backoff, asks the reachable peers to read the
  lease (a fresh read each, after the probe arrived), and answers forwards
  `Held`; a read that shows the release landed or another holder decides,
  the node's own re-read that shows the lease standing is followed by a
  renewal CAS and decides when that lands, a peer's read that shows the lease
  standing decides nothing (the failed PUT may still land), and the lease is
  given up only at its honour end ([ADR-22](../../explanation/DECISIONS.md#adr-22-flexible-quorum-continuation-epochs-with-promises)).
  Given up in doubt while holding the epoch (a release that ran under the
  hold), the hold goes, the move is owed, and writes are refused (`EROFS`)
  until the epoch closes: nobody holds it.
  The lease a release CAS is about to replace is persisted before the
  CAS goes out (`local["lease_released"]`), so a restart after the CAS
  landed owes the move too, rather than holding an epoch on a lease
  anyone may have claimed; the record is cleared when the release ends
  with the lease kept or the node acquires a lease. The write runs off
  the core step; the release CAS goes out when it is durable.
- The close keeps the lease's [cluster lock](cluster-locks.md#failover)
  grants. The re-claim's CAS replacing the lease the close let go (or
  the object a re-claim CAS in doubt may have written over it) proves
  that nobody held it in between, so they stand. Any other acquisition
  drops them, and grants nothing over them until they lapse. After the
  flush, a lease with live grants is kept rather than released (it is
  released as an idle lease is, once they are gone). So is the node's own
  pre-cut lease the flush re-claimed when no node asks for it, and the
  lease of the only write-eligible node (a complete roster listing it
  alone): the flush used to release them, and the next S3 cut formed an
  epoch carrying no lease and refused every write with `EROFS`
  ([ADR-67](../../explanation/DECISIONS.md#adr-67-an-epoch-flush-keeps-its-own-re-claimed-tenure-nobody-wants-and-a-sole-writers-lease)).
  A lease another node asks for, and one taken in any other way, is
  released after the flush as before. A node re-adopting
  its own lease keeps the lease's granting mark, so a re-claim that S3
  cuts again before it could mark the lease does not refuse every lock.
- A member of an epoch that carries a lease closes it once S3 is back
  and the lease object has moved past the carried lease (the hold
  owner's flush re-claimed it), frozen or not: a missing member (paused,
  dead) does not keep the others in the epoch after the owner's flush.
  An earlier object of the same holder and lease epoch has not moved
  past it: the carrier claimed what its re-claim CAS in doubt may have
  written, and that CAS did not land. The
  owner ends its log streams at the close; a member follows it again as
  soon as the flush's first segment is announced (gossip) or tailed.
- A holder whose carried lease reaches it after the lease margin (the
  activation took a moment) still adopts the hold: members promise
  nothing while the epoch is open, so no taker can act on the expiry.
  The same holds for the lease an epoch's close let go (an activation
  that reaches a paused node late).
- A member that can still reach S3 declines to join an epoch. A node
  whose own S3 fails asks every live member to probe S3 (`PingS3`,
  answered by a lease GET bounded at 300 ms: `Pong.s3_ok`); if any
  reaches it, the node does not propose (its outage is its own, not the
  bucket's: `status.epoch.own_s3_outage`) and asks again 1 s later,
  until its own S3 works again. Its closes meanwhile hand their chunks
  to a peer that reaches S3 (`CONSTELLATION_CHUNK_HANDOFF_AFTER_MS`,
  6 s after the drain's first request went unanswered).
  The probe is fresh each time, so a cluster-wide outage is not
  mistaken for a local one.
- A node whose own S3 path stalls (no S3 request of it completes for
  `CONSTELLATION_S3_STALL_MS`, 6 s, while one of them waits that long or
  failed unanswered; `status.own_s3.stalled`) keeps its
  metadata ops on P2P (EC2 campaign 8 A-1). A forward that times out or
  hears `Busy` is retried to the holder, backing off to at most 1 s,
  instead of ending in the lease path, whose every step (the lease
  read, the CAS, the inbox) is an S3 request that would wait out the
  S3 retry budget (30 s) and fail. An op already waiting on the lease
  path when the stall is detected is forwarded again. A client op not
  answered `CONSTELLATION_S3_LESS_OP_DEADLINE_MS` (20 s) after it was
  submitted fails with `EIO` (in doubt; retried by the same rid it is
  deduplicated), where it used to wait for the 2 × TTL (120 s)
  deadline. That bound is what a node with neither S3 nor a working
  P2P path to the holder answers within. It is not applied while
  the live peers answer (`PingS3`, asked every 5 s during the stall)
  that none of them reaches S3 either: a bucket outage is the
  continuation epoch's. A lone node has no peer to ask
  (`peers_reach_s3` stays `null`): the deadline applies to it (with
  forwarding on, the default, and no continuation epoch open), and
  nothing is forwarded (there is no holder but itself); a bucket outage
  ends that when the node's epoch of one forms. The test needs a
  request left waiting: silence alone is not a stall. A daemon that
  stalled itself (frozen, or its authority core waiting 18 s on a
  metadata-store write, as in the xcheckfs run of 2026-10-13) asked
  nothing and used to read as stalled for a moment when it ran again.
  The watch also counts its once-a-second ticks: S3 must have left a
  request waiting through as many consecutive ticks as the window has
  seconds, and a stall of the daemon itself (its runtime held up, the
  answers that had arrived unread) is one late tick however long it
  lasted (`status.own_s3.late_ticks`); a daemon whose ticks are all late
  still reports a real stall, later. A stall already seen lasts until S3
  answers or a chunk PUT lands. `status.s3.outstanding` and `oldest_outstanding_ms` show the
  requests waiting. On a holder whose lease is still valid nothing waits
  on the deadline (its ops execute
  locally); that run's `own_s3.deadlines` stayed 0.
- A node restarted after a crash with nothing of its own to ship does
  not reacquire the lease its previous incarnation held. If no backup
  seals that lease, it stays in force until it expires, and a peer's
  forward used to be answered `NotHolder`. The requester then took
  the lease path, which cannot run without S3. Now a forward that
  reaches a node the lease object still names (unreleased) makes that
  node re-adopt its own lease (a takeover of it, through the gate). The
  requester is answered `Held`, through the gate too, and retries
  meanwhile (`status.own_s3.readopted_for_forward`). Every node reads
  the lease when it starts, so a restarted one knows before the first
  forward arrives. A lease this node released (a handoff in flight) or
  that names another node is never claimed this way, and a re-adoption
  that does not land is not tried again for a TTL.
- Writes inside an epoch are acknowledged on the hold owner's disk
  alone (no backups). A write another member forwards to the hold owner
  leaves its chunks on that member.
- The hold owner journals its epoch writes captured (before-images),
  as an ordinary holder does, under the epoch its flush will ship under.
  At the close the flush ships everything the plan can: a manifest
  waiting for a member's chunk is *deferred* (`status.held.deferred`),
  and only what depends on it waits with it; the hold owner's own later
  writes and every other node's reach S3 meanwhile. `status.held.remote`
  lists each awaited chunk with the node expected to upload it and how
  long it has waited. A deposed hold owner recovers like a deposed
  holder: its journal is rolled back and replayed by request id.
- Members keep following the hold owner's log stream through the epoch
  (S3 cannot deliver the log then, so the stream is the only way). The
  hold owner keeps serving the segments it shipped before the outage,
  and it streams its epoch journal ahead as it grows: members install
  those transactions as speculation (retired by the segments the flush
  ships at the close). A forwarded write whose reply depends on the hold
  owner's unshipped journal completes as soon as the stream delivers
  it, and not before: it never waits for the log (which used to cost the
  40 s forward deadline, then `EIO` and a retry). Members serve one
  another the chunks their epoch writes name (dirty, not in S3 until
  the close), and a reader asks the members when no digest names a
  holder.
- The hold moves to another member over P2P only if its journal is
  empty and the requester has applied the holder's whole log (inside
  an epoch it could not catch up from S3). A node that hands its hold
  away, or closes its epoch, persists that and never adopts that hold
  again, even after a restart.
- Once S3 is back, a member that does not own the hold closes its epoch
  only after reading the lease object and finding the carried lease
  gone (re-claimed by the hold owner's flush, released, or taken over):
  before that the hold owner may still hold the epoch's authority, and
  the member keeps promising nothing. Meanwhile it uploads its own
  pending chunks, which the hold owner's flush waits for
  (`CONSTELLATION_REMOTE_CHUNK_WAIT_S`) before it publishes. The hold
  owner re-claims the carried lease when it closes, even with nothing to
  flush (the obligation is persisted), so the members always see it
  move.
- An op already sent to a holder is never refused `EROFS` when an epoch
  freezes (or activates without a lease): it may have taken effect. It
  gets the log's answer if this node has applied one, else `EIO` (in
  doubt, retried by the same request id). Neither is a stranded op's
  replay: it stays queued and is resent once the epoch is over.
- A TTL takeover costs one `heartbeat/` LIST even at `f = 0`.

### Epochs and fast takeovers

A fast takeover (a seal, or `ack=s3`) happens before a lease expires, so
promises cannot gate it. Epochs are kept away from such leases instead:

- an epoch carries a node's lease only if nobody outside the epoch can
  take it over: `Local`, or `Backup` with every listed backup a member.
  An `S3` lease is never carried; its writes stall through the outage.
- a backup that is a member of an open epoch runs no seal watch until
  the epoch closes.

### Known limits

- A power loss (or kernel crash) of the holder and every backup
  together can lose `Backup`-acknowledged writes of the last few
  seconds; so can one of a single backup, if that backup takes over while the
  holder is down and before another backup answers it
  ([which node to start first](#after-a-power-cut-which-node-to-start-first)). Any single machine's failure
  cannot ([known fault](../../explanation/DECISIONS.md#adr-144-a-backup-answers-only-for-what-this-bring-up-sent-it):
  a holder that lost power and starts again before a backup has taken over). Safety state (promises,
  seals, epoch state) is synced and survives it (see
  [What "on disk" means](#what-on-disk-means)).
- One backup survives one failure. Two failures inside one backup's
  window fall back to Layer A replay.
- The group that acknowledges a write holds its row, not the file's content.
  Content closed under `--write-mode back`, or inside a continuation epoch in
  either mode, is on the writer's disk alone until it is uploaded, and lost
  with that disk. An `fsync` waits for the upload.
- With P2P off: no backups, no fast takeover, no pre-S3 streaming.
- `syncfs(2)`, `sync -f` and `sync(2)` make nothing durable on a
  constellation mount; only `close()` and `fsync()` do (as described
  above, per `--write-mode` and `--fsync-mode`). Linux sends
  `FUSE_SYNCFS` only where `fc->sync_fs` is set (mainline
  `fs/fuse/inode.c`, `fuse_sync_fs`): on `fuseblk` connections since 6.18
  (`d3906d8f3cee`, "fuse: enable FUSE_SYNCFS for all fuseblk servers")
  and on virtiofs since 5.14 (`2d82ab251ef0`, "virtiofs: propagate
  sync() to file server"), never on a plain `fuse` mount, so that an
  unprivileged server cannot stall the host's `sync`. Constellation
  mounts plain `fuse`: the calls write the kernel's dirty pages to the
  daemon (which stages them like any write) and return 0 without asking
  it anything. Under `--write-mode back` that leaves data written but not
  closed or `fsync`ed where it was — an open file's writes only in this
  node's staging (lost if the daemon dies before the close), a closed
  file's queued chunks only on this node's disk (lost with the node until
  the upload drains). An application or script that relies on `sync` to
  make such data durable must `fsync` the files (or close them under
  `--write-mode through`) instead.
- After a failover, or under a new delegation generation, no lock barrier
  settles until the delegate's second renewal: the root cuts a delegate's
  stream as of a moment of its own clock that precedes the renewal (the
  send time of the answer the delegate had received), and the first
  renewal of a generation has received none. A lock requested across a
  barrier waits one more renewal round trip.
- **A file system created before commits carried the log's facts is not
  protected from repeated requests yet**
  ([ADR-97](../../explanation/DECISIONS.md#adr-97-a-commit-carries-what-the-log-says-beside-the-namespace)).
  A new mount, or a node that rebuilds itself after a gap in the log, does not
  know there which requests of other nodes the log has answered. If it becomes
  the lease holder it can run such a request again, and an old value can come
  back over a newer, acknowledged one. Upgrading does not change this for an
  existing file system; its log says at every such mount "the commit does not
  say which requests the log answered". A file system created with this
  version is protected against this, as long as no older version mounts it.
  Until the fix
  for existing file systems is released: do not let a new node, or one with a
  fresh state directory, take the lease while other nodes have requests under
  way.
- A node that enrolls during an open epoch is not accounted for.
- An epoch's hold owner that dies leaves the other members frozen until
  it returns, or a member fences it (`leave --node-id`) and the new root
  retires it.
- A member that dies holding the only copy of a chunk its epoch write
  named (a forwarded close; nothing reaches S3 during an epoch): other
  members reading that file get `EIO` (never other bytes), and the hold
  owner defers that write's manifest (and what depends on it) until the
  chunk is in S3 — the member returns and uploads it. If it does not, follow
  [When changes or contents are stuck](../../how-to-guides/operations/stuck-changes.md)
  ([Write-path hygiene](write-path-hygiene.md#a-chunk-only-a-departed-node-had)).
  Everything else keeps shipping.
- A member whose own S3 path stays broken after the outage cannot read
  the lease object, so it cannot tell the epoch is over: it stays frozen
  (`EROFS`) until its S3 works or the missing member returns over P2P.

## Configuration

| Setting | Default | Meaning |
|---|---|---|
| `fs create --ack-policy local\|s3` | `CONSTELLATION_ACK`, else `local` | the filesystem's acknowledgement policy, for every mount and tenure; fixed at creation |
| `--fsync-mode local\|s3` | `local` | what `fsync()` waits for |
| `--fsync-timeout DUR`, `CONSTELLATION_FSYNC_TIMEOUT` | unset (wait until durable) | the opt-in `soft` bound on an `fsync`'s wait for an unreachable S3 (see [fsync during an S3 outage](#fsync-during-an-s3-outage)) |
| `--write-mode through\|back` | `through` | what `close()` waits for (see [When to use `--write-mode back`](#when-to-use---write-mode-back)) |
| `CONSTELLATION_REMOTE_CHUNK_WAIT_S` | `60` | how long the sequencer's readers and must-finish passes wait for a non-owner's `back` chunks |
| `CONSTELLATION_ACK` | unset | default for `fs create --ack-policy` (a mount only warns when it disagrees with the filesystem) |
| `CONSTELLATION_BACKUP_RTT_BUDGET_MS` | `5` | backup candidates' RTT limit; `0` disables backups and admits no peer for a stealable delegation: placement treats every eligible dominant writer as far and grants it a sticky subtree |
| `CONSTELLATION_BACKUPS` | `1` | most backups; `0` disables backups |
| `CONSTELLATION_BACKUP_ACK_TIMEOUT_MS` | `1000` | a backup without progress this long is removed (one known alive: after the slow bound) |
| `CONSTELLATION_BACKUP_SLOW_MAX_MS` | `10000` | a backup known alive without progress this long is removed anyway |
| `CONSTELLATION_BACKUP_TAKEOVER_MS` | `1500` | holder silence before a seal (or an `ack=s3` takeover) |
| `CONSTELLATION_BACKUP_HEARTBEAT_MS` | `300` | heartbeat append to an idle backup; the off-core liveness heartbeat's interval |
| `CONSTELLATION_HOLDER_STALL_MS` | `15000` | a driver that has not woken this long since the heartbeat's echo, or is stuck in one wake-up this long, or a runtime that has run nothing this long, stops the off-core liveness heartbeat (a hung authority is sealed) |
| `CONSTELLATION_PRE_S3_STREAMING` | on | stream backup-acknowledged transactions ahead of S3 |
| `fs create --epoch-slack f`, `fs set epoch-slack TARGET f` | `0` | continuation epoch slack |
| `CONSTELLATION_PROMISE_TTL_S` | lease TTL / 4 | promise lifetime |

See [Configuration](../configuration.md) for parsing rules.

## Status

`constellation status` (JSON) reports:

- `ack`: `ack_s3`, `policy`, `backups`, `candidate`, `config_version`,
  `durable`, `parked_acks`, `gated`, `removal_waits` (a backup that does
  not answer and is kept in the lease until the log has what it may hold);
  as a backup: `backing_holder`,
  `backing_epoch`, `backing_acked`, `sealed_epoch`; traffic:
  `backups_added`, `backups_removed`, `reconfig_cas`, `backup_appends`,
  `backup_acks`, `backup_ack_timeouts`, `backup_persisted`; waits:
  `acks_waited`, `ack_wait_ms_total`, `acks_aborted`; streaming:
  `streamed_ahead`, `streamed_installed`, `streamed_dropped`; failover:
  `seals`, `backup_takeovers`, `backup_tail_applied`,
  `s3_fast_takeovers` (triggers, not wins), `dead_root_acquires` (TTL
  takeovers started for ops waiting on a dead root), `ack_floor_waits`,
  `stale_liveness_refusals`, `epoch_carry_refused`,
  `refusals_journaled`, `reads_durability_blocked`; `member_copies` (how
  many member copies of sealed epochs this node keeps); `classes`
  (plan 43 C2a): the definitive answers this node gave as a sequencer
  (an answer to a forwarder, or to its own client when it was not
  another node's answer passed on) by the rule of the configuration they
  waited for, as `[name, count]` pairs for `group` (a configuration with
  members), `final`, `singleton` and `archive_waits` (a configuration with
  none: the archive carries the row; disjoint from `group`; plan 46 M1.1
  step 7, which replaced the five class names `archive`, `root-group`,
  `deleg-group`, `non-stealable` and `lone`); a `singleton` answer is only
  ever to the node's own client (plan 43 C2); `lone` (plan 43 C2):
  this node answers its own clients as a lone sequencer, the root lease's
  or a delegation's it holds; `ungated_shadows`: shadows and hints this
  node installed for an answer its sequencer did not say is committed (must
  stay 0); `ungated_shadows_non_stealable`: the same from a non-stealable
  sequencer (a hold owner in an open epoch, a designee), uncommitted by
  design; `ungated_unexpected`: FUSE
  fast-path writes whose durability wait found the gate off on a node
  neither lone nor holding an epoch (a release or a handoff after the
  write), resubmitted in doubt;
- `lease`: `held`, `holder`, `epoch`, `expires_in_ms`, `lost`, and
  `waiting_for_group` (`epoch`, `waited_ms`, `sources`, `refused_by`,
  `advice`, `asking`, `asked_ms_ago`; `null` when nothing waits): this node's
  last claim of the lease waits, or ended waiting, for the tail of `epoch`'s
  group from the nodes in `sources`; `refused_by` are the nodes that refused in
  this wait, `advice` what to do, `asking` whether something on this node
  still needs the lease, `asked_ms_ago` when it asked last (see
  [A claim waits for a lost group's tail](#a-claim-waits-for-a-lost-groups-tail));
- `epoch`: `epoch_slack`, `carrier`, `promise_until_ms`,
  `promise_puts`, `promise_requests_answered`,
  `promise_requests_refused`, `promise_checks`,
  `takeovers_refused_promises`, `promise_flush_exempt`, `stale_claims`,
  `streamed_ahead` (hold owner), `streamed_installed`,
  `forwards_streamed` (member), `handoffs_behind`;
- `fsync` (plan 39): `mode` (`hard`/`soft`), `timeout_ms`,
  `kernel_cap_ms`, `waiting`, `longest_wait_ms`, `max_wait_ms`, `waited`,
  `retries`, `timeouts`, `permanent_errors`, `interrupted`;
- `held`: `deferred` (transactions waiting for a chunk still uploading,
  a member's included) and `remote[]` (each awaited chunk: `ino`,
  `path`, `node`, `chunk`, `age_s`); see
  [Write-path hygiene](write-path-hygiene.md#held-records-statusheld).

## Troubleshooting

### Old contents on a node

`status.old_contents` is set, and `constellation status` begins with "this node may show
OLD file contents". The holder (the warning calls it the main node) probably lost the
end of its journal in a power cut: it used the same numbers again for other changes, and this node
had the old ones. This node may go on showing them. A save made here can overwrite a
newer change of the holder, also one that was `fsync`ed. It says "may": the node can
have held the old changes as a backup only, without ever showing them, and it does not
tell the two apart.

- Do not open, change or save files on this node. Keep its state directory: it can have
  the only copy of changes that this node confirmed in the last seconds before the power
  cut (up to about 30 s with default kernel settings); starting the node again doesn't
  bring them back, `kept-aside` doesn't list all of them, and `fsck --from-log` doesn't
  notice that they are missing.
- Go on with the files on the main node. This node stays out of use until a later version
  can rebuild it.
- `constellation kept-aside <fs>` lists the changes this node set aside
  ([Kept changes](#kept-changes)).
- The note says the holder's epoch and the first number, how often it was found and how
  many changes were then set aside. A restart does not clear it, and no command or
  repair does: the program has no way to rebuild a node's file tree from the bucket with
  nothing of the old one carried over.
- **Set, it is a sure sign that the holder lost changes this node had. Missing, it is
  no proof of anything.** A node can show old contents without it, see
  [after a power cut](#after-a-power-cut-which-node-to-start-first).

### A node that cannot follow the log

`status.cannot_follow_log` is set, and `constellation status` begins with "this node cannot
follow the log". The log has a segment with this node's id that its journal does not
match, for example because the journal lost its end in a power cut. The node applies
nothing after that segment, so its files may be old or missing.

- Do not change or save files on this node; read and write on another node.
- Keep its state directory and report the fault.
- Right after a restart the line can be missing, and `status` can say `nothing pending`,
  until the node has read that segment in its first sync round.

### Kept changes

The log says "a change is not in the shared log and is kept on this node", or
`status.kept_aside` is set. The program that made the change may have been told
that it succeeded ([ADR-140](../../explanation/DECISIONS.md#adr-140-a-change-the-log-does-not-have-is-kept-on-the-node-that-had-it)).
An entry can also be no loss: the file system may have the change already.

- An entry that says "not run" is a delete, a rename, a truncate or a change of a
  snapshot that came too late: the program was told that it is done, this node
  went down or lost the lease before the change reached the log, and another node
  may have worked on the same names since
  ([ADR-152](../../explanation/DECISIONS.md#adr-152-a-late-delete-or-rename-is-kept-aside-not-run)).
  After two takeovers in a row it can also be a new file or directory: make it
  again if the name is free.
  Nothing of it happened, and nothing newer is touched. A deleted file is there
  again. After a rename the new content is still under the old name, for example
  under a program's temporary name. The entry names both paths and what is left to
  do. The next `fsync` of an open file it concerns ends with `EIO`.
- **Keep the state directory** of the node while it holds any.
- `constellation kept-aside <fs>` lists them: operation and path, the mode, owner,
  size and times that were set (a time as `touch -d` takes it), the node that
  made the change and the node that keeps it, and the size of the entry.
  A file that has no name any more, neither in the file system nor by an entry that
  makes it, shows as `inode` and its number.
  "Was created as" marks a path that only a kept change gives: the file may have
  been renamed since, and another file may have that path now. Compare before
  you make the change again.
- `constellation kept-aside <fs> --export <id> --to <new file>` writes a file's
  content as the change had it (`--ino` if the change wrote several files). The
  content must still be in the bucket or in this node's cache.
- `constellation kept-aside <fs> --settled <id>... --to <new file>` takes changes off
  the list, by their ids only: those that you have made again, or do not want. It
  writes each of them in full, with the content it had, to a tar archive (one folder
  for each id: `change.json` and the contents), syncs it and reads it back, and only then
  removes them. If the archive can't be written, or one of the changes is not what was
  saved any more, none is removed. The archive can't be on constellation, in memory or in the
  node's state directory. Content that no file has now needs `--only-copy` as well: the
  archive may be its only copy. A change that can't be read, or whose content can't be, or that a
  queued write still needs, can't be removed; one that makes a file or directory goes
  only together with those that are about it (the message names them). In a Kubernetes
  pod it takes [two calls](../../how-to-guides/kubernetes-csi.md). The daemon's log names each change
  that was removed.
- All of these need the node's daemon. After a `leave`, which prints the list before it
  ends, keep the folder; reading it without a daemon comes with a later version.
- Compare with the file system and make again what is missing. Nothing does it
  for you.
- `status.kept_aside.numbers_given_again` above 0 (it counts from the daemon's start;
  [`status.old_contents`](#old-contents-on-a-node) stays): a node that lost the end of
  its journal in a power cut used the same numbers again, and this node, its
  backup, kept the old changes. This node may then show files that no other
  node has, and miss new ones, without another message. An `fsync` on such an extra file
  succeeds, but the data does not reach the other running nodes. After that node had taken
  over and published, a node that started from the bucket showed the extra files too and
  differed from the nodes already running; an empty data folder did not cure it. This
  can also take a file whose `fsync` had been answered before the power cut: the change is
  listed here, but the file is not put back on the other nodes. Never empty this node's
  data folder while entries are listed: that loses the changes. After a takeover a
  set-aside change can leave the list, or never get there, without a message: other nodes
  couldn't carry it out, or the log never had it and this node marked it as done all the
  same. A program that asks again is then told that it succeeded. The list isn't a complete
  inventory of what was lost: after a power cut during an S3 outage and a takeover, an
  answered change, even an fsynced one, can be missing without being listed. After a power
  cut, compare the files with a backup.
  See the known faults in
  [ADR-144](../../explanation/DECISIONS.md#adr-144-a-backup-answers-only-for-what-this-bring-up-sent-it).
- `status.kept_aside.not_yet_judged` counts rows the holder says it shipped that
  this node has not read in the log yet.

### A claim waits for a lost group's tail

`status.lease.waiting_for_group` is set: the lease of `epoch` listed
backups, and this node, claiming it, has not yet heard from any of them
(`sources`) with the tail they acknowledged. The claim keeps asking; it
goes on by itself as soon as one answers. Start every one of them that may
come back, but none that was replaced.

#### Do not start a replaced node again

Node N was replaced if a newer node was started in its place with a new data folder, and
with the same P2P key. A lease holder of a version before ADR-163 may have confirmed
changes in the name of node N that are not in its folder. Started again, node N takes the
lease over without them, and they are lost.

`advice` and the log then say "do NOT start node(s) N again". `sources` lists the node all
the same. Start the node that held the lease, with its own data folder. That is usually
enough; if it waits as well, follow its `status`. Keep the folder of node N. If the folder
of the node that held the lease is gone for good, or if the advice says that no node named
there can end the wait, report it before you start any other.

This also worked after a simulated power cut of the node that held the lease. Two cases are
not covered: a cut within a fraction of a second after a change was confirmed, and a drive
that loses writes it reported as synced.

If node N was started all the same, look at `constellation kept-aside` on the other nodes:
the lost changes can be listed there. The list can also name a change that the file system
has. Compare before you repeat one.

This holds for every place on this page that says to start the nodes that are down. The
registry shows a replacement only while both nodes have one P2P key, so think of it yourself
too.

#### What the advice means

When the programs that needed the lease give up, nobody asks any more, but the
group still has no holder: the entry stays, with `asking` false. `advice` then
says how long ago the last attempt was, which nodes to start and which were
heard from since, and to write something on this node, which asks again. The
entry goes away when this node reads that the lease moved on or applies a log
segment of a later epoch; it makes no request to find out, so the entry can be
out of date: a holder that came back may hold the lease again. Only a node that
tried to claim shows it, and not after a restart until it tries again. It can
also go away though nobody holds the lease: when a read shows the lease as busy
again, or when a claim got the rows and failed later. The next claim shows it
again.

If `refused_by` names a node, that node refused, now or earlier in the
wait, and may hold acknowledged rows: keep every node and its data folder, start the nodes that are down
(but [none that was replaced](#do-not-start-a-replaced-node-again)),
and look at `status` on all of them.

If the advice says that nodes have changes that follow a missing one, some
answers came, but not every change below the ones they hold. Start the nodes it
names, with their data folders: the claim goes on when one of them hands the
missing change over. If such a machine is broken, move its data folder to another
one and mount there, but never run two copies of a folder
([Restore a node's state directory](../../how-to-guides/operations/restore-a-state-directory.md)).
Nothing is lost while the claim waits. Writes wait, and reads go on; only a read
that needs a confirmed change which is not back yet fails with `EIO`. If the advice says that all have answered and none has it, no node
can end the wait: keep every node and its data folder, and report it. An abandon
would give up the changes that are there as well.

The log line, `status` and a refused `leave` name the nodes that have not
answered, and first the one that held the lease. Start each with its own data folder,
delete no data folder, and report it before you give anything up. If they never come
back, the changes only they had are lost.

Follow [When changes or contents are stuck](../../how-to-guides/operations/stuck-changes.md). `constellation repair abandon myfs --epoch E`
(admin) would let the claim go on without the tail. Do not use it to end this wait: it can also
give up acknowledged rows of a node that is back by then, or of one that refused,
and nothing says so beforehand. Rows that group acknowledged and no
other copy holds are lost; the command refuses unless a claim waits for
exactly that epoch's group. Programs read the files without them, also under a
file lock whose previous holder had seen them.

**Once it is done, never start a node whose changes were given up with its data
folder: it could bring them back over newer contents. Keep the folder, and mount
that node with a new one.** Such a node runs what it still has again as new
changes, and does not check for all of them whether the file has changed since.
The command prints this before it acts, and refuses nothing because of it.

The same wait exists for a delegation: a root that cannot end the
generation of a silent delegate without the tail of its recorded backup
shows `status.delegation.gens[].waiting_for_group`. Follow
[When changes or contents are stuck](../../how-to-guides/operations/stuck-changes.md). `constellation repair abandon myfs --gen G`
(on the root) would end it at the root's cursor, with `GroupAbandoned` in the log and the same
cost: rows only that group held are lost. See
[Delegations](delegations.md#failures).

### A tail answer is not contiguous

The error log says "a tail answer is not contiguous" and
`status.ack.tail_answer_gaps` rises (it counts each attempt that saw the gap).
The copy a claim would take as the tail of an epoch (its own member copy, or
the answer it fetched) holds contiguously only up to a point below its tip. A
marker built from it would drop the rows past the gap as never committed,
answered ones included, so the claim ends before this node's backup state is
written: no role and no tail are persisted here and the copy keeps all the
rows (a fetching claim has already sealed the members it asked). A later
claimant that takes the gapped copy as its source ends the same way; one with
another source does not: a listed backup answers with its own contiguous hold
and claims with it, which loses nothing under write-all (the rows past its hold
were never answered). The stall is real only where the gapped copy is the sole
source: a lone node, or other nodes that held no role of the epoch. This is a
bug to report (with the log and the status); integrity is chosen over
availability, so while it lasts such a volume can have no holder.

What works:

- A claim that fetched the gapped answer (the log line is on that node, and
  `status.lease.waiting_for_group` names the epoch) goes on once another node
  of the group hands over a tail without the gap: start them all
  (but [none that was replaced](#do-not-start-a-replaced-node-again)),
  delete no data folder, and report it. (An abandon of the epoch would give up the whole copy,
  the rows below the gap too.)
- A self-sealed holder whose own member copy has the gap (the log line is on
  the node that held the epoch): `repair abandon --epoch E` is refused
  ("not waiting for epoch E's group"), because this claim path opens no
  group wait, and there is no other command. Its claims fail at every
  attempt. Another node can claim the lease once it expires (it fetches the
  copy and ends the same way).
  Beyond that nothing is built: a scoped abandon of the gapped epoch
  (take the contiguous prefix, drop the named rows, with an audit) does not
  exist yet, and a lone node with this gap stays without a holder.

### A copy contradicts itself

`status` says "node N's copy of the tail of epoch E contradicts itself about
journal rows ...", and the error log of the claiming node "a tail to adopt has
spans over its own rows: not held". In that copy a span without records lies over
a row, so it doesn't say whether the row was there. Versions before ADR-51's rule
that a hole takes free seqs only could store such a copy, and drop the row at the
claim. Now the claim ends, nothing is written, and the next attempt prefers any
other member's copy. (This holds for the tail of a backup group. The kept phase,
which collects the rows of hold streams, doesn't look for such a copy yet.)

- Keep node N and its data folder: the rows named are there, and they may be
  acknowledged writes no other node has.
- Start every other node of that epoch's group. If one has a sound copy, the claim
  goes through with it and nothing is lost.
- If there is no other copy, the volume has no holder until the rows are accounted
  for. Report it with the logs and the status of every node. Don't run
  `repair abandon` for the epoch before that: it gives these rows up.

### The stored backup tail has a gap

The error log of a backup says "the stored backup tail has a gap the log does
not carry". A backup stores only what continues the rows it has (a batch that
arrives ahead of a lost one waits in memory), so this is a store written by an
older version, which kept such batches, or one that lost rows it had: then this
node may have acknowledged them. The log line names them, and the rows above.

The rows above the gap are kept, but the backup neither acknowledges them nor
hands them to a claimant. While the holder lives it sends the missing rows again
and the gap closes.

After the holder is gone, such a tail is not taken for the whole one. The backup
tells a claimant that rows are missing, and the claimant asks the group's other nodes
(`status` there lists the backup in `refused_by`). If the backup itself claims the lease, it asks them first and
carries the tail of one that has no gap, or its own once the nodes that answered have
every missing row between them (a node that was no backup can have it as well). It never
leaves out the rows above the gap. Until the missing rows are there it waits
([A claim waits for a lost group's tail](#a-claim-waits-for-a-lost-groups-tail)):
start the nodes that `status` names, but
[none that was replaced](#do-not-start-a-replaced-node-again).

After a restart, a backup whose log has not caught up yet cannot tell. It
answers no claimant from the tail until it can, and the claimant asks again.
Once the log carries a later epoch, a restarted node cannot tell either, and
the tail then counts as it is stored.

### Is a metadata commit right?

New nodes and snapshots start from a metadata commit. `fsck` compares the newest
one with the replica of the node it runs on, so it can't see a commit that this
node published from a wrong view. To check a commit against the log itself:

```sh
constellation fsck myfs --from-log                 # the newest commit
constellation fsck myfs --from-log --commit 42     # this one
```

It replays the log from its first segment into a temporary folder and compares
([ADR-145](../../explanation/DECISIONS.md#adr-145-a-commit-is-checked-against-the-log-not-against-a-node)).
It changes nothing in the bucket, needs no node and may run while nodes work. It
costs one GET for each segment up to the commit's position and about three for
every 100 files, and local space for the metadata, about 0.8 GB for a million
files: `--work-dir` says where. It needs about 1 GB of memory for three million
files, and somewhat more with more files. With the bucket in a local folder, a
million files took about three minutes. Against real S3 it takes longer, because
the tree is read one request after another; that was not measured. The folder is deleted at the end; after a
crash or `kill -9` delete it yourself (`constellation-logcheck-...`). The names of
an encrypted file system are in it unencrypted, readable only by you.

| Exit code | Meaning |
|---|---|
| 0 | The commit shows exactly what the log says up to its position, or there is no commit yet |
| 10 | They differ. The report on stdout lists the first `--max-differences` (100) and counts all |
| 11 | Only times of last change differ |
| 12 | It can't be checked: a segment or a part of the tree is missing or can't be read |
| 13 | It matches the log, times aside, but contradicts itself (`contradicts_itself`) |
| 1 | The check itself failed, for example the network or the disk. No result; run it again |

**Run it before you add a node or trust a new snapshot**

- after a power cut of the node that takes the writes, and
- if `status.old_contents` is set on any node ([Old contents on a node](#old-contents-on-a-node)).

Check again after the next commit: a node with a wrong view may not have
published it yet.

**If it reports differences**, keep the state directories of all nodes, add no
node, and don't replace a node by one with an empty folder: a change that is
listed may be on a single node only, and a new node starts from the wrong commit.
The check repairs nothing and doesn't say why they differ. That the log lacks a
file doesn't mean that the file is worthless.

**A clean result doesn't cover**

- changes after the commit's position, or what a running node shows,
- changes that never reached the log, also those that a node has
  [set aside](#kept-changes): the commit agrees with the log, and both lack them,
- what the commit says about answered requests and delegations: a commit can wrongly
  hold that a request was carried out, and a node that starts from it then answers
  so too,
- the contents of files. The check compares which chunks a file has, but doesn't
  read them; `fsck` without `--from-log` looks whether they are there.

A folder that is missing on one side usually also shows as a different number of
links of the folder above it.

`contradicts_itself` lists what doesn't fit within the commit, whatever the log
says: a name of a file that has no entry, a name whose copy of the attributes is
not the file's, a file whose number of links is not its number of names (`fsck`
checks these three too), and a folder whose number of links is not its number of
subfolders plus two. It can be there with exit code 10 as well.

A snapshot shows the files of one commit: check it with `--commit` and the number
that `snapshot ls` has in the column `seq`.

`hit_nothing` in the report lists changes to files that the log never had. They
have no effect on any node and don't count as a difference, but the programs that
made them may have been told that they succeeded. Renames whose source the
log doesn't have are not counted.

### Getting out what only one node has

A node whose view is wrong, or that can't go on, may be the only holder of file
contents or changes. Before you do anything to its state directory, stop its
daemon and write them out:

```sh
constellation heal keep myfs --state-dir DIR --to /another/disk/keep
constellation heal keep myfs --state-dir DIR --to /another/disk/keep --dry-run
```

The command copies the node's store and opens the copy, replays the log, and
reads the bucket and the node's cache. It changes nothing in `DIR` (it may
create `daemon.lock` there, which it holds while it runs) and nothing in the
bucket. It ships, registers, retires and deletes nothing.

With a million files and 100,000 changes that had not been sent it took about
six and a half minutes and up to about 2 GB of memory, measured without real S3,
where it takes longer. While it runs, the disk of `--to` also holds a copy of the
node's store and a replay of the log, which it deletes before it finishes.

The result is the folder that `--to` names, readable by you alone. It gets that
name only when everything is written and read back; until then it is
`keep.unfinished`, which is no result and which you delete yourself after a run
that was interrupted.

| In the folder | What it is |
|---|---|
| `list.txt`, `list.json` | where the node's view differs from the log, every change its rows hold and whether it is also in the log or in its view (`NOWHERE ELSE`: in neither), and every version with where it was found |
| `files/` | the contents, one file a version; `.incomplete` ones have holes where the bytes are nowhere |
| `node.json` | which node, how far it had applied, the counts and the exit code |
| `SHA256SUMS` | checksums of all of it (`sha256sum -c`) |
| `unreadable/` | only if a row could not be read: its raw key and value |

Nothing says which of several versions of a file is the right one. A version is
marked `OLDER than the log's` where the log had those bytes and replaced them:
don't put it back over the newer one. Where the log never had the bytes, the
list says that it can't tell which is newer. A version whose contents are the
log's newest but whose mode, owner, attributes or name differ on this node says
so: the difference is in `list.txt` and nowhere else.

Changes that the node had not sent are run by the file system's own rules on a
copy of what the log has, and what they leave is written as versions, under the
last name. What the rules refuse is listed as not applied. Where the order of
the changes of one file is not kept (they are held in more than one table of the
node's store, or are changes set aside whose order isn't known) and they leave
it differently, every state is written and marked `which is later can't be
told`. Files that
were written and not closed (`DIR/staging`) are only listed, and the program may
not have finished them. Answers that are older than the node still notes are not
listed. An encrypted file system needs `--plain`, since contents and names are
written unencrypted. A held clone, snapshot, quota or exchange without a request
number can't be looked up in the view, so it is always listed as not in the log.
The result may not be put on a `constellation` mount. Put
it on a local disk; on another FUSE file system the command warns, and you check
the copy there with `sha256sum -c`.

A row that can't be read is kept raw and the rest is saved (exit code 14). If
the node's database itself can't be opened, nothing is saved: the state directory
is unchanged, keep it and copy all of it while the node is stopped.

| Exit code | Meaning |
|---|---|
| 0 | Nothing was found that only this node has |
| 10 | Saved, and all of it complete |
| 13 | Saved, but something is missing: a chunk that is nowhere, an answered change that was not found, or a change read from the node that the command did not account for (`NOT ACCOUNTED FOR`) |
| 14 | Saved, but some rows couldn't be read (this goes before 13 and 10) |
| 12 | The node can't be compared with the log: a segment is missing or can't be read. Nothing saved |
| 1 | Failed or refused. Nothing saved |

Keep `DIR` in every case: the result is a copy of what the command understands.
With 12 and 1, copy `DIR` as it is, don't start the node and don't retire it.

### Writes got slower after a second node joined

A peer within `CONSTELLATION_BACKUP_RTT_BUDGET_MS` became a backup:
`ack.policy` is `Backup` and every acknowledgement now waits for it
(`ack_wait_ms_total`). That round trip is the price of a 1.5 s failover
with nothing lost. `CONSTELLATION_BACKUPS=0` turns it off.

### No backup is chosen on a LAN

Check `ack.candidate` and the peer's RTT in `status.p2p`. The peer must
be write-eligible, connected for at least 2 s, and within the budget.
A filesystem created with `--ack-policy s3` uses no backups.

### No node takes the lease over

`fsck` reports a `stale_lease` and changes no lease, or the log says "takeover
refused" and `epoch.takeovers_refused_promises` rises: with `epoch_slack` = `f`
above 0, fewer than `f` other nodes have evidence for the lease key being
claimed, so an epoch may be holding the lease. The log line names the nodes
that did not answer and those that are alive and gave no promise. If it says
that no node was asked, the claim is tried again. If it keeps saying so, check
that P2P is on, then go on with step 1.

1. Start the nodes that did not answer, the holder first, with their old state
   directories, or restore the network to them. Apart from the holder, start
   [none that was replaced](#do-not-start-a-replaced-node-again). This is the only step that
   loses nothing.
2. Read `constellation status` on every old node that still runs. A member of
   an epoch (`status.epoch`: `members`, `carrier`) gives no promise and waits,
   also after S3 is back, until the node that has the epoch's hold, normally
   the holder (`carrier`), is there again. If the holder is gone for good, run
   `constellation leave --node-id <holder>` on such a member: it fences the
   holder and leaves the epoch. `status.epoch.waits_for` and
   `status.epoch.unblock` name the node and the command where a member waits
   for a node's word. What only the holder had is lost. Run the leave again on
   the node that then takes over, which retires the holder. Elsewhere, and
   before any node has taken over, `leave --node-id` is refused.
3. New nodes are the last way, and only if **no old node runs any more**, the
   mounted ones that wait included: then start `f` + 1 new nodes, where `f` is
   the `slack` in the log line (one node if it is 0). If an old node still
   runs, two nodes can serve at the same time and changes are lost. What only
   the old nodes had is lost with them. If `status.lease.waiting_for_group` is
   set on a new node, the lease names nodes that hold acknowledged changes, and
   the claim waits for one of them: see
   [A claim waits for a lost group's tail](#a-claim-waits-for-a-lost-groups-tail),
   which says what to do and what giving up would cost.

Lowering `f` does not help: a taker honours the largest `f` that any registered
node advertised, and the missing nodes' last heartbeats still name the old one.
A node that runs with `f` = 0 gives no promise at all, so if `f` was lowered to
0, set it back with `fs set epoch-slack` before starting new nodes.

With `f` = `N` − 1 the holder alone is enough for an epoch, and what it
acknowledges in it may be on no other node's disk. The other registered nodes
can't take its lease over then, not even all together. With one added node they
can, also while the holder still works in its epoch: two nodes then serve at the
same time, and changes are lost. So add no node before the holder is back and
`status.epoch` shows no epoch any more, unless step 3 applies. Lower `f` only
then, too.

### An application hangs in `fsync` during a bucket outage

Expected (plan 39): `fsync` waits until the data is durable, like an NFS
`hard` mount. `status.fsync.waiting` and `longest_wait_ms` show it, and the
log says "fsync: S3 unreachable, still trying" with the last error. It
returns once S3 is back. A handled signal (`Ctrl-C` in a program that
catches it, a timer) does not end it; killing the process (`kill -9`, or a
signal the process does not handle) does, within about 100 ms.
If the application must not block that long, mount with `--fsync-timeout`
and make sure it treats `EIO` from `fsync` as "not yet durable", not as
"lost". An `fsync` that fails at once with `EIO` and
`status.fsync.permanent_errors` rising is a failure waiting cannot fix: the
log names it (`AccessDenied`, `NoSuchBucket`, a KMS key, …).

### Writes stall during a bucket outage under `ack=s3`

Expected: an `S3` lease is never carried into a continuation epoch
(`ack.epoch_carry_refused`), because any peer may take it over fast.

## FAQ

- **Does a single node pay anything?** No. There are no peers, so no
  backup, no promise and no message.
- **Can I force a backup across a WAN?** Raise
  `CONSTELLATION_BACKUP_RTT_BUDGET_MS`. Every acknowledgement then pays
  that round trip.
- **What does `ack=s3` cost?** One S3 conditional PUT per group commit on
  the acknowledgement path: roughly the bucket's latency from the
  holder.

## References

- Plan 30 §3, §M9, §M10 ([plan](../../plans/v1/done/30-write-path-resilience-and-scale-out.md))
- [ADR-21](../../explanation/DECISIONS.md#adr-21-layered-durability-and-seal-based-failover),
  [ADR-22](../../explanation/DECISIONS.md#adr-22-flexible-quorum-continuation-epochs-with-promises)
- [`crates/authority/src/core/backup.rs`](../../../crates/authority/src/core/backup.rs),
  [`crates/authority/src/core/promise.rs`](../../../crates/authority/src/core/promise.rs),
  `lease.rs` of `replicix-objcas`,
  [`crates/store-s3/src/heartbeat.rs`](../../../crates/store-s3/src/heartbeat.rs),
  [`crates/meta/src/store/backup.rs`](../../../crates/meta/src/store/backup.rs)
- Models: `crates/model/src/backup.rs`, `crates/model/src/flex.rs`;
  harness: `backup-failover`, `backup-departs`, `no-peer-in-budget`,
  `ack-s3-failover`, `single-node-unchanged`, `epoch-missing-node`,
  `epoch-slack-zero-unchanged`
- [Forwarded mutations](forwarded-mutations.md), [Cluster locks](cluster-locks.md)
