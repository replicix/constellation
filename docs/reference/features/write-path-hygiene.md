# Write-path hygiene

How Constellation reads S3's answers to a conditional write, what
`constellation doctor` reports about a provider, how one lost chunk is
kept from blocking every other file's metadata, and which node publishes
metadata commits (plan 30 milestone 4).

## Table of Contents

- [Terminology](#terminology)
- [Details](#details)
  - [Conditional writes and their error codes](#conditional-writes-and-their-error-codes)
  - [`constellation doctor`](#constellation-doctor)
  - [Held records (`status.held`)](#held-records-statusheld)
  - [`constellation repair drop-held`](#constellation-repair-drop-held)
  - [Who publishes commits](#who-publishes-commits)
  - [Peer paths (`status.p2p.peers[].paths`)](#peer-paths-statusp2ppeerspaths)
- [Troubleshooting](#troubleshooting)
- [FAQ](#faq)
- [References](#references)

## Terminology

- **CAS site**: a place where Constellation commits state with one
  conditional PUT: a lease create or swap, a log segment (including a
  takeover's epoch marker), a metadata commit, a designation, a node
  registry claim, the condemned-chunk pointer, and content-addressed
  creates (chunks, blobs, packs).
- **Unrecoverable chunk**: a chunk a pending upload names that is gone
  from the local cache, so it can never be uploaded.
- **Held record**: a journal record that is not shipped because it needs
  an unrecoverable chunk, directly or through a key it shares with one
  that does.
- **Lease holder**: the one node allowed to append to the metadata log.

## Details

### Conditional writes and their error codes

Every CAS site handles the answers distinctly:

| Answer | Meaning | What Constellation does |
|---|---|---|
| success | the write landed | done |
| `409 Conflict` | another conditional write on the key is in flight; this one did not happen | retries the *same* attempt (same body, same precondition), up to `REPLICIX_CAS_BUSY_RETRIES` times (default 5, 50 ms doubling to 1 s) |
| `412 Precondition Failed` | the key exists (create) or moved (swap): a lost race | reads the object back; if it is byte for byte the body just written, the write is ours (an earlier attempt landed behind a retried 5xx or a lost reply), otherwise the race is lost and the caller re-reads |
| `404` on `If-Match` | the object the swap expected is gone | same as a lost race: re-read |
| 5xx after retries, timeout | unknown | an error: the caller retries later; a lease renewal never concludes it was deposed from one |

For content-addressed creates (chunks, blobs, packs) an existing object
is a successful dedup, but a `409` is not: it is retried, so a chunk is
never counted as stored when nothing was written.

A re-adoption of a lease the bucket says is this node's own — a restart,
or a takeover whose reply was lost although the write landed — is gated
like a takeover: the node tails to the head, ships an epoch marker, and
replays anything stranded before it opens for writes.

**Limitation (`object_store` 0.14).** Its S3 client reports a `409` on a
create as `AlreadyExists`, the same variant as a `412`, and a `404` on a
swap as `Precondition`, the same as a `412`. Constellation tells them
apart from the wrapped error (a `412` on create wraps another
`object_store` error; the HTTP status is read from the error text). If a
future `object_store` words it differently, a `409` on create degrades to
a lost race, and the read-back finds the key empty and retries: still
correct, one GET slower.

### `constellation doctor`

Besides "does `If-None-Match`/`If-Match` work at all", `doctor` records
what the provider answers at each edge and warns on anything the rules
above do not know:

| Probe | Known answers |
|---|---|
| create over an existing key | `412` (AWS, MinIO, R2), `304` → lost race |
| `If-Match` with a stale etag | `412` → lost race |
| `If-Match` on a missing key | `404` (AWS) → missing, `412` (R2, MinIO) → lost race |
| 8 concurrent creates of one key | exactly one success; the rest `412` or `409` |
| 8 concurrent swaps from one etag | exactly one success; the rest `412` or `409` |

An unknown answer prints a warning. Two winners in a concurrent probe is
a **violation** — the provider does not enforce the precondition
atomically — and `doctor` fails: leases, segments and commits would not
be exclusive.

`doctor` also reports **bucket versioning**, read from the probe PUT's
version id (no extra request, no bucket-level API): `enabled`,
`suspended`, or `off (or not reported)`. It is informational; nothing
relies on it. With versioning on, every object GC deletes stays as a
noncurrent version until a lifecycle rule expires it.

The control API's `doctor` request returns the same data
(`cas_probes`, `versioning`).

### Held records (`status.held`)

A pending chunk that is gone from the local cache used to fail every
sync round on the node, so no metadata of any file shipped again. Now the
upload pass records it, and each ship holds back only:

- the transactions whose manifest names an unrecoverable chunk (the
  seeds), and
- every later transaction that touches a key a held one touched
  (transitively) — for example a `chmod`, rename or unlink of that file, and
- the later S3 inbox operations of a node whose earlier one is held: the log
  records that node's inbox positions in order, and a later one shipped first
  would say that the held one is answered.

Everything else ships. A held transaction stays ordinary speculation: the
node's own replica shows it, published commits show the file as it was
before it, and a deposition rolls it back and replays it through the new
holder (where it is held again). While anything is held, the node's
journal is not empty, so it keeps the lease; other nodes keep writing
through it, and a peer that wants the lease does not pause this node's own
writes for a backlog that only an operator can drain: a round that ships
nothing while rows are held or deferred does not renew the handoff pause.

`status.held`:

| Field | Meaning |
|---|---|
| `transactions`, `records` | what the last ship round held back |
| `oldest_seq` | the oldest held journal sequence |
| `opaque` | a held transaction was journaled without before-images (a write from before this node held the lease), so its keys are unknown and everything after it is held too |
| `inodes[]` | each inode with unrecoverable chunks: `ino`, `path`, `missing_chunks` (hex), `seeds`, `written_by` (the nodes that wrote them: one that is away may still have the chunks, so start it again with its state directory and it uploads them) |
| `drop_sessions_deferred` | open write sessions (or flushes in flight) naming a lost chunk that `repair drop-held` could not discard since start (the file was busy, or a flush had the session detached); their chunks stay held, nothing is lost: run the drop again |
| `publish_waits_drop` | the metadata publish waits for a `repair drop-held` whose record has not shipped yet: no new commit is made until it does |
| `log_facts_unknown` | this node started from a commit of an older version, so it does not know every request the log answered before; its commits say so |
| `log_facts_unreadable` | rows of what the log said that this node cannot decode; its commits go without them and say that they are not whole |
| `control_rows_again` | rows without a request (a grant, its end, a leave) that the log has had a second time since the daemon started: one that was over may be in force again; more than 0 is a fault, so report it with the logs of all nodes |
| `deferred` | transactions waiting (not held) for a chunk still uploading — this node's, or one another node forwarded as pending |
| `behind_inbox[]` | per requesting node (`node`), the `transactions` that wait only because an earlier inbox operation of it is held or deferred |
| `waiting_ends[]` | each delegation whose end, or whose release of a directory, waits to reach the log, because a change made under it needs a chunk that is still uploading or lost: `gen`, `node` (who held it), `dirs[]` and `files[]` (`ino`, `path`), `uploaders[]` (the nodes that said they still have to upload it; empty: none known, normally `node`), `uploaders_error` (why they could not be read; then it is not known which node has it, and nothing should be dropped), `age_s`. Until then the root orders those directories itself, what it does there waits for the end to reach the log, and nothing new is delegated; a release of another directory waits with it. The node that made the change has the chunk and uploads it by itself: start that node if it is down. Only if it is gone for good, `repair drop-held` of the file; the end then ships by itself |
| `remote[]` | each chunk another node is expected to upload: `ino`, `path`, `node`, `chunk` (hex), `age_s` |
| `set_aside[]` | each acknowledged operation of this node that is not run any more: `rid`, `op`, `reason`, `age_s`. Either it is late (another node may have had the lease after it was made, and it could take away or replace something newer: [ADR-152](../../explanation/DECISIONS.md#adr-152-a-late-delete-or-rename-is-kept-aside-not-run)); `reason` names the paths and what is left to do by hand. Or it may have run before and its outcome is no longer kept (only after an upgrade from a version whose requesters did not pin such operations): compare it with the file system and repeat it if it is missing. It holds nothing back. It counts as pending in `status`. While there is one, `constellation export` without `--force` is refused before the node leaves, and the Kubernetes plugin keeps the engine pod and the state directory; [`kept-aside --settled`](durability-and-failover.md#kept-changes) removes the ones that are dealt with. Once the node has left, only the daemon's log still names it |
| `set_aside_error` | why `set_aside[]` could not be read (it is empty then) |
| `not_read[]` | each list of this section that could not be read, as its name and the error: `inodes`, `remote`, `awaiting`, `set_aside`, `copies_with_zeros`, `waiting`. It is empty or incomplete then. Also the numbers elsewhere in `status` that could not be read, which are `null` then (not 0): `journal_backlog` (`spool`), `pending_uploads` (`writeback`), `stranded_records` (`reintegration`), `speculation` (its `outstanding`, `pending_replay` and `local`), `quota` and `enrolled`; `/metrics` leaves them out. While anything is named here `status` never says `nothing pending` |
| `scratch_in_doubt[]` | each private file of a scratch directory that still has the inode number of the file its rename published, or may yet publish (`ino`, `parent`, `name`). It can be read and takes no change (`EIO`) until it has a number of its own, which every use tries to give it ([scratch directories](scratch-directories.md#publish-and-deduplication)) |
| `copies_with_zeros[]` | each conflict copy that `repair drop-held` made on this node and that has zeros where content is gone: `path`, `zeros` (`offset`, `len`). Listed as long as the copy exists, on this node only |
| `numbers_reused[]` | each change in this node's journal that never goes into the log, because `repair drop-held` dropped its number for another change, or for one that nobody can tell from it: `row`, `rid`, `changes`. Must be empty; otherwise an ERROR in the log names it too. Keep the state directory and report it |
| `awaiting[]` | each row of another node that `repair drop-held` rolled back and whose answer was never given, waiting for its requester's retry (see below): `node`, `rid`, `age_s`, `keys` |
| `waiting` | operations in a directory this node orders itself that wait until an earlier change is in the log (ADR-101), absent when none does: `ops`, `oldest_ms`, the oldest such change (`row`, `node`, `rid`, `paths`) and `repair`, what to do about it. An operation that waits past its deadline fails with `EIO`, not executed, and the log says why |

**Upgrading from a version before `set_aside`.** Unmount every node cleanly and
check, before stopping it, that `status` says `nothing pending` and shows nothing
outstanding (`speculation.outstanding`, `speculation.local`). Stop all nodes before the first new one starts. Then nothing is left to replay and
`set_aside` stays empty. A node that is stopped with work pending may find part
of it there after the upgrade: the older version did not record whether that
work had run.

The web UI shows a red "held" line with the paths, and
`constellation_held_transactions` (and `constellation_held_awaiting_retry`,
`constellation_held_set_aside`, `constellation_held_not_read`, `constellation_waiting_ops`) are exported as metrics.

### `constellation repair drop-held`

```bash
constellation repair drop-held myfs <ino>                    # says what would be lost
constellation repair drop-held myfs <ino> --confirm <file> --may-lose-other-changes   # drops it
```

**It is not safe** if

- the machine of a node went down (a power cut, a crash) while the file system was
  mounted there, and the node was not stopped and started cleanly since, with S3 and all
  nodes there;
- S3 was away, or is;
- a node that keeps copies of the changes cannot be reached.

An older copy of a dropped change can then come back over newer content. And if this
node is gone for good before it has run again what the drop takes along, those changes
are missing, and so is the conflict copy of the lost write: the other nodes list them
(`constellation kept-aside`). So the command
does nothing without `--may-lose-other-changes`. Without it, it shows every change it would touch (operation,
file, request) and what becomes of it: given up (its content goes to a copy), taken out and
tried again, or staying. One that is tried again builds on content that is gone. It can fail,
and is then lost or ends as a conflict copy; the drop's answer names it (`acked_lost`). A
change of another node that had no answer yet is only tried when that node asks again. The
command also names each of these conditions that this node sees now, and
says what it does not know. It never knows whether another node's machine went down, nor
of an earlier outage of S3, also one during a clean stop: look at the other nodes and
their logs yourself. If you can, first stop and start every node cleanly, with S3 and
all nodes there.

**First it says what will be lost**: the file, the path of each conflict copy (the
time in its name will be that of the drop), the byte ranges that will read as
zeros, and the other nodes that wrote the content. The file itself stays at its
last complete version. A copy with zeros has a name that ends in `.incomplete`,
in a directory that only the owner can open: nothing takes it for the file. The
command drops nothing without `--confirm` and the path of the file, nor if

- a lost chunk is in this node's cache or in S3 after all: the change ships by
  itself soon;
- another node that wrote the content is registered: it may still have the chunks,
  and uploads them by itself when it runs. If it is running (connected to this
  node) and does not have them any more (its own `status` lists the inode under
  `held.inodes`), unmount it first. If it is not connected, this node cannot tell
  whether it runs. Start it again with its data folder. Only if it is gone for
  good, name it: `--writer-gone <node>`, once for each such node. (`last seen` is
  the last contact, or when the node last wrote its record in S3, which it does
  not do regularly: an old date does not prove that it is gone.) A writer that is
  not registered any more is named and does not stop the drop;
- S3 or the registry does not answer: nobody can tell then;
- another write of the file came while the chunks were looked for: run it again.

"There" means this node's cache and S3. Another node that has read the file may
have a chunk in its cache: the command does not ask for it. If the chunk list of a
big file has not been read yet when the drop is decided, chunks it names that are
lost as well are not shown. The copy then stays held, and `status` lists it.

Once the drop is decided, it takes effect when the log has it. The node has it on its
disk before any other node hears of it. If the daemon stops before the command has an answer (a
disk error stops it, ADR-65), nobody can tell whether the drop is decided, and the
command says so: the drop may go out after the next start. `status` then lists the
file under `held.inodes` if it was not dropped, and the copies under
`held.copies_with_zeros` if it was.

The chunks are looked for once more just before the copy is made, and one that
turned up by then is in the copy, so a copy can have fewer zeros than the command
said. `status.held.copies_with_zeros[]` lists the copies as they were made. If
someone has taken the name in the meantime, the copy gets another suffix, and
`status` shows it.

A writer that comes back after all does not bring the change back into the file:
the log says that it was dropped, and from then on that node never runs it again,
whatever the file or its name are by now. It makes one conflict copy of its own
from its cache instead, wherever it held the change: as the holder it was before,
in its replay queue, in a stream of its own, or as a holder streamed it back. What
its cache lacks too reads as zeros, and the name of that
copy ends in `.incomplete`.

Then it discards an inode's held records:

- each seed (the manifest naming the lost chunk) becomes a conflict copy
  `<dir>/.constellation-conflict/<name>@<node>-<ts>-<seq>.incomplete`, full length, with
  the lost chunks as holes (zeros). The chunk list of a big file is an object of
  its own: if that is lost, the whole copy is zeros;
- of the held transactions that depend on it by key, only the ones that need
  the lost *content* are rolled back with it (a later write of the damaged
  file, a size change of it, a copy of it): this node's own are replayed by
  their request ids, exactly like a deposed holder's journal, and a replay the
  namespace no longer admits becomes a conflict copy as well. Every other one
  (a rename, chmod or unlink of the file, a create or unlink in its
  directory) neither wrote nor read a byte the loss took: it is redone in
  place, with its journal row, request id and answer, and ships once the seed
  is gone (`redone` in the command's account). Another node's rolled-back
  row is not replayed here (see below). A dropper that is not the sequencer
  in force rolls back everything that depended on the seed, as a deposition
  does;
- the unrecoverable pending uploads are removed -- except those of a chunk
  an operation of this node, or a write session, still names (below).

The copies and replays are made by the replay drain within a fraction of
a second. A copy that cannot be made yet (no reachable holder, for
example during an S3 outage) is retried with backoff (250 ms doubling to
10 s) without holding up later replays; after 10 s the node asks for the
lease to make it locally, and `status.speculation.copies_pending` /
`copies_stalled` (and the `constellation_speculation_copies_stalled`
metric, and a red dashboard note) show it. A copy is never dropped. A held transaction journaled without before-images
(a write from before this node held the lease) makes the command refuse: it cannot be rolled back.

What the client of a dropped operation hears is the ordinary in-doubt
answer: `EIO`, as for any operation whose outcome is not yet known. The
operation itself may be replayed by its request id after the drop (and
land in the log then, behind later operations of the same client), so a
client that sees `EIO` and moves on can still find the operation's effect
later; a client that retries by request id gets the replay's outcome. An
operation the client was already told `OK` for (under a policy that
acknowledges before the effect is durable) is not excused by the drop: it
is the ordinary rolled-back acknowledgement.

**Stop the programs that use the file first.** Until the drop, programs on this
node could read the dropped change. The file system cannot know what a program
remembers. A program that read the change and writes something based on it after
the drop is not stopped: its write is kept, and the change it was based on is
gone. So stop the programs that work with the file, run the command, and start
them again. An operation that had reached the node's core before the drop, and
waited there, is refused with `EIO` if it may rest on the dropped change.

Known defect: a write to one of these files while the command is at work can be
lost without an error. An older change of that file, which the drop runs again, then
lands on top of it.

The dropped op's outcome is journaled as a refusal (`Refused`, `EIO`)
and ships with the log: a node that still holds the write as
speculation — its requester's shadow, or a copy streamed ahead of the
log — rolls it back when the refusal arrives, and a retry by request id
is answered refused everywhere. Nothing is lost silently: the copy is
the artifact.

**A lost chunk an operation still names stays held.** "No pending row" means
durable to everything that composes or ships a manifest, so the drop does not
remove the row, the mark and the remote mark of a lost chunk that an
operation of this node that has not journaled yet still names -- a close
waiting behind a handoff pause, a forward the holder has not answered, an
operation parked behind the replay queue, a delegate's parked operation --
or that an open write session of the file has sealed (a session in a flush
in flight keeps every lost chunk of the file). Its manifest would otherwise
ship naming a chunk S3 never received: a permanent `EIO` for every reader,
the writer told OK, no conflict copy. The command says so ("N lost chunk(s)
are still named by ... kept held; run drop-held again once they have
journaled") and the operation that executes later is a seed of the next drop.
After the drop the node discards each open write session that sealed a lost
chunk, as a lapsed lock's writes are: its bytes are gone with the chunk, and
every open description reports `EIO` once at its next close or `fsync`. A
session the drop cannot touch at that moment (another thread holds the file's
operation lock, or a flush has the session detached) is not discarded: the
command says how many, `status.held.drop_sessions_deferred` counts them, their
chunks stay held and the manifest they commit is held as a seed of the next
drop. Operations the drop itself rolled back keep nothing held (their rows are the
seeds). Another node's operation names this node's chunks only through the
pending list it forwards (`--remote`).

**The drop is decided in the log.** `repair drop-held` decides nothing
locally: it journals one `DropHeld` record (an archive-class row with no keys,
so it ships ahead of everything the seed holds) naming each transaction the
drop will roll back as a member keys it (the `TailOf` pair if the transaction
began with one, else its tenure's epoch and first journal sequence) and the
request id it completes, with how far its numbers reach (`DropHeldSpans`), and
persists the plan. The command answers
`pending` until the archive carries the record; only then does the node
apply it (strand the seed, redo the rest, refuse the queued seeds, write the
`Refused` rows, remove the pending rows), and the command prints the final
account. The wait is one archive round trip. Every replica applies the record
from the log: it records the named changes as dropped (the takeover's
re-ship skips a dropped transaction and the kept-tail merge serves a dropped
copy as a hole, so a late copy a member served can never land behind its own
refusal; a change is known by its request id, for after a power cut its number
may have been given to another one, which is kept aside), a member's copy and a
backup's tail transaction of one become empty transactions of the same span,
and what a member was streamed of one as committed is rolled back without a
replay (this node's queue owns the replay or the refusal). A parked answer
of a request id the drop refused is settled with the refusal, and any parked
answer is what the store says when it is released, never a snapshot.

**What the drop took out.** Changes that build on the lost one are rolled back with it. The
node that ran `drop-held` runs them again, and makes the conflict copy of the lost write (a
writer that is another node makes its own). If it is gone for good before that:

- The changes are missing. Every node lists them (`constellation kept-aside`) and logs an
  ERROR: with their content where it had a copy, otherwise by their request alone ("this
  node has no copy of the change, another may list it"). Look at all nodes.
- Until then a node with a copy doesn't leave: `leave` says which node has to run the change again.
  Start that node. If it is gone for good, a write on another node has that one take over, and the
  change is listed; for the holder of a stream, read
  [Lost nodes](delegations.md#lost-nodes).
- The conflict copy is missing too, also where a later write to the same file has all its
  content. Its request is listed the same way.

This can also show after a mere restart of that node, if another one takes over before it is
done. The entries go by themselves once it is. Two kinds stay until you remove them
(`constellation kept-aside --settled`):

- Marked as refused: the later root refused the change, for example because the name was
  taken by then. It can also be the lost write itself, whose copy was made: a node can't tell
  if the list of the file's chunks is stored as an object of its own.
- Marked `may have run again since`: the node was away for longer than the log keeps outcomes
  (15 minutes by default). Compare with the file before you repeat such a change, or
  you put older content over newer.

**One case can bring back an older state without saying so.** The root loses its power, gives
journal numbers again, runs `drop-held`, and is then gone for good. A backup can still have
an older copy of a change that the drop took along, and put it in the log in place of the
one that was run again. Until this is cured, run `drop-held` only if every node that is not
gone for good is up and stays up, and copy the folders of the affected files first.

All nodes must run a version that knows `DropHeldSpans` before `drop-held` is used: an
older one stops at the segment, and there is no way back to it after that.

When a node takes over after a drop, it can log the ERROR "the gate claims rows of the
sealed tail that neither the store nor the log holds". If the number it names as `missing`
belongs to the dropped change, that number is not missing. The line then says nothing about
the numbers after it, up to `claimed`. Without a drop before it, the line means a lost
change: report it.

A rolled-back transaction that was a row of a delegation stream (the root's
own sticky stream, say) leaves its index behind, while the drop keeps the
stream's later rows: the record *fills* each such index (`fills`), as the
stream's no-op row there. Every replica counts a fill in its index of the
stream once the stream reaches the index below it (a row the drop redid below
a fill lands after the record), so the log's stream stays contiguous and a
successor's cursor never waits at an index that is gone. The record also names
each replay of the damaged manifest an earlier deposition queued on this node
(by request id; such a row has no transaction left to retire), and the apply
refuses exactly those. A queued replay the drop leaves alone (another node's
accepted shadow, or one queued after the decision) is counted in
`queued_kept`, warned of, and keeps the chunk held for a later drop.

**A later write of the same bytes keeps its upload.** Before the decision it ends
the loss: its enrolment removes the record of it, and there is nothing to drop.
For a write after it, the decision marks the pending rows it gives up; the
mark goes when the drop is applied or cancelled. Whoever
enrolls the chunk for the file again (a new write of the same bytes, here or
forwarded) writes the row without the mark, and the apply removes only marked
rows. It also leaves a row alone if a transaction of the file still in this
node's journal names the chunk: a write of another part of the file enrolls only
its own chunks. (A long chunk list counts as naming the chunk unless it can be
read here and does not. Another file with the same bytes has a pending row of its
own.)
(A session that withdraws an older claim of the chunk while the drop waits takes
the mark away too: the row stays, and the drop has to be run again.)

**A dropper without the lease decides nothing of the root's rows, and follows
the log for a record that was put.** The command on a node that is not the
sequencer in force is refused before anything changes ("run it on the holder"):
its held root rows are what a deposition strands anyway, and the successor
re-ships their copies. The exception is a node that holds a delegation stream
whose rows are the held ones (a deposed root keeps its own sticky stream): it
decides their drop as the stream's holder (`--remote` too, for its stream's
rows deferred on a gone node's chunk), and the record is the stream's row
at the seed's index, with fills for the rest; the stream sends nothing above it
until the apply, a release of the stream waits for the apply, and a stream that
ends without the record cancels the drop.
From the decision until the apply the rows the record names stay held in the
dropper's journal (the ship plan holds a transaction the record names, or
whose identity the log retired, whatever else would release it), and the apply
strands anything of them it still finds. A node deposed (or dead) *before the
record left* leaves a sealed tail that differs from the members' copies by
that record alone: the successor's takeover skips it (`tail_drop_fenced`,
warned) and re-ships the rows it named as the acknowledged rows they are; the
command answers that the lease was lost and nothing was dropped. That is said
only of a record that never shipped. A node deposed with the record's segment
*out* keeps the parked drop: if the PUT lands, the log carries the decision and
the deposed node applies it from the log like every replica (it holes its own
copies of the retired rows, reports the acknowledged loss from the plan, and
journals no `Refused` row, which could not ship: the successor's gate answers
the rids from the record; the command answers `pending: none` with that note,
and the node counts `drops_applied_deposed`); if the PUT never lands, the log
moves past the tenure without the record and the drop is cancelled then. A
deposition may have stranded the record's journal row by the time the node
meets its own segment in the log: the reader recognises a segment of its own
that carries a single `DropHeld` and no journal row, and does what the
shipper's acknowledgement would have done. "In the log" means "shipped by this
node": the plan records it when the record's row is acknowledged, so a
restarted dropper applies a record that shipped at startup and cancels one
that did not once the log has closed its tenure. A node that dies after the
record shipped but before it applied the drop (the one residual) leaves the
seed's rows retired (nothing lands) and no conflict copy and no `Refused` row
for them: the lost write's surviving bytes are not preserved as an artifact,
and a requester's retry by request id executes afresh from the requester's own
bytes. It is counted and accepted as the operator's cost of a holder death
inside a drop: `drop_decided_unapplied`, per run, is the number of request ids
the log's `DropHeld` records name that the log ends with neither a `Refused`
nor a `Completed` of (derived from the log, printed with the ids; never from a
node's report, which a dropper that stays dead never gives), and the
simulation's oracles accept a rollback of an acknowledged request id only if a
`DropHeld` of the log names it.

**Acknowledged operations the drop cannot avoid undoing.** A seed's own
acknowledged write, and an acknowledged operation that needs the lost
content, are rolled back for good. The command lists each (`acked_lost`),
also one of which it can't tell whether a program was told (after a restart, for example),
the node warns once per request id, and `status.held.acked_lost_total`
counts them: the documented double fault of a lost chunk plus an
acknowledged operation that needs it. A redone row whose client was told in
doubt lands when the operator's drop releases it, as a queued replay lands
when the drain runs it; a client that retried under a new request id gets two
effects, as with a replay. A kept in-doubt create keeps its inode allocated:
a requester's retry under a new request id allocates afresh.

### Another node's rows

An operator's drop re-executes only this node's own rows. A row of another
node that the drop rolled back and whose answer was certainly never given
belongs to its requester: that node's client entry retries the request id
until its deadline, and a second copy queued here would run twice. It stays
in the replay queue instead, in the place it had, as a *placeholder*
(`status.held.awaiting[]`): its request id, the keys it touched, no op to
run.

*Certainly never given* is what the node's core can know (`constellation repair
drop-held` is a request to it): the answer is still parked there, until the log
carries the row (a lone sequencer's) or the backup group holds it. That parked answer
is aborted (`Busy`) in the same step, so the retry comes at once. Every other row
keeps its replayable copy: one whose answer has left, or may have (the core was
restarted since, and its parked answers are gone; or a lone sequencer ran a change
again from its queue that had been answered before), an epoch hold's, and this node's
own. The queue's own run of a change waits for the log or the group as well, but that
is not the answer to the node that asked: that one may have had it long ago.

- What depends on it waits. The replay drain holds every later entry on
  those keys behind the placeholder (entries on other keys run), and an op
  that arrives from another node on those keys waits for the queue entries
  ahead of it, answered `Held` meanwhile.
- The requester's retry executes in the dropped row's place — after the
  entries before it, before the ones after — and resolves the placeholder;
  what waited goes on. That holds while the dropping node remains the
  sequencer. If another node has taken the lease over by then, the retry
  goes to it and executes there with no queue of this node's in front of
  it: ungated, in the order it arrives. No acknowledged effect is lost either
  way (the placeholder was an unanswered row, and this node's own copies
  replay by rid to whoever holds the lease); only the position the retry
  would have taken is not kept.
- If the retry never comes (the requester is gone, or gave up and settled),
  after `CONSTELLATION_DROP_HELD_AWAIT_MS` (default the cap, floored at one settle window: the client
  deadline minus two settle windows, 60 s at the default TTL, and never more;
  this node's own operations on the placeholder's keys wait behind it, and
  must still have their window left when it ends; the clock stands still
  while a continuation epoch refuses writes) the
  sequencer in force settles the request id: `Refused { rid, ECANCELED }`
  in the log, committed like any refusal, counted in
  `status.ack.await_retry_settled`. The op never takes effect (a late retry
  is answered as the settled `EIO`), and the dependents go on: a success
  on the state without the dropped row, or a refusal that is a conflict copy
  for an acknowledged op of this node.

A row whose answer may have been given (its backup group's, once released; an
epoch hold's) keeps its replayable copy: its requester heard the answer and
is not retrying. A copy of another node's op kept this way and the
requester's own retry (it never got the answer) are one op to the sequencer:
the retry waits behind the copy where it is queued, and anywhere else is
answered from the rid's outcome.

An op from another node, or the sequencer's own, that arrives on keys a queue
entry ahead of it holds waits for the queue (`status.ack.parked_behind_queue`);
an inbox batch whose op must wait halts at it — the batch is not cut, ops
behind it in the same requester's order wait too — and the halts are counted
(`status.ack.inbox_halted`). The wait ends when the entries ahead are done or
settled; if the node loses the lease, the parked ops are answered `Busy` at
once and their requesters retry. Time an op spends parked behind the queue
does not count toward `replay_lease_fallback_ms`.

### A chunk only a departed node had

A manifest another node forwarded before its chunks were in S3 (a
`--write-mode back` close, or any write inside a continuation epoch,
where nothing reaches S3 until the close) is *deferred* on the
sequencer, not held: `status.held.deferred` counts it and
`status.held.remote` names the chunk and the node expected to upload it.
It ships by itself once that node's upload pass puts the chunk up (or
the sequencer finds it in S3). Everything that does not depend on it
keeps shipping.

If that node is gone for good — its disk with it — the write can never
complete. Gone for good also means that nobody starts it with its old data
folder afterwards. The procedure:

1. On the sequencer, `constellation status` → `held.remote`: note the
   `ino`, `path`, `node` and `age_s` of each awaited chunk. An `age_s`
   growing past any plausible return, with the node absent from the
   registry, is the signal; a node that merely rebooted uploads its
   chunks when it is back, and nothing needs doing.
2. Decide per inode. Without `--confirm` the command lists every change that goes with the
   lost one; copy the folders of these files first. `constellation repair drop-held myfs <ino> --remote`
   declares that inode's remote chunks unrecoverable (after the same checks as
   without `--remote`: `--confirm`, and `--writer-gone` for that node) and then does what
   `drop-held` does: the manifest becomes a conflict copy with the
   missing chunks as holes, its dependents are rolled back and replayed,
   the pending rows go, and the refusal ships. Run it on the node that
   lists the inode; a node that took the lease over after a deposition
   may list the same write again (the deposed node's replay forwarded
   it on) and drops it the same way.
3. If the node comes back after all, its chunks are still content
   addressed: a new write of the file uses them, but the dropped write
   stays a refusal. The dropper's conflict copy has what survived, and
   the node that wrote it makes one of its own from its cache.

Never use `--remote` for a node that will return: its write would ship
by itself, and the drop turns an acknowledged write into a refusal.

### Who publishes commits

Only the lease holder publishes metadata commits: on its segment cadence,
on its idle timer, and at clean unmount. Every other node runs the idle
timer too, but only probes the chain head; once the head commit covers
the last segment here that may have changed an entry (and it has nothing
speculative or journaled) it clears the dirty marks that commit already
reflects. An explicit snapshot still publishes on any node. See
[Configuration → Publish cadence](../configuration.md#publish-cadence).

### Peer paths (`status.p2p.peers[].paths`)

See [P2P relays → Status surface](p2p-relays.md#status-surface) for the
fields and for how a direct path fails over to a relay.

## Troubleshooting

### `status.held` lists an inode

The file's latest content was lost before it reached S3 (its cache file
disappeared while its upload was pending). Other files are unaffected.
If the application can rewrite the file, do so and then run
`constellation repair drop-held` for the inode (read first when that is not safe, and copy
the folders of the files it lists); otherwise run it to keep
what is left (the conflict copy has the surviving chunks). The node
cannot release its lease while anything is held.

### `doctor` warns about unknown semantics

The provider answered a CAS edge with a status the rules do not know
(for example a `500` for a stale `If-Match`). Constellation will treat
such an answer as a transient error, which is safe but may slow lease
changes. Report the provider and the line.

## FAQ

**Is bucket versioning required or recommended?** Neither. Constellation
never reads old versions.

**Does a `409` ever mean the write happened?** No: S3 returns it when
another conditional write on the same key is in progress, before
applying this one. The ambiguous case is a `5xx` or a timeout, which the
read-back covers.

## References

- `docs/plans/v1/done/30-write-path-resilience-and-scale-out.md` §M4
- `cas.rs` and `probe.rs` of `replicix-objcas`
- `crates/meta/src/store/held.rs`
- `crates/cli/src/mtree_publish.rs` (`TreePublisher::follow_head`)
- `crates/net/src/paths.rs`
