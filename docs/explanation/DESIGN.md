# Constellation Design

Companion documents: [GOALS.md](GOALS.md), [DECISIONS.md](DECISIONS.md),
[TESTING.md](../how-to-guides/development/TESTING.md). The v1 phased
roadmap is at [ROADMAP.md](../plans/v1/ROADMAP.md). This document explains
how the system works and why; the reference pages under
[`reference/features/`](../reference/features/) have the exact rules,
knobs and status fields, and the ADRs record the alternatives rejected.

## Table of Contents

- [1. Overview](#1-overview)
  - [Hard constraints](#hard-constraints)
- [2. S3 Bucket Layout](#2-s3-bucket-layout)
- [3. Data Plane](#3-data-plane)
- [4. Metadata Plane](#4-metadata-plane)
- [5. Write Authority: the One Rule](#5-write-authority-the-one-rule)
- [6. Consistency Modes](#6-consistency-modes)
- [7. Caching and Data Movement](#7-caching-and-data-movement)
- [8. Security](#8-security)
- [9. Failure Handling](#9-failure-handling)
- [10. Control Plane](#10-control-plane)
- [11. Scale Targets](#11-scale-targets)
- [12. Metadata-DB and FUSE Fast Paths](#12-metadata-db-and-fuse-fast-paths)
- [13. Snapshots and Clones](#13-snapshots-and-clones)
- [14. Garbage Collection](#14-garbage-collection)

## 1. Overview

Every node runs the same single binary: FUSE mount + daemon + CLI + web UI.
The only mandatory infrastructure is one S3-compatible bucket, which stores
data chunks, the metadata log and its commit chain, the root lease, and the
node registry. Peers connect directly (iroh QUIC, NAT-traversed, encrypted)
as a latency fast path: they forward mutations to the node that sequences
them, stream the log to each other, back each other up, and serve each
other's cached chunks. Correctness never depends on P2P; S3 remains the
arbiter of record.

```
            +----------------- node -----------------+
  app ----> | FUSE (fuser)                            |
            |   VFS core: sessions, locks, caches     |
            |   authority core (sans-IO): lease,      |
            |     sequencing, delegation, failover    |
            |   meta store (fjall: replica, journal,  |
            |     speculation)                        |
            |   chunk cache (disk, LRU/pin/dirty)     |
            |   iroh endpoint: forwards, log streams, |<===> peers (QUIC)
            |     backups, gossip                     |
            |   control API (unix socket) + web UI    |
            +--------------------+--------------------+
                                 |
                                 v
            S3 bucket: chunks/  log/  commits/  packs/  blobs/
                       leases/  nodes/  inbox/  heartbeat/  ...
```

Trust model: **membership = bucket access.** Valid credentials (`AWS_*` env,
profiles, IMDS, ...) make a node a full member; IAM read-only credentials make
it a read-only follower (auto-detected). Constellation never requires the
ability to change bucket policy or IAM.

Enrollment is self-service on first mount (CAS-claim a cluster-unique node
id into `nodes/`). **Unmount is a temporary departure**: the registry
record stays, so the node remains write-eligible and may return with S3.
**`constellation leave` is the permanent departure** (§8): it retires the
registry record, so the node no longer counts toward a continuation
epoch's quorum (§5.3). Heartbeats and missed pings never drop a member.

Shared code. The conditional-write layer (CAS semantics, the error
classifier, S3 client construction, leases, probes, preflight), the CCH1 chunk
format with its codec registry and E2E key hierarchy, the advisory file locks
and filesystem primitives, the CSI bindings and parameter helpers, and the
upload concurrency controller live in
[replicix-core](https://github.com/replicix/replicix-core), pinned by commit
in the workspace `Cargo.toml`. Constellation supplies what is specific to it
through small adapters in `constellation-store-s3`: the two E2E derivation
labels (`ConstellationDomain`; they decide every derived key of every existing
filesystem and never change), the `StoreError` conversions and classifier
table, and the protocol clock behind lease stamps. Its overrides are read from
`REPLICIX_LEASE_TTL_MS`, `REPLICIX_CAS_BUSY_RETRIES`,
`REPLICIX_S3_MAX_RETRIES`, `REPLICIX_S3_RETRY_TIMEOUT_MS` and
`REPLICIX_MAX_DECOMPRESSED_BYTES`.

### Hard constraints

Five constraints bind every mechanism below (plan 30 §2). A mechanism
that cannot meet one is not built.

1. **Portable S3 only.** GET, PUT, LIST and DELETE, plus
   `If-None-Match: *` and `If-Match` on PUT. Nothing AWS-only: no S3
   Express One Zone, no conditional DELETE, no `RenameObject`
   ([ADR-27](DECISIONS.md#adr-27-portable-s3-only-and-one-bucket)).
2. **One bucket.** A filesystem lives under one prefix of one bucket. No
   second bucket for disaster recovery and no quorum across buckets; a
   bucket outage is survived with authority that already exists (§9).
3. **A single node degrades to plain behaviour.** No peer means no
   backup, no delegation, no promise and no message: a single node pays
   nothing for the cluster machinery.
4. **No WAN round trip on every write.** Anything synchronous with a peer
   (a backup, a delegate) is chosen by measured RTT, never by assuming a
   LAN, so a cluster across continents still acknowledges at local speed.
5. **Safety never depends on failure detection**
   ([ADR-12](DECISIONS.md#adr-12-safety-never-depends-on-failure-detection)).
   Timeouts and silence decide only *when* to try something. What decides
   *whether* it is safe is a CAS on S3, a seal, a log-slot CAS, a lease
   margin, or a promise. A false suspicion costs availability, never
   correctness.

## 2. S3 Bucket Layout

The keys, as `crates/store-s3/src/layout.rs` and `nodes.rs` write them:

```
<prefix>/
  meta.json                       # fs UUID, format version, chunk size, compression,
                                  # gossip secret, E2E key envelope, quota,
                                  # ack_policy, epoch_slack
  nodes/<id:08x>.json             # self-enrolled members (pubkey, P2P addr, ro);
                                  # leave writes a tombstone {retired:true} —
                                  # the id is never recycled
  leases/p0.json                  # the root lease: the one arbiter of write authority (§4)
  leases/_gc.json, _prune.json    # singleton leases for bucket GC (§14) and pruning
  log/p0/<seq:016x>.zst           # the metadata log: ordered, CAS-created segments (§4)
  commits/<seq:016x>              # the commit chain: CAS-created roots of the metadata tree
                                  # and of the log's facts (outcomes, inbox positions, ...)
  packs/<hash>, packs/<hash>.idx  # packed metadata-tree nodes and their indexes
  blobs/<hash>                    # metadata values too large to inline in a tree node
  inbox/<epoch>/<node>/<n>        # forwarded mutations from nodes with no P2P path (§4)
  heartbeat/<node:016x>.json      # continuation-epoch promises, written on demand;
                                  # never written while epoch_slack = 0 (§5.3)
  designations/<path-hash>.json   # offline designations (§5.2)
  snaps/<snap-id>/<hash>.json     # user snapshots: name, path, tree root hash (§13)
  holds/<node-id>.json            # TTL'd holds the GC honours (§3, §14)
  gc/                             # condemned-set pointers, candidate bookkeeping,
                                  # the deletion journal (§14)
  gc/summary.json                 # the newest chunk round's census of chunks/
                                  # (objects, stored bytes, as-of); read only by
                                  # snapshot space accounting's compression estimate
  prune/journal/                  # the retention pruner's reports
  chunks/<aa>/<bb>/<hash>         # content-addressed data blocks (sharded by hash)
```

The segment, commit, inbox and heartbeat keys are zero-padded hex, so
lexicographic order is numeric order and a LIST with an offset is a seek.
In E2E mode the only secret in the bucket is the passphrase-wrapped master
key inside `meta.json` (§8); there is no separate keyring object.

Required S3 features are exactly hard constraint 1. `constellation fs
create` preflights them and refuses a backend without create-if-absent;
`constellation doctor` probes them and the provider's error codes (some
answer a losing conditional write with 409 before 412; see
[Write-path hygiene](../reference/features/write-path-hygiene.md#conditional-writes-and-their-error-codes)).

**Why two shard levels under `chunks/`**: AWS partitions on the *full key
string* at arbitrary byte positions — delimiters have no special meaning —
at ≥3,500 PUT / 5,500 GET per second per partitioned prefix, splitting
automatically (gradually, with transient 503s) wherever keys offer
lexicographic spread. Hash-named keys are the ideal case: S3 can cut at any
depth, so directory levels add nothing to AWS throughput and a flat
`chunks/<hash>` would partition identically. The two levels exist for
(a) **LIST parallelism**: the §14 orphan sweep scans 256 independent
prefixes (~39 pages each at 10M objects) instead of one sequential
10,000-page walk, and (b) **non-AWS backends**: MinIO and other
directory-backed stores map prefixes to filesystem paths where fan-out
matters. Deeper sharding would help neither and hurt directory-backed
stores. Expected load (3–10 nodes × ~16 in-flight prefetch) sits near a
single partition's baseline; burst cases (mass `pin` of a cold dataset) may
see brief 503s while S3 splits, absorbed by the client's standard
exponential backoff. `packs/` and `blobs/` are flat: they hold thousands of
objects where `chunks/` holds millions.

## 3. Data Plane

- Files are split into **fixed-size chunks — 4 MiB default, configurable
  per filesystem** (`fs create --chunk-size`, power of two 1–64 MiB;
  changeable later, affecting newly created files only). The chunk size is
  **recorded per file in its manifest**, so a file is always uniformly
  chunked (offset math needs one size per file), rewrites adopt the current
  setting, and a per-path inheritable override (compression-style) remains
  possible later with no format change. Trade-off guidance: larger chunks =
  fewer requests, better per-request S3 goodput, smaller manifests
  (media/VM images); smaller chunks = less RMW and re-upload amplification
  for scattered edits. Dedup does not cross chunk sizes (same content,
  different boundaries, different hashes), so changing the setting
  fragments dedup between old and new files until rewrites converge —
  self-healing, but worth knowing. Chunks are addressed by the **blake3
  hash of the uncompressed plaintext** — identity is independent of
  compression and encryption, so dedup and peer verification always work.
  Blake3 is a full cryptographic hash (~2^128 collision resistance;
  accidental collisions negligible at any reachable scale), fast enough
  (multi-GB/s per core, SIMD-parallel) that hash-on-write and
  verify-on-read are never the bottleneck, and native to iroh/bao for
  incrementally verified peer transfers. In E2E mode the addressing hash is
  **keyed** (see §8).
- Chunk objects are self-describing: header
  `magic, format_ver, codec_id (u16), level, uncompressed_len` + payload.
  Unknown `codec_id` on read = clear "upgrade" error. Codec registry:
  `0 = raw`, `1 = zstd` (full level range); adding codecs is a code change
  only, never a format migration.
- **Compression is a ZFS-style inheritable path attribute** carried in the
  metadata log: `constellation compression set <path> zstd:7` affects new
  writes under that path (nearest-ancestor wins); never recompresses existing
  objects. Incompressible guard: if compressed >= original, store raw.
  Compression runs across chunks on a worker pool; zstd internal MT only for
  big single blobs. Order in E2E mode: compress-then-encrypt.
- **Manifest spill**: a file's metadata row stores the chunk list inline when
  <= 8 chunks (~32 MiB; covers >99.9% of files per the reference census);
  larger files store the 32-byte hash of a *manifest blob* (the serialized
  chunk list) kept in the chunk store. Manifest entries are typed;
  reserved types: `inline`, `manifest`, `slice-overlay` (future: append small
  overwrites without chunk RMW), `pack` (future: many tiny chunks in one
  object), `cdc` (future: content-defined chunking). Reservations cost bytes
  now to guarantee zero migrations later.
- Old chunks are immutable; edits create new objects. Unreferenced objects
  are removed by background GC (snapshot-aware, grace period,
  fsck-verifiable; coordination in §14).

### Write path (partial writes)

`write()` stages only the bytes it writes (a sparse staging file per
file being written, plan 07) and marks their chunk dirty; repeated
writes coalesce. On `close()`/`fsync()` the node composes each dirty
chunk (cold: one 4 MiB GET of the committed chunk), re-hashes it, keeps
it durably in the chunk cache, compresses (and encrypts) and uploads the
new chunks in parallel, then commits the new manifest as one small
metadata operation at the file's sequencer (§4). Other nodes re-fetch
only changed chunks: a 1-byte edit of a 1 GB file syncs ~4 MiB.

**A dirty chunk's content** is the bytes the session's writes delivered
(their byte ranges are recorded) laid over the committed chunk, zeroed
past a truncation or where the session punched the chunk whole. One
rule serves every reader of it: the flush composes it over the manifest
it commits on (a commit that finds the manifest moved rebases, and
composes it again over the current one, so two nodes patching one chunk
disjointly converge on both patches), a seal (eager upload, below) over
the manifest current at the write, a read of the open file over the
manifest current at the read. So the writer reads back what its flush
would publish then, including another node's bytes in the same chunk
once its replica has them. A flush whose commit ends in doubt is `EIO`, and the
next one first asks what became of that commit, by its rid: if it landed, only
what was written since is published, never the old bytes over newer ones
([ADR-110](DECISIONS.md#adr-110-a-manifest-commit-in-doubt-is-asked-for-before-anything-else-is-committed)).
A chunk sealed for eager upload reads as it was sealed until the flush. If the manifest names something else there by then,
the flush makes the chunk again from the bytes the session wrote and the
manifest's. The length follows the same rule: the session's writes and
extensions reach as far as they do, and what it found beyond them is the
manifest's, also when another node has cut the file meanwhile. So a close
brings in what its session wrote, and nothing else
([ADR-108](DECISIONS.md#adr-108-a-truncate-is-decided-before-it-cuts-and-a-close-publishes-only-its-own-bytes)).
This is for writes whose program can still be told. Once a call has ended without
publishing them, or no call is left that would, they are published only if the file's
content is still the one they were made on. If another node has changed or deleted it
since, they become a conflict copy
([ADR-173](DECISIONS.md#adr-173-a-save-that-failed-gives-way-to-a-newer-version)).
The staging file holds the written
bytes, not a copy of the committed chunk: that copy, which a chunk's
first partial write used to make, staged ~40 MiB per `fsync` for the
128 KiB an 8 KiB random writer `fsync`ing every 16 writes wrote
(finding 09). Only a sealed chunk written again is staged whole again,
from its sealed copy, since its seal released its staged bytes. A read
that has to fetch a dirty chunk's base stages the base's bytes in the
chunk's unwritten gaps, and while the chunk's base is still that chunk
(content addressed: the same bytes) later reads, a seal and the flush
take it from staging: with a cache too small to keep clean chunks (or
full of chunks waiting to upload) a dirty chunk's base is fetched once
per session, not once per read.

**Staged bytes are checked when they come back**
([ADR-106](DECISIONS.md#adr-106-staged-bytes-carry-a-checksum-in-memory)).
The staging file is never synced, and a writeback of it that fails is no
error a later read would show: the kernel gives back older bytes or zeros.
So the node keeps a checksum of every 4 KiB block it stages, taken from the
writer's bytes, and compares it at every read of the file (2 MiB of memory
per GiB staged). A mismatch is `EIO` to a read, `fsync` and close, nothing
of the file is uploaded, and it keeps its last committed content.

**Staging slots.** A staged chunk's bytes live in a chunk-sized slot of
the staging file, not at their offset in the real file; a chunk its
seal released hands its slot to the next chunk the session writes. A
dirty chunk is read back from staging only where the session put bytes
into it since (its written ranges, a staged base), so a reused slot's
earlier bytes are never seen, and nothing is punched or zeroed to reuse
it. A session keeps released slots while it holds fewer than two (a
sequential writer needs exactly two: the chunk it writes, and the one it
just sealed or is sealing) and punches the rest. The staging budget
counts the kept ones too, so it still bounds the staging files' disk
use, but as free space: throttling, staging pressure and a view's
staging limit leave them out, and a reservation that would not fit
beside them punches the oldest of them (whichever session keeps them),
as many as it takes, so no write waits or fails for them. A new slot
extends the staging file over it before it is written, so no write
lands past the file's end, where a file system may preallocate blocks
the budget does not count (xfs did, ~4 MiB). The staging file used to
mirror the real file and punch out (`FALLOC_FL_PUNCH_HOLE`) every chunk
a seal released, and a punch first writes back the range's dirty pages
and waits for them: the bytes a sequential writer had just staged, about to be
discarded, went to the disk synchronously in its `write()` — ~170 ms per
4 MiB chunk on btrfs with `compress=zstd` (a 23 MiB/s ceiling on
sequential writes and `copy_file_range`), 3–8 ms on uncompressed btrfs
and xfs, ~0.1 ms on ext4 and tmpfs — and under a small staging budget,
where every write seals a chunk, in every write. The change had to be
neutral or better on every file system a state dir may live on, in
speed and in space, without detecting one; measured on btrfs with and
without compression, ext4, xfs and tmpfs, it is: sequential writes and
`copy_file_range` 1.0–18× as fast (btrfs+zstd 21 → 411 MiB/s), an
8 KiB random reader and writer under a 32 MiB cache up to 3.7× (btrfs+
zstd; 1.6× main's), the finding-09 random-write-and-`fsync` job
unchanged, and the staging budget's and the staging files' peak use
unchanged (the files are as long as their slots, ~52 MiB for that job
instead of a 2 GiB sparse mirror).

The flush composes the dirty chunks of a file in parallel
(`CONSTELLATION_COMPOSE_CONCURRENCY`, with the workers' memory capped
node-wide by `CONSTELLATION_COMPOSE_MEMORY`): each chunk's hash and its
durable cache insert (`fdatasync`, then rename; only for `Dirty` and `Pinned`
entries, a `Clean` copy of S3 or of a peer is confirmed in the background,
[ADR-70](DECISIONS.md#adr-70-a-clean-cache-commit-does-not-fdatasync-its-entry-is-untrusted-until-a-background-sync-confirms-it))
overlap the others',
and every insert completes before the
manifest commit journals the chunks as pending uploads — the order a
`--write-mode back` close relies on (its upload queue is those cache
files and rows), and the same manifest bytes as one chunk at a time.

One invariant holds in every mode: **the log never names a chunk S3
lacks.** A reader anywhere can therefore fetch every chunk a shipped
manifest names.

What `close()` and `fsync()` wait for is set per mount; what an
acknowledgement of the manifest means is set per filesystem:

- `--write-mode through` (the default): `close()` returns once the chunks
  are in S3 and the manifest is committed and acknowledged. A small new
  file costs one S3 request (the conditional create of its chunk) and one
  S3 round trip per close, on the sequencer and on any other node alike.
  A transient S3 failure during the close's upload is waited out as an
  `fsync`'s is (capped backoff, `--fsync-timeout`, the kernel's request
  timeout, a killed caller), so during a long outage a close can block;
  a permanent failure is `EIO` at once
  ([ADR-66](DECISIONS.md#adr-66-a-write-through-close-retries-like-an-fsync)).
- `--write-mode back`: `close()` returns once the uploads are queued
  durably on local disk, with no S3 round trip in the close. The
  manifest ships only once its chunks are up. `fsync`, `O_SYNC`,
  `O_DSYNC`, `--fsync-mode s3` and a cluster lock's release always act
  as `through`. Meant for bulk imports (`tar x`, `rsync`); `constellation
  write-mode` switches a running mount.
- `--fsync-mode local` (default): `fsync()` forces the node's own metadata
  store to disk, not the holder's. `--fsync-mode s3`: `fsync()` also waits until the inode's
  chunks and records are in the bucket, and every write this node was
  answered for by another sequencer (a sticky or designated holder, a placed
  delegate, the root, its backup group included) is in the log it applied,
  as acknowledged: `--fsync-mode s3` is `ack=s3` for the calls that use it.
  A forwarded write that was refused or became a conflict copy after it was
  acknowledged fails the fsync with `EIO`. The fsync waits as long as that
  write's sequencer cannot reach the bucket.
- `close()` and `fsync()` are the only durability points. `syncfs(2)`,
  `sync -f` and `sync(2)` never reach the daemon: Linux sends
  `FUSE_SYNCFS` only to connections with `fc->sync_fs` set — `fuseblk`
  and virtiofs — so that an unprivileged server cannot stall the host's
  `sync`, and a constellation mount is plain `fuse`. On it they write the
  kernel's dirty pages to the daemon, which stages them like any write,
  and return 0 with nothing more durable than before
  ([Known limits](../reference/features/durability-and-failover.md#known-limits)).
- The acknowledgement policy (`fs create --ack-policy local|s3`, fixed
  for the filesystem) decides whether an acknowledged mutation lives on
  the sequencer, on a backup, or in S3 (§4, §9).

The exact per-mode contract, and what `back` gives up, are in
[Durability and failover](../reference/features/durability-and-failover.md#--fsync-mode-and---write-mode).

**A non-owner's `back` close.** A node that is not the file's sequencer
forwards the manifest at once, naming the chunks still uploading on it.
The sequencer enrolls them as pending uploads it awaits from that node,
*before* it executes the op, so every existing gate applies: the root's
ship plan defers the transaction and what depends on it, a delegate's
stream and backup feed stop before it, and the pre-S3 stream (§4) stops
before it for every subscriber except the forwarder, which has the bytes.
The forwarder reports the chunks once they are up (`ChunksDurable`), with
the condemned pointer it had read before; the sequencer takes that only
under the same pointer read by itself (§14, rule 3). If it does not, or
the report never comes, the sequencer checks S3 itself (2 s, doubling to
16 s). Readers on the sequencer, the only node that sees the manifest
early, wait for the chunk (`CONSTELLATION_REMOTE_CHUNK_WAIT_S`, 60 s).
The simpler "acknowledge the close locally, forward later" was rejected:
the close would be acknowledged before the sequencer validated it, a
`Conflict` after the close would have no write session left to rebase
and would become a conflict copy, `--cto strict` would no longer see
every completed close, and the node's own reads would need a new kind of
speculation.

**A truncate** (`ftruncate`, `truncate`, `O_TRUNC`) must not cut anything if
it fails, and a cut session cannot be mended
([ADR-108](DECISIONS.md#adr-108-a-truncate-is-decided-before-it-cuts-and-a-close-publishes-only-its-own-bytes)).
So there are two ways:

- The file has writes here that are not published: it is cut in their session
  and nobody is asked. Every descriptor on this node sees the new size at
  once; other nodes see it with those writes, after the next close or `fsync`.
- It has none: the sequencer cuts it, and there is no session until it has
  answered. Writes, `fallocate` and other truncates of the file wait for the
  answer; a signal ends the wait with `EINTR`, 30 s end it with `EIO`. Reads,
  closes and the release of a lock do not wait. (The kernel holds back the
  writeback of `mmap` pages of a file during its truncate by itself.) Other
  nodes see the new size as they see any change of attributes. Once answered
  it is done: a length that differs by then is a later change of another
  node's, and nothing here cuts it again.

A truncate that ends with `EIO` because nobody answered may still have been
done, or be done a little later (a request that is on its way,
[ADR-75](DECISIONS.md#adr-75-an-eio-from-a-forwarded-write-may-still-land-a-holder-dark-from-its-commit-past-the-requesters-deadline),
[ADR-88](DECISIONS.md#adr-88-no-error-is-told-while-a-copy-of-the-write-may-still-take-effect-phase-1-core-fences-and-journaled-refusals)); what this node writes after it
then stands on the cut file.

**File times.** A write session carries the file's mtime and ctime:
every data change stamps both, a `utimes`/`futimens` through the open
file replaces the mtime, `getattr` overlays the session on the committed
row meanwhile, and the manifest commit publishes the session's mtime, so
every replica replays the writer's time, not the commit's. A data change
is a `write`, a `truncate` and every successful `fallocate`, as on ext4,
xfs and tmpfs — also one that changes no byte and no size (an allocation
inside the file, a `KEEP_SIZE` one, a punch past the end). Such an
`fallocate` stays metadata-only and lease-free (§12): if no session is
open it starts one, and the close commits a manifest that names no new
chunk.

An mtime set is ordered against the session's flush by the inode's
operation lock, which the flush holds from taking the session until
its commit returns: the set lands in the session before (the commit
publishes it) or on the row after, never between — there the commit
published the write's time over a `utime` made after the write had
returned. The log orders the two records alike, so every replica
replays the same mtime. A set with no session open on its node takes
no lock (a file only being read never makes it wait). Across nodes the
order is close-to-open's: a session on another node commits its
writer's mtime at that node's close, over a set made after the write
but before that close.

A store into a shared writable `mmap` is a write only once the kernel
writes its page back: at `msync`, `fsync`, the `munmap`, the close, or
the kernel's flusher. Without the writeback cache (§12, not built) the
kernel neither stamps the store at its page fault (FUSE inodes are
`S_NOCMTIME` then) nor writes dirty pages back before a time-setting
`setattr`, so `store; utimensat(OLD); munmap` ends with the writeback's
time, where ext4 keeps `OLD` (stamped at the fault, before the set).
The write cannot tell that store from one made after the set
(`utimensat(OLD); store; munmap`, which must move mtime), so every
write stamps the session, also one the kernel flags `FUSE_WRITE_CACHE`:
POSIX lets a mapped store mark the times any time after it, and a
changed file left with a time from before the change would mislead
`make` and rsync's size-and-mtime check. Any FUSE file system that
stamps its writes behaves the same; an `msync` before the set keeps it.

A close is no change of its own, however late its commit runs (`back`,
a busy sequencer): the commit leaves the file the ctime of its last
change, not its own time. The manifest commit carries the session's
last data change, stamped from the hybrid logical clock every inode
time comes from (§4), and the file keeps the later of that and the
row's ctime — any change since (`fchmod`, `fchown`, `fsetxattr`, a
`futimens`, another node's) stamped the row itself. Never the mtime: a
`futimens` may have set that anywhere, an hour ahead included (`tar x`,
`cp -p`). The ctime is the record's stamp, so every replica replays it,
and it never runs ahead of the sequencer's clock, whose next change of
the file must stamp above it: the sequencer observes a forwarding
writer's stamp before it commits, so a writer ahead of it moves its
clock up rather than its ctime being cut back — within a skew
tolerance of the sequencer's wall clock
(`CONSTELLATION_HLC_SKEW_TOLERANCE_S`, 300 s). The stamp is any
client's and a clock never comes down, so a client with a bad clock
must not drag every clock in the cluster: past the tolerance its stamp
is not observed (a warning, once) and that commit's ctime is the
sequencer's time. `write; fchmod; close` therefore keeps the
`fchmod`'s ctime, as ext4 does.

**Dedup and the condemned check.** A chunk upload is a create-if-absent,
or a `HEAD` first when a positive hint (the existence cache, a peer's
chunk set) says the chunk is probably there already. A chunk below
`CONSTELLATION_PROBE_MIN_BYTES` (256 KiB) never probes on a guess: a
miss would cost a second serialized round trip, a hit only resends a
small body. Only a dedup hit, an upload that finds its chunk already in S3
and relies on it, needs GC's condemned pointer, and reads it after the
hit (§14).

**Concurrent drains.** A sync round's upload pass, a close's drain and
an `fsync`'s overlap, and files of identical content share chunks. A
drain leaves a chunk another drain is uploading to it and waits for that
upload, which settles the waiting drain's pending rows for the chunk too
(content addressing: one upload serves every claim). Only a chunk the
other drain did not get into S3 (it failed, found the bytes missing,
or its pass was held on a metered network or ended before uploading it)
is the waiting drain's to upload again; so a write-through close or an
`fsync` never succeeds before its chunks are in S3, and never fails
because another drain uploaded them.

**One node losing S3.** If a node's own S3 path makes no progress for
`CONSTELLATION_CHUNK_HANDOFF_AFTER_MS` (6 s), its drains hand the chunks
to a peer that reaches S3 (the lease holder first): the peer fetches them
from this node over P2P, verifies their hashes, uploads them, and
answers once they are in S3. The invariant is unchanged; only *who*
uploads changes, and `through` still means "in S3 before `close()`
returns". Later drains hand off at once while there is still no progress
(for 30 s). With no such peer (a single node, P2P off, every peer cut
too), a write-through close or `fsync` still needs S3: it waits for it
(ADR-66), and fails with `EIO` only at a permanent failure, the soft
timeout or the kernel's request timeout. A flush holds no lock while it drains: its per-inode
operation lock ends with its commit, so `stat` and `ls` of other files,
and the next read and write of the file itself, never wait behind the
upload, nor does the next close's commit (its own drain waits for every
chunk of the file still going up).

### Streaming writes: files larger than the cache

Reads are size-unbounded by construction (prefetch ahead, evict clean
behind: a 10 TB file streams through a 50 GB cache). Writes get the same
property via **eager chunk upload**: because chunks are immutable,
content-addressed, and invisible until the manifest commits at
`close()`, the daemon uploads a chunk as soon as the writer moves past it —
hash, compress, PUT, demote dirty → clean → evictable. The cache then holds
only the in-flight window, and maximum file size is bounded by S3, not
local disk (a 10 TB file's spilled manifest is ~2.5M entries, tens of MB
compressed — one blob, loadable). Failure cases stay clean: an abandoned or
crashed write leaves orphan chunks for grace-period GC; a writer
re-dirtying an already-uploaded chunk produces a new hash and a superseded
garbage object (write amplification on pathological patterns, never
incorrectness). Two inherent exceptions: **pins** require full residency by
definition (admission-checked), and **offline writes** cannot drain
eagerly, so disconnected write capacity ≤ free cache space — the spool
bound of §9.

### Scratch directories

A shared directory marked with `user.constellation.scratch=1` is a
node-private staging namespace. Creates, writes, renames within the scratch
tree, and unlinks update only the local replica and cache: they do not acquire
a lease or append shared log records. Scratch contents are purged on every
mount and are never visible from another node.

Renaming a regular file from scratch into the shared namespace is an explicit
**Publish** operation. It uploads the file's chunks, then atomically creates
the shared inode and manifest through the ordinary mutation path. Existing
content-addressed chunks are reused. Moving shared content into scratch, or
publishing directories and other unsupported file types, fails with `EXDEV`;
hard links cannot cross the boundary. A crash before Publish can leave only
local scratch state and unreferenced content-addressed chunks for normal GC —
never a shared-log record that names an incomplete file.

### Unlink while open (orphan inodes)

POSIX semantics — `unlink` removes the *name* immediately; the inode and
data survive while any process holds an open handle; real deletion happens
at last close — hold **cluster-wide**: "any process" means on any node.
(NFSv3's `.nfsXXXX` silly-rename files exist because the server doesn't
know client opens; Constellation avoids the problem with explicit claims.)

- **Namespace**: the `unlink` record removes the dentry everywhere at once
  — but applying it never purges the inode: at nlink=0 every replica
  retains the inode + manifest in orphan state (deref-tracked), so a
  holding node resolves handle → manifest → chunks entirely from its own
  DB, independent of the unlinking node. A node applying it while holding
  open handles additionally marks the orphan held locally and keeps
  serving those handles normally.
- **GC protection = holds**: a node with open handles on orphaned inodes
  advertises them in a TTL'd `holds/<node-id>.json` record (`cli::holds`):
  the inodes and every chunk hash their manifests name, with an expiry.
  The §14 sweep keeps every chunk (and metadata node) a live hold names,
  both when it marks and again right before it deletes. Crash safety
  falls out: a dead node stops renewing, its hold expires, orphans reap —
  no leaked cruft.
- **Zero cost on the hot paths**: normal `open()` never touches holds — the
  record exists only for the rare intersection *open handle × unlinked
  inode*. It is one object per node (all its held orphans; absent when the
  set is empty, the usual state), written by a background task that the
  sync task nudges after every applied segment and that otherwise runs
  every `CONSTELLATION_HOLD_REFRESH_MS` (half the lease TTL; the expiry
  is three refresh periods out) — neither `open()` nor `unlink()` waits
  on it. The same task reaps every orphan no view has open, which is
  what removes a foreign unlink's record from a node that never had the
  file open.
- **What the asynchrony costs, precisely**: a GC round waits one lease
  TTL between publishing its candidates and deleting, and re-reads holds
  right before deleting, so a node that has applied the unlink by then
  and can reach S3 is covered. The horizon does *not* help here — it is
  measured from the chunk's write time, and a long-open old file is the
  common case (a log rotated away under a reader). A node that applies
  the unlink later than that — it lags the log by more than a lease TTL,
  or is partitioned from S3 — may find the chunks gone when it next reads
  uncached bytes: `EIO` on that handle, the edge noted below. This never
  dangles a committed reference: no committed state names an orphan.
- **Held across a rebuild**: a namespace rebuild on the holding node (a
  deposition recovery, a retention-gap rebuild, §14) carries the files
  its views have open and the rebuilt namespace no longer names across
  the swap as orphans, records and manifests included (also one whose
  unlink is in the part of the log the node missed: here it still had its
  name), and re-stamps the hold from the rebuilt replica; a node with several
  views reaps on `unlink` only when no view has the inode open.
- **Last close, cluster-wide**: when the final hold disappears (release or
  TTL expiry), the inode's chunks deref and ride the normal GC horizon.
- **Writes to orphans** are allowed (POSIX): flushed as inode-keyed log
  records, so other nodes that also had the file open see them under normal
  close-to-open rules — and better: `fsync()` (or close, or the background
  flush) is the *publication point*. Remote holders apply the record and
  push-invalidate the inode's pages (§12), so reads through their existing
  handles return the new bytes after flush + propagation (ms on a LAN) — no
  reopen needed, which for an orphan is impossible anyway. Concurrent
  orphan writers serialize at the file's sequencer like any file.
  (Contrast NFS: silly-rename `.nfsXXXX` name resurrection, and remote
  holders notice writes only when the attribute cache times out, seconds
  later.) Scratch shortcut: an orphan with a single local
  holder that was never opened elsewhere never flushes at all — the
  open-unlink-tmpfile pattern runs entirely in the local cache.
- **Kernel references count as holds**: the kernel may keep an unlinked
  inode without any open handle (an `O_PATH` descriptor, which
  `open("/proc/self/fd/N")` reopens, as on any local filesystem). Under a
  frontend that declares it reports the kernel letting go
  (`FrontendCaps::reports_forget`: the FUSE adapter; never a host that
  drives a view without a kernel, whose kept inodes would never be
  reaped), the view that unlinked a file keeps the orphan, its data and
  its unpublished writes until the kernel lets go of its last lookup of
  the inode, not only until the last close, and reports it to the hold
  task as open. The FUSE adapter counts the lookups its replies hand the
  kernel and tells the view only when a `FORGET` brings the count to zero:
  the kernel also forgets single lookups of inodes it still holds, and a
  `FORGET` of more than was counted keeps the inode rather than reap it
  ([ADR-31](DECISIONS.md#adr-31-the-fuse-adapter-keeps-the-kernels-lookup-counts)). The hold claims it
  only once the reference outlives a short grace (≤ 1 s, well inside the
  lease TTL a GC round waits; the view asks the hold task to wake for it,
  whatever its refresh period), so the unlink's own lookup, let go of as
  the unlink returns, never costs a hold write; an orphan with no data (a
  removed directory, a file never written) is never claimed. A session
  handover carries these references; a restart ends them with the
  kernel's (the mount goes).
- **An orphan is the whole inode**: it keeps its xattrs (in `orphans`,
  one key per name beside its record, since the record's inline set is
  small and the spilled form lives in the replicated `ns`) and its
  attributes, and `setattr` and the xattr ops through a descriptor or a
  kernel reference change them there, journaling nothing — the inode has
  no name, so no other replica can reach it. A removed (empty) directory
  becomes an orphan too, on every replica that applies the `rmdir`, so a
  process's working directory or an `O_PATH` descriptor of it answers as
  on a local filesystem; the reaper drops it as soon as nothing
  references it. An unlink that speculation later rolls back restores the
  inode as it was before (§4): what was changed on it as an orphan
  meanwhile, never journaled, is not kept.
- **Removed elsewhere = stale handle**: an inode removed by another node,
  or by another view of this one, is not kept for this view's kernel
  references (the view keeps no lookup table). Every op on such an inode
  itself — `getattr`, `setattr`, `open`, `readlink`, `link`'s source,
  `readdir`, the xattr ops, and the handle ops `read`, `write`, `flush`,
  `fsync`, `fallocate`, `seek` — answers `ESTALE`, as NFS does (an
  `O_PATH` descriptor's `/proc/self/fd/N`; an open handle keeps its
  inode, so it never meets this); a path walk that meets it is retried by
  the kernel with fresh lookups, so a missing *name* still answers
  `ENOENT`, as does every op addressed by a parent and a name. An inode
  this view removed itself is not stale: it answers as on a local
  filesystem until the kernel's `FORGET`.
  Until this node applies the remote unlink, and for the kernel's
  attribute TTL after, the reference still shows the old attributes
  (`nlink` 1): the bounded close-to-open window (§6).
- **Fast path preserved**: unlinking a file nobody has open (the vast
  majority) takes the ordinary route — no holds; the deref waits only for
  the kernel's `FORGET`.
- **Edge**: a node offline with an orphan open can only read its cached
  chunks anyway; if its unrenewable hold expired and GC collected the rest,
  uncached reads after reconnect return EIO. Optional mitigation:
  **orphan-prefetch** — on remote unlink of a locally-open file, eagerly
  fetch its remaining chunks so the handle is self-sufficient.

## 4. Metadata Plane

The metadata plane is one ordered log in S3, one lease that decides who
appends to it, and a full replica on every node. Everything else in this
section exists to make that simple shape fast (forwarding, delegation,
streaming) and safe to fail over (request ids, speculation, positions).
For the roles (root, backup, delegate, requester) and the words below in
plain language, see [Roles and terms](GLOSSARY.md).

The sections below and the code use the vocabulary of Vertical Paxos and Delos
(plan 43). The **configuration master** is the versioned register that decides
who may order writes and with which group: for the root, the lease object
(`Lease`: holder, epoch, `backups`, `config_version`, `ack_policy`) with
`nodes/` and `designations/`; for a delegation, the root's log (`DelegateNode`,
`DelegateNodeGroup`, `DelegateNodeEnded`; `DelegationTable`). A
**configuration** is one version of it, and its **group** is the nodes that
hold the sequencer's rows under it: the holder and its listed backups, or a stream's delegate and its recorded backup (the
delegate and the root when none is recorded) (`durable_jseq`,
`deleg_stream_durable`). A row is **committed** when every member of the group
in force when it was journaled holds it, or when a log segment carrying it
landed. A **seal** is a member's persisted refusal of any further row of a
configuration, which fences the old sequencer before a reconfiguration
(`Meta::backup_seal`, `PeerMsg::DelegSeal`); the rows a sealed member holds
past the **archive** (the S3 log and its slot CAS, which fences a deposed
sequencer's late segment a second time) are the **sealed tail**, re-shipped by
the reconfigurer (`backup_tail`, `apply_backup_tail`). A **lone sequencer** (a **singleton**) is a
root whose roster object lists no write-eligible node but itself, judged as of
the event it answers in ([ADR-50](DECISIONS.md#adr-50-a-root-answers-alone-only-when-one-roster-object-lists-no-write-eligible-peer)).
**The roster object** (`core/roster.rs`) is the node's one membership view,
written by its core from the stamped registry reads, the directory, every
message received and its own lapses: an older read is ignored, a read that
could not be completed only adds (and makes the peers unknown), a complete one
replaces, and unknown means peers. A root with a write-eligible peer, however
far, unlinked or unmounted, never answers from its disk alone: it waits for the
archive, or for the backup it brings up (`Core::backup_could_be_had` remains
the candidate and delegate test; the RTT budget no longer decides who answers
alone). Knowledge older than the node's own lapse (a pause, a freeze, a held
runtime) is not knowledge: after a lapse even a true singleton waits for the
archive until a read issued after it arrives (the core asks for one in the
lapse's own event, `Action::RefreshRoster`). A
freeze shorter than the lag probe's threshold (about 187 ms) counts as no
lapse; a node that registers in so short a window is the singleton's
accepted death-then-join window, which ends at that node's first message to
the root or at the next read
([ADR-33](DECISIONS.md#adr-33-commit-is-the-configured-groups-acknowledgement-vertical-paxos-over-s3)). Its answers to its own
node's clients are the one speculation the design keeps. A **non-stealable** authority (an offline designation, a
continuation epoch's hold) is never replaced while its holder lives. **The epoch hold**
(plan 46 M1.4, [ADR-40](DECISIONS.md#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay)):
an epoch with two or more members is a group of the owner and one member
(`CommitRule::Group { on: GroupOn::Hold }`, its version the continuation
epoch's number, since the membership is fixed per epoch). The owner streams
its journal to every member; a member answers `StreamAheadAck` once its store
has committed a batch, and a row of the hold is answered, to the owner's own
clients and to a member's forward alike, once a member has acknowledged it
(`durable_jseq_cfg` is the highest acknowledged seq): one LAN round trip more
than the answer from the owner's disk the hold gave before, by design. The
first measurement at the M1.4 exit, about 7 ms per op for a serial writer, was
the stream-ahead holdoff (5 ms) the answer waited behind; an open hold with a
group now sends a batch at once when none awaits a member's acknowledgement,
and a serial writer's own ops take 0.25 to 0.44 ms at the median on four file
systems with two nodes (an epoch of three or more nodes loses the speed-up when
one member is slow). A batch no member
has acknowledged is sent again after 250 ms. An epoch of one member has no one
to wait for: its hold is `Final` for its own node's clients and answers them
at once; another node's op waits for the hold's end (`AwaitingArchive`, the
requester keeps asking, [ADR-87](DECISIONS.md#adr-87-under-acklocal-another-nodes-write-is-acknowledged-only-once-it-is-in-the-bucket-or-on-a-group)). A member that does not
answer parks the epoch's answers until the client's deadline or the hold's
end, as any group does. The hold's rows are no longer a second copy that a
delegate counts without a member's acknowledgement, and no requester holds a
shadow of a hold's answer as non-stealable: the hold's `NonStealable` kind is
deleted (designations and sticky grants keep it until stage 2). A member keeps
the rows it acknowledged as committed and the next claimant carries them;
`leave` (retire) is the one end of a hold that is not a takeover. The rows a
node keeps as a **member copy** of a group it no longer sequences for (a
deposed holder's committed unshipped rows, a backup's tail once its holder's
lease moved on to a later epoch, a successor's copy of the tail it re-ships)
stay in a key range of the `backup_tail` keyspace of their own, apart from
the tail the node holds as a backup, until the archive carries them: the log
carries a re-shipped transaction's identity (`TailOf`), a marker's
`TailFollowsThrough { prev_epoch, through }` drops the rows the sealer's hold
did not reach, and `GroupAbandoned` hands them to the replay queue. A claimant fills the range
with the members' kept copies of the tenure it takes over before it serves
([ADR-51](DECISIONS.md#adr-51-a-takeover-collects-the-tenures-kept-rows-before-it-serves)). No type is
renamed for the vocabulary.

### Local store

(Each journal row records the commit rule it was written under and the
version of the configuration in force, `RowCommit` —
`Group { config_version, on }` (`on`: whose
copies the group counts, `GroupOn::{Archive, Root, Delegate, Hold}`, the
journal's stored form; it stayed after plan 46 M1.2 made one stream per
node), `Final`, or `Singleton { config_version }` — stamped when the row is journaled
from the one lookup of the configuration (`Core::rule_of`); a row of the
configuration in force answered without a commit while lone, and a row of any version answered in an epoch's hold, is re-tagged `Singleton`, in its own version; since plan 46 M1.1 step 5 a row of a replaced configuration keeps its rule, and a change of the lease's configuration
commits under the old rule and the new, [ADR-33](DECISIONS.md#adr-33-commit-is-the-configured-groups-acknowledgement-vertical-paxos-over-s3)); plan 43 C1-2, plan 46 M1.1. A holder sealed by a claimant keeps its unshipped
rows in the `member_copy` part of the backup keyspace, apart from the tail it
holds as a backup; C1-3.)

Every node keeps a **full metadata replica** in [fjall](https://github.com/fjall-rs/fjall)
3, an LSM key-value store (plan 29,
[29-fjall-metadata-engine.md](../plans/v1/done/29-fjall-metadata-engine.md);
it replaced SQLite, the choice ADR-9 records). One writer transaction at a
time keeps "namespace change + journal row" atomic; readers take lock-free
snapshots. Writes are synchronous, and a commit's journal write can wait
seconds on a slow disk. The FUSE threads, the `fsync` waiters and the
authority core's step write on threads of their own and wait there; an
ordinary async task writes through `store_io::store_call`, which moves
its runtime worker's other tasks elsewhere while it waits, so a stalled
commit does not take the runtime with it (finding 14). The keyspaces that
matter here:

- `ns`: the replicated namespace, in plan 28's key encoding (inodes,
  dentries, spilled xattrs, reverse links, and subsystem rows such as the
  delegation table and the quota). Its key set is exactly what a published
  commit holds. A dentry carries a copy of its inode's attributes, so a
  listing with attributes is one range scan, while the inode is a directory
  or has one name; a non-directory with two or more names has *remote*
  dentries (`ino` and `kind`) and its attributes are read from the inode
  record. The form is a function of the inode's `kind` and `nlink`, written
  in the transaction that writes the inode record, so every replica holds
  the same bytes and a `link`, `unlink` or attribute change costs the same
  at any number of names
  ([ADR-36](DECISIONS.md#adr-36-a-dentry-copies-its-inodes-attributes-only-while-the-inode-has-one-name)).
- `primaries`: each inode's primary name (the lowest `0x04` key of `ns`),
  with a flag for an inode that has exactly one name, so the first name of an
  inode is a point get and a seek at that name, not a scan over the
  tombstones that unlinked names left. Local derived state like
  `xattr_by_name`, not published or journaled: it is maintained in the `ns`
  funnel, in the transaction of the name write. A bootstrap writes the rows
  from the key-ordered cursor, on a second thread, and a `bootstrapping`
  marker in `local` (set and synced by the caller of the load before either thread ingests, removed
  and synced once the load, the log replay from the commit and the recorded
  commit are done) makes a store whose bootstrap never finished refuse to
  open; the node removes it and bootstraps again
  ([ADR-42](DECISIONS.md#adr-42-a-takeover-gate-whose-journal-work-is-done-serves-the-generations-it-inherits)).
- `journal` and `journal_tx`: the local operations not yet in the log,
  with one row per transaction (where it ends, its op and rid, its epoch).
- `spec`, `spec_live`, `pending_replay`: the speculation log (below).
- `completed`: `rid → outcome` for every request the log has executed or
  refused.
- `backup_tail`: on a backup, the holder's unshipped journal (§9).
- `orphans`, `pending_upload`, `dirty`, `chunk_ref`, `local`: unlinked-but-open
  inodes, the upload queue, and node-local bookkeeping.

Every write to `ns` goes through one funnel that records the before-image
of each key it changes when the change is speculative. Commits reach OS
buffers, not stable storage; state that safety rests on is synced before
it is acted on (§9). Keyspaces with a tiny live set and a delete per
operation (the journal, the upload queue, speculation) are compacted in
the background once they churn, so a daemon does not slow down with
uptime.

The full tree is browsable offline on every node (`ls`/`stat`/`find` always
work); file *content* is readable as far as the chunk cache reaches.

### One log, one root lease

There is one log, `log/p0/<seq:016x>.zst`, and one lease over it,
`leases/p0.json`. (Plan 29 removed the per-subtree partitions and their
two-record cross-partition renames; plan 30 scales writes out with
delegations over the one log instead, below.)

- **Segments** are zstd batches of `LogRecord`s, CAS-created with
  `If-None-Match`: a sequence-number collision is the conflict detector.
  Each segment is stamped with the lease epoch (fencing: a deposed
  holder's late segment is refused) and with the journal position it
  ships through. A transaction is never split across segments, so an op
  and its `Completed { rid }` always land together. The holder ships
  whatever is journaled every sync round (500 ms, or at once when a
  `close()` or `fsync()` nudges it), in segments of at most 4 MiB.
  The cost of building a segment is the batch's own: the origin guard reads
  the batch's `journal_tx` heads, never a keyspace that keeps a tombstone for
  every shipped delegate row.
- **Records** are the namespace operations (`mkdir`, `create`, `unlink`,
  `rename`, `link`, `symlink`, `setattr`, `write_manifest`, xattrs,
  `snap_create`, `snap_delete`, `clone`, quota, atime) plus plan 30's
  control records: `Completed { rid }` and `Refused { rid, code }`
  (exactly-once, below), `InboxAck` (the S3 inbox), the delegation records
  (the root's `DelegateNode`, `DelegateNodeGroup` and `DelegateNodeEnded`,
  and the delegate's own rows `SubtreeReleased` and `StreamReleased`: the
  delegation table, below; they replaced `Delegate`, `Recall`, `RecallCut`
  and `DelegGroup`), and `TailFollowsThrough` (a takeover that re-ships a
  predecessor's tail and how far its hold reached; `TailFollows` in older
  logs), `TailOf { epoch, jseq }` (the identity of a re-shipped
  transaction, `(epoch, jseq)`: the tenure and the first journal seq of the
  journal that first held it; the first record of the re-shipped
  transaction, kept through any number of re-ships), `GroupAbandoned {
  epoch, gen, through_known }` (an operator gave
  a group's rows up: in a takeover's marker for the root group, `gen` 0, and
  beside the `DelegateNodeEnded` of a generation, `gen` the generation; §9)
  and `DropHeld` (the decision of an operator's `repair drop-held`: the
  transactions it rolled back, which members and backups retract and no
  replica lets into the log, and the stream positions it fills with a no-op
  row; §9; ADR-59), with `DropHeldSpans` right after it (how far the numbers of
  those transactions reach). The set is an append-only registry, like the manifest
  entry types.
- **The commit chain** (plan 28,
  [28-s3-native-metadata-store.md](../plans/v1/done/28-s3-native-metadata-store.md))
  replaced checkpoints. Only the lease holder publishes commits: a
  content-addressed tree of the namespace (`packs/`, `blobs/`) whose root
  is CAS-created at `commits/<seq>` and records the log position it
  covers (`applied`). A new node restores the head commit and replays the
  log from there. Commits are log prefixes: the holder substitutes the
  before-image of every key its unshipped journal touched
  ([Write-path hygiene](../reference/features/write-path-hygiene.md#who-publishes-commits)).
- **The root lease** grants exclusive *append* authority over the log.
  The object records the holder, the epoch, the expiry, `released`, the
  nodes waiting for it (`wanted_by`), and since plan 30 the backups, a
  `config_version`, the `ack_policy`, whether the tenure granted read
  delegations, and the nodes retired while it named them. The TTL is 60 s,
  renewed at about half-TTL, and a lease is *usable* only with more than
  its expiry margin, `min(1 s, TTL/4)`, left.
- **Leases are sticky.** A holder releases only when a node has asked
  for the lease (`wanted_by`), its journal is empty, it has held the lease
  for 5 s, and it has been idle for 30 s or the request is 5 s old. It
  never releases while a delegation or a lock grant is live (both are
  capped by the lease), inside a lock grace (its taker would wait the
  whole grace again), or while the only nodes asking are across a P2P
  partition from a side that is using it (they are served through the
  inbox instead). The holder may also move the lease to the
  write-rate-weighted medoid of the writers
  ([ADR-15](DECISIONS.md#adr-15-holder-driven-placement-no-election),
  [Lease placement](../reference/features/lease-placement.md)); since
  plan 30, placing subtrees on their writers (below) matters more. A name
  in `wanted_by` is withdrawn by its owner when the escalation that
  registered it ends, and a name an inbox batch gave expires at half the
  wanted grace: a link outage that has ended does not move the lease
  ([ADR-24's amendment](DECISIONS.md#adr-24-the-hybrid-s3-inbox-for-writes-without-a-p2p-path)).
- **Acquire and takeover.** A node acquires the lease by CAS (create, or
  swap an expired or released object), tails the log to head, ships an
  epoch marker at the next slot (which fences the old epoch in the log),
  and keeps its view closed behind a *takeover gate* until the
  predecessor's stranded work is settled (below). There is no "offline
  branch" to reintegrate any more: a predecessor's unshipped tail is
  replayed by its requesters (Layer A), re-shipped by a sealed backup
  (Layer B), or does not exist (`ack=s3`); see §9.

### Request ids and exactly-once

Every mutation carries a request id `Rid { node, incarnation, seq }`,
assigned once per FUSE operation and kept across every retry, redirect,
replay and path (P2P, inbox, lease). The incarnation is set at every
mount, above every incarnation any earlier process of the node id used: the
registry's mount record (`mounts/<node>.json`, conditional PUT) holds it, so a
state directory restored from an older copy cannot repeat one
([ADR-93](DECISIONS.md#adr-93-a-mounts-incarnation-and-ino-range-come-from-the-registry-q-incarnation-reuse)).
The record is also the admission test of a mount: it carries the nonce of its
last write, noted and synced in the state directory that made it before the
write is sent, and a directory that does not hold that nonce is refused before
it writes, claims or serves anything, with or without unshipped work. A newer
directory of the node has mounted since, and may hold acknowledged rows that
are nowhere else; the older one would also resume the node's sticky and
designated generations and answer other rows at stream positions already used.
A record that went back to an earlier write of the directory, or is gone, is
told apart from that: the bucket is behind, and an operator who knows that no
newer directory exists has it written again (`repair mount-record`). An empty
directory never meets a record: it claims a node id nobody had.
Executing an op appends `Completed { rid }` in the same
transaction; a definitive refusal appends `Refused { rid, errno }`. Every
replica folds these into `completed`, and a sequencer answers a rid it
already executed from there (or from an in-memory map of recent
outcomes), never executing it twice.

A forward whose reply times out is *in doubt*. The requester retries the
same rid: the same holder three times with backoff, up to two redirects,
then the lease path, which tails to head and checks `completed`. A settle that waits on the lease path does not wait silent: a tick probes one reachable node at a growing
backoff beside it (the carrier, the cached holder, the peers in turn; no
attempt is spent and the acquisition is untouched; only an outcome ends the wait,
any other answer is heard and the node it names is asked next), and its second deadline asks
once more ([ADR-78](DECISIONS.md#adr-78-a-client-settle-on-the-lease-path-keeps-probing-reachable-nodes)).
A settle that still holds inbox batches is probed so only after the inbox reroute sent it to the
holder and it then reached the lease path (not from an inbox wait) ([ADR-84](DECISIONS.md#adr-84-a-settle-the-inbox-reroute-sent-to-the-lease-path-keeps-probing)). Log GC
keeps every segment younger than `CONSTELLATION_COMPLETION_RETENTION_S`
(900 s), so the check always covers the op's whole window. The `completed`
rows and the holder's `recent` outcomes that dedup a copy of the rid outlive
that window while a copy can still run: a row is dropped only once its
requester has published a floor that kills the rid (at or below it, not
pinned: decided, and one echo budget past its last forward, and with no inbox
batch of it unresolved), and a copy of such a rid is discarded
([ADR-88](DECISIONS.md#adr-88-no-error-is-told-while-a-copy-of-the-write-may-still-take-effect-phase-1-core-fences-and-journaled-refusals)).
An op still
unanswered when its own attempts end (1.5 lease TTLs) is *settled* before
its client hears anything: under the same rid, from the same client entry,
a settle goes the op's own route (this node as the sequencer, a delegate, a
forward, the inbox, the lease path), and the sequencer in force answers the
rid's outcome — the late success, or a refusal — or, having none, journals
`Refused { rid, ECANCELED }` (`ABANDONED_CODE`) and answers `Abandoned` once
that row is committed, like any refusal. The client hears `EIO`, and the op
never takes effect: every later copy of it (a forward delayed in the
network, a parked execution, an inbox batch, a replay) can execute only at a
sequencer in force for its keys later, which holds the refusal first — the
same sequencer's `completed`; a successor, whose takeover gate re-ships the
committed tail before it executes anything; the root after a delegation's
end or recall, which drains the delegate's committed rows first — and dedups
to it. A successor answers a settle on the keys it owns as soon as its gate's
journal work is done, without waiting out the read quarantine behind it (a rid
that took effect is held, never accepted before the quarantine); a settle on a
live generation of another node is redirected to its delegate, which the gate
keeps renewed ([ADR-42](DECISIONS.md#adr-42-a-takeover-gate-whose-journal-work-is-done-serves-the-generations-it-inherits));
a settle on keys whose generation the gate recalled on demand is held until the
cut is journaled and then answered as the gate's own
([ADR-44](DECISIONS.md#adr-44-a-takeover-gate-whose-journal-work-is-done-recalls-on-demand)).
Only when no
sequencer answers within the rest of the deadline (twice
the lease TTL: an isolated requester) does the client hear the *unsettled*
`EIO`, retryable by rid, which may still land (`client_unsettled_eio`); there
is one more such case: an op sent to a non-stealable holder (a sticky grant or
a designation) that did not answer is never refused for good by anyone else (the
root's unjournaled `EROFS`, the inbox drain's refusal), since the holder may
have run it and its row lands late. The executors decide this, not the
requester's memory: a forward carries the generation it was routed by and the
highest generation the rid ever touched; a designee runs it only under the
generation it was routed by (else `Fenced`), and the root refuses for good (`EROFS`)
only a rid that touched none, otherwise it answers `HolderUnreachable` and
holds; a cross-subtree `EXDEV` stays final. Every final refusal of a rid
that was ever in an inbox is journaled and answered once committed, so that
its batch, drained later, dedups to it; the root's own touched inbox-ever op
under a live non-stealable holder goes to that holder, as a requester's does. A rid that was ever in an inbox
is never run by a designee of a non-stealable generation, the lease holder's
own included: the holder refuses it (`EROFS`) as a row of its stream, after its
dedup, so no clock decides whether a refused rid also ran. The drain halts such
a batch instead of refusing it, and a rid of unknown history counts as touched; a
settle of an untouched one that comes back `Fenced` is routed afresh, never
resent to a designee by its generation; the lease holder itself decides such a
settle instead of fencing it. The
client hears the unsettled `EIO` at the deadlines, counted apart
(`unsettled_nonstealable_holder`;
[ADR-47](DECISIONS.md#adr-47-an-executor-runs-a-forward-only-under-the-generation-it-was-routed-by),
whose amendment has a holder that was deposed before its takeover gate opened
release its stopped stream to the next root, which replaced the requester's marks of
[ADR-45](DECISIONS.md#adr-45-an-op-sent-to-a-non-stealable-holder-is-never-refused-for-good)). The
settle window is the least (under `ack=s3` an op that a non-stealable holder
may have run is held while the root answers it as alive and undecided, until
a settle window after its last such answer:
[ADR-77](DECISIONS.md#adr-77-under-acks3-an-unsettled-end-for-a-non-stealable-holders-row-is-held-while-the-root-is-alive-and-undecided)): a root that holds the settle for the end of a
generation it outwaits says so (`Held`'s `outwait_ms`) and the client waits for
it, at most two settle windows, a reclaim horizon, a takeover window, a seal
window and a delegation request timeout past the settle's start (69.5 s after
it with the defaults instead of 30 s;
[ADR-18](DECISIONS.md#adr-18-exactly-once-forwarding-with-request-ids)). The
same identity makes replays, backup re-shipping, inbox drains and delegate
streams exactly-once without further machinery
([ADR-18](DECISIONS.md#adr-18-exactly-once-forwarding-with-request-ids),
[Forwarded mutations](../reference/features/forwarded-mutations.md#exactly-once-identity-and-in-doubt-handling)).

The unsettled `EIO` is held to one rule, kept by the executors from their own
clocks: an op whose client heard it never executes later ([ADR-49](DECISIONS.md#adr-49-a-late-landing-is-bounded-by-what-the-executor-itself-can-see)). Every
unsettled `EIO` ends a settle window (under `ack=s3`, one after the root's
last non-final answer for an op a non-stealable holder may have run, [ADR-77](DECISIONS.md#adr-77-under-acks3-an-unsettled-end-for-a-non-stealable-holders-row-is-held-while-the-root-is-alive-and-undecided)) (an op in flight in an epoch that refuses
writes settles first), a settle's `Abandoned` refusal observes no keys so a row
held behind a lost chunk cannot hold it (it waits only for the end of an ended
delegation it falls under, [ADR-109](DECISIONS.md#adr-109-a-delegations-end-reaches-the-log-after-its-rows)), and an `EIO` for a row that waits
behind a chunk that exists nowhere is a labelled, allowed class; a settle
whose last answer was a live root's such `Held` asks that root once more at
its deadline, and waits one forward timeout for the answer
([ADR-58](DECISIONS.md#adr-58-every-unsettled-eio-ends-a-settle-window-and-a-settles-refusal-waits-for-nothing)). A drain
runs an inbox op only from a read it issued less than half a settle window ago
(older bytes are discarded and read again); a replay of a row nobody
acknowledged, or of another node's, only settles; a forwarded park is dropped
at the end of its tenure and otherwise runs only if its rid arrived that
recently; a settle's inbox tombstones run alongside it, and only the unsettled
`EIO` (and the inbox settle route) waits for the last one's acknowledgement. A
tombstone that fails ends the op in an `EIO` labelled `isolated-from-s3`, and
is retried in the background. A lease holder that is also the designee of a
generation stays open until route fencing (plan 46 C9) closes it: freshness
does not, and the earlier claim that it did was wrong.

### The replica is a log prefix plus explicit speculation

*Being replaced in part: the server's replay of stranded ops by rid (and
the conflict copies it produces) goes with
[plan 46](../plans/v1/wip/46-committed-or-final.md) stage 2
([ADR-40](DECISIONS.md#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay));
the capture and before-images stay. This text changes with the code.*

A node often applies effects before the log has them: a requester's
*shadow* of its acknowledged forward, an `Exists` hint from a refusal, the
holder's own unshipped transactions, records streamed ahead of S3, a
delegate's unappended transactions. Each is *speculation*: written with
the before-images of every key it touches, in the same transaction, and
retired when the log confirms it.

A segment from a later epoch *strands* older speculation, and so does a
deposition. Recovery rolls back to the earliest stranded entry, redoes
what still stands, and replays the stranded ops **by rid** through the
current sequencer. A replay the namespace no longer admits is a genuine
conflict and becomes a `.constellation-conflict/` copy; that is the only
source of conflict copies. A tailed segment that overlaps outstanding
speculation is applied *under* it (rolled back, applied in its log place,
redone), so a replica never holds a log record on top of state from later
in the log. A new holder's takeover gate strands, applies any backup
tail, runs its replay queue and drains the inbox before its view opens,
so it never validates against phantom state
([ADR-19](DECISIONS.md#adr-19-the-replica-is-a-log-prefix-plus-explicit-speculation),
[Forwarded mutations](../reference/features/forwarded-mutations.md#speculation-and-stranded-op-recovery)).

### Positions and log streams

Every reply carries the **position** it was evaluated at: the log
sequence, plus the unshipped journal position `(epoch, jseq)` if it had
one, plus per-delegation stream positions. A replica can tell from a
segment's `through` and its delegation origins whether it has everything
a position names. Positions are the currency of §6's session guarantees,
strict reads and lock handoffs.

Followers receive shipped segments over **direct log streams** from the
holder (`LogSubscribe`), applied through the same code as S3 tailing,
fencing included; a gap, timeout or slow subscriber falls back to S3
tailing. Gossip carries only hints, membership and digests (this
supersedes ADR-17's payload push). Under a backup (§9), the holder also
streams backup-acknowledged transactions **ahead of S3**, contiguously
from the applied log, and subscribers apply them as speculation: a
forward waiting for its own transaction is answered from that stream
instead of from the next S3 round trip. A continuation epoch's holder
(§5.3) streams its journal ahead the same way, and its members keep
following it
([Close-to-open modes](../reference/features/cto-modes.md#direct-log-streams),
[Durability and failover](../reference/features/durability-and-failover.md#pre-s3-streaming)).

### Acknowledgement and durability

*Being replaced in part: `ack=local` goes with
[plan 46](../plans/v1/wip/46-committed-or-final.md) stages 1–2
([ADR-40](DECISIONS.md#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay)).
A singleton (its roster lists no write-eligible peer) answers from its disk;
any root with a write-eligible peer, near or far, linked or not, mounted or
not, answers under a group, a sticky non-stealable grant (its own, in the
subtrees it dominates: [ADR-55](DECISIONS.md#adr-55-a-root-with-peers-and-no-group-writes-the-subtrees-it-dominates-under-its-own-sticky-grant)), or the archive
([ADR-50](DECISIONS.md#adr-50-a-root-answers-alone-only-when-one-roster-object-lists-no-write-eligible-peer)). `Backup` and `S3` are unchanged. This text changes with
the code.*

**One rule per stream, named by its configuration** (plan 46 M1.1, steps 2 to
7). There are no answer classes. A sequencer's commit rule is looked up from
its configuration, once (`Core::rule_of`: `Group` with the configuration's
version and its members, `Final`, or `Singleton`), and a journal row is stamped
with it (`RowCommit`, in the version of the configuration in force at the row's
position). An answer carries the row's rule (`AnswerSource::Sequenced`), and
what a deposition or a takeover does to a row follows the rule it was written
under. `status.ack.classes` counts the definitive answers by it: `group` (a
configuration with members), `final`, `singleton` and `archive_waits` (a
configuration with no member, whose rows the archive commits); `group` and
`archive_waits` are disjoint. The simulation judges every answer against the
configuration the cluster's own state shows, in every delegated configuration
by default (`strict_commit`): zero I1, and every row's version the
configuration's at its position (`row_version_matches_config`).

What a sequencer's acknowledgement means is the tenure's `ack_policy`,
chosen per filesystem and topology
([ADR-21](DECISIONS.md#adr-21-layered-durability-and-seal-based-failover)):

- **`Local`** (Layer A, free): the sequencer is a singleton, as of the
  answering event ([ADR-50](DECISIONS.md#adr-50-a-root-answers-alone-only-when-one-roster-object-lists-no-write-eligible-peer)): its roster object lists no write-eligible node
  but itself, no registry read newer than that one could not be completed, none
  of its own lapses is newer than the read, no node the roster does not list
  has messaged it or is linked to it that the read cannot speak for, and no
  other node holds a live generation of its. Unknown is not alone: before the
  first complete read, after one that could not be completed, and across the
  node's own lapse it has peers. A root with any registered write-eligible
  peer waits for the archive for its own ops too, whether the peer is far,
  unlinked, partitioned or unmounted (until plan 46 M1.3 step 9 lets it answer
  its own subtrees by delegation; a node that will not be mounted again is
  retired with `leave`). Its own node's op is acknowledged once it is on the
  sequencer's disk, the one speculation a deposition may roll back (it
  replays by rid). It is given only if a clock read taken
  where the answer leaves finds the lease still usable with the margin; a
  step that stalled past that waits for the archive or a renewal, or is in
  doubt once deposed
  ([ADR-52](DECISIONS.md#adr-52-a-singleton-answer-leaves-only-on-a-fresh-reading-of-a-usable-lease)). A lone root's journal is no second copy for anyone
  else: a delegate with no recorded backup counts the root's appended row
  only once the root's own configuration has committed it
  ([ADR-41](DECISIONS.md#adr-41-a-delegate-counts-the-roots-copy-only-through-rows-the-roots-tenure-has-committed-interim-rule-for-q16),
  as amended by plan 46 M1.1: its lone-journal branch removed), which for a
  lone root is the archive: a lone root paused past its expiry is taken over
  from the archive alone, and a row answered on its journal would be lost
  with the delegate (an epoch hold's journal counts only through a member's
  acknowledgement, plan 46 M1.4: see "the epoch hold" below). The root's answering alone is a configuration the lease records
  (`singleton`): the transition to and from a peer's configuration is a
  `config_version` bump committed under old and new (plan 46 M1.1 step 5), so
  nothing is answered alone until the archive carries the journal through it,
  and a node that sends the root a message of any kind and that the roster does
  not list counts as a peer from that message on. A row keeps that rule across the holder's own tenure gap
  too: a re-taken lease (or a restart's) answers an earlier tenure's gated row
  only once the archive carries it
  ([ADR-53](DECISIONS.md#adr-53-a-row-keeps-its-configurations-rule-across-its-holders-own-tenure-gap)).
  Another node's forward is acknowledged once its segment
  is in the log: its row is journaled `Archive`, a deposition keeps it as
  a member copy, and the requester's retry by rid is its only other copy
  ([ADR-33](DECISIONS.md#adr-33-commit-is-the-configured-groups-acknowledgement-vertical-paxos-over-s3),
  plan 43 C2).
- **`Backup`** (Layer B, automatic when a peer is within
  `CONSTELLATION_BACKUP_RTT_BUDGET_MS`, 5 ms): the holder streams whole
  journal transactions to its backup and acknowledges only what every
  listed backup holds: such an acknowledgement is a commit by the root's
  group
  ([ADR-33](DECISIONS.md#adr-33-commit-is-the-configured-groups-acknowledgement-vertical-paxos-over-s3)).
  A backup's acknowledgement covers only rows that the holder's present
  bring-up of it sent, or that the log has: a holder that lost its journal's
  end gives numbers again, and the backup keeps aside what it had under them
  ([ADR-144](DECISIONS.md#adr-144-a-backup-answers-only-for-what-this-bring-up-sent-it)).
  A backup counts only from its acknowledgements of appends made at a
  configuration version that lists it, and a claim of the lease, by seal
  or by TTL, carries the group's sealed tail (§9). Nothing committed is
  re-executed: a deposed holder keeps the committed rows it had not shipped
  as a member copy instead of replaying them, a backup whose holder's lease
  moved on keeps its tail the same way, and a requester's or subscriber's
  entry for a row answered or streamed as committed survives the takeover and
  retires when the successor's re-ship (each transaction led by its identity,
  `TailOf`) reaches it
  ([ADR-33](DECISIONS.md#adr-33-commit-is-the-configured-groups-acknowledgement-vertical-paxos-over-s3),
  C1-4). Failover takes about 1.5 s in the harness and
  2.3–4.7 s from `kill -9` to a new holder on EC2 ([RESULTS](../../bench/remote/RESULTS.md#failover-time)), and loses
  nothing acknowledged.
- **`S3`** (Layer C, `fs create --ack-policy s3`): acknowledged once its
  segment is in the log, group-committed per sync round.

A cluster whose peers are all far away picks no backup and stays at local
speed for each node's own writes (hard constraint 4); a write another node
forwards waits for one S3 commit. §9 has the failover rules.

### Delegated sub-sequencers

One lease and one sequencer for the whole namespace would make every
other writer pay a round trip to it, across an ocean if need be. So the
root delegates subtrees to their dominant writers over P2P, keeping one
lease and one log
([ADR-23](DECISIONS.md#adr-23-delegated-sub-sequencers-over-one-log),
[Delegations](../reference/features/delegations.md)). Since plan 46 stage 1
([ADR-40](DECISIONS.md#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay))
a grant goes to a *node* and covers a set of subtrees under one stream:

- **The records** keep a replicated delegation table: who sequences a
  subtree, the stream's configuration and the end of its generation. The root
  journals three of them, and the delegate writes two as rows of its own
  stream (none touches an inode or a dentry):
  `DelegateNode { node, gen, dirs }` opens generation `gen` of `node` with
  its first record, and a later record of the same generation *grows* the
  live stream's set (a node has one stream, one group and one cut, however
  many subtrees it holds); each of `dirs` is a `SubtreeGrant { dir, kind }`
  with kind `Placed`, `Sticky` or `Designated`.
  `DelegateNodeGroup { node, gen, version, backups }` is the stream's
  configuration (versions rise from 1; no record means version 0 and no
  backup, a group of the delegate and the root).
  `DelegateNodeEnded { node, gen, through }` ends the generation and carries
  its cut: `through` is the highest stream index the root appended (further
  when the root held the generation itself), and every row of the generation
  past it is void, never in the log and never acknowledged, so every replica
  reads the cut from the record and none infers it. In the delegate's own
  stream the holder writes `SubtreeReleased { node, gen, dir, at }` (it
  releases one subtree; `at` is the last stream index that touched it) and
  `StreamReleased { node, gen, through }` (it releases every subtree: an
  unmount, a suspension, `constellation release`); the generation itself
  ends with the root's `DelegateNodeEnded`. The holder applies its own
  release rows ahead of the log, so a whole release empties its view of the
  stream at once, and a grow the root journaled before it appended the row can
  reach the holder afterwards: a holder that released its whole stream takes
  up no subtree of it again while the stream is live, and such a grow ends
  with the stream, by the root's `DelegateNodeEnded` (a restart reads the
  holder's node-local released-whole mark, written with its release row and
  cleared by the log's end, to know it)
  ([ADR-64](DECISIONS.md#adr-64-a-release-cuts-first-the-holders-stop-is-a-stream-row-and-settles-are-answered-there),
  the WP6.2 amendment). The table
  (`DelegationTable`, one `NodeStream` per `(node, gen)` with an index from
  each subtree's directory) is these records applied in log order; a commit
  carries it and a bootstrapped replica learns it from the head commit. A
  node's leave is a record too, `NodeLeaving { node, req, leaving }` (a row
  of its own beside the table, not part of it; the latest row in log order
  wins, and every root reads it before it grants). A
  stream whose set is empty stays live until the root ends it. A root does not
  release its lease (idle release, or a handoff to a wanter) while a
  delegation is live, and then, for one settle window, not while a settle it
  sent into a generation that has since ended is still to come back
  ([ADR-64](DECISIONS.md#adr-64-a-release-cuts-first-the-holders-stop-is-a-stream-row-and-settles-are-answered-there),
  W2 C4). A stream never
  mixes grant kinds: it holds stealable grants (`Placed`, or a manual
  delegation) only, or sticky grants only, or designations only.
  Delegations never overlap and never nest, and the root directory is not
  delegated.
  These replaced `Delegate { dir, node, gen }`, `Recall`,
  `RecallCut { dir, gen, through }` and `DelegGroup { dir, gen, version,
  backups }`, which kept one generation per directory, in plan 46 M1.2
  step 8a; no reader of the old records is left, and a file system written
  before is recreated.
  A generation number is minted by the root tenure that grants it and
  carries its epoch (`gen = epoch << 32 | n`, `n` from the node's counter,
  synced before the grant leaves), so two tenures (one of them deposed
  without knowing it) never mint the same number, and nothing a node keeps
  of a grant the log never carried is read as another grant's
  ([ADR-43](DECISIONS.md#adr-43-a-generation-number-carries-the-epoch-of-the-tenure-that-minted-it)).
  A placed or manual grant lasts `CONSTELLATION_DELEGATION_TTL_MS` (5 s), is
  renewed by the delegate, and is capped by the root lease. A sticky grant or
  a designation has no TTL end: the root never takes it back on time. Its
  holder still renews it, and what the holder may do for others while cut off
  is bounded by that renewal (below). A core stuck in one step (a
  store write behind a slow disk) does not lapse a renewed grant: the
  delegate's lane sends the renewals its core cannot, and the root's P2P
  service answers a renewal itself while the root's core is stuck, extending
  only a window its core opened and has not closed, under the lease
  certificate the core publishes after every step
  ([ADR-23](DECISIONS.md#adr-23-delegated-sub-sequencers-over-one-log),
  amended by plan 41).
- **Ownership** is a local ancestor walk: a dentry belongs to the
  delegation containing its parent; an inode's own keys to the one
  containing its primary link's parent. An op whose keys have two owners
  is cross-subtree.
- The delegate validates against its replica (authoritative for the
  subtree, since every write there goes through it), journals the row, and
  streams its transactions in order to the root. The root appends them
  without re-validating, in order, and only once each transaction's `deps`
  (the delegate stream positions the requester had observed) are in its
  replica: no replica ever holds a record whose causes are missing. A
  requester whose causal past names more than 8 streams the log it applied
  does not carry yet holds the op until 8 or fewer remain: never sent short,
  and not to the root
  ([ADR-69](DECISIONS.md#adr-69-an-op-whose-causal-past-overflows-the-stream-table-is-held-at-its-requester)).
- **A delegate acknowledges once its group holds the row** (plan 43 C2,
  [ADR-33](DECISIONS.md#adr-33-commit-is-the-configured-groups-acknowledgement-vertical-paxos-over-s3)).
  The rule is a property of the stream's configuration, not of the row: a row
  carries the version of the `DelegateNodeGroup` configuration it was
  journaled under (`RowCommit::Group { config_version, .. }`; `Final` for a
  stream of non-stealable grants, whose rows are answered at once). With no
  backup recorded the group is the delegate and the root: the root's
  append of the row, once its own tenure has committed it (shipped, or held
  by every backup it gates on; the root's acknowledgement carries that prefix
  as `committed` beside the appended cursor `through`), is the second copy,
  because a row only the root's journal holds does not survive a root its
  backup has sealed
  ([ADR-41](DECISIONS.md#adr-41-a-delegate-counts-the-roots-copy-only-through-rows-the-roots-tenure-has-committed-interim-rule-for-q16),
  as amended by plan 46 M1.1: its lone-journal branch is gone, and M1.2
  kept the rule rather than reverting it). Once a `DelegateNodeGroup` record
  names a backup (chosen by RTT to *the delegate*, never the root), the group
  is the delegate and that backup. The delegate counts a backup only once
  its own replica's table records it, i.e. once the record is committed in
  the log; while a change it asked for is not recorded yet, an
  acknowledgement needs the members of both versions, and a backup leaves
  the record only once every index acknowledged through it is at or below
  the root's committed prefix or in the log (the transposition of the
  lease's add-then-record and remove-when-covered rules). The node has one
  stream, so its rows are one total order under one group and one cut: a row
  has no dependency on an uncommitted row of another generation of the node,
  and nothing is acknowledged past the cut without being in the sealed tail
  (the cross-generation rule of
  [ADR-39](DECISIONS.md#adr-39-a-delegates-group-acknowledgement-waits-for-the-rows-dependencies-on-its-other-generations)
  was deleted with the state it guarded, M1.2 step 12). The class of an
  answer is fixed when the row is journaled, and a retry of a rid whose row
  is still uncommitted waits for the row like the first answer did. No
  delegate answers from its disk alone (plan 46 M1.2 step 13,
  [ADR-40](DECISIONS.md#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay)):
  the root grants a placed or manual delegation only to a node with a group
  within `CONSTELLATION_BACKUP_RTT_BUDGET_MS` (a recorded backup, or the root
  itself within the budget; a budget of 0 admits no peer; the link is judged
  by its best round trip over the last placement tick, not its latest
  sample), so every answer of a delegate waits for its group (the root's
  append, when no backup is recorded) and a writer with no peer in budget is
  forwarded to the root until a sticky grant. A sticky or designated grant is
  final for its holder's own clients; another node's forward waits for the
  root's archive, or its epoch group
  ([ADR-87](DECISIONS.md#adr-87-under-acklocal-another-nodes-write-is-acknowledged-only-once-it-is-in-the-bucket-or-on-a-group)).
  A retry the root's own stream answers from a row the root decided as the
  root waits for that row's commit by the root's rule. A node that no
  longer holds the lease never answers from its own journal
  ([ADR-87 amendment A](DECISIONS.md#adr-87-amendment-a-a-dedup-answer-from-a-root-row-of-the-nodes-own-journal-waits-for-that-rows-commit)).
  The delegate's own FUSE fast path writes
  first and waits for the group afterwards: it journals the row with the
  commit rule the core has published for the generation at the moment the row
  is journaled, and returns once the generation's commit point covers the row
  (a designee's rows at once); a delegation lost meanwhile puts the op in
  doubt and it goes back through the core by rid. At the end of a generation
  the rows past its cut that nobody was answered for are dropped, not
  replayed (their clients retry by rid at the new owner); and a generation
  whose latest record names a backup is not ended before that backup answers
  its seal, since rows acknowledged through it may be nowhere else (the
  operator's `repair abandon` ends it at the root's cursor and journals
  `GroupAbandoned { epoch: 0, gen, through_known }` in the same transaction as
  the `DelegateNodeEnded`, the log's permanent record that rows the group may
  have acknowledged past the cut are lost). A delegate whose journal may have
  lost its unsynced end (it held the generation before a reboot) does not take
  it up again, so the end goes through that backup or the root's cursor
  ([ADR-33](DECISIONS.md#adr-33-commit-is-the-configured-groups-acknowledgement-vertical-paxos-over-s3)).
  A delegate's committed answer stays committed across a root takeover: the
  requester's shadow of it is not rolled back (the delegate re-streams the
  row to the next root); the root appends a stream's rows verbatim under
  their origin `(gen, idx)`, and a sealed stream's tail is applied verbatim in
  one transaction (`MetaError::TailDiverged` if it does not apply); a
  subscriber's stream entry of the root's append of a row retires by the
  successor's re-ship, which names it (`TailOf { epoch, jseq }`, the identity
  of a re-shipped transaction, kept through any number of re-ships); no
  successor re-ships a row that the log has already, shipped ahead of one that
  was held back included
  ([ADR-138](DECISIONS.md#adr-138-a-takeover-puts-no-grant-end-or-leave-into-the-log-a-second-time)); a
  delegate that takes the root over re-appends its own rows the tail lacks,
  verbatim under their stream origin, before its generation ends (a node that
  re-claims its own sealed lease re-journals its appends of a delegate's rows
  behind its committed own rows, in the tenure's order, each with the class
  it was journaled with); a deposed
  root keeps another node's rows it appended as a member copy, and the next
  root seals the predecessor's stream before it ends a generation it
  inherited with no recorded backup (`prev_roots`); the deposed root's own
  journal copy of such an append retires once a later tenure's segment lands
  every outcome it carries under another identity
  ([ADR-33](DECISIONS.md#adr-33-commit-is-the-configured-groups-acknowledgement-vertical-paxos-over-s3)).
- **Cross-subtree ops** (renames and hard links across streams, `rmdir` or
  rename of a delegated root) go to the root, which *recalls* the
  subtrees involved first, then executes alone. A recall is a request
  (`ReleaseRequest`): the holder stops executing under the subtrees, hands
  their lock grants back and journals the release as the next row of its
  stream (`SubtreeReleased { dir, at }` per subtree, or `StreamReleased` when
  nothing is left of its set), and the root sequences ops in the subtree only
  after it has appended through `at`; the stream's other subtrees stay
  delegated. A request for some subtrees that stays unanswered becomes a
  recall of the whole stream, and a holder that cannot release by a row
  answers with the cut it ends at. A holder that must first recall read
  delegations under the subtrees releases in two rows: it journals
  `ReleaseCut` at once and stops executing there, and the release row once
  the reads are gone; the root answers a settle on those keys at the cut row,
  not the release row. The root's own stream is never cut. A release that
  cannot write a cut row keeps the held release, counted
  ([ADR-64](DECISIONS.md#adr-64-a-release-cuts-first-the-holders-stop-is-a-stream-row-and-settles-are-answered-there)). A stream that ends by a release is fenced in the store first: no later
  execution journals into it
  ([ADR-47's amendment](DECISIONS.md#adr-47-an-executor-runs-a-forward-only-under-the-generation-it-was-routed-by)).
  A placed grant whose holder is
  unreachable is outwaited and ended by TTL (`DelegateNodeEnded`, after its
  recorded backup's seal when it has one). A cross-subtree op on a sticky
  grant or a designation is refused whatever the holder's reachability
  (`EXDEV` across the subtree, `EROFS` under it) and no `ReleaseRequest` is
  sent; the root's own sticky subtree is released instead
  ([ADR-55](DECISIONS.md#adr-55-a-root-with-peers-and-no-group-writes-the-subtrees-it-dominates-under-its-own-sticky-grant)).
  Such a grant is never taken back by the root's own timer; it ends by the
  holder's release (its own leave's `LeaveNote` included), the operator's
  abandon, `undelegate`, an operator's leave of the node
  ([ADR-61](DECISIONS.md#adr-61-a-node-leaves-the-roster-only-after-the-log-has-ended-every-grant-it-holds)),
  a continuation epoch opening (`recall_all`), and, for a designation,
  `online`. A holder that claims the root lease releases its stream by the
  claim
  ([ADR-60](DECISIONS.md#adr-60-a-claim-of-the-lease-by-a-non-stealable-holder-is-its-release-and-ends-its-stream-after-the-streams-rows));
  one that claimed it and was deposed before its takeover gate opened releases
  the stopped stream to the next root
  ([ADR-47's amendment](DECISIONS.md#adr-47-an-executor-runs-a-forward-only-under-the-generation-it-was-routed-by)).
  A rename between two subtrees of one
  node's stream is no cross-subtree op: it is an ordinary op of the stream.
  The root delegates the released subtrees to the same node again after the
  op. There is no two-phase commit.
- **Placement** is automatic: the root sees every op's origin and
  delegates the *topmost* directory one node dominates (at least 70% of
  its ops in a 30 s window, above a rate floor), recalling a placed grant
  when the share stays below 50% for a 5-minute dwell, with a cool-down
  before it moves again. A dominant writer with no peer within the backup
  RTT budget (a far writer: every round trip of a 30 s dwell at least
  20 ms; every connected writer at a budget of 0) is granted a *sticky*
  subtree instead, which placement never recalls: it ends by its holder's
  release or the operator
  ([ADR-54](DECISIONS.md#adr-54-placement-grants-a-far-dominant-writer-a-sticky-subtree-and-recalls-placed-grants-only-after-a-long-dwell),
  plan 46 §5.3). The root itself is a candidate by the same rule while its own
  ops commit by the archive (a write-eligible peer evident: listed, heard or
  linked, never only a lapse or an unread roster; no group): it takes a
  sticky grant on the topmost subtree it dominates, never `/`, becomes the
  holder of its own stream and answers its own clients' ops there `Final` at
  local speed, once the root rows its position names are in the log (a deposition rolls
  those back while the stream's rows stay);
  a deposed root that is alive keeps the grant and streams it to the next root, and
  one that is a singleton again releases its own stream as its holder
  ([ADR-55](DECISIONS.md#adr-55-a-root-with-peers-and-no-group-writes-the-subtrees-it-dominates-under-its-own-sticky-grant)).
  A sticky subtree follows its dominant writer by *handover*: when another node
  dominates it, and the grant has been with its holder for the minimum tenure
  (30 s), the root asks the holder to release it; the holder does at once when
  none of its own ops is in flight there, else once they have been idle for the
  grace (5 s), and the root grants the subtree to the requester after the
  holder's release row. The root never ends a sticky grant itself; the writer is
  forwarded (final, at the round trip) meanwhile
  ([ADR-56](DECISIONS.md#adr-56-a-sticky-grant-changes-hands-only-by-its-holders-release-asked-for-a-dominant-writer)).
  A holder also releases a subtree its own ops have not touched for the idle
  release time (60 s), on `constellation release`, at an unmount (which hands
  back placed grants too, and after which the node takes and makes none) and before a
  suspension; its claim of the lease is its release, and ends its stream after
  the stream's rows
  ([ADR-60](DECISIONS.md#adr-60-a-claim-of-the-lease-by-a-non-stealable-holder-is-its-release-and-ends-its-stream-after-the-streams-rows)).
  A node leaves the roster only after the log has ended every grant it holds:
  its own leave releases and waits for the root's end of the stream, and an
  admin leave of a gone sticky holder is refused until `repair abandon`. The
  leave is the `NodeLeaving` log row: a root refuses grants to the node the row
  lists, a successor included, and a leaving node is answered only once its row
  is durable
  ([ADR-61](DECISIONS.md#adr-61-a-node-leaves-the-roster-only-after-the-log-has-ended-every-grant-it-holds)).
- **A non-stealable holder that is cut off** keeps writing for its own
  clients, and is limited in what it does for others, each bound measured on
  its own clock: it runs a peer's forward only inside the budget the requester
  echoed
  ([ADR-76](DECISIONS.md#adr-76-a-non-stealable-holder-runs-a-peers-forward-only-inside-its-requesters-echoed-budget))
  and while the root answered a recent renewal
  ([ADR-74](DECISIONS.md#adr-74-a-non-stealable-holder-runs-a-peers-forward-only-inside-a-renewal-window));
  its strict reads and the lock grants it makes end at its last renewal's
  window
  ([ADR-90](DECISIONS.md#adr-90-a-non-stealable-holder-reads-only-inside-its-last-renewals-window)).
  The requester of a forward may still be told an `EIO` whose row lands later
  ([ADR-75](DECISIONS.md#adr-75-an-eio-from-a-forwarded-write-may-still-land-a-holder-dark-from-its-commit-past-the-requesters-deadline)),
  and its settle is held while the root answers it as alive and undecided
  ([ADR-77](DECISIONS.md#adr-77-under-acks3-an-unsettled-end-for-a-non-stealable-holders-row-is-held-while-the-root-is-alive-and-undecided)).
- **Hot shared directories**: parent `mtime`/`ctime` are hybrid logical
  clock stamps (a peer's stamp more than `CONSTELLATION_HLC_SKEW_TOLERANCE_S`
  ahead is applied but not followed by the clock) merged by `max` and
  `nlink` changes are deltas, so creates
  in one directory commute and hold their parent only *shared*. A
  directory was once splittable into name-hash ranges (GIGA+); on real
  names a split measured 0.01× to 0.91× the throughput of none in every
  topology, and plan 46 D5 deleted the mechanism. Delegating the
  directory whole is the tool for writers far from the root
  ([ADR-38](DECISIONS.md#adr-38-automatic-directory-hash-range-splits-are-off-by-default)).

A node writing its own subtree therefore runs at local speed, and S3
request counts do not change, since there is still one log. Offline
designations (§5.2) reuse the same machinery without TTL expiry.
Leaseless optimistic commits, which would remove the sequencer
altogether, stay deferred
([ADR-28](DECISIONS.md#adr-28-leaseless-optimistic-commits-stay-deferred)).

**Wake-ups of the driver.** Two requests to the driver carry nothing and only
make the core look at its current state: `Journaled` (a delegate's fast-path
write: the next step streams the journal) and `Nudge` (a sealed chunk: a sync
round over what is pending). A view sends one only when none is queued and the
driver clears the flag before it acts on the request (`sync::WakeCoalesce`), so
a wake-up that races with the clear is either queued again or its row is
already in the state the driver reads next, and none is lost. Without it, a
single node holding its own sticky stream (ADR-55) queued one per write and one
per sealed chunk, tens of thousands deep, and a drain or a `getlk` waited
behind them for 30 to 60 s. A request that carries a payload or is answered
(`DrainInode`, `Barrier`, a lock request) is never coalesced.

### The S3 inbox

A requester with no P2P path to the holder (P2P off, the holder not in its
peer directory, or an outage to it longer than
`CONSTELLATION_INBOX_P2P_GRACE_MS`, 3 s) forwards through the bucket: it
CAS-creates batches `inbox/<epoch>/<node>/<n>`, the holder polls each
such requester with an adaptive backoff (and never one it is P2P-connected
to), and outcomes ride the log (`Completed`, `Refused`, `InboxAck`). An op
waiting in the inbox, or queued for it, is re-sent over P2P by the same rid
as soon as the link to the holder is up, from the lease read last seen (no S3
access needed), and only on a view at least as new as the node's own (never
while it holds or acquires the lease, never below an epoch it applied): its
batches are tombstoned first, and a tombstone that fails
leaves the op waiting on its batch
([ADR-68](DECISIONS.md#adr-68-an-inbox-op-is-rerouted-to-p2p-when-the-link-to-the-holder-is-up)).
Sustained demand (8 inbox ops, or 1.5 s of
waiting, within 10 s) escalates to a lease request: a create storm still
moves the lease, a sporadic write does not. Locks and strict ReadIndex
never go through the inbox
([ADR-24](DECISIONS.md#adr-24-the-hybrid-s3-inbox-for-writes-without-a-p2p-path),
[Forwarded mutations](../reference/features/forwarded-mutations.md#the-inbox-forwarding-without-p2p)).

The drain executes a batch only from a GET it issued less than half a settle
window ago on its own clock; older bytes are discarded and the key is read
again ([ADR-49](DECISIONS.md#adr-49-a-late-landing-is-bounded-by-what-the-executor-itself-can-see)).

### Locks

Cluster `flock`/`fcntl` locks are leased grants kept by the owning
sequencer (the root or the delegate of the file), in the same core that
sequences the file's mutations; their renewals also run in a lane beside
that core, so a stuck core step does not lapse them. §6 explains them.

### Protocol bounds

Every protocol bound (a deadline, cap, window or horizon that a safety or I4
argument rests on) is derived in one pure module,
`crates/authority/src/deadlines.rs`, from a few base knobs: the lease TTL,
the expiry margin, the read- and write-delegation TTLs, the lock TTL, the
forward timeout, the takeover window and the stream tick. The core, the
simulation driver and the simulation's classifier all read it, and it states
the invariants between the bounds once (`Deadlines::check`, asserted for every
simulated configuration and checked by the daemon as it starts, which cuts the
read-delegation TTL to fit D11/D11b (and D10, down to the default TTL) and refuses a `Refuse`-class violation
other than D2, [ADR-48](DECISIONS.md)). A new bound is added there,
with an invariant if it relates to another; a formula that is written again at
a call site is a defect. One hold is deliberately not bounded by the settle
cap: under `ack=s3` an unsettled end for a non-stealable holder's row waits
while the root answers as alive and undecided ([ADR-77](DECISIONS.md#adr-77-under-acks3-an-unsettled-end-for-a-non-stealable-holders-row-is-held-while-the-root-is-alive-and-undecided)), and the settle window
holds at least two forward timeouts (`D22`) so one lost reply does not end it. A settle that waits on the lease path ends at its `settle_until` plus at most one forward timeout for its last probe (up to the settle cap when that probe is answered `Held`, [ADR-78](DECISIONS.md#adr-78-a-client-settle-on-the-lease-path-keeps-probing-reachable-nodes)). A settle a takeover gate cannot answer yet is held by the gate until it opens, up to the settle cap (plus that one forward timeout on the lease path), and a gated root holds its own settle the same way ([ADR-79](DECISIONS.md#adr-79-a-takeover-gate-holds-a-settle-it-cannot-answer-yet)). A root whose decided answer to a settle waits only for its commit (the archive under `ack=s3`) holds the settle's deadline while its lease is usable, up to the settle cap ([ADR-82](DECISIONS.md#adr-82-a-roots-decided-answer-waiting-only-for-its-commit-holds-a-settle-capped)); a releasing root holds it too and is otherwise the `Busy` it replaces, and no such hold spends the settle's one claim extension or moves a settle's armed deadline earlier; a settle's inbox-to-lease-path deadline is clamped to its settle cap ([ADR-83](DECISIONS.md#adr-83-a-releasing-root-holds-a-settles-deadline-and-is-otherwise-its-busy)). A root whose release is in doubt holds a settle's deadline the same way while its term lasts, up to the settle cap ([ADR-85](DECISIONS.md#adr-85-a-root-in-doubt-about-its-release-holds-a-settles-deadline-capped)). The table of the bounds at the defaults is generated
into the [configuration reference](../reference/configuration.md#derived-timings)
([ADR-48](DECISIONS.md#adr-48-every-protocol-bound-is-derived-in-one-module)).

## 5. Write Authority: the One Rule

> A node may alter a subtree only while it holds an unexpired **authority
> chain** rooted in something that cannot be concurrently claimed.

Three roots exist:

- **the root lease** (§4), claimed by CAS on S3;
- **offline designations** (§5.2), non-stealable claims on a path;
- **continuation epochs** (§5.3), persisted agreements among the nodes
  of a P2P component during a bucket outage.

Every other grant is **derived** from the root lease and capped by it:
delegations (§4), read delegations (§6) and lock grants (§6). All derived
grants share one time discipline. The holder of a grant honours it until
`sent + ttl − margin` on its own clock, measured from when it sent the
request; the grantor treats it as live until `granted + ttl + margin` on
its clock; `margin` is the lease's expiry margin, `min(1 s, TTL/4)`. Each
side measures its own window as a duration on its own clock, so the offset
between the two nodes does not enter (plan 43 C7b,
[ADR-35](DECISIONS.md#adr-35-clocks-rate-not-offset)): the rule needs a rate
bound per node (below) and a margin that covers transit and rounding, not
clocks that agree. The few values that still cross nodes as wall stamps are
listed after the readings below. A grantor never gives more than it has
left, so a grant never outlives the lease it came from.

**A claimant judges the lease by its own observation** (plan 43 C7b). A node
never compares the holder's wall expiry with its own clock. It reads the
lease body, remembers the *renewal key* — `(holder, epoch, holder_clock,
holder_wait_ms, released)`, which changes exactly when the holder's honoured
window can: a grant, a renewal, a release, not a `wanted_by` edit, a mark or
a backup-set change — and the instant it first saw that key on its own wait
clock, and claims by TTL once a read still shows the key one *holder's* TTL
(`ttl_ms` in the body) later, with the CAS naming that read's tag. The holder
honours the key only until `honour(send) + ttl`, no later than true `T(send) +
ttl` (the honour reading never under-counts); the claimant first saw it after
it landed, and its wait reading never over-counts, so the holder's window is
over in true time when the claimant claims, whatever the two clocks say
about each other. A renewal that lands before the CAS changes the tag and
fails it; one after fails itself. A released or fenced lease is claimable at
once. The price is the cold claim: a node that first read the lease after the
holder died waits one TTL from that read (about 60 s at the default) where
it waited for the holder's wall expiry before; one that read it after the
last renewal pays nothing extra. A body without `ttl_ms` (an older build's, a
singleton's) is judged by the claimant's own TTL and the wall compare both.

The holder's side of that rule is measured on a local **honour clock**
(plan 43 C7-H1, `constellation_types::clock`): a monotone reading that never
under-counts real elapsed time (it counts time spent suspended, does not
follow a slewed clock, and follows a *forward* wall-clock step while
ignoring a backward one). A holder stamps what it sends and judges what it
honours (its lease, its lock grants, its delegation, its read delegations,
its right to answer strict reads) on that clock, so a wall-clock step on a
holder never extends a window it honours: a backward step changes nothing,
a forward step ends its windows early, by the step. A lease body's wall expiry is for status and for
bodies without `ttl_ms`; no node decides on a peer's. A fencing token carries
what its holder's window had left when the op left it, and the executor
honours it from its own receipt on its own honour clock (plan 43 C7b, phase
1). A horizon persisted across a restart is not read on the wall clock at all
(plan 43 C7a): see below.
A grantor or a waiter measures what it waits out (an owner's record of a
grant, a root's outwait of a delegation, a read-delegation grant, the
quarantines and graces after a restart or a takeover, a successor's floor,
the seal watch's silence) on a matching non-jumping **wait clock**: a monotone
reading that never over-counts and ignores every wall step, so a forward step
never ends a wait early and a backward one never lengthens it. A holder's
heartbeat names its lease's end on that clock too, so a successor's cap on its
floor is a difference on a clock no wall step moves.

A deadline that must outlive the process (the latest end of any read or lock
grant this node made, the last heartbeat promise) is persisted with the boot it
was measured on (plan 43 C7a, Appendix B row 14): its end on the wall clock
(for status), how far ahead of the write it was (its span), the boot id and the
raw clock's reading at which it ends. A restart on the same boot reads the time
left on the raw clock since boot (never stepped, never slewed, not counting
suspend, so conservative), so a wall step while the node was down, or while it
was up after the last write, moves nothing; a restart after a reboot, of a
value from an older build or of one with no boot waits the whole span from the
process's start. A graceful shutdown deletes a horizon that has already passed,
so an idle node's reboot waits for nothing; an ungraceful stop leaves it, and a
reboot after it waits up to the span (about a lock's TTL before the first lock
grant, about a read delegation's before the first acknowledgement as a
re-adopting holder). A successor's takeover floor is persisted the same way
when its marker lands (and the epoch its claim writes is recorded before the
claim goes out, for a successor that stops between the two): a successor that
restarts inside the floor comes back inside it, and does not answer or
acknowledge over the predecessor's grants.

Both readings pay for the node's oscillator (plan 43 C7a). A crystal runs fast
or slow by tens of ppm; each node budgets its own, `ρ`, at 1 000 ppm (0.1 %)
by default, 2 000 where the rate source is slewed by the host's time service.
The wait clock counts `1/(1 + ρ)` of the unslewed elapsed time and the honour
clock `1/(1 − ρ)` of it, so for any oscillator within the budget the wait clock
never advances more, and the honour clock never less, than real time, whatever
the span. Every holder/waiter pair is then safe with the margin it already has:
`margin ≥ 2ρ·T + transit`, with the `2ρ·T` paid by the readings and the margin
left as slack for transit, processing and rounding. No site adds a drift term.
The price is that the two clocks drift from the wall clock by `ρ` of the
uptime (86 s a day at 1 000 ppm), which nothing compares across nodes or
processes, and that a timer sleeps `ρ` longer than it counts. A heartbeat's
cap on a successor's floor is the one place that still needs `ρ` explicitly:
a beat sent before the renewal that set the lease's end is used only within
`margin/(4ρ)` of that end (250 margins at the default).

Liveness is on the wait clock as well: every timer, a client op's deadlines
(the forward and acquire timeouts, the S3-less bound, the inbox deadline), the
age of a queue or a retry, the idle and dwell times that release a lease, and
the stamps of the S3 path's stall test. A wall-clock step therefore neither
fails an operation early (a forward step) nor keeps one waiting past its bound
(a backward step), and does not make a healthy S3 path look stalled. What
still reads the wall clock is what is shown in status and logs, what is
persisted (with its boot stamp), what is an identity key, and the few values
that cross nodes as wall stamps (plan 43 C7b leaves exactly these):

- the lock cut and the barriers shipped between a root and a delegate (the
  delegate's stream head on a renewal, `LockHandback.barrier`,
  `DelegRenewed.lock_barrier`/`lock_cut_at`): they still assume the two
  nodes' offset is below the margin (plan 43 Appendix B rows 9 and 30; the
  root-anchored cut is C7b's last commit, after C4);
- a fencing token's absolute stamp, the older of the executor's two checks
  (above): the token is honoured only while both pass, and safety needs
  either the offset below the margin or the op's one-way delay below
  `2 × margin`;
- a lease body without `ttl_ms` (an older build's, a singleton's), judged by
  the claimant's own TTL and the wall compare both, and the lease body's wall
  expiry otherwise read by status and operator tools only;
- garbage collection, which compares object ages (S3's `Last-Modified`)
  with the collector's clock against a horizon of a week (Appendix B row 17);
- a batch's submission time in the S3 inbox, read for statistics only.

All transitions between roots are explicit and persisted before they take
effect. Heartbeats and silence now drive liveness decisions — a backup
seals a silent holder, an `ack=s3` peer takes one over, a node publishes a
promise when asked — but none of them fences anything. The fences are the
S3 CAS, the backup's seal, the log-slot CAS, the lease margin and the
promise (hard constraint 5).

### 5.1 Requesters, sequencers and the one appender

A node that does not own the keys of a mutation is a *requester*: it
forwards the op with its rid to the *owning sequencer*, which is the root
lease holder or the delegate of the subtree. Sequencers
validate and order; only the root **appends** to the log. A requester
with a stale table is redirected (`NotHolder`, at most two hops).

If the owner does not answer, the requester retries the same rid (§4),
then goes through the S3 inbox if it has no P2P path to the holder, or
the lease path if it does. The lease path is the one mechanism that works
with nothing but S3: the requester registers in `wanted_by` (never asking
over P2P, and withdrawing the name when its escalation ends: [ADR-24's
amendment](DECISIONS.md#adr-24-the-hybrid-s3-inbox-for-writes-without-a-p2p-path)),
and the holder releases (§4) or its lease expires and the requester takes it by
CAS. `CONSTELLATION_FORWARD=off` restores writer-follows-lease for every
write.

### 5.2 Offline designation

`constellation offline <path>` / `online <path>` — CAS-enforced, exactly one
designee per path, overlap-checked (`designations/`).

A designation is a **non-stealable delegation** to the designee
(`Delegate { designated: true }`): the same machinery as §4's delegations,
without TTL expiry, never recalled by placement or by a cross-subtree op.

- **Designee reachable → everyone still writes.** Other nodes' ops under
  the path are forwarded to the designee and sequenced there, and it
  streams them to the root like any delegate. Its answers are final to the
  designee's own clients; another node's op is answered once the bucket (or
  the root's epoch group) holds its row. At any instant the designee
  holds every change under the path, so its offline writes are always
  linear continuations.
- **Designee unreachable → others cannot write under the path.** An op
  under a designation that reaches the root is refused with `EROFS` if it
  was never sent to the designee (a rid that may have run there is held and
  ends in doubt instead,
  [ADR-47](DECISIONS.md#adr-47-an-executor-runs-a-forward-only-under-the-generation-it-was-routed-by));
  a cross-subtree op involving one with `EXDEV`. The designee keeps writing
  indefinitely, with or without S3 (its claim cannot be stolen), and its
  stream reaches the root when it reconnects.
- **Designee cut from the root under `ack=s3` → a peer's write waits.** The
  holder's answer waits for the root's archive, so the requester does not tell
  `EIO` while the root answers its settle as alive and undecided
  (`HolderUnreachable`, `Held`, `Busy`, `NotHolder`): the write blocks until
  the cut heals, the operator abandons the generation, or the root has been
  silent for a settle window ([ADR-77](DECISIONS.md#adr-77-under-acks3-an-unsettled-end-for-a-non-stealable-holders-row-is-held-while-the-root-is-alive-and-undecided)). A write is not freed by a FUSE
  interrupt meanwhile.
- **Designee cut from the root → its strict reads wait for a renewal.** A
  designee's writes are honoured without a time bound, but its strict reads
  (`--cto strict`) are served from its own replica only inside the window of
  the last renewal the root granted, `sent + ttl - m` on its own clock, the
  bound of a stealable delegate. The root's `repair abandon` ends the stream
  only after that window ([ADR-90](DECISIONS.md#adr-90-a-non-stealable-holder-reads-only-inside-its-last-renewals-window)):
  an abandoned designee that never saw the log's end therefore serves no read
  that the root's later answers can contradict. Past the window its reads
  wait for a renewal and then fail with `EIO`; they are never answered
  degraded. Under `--cto strict` every path step is a strict lookup, so an
  offline designee past its window also fails `open`, `create` and `mkdir`
  by path under its subtree with `EIO`; only files it already has open still
  write.
- **A peer's strict read under a non-stealable stream waits, then fails.** A
  node that reads keys under another node's sticky or designated stream
  does not read its own replica at the ReadIndex budget while the holder is
  unrenewed (a restart, a root failover, a takeover gate): it waits for the
  holder's position or the root's answer, up to `read_span` (the quarantine bound), and
  then fails with `EIO`, never degraded (a void note or table change after
  the read began does not turn it into a degraded read)
  ([ADR-90](DECISIONS.md#adr-90-a-non-stealable-holder-reads-only-inside-its-last-renewals-window),
  item 5).
- **Designee cut from the root → peers' writes run inside their requesters'
  budgets.** A non-stealable holder is honoured whatever the root says, so one
  that stalled (a suspend, a backlog) or read a forward held in the network
  would run it after its requester told the unsettled `EIO` and moved on, and
  the row would land after the requester's later ops (I4,
  [ADR-45](DECISIONS.md#adr-45-an-op-sent-to-a-non-stealable-holder-is-never-refused-for-good)).
  Every forward therefore carries the latest stamp its requester heard from the
  holder (the holder's own honour reading), the requester's wait since, and
  the budget the requester will still wait; the holder runs it only before
  `stamp + elapsed + budget - m` on its own clock, and otherwise answers
  `Stale` (nothing parked or journaled), which costs one round trip when the
  requester has no stamp yet. Settles, the designee's own ops and rids it has
  already decided are exempt. Since ADR-88 every executor is bound alike (the
  root and every generation of the node, with journal replays and best-effort
  atime batches exempt), and a root judges a park again when it releases it.
  A requester receives a stamp from a reply, from a log frame (its sender's
  own, and the stamps the root received directly from other nodes within a
  relay window) and the root from a subscription, a renewal, a stream batch or
  an acknowledgement, so the first forward to the root, to a delegate or to a
  backup that took over usually carries an echo already. No cross-node clock is read, and a designee cut
  from the root serves its peers as before. Not closed: a row executed in time
  whose reply is lost and which lands after the in-doubt answer (a holder
  outage longer than the remaining budget). A change that ran before its `EIO`
  may also arrive behind later, unrelated ones
  ([ADR-75](DECISIONS.md#adr-75-an-eio-from-a-forwarded-write-may-still-land-a-holder-dark-from-its-commit-past-the-requesters-deadline),
  amendment). The renewal window
  of the interim fence stays as a second condition in both modes, as a wait
  (`AwaitingArchive`)
  ([ADR-76](DECISIONS.md#adr-76-a-non-stealable-holder-runs-a-peers-forward-only-inside-its-requesters-echoed-budget)).
- **Designee goes dark right after running a peer's write → that write may
  land after its `EIO`.** A designee that journals a peer's forward, loses the
  answer and goes dark to every peer within milliseconds, staying away until
  within one ask cycle of the requester's deadline (up to `A` = 2 x lease TTL
  after the submit), ships the row when it returns: the requester's `EIO`
  means "may still land", as on an NFS soft mount. Retry a non-idempotent op
  only after reading the state again (a retry of the same keys is ordered
  after the first op at the designee; the application's other work is not;
  since ADR-87 only ADR-77's silence reaches it, in both modes)
  ([ADR-75](DECISIONS.md#adr-75-an-eio-from-a-forwarded-write-may-still-land-a-holder-dark-from-its-commit-past-the-requesters-deadline));
  the follow-up (doubt tombstones) closes it.
- **Designee gone for good → the operator ends the stream.** `constellation
  repair abandon <fs> --node N` (on the root) ends a designated or sticky
  stream at the root's cursor, after it has recalled, else waited out, the
  read delegations the holder granted (no read is served under an ended
  stream's grant; plan 46 Q5, C11; the root refuses the stream's renewals
  while it waits, and a returned holder grants no read before a renewal is
  granted, so the wait's deadline holds; the holder grants only to readers
  the void reaches, the roster and the directory's links, and a reader the
  core has not heard of yet reads through with no grant). The rows only the designee held, past the
  cursor, are lost to the log, and replay by rid, refused ones becoming
  conflict copies, if the designee returns. The root grants the node nothing
  again until it has heard from it since
  ([ADR-90](DECISIONS.md#adr-90-a-non-stealable-holder-reads-only-inside-its-last-renewals-window),
  amendment of 2026-12-22).
- **A designation that cannot be read** is never taken for none. While the
  objects cannot be fetched, the root ends no designation, and `offline` and a
  leave are refused. One object that is fetched and does not parse (a damaged
  one) concerns itself alone: the root keeps the delegation of the directory
  whose path has its name, `offline` is refused where it may overlap, and
  a leave of a node it may name, forced or not. Its path and its designee count
  as known only if what is left of it says so beside the path its name is the
  hash of; the path also if this node knows one with that hash. The refusal names
  the object. The way out is to restore it, or `constellation repair
  designation`, which shows what is left, keeps a copy under `quarantine/` and
  writes a released designation over exactly the version copied. The root then
  takes the path back as after `online`. `status` lists every damaged object.
  Until then, while the node goes online with another of its paths, the root
  asks for that one only. If the node can only give all of them back at once
  (its stream has stopped, or lost a row), the damaged one goes too, and a root
  that started after the damage does not delegate it again before the repair:
  nothing acknowledged is lost, but the node cannot write there offline.
- `offline --ro` grants a read guarantee (a pin) without write authority
  and creates no delegation.

### 5.3 Continuation epochs

When S3 is unreachable, nodes that still reach each other over P2P may
form a **continuation epoch**: leases move among the members over P2P,
writes journal locally, and everything flushes when S3 returns
([ADR-22](DECISIONS.md#adr-22-flexible-quorum-continuation-epochs-with-promises),
[Durability and failover](../reference/features/durability-and-failover.md#flexible-continuation-epochs)).

The danger is a missing node that still reaches S3 and takes an expired
lease the epoch is using. With `epoch_slack = 0` (the default) the epoch
therefore needs **every** write-eligible node: every live, non-read-only
registry record. Majority quorum is deliberately insufficient.
(The core's roster object, which decides who a root answers alone for, is
not this fail-closed copy: it never shrinks on a read that could not be
completed, [ADR-50](DECISIONS.md#adr-50-a-root-answers-alone-only-when-one-roster-object-lists-no-write-eligible-peer).) With
`epoch_slack = f` (`fs create --epoch-slack`, `fs set epoch-slack`) it
needs `N − f`, and the missing nodes are held off by **promises**:

- A promise is a node's word that it is in no open epoch and joins none
  for a while, a duration on its own wait clock, **made for one lease
  key** (`heartbeat/<node>`, persisted and synced locally before the
  PUT). It is published on demand only: when a would-be taker asks over
  P2P, when the node's own observation of a foreign lease key ran out and
  nobody can ask it, or when its slack changes. A steady cluster writes
  none.
- A node joins an epoch only once its own last promise has run out on its
  own wait clock, and promises nothing while its epoch is open.
- An S3 takeover of a lease another node held needs `f` *other* nodes with
  evidence for exactly the key being claimed: a heartbeat naming it, or a
  P2P answer to a request the taker sent after its own observation of the
  key had run out (§5.1's observation rule: a TTL on its own wait clock
  from its first sight of the key). A taker's `f` promisers and an epoch's
  `N − f` members must share a node, which would have to be in no open
  epoch at an instant after the key's lease had ended and yet a member of
  an epoch that formed before it. No clock is compared across nodes.
- The promise TTL is at most a quarter of the lease TTL, and a taker
  honours the largest slack any node advertises, so changing `f` is safe
  while it propagates.

What an epoch may carry:

- It carries a node's lease only if nobody outside the epoch can take
  that lease over early: a `Local` lease, or a `Backup` lease whose
  backups are all members. An `S3` lease is never carried, since any peer
  may take it over before its expiry (§9).
- It carries a lease only if the holder's claim was usable (outside the
  margin) when it joined. An epoch that ends up carrying no lease has no
  one to sequence writes, and refuses them at once with `EROFS`.
- No delegations exist inside an epoch (the root recalls them when it
  opens), and writes are acknowledged on the epoch holder's disk alone.
- The hold owner's epoch journal is speculation like any holder's
  unshipped journal (§4, ADR-19): captured with before-images, under
  the epoch its flush will ship under (the carried lease's for the
  carrier; the next one for a member that took the hold over, which is
  what its flush CAS grants). So the flush's ship plan skips exactly a
  transaction that waits for a chunk only a member has, and what depends
  on it, and ships the rest; the publisher substitutes them; and a
  deposed hold owner rolls back and replays by rid like any deposed
  holder. A write whose chunk's only copy is on a member gone for good
  is dropped by the operator (`repair drop-held --remote`, §9): a
  refused replay and a conflict copy, its refusal in the log, never
  silent loss.
- Members keep following the epoch holder's log stream, the only way the
  log can reach them while S3 is away, and the holder streams its
  journal ahead as it grows (§4, "Positions and log streams"). A member's
  forwarded write therefore completes in one round trip; its reply is
  never answered before the stream has delivered what it depends on.
  Members serve each other the chunks their epoch writes name.
- The hold moves to another member only if the holder's journal is empty
  and the requester has applied the holder's whole log. A node that
  handed its hold away, or closed its epoch, never takes that hold back,
  even after a restart. A member closes its epoch only once the carried
  lease is gone from S3 (the holder re-claimed it by its flush, released
  it, or lost it). The flush keeps the lease it re-claimed when no node
  asks for it, and a sole writer's lease; either way the next cut finds
  the node holding a lease, not an epoch with none that refuses writes
  ([ADR-67](DECISIONS.md#adr-67-an-epoch-flush-keeps-its-own-re-claimed-tenure-nobody-wants-and-a-sole-writers-lease)).
- A member leaves an open epoch for another only if its carrier proposes
  that one and names the open epoch as closed; a proposal handled late
  changes nothing. An acked promise stands until its activation or its own
  abort; a member that hears neither asks the others and waits for an answer
  ([ADR-99](DECISIONS.md#adr-99-a-member-leaves-a-promised-epoch-only-on-an-answer))
  ([ADR-98](DECISIONS.md#adr-98-an-open-epoch-gives-way-only-to-a-proposal-that-names-it-as-closed)).
- A member seals nothing that its epoch may carry, and its ack names what it
  sealed before
  ([ADR-118](DECISIONS.md#adr-118-an-ack-for-an-epoch-names-the-leases-that-the-member-sealed)).
- A member that can still reach S3 declines to join. A node whose own S3
  fails first asks every member to probe S3; if any does reach it, the
  outage is its own and it proposes nothing (its closes hand their chunks
  to a peer instead, §3).

If the component loses a member mid-epoch, the epoch **freezes**:
members refuse writes (`EROFS`) until it recovers or S3 returns. Shrinking
the write-eligible roster beyond `f` is an **operator action**
(`constellation leave`, §8), never a timeout: an unmounted or unreachable
node still counts until it is retired. An admin leave also fences the
retired node's leases, and epoch members abandon an epoch that carried a
retired or fenced node's lease (a member fences a dead carrier itself, and
the root that then takes over retires it). A node that enrolls during an
epoch is a known gap.

### Availability matrix

Per subtree, with P2P on and the defaults unless stated. "Write" means the
op executes and is acknowledged; "EROFS" means it is refused at once.

| Situation | Sequencer (holder, delegate or designee) | Other nodes |
|---|---|---|
| All connected | write at local speed | write: one round trip to the sequencer, local speed in a subtree delegated to them |
| One node cut from P2P, S3 up | write | the cut node writes through the S3 inbox (a few S3 round trips per op); no cluster locks or strict ReadIndex for it |
| Holder cut from P2P, S3 up | writes, serves the others through their inbox until their demand moves the lease to their side | write through the inbox, then locally once the lease moves |
| One node loses S3, P2P up | write; its closes hand their chunks to a peer after 6 s | write |
| Holder dies, a backup within the RTT budget | — | write again in ≈ 1.5 s in the harness, 2.3–4.7 s on EC2 (seal-based takeover), nothing acknowledged lost |
| Holder dies, `ack=s3` | — | write again in ≈ 1.5 s in the harness, not measured on EC2 (any peer takes over), nothing acknowledged lost |
| Holder dies, no backup (`Local`) | — | write again after the lease TTL (60 s) plus margin; nothing acknowledged is lost, except a singleton's unshipped rows when a node joined unseen (they come back as conflict copies, [ADR-50](DECISIONS.md#adr-50-a-root-answers-alone-only-when-one-roster-object-lists-no-write-eligible-peer)); acknowledged forwards are replayed by their requesters; with `f > 0` the taker needs `f` promises |
| Delegate dies | — | writes under its subtree wait for the root to reclaim it (TTL + margin ≈ 6 s), or for its recorded backup's seal and tail, which the root waits for without a bound: with the backup gone too, until a member answers or the operator ends the generation (`repair abandon --gen`, which loses the rows only that group held; [ADR-33](DECISIONS.md#adr-33-commit-is-the-configured-groups-acknowledgement-vertical-paxos-over-s3)) |
| Delegate cut from the root | stops sequencing at `sent + ttl − margin`; the rows past the cut that were never answered are dropped and their clients retry through the root | write through the root once it reclaims the subtree |
| Designee isolated | write | `EROFS` under the path |
| S3 down, at least `N − f` write-eligible nodes connected | write (epoch) | write (epoch) |
| S3 down, fewer than `N − f` connected | a root with peers but no backup acknowledges nothing until S3 returns (the archive), then refuses at its TTL; a singleton writes until its TTL | cannot acquire; reads work |
| S3 down, `ack=s3` | acknowledgements stall until S3 returns | the same |

## 6. Consistency Modes

Three things together define what a reader sees:

- **Session guarantees, always**: a node never answers a read from a
  state older than one its clients have already seen.
- **Close-to-open, per mount**: `--cto bounded` (the default, chosen
  from the EC2 measurements in
  [ADR-30](DECISIONS.md#adr-30---cto-bounded-stays-the-default)) or
  `--cto strict`.
- **Cluster locks, per daemon**: `--locks cluster` (the default whenever
  P2P is on) or `local`.

Concurrent writers on different nodes serialize at the owning sequencer by
forwarding, not by moving a lease
([ADR-4](DECISIONS.md#adr-4-consistency-default--close-to-open-strict-and-relaxed-opt-ins),
[ADR-20](DECISIONS.md#adr-20-positions-session-guarantees-and-two-close-to-open-modes)).
The "relaxed" mode of earlier designs (write locally, detect conflicts on
reintegration) has not been built.

### Session guarantees

A node keeps an `observed` watermark: the positions (§4) of replies whose
effects it has not installed locally, such as a refusal, an `Exists`
without a hint, or an op that waited for the log. An accepted forward
installed as a shadow does not raise it: the shadow already covers its
keys. Every FUSE read path (`lookup`, `getattr`, `readlink`, `open`, the
first `readdir` chunk, `getxattr`, `listxattr`) waits until the replica
reaches `observed`, unless speculation already covers the keys it reads.
The wait is bounded by `CONSTELLATION_SESSION_WAIT_MS` (2 s); on timeout
a read answers from the replica and is counted as degraded; under
`--cto strict` every read (not an unlink's replay or a lock grant's floor, and
not with a zero session wait, which disables the wait) waits up to `read_span`
and then fails with `EIO`
([ADR-90](DECISIONS.md#adr-90-a-non-stealable-holder-reads-only-inside-its-last-renewals-window)
item 6). The result
is read-your-writes and monotonic reads for every client of a node, at no
cost when the node is idle
([Close-to-open modes](../reference/features/cto-modes.md#session-guarantees)).
One read is never degraded: a read of a key an acknowledged row touches that
the node rolled back while the log lacks it (a deposition, a rebuild, a
takeover gate). It waits for the row's re-ship whatever the budget, and fails
with `EIO` after `read_hold_span` (the client deadline, the takeover window and
a forward round); it is never answered without the row, and the holds survive a
restart
([ADR-57](DECISIONS.md#adr-57-a-node-never-answers-a-read-from-a-state-that-lacks-an-acknowledged-row-it-rolled-back)).

### Close-to-open: bounded and strict

Neither mode orders two saves that overlap. If two nodes save the same file whole
(`O_TRUNC` and write) at overlapping times, each close lays its bytes over what is there,
and the file can be a mixture of both, without an error or a conflict copy. Programs that
can do that save by rename, which leaves one whole version, or take a lock.

- **`bounded`** (default): an open reads the local replica, which follows
  the log within the visibility bound: the log stream's delivery on a
  healthy cluster, S3 tailing otherwise. Session guarantees still hold per
  node.
- **`strict`**: an `open`, `lookup` or first `readdir` chunk on a node that
  is not the sequencer sees every `close()` another node completed before
  it began. It asks the owning sequencer for a position (**ReadIndex**)
  and waits for its replica to reach it; the answer is a position, not a
  record, so a later segment of an older write can never regress it. The
  answer may carry a **read delegation** (5 s, capped by the lease), under
  which later opens of that inode are local. Before acknowledging any
  mutation that touches a delegated inode (including an unlinked or
  replaced one), the sequencer recalls the delegation or outwaits it. A
  forwarded or inbox op waits for that (and for the grant quarantine)
  *before* it executes (the sequencer's own op waits for the grants that
  miss it, not for the quarantine), so its row never reaches the log while a
  delegation that misses it is live: whoever answers its requester from
  the log later answers after the delegation ended. A forward held longer
  than half its timeout is answered `Held` and retried by rid. The sequencer persists a grant horizon before it
  answers, so it grants nothing new after a restart until earlier grants
  have expired, and a fast successor waits the horizon out before it
  acknowledges anything. A delegate does the same
  for the read delegations it grants under its subtree (its own persisted
  horizon), and a restarted holder executes nothing and grants nothing
  until those have expired or every node has dropped them: its own writes
  park, a forward is answered `Held`
  ([ADR-46](DECISIONS.md#adr-46-a-restarted-holders-writes-wait-for-the-read-delegations-its-previous-process-granted)). Kernel caches have a zero TTL under strict,
  except on a sequencer that has not yet seen another node.

Strict costs nothing on a single node, about one round trip for a first
open on a LAN, and one WAN round trip for a write-then-open across
continents, the minimum strict close-to-open allows at that distance.
With P2P off there is no ReadIndex: a strict open tails S3 to head, so the
sequencer's own unshipped writes become visible at its next ship. A
`--write-mode back` writer's content becomes readable elsewhere only once
its chunks are up
([Close-to-open modes](../reference/features/cto-modes.md#strict-reads-readindex)).

`bounded` is the default
([ADR-30](DECISIONS.md#adr-30---cto-bounded-stays-the-default)). On EC2,
`strict` cost about 9× `bounded` per warm `stat` (about 0.3 ms more per
call, on AWS S3 and OVH alike), and `bounded` passed every correctness
check, including lock-coordinated git and SQLite, whose coherence comes
from the lock grant (see Cluster locks below). `strict` is for a reader that learns
of another node's `close()` out of band, with no lock between them
([Choosing a mode](../reference/features/cto-modes.md#choosing-a-mode)).

### Cluster locks

`flock` and `fcntl` locks exclude each other across nodes
([ADR-25](DECISIONS.md#adr-25-cluster-locks-are-leased-grants-from-the-owning-sequencer),
[Cluster locks](../reference/features/cluster-locks.md)):

- **Grants.** The owning sequencer gives nodes whole-file shared or
  exclusive *grants*; byte ranges and lock owners are resolved on the node
  under its grant. A grant is cached after the last unlock, so an
  uncontended re-lock costs no message.
- **Leased, with one time discipline.** A grant lasts
  `CONSTELLATION_LOCK_TTL_MS` (20 s), capped by the sequencer's own
  authority, and follows §5's discipline. It is renewed half-way through
  the window its holder honours it for, so a short grant is renewed
  inside its window too. A delegate grants nothing on less than
  `2 × margin` of delegation left, and keeps its delegation topped up
  while it has grants out. Renewals do not wait for the node's authority
  core, whose steps write the metadata store and can wait seconds on a
  slow disk: a renewal lane beside the core extends windows from the
  in-memory lock tables, only as the core could have extended them at
  that moment, under a certificate the core publishes after every step
  (the lease held, usable and not fenced, no epoch or delegation, the
  freshness rule of a tenure that can be taken over early; with the core
  stuck, the lane proves that freshness itself by reads of the lease
  object, dated at their send, overlapping at one per quarter window while
  a renewal waits, so one slow GET does not cost a grant:
  [ADR-25](DECISIONS.md#adr-25-cluster-locks-are-leased-grants-from-the-owning-sequencer),
  amended 2026-10-31). It renews
  this node's own grants at its own table (no later than the lease's
  usable end) and the grants it holds at another owner (until the core has
  been stuck past a bound, 120 s), and never grants, refuses, releases or
  drops anything
  ([ADR-25](DECISIONS.md#adr-25-cluster-locks-are-leased-grants-from-the-owning-sequencer),
  amended by plan 41).
- **Conflicts** recall the other grants; a recalled node flushes the
  file's dirty data to the log before it releases. Blocking requests park
  first-in first-out at the sequencer, one parked only by that order (no
  grant in its way) for at most one lock grace (`lock_ttl + margin`):
  past it, it is served as soon as no grant is in its way, so a reader
  waits behind an older writer, but not in a cycle the queue alone made
  (a reader whose host holds what the writer's turn waits for). An
  upgrade of a recalled grant (an owner converting its read lock) goes
  first and is made in place. Non-blocking ones get `EAGAIN` and the
  recall still goes out.
- **Close.** The kernel drops nothing itself at close: the close's
  `FLUSH` drops the closing process's POSIX locks, and the description's
  `RELEASE` its OFD and `flock` locks. `RELEASE` comes after `close(2)`
  returned, so a non-blocking request (or a test) that only a just-closed
  description's locks, or the earlier turn's close still publishing the
  file (or its operation left in doubt),
  stand in the way of waits for them, for at most
  `CONSTELLATION_LOCK_CLOSE_WAIT_MS` (100 ms) from the close and from
  the request, instead of seeing a lock that a local file system would
  already have dropped (a single-worker mount, served in queue order,
  needs no wait).
- **Coherence from one holder to the next.** A grant carries a position
  the new holder waits for, and it drops its kernel cache of the file.
  The position covers every file, not only the locked one: a release
  carries the releaser's session frontier (every reply its clients got,
  and a root holder's unshipped journal), the owner joins it into every
  later grant of the file, and the new holder makes it its session
  watermark. These *floors* live in the owner's memory and move with the
  lock table when the owner changes: to a delegate and back, to a fast
  successor through the backup mirror, and a new tenure grants nothing
  until every inherited delegation has renewed with it. That is what
  keeps lock-protected read-modify-write of a *set* of files correct
  across nodes (git's refs under an `flock` turn file).
- **Fencing.** A grant that lapses (its holder partitioned past the lock
  TTL, or its owner failing over) while local locks or an unpublished write
  rest on it is first *lapsing*: the I/O the fence would refuse waits,
  parked off the frontend's threads (a signal ends it with `EINTR`; a
  `close` ends it only on a fatal one, ADR-66), while
  the holder sends late renewals, and the owner admits one only where it
  can prove that nothing conflicting was granted since (a settled record in
  its table or in a bounded memory of outwaited ones, or, at a fast
  successor, the old root's final mirror of its table; at a node that claims
  the very lease body it released, the table it had then
  ([ADR-25](DECISIONS.md#adr-25-cluster-locks-are-leased-grants-from-the-owning-sequencer));
  a delegate, only for
  what it granted since its own window last opened). Admitted, the
  parked I/O runs. Refused, or unanswered within the bound of every wait
  on an owner (`lock_owner_wait_max_ms`, 112.5 s at the defaults), the
  node fails I/O with `EIO` on the files it holds locks on, until they are
  unlocked or a new grant arrives (NFSv4's rule), and its writes under the
  lapsed grant are never published. The lock's *owner*
  is fenced on every file: the process of the thread that took the lock
  (by thread group, named by pid and an identity no later process with
  that pid has: its pidfd's inode number where pidfs exists, else its
  start time), all its threads and
  the processes it started get `EIO` from every write and namespace
  operation until the owner's locks are gone, because an application that guards other files with the
  lock, as git does, must not write on once another node may hold it.
- **Fencing token.** What the node-local fence cannot catch — an
  operation admitted while the grant was honoured and applied after it
  lapsed (a forward stalled in flight, a retry, a replay by rid) — is
  refused where it is recorded: every mutation of a lock owner carries
  its grants and the end of the window its node honours them for, taken
  when the mutation is sent. A sequencer that holds the grant live (its
  minter) judges it exactly: accepted while live, refused once released
  or outwaited. Any other sequencer refuses it (`EIO`, nothing
  journaled) once its own clock is past that window; the minter
  outwaits a grant `2 × margin` past the holder's window, so no
  conflicting grant exists while a token is still accepted anywhere. A
  node re-sends an operation refused for a window it has renewed since,
  keeps a refused close's content as a conflict copy, and releases a
  grant only once every mutation tagged with it was answered (or, left
  in doubt or queued for replay, its window is over).
- **Failover.** After a TTL takeover every old grant has already lapsed,
  so there is nothing to reclaim. After a fast takeover the successor
  waits out a grace period and accepts reclaims. A delegation's first
  renewal carries what is left of any root grace over its subtree. A
  request for a lock nobody holds waits out what keeps the owner from
  granting (a grace, a new tenure's floor, a barrier, an owner whose S3
  liveness is stale, an owner that cannot be reached while a failover is
  under way) instead of failing, bounded by `lock_owner_wait_max_ms` and
  then `EAGAIN`; a conflicting grant answers `EAGAIN` at once. A failover
  costs a lock latency, not an error
  ([ADR-25](DECISIONS.md#adr-25-cluster-locks-are-leased-grants-from-the-owning-sequencer),
  amended by plan 43 C7-F).
- **Limits.** A blocked lock wait cannot be interrupted, there is no
  deadlock detection, and one process's `flock` and `fcntl` locks on the
  same file conflict. Locks never use the S3 inbox: with P2P off the mode
  is `local`.

### Staleness, precisely

Two invariants define what "stale" can and cannot mean here:

1. **Cache staleness ≡ replica staleness.** Every kernel cache (entries,
   attributes, pages — §12) is invalidated in the same step
   that applies another node's change to the replica
   (`FUSE_NOTIFY_INVAL_*`): a tailed or streamed segment, a forwarded op
   the holder or a delegate executed in place, a delegate transaction the
   root appended, a transaction streamed ahead of S3, the rows of its
   predecessor that a new holder ships again at its takeover. Told too are a
   rollback, the replay of an own op after one, and a replica that was rebuilt
   from the log: nobody can list what changed there, so the pages of the open
   files are dropped and all others are suspect. The step only queues the
   notifications and never waits for the kernel, which may be waiting for this
   node; one that a request in flight holds up for 1.5 s is given up, and the
   next open drops the file's pages. So caching adds no
   staleness beyond propagation lag. (Contrast NFS-style TTL caches, which
   stay stale even after the server knows better.) Three races in Linux's
   FUSE client would break this on today's kernels (a page refetched under
   a write-through write in flight, attributes marked valid before they are
   stored, a reply from before a directory change cancelling its
   invalidation); the frontend works around them, each switched off by
   itself on a kernel found to carry its fix, and what stays open on an
   unfixed kernel is one transient `stat` of a directory in bounded mode
   ([ADR-34](DECISIONS.md#adr-34-kernel-fuse-race-workarounds)). And a node's view is
   always a prefix of the authoritative history plus explicit speculation
   ahead of it: its own acknowledged ops, and records streamed
   contiguously from the log. It is never a mix of unrelated states.
2. **Reads may be stale; writes never act on stale state.** Every write
   is validated by the owning sequencer, whose replica is authoritative
   for its keys. Acquiring the lease requires applying the predecessor's
   log and passing the takeover gate (stranded speculation rolled back and
   replayed, backup tail applied, inbox drained). A write based on an
   outdated requester view therefore serializes against the sequencer's
   state and fails cleanly (e.g. `ENOENT`), rather than conflicting.

Worked example: node A deletes a file at t=0; node B `stat()`s it 1 ns
later and still sees it. Correct: no signal from A has reached B, so there
is no happens-before edge — serializing B's read before A's delete is a
legal ordering (nothing short of paying a round trip per stat could do
better; that is strict mode). The case that must work — A deletes, *then
tells B out of band*, then B looks — does: A's "done" is meaningful after
`close()`/flush, and B receives the record over the direct log stream
(milliseconds on a LAN); under `--cto strict`, B's ReadIndex makes it hold
by construction. If B instead tries to *write* over the deleted path,
invariant 2 forces its op after the delete regardless of what it had seen.

## 7. Caching and Data Movement

- **LRU chunk cache**: `cache.path` + `cache.max_size`; chunk states
  `clean` (evictable, LRU by DB-tracked atime), `pinned` (never evicted),
  `dirty` (never evicted until uploaded). Pressure order: evict clean →
  throttle writes → ENOSPC. Cached chunks are stored decompressed by default
  (config knob) for pread-fast reads.
- **`constellation pin <path>` / `unpin`**: fully cache a subtree,
  non-evictable, **eagerly push-synced**: pinned nodes fetch new chunks
  as soon as the records arrive, from the best source (LAN peer
  preferred) in parallel with the S3 upload. Admission check up front
  (pinned set must fit the budget). `unpin` demotes to evictable.
- **Prefetcher** (after mountpoint-s3): per-handle sequential detection,
  adaptive readahead 1 → ~16 chunks in flight, reset on seek; random reads
  fetch only the needed chunk (ranged within it if partial). Pins reuse the
  prefetcher at full parallelism.
- **Cooperative cache**: a local miss is fetched from a peer that has the
  chunk, found *locally*, with zero per-request messages. Every node
  keeps an **exact mirror** of each peer's published chunk set (its clean
  or pinned chunks, keyed by 8-byte hash prefixes): pushed deltas every
  250 ms keep mirrors current, a small summary heartbeat detects drift,
  a gap is first repaired by replaying the owner's bounded log of recent
  deltas (verified against its fingerprint), and range-based set
  reconciliation (Negentropy-style additive fingerprints over
  hash-prefix ranges) repairs whatever replay cannot. So a peer fetch
  never goes to a node that does not have the chunk, and a removal
  propagates within one tick
  ([ADR-26](DECISIONS.md#adr-26-exact-chunk-location-reconciliation-replaces-bloom-digests),
  [Cooperative cache membership](../reference/features/cooperative-cache.md)).
  The older bloom-filter digests (~1% false positives, add-only deltas)
  remain available as `CONSTELLATION_COOP_DIGEST=bloom`. Chunks are
  self-verifying (hash), so peer serving needs no trust or invalidation,
  and a wrong mirror only costs a declined fetch; S3 remains the source of
  truth. A chunk no mirror lists yet, named by a manifest just applied
  from another node, is asked of the node that wrote it first (the
  writer's delta usually arrives after the manifest), so reading a file
  another node has just closed costs no S3 GET
  ([Freshly written chunks](../reference/features/cooperative-cache.md#freshly-written-chunks)).
  A cache may be a thin slice of the dataset or the whole of it: a node
  is free to dedicate one or more full local drives, so 1–4 TiB is an
  ordinary size. Each node sizes and evicts independently; nothing
  assumes peers have equal cache budgets. A mirror costs its receiver
  8–12 bytes per peer chunk; a peer with more than 8M chunks is not
  mirrored. Serving is budgeted in bytes, not slots: 64 MiB per requesting
  key and 256 MiB in all, charged from the cache read until the body is
  written, and a requester keeps a byte budget sized from the peer's measured
  rate and round trip in flight, serving a fetch with no S3 alternative
  before readahead
  ([ADR-72](DECISIONS.md#adr-72-chunk-serving-is-budgeted-in-bytes-and-a-fetch-with-no-s3-alternative-is-served-first)).
  Chunk bodies travel on up to two lanes per peer, connections of their own
  that carry nothing else, so one connection's ceiling (about 1 GiB/s) is not
  the peer's and control RPCs keep their latency under chunk load; control
  messages stay on the one pooled connection
  ([ADR-73](DECISIONS.md#adr-73-chunk-bodies-travel-on-connections-of-their-own-k--2-per-peer)).
- **Latency-adaptive source selection**: per-source EWMA of TTFB and goodput
  (S3 and each peer, learned from real transfers), peer RTT (free from QUIC)
  and path type, error rate, queue depth. Pick min predicted
  `ETA = TTFB + size/goodput + penalties`, with ~20% hysteresis and hedged
  requests (fire next-best when the fetch outlasts 1.5 x the expected
  whole-chunk time: P95 first byte + body time + this node's own cache
  write time per chunk). Emergent:
  S3-region nodes go direct, remote regions serve each other, cross-ocean
  caches are ignored. All stats in the web UI + `/metrics`.

## 8. Security

- **Transport**: iroh QUIC, TLS 1.3, mutual auth by node keypair
  (NodeId = pubkey). Relays forward ciphertext only.
- **Authorization**: accept-time allowlist against `nodes/` (self-
  enrollment requires bucket write, so IAM decides); read-only members are
  marked `ro` in their registry record, which only a bucket writer can create
  (there is no countersignature). Unknown NodeIds are dropped post-handshake,
  and the allowlist is re-checked on every stream and before every log frame,
  so a key removed from the registry is no longer served on its open
  connections (a handler already running finishes; a registry scan that did
  not read every record never removes a key).
  Gossip topic ID derives from a secret in `meta.json` (bucket-readers only).
  Control messages (lease handoff, delegation grant/ack, epoch promises) on
  direct streams are authenticated by the TLS 1.3 raw-public-key session,
  which is bound to the enrolled key, and the node ids they claim are bound to
  that key; they carry no per-message signature. Gossip payloads, which other
  peers forward, are signed by node keys
  ([ADR-63](DECISIONS.md#adr-63-direct-streams-carry-no-per-message-signature)).
- **Join / leave**: first mount CAS-creates `nodes/<id>.json`. Permanent
  leave **tombstones** the record (`retired: true`, `retired_unix`) rather
  than DELETE, so numeric ids (log-segment origin, ino prefixes) are never
  reused by a later claim. Unmount alone never leaves — the live record
  stays and still counts toward a continuation epoch's quorum until
  retired (§5.3).

  - **Self-leave** (`constellation leave <fs>`): refuse if a
    continuation epoch is open locally, or if this node was deposed and
    its recovery has not run yet (`reintegrate` first). Refuse live offline
    designations unless `--force` (courtesy; force never skips the epoch
    or deposition checks). Then flush the journal, release the lease,
    write the tombstone, persist `left=1` in the local state dir, stop
    writing, and unmount. Remount of that state dir fails until the
    operator uses a **fresh** state dir (new id).
  - **Admin leave** (`constellation leave <fs> --node-id N`): a
    still-mounted peer with bucket write tombstones another member. It
    does not flush that node's journal. Refuse if `N` is the calling
    node, or if `N` currently holds a live lease or unreleased
    designation, unless `--force`. It also **fences** `N`'s leases: the
    lease object records `N` as retired, so `N` can never claim it again
    whatever it believes it holds, and epoch members abandon an epoch that
    carried `N`'s lease. A still-running target that sees its own record
    retired must stop writing (treat as deposition), and its state dir is
    marked `left=1`. A record that is *not found* is no proof of that: a
    missing bucket, a wrong endpoint or a proxy answers 404 as well. Only
    if a complete listing shows other nodes' records and not this one does the
    node stop writing, without `left=1`, so that the state dir can be mounted
    again if the record comes back. A record that another claim made counts the
    same, whatever it says. Otherwise it goes on and asks again. A
    leave whose outcome is asked for follows the same rule
    ([ADR-130](DECISIONS.md#adr-130-a-record-that-is-not-found-is-no-proof-that-the-node-left)).
  - **Rejoin** is new enrollment: mount with a new state dir (or delete
    the old one) and claim a fresh id.

  Peers refresh `nodes/` periodically (~5 s, one LIST; records are
  re-read only when they changed); after a leave, survivors observe the
  smaller write-eligible roster without remounting.
- **Discovery unpublished by default**: peers learn addresses from the
  registry, so a leaked NodeId is not dialable by outsiders. Optional
  iroh relays (`CONSTELLATION_P2P_RELAY`, default off) add NAT/internet
  reachability without a global discovery service; the allowlist still
  gates who may connect (see [P2P relays](../reference/features/p2p-relays.md)).
- **Node key**: Ed25519 at `~/.config/constellation/node.key` (0600),
  generated by `host init`; identity + signing only, never an access
  credential.
- **Encryption at rest**: default = S3 SSE + TLS (provider trusted;
  credentials alone suffice to mount). Optional **E2E passphrase mode** (per
  filesystem, at `fs create`): a random master key, wrapped in `meta.json`
  by an argon2id passphrase-derived key; every data key (per-log
  XChaCha20-Poly1305 DEKs, the addressing key, the gossip topic seed) is
  derived from it, so changing the passphrase rewraps one envelope and
  rotates nothing. Mounting needs credentials + passphrase; unwrapped keys
  live in mlock'd RAM only. Registry, lease, designation and heartbeat
  objects stay plaintext: they carry coordination data, not names or
  contents.
- **Keyed addressing in E2E mode**: plain plaintext hashes as object keys
  would let the provider hash a known file and test for its chunks in the
  bucket (confirmation-of-file, the convergent-encryption leak). E2E
  filesystems therefore address chunks with **keyed blake3**
  (`blake3::keyed_hash`) under a per-filesystem secret derived from the
  master key. Dedup still works within the filesystem (same key
  everywhere), the provider learns nothing from object names, and the
  choice is fixed at `fs create` — a per-FS setting, never a migration.
- **Access = IAM.** Whole filesystem (bucket prefix): grant credentials
  with read or read-write as needed; read-only creds make a read-only
  follower member. Subtrees cannot be IAM-scoped independently — content
  addressing makes per-path policies impossible without a separate
  materialization layer, which is out of scope.

## 9. Failure Handling

**Reserve-before-accept**: every write path (FUSE write, pin download, log
append) reserves cache/DB space before touching disk; failure = clean ENOSPC,
no partial state. Chunk files are written temp-name + atomic rename; startup
GC and `fsck` remove identifiable cruft. DB-full flips the mount read-only,
keeping an emergency reserve so pending segments can still flush to S3.

An optional **logical size cap** (`fs create --max-size` /
`constellation quota set`) adds one more ENOSPC gate on the write path:
each node checks its maintained whole-FS usage counter plus the current
inode's uncommitted growth against the replicated quota. Enforcement is
best-effort — there is no synchronous cross-node reservation — so concurrent
writers can overshoot slightly until journals catch up. The counter itself
is safe at global scope (a rename never changes the total, only which name
holds the bytes); that is why a maintained aggregate was deferred for
per-directory `rsize`/`rcount` but is acceptable here. `statfs` still
scopes *used* space to the mounted view — a subtree or snapshot mount
walks its own root — while free space reports whole-filesystem headroom
under the cap, which is what a writer can actually consume.

### What "persisted" means

A node's store commits to OS buffers (fjall `PersistMode::Buffer`): a
commit survives a crash of the process, and the kernel writes it back
within seconds, but a power loss or kernel crash can drop the last
commits unless something synced them (an `fsync()` on the mount, an
orderly shutdown). What a power loss drops is a tail of the commits,
whole transactions only, in every keyspace alike: the store syncs its
journal before it makes any row durable elsewhere (a memtable flush, an
ingestion, a clear). Without that, a flushed keyspace would keep its half
of transactions whose other half is gone: a follower's cursor ahead of
its contents, journal rows for files the node does not have.
A store that a build without this order tore in a power loss is not
detected: an applied position behind the contents is harmless (the segments
are applied again), one ahead of them stays wrong. Reading the shipped part
from the bucket again (a replica rebuild: the head commit and the log after
it, this node's unshipped changes queued for replay) repairs it. That does
not help when this node published a commit after the tear, unless an older
commit and the log since it are still there.

A store that has lost a file (a version marker, a tree's current version,
a keyspace's folder) is refused at open with the folder and the file named,
and no data in it is deleted: opening it would drop data silently (the
snapshot accounting index, all derived, is removed and built again instead). So a whole
store is removed (to be loaded or rebuilt again) by renaming it aside and
syncing the folder before anything in it is deleted; the start deletes what
such a removal left.

State that
*safety* rests on is synced before it is
acted on: a promise and the epoch join gate, an epoch's persisted state,
a seal, the read-grant horizon. So a power loss can make a node forget
work, never a promise. Backup appends are committed, not synced; that is
Layer B's single-failure contract below
([Durability and failover](../reference/features/durability-and-failover.md#what-on-disk-means)).

### Failover by topology

*The "only distant peers" row changes with
[plan 46](../plans/v1/wip/46-committed-or-final.md)
([ADR-40](DECISIONS.md#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay)):
the holder's own writes go under sticky grants on its subtrees (final,
no replay on return; a peer's write there waits for the archive) or wait for the archive; plan 46 §7 has the full
per-topology table.*

| Topology | Policy | Added acknowledgement latency | Holder crashes and returns before a takeover | Holder away past a takeover | Failover |
|---|---|---|---|---|---|
| Single node | `Local` | none | nothing lost | n/a | n/a |
| Only distant peers (no backup in budget) | the archive ([ADR-50](DECISIONS.md#adr-50-a-root-answers-alone-only-when-one-roster-object-lists-no-write-eligible-peer)); `Final` in the holder's own sticky subtrees ([ADR-55](DECISIONS.md#adr-55-a-root-with-peers-and-no-group-writes-the-subtrees-it-dominates-under-its-own-sticky-grant)) | one S3 commit per write in `/` and in other nodes' subtrees; none in the subtrees the holder dominates, after one commit per grant | nothing lost | nothing lost | lease TTL (60 s) + margin; the root's own sticky subtrees block if it dies for good, until it returns or `repair abandon` |
| A peer within the RTT budget | `Backup` (Layer B) | one round trip to the backup | nothing lost | nothing lost | detection + one CAS: ≈ 1.5 s in the harness, 2.3–4.7 s on EC2 ([RESULTS](../../bench/remote/RESULTS.md#failover-time)) |
| `fs create --ack-policy s3` | `S3` (Layer C) | one S3 round trip per group commit | nothing lost | nothing lost | detection + one CAS with P2P; the TTL without |

"Nothing lost" is the single-failure contract: any failure of one machine,
power included ([known fault](DECISIONS.md#adr-144-a-backup-answers-only-for-what-this-bring-up-sent-it):
a holder that lost power and starts again before a backup has taken over). A power loss of the holder and every backup together can
lose `Backup`-acknowledged writes of the last seconds (so can one of the holder
and one backup, if that backup takes over before another answers it); `ack=s3` (or
`fsync()` with `--fsync-mode s3`, which also waits for writes this node
forwarded) covers that. A holder with a
write-eligible peer never answers another node from its disk alone, whether
or not a backup is being brought up: those acknowledgements wait for S3 or
for the backup. Its own clients' writes under its own sticky or designated
grants are final on its disk, until it brings up a backup ([ADR-54](DECISIONS.md#adr-54-placement-grants-a-far-dominant-writer-a-sticky-subtree-and-recalls-placed-grants-only-after-a-long-dwell),
[ADR-55](DECISIONS.md#adr-55-a-root-with-peers-and-no-group-writes-the-subtrees-it-dominates-under-its-own-sticky-grant),
[ADR-132](DECISIONS.md#adr-132-a-root-that-a-peer-could-back-takes-no-sticky-grant-of-its-own)),
the accepted cost of `ack=local` ([ADR-50](DECISIONS.md#adr-50-a-root-answers-alone-only-when-one-roster-object-lists-no-write-eligible-peer)).

### Seal-based failover

A backup that hears nothing from its holder for
`CONSTELLATION_BACKUP_TAKEOVER_MS` (1.5 s) **seals**: it persists and
syncs "epoch *e* sealed" and refuses every later epoch-*e* append. The
old holder needs every listed backup's acknowledgement for anything it
acknowledges, so after the seal it can acknowledge nothing more, whether
it is dead, slow or only cut off from this backup. (A backup counts only
from acknowledgements of appends that carried a configuration version
listing it, since a candidate drops its tail on any lease read that does
not; and while a removal CAS is out, or its answer lost, an
acknowledgement also rests on the staying backups, or the log when none
stays.) The backup then
re-reads the lease, CASes it to epoch *e*+1, tails S3 to head, ships its
epoch marker (with `TailFollowsThrough`, so readers know the predecessor's
tail comes back after it, and how far it reaches), re-ships its backup tail —
the contiguous prefix its hold reached — deduplicated by rid and led by each
transaction's identity (`TailOf`), keeps its copy of what it re-shipped as a
member copy until the log carries the identities, and opens. A row that any
node removes without the log having its change is kept on that node, listed and
exportable, never replayed
([ADR-140](DECISIONS.md#adr-140-a-change-the-log-does-not-have-is-kept-on-the-node-that-had-it)). What the
requesters and subscribers of the old tenure hold of those rows (a shadow
answered as committed, a transaction streamed as committed) is not rolled
back: it retires when the re-ship reaches it; the successor's own such
entries are taken out by its gate, not replayed (the tail carries the rows). A holder's CAS removing a silent backup and that backup's takeover
CAS are on the same lease version (`config_version`), so exactly one
wins. A node that is not a listed backup waits 3 s past a `Backup`
lease's expiry before claiming it, so a backup gets there first.

A node that comes back after another one had the lease does not run what it had
answered alone if that could take away or replace something newer: a delete, a
rename, a truncate and their like are refused for good in the log and kept aside
on that node with their paths
([ADR-152](DECISIONS.md#adr-152-a-late-delete-or-rename-is-kept-aside-not-run)).

Under `ack=s3`, every acknowledged record is in a log slot below the
taker's marker, so any peer may take a silent holder over (silence is
read from its log stream, so this needs P2P); a holder that renewed its
lease recently has proven it reaches S3 and keeps it.

A lease claimed **by TTL** carries the group's tail too (plan 43 C1-3): a
claimant of a `Backup` lease first asks the holder and every listed
backup for their sealed tail (`SealTail`; the member persists a seal
before it answers, so its group commits nothing more of the epoch),
re-ships the first answer as a seal takeover would, and waits while no
member answers; only `constellation repair abandon` lets it go on
without. A tenure that re-ships a predecessor's tail names the old group
in its lease (`inherited_tail`) until its journal shipped through the
rows, so a successor that dies first does not take the last copies of
acknowledged rows with it. Before the claim writes that lease, it notes
durably which tail it carries and for which epoch (`claim_tail`): a segment
of an epoch between the two, which this node had not read yet, then doesn't
end its hold on the tail, as it does for a backup, also after a restart.
A holder that sealed itself keeps its rows as
a member copy and re-claims at the next epoch: at once when the claim that
sealed it can no longer land, after the sealer's grace when it can, and
after a TTL when it has forgotten who sealed it. At that self-reclaim its
takeover gate re-journals its committed own rows at the journal's end,
together with every own append of a delegate's row that sits behind the first
of them, at any position, past the tail's `through` included, so that the log
carries them in the tenure's order and a delegate's program order holds (seeds
876 and S1); each moved row keeps the class it was journaled with (`Singleton`,
not the tail's `Group`)
([ADR-33](DECISIONS.md#adr-33-commit-is-the-configured-groups-acknowledgement-vertical-paxos-over-s3)).

A fast successor (seal or `ack=s3`) waits out the previous tenure's
read-delegation and lock grants before it acknowledges a mutation or
grants a lock, and accepts lock reclaims meanwhile. (That is for its own keys:
the rows of a live generation of another node, on keys the previous tenure
could not have read-delegated, are appended and acknowledged meanwhile,
[ADR-42](DECISIONS.md#adr-42-a-takeover-gate-whose-journal-work-is-done-serves-the-generations-it-inherits).)
A TTL successor has
nothing to wait for: every grant was capped by the lease that expired
([Durability and failover](../reference/features/durability-and-failover.md#seal-based-failover)).

Three rules keep false alarms cheap: a holder whose lease renewal is
merely slow keeps heartbeating its backup until the lease actually
expires; a backup that restarts counts silence only from the moment its
link to the holder is up; and a node that answered "sealed" for an epoch
is never invited back as its backup.

### Nobody observes a tentative effect

*Being replaced in part: the `Local` window below closes with
[plan 46](../plans/v1/wip/46-committed-or-final.md)
([ADR-40](DECISIONS.md#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay));
it remains only on a singleton, whose effect nobody else can observe.*

Under `Backup` and `S3`, the holder's reads and its answers to other
clients' ops wait until any unshipped rows they would observe are
durable, so no client of any node sees an effect a failover could roll
back. Under `Local` without a backup, a refusal can observe the holder's
acknowledged-but-unshipped effect, which a crash of the holder then rolls
back and replays later; that window is the price of Layer A's zero
latency.

### Delegates

*Being replaced in part by
[plan 46](../plans/v1/wip/46-committed-or-final.md) stages 1–2
([ADR-40](DECISIONS.md#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay)):
there is no lone delegate (built, M1.2 step 13), so nothing a delegate
answered is replayed by rid; a sticky grant is never reclaimed by TTL (built,
M1.3: its holder releases, or the operator abandons); the `Held` wait on an acknowledged-but-unappended
dependency goes with the replay. This text changes with the code.*

- **The backup of a sticky or designated stream was sealed** (a new root asked
  that node for its copy, and may be ending the stream): the holder runs
  nothing more until the root has confirmed the stream, then it goes on without
  that backup ([ADR-133](DECISIONS.md#adr-133-a-holder-whose-backup-was-sealed-goes-on-once-the-root-confirms-it)).
- **A sticky or designated holder crashes**: nothing reclaims its grant.
  Writes under its subtrees fail (`EROFS`, and `EXDEV` across the boundary)
  until it returns, releases, or the operator ends the stream
  (`repair abandon --node`). The bullets below are about stealable grants.
- **Crash, no backup recorded**: the root reclaims the grant after
  `ttl + margin` (≈ 6 s) and ends the generation; every row a delegate
  answered to another node is already in the root's journal (its answer
  waited for the append), and the clients of the rows it had not answered
  retry by rid through the root.
- **Crash, with a recorded backup**: the root has the delegate's backup seal,
  drains what it holds, and continues; until the backup answers the
  generation is not ended (the seal is asked again every window).
- **Partitioned from the root**: the delegate stops at
  `sent + ttl − margin`, before the root may reclaim; its unstreamed
  transactions past the cut are stranded: the ones nobody was answered for
  are dropped (their clients retry by rid).
- **Root fails over**: the new root inherits the live generations as soon as
  its takeover gate's journal work is done (`shippable`), not when the gate
  opens: it appends and acknowledges their streams, answers their renewals (a
  first renewal still waits out the read quarantine) and redirects a settle on
  their keys to the delegate, and recalls only on demand: a generation
  an op or a settle it is asked for needs ended, as an open root would, whose
  drain it takes and whose cut it journals before it opens; it seals, reclaims
  and outwaits none of them and recalls none on its own initiative until the
  gate opens
  ([ADR-44](DECISIONS.md#adr-44-a-takeover-gate-whose-journal-work-is-done-recalls-on-demand);
  [ADR-42](DECISIONS.md#adr-42-a-takeover-gate-whose-journal-work-is-done-serves-the-generations-it-inherits)).
  The grants were capped by the old lease. After a TTL takeover they are
  already dead; after a fast takeover the delegates re-stream from what
  the log has, and a backup that was itself a delegate rolls back its own
  unappended rows and replays them after the predecessor's tail, never
  ahead of it.
- A dependency on a delegate transaction that was acknowledged but never
  appended is never executed around: the op waits (`Held`) until its own
  replay has landed
  ([Delegations](../reference/features/delegations.md#failures)).

### Lock holders

A lock is given only over a current copy of the file: this node's replica has
reached the grant's position and the kernel has dropped the file's pages. If
that takes too long the lock is refused
([ADR-116](DECISIONS.md#adr-116-a-lock-is-given-only-over-a-current-copy-of-the-file)).

A node partitioned from a file's sequencer past the lock TTL loses its
grant. Its I/O under the grant waits while it asks for the grant back
(§6, Fencing); unless the sequencer admits that request, it is fenced:
`EIO` on the locked files until they are unlocked, and on every write or
namespace operation of the lock's owner, on any file, until the owner's
locks are gone.
The sequencer outwaits the grant (`granted + ttl + margin`) before
granting the lock elsewhere, so the fence always comes first, and an
operation of the owner already on its way is refused by whichever
sequencer executes it (the fencing token). With P2P up
but the sequencer unreachable, a lock request waits for it or its
successor, bounded (§6, Failover), and a blocking one keeps retrying. A
write under a lock that its caller gave up on holds new owners of the
files involved back while the node's core still settles it; ended in doubt,
it has its grant re-affirmed under a new id (also when recalled) before
they go on, on every file the writer's process holds a lock on, owners
already holding a lock there included, so a late
copy of it (an inbox batch whose withdrawal failed, a forward delayed in
transit) is refused instead of landing over their writes
([ADR-86](DECISIONS.md#adr-86-a-lock-grant-is-rotated-when-a-write-under-it-ends-in-doubt)). A
node does not release a file's grant while one of its own writes of the
file is in flight, and a write by a holder of the file's lock names that
file's grant, so it is refused once the grant lapsed
([ADR-91](DECISIONS.md#adr-91-an-own-write-holds-its-files-releases-and-a-holders-write-names-its-files-grant)). A page a holder dirtied through a shared writable `mmap` is written back
under the file's grant when the grant is released, and refused (`EIO`) once the
grant ended any other way
([ADR-92](DECISIONS.md#adr-92-a-page-dirtied-under-a-grant-is-published-under-it-or-never)).

### Other failures

| Failure | Behavior |
|---|---|
| node crash | journal, speculation, backup tail, seals, promises and epoch state reload from the local store; stranded ops replay by rid; dirty chunks re-upload; the lease is re-acquired or expires |
| forward times out (holder slow or gone) | same-rid retries, then the inbox (no P2P path) or the lease path, where a settle keeps probing reachable nodes ([ADR-78](DECISIONS.md#adr-78-a-client-settle-on-the-lease-path-keeps-probing-reachable-nodes)) and a gated root holds a settle until it opens ([ADR-79](DECISIONS.md#adr-79-a-takeover-gate-holds-a-settle-it-cannot-answer-yet)), a root's commit wait, a releasing root and a root in release doubt hold it up to the settle cap ([ADR-82](DECISIONS.md#adr-82-a-roots-decided-answer-waiting-only-for-its-commit-holds-a-settle-capped), [ADR-83](DECISIONS.md#adr-83-a-releasing-root-holds-a-settles-deadline-and-is-otherwise-its-busy), [ADR-85](DECISIONS.md#adr-85-a-root-in-doubt-about-its-release-holds-a-settles-deadline-capped)); resolved exactly once; `EIO` at the client deadline (2 × TTL), never a re-execution (under `ack=s3`, for an op a non-stealable holder may have run, later: while the root answers its settle as alive and undecided, [ADR-77](DECISIONS.md#adr-77-under-acks3-an-unsettled-end-for-a-non-stealable-holders-row-is-held-while-the-root-is-alive-and-undecided)) |
| holder deposed (it lost the lease while alive) | it rolls its unshipped journal back. Rows its clients were told are committed (the group or the archive held them) are kept as a member copy of the epoch and are *not* replayed: the successor re-ships them from the group, and their clients' retries by rid find them done (plan 43 C1-4); the rows of a lone node replay by rid through the new holder, and only true overlaps become conflict copies. (A holder asked for its tail by a claimant of its expired lease deposes itself first and keeps the rows as a member copy, plan 43 C1-3.) |
| holder and its backup both down past the lease's end | the claim of the lease waits (`status.lease.waiting_for_group`) until one of them answers a `SealTail`; an operator's `repair abandon --epoch` gives up what they do not hand over, also of a node that comes back, and what a member that did not answer kept above the recorded cut replays by rid when it returns ([ADR-51](DECISIONS.md#adr-51-a-takeover-collects-the-tenures-kept-rows-before-it-serves)) |
| a node takes the lease another held (TTL takeover, member claimant, fence, handed-over hold) | after its promise check it seals the tenure `(H, E)` on the previous holder and every roster, linked or heard peer, collects the committed rows they kept of the tenure (the epoch's own stream and the one above it, picked by the epoch rows' recorded carrier), merges them after the log was read to head, claims above every epoch a member sealed with rows and re-ships them in epoch order before its first write; the rows a hold owner answered survive its death or retirement ([ADR-51](DECISIONS.md#adr-51-a-takeover-collects-the-tenures-kept-rows-before-it-serves)) |
| P2P down, S3 up | everything works through the lease path and the S3 inbox, minus backups, delegations, strict ReadIndex, cluster locks and fast takeover |
| clock skew | rate: each node's oscillator within its budget (0.1 % by default, C7a: paid by the honour and wait readings, so every local window is exact); offset: unconstrained for the lease (a claimant's own observation of the holder's renewals), the seal watch (the holder's durations on the backup's wait clock), promises (made for the claimed key, counted per key), delegation, read-delegation and lock windows (each a duration on one node's clock) and the tokens of the S3 inbox and the replay queue (exact or refused); the exceptions are the lock cut and barriers between a root and a delegate (rows 9 and 30: offset below the margin, until the root-anchored cut) and the non-minting token check (offset below the margin, or the op's one-way delay below `2 × margin`, either alone); correctness otherwise relies on CAS ordering, never wall clocks; steps: none (C7-H1: holders measure on the honour clock, waiters on the wait clock) |
| cache disk full | evict clean → throttle → ENOSPC (reads still stream uncached) |
| logical quota exceeded | ENOSPC on write/truncate/fallocate growth (best-effort; see above) |
| DB disk full | read-only mode + flush-to-recover; alarms in status/UI |
| corrupted chunk (local or S3) | hash verification on every read; local → refetch, S3 → error + fsck report (peer copies may heal) |

### Poison records

*Being replaced in part: `drop-held`'s replay of dependents by rid becomes
roll back, refuse and let the requesters retry with
[plan 46](../plans/v1/wip/46-committed-or-final.md) stage 2
([ADR-40](DECISIONS.md#adr-40-every-acknowledgement-is-committed-or-final-one-stream-per-delegate-node-no-server-side-replay));
until then plan 43 C2g′'s placeholders order them (below).*

A pending upload whose chunk is gone from the local cache (a disk fault,
a manual deletion) cannot ever reach S3. It no longer blocks the node's
whole ship: each ship holds back only the transactions whose manifest
names such a chunk and every later transaction that conflicts with it on a
key (a `chmod`, rename or unlink of that file). Everything else ships,
including a create, unlink or rename of another name in the same directory:
a directory's times and link count change by a commutative merge, and two
merges, or a merge and an observation, order nothing
([ADR-59](DECISIONS.md#adr-59-a-directorys-merged-attributes-order-nothing-part-a)).
`status.held` lists what is held, and `constellation repair drop-held`
turns a held manifest into a conflict copy with the lost chunks as holes,
rolls back and replays by rid only the dependents that need the lost content,
and redoes the rest in place; the drop is a `DropHeld` record the log carries,
journaled by the node whose rows reach the log by right (the lease holder for
root rows, the holder of a stream's grant for that stream's rows, `--remote`
included, the record then being the stream's row at the seed's index, of the
stream's configuration),
and its effect, the dropper's own included, follows the record (ADR-59 part B;
[Write-path hygiene](../reference/features/write-path-hygiene.md#held-records-statusheld)).

An operator's drop re-executes only this node's own rows. Another node's
unanswered row — one whose answer was never given, because its answer waits
for a log the held rows block — is not queued as a second copy beside its
requester's retry (two live copies of one request id): it stays in the replay
queue as a *placeholder* in its journal place, with the keys it touched and no
op. The replay drain holds every later entry on those keys behind it, an op
arriving from another node waits for the queue entries ahead of it, and the
requester's retry executes in the dropped row's place (while the dropping
node remains the sequencer; after a takeover by another node the retry runs
there ungated, and no acknowledged effect is lost); so that node's retry
re-executes it, or, if the retry never comes, the sequencer in force
settles the request id as abandoned after the bound (`Refused { rid,
ABANDONED }`, `drop_held_await_ms`: at most the client deadline minus two settle
windows, 60 s at the defaults, so that this node's own ops on the placeholder's
keys keep their window) and what waited goes on. "Never given" is
what the node's core knows: the row's answer is still parked, for the log (a
lone sequencer's) or for its group — that
parked answer is aborted in the same step. A row whose answer may have been given
(a group's, once released; an epoch hold's; a change that was answered before, and
that a lone sequencer ran again from the queue) keeps its replayable copy: its
requester is not retrying it.

Three more rules close the drop on a backed root. A lost chunk that an op of
the node not yet journaled, or an open write session, still names keeps its
pending row and marks (no row means durable to every manifest composition),
or its manifest would ship naming a chunk S3 never received. The drop journals
`DropHeld { ino, chunks, rolled_back, fills }` ahead of its refusals, naming each transaction it
rolled back as a member keys it (and each queued replay it refuses, by request
id) and filling each delegation-stream index it rolled back with its no-op row,
counted at its place in the stream's order, so the stream's later rows land
without a hole ([ADR-59](DECISIONS.md#adr-59-a-directorys-merged-attributes-order-nothing-part-a)); a member that was streamed those as committed
rolls its copy back without a replay, and backups' tails and member copies
turn the transactions into holes (the tail stays contiguous). And a drop run
on a node deposed meanwhile settles each refused entry's request id through
the sequencer in force before making its conflict copy, so the acknowledged
op has an outcome in the log.

### What an S3 outage blocks

A node cannot distinguish "S3 is down globally" from "I am partitioned off,"
so the rules below are safe in both cases. Principle: **reads never block;
writes remain allowed exactly as far as pre-existing authority reaches, and
new authority cannot be created** (hard constraint 2: there is no second
bucket to fall back to).

Never blocked:

- All metadata reads — the tree replica is local; `ls`/`stat`/`find` work
  indefinitely.
- Content reads served by the local cache (pinned subtrees fully, by
  construction) or by any reachable peer (cooperative cache is S3-free).

Blocked immediately:

- Cold reads of chunks neither the node nor a reachable peer holds → EIO or
  block-with-timeout (mount option).
- Acquiring write authority the node does not already hold — lease
  acquire/steal is an S3 CAS. Exception: inside a continuation epoch, leases
  transfer P2P among epoch members.
- Every write from a node with no P2P path to the holder: the S3 inbox is
  in the bucket.
- Acknowledgements under `ack=s3`: they wait for a segment that cannot be
  written. An `S3` lease is never carried into an epoch.
- Visibility of new commits from nodes with no P2P path to us.
- Enrollment, leave, GC, commit publication, snapshot create/delete —
  deferred or rejected cleanly when S3 is down; none load-bearing. Leave
  never auto-fires on unmount or a missed heartbeat.

Degrades on a timer — writes under a held lease:

- The holder keeps writing at local speed (journal locally, flush later),
  but lease *renewal* is also an S3 CAS. At TTL expiry the subtree goes
  **read-only**: if the outage is really just this node's partition, a node
  with working S3 can legally take the expired lease (with `f > 0` only
  with `f` promises; a `Backup` lease only after the 3 s non-backup
  grace). A FUSE op still in doubt at its deadline (2 × TTL) fails with
  `EIO`, never re-executed (under `ack=s3`, an op a non-stealable holder may
  have run is held past it while the root answers as alive and undecided,
  [ADR-77](DECISIONS.md#adr-77-under-acks3-an-unsettled-end-for-a-non-stealable-holders-row-is-held-while-the-root-is-alive-and-undecided)).

Escape hatches (both are pre-arranged, non-stealable authority):

- **Offline designation** (§5.2): no TTL-steal on the designee's claim — it
  writes through any outage, indefinitely. This is exactly what
  `offline <path>` buys over a plain lease.
- **Continuation epoch** (§5.3): at least `N − f` write-eligible nodes in
  one P2P component keep writing collectively; nobody outside the
  component can take a lease without violating a persisted promise.
  After the outage, the flush ships everything except what waits for a
  chunk a member still holds (deferred, `status.held`), and the log
  keeps moving for everything else; a member gone for good with the
  only copy of such a chunk is an operator decision (`repair drop-held
  <ino> --remote` on the node that lists it under `held.remote`).

One node losing S3 while its peers still reach it is not an outage: its
closes hand their chunks to a peer after 6 s (§3), its metadata forwards
over P2P as usual, and it proposes no epoch, since a member it asks
reaches S3.

Three-machine example (desktop, laptop, server, all write-eligible): home
internet dies with all three on the LAN → they form an epoch and keep
writing. With the default `f = 0`, the laptop away and S3 down means no
epoch at all; with `f = 1`, desktop and server form one without it, while
the laptop alone (one of three) cannot. The laptop alone with no S3 is
read-only after the TTL, unless its paths were marked `offline`. The
laptop remote *with* S3 writes normally; the nodes that lost S3 follow the
rules above.

Cost bound: during an outage the journal and dirty chunks accumulate on
local disk, so outage duration is bounded by cache/DB space — then the
evict → throttle → ENOSPC ladder above applies. The spool is fully
observable: `constellation status` and the web UI dashboard show
outstanding unflushed state — journal records and dirty-chunk count/bytes,
oldest unflushed op age, current flush lag, spool growth rate, and
estimated headroom (time-to-full at the current rate) — with warning
thresholds surfaced as alerts and exported via `/metrics`, so a user can
see spooling build up long before the throttle engages.

## 10. Control Plane

One control API (unix socket default, optional TCP) serves the CLI, the
embedded web UI (axum + rust-embed, binds 127.0.0.1; remote via opt-in auth
or the iroh tunnel), and scripts. Surfaces: dashboard (health, sync lag,
spool backlog + headroom, see §9), peers (RTT, direct/relay, registry), file
browser (rename/move/delete/up/download, inspect, history), cache (states,
hit rates, prefetch efficiency, pins), leases/designations (+ admin
release of a lease this node holds), snapshots/clones (create, browse, delete, mounts),
compression settings, ops (log tail, fsck, doctor), Prometheus `/metrics`.
The socket is served by a thread of its own, apart from the engine's shared
runtime, so the control plane answers while that runtime is saturated or
blocked.

Logging never blocks a daemon thread. Every line goes into the in-memory
ring that `log tail` reads and into a sink queue bounded in bytes, which
one writer thread drains to the daemon's stderr (its `daemon.log`, a
container's pipe). A line that does not fit is dropped, counted
(`status`, `/metrics`) and marked in the log once the queue drains; the
ring keeps it. The queue is flushed, bounded, at exit and before an abort,
and a handover's `exec` hands what is left to the new image. A stalled log
disk therefore costs log lines, never a stalled core, FUSE worker or
heartbeat
([ADR-32](DECISIONS.md#adr-32-logging-never-blocks-a-daemon-thread)).

CLI highlights: `fs create|set|passwd|list`, `mount [SOURCE[@snap]]
MOUNTPOINT`, `umount`, `export`, `status` (includes `node_id` /
`enrolled` and the spool), `doctor`, `pin|unpin|pins`,
`offline|online|designations`, `delegate|undelegate|delegations`,
`leave [--node-id N] [--force]`, `reintegrate`, `write-mode`, `quota`,
`prune`, `inspect <path>`, `cache ls|stat|prune`, `log tail`,
`snapshot create|ls|delete`, `clone <path@snap> <dest>`, `gc run|verify`,
`fsck`, `repair drop-held`. The knobs are in
[Configuration](../reference/configuration.md).

## 11. Scale Targets

Designed/tested for 1–10M files, 1–5 TB, 3–10 nodes. Reference census
(11.9M entries, 1.3 TiB). The fjall replica was the most compact engine in
ADR-9's benchmark of the census corpus (0.66 GB, against SQLite's 1.60 GB).
A cooperative-cache mirror costs 8–12 bytes per peer chunk. Two format
choices keep growth to 100M+ files free of on-bucket migrations: typed
manifest entries (§3), and the commit chain's content-addressed tree
(plan 28), which a node can read partially rather than replicate whole.

## 12. Metadata-DB and FUSE Fast Paths

FUSE's aggressive caching and notification knobs are normally crippled by
one problem: the daemon can't know what changed remotely. The log-replica
architecture *always* knows — every remote change arrives as a log record —
which unlocks the aggressive end of every knob below. Complemented by what
an indexed, transactional replica answers directly.

Not every item below is built yet. Built: push invalidation, the
recursive aggregates (`user.constellation.rsize`), `SEEK_HOLE`/`SEEK_DATA`,
metadata-only `fallocate`/`truncate`, `copy_file_range` as a copy by the
daemon (not yet the metadata-only one below), stable readdir cursors,
`READDIRPLUS`, and time travel as snapshots (§13). Designed but not built:
`constellation find`, `constellation changes`, the `unlink_subtree` and
`copy_manifest` records (and so a metadata-only `copy_file_range`), negative
dentry caching (a lookup miss is answered `ENOENT`, which the kernel does
not cache), the writeback cache, and FUSE passthrough. `FOPEN_KEEP_CACHE`
is built without the writeback cache (below).

### Enabled by the local replica

- **Instant search** (`locate`/Everything-style): indexes on name, size,
  mtime, kind answer `constellation find` in milliseconds over 10M files
  with zero I/O — a complete, always-current replica makes results
  authoritative, something no scanning network FS can offer.
- **Change journal**: the metadata log already is a USN-journal equivalent.
  `constellation changes --since <txid>` (CLI + API stream) gives backup
  tools, indexers, and build systems exact deltas — no tree scans, ever.
  Zero extra cost; the log exists.
- **O(1) recursive aggregates**: per-directory recursive size/count
  maintained transactionally during log application. `du -sh` on any
  subtree is one row read (exposed via `user.constellation.rsize` xattr and
  the UI); pin admission checks become one indexed query instead of a walk.
- **Bulk namespace ops as transactions**: recursive delete/chown/chmod run
  as one transaction emitting one compact log record (`unlink_subtree`)
  — `rm -rf` on a million files in milliseconds, syncing to other nodes as
  a single record.
- **Stable readdir cursors**: a directory is listed in name order from
  the replica's `(parent, name)` keys, O(page) for `READDIR` and
  `READDIRPLUS` alike, and an entry's cookie (`d_off`) is a keyed hash of
  its name (SipHash-1-3 under a key derived from the filesystem's
  `gossip_secret`, or from the master key under E2E; 62 bits, or 31 for
  32-bit userspace), the same in every stream, view and node. A resume
  finds the name its cookie stands for in the recently served pages (a
  small per-node cache) and continues after it, whatever was created or
  removed meanwhile; a cookie no remembered page holds costs one scan of
  the directory's names. While a directory is open its pages are pinned
  (bounded per directory and per node), so a listing that deletes what it
  has read (`rm -rf`, `find -delete`), a `seekdir` back to a deleted entry
  and a `daemon --upgrade` mid-listing resume exactly. The inexact case
  that remains, a cookie whose name was removed and whose page is no
  longer remembered (a `seekdir` into a region the pin bounds gave up, a
  lister that does not keep the directory open, such as an `nfsd`
  re-export, after its pages were evicted), answers `ENOENT`; where two
  names share a cookie, entries between them may be listed twice, never
  skipped
  ([ADR-37](DECISIONS.md#adr-37-name-ordered-listings-with-keyed-cookies-and-readdirplus-entries-that-are-lookups)).
- **Time travel**: a commit of the tree as of log position T = a read-only
  view of the tree as it was; content addressing keeps old chunks alive
  until GC. Named, GC-protected freezes of this are **snapshots** (§13).

### Enabled by the FUSE API

- **`READDIRPLUS`**: the kernel is asked for it (`auto`: in a directory
  it is stat'ing and for the first chunk of any listing), and each entry is
  what a `LOOKUP` of its name answers at that moment, waited for as a
  `getattr` of it waits, and a kernel lookup reference like a `LOOKUP`'s
  (§3). A single-name entry's attributes come from its dentry's copy, a
  hard-linked one's from one inode read (§4). Where the view cannot vouch
  for an entry (`--cto strict` on a node that is not a lone sequencer, a
  name changed between the page's names and its attribute read, a full
  table of attribute marks) the entry is name-only and the kernel looks it
  up when it needs it. `ls -l` of a kernel-cold directory takes about one
  request per page instead of one per name, which kills the stat-storm
  that slows `ls -la`, `find`, and rsync on every network FS (ADR-37).
- **Kernel TTLs + push invalidation**: every change from another node is
  pushed to the kernel with `notify_inval_entry`/`notify_inval_inode`
  (§6, invariant 1), so the entry/attribute TTL (1 s under `--cto
  bounded`, 0 under strict) is only a backstop. A namespace reply is
  preceded by an attribute-only invalidation of the directories it changed
  and the inodes it moved, so the kernel rejects an attribute reply
  generated before the change: for every operation under `--cto strict`,
  and in bounded mode only for an inode an attribute reply may still be on
  its way to the kernel for (each notice costs the next path walk a
  `GETATTR`). On a kernel whose directory changes bump the attribute
  version the directories' notices go, the moved inodes' stay: a rename
  still updates the moved inode's `ctime` without a bump (ADR-34).
- **Negative dentry caching**: ENOENT answers cached as negative entries
  under the same TTL and invalidated by the same push, so repeated misses
  (compilers probing include paths, `PATH` lookups) stay in the kernel.
- **`copy_file_range` / reflink as pure metadata**: content addressing makes
  every copy a manifest copy (`copy_manifest`) with chunks shared
  automatically — instant, zero-I/O copies of any size. Not built.
  **What is built is a copy by the daemon** (`FUSE_COPY_FILE_RANGE`,
  `view::copy`): the view reads the source as a `read` would (its write
  session on this node included) and writes the bytes through the
  destination's write session as a `write` would, a chunk-aligned step
  at a time — the lock and owner fences, the fencing token, quota,
  sealing and eager upload, the times, `O_SYNC`, and the commit at close,
  forwarded to the sequencer from any node, are a write's. It exists for
  integrity first: unanswered (`ENOSYS`, as until 2026-10), Linux copies
  with a splice that reads the source **through its page cache**, which,
  without the writeback cache and `FOPEN_KEEP_CACHE`, can hold a stale
  page for a write already acknowledged (a buffered write unlocks its
  page before its `WRITE` reaches the daemon, a concurrent `open(2)`
  drops the file's pages, a read refetches the page in between); the
  splice wrote those bytes into the destination, where they were
  persisted (xcheckfs, write-back). The daemon never answers
  `EOPNOTSUPP`/`EXDEV`, which would send the kernel back to that splice.
  At rest the copy shares chunks anyway wherever it lands whole chunks
  at aligned offsets: they hash to the source's (keyed alike under E2E),
  are found durable when sealed, and are neither cached nor uploaded
  again; zero chunks seal as holes. `copy_manifest` was deferred, not
  dropped: putting the source's hashes into the destination's session
  instead would leave chunks referenced by no manifest and claimed by no
  pending upload until the commit — GC protection, the dedup-vs-condemn
  handshake (§14), upload claims, and the dead bytes a committed chunk
  keeps past a truncation would all need rules of their own, and the
  record must replay on every replica. Until then the byte copy is a
  write in every respect.
- **`SEEK_HOLE`/`SEEK_DATA`**: the chunk list knows exactly where holes are,
  so `cp --sparse`, rsync, and tar skip them instead of reading zeros.
- **`fallocate`/`truncate` as metadata-only ops**: extend or punch without
  touching chunks until data is written.
- **`FOPEN_KEEP_CACHE` across opens** (no writeback cache): an open keeps
  the kernel's pages when it finds the file's committed content unchanged
  since the kernel last dropped them and nothing since could have left a
  page the view would not answer (a data notification written or lost, a
  failed or short write, a direct-I/O open, a read the write-race repair
  cannot vouch for); never under `--cto strict`, where every open drops.
  Warm reopens read at page-cache speed. Every page drop the frontend
  causes or can see coming is followed: the write that may have raced a
  refetch has the refetched pages invalidated before it is answered
  (ADR-34).
- **Writeback cache**: the kernel page cache absorbs small writes; a design
  of its own (durability at `close`/`fsync`, mtime ownership). Not built.
- **FUSE passthrough (Linux ≥ 6.9)**: for clean, fully-cached chunks,
  register the cache file with the kernel so reads bypass the daemon
  entirely — near-native throughput on cache hits. Optimization-phase item
  (splice is the fallback on older kernels).

## 13. Snapshots and Clones

ZFS-style, on any path: `constellation snapshot create myfs:<path>@<name>`
freezes the subtree under that name until the snapshot is deleted. Any
number of named snapshots per path; identity is `path@name`.

### Representation

A snapshot is a **git-style tree object**: at creation, the subtree's
metadata (dentries, inodes, manifest references) is serialized into
content-addressed blobs in the chunk store, and `snaps/<snap-id>/<hash>.json`
records `{name, path, created, creator, tree root hash}`. Consequences:

- **Creation is cheap and gets cheaper**: tree blobs are content-addressed,
  so unchanged directories hash identically — repeated snapshots of a
  slowly-changing tree upload only the changed spine, and data chunks are
  never copied at all (they're immutable already).
- **Self-contained**: reading a snapshot needs no log replay or MVCC in the
  replica; nodes load tree blobs on demand (cached like any chunk).
- **GC roots**: every tree reachable from `snaps/` protects its metadata
  blobs and data chunks. Delete the snapshot, and GC (grace period, §3)
  reclaims whatever nothing else references.
- The `snap_create` record is written under the subtree's normal write
  authority (lease), so the frozen state is a well-defined log prefix —
  never a torn mid-transaction view.

### Access: `.constellation/snapshot/<name>/`

Every directory exposes a synthetic `.constellation/` (like `.zfs/`):
**hidden from readdir, resolvable by explicit lookup**, so rsync, `find`,
and backup tools never wander in accidentally. Under
`snapshot/<name>/` the frozen tree is served through the normal read path —
chunk cache, cooperative cache, and prefetcher all apply. Snapshot listings
also appear in the CLI (`snapshot ls [path]`) and web UI.

### Read-only snapshots, writable clones

Snapshots are **always immutable**. Writability is real and cheap, but it is
deliberately a separate object — a **clone**, exactly as in ZFS:

```
constellation clone myfs:/projects@friday /projects-fix
```

instantly creates a normal writable subtree initialized from the snapshot
tree (metadata copied lazily, data chunks shared; a `clone` log record).
Rationale for not offering "rw snapshots" directly: a writable snapshot is a
*branch*, and branches need everything live subtrees have — a log stream,
lease-managed write authority, multi-node visibility. Cloning into the
namespace reuses all of that machinery unchanged, while "writable snapshot
under `.constellation/`" would silently fork state in a hidden location and
break the one meaning of a snapshot name: *this exact frozen tree*. The
`--rw` selector exists as sugar: `mount --rw <path>@<name>` auto-creates a
clone (named with `--clone-name`, or ephemeral with `--ephemeral`: deleted on
unmount) and mounts it. Like the `clone` command, the mount takes the
filesystem's write lease first, so the main role moves to the mounting node. It
fails, with nothing written, if it cannot have the lease within 30 seconds or the
name is taken, and it returns once the clone is as safe as any acknowledged change.
Without P2P the main node hears of the request only through S3, and the mount takes
some seconds longer. If another
node writes in the destination's directory under a delegation, the command first
takes that back (at most 30 seconds, else it fails): the name may be one that
the node has just given out. An offline designation is not taken back.

An ephemeral clone is deleted entry by entry when its mount closes. If the main
node cannot be reached then, or the deletion takes longer than 30 seconds, the
mount closes anyway and what is left of the clone stays, named
`.constellation-ephemeral-<process>-<milliseconds>` in the filesystem's root; the
log says so. Delete it like any directory, from any mount of the root:
`rm -r <mount point>/.constellation-ephemeral-<process>-<milliseconds>`.

### Mounting subtrees and snapshots anywhere

A mount is just a choice of root inode, so any of these work:

```
constellation mount --s3 s3://bucket/prefix /            /mnt1
constellation mount --s3 s3://bucket/prefix /any/path    /mnt2
constellation mount --s3 s3://bucket/prefix /path@friday /mnt3   # read-only
constellation mount --s3 s3://bucket/prefix /path@friday /mnt4 --rw  # clone
```

One daemon per (bucket, prefix) per machine serves all its mounts — they
share the replica, chunk cache, leases, and P2P endpoint. Subtree mounts
confine the FUSE view, not authority: leases/pins/offline marks behave
identically however the tree is mounted.

### Deleting a snapshot that is in use

`snapshot delete` emits a `snap_delete` record and removes the `snaps/`
entry; it cannot reliably know about mounts on offline nodes, so deletion
is never blocked cluster-wide (best-effort courtesy: the CLI warns if
gossip shows the snapshot mounted somewhere; `--force` skips the prompt).
On every node, applying the record flips existing mounts and
`.constellation/snapshot/<name>` views of it to **ESTALE** for all new
operations — the standard "object went away under a network mount" signal.
Already-open file handles keep working on a best-effort basis for the GC
grace period (locally cached chunks keep serving; S3 fetches of
already-collected chunks fail with EIO). Clones are unaffected: they
reference chunks independently as GC roots, so deleting the origin snapshot
never breaks a clone.

## 14. Garbage Collection

Two mechanisms share the name; only one is distributed. **Local cache
eviction** (LRU over clean chunks, §7) is per-node and needs no
coordination — deleting a local copy loses nothing. **Bucket GC** reclaims
shared objects and is coordinated as follows.

### Deletion is switched off (ADR-95)

**A GC round deletes nothing: no chunk, blob, pack (body or `.idx`),
snapshot object, log segment or commit.** A DELETE can remove an object
that a writer has come to rely on again, or free a log slot that a late
`PUT` then fills, so only an object that a test proved safe to delete may
still be deleted
([ADR-95](DECISIONS.md#adr-95-gc-deletes-nothing-until-each-class-is-proved-safe),
which lists the DELETEs that remain outside a round). The switch is one
function in the engine (`gc::deletes_enabled`); no environment variable or
config key changes it.

A round still tails, marks, counts and reports. It lists no object of a
class that is off: it publishes empty condemned lists over any left-over
ones (the chunk pointer also when a node starts), skips compaction, which
would only add copies, and skips the grace wait. The report (`deletion`), a
`warn` log line per round and `status` (`gc`) say which classes are off and
how many objects and bytes wait, as of the last round; the counts are
shared through `gc/summary.json`.

The object store itself refuses any DELETE or replacing write under
`chunks/`, `blobs/`, `packs/`, `snaps/`, `log/` and `commits/`
(`engine/src/guard.rs`). A snapshot delete drops the row only; every
creation writes its own object, `snaps/<id>/<hash>.json`, and the rows
decide which names are taken. Where this section says otherwise, ADR-95
holds.

**The bucket only grows**, without bound: chunks, blobs, packs and their
indexes, snapshot objects, the log, the commit chain and
`gc/blob-candidates.json`. A bootstrap still starts from the head commit
and replays only the log after it, but it reads every pack index, so mount
time, round time and `fsck` time (which reads every log segment) grow with
the history. A round warns when the pack indexes reach 10000.

`fsck --repair` copies a corrupt log segment to `quarantine/` and leaves it
in place: it never deletes what it quarantines, and there is no repair for
a corrupt segment. A segment it cannot fetch is reported as not checked.

The rest of this section describes the rounds as they run for a class
that is switched on.

### Who runs it

One node at a time, holding the `_gc` singleton lease (`leases/_gc.json`),
the same CAS + TTL object as the root lease. Every daemon runs a round on
its own cadence (`CONSTELLATION_GC_INTERVAL_S`, daily by default), and
`constellation gc run` triggers one by hand; a node that finds the lease
held skips the round. GC authors no log records: a round tails the log to
head like any follower.

A round outlives one lease TTL by construction (it waits a full TTL
between condemning and deleting), so the lease is **renewed through the
round and every destructive step is fenced on it**: the grace wait renews
every third of the TTL, and the delete loop — chunks, blobs, dead packs,
compaction batches, incomplete packs — renews (a CAS on the lease
object's ETag) before its first delete and every 64 deletes after that.
A refused renewal means another round took the lease; the round stops
on the spot. The fence is the store's CAS, never the round's clock: a
round whose process paused for minutes is stopped the same way. Without
this a second round could take the lapsed lease and publish a new
condemned pointer while the first was still deleting, which is exactly
the premise the writer-side argument below rests on.

### What a round collects

- **Chunks**, from one LIST-based orphan pass over `chunks/`: a chunk is
  a candidate when it was last written more than `gc.horizon` ago
  (`CONSTELLATION_GC_HORIZON_S`, 7 days) and nothing protects it — no
  live manifest in the round's replica (tailed to head first), no
  snapshot tree, no live `holds/` record. A hash the current condemned
  pointer already lists is a candidate *again*: the new pointer carries
  everything an interrupted or paused round could still delete (see
  below). (Plan 28 replaced the continuously maintained dereference
  index with this pass and a reachability walk; the bucket is the only
  source of truth.)
- **Log segments** below the head commit's `applied` position minus
  `CONSTELLATION_LOG_RETENTION_SEGMENTS` (128) **and** older than the
  completion retention (900 s), so an in-doubt op's coverage rule always
  holds (§4).
- **Metadata**: commits beyond the retained window, and packs and blobs
  that a reachability walk from the retained commits, snapshots and holds
  no longer reaches (compacting partly dead packs), under the same
  condemn-wait-recheck handshake as chunks
  ([Configuration](../reference/configuration.md#garbage-collection)).

### The dedup race, and the layered defense

The dangerous race is not delete-vs-read but **delete-vs-dedup**: a writer
may commit a manifest referencing an existing chunk *without uploading it*
(a dedup hit). Deleting such a chunk between the hit and the commit would
create a committed reference to nothing. Defense in depth:

1. **Horizon**: only chunks last written more than `gc.horizon` ago are
   candidates — one number kills every short-window race (flush lag, crash
   windows, epoch flushes).
2. **Condemned-list handshake**: before deleting, the round CAS-publishes
   its candidates as the condemned pointer (`gc/condemned.json`, with an
   epoch) and announces it over gossip, waits the grace, tails
   the log to head again and re-checks liveness. A writer that is not
   authoritative by then can no longer commit.
   The grace is the larger of the round's own lease TTL and the one the
   pointer names, which `fs create` sets and no round lowers.
   **Writers read the pointer only after a dedup hit.** If the upload
   found its object absent (the create created it, or a `HEAD` missed and
   the bytes were PUT), the pointer is not read at all: with the object
   absent, a create and an unconditional PUT leave the bucket in the same
   state, and the pointer only ever chose between them. If the object was
   there, the writer reads the pointer *after* that answer (`If-None-Match`
   on the last ETag, so usually a bodyless `304`):
   - the hash is listed → upload the bytes anyway;
   - there is no pointer → an error, never a sound hit: `fs create` writes
     it (epoch 0, before `meta.json`) and nothing deletes it, so it was
     lost, with whatever was condemned in it. The upload fails, its row
     stays pending, and no round deletes, until an operator restores it
     with every node stopped (`fs restore-gc-pointer`; the argument is at
     `restore_condemned_pointer` in `engine/src/gc.rs`);
   - the pointer names no grace → as if the hash were listed;
   - the hash is not listed and the pointer is the same one the writer
     had read before it sent its existence request → sound: no round
     published in between, so the round whose list was current deletes
     nothing of it;
   - otherwise (the pointer moved, or nothing was read before: the first
     hit after a mount) → a `HEAD` sent after the read decides.

   **While no chunk is deleted (ADR-95)** none of this decides anything: an
   existing chunk is relied on, and is never written over. A node replaces a
   pointer that is missing, lists chunks or names no grace (an older
   version's) by an empty one, when it starts and at each round. It may do so
   only because nothing is deleted, and the code asks the delete switch, not
   this text (`gc::replace_old_pointer`).

   Every execution of this order is one the older "read the pointer
   first" order could produce, so the argument above carries over, and a
   unique small file costs one S3 request instead of two.

   That argument takes for granted that a hash absent from the current
   pointer is deleted by no round. **This does not hold with two
   collectors**: a delete that an old round had sent, or was about to send,
   when another round took over can still land after a newer list has
   dropped the hash. A model of two collectors shows it. The lease fencing
   (a round deletes only while its own list is current, or at most one
   fenced batch past the moment another round took the lease) and the
   carry-over (the new round's pointer lists every still-present,
   still-unprotected hash the old pointer listed) make it rare; they do not
   exclude it. A `HEAD` sent after such a delete finds the chunk gone; a
   judgement by the pointer alone does not. So a read of the pointer
   replaces the `HEAD` only while no delete can hit an unlisted chunk
   (`gc::unlisted_chunks_are_safe`): today because no chunk is deleted at all
   (ADR-95), later because a chunk leaves the list only when no delete of it
   can land any more ([ADR-96](DECISIONS.md#adr-96-a-proof-that-s3-holds-a-chunk-expires-and-a-peers-report-is-one-only-under-the-same-condemned-pointer)).
3. **Re-upload guard**: an identical-content PUT "resurrects" a condemned
   chunk only if it lands after the delete. So the delete loop `HEAD`s
   each candidate first and keeps any object whose `Last-Modified` moved
   past the marked listing's (by more than a `HEAD`'s one-second
   resolution): that object is not the one marked, and keeping it cannot
   dangle anything. Portable S3 has no conditional DELETE, so a write
   landing in the `HEAD`→`DELETE` gap remains possible: it needs a
   condemned hit re-PUT in that very gap *and* a commit after the round's
   second tail. This is open: the chunk is lost (an ignored test shows it).
   **A proof expires.** A write skips the upload of a cached chunk only on a
   proof younger than half the grace that S3 holds it: this node's own PUT,
   or a hit judged as above, stamped before the request on the HONOUR clock
   (which counts suspend; WAIT does not). Older or none, the chunk is a
   pending upload again: one `HEAD` and one pointer read, and the bytes only
   if S3 lacks them. An S3 GET is no proof (it did not read the pointer), nor
   is a peer's report by itself: it counts only if this node's own last read
   of the pointer found the same publication (epoch, publication time, ETag)
   the peer had read before its request, that one does not list the chunk,
   and the read is young enough; the proof is then as old as that read. A
   chunk that only an open session or a scratch file names is evictable under
   a good proof alone, and a watch renews these proofs with one pointer read
   (a `HEAD` each where unlisted chunks can be deleted) and uploads a
   condemned chunk again, from S3 itself if need be. The argument and the
   open cases are in `engine/src/s3_proof.rs` and
   `engine/src/chunk_claims.rs`.
   **The proof is judged again when the row leaves the node** (ship, stream,
   forward, replay, conflict copy; ADR-94). A row that names a chunk without
   a good proof stays, its chunk becomes a pending upload again, and only
   what depends on the row waits with it. Exempt, under a tail to the log's
   head within the last half grace: chunks of the file's current version (the log
   names them) and the clone of a snapshot whose row is in the log. The
   segment's PUT must end within the grace of the oldest proof it rests on,
   or the attempt is given up and judged again. After an outage that is one
   `HEAD` per distinct chunk, in parallel; an unchanged pointer renews no
   proof, because a late delete may have landed meanwhile. A node says to the
   one it forwards to under which pointer it proved the chunks, by the rule
   for a report above and under the same premise: no chunk is deleted now
   (ADR-95), and deletes come back only with a design in which a key leaves
   the list only once it is tombstoned or its ETag has changed. **The cache
   keeps the chunks a row adds until the row is in the log.** Which log records name chunks is one exhaustive match
   (`LogRecord::manifests`). Open: `SnapCreate` and `SnapCreate2` name a tree
   and are not judged, so a snapshot row that ships later than the horizon
   after its objects were written can dangle; and a segment PUT that was
   given up, lands after a round's last tail, and whose node loses its disk
   before it reads the log again.
4. **Open-handle holds**: chunks named by a live `holds/*` record are
   exempt (§3, unlink while open), at the mark and again at the re-check
   right before deletion — the TTL wait between the two is the window a
   node has to claim a file that was unlinked under its open handle. The
   bucket record is the authoritative claim, so the sweep honors holds
   regardless of which node runs it.

Snapshot trees and clones are GC roots (§13); the grace behavior for
deleted snapshots is defined there.

### Falling behind segment GC

A node offline (or partitioned) longer than log retention cannot tail
its gap: the segments are gone. A GET-next `404` cannot tell "at head"
from "pruned past", and a replica that took the `404` for the head would
serve stale state for ever — and, taking the lease, would CAS-create its
epoch marker into the deleted slot and fork the log. The answer is one
LIST with offset from the cursor (`LogStore::first_segment_from`):
nothing at or after it is the head, the cursor itself is a segment that
landed meanwhile, anything later is a gap. Retention only ever deletes a
contiguous prefix below a commit's `applied`, so the answer cannot go
stale in the direction that matters. A LIST is no snapshot of the
appends it overlaps, though: one running while the holder creates the
cursor's segment and then the next may show only the second. Every
appender creates a sequence only after the one before it exists, so a
later first key is a gap only if a HEAD of the cursor's segment, asked
once the LIST has answered, still finds nothing.

- **Before a lease claim, always.** The takeover CAS is preceded by the
  check unless the acquisition reached a handoff's reported head, or is
  re-adopting this node's own lease (the object still names it, so nobody
  else appended). Segments above a holder's head are above every floor
  any round could have used: floors come from commits, commits from
  holders, and the CAS fences any later holder. A gap found here ends the
  acquisition unacquired; nothing was written.
- **On a running tail**, when a gossip hint or the direct stream's
  reported head lies at or past the cursor (at most every
  `CONSTELLATION_LOG_GAP_HINT_CHECK_MS`), once on the first empty probe
  after a mount, and as a backstop every `CONSTELLATION_LOG_GAP_CHECK_MS`
  (5 minutes: one LIST against roughly 150 idle GETs). A holder never
  checks; it is the sole appender.
- **At mount**, before anything tails or a view opens.

A gap rebuilds the replica in place: a side replica is bootstrapped from
the head commit plus the retained log (the fresh-node path, §4) and its
namespace swapped in; node-local state (identity, the journal, pending
uploads) stays, and `completed` and the other facts of the log are
joined with those of the side replica (the commit's second root, [ADR-97](DECISIONS.md#adr-97-a-commit-carries-what-the-log-says-beside-the-namespace)).
A replica started from a commit whose facts cannot be read knows that it
does not know them, and says so in the commits it makes. The cursor restarts from the rebuilt
position. An op stranded in the gap cannot be resolved against
`completed` and fails with `EIO` rather than being re-executed
([Configuration](../reference/configuration.md#garbage-collection)).

### Auditability

Every deletion is journaled with its evidence (rule applied, the mark's
evidence, the condemned-set epoch) under `gc/journal/`;
`fsck` cross-checks deletions post-hoc, and `gc verify` runs the mark phase
without sweeping to report what *would* be collected and why.
