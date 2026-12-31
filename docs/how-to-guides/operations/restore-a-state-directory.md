# Restore a node's state directory

A node's state directory (`meta.db` and the files beside it) holds its local
metadata replica, its journal of writes not yet shipped to the bucket, and its
node identity. This note says what is safe to do with one, and what is not.

## What is safe

- **Restart, crash, kill -9, a pod restart on the same volume.** Nothing to do.
- **Start with an empty state directory.** It is a new node: it gets a node id
  that was never used, whatever ran at that path before. If an older node's
  directory was wiped, that node's unshipped writes are gone with it and it
  stays in the roster as a node that is down, until you retire it
  (`constellation leave <target> --node-id <old>`).
- **Move the newest directory** to another host or volume, with the node
  stopped, and mount it there. Nothing is lost.
- **Mount a copy taken while the node was stopped**, if the node has not
  mounted again since. The first of the two directories to mount is the node
  from then on; never go back to the other one.

**After a power cut of several nodes**, copy the state directory of each before
you start any of them. Which one to start first depends on which machines lost
power, and the first that runs decides which changes are left
([which node to start first](../../reference/features/durability-and-failover.md#after-a-power-cut-which-node-to-start-first)).

What a copy lacks is whatever the node had not yet shipped after the copy was
taken: writes it acknowledged and held only in its own journal. Mounting the
copy does not bring them back, which is why the newest directory is the one to
mount.

## When the mount refuses a restored directory

Every write of the bucket's record for the node (`mounts/<node>.json`) carries a
nonce that the state directory stores before the write is sent. A directory that
does not hold the record's nonce is not the one that ran last. The mount
**refuses** it, read-only mounts included, changes nothing in the bucket, and
serves nothing. The message gives the incarnation and the time of the record's
last write, and says which of these things happened.

**First make sure that it is this file system's directory.** Nodes of different file
systems have the same ids, so the directory of another one (a disk mounted at the
wrong path) gets these messages too, and so does a node id that has no registry
record. Then nothing is broken: mount each file system with its own directory, and
delete neither. The refused start (or `gc`, `fsck`, `export` without
a daemon, which check the same) changed nothing in the directory. (A CSI controller
pod keeps failing with that message until its volume is the right one.)


| the message says | what it means | go to |
|---|---|---|
| `... is older than the node: another copy of it has mounted since` | an older copy | [below](#an-older-copy) |
| `... carries node id N but has never mounted` | the directory holds a node id it never ran under (copied before the node's first mount, or made by hand) | mount the node with the directory it ran on, or use an empty `--state-dir` |
| `this version cannot read its ...` | an older version wrote the directory, or it is damaged | [A directory of an older version](#a-directory-of-an-older-version) |
| `the bucket's mount record of node N went back` | the bucket is behind, not the directory | [The bucket went back](#the-bucket-went-back) |

### An older copy

It is refused whether or not it holds unshipped work. The newer directory may
hold writes it acknowledged that are nowhere else, and the old one would answer
new writes in their place. A restart, a crash, a power loss or a pod restart on
the same volume is never refused.

You meet this after restoring a backup, a volume snapshot or a machine image of
a node that has mounted since, and with a machine image that contains a node's
state directory and is started more than once. (Never put a state directory in
an image: let each machine create its own.)

**If the newer directory still exists**, mount that one. Nothing else is needed.

**If it is gone for good:**

1. Move the refused directory aside whole and keep it. Do not run
   `constellation export` on it: that retires the node and deletes the
   directory.
2. Mount with a fresh `--state-dir`. It claims a new node id and enrolls.
3. Retire the old node id from there: `constellation leave <target> --node-id
   <old>`, so that the roster does not wait for it. This also fences it: should
   the newer directory turn up later, its mount is refused. Always do this
   step; `repair abandon` alone does not fence the old node.
4. If that says the old node holds a sticky grant, the directories under the
   grant are still reserved for it. On the node that holds the lease, run
   `constellation repair abandon <target> --node <old> --force`, then step 3
   again. The abandon **gives up every write the old node acknowledged to its
   own clients under those directories that never reached the lease holder**; do
   not run it while the newer directory may still turn up, and never mount that
   directory afterwards: it could bring those writes back over newer contents.
   Designated
   directories are ended the same way.
5. If the refusal named unshipped work, the writes the aside copy held are not
   applied by anyone, and no tool reads or replays its journal. Recover them by hand if
   they matter: check against the current tree what the node already did before
   redoing any of them.

### A directory of an older version

This version cannot read a record of the metadata store: an older version wrote
it in another form (a node has one after it took part in a takeover), or it is
damaged. Nothing was changed. The older version still starts on the directory,
and the file system in the bucket is not affected. Keep the directory: what the
node had not shipped is in it alone.

**Going back is allowed only if no node of the new version has run on this file
system yet**, on any computer, neither on a state directory nor on the bucket. (A
refused start does not count, it changed nothing.) If one has run, or you are not
sure: keep the refused directory as it is, start neither version on it, and report
it. An older version does not always refuse what a newer one wrote, not even with an
empty `--state-dir`: it ignores some records, in the state directory and in the
bucket, and could apply a change twice.

If no node of the new version has run yet, let the older version finish its work:

1. Stop every node. Old and new versions must not run side by side, and nothing
   refuses the mix reliably. After a refused `daemon --upgrade` the older version is
   running again: stop that one too.
2. Mount every directory with the older version again, all of them together, not
   only the refused ones. Wait until `constellation status` shows nothing pending
   on every node.
3. Write a file on the node that stays, or that leaves last: it then holds the
   lease, and the others can leave. On each node whose directory was refused,
   still with the older version, run `constellation leave <target>`, one after
   the other. It checks that nothing is left behind and retires the node id. The
   last node of a file system can leave as well. If it refuses, step 2 is not
   finished: do not force it, and end nothing by hand.
4. Unmount the others. With the new version, first mount the nodes that keep
   their own directory, then the ones that left, each with a new, empty
   `--state-dir`. Do not use the file system until all are up. If a node is
   refused only now, do not go back: nodes of the new version have run. Keep its
   directory as it is, start neither version on it, and report it.

To avoid the refusal, do steps 2 to 4 before the upgrade, with step 3 on every
node.

If the version that wrote the directory refuses it too, the record is damaged: keep
the directory and report it.

An engine pod of the CSI driver has its directory on the node (under
`<hostRoot>/node-identity/`). Keep that as well. The image is the same for all pools
of a release, so go back to the older image for step 2 only if no engine of the new
version has run on **any** pool of the release. The controller starts one on every
pool with volumes soon after the upgrade, so this is rarely so. Otherwise keep the
directory as it is, start neither version on it, and report it. Do not delete a
controller's engine pod: its directory goes with it.

### The bucket went back

The record in the bucket is an earlier write of this very directory, or is gone,
while the directory remembers a later one. The usual cause is a bucket that was
restored to an earlier state, or a replica region that lagged when it took over.
The directory is intact: keep it, and do **not** retire the node or abandon its
grants.

1. If the bucket can be brought up to date (the replication finishes, the right
   version of `mounts/<node>.json` is restored), do that and mount again.
2. Otherwise make sure that no newer directory of this node exists anywhere, on
   another host, a volume or in a snapshot that was mounted. The bucket cannot
   show it any more, so nothing checks this for you: if one exists, the writes
   only it holds are lost to the cluster.
3. Run

       constellation repair mount-record <target> --state-dir <dir> --no-newer-directory

   with no daemon on that directory. It writes the node's record again, over
   exactly the version it read, and refuses in every other case: the record is
   already this directory's, another directory wrote it, the directory never
   mounted, the node is retired.
4. Mount as usual.

The command repairs the mount record and nothing else. If the whole bucket went
back, its log and chunks did too, and it does not check them.

A directory remembers its last 64 record writes. A record older than those reads
as another directory's, and the message is then the one for an older copy.

## What is not safe, or not detected

- **A copy taken after the node's last mount and its last range extension is
  not recognised as a copy.** The bucket's record still shows the nonce the
  directory holds (nothing was written to it in between), so the mount takes it
  for the node's own directory and proceeds. This is the usual case of a backup
  of a node that has been up for a while, restored after a failure. The new
  mount still takes a fresh incarnation and inode range (so the request ids,
  op ids, lock grants and inode numbers of the lost process are not repeated),
  but what is **not** covered is a queued replay in the copy that the lost
  process executed after the copy was taken and whose completion record has
  since been pruned (older than `CONSTELLATION_COMPLETION_RETENTION_S`, 900 s by
  default), a journal position under the lease epoch the lost process held, and
  the positions of its sticky and designated grants: writes it answered after
  the copy can be lost, and replicas can differ. Do not copy, snapshot or roll
  back the directory of a running node. If you have only such a copy, use a
  fresh `--state-dir`, by the steps above for a directory that is gone (see
  ADR-93, "Not built, and open").
- **Never run two copies of one state directory at the same time**, on one host
  or two (a clone started beside the original, a pod scheduled twice, a
  directory copied to a second host and mounted there while the first still
  runs). Two live processes of one node id mint the same request ids and
  inode numbers; the registry catches the second mount only at the next mount
  or range extension of the first. Stop the first before you start the second.
- **Do not resume a node from a VM memory snapshot** (a running machine
  restored from a saved memory image). The resumed daemon has already minted
  request ids after the snapshot point and keeps minting from its in-memory
  counters, and no mount happens that could notice. If it happened, stop the
  daemon at once and treat the state directory as a restored copy (above); a
  restart is not enough.
- **Do not edit or delete `mounts/` in the bucket.** A node whose record is gone
  is refused at its next mount until you repair it ([above](#the-bucket-went-back)),
  since nothing shows any more which directory ran last. While the record is
  gone, a copy from before the node's first mount is not recognised either.
- **The bucket's store must enforce conditional writes (`If-Match`).** The mount
  tests this at start (it writes and deletes an object under `mount-probes/`, a prefix of its own, so the mount credentials need write and delete there too) and
  refuses to mount when the store accepts an update over a version that is not
  the object's. Only the engine's local file backend, which has none, records
  the mount without it, and arbitrates nothing between two processes of a node
  id. It syncs the node records (`nodes/`, `mounts/`) to the disk, and nothing
  else.
- **Upgrading: a new bucket prefix.** The conditional-update probe writes and
  deletes objects under `mount-probes/`; a deployment whose IAM policy is scoped
  to `mounts/` fails every mount closed until `mount-probes/` is allowed too.
- **Upgrading: the GC pointer.** Nothing to do. `gc/condemned.json` now names
  how long GC waits before it deletes. The first node that starts writes the
  object if an older version left it out, or left the time out. Stop every node
  before you upgrade and never run an older version, `gc run` included, on the
  bucket again: it still deletes chunks and does not wait that time.
  `constellation doctor` and `status` (`gc.condemned_pointer_lost`) tell if the
  object is missing. `fs restore-gc-pointer` is for a later version that deletes
  chunks again; this one does not need it.
- **Upgrading.** A directory that has never mounted under a binary with the
  record has no nonce. It mounts if the node has no record yet; a copy of it is
  refused once the node has mounted under the new binary. Two such copies cannot
  be told apart before that: mount only the newest.

## When a node id runs out

A node id has about four million incarnations and a million ino ranges. In the
last sixteenth of either, a mount with nothing unshipped enrolls the node under
a new id by itself (the old id is retired in the registry, the state directory
moves to the new one) and logs that it did; with unshipped work it keeps
mounting and logs a warning, so let the node ship (stay mounted until `status`
shows an empty journal) and restart. At the limit itself a mount that would pass
it enrolls a new id if it can, and refuses, with a message, if the directory
still holds unshipped work under the old id: ship it, or start with a fresh
directory by the steps above.
