# Restore a node's state directory

A node's state directory (`meta.db` and the files beside it) holds its local
metadata replica, its journal of writes not yet shipped to the bucket, and its
node identity. This note says what is safe to do with one, and what is not.

## What is safe

- **Restart, crash, kill -9, a pod restart on the same volume.** Nothing to do.
- **Move the newest directory** to another host or volume, with the node
  stopped, and mount it there. Nothing is lost.
- **Mount a copy taken while the node was stopped**, if the node has not
  mounted again since. The first of the two directories to mount is the node
  from then on; never go back to the other one.

What a copy lacks is whatever the node had not yet shipped after the copy was
taken: writes it acknowledged and held only in its own journal. Mounting the
copy does not bring them back, which is why the newest directory is the one to
mount.

## When the mount refuses a restored directory

Every write of the bucket's record for the node (`mounts/<node>.json`) carries a
nonce that the state directory stores before the write is sent. A directory that
does not hold the record's nonce was left behind by a later mount (or range
extension) of the node id: it is an older copy. The mount **refuses** it,
changes nothing in the bucket, and says so:

    node N's state directory is older than the registry's record of the node: a
    newer copy of this directory has mounted since (...)

This is so whether or not the copy holds unshipped work. The newer directory may
hold writes it acknowledged that are nowhere else, and the old one would answer
new writes in their place. A restart, a crash, a power loss or a pod restart on
the same volume is never refused.

You meet this after restoring a backup, a volume snapshot or a machine image of
a node that has mounted since, and with a machine image that contains a node's
state directory and is started more than once. (Never put a state directory in
an image: let each machine create its own.)

**If the newer directory still exists**, mount that one. Nothing else is needed.

**If it is gone for good:**

1. Move the refused directory aside whole and keep it.
2. Mount with a fresh `--state-dir`. It claims a new node id and enrolls.
3. Retire the old node id from there: `constellation leave <target> --node-id
   <old>`, so that the roster does not wait for it.
4. If that says the old node holds a sticky grant, the directories under the
   grant are still reserved for it. On the node that holds the lease, run
   `constellation repair abandon <target> --node <old> --force`, then step 3
   again. The abandon **gives up every write the old node acknowledged to its
   own clients under those directories that never reached the lease holder**; do
   not run it while the newer directory may still turn up. Designated
   directories are ended the same way.
5. If the refusal named unshipped work, the writes the aside copy held are not
   applied by anyone, and no tool replays its journal. Recover them by hand if
   they matter: check against the current tree what the node already did before
   redoing any of them.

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
- **Do not edit or delete `mounts/` in the bucket.** A node whose
  record is gone is refused at its next mount like an older copy, since nothing
  shows any more which directory ran last.
- **The bucket's store must enforce conditional writes (`If-Match`).** The mount
  tests this at start (it writes and deletes an object under `mount-probes/`, a prefix of its own, so the mount credentials need write and delete there too) and
  refuses to mount when the store accepts an update over a version that is not
  the object's. Only the engine's local file backend, which has none, records
  the mount without it, and arbitrates nothing between two processes of a node
  id.
- **Upgrading: a new bucket prefix.** The conditional-update probe writes and
  deletes objects under `mount-probes/`; a deployment whose IAM policy is scoped
  to `mounts/` fails every mount closed until `mount-probes/` is allowed too.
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
