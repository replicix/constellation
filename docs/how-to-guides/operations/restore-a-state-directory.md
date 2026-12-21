# Restore a node's state directory

A node's state directory (`meta.db` and the files beside it) holds its local
metadata replica, its journal of writes not yet shipped to the bucket, and its
node identity. This note says what is safe to do with one, and what is not.

## What is safe

- **Restart, crash, kill -9, a pod restart on the same volume.** Nothing to do.
- **Put the directory back to an older copy** (a backup, a file-system or
  volume snapshot, a persistent volume that failed over to a lagging replica),
  then mount it again under the same node id, **with the other copy gone**,
  when the copy holds nothing that has not been shipped (an empty journal, no
  queued replays, no pending uploads). The mount takes its incarnation and its
  range of inode numbers from the bucket's record for the node
  (`mounts/<node>.json`), above everything any earlier process of that node
  used, whatever the restored directory says, and the node does not resume the
  lease epoch of the process it replaces. The log line `this state directory is
  older than the registry's record of the node` (error level) says it happened.

What the restored copy lacks is whatever the lost process had not yet shipped:
writes it acknowledged and held only in its own journal are gone with it.
Restoring does not bring them back.

## When the mount refuses a restored directory

Every write of the bucket's record for the node carries a nonce that the state
directory stores before the write is sent. A directory whose last nonce is not
the record's was left behind by a later mount (or extension) of the node id: a
restored copy, or a second process. If such a directory also holds unshipped
work (journal rows, queued replays, speculative effects or pending uploads),
the mount **refuses**, writes nothing, and says so:

    node N's state directory is older than the registry's record of the node ...
    and holds unshipped work (...); refusing to mount it

It refuses because the lost process may already have executed that work (its
record of having done so is gone with it); running it again could repeat a
write over newer data.

**Salvage.**

1. Stop the daemon. Move the directory aside whole and keep it; nothing in it is
   modified by the refused mount.
2. Mount with a fresh `--state-dir`. It claims a new node id and enrolls.
3. Retire the old node id (`leave --node-id <old>` from a running member), so
   the roster does not wait for it.
4. The writes the aside copy held are not applied by anyone, and no tool
   replays its journal. The copy is kept so they can be recovered by hand if
   they matter: check against the current tree what the lost process already
   did before redoing any of them.

A directory that is behind the record but holds nothing unshipped is not
refused (see above).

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
  default), and a journal position under the lease epoch the lost process
  held. Until a decision is made (see ADR-93, "Not built, and open"), restore a
  directory that holds queued writes only by the salvage steps above, with a
  fresh `--state-dir`.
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
- **Do not edit or delete `mounts/` in the bucket.** A record deleted by hand
  reads as a first mount of the node, and the incarnation then follows the
  state directory alone.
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
  record has no nonce, so before its first such mount a restore of an older copy
  cannot be recognised as behind. Restore only after the node has mounted once
  under the new binary.

## When a node id runs out

A node id has about four million incarnations and a million ino ranges. In the
last sixteenth of either, a mount with nothing unshipped enrolls the node under
a new id by itself (the old id is retired in the registry, the state directory
moves to the new one) and logs that it did; with unshipped work it keeps
mounting and logs a warning, so let the node ship (stay mounted until `status`
shows an empty journal) and restart. At the limit itself a mount that would pass
it enrolls a new id if it can, and refuses, with a message, if the directory
still holds unshipped work under the old id: ship it, or use the salvage steps
above.
