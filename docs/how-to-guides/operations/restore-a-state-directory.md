# Restore a node's state directory

A node's state directory (`meta.db` and the files beside it) holds its local
metadata replica, its journal of writes not yet shipped to the bucket, and its
node identity. This note says what is safe to do with one, and what is not.

## What is safe

- **Restart, crash, kill -9, a pod restart on the same volume.** Nothing to do.
- **Put the directory back to an older copy** (a backup, a file-system or
  volume snapshot, a persistent volume that failed over to a lagging replica),
  then mount it again under the same node id, **with the other copy gone**.
  The mount takes its incarnation and its range of inode numbers from the
  bucket's record for the node (`mounts/<node>.json`), above everything any
  earlier process of that node used, whatever the restored directory says.
  The log line `this state directory is older than the registry's record of
  the node` (error level) says it happened. Nothing else changes for you.

What the restored copy lacks is whatever the lost process had not yet shipped:
writes it acknowledged and held only in its own journal are gone with it.
Restoring does not bring them back.

## What is not safe

- **Never run two copies of one state directory at the same time**, on one host
  or two (a clone started beside the original, a pod scheduled twice, a
  directory copied to a second host and mounted there while the first still
  runs). Two live processes of one node id mint the same request ids and
  inode numbers, and the registry cannot tell them apart. Stop the first before
  you start the second.
- **Do not resume a node from a VM memory snapshot** (a running machine
  restored from a saved memory image). The resumed daemon keeps its in-memory
  counters and reissues request ids it sent after the snapshot. Restart the
  daemon after a resume, which mounts again.
- **Do not edit or delete `mounts/` in the bucket.** A record deleted by hand
  reads as a first mount of the node, and the incarnation then follows the
  state directory alone.
- **A restored journal that is older than the completion retention
  (`CONSTELLATION_COMPLETION_RETENTION_S`, 900 s by default) may replay a write
  its lost process had already executed and the bucket has pruned.** If you
  restore a directory whose copy is older than that and holds queued writes,
  prefer starting the node with a fresh `--state-dir` (it enrolls under a new
  node id) after saving the old directory aside. This is an open case: the
  mount does not detect it.

## When a node id runs out

A node id has about four million incarnations and a million ino ranges. A
mount that would pass either enrolls the node under a new id by itself (the old
id is retired in the registry, the state directory moves to the new one) and
logs that it did. It refuses, with a message, if the directory still holds
unshipped work under the old id; let the node ship it (stay mounted until
`status` shows an empty journal), or mount with a fresh `--state-dir`.
