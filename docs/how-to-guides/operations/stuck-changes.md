# When changes or contents are stuck

Some messages say that changes wait for a node, that contents are missing, or that a node
holds directories. Don't give anything up to end the wait: don't run
`constellation repair drop-held` or `constellation repair abandon`, and don't retire the
node (one exception: the old number of a node whose directory was replaced, see
[Restore a node's state directory](restore-a-state-directory.md); a second one: a node
whose disk is really lost, [below](#a-node-whose-disk-is-lost)). What those commands
give up does not come back, and they have known limits (see their `--help`).

**Don't restart or unmount anything until you have saved the logs** (step 3; the log
command reads the memory of the running program).

1. **Change nothing** on what runs. If the node that is named is off, start it with its
   own state directory. Never mount a directory that was refused as older than the node.
   Check that it reaches the object store and the other nodes. If it uploads or
   hands over what it holds, the wait ends by itself.
2. **Keep every node's data folder** (the state directory and the cache), also of a node
   that does not start or whose machine is broken. Do not run `constellation export` on
   one: that deletes it.
3. **Save the logs.** On every node that runs:

   ```bash
   constellation status <fs> > status-<node>.txt
   constellation log tail <fs> --lines 100000 > log-<node>.txt
   ```

   Then copy `daemon.log` from each state directory (or whatever else gets the program's
   output, as a service manager or a pod does), also of the nodes that are stopped.
4. **Report it** with these files.

While the wait lasts, reads of the missing contents fail and changes that wait for the
stuck ones stay where they are.

## A node whose disk is lost

A node that is only off, cut off, or in a machine that does not boot is not lost: its disk
may hold the only copy of changes. Start it with its own state directory, or get the disk
back. If the machine can't run the file system but the disk can be read,
`constellation heal keep` writes out what only that node has, without changing it (see
[Durability and failover](../../reference/features/durability-and-failover.md#getting-out-what-only-one-node-has)).
This section is only for a state directory that is really gone.
Before you retire a node that still has its directory, start it again: others may wait for
contents that only it has.

1. **Start every other node first**, also the slow and the switched-off ones, and check
   that each reaches the object store and the others: they may have the changes. Save
   their logs and `status` as above.
2. `constellation leave <fs> --node-id <n>` retires node `<n>`. **It gives up every change
   that only node `<n>` had**, also ones it had confirmed to its own programs, `fsync` or
   not, and contents it had not uploaded. No other node can say what those were.
   - Run it on the node that holds the lease. If none holds it, a write on any node makes
     one take over.
   - If none can take over because a continuation epoch was open, run it on a member of
     that epoch that waits for node `<n>`. There it only fences node `<n>` and answers
     that the node is not retired yet: **run it again** on the node that then takes over.
     Elsewhere, and before a takeover, it is refused.
   - Follow what the command answers, and don't add `--force`.
3. **It does not end every wait.** A wait for a lost group (`waiting_for_group` in
   `status`), changes held for contents that only node `<n>` had, and directories under a
   sticky grant of node `<n>` may stay. Don't end these yourself: the commands that can may
   give up more than node `<n>`'s own changes. Keep every data directory and
   the bucket as they are, and report it.
