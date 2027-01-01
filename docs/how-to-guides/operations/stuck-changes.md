# When changes or contents are stuck

Some messages say that changes wait for a node, that contents are missing, or that a node
holds directories. Don't give anything up to end the wait: don't run
`constellation repair drop-held` or `constellation repair abandon`, and don't retire the
node (one exception: the old number of a node whose directory was replaced, see
[Restore a node's state directory](restore-a-state-directory.md)). What those commands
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
