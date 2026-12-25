# Scratch directories

Scratch directories are explicit node-private staging trees inside a
Constellation mount. Their contents become shared only through Publish.

## Table of Contents

- [Terminology](#terminology)
- [Marking a directory](#marking-a-directory)
- [Local and shared behavior](#local-and-shared-behavior)
- [Boundary operation matrix](#boundary-operation-matrix)
- [Publish and deduplication](#publish-and-deduplication)
- [Lifecycle and limits](#lifecycle-and-limits)
- [References](#references)

## Terminology

- **Scratch root**: a shared directory whose
  `user.constellation.scratch` xattr is exactly `1`.
- **Scratch entry**: a node-private inode below a scratch root.
- **Publish**: rename of a regular scratch file into a shared directory.

## Marking a directory

Set the xattr on an existing shared directory:

```bash
setfattr -n user.constellation.scratch -v 1 /mnt/constellation/cache/tmp
```

The marker itself is shared metadata. Entries created below it are not.

## Local and shared behavior

Creates, subdirectory creation, writes, closes, renames within the scratch
tree, and unlinks use node-local metadata and the local chunk cache. They do
not require a partition lease and do not emit shared log records. Another
node sees the marked scratch root but not these entries.

## Boundary operation matrix

| Operation | Result |
|---|---|
| scratch → scratch rename | Local rename, replacing what has the new name as `rename(2)` does |
| scratch regular file → shared rename | Publish |
| scratch directory or special file → shared rename | `EXDEV` |
| shared → scratch rename | `EXDEV` |
| shared → shared rename | Normal shared mutation |
| hard link involving scratch | Unsupported (`EXDEV`) |
| symbolic link or special file below scratch | Unsupported (`EOPNOTSUPP`) |
| create/write/truncate/chmod/chown/utimes/unlink below scratch | Local only |
| `rmdir` of, or a rename over, a scratch root with entries of this node | `ENOTEMPTY` |

Publish is intentionally rename-only. Copying a file into a shared path is an
ordinary shared write, not promotion of its scratch inode.

## Publish and deduplication

Publish drains the scratch file's dirty chunks, then commits a `Publish`
mutation containing its stable inode number, attributes, manifest, and size.
Chunk keys are content-addressed, so bytes already present in S3 are reused.

If the destination already contains a regular file with an identical
manifest and size, and the same owner, group, mode, and xattrs, Publish is
treated as already satisfied, whatever the times are. No duplicate namespace or
manifest records are appended. The scratch file's inode number then belongs to
no file: a descriptor that was open during the rename answers `ESTALE` for what
is written through it afterwards. If any of these differs, the file is replaced,
and has the scratch file's.

A rename that must not replace (`mv -n`) answers `EEXIST` if the name is taken,
and the scratch file stays. That can also happen when it is taken by this file
as it was: an earlier rename of it failed, but its Publish had run.

While the rename runs, the file does not change. A write, truncate, `fsync`,
close, `chmod` or `setxattr` of it, through any mount of the node, waits for the
rename and then acts on the file it left, private or shared. The wait is bounded
(30 seconds by default); at its end the call answers `EIO` and confirms nothing.
Everything the rename needs is fetched before the publish is sent: if that
fails, the rename fails and the file is private as before.

A publish can end in doubt: the rename answers `EIO` because nobody could say
whether it ran, and the file may be in the shared directory, now or later. The
private file is then a file of its own, with another inode number: what is
written to it does not reach the published one, and the other way round.
Renaming it again publishes it in place of the first, or answers `EEXIST` with
`RENAME_NOREPLACE` (`mv -n`) if the first is there. A descriptor that was
open during the rename stays with the published file; as long as there is none,
it answers `ESTALE`.

After a publish in doubt the old inode number is the published file's alone. A
request that came by the private name (an open, or a `truncate`, `chmod`,
`setxattr` or `link` by path) and has the old number gets `ESTALE` and changes
nothing, however long it waited. The kernel then looks the path up again and
finds the private file. It may keep a name for a moment, so every request without
a descriptor that arrives within two seconds after the doubt counts as one from
before. In that time an open of the published file on the same node can fail with
`ESTALE` too, and so can `fchmod`, `fchown` and `futimens`, which reach the node
without their descriptor and are not repeated by the kernel.

Two gaps are left. The node knows when a request reached it, not how long the
kernel held it before. A change through the private name goes to the published
file if a publish of that file ends in doubt while the request is still in the
kernel, because every thread of the mount is busy or because another call on the
same file holds it up, and it only reaches the node more than two seconds later.

The other gap is a publish that is refused and runs later all the same. A node
sends it to the lease holder and gets no answer, becomes the only holder itself,
refuses it, and loses the lease before the log has the refusal. The next holder
can still run the old copy then. The rename had answered a plain error, so the
private file kept its inode number, and its name leads to the published file from
then on: what was written to the private file after the rename cannot be reached
any more, without an error, and a change through the private name goes to the
published file. That lasts until the private name is removed or the node restarts;
either way, what was written to the private file is gone.

If the local store cannot give the private file its new number, the file can be
read and nothing else: every change through either name on this node answers
`EIO`. Each use tries again, and `node.status` lists the file under
`held.scratch_in_doubt` until it worked.

## Lifecycle and limits

- All scratch inode and dentry rows are purged when the mount starts.
- Scratch state is node-private and is not restored after a crash or remount.
  `fsync` in a scratch directory therefore does not outlive the mount: it only
  confirms the write on the running node. A node that stops while a publish has
  not run, or is in doubt and never runs, loses the file; if it ran, the file is
  in the shared directory.
- A crash before Publish cannot leave a shared-log orphan.
- Only regular files can be published.
- A scratch root, or anything below one, cannot carry an automatic snapshot
  policy (`user.constellation.snapshots`): snapshots of node-private content
  are meaningless. `setxattr` answers `EINVAL`, and so does marking as
  scratch a directory that carries a policy or has a policy root anywhere
  below it. The refusal's reason is in `node.status` →
  `snapsched.last_parse_error`, recorded against the expression
  `user.constellation.scratch=1` with a message starting "scratch refused".
- Scratch directory trees, symlinks, devices, and hard-link graphs cannot be
  promoted as a unit.

Scratch chunks that reached object storage but were never published are
unreferenced content-addressed objects and are reclaimed by normal bucket GC.

## References

- [Shared-cache workload](../../how-to-guides/operations/shared-cache-workload.md)
- [ADR-16](../../explanation/DECISIONS.md#adr-16-scratch-directories-are-explicit-and-node-private)
- [DESIGN.md: Scratch directories](../../explanation/DESIGN.md#scratch-directories)
