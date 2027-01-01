//! Conflict copies for refused replays (plan 30 §M3a/§M3b/§M4).
//!
//! Replaying stranded ops by rid, the takeover gate, the deposition
//! recovery and the drain's backoff and lease fallback all moved into the
//! authority core (`constellation_authority::core::replay`) in plan 30
//! M5. What the core cannot do — execute the several system ops that
//! materialize a refused op as a
//! `<parent>/.constellation-conflict/<name>@<node>-<ts>-<seq>` copy (an empty
//! file or directory, carrying the op's manifest when it had one) — it
//! asks the driver for (`Action::ConflictCopy`), and the driver runs it
//! here through the ordinary submit path (holder-local when this node
//! holds, forwarded otherwise), reporting `Event::ConflictCopyDone`.
//! Each step is a system-generated op with its own rid. An attempt may
//! follow an earlier one over a copy a user has used since: a file is
//! written only while it has no content, and otherwise the export takes
//! the next name ([`materialize_remote`]).
//! A copy is its source's owner's with the owner's permission bits only,
//! in a `0700` conflict directory owned by the directory it sits in
//! (`copy_op`, `conflict_dir_op`).

use crate::forward::ForwardState;
use crate::sync::SyncRequest;
use anyhow::Context as _;
use constellation_authority::{ClientReply, Policy};
use constellation_fs_core::cache::{ChunkState, DiskCache};
use constellation_fs_core::manifest::{decode_chunk_list, SparseChunks};
use constellation_fs_core::types::ROOT_INO;
use constellation_fs_core::{ChunkInfo, FileAttr, Ino, InodeKind, Manifest, INLINE_CHUNKS_MAX};
use constellation_meta::reintegrate::{conflict_dentry_name, CONFLICT_DIR};
use constellation_meta::{
    Meta, MetaStore, MutateOp, MutateOutcome, Refusal, ReplayDestination, Rid, StrandedOp,
};
use constellation_store_s3::ChunkStore;
use constellation_types::Code;
use futures::StreamExt as _;
use replicix_chunkfmt::ChunkHash;
use std::collections::{HashSet, VecDeque};
use std::sync::atomic::Ordering;

/// The longest file name (`vfs`'s name policy).
const NAME_MAX: usize = 255;

/// How many numbered names a copy, or a conflict directory, tries: what an
/// attempt walks stays bounded.
const SUFFIX_CAP: u32 = 64;

/// How many new names one attempt takes past those.
const FRESH_CAP: u32 = 4;

/// The longest suffix a copy's name takes: `~x` and an inode in hex.
const FALLBACK_SUFFIX_MAX: usize = 18;

/// [`MutateOp::SetXattr::mode`]: refuse a name that is there.
const XATTR_CREATE: u8 = 1;

/// Send `op` down the ordinary submit path (holder-local execution, or a
/// forward to the holder) and wait for the outcome. `None` if the sync
/// task is gone or the op ended in doubt.
async fn submit(
    sync_tx: &tokio::sync::mpsc::UnboundedSender<SyncRequest>,
    op: MutateOp,
    rid: Rid,
) -> Option<MutateOutcome> {
    let (reply, rx) = tokio::sync::oneshot::channel();
    sync_tx
        .send(SyncRequest::Submit {
            op,
            rid,
            policy: Policy::System,
            in_doubt: false,
            tag: constellation_meta::locks::LockTag::NONE,
            reply,
        })
        .ok()?;
    match rx.await.ok()? {
        ClientReply::Outcome(outcome) => Some(outcome),
        ClientReply::InDoubt => None,
    }
}

// --------------------------------------------------------- conflict copies

type Xattrs = Vec<(String, Vec<u8>)>;

/// A directory, a name in it, and the `(uid, gid, mode)` given there.
type Created = (Ino, String, (u32, u32, u32));

/// What a copy is. A symlink's copy is a symlink with the same target,
/// made in one step.
#[derive(Debug)]
enum CopyKind {
    Dir,
    File,
    Symlink(String),
}

/// What a refused op's conflict copy looks like: under which directory,
/// named what, of which kind, with which manifest, and whose:
/// `owner` is the source's `(uid, gid, mode)` (the op's, or the inode's),
/// `None` when it is unknown.
struct ConflictCopy {
    parent: Ino,
    name: String,
    kind: CopyKind,
    manifest: Option<(Vec<u8>, u64)>,
    owner: Option<(u32, u32, u32)>,
    /// Set with the content (a copy without content keeps its own time).
    mtime_ns: Option<i64>,
    xattrs: Xattrs,
}

fn xattrs_of(meta: &Meta, ino: Ino) -> anyhow::Result<Xattrs> {
    let mut all = Vec::new();
    for name in meta.list_xattrs(ino)? {
        let value = meta
            .get_xattr(ino, &name)?
            .with_context(|| format!("xattr {name} of {ino} went away while being exported"))?;
        all.push((name, value));
    }
    Ok(all)
}

/// The copy of the symlink `ino`.
fn symlink_of(meta: &Meta, ino: Ino) -> anyhow::Result<CopyKind> {
    let target = meta
        .readlink(ino)?
        .with_context(|| format!("symlink {ino} has no target"))?;
    Ok(CopyKind::Symlink(target))
}

/// The inode and kind of an op that may leave no copy although it is about a
/// file's content or name: a directory or special file (a regular file would
/// not be them), or an inode that is gone. For the log line.
fn uncopied(op: &MutateOp) -> Option<(Ino, &'static str)> {
    match op {
        MutateOp::Setattr { ino, .. } => Some((*ino, "setattr")),
        MutateOp::SetManifest { ino, .. } => Some((*ino, "set_manifest")),
        MutateOp::Link { ino, .. } => Some((*ino, "link")),
        MutateOp::Mknod { ino, .. } => Some((*ino, "mknod")),
        _ => None,
    }
}

/// Moves a refused entry that has no conflict copy from the queue to the kept changes, if its
/// program was told that it is done.
fn list_refused(
    meta: &Meta,
    node_id: u64,
    queue_seq: u64,
    refusal: &Refusal,
) -> anyhow::Result<()> {
    let queue = meta.pending_replays()?;
    let told = |q: &&StrandedOp| q.queue_seq == queue_seq && (q.acked || !q.foreign);
    if let Some(queued) = queue.iter().find(told) {
        let why = format!("refused: {}", refusal.reason);
        let reason = meta.not_carried_out_text(queued, &why)? + &queued.asked_elsewhere(node_id);
        let ts_unix = refusal.ts_unix;
        meta.set_replay_aside(queue_seq, Refusal { reason, ts_unix })?;
    }
    Ok(())
}

fn destination_of(copy: &ConflictCopy) -> ReplayDestination {
    ReplayDestination {
        parent: copy.parent,
        name: copy.name.clone(),
        owner: copy.owner,
    }
}

/// `op` made a file and is copied as `copy`: the file's queued writes are
/// copied to the same place, as the same owner's. Only `op` says what they are,
/// and its entry goes when its copy is done.
fn leave_place(meta: &Meta, op: &MutateOp, copy: &ConflictCopy) -> anyhow::Result<()> {
    let (MutateOp::Create { ino: made, .. }
    | MutateOp::Mknod { ino: made, .. }
    | MutateOp::Publish { ino: made, .. }) = op
    else {
        return Ok(());
    };
    // (There under another op: it says itself what its writes are of.)
    if meta.getattr(*made)?.is_some() {
        return Ok(());
    }
    for q in meta.pending_replays()? {
        let of_it = matches!(&q.op, MutateOp::SetManifest { ino, .. } if ino == made);
        if of_it && meta.replay_destination(q.queue_seq)?.is_none() {
            meta.set_replay_destination(q.queue_seq, &destination_of(copy))?;
        }
    }
    Ok(())
}

/// The name, directory and owner a create gave `ino` that is queued, or was
/// set aside (ADR-88).
fn queued_create(meta: &Meta, ino: Ino) -> anyhow::Result<Option<Created>> {
    let of = ino;
    let set_aside = meta.replays_set_aside()?.into_iter().map(|(_, op, _)| op);
    Ok(meta
        .pending_replays()?
        .into_iter()
        .map(|q| q.op)
        .chain(set_aside)
        .find_map(|op| match op {
            MutateOp::Create {
                ino,
                parent,
                name,
                mode,
                uid,
                gid,
            }
            | MutateOp::Mknod {
                ino,
                parent,
                name,
                mode,
                uid,
                gid,
                ..
            }
            | MutateOp::Publish {
                ino,
                parent,
                name,
                mode,
                uid,
                gid,
                ..
            } if ino == of => Some((parent, name, (uid, gid, mode))),
            MutateOp::Symlink {
                ino,
                parent,
                name,
                uid,
                gid,
                ..
            } if ino == of => Some((parent, name, (uid, gid, 0o600))),
            _ => None,
        }))
}

/// Only a user's own xattrs go to a copy: another namespace's can give
/// access or privilege (an ACL, a file capability), and the filesystem's own
/// are about the source.
fn carried(name: &str) -> bool {
    name.starts_with("user.") && !name.starts_with("user.constellation.")
}

/// The conflict copy for `op`, mirroring `reintegrate::materialize`'s
/// choices. `None` for ops that leave nothing worth copying (a rename, an
/// xattr edit, an atime batch): those are counted and logged only.
///
/// An `Err` is a read that failed: the copy it would have described may be
/// incomplete, so there is none yet and the entry stays queued.
fn conflict_copy(meta: &Meta, op: &MutateOp) -> anyhow::Result<Option<ConflictCopy>> {
    // `mtime_ns`: the op's own, over the local file's.
    let at_ino = |ino: Ino,
                  attr: Option<FileAttr>,
                  manifest: Option<(Vec<u8>, u64)>,
                  mtime_ns: Option<i64>|
     -> anyhow::Result<Option<ConflictCopy>> {
        let kind = match &attr {
            Some(a) if a.kind == InodeKind::Symlink => symlink_of(meta, ino)?,
            Some(a) if a.kind != InodeKind::File => return Ok(None),
            _ => CopyKind::File,
        };
        let manifest = match kind {
            CopyKind::Symlink(_) => None,
            _ => manifest,
        };
        let xattrs = match &attr {
            Some(_) => xattrs_of(meta, ino)?,
            None => Xattrs::new(),
        };
        let mtime_ns = mtime_ns.or(attr.as_ref().map(|a| a.mtime_ns));
        // Deleted: what the queued create of the inode says of it.
        if attr.is_none() {
            if let Some((parent, name, owner)) = queued_create(meta, ino)? {
                return Ok(Some(ConflictCopy {
                    parent,
                    name,
                    kind,
                    manifest,
                    mtime_ns,
                    owner: Some(owner),
                    xattrs,
                }));
            }
        }
        // No parent: unlinked since.
        let parent = meta.parent_of(ino)?.unwrap_or(ROOT_INO);
        let path = meta.path_of(ino)?;
        // (No name: the inode is gone, or unlinked. Its path is the root's.)
        let name = match path.rsplit('/').next() {
            Some(name) if !name.is_empty() => name.to_string(),
            _ => format!("ino-{ino}"),
        };
        Ok(Some(ConflictCopy {
            parent,
            name,
            kind,
            manifest,
            mtime_ns,
            owner: attr.map(|a| (a.uid, a.gid, a.mode)),
            xattrs,
        }))
    };
    let copy = match op {
        MutateOp::Mkdir {
            parent,
            name,
            mode,
            uid,
            gid,
            ..
        } => ConflictCopy {
            parent: *parent,
            name: name.clone(),
            kind: CopyKind::Dir,
            manifest: None,
            mtime_ns: None,
            xattrs: Xattrs::new(),
            owner: Some((*uid, *gid, *mode)),
        },
        MutateOp::Mknod { ino, kind, .. }
            if InodeKind::from_u8(*kind)
                .with_context(|| format!("unknown kind {kind} of inode {ino}"))?
                != InodeKind::File =>
        {
            return Ok(None);
        }
        MutateOp::Create {
            parent,
            name,
            mode,
            uid,
            gid,
            ..
        }
        | MutateOp::Mknod {
            parent,
            name,
            mode,
            uid,
            gid,
            ..
        } => ConflictCopy {
            parent: *parent,
            name: name.clone(),
            kind: CopyKind::File,
            manifest: None,
            mtime_ns: None,
            xattrs: Xattrs::new(),
            owner: Some((*uid, *gid, *mode)),
        },
        MutateOp::Symlink {
            parent,
            name,
            target,
            uid,
            gid,
            ..
        } => ConflictCopy {
            parent: *parent,
            name: name.clone(),
            kind: CopyKind::Symlink(target.clone()),
            manifest: None,
            mtime_ns: None,
            xattrs: Xattrs::new(),
            owner: Some((*uid, *gid, 0o600)),
        },
        MutateOp::Link { parent, name, ino } => {
            let attr = meta.getattr(*ino)?;
            let kind = match &attr {
                Some(a) if a.kind == InodeKind::Symlink => symlink_of(meta, *ino)?,
                Some(a) if a.kind != InodeKind::File => return Ok(None),
                _ => CopyKind::File,
            };
            ConflictCopy {
                parent: *parent,
                name: name.clone(),
                kind,
                manifest: None,
                mtime_ns: None,
                xattrs: Xattrs::new(),
                owner: attr.map(|a| (a.uid, a.gid, a.mode)),
            }
        }
        MutateOp::Publish {
            parent,
            name,
            manifest,
            size,
            mode,
            uid,
            gid,
            mtime_ns,
            xattrs,
            ..
        } => ConflictCopy {
            parent: *parent,
            name: name.clone(),
            kind: CopyKind::File,
            manifest: Some((manifest.clone(), *size)),
            owner: Some((*uid, *gid, *mode)),
            mtime_ns: Some(*mtime_ns),
            xattrs: xattrs.clone(),
        },
        MutateOp::SetManifest {
            ino,
            manifest,
            size,
            mtime_ns,
            ..
        } => {
            let attr = meta.getattr(*ino)?;
            match at_ino(*ino, attr, Some((manifest.clone(), *size)), *mtime_ns)? {
                Some(copy) => copy,
                None => return Ok(None),
            }
        }
        MutateOp::Setattr { ino, mtime_ns, .. } => {
            // One read: the size is the manifest's own.
            let Some((attr, manifest)) = meta.attr_and_manifest(*ino)? else {
                return Ok(None);
            };
            let manifest = manifest.map(|m| (m, attr.size));
            match at_ino(*ino, Some(attr), manifest, *mtime_ns)? {
                Some(copy) => copy,
                None => return Ok(None),
            }
        }
        MutateOp::Unlink { .. }
        | MutateOp::Rmdir { .. }
        | MutateOp::Rename { .. }
        | MutateOp::Exchange { .. }
        | MutateOp::SetXattr { .. }
        | MutateOp::RemoveXattr { .. }
        | MutateOp::AtimeBatch { .. }
        | MutateOp::Records { .. } => return Ok(None),
    };
    let parent = if meta.getattr(copy.parent)?.is_some() {
        copy.parent
    } else {
        ROOT_INO
    };
    Ok(Some(ConflictCopy { parent, ..copy }))
}

/// A file's whole path as one name (`/` escaped as `%2F`, `%` as `%25`),
/// for its conflict copy under a view's root; past 200 bytes only the
/// tail is kept (the copy adds `@<node>-<time>-<seq>`).
pub(crate) fn conflict_name_for_path(path: &str) -> String {
    let flat = path
        .trim_start_matches('/')
        .replace('%', "%25")
        .replace('/', "%2F");
    if flat.len() <= 200 {
        return flat;
    }
    let mut start = flat.len() - 200;
    while !flat.is_char_boundary(start) {
        start += 1;
    }
    flat[start..].to_string()
}

/// Plan 30 §M14 phase 2: a refused op issued under a cluster lock keeps
/// its copy under the deepest of `roots` (the mounted views' roots) above
/// its file, named after the file's path below that root
/// ([`conflict_name_for_path`]), as a refused commit's copy is
/// (`View::keep_refused_commit`): not beside the file, whose directory
/// means something to the application the lock serves (beside
/// `.git/refs/heads/master.lock` a copy is a ref with a bad name, and
/// `git fsck` fails). No mounted view above it (or no `roots`): beside
/// the file, as for any refused replay.
fn under_view_root(meta: &Meta, copy: ConflictCopy, roots: &[Ino]) -> anyhow::Result<ConflictCopy> {
    let path = |ino: Ino| -> anyhow::Result<String> {
        if ino == ROOT_INO {
            return Ok(String::new());
        }
        Ok(meta.path_of(ino)?.trim_end_matches('/').to_string())
    };
    let dir = path(copy.parent)?;
    let mut root: Option<(Ino, String)> = None;
    for &r in roots {
        let rp = path(r)?;
        // A view's root that is gone has the filesystem root's path, and would
        // take every copy that no other view covers.
        if rp.is_empty() && r != ROOT_INO {
            continue;
        }
        if (dir == rp || dir.starts_with(&format!("{rp}/")))
            && root.as_ref().is_none_or(|(_, best)| rp.len() >= best.len())
        {
            root = Some((r, rp));
        }
    }
    let Some((root, rp)) = root else {
        return Ok(copy);
    };
    let below = format!("{}/{}", &dir[rp.len()..], copy.name);
    Ok(ConflictCopy {
        parent: root,
        name: conflict_name_for_path(&below),
        ..copy
    })
}

/// The owner and mode a copy is created with ([`copy_op`]).
fn copy_attrs(copy: &ConflictCopy) -> (u32, u32, u32) {
    let unknown = match copy.kind {
        CopyKind::Dir => 0o700,
        _ => 0o600,
    };
    let (uid, gid, mode) = copy.owner.unwrap_or((0, 0, unknown));
    (uid, gid, mode & 0o700)
}

/// The op that creates `copy` under `dir` as `dest` (its manifest, if
/// any, is a second step). The copy belongs to the source's owner and
/// keeps only its owner's permission bits (`mode & 0o700`): it holds the
/// source's content, but no longer sits under the source's ancestors,
/// which may have been all that kept other users out. An unknown owner
/// gives `root`, `0600` (`0700` for a directory).
fn copy_op(
    meta: &Meta,
    copy: &ConflictCopy,
    dir: Ino,
    dest: &str,
) -> anyhow::Result<(Ino, MutateOp)> {
    let ino = meta.allocate_ino(dir)?;
    let (uid, gid, perm) = copy_attrs(copy);
    let name = dest.to_string();
    let op = match &copy.kind {
        CopyKind::Dir => MutateOp::Mkdir {
            parent: dir,
            name,
            ino,
            mode: perm,
            uid,
            gid,
        },
        CopyKind::File => MutateOp::Create {
            parent: dir,
            name,
            ino,
            mode: perm,
            uid,
            gid,
        },
        CopyKind::Symlink(target) => MutateOp::Symlink {
            parent: dir,
            name,
            ino,
            target: target.clone(),
            uid,
            gid,
        },
    };
    Ok((ino, op))
}

/// The conflict directory under `parent`: `0700`, owned by `parent`'s
/// owner (the volume's owner for a subtree view's root; `root` for the
/// filesystem root), so a copy is reachable by whoever owns the place
/// it was put in and by nobody else.
fn conflict_dir_op(meta: &Meta, parent: Ino, name: &str) -> anyhow::Result<MutateOp> {
    let (uid, gid) = meta
        .getattr(parent)?
        .map(|a| (a.uid, a.gid))
        .unwrap_or((0, 0));
    Ok(MutateOp::Mkdir {
        parent,
        name: name.to_string(),
        ino: meta.allocate_ino(parent)?,
        mode: 0o700,
        uid,
        gid,
    })
}

/// Whether `a` is a conflict directory as `conflict_dir_op` makes it under a
/// directory of `owner`'s: another user's would give them the copies.
fn is_conflict_dir(a: &FileAttr, owner: u32) -> bool {
    a.kind == InodeKind::Dir && a.uid == owner && a.mode & 0o777 == 0o700
}

fn owner_of(meta: &Meta, dir: Ino) -> anyhow::Result<u32> {
    Ok(meta.getattr(dir)?.map_or(0, |a| a.uid))
}

/// The conflict directory's name under `parent`: the first of `CONFLICT_DIR`,
/// `CONFLICT_DIR~1`, ... that is free or ours ([`is_conflict_dir`]). All
/// taken: one of ours made with an inode in its name, or a new such name.
fn conflict_dir_name(meta: &Meta, parent: Ino) -> anyhow::Result<String> {
    let owner = owner_of(meta, parent)?;
    for n in 0..=SUFFIX_CAP {
        let name = suffixed(CONFLICT_DIR, n);
        match meta.lookup(parent, &name)? {
            Some(a) if !is_conflict_dir(&a, owner) => {}
            _ => return Ok(name),
        }
    }
    let fallback = format!("{CONFLICT_DIR}~x");
    for entry in meta.readdir(parent)? {
        if entry.name.starts_with(&fallback)
            && meta
                .lookup(parent, &entry.name)?
                .is_some_and(|a| is_conflict_dir(&a, owner))
        {
            return Ok(entry.name);
        }
    }
    Ok(format!("{fallback}{:x}", meta.allocate_ino(parent)?))
}

fn suffixed(base: &str, n: u32) -> String {
    match n {
        0 => base.to_string(),
        n => format!("{base}~{n}"),
    }
}

/// Ends the name of a copy that has zeros where content is gone.
const INCOMPLETE: &str = ".incomplete";

/// A copy's name before any suffix, `name` cut short so that the longest
/// suffix still fits in `NAME_MAX`.
fn copy_base_name(
    name: &str,
    node_id: u64,
    ts_unix: i64,
    rid_seq: u64,
    incomplete: bool,
) -> String {
    let ending = if incomplete { INCOMPLETE } else { "" };
    let made = |name: &str| conflict_dentry_name(name, node_id, ts_unix, rid_seq) + ending;
    let added = made("").len() + FALLBACK_SUFFIX_MAX;
    let mut keep = name.len().min(NAME_MAX.saturating_sub(added));
    while !name.is_char_boundary(keep) {
        keep -= 1;
    }
    made(&name[..keep])
}

fn lookup_ino(meta: &Meta, parent: Ino, name: &str) -> anyhow::Result<Option<Ino>> {
    Ok(meta.lookup(parent, name)?.map(|a| a.ino))
}

/// The time the refusal of the queued row `queue_seq` was recorded, which
/// names its copy: the same on every attempt, across restarts ([`Refusal`]).
/// A row without one is given `refusal`. An error when there is no such row
/// of `rid`.
fn refused_at(meta: &Meta, queue_seq: u64, rid: Rid, refusal: &Refusal) -> anyhow::Result<i64> {
    let row = meta
        .pending_replays()?
        .into_iter()
        .find(|q| q.queue_seq == queue_seq && q.rid == rid)
        .with_context(|| format!("no queued row {queue_seq} of {rid:?}"))?;
    if let Some(recorded) = row.refused {
        return Ok(recorded.ts_unix);
    }
    meta.mark_replay_refused(queue_seq, refusal.clone(), false)?;
    Ok(refusal.ts_unix)
}

/// What an existing entry at one of a copy's names means for the export.
enum Found<'a> {
    /// It holds the export: nothing to do.
    Done,
    /// A file nothing was written into yet: this content goes there.
    Unwritten(&'a [u8], u64),
    /// Something else is there (a user's edit): left alone.
    Taken,
}

/// `made`: this attempt created the entry. One found there is taken for an
/// earlier attempt's only if it is as `copy_op` makes it, with no second
/// name: nothing, content or xattr, is put on another user's file.
fn inspect<'a>(
    meta: &Meta,
    copy: &'a ConflictCopy,
    ino: Ino,
    made: bool,
) -> anyhow::Result<Found<'a>> {
    let Some(attr) = meta.getattr(ino)? else {
        anyhow::bail!("conflict copy inode {ino} is gone");
    };
    let kind = match &copy.kind {
        CopyKind::Dir => InodeKind::Dir,
        CopyKind::File => InodeKind::File,
        CopyKind::Symlink(_) => InodeKind::Symlink,
    };
    if attr.kind != kind {
        return Ok(Found::Taken);
    }
    let (uid, gid, mode) = copy_attrs(copy);
    let owned = (attr.uid, attr.gid) == (uid, gid);
    let ours = || made || (owned && attr.nlink == 1 && attr.mode & 0o7777 == mode);
    if let CopyKind::Symlink(target) = &copy.kind {
        // Its mode says nothing.
        return Ok(match meta.readlink(ino)? {
            Some(current) if current == *target && (made || owned && attr.nlink == 1) => {
                Found::Done
            }
            _ => Found::Taken,
        });
    }
    let Some((manifest, size)) = &copy.manifest else {
        // A directory has links of its own.
        let dir = matches!(copy.kind, CopyKind::Dir) && owned && attr.mode & 0o777 == mode;
        return Ok(if dir || ours() {
            Found::Done
        } else {
            Found::Taken
        });
    };
    Ok(match meta.manifest(ino)? {
        Some(current) if current == *manifest => Found::Done,
        None if attr.size == 0 && ours() => Found::Unwritten(manifest, *size),
        _ => Found::Taken,
    })
}

/// Whether the holder's refusal to set an xattr is final: retrying would
/// keep the content waiting for it.
fn xattr_cannot_be_set(code: Code) -> bool {
    matches!(
        code,
        Code::NotSupported
            | Code::Invalid
            | Code::Range
            | Code::TooBig
            | Code::FileTooBig
            | Code::NameTooLong
            | Code::NoSpace
            | Code::Perm
            | Code::Access
    )
}

/// Make `op`'s conflict copy. `Ok(true)`: the export exists (or there was
/// nothing to export). An attempt may repeat an earlier one that got any
/// distance (the replay entry is forgotten only after `Ok(true)`), and the
/// user may have used the copy since: nothing here replaces what a file
/// holds. The names tried are `dest`, `dest~1`, `dest~2`, ...: an attempt
/// stops at the first that holds the export or can take it, so only a
/// copy changed, renamed or removed in between leads to another file.
///
/// Two steps, not one `Publish`: only a `SetManifest`'s forward names the
/// chunks still pending on this node (`forwarded_pending_chunks`), which the
/// holder waits for. A name is no proof of what is under it (a node restored
/// from an older state may reuse it), so an entry's content is compared.
///
/// A content step accepted here and lost with its holder's tenure is
/// replayed by rid; refused over a file written since, the replay is
/// exported in its turn (`conflict_copy` of a `SetManifest`), so the entry
/// need not be kept until the row ships.
///
/// The entry is the queued row `queue_seq`, of `rid`.
///
/// `Ok(false)` and `Err` keep the entry for a later attempt: a read that
/// failed never stands for "there is nothing there". `Err`s are counted
/// ([`ForwardState::copy_errors`]) and logged here.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn materialize_remote(
    meta: &Meta,
    sync_tx: &tokio::sync::mpsc::UnboundedSender<SyncRequest>,
    forward: &ForwardState,
    node_id: u64,
    queue_seq: u64,
    rid: Rid,
    op: &MutateOp,
    refusal: &Refusal,
    roots: &[Ino],
) -> anyhow::Result<bool> {
    export(
        meta, sync_tx, forward, node_id, queue_seq, rid, op, refusal, roots,
    )
    .await
    .inspect_err(|error| {
        forward.copy_errors.fetch_add(1, Ordering::Relaxed);
        tracing::warn!(
            error = %format!("{error:#}"),
            ?rid,
            "conflict copy failed; its entry is kept and retried"
        );
    })
}

/// Settle what the copy of a write that `repair drop-held` dropped holds:
/// every chunk it wrote except those that are nowhere, looked for once more. Those
/// read as zeros. Returns the op to copy, `op` itself for any other entry.
///
/// Once per entry, before the copy's first step. Where a chunk or the
/// chunk list cannot be looked for now, the entry waits.
pub(crate) async fn settle_dropped(
    meta: &Meta,
    cache: &DiskCache,
    store: &ChunkStore,
    queue_seq: u64,
    op: MutateOp,
) -> anyhow::Result<MutateOp> {
    let Some(given_up) = meta.replay_given_up(queue_seq)? else {
        return Ok(op);
    };
    let (MutateOp::SetManifest { ino, .. } | MutateOp::Publish { ino, .. }) = &op else {
        anyhow::bail!("the dropped write at {queue_seq} has no content");
    };
    let (found, gone) = look_for_chunks(cache, store, &given_up.lost).await?;
    let left = content_left(cache, store, &given_up.manifest, &gone).await?;
    // The drop took these out of the pending uploads, here or on another node.
    for hash in &found {
        if meta.pending_upload_claims(hash, *ino)? > 0 {
            continue;
        }
        if cache.get_verified(hash)?.is_none() {
            let bytes = store.get_chunk(hash).await?;
            cache.insert(hash, &bytes, ChunkState::Dirty)?;
        }
        meta.add_pending_upload(hash, *ino)?;
    }
    let (settled, list) = Manifest::from_sparse_chunks(
        left.chunk_size,
        left.file_len,
        left.chunks,
        INLINE_CHUNKS_MAX,
        |list| store.hash(list),
    );
    if let Some(list) = list {
        let hash = store.hash(&list);
        cache.insert(&hash, &list, ChunkState::Dirty)?;
        meta.add_pending_upload(&hash, *ino)?;
    }
    meta.settle_given_up(queue_seq, settled.encode(), left.zeros)?
        .with_context(|| format!("no queued row {queue_seq}"))
}

/// What there is of the content of a dropped write.
pub(crate) struct ContentLeft {
    chunk_size: u32,
    file_len: u64,
    chunks: SparseChunks,
    /// `(offset, length)` of the content that is gone.
    pub(crate) zeros: Vec<(u64, u64)>,
}

/// How many chunks are looked for in S3 at once.
const LOOKS_AT_ONCE: usize = 32;

/// Look for each of `lost` in the cache and in S3: those that are there after all,
/// and those that are gone. An error where that cannot be told now.
pub(crate) async fn look_for_chunks(
    cache: &DiskCache,
    store: &ChunkStore,
    lost: impl IntoIterator<Item = &ChunkHash>,
) -> anyhow::Result<(Vec<ChunkHash>, HashSet<ChunkHash>)> {
    let looks = lost.into_iter().copied().map(|hash| async move {
        let there = cache.get_verified(&hash)?.is_some() || store.has_chunk(&hash).await?;
        anyhow::Ok((hash, there))
    });
    let mut looks = futures::stream::iter(looks).buffered(LOOKS_AT_ONCE);
    let (mut found, mut gone) = (Vec::new(), HashSet::new());
    while let Some(look) = looks.next().await {
        let (hash, there) = look?;
        if there {
            found.push(hash);
        } else {
            gone.insert(hash);
        }
    }
    Ok((found, gone))
}

/// What `manifest` has without the chunks in `gone`. An error if its chunk list
/// cannot be read now.
pub(crate) async fn content_left(
    cache: &DiskCache,
    store: &ChunkStore,
    manifest: &[u8],
    gone: &HashSet<ChunkHash>,
) -> anyhow::Result<ContentLeft> {
    let manifest = Manifest::decode(manifest)?;
    let (file_len, chunk_size) = (manifest.file_len, manifest.layout.chunk_size);
    let mut chunks = match manifest.chunks {
        ChunkInfo::Inline(chunks) => chunks,
        // Nothing says which chunk is where.
        ChunkInfo::Spilled(list) if gone.contains(&list) => {
            return Ok(ContentLeft {
                chunk_size,
                file_len,
                chunks: SparseChunks::new(),
                zeros: vec![(0, file_len)],
            });
        }
        ChunkInfo::Spilled(list) => {
            let bytes = match cache.get_verified(&list)? {
                Some(bytes) => bytes,
                None => store.get_chunk(&list).await?,
            };
            decode_chunk_list(&bytes)?
        }
    };
    let mut zeros: Vec<(u64, u64)> = Vec::new();
    for (index, _) in chunks.iter().filter(|(_, hash)| gone.contains(hash)) {
        let offset = index * u64::from(chunk_size);
        let len = u64::from(chunk_size).min(file_len.saturating_sub(offset));
        match zeros.last_mut() {
            Some((start, before)) if *start + *before == offset => *before += len,
            _ => zeros.push((offset, len)),
        }
    }
    chunks.retain(|_, hash| !gone.contains(hash));
    Ok(ContentLeft {
        chunk_size,
        file_len,
        chunks,
        zeros,
    })
}

/// Where the copy of the content write `rid` of `ino` goes if it is dropped at
/// `at_unix`, as things are now. (As [`export`] chooses it for an op without a
/// lock, which a dropped write is.)
pub(crate) fn copy_path(
    meta: &Meta,
    node_id: u64,
    ino: Ino,
    rid: Rid,
    at_unix: i64,
    incomplete: bool,
) -> anyhow::Result<String> {
    let op = MutateOp::SetManifest {
        ino,
        base_manifest: None,
        manifest: Vec::new(),
        size: 0,
        mtime_ns: None,
        ctime_ns: None,
    };
    let copy = conflict_copy(meta, &op)?
        .with_context(|| format!("inode {ino} is no file, so there is no copy of it"))?;
    let dir_name = conflict_dir_name(meta, copy.parent)?;
    let dir = lookup_ino(meta, copy.parent, &dir_name)?;
    let base = copy_base_name(&copy.name, node_id, at_unix, rid.seq, incomplete);
    let mut name = base.clone();
    for n in 1..=SUFFIX_CAP {
        let taken = match dir {
            Some(dir) => lookup_ino(meta, dir, &name)?.is_some(),
            None => false,
        };
        if !taken {
            break;
        }
        name = suffixed(&base, n);
    }
    let parent = meta.path_of(copy.parent)?;
    Ok(format!(
        "{}/{dir_name}/{name}",
        parent.trim_end_matches('/')
    ))
}

/// [`materialize_remote`] as the driver reports it: only a finished export
/// lets the entry go.
#[allow(clippy::too_many_arguments)] // `materialize_remote`'s
pub(crate) async fn attempt_conflict_copy(
    meta: &Meta,
    sync_tx: &tokio::sync::mpsc::UnboundedSender<SyncRequest>,
    forward: &ForwardState,
    node_id: u64,
    queue_seq: u64,
    rid: Rid,
    op: &MutateOp,
    refusal: &Refusal,
    roots: &[Ino],
) -> bool {
    // An error is logged and counted there.
    matches!(
        materialize_remote(meta, sync_tx, forward, node_id, queue_seq, rid, op, refusal, roots)
            .await,
        Ok(true)
    )
}

#[allow(clippy::too_many_arguments)] // `materialize_remote`'s
async fn export(
    meta: &Meta,
    sync_tx: &tokio::sync::mpsc::UnboundedSender<SyncRequest>,
    forward: &ForwardState,
    node_id: u64,
    queue_seq: u64,
    rid: Rid,
    op: &MutateOp,
    refusal: &Refusal,
    roots: &[Ino],
) -> anyhow::Result<bool> {
    let Some(mut copy) = conflict_copy(meta, op)? else {
        if let Some((ino, op)) = uncopied(op) {
            tracing::warn!(
                ino,
                op,
                ?rid,
                "no conflict copy: not a file or a symlink, or gone"
            );
            // (Of a directory or a special file that is still there: listed instead.)
            if meta.getattr(ino)?.is_some() {
                list_refused(meta, node_id, queue_seq, refusal)?;
            }
        }
        return Ok(true);
    };
    let ts_unix = refused_at(meta, queue_seq, rid, refusal)?;
    let (kept, dropped): (Xattrs, Xattrs) = copy.xattrs.drain(..).partition(|(n, _)| carried(n));
    copy.xattrs = kept;
    if !dropped.is_empty() {
        let names: Vec<&str> = dropped.iter().map(|(n, _)| n.as_str()).collect();
        tracing::warn!(?rid, ?names, "xattrs left off a conflict copy");
    }
    // Chosen by the first attempt, before its first step; none kept: chosen
    // now.
    let copy = match meta.replay_destination(queue_seq)? {
        Some(ReplayDestination {
            parent,
            name,
            owner,
        }) => {
            let parent = if meta.getattr(parent)?.is_some() {
                parent
            } else {
                ROOT_INO
            };
            ConflictCopy {
                parent,
                name,
                owner: owner.or(copy.owner),
                ..copy
            }
        }
        None => {
            let copy = under_view_root(meta, copy, roots)?;
            if !meta.set_replay_destination(queue_seq, &destination_of(&copy))? {
                return Ok(false);
            }
            copy
        }
    };
    leave_place(meta, op, &copy)?;
    // Each step is a system-generated op with its own rid: an entry that
    // already exists (an earlier interrupted attempt, or another node's
    // conflict directory) is inspected like any other.
    let send = |op: MutateOp| submit(sync_tx, op, forward.next_system_rid(node_id));
    // The caller logs (with backoff) when a copy keeps failing.
    let not_yet = |outcome: Option<MutateOutcome>| {
        tracing::debug!(?outcome, "conflict copy step not accepted yet");
        Ok(false)
    };
    // `Ok(true)`: this step made the entry; `Ok(false)`: the holder had one.
    let create = |op: MutateOp| async move {
        match send(op).await {
            Some(MutateOutcome::Accepted { .. }) => Ok(true),
            Some(MutateOutcome::Exists { .. }) | Some(MutateOutcome::Errno(Code::Exists)) => {
                Ok(false)
            }
            other => Err(other),
        }
    };
    let dir_name = conflict_dir_name(meta, copy.parent)?;
    let owner = owner_of(meta, copy.parent)?;
    if lookup_ino(meta, copy.parent, &dir_name)?.is_none() {
        if let Err(outcome) = create(conflict_dir_op(meta, copy.parent, &dir_name)?).await {
            return not_yet(outcome);
        }
    }
    // Checked again: the name may have gone to something else meanwhile.
    let Some(dir) = meta
        .lookup(copy.parent, &dir_name)?
        .filter(|a| is_conflict_dir(a, owner))
    else {
        return Ok(false);
    };
    let dir = dir.ino;
    let incomplete = meta.replay_is_incomplete(queue_seq)?;
    let base = copy_base_name(&copy.name, node_id, ts_unix, rid.seq, incomplete);
    // `base`, `base~1`, ... `base~SUFFIX_CAP`; then the names of that kind an
    // earlier attempt made, then new ones no one else can have taken.
    let fallback = format!("{base}~x");
    let mut names: VecDeque<String> = (0..=SUFFIX_CAP).map(|n| suffixed(&base, n)).collect();
    let mut listed = false;
    let mut fresh = 0;
    let (dest, made_ino) = loop {
        let dest = match names.pop_front() {
            Some(name) => name,
            None if !listed => {
                listed = true;
                let entries = meta.readdir(dir)?.into_iter().map(|e| e.name);
                names = entries.filter(|n| n.starts_with(&fallback)).collect();
                continue;
            }
            None if fresh == FRESH_CAP => return Ok(false),
            None => {
                fresh += 1;
                format!("{fallback}{:x}", meta.allocate_ino(dir)?)
            }
        };
        // Not found here says nothing of a lagging replica: only the
        // holder's answer makes the entry this attempt's.
        let mut made = None;
        if lookup_ino(meta, dir, &dest)?.is_none() {
            let (new, op) = copy_op(meta, &copy, dir, &dest)?;
            match create(op).await {
                Ok(accepted) => made = accepted.then_some(new),
                Err(outcome) => return not_yet(outcome),
            }
        }
        let Some(ino) = lookup_ino(meta, dir, &dest)? else {
            return Ok(false);
        };
        // The name may hold another inode by now.
        let made = made == Some(ino);
        // The source's xattrs go on before its content: an entry that
        // holds the content has had them.
        let found = inspect(meta, &copy, ino, made)?;
        let wants_xattrs = match found {
            Found::Done => copy.manifest.is_none(),
            Found::Unwritten(..) => true,
            Found::Taken => false,
        };
        if wants_xattrs {
            for (name, value) in &copy.xattrs {
                // One already there is an earlier attempt's, or the user's.
                if meta.get_xattr(ino, name)?.is_some() {
                    continue;
                }
                let set = MutateOp::SetXattr {
                    ino,
                    name: name.clone(),
                    value: value.clone(),
                    mode: XATTR_CREATE,
                };
                match send(set).await {
                    Some(MutateOutcome::Accepted { .. })
                    | Some(MutateOutcome::Exists { .. })
                    | Some(MutateOutcome::Errno(Code::Exists)) => {}
                    Some(MutateOutcome::Errno(code)) if xattr_cannot_be_set(code) => {
                        tracing::warn!(
                            copy = %dest,
                            xattr = %name,
                            code = code.name(),
                            "xattr left off a conflict copy"
                        );
                    }
                    outcome => return not_yet(outcome),
                }
            }
        }
        match found {
            Found::Done => break (dest, ino),
            Found::Taken => {}
            Found::Unwritten(manifest, size) => {
                // The empty base is no file's manifest: the holder takes
                // this over a file that has none and no size (or has
                // exactly this content) and over no other, here and when the step's own record is
                // replayed.
                let set = MutateOp::SetManifest {
                    ino,
                    base_manifest: Some(Vec::new()),
                    manifest: manifest.to_vec(),
                    size,
                    mtime_ns: copy.mtime_ns,
                    ctime_ns: None,
                };
                // Done on `Accepted`, or once the export is seen there; no
                // refusal says it is.
                match send(set).await {
                    Some(MutateOutcome::Accepted { .. }) => break (dest, ino),
                    Some(MutateOutcome::Conflict { manifest: current }) => {
                        if current.as_deref() == Some(manifest) {
                            break (dest, ino);
                        }
                    }
                    outcome => {
                        if matches!(inspect(meta, &copy, ino, made)?, Found::Done) {
                            break (dest, ino);
                        }
                        return not_yet(outcome);
                    }
                }
            }
        }
    };
    meta.note_copy_made(queue_seq, made_ino)?;
    let path = match meta.path_of(dir) {
        Ok(dir) => format!("{}/{dest}", dir.trim_end_matches('/')),
        // (Only its name is less: the copy is there.)
        Err(_) => format!("{dir_name}/{dest}"),
    };
    tracing::error!(
        %path,
        reason = %refusal.reason,
        "stranded op materialized as a conflict copy"
    );
    forward.note_copy(path);
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use constellation_meta::execute_mutate;
    use std::sync::Arc;

    fn create_op(name: &str, ino: Ino) -> MutateOp {
        MutateOp::Create {
            parent: ROOT_INO,
            name: name.into(),
            ino,
            mode: 0o644,
            uid: 0,
            gid: 0,
        }
    }

    /// The refused op's content is what the copy keeps: where the replica
    /// cannot be read for it, there is no copy yet (the entry stays queued).
    /// Fails before: an unreadable manifest gave a copy without content, and
    /// the entry was closed.
    #[test]
    fn a_conflict_copy_is_not_made_from_what_cannot_be_read() {
        let meta = Meta::open_in_memory().unwrap();
        let f = meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
        meta.set_manifest(f, b"M", 5).unwrap();
        let chmod = MutateOp::Setattr {
            ino: f,
            mode: Some(0o600),
            uid: None,
            gid: None,
            size: None,
            atime_ns: None,
            mtime_ns: None,
        };
        let whole = conflict_copy(&meta, &chmod).unwrap();
        assert!(whole.is_some_and(|c| c.manifest.is_some()));
        for read in ["getattr", "manifest"] {
            constellation_meta::fail_reads_on_this_thread_for_tests(read, 0, 1);
            assert!(conflict_copy(&meta, &chmod).is_err(), "{read}");
            assert_eq!(constellation_meta::armed_read_faults_for_tests(read), 0);
        }
    }

    /// The refused op's file is gone: its copy is still made, under the root
    /// with a name of its own. A view's root that is gone takes no copy.
    #[test]
    fn a_copy_does_not_need_what_is_legitimately_gone() {
        let meta = Meta::open_in_memory().unwrap();
        let gone = meta.create(ROOT_INO, "gone", 0o644, 0, 0).unwrap().ino;
        meta.unlink(ROOT_INO, "gone").unwrap();
        meta.reap_orphan(gone).unwrap();
        let commit = MutateOp::SetManifest {
            ino: gone,
            base_manifest: None,
            manifest: b"M".to_vec(),
            size: 5,
            mtime_ns: None,
            ctime_ns: None,
        };
        let copy = conflict_copy(&meta, &commit).unwrap().unwrap();
        assert_eq!((copy.parent, copy.name), (ROOT_INO, format!("ino-{gone}")));
        assert!(copy.manifest.is_some());

        let view = meta.mkdir(ROOT_INO, "view", 0o755, 0, 0).unwrap().ino;
        let old = meta.mkdir(ROOT_INO, "old", 0o755, 0, 0).unwrap().ino;
        meta.rmdir(ROOT_INO, "old").unwrap();
        let under = |parent, roots: &[Ino]| {
            let copy = conflict_copy(&meta, &create_op_in(parent, "f")).unwrap();
            let copy = under_view_root(&meta, copy.unwrap(), roots).unwrap();
            (copy.parent, copy.name)
        };
        assert_eq!(under(view, &[old, view]), (view, "f".to_string()));
        let other = meta.mkdir(ROOT_INO, "other", 0o755, 0, 0).unwrap().ino;
        assert_eq!(under(other, &[old, view]), (other, "f".to_string()));
        let flat = (ROOT_INO, "other%2Ff".to_string());
        assert_eq!(under(other, &[old, ROOT_INO]), flat, "the real root's view");
    }

    fn create_op_in(parent: Ino, name: &str) -> MutateOp {
        MutateOp::Create {
            parent,
            name: name.into(),
            ino: (5 << 40) | 9,
            mode: 0o644,
            uid: 0,
            gid: 0,
        }
    }

    /// A refused replay's conflict copy is made through the submit path
    /// (here: a stand-in sync task executing every step locally, as the
    /// core does for a holder), lands under `.constellation-conflict/`
    /// with the deterministic name, and is idempotent: a second attempt
    /// finds every step done.
    #[tokio::test]
    async fn a_refused_op_is_materialized_as_a_conflict_copy() {
        let meta = Arc::new(Meta::open_in_memory().unwrap());
        meta.set_node_prefix(2).unwrap();
        let forward = ForwardState::new(1);
        let (sync_tx, mut sync_rx) = tokio::sync::mpsc::unbounded_channel();
        {
            let meta = meta.clone();
            tokio::spawn(async move {
                while let Some(req) = sync_rx.recv().await {
                    if let SyncRequest::Submit { op, rid, reply, .. } = req {
                        let outcome = match execute_mutate(&meta, &op, Some(rid)) {
                            Ok(records) => MutateOutcome::Accepted { epoch: 1, records },
                            Err(e) => constellation_authority::refused_outcome(&e),
                        };
                        let _ = reply.send(ClientReply::Outcome(outcome));
                    }
                }
            });
        }
        // The name the stranded create wanted went to someone else.
        meta.create(ROOT_INO, "taken", 0o644, 0, 0).unwrap();
        let refusal = Refusal {
            reason: "the name now exists".into(),
            ts_unix: 7,
        };
        let op = create_op("taken", (5 << 40) | 1);
        queue_refused(&meta, forward_rid(), &op, &refusal);
        assert!(materialize_remote(
            &meta,
            &sync_tx,
            &forward,
            2,
            seq_of(&meta, forward_rid()),
            forward_rid(),
            &op,
            &refusal,
            &[]
        )
        .await
        .unwrap());
        let dir = meta
            .lookup(ROOT_INO, CONFLICT_DIR)
            .unwrap()
            .expect("conflict directory");
        let copies = meta.readdir(dir.ino).unwrap();
        assert_eq!(copies.len(), 1, "{copies:?}");
        assert_eq!(
            copies[0].name,
            conflict_dentry_name("taken", 2, 7, forward_rid().seq)
        );
        assert!(
            materialize_remote(
                &meta,
                &sync_tx,
                &forward,
                2,
                seq_of(&meta, forward_rid()),
                forward_rid(),
                &op,
                &refusal,
                &[]
            )
            .await
            .unwrap(),
            "idempotent"
        );
        assert_eq!(meta.readdir(dir.ino).unwrap().len(), 1);
        // Another mode for a directory: no copy is made, and it is listed.
        let docs = meta.mkdir(ROOT_INO, "docs", 0o755, 0, 0).unwrap().ino;
        let mode = MutateOp::Setattr {
            ino: docs,
            mode: Some(0o700),
            uid: None,
            gid: None,
            size: None,
            atime_ns: None,
            mtime_ns: None,
        };
        let rid = Rid {
            seq: forward_rid().seq + 1,
            ..forward_rid()
        };
        queue_refused(&meta, rid, &mode, &refusal);
        let at = seq_of(&meta, rid);
        assert!(
            materialize_remote(&meta, &sync_tx, &forward, 2, at, rid, &mode, &refusal, &[])
                .await
                .unwrap()
        );
        let listed = meta.replays_set_aside().unwrap();
        assert_eq!(listed.len(), 1, "{listed:?}");
        assert_eq!(listed[0].0, rid);
        let says = &listed[0].2.reason;
        assert!(says.contains("refused: the name now exists"), "{says}");
        assert!(says.contains("/docs"), "{says}");
        let elsewhere = format!("ran on node {}", rid.node);
        assert_eq!(says.contains(&elsewhere), rid.node != 2, "{says}");
        // An op with nothing to copy (a rename) is done at once.
        let rename = MutateOp::Rename {
            parent: ROOT_INO,
            name: "a".into(),
            new_parent: ROOT_INO,
            new_name: "b".into(),
            noreplace: false,
        };
        assert!(materialize_remote(
            &meta,
            &sync_tx,
            &forward,
            2,
            seq_of(&meta, forward_rid()),
            forward_rid(),
            &rename,
            &refusal,
            &[]
        )
        .await
        .unwrap());
    }

    /// A copy that cannot be written (the holder answers every step with an
    /// I/O error, or not at all) is not made: the core is told so, and the
    /// entry stays queued with the change and its refusal.
    #[tokio::test]
    async fn a_conflict_copy_that_cannot_be_written_leaves_the_entry() {
        // (A failed disk, a full one, no answer in time as with S3 away, none at all.)
        let failed = |code| Some(ClientReply::Outcome(MutateOutcome::Errno(code)));
        for answer in [
            failed(Code::Io),
            failed(Code::NoSpace),
            Some(ClientReply::InDoubt),
            None,
        ] {
            let answered = format!("{answer:?}");
            let meta = Meta::open_in_memory().unwrap();
            meta.set_node_prefix(2).unwrap();
            let forward = ForwardState::new(1);
            let (sync_tx, mut sync_rx) = tokio::sync::mpsc::unbounded_channel();
            tokio::spawn(async move {
                while let Some(req) = sync_rx.recv().await {
                    if let SyncRequest::Submit { reply, .. } = req {
                        if let Some(answer) = &answer {
                            let _ = reply.send(answer.clone());
                        }
                    }
                }
            });
            let refusal = Refusal {
                reason: "the name now exists".into(),
                ts_unix: 7,
            };
            let op = create_op("taken", (5 << 40) | 1);
            queue_refused(&meta, forward_rid(), &op, &refusal);
            let seq = seq_of(&meta, forward_rid());

            let made = attempt_conflict_copy(
                &meta,
                &sync_tx,
                &forward,
                2,
                seq,
                forward_rid(),
                &op,
                &refusal,
                &[],
            )
            .await;
            assert!(!made, "answered: {answered}");
            let queue = meta.pending_replays().unwrap();
            let entry = queue.iter().find(|q| q.queue_seq == seq).expect("entry");
            assert_eq!((entry.rid, &entry.op), (forward_rid(), &op));
            assert!(entry.refused.is_some());
            assert!(meta.lookup(ROOT_INO, CONFLICT_DIR).unwrap().is_none());
        }
    }

    fn queue_refused(meta: &Meta, rid: Rid, op: &MutateOp, refusal: &Refusal) {
        meta.queue_refused_replay(rid, op, refusal.clone()).unwrap();
    }

    /// A create and the commit of its content, both refused (the name went to
    /// someone else, the inode never came to be in the log): each has a copy a
    /// user can list, and the commit's has the content.
    #[tokio::test]
    async fn a_refused_commits_copy_shows_its_content() {
        let meta = Arc::new(Meta::open_in_memory().unwrap());
        meta.set_node_prefix(2).unwrap();
        let forward = ForwardState::new(1);
        let sync_tx = local_core(&meta);
        meta.create(ROOT_INO, "f1", 0o644, 0, 0).unwrap();
        let refusal = Refusal {
            reason: "the name now exists".into(),
            ts_unix: 7,
        };
        let ino = (5 << 40) | 1;
        let manifest = {
            use constellation_fs_core::Manifest;
            use replicix_chunkfmt::ChunkHash;
            let chunks = [(0u64, ChunkHash::of(b"answered-content"))]
                .into_iter()
                .collect();
            Manifest::from_sparse_chunks(4096, 16, chunks, 64, ChunkHash::of)
                .0
                .encode()
        };
        let commit = MutateOp::SetManifest {
            ino,
            base_manifest: None,
            manifest: manifest.clone(),
            size: 16,
            mtime_ns: None,
            ctime_ns: None,
        };
        for (seq, op) in [(1, &create_op("f1", ino)), (2, &commit)] {
            let rid = Rid {
                node: 2,
                incarnation: 1,
                seq,
            };
            queue_refused(&meta, rid, op, &refusal);
            let seq = seq_of(&meta, rid);
            assert!(
                materialize_remote(&meta, &sync_tx, &forward, 2, seq, rid, op, &refusal, &[])
                    .await
                    .unwrap()
            );
        }
        let dir = meta.lookup(ROOT_INO, CONFLICT_DIR).unwrap().expect("dir");
        let copies = meta.readdir(dir.ino).unwrap();
        assert_eq!(copies.len(), 2, "{copies:?}");
        let with_content = copies
            .iter()
            .filter(|c| {
                meta.getattr(c.ino).unwrap().is_some_and(|a| a.size == 16)
                    && meta.manifest(c.ino).unwrap() == Some(manifest.clone())
            })
            .count();
        assert_eq!(with_content, 1, "{copies:?}");
    }

    fn forward_rid() -> Rid {
        Rid {
            node: 2,
            incarnation: 1,
            seq: 11,
        }
    }

    /// A stand-in sync task executing every submitted step locally.
    fn local_core(meta: &Arc<Meta>) -> tokio::sync::mpsc::UnboundedSender<SyncRequest> {
        let (sync_tx, mut sync_rx) = tokio::sync::mpsc::unbounded_channel();
        let meta = meta.clone();
        tokio::spawn(async move {
            while let Some(req) = sync_rx.recv().await {
                if let SyncRequest::Submit { op, rid, reply, .. } = req {
                    let outcome = match execute_mutate(&meta, &op, Some(rid)) {
                        Ok(records) => MutateOutcome::Accepted { epoch: 1, records },
                        Err(e) => constellation_authority::refused_outcome(&e),
                    };
                    let _ = reply.send(ClientReply::Outcome(outcome));
                }
            }
        });
        sync_tx
    }

    /// A refused commit's copy (`View::keep_refused_commit` queues it as
    /// a `Publish` under the view's root) is its source's owner's with
    /// the owner's bits only, in a `0700` conflict directory owned by the
    /// directory it sits in; two copies of one file within one second
    /// (distinct rids) do not land on each other.
    #[tokio::test]
    async fn a_conflict_copy_keeps_its_owner_and_its_own_name() {
        let meta = Arc::new(Meta::open_in_memory().unwrap());
        meta.set_node_prefix(2).unwrap();
        let forward = ForwardState::new(1);
        let sync_tx = local_core(&meta);
        let vol = meta.mkdir(ROOT_INO, "vol", 0o755, 1000, 1000).unwrap();
        let publish = |ino: Ino, manifest: &[u8]| MutateOp::Publish {
            ino,
            parent: vol.ino,
            name: "db%2Fdata.sqlite".into(),
            mode: 0o640,
            uid: 1000,
            gid: 1001,
            mtime_ns: 0,
            manifest: manifest.to_vec(),
            size: 0,
            xattrs: Vec::new(),
            noreplace: false,
        };
        let refusal = Refusal {
            reason: "the lock grant ended".into(),
            ts_unix: 7,
        };
        let rid = |seq| Rid {
            node: 2,
            incarnation: 1,
            seq,
        };
        for seq in [1, 2] {
            queue_refused(&meta, rid(seq), &publish(77, b"m"), &refusal);
            assert!(materialize_remote(
                &meta,
                &sync_tx,
                &forward,
                2,
                seq_of(&meta, rid(seq)),
                rid(seq),
                &publish(77, b"m"),
                &refusal,
                &[]
            )
            .await
            .unwrap());
        }
        let dir = meta.lookup(vol.ino, CONFLICT_DIR).unwrap().expect("dir");
        assert!(meta.lookup(ROOT_INO, CONFLICT_DIR).unwrap().is_none());
        assert_eq!((dir.uid, dir.gid, dir.mode & 0o7777), (1000, 1000, 0o700));
        let mut copies: Vec<String> = meta
            .readdir(dir.ino)
            .unwrap()
            .into_iter()
            .map(|e| e.name)
            .collect();
        copies.sort();
        assert_eq!(
            copies,
            vec![
                conflict_dentry_name("db%2Fdata.sqlite", 2, 7, 1),
                conflict_dentry_name("db%2Fdata.sqlite", 2, 7, 2),
            ]
        );
        for name in &copies {
            let a = meta.lookup(dir.ino, name).unwrap().unwrap();
            assert_eq!((a.uid, a.gid, a.mode & 0o7777), (1000, 1001, 0o600));
        }
    }

    /// A refused replay of an op issued under a lock (`roots` given: the
    /// mounted views' roots) keeps its copy under the deepest view root
    /// above its file, named after its path below that root, never beside
    /// the file (faults seed 33: copies in `.git/refs/heads/` and
    /// `.git/objects/6a/` failed `git fsck`); a link to an inode that is
    /// gone (its create refused too) is `root`'s there. Without `roots`
    /// (no lock) it stays beside the file.
    #[tokio::test]
    async fn a_locked_replays_copy_goes_under_the_view_root() {
        let meta = Arc::new(Meta::open_in_memory().unwrap());
        meta.set_node_prefix(2).unwrap();
        let forward = ForwardState::new(1);
        let sync_tx = local_core(&meta);
        let vol = meta.mkdir(ROOT_INO, "vol", 0o755, 1000, 1000).unwrap();
        let mut dir = vol.ino;
        for name in ["repo", ".git", "refs", "heads"] {
            dir = meta.mkdir(dir, name, 0o755, 1000, 1000).unwrap().ino;
        }
        let heads = dir;
        let refusal = Refusal {
            reason: "the lock grant it was issued under has ended".into(),
            ts_unix: 7,
        };
        let create = MutateOp::Create {
            parent: heads,
            name: "master.lock".into(),
            ino: (5 << 40) | 1,
            mode: 0o644,
            uid: 1000,
            gid: 1000,
        };
        let link = MutateOp::Link {
            ino: (5 << 40) | 2,
            parent: heads,
            name: "master".into(),
        };
        let rid = |seq| Rid {
            node: 2,
            incarnation: 1,
            seq,
        };
        let roots = [ROOT_INO, vol.ino];
        for (seq, op) in [(1, &create), (2, &link), (3, &create)] {
            queue_refused(&meta, rid(seq), op, &refusal);
        }
        for (seq, op) in [(1, &create), (2, &link)] {
            assert!(materialize_remote(
                &meta,
                &sync_tx,
                &forward,
                2,
                seq_of(&meta, rid(seq)),
                rid(seq),
                op,
                &refusal,
                &roots
            )
            .await
            .unwrap());
        }
        assert!(meta.lookup(heads, CONFLICT_DIR).unwrap().is_none());
        assert!(meta.lookup(ROOT_INO, CONFLICT_DIR).unwrap().is_none());
        let cdir = meta.lookup(vol.ino, CONFLICT_DIR).unwrap().expect("dir");
        let copy = |name: &str, seq| {
            meta.lookup(cdir.ino, &conflict_dentry_name(name, 2, 7, seq))
                .unwrap()
                .expect(name)
        };
        let a = copy("repo%2F.git%2Frefs%2Fheads%2Fmaster.lock", 1);
        assert_eq!((a.uid, a.gid, a.mode & 0o7777), (1000, 1000, 0o600));
        let a = copy("repo%2F.git%2Frefs%2Fheads%2Fmaster", 2);
        assert_eq!((a.uid, a.mode & 0o7777), (0, 0o600));
        // No lock: beside the file, as before.
        assert!(materialize_remote(
            &meta,
            &sync_tx,
            &forward,
            2,
            seq_of(&meta, rid(3)),
            rid(3),
            &create,
            &refusal,
            &[]
        )
        .await
        .unwrap());
        let beside = meta.lookup(heads, CONFLICT_DIR).unwrap().expect("beside");
        assert!(meta
            .lookup(beside.ino, &conflict_dentry_name("master.lock", 2, 7, 3))
            .unwrap()
            .is_some());
    }

    /// A stranded manifest commit of `vol/f`, queued refused at time 7 and
    /// exported by attempts that each see a later clock, as the driver's do.
    struct Export {
        /// The exporting node's replica.
        meta: Arc<Meta>,
        /// Where steps execute: `meta` itself, or another holder whose
        /// records reach `meta` with the reply.
        holder: Arc<Meta>,
        forward: Arc<ForwardState>,
        parent: Ino,
        op: MutateOp,
        rid: Rid,
    }

    const EXPORT: &[u8] = b"exported manifest";
    const USER: &[u8] = b"the user's own";

    /// What the stand-in core does with a copy's content step.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum At {
        Content,
        /// The step is lost, as by a crash before it.
        Crash,
        /// The step executes; its reply is lost.
        ReplyLost,
        /// A user writes the still-empty copy just ahead of it.
        UserFirst,
        /// The same, and the answer is not a `Conflict`.
        UserFirstExists,
        UserFirstAgain,
        /// A `Conflict` naming the export as current.
        ConflictHoldingExport,
        /// A user sets a size on the empty copy at the holder, unseen here.
        SizedFirst,
    }

    impl Export {
        fn new() -> Export {
            let meta = Arc::new(Meta::open_in_memory().unwrap());
            meta.set_node_prefix(2).unwrap();
            let parent = meta.mkdir(ROOT_INO, "vol", 0o755, 1000, 1000).unwrap().ino;
            let op = MutateOp::Publish {
                ino: 77,
                parent,
                name: "f".into(),
                mode: 0o640,
                uid: 1000,
                gid: 1000,
                mtime_ns: 0,
                manifest: EXPORT.to_vec(),
                size: 17,
                xattrs: Vec::new(),
                noreplace: false,
            };
            let rid = forward_rid();
            let refusal = Refusal {
                reason: "refused".into(),
                ts_unix: 7,
            };
            meta.queue_refused_replay(rid, &op, refusal).unwrap();
            Export {
                holder: meta.clone(),
                meta,
                forward: ForwardState::new(1),
                parent,
                op,
                rid,
            }
        }

        fn core(&self, mut at: At) -> tokio::sync::mpsc::UnboundedSender<SyncRequest> {
            let (sync_tx, mut sync_rx) = tokio::sync::mpsc::unbounded_channel();
            let (meta, holder) = (self.meta.clone(), self.holder.clone());
            tokio::spawn(async move {
                while let Some(req) = sync_rx.recv().await {
                    let SyncRequest::Submit { op, rid, reply, .. } = req else {
                        continue;
                    };
                    let mut now = At::Content;
                    if let MutateOp::SetManifest { ino, .. } = &op {
                        now = std::mem::replace(&mut at, At::Content);
                        if matches!(
                            now,
                            At::UserFirst | At::UserFirstExists | At::UserFirstAgain
                        ) {
                            write(&holder, *ino, USER);
                        }
                    }
                    if let (At::SizedFirst, MutateOp::SetManifest { ino, .. }) = (now, &op) {
                        size_to(&holder, *ino, 100);
                    }
                    let outcome = match now {
                        At::Crash => continue,
                        At::UserFirstExists => MutateOutcome::Errno(Code::Exists),
                        At::UserFirstAgain => {
                            MutateOutcome::Errno(constellation_meta::MetaError::Conflict.code())
                        }
                        At::ConflictHoldingExport => MutateOutcome::Conflict {
                            manifest: some(EXPORT),
                        },
                        At::Content | At::ReplyLost | At::UserFirst | At::SizedFirst => {
                            match execute_mutate(&holder, &op, Some(rid)) {
                                Ok(records) => {
                                    if now != At::ReplyLost && !Arc::ptr_eq(&holder, &meta) {
                                        meta.apply_records(&records).unwrap();
                                    }
                                    MutateOutcome::Accepted { epoch: 1, records }
                                }
                                Err(e) => constellation_authority::refused_outcome(&e),
                            }
                        }
                    };
                    if now != At::ReplyLost {
                        let _ = reply.send(ClientReply::Outcome(outcome));
                    }
                }
            });
            sync_tx
        }

        async fn run(&self, at: At, ts_unix: i64) -> bool {
            self.attempt(at, ts_unix).await.unwrap()
        }

        async fn attempt(&self, at: At, ts_unix: i64) -> anyhow::Result<bool> {
            let refusal = Refusal {
                reason: "refused".into(),
                ts_unix,
            };
            materialize_remote(
                &self.meta,
                &self.core(at),
                &self.forward,
                2,
                seq_of(&self.meta, self.rid),
                self.rid,
                &self.op,
                &refusal,
                &[],
            )
            .await
        }

        /// Another node's replica, with everything journaled here applied.
        fn successor(&self) -> Arc<Meta> {
            let successor = Arc::new(Meta::open_in_memory().unwrap());
            successor.set_node_prefix(3).unwrap();
            successor.apply_records(&records(&self.meta)).unwrap();
            successor
        }

        fn rows(&self) -> usize {
            self.meta.peek_journal_after(0).unwrap().len()
        }

        fn dir(&self) -> Ino {
            let dir = self.meta.lookup(self.parent, CONFLICT_DIR).unwrap();
            dir.expect("conflict directory").ino
        }

        /// Every file in the conflict directory, by name.
        fn copies(&self) -> Vec<(String, Option<Vec<u8>>)> {
            let mut all: Vec<_> = self
                .meta
                .readdir(self.dir())
                .unwrap()
                .into_iter()
                .map(|e| (e.name, self.meta.manifest(e.ino).unwrap()))
                .collect();
            all.sort();
            all
        }

        fn first(&self) -> (String, Ino) {
            let name = conflict_dentry_name("f", 2, 7, self.rid.seq);
            let ino = self.meta.lookup(self.dir(), &name).unwrap();
            (name, ino.expect("first copy").ino)
        }
    }

    fn records(meta: &Meta) -> Vec<constellation_meta::LogRecord> {
        let rows = meta.peek_journal_after(0).unwrap();
        rows.into_iter().map(|(_, r)| r).collect()
    }

    fn write(meta: &Meta, ino: Ino, manifest: &[u8]) {
        let op = MutateOp::SetManifest {
            ino,
            base_manifest: None,
            manifest: manifest.to_vec(),
            size: manifest.len() as u64,
            mtime_ns: None,
            ctime_ns: None,
        };
        execute_mutate(meta, &op, None).unwrap();
    }

    fn some(m: &[u8]) -> Option<Vec<u8>> {
        Some(m.to_vec())
    }

    #[tokio::test]
    async fn a_rerun_leaves_a_users_edit_and_exports_beside_it() {
        let x = Export::new();
        assert!(x.run(At::Content, 7).await);
        let (name, ino) = x.first();
        write(&x.meta, ino, USER);
        let want = vec![
            (name.clone(), some(USER)),
            (format!("{name}~1"), some(EXPORT)),
        ];
        for ts in [7, 8, 9] {
            assert!(x.run(At::Content, ts).await);
            assert_eq!(x.copies(), want);
        }
        // Edited too: one more, and only one.
        let second = x.meta.lookup(x.dir(), &want[1].0).unwrap().unwrap().ino;
        write(&x.meta, second, USER);
        for ts in [11, 12] {
            assert!(x.run(At::Content, ts).await);
        }
        assert_eq!(
            x.copies(),
            vec![
                (name.clone(), some(USER)),
                (format!("{name}~1"), some(USER)),
                (format!("{name}~2"), some(EXPORT)),
            ]
        );
    }

    #[tokio::test]
    async fn a_crash_before_the_content_step_resumes_in_the_same_file() {
        let x = Export::new();
        assert!(!x.run(At::Crash, 7).await);
        let (name, _) = x.first();
        // A created file has no manifest, so the empty base takes it.
        assert_eq!(x.copies(), vec![(name.clone(), None)]);
        assert!(x.run(At::Content, 8).await);
        assert_eq!(x.copies(), vec![(name, some(EXPORT))]);
    }

    #[tokio::test]
    async fn a_write_into_the_empty_copy_keeps_both_it_and_the_export() {
        // Ahead of the content step at the holder, unseen by this replica's
        // check: the base check answers.
        let x = Export::new();
        assert!(x.run(At::UserFirst, 7).await);
        let (name, _) = x.first();
        let both = vec![
            (name.clone(), some(USER)),
            (format!("{name}~1"), some(EXPORT)),
        ];
        assert_eq!(x.copies(), both);
        // Between two attempts: the local check answers.
        let x = Export::new();
        assert!(!x.run(At::Crash, 7).await);
        write(&x.meta, x.first().1, USER);
        assert!(x.run(At::Content, 8).await);
        assert_eq!(x.copies(), both);
    }

    /// A node restored from an older state can export other content under a
    /// name already used: a name is not proof the content is there.
    #[tokio::test]
    async fn another_export_under_the_same_name_is_kept_too() {
        let mut x = Export::new();
        assert!(x.run(At::Content, 7).await);
        let (name, _) = x.first();
        let MutateOp::Publish { manifest, .. } = &mut x.op else {
            unreachable!("the export is a publish");
        };
        *manifest = USER.to_vec();
        assert!(x.run(At::Content, 7).await);
        assert_eq!(
            x.copies(),
            vec![
                (name.clone(), some(EXPORT)),
                (format!("{name}~1"), some(USER))
            ]
        );
    }

    /// A size set on the empty copy leaves it without a manifest.
    #[tokio::test]
    async fn a_truncated_empty_copy_keeps_its_size() {
        let x = Export::new();
        assert!(!x.run(At::Crash, 7).await);
        let (name, ino) = x.first();
        x.meta
            .setattr(ino, None, None, None, Some(100), None, None)
            .unwrap();
        assert!(x.run(At::Content, 8).await);
        assert_eq!(x.meta.getattr(ino).unwrap().unwrap().size, 100);
        assert_eq!(x.copies()[1], (format!("{name}~1"), some(EXPORT)));
    }

    #[tokio::test]
    async fn an_unchanged_rerun_touches_nothing() {
        let x = Export::new();
        assert!(x.run(At::Content, 7).await);
        let (name, ino) = x.first();
        x.meta
            .setattr(ino, Some(0o400), None, None, None, None, Some(5))
            .unwrap();
        x.meta
            .set_xattr(ino, "user.k", b"v", constellation_meta::SetXattrMode::Set)
            .unwrap();
        let before = x.meta.getattr(ino).unwrap().unwrap();
        let rows = x.rows();
        for ts in [7, 8] {
            assert!(x.run(At::Content, ts).await);
        }
        assert_eq!(x.rows(), rows);
        assert_eq!(x.copies(), vec![(name, some(EXPORT))]);
        let after = x.meta.getattr(ino).unwrap().unwrap();
        assert_eq!(
            (after.size, after.mode, after.mtime_ns, after.ctime_ns),
            (17, before.mode, 5, before.ctime_ns)
        );
        assert_eq!(x.meta.get_xattr(ino, "user.k").unwrap(), some(b"v"));
    }

    /// A renamed or removed copy, or one replaced by something else: the
    /// export is made again, and what is there stays.
    #[tokio::test]
    async fn a_moved_or_replaced_copy_leads_to_another() {
        let x = Export::new();
        assert!(x.run(At::Content, 7).await);
        let (name, _) = x.first();
        x.meta.rename(x.dir(), &name, x.dir(), "kept").unwrap();
        assert!(x.run(At::Content, 8).await);
        let both = vec![(name.clone(), some(EXPORT)), ("kept".into(), some(EXPORT))];
        let mut want = both.clone();
        want.sort();
        assert_eq!(x.copies(), want);
        x.meta.unlink(x.dir(), &name).unwrap();
        x.meta.mkdir(x.dir(), &name, 0o700, 1000, 1000).unwrap();
        assert!(x.run(At::Content, 9).await);
        let mut want = vec![
            (name.clone(), None),
            (format!("{name}~1"), some(EXPORT)),
            ("kept".into(), some(EXPORT)),
        ];
        want.sort();
        assert_eq!(x.copies(), want);
        let dir = x.meta.lookup(x.dir(), &name).unwrap().expect("the user's");
        assert_eq!(dir.kind, InodeKind::Dir);
    }

    #[tokio::test]
    async fn a_reply_lost_after_the_step_is_found_done() {
        // Seen in this replica: done at once, and a later attempt sends
        // nothing.
        let x = Export::new();
        assert!(x.run(At::ReplyLost, 7).await);
        let (name, _) = x.first();
        let rows = x.rows();
        assert!(x.run(At::Content, 8).await);
        assert_eq!(x.rows(), rows);
        assert_eq!(x.copies(), vec![(name, some(EXPORT))]);
        // Not seen (the holder is elsewhere and this replica lags): sent
        // again, and the holder takes what it already has.
        let mut x = Export::new();
        x.holder = x.successor();
        assert!(!x.run(At::ReplyLost, 7).await);
        assert!(x.run(At::Content, 8).await);
        assert_eq!(x.copies().len(), 1);
        assert_eq!(x.holder.readdir(x.dir()).unwrap().len(), 1);
    }

    /// Only `Accepted`, or the export seen there, ends the content step.
    #[tokio::test]
    async fn a_refusal_that_is_no_conflict_does_not_end_the_export() {
        for at in [At::UserFirstExists, At::UserFirstAgain] {
            let x = Export::new();
            assert!(!x.run(at, 7).await);
            let (name, _) = x.first();
            assert!(x.run(At::Content, 8).await);
            assert_eq!(
                x.copies(),
                vec![
                    (name.clone(), some(USER)),
                    (format!("{name}~1"), some(EXPORT))
                ]
            );
        }
    }

    #[tokio::test]
    async fn a_conflict_that_holds_the_export_ends_it() {
        let x = Export::new();
        assert!(x.run(At::ConflictHoldingExport, 7).await);
        assert_eq!(x.copies().len(), 1);
    }

    /// A row persisted with no refusal is given this one, whose time then
    /// holds. Without a row, nothing is made.
    #[tokio::test]
    async fn a_row_without_a_recorded_refusal_gets_one() {
        let mut x = Export::new();
        x.rid.seq += 1;
        assert!(x.attempt(At::Content, 100).await.is_err());
        assert!(x.meta.lookup(x.parent, CONFLICT_DIR).unwrap().is_none());
        x.meta
            .queue_replay(x.rid, &x.op, &constellation_meta::locks::LockTag::NONE)
            .unwrap();
        assert!(!x.run(At::Crash, 100).await);
        assert!(x.run(At::Content, 105).await);
        assert_eq!(
            x.copies(),
            vec![(conflict_dentry_name("f", 2, 100, x.rid.seq), some(EXPORT))]
        );
    }

    /// An empty file that is not as `copy_op` makes it, or has a second
    /// name, is not the placeholder: nothing is written into it.
    #[tokio::test]
    async fn another_empty_file_at_the_name_is_not_written_into() {
        for case in ["owner", "group", "mode", "link"] {
            let x = Export::new();
            assert!(!x.run(At::Crash, 7).await);
            let (name, ino) = x.first();
            match case {
                "owner" => x
                    .meta
                    .setattr(ino, None, Some(2000), None, None, None, None),
                "group" => x
                    .meta
                    .setattr(ino, None, None, Some(2000), None, None, None),
                "mode" => x
                    .meta
                    .setattr(ino, Some(0o640), None, None, None, None, None),
                _ => x.meta.link(ino, x.parent, "also"),
            }
            .unwrap();
            assert!(x.run(At::Content, 8).await);
            assert_eq!(x.meta.manifest(ino).unwrap(), None, "{case}");
            assert_eq!(x.copies()[1], (format!("{name}~1"), some(EXPORT)), "{case}");
        }
    }

    /// The exporter holds; its content step is accepted and the entry
    /// forgotten; it is deposed before the step's row ships, and a user
    /// writes the empty copy at the successor. The row is replayed by rid,
    /// refused, and exported.
    #[tokio::test]
    async fn a_content_step_lost_with_its_tenure_is_refused_and_exported() {
        for sized in [false, true] {
            lost_content_step(sized).await;
        }
    }

    async fn lost_content_step(sized: bool) {
        let x = Export::new();
        x.meta.set_holder_epoch(2);
        assert!(!x.run(At::Crash, 7).await);
        // Everything up to the empty copy ships; the successor applies it.
        let successor = x.successor();
        for (_, batch) in x.meta.take_journal_grouped(10_000).unwrap() {
            let seqs: Vec<u64> = batch.iter().map(|(seq, _)| *seq).collect();
            x.meta.ack_journal_rows_at(&seqs, 1).unwrap();
        }
        assert!(x.run(At::Content, 7).await);
        let entry = x.meta.pending_replays().unwrap().remove(0);
        x.meta.forget_replay(entry.queue_seq).unwrap();

        x.meta.set_holder_epoch(0);
        x.meta.strand_below_epoch(3).unwrap();
        let queue = x.meta.pending_replays().unwrap();
        assert_eq!(queue.len(), 1, "{queue:?}");
        let lost = queue[0].clone();
        assert!(
            matches!(
                &lost.op,
                MutateOp::SetManifest { base_manifest: Some(b), .. } if b.is_empty()
            ),
            "{lost:?}"
        );
        let (name, ino) = x.first();
        assert_eq!(x.meta.manifest(ino).unwrap(), None, "rolled back");

        successor.set_holder_epoch(3);
        if sized {
            size_to(&successor, ino, 100);
        } else {
            write(&successor, ino, USER);
        }
        x.meta.apply_records(&records(&successor)).unwrap();
        let refused = execute_mutate(&successor, &lost.op, Some(lost.rid)).unwrap_err();
        assert!(matches!(
            constellation_authority::refused_outcome(&refused),
            MutateOutcome::Conflict { .. }
        ));

        let refusal = Refusal {
            reason: refused.to_string(),
            ts_unix: 9,
        };
        x.meta
            .mark_replay_refused(lost.queue_seq, refusal.clone(), false)
            .unwrap();
        let again = Export {
            meta: x.meta.clone(),
            holder: successor.clone(),
            forward: x.forward.clone(),
            parent: x.parent,
            op: lost.op,
            rid: lost.rid,
        };
        assert!(again.run(At::Content, 9).await);
        if sized {
            assert_eq!(successor.manifest(ino).unwrap(), None);
            assert_eq!(successor.getattr(ino).unwrap().unwrap().size, 100);
        } else {
            assert_eq!(successor.manifest(ino).unwrap(), some(USER));
        }
        // Beside the copy the user took: under its own conflict directory.
        let nested = successor
            .lookup(x.dir(), CONFLICT_DIR)
            .unwrap()
            .expect("nested conflict directory");
        let copies = successor.readdir(nested.ino).unwrap();
        assert_eq!(copies.len(), 1, "{copies:?}");
        assert_eq!(
            copies[0].name,
            conflict_dentry_name(&name, 2, 9, lost.rid.seq)
        );
        assert_eq!(successor.manifest(copies[0].ino).unwrap(), some(EXPORT));
    }

    /// A queued refused entry about `vol/d/f`, a local file with content.
    fn local_file(kind: &str) -> Export {
        let mut x = Export::new();
        let d = x.meta.mkdir(x.parent, "d", 0o755, 1000, 1000).unwrap().ino;
        let ino = x.meta.create(d, "f", 0o640, 1000, 1001).unwrap().ino;
        write(&x.meta, ino, EXPORT);
        set_xattrs(&x.meta, ino);
        x.meta
            .setattr(ino, None, None, None, None, None, Some(5))
            .unwrap();
        x.op = match kind {
            "setattr" => MutateOp::Setattr {
                ino,
                mode: Some(0o600),
                uid: None,
                gid: None,
                size: None,
                atime_ns: None,
                mtime_ns: None,
            },
            _ => MutateOp::SetManifest {
                ino,
                base_manifest: None,
                manifest: EXPORT.to_vec(),
                size: EXPORT.len() as u64,
                mtime_ns: None,
                ctime_ns: None,
            },
        };
        x
    }

    /// The one copy of [`local_file`]'s entry is complete: under the view
    /// root, its owner's, holding the content, and there is no other.
    fn assert_exported_once(x: &Export, what: &str) {
        let name = conflict_dentry_name("d%2Ff", 2, 7, x.rid.seq);
        assert_eq!(x.copies(), vec![(name.clone(), some(EXPORT))], "{what}");
        let ino = x.meta.lookup(x.dir(), &name).unwrap().unwrap().ino;
        let a = x.meta.getattr(ino).unwrap().unwrap();
        assert_eq!((a.uid, a.gid, a.size), (1000, 1001, 17), "{what}");
        assert_eq!(a.mtime_ns, 5, "{what}");
        assert_eq!(xattrs_of(&x.meta, ino).unwrap(), xattrs(), "{what}");
        let d = x.meta.lookup(x.parent, "d").unwrap().unwrap().ino;
        for elsewhere in [ROOT_INO, d] {
            assert!(
                x.meta.lookup(elsewhere, CONFLICT_DIR).unwrap().is_none(),
                "{what}"
            );
        }
    }

    async fn run_locked(x: &Export) -> anyhow::Result<bool> {
        let refusal = Refusal {
            reason: "refused".into(),
            ts_unix: 7,
        };
        let core = x.core(At::Content);
        let roots = [ROOT_INO, x.parent];
        materialize_remote(
            &x.meta,
            &core,
            &x.forward,
            2,
            seq_of(&x.meta, x.rid),
            x.rid,
            &x.op,
            &refusal,
            &roots,
        )
        .await
    }

    /// Whichever read fails, an export says done only with the whole copy,
    /// and otherwise the next attempt makes it.
    #[tokio::test]
    async fn a_failed_read_never_completes_an_export() {
        for kind in ["setattr", "set_manifest"] {
            for read in [
                "lookup",
                "getattr",
                "manifest",
                "parent_of",
                "path_of",
                "list_xattrs",
                "get_xattr",
            ] {
                let mut fired = 0;
                for skip in 0..12 {
                    let x = local_file(kind);
                    constellation_meta::fail_reads_on_this_thread_for_tests(read, skip, 1);
                    let first = run_locked(&x).await;
                    let unfired = constellation_meta::armed_read_faults_for_tests(read) > 0;
                    constellation_meta::fail_reads_on_this_thread_for_tests(read, 0, 0);
                    if unfired {
                        break;
                    }
                    fired += 1;
                    let what = format!("{kind} {read:?} {skip}");
                    if !matches!(first, Ok(true)) {
                        assert!(run_locked(&x).await.unwrap(), "{what}");
                    }
                    assert_exported_once(&x, &what);
                }
                assert!(fired > 0, "{kind} {read:?} never read");
            }
        }
    }

    /// `status` names a copy once it is there, by its path in the file system.
    #[tokio::test]
    async fn a_finished_export_is_named() {
        let x = local_file("setattr");
        assert_eq!(x.forward.copies().made, 0);
        assert!(run_locked(&x).await.unwrap());
        let copies = x.forward.copies();
        assert_eq!((copies.made, copies.last.len()), (1, 1));
        let ino = x.meta.resolve_path(&copies.last[0]).unwrap();
        assert!(ino.is_some(), "{:?} is no path", copies.last);
    }

    #[tokio::test]
    async fn a_failed_export_is_counted() {
        let x = local_file("setattr");
        constellation_meta::fail_reads_on_this_thread_for_tests("manifest", 0, 1);
        assert!(run_locked(&x).await.is_err());
        assert_eq!(x.forward.copy_errors.load(Ordering::Relaxed), 1);
        assert!(run_locked(&x).await.unwrap());
        assert_eq!(x.forward.copy_errors.load(Ordering::Relaxed), 1);
    }

    /// A stand-in core that loses the `lose`th step it gets (from 0): before
    /// executing it, or, `executed`, only its reply, as a crash does. Nothing
    /// after it is answered. `seen` counts the steps.
    fn losing_core(
        meta: &Arc<Meta>,
        lose: usize,
        executed: bool,
        seen: Arc<std::sync::atomic::AtomicUsize>,
    ) -> tokio::sync::mpsc::UnboundedSender<SyncRequest> {
        let (sync_tx, mut sync_rx) = tokio::sync::mpsc::unbounded_channel();
        let meta = meta.clone();
        tokio::spawn(async move {
            while let Some(req) = sync_rx.recv().await {
                let SyncRequest::Submit { op, rid, reply, .. } = req else {
                    continue;
                };
                let n = seen.fetch_add(1, Ordering::SeqCst);
                if n > lose || (n == lose && !executed) {
                    continue;
                }
                let outcome = match execute_mutate(&meta, &op, Some(rid)) {
                    Ok(records) => MutateOutcome::Accepted { epoch: 1, records },
                    Err(e) => constellation_authority::refused_outcome(&e),
                };
                if n < lose {
                    let _ = reply.send(ClientReply::Outcome(outcome));
                }
            }
        });
        sync_tx
    }

    /// `make`'s entry exported through a crash at every step, before and
    /// after its execution, then rerun by a new mount: `check` holds, and a
    /// further attempt adds nothing.
    async fn crash_at_every_step(make: impl Fn() -> Export, check: impl Fn(&Export)) {
        for executed in [false, true] {
            for lose in 0.. {
                let x = make();
                let seen = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let refusal = Refusal {
                    reason: "refused".into(),
                    ts_unix: 7,
                };
                let core = losing_core(&x.meta, lose, executed, seen.clone());
                let _ = materialize_remote(
                    &x.meta,
                    &core,
                    &x.forward,
                    2,
                    seq_of(&x.meta, x.rid),
                    x.rid,
                    &x.op,
                    &refusal,
                    &[],
                )
                .await
                .unwrap();
                let restarted = ForwardState::new(2);
                for ts in [8, 9] {
                    let refusal = Refusal {
                        reason: "refused".into(),
                        ts_unix: ts,
                    };
                    let core = local_core(&x.meta);
                    assert!(
                        materialize_remote(
                            &x.meta,
                            &core,
                            &restarted,
                            2,
                            seq_of(&x.meta, x.rid),
                            x.rid,
                            &x.op,
                            &refusal,
                            &[],
                        )
                        .await
                        .unwrap(),
                        "step {lose}, executed {executed}"
                    );
                    check(&x);
                }
                if seen.load(Ordering::SeqCst) <= lose {
                    assert!(lose > 0, "no step was taken");
                    break;
                }
            }
        }
    }

    /// The one copy of `x`'s entry, named `name`.
    fn only_copy(x: &Export, name: &str) -> FileAttr {
        let dest = conflict_dentry_name(name, 2, 7, x.rid.seq);
        let all: Vec<String> = x.copies().into_iter().map(|(n, _)| n).collect();
        assert_eq!(all, vec![dest.clone()]);
        x.meta.lookup(x.dir(), &dest).unwrap().unwrap()
    }

    /// A queued refused entry about a symlink `vol/l`: its create, or a
    /// later op on it.
    fn symlink_entry(kind: &str) -> Export {
        let mut x = Export::new();
        let ino = x
            .meta
            .symlink(x.parent, "l", "../some/target", 1000, 1001)
            .unwrap()
            .ino;
        x.op = match kind {
            "symlink" => MutateOp::Symlink {
                parent: x.parent,
                name: "l".into(),
                ino: (5 << 40) | 9,
                target: "../some/target".into(),
                uid: 1000,
                gid: 1001,
            },
            "setattr" => MutateOp::Setattr {
                ino,
                mode: None,
                uid: None,
                gid: None,
                size: None,
                atime_ns: None,
                mtime_ns: Some(5),
            },
            _ => MutateOp::Link {
                ino,
                parent: x.parent,
                name: "l".into(),
            },
        };
        x
    }

    fn assert_symlink_copy(x: &Export) {
        let a = only_copy(x, "l");
        assert_eq!(a.kind, InodeKind::Symlink);
        assert_eq!((a.uid, a.gid), (1000, 1001));
        assert_eq!(
            x.meta.readlink(a.ino).unwrap().as_deref(),
            Some("../some/target")
        );
    }

    #[tokio::test]
    async fn a_symlinks_copy_is_a_symlink_with_its_target() {
        for kind in ["symlink", "setattr", "link"] {
            crash_at_every_step(|| symlink_entry(kind), assert_symlink_copy).await;
        }
    }

    #[tokio::test]
    async fn a_copy_pointed_elsewhere_is_kept() {
        let x = symlink_entry("symlink");
        assert!(x.run(At::Content, 7).await);
        let a = only_copy(&x, "l");
        let name = conflict_dentry_name("l", 2, 7, x.rid.seq);
        x.meta.unlink(x.dir(), &name).unwrap();
        x.meta
            .symlink(x.dir(), &name, "elsewhere", a.uid, a.gid)
            .unwrap();
        assert!(x.run(At::Content, 8).await);
        let target = |n: &str| {
            let ino = x.meta.lookup(x.dir(), n).unwrap().unwrap().ino;
            x.meta.readlink(ino).unwrap().unwrap()
        };
        assert_eq!(target(&name), "elsewhere");
        assert_eq!(target(&format!("{name}~1")), "../some/target");
    }

    /// The same link, but another's, who may remove it.
    #[tokio::test]
    async fn anothers_symlink_is_not_taken_for_the_copy() {
        let x = symlink_entry("symlink");
        x.meta
            .mkdir(x.parent, CONFLICT_DIR, 0o700, 1000, 1000)
            .unwrap();
        let name = conflict_dentry_name("l", 2, 7, x.rid.seq);
        x.meta
            .symlink(x.dir(), &name, "../some/target", 2000, 2000)
            .unwrap();
        assert!(x.run(At::Content, 7).await);
        let beside = x.meta.lookup(x.dir(), &format!("{name}~1")).unwrap();
        assert!(beside.is_some_and(|a| a.uid != 2000));
    }

    /// The symlink's target is content: a failed read of it keeps the entry.
    #[tokio::test]
    async fn a_failed_target_read_never_completes_an_export() {
        for kind in ["setattr", "link"] {
            let mut fired = 0;
            for skip in 0..4 {
                let x = symlink_entry(kind);
                constellation_meta::fail_reads_on_this_thread_for_tests("readlink", skip, 1);
                let first = x.attempt(At::Content, 7).await;
                let unfired = constellation_meta::armed_read_faults_for_tests("readlink") > 0;
                constellation_meta::fail_reads_on_this_thread_for_tests("readlink", 0, 0);
                if unfired {
                    break;
                }
                fired += 1;
                if !matches!(first, Ok(true)) {
                    assert!(x.run(At::Content, 8).await);
                }
                assert_symlink_copy(&x);
            }
            assert!(fired > 0, "{kind}");
        }
    }

    fn xattrs() -> Xattrs {
        vec![
            ("user.a".into(), b"1".to_vec()),
            ("user.b".into(), b"2".to_vec()),
        ]
    }

    fn set_xattrs(meta: &Meta, ino: Ino) {
        for (name, value) in xattrs() {
            meta.set_xattr(ino, &name, &value, constellation_meta::SetXattrMode::Set)
                .unwrap();
        }
    }

    /// A refused publish with xattrs (a user's, and others: an ACL, a file
    /// capability) and an mtime.
    fn publish_with_xattrs() -> Export {
        let mut x = Export::new();
        let MutateOp::Publish {
            xattrs: with,
            mtime_ns,
            ..
        } = &mut x.op
        else {
            unreachable!("the export is a publish");
        };
        *with = xattrs();
        for name in [
            "security.capability",
            "system.posix_acl_access",
            "trusted.t",
            "user.constellation.scratch",
        ] {
            with.push((name.into(), b"other".to_vec()));
        }
        *mtime_ns = 123;
        x
    }

    #[tokio::test]
    async fn a_publishs_copy_carries_its_xattrs_owner_mode_and_mtime() {
        crash_at_every_step(publish_with_xattrs, |x| {
            let a = only_copy(x, "f");
            assert_eq!(x.copies()[0].1, some(EXPORT));
            assert_eq!(
                (a.uid, a.gid, a.mode & 0o7777, a.mtime_ns),
                (1000, 1000, 0o600, 123)
            );
            assert_eq!(xattrs_of(&x.meta, a.ino).unwrap(), xattrs());
        })
        .await;
    }

    /// A stand-in core that runs `at_xattr` ahead of every xattr step, and
    /// answers with its outcome instead of executing the step.
    fn xattr_core(
        meta: &Arc<Meta>,
        at_xattr: impl Fn(&Meta, Ino, &str) -> Option<MutateOutcome> + Send + 'static,
    ) -> tokio::sync::mpsc::UnboundedSender<SyncRequest> {
        let (sync_tx, mut sync_rx) = tokio::sync::mpsc::unbounded_channel();
        let meta = meta.clone();
        tokio::spawn(async move {
            while let Some(req) = sync_rx.recv().await {
                let SyncRequest::Submit { op, rid, reply, .. } = req else {
                    continue;
                };
                let answer = match &op {
                    MutateOp::SetXattr { ino, name, .. } => at_xattr(&meta, *ino, name),
                    _ => None,
                };
                let outcome =
                    answer.unwrap_or_else(|| match execute_mutate(&meta, &op, Some(rid)) {
                        Ok(records) => MutateOutcome::Accepted { epoch: 1, records },
                        Err(e) => constellation_authority::refused_outcome(&e),
                    });
                let _ = reply.send(ClientReply::Outcome(outcome));
            }
        });
        sync_tx
    }

    async fn run_on(x: &Export, core: tokio::sync::mpsc::UnboundedSender<SyncRequest>) -> bool {
        let refusal = Refusal {
            reason: "refused".into(),
            ts_unix: 7,
        };
        materialize_remote(
            &x.meta,
            &core,
            &x.forward,
            2,
            seq_of(&x.meta, x.rid),
            x.rid,
            &x.op,
            &refusal,
            &[],
        )
        .await
        .unwrap()
    }

    /// An xattr that cannot be set is left out and the content kept; one not
    /// set yet keeps the entry.
    #[tokio::test]
    async fn an_unsettable_xattr_does_not_cost_the_content() {
        for (code, done) in [
            (Code::NoSpace, true),
            (Code::TooBig, true),
            (Code::Io, false),
            (Code::Busy, false),
        ] {
            let x = publish_with_xattrs();
            let core = xattr_core(&x.meta, move |_, _, name| {
                (name == "user.a").then_some(MutateOutcome::Errno(code))
            });
            assert_eq!(run_on(&x, core).await, done, "{code:?}");
            if !done {
                assert_eq!(x.copies()[0].1, None, "{code:?}");
                assert!(x.run(At::Content, 8).await);
            }
            let a = only_copy(&x, "f");
            assert_eq!(x.copies()[0].1, some(EXPORT), "{code:?}");
            let want = if done { &xattrs()[1..] } else { &xattrs()[..] };
            assert_eq!(xattrs_of(&x.meta, a.ino).unwrap(), want, "{code:?}");
        }
    }

    /// A value the user put on the copy stays: seen by this replica, or set
    /// at the holder ahead of the step.
    #[tokio::test]
    async fn a_users_xattr_on_the_copy_is_not_replaced() {
        let user = |meta: &Meta, ino: Ino| {
            meta.set_xattr(
                ino,
                "user.a",
                b"mine",
                constellation_meta::SetXattrMode::Set,
            )
            .unwrap();
        };
        let x = publish_with_xattrs();
        assert!(!x.run(At::Crash, 7).await);
        user(&x.meta, x.first().1);
        assert!(x.run(At::Content, 8).await);
        let mine = |x: &Export| x.meta.get_xattr(only_copy(x, "f").ino, "user.a").unwrap();
        assert_eq!(mine(&x), some(b"mine"));
        let x = publish_with_xattrs();
        let core = xattr_core(&x.meta, move |meta, ino, name| {
            if name == "user.a" {
                user(meta, ino);
            }
            None
        });
        assert!(run_on(&x, core).await);
        assert_eq!(mine(&x), some(b"mine"));
    }

    fn names_in(meta: &Meta, dir: Ino) -> Vec<String> {
        let mut all: Vec<String> = meta
            .readdir(dir)
            .unwrap()
            .into_iter()
            .map(|e| e.name)
            .collect();
        all.sort();
        all
    }

    /// The name and view root a first attempt chose hold for later ones,
    /// whatever became of the source and the views; forgetting the entry
    /// drops them.
    #[tokio::test]
    async fn a_later_attempt_goes_where_the_first_did() {
        let x = local_file("setattr");
        let refusal = Refusal {
            reason: "refused".into(),
            ts_unix: 7,
        };
        let roots = [x.parent];
        assert!(!materialize_remote(
            &x.meta,
            &x.core(At::Crash),
            &x.forward,
            2,
            seq_of(&x.meta, x.rid),
            x.rid,
            &x.op,
            &refusal,
            &roots,
        )
        .await
        .unwrap());
        let d = x.meta.lookup(x.parent, "d").unwrap().unwrap().ino;
        x.meta.rename(d, "f", x.parent, "moved").unwrap();
        for roots in [&roots[..], &[]] {
            assert!(materialize_remote(
                &x.meta,
                &x.core(At::Content),
                &x.forward,
                2,
                seq_of(&x.meta, x.rid),
                x.rid,
                &x.op,
                &refusal,
                roots,
            )
            .await
            .unwrap());
            let name = conflict_dentry_name("d%2Ff", 2, 7, x.rid.seq);
            assert_eq!(x.copies(), vec![(name, some(EXPORT))]);
        }
        assert!(x.meta.lookup(ROOT_INO, CONFLICT_DIR).unwrap().is_none());
        let seq = x.meta.pending_replays().unwrap()[0].queue_seq;
        assert!(x.meta.replay_destination(seq).unwrap().is_some());
        x.meta.forget_replay(seq).unwrap();
        assert_eq!(x.meta.replay_destination(seq).unwrap(), None);
    }

    /// Past the numbered names a copy takes one of its own, and later
    /// attempts find it again.
    #[tokio::test]
    async fn a_full_run_of_names_ends_in_one_of_its_own() {
        let x = Export::new();
        let dir = x.meta.mkdir(x.parent, CONFLICT_DIR, 0o700, 1000, 1000);
        let dir = dir.unwrap().ino;
        let base = conflict_dentry_name("f", 2, 7, x.rid.seq);
        for n in 0..=SUFFIX_CAP {
            x.meta
                .mkdir(dir, &suffixed(&base, n), 0o700, 1000, 1000)
                .unwrap();
        }
        assert!(!x.run(At::Crash, 7).await);
        for ts in [8, 9] {
            assert!(x.run(At::Content, ts).await);
        }
        let made: Vec<String> = names_in(&x.meta, dir)
            .into_iter()
            .filter(|n| n.starts_with(&format!("{base}~x")))
            .collect();
        assert_eq!(names_in(&x.meta, dir).len(), SUFFIX_CAP as usize + 2);
        assert_eq!(made.len(), 1, "{made:?}");
        let ino = x.meta.lookup(dir, &made[0]).unwrap().unwrap().ino;
        assert_eq!(x.meta.manifest(ino).unwrap(), some(EXPORT));
        // Taken too: one more, and only one.
        write(&x.meta, ino, USER);
        for ts in [10, 11] {
            assert!(x.run(At::Content, ts).await);
        }
        assert_eq!(names_in(&x.meta, dir).len(), SUFFIX_CAP as usize + 3);
    }

    #[tokio::test]
    async fn a_long_name_is_cut_to_fit() {
        // 1 + 127 * 2 bytes: the cut falls inside a character.
        let long = format!("a{}", "\u{e9}".repeat(127));
        let mut x = Export::new();
        let MutateOp::Publish { name, .. } = &mut x.op else {
            unreachable!("the export is a publish");
        };
        *name = long;
        for round in 1..=2 {
            assert!(x.run(At::Content, 7).await);
            let names = names_in(&x.meta, x.dir());
            assert_eq!(names.len(), round, "{names:?}");
            for name in &names {
                // Room for the longest suffix.
                let room = NAME_MAX - FALLBACK_SUFFIX_MAX;
                assert!(name.len() <= room + 2 && name.len() > room - 4, "{name}");
                assert!(name.contains("@2-7-11"), "{name}");
            }
            let ino = x.meta.lookup(x.dir(), &names[0]).unwrap().unwrap().ino;
            write(&x.meta, ino, USER);
        }
    }

    #[tokio::test]
    async fn a_file_named_as_the_conflict_directory_is_left_alone() {
        for kind in ["file", "symlink"] {
            let x = Export::new();
            let taken = match kind {
                "file" => x.meta.create(x.parent, CONFLICT_DIR, 0o600, 1000, 1000),
                _ => x.meta.symlink(x.parent, CONFLICT_DIR, "/tmp", 1000, 1000),
            }
            .unwrap();
            for ts in [7, 8] {
                assert!(x.run(At::Content, ts).await, "{kind}");
            }
            let after = x.meta.lookup(x.parent, CONFLICT_DIR).unwrap().unwrap();
            assert_eq!((after.ino, after.kind), (taken.ino, taken.kind));
            let other = x.meta.lookup(x.parent, &suffixed(CONFLICT_DIR, 1)).unwrap();
            let other = other.expect("the other directory");
            assert_eq!(other.kind, InodeKind::Dir);
            assert_eq!(
                names_in(&x.meta, other.ino),
                vec![conflict_dentry_name("f", 2, 7, x.rid.seq)]
            );
        }
    }

    fn size_to(meta: &Meta, ino: Ino, size: u64) {
        meta.setattr(ino, None, None, None, Some(size), None, None)
            .unwrap();
    }

    /// A user's size on the empty copy and the export's content, in both
    /// orders, this replica lagging: the size stays.
    #[tokio::test]
    async fn a_size_set_on_the_copy_is_kept_whichever_comes_first() {
        let lagging = || {
            let mut x = Export::new();
            x.holder = x.successor();
            x
        };
        let copy = |x: &Export, suffix: &str| {
            let name = conflict_dentry_name("f", 2, 7, x.rid.seq) + suffix;
            let found = x.holder.lookup(x.dir(), &name).unwrap();
            found.expect("copy")
        };
        // Ahead of the content.
        let x = lagging();
        assert!(x.run(At::SizedFirst, 7).await);
        assert_eq!(copy(&x, "").size, 100);
        assert_eq!(x.holder.manifest(copy(&x, "").ino).unwrap(), None);
        assert_eq!(x.holder.manifest(copy(&x, "~1").ino).unwrap(), some(EXPORT));
        // After it, its reply lost: the step is sent again.
        for size in [100, 5] {
            let x = lagging();
            assert!(!x.run(At::ReplyLost, 7).await);
            size_to(&x.holder, copy(&x, "").ino, size);
            let held = x.holder.manifest(copy(&x, "").ino).unwrap();
            x.run(At::Content, 8).await;
            assert_eq!(copy(&x, "").size, size);
            assert_eq!(x.holder.manifest(copy(&x, "").ino).unwrap(), held);
        }
    }

    /// Only the empty base asks for an unsized file.
    #[test]
    fn an_absent_base_commits_over_a_sized_file() {
        let meta = Meta::open_in_memory().unwrap();
        let ino = meta.create(ROOT_INO, "f", 0o600, 0, 0).unwrap().ino;
        size_to(&meta, ino, 100);
        let commit = |base: Option<Vec<u8>>| {
            let op = MutateOp::SetManifest {
                ino,
                base_manifest: base,
                manifest: EXPORT.to_vec(),
                size: 17,
                mtime_ns: None,
                ctime_ns: None,
            };
            execute_mutate(&meta, &op, None).map(|_| ())
        };
        assert!(matches!(
            commit(Some(Vec::new())),
            Err(constellation_meta::MetaError::Conflict)
        ));
        assert_eq!(meta.manifest(ino).unwrap(), None);
        commit(None).unwrap();
        assert_eq!(meta.getattr(ino).unwrap().unwrap().size, 17);
    }

    #[tokio::test]
    async fn a_deleted_inodes_copy_is_named_after_it() {
        let mut x = Export::new();
        let gone: Ino = (5 << 40) | 7;
        x.op = MutateOp::SetManifest {
            ino: gone,
            base_manifest: None,
            manifest: EXPORT.to_vec(),
            size: 17,
            mtime_ns: None,
            ctime_ns: None,
        };
        assert!(x.run(At::Content, 7).await);
        let dir = x.meta.lookup(ROOT_INO, CONFLICT_DIR).unwrap().expect("dir");
        assert_eq!(
            names_in(&x.meta, dir.ino),
            vec![conflict_dentry_name(
                &format!("ino-{gone}"),
                2,
                7,
                x.rid.seq
            )]
        );
        let name = &names_in(&x.meta, dir.ino)[0];
        let a = x.meta.lookup(dir.ino, name).unwrap().unwrap();
        assert_eq!((a.uid, a.gid, a.mode & 0o7777), (0, 0, 0o600));
    }

    #[tokio::test]
    async fn a_deleted_view_root_takes_no_copy() {
        let x = local_file("setattr");
        let gone = x.meta.mkdir(ROOT_INO, "gone", 0o755, 0, 0).unwrap().ino;
        x.meta.rmdir(ROOT_INO, "gone").unwrap();
        let refusal = Refusal {
            reason: "refused".into(),
            ts_unix: 7,
        };
        assert!(materialize_remote(
            &x.meta,
            &x.core(At::Content),
            &x.forward,
            2,
            seq_of(&x.meta, x.rid),
            x.rid,
            &x.op,
            &refusal,
            &[gone],
        )
        .await
        .unwrap());
        let d = x.meta.lookup(x.parent, "d").unwrap().unwrap().ino;
        let dir = x.meta.lookup(d, CONFLICT_DIR).unwrap().expect("beside");
        assert_eq!(
            names_in(&x.meta, dir.ino),
            vec![conflict_dentry_name("f", 2, 7, x.rid.seq)]
        );
    }

    /// This replica lags: the name it saw as free is another's file at the
    /// holder, whose `Exists` answer brings it here. Nothing is written into
    /// it.
    #[tokio::test]
    async fn a_file_the_replica_had_not_seen_is_not_written_into() {
        let mut x = Export::new();
        x.meta
            .mkdir(x.parent, CONFLICT_DIR, 0o700, 1000, 1000)
            .unwrap();
        x.holder = x.successor();
        let name = conflict_dentry_name("f", 2, 7, x.rid.seq);
        let theirs = x.holder.create(x.dir(), &name, 0o600, 2000, 2000);
        let theirs = theirs.unwrap().ino;
        let (sync_tx, mut sync_rx) = tokio::sync::mpsc::unbounded_channel();
        let (meta, holder) = (x.meta.clone(), x.holder.clone());
        tokio::spawn(async move {
            while let Some(req) = sync_rx.recv().await {
                let SyncRequest::Submit { op, rid, reply, .. } = req else {
                    continue;
                };
                let outcome = match execute_mutate(&holder, &op, Some(rid)) {
                    Ok(records) => {
                        meta.apply_records(&records).unwrap();
                        MutateOutcome::Accepted { epoch: 1, records }
                    }
                    Err(e) => {
                        // As the holder's answer installs what is there.
                        meta.apply_records(&records(&holder)).unwrap();
                        constellation_authority::refused_outcome(&e)
                    }
                };
                let _ = reply.send(ClientReply::Outcome(outcome));
            }
        });
        assert!(run_on(&x, sync_tx).await);
        assert_eq!(x.holder.manifest(theirs).unwrap(), None);
        let beside = x.holder.lookup(x.dir(), &format!("{name}~1")).unwrap();
        let beside = beside.expect("the next name").ino;
        assert_eq!(x.holder.manifest(beside).unwrap(), some(EXPORT));
    }

    fn seq_of(meta: &Meta, rid: Rid) -> u64 {
        let queue = meta.pending_replays().unwrap();
        queue
            .iter()
            .find(|q| q.rid == rid)
            .map_or(0, |q| q.queue_seq)
    }

    /// An empty local file `vol/f` with xattrs, and a refused entry about it:
    /// a copy with xattrs and no content.
    fn empty_file_with_xattrs() -> Export {
        let mut x = Export::new();
        let ino = x.meta.create(x.parent, "f", 0o640, 1000, 1000).unwrap().ino;
        set_xattrs(&x.meta, ino);
        x.op = MutateOp::Setattr {
            ino,
            mode: Some(0o600),
            uid: None,
            gid: None,
            size: None,
            atime_ns: None,
            mtime_ns: None,
        };
        x
    }

    /// A lagging replica's free name is another's file at the holder, or an
    /// earlier marker was replaced: no xattr is put on it.
    #[tokio::test]
    async fn no_xattr_goes_on_a_file_this_export_did_not_make() {
        for (uid, mode) in [(2000, 0o600), (1000, 0o640)] {
            let mut x = empty_file_with_xattrs();
            x.meta
                .mkdir(x.parent, CONFLICT_DIR, 0o700, 1000, 1000)
                .unwrap();
            x.holder = x.successor();
            let name = conflict_dentry_name("f", 2, 7, x.rid.seq);
            let theirs = x.holder.create(x.dir(), &name, mode, uid, 1000);
            let theirs = theirs.unwrap().ino;
            let (sync_tx, mut sync_rx) = tokio::sync::mpsc::unbounded_channel();
            let (meta, holder) = (x.meta.clone(), x.holder.clone());
            tokio::spawn(async move {
                while let Some(req) = sync_rx.recv().await {
                    let SyncRequest::Submit { op, rid, reply, .. } = req else {
                        continue;
                    };
                    let outcome = match execute_mutate(&holder, &op, Some(rid)) {
                        Ok(records) => {
                            meta.apply_records(&records).unwrap();
                            MutateOutcome::Accepted { epoch: 1, records }
                        }
                        Err(e) => {
                            meta.apply_records(&records(&holder)).unwrap();
                            constellation_authority::refused_outcome(&e)
                        }
                    };
                    let _ = reply.send(ClientReply::Outcome(outcome));
                }
            });
            assert!(run_on(&x, sync_tx).await);
            assert_eq!(xattrs_of(&x.holder, theirs).unwrap(), Vec::new(), "{uid}");
            let beside = x.holder.lookup(x.dir(), &format!("{name}~1")).unwrap();
            let beside = beside.expect("the next name").ino;
            assert_eq!(xattrs_of(&x.holder, beside).unwrap(), xattrs(), "{uid}");
        }
    }

    /// The name is taken over between the create's acceptance and the look:
    /// what is there was not made here.
    #[tokio::test]
    async fn a_name_retaken_after_the_create_is_not_written_into() {
        let x = Export::new();
        let (sync_tx, mut sync_rx) = tokio::sync::mpsc::unbounded_channel();
        let meta = x.meta.clone();
        let theirs = Arc::new(std::sync::Mutex::new(None));
        let made = theirs.clone();
        tokio::spawn(async move {
            while let Some(req) = sync_rx.recv().await {
                let SyncRequest::Submit { op, rid, reply, .. } = req else {
                    continue;
                };
                let records = execute_mutate(&meta, &op, Some(rid)).unwrap();
                if let MutateOp::Create { parent, name, .. } = &op {
                    let mut theirs = made.lock().unwrap();
                    if theirs.is_none() {
                        meta.unlink(*parent, name).unwrap();
                        let other = meta.create(*parent, name, 0o600, 2000, 2000);
                        *theirs = Some(other.unwrap().ino);
                    }
                }
                let outcome = MutateOutcome::Accepted { epoch: 1, records };
                let _ = reply.send(ClientReply::Outcome(outcome));
            }
        });
        assert!(run_on(&x, sync_tx).await);
        let theirs = theirs.lock().unwrap().expect("retaken");
        assert_eq!(x.meta.manifest(theirs).unwrap(), None);
        assert_eq!(x.copies()[1].1, some(EXPORT));
    }

    #[tokio::test]
    async fn two_rows_of_one_rid_are_told_apart() {
        let x = Export::new();
        let first = seq_of(&x.meta, x.rid);
        let later = Refusal {
            reason: "refused".into(),
            ts_unix: 9,
        };
        x.meta
            .queue_refused_replay(x.rid, &x.op, later.clone())
            .unwrap();
        let second = x
            .meta
            .pending_replays()
            .unwrap()
            .into_iter()
            .find(|q| q.queue_seq != first)
            .expect("the second row")
            .queue_seq;
        let core = x.core(At::Content);
        assert!(
            attempt_conflict_copy(
                &x.meta,
                &core,
                &x.forward,
                2,
                second,
                x.rid,
                &x.op,
                &later,
                &[],
            )
            .await
        );
        assert_eq!(x.copies()[0].0, conflict_dentry_name("f", 2, 9, x.rid.seq));
    }

    /// Another's directory, or one others can enter, is not used: the copy
    /// goes under the next name, and past the numbered names under one of its
    /// own, found again.
    #[tokio::test]
    async fn only_a_conflict_directory_of_ours_is_used() {
        for (uid, mode) in [(2000, 0o700), (1000, 0o750), (1000, 0o777)] {
            let x = Export::new();
            let theirs = x.meta.mkdir(x.parent, CONFLICT_DIR, mode, uid, 1000);
            let theirs = theirs.unwrap().ino;
            assert!(x.run(At::Content, 7).await);
            assert_eq!(
                names_in(&x.meta, theirs),
                Vec::<String>::new(),
                "{uid} {mode}"
            );
            let other = x.meta.lookup(x.parent, &suffixed(CONFLICT_DIR, 1)).unwrap();
            assert_eq!(names_in(&x.meta, other.expect("next").ino).len(), 1);
        }
        let x = Export::new();
        for n in 0..=SUFFIX_CAP {
            x.meta
                .mkdir(x.parent, &suffixed(CONFLICT_DIR, n), 0o777, 2000, 2000)
                .unwrap();
        }
        assert!(!x.run(At::Crash, 7).await);
        for ts in [8, 9] {
            assert!(x.run(At::Content, ts).await);
        }
        let ours: Vec<String> = names_in(&x.meta, x.parent)
            .into_iter()
            .filter(|n| n.starts_with(&format!("{CONFLICT_DIR}~x")))
            .collect();
        assert_eq!(ours.len(), 1, "{ours:?}");
        let dir = x.meta.lookup(x.parent, &ours[0]).unwrap().unwrap();
        assert_eq!(names_in(&x.meta, dir.ino).len(), 1);
    }

    /// Every content step refused: one attempt makes a bounded number of
    /// files and leaves the entry queued.
    #[tokio::test]
    async fn an_attempt_takes_a_bounded_number_of_new_names() {
        let x = Export::new();
        let (sync_tx, mut sync_rx) = tokio::sync::mpsc::unbounded_channel();
        let meta = x.meta.clone();
        tokio::spawn(async move {
            let mut steps = 0;
            while let Some(req) = sync_rx.recv().await {
                let SyncRequest::Submit { op, rid, reply, .. } = req else {
                    continue;
                };
                steps += 1;
                // Unbounded, this would not end: stop answering.
                if steps > 4 * SUFFIX_CAP {
                    continue;
                }
                if let MutateOp::SetManifest { ino, .. } = &op {
                    write(&meta, *ino, USER);
                }
                let outcome = match execute_mutate(&meta, &op, Some(rid)) {
                    Ok(records) => MutateOutcome::Accepted { epoch: 1, records },
                    Err(e) => constellation_authority::refused_outcome(&e),
                };
                let _ = reply.send(ClientReply::Outcome(outcome));
            }
        });
        assert!(!run_on(&x, sync_tx).await);
        let want = (SUFFIX_CAP + 1 + FRESH_CAP) as usize;
        assert_eq!(x.copies().len(), want);
    }

    #[tokio::test]
    async fn a_deleted_inodes_copy_takes_its_queued_creates_place() {
        let mut x = Export::new();
        let gone: Ino = (5 << 40) | 7;
        let create = MutateOp::Create {
            parent: x.parent,
            name: "n".into(),
            ino: gone,
            mode: 0o644,
            uid: 1000,
            gid: 1001,
        };
        let refusal = Refusal {
            reason: "refused".into(),
            ts_unix: 7,
        };
        let other = Rid { seq: 12, ..x.rid };
        x.meta
            .queue_refused_replay(other, &create, refusal)
            .unwrap();
        x.op = MutateOp::SetManifest {
            ino: gone,
            base_manifest: None,
            manifest: EXPORT.to_vec(),
            size: 17,
            mtime_ns: None,
            ctime_ns: None,
        };
        assert!(x.run(At::Content, 7).await);
        let name = conflict_dentry_name("n", 2, 7, x.rid.seq);
        assert_eq!(x.copies(), vec![(name.clone(), some(EXPORT))]);
        let a = x.meta.lookup(x.dir(), &name).unwrap().unwrap();
        assert_eq!((a.uid, a.gid, a.mode & 0o7777), (1000, 1001, 0o600));
    }

    #[tokio::test]
    async fn a_deleted_inodes_copy_takes_the_place_of_its_create_set_aside() {
        let mut x = Export::new();
        let gone: Ino = (5 << 40) | 7;
        let refusal = Refusal {
            reason: "refused".into(),
            ts_unix: 7,
        };
        let create = MutateOp::Create {
            parent: x.parent,
            name: "n".into(),
            ino: gone,
            mode: 0o644,
            uid: 1000,
            gid: 1001,
        };
        let other = Rid { seq: 12, ..x.rid };
        x.meta
            .queue_refused_replay(other, &create, refusal.clone())
            .unwrap();
        x.meta
            .set_replay_aside(seq_of(&x.meta, other), refusal)
            .unwrap();
        x.op = MutateOp::SetManifest {
            ino: gone,
            base_manifest: None,
            manifest: EXPORT.to_vec(),
            size: 17,
            mtime_ns: None,
            ctime_ns: None,
        };
        assert!(x.run(At::Content, 7).await);
        let name = conflict_dentry_name("n", 2, 7, x.rid.seq);
        assert_eq!(x.copies(), vec![(name.clone(), some(EXPORT))]);
        let a = x.meta.lookup(x.dir(), &name).unwrap().unwrap();
        assert_eq!((a.uid, a.gid, a.mode & 0o7777), (1000, 1001, 0o600));
    }

    /// The create and the write of a file are both refused. Copies are made in
    /// the order of the queue, and an entry leaves it when its copy is there: the
    /// create's is gone when the content's turn comes. The user finds the content
    /// under the file's name, as its owner, all the same.
    #[tokio::test]
    async fn a_contents_copy_keeps_the_place_of_a_create_that_was_copied_before_it() {
        let mut x = Export::new();
        let gone: Ino = (5 << 40) | 7;
        let refusal = || Refusal {
            reason: "refused".into(),
            ts_unix: 7,
        };
        let write_rid = x.rid;
        x.meta
            .forget_replay(seq_of(&x.meta, write_rid))
            .expect("the harness's own entry");
        let create = MutateOp::Create {
            parent: x.parent,
            name: "n".into(),
            ino: gone,
            mode: 0o644,
            uid: 1000,
            gid: 1001,
        };
        let write = MutateOp::SetManifest {
            ino: gone,
            base_manifest: None,
            manifest: EXPORT.to_vec(),
            size: 17,
            mtime_ns: None,
            ctime_ns: None,
        };
        let create_rid = Rid {
            seq: write_rid.seq + 1,
            ..write_rid
        };
        for (rid, op) in [(create_rid, create), (write_rid, write)] {
            x.meta.queue_refused_replay(rid, &op, refusal()).unwrap();
        }
        for q in x.meta.pending_replays().unwrap() {
            (x.rid, x.op) = (q.rid, q.op);
            assert!(x.run(At::Content, 7).await);
            // (`Core::on_conflict_copy_done`.)
            x.meta.forget_replay(q.queue_seq).unwrap();
        }
        let mut found = Vec::new();
        for parent in [x.parent, ROOT_INO] {
            let Some(dir) = x.meta.lookup(parent, CONFLICT_DIR).unwrap() else {
                continue;
            };
            for e in x.meta.readdir(dir.ino).unwrap() {
                let a = x.meta.getattr(e.ino).unwrap().unwrap();
                let content = x.meta.manifest(e.ino).unwrap();
                if content.is_some() {
                    let owner = (a.uid, a.gid, a.mode & 0o7777);
                    found.push((parent, e.name, owner, content));
                }
            }
        }
        let name = conflict_dentry_name("n", 2, 7, write_rid.seq);
        let want = (x.parent, name, (1000, 1001, 0o600), some(EXPORT));
        assert_eq!(found, vec![want]);
    }

    /// Only the queued writes of the file that the create made, only while it is
    /// not there, and never over a place that is already chosen.
    #[test]
    fn a_creates_place_is_left_to_its_own_files_writes_only() {
        for exists in [false, true] {
            let meta = Meta::open_in_memory().unwrap();
            meta.set_node_prefix(2).unwrap();
            let there = meta.create(ROOT_INO, "n", 0o644, 1000, 1001).unwrap().ino;
            let ino = if exists { there } else { (5 << 40) | 7 };
            let create = MutateOp::Create {
                parent: ROOT_INO,
                name: "n".into(),
                ino,
                mode: 0o644,
                uid: 1000,
                gid: 1001,
            };
            let write = |ino| MutateOp::SetManifest {
                ino,
                base_manifest: None,
                manifest: EXPORT.to_vec(),
                size: 17,
                mtime_ns: None,
                ctime_ns: None,
            };
            let refusal = Refusal {
                reason: "refused".into(),
                ts_unix: 7,
            };
            let rid = |seq| Rid {
                seq,
                ..forward_rid()
            };
            let ops = [write(ino), write(ino), write((5 << 40) | 8)];
            for (seq, op) in (1..).zip(&ops) {
                meta.queue_refused_replay(rid(seq), op, refusal.clone())
                    .unwrap();
            }
            let place = |seq| {
                let queue_seq = seq_of(&meta, rid(seq));
                meta.replay_destination(queue_seq).unwrap()
            };
            let chosen = ReplayDestination {
                parent: ROOT_INO,
                name: "chosen".into(),
                owner: None,
            };
            meta.set_replay_destination(seq_of(&meta, rid(2)), &chosen)
                .unwrap();
            let copy = conflict_copy(&meta, &create).unwrap().unwrap();
            leave_place(&meta, &create, &copy).unwrap();
            let left = (!exists).then(|| destination_of(&copy));
            assert_eq!(place(1), left);
            assert_eq!(place(2), Some(chosen));
            assert_eq!(place(3), None);
        }
    }

    /// Nothing but files and symlinks is copied from an inode or a special
    /// node's create, and never as an empty regular file.
    #[tokio::test]
    async fn a_directory_or_special_file_is_not_copied_as_a_file() {
        let fifo = InodeKind::Fifo.as_u8();
        for case in ["mknod", "setattr-dir", "setattr-fifo", "link-fifo", "gone"] {
            let mut x = Export::new();
            let node = |meta: &Meta, parent| {
                let ino = meta.allocate_ino(parent).unwrap();
                meta.mknod_at(
                    parent,
                    "p",
                    ino,
                    InodeKind::Fifo,
                    0o600,
                    1000,
                    1000,
                    Default::default(),
                )
                .unwrap();
                ino
            };
            let setattr = |ino| MutateOp::Setattr {
                ino,
                mode: Some(0o600),
                uid: None,
                gid: None,
                size: None,
                atime_ns: None,
                mtime_ns: None,
            };
            x.op = match case {
                "mknod" => MutateOp::Mknod {
                    parent: x.parent,
                    name: "p".into(),
                    ino: (5 << 40) | 7,
                    kind: fifo,
                    mode: 0o600,
                    uid: 1000,
                    gid: 1000,
                    rdev: Default::default(),
                },
                "setattr-dir" => setattr(x.parent),
                "setattr-fifo" => setattr(node(&x.meta, x.parent)),
                "link-fifo" => MutateOp::Link {
                    ino: node(&x.meta, x.parent),
                    parent: x.parent,
                    name: "q".into(),
                },
                _ => setattr((5 << 40) | 7),
            };
            assert!(x.run(At::Content, 7).await, "{case}");
            for dir in [ROOT_INO, x.parent] {
                assert!(
                    x.meta.lookup(dir, CONFLICT_DIR).unwrap().is_none(),
                    "{case}"
                );
            }
        }
    }

    /// The driver forgets an entry only on `true`.
    #[tokio::test]
    async fn a_failed_attempt_is_not_reported_done() {
        let x = local_file("setattr");
        let refusal = Refusal {
            reason: "refused".into(),
            ts_unix: 7,
        };
        let attempt = || async {
            let core = x.core(At::Content);
            let seq = seq_of(&x.meta, x.rid);
            attempt_conflict_copy(
                &x.meta,
                &core,
                &x.forward,
                2,
                seq,
                x.rid,
                &x.op,
                &refusal,
                &[],
            )
            .await
        };
        constellation_meta::fail_reads_on_this_thread_for_tests("manifest", 0, 1);
        assert!(!attempt().await);
        assert_eq!(x.meta.pending_replays().unwrap().len(), 1);
        assert!(attempt().await);
    }

    #[test]
    fn an_empty_manifest_is_not_committed() {
        let meta = Meta::open_in_memory().unwrap();
        let ino = meta.create(ROOT_INO, "f", 0o600, 0, 0).unwrap().ino;
        let op = MutateOp::SetManifest {
            ino,
            base_manifest: None,
            manifest: Vec::new(),
            size: 0,
            mtime_ns: None,
            ctime_ns: None,
        };
        assert!(matches!(
            execute_mutate(&meta, &op, None),
            Err(constellation_meta::MetaError::Invalid(_))
        ));
        assert_eq!(meta.manifest(ino).unwrap(), None);
        let published = meta.publish_file(ROOT_INO, "p", 77, 0o600, 0, 0, 0, b"", 0, &[], false);
        assert!(matches!(
            published,
            Err(constellation_meta::MetaError::Invalid(_))
        ));
    }

    /// A write between the read of a file's size and of its manifest: the
    /// copy is one version or the other, never one's size with the other's
    /// content.
    #[test]
    fn a_setattrs_copy_is_of_one_version() {
        let meta = Arc::new(Meta::open_in_memory().unwrap());
        let f = meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
        meta.set_manifest(f, b"old", 3).unwrap();
        let chmod = MutateOp::Setattr {
            ino: f,
            mode: Some(0o600),
            uid: None,
            gid: None,
            size: None,
            atime_ns: None,
            mtime_ns: None,
        };
        let ran = std::rc::Rc::new(std::cell::Cell::new(false));
        let (writer, done) = (meta.clone(), ran.clone());
        constellation_meta::run_before_read_on_this_thread_for_tests(
            "manifest",
            Box::new(move || {
                writer.set_manifest(f, b"newer", 5).unwrap();
                done.set(true);
            }),
        );
        let copy = conflict_copy(&meta, &chmod).unwrap().unwrap();
        assert!(ran.get(), "nothing was written between the reads");
        let (manifest, size) = copy.manifest.unwrap();
        assert!(
            [(&b"old"[..], 3), (&b"newer"[..], 5)].contains(&(&manifest[..], size)),
            "mixed: {manifest:?} of {size}"
        );
    }
}
