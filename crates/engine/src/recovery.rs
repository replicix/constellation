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
use constellation_authority::{ClientReply, Policy};
use constellation_fs_core::types::ROOT_INO;
use constellation_fs_core::{Ino, InodeKind};
use constellation_meta::reintegrate::{conflict_dentry_name, CONFLICT_DIR};
use constellation_meta::{Meta, MetaStore, MutateOp, MutateOutcome, Refusal, Rid};
use constellation_types::Code;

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

/// What a refused op's conflict copy looks like: under which directory,
/// named what, a directory or a file, with which manifest, and whose:
/// `owner` is the source's `(uid, gid, mode)` (the op's, or the inode's),
/// `None` when it is unknown.
struct ConflictCopy {
    parent: Ino,
    name: String,
    dir: bool,
    manifest: Option<(Vec<u8>, u64)>,
    owner: Option<(u32, u32, u32)>,
}

/// The conflict copy for `op`, mirroring `reintegrate::materialize`'s
/// choices. `None` for ops that leave nothing worth copying (a rename, an
/// xattr edit, an atime batch): those are counted and logged only. `Err`:
/// the copy cannot be made whole now; the entry stays queued and is tried
/// again, for its copy is what is left of the op.
fn conflict_copy(meta: &Meta, op: &MutateOp) -> anyhow::Result<Option<ConflictCopy>> {
    let at_ino = |ino: Ino, manifest: Option<(Vec<u8>, u64)>| -> anyhow::Result<ConflictCopy> {
        let parent = meta.parent_of(ino)?.unwrap_or(ROOT_INO);
        let path = meta.path_of(ino)?;
        // (No name: the inode is gone, or unlinked. Its path is the root's.)
        let name = match path.rsplit('/').next() {
            Some(name) if !name.is_empty() => name.to_string(),
            _ => format!("ino-{ino}"),
        };
        let owner = meta.getattr(ino)?.map(|a| (a.uid, a.gid, a.mode));
        Ok(ConflictCopy {
            parent,
            name,
            dir: false,
            manifest,
            owner,
        })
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
            dir: true,
            manifest: None,
            owner: Some((*uid, *gid, *mode)),
        },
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
            dir: false,
            manifest: None,
            owner: Some((*uid, *gid, *mode)),
        },
        MutateOp::Symlink {
            parent,
            name,
            uid,
            gid,
            ..
        } => ConflictCopy {
            parent: *parent,
            name: name.clone(),
            dir: false,
            manifest: None,
            owner: Some((*uid, *gid, 0o600)),
        },
        MutateOp::Link { parent, name, ino } => ConflictCopy {
            parent: *parent,
            name: name.clone(),
            dir: false,
            manifest: None,
            owner: meta.getattr(*ino)?.map(|a| (a.uid, a.gid, a.mode)),
        },
        MutateOp::Publish {
            parent,
            name,
            manifest,
            size,
            mode,
            uid,
            gid,
            ..
        } => ConflictCopy {
            parent: *parent,
            name: name.clone(),
            dir: false,
            manifest: Some((manifest.clone(), *size)),
            owner: Some((*uid, *gid, *mode)),
        },
        MutateOp::SetManifest {
            ino,
            manifest,
            size,
            ..
        } => at_ino(*ino, Some((manifest.clone(), *size)))?,
        MutateOp::Setattr { ino, .. } => {
            let size = meta.getattr(*ino)?.map_or(0, |a| a.size);
            at_ino(*ino, meta.manifest(*ino)?.map(|m| (m, size)))?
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

/// The op that creates `copy` under `dir` as `dest` (its manifest, if
/// any, is a second step). The copy belongs to the source's owner and
/// keeps only its owner's permission bits (`mode & 0o700`): it holds the
/// source's content, but no longer sits under the source's ancestors,
/// which may have been all that kept other users out. An unknown owner
/// gives `root`, `0600` (`0700` for a directory).
fn copy_op(meta: &Meta, copy: &ConflictCopy, dir: Ino, dest: &str) -> anyhow::Result<MutateOp> {
    let ino = meta.allocate_ino(dir)?;
    let (uid, gid, mode) = copy.owner.unwrap_or((0, 0, 0o700));
    let perm = mode & 0o700;
    Ok(if copy.dir {
        MutateOp::Mkdir {
            parent: dir,
            name: dest.to_string(),
            ino,
            mode: perm,
            uid,
            gid,
        }
    } else {
        MutateOp::Create {
            parent: dir,
            name: dest.to_string(),
            ino,
            mode: perm,
            uid,
            gid,
        }
    })
}

/// The conflict directory under `parent`: `0700`, owned by `parent`'s
/// owner (the volume's owner for a subtree view's root; `root` for the
/// filesystem root), so a copy is reachable by whoever owns the place
/// it was put in and by nobody else.
fn conflict_dir_op(meta: &Meta, parent: Ino) -> anyhow::Result<MutateOp> {
    let (uid, gid) = meta
        .getattr(parent)?
        .map(|a| (a.uid, a.gid))
        .unwrap_or((0, 0));
    Ok(MutateOp::Mkdir {
        parent,
        name: CONFLICT_DIR.to_string(),
        ino: meta.allocate_ino(parent)?,
        mode: 0o700,
        uid,
        gid,
    })
}

fn lookup_ino(meta: &Meta, parent: Ino, name: &str) -> anyhow::Result<Option<Ino>> {
    Ok(meta.lookup(parent, name)?.map(|a| a.ino))
}

/// The time the refusal of `rid` was recorded, which names its copy: the
/// same on every attempt, across restarts ([`Refusal`]). `None`: no queued
/// replay of the rid.
fn refused_at(meta: &Meta, rid: Rid) -> anyhow::Result<Option<i64>> {
    Ok(meta
        .pending_replays()?
        .into_iter()
        .find(|q| q.rid == rid)
        .and_then(|q| q.refused)
        .map(|r| r.ts_unix))
}

/// What an existing entry at one of a copy's names means for the export.
#[derive(Debug, PartialEq, Eq)]
enum Found {
    /// It holds the export: nothing to do.
    Done,
    /// A file nothing was written into yet: the content goes here.
    Unwritten,
    /// Something else is there (a user's edit): left alone.
    Taken,
}

fn inspect(meta: &Meta, copy: &ConflictCopy, ino: Ino) -> anyhow::Result<Found> {
    let Some(attr) = meta.getattr(ino)? else {
        anyhow::bail!("conflict copy inode {ino} is gone");
    };
    let kind = if copy.dir {
        InodeKind::Dir
    } else {
        InodeKind::File
    };
    if attr.kind != kind {
        return Ok(Found::Taken);
    }
    let Some((manifest, _)) = &copy.manifest else {
        return Ok(Found::Done);
    };
    Ok(match meta.manifest(ino)? {
        Some(current) if current == *manifest => Found::Done,
        None if attr.size == 0 => Found::Unwritten,
        _ => Found::Taken,
    })
}

/// The outcome of one step of a copy.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Step {
    Done,
    /// The content's base check refused it: the file was written first.
    Written,
    NotYet,
}

/// Two steps, not one `Publish`: only a `SetManifest`'s forward names the
/// chunks still pending on this node (`forwarded_pending_chunks`), which the
/// holder waits for. A name is no proof of what is under it (a node restored
/// from an older state may reuse it), so an entry's content is compared.
///
/// Make `op`'s conflict copy. `Ok(true)`: the export exists (or there was
/// nothing to export). An attempt may repeat an earlier one that got any
/// distance (the replay entry is forgotten only after `Ok(true)`), and the
/// user may have used the copy since: nothing here replaces what a file
/// holds. The names tried are `dest`, `dest~1`, `dest~2`, ...: an attempt
/// stops at the first that holds the export or can take it, so only a
/// copy changed, renamed or removed in between leads to another file.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn materialize_remote(
    meta: &Meta,
    sync_tx: &tokio::sync::mpsc::UnboundedSender<SyncRequest>,
    forward: &ForwardState,
    node_id: u64,
    rid: Rid,
    op: &MutateOp,
    refusal: &Refusal,
    roots: &[Ino],
) -> anyhow::Result<bool> {
    let Some(copy) = conflict_copy(meta, op)? else {
        return Ok(true);
    };
    let copy = under_view_root(meta, copy, roots)?;
    // Each step is a system-generated op with its own rid: an entry that
    // already exists (an earlier interrupted attempt, or another node's
    // conflict directory) is inspected like any other.
    let step = |op: MutateOp| async move {
        match submit(sync_tx, op, forward.next_system_rid(node_id)).await {
            Some(MutateOutcome::Accepted { .. })
            | Some(MutateOutcome::Exists { .. })
            | Some(MutateOutcome::Errno(Code::Exists)) => Step::Done,
            Some(MutateOutcome::Conflict { .. }) => Step::Written,
            Some(other) => {
                // The caller logs (with backoff) when a copy keeps failing.
                tracing::debug!(?other, "conflict copy step not accepted yet");
                Step::NotYet
            }
            None => Step::NotYet,
        }
    };
    if lookup_ino(meta, copy.parent, CONFLICT_DIR)?.is_none()
        && step(conflict_dir_op(meta, copy.parent)?).await != Step::Done
    {
        return Ok(false);
    }
    let Some(dir) = lookup_ino(meta, copy.parent, CONFLICT_DIR)? else {
        return Ok(false);
    };
    let ts_unix = refused_at(meta, rid)?.unwrap_or(refusal.ts_unix);
    let base = conflict_dentry_name(&copy.name, node_id, ts_unix, rid.seq);
    let mut dest = base.clone();
    let mut other = 0u64;
    loop {
        if lookup_ino(meta, dir, &dest)?.is_none()
            && step(copy_op(meta, &copy, dir, &dest)?).await != Step::Done
        {
            return Ok(false);
        }
        let Some(ino) = lookup_ino(meta, dir, &dest)? else {
            return Ok(false);
        };
        match inspect(meta, &copy, ino)? {
            Found::Done => break,
            Found::Taken => {}
            Found::Unwritten => {
                let Some((manifest, size)) = &copy.manifest else {
                    break;
                };
                // The empty base matches no manifest, so the holder takes
                // this only over a file that has none (or has this one):
                // a write it saw first is never replaced, here or when
                // this step's own record is replayed.
                let set = MutateOp::SetManifest {
                    ino,
                    base_manifest: Some(Vec::new()),
                    manifest: manifest.clone(),
                    size: *size,
                    mtime_ns: None,
                    ctime_ns: None,
                };
                match step(set).await {
                    Step::Done => break,
                    Step::Written => {}
                    Step::NotYet => return Ok(false),
                }
            }
        }
        other += 1;
        dest = format!("{base}~{other}");
    }
    tracing::error!(
        path = %format!("{CONFLICT_DIR}/{dest}"),
        reason = %refusal.reason,
        "stranded op materialized as a conflict copy"
    );
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use constellation_meta::execute_mutate;
    use std::sync::Arc;

    /// A refusal, answered as the holder answers it.
    fn stand_in_refusal(e: constellation_meta::MetaError) -> MutateOutcome {
        match e {
            constellation_meta::MetaError::Conflict => MutateOutcome::Conflict { manifest: None },
            e => MutateOutcome::Errno(e.code()),
        }
    }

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
                            Err(e) => stand_in_refusal(e),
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
        assert!(materialize_remote(
            &meta,
            &sync_tx,
            &forward,
            2,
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
            forward_rid(),
            &rename,
            &refusal,
            &[]
        )
        .await
        .unwrap());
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
                        Err(e) => stand_in_refusal(e),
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
            assert!(materialize_remote(
                &meta,
                &sync_tx,
                &forward,
                2,
                rid(seq),
                &publish(77, &[]),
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
        for (seq, op) in [(1, &create), (2, &link)] {
            assert!(materialize_remote(
                &meta,
                &sync_tx,
                &forward,
                2,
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
        assert_eq!((a.uid, a.mode & 0o7777), (0, 0o700));
        // No lock: beside the file, as before.
        assert!(
            materialize_remote(&meta, &sync_tx, &forward, 2, rid(3), &create, &refusal, &[])
                .await
                .unwrap()
        );
        let beside = meta.lookup(heads, CONFLICT_DIR).unwrap().expect("beside");
        assert!(meta
            .lookup(beside.ino, &conflict_dentry_name("master.lock", 2, 7, 3))
            .unwrap()
            .is_some());
    }

    /// A stranded manifest commit of `vol/f`, queued refused at time 7 and
    /// exported by attempts that each see a later clock, as the driver's do.
    struct Export {
        meta: Arc<Meta>,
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
        /// A user writes the still-empty copy just ahead of it.
        UserFirst,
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
                meta,
                forward: ForwardState::new(1),
                parent,
                op,
                rid,
            }
        }

        fn core(&self, mut at: At) -> tokio::sync::mpsc::UnboundedSender<SyncRequest> {
            let (sync_tx, mut sync_rx) = tokio::sync::mpsc::unbounded_channel();
            let meta = self.meta.clone();
            tokio::spawn(async move {
                while let Some(req) = sync_rx.recv().await {
                    let SyncRequest::Submit { op, rid, reply, .. } = req else {
                        continue;
                    };
                    if let MutateOp::SetManifest { ino, .. } = &op {
                        match std::mem::replace(&mut at, At::Content) {
                            At::Content => {}
                            At::Crash => continue,
                            At::UserFirst => write(&meta, *ino, USER),
                        }
                    }
                    let outcome = match execute_mutate(&meta, &op, Some(rid)) {
                        Ok(records) => MutateOutcome::Accepted { epoch: 1, records },
                        Err(e) => stand_in_refusal(e),
                    };
                    let _ = reply.send(ClientReply::Outcome(outcome));
                }
            });
            sync_tx
        }

        async fn run(&self, at: At, ts_unix: i64) -> bool {
            let refusal = Refusal {
                reason: "refused".into(),
                ts_unix,
            };
            materialize_remote(
                &self.meta,
                &self.core(at),
                &self.forward,
                2,
                self.rid,
                &self.op,
                &refusal,
                &[],
            )
            .await
            .unwrap()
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
        for ts in [7, 8] {
            assert!(x.run(At::Content, ts).await);
        }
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
        let next = x.meta.lookup(x.dir(), &format!("{name}~1")).unwrap();
        assert_eq!(
            x.meta.manifest(next.expect("next name").ino).unwrap(),
            some(EXPORT)
        );
    }

    /// The content step's record names a base no file state equals, so a
    /// replay of it (the writer deposed before it shipped) is refused over
    /// a file written since, instead of replacing it.
    #[tokio::test]
    async fn the_content_steps_record_refuses_a_file_written_since() {
        let x = Export::new();
        assert!(x.run(At::Content, 7).await);
        let base = x
            .meta
            .peek_journal_after(0)
            .unwrap()
            .into_iter()
            .find_map(|(_, r)| match r {
                constellation_meta::LogRecord::WriteManifest { base_manifest, .. } => {
                    Some(base_manifest)
                }
                _ => None,
            })
            .expect("the content's record");
        assert_eq!(base, some(b""));
    }
}
