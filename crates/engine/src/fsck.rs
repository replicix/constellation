//! Offline-capable filesystem consistency checking (DESIGN.md §10, §14).
//!
//! Detection is always non-destructive. `--repair` performs only repairs
//! with an unambiguous safe action; missing content without a cache copy is
//! reported as loss and never converted into a shorter manifest.

use crate::gc;
use anyhow::{Context, Result};
use constellation_control::proto::types::{GcStatus, GcWaiting};
use constellation_fs_core::manifest::{decode_chunk_list, ChunkInfo, Manifest};
use constellation_meta::Meta;
use constellation_store_s3::{GcJournalEntry, LogStore};
use futures::TryStreamExt;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutPayload};
use replicix_chunkfmt::ChunkHash;
use replicix_chunkfmt::CompressionSetting;
use replicix_objcas::LeaseMode;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::HashSet;
use std::sync::Arc;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FsckIssue {
    pub class: String,
    pub key: Option<String>,
    pub detail: String,
    pub repaired: bool,
    pub unrepairable: bool,
}

/// Deserializable so `run_fsck_cli` can decode the daemon's `FsckReport`
/// back from the control socket's JSON, the same round-trip `GcReport`
/// makes (plan 29 M3a).
#[derive(Debug, Serialize, Deserialize)]
pub struct FsckReport {
    pub clean: bool,
    pub repair_requested: bool,
    pub issues: Vec<FsckIssue>,
    /// Unreferenced chunks and snapshot objects that GC may not delete
    /// (ADR-95): a cost, not a fault, so not in `issues`.
    #[serde(default)]
    pub waiting_orphans: GcWaiting,
}

/// Issues that say something was not looked at: the run is no success.
const NOT_CHECKED: [&str; 3] = [
    "segment_not_checked",
    "segment_vanished",
    "orphan_check_not_run",
];

impl FsckReport {
    pub fn exit_code(&self) -> i32 {
        if self.issues.iter().any(|issue| issue.unrepairable) {
            3
        } else if self
            .issues
            .iter()
            .any(|issue| NOT_CHECKED.contains(&issue.class.as_str()))
        {
            1
        } else if self.repair_requested && self.issues.iter().any(|issue| issue.repaired) {
            2
        } else if self.issues.is_empty() {
            0
        } else {
            1
        }
    }
}

/// `tail`: how the orphan check catches `meta` up with the log; the node that serves it
/// has its sync task do that ([`gc::GcTail::Daemon`]).
#[allow(clippy::too_many_arguments)]
pub async fn run(
    store: Arc<dyn ObjectStore>,
    chunks: Arc<constellation_store_s3::ChunkStore>,
    logs: &LogStore,
    meta: Arc<Meta>,
    state_dir: Option<&std::path::Path>,
    compression: CompressionSetting,
    lease_mode: LeaseMode,
    repair: bool,
    tail: &gc::GcTail,
) -> Result<FsckReport> {
    let mut issues = Vec::new();
    check_manifest_refs(
        &store,
        &chunks,
        &meta,
        state_dir,
        compression,
        repair,
        &mut issues,
    )
    .await?;
    check_metadata_objects(&store, logs, repair, &mut issues).await?;
    check_metadata_tree(logs, &meta, state_dir, &mut issues).await?;
    check_leases(&store, lease_mode, &mut issues).await?;
    check_cache_cruft(state_dir, repair, &mut issues)?;
    check_gc_journal(&store, &meta, &mut issues).await?;

    check_quarantine(&store, logs, &mut issues).await?;
    let orphan_report = match gc::run(store, chunks, meta, lease_mode, !repair, None, tail).await {
        Ok(report) => report,
        // The orphan pass replays the log, so a segment reported above can
        // stop it. The report must still reach the operator.
        Err(error)
            if issues
                .iter()
                .any(|i| i.class == "invalid_segment" || i.class == "segment_not_checked") =>
        {
            issues.push(FsckIssue {
                class: "orphan_check_not_run".into(),
                key: None,
                detail: format!("not checked: {error:#}"),
                repaired: false,
                unrepairable: false,
            });
            return Ok(FsckReport {
                clean: false,
                repair_requested: repair,
                issues,
                waiting_orphans: GcWaiting::default(),
            });
        }
        Err(error) => return Err(error),
    };
    for mark in orphan_report
        .candidates
        .iter()
        .filter(|mark| mark.rule == "orphan-horizon")
    {
        issues.push(FsckIssue {
            class: "orphan_chunk".into(),
            key: Some(mark.key.clone()),
            detail: mark.evidence.to_string(),
            repaired: repair && orphan_report.deleted.contains(&mark.key),
            unrepairable: false,
        });
    }
    let GcStatus {
        chunks,
        snapshot_objects,
        ..
    } = orphan_report.deletion;
    Ok(FsckReport {
        clean: issues.is_empty(),
        repair_requested: repair,
        issues,
        waiting_orphans: GcWaiting {
            objects: chunks.objects + snapshot_objects.objects,
            bytes: chunks.bytes + snapshot_objects.bytes,
        },
    })
}

async fn check_manifest_refs(
    store: &Arc<dyn ObjectStore>,
    chunks: &constellation_store_s3::ChunkStore,
    meta: &Meta,
    state_dir: Option<&std::path::Path>,
    compression: CompressionSetting,
    repair: bool,
    issues: &mut Vec<FsckIssue>,
) -> Result<()> {
    for bytes in meta.live_manifests()? {
        let manifest = Manifest::decode(&bytes)?;
        let hashes = match manifest.chunks {
            ChunkInfo::Inline(hashes) => hashes,
            ChunkInfo::Spilled(spill) => {
                if !chunks.has_chunk(&spill).await? {
                    record_missing(store, chunks, state_dir, spill, compression, repair, issues)
                        .await?;
                    continue;
                }
                decode_chunk_list(&chunks.get_chunk(&spill).await?)?
            }
        };
        for hash in hashes.into_values() {
            if !chunks.has_chunk(&hash).await? {
                record_missing(store, chunks, state_dir, hash, compression, repair, issues).await?;
            }
        }
    }
    Ok(())
}

async fn record_missing(
    _store: &Arc<dyn ObjectStore>,
    chunks: &constellation_store_s3::ChunkStore,
    state_dir: Option<&std::path::Path>,
    hash: ChunkHash,
    compression: CompressionSetting,
    repair: bool,
    issues: &mut Vec<FsckIssue>,
) -> Result<()> {
    let cache = state_dir.map(|dir| {
        let hex = hash.to_hex();
        dir.join("cache").join(&hex[..2]).join(&hex[2..4]).join(hex)
    });
    let local = cache.as_ref().filter(|path| path.is_file());
    let repaired = if repair {
        if let Some(path) = local {
            let data = std::fs::read(path)?;
            if chunks.hash(&data) == hash {
                chunks
                    .put_chunk_mode(
                        &hash,
                        &data,
                        compression,
                        constellation_store_s3::ChunkPutMode::Overwrite,
                    )
                    .await?;
                true
            } else {
                false
            }
        } else {
            false
        }
    } else {
        false
    };
    issues.push(FsckIssue {
        class: "dangling_manifest_ref".into(),
        key: Some(constellation_store_s3::layout::chunk_key(&hash).to_string()),
        detail: if local.is_some() {
            "bucket chunk missing; verified local cache copy is available".into()
        } else {
            "bucket chunk missing and no local cache copy exists; affected file is lost".into()
        },
        repaired,
        unrepairable: repair && !repaired,
    });
    Ok(())
}

/// Attempts at fetching a segment before it is reported as not checked,
/// on top of the object store client's own retries.
const FETCH_ATTEMPTS: u32 = 3;

/// The segment's bytes, `None` when it no longer exists. An error says
/// nothing about the object itself.
async fn fetch_segment(
    store: &Arc<dyn ObjectStore>,
    key: &Path,
) -> Result<Option<bytes::Bytes>, object_store::Error> {
    let mut attempt = 1;
    loop {
        let body = async { store.get(key).await?.bytes().await };
        match body.await {
            Ok(body) => return Ok(Some(body)),
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(error) if attempt >= FETCH_ATTEMPTS => return Err(error),
            Err(error) => {
                tracing::warn!(%key, %error, attempt, "fsck: fetching a log segment failed; retrying");
                tokio::time::sleep(std::time::Duration::from_millis(200) * attempt).await;
                attempt += 1;
            }
        }
    }
}

async fn check_metadata_objects(
    store: &Arc<dyn ObjectStore>,
    logs: &LogStore,
    repair: bool,
    issues: &mut Vec<FsckIssue>,
) -> Result<()> {
    for object in store
        .list(Some(&Path::from("log")))
        .try_collect::<Vec<_>>()
        .await?
    {
        let parts: Vec<_> = object
            .location
            .parts()
            .map(|part| part.as_ref().to_string())
            .collect();
        let Some(name) = object
            .location
            .filename()
            .and_then(|name| name.strip_suffix(".zst"))
        else {
            continue;
        };
        let Ok(seq) = u64::from_str_radix(name, 16) else {
            continue;
        };
        let part = parts.get(1).cloned().unwrap_or_else(|| "p0".into());
        match fetch_segment(store, &object.location).await {
            // Listed and then gone: nothing here deletes a segment, so
            // something outside did.
            Ok(None) => issues.push(FsckIssue {
                class: "segment_vanished".into(),
                key: Some(object.location.to_string()),
                detail: "listed, then missing: something deleted it (an older version, or a \
                         bucket lifecycle rule)"
                    .into(),
                repaired: false,
                unrepairable: false,
            }),
            Ok(Some(body)) => {
                let Err(error) = logs.with_partition(&part).open_segment(seq, &body) else {
                    continue;
                };
                let kept = if repair {
                    match quarantine_copy(store, &object.location, body).await {
                        Ok(copy) => format!("copied to {copy} and left in place"),
                        Err(error) => format!("left in place; copying it failed: {error}"),
                    }
                } else {
                    "left in place".into()
                };
                issues.push(FsckIssue {
                    class: "invalid_segment".into(),
                    key: Some(object.location.to_string()),
                    detail: format!(
                        "segment is corrupt, its bytes cannot be opened: {error}. It is {kept}: \
                         fsck has no repair for it and never deletes one. A node already past it, \
                         or starting from a commit that covers it, does not need it; a node that \
                         must replay it stops there. Restore the object from a bucket version or \
                         a backup"
                    ),
                    repaired: false,
                    unrepairable: repair,
                });
            }
            Err(error) => issues.push(FsckIssue {
                class: "segment_not_checked".into(),
                key: Some(object.location.to_string()),
                detail: format!(
                    "not checked: it could not be fetched in {FETCH_ATTEMPTS} attempts: {error}"
                ),
                repaired: false,
                unrepairable: false,
            }),
        }
    }
    Ok(())
}

/// Plan 28 S6: `fsck` as "recompute the root hash and compare".
///
/// Two checks against the commit chain, neither of which repairs
/// anything (a commit is immutable; the next publish supersedes it):
///
/// 1. **Every node of the head is read and verified** — hash, structure,
///    and each interior entry's aggregate against its child's — and the
///    root aggregate against the one the commit states. This needs no
///    replica at all.
/// 2. **The replica rebuilds to the same root**, when there is a commit
///    that claims exactly the replica's state: its applied vector equals
///    the replica's and nothing local is unshipped. The rebuild uses the
///    publisher's own code path into the scratch cache (nothing is
///    uploaded), and a mismatch reports the first differing keys.
///
/// When no commit matches the replica's vector the comparison is simply
/// not meaningful yet, and is skipped rather than reported.
pub(crate) async fn check_metadata_tree(
    logs: &LogStore,
    meta: &Arc<Meta>,
    state_dir: Option<&std::path::Path>,
    issues: &mut Vec<FsckIssue>,
) -> Result<()> {
    // Unique per check, not just per process: the daemon serves fsck
    // control calls concurrently, and two checks sharing a scratch cache
    // would remove it under each other.
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let scratch = state_dir
        .map(std::path::Path::to_path_buf)
        .unwrap_or_else(std::env::temp_dir)
        .join(format!(
            ".fsck-nodes-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
    let _ = std::fs::remove_dir_all(&scratch);
    let result = check_metadata_tree_in(logs, meta, &scratch, issues).await;
    let _ = std::fs::remove_dir_all(&scratch);
    result
}

async fn check_metadata_tree_in(
    logs: &LogStore,
    meta: &Arc<Meta>,
    scratch: &std::path::Path,
    issues: &mut Vec<FsckIssue>,
) -> Result<()> {
    use crate::mtree_read::{ChainReader, TreeReader};
    use constellation_meta::MetaStore;
    use constellation_store_s3::SHARD0;

    let reader = ChainReader::for_log(logs, scratch)?;
    let Some(head) = reader.head().await? else {
        return Ok(());
    };
    reader.cache.refresh_catalog().await?;
    let mut candidates = vec![head.clone()];
    if let Some(seq) = crate::mtree_publish::remembered_seq(meta)? {
        if seq != head.seq {
            if let Some(own) = reader.chain.get(seq).await? {
                candidates.push(own);
            }
        }
    }

    let tree = reader.tree()?;
    let head_root = head
        .root(SHARD0)
        .with_context(|| format!("commit {} names no shard 0 root", head.seq))?;
    let meta = Arc::clone(meta);
    let blobs = reader.blobs.clone();
    let handle = tokio::runtime::Handle::current();
    let found = tokio::task::spawn_blocking(move || -> Result<Vec<FsckIssue>> {
        let mut found = Vec::new();
        let walker = TreeReader::new(tree, head_root);
        match walker.verify() {
            Ok(verified) => {
                for hash in &verified.bad_aggregates {
                    found.push(FsckIssue {
                        class: "mtree_aggregate".into(),
                        key: Some(hash.to_hex()),
                        detail: format!(
                            "commit {}: an interior entry's aggregate disagrees with its child",
                            head.seq
                        ),
                        repaired: false,
                        unrepairable: true,
                    });
                }
                if constellation_store_s3::CommitAgg::from(verified.root) != head.agg {
                    found.push(FsckIssue {
                        class: "mtree_aggregate".into(),
                        key: Some(format!("commits/{:016x}", head.seq)),
                        detail: format!(
                            "commit states {:?}, its root sums to {:?}",
                            head.agg, verified.root
                        ),
                        repaired: false,
                        unrepairable: true,
                    });
                }
                tracing::info!(
                    seq = head.seq,
                    nodes = verified.nodes,
                    leaves = verified.leaves,
                    "verified every metadata tree node"
                );
            }
            Err(e) => found.push(FsckIssue {
                class: "mtree_node".into(),
                key: Some(format!("commits/{:016x}", head.seq)),
                detail: format!("a node under the head cannot be read or verified: {e:#}"),
                repaired: false,
                unrepairable: true,
            }),
        }

        // What the commit says of the log beside the namespace: a node loads
        // none of a commit whose facts it cannot read.
        if let Some(root) = head.root(crate::mtree_publish::LOG_FACTS) {
            let read = crate::mtree_read::read_facts(walker.tree(), &root, head.applied, &handle);
            // A store that does not answer says nothing of what it holds: no
            // finding. With one of the namespace's nodes the check goes on to
            // report that.
            let unread = found.iter().any(|issue| issue.class == "mtree_node");
            let read = match read {
                Err(error) if unread => {
                    tracing::warn!(seq = head.seq, error = %format!("{error:#}"), "the head's log facts were not checked");
                    Ok(())
                }
                read => read
                    .with_context(|| {
                        format!("checking what commit {} says of the log", head.seq)
                    })?
                    .map(drop),
            };
            if let Err(why) = read {
                found.push(FsckIssue {
                    class: "log_facts".into(),
                    key: Some(format!("commits/{:016x}", head.seq)),
                    detail: format!("what the head says of the log cannot be read: {why}"),
                    repaired: false,
                    unrepairable: true,
                });
            }
        }

        match walker.check_dentry_forms() {
            Ok(forms) => {
                found.extend(dentry_form_issues(head.seq, &forms));
                tracing::info!(
                    seq = head.seq,
                    dentries = forms.checked,
                    violations = forms.violations,
                    "checked every dentry's form"
                );
            }
            Err(e) => found.push(FsckIssue {
                class: "dentry_form".into(),
                key: Some(format!("commits/{:016x}", head.seq)),
                detail: format!("the dentries under the head cannot be checked: {e:#}"),
                repaired: false,
                unrepairable: true,
            }),
        }

        match walker.check_link_counts() {
            Ok(counts) => {
                found.extend(link_count_issues(head.seq, &counts));
                tracing::info!(
                    seq = head.seq,
                    inodes = counts.checked,
                    violations = counts.violations,
                    "checked every link count against the reverse index"
                );
            }
            Err(e) => found.push(FsckIssue {
                class: "link_count".into(),
                key: Some(format!("commits/{:016x}", head.seq)),
                detail: format!("the link counts under the head cannot be checked: {e:#}"),
                repaired: false,
                unrepairable: true,
            }),
        }

        let vector = meta.applied_seq()?;
        let Some(matching) = candidates
            .iter()
            .find(|commit| commit.applied == vector && meta.journal_is_empty().unwrap_or(false))
        else {
            tracing::info!("no commit claims this replica's exact state; skipping the rebuild comparison");
            return Ok(found);
        };
        // Rebuilt into memory rather than into the scratch cache: the
        // cache skips `put`s of nodes the bucket already holds, which
        // would make the rebuild read the very nodes under test. The
        // diff then reads through a store layered over both.
        let layered = Layered {
            rebuilt: constellation_mtree::MemoryNodeStore::default(),
            bucket: walker.tree().store().clone(),
        };
        let tree = constellation_mtree::Tree::with_config(&layered, *walker.tree().config())?;
        let rebuilt = crate::mtree_publish::rebuild_root(&meta, &tree, &blobs)?;
        let want = matching
            .root(SHARD0)
            .with_context(|| format!("commit {} names no shard 0 root", matching.seq))?;
        if rebuilt != want {
            let changed = tree.diff(&want, &rebuilt).unwrap_or_default();
            let sample: Vec<String> = changed
                .iter()
                .take(8)
                .map(|(key, kind)| format!("{kind:?} {}", hex(key)))
                .collect();
            found.push(FsckIssue {
                class: "mtree_root_mismatch".into(),
                key: Some(format!("commits/{:016x}", matching.seq)),
                detail: format!(
                    "the replica rebuilds to {} but the commit names {} ({} keys differ; first: {})",
                    rebuilt.to_hex(),
                    want.to_hex(),
                    changed.len(),
                    sample.join(", ")
                ),
                repaired: false,
                unrepairable: false,
            });
        }
        Ok(found)
    })
    .await
    .context("metadata tree check task")??;
    issues.extend(found);
    Ok(())
}

/// One issue per violation `counts` kept, and a last one counting the rest:
/// a non-directory inode whose `nlink` is not the number of its names in
/// the `0x04` reverse index. The dentry form follows `nlink` (plan 45), so
/// a drifted count hides a wrong form from [`dentry_form_issues`]. Like a
/// bad form, a bug's output in a committed tree: the repair is a rebuild
/// from the log.
fn link_count_issues(seq: u64, counts: &crate::mtree_read::LinkCounts) -> Vec<FsckIssue> {
    let mut issues: Vec<FsckIssue> = counts
        .first
        .iter()
        .map(|v| FsckIssue {
            class: "link_count".into(),
            key: Some(hex(&constellation_mtree::keys::inode(v.ino))),
            detail: format!(
                "commit {seq}: inode {} has nlink {}; the reverse index has {} of its names",
                v.ino, v.nlink, v.names
            ),
            repaired: false,
            unrepairable: true,
        })
        .collect();
    let more = counts.violations - counts.first.len() as u64;
    if more > 0 {
        issues.push(FsckIssue {
            class: "link_count".into(),
            key: Some(format!("commits/{seq:016x}")),
            detail: format!(
                "commit {seq}: {more} more inodes whose nlink disagrees with their names"
            ),
            repaired: false,
            unrepairable: true,
        });
    }
    issues
}

/// One issue per violation `forms` kept, and a last one counting the rest
/// (plan 45: a dentry holds the attribute copy iff its inode is a directory
/// or has one name). A bad form is a bug's output in a committed tree, not
/// something fsck can undo: the repair is a rebuild from the log.
fn dentry_form_issues(seq: u64, forms: &crate::mtree_read::DentryForms) -> Vec<FsckIssue> {
    let mut issues: Vec<FsckIssue> = forms
        .first
        .iter()
        .map(|v| FsckIssue {
            class: "dentry_form".into(),
            key: Some(hex(&constellation_mtree::keys::dentry(v.parent, &v.name))),
            detail: format!(
                "commit {seq}: dentry {}/{}: {}",
                v.parent,
                String::from_utf8_lossy(&v.name),
                v.what
            ),
            repaired: false,
            unrepairable: true,
        })
        .collect();
    let more = forms.violations - forms.first.len() as u64;
    if more > 0 {
        issues.push(FsckIssue {
            class: "dentry_form".into(),
            key: Some(format!("commits/{seq:016x}")),
            detail: format!("commit {seq}: {more} more dentries of the wrong form"),
            repaired: false,
            unrepairable: true,
        });
    }
    issues
}

/// The rebuilt tree in memory, falling back to the bucket for the
/// committed one, so `diff` can walk both.
struct Layered {
    rebuilt: constellation_mtree::MemoryNodeStore,
    bucket: Arc<constellation_store_s3::NodeCache>,
}

impl constellation_mtree::NodeStore for Layered {
    fn get(
        &self,
        hash: &constellation_mtree::NodeHash,
    ) -> Result<Arc<[u8]>, constellation_mtree::MtreeError> {
        match self.rebuilt.get(hash) {
            Ok(bytes) => Ok(bytes),
            Err(_) => self.bucket.get(hash),
        }
    }

    fn put(
        &self,
        hash: constellation_mtree::NodeHash,
        level: u8,
        bytes: Vec<u8>,
    ) -> Result<(), constellation_mtree::MtreeError> {
        self.rebuilt.put(hash, level, bytes)
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Keep a copy of a bad object under `quarantine/`, at a key that names its
/// bytes and is only ever created: no copy replaces another. The original is
/// never deleted: a freed log slot can be filled by a late PUT (ADR-95).
async fn quarantine_copy(
    store: &Arc<dyn ObjectStore>,
    key: &Path,
    bytes: bytes::Bytes,
) -> Result<Path> {
    let name = blake3::hash(&bytes).to_hex();
    let target = Path::from(format!("quarantine/{}.{}", key.as_ref(), &name[..16]));
    match store
        .put_opts(&target, PutPayload::from(bytes), PutMode::Create.into())
        .await
    {
        Ok(_) | Err(object_store::Error::AlreadyExists { .. }) => Ok(target),
        Err(error) => Err(error.into()),
    }
}

/// Readable segments in `quarantine/` whose log slot is empty: an older
/// version's `--repair` removed a segment it merely failed to fetch.
async fn check_quarantine(
    store: &Arc<dyn ObjectStore>,
    logs: &LogStore,
    issues: &mut Vec<FsckIssue>,
) -> Result<()> {
    let prefix = Path::from("quarantine/log");
    let mut kept = store.list(Some(&prefix));
    while let Some(object) = kept.try_next().await? {
        let slot = object
            .location
            .as_ref()
            .strip_prefix("quarantine/")
            .and_then(|key| Some(&key[..key.find(".zst")? + 4]));
        let Some((slot, part, seq)) = slot.and_then(|slot| {
            let mut parts = slot.split('/').skip(1);
            let part = parts.next()?;
            let seq = parts.next()?.strip_suffix(".zst")?;
            Some((Path::from(slot), part, u64::from_str_radix(seq, 16).ok()?))
        }) else {
            continue;
        };
        match store.head(&slot).await {
            Ok(_) => continue,
            Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => return Err(error.into()),
        }
        let body = store.get(&object.location).await?.bytes().await?;
        if logs.with_partition(part).open_segment(seq, &body).is_ok() {
            issues.push(FsckIssue {
                class: "quarantined_segment_slot_vacant".into(),
                key: Some(object.location.to_string()),
                detail: format!(
                    "a readable segment in quarantine/ whose slot {slot} is empty; an older \
                     version's repair may have removed it. fsck does not put it back"
                ),
                repaired: false,
                unrepairable: false,
            });
        }
    }
    Ok(())
}

/// Leases that ran out without a release. No lease is ever changed here, not
/// with `--repair` either: a release says that the log has everything the
/// tenure acknowledged, and only the holder knows that. A takeover checks.
async fn check_leases(
    store: &Arc<dyn ObjectStore>,
    mode: LeaseMode,
    issues: &mut Vec<FsckIssue>,
) -> Result<()> {
    let now = replicix_objcas::lease::now_unix_ms();
    for object in store
        .list(Some(&Path::from("leases")))
        .try_collect::<Vec<_>>()
        .await?
    {
        let bytes = store.get(&object.location).await?.bytes().await?;
        let Ok(lease) = serde_json::from_slice::<replicix_objcas::Lease>(&bytes) else {
            continue;
        };
        if !lease.released && lease.is_expired(now) {
            issues.push(FsckIssue {
                class: "stale_lease".into(),
                key: Some(object.location.to_string()),
                detail: stale_lease_text(&lease, mode),
                repaired: false,
                unrepairable: false,
            });
        }
    }
    Ok(())
}

fn stale_lease_text(lease: &replicix_objcas::Lease, mode: LeaseMode) -> String {
    use constellation_store_s3::heartbeat::NO_TAKEOVER_DOCS;
    let holder = lease.holder;
    // `_gc`, `_prune`, `_snapsched`: the holder is a process, not a node.
    if lease.partition.starts_with('_') {
        return "a background job stopped without releasing its lease; its next run takes it \
                over by itself"
            .into();
    }
    if mode == LeaseMode::SingleWriter {
        let holder_state = if lease.is_fenced() {
            format!("node {holder} was retired")
        } else {
            format!("start node {holder} with its old state directory")
        };
        return format!(
            "node {holder}'s lease ran out without a release, and this bucket has no If-Match: no \
             other node can take it over; {holder_state}"
        );
    }
    if lease.is_fenced() {
        return format!(
            "node {holder} was retired, its lease is free once the checks of a takeover pass. If \
             no mounted node takes it over: {NO_TAKEOVER_DOCS}"
        );
    }
    format!(
        "node {holder}'s lease ran out without a release. A mounted node takes it over once the \
         checks of a takeover pass. If none does: start node {holder} with its old state \
         directory, or {NO_TAKEOVER_DOCS}"
    )
}

fn check_cache_cruft(
    state_dir: Option<&std::path::Path>,
    repair: bool,
    issues: &mut Vec<FsckIssue>,
) -> Result<()> {
    let Some(root) = state_dir.map(|dir| dir.join("cache")) else {
        return Ok(());
    };
    if !root.exists() {
        return Ok(());
    }
    let mut stack = vec![root];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path
                .file_name()
                .is_some_and(|name| name.to_string_lossy().ends_with(".tmp"))
            {
                let repaired = repair && std::fs::remove_file(&path).is_ok();
                issues.push(FsckIssue {
                    class: "cache_cruft".into(),
                    key: Some(path.display().to_string()),
                    detail: "temporary cache write survived startup cleanup".into(),
                    repaired,
                    unrepairable: repair && !repaired,
                });
            }
        }
    }
    Ok(())
}

async fn check_gc_journal(
    store: &Arc<dyn ObjectStore>,
    meta: &Meta,
    issues: &mut Vec<FsckIssue>,
) -> Result<()> {
    let live: HashSet<_> = meta.live_manifest_hashes()?;
    for object in store
        .list(Some(&constellation_store_s3::layout::gc_journal_prefix()))
        .try_collect::<Vec<_>>()
        .await?
    {
        let bytes = store.get(&object.location).await?.bytes().await?;
        let entry: GcJournalEntry = serde_json::from_slice(&bytes)
            .with_context(|| format!("invalid GC journal {}", object.location))?;
        let hash = Path::from(entry.key.clone())
            .filename()
            .and_then(ChunkHash::from_hex);
        if hash.is_some_and(|hash| live.contains(&hash)) {
            issues.push(FsckIssue {
                class: "gc_journal_reference_violation".into(),
                key: Some(entry.key),
                detail: json!({"journal":object.location.to_string(),"rule":entry.rule})
                    .to_string(),
                repaired: false,
                unrepairable: true,
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use constellation_fs_core::{DEFAULT_CHUNK_SIZE, INLINE_CHUNKS_MAX};
    use constellation_meta::MetaStore;
    use constellation_store_s3::faulty::{Calls, Fault, FaultyStore, OpKind};
    use object_store::memory::InMemory;

    /// One segment in slot 1 of a log over a scripted store.
    async fn one_segment() -> (Arc<FaultyStore>, Arc<dyn ObjectStore>, LogStore, Path) {
        let faulty = FaultyStore::new();
        let store: Arc<dyn ObjectStore> = faulty.clone();
        let logs = LogStore::new(store.clone());
        logs.put_segment(1, b"records").await.unwrap();
        let key = constellation_store_s3::layout::log_segment("p0", 1);
        (faulty, store, logs, key)
    }

    async fn bytes_of(store: &Arc<dyn ObjectStore>, key: &Path) -> Vec<u8> {
        store
            .get(key)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .to_vec()
    }

    fn quarantined(key: &Path) -> Path {
        Path::from(format!("quarantine/{}", key.as_ref()))
    }

    /// A segment that cannot be fetched says nothing about the segment: it
    /// is retried, reported as not checked, and left alone, uncopied.
    #[tokio::test]
    async fn repair_leaves_a_segment_it_cannot_fetch() {
        let (faulty, store, logs, key) = one_segment().await;
        let before = bytes_of(&store, &key).await;
        faulty.script(OpKind::Get, "log/", Calls::Every, Fault::Status(503));
        let mut issues = Vec::new();
        check_metadata_objects(&store, &logs, true, &mut issues)
            .await
            .unwrap();
        faulty.clear();
        assert_eq!(bytes_of(&store, &key).await, before);
        assert!(store
            .list(Some(&Path::from("quarantine")))
            .try_next()
            .await
            .unwrap()
            .is_none());
        let [issue] = &issues[..] else {
            panic!("{issues:?}")
        };
        assert_eq!(issue.class, "segment_not_checked");
        assert!(!issue.repaired);
    }

    #[tokio::test]
    async fn a_fetch_that_fails_once_is_retried() {
        let (faulty, store, logs, _) = one_segment().await;
        faulty.script(OpKind::Get, "log/", Calls::First(1), Fault::Status(503));
        let mut issues = Vec::new();
        check_metadata_objects(&store, &logs, true, &mut issues)
            .await
            .unwrap();
        assert!(issues.is_empty(), "{issues:?}");
    }

    /// A corrupt segment is copied to `quarantine/` and stays in its slot.
    #[tokio::test]
    async fn repair_copies_a_corrupt_segment_and_keeps_it() {
        let (_, store, logs, key) = one_segment().await;
        store
            .put(&key, PutPayload::from_static(b"torn"))
            .await
            .unwrap();
        let mut issues = Vec::new();
        check_metadata_objects(&store, &logs, true, &mut issues)
            .await
            .unwrap();
        assert_eq!(bytes_of(&store, &key).await, b"torn");
        let copy = store
            .list(Some(&Path::from("quarantine")))
            .try_next()
            .await
            .unwrap()
            .expect("a copy")
            .location;
        assert!(
            copy.as_ref().starts_with(quarantined(&key).as_ref()),
            "{copy}"
        );
        assert_eq!(bytes_of(&store, &copy).await, b"torn");
        let [issue] = &issues[..] else {
            panic!("{issues:?}")
        };
        assert_eq!(issue.class, "invalid_segment");
        assert!(!issue.repaired && issue.unrepairable);
    }

    /// The orphan pass replays the log, which a corrupt segment stops: the
    /// report that names it must still come back.
    #[tokio::test]
    async fn a_corrupt_segment_does_not_cost_the_report() {
        let (_, store, logs, key) = one_segment().await;
        store
            .put(&key, PutPayload::from_static(b"torn"))
            .await
            .unwrap();
        let chunks = Arc::new(constellation_store_s3::ChunkStore::new(store.clone()));
        let meta = Arc::new(Meta::open_in_memory().unwrap());
        let tail = gc::GcTail::standalone(logs.clone(), &meta).unwrap();
        let report = run(
            store.clone(),
            chunks,
            &logs,
            meta,
            None,
            CompressionSetting::RAW,
            LeaseMode::Cas,
            true,
            &tail,
        )
        .await
        .unwrap();
        let classes: Vec<_> = report.issues.iter().map(|i| i.class.as_str()).collect();
        assert_eq!(classes, ["invalid_segment", "orphan_check_not_run"]);
        assert_eq!(report.exit_code(), 3);
    }

    fn report(repair: bool, issues: &[(&str, bool, bool)]) -> FsckReport {
        FsckReport {
            clean: issues.is_empty(),
            repair_requested: repair,
            issues: issues
                .iter()
                .map(|(class, repaired, unrepairable)| FsckIssue {
                    class: (*class).into(),
                    key: None,
                    detail: String::new(),
                    repaired: *repaired,
                    unrepairable: *unrepairable,
                })
                .collect(),
            waiting_orphans: GcWaiting::default(),
        }
    }

    /// A run that could not look at something is never 0, and never 2,
    /// which reads as repaired.
    #[test]
    fn exit_codes() {
        assert_eq!(report(false, &[]).exit_code(), 0);
        assert_eq!(report(true, &[]).exit_code(), 0);
        for class in NOT_CHECKED {
            let unchecked = (class, false, false);
            assert_eq!(report(true, &[unchecked]).exit_code(), 1, "{class}");
            let healed = ("dangling_manifest_ref", true, false);
            assert_eq!(report(true, &[healed, unchecked]).exit_code(), 1, "{class}");
            assert_eq!(report(false, &[unchecked]).exit_code(), 1, "{class}");
        }
        assert_eq!(report(true, &[("x", true, false)]).exit_code(), 2);
        assert_eq!(
            report(true, &[("invalid_segment", false, true)]).exit_code(),
            3
        );
    }

    /// A second, different content of a slot gets a copy of its own.
    #[tokio::test]
    async fn a_quarantine_copy_replaces_no_other() {
        let store: Arc<dyn ObjectStore> =
            crate::guard::guarded(Arc::new(InMemory::new()) as Arc<dyn ObjectStore>);
        let key = constellation_store_s3::layout::log_segment("p0", 1);
        let first = quarantine_copy(&store, &key, "one".into()).await.unwrap();
        let again = quarantine_copy(&store, &key, "one".into()).await.unwrap();
        let second = quarantine_copy(&store, &key, "two".into()).await.unwrap();
        assert_eq!(first, again);
        assert_ne!(first, second);
        assert_eq!(bytes_of(&store, &first).await, b"one");
    }

    /// What an older version's repair left: a good segment in
    /// `quarantine/` and nothing in its slot.
    #[tokio::test]
    async fn a_good_quarantined_segment_with_a_vacant_slot_is_reported() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let logs = LogStore::new(store.clone());
        logs.put_segment(1, b"records").await.unwrap();
        let key = constellation_store_s3::layout::log_segment("p0", 1);
        let body = store.get(&key).await.unwrap().bytes().await.unwrap();
        let old_copy = Path::from(format!("quarantine/{}", key.as_ref()));
        store.put(&old_copy, body.into()).await.unwrap();
        let mut issues = Vec::new();
        check_quarantine(&store, &logs, &mut issues).await.unwrap();
        assert!(issues.is_empty(), "the slot is filled: {issues:?}");
        store.delete(&key).await.unwrap();
        check_quarantine(&store, &logs, &mut issues).await.unwrap();
        let [issue] = &issues[..] else {
            panic!("{issues:?}")
        };
        assert_eq!(issue.class, "quarantined_segment_slot_vacant");
    }

    #[tokio::test]
    async fn dangling_detector_never_silently_truncates() {
        let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let chunks = constellation_store_s3::ChunkStore::new(object_store.clone());
        let meta = crate::mtree_publish::test_meta();
        let file = meta.create(1, "lost", 0o644, 0, 0).unwrap();
        let hash = chunks.hash(b"missing");
        let manifest =
            Manifest::from_chunks(DEFAULT_CHUNK_SIZE, 7, vec![hash], INLINE_CHUNKS_MAX, |b| {
                ChunkHash::of(b)
            })
            .0
            .encode();
        meta.set_manifest(file.ino, &manifest, 7).unwrap();
        let mut issues = Vec::new();
        check_manifest_refs(
            &object_store,
            &chunks,
            &meta,
            None,
            CompressionSetting::RAW,
            true,
            &mut issues,
        )
        .await
        .unwrap();
        assert!(issues[0].unrepairable);
        assert_eq!(meta.manifest(file.ino).unwrap().unwrap(), manifest);
    }

    /// Plan 28 S6's `fsck`: a replica level with a commit rebuilds to its
    /// root; a replica that drifted from what it published is reported
    /// with the keys that differ; and a corrupt pack under the head is
    /// reported as an unreadable node.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_tree_check_recomputes_the_root_and_verifies_every_node() {
        use crate::mtree_publish::TreePublisher;
        use constellation_fs_core::cache::DiskCache;
        use constellation_fs_core::types::ROOT_INO;
        use constellation_mtree::{record, Hasher};
        use constellation_store_s3::{BlobStore, CommitChain, NodeCache, PackStore};

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let meta = Arc::new(crate::mtree_publish::test_meta());
        let dir = meta.mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap().ino;
        for i in 0..300 {
            meta.create(dir, &format!("f{i}"), 0o644, 0, 0).unwrap();
        }
        let nodes = tempfile::TempDir::new().unwrap();
        let mut publisher = TreePublisher::new(
            Arc::clone(&meta),
            Arc::new(NodeCache::new(
                PackStore::new(store.clone()),
                Arc::new(DiskCache::open(nodes.path(), 1 << 30).unwrap()),
                Hasher::Plain,
                tokio::runtime::Handle::current(),
            )),
            BlobStore::new(store.clone(), Hasher::Plain),
            CommitChain::new(store.clone()),
            record::config(),
            1,
        );
        publisher.publish(1).await.unwrap().unwrap();

        let logs = LogStore::new(store.clone());
        let state = tempfile::TempDir::new().unwrap();
        let mut issues = Vec::new();
        check_metadata_tree(&logs, &meta, Some(state.path()), &mut issues)
            .await
            .unwrap();
        assert!(issues.is_empty(), "{issues:#?}");

        // The head names facts that no pack holds.
        let chain = CommitChain::new(store.clone());
        let seq = chain.discover_head(0).await.unwrap().unwrap();
        let whole = chain.get(seq).await.unwrap().unwrap();
        let key = constellation_store_s3::layout::commit(seq);
        let mut bad = whole.clone();
        let gone = constellation_mtree::NodeHash([9; 32]).to_hex();
        let named = bad
            .roots
            .insert(crate::mtree_publish::LOG_FACTS.into(), gone);
        assert!(named.is_some(), "setup: {whole:?}");
        store.delete(&key).await.unwrap();
        chain.create(&bad).await.unwrap();
        check_metadata_tree(&logs, &meta, Some(state.path()), &mut issues)
            .await
            .unwrap();
        let classes: Vec<&str> = issues.iter().map(|i| i.class.as_str()).collect();
        assert_eq!(classes, ["log_facts"], "{issues:#?}");
        store.delete(&key).await.unwrap();
        chain.create(&whole).await.unwrap();
        issues.clear();

        // Drift: the replica changes, and the change is drained from
        // the local journal (as shipping would do) without ever being
        // published — the empty-journal half of the rebuild
        // comparison's "this commit claims the replica's exact state"
        // check needs this, or it correctly (if less interestingly)
        // skips the comparison as "more local work than the commit
        // could possibly reflect".
        let f7 = meta.child_ino(dir, "f7").unwrap().unwrap();
        meta.setattr(f7, Some(0o600), None, None, None, None, None)
            .unwrap();
        let batch = meta.take_journal(usize::MAX).unwrap();
        if let Some((seq, _)) = batch.last() {
            meta.ack_journal(*seq).unwrap();
        }
        check_metadata_tree(&logs, &meta, Some(state.path()), &mut issues)
            .await
            .unwrap();
        assert_eq!(issues.len(), 1, "{issues:#?}");
        assert_eq!(issues[0].class, "mtree_root_mismatch");
        let inode_key: String = constellation_mtree::keys::inode(f7)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert!(
            issues[0].detail.contains(&inode_key),
            "{}",
            issues[0].detail
        );

        // Corruption: flip bytes in every pack body.
        for object in store
            .list(Some(&constellation_store_s3::layout::packs_prefix()))
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
        {
            if object.location.as_ref().ends_with(".idx") {
                continue;
            }
            let mut body = store
                .get(&object.location)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .to_vec();
            for byte in body.iter_mut().skip(64) {
                *byte ^= 0x5a;
            }
            store
                .put(&object.location, PutPayload::from(body))
                .await
                .unwrap();
        }
        issues.clear();
        check_metadata_tree(&logs, &meta, Some(state.path()), &mut issues)
            .await
            .unwrap();
        assert!(
            issues
                .iter()
                .any(|issue| issue.class == "mtree_node" && issue.unrepairable),
            "{issues:#?}"
        );
    }

    /// Facts the bucket has but does not deliver are no damage: the check
    /// fails, and reports nothing of them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn facts_that_are_not_delivered_are_no_finding() {
        use crate::mtree_publish::{TreePublisher, LOG_FACTS};
        use constellation_fs_core::cache::DiskCache;
        use constellation_fs_core::types::ROOT_INO;
        use constellation_mtree::{record, Hasher};
        use constellation_store_s3::{BlobStore, CommitChain, NodeCache, PackStore, SHARD0};

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let meta = Arc::new(crate::mtree_publish::test_meta());
        let nodes = tempfile::TempDir::new().unwrap();
        let chain = CommitChain::new(store.clone());
        let mut publisher = TreePublisher::new(
            Arc::clone(&meta),
            Arc::new(NodeCache::new(
                PackStore::new(store.clone()),
                Arc::new(DiskCache::open(nodes.path(), 1 << 30).unwrap()),
                Hasher::Plain,
                tokio::runtime::Handle::current(),
            )),
            BlobStore::new(store.clone(), Hasher::Plain),
            CommitChain::new(store.clone()),
            record::config(),
            1,
        );
        let mut commits = Vec::new();
        for seq in 1..=2 {
            meta.mkdir(ROOT_INO, &format!("d{seq}"), 0o755, 0, 0)
                .unwrap();
            publisher.publish(seq).await.unwrap().unwrap();
            let head = chain.discover_head(0).await.unwrap().unwrap();
            commits.push(chain.get(head).await.unwrap().unwrap());
        }
        // The namespace of the second commit and the facts of the first, whose
        // packs are gone while their indices are not.
        let mut next = commits[1].clone();
        next.seq += 1;
        next.applied = commits[0].applied;
        next.roots = [
            (SHARD0, commits[1].root(SHARD0)),
            (LOG_FACTS, commits[0].root(LOG_FACTS)),
        ]
        .into_iter()
        .map(|(shard, root)| (shard.to_string(), root.unwrap().to_hex()))
        .collect();
        chain.create(&next).await.unwrap();
        for pack in commits[0].pack_hashes().unwrap() {
            let key = constellation_store_s3::layout::pack(&pack.to_hex());
            store.delete(&key).await.unwrap();
        }
        let state = tempfile::TempDir::new().unwrap();
        let mut issues = Vec::new();
        let logs = LogStore::new(store.clone());
        let error = check_metadata_tree(&logs, &meta, Some(state.path()), &mut issues)
            .await
            .unwrap_err();
        assert!(
            format!("{error:#}").contains(&format!("commit {} ", next.seq))
                && format!("{error:#}").contains("is gone from the bucket"),
            "{error:#}"
        );
        assert!(issues.is_empty(), "{issues:#?}");
    }

    // ----------------------------------------- plan 45: the dentry forms

    mod dentry_forms {
        use super::*;
        use crate::mtree_read::TreeReader;
        use constellation_mtree::keys;
        use constellation_mtree::record::{Attrs, DentryRecord, InodeRecord, Kind};
        use constellation_mtree::{MemoryNodeStore, Tree};

        const ROOT: u64 = 1;
        const SINGLE: u64 = 10;
        const TWO: u64 = 11;
        const THREE: u64 = 12;
        const SUBDIR: u64 = 13;
        const LINK: u64 = 14;

        fn attrs(kind: Kind, nlink: u32) -> Attrs {
            Attrs {
                kind,
                mode: 0o644,
                uid: 1,
                gid: 2,
                nlink,
                size: 10,
                mtime_ns: 5,
                ctime_ns: 6,
                rdev: Default::default(),
            }
        }

        fn inode(ino: u64, a: Attrs) -> (Vec<u8>, Vec<u8>) {
            (keys::inode(ino), InodeRecord::new(a).encode())
        }

        fn dentry(parent: u64, name: &str, value: DentryRecord) -> (Vec<u8>, Vec<u8>) {
            (keys::dentry(parent, name.as_bytes()), value.encode())
        }

        fn rdentry(ino: u64, parent: u64, name: &str) -> (Vec<u8>, Vec<u8>) {
            (keys::rdentry(ino, parent, name.as_bytes()), Vec::new())
        }

        /// A well-formed namespace: a directory, a single-name file, files
        /// with two and three names, a subdirectory, a symlink with two names.
        fn good() -> Vec<(Vec<u8>, Vec<u8>)> {
            let (single, two, three) = (
                attrs(Kind::File, 1),
                attrs(Kind::File, 2),
                attrs(Kind::File, 3),
            );
            let (dir, sub) = (attrs(Kind::Dir, 3), attrs(Kind::Dir, 2));
            let link = attrs(Kind::Symlink, 2);
            vec![
                inode(ROOT, dir),
                inode(SINGLE, single),
                inode(TWO, two),
                inode(THREE, three),
                inode(SUBDIR, sub),
                inode(LINK, link),
                dentry(ROOT, "single", DentryRecord::new(SINGLE, single)),
                dentry(ROOT, "two-a", DentryRecord::remote(TWO, Kind::File)),
                dentry(SUBDIR, "two-b", DentryRecord::remote(TWO, Kind::File)),
                dentry(ROOT, "three-a", DentryRecord::remote(THREE, Kind::File)),
                dentry(ROOT, "three-b", DentryRecord::remote(THREE, Kind::File)),
                dentry(SUBDIR, "three-c", DentryRecord::remote(THREE, Kind::File)),
                dentry(ROOT, "sub", DentryRecord::new(SUBDIR, sub)),
                dentry(ROOT, "sym-a", DentryRecord::remote(LINK, Kind::Symlink)),
                dentry(SUBDIR, "sym-b", DentryRecord::remote(LINK, Kind::Symlink)),
                rdentry(SINGLE, ROOT, "single"),
                rdentry(TWO, ROOT, "two-a"),
                rdentry(TWO, SUBDIR, "two-b"),
                rdentry(THREE, ROOT, "three-a"),
                rdentry(THREE, ROOT, "three-b"),
                rdentry(THREE, SUBDIR, "three-c"),
                rdentry(SUBDIR, ROOT, "sub"),
                rdentry(LINK, ROOT, "sym-a"),
                rdentry(LINK, SUBDIR, "sym-b"),
            ]
        }

        /// `good()` with the value of `(parent, name)` replaced.
        fn with(parent: u64, name: &str, value: Vec<u8>) -> Vec<(Vec<u8>, Vec<u8>)> {
            let key = keys::dentry(parent, name.as_bytes());
            let mut entries = good();
            let slot = entries.iter_mut().find(|(k, _)| *k == key).unwrap();
            slot.1 = value;
            entries
        }

        fn issues_of(mut entries: Vec<(Vec<u8>, Vec<u8>)>) -> Vec<FsckIssue> {
            entries.sort();
            let tree = Tree::with_config(
                MemoryNodeStore::new(),
                constellation_mtree::record::config(),
            )
            .unwrap();
            let root = tree.build(entries).unwrap();
            let reader = TreeReader::new(tree, root);
            let forms = reader.check_dentry_forms().unwrap();
            let counts = reader.check_link_counts().unwrap();
            let mut issues = dentry_form_issues(7, &forms);
            issues.extend(link_count_issues(7, &counts));
            issues
        }

        fn one(entries: Vec<(Vec<u8>, Vec<u8>)>, what: &str) {
            one_of("dentry_form", entries, what)
        }

        fn one_of(class: &str, entries: Vec<(Vec<u8>, Vec<u8>)>, what: &str) {
            let issues = issues_of(entries);
            assert_eq!(issues.len(), 1, "{issues:#?}");
            assert_eq!(issues[0].class, class);
            assert!(issues[0].unrepairable);
            assert!(issues[0].detail.contains(what), "{}", issues[0].detail);
        }

        #[test]
        fn fsck_accepts_both_forms_in_the_right_places() {
            assert!(issues_of(good()).is_empty());
        }

        /// Today's writers' output: the copy under every name of a
        /// hard-linked inode (and a copy that went stale on the way).
        #[test]
        fn fsck_reports_a_full_copy_on_a_hard_link() {
            let two = attrs(Kind::File, 2);
            one(
                with(ROOT, "two-a", DentryRecord::new(TWO, two).encode()),
                "a copy of the attributes on a hard-linked inode (nlink 2)",
            );
            let link = attrs(Kind::Symlink, 2);
            one(
                with(SUBDIR, "sym-b", DentryRecord::new(LINK, link).encode()),
                "hard-linked inode",
            );
        }

        #[test]
        fn fsck_reports_a_remote_on_a_single_name() {
            one(
                with(
                    ROOT,
                    "single",
                    DentryRecord::remote(SINGLE, Kind::File).encode(),
                ),
                "the remote form on an inode with one name (nlink 1)",
            );
        }

        #[test]
        fn fsck_reports_a_stale_full_copy() {
            let mut stale = attrs(Kind::File, 1);
            stale.size += 1;
            one(
                with(ROOT, "single", DentryRecord::new(SINGLE, stale).encode()),
                "differs from the inode's attributes",
            );
            let mut stale = attrs(Kind::Dir, 2);
            stale.mtime_ns -= 1;
            one(
                with(ROOT, "sub", DentryRecord::new(SUBDIR, stale).encode()),
                "differs from the inode's attributes",
            );
        }

        #[test]
        fn fsck_reports_a_remote_directory_and_a_wrong_kind() {
            one(
                with(
                    ROOT,
                    "sub",
                    DentryRecord::remote(SUBDIR, Kind::Dir).encode(),
                ),
                "the remote form on a directory",
            );
            one(
                with(
                    ROOT,
                    "three-a",
                    DentryRecord::remote(THREE, Kind::Fifo).encode(),
                ),
                "the remote form says Fifo, the inode is File",
            );
        }

        #[test]
        fn fsck_reports_a_dangling_dentry_and_a_value_of_no_form() {
            one(
                with(
                    ROOT,
                    "single",
                    DentryRecord::remote(99, Kind::File).encode(),
                ),
                "inode 99 has no record",
            );
            one(
                with(ROOT, "single", vec![0u8; 20]),
                "the value does not decode",
            );
        }

        #[test]
        fn fsck_reports_every_violation_but_keeps_a_bounded_list() {
            let mut entries = good();
            let many = crate::mtree_read::DENTRY_VIOLATIONS_KEPT as u64 + 20;
            for i in 0..many {
                entries.push(dentry(
                    SUBDIR,
                    &format!("bad{i:04}"),
                    DentryRecord::new(TWO, attrs(Kind::File, 2)),
                ));
            }
            let issues = issues_of(entries);
            assert_eq!(
                issues.len(),
                crate::mtree_read::DENTRY_VIOLATIONS_KEPT + 1,
                "the kept ones and the count of the rest"
            );
            assert!(issues.last().unwrap().detail.contains("20 more"));
        }

        /// Plan 45 follow-up: `nlink` against the names in the `0x04`
        /// reverse index. The form check reads `nlink` alone, so a count
        /// that drifted from the names passes it on the wrong form.
        #[test]
        fn fsck_reports_an_nlink_that_is_not_the_reverse_index_count() {
            // One name short: `three-c` has no reverse entry.
            let key = keys::rdentry(THREE, SUBDIR, b"three-c");
            let entries: Vec<_> = good().into_iter().filter(|(k, _)| *k != key).collect();
            one_of(
                "link_count",
                entries,
                &format!("inode {THREE} has nlink 3; the reverse index has 2 of its names"),
            );
            // A single-name file whose count says two: its full-copy
            // dentry is then the wrong form too.
            let mut entries = good();
            let two = attrs(Kind::File, 2);
            let slot = entries
                .iter_mut()
                .find(|(k, _)| *k == keys::inode(SINGLE))
                .unwrap();
            slot.1 = InodeRecord::new(two).encode();
            let issues = issues_of(entries);
            assert!(
                issues.iter().any(|i| i.class == "link_count"
                    && i.detail.contains(&format!(
                        "inode {SINGLE} has nlink 2; the reverse index has 1 of its names"
                    ))),
                "{issues:#?}"
            );
            // A name in the reverse index the count misses, on a symlink.
            let mut entries = good();
            entries.push(rdentry(LINK, ROOT, "sym-c"));
            one_of(
                "link_count",
                entries,
                &format!("inode {LINK} has nlink 2; the reverse index has 3 of its names"),
            );
        }
    }

    /// `fsck --repair` leaves the root lease as it found it, whatever its
    /// state: only a takeover's checks can tell whether it may move.
    #[tokio::test]
    async fn repair_changes_no_lease() {
        let held = replicix_objcas::Lease::granted("p0", 7, 3, 60_000);
        let expired = replicix_objcas::Lease {
            expires_unix_ms: 1,
            ..held.clone()
        };
        // What an epoch without S3 leaves in the bucket: nobody renews it.
        let in_epoch = expired.reconfigured(vec![8], replicix_objcas::AckPolicy::Backup);
        let json = |lease: &replicix_objcas::Lease| serde_json::to_vec(lease).unwrap();
        for (state, body, reported) in [
            ("live", json(&held), None),
            ("released", json(&expired.released()), None),
            ("expired", json(&expired), Some("old state directory")),
            (
                "epoch without S3",
                json(&in_epoch),
                Some("old state directory"),
            ),
            (
                "fenced",
                json(&expired.fenced_for_retirement(7, 1)),
                Some("retired"),
            ),
            ("unreadable", b"{torn".to_vec(), None),
        ] {
            for mode in [LeaseMode::Cas, LeaseMode::SingleWriter] {
                let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
                let key = replicix_objcas::lease::lease_path("p0");
                store.put(&key, body.clone().into()).await.unwrap();
                let before = store.head(&key).await.unwrap();
                let logs = LogStore::new(store.clone());
                let meta = Arc::new(Meta::open_in_memory().unwrap());
                let tail = gc::GcTail::standalone(logs.clone(), &meta).unwrap();
                let report = run(
                    store.clone(),
                    Arc::new(constellation_store_s3::ChunkStore::new(store.clone())),
                    &logs,
                    meta,
                    None,
                    CompressionSetting::RAW,
                    mode,
                    true,
                    &tail,
                )
                .await
                .unwrap();
                // The tag too: not even the same bytes are written again.
                assert_eq!(store.head(&key).await.unwrap(), before, "{state}");
                assert_eq!(bytes_of(&store, &key).await, body, "{state}");
                let stale: Vec<_> = report
                    .issues
                    .iter()
                    .filter(|i| i.class == "stale_lease")
                    .collect();
                assert_eq!(stale.len(), usize::from(reported.is_some()), "{state}");
                if let Some(says) = reported {
                    // Without If-Match only the holder itself can go on.
                    let says = match mode {
                        LeaseMode::Cas => says,
                        LeaseMode::SingleWriter => "no other node can take it over",
                    };
                    assert!(!stale[0].repaired);
                    assert!(
                        stale[0].detail.contains(says),
                        "{state}: {}",
                        stale[0].detail
                    );
                }
            }
        }
    }

    /// The holder alone may be gone while members of its epoch wait: the text
    /// must not say that a new node helps once the missing ones are gone.
    #[test]
    fn a_stale_lease_never_advises_a_new_node() {
        let lease = replicix_objcas::Lease::granted("p0", 7, 3, 60_000);
        for lease in [lease.fenced_for_retirement(7, 1), lease] {
            let text = stale_lease_text(&lease, LeaseMode::Cas);
            assert!(!text.contains("start a new"), "{text}");
            assert!(
                text.ends_with(constellation_store_s3::heartbeat::NO_TAKEOVER_DOCS),
                "{text}"
            );
        }
    }

    /// A background job's holder is no node to start again.
    #[tokio::test]
    async fn a_jobs_stale_lease_names_no_node() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let lease = replicix_objcas::Lease {
            expires_unix_ms: 1,
            ..replicix_objcas::Lease::granted("_prune", 77, 1, 60_000)
        };
        let key = replicix_objcas::lease::lease_path("_prune");
        let body = serde_json::to_vec(&lease).unwrap();
        store.put(&key, body.into()).await.unwrap();
        let mut issues = Vec::new();
        check_leases(&store, LeaseMode::Cas, &mut issues)
            .await
            .unwrap();
        assert_eq!(issues.len(), 1);
        assert!(issues[0].detail.contains("next run"), "{issues:?}");
        assert!(!issues[0].detail.contains("77"), "{issues:?}");
    }
}
