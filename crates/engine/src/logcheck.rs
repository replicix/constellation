//! `fsck --from-log` (ADR-145): does a metadata commit show exactly what the
//! log says up to the position the commit claims?
//!
//! `fsck` compares a commit with a node's own replica, so a node whose view is
//! wrong finds its own wrong commit right. Here nothing comes from a node, nor
//! from a commit: the log is replayed from segment 1 into an empty store in a
//! folder of its own, and the commit's tree is compared with that, entry by
//! entry. The bucket is only read ([`crate::guard::read_only`]).

use crate::mtree_read::{ChainReader, TreeReader};
use crate::shipper::{replay_segment, Replayed};
use crate::snapshot::SnapshotRoot;
use anyhow::{Context, Result};
use constellation_authority::segment::{decode, Segment};
use constellation_fs_core::types::{Ino, ROOT_INO};
use constellation_meta::{LogPrefixView, LogRecord, Meta, MetaStore};
use constellation_mtree::keys::{self, Key, KeyRange, Subsystem};
use constellation_mtree::record::{Attrs, DentryRecord, InodeRecord, Kind as FileKind};
use constellation_mtree::{MtreeError, NodeHash, NodeStore, Tree};
use constellation_store_s3::log::{PartialRun, PARTITION};
use constellation_store_s3::{
    layout, BlobStore, Commit, LogStore, NodeCache, SharedE2eKeys, StoreError, SHARD0,
};
use object_store::{ObjectStore, ObjectStoreExt};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;

/// Segments fetched at a time. Two such windows are in memory at most: one is
/// applied while the next one comes. Not bounded in bytes: a clone is one
/// record, however large.
const WINDOW: u64 = 16;
/// How often a segment is asked for before the check gives up, as `fsck` does.
const FETCH_ATTEMPTS: u32 = 3;
const PROGRESS_EVERY: Duration = Duration::from_secs(10);
/// A path deeper than this is taken for a damaged one.
const DEEPEST: usize = 10_000;

pub struct Options {
    /// The newest one if unset.
    pub commit: Option<u64>,
    /// Where the check makes its folder; the system's temporary folder if unset.
    pub work_dir: Option<PathBuf>,
    /// How many differences are listed. They are all counted.
    pub max_differences: usize,
    /// Set to true to end the check early.
    pub stop: watch::Receiver<bool>,
    /// Told how far the check is.
    pub progress: Box<dyn Fn(&str) + Send + Sync>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    Equal,
    Different,
    /// Only times of last change differ.
    TimesDiffer,
    /// As the log says, times aside, but parts of the commit don't fit each other.
    Inconsistent,
    NotCheckable,
    /// The file system has no commit yet.
    NothingToCheck,
}

/// How an entry differs. One entry can differ in more than one way.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    OnlyInCommit,
    OnlyInLog,
    /// The name is of another file or folder.
    OtherInode,
    Type,
    Size,
    Content,
    OwnerMode,
    LinkCount,
    Xattrs,
    SymlinkTarget,
    /// The attributes that the folder keeps with a name are not the file's.
    ListedAttributes,
    /// The way back from a file to its name.
    ReverseName,
    Snapshot,
    CloneRecord,
    Quota,
    Designation,
    Hold,
    Delegation,
    /// The same values, written in another way.
    Encoding,
}

/// One file, folder, name or record that differs.
#[derive(Clone, Debug, Serialize)]
pub struct Difference {
    /// Empty: only the times.
    pub kinds: Vec<Kind>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inode_in_commit: Option<Ino>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inode_in_log: Option<Ino>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path_in_commit: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path_in_log: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// A record of the log that names a file the log never had.
#[derive(Clone, Debug, Serialize)]
pub struct Hit {
    pub segment: u64,
    /// The node that uploaded the segment.
    pub node: u64,
    /// The first request answered in the segment at or after the record: its
    /// own, unless it has none.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request: Option<String>,
    pub record: &'static str,
    pub inode: Ino,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct HitNothing {
    pub total: u64,
    pub first: Vec<Hit>,
    /// Records that every node skips, such as an exchange of a name that is gone.
    pub skipped: u64,
}

/// A part of the commit that does not fit another part of it.
#[derive(Clone, Debug, Serialize)]
pub struct Contradiction {
    pub inode: Ino,
    pub path: String,
    pub what: String,
}

/// What the commit says against itself, whatever the log says: a wrong count
/// can be the log's by chance.
#[derive(Clone, Debug, Default, Serialize)]
pub struct Contradictions {
    pub total: u64,
    /// At most a hundred of each kind.
    pub first: Vec<Contradiction>,
}

#[derive(Clone, Debug, Serialize)]
pub struct Report {
    pub verdict: Verdict,
    /// Why the commit can't be checked.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub commit: Option<u64>,
    pub author: Option<u64>,
    pub commit_unix_ms: Option<i64>,
    /// The position in the log that the commit claims.
    pub applied: u64,
    /// How far the log reached when the check began.
    pub log_end: u64,
    /// Segments replayed, the skipped ones included.
    pub segments: u64,
    /// Segments of a lease that was over: every node skips them.
    pub fenced: u64,
    /// Files, folders, names and records that differ, times aside.
    pub different: u64,
    pub totals: BTreeMap<Kind, u64>,
    /// The first ones, in the order of the tree.
    pub differences: Vec<Difference>,
    /// Files and folders of which only the times differ.
    pub times_differ: u64,
    pub times: Vec<Difference>,
    pub contradicts_itself: Contradictions,
    pub hit_nothing: HitNothing,
    /// Snapshots, known at that position, that froze this commit.
    pub snapshots_of_this_commit: Vec<String>,
    pub not_compared: Vec<String>,
}

impl Report {
    fn new(verdict: Verdict) -> Report {
        Report {
            verdict,
            reason: None,
            commit: None,
            author: None,
            commit_unix_ms: None,
            applied: 0,
            log_end: 0,
            segments: 0,
            fenced: 0,
            different: 0,
            totals: BTreeMap::new(),
            differences: Vec::new(),
            times_differ: 0,
            times: Vec::new(),
            contradicts_itself: Contradictions::default(),
            hit_nothing: HitNothing::default(),
            snapshots_of_this_commit: Vec::new(),
            not_compared: Vec::new(),
        }
    }

    /// 1 to 3 are not used: 1 is any error, and says nothing of the commit.
    pub fn exit_code(&self) -> i32 {
        match self.verdict {
            Verdict::Equal | Verdict::NothingToCheck => 0,
            Verdict::Different => 10,
            Verdict::TimesDiffer => 11,
            Verdict::NotCheckable => 12,
            Verdict::Inconsistent => 13,
        }
    }

    /// The result for a person, one sentence a line.
    pub fn summary(&self) -> String {
        let Some(commit) = self.commit else {
            return match &self.reason {
                Some(why) => format!(
                    "The newest commit can't be checked: {why}. This says nothing about whether \
                     the commit is right."
                ),
                None => {
                    "This file system has no metadata commit yet: nothing to check.".to_string()
                }
            };
        };
        let mut lines = Vec::new();
        if self.hit_nothing.total > 0 {
            lines.push(format!(
                "{} recorded changes refer to files that the log never had. They have no effect \
                 on any node; the programs that made them may have been told that they succeeded.",
                self.hit_nothing.total
            ));
        }
        let against_itself = self.contradicts_itself.total;
        if against_itself > 0 && self.verdict == Verdict::Different {
            lines.push(format!(
                "The commit also contradicts itself: {against_itself} times (the first ones are \
                 listed above)."
            ));
        }
        let applied = self.applied;
        match self.verdict {
            Verdict::Equal | Verdict::NothingToCheck => lines.push(format!(
                "Commit {commit} shows exactly what the log says up to position {applied}. \
                 Changes after that were not checked."
            )),
            Verdict::Different => {
                lines.push(
                    "Snapshots of this commit show the same wrong state; see `snapshot ls`, \
                     column seq."
                        .to_string(),
                );
                let only_snapshots = self.totals.keys().all(|kind| *kind == Kind::Snapshot);
                let wrong = if only_snapshots {
                    ""
                } else {
                    " Nodes that start from this commit show the wrong state."
                };
                lines.push(format!(
                    "Commit {commit} does NOT match the log: {} entries differ (the first ones are \
                     listed above).{wrong} Nothing was changed. Don't delete any node's data folder and \
                     don't start new nodes until this has been looked at.",
                    self.different
                ));
            }
            Verdict::TimesDiffer => lines.push(format!(
                "Commit {commit} matches the log except for the times of {} files or folders. \
                 Names and contents are the same.",
                self.times_differ
            )),
            Verdict::Inconsistent => {
                let times = match self.times_differ {
                    0 => String::new(),
                    more => format!(", except for the times of {more} files or folders"),
                };
                lines.push(format!(
                    "Commit {commit} matches the log up to position {applied}{times}, but \
                     contradicts itself: {against_itself} times (the first ones are listed above). Nothing was \
                     changed. Please report this."
                ));
            }
            Verdict::NotCheckable => lines.push(format!(
                "Commit {commit} can't be checked: {}. This says nothing about whether the \
                 commit is right.",
                self.reason.as_deref().unwrap_or("unknown reason")
            )),
        }
        lines.join("\n")
    }
}

/// Why a check ends without having compared everything.
#[derive(Debug)]
pub(crate) enum Stop {
    /// What the bucket holds does not allow a comparison.
    NotCheckable(String),
    /// The check itself failed. It says nothing of the bucket.
    Failed(anyhow::Error),
}

pub(crate) type Checked<T> = std::result::Result<T, Stop>;

/// For what the check's own store or disk answers.
fn failed(error: impl Into<anyhow::Error>) -> Stop {
    Stop::Failed(error.into())
}

/// An error of reading `what` from the bucket: is the object gone or damaged,
/// or was it not read?
fn read_error(what: &str, error: impl Into<anyhow::Error>) -> Stop {
    let error = error.into();
    for cause in error.chain() {
        match cause.downcast_ref::<object_store::Error>() {
            Some(object_store::Error::NotFound { .. }) => break,
            Some(_) => return Stop::Failed(error.context(format!("reading {what}"))),
            // (A decoder's is one too, without a number of the system's.)
            None if (cause.downcast_ref::<std::io::Error>())
                .is_some_and(|e| e.raw_os_error().is_some()) =>
            {
                return Stop::Failed(error.context(format!("reading {what}")))
            }
            None => {}
        }
    }
    Stop::NotCheckable(format!("{what} can't be read: {error:#}"))
}

/// A new folder, and nothing else, for the check's files. Gone when dropped.
struct WorkDir(PathBuf);

impl WorkDir {
    fn new(within: &Path) -> Result<WorkDir> {
        use std::os::unix::fs::DirBuilderExt;
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        loop {
            let number = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let name = format!("constellation-logcheck-{}-{number}", std::process::id());
            let dir = within.join(name);
            // (The names of an encrypted file system are in it, in the clear.)
            match std::fs::DirBuilder::new().mode(0o700).create(&dir) {
                Ok(()) => return Ok(WorkDir(dir)),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(e) => {
                    return Err(e).with_context(|| format!("making the folder {}", dir.display()))
                }
            }
        }
    }
}

impl Drop for WorkDir {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.0) {
            tracing::warn!(%error, path = %self.0.display(), "the check's folder stays: delete it by hand");
        }
    }
}

async fn stopped(mut stop: watch::Receiver<bool>) {
    if stop.wait_for(|stop| *stop).await.is_err() {
        // Nobody is left who could stop it.
        std::future::pending::<()>().await;
    }
}

fn interrupted() -> Stop {
    failed(anyhow::anyhow!("it was interrupted"))
}

/// Check a commit of the bucket `backend` against its log.
///
/// # Errors
/// The check did not finish, and there is no result.
pub async fn run(
    backend: Arc<dyn ObjectStore>,
    keys: Option<SharedE2eKeys>,
    options: Options,
) -> Result<Report> {
    let store = crate::guard::read_only(backend);
    let log = match keys {
        Some(keys) => LogStore::new_e2e(store, keys),
        None => LogStore::new(store),
    }
    .with_partition(PARTITION);
    let within = options.work_dir.clone().unwrap_or_else(std::env::temp_dir);
    let work = WorkDir::new(&within)?;
    (options.progress)(&format!("working in {}", work.0.display()));

    let mut report = Report::new(Verdict::NothingToCheck);
    match check(&log, &work.0, options, &mut report).await {
        Ok(()) => Ok(report),
        Err(Stop::Failed(error)) => Err(error),
        Err(Stop::NotCheckable(reason)) => {
            // Nothing of the part before: it could be taken for a result.
            let found = std::mem::replace(&mut report, Report::new(Verdict::NotCheckable));
            report.reason = Some(reason);
            report.commit = found.commit;
            report.author = found.author;
            report.commit_unix_ms = found.commit_unix_ms;
            report.applied = found.applied;
            report.log_end = found.log_end;
            Ok(report)
        }
    }
}

async fn check(log: &LogStore, work: &Path, options: Options, report: &mut Report) -> Checked<()> {
    let stop = options.stop.clone();
    let reader = ChainReader::for_log(log, &work.join("nodes")).map_err(failed)?;
    let prepared = async {
        let Some(commit) = find_commit(&reader, options.commit, report).await? else {
            return Ok(None);
        };
        let after = log.list_segments_from(commit.applied.saturating_add(1));
        let after = after.await.map_err(|e| read_error("the log", e))?;
        report.log_end = after.last().copied().unwrap_or(commit.applied);
        let root = commit.root(SHARD0).ok_or_else(|| {
            Stop::NotCheckable(format!("commit {} names no tree of the files", commit.seq))
        })?;
        let catalog = refresh(&reader.cache).await;
        catalog.map_err(|e| read_error("the list of the tree's packs", e))?;

        let meta = Meta::open(work.join("replay.db")).map_err(failed)?;
        replay(log, &meta, commit.applied, &options, report).await?;
        check_snapshots(&reader, &meta, &commit, options.max_differences, report).await?;
        Ok(Some((commit, root, meta)))
    };
    let prepared = tokio::select! {
        prepared = prepared => prepared?,
        () = stopped(stop) => return Err(interrupted()),
    };
    let Some((commit, root, meta)) = prepared else {
        return Ok(());
    };

    let nodes = Stoppable {
        nodes: reader.cache.clone(),
        stop: options.stop.clone(),
    };
    let tree = Tree::with_config(nodes, reader.config).map_err(failed)?;
    let sides = Sides {
        commit: CommitSide {
            tree,
            root,
            cache: reader.cache.clone(),
            handle: tokio::runtime::Handle::current(),
        },
        blobs: reader.blobs.clone(),
        keys: commit.agg.keys,
    };
    let mut found = report.clone();
    // Not given up when the check is stopped: it uses the folder, and looks itself.
    let compared = tokio::task::spawn_blocking(move || {
        compare(&sides, &meta, &options, &mut found).map(|()| found)
    });
    *report = compared.await.map_err(failed)??;

    report.not_compared = vec![
        format!("changes after position {}", commit.applied),
        "what the commit says of the log beside the files (answered requests, floors, \
         delegations' streams)"
            .to_string(),
        "renames whose source the log does not have: they leave no trace and are not counted"
            .to_string(),
    ]
    .into_iter()
    .chain(std::mem::take(&mut report.not_compared))
    .collect();
    let against_itself = report.contradicts_itself.total;
    report.verdict = match (report.different, against_itself, report.times_differ) {
        (0, 0, 0) => Verdict::Equal,
        (0, 0, _) => Verdict::TimesDiffer,
        (0, ..) => Verdict::Inconsistent,
        _ => Verdict::Different,
    };
    Ok(())
}

/// The commit to check, exactly that one: not an older one if it can't be read.
async fn find_commit(
    reader: &ChainReader,
    wanted: Option<u64>,
    report: &mut Report,
) -> Checked<Option<Commit>> {
    let listed = reader.chain.list_from(0).await;
    let listed = listed.map_err(|e| read_error("the list of commits", e))?;
    let Some(newest) = listed.last().copied() else {
        return match wanted {
            Some(seq) => Err(failed(anyhow::anyhow!(
                "there is no commit {seq}: this file system has none yet"
            ))),
            None => Ok(None),
        };
    };
    let seq = wanted.unwrap_or(newest);
    let missing = || {
        failed(anyhow::anyhow!(
            "there is no commit {seq}; the newest one is {newest}"
        ))
    };
    if !listed.contains(&seq) {
        return Err(missing());
    }
    report.commit = Some(seq);
    let commit = reader.chain.get(seq).await;
    let commit = commit.map_err(|e| read_error(&format!("commit {seq}"), e))?;
    let commit = commit.ok_or_else(missing)?;
    report.author = Some(commit.author);
    report.commit_unix_ms = Some(commit.unix_ms);
    report.applied = commit.applied;
    Ok(Some(commit))
}

// --------------------------------------------------------------- the replay

/// The segments from `from` on, at least one and at most a window, none after `to`.
async fn fetch(log: LogStore, from: u64, to: u64) -> Checked<Vec<(u64, Vec<u8>)>> {
    let count = usize::try_from(WINDOW.min(to - from + 1)).map_err(failed)?;
    let mut attempt = 1;
    loop {
        let error = match log.get_run_prefix(from, count).await {
            Ok(run) if !run.is_empty() => return Ok(run),
            // What came is contiguous; the one after it is asked for next.
            Err(PartialRun { prefix, .. }) if !prefix.is_empty() => return Ok(prefix),
            Ok(_) => match log
                .inner()
                .head(&layout::log_segment(PARTITION, from))
                .await
            {
                Err(object_store::Error::NotFound { .. }) => return Err(gap(&log, from).await),
                Ok(_) => anyhow::anyhow!("it was not found, and is there"),
                Err(error) => error.into(),
            },
            Err(PartialRun { error, .. }) => match error {
                StoreError::ObjectStore(error) => error.into(),
                damaged => return Err(unreadable(from, &damaged)),
            },
        };
        if attempt >= FETCH_ATTEMPTS {
            let what = format!("segment {from} could not be fetched in {attempt} attempts");
            return Err(Stop::Failed(error.context(what)));
        }
        tracing::warn!(segment = from, error = %format!("{error:#}"), attempt, "fetching a log segment failed; retrying");
        tokio::time::sleep(Duration::from_millis(200) * attempt).await;
        attempt += 1;
    }
}

fn unreadable(seq: u64, why: &dyn std::fmt::Display) -> Stop {
    Stop::NotCheckable(format!("segment {seq} can't be read: {why}"))
}

async fn gap(log: &LogStore, seq: u64) -> Stop {
    if seq == 1 {
        // Only for the text: that segment 1 is missing is known.
        if let Ok(Some(first)) = log.first_segment_from(1).await {
            return Stop::NotCheckable(format!("the log begins at segment {first}"));
        }
    }
    Stop::NotCheckable(format!("segment {seq} is missing"))
}

async fn replay(
    log: &LogStore,
    meta: &Meta,
    applied: u64,
    options: &Options,
    report: &mut Report,
) -> Checked<()> {
    let mut max_epoch = 0;
    let range = (1, applied);
    let each = |seq: u64, segment: &Segment, step: &Replayed| {
        report.segments += 1;
        match step {
            Replayed::Fenced => report.fenced += 1,
            Replayed::Applied(done) => {
                report.hit_nothing.skipped += done.skipped as u64;
                let found = &mut report.hit_nothing;
                note_misses(meta, seq, segment, options.max_differences, found)?;
            }
        }
        Ok(())
    };
    replay_range(log, meta, range, &mut max_epoch, &*options.progress, each).await
}

/// Apply the segments `range.0..=range.1` to `meta`, as a node that tails the
/// log does, and tell `each` what came of every one. `max_epoch` carries over
/// from the segments before the range.
pub(crate) async fn replay_range(
    log: &LogStore,
    meta: &Meta,
    (from, to): (u64, u64),
    max_epoch: &mut u64,
    progress: &(dyn Fn(&str) + Send + Sync),
    mut each: impl FnMut(u64, &Segment, &Replayed) -> Checked<()>,
) -> Checked<()> {
    let mut told = Instant::now();
    let mut next = from;
    let mut coming = (from <= to).then(|| tokio::spawn(fetch(log.clone(), from, to)));
    while let Some(window) = coming.take() {
        let window = window.await.map_err(failed)??;
        next += window.len() as u64;
        if next <= to {
            coming = Some(tokio::spawn(fetch(log.clone(), next, to)));
        }
        for (seq, body) in window {
            let segment = decode(&body).map_err(|e| unreadable(seq, &e))?;
            let step = replay_segment(meta, seq, &segment, max_epoch)
                .with_context(|| format!("replaying log segment {seq}"));
            each(seq, &segment, &step.map_err(failed)?)?;
            if told.elapsed() >= PROGRESS_EVERY {
                told = Instant::now();
                progress(&format!("segment {seq} of {to}"));
            }
            // (Applying does not wait for anything: let a stop through.)
            tokio::task::yield_now().await;
        }
    }
    Ok(())
}

/// The records of an applied segment whose file is nowhere, not even among the
/// deleted ones: those stay in this store, as nothing ends their time here.
fn note_misses(
    meta: &Meta,
    seq: u64,
    segment: &Segment,
    keep: usize,
    found: &mut HitNothing,
) -> Checked<()> {
    for (at, record) in segment.records.iter().enumerate() {
        let (kind, ino, name) = match record {
            LogRecord::Create { ino, name, .. } => ("create", *ino, Some(name)),
            LogRecord::Mkdir { ino, name, .. } => ("mkdir", *ino, Some(name)),
            LogRecord::Symlink { ino, name, .. } => ("symlink", *ino, Some(name)),
            LogRecord::Mknod { ino, name, .. } => ("mknod", *ino, Some(name)),
            LogRecord::Setattr { ino, .. } => ("setattr", *ino, None),
            LogRecord::WriteManifest { ino, .. } => ("write", *ino, None),
            LogRecord::SetXattr { ino, .. } => ("set_xattr", *ino, None),
            LogRecord::RemoveXattr { ino, .. } => ("remove_xattr", *ino, None),
            _ => continue,
        };
        if meta.getattr(ino).map_err(failed)?.is_some() {
            continue;
        }
        found.total += 1;
        if found.first.len() < keep {
            let request = segment.records[at..].iter().find_map(|r| match r {
                LogRecord::Completed { rid } => {
                    Some(format!("{}:{}:{}", rid.node, rid.incarnation, rid.seq))
                }
                _ => None,
            });
            found.first.push(Hit {
                segment: seq,
                node: segment.node,
                request,
                record: kind,
                inode: ino,
                name: name.map(|name| readable(name.as_bytes())),
            });
        }
    }
    Ok(())
}

/// Every snapshot the log knows at the commit's position froze the tree of the
/// commit it names.
async fn check_snapshots(
    reader: &ChainReader,
    meta: &Meta,
    checked: &Commit,
    keep: usize,
    report: &mut Report,
) -> Checked<()> {
    let mut roots: BTreeMap<u64, Option<NodeHash>> = BTreeMap::new();
    roots.insert(checked.seq, checked.root(SHARD0));
    let mut unknown = 0u64;
    for row in meta.snapshots(None).map_err(failed)? {
        let label = readable(format!("{}@{}", row.path, row.name).as_bytes());
        let wrong = match SnapshotRoot::parse(&row.root_hash) {
            Err(error) => Some(format!("snapshot {label}: {error:#}")),
            Ok(frozen) => {
                if frozen.seq == checked.seq {
                    report.snapshots_of_this_commit.push(label.clone());
                }
                let root = match roots.get(&frozen.seq) {
                    Some(root) => *root,
                    None => {
                        let what = format!("commit {} of snapshot {label}", frozen.seq);
                        let root = match reader.chain.get(frozen.seq).await {
                            Ok(commit) => commit.and_then(|commit| commit.root(SHARD0)),
                            Err(error) => match read_error(&what, error) {
                                Stop::NotCheckable(_) => None,
                                failed => return Err(failed),
                            },
                        };
                        roots.insert(frozen.seq, root);
                        root
                    }
                };
                match root {
                    None => {
                        unknown += 1;
                        None
                    }
                    Some(root) if root == frozen.root => None,
                    Some(_) => Some(format!(
                        "snapshot {label} names commit {} with another tree than that commit has",
                        frozen.seq
                    )),
                }
            }
        };
        if let Some(detail) = wrong {
            let line = Difference {
                detail: Some(detail),
                ..Difference::of(vec![Kind::Snapshot])
            };
            note(report, keep, line);
        }
    }
    if unknown > 0 {
        report.not_compared.push(format!(
            "the trees of {unknown} snapshots: the commits they name are gone or can't be read"
        ));
    }
    Ok(())
}

// ----------------------------------------------------------- the comparison

impl Difference {
    fn of(kinds: Vec<Kind>) -> Difference {
        Difference {
            kinds,
            inode_in_commit: None,
            inode_in_log: None,
            path_in_commit: None,
            path_in_log: None,
            detail: None,
        }
    }
}

fn note(report: &mut Report, keep: usize, line: Difference) {
    let (total, list) = if line.kinds.is_empty() {
        (&mut report.times_differ, &mut report.times)
    } else {
        for kind in &line.kinds {
            *report.totals.entry(*kind).or_default() += 1;
        }
        (&mut report.different, &mut report.differences)
    };
    *total += 1;
    if list.len() < keep {
        list.push(line);
    }
}

/// A name for a terminal: no control characters.
pub(crate) fn readable(name: &[u8]) -> String {
    let mut out = String::new();
    for c in String::from_utf8_lossy(name).chars() {
        if c.is_control() {
            out.extend(c.escape_default());
        } else {
            out.push(c);
        }
    }
    out
}

type Visit<'a> = &'a mut dyn FnMut(&[u8], &[u8]) -> Checked<bool>;

/// One of the two trees, in the form in which a commit has it.
trait Side {
    fn get(&self, key: &[u8]) -> Checked<Option<Vec<u8>>>;
    /// The entries of `range` in key order, until `visit` answers false.
    fn scan(&self, range: &KeyRange, visit: Visit<'_>) -> Checked<()>;
    fn damaged(&self, what: String) -> Stop;

    /// A hash of all entries of `range`.
    fn digest(&self, range: &KeyRange) -> Checked<blake3::Hash> {
        let mut hasher = blake3::Hasher::new();
        self.scan(range, &mut |key, value| {
            for part in [key, value] {
                hasher.update(&(part.len() as u64).to_le_bytes());
                hasher.update(part);
            }
            Ok(true)
        })?;
        Ok(hasher.finalize())
    }

    /// The path of `ino` by the first name of each folder above it. `None`: no
    /// way leads to the top.
    fn path(&self, ino: Ino) -> Checked<Option<String>> {
        let mut names = Vec::new();
        let mut seen = BTreeSet::new();
        let mut at = ino;
        while at != ROOT_INO {
            if !seen.insert(at) || seen.len() > DEEPEST {
                return Ok(None);
            }
            let mut first = None;
            self.scan(&keys::names_of(at), &mut |key, _| {
                if let Ok(Key::RDentry {
                    parent_ino, name, ..
                }) = Key::parse(key)
                {
                    first = Some((parent_ino, readable(name)));
                }
                Ok(false)
            })?;
            let Some((parent, name)) = first else {
                return Ok(None);
            };
            names.push(name);
            at = parent;
        }
        names.reverse();
        Ok(Some(format!("/{}", names.join("/"))))
    }

    fn path_or_inode(&self, ino: Ino) -> Checked<String> {
        let path = self.path(ino)?;
        Ok(path.unwrap_or_else(|| format!("inode {ino}, no path")))
    }

    fn path_of_name(&self, parent: Ino, name: &[u8]) -> Checked<String> {
        let folder = self.path_or_inode(parent)?;
        Ok(format!(
            "{}/{}",
            folder.trim_end_matches('/'),
            readable(name)
        ))
    }
}

/// The nodes of the commit's tree, until the check is stopped.
#[derive(Clone)]
struct Stoppable {
    nodes: Arc<NodeCache>,
    stop: watch::Receiver<bool>,
}

impl NodeStore for Stoppable {
    fn get(&self, hash: &NodeHash) -> std::result::Result<Arc<[u8]>, MtreeError> {
        if *self.stop.borrow() {
            return Err(MtreeError::Closed);
        }
        self.nodes.get(hash)
    }

    fn put(&self, _: NodeHash, _: u8, _: Vec<u8>) -> std::result::Result<(), MtreeError> {
        Err(MtreeError::Closed) // (Nothing here writes.)
    }
}

struct CommitSide {
    tree: Tree<Stoppable>,
    root: NodeHash,
    cache: Arc<NodeCache>,
    handle: tokio::runtime::Handle,
}

impl CommitSide {
    fn error(&self, error: MtreeError) -> Stop {
        const WHAT: &str = "a part of the commit's tree";
        if matches!(error, MtreeError::Closed) {
            return interrupted();
        }
        let MtreeError::MissingNode(hash) = &error else {
            return read_error(WHAT, error);
        };
        // The cache says "missing" whatever kept it from reading the node.
        if let Err(error) = self.handle.block_on(refresh(&self.cache)) {
            return read_error("the list of the tree's packs", error);
        }
        let Some(at) = self.cache.location_of(hash) else {
            return read_error(WHAT, error);
        };
        let packs = self.cache.packs();
        let read = packs.get_node_bytes(&at.pack, hash, at.offset, at.compressed_len);
        match self.handle.block_on(read) {
            Err(error) => read_error(WHAT, error),
            Ok(_) => failed(anyhow::anyhow!("{WHAT} was not read at first")),
        }
    }
}

/// Learn where the tree's nodes are. A node that compacts can delete a pack
/// between the list and the read of its index; the next list has the new one.
async fn refresh(cache: &NodeCache) -> std::result::Result<(), StoreError> {
    match cache.refresh_catalog().await {
        Err(StoreError::ObjectStore(object_store::Error::NotFound { .. })) => {
            cache.refresh_catalog().await.map(drop)
        }
        other => other.map(drop),
    }
}

impl Side for CommitSide {
    fn get(&self, key: &[u8]) -> Checked<Option<Vec<u8>>> {
        self.tree.get(&self.root, key).map_err(|e| self.error(e))
    }

    fn scan(&self, range: &KeyRange, visit: Visit<'_>) -> Checked<()> {
        let cursor = self.tree.cursor_at(&self.root, range.start());
        let mut cursor = cursor.map_err(|e| self.error(e))?;
        while let Some((key, value)) = cursor.entry().map_err(|e| self.error(e))? {
            if !key.starts_with(range.prefix()) || !visit(key, value)? {
                break;
            }
            cursor.next().map_err(|e| self.error(e))?;
        }
        Ok(())
    }

    fn damaged(&self, what: String) -> Stop {
        Stop::NotCheckable(format!("the commit's tree is damaged: {what}"))
    }
}

struct LogSide<'a> {
    meta: &'a Meta,
    snap: &'a fjall::Snapshot,
    blobs: &'a BlobStore,
    /// Empty: this store has no work of its own, or all of it is to be seen.
    view: LogPrefixView,
    /// Keys that are left out of a comparison, on both its sides.
    skip: &'a BTreeSet<Vec<u8>>,
}

impl LogSide<'_> {
    /// `value` as a publish writes it. It only hashes: nothing is stored.
    fn published(&self, key: &[u8], value: &[u8]) -> Checked<Vec<u8>> {
        let LogSide {
            meta, snap, blobs, ..
        } = self;
        crate::mtree_publish::republish_present(meta, snap, &self.view, blobs, key, value)
            .map(|(value, _)| value)
            .map_err(failed)
    }
}

impl Side for LogSide<'_> {
    fn get(&self, key: &[u8]) -> Checked<Option<Vec<u8>>> {
        if self.skip.contains(key) {
            return Ok(None);
        }
        let value = self.meta.ns_get_at(self.snap, key).map_err(failed)?;
        value.map(|value| self.published(key, &value)).transpose()
    }

    fn scan(&self, range: &KeyRange, visit: Visit<'_>) -> Checked<()> {
        for entry in self.meta.ns_from_at(self.snap, range.start()) {
            let (key, value) = entry.map_err(failed)?;
            if !key.starts_with(range.prefix()) {
                break;
            }
            if !self.skip.contains(&key) && !visit(&key, &self.published(&key, &value)?)? {
                break;
            }
        }
        Ok(())
    }

    fn damaged(&self, what: String) -> Stop {
        failed(anyhow::anyhow!("the replayed store is damaged: {what}"))
    }
}

/// What the comparison takes along to its thread.
struct Sides {
    commit: CommitSide,
    blobs: BlobStore,
    /// The number of entries the commit says it has.
    keys: u64,
}

/// Walk both trees side by side. Memory does not grow with either, nor with the
/// number of differences.
fn compare(sides: &Sides, meta: &Meta, options: &Options, report: &mut Report) -> Checked<()> {
    let compared = meta.read_consistent(
        |snap| -> Result<Checked<()>, constellation_meta::MetaError> {
            let log = LogSide {
                meta,
                snap,
                blobs: &sides.blobs,
                view: LogPrefixView::default(),
                skip: &BTreeSet::new(),
            };
            Ok(compare_at(sides, &log, options, report).and_then(|()| {
                (options.progress)("compared; now the commit against itself");
                check_itself(&sides.commit, options.max_differences, report)
            }))
        },
    );
    compared.map_err(failed)?
}

/// Whether the parts of the commit fit each other. The first two are `fsck`'s;
/// that one leaves the folders' links out.
fn check_itself(commit: &CommitSide, keep: usize, report: &mut Report) -> Checked<()> {
    let error = |error: anyhow::Error| match error.downcast::<MtreeError>() {
        Ok(error) => commit.error(error),
        Err(error) => read_error("the commit's tree", error),
    };
    let tree = Tree::with_config(commit.tree.store().clone(), *commit.tree.config());
    let reader = TreeReader::new(tree.map_err(|e| commit.error(e))?, commit.root);
    let names = reader.check_dentry_forms().map_err(error)?;
    let files = reader.check_link_counts().map_err(error)?;
    let folders = reader.check_folder_links().map_err(error)?;

    let mut found = Contradictions {
        total: names.violations + files.violations + folders.violations,
        first: Vec::new(),
    };
    for wrong in folders.first.iter().take(keep) {
        found.first.push(Contradiction {
            inode: wrong.ino,
            path: commit.path_or_inode(wrong.ino)?,
            what: format!(
                "the folder has {} links, and {} for its {} subfolders are right",
                wrong.nlink,
                wrong.names + 2,
                wrong.names
            ),
        });
    }
    for wrong in files.first.iter().take(keep - found.first.len()) {
        found.first.push(Contradiction {
            inode: wrong.ino,
            path: commit.path_or_inode(wrong.ino)?,
            what: format!(
                "the file has {} links and {} names",
                wrong.nlink, wrong.names
            ),
        });
    }
    for wrong in names.first.iter().take(keep - found.first.len()) {
        found.first.push(Contradiction {
            inode: wrong.ino,
            path: commit.path_of_name(wrong.parent, &wrong.name)?,
            what: format!("the name's entry: {}", wrong.what),
        });
    }
    report.contradicts_itself = found;
    Ok(())
}

fn compare_at(
    sides: &Sides,
    log: &LogSide<'_>,
    options: &Options,
    report: &mut Report,
) -> Checked<()> {
    let commit = &sides.commit;
    let theirs = commit.tree.cursor(&commit.root);
    let mut theirs = theirs.map_err(|e| commit.error(e))?;
    let theirs = move || {
        let entry = theirs.entry().map_err(|e| commit.error(e))?;
        let entry = entry.map(|(key, value)| (key.to_vec(), value.to_vec()));
        if entry.is_some() {
            theirs.next().map_err(|e| commit.error(e))?;
        }
        Ok(entry)
    };
    let in_commit = walk(
        (commit, theirs),
        (log, log.entries()),
        options.max_differences,
        &options.stop,
        &*options.progress,
        report,
    )?;
    if in_commit != sides.keys {
        return Err(Stop::NotCheckable(format!(
            "its tree has {in_commit} entries and the commit says {}; `fsck` tells more",
            sides.keys
        )));
    }
    Ok(())
}

type Entry = Option<(Vec<u8>, Vec<u8>)>;

impl LogSide<'_> {
    /// All entries in key order, one a call, as a publish writes them.
    fn entries(&self) -> impl FnMut() -> Checked<Entry> + '_ {
        let mut all = self.meta.ns_from_at(self.snap, &[]);
        move || loop {
            let Some((key, value)) = all.next().transpose().map_err(failed)? else {
                return Ok(None);
            };
            if !self.skip.contains(&key) {
                let value = self.published(&key, &value)?;
                return Ok(Some((key, value)));
            }
        }
    }
}

/// Walk two sides, each with its entries in key order, and note in `report`
/// what differs. The first is the one that is judged: what `report` calls the
/// commit. Returns how many entries it has.
fn walk(
    (commit, mut theirs): (&dyn Side, impl FnMut() -> Checked<Entry>),
    (log, mut ours): (&dyn Side, impl FnMut() -> Checked<Entry>),
    keep: usize,
    stop: &watch::Receiver<bool>,
    progress: &(dyn Fn(&str) + Send + Sync),
    report: &mut Report,
) -> Checked<u64> {
    use std::cmp::Ordering;
    let mut found = Findings {
        commit,
        log,
        keep,
        report,
        xattrs_of: None,
        top_folder_times: false,
        times_seen: false,
        other_seen: false,
    };
    let before = found.report.different;
    let mut told = Instant::now();
    let (mut walked, mut in_commit) = (0u64, 0u64);
    let mut their = theirs()?;
    let mut our = ours()?;
    loop {
        let order = match (&their, &our) {
            (None, None) => break,
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (Some((their, _)), Some((our, _))) => their.cmp(our),
        };
        match (order, &their, &our) {
            (Ordering::Less, Some((key, value)), _) => found.differs(key, Some(value), None)?,
            (Ordering::Greater, _, Some((key, value))) => found.differs(key, None, Some(value))?,
            (Ordering::Equal, Some((key, theirs)), Some((_, value))) if theirs != value => {
                found.differs(key, Some(theirs), Some(value))?;
            }
            _ => {}
        }
        if order != Ordering::Greater {
            in_commit += 1;
            their = theirs()?;
        }
        if order != Ordering::Less {
            our = ours()?;
        }
        walked += 1;
        if walked.is_multiple_of(1024) {
            if *stop.borrow() {
                return Err(interrupted());
            }
            if told.elapsed() >= PROGRESS_EVERY {
                told = Instant::now();
                progress(&format!("comparing: {walked} entries so far"));
            }
        }
    }
    // Each entry may leave it to another one to be reported. If none did, that
    // is a fault of this file, and must not pass for "the same".
    let told_of = found.report.different > before;
    let told_times = told_of || found.report.times_differ > 0 || found.top_folder_times;
    if (found.other_seen && !told_of) || (found.times_seen && !told_times) {
        return Err(failed(anyhow::anyhow!(
            "the check contradicts itself: entries differ and none was reported"
        )));
    }
    if found.top_folder_times {
        // A store gives the top folder the time at which it was made, and the
        // log has no record of that.
        let line = "the times of the top folder: not compared";
        found.report.not_compared.push(line.to_string());
    }
    Ok(in_commit)
}

/// How a node's own view differs from the log replayed to where the node says
/// it is, for `heal keep`. In the report, "commit" is the node.
pub(crate) fn compare_stores(
    node: &Meta,
    replayed: &Meta,
    blobs: &BlobStore,
    skip: &BTreeSet<Vec<u8>>,
    stop: &watch::Receiver<bool>,
    progress: &(dyn Fn(&str) + Send + Sync),
) -> Checked<Report> {
    let mut report = Report::new(Verdict::Equal);
    let compared = node.read_consistent(|node_snap| {
        replayed.read_consistent(
            |log_snap| -> Result<Checked<u64>, constellation_meta::MetaError> {
                let side = |meta, snap| LogSide {
                    meta,
                    snap,
                    blobs,
                    view: LogPrefixView::default(),
                    skip,
                };
                let theirs = side(node, node_snap);
                let ours = side(replayed, log_snap);
                Ok(walk(
                    (&theirs, theirs.entries()),
                    (&ours, ours.entries()),
                    usize::MAX,
                    stop,
                    progress,
                    &mut report,
                ))
            },
        )
    });
    compared.map_err(failed)??;
    Ok(report)
}

/// How far two values of one key are the same.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Alike {
    Fully,
    ButForTimes,
    /// Or written in another way.
    Not,
}

fn alike_if(same_bytes: bool, same_but_for_times: bool, same_times: bool) -> Alike {
    match (same_bytes, same_but_for_times, same_times) {
        (true, ..) => Alike::Fully,
        (_, true, false) => Alike::ButForTimes,
        _ => Alike::Not,
    }
}

fn times(attrs: &Attrs) -> (i64, i64) {
    (attrs.mtime_ns, attrs.ctime_ns)
}

fn alike_inodes(a: &[u8], b: &[u8]) -> Alike {
    let timeless = |value: &[u8]| {
        let mut record = InodeRecord::decode(value).ok()?;
        let times = times(&record.attrs);
        (record.attrs.mtime_ns, record.attrs.ctime_ns) = (0, 0);
        Some((record, times))
    };
    let Some(((x, x_times), (y, y_times))) = timeless(a).zip(timeless(b)) else {
        return Alike::Not;
    };
    alike_if(a == b, x == y, x_times == y_times)
}

fn alike_dentries(a: &[u8], b: &[u8]) -> Alike {
    let timeless = |value: &[u8]| {
        let mut record = DentryRecord::decode(value).ok()?;
        let times = record.attrs.as_ref().map(times);
        if let Some(attrs) = &mut record.attrs {
            (attrs.mtime_ns, attrs.ctime_ns) = (0, 0);
        }
        Some((record, times))
    };
    let Some(((x, x_times), (y, y_times))) = timeless(a).zip(timeless(b)) else {
        return Alike::Not;
    };
    alike_if(a == b, x == y, x_times == y_times)
}

/// The file that a name's entry on `side` is of.
fn named(side: &dyn Side, parent: Ino, name: &[u8], value: Option<&[u8]>) -> Checked<Option<Ino>> {
    let record = value.map(DentryRecord::decode).transpose();
    let record = record
        .map_err(|e| side.damaged(format!("name {} in inode {parent}: {e}", readable(name))))?;
    Ok(record.map(|record| record.ino))
}

/// Turns entries that differ into files and names that differ. A file that is
/// missing on one side is three entries or more, and one line: the entry of its
/// name reports it, and the others look there, as nothing may be remembered.
struct Findings<'a> {
    commit: &'a dyn Side,
    log: &'a dyn Side,
    keep: usize,
    report: &'a mut Report,
    /// The last file whose separate xattrs were seen to differ.
    xattrs_of: Option<Ino>,
    top_folder_times: bool,
    /// An entry differed in its times only.
    times_seen: bool,
    /// An entry differed in something else.
    other_seen: bool,
}

impl Findings<'_> {
    /// Both sides' value at `key` are the same.
    fn same(&self, key: &[u8]) -> Checked<bool> {
        Ok(self.commit.get(key)? == self.log.get(key)?)
    }

    fn same_range(&self, range: &KeyRange) -> Checked<bool> {
        Ok(self.commit.digest(range)? == self.log.digest(range)?)
    }

    fn differs(&mut self, key: &[u8], commit: Option<&[u8]>, log: Option<&[u8]>) -> Checked<()> {
        let side = match commit {
            Some(_) => self.commit,
            None => self.log,
        };
        let parsed = Key::parse(key).map_err(|e| side.damaged(e.to_string()))?;
        let both = commit.zip(log);
        let alike = match parsed {
            Key::Inode { .. } => both.map(|(a, b)| alike_inodes(a, b)),
            Key::Dentry { .. } => both.map(|(a, b)| alike_dentries(a, b)),
            _ => None,
        };
        match alike {
            Some(Alike::ButForTimes) => self.times_seen = true,
            _ => self.other_seen = true,
        }
        match parsed {
            Key::Inode { ino } => self.inode(ino, commit, log),
            Key::Dentry { parent_ino, name } => self.name(parent_ino, name, commit, log),
            Key::Xattr { ino, .. } => {
                if self.xattrs_of.replace(ino) == Some(ino) || !self.same(&keys::inode(ino))? {
                    return Ok(()); // `inode` has looked at them.
                }
                self.line_of(ino, vec![Kind::Xattrs])
            }
            Key::RDentry {
                ino,
                parent_ino,
                name,
            } => {
                if self.name_moved(parent_ino, name)? {
                    return Ok(()); // The line of the name says it.
                }
                self.line_of(ino, vec![Kind::ReverseName])
            }
            Key::Subsystem { subsystem, id } => {
                let kind = match subsystem {
                    Subsystem::Snapshot => Kind::Snapshot,
                    Subsystem::Clone => Kind::CloneRecord,
                    Subsystem::Quota => Kind::Quota,
                    Subsystem::Designation => Kind::Designation,
                    Subsystem::Hold => Kind::Hold,
                    Subsystem::Delegation => Kind::Delegation,
                };
                let which = match (commit, log) {
                    (Some(_), None) => "only in the commit",
                    (None, _) => "only in the log",
                    _ => "not the same",
                };
                let line = Difference {
                    detail: Some(format!("record {}: {which}", readable(id))),
                    ..Difference::of(vec![kind])
                };
                note(self.report, self.keep, line);
                Ok(())
            }
        }
    }

    /// A line about `ino`, with its paths if it is one that is listed.
    fn line_of(&mut self, ino: Ino, kinds: Vec<Kind>) -> Checked<()> {
        let mut line = Difference::of(kinds);
        let listed = match line.kinds.is_empty() {
            true => &self.report.times,
            false => &self.report.differences,
        };
        if listed.len() < self.keep {
            if self.commit.get(&keys::inode(ino))?.is_some() {
                line.inode_in_commit = Some(ino);
                line.path_in_commit = Some(self.commit.path_or_inode(ino)?);
            }
            if self.log.get(&keys::inode(ino))?.is_some() {
                line.inode_in_log = Some(ino);
                line.path_in_log = Some(self.log.path_or_inode(ino)?);
            }
        }
        note(self.report, self.keep, line);
        Ok(())
    }

    fn inode(&mut self, ino: Ino, commit: Option<&[u8]>, log: Option<&[u8]>) -> Checked<()> {
        let decode = |side: &dyn Side, value: &[u8]| {
            InodeRecord::decode(value).map_err(|e| side.damaged(format!("inode {ino}: {e}")))
        };
        let (theirs, ours) = match (commit, log) {
            (Some(theirs), Some(ours)) => (decode(self.commit, theirs)?, decode(self.log, ours)?),
            _ => {
                let (side, kind): (&dyn Side, _) = match commit {
                    Some(_) => (self.commit, Kind::OnlyInCommit),
                    None => (self.log, Kind::OnlyInLog),
                };
                if self.a_name_moved(side, ino)? {
                    return Ok(()); // The line of the name says it.
                }
                return self.line_of(ino, vec![kind]);
            }
        };
        let (a, b) = (&theirs.attrs, &ours.attrs);
        // (Separate ones that neither record speaks of are looked at too: their
        // own entries leave it to this.)
        let xattrs = theirs.xattrs != ours.xattrs
            || theirs.xattrs_spilled != ours.xattrs_spilled
            || !self.same_range(&keys::xattrs_of(ino))?;
        let kinds: Vec<Kind> = [
            (Kind::Type, a.kind != b.kind || a.rdev != b.rdev),
            (Kind::Size, a.size != b.size),
            (Kind::Content, theirs.manifest != ours.manifest),
            (
                Kind::OwnerMode,
                (a.mode, a.uid, a.gid) != (b.mode, b.uid, b.gid),
            ),
            (Kind::LinkCount, a.nlink != b.nlink),
            (Kind::Xattrs, xattrs),
            (
                Kind::SymlinkTarget,
                theirs.symlink_target != ours.symlink_target,
            ),
        ]
        .into_iter()
        .filter_map(|(kind, differs)| differs.then_some(kind))
        .collect();
        if kinds.is_empty() {
            if (a.mtime_ns, a.ctime_ns) == (b.mtime_ns, b.ctime_ns) {
                return self.line_of(ino, vec![Kind::Encoding]);
            }
            if ino == ROOT_INO {
                self.top_folder_times = true;
                return Ok(());
            }
        }
        // The number of links of a file follows from its names, which have lines.
        if kinds == [Kind::LinkCount]
            && a.kind != FileKind::Dir
            && (self.a_name_moved(self.commit, ino)? || self.a_name_moved(self.log, ino)?)
        {
            return Ok(());
        }
        self.line_of(ino, kinds)
    }

    /// Whether the name is of another file on the other side, or is not there:
    /// then, and only then, [`Self::name`] has a line that explains what else
    /// differs. (That its copy of the attributes differs is no such line: it is
    /// left to the file's own entry.)
    fn name_moved(&self, parent: Ino, name: &[u8]) -> Checked<bool> {
        let key = keys::dentry(parent, name);
        let of = |side: &dyn Side| {
            let value = side.get(&key)?;
            named(side, parent, name, value.as_deref())
        };
        Ok(of(self.commit)? != of(self.log)?)
    }

    /// Whether a name that `ino` has on `side` is of another file on the other
    /// side, or is not there.
    fn a_name_moved(&self, side: &dyn Side, ino: Ino) -> Checked<bool> {
        let mut moved = false;
        side.scan(&keys::names_of(ino), &mut |key, _| {
            if let Ok(Key::RDentry {
                parent_ino, name, ..
            }) = Key::parse(key)
            {
                moved = self.name_moved(parent_ino, name)?;
            }
            Ok(!moved)
        })?;
        Ok(moved)
    }

    fn name(
        &mut self,
        parent: Ino,
        name: &[u8],
        commit: Option<&[u8]>,
        log: Option<&[u8]>,
    ) -> Checked<()> {
        let theirs = named(self.commit, parent, name, commit)?;
        let ours = named(self.log, parent, name, log)?;
        let kind = match (theirs, ours) {
            (Some(_), None) => Kind::OnlyInCommit,
            (None, _) => Kind::OnlyInLog,
            (Some(theirs), Some(ours)) if theirs != ours => Kind::OtherInode,
            (Some(ino), Some(_)) => {
                let key = keys::inode(ino);
                let (a, b) = (self.commit.get(&key)?, self.log.get(&key)?);
                let file = match (&a, &b) {
                    (Some(a), Some(b)) => alike_inodes(a, b),
                    (None, None) => Alike::Fully,
                    _ => Alike::Not,
                };
                let copy = commit.zip(log).map(|(a, b)| alike_dentries(a, b));
                match (file, copy) {
                    // The file's own entry has a line.
                    (Alike::Not, _) | (Alike::ButForTimes, Some(Alike::ButForTimes)) => {
                        return Ok(())
                    }
                    (Alike::Fully, Some(Alike::ButForTimes)) => return self.line_of(ino, vec![]),
                    _ => Kind::ListedAttributes,
                }
            }
        };
        let mut line = Difference::of(vec![kind]);
        if self.report.differences.len() < self.keep {
            (line.inode_in_commit, line.inode_in_log) = (theirs, ours);
            if theirs.is_some() {
                line.path_in_commit = Some(self.commit.path_of_name(parent, name)?);
            }
            if ours.is_some() {
                line.path_in_log = Some(self.log.path_of_name(parent, name)?);
            }
        }
        note(self.report, self.keep, line);
        Ok(())
    }
}

#[cfg(test)]
mod tests;
