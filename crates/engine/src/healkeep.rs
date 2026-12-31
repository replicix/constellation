//! `heal keep`: write out what only one node's state directory has.
//!
//! The directory is only read: its store is copied, and the copy is opened.
//! The bucket is only read ([`crate::guard::read_only`]). Everything is made in
//! `KEEP.unfinished`, which takes the name `KEEP` when all of it is written and
//! read back, so that `KEEP` never names a half result.
//!
//! The view is compared with the log with [`crate::logcheck`]'s replay and walk.
//! The caller holds the directory's `daemon.lock` for as long as this runs.

use crate::logcheck::{self, readable, Difference, Report, Stop};
use crate::shipper::Replayed;
use constellation_authority::segment::Segment;
use constellation_fs_core::manifest::{decode_chunk_list, ChunkInfo, Manifest, SparseChunks};
use constellation_fs_core::types::{Ino, InodeKind, ROOT_INO};
use constellation_meta::store::keep::{KeepRead, KeptRow, Source, Unreadable};
use constellation_meta::{users_change, LogRecord, Meta, MetaError, MetaStore, MutateOp};
use constellation_mtree::keys::{self, Key};
use constellation_store_s3::log::PARTITION;
use constellation_store_s3::{
    BlobStore, ChunkStore, DesignationMode, DesignationStore, FsMeta, LogStore, SharedE2eKeys,
    StoreError,
};
use object_store::ObjectStore;
use replicix_chunkfmt::ChunkHash;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::fs::File;
use std::io::{Read, Write};
use std::os::unix::fs::{DirBuilderExt, FileExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

/// How often a chunk is asked for before the command gives up.
const FETCH_ATTEMPTS: u32 = 3;
/// Free space asked for beside the copy of the store.
const MARGIN: u64 = 64 * 1024 * 1024;

/// What is in `KEEP.unfinished` and then in `KEEP`.
const UNFINISHED: &str = "unfinished";
const INTERRUPTED: &str = "is from an interrupted run; delete it and start again";

/// Points of a run, told to [`Options::step`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    /// A file of the store is about to be copied.
    Copying,
    /// The store is copied and the copy checked.
    Copied,
    /// A file of `files/` is written and closed, and read back next; the
    /// number of its version.
    FileClosed(u64),
    /// It is read back; its number among the files.
    FileWritten(u64),
    /// `list.json`, `list.txt` and `node.json` are written.
    Listed,
    /// `SHA256SUMS` is written.
    Summed,
    /// Everything is read back; the rename is next.
    BeforeRename,
}

pub struct Options {
    pub state_dir: PathBuf,
    pub to: PathBuf,
    /// Say what a run would keep, and keep nothing.
    pub dry_run: bool,
    /// The folder of a `file://` bucket.
    pub bucket_folder: Option<PathBuf>,
    /// Set to true to end the run early.
    pub stop: watch::Receiver<bool>,
    pub progress: Box<dyn Fn(&str) + Send + Sync>,
    /// Told where the run is. An error ends the run there, with everything
    /// left as it is.
    pub step: Box<dyn Fn(Step) -> std::io::Result<()> + Send + Sync>,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The log does not allow a comparison.
    #[error("the node can't be compared with the log: {0}")]
    NotCheckable(String),
    #[error("{0:#}")]
    Failed(#[from] anyhow::Error),
}

impl Error {
    pub fn exit_code(&self) -> i32 {
        match self {
            Error::NotCheckable(_) => 12,
            Error::Failed(_) => 1,
        }
    }
}

impl From<Stop> for Error {
    fn from(stop: Stop) -> Error {
        match stop {
            Stop::NotCheckable(why) => Error::NotCheckable(why),
            Stop::Failed(error) => Error::Failed(error),
        }
    }
}

macro_rules! failures {
    ($($error:ty),*) => {$(
        impl From<$error> for Error {
            fn from(error: $error) -> Error {
                Error::Failed(error.into())
            }
        }
    )*};
}
failures!(
    std::io::Error,
    MetaError,
    StoreError,
    serde_json::Error,
    constellation_fs_core::CoreError,
    tokio::task::JoinError
);

/// The last lines of a run that kept nothing.
pub const NOTHING_SAVED: &str = "Nothing was saved. Keep DIR and copy it now. Don't start this \
                                 node. Don't retire it (`leave`, `export`).";

/// The result of a run that ended with a `KEEP`, or of a dry run.
pub struct Outcome {
    /// 0, 10, 13 or 14.
    pub code: i32,
    /// `list.txt`.
    pub listing: String,
    /// The last lines for the user.
    pub summary: String,
}

fn refuse(why: impl std::fmt::Display) -> Error {
    Error::Failed(anyhow::anyhow!("{why}"))
}

// --------------------------------------------------------------- where to

fn with_suffix(to: &Path, suffix: &str) -> PathBuf {
    let mut name = to.as_os_str().to_owned();
    name.push(".");
    name.push(suffix);
    PathBuf::from(name)
}

/// `to` with its folder resolved, or why nothing may be made there.
fn check_target(options: &Options) -> Result<PathBuf, Error> {
    let to = &options.to;
    let name = to
        .file_name()
        .ok_or_else(|| refuse(format!("{} names no new folder", to.display())))?;
    let parent = match to.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    let parent = parent.canonicalize().map_err(|e| {
        refuse(format!(
            "the folder of {} can't be opened: {e}",
            to.display()
        ))
    })?;
    let to = parent.join(name);
    if to.symlink_metadata().is_ok() {
        return Err(refuse(format!("{} exists already", to.display())));
    }
    let unfinished = with_suffix(&to, UNFINISHED);
    if unfinished.symlink_metadata().is_ok() {
        return Err(refuse(format!("{} {INTERRUPTED}", unfinished.display())));
    }
    let state = options.state_dir.canonicalize()?;
    if to.starts_with(&state) || state.starts_with(&to) {
        return Err(refuse("the folder to write must be outside the node's"));
    }
    if let Some(bucket) = &options.bucket_folder {
        if to.starts_with(bucket.canonicalize()?) {
            return Err(refuse("the folder to write must be outside the bucket's"));
        }
    }
    let mounts = constellation_platform::native().mounts.list();
    let mounts = mounts.map_err(|e| refuse(format!("the mounts can't be listed: {e}")))?;
    let covering = mounts
        .iter()
        .filter(|mount| parent.starts_with(&mount.mountpoint))
        // (The last of the deepest ones is the one seen.)
        .max_by_key(|mount| mount.mountpoint.as_os_str().len());
    if let Some(mount) = covering {
        match target_on(&mount.fstype, answers_as_ours(&parent)) {
            On::Constellation => {
                return Err(refuse(
                    "the folder to write is on a constellation mount: choose another disk",
                ))
            }
            On::Fuse => (options.progress)(&format!(
                "warning: the folder to write is on a {} mount: check the copy there with \
                 `sha256sum -c SHA256SUMS`",
                mount.fstype
            )),
            On::Other => {}
        }
    }
    Ok(to)
}

/// What the folder to write is on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum On {
    Constellation,
    /// Another FUSE file system.
    Fuse,
    Other,
}

/// Ours show the type `fuse` with no subtype, but for the CSI driver's
/// (`fuse.constellation`): told apart by the attribute that only they have.
/// Where one can't ask for it, every FUSE mount counts as ours.
fn target_on(fstype: &str, answers: Option<bool>) -> On {
    if fstype.contains("constellation") {
        return On::Constellation;
    }
    if !fstype.contains("fuse") {
        return On::Other;
    }
    match answers {
        Some(false) => On::Fuse,
        Some(true) | None => On::Constellation,
    }
}

/// Whether the folder `dir` has the attribute that counts what is below it.
/// `None`: this system can't be asked.
fn answers_as_ours(dir: &Path) -> Option<bool> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::ffi::OsStrExt;
        let path = std::ffi::CString::new(dir.as_os_str().as_bytes()).ok()?;
        let name = std::ffi::CString::new(constellation_vfs::policy::RCOUNT_XATTR).ok()?;
        // SAFETY: both are NUL-terminated strings, and with a length of 0
        // nothing is written.
        let length =
            unsafe { libc::getxattr(path.as_ptr(), name.as_ptr(), std::ptr::null_mut(), 0) };
        if length >= 0 {
            return Some(true);
        }
        // Only these say "no such attribute here". Any other error may be of a
        // mount of ours that hangs or is broken.
        match std::io::Error::last_os_error().raw_os_error() {
            Some(libc::ENODATA | libc::ENOTSUP) => Some(false),
            _ => None,
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = dir;
        None
    }
}

// ------------------------------------------------------------- the files

fn new_dir(path: &Path) -> std::io::Result<()> {
    std::fs::DirBuilder::new().mode(0o700).create(path)
}

/// A new file that only its owner can read, from its first moment.
fn new_file(path: &Path) -> std::io::Result<File> {
    std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
}

fn sha256_of(file: &mut impl Read) -> std::io::Result<[u8; 32]> {
    let mut hash = Sha256::new();
    let mut block = vec![0; 1 << 20];
    loop {
        let n = file.read(&mut block)?;
        if n == 0 {
            return Ok(hash.finalize().into());
        }
        hash.update(&block[..n]);
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// The checksum of a file as the disk has it, as far as the system lets one
/// ask for that.
fn read_back(path: &Path) -> std::io::Result<[u8; 32]> {
    let mut file = File::open(path)?;
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        // SAFETY: the descriptor is open for the length of the call, which
        // only drops the cached pages of the file.
        unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
    }
    sha256_of(&mut file)
}

fn sync_dir(path: &Path) -> std::io::Result<()> {
    File::open(path)?.sync_all()
}

/// Give `from` the name `to`, which must not exist.
fn rename_new(from: &Path, to: &Path) -> std::io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::ffi::OsStrExt;
        let c = |path: &Path| std::ffi::CString::new(path.as_os_str().as_bytes());
        let (from, to) = (c(from)?, c(to)?);
        // SAFETY: both are NUL-terminated strings that live over the call.
        let done = unsafe {
            libc::renameat2(
                libc::AT_FDCWD,
                from.as_ptr(),
                libc::AT_FDCWD,
                to.as_ptr(),
                libc::RENAME_NOREPLACE,
            )
        };
        if done != 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }
    #[cfg(not(target_os = "linux"))]
    {
        if to.symlink_metadata().is_ok() {
            return Err(std::io::ErrorKind::AlreadyExists.into());
        }
        std::fs::rename(from, to)
    }
}

/// Every file under `dir`, with its path from there.
fn files_under(dir: &Path) -> std::io::Result<Vec<(PathBuf, std::fs::Metadata)>> {
    let mut out = Vec::new();
    let mut folders = vec![PathBuf::new()];
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(dir.join(&folder))? {
            let entry = entry?;
            let path = folder.join(entry.file_name());
            let meta = entry.metadata()?;
            if meta.is_dir() {
                folders.push(path);
            } else {
                out.push((path, meta));
            }
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(out)
}

/// Copy the store at `from` to the new folder `to`, and check the copy.
fn copy_store(
    from: &Path,
    to: &Path,
    step: &(dyn Fn(Step) -> std::io::Result<()> + Send + Sync),
    stop: &watch::Receiver<bool>,
) -> Result<(), Error> {
    let files = files_under(from)?;
    let need: u64 = files.iter().map(|(_, meta)| meta.blocks() * 512).sum();
    let parent = to.parent().unwrap_or(to);
    if let Some(free) = crate::node::free_bytes(parent) {
        if free < need + MARGIN {
            return Err(refuse(format!(
                "the copy of the store needs {need} bytes and {free} are free"
            )));
        }
    }
    new_dir(to)?;
    let mut folders = BTreeSet::from([to.to_path_buf()]);
    for (path, meta) in &files {
        if !meta.is_file() {
            return Err(refuse(format!(
                "the store has something that is no file: {}",
                from.join(path).display()
            )));
        }
        let target = to.join(path);
        let parent = target.parent().unwrap_or(to);
        let mut missing: Vec<_> = parent
            .ancestors()
            .take_while(|folder| !folders.contains(*folder))
            .collect();
        while let Some(folder) = missing.pop() {
            new_dir(folder)?;
            folders.insert(folder.to_path_buf());
        }
        if *stop.borrow() {
            return Err(refuse("it was interrupted"));
        }
        step(Step::Copying)?;
        let mut out = new_file(&target)?;
        std::io::copy(&mut File::open(from.join(path))?, &mut out)?;
        out.sync_all()?;
    }
    for folder in &folders {
        sync_dir(folder)?;
    }
    for (path, _) in &files {
        if read_back(&to.join(path))? != sha256_of(&mut File::open(from.join(path))?)? {
            return Err(refuse(format!(
                "the copy of {} is not the original",
                path.display()
            )));
        }
    }
    Ok(())
}

// --------------------------------------------------------------- the log

/// A record, times and all: an equal change made at another time is another.
fn identity(record: &LogRecord) -> Result<blake3::Hash, Error> {
    let bytes = postcard::to_allocvec(record).map_err(anyhow::Error::from)?;
    Ok(blake3::hash(&bytes))
}

/// What the log holds, of what has been replayed.
#[derive(Default)]
struct Logged {
    records: HashSet<blake3::Hash>,
    completed: HashSet<constellation_meta::Rid>,
    refused: HashSet<constellation_meta::Rid>,
    /// What the log made, in the part replayed since this was cleared.
    made: HashSet<Ino>,
    /// The contents that the log gave each file last.
    last: HashMap<Ino, blake3::Hash>,
    /// Contents that the log had and replaced, with the position that did.
    replaced: HashMap<(Ino, blake3::Hash), u64>,
}

impl Logged {
    fn wrote(&mut self, ino: Ino, manifest: &[u8], position: u64) {
        let now = blake3::hash(manifest);
        if let Some(before) = self.last.insert(ino, now) {
            if before != now {
                self.replaced.insert((ino, before), position);
            }
        }
        self.replaced.remove(&(ino, now));
    }

    /// Whether `version` is older than what the log has, as far as can be told.
    /// `held`: contents that a change of this node writes and the log doesn't
    /// have.
    fn age(&self, version: &Version, held: &HashSet<(Ino, blake3::Hash)>) -> Option<String> {
        let manifest = blake3::hash(version.manifest.as_deref()?);
        let of = (version.inode, manifest);
        // (The log never gave this file contents: none can be newer.)
        if !self.last.contains_key(&version.inode) {
            return None;
        }
        if self.last.get(&version.inode) == Some(&manifest) {
            return Some("the log's newest".into());
        }
        Some(match self.replaced.get(&of) {
            Some(_) if held.contains(&of) => "which is newer can't be told: the log had these \
                 bytes and replaced them, and a change of this node that the log doesn't have \
                 writes them too"
                .into(),
            Some(position) => format!(
                "{OLDER}: the log had these bytes and replaced them at position {position}. Don't \
                 put them back over the newer version"
            ),
            None => "which is newer can't be told: the log never had these bytes".into(),
        })
    }

    async fn replay(
        &mut self,
        log: &LogStore,
        meta: &Meta,
        range: (u64, u64),
        max_epoch: &mut u64,
        progress: &(dyn Fn(&str) + Send + Sync),
        stop: &watch::Receiver<bool>,
    ) -> Result<(), Error> {
        let mut unreadable = None;
        let each = |position: u64, segment: &Segment, step: &Replayed| {
            if *stop.borrow() {
                return Err(Stop::Failed(anyhow::anyhow!("it was interrupted")));
            }
            if matches!(step, Replayed::Fenced) {
                return Ok(());
            }
            for record in &segment.records {
                if let LogRecord::Mkdir { ino, .. }
                | LogRecord::Create { ino, .. }
                | LogRecord::Symlink { ino, .. }
                | LogRecord::Mknod { ino, .. } = record
                {
                    self.made.insert(*ino);
                }
                for named in record.manifests() {
                    self.wrote(named.ino, named.manifest, position);
                }
                match record {
                    LogRecord::Completed { rid } => drop(self.completed.insert(*rid)),
                    LogRecord::Refused { rid, .. } => drop(self.refused.insert(*rid)),
                    _ => {}
                }
                if users_change(record) {
                    match identity(record) {
                        Ok(hash) => drop(self.records.insert(hash)),
                        Err(error) => unreadable = Some(error),
                    }
                }
            }
            Ok(())
        };
        logcheck::replay_range(log, meta, range, max_epoch, progress, each).await?;
        unreadable.map_or(Ok(()), Err)
    }
}

/// `None`: what was asked for can't be read, which is noted. Only an error of
/// the store itself ends the run.
fn readable_of<T>(
    result: Result<T, MetaError>,
    what: impl std::fmt::Display,
    notes: &mut BTreeSet<String>,
) -> Result<Option<T>, Error> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(e @ (MetaError::Fjall(_) | MetaError::Io(_) | MetaError::StoreFault(_))) => {
            Err(e.into())
        }
        Err(e) => {
            notes.insert(format!("{what} can't be read: {e}"));
            Ok(None)
        }
    }
}

/// Whether what `record` does is so in `node`'s view. `None`: it says nothing
/// that can be looked up there.
fn in_view(node: &Meta, record: &LogRecord) -> Result<Option<bool>, MetaError> {
    use LogRecord as R;
    let names = |parent, name: &str, ino| -> Result<bool, MetaError> {
        Ok(node.lookup(parent, name)?.is_some_and(|a| a.ino == ino))
    };
    Ok(Some(match record {
        R::Mkdir {
            parent, name, ino, ..
        }
        | R::Create {
            parent, name, ino, ..
        }
        | R::Symlink {
            parent, name, ino, ..
        }
        | R::Mknod {
            parent, name, ino, ..
        }
        | R::Link {
            parent, name, ino, ..
        } => names(*parent, name, *ino)?,
        R::Unlink { parent, name, .. } | R::Rmdir { parent, name, .. } => {
            node.lookup(*parent, name)?.is_none()
        }
        R::Rename {
            parent,
            name,
            new_parent,
            new_name,
            ..
        } => node.lookup(*parent, name)?.is_none() && node.lookup(*new_parent, new_name)?.is_some(),
        // Which of the two is which can't be told from the record.
        R::Exchange { .. } => false,
        R::Setattr {
            ino,
            mode,
            uid,
            gid,
            size,
            ..
        } => node.getattr(*ino)?.is_some_and(|a| {
            mode.is_none_or(|m| m & 0o7777 == a.mode & 0o7777)
                && uid.is_none_or(|u| u == a.uid)
                && gid.is_none_or(|g| g == a.gid)
                && size.is_none_or(|s| s == a.size)
        }),
        R::WriteManifest { ino, manifest, .. } => {
            node.getattr(*ino)?.is_some()
                && node.manifest(*ino)?.as_deref() == Some(manifest.as_slice())
        }
        R::SetXattr {
            ino, name, value, ..
        } => node.getattr(*ino)?.is_some() && node.get_xattr(*ino, name)?.as_ref() == Some(value),
        R::RemoveXattr { ino, name, .. } => {
            node.getattr(*ino)?.is_some() && node.get_xattr(*ino, name)?.is_none()
        }
        R::SetQuota { .. }
        | R::Clone { .. }
        | R::SnapCreate { .. }
        | R::SnapCreate2 { .. }
        | R::SnapDelete { .. }
        | R::SnapHold { .. } => false,
        _ => return Ok(None),
    }))
}

// ---------------------------------------------------------- the versions

#[derive(Clone, Debug, Serialize)]
struct Chunk {
    /// Where in the file.
    offset: u64,
    length: u64,
    chunk: String,
    why: &'static str,
}

/// One state of one file.
#[derive(Clone, Debug, Default, Serialize)]
struct Version {
    number: u64,
    inode: Ino,
    paths: BTreeSet<String>,
    kind: String,
    size: u64,
    sha256: Option<String>,
    /// `None`: no store says.
    mode: Option<u32>,
    uid: Option<u32>,
    gid: Option<u32>,
    mtime_ns: Option<i64>,
    ctime_ns: Option<i64>,
    /// Name and value, the value in hex.
    xattrs: Vec<(String, String)>,
    link_target: Option<String>,
    found_in: BTreeSet<String>,
    /// Whose `mode`, `uid`, `gid`, `xattrs` and paths these are.
    attributes_from: String,
    /// Its file in `files/`.
    file: Option<String>,
    /// Older or newer than what the log has, as far as can be told.
    age: Option<String>,
    incomplete: Vec<Chunk>,
    /// Why its contents are not all there.
    missing: Option<String>,
    #[serde(skip)]
    manifest: Option<Vec<u8>>,
    /// Only rows have it: neither this node's view nor the log.
    made_from_rows: bool,
}

impl Version {
    fn same_as(&self, other: &Version) -> bool {
        (self.inode, &self.kind, self.size, &self.manifest)
            == (other.inode, &other.kind, other.size, &other.manifest)
            && (
                self.mode,
                self.uid,
                self.gid,
                &self.xattrs,
                &self.link_target,
            ) == (
                other.mode,
                other.uid,
                other.gid,
                &other.xattrs,
                &other.link_target,
            )
    }
}

#[derive(Default)]
struct Versions(Vec<Version>, BTreeMap<Ino, Vec<usize>>);

impl Versions {
    fn add(&mut self, version: Version) {
        let of_inode = self.1.entry(version.inode).or_default();
        for i in of_inode.iter() {
            if self.0[*i].same_as(&version) {
                self.0[*i].paths.extend(version.paths);
                self.0[*i].found_in.extend(version.found_in);
                return;
            }
        }
        of_inode.push(self.0.len());
        let number = self.0.len() as u64 + 1;
        self.0.push(Version { number, ..version });
    }
}

fn kind_name(kind: InodeKind) -> &'static str {
    match kind {
        InodeKind::File => "file",
        InodeKind::Dir => "folder",
        InodeKind::Symlink => "symlink",
        InodeKind::Fifo => "fifo",
        InodeKind::Socket => "socket",
        InodeKind::BlockDev => "block device",
        InodeKind::CharDev => "character device",
    }
}

/// The path of the folder `ino` in `meta`.
fn folder_path(meta: &Meta, ino: Ino) -> Result<Option<String>, MetaError> {
    Ok(meta.ancestry(ino)?.map(|chain| {
        let names = chain.iter().skip(1);
        names.map(|(_, name)| format!("/{name}")).collect()
    }))
}

/// Every path of `ino` in `meta`, one for each of its names.
fn paths_in(meta: &Meta, ino: Ino) -> Result<BTreeSet<String>, MetaError> {
    if ino == ROOT_INO {
        return Ok(BTreeSet::from(["/".to_string()]));
    }
    let range = keys::names_of(ino);
    let names = meta.read_consistent(|snap| {
        let mut names = Vec::new();
        for entry in meta.ns_from_at(snap, range.start()) {
            let (key, _) = entry?;
            if !key.starts_with(range.prefix()) {
                break;
            }
            if let Ok(Key::RDentry {
                parent_ino, name, ..
            }) = Key::parse(&key)
            {
                names.push((parent_ino, String::from_utf8_lossy(name).into_owned()));
            }
        }
        Ok::<_, MetaError>(names)
    })?;
    let mut paths = BTreeSet::new();
    for (parent, name) in names {
        if let Some(folder) = folder_path(meta, parent)? {
            paths.insert(format!("{folder}/{name}"));
        }
    }
    Ok(paths)
}

/// The state of `ino` in `meta`, if it is there.
fn state_of(meta: &Meta, ino: Ino, place: &str) -> Result<Option<Version>, MetaError> {
    let Some(attrs) = meta.getattr(ino)? else {
        return Ok(None);
    };
    let mut xattrs = Vec::new();
    for name in meta.list_xattrs(ino)? {
        if let Some(value) = meta.get_xattr(ino, &name)? {
            xattrs.push((name, hex(&value)));
        }
    }
    xattrs.sort();
    let manifest = match attrs.kind {
        InodeKind::File => meta.manifest(ino)?,
        _ => None,
    };
    let link_target = match attrs.kind {
        InodeKind::Symlink => meta.readlink(ino)?,
        _ => None,
    };
    Ok(Some(Version {
        inode: ino,
        paths: paths_in(meta, ino)?,
        kind: kind_name(attrs.kind).into(),
        size: attrs.size,
        mode: Some(attrs.mode & 0o7777),
        uid: Some(attrs.uid),
        gid: Some(attrs.gid),
        mtime_ns: Some(attrs.mtime_ns),
        ctime_ns: Some(attrs.ctime_ns),
        xattrs,
        link_target,
        found_in: BTreeSet::from([place.to_string()]),
        attributes_from: place.to_string(),
        manifest,
        ..Version::default()
    }))
}

/// [`state_of`]; `None` too where it can't be read, which is noted.
fn version_in(
    meta: &Meta,
    ino: Ino,
    place: &str,
    notes: &mut BTreeSet<String>,
) -> Result<Option<Version>, Error> {
    let what = format!("inode {ino} ({place})");
    Ok(readable_of(state_of(meta, ino, place), what, notes)?.flatten())
}

/// Where the rows put what they made: its folder, name, and mode and owner.
/// Their renames are followed in the rows' order.
#[derive(Default)]
struct MadeByRows(HashMap<Ino, Made>);

struct Made {
    parent: Ino,
    name: String,
    /// `(mode, uid, gid)`.
    owner: Option<(u32, u32, u32)>,
}

impl MadeByRows {
    fn of(records: &[LogRecord]) -> Self {
        use LogRecord as R;
        let mut made = Self::default();
        for record in records {
            match record {
                R::Mkdir {
                    parent,
                    name,
                    ino,
                    mode,
                    uid,
                    gid,
                    ..
                }
                | R::Create {
                    parent,
                    name,
                    ino,
                    mode,
                    uid,
                    gid,
                    ..
                } => {
                    let at = Made {
                        parent: *parent,
                        name: name.clone(),
                        owner: Some((*mode, *uid, *gid)),
                    };
                    made.0.insert(*ino, at);
                }
                R::Link {
                    parent, name, ino, ..
                } => {
                    made.0.entry(*ino).or_insert_with(|| Made {
                        parent: *parent,
                        name: name.clone(),
                        owner: None,
                    });
                }
                R::Rename {
                    parent,
                    name,
                    new_parent,
                    new_name,
                    ..
                } => {
                    for at in made.0.values_mut() {
                        if at.parent == *parent && at.name == *name {
                            at.parent = *new_parent;
                            at.name.clone_from(new_name);
                        }
                    }
                }
                _ => {}
            }
        }
        made
    }

    /// The path of `ino`: folders that the node does not have are looked up
    /// among what the rows made.
    fn path(&self, node: &Meta, mut ino: Ino) -> Result<Option<String>, MetaError> {
        let mut below = String::new();
        for _ in 0..=self.0.len() {
            if let Some(folder) = folder_path(node, ino)? {
                return Ok(Some(format!("{folder}{below}")));
            }
            let Some(at) = self.0.get(&ino) else {
                return Ok(None);
            };
            below = format!("/{}{below}", at.name);
            ino = at.parent;
        }
        Ok(None)
    }

    /// `ino` as the rows made it.
    fn version(&self, node: &Meta, ino: Ino) -> Result<Version, MetaError> {
        let owner = self.0.get(&ino).and_then(|at| at.owner);
        let path = self.path(node, ino)?;
        let from = match path {
            Some(_) => "this node's rows",
            None => "nothing",
        };
        Ok(Version {
            inode: ino,
            attributes_from: from.into(),
            paths: path.into_iter().collect(),
            mode: owner.map(|o| o.0 & 0o7777),
            uid: owner.map(|o| o.1),
            gid: owner.map(|o| o.2),
            ..Version::default()
        })
    }
}

// ---------------------------------------------------------- the contents

/// Where chunks are taken from.
struct Contents {
    cache: PathBuf,
    chunks: ChunkStore,
    stop: watch::Receiver<bool>,
    /// Chunks that the bucket does not have.
    only_in_cache: BTreeSet<ChunkHash>,
    bad_in_cache: BTreeSet<ChunkHash>,
    /// Chunks that the bucket has, but not as their name says.
    damaged_in_bucket: BTreeSet<ChunkHash>,
    /// Cache files that the disk would not give.
    unread_in_cache: BTreeSet<ChunkHash>,
    /// Every chunk that a version names.
    named: BTreeSet<ChunkHash>,
}

impl Contents {
    fn cached(&mut self, hash: ChunkHash) -> Result<Option<Vec<u8>>, Error> {
        let name = hash.to_hex();
        let path = self.cache.join(&name[..2]).join(&name[2..4]).join(&name);
        let data = match std::fs::read(path) {
            Ok(data) => data,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            // (The bucket may have it.)
            Err(error) => {
                tracing::warn!(chunk = %name, %error, "a chunk of the cache can't be read");
                self.unread_in_cache.insert(hash);
                return Ok(None);
            }
        };
        if self.chunks.hash(&data) != hash {
            self.bad_in_cache.insert(hash);
            return Ok(None);
        }
        Ok(Some(data))
    }

    /// `Ok(None)`: the bucket definitely does not have the chunk. Anything
    /// else that goes wrong ends the run.
    async fn bucket_chunk(&mut self, hash: ChunkHash) -> Result<Option<Vec<u8>>, Error> {
        let mut damaged = 0;
        let mut attempt = 1;
        loop {
            if *self.stop.borrow() {
                return Err(refuse("it was interrupted"));
            }
            let error = match self.chunks.get_chunk(&hash).await {
                Ok(data) => return Ok(Some(data)),
                Err(StoreError::ObjectStore(object_store::Error::NotFound { .. })) => {
                    return Ok(None)
                }
                Err(e @ (StoreError::HashMismatch { .. } | StoreError::CorruptObject(_))) => {
                    damaged += 1;
                    if damaged == 2 {
                        self.damaged_in_bucket.insert(hash);
                        return Ok(None);
                    }
                    e
                }
                Err(e) => e,
            };
            if attempt >= FETCH_ATTEMPTS {
                return Err(refuse(format!(
                    "chunk {} could not be fetched in {attempt} attempts: {error}",
                    hash.to_hex()
                )));
            }
            tokio::time::sleep(Duration::from_millis(200) * attempt).await;
            attempt += 1;
        }
    }

    /// Whether the bucket has the chunk, asked like [`Self::bucket_chunk`].
    async fn in_bucket(&self, hash: ChunkHash) -> Result<bool, Error> {
        let mut attempt = 1;
        loop {
            if *self.stop.borrow() {
                return Err(refuse("it was interrupted"));
            }
            match self.chunks.has_chunk(&hash).await {
                Ok(there) => return Ok(there),
                Err(error) if attempt >= FETCH_ATTEMPTS => {
                    return Err(refuse(format!(
                        "chunk {} could not be asked for in {attempt} attempts: {error}",
                        hash.to_hex()
                    )))
                }
                Err(_) => {}
            }
            tokio::time::sleep(Duration::from_millis(200) * attempt).await;
            attempt += 1;
        }
    }

    async fn bytes(&mut self, hash: ChunkHash) -> Result<Option<Vec<u8>>, Error> {
        if let Some(data) = self.cached(hash)? {
            let there = self.in_bucket(hash).await?;
            if !there {
                self.only_in_cache.insert(hash);
            }
            return Ok(Some(data));
        }
        self.bucket_chunk(hash).await
    }

    /// The chunks of a file, or why they can't be told.
    async fn list(
        &mut self,
        manifest: &[u8],
    ) -> Result<Result<(u64, SparseChunks), String>, Error> {
        let manifest = match Manifest::decode(manifest) {
            Ok(manifest) => manifest,
            Err(e) => return Ok(Err(format!("its chunk list does not decode: {e}"))),
        };
        let size = u64::from(manifest.layout.chunk_size);
        if size == 0 {
            return Ok(Err("its chunk list says chunks of no length".into()));
        }
        Ok(match manifest.chunks {
            ChunkInfo::Inline(chunks) => Ok((size, chunks)),
            // (The list is a chunk too, with its own row of what is to be sent.)
            ChunkInfo::Spilled(hash) => {
                self.named.insert(hash);
                match self.bytes(hash).await? {
                    Some(blob) => decode_chunk_list(&blob)
                        .map(|chunks| (size, chunks))
                        .map_err(|e| format!("its chunk list does not decode: {e}")),
                    None => Err(format!("its chunk list {} is nowhere", hash.to_hex())),
                }
            }
        })
    }

    /// Whether a chunk is there, without fetching it.
    async fn there(&mut self, hash: ChunkHash) -> Result<bool, Error> {
        let cached = self.cached(hash)?.is_some();
        let in_bucket = self.in_bucket(hash).await?;
        if cached && !in_bucket {
            self.only_in_cache.insert(hash);
        }
        Ok(cached || in_bucket)
    }

    /// The bytes that the file of `version` will take on the disk, at most.
    async fn takes(&mut self, version: &Version) -> Result<u64, Error> {
        let Some(manifest) = &version.manifest else {
            return Ok(0);
        };
        Ok(match self.list(manifest).await? {
            Ok((size, chunks)) => size.saturating_mul(chunks.len() as u64).min(version.size),
            Err(_) => 0,
        })
    }

    /// Write the file of `version` at `path`, sparse where nothing is, and
    /// read it back. Without a `path`: only say what is missing.
    async fn write(
        &mut self,
        version: &mut Version,
        path: Option<&Path>,
        step: &(dyn Fn(Step) -> std::io::Result<()> + Send + Sync),
    ) -> Result<(), Error> {
        // (A file that was only sized has no chunk list: it is all holes.)
        let list = match version.manifest.clone() {
            None => Ok((1, SparseChunks::new())),
            Some(manifest) => self.list(&manifest).await?,
        };
        let (chunk_size, chunks) = match list {
            Ok(list) => list,
            Err(why) => {
                version.missing = Some(why);
                (1, SparseChunks::new())
            }
        };
        let file = path.map(new_file).transpose()?;
        let mut hash = Sha256::new();
        let zeros = vec![0u8; 1 << 16];
        let mut at = 0;
        let hole = |hash: &mut Sha256, mut length: u64| {
            while length > 0 {
                let n = length.min(zeros.len() as u64);
                hash.update(&zeros[..n as usize]);
                length -= n;
            }
        };
        for (index, chunk) in chunks {
            let offset = index.saturating_mul(chunk_size);
            if offset >= version.size {
                break;
            }
            let length = chunk_size.min(version.size - offset);
            self.named.insert(chunk);
            let data = match &file {
                Some(_) => self.bytes(chunk).await?,
                None => self.there(chunk).await?.then(Vec::new),
            };
            let Some(data) = data else {
                version.incomplete.push(Chunk {
                    offset,
                    length,
                    chunk: chunk.to_hex(),
                    why: match self.unread_in_cache.contains(&chunk) {
                        true if self.damaged_in_bucket.contains(&chunk) => {
                            "can't be read from the cache, and are damaged in the bucket"
                        }
                        true => "can't be read from the cache, and the bucket doesn't have them",
                        false if self.damaged_in_bucket.contains(&chunk) => {
                            "are damaged in the bucket"
                        }
                        false => "are nowhere",
                    },
                });
                continue;
            };
            let Some(file) = &file else { continue };
            let data = &data[..data.len().min(length as usize)];
            hole(&mut hash, offset - at);
            hash.update(data);
            file.write_all_at(data, offset)?;
            at = offset + data.len() as u64;
        }
        let (Some(file), Some(path)) = (file, path) else {
            return Ok(());
        };
        hole(&mut hash, version.size - at);
        file.set_len(version.size)?;
        file.sync_all()?;
        drop(file);
        step(Step::FileClosed(version.number))?;
        let computed: [u8; 32] = hash.finalize().into();
        if read_back(path)? != computed || std::fs::metadata(path)?.len() != version.size {
            return Err(refuse(format!(
                "{} does not read back as it was written",
                path.display()
            )));
        }
        version.sha256 = Some(hex(&computed));
        Ok(())
    }
}

// ------------------------------------------------------------- the result

/// One change as text. `describe_changes` names the changes of files; the
/// other kinds are named here.
fn describe(node: &Meta, record: &LogRecord, all: &[LogRecord]) -> String {
    use LogRecord as R;
    match record {
        R::SnapCreate { path, name, .. } | R::SnapCreate2 { path, name, .. } => {
            format!("create snapshot {path} ({name})")
        }
        R::SnapDelete { path, name, .. } => format!("delete snapshot {path} ({name})"),
        R::SnapHold { id, held: true, .. } => format!("hold snapshot (id {id})"),
        R::SnapHold { id, .. } => format!("release snapshot (id {id})"),
        R::SetQuota {
            max_logical_bytes: Some(bytes),
        } => format!("set quota ({bytes} bytes)"),
        R::SetQuota { .. } => "set quota (none)".into(),
        R::Clone {
            source_path,
            snapshot,
            nodes,
            ..
        } => {
            // (The first node is the clone's own folder.)
            let to = nodes.first().map(|to| {
                rerun::path_of(node, to.parent, &to.name).unwrap_or_else(|_| to.name.clone())
            });
            format!(
                "clone {source_path} (snapshot {snapshot}) to {}",
                to.unwrap_or_default()
            )
        }
        _ => node
            .describe_changes(std::slice::from_ref(record), all)
            .join(", "),
    }
}

/// The requests whose change `row` holds: named by the row itself, or (a
/// journal's rows) by a `Completed` record beside the changes. A row is one
/// transaction, which completes one operation at most (`append_tx`), so it is
/// judged and run as a whole.
fn requests_of(row: &KeptRow) -> Vec<constellation_meta::Rid> {
    let completed = row.records.iter().filter_map(|r| match r {
        LogRecord::Completed { rid } => Some(*rid),
        _ => None,
    });
    let mut requests: Vec<_> = row.rid.into_iter().chain(completed).collect();
    requests.dedup();
    requests
}

const OLDER: &str = "OLDER than the log's";

const IN_THE_LOG: &str = "in the log";

/// The note `given_again_note` of a node that found numbers of its stored tail
/// given again.
#[derive(Serialize)]
struct OldContents {
    epoch: u64,
    from: u64,
    found_unix_ms: i64,
    times: u64,
    transactions_set_aside: u64,
}

/// The note, if there is one and it is as the node writes it: five numbers in
/// this order. (Otherwise it is still printed raw, among the other notes.)
fn old_contents(notes: &[(Vec<u8>, Vec<u8>)]) -> Option<OldContents> {
    let (_, value) = notes.iter().find(|(key, _)| key == b"given_again_note")?;
    let (note, rest): ((u64, u64, i64, u64, u64), _) = postcard::take_from_bytes(value).ok()?;
    rest.is_empty().then_some(OldContents {
        epoch: note.0,
        from: note.1,
        found_unix_ms: note.2,
        times: note.3,
        transactions_set_aside: note.4,
    })
}

/// One change that a row of the node holds.
#[derive(Serialize)]
struct Line {
    found: String,
    changes: Vec<String>,
    request: Option<String>,
    refusal: Option<String>,
    /// The row's changes themselves, with all their values.
    records: Vec<LogRecord>,
    /// "in the log", "in this node's view", both, or "NOWHERE ELSE".
    elsewhere: &'static str,
}

#[derive(Serialize)]
struct Scratch {
    inode: Ino,
    name: String,
    size: u64,
    /// A rename was publishing it: whether it did is not known.
    publishing: bool,
    sha256: Option<String>,
    file: Option<String>,
    not_taken: Option<String>,
}

/// The changes of the node's rows, by what became of them.
#[derive(Default, Serialize)]
struct Changes {
    read: u64,
    in_the_log: u64,
    done: u64,
    held_twice: u64,
    not_applied: u64,
    unaccounted: u64,
}

#[derive(Serialize)]
struct Node {
    changes_read: Changes,
    /// Versions that the log does not have, by kind.
    only_on_this_node: BTreeMap<String, u64>,
    /// Changes in rows that are nowhere else, by what they do.
    changes_nowhere_else: BTreeMap<String, u64>,
    changes_already_elsewhere: u64,
    versions_older_than_the_logs: u64,
    node: Option<String>,
    incarnation: Option<String>,
    filesystem: String,
    applied: u64,
    log_end: u64,
    /// Nothing is missing that this command should have kept.
    complete: bool,
    exit_code: i32,
    versions: u64,
    bytes: u64,
    incomplete: u64,
    chunks_only_in_cache: u64,
    damaged_chunks_in_cache: u64,
    rows_that_could_not_be_read: u64,
    answered_change_not_found: u64,
    requests_only_noted: u64,
    chunks_to_send_in_no_version: u64,
    /// Held changes that the log has and the node's view does not show.
    rows_only_in_the_log: u64,
    times_only: u64,
    access_times_noted: u64,
    reintegration_rows: u64,
    /// The node's note that it may show old contents.
    may_show_old_contents: Option<OldContents>,
}

#[derive(Serialize)]
struct Listed {
    view_differs: Vec<logcheck::Difference>,
    /// Differences from the log at the position the node had applied that the
    /// log's end does not show: not only on this node.
    log_has_later: Vec<String>,
    /// What this node made and then renamed or removed.
    renamed_or_removed: Vec<String>,
    /// Changes that the rules of the file system refuse on what the log has.
    not_applied: Vec<String>,
    rows: Vec<Line>,
    versions: Vec<Version>,
    answered_change_not_found: Vec<String>,
    noted_as_logged_and_not_in_it: Vec<String>,
    only_a_note: Vec<String>,
    other_notes: Vec<String>,
    chunks_to_send_in_no_version: Vec<String>,
    unfinished_files: Vec<Scratch>,
    deleted_and_still_open: Vec<Ino>,
    staging: Vec<(String, u64, u64)>,
    pins: Vec<String>,
    designations: Vec<String>,
    noticed_to_differ: Vec<Ino>,
    unreadable: Vec<String>,
}

fn request(rid: constellation_meta::Rid) -> String {
    format!("{}:{}:{}", rid.node, rid.incarnation, rid.seq)
}

fn text(node: &Node, listed: &Listed) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    let mut put = |line: String| {
        let _ = writeln!(out, "{line}");
    };
    if !node.complete {
        put("INCOMPLETE: see the entries marked so below.".into());
    }
    put(format!(
        "Node {} of file system {}. Applied {}, the log ends at {}.",
        node.node.as_deref().unwrap_or("unknown"),
        node.filesystem,
        node.applied,
        node.log_end
    ));
    if node.applied > node.log_end {
        put("The node is past the end of the log: compared with the end.".into());
    }
    put(counts(node));
    put(format!(
        "\nThis node's view differs from the log ({}):",
        listed.view_differs.len()
    ));
    if !listed.log_has_later.is_empty() {
        put(format!(
            "  {} more are NOT only on this node: the log has them from after the position \
             that this node had applied (below).",
            listed.log_has_later.len()
        ));
    }
    for line in &listed.view_differs {
        let kinds: Vec<String> = line.kinds.iter().map(|k| format!("{k:?}")).collect();
        // ("commit" in a `Difference` is the node here.)
        put(format!(
            "  {}: node {}, log {}{}",
            kinds.join(", ").replace("InCommit", "OnThisNode"),
            line.path_in_commit.as_deref().unwrap_or("-"),
            line.path_in_log.as_deref().unwrap_or("-"),
            line.detail
                .as_ref()
                .map(|d| format!(" ({})", d.replace("the commit", "this node")))
                .unwrap_or_default()
        ));
    }
    if node.times_only > 0 {
        put(format!(
            "  {} more differ in times only: not kept.",
            node.times_only
        ));
    }
    if let Some(old) = &node.may_show_old_contents {
        put(format!(
            "\nTHIS NODE MAY SHOW OLD CONTENTS: the holder of epoch {} gave numbers again from \
             {} (found at {} ms since 1970, {} times, {} transactions set aside).",
            old.epoch, old.from, old.found_unix_ms, old.times, old.transactions_set_aside
        ));
    }
    put(format!(
        "\nChanges held in this node's rows ({}, of which {} only in the log):",
        listed.rows.len(),
        node.rows_only_in_the_log
    ));
    for line in &listed.rows {
        for change in &line.changes {
            put(format!(
                "  {} [{}{}] {}",
                readable(change.as_bytes()),
                line.found,
                line.refusal
                    .as_ref()
                    .map(|why| format!("; refused: {}", readable(why.as_bytes())))
                    .unwrap_or_default(),
                line.elsewhere
            ));
        }
    }
    put(format!("\nVersions ({}):", listed.versions.len()));
    for v in &listed.versions {
        let paths: Vec<String> = v.paths.iter().map(|p| readable(p.as_bytes())).collect();
        let name = match paths.is_empty() {
            true => format!("inode {}", v.inode),
            false => paths.join(" and "),
        };
        let what = match (&v.link_target, &v.file) {
            (Some(target), _) => format!("symlink to {}", readable(target.as_bytes())),
            (None, Some(file)) => format!("{} bytes, {file}", v.size),
            (None, None) => format!("{}, {} bytes", v.kind, v.size),
        };
        let places: Vec<&str> = v.found_in.iter().map(String::as_str).collect();
        put(format!(
            "  {}. {name}: {what} [{}]",
            v.number,
            places.join("; ")
        ));
        if let Some(age) = &v.age {
            put(format!("     {age}"));
        }
        if let Some(why) = &v.missing {
            put(format!("     INCOMPLETE: {why}"));
        }
        for chunk in &v.incomplete {
            put(format!(
                "     INCOMPLETE: bytes {}..{} {} (chunk {})",
                chunk.offset,
                chunk.offset + chunk.length,
                chunk.why,
                chunk.chunk
            ));
        }
    }
    let mut section = |title: &str, lines: Vec<String>| {
        if !lines.is_empty() {
            put(format!("\n{title}"));
            lines.into_iter().for_each(|line| put(format!("  {line}")));
        }
    };
    section(
        "Answered, change not found:",
        listed.answered_change_not_found.clone(),
    );
    section(
        "This node noted these as in the log; the log doesn't have them:",
        listed.noted_as_logged_and_not_in_it.clone(),
    );
    section(
        "Answered; only a note of it is here, no change:",
        listed.only_a_note.clone(),
    );
    section(
        "Chunks not yet sent that no version here names:",
        listed.chunks_to_send_in_no_version.clone(),
    );
    section(
        "Made by this node and renamed or removed later (one entry each, under the last name):",
        listed.renamed_or_removed.clone(),
    );
    section(
        "Not applied to what the log has (refused, or what they needed did not come):",
        listed.not_applied.clone(),
    );
    section(
        "Not only on this node: the log has these from after the position it had applied.",
        listed.log_has_later.clone(),
    );
    section("Other notes of this node:", listed.other_notes.clone());
    section(
        "Unfinished files, never published under a name others can see (not counted as lost \
         changes):",
        listed
            .unfinished_files
            .iter()
            .map(|f| {
                format!(
                    "{} (inode {}, {} bytes){}{}",
                    readable(f.name.as_bytes()),
                    f.inode,
                    f.size,
                    match f.publishing {
                        true => "; a rename was publishing this file, outcome unknown",
                        false => "",
                    },
                    match (&f.file, &f.not_taken) {
                        (_, Some(why)) => format!("; not taken: {why}"),
                        (Some(file), None) => format!("; {file}"),
                        (None, None) => String::new(),
                    }
                )
            })
            .collect(),
    );
    section(
        "Written and not closed (DIR/staging): not saved by the program; may be incomplete. A \
         start of the node deletes them.",
        listed
            .staging
            .iter()
            .map(|(name, ino, size)| {
                format!("{} (inode {ino}, {size} bytes)", readable(name.as_bytes()))
            })
            .collect(),
    );
    section(
        "Deleted while open (inode numbers):",
        listed
            .deleted_and_still_open
            .iter()
            .map(Ino::to_string)
            .collect(),
    );
    section("Pinned, to be pinned again:", listed.pins.clone());
    section(
        "Designations of this node, to be released and set again:",
        listed.designations.clone(),
    );
    section(
        "This node noticed that these inodes differ:",
        listed
            .noticed_to_differ
            .iter()
            .map(Ino::to_string)
            .collect(),
    );
    section(
        "INCOMPLETE: what could not be read (the raw rows are in unreadable/):",
        listed.unreadable.clone(),
    );
    put("\nOlder answers are no longer noted here; this list can't show them.".into());
    out
}

// ---------------------------------------------------------------- the run

/// Keep what only the node of `options.state_dir` has.
///
/// The caller holds that directory's `daemon.lock` until this returns.
///
/// # Errors
/// Nothing was kept: there is no `KEEP`. What was made is in
/// `KEEP.unfinished`.
pub async fn run(
    backend: Arc<dyn ObjectStore>,
    keys: Option<SharedE2eKeys>,
    fs: &FsMeta,
    options: Options,
) -> Result<Outcome, Error> {
    let store = options.state_dir.join("meta.db");
    if !store.is_dir() {
        return Err(refuse(format!(
            "{} has no meta.db: it is no node's state directory",
            options.state_dir.display()
        )));
    }
    let to = check_target(&options)?;
    let unfinished = with_suffix(&to, UNFINISHED);
    new_dir(&unfinished)?;
    let result = keep(backend, keys, fs, &options, &unfinished, &to).await;
    // A dry run leaves nothing. Any other failure leaves what it made.
    if options.dry_run {
        if let Err(error) = std::fs::remove_dir_all(&unfinished) {
            tracing::warn!(%error, path = %unfinished.display(), "delete this folder by hand");
        }
    } else if result.is_err() {
        (options.progress)(&format!(
            "what was made is in {}: it is no result",
            unfinished.display()
        ));
    }
    result
}

async fn keep(
    backend: Arc<dyn ObjectStore>,
    keys: Option<SharedE2eKeys>,
    fs: &FsMeta,
    options: &Options,
    out: &Path,
    to: &Path,
) -> Result<Outcome, Error> {
    let backend = crate::guard::read_only(backend);
    let progress = &*options.progress;
    let work = out.join("work");
    new_dir(&work)?;
    progress("copying the node's store");
    let store = work.join("meta.db");
    let original = options.state_dir.join("meta.db");
    copy_store(&original, &store, &*options.step, &options.stop)?;
    (options.step)(Step::Copied)?;

    // Only ever the copy: opening a store writes to it.
    let node = Meta::open_copy_to_read(work.join("meta.db")).map_err(|e| {
        refuse(format!(
            "the copy of the node's store can't be opened: {e}. The folder itself is \
             unchanged: keep it, and copy all of it while the node is stopped"
        ))
    })?;
    let uuid = node.kv_get("fs_uuid")?;
    if uuid.as_deref() != Some(fs.uuid.to_string().as_str()) {
        return Err(refuse(format!(
            "this folder is not of this file system: it says {}, the bucket {}",
            uuid.as_deref().unwrap_or("nothing"),
            fs.uuid
        )));
    }
    progress("reading the node's rows");
    let mut read = node.keep_read()?;
    let applied = node.applied_seq()?;

    let log = match keys.clone() {
        Some(keys) => LogStore::new_e2e(backend.clone(), keys),
        None => LogStore::new(backend.clone()),
    }
    .with_partition(PARTITION);
    let segments = log.list_segments_from(1).await?;
    let log_end = segments.last().copied().unwrap_or(0);
    let replayed = Meta::open(work.join("replay.db"))?;
    let mut logged = Logged::default();
    let mut max_epoch = 0;
    let at = applied.min(log_end);
    logged
        .replay(
            &log,
            &replayed,
            (1, at),
            &mut max_epoch,
            progress,
            &options.stop,
        )
        .await?;

    progress("comparing the node with the log");
    // (Only hashes: nothing is stored through it.)
    let hasher = match &keys {
        Some(keys) => constellation_mtree::Hasher::Keyed(*keys.addressing_key()),
        None => constellation_mtree::Hasher::Plain,
    };
    let blobs = BlobStore::new(backend.clone(), hasher);
    let report: Report = logcheck::compare_stores(
        &node,
        &replayed,
        &blobs,
        &read.bad_ns,
        &options.stop,
        progress,
    )?;

    let mut versions = Versions::default();
    let mut only_here = false;
    let mut notes = BTreeSet::new();
    let at_applied = format!("the log at position {at}");
    for line in &report.differences {
        if let Some(ino) = line.inode_in_log {
            if let Some(version) = version_in(&replayed, ino, &at_applied, &mut notes)? {
                versions.add(version);
            }
        }
    }

    // The rest of the log: what the node has and the log got only after the
    // position that the node had applied is not the node's alone. Also for
    // "in the log" and for what may displace.
    logged.made.clear();
    logged
        .replay(
            &log,
            &replayed,
            (at + 1, log_end),
            &mut max_epoch,
            progress,
            &options.stop,
        )
        .await?;
    let at_end = match log_end > at {
        true => Some(logcheck::compare_stores(
            &node,
            &replayed,
            &blobs,
            &read.bad_ns,
            &options.stop,
            progress,
        )?),
        false => None,
    };
    // A line is "later" only if the log's end has the same result: neither its
    // file nor its name differs from this node there. The same name alone, with
    // another file or other contents, stays listed.
    let still = at_end.map(|end| {
        let (mut inodes, mut paths) = (HashSet::new(), HashSet::new());
        for d in end.differences {
            inodes.extend(d.inode_in_commit.into_iter().chain(d.inode_in_log));
            paths.extend(d.path_in_commit.into_iter().chain(d.path_in_log));
        }
        (inodes, paths)
    });
    let differs_at_end = |d: &Difference| {
        still.as_ref().is_none_or(|(inodes, paths)| {
            let mut inode = d.inode_in_commit.into_iter().chain(d.inode_in_log);
            let mut path = d.path_in_commit.iter().chain(&d.path_in_log);
            inode.any(|i| inodes.contains(&i)) || path.any(|p| paths.contains(p))
        })
    };
    let (mut differs, mut later) = (Vec::new(), Vec::new());
    for mut line in report.differences {
        let name = line.path_in_commit.clone().or(line.path_in_log.clone());
        let name = name.map_or_else(|| "a record".into(), |n| readable(n.as_bytes()));
        if !differs_at_end(&line) {
            later.push(format!("{name}: the log has it as the node does"));
        } else {
            // Removed by the log since: still listed and saved, as this node
            // may have contents that the log never got.
            let removed = line.inode_in_log.is_none()
                && line
                    .inode_in_commit
                    .is_some_and(|i| logged.made.contains(&i));
            if removed {
                line.detail = Some("the log made it, and removed it since".into());
            }
            differs.push(line);
        }
    }
    for line in &differs {
        only_here = true;
        if let Some(ino) = line.inode_in_commit {
            if let Some(version) = version_in(&node, ino, "this node's view", &mut notes)? {
                versions.add(version);
            }
        }
    }

    let rows = std::mem::take(&mut read.rows);
    let all: Vec<LogRecord> = rows.iter().flat_map(|r| r.records.clone()).collect();
    let made = MadeByRows::of(&all);
    let mut lines = Vec::new();
    // Contents that only this node's own changes may account for.
    let mut held = HashSet::new();
    for row in &rows {
        let changing: Vec<&LogRecord> = row.records.iter().filter(|r| users_change(r)).collect();
        let mut viewed = true;
        let mut recorded = true;
        for record in &changing {
            recorded &= logged.records.contains(&identity(record)?);
            let what = "a part of this node's view";
            viewed &=
                readable_of(in_view(&node, record), what, &mut notes)?.flatten() == Some(true);
        }
        let requests = requests_of(row);
        // A request is judged by its own outcome alone: an equal change may
        // have been in the log before. Without one, by the record, times and
        // all, and by the view. In doubt it is not in the log.
        let (in_log, refused) = if requests.is_empty() {
            // (An equal change in the log that the view doesn't show may
            // be another one.)
            (recorded && viewed, false)
        } else {
            let done = requests.iter().all(|r| logged.completed.contains(r));
            let refused = requests.iter().any(|r| logged.refused.contains(r));
            (done, !done && refused)
        };
        only_here |= !in_log;
        if !in_log {
            for record in &row.records {
                for named in record.manifests() {
                    held.insert((named.ino, blake3::hash(named.manifest)));
                }
            }
        }
        let found = row.source.to_string();
        lines.push(Line {
            // (One each, in the records' order: what is counted is the records.)
            changes: row
                .records
                .iter()
                .filter(|r| users_change(r))
                .map(|r| describe(&node, r, &all))
                .collect(),
            request: requests.first().copied().map(request),
            refusal: row.refusal.clone(),
            records: row.records.clone(),
            elsewhere: match (in_log, refused, viewed) {
                (true, _, true) => "in the log and in this node's view",
                (true, _, false) => IN_THE_LOG,
                (false, true, true) => "refused in the log, in this node's view",
                (false, true, false) => "refused in the log, NOWHERE ELSE",
                (false, false, true) => "in this node's view",
                (false, false, false) => "NOWHERE ELSE",
            },
            found: found.clone(),
        });
        for record in &row.records {
            let mtime = match record {
                LogRecord::WriteManifest { mtime_ns, .. } => Some(*mtime_ns),
                _ => None,
            };
            for named in record.manifests() {
                let base = match version_in(&node, named.ino, "this node's view", &mut notes)? {
                    Some(base) => Some(base),
                    None => version_in(&replayed, named.ino, &at_applied, &mut notes)?,
                };
                let base = match base {
                    Some(base) => Some(base),
                    None => {
                        let what = format!("inode {}", named.ino);
                        readable_of(made.version(&node, named.ino), what, &mut notes)?
                    }
                };
                let base = base.unwrap_or_else(|| Version {
                    inode: named.ino,
                    attributes_from: "nothing".into(),
                    ..Version::default()
                });
                versions.add(Version {
                    kind: "file".into(),
                    size: named.size,
                    manifest: Some(named.manifest.to_vec()),
                    link_target: None,
                    mtime_ns: mtime,
                    ctime_ns: None,
                    found_in: BTreeSet::from([found.clone()]),
                    ..base
                });
            }
        }
    }

    // What the log has at its end under each of these paths.
    let paths: BTreeSet<String> = versions.0.iter().flat_map(|v| v.paths.clone()).collect();
    for path in paths {
        let mut at = Some(ROOT_INO);
        for name in path.split('/').filter(|n| !n.is_empty()) {
            at = match at {
                Some(parent) => {
                    let found = replayed.lookup(parent, name);
                    readable_of(found, "a name of the log", &mut notes)?
                        .flatten()
                        .map(|a| a.ino)
                }
                None => None,
            };
        }
        if let Some(ino) = at {
            if let Some(version) = version_in(&replayed, ino, "the log at its end", &mut notes)? {
                versions.add(version);
            }
        }
    }

    // Last: this changes `replayed`.
    let rerun = rerun::rerun(&node, &replayed, &rows, &lines, &mut versions, &mut notes)?;

    let changed: BTreeSet<_> = rows.iter().flat_map(requests_of).collect();
    let (mut not_found, mut not_logged, mut noted) = (Vec::new(), Vec::new(), Vec::new());
    for (rid, position) in &read.answered {
        // (A refusal in the log is not the change.)
        if logged.completed.contains(rid) || changed.contains(rid) {
            continue;
        }
        let line = format!("request {}", request(*rid));
        match (read.named.contains(rid), position) {
            (true, _) => noted.push(line),
            (false, 0) => not_logged.push(line),
            (false, _) => not_found.push(line),
        }
    }
    // Of these the node has the request and nothing else: a change that was
    // confirmed may be missing, and nothing here holds it.
    let mut told: BTreeSet<_> = read.answered.iter().map(|(rid, _)| *rid).collect();
    for rid in &read.request_only {
        let outcome = logged.completed.contains(rid) || logged.refused.contains(rid);
        if !outcome && !changed.contains(rid) && told.insert(*rid) {
            noted.push(format!("request {}", request(*rid)));
        }
    }

    let designations = designations_of(&backend, node.kv_get("node_id")?).await?;
    let mut contents = Contents {
        cache: options.state_dir.join("cache"),
        chunks: match keys {
            Some(keys) => ChunkStore::new_e2e(backend.clone(), keys),
            None => ChunkStore::new(backend.clone()),
        },
        stop: options.stop.clone(),
        only_in_cache: BTreeSet::new(),
        bad_in_cache: BTreeSet::new(),
        unread_in_cache: BTreeSet::new(),
        damaged_in_bucket: BTreeSet::new(),
        named: BTreeSet::new(),
    };
    let files = out.join("files");
    new_dir(&files)?;
    if !options.dry_run {
        let mut need: u64 = read.scratch.iter().map(|f| f.size).sum();
        for version in versions.0.iter().filter(|v| v.kind == "file") {
            need = need.saturating_add(contents.takes(version).await?);
        }
        if let Some(free) = crate::node::free_bytes(out) {
            if need > free {
                return Err(refuse(format!(
                    "the files are {need} bytes and {free} are free"
                )));
            }
        }
    }
    progress("writing the files");
    let mut number = 0;
    for version in &mut versions.0 {
        let logged_in = |f: &String| f.starts_with("the log") || f == "this node's view";
        version.made_from_rows = !version.found_in.iter().any(logged_in);
        if version.age.is_none() {
            version.age = logged.age(version, &held);
        }
        // (The contents alone are the log's: the log has no such version.)
        let in_the_log = |f: &String| f.starts_with("the log") || f.starts_with("in the log");
        if version.age.as_deref() == Some("the log's newest")
            && !version.found_in.iter().any(in_the_log)
        {
            version.age = Some(
                "the contents are the log's newest; this node's mode, owner, attributes or name \
                 differ"
                    .into(),
            );
        }
    }
    for version in &mut versions.0 {
        if version.kind != "file" {
            continue;
        }
        if *options.stop.borrow() {
            return Err(refuse("it was interrupted"));
        }
        let name = format!("files/{}", version.number);
        let path = (!options.dry_run).then(|| out.join(&name));
        contents
            .write(version, path.as_deref(), &*options.step)
            .await?;
        if let Some(path) = path.filter(|p| p.exists()) {
            let incomplete = !version.incomplete.is_empty() || version.missing.is_some();
            let name = match incomplete {
                true => {
                    let name = format!("{name}.incomplete");
                    std::fs::rename(path, out.join(&name))?;
                    name
                }
                false => name,
            };
            version.file = Some(name);
            number += 1;
            (options.step)(Step::FileWritten(number))?;
        }
    }
    let mut unfinished_files = Vec::new();
    for file in &read.scratch {
        let mut version = Version {
            size: file.size,
            manifest: file.manifest.clone(),
            ..Version::default()
        };
        let name = format!("files/scratch-{}", file.ino);
        let path = (!options.dry_run).then(|| out.join(&name));
        contents
            .write(&mut version, path.as_deref(), &*options.step)
            .await?;
        let not_taken = version.missing.clone().or_else(|| {
            (!version.incomplete.is_empty()).then(|| "some of its chunks are nowhere".into())
        });
        // (Nothing is kept of one that is not whole.)
        if not_taken.is_some() {
            if let Some(path) = path.as_ref().filter(|p| p.exists()) {
                std::fs::remove_file(path)?;
            }
        }
        unfinished_files.push(Scratch {
            inode: file.ino,
            name: file.name.clone(),
            size: file.size,
            publishing: file.publishing,
            sha256: version.sha256.filter(|_| not_taken.is_none()),
            file: path
                .filter(|p| p.exists() && not_taken.is_none())
                .map(|_| name),
            not_taken,
        });
    }

    let mut unreadable = keep_unreadable(out, &read.unreadable, options.dry_run)?;
    unreadable.extend(notes);
    let unsent: Vec<String> = read
        .pending
        .iter()
        .map(|hash| ChunkHash(*hash))
        .filter(|hash| !contents.named.contains(hash))
        .map(|hash| hash.to_hex())
        .collect();
    let versions = versions.0;
    let incomplete = versions
        .iter()
        .filter(|v| !v.incomplete.is_empty() || v.missing.is_some())
        .count() as u64;
    let kept = versions.iter().filter(|v| v.kind == "file").count() as u64;
    let bytes = versions
        .iter()
        .filter(|v| v.kind == "file")
        .map(|v| v.size)
        .sum();
    let code = if !unreadable.is_empty() {
        14
    } else if incomplete > 0 || !(not_found.is_empty() && not_logged.is_empty() && noted.is_empty())
    {
        13
    } else if only_here {
        10
    } else {
        0
    };
    // Whatever is not certainly in the log, or older than what it has, or
    // gone, counts: the folder must not look empty while it holds anything.
    let mut only_on_this_node = BTreeMap::new();
    for version in &versions {
        let logged = |f: &String| f.starts_with("the log") || f.starts_with("in the log");
        let not_needed = version.age.as_deref().is_some_and(|a| {
            a == "the log's newest" || a.starts_with(OLDER) || a.starts_with("removed again")
        });
        if !not_needed && !version.found_in.iter().any(logged) {
            *only_on_this_node.entry(version.kind.clone()).or_insert(0) += 1;
        }
    }
    let mut changes_nowhere_else = BTreeMap::new();
    let mut changes_already_elsewhere = 0;
    for line in &lines {
        for change in &line.changes {
            match line.elsewhere.ends_with("NOWHERE ELSE") {
                true => {
                    let verb = change.split(" /").next().unwrap_or_default();
                    let verb = verb.split(" (").next().unwrap_or_default();
                    *changes_nowhere_else.entry(verb.to_string()).or_insert(0) += 1;
                }
                false => changes_already_elsewhere += 1,
            }
        }
    }
    // Every change that was read is in one class, or the run says so.
    let mut changes_read = Changes::default();
    for (at, line) in lines.iter().enumerate() {
        let n = line.changes.len() as u64;
        changes_read.read += n;
        match rerun.fates.get(at).copied().flatten() {
            Some(rerun::Fate::InLog) => changes_read.in_the_log += n,
            Some(rerun::Fate::Done) => changes_read.done += n,
            Some(rerun::Fate::HeldTwice) => changes_read.held_twice += n,
            Some(rerun::Fate::NotApplied) => {
                let not = rerun.partly.get(&at).map_or(n, |not| not.len() as u64);
                changes_read.not_applied += not;
                changes_read.done += n - not;
            }
            None => changes_read.unaccounted += n.max(1),
        }
    }
    // (A row without a line has no changes to count, and is lost all the same.)
    changes_read.unaccounted += rows.len().saturating_sub(lines.len()) as u64;
    let code = match changes_read.unaccounted {
        0 => code,
        _ => code.max(13),
    };
    let node_json = Node {
        changes_read,
        only_on_this_node,
        changes_nowhere_else,
        changes_already_elsewhere,
        versions_older_than_the_logs: versions
            .iter()
            .filter(|v| v.age.as_deref().is_some_and(|a| a.starts_with(OLDER)))
            .count() as u64,
        may_show_old_contents: old_contents(&read.notes),
        node: node.kv_get("node_id")?,
        incarnation: node.kv_get("incarnation")?,
        filesystem: fs.uuid.to_string(),
        applied,
        log_end,
        complete: code != 13 && code != 14,
        exit_code: code,
        versions: kept,
        bytes,
        incomplete,
        chunks_only_in_cache: contents.only_in_cache.len() as u64,
        damaged_chunks_in_cache: contents.bad_in_cache.len() as u64,
        rows_that_could_not_be_read: unreadable.len() as u64,
        answered_change_not_found: (not_found.len() + not_logged.len()) as u64,
        requests_only_noted: noted.len() as u64,
        chunks_to_send_in_no_version: unsent.len() as u64,
        rows_only_in_the_log: lines.iter().filter(|l| l.elsewhere == IN_THE_LOG).count() as u64,
        times_only: report.times_differ,
        access_times_noted: count(&read, "atime_journal"),
        reintegration_rows: count(&read, "reintegration"),
    };
    let listed = Listed {
        view_differs: differs,
        log_has_later: later,
        renamed_or_removed: rerun.chains,
        not_applied: rerun.not_applied,
        rows: lines,
        versions,
        answered_change_not_found: not_found,
        noted_as_logged_and_not_in_it: not_logged,
        only_a_note: noted,
        chunks_to_send_in_no_version: unsent,
        unfinished_files,
        deleted_and_still_open: read.orphans.iter().map(|(ino, _)| *ino).collect(),
        staging: staging(&options.state_dir)?,
        pins: read.pins.iter().map(|(path, _)| path.clone()).collect(),
        designations,
        noticed_to_differ: read.diverged.clone(),
        other_notes: read
            .notes
            .iter()
            .map(|(key, value)| format!("{} = {}", readable(key), readable(value)))
            .collect(),
        unreadable,
    };
    let listing = text(&node_json, &listed);
    let summary = summary(&node_json);
    drop((node, replayed));
    if options.dry_run {
        return Ok(Outcome {
            code,
            listing,
            summary,
        });
    }

    let write = |name: &str, bytes: &[u8]| -> std::io::Result<()> {
        let mut file = new_file(&out.join(name))?;
        file.write_all(bytes)?;
        file.sync_all()
    };
    write("list.json", &serde_json::to_vec_pretty(&listed)?)?;
    write("list.txt", listing.as_bytes())?;
    write("node.json", &serde_json::to_vec_pretty(&node_json)?)?;
    (options.step)(Step::Listed)?;
    std::fs::remove_dir_all(&work)?;
    let mut sums = String::new();
    let mut expected = Vec::new();
    for (path, _) in files_under(out)? {
        let hash = sha256_of(&mut File::open(out.join(&path))?)?;
        sums.push_str(&format!("{}  {}\n", hex(&hash), path.display()));
        expected.push((path, hash));
    }
    write("SHA256SUMS", sums.as_bytes())?;
    (options.step)(Step::Summed)?;
    for folder in ["files", "unreadable"] {
        if out.join(folder).is_dir() {
            sync_dir(&out.join(folder))?;
        }
    }
    sync_dir(out)?;
    for (path, hash) in expected {
        if read_back(&out.join(&path))? != hash {
            return Err(refuse(format!("{} does not read back", path.display())));
        }
    }
    (options.step)(Step::BeforeRename)?;
    rename_new(out, to)?;
    // (`KEEP` is there now: a failure here is not "nothing was saved".)
    if let Err(error) = sync_dir(to.parent().unwrap_or(to)) {
        (options.progress)(&format!(
            "warning: the folder above the result could not be synced ({error}): run `sync`"
        ));
    }
    Ok(Outcome {
        code,
        listing,
        summary,
    })
}

fn count(read: &KeepRead, table: &str) -> u64 {
    read.counts.get(table).copied().unwrap_or(0)
}

/// What is only here, by kind, and what of the rows is elsewhere already.
fn counts(node: &Node) -> String {
    let list = |counts: &BTreeMap<String, u64>| match counts.is_empty() {
        true => "none".to_string(),
        false => {
            let each: Vec<String> = counts.iter().map(|(k, n)| format!("{k} {n}")).collect();
            each.join(", ")
        }
    };
    // ("none" only where the run found nothing at all.)
    let only = match node.only_on_this_node.is_empty() && node.exit_code != 0 {
        true => "no whole file or folder, but list.txt names what is only here".to_string(),
        false => list(&node.only_on_this_node),
    };
    let c = &node.changes_read;
    let mut read = format!(
        "Changes read: {}: in the log {}, done on a copy {}, copies held in another table too {}, not applied {}.",
        c.read, c.in_the_log, c.done, c.held_twice, c.not_applied
    );
    if c.unaccounted > 0 {
        read.push_str(&format!(
            "\nNOT ACCOUNTED FOR: {} of the changes read are in none of these. That is a fault of \
             this command: keep DIR.",
            c.unaccounted
        ));
    }
    format!(
        "{read}\nOnly on this node, by kind: {}.\nChanges nowhere else: {}.\nChanges already elsewhere: {}.",
        only,
        list(&node.changes_nowhere_else),
        node.changes_already_elsewhere
    )
}

fn summary(node: &Node) -> String {
    let mut lines = vec![format!(
        "{} versions, {} bytes, {} incomplete, {} chunks only in this folder.",
        node.versions, node.bytes, node.incomplete, node.chunks_only_in_cache
    )];
    lines.push(counts(node));
    if node.answered_change_not_found > 0 {
        lines.push(format!(
            "{} answered requests whose change was not found.",
            node.answered_change_not_found
        ));
    }
    if node.rows_that_could_not_be_read > 0 {
        lines.push(format!(
            "Saved, but {} rows or values couldn't be read: list.txt names them (raw rows are \
             in KEEP/unreadable).",
            node.rows_that_could_not_be_read
        ));
    }
    let older = node.versions_older_than_the_logs;
    if older > 0 {
        lines.push(format!(
            "{older} of the versions are OLDER than what the log has: list.txt marks them. Don't \
             put them back over the newer ones."
        ));
    }
    lines.push("This is a copy. Keep DIR as well.".into());
    lines.join("\n")
}

/// The raw key and value of every row that could not be read, and a line each.
fn keep_unreadable(out: &Path, rows: &[Unreadable], dry_run: bool) -> Result<Vec<String>, Error> {
    let mut lines = Vec::new();
    if rows.is_empty() {
        return Ok(lines);
    }
    let folder = out.join("unreadable");
    if !dry_run {
        new_dir(&folder)?;
    }
    for (number, row) in rows.iter().enumerate() {
        let table: String = row
            .table
            .chars()
            .map(|c| match c.is_ascii_alphanumeric() || c == '_' {
                true => c,
                false => '-',
            })
            .collect();
        let name = format!("{table}-{number}");
        if !dry_run {
            for (end, bytes) in [("key", &row.key), ("value", &row.value)] {
                let mut file = new_file(&folder.join(format!("{name}.{end}")))?;
                file.write_all(bytes)?;
                file.sync_all()?;
            }
        }
        lines.push(format!(
            "unreadable/{name}: table {}, key {}: {}",
            readable(row.table.as_bytes()),
            readable(&row.key),
            readable(row.why.as_bytes())
        ));
    }
    Ok(lines)
}

/// Name, inode (`{inode}.{generation}` is the name; 0: not such a name) and
/// size of what was written and not closed.
fn staging(state_dir: &Path) -> Result<Vec<(String, u64, u64)>, Error> {
    let dir = state_dir.join("staging");
    if !dir.is_dir() {
        return Ok(Vec::new());
    }
    Ok(files_under(&dir)?
        .into_iter()
        .map(|(path, meta)| {
            let name = path.display().to_string();
            let ino = name.split('.').next().and_then(|n| n.parse().ok());
            (name, ino.unwrap_or(0), meta.len())
        })
        .collect())
}

async fn designations_of(
    backend: &Arc<dyn ObjectStore>,
    node: Option<String>,
) -> Result<Vec<String>, Error> {
    let Some(node) = node.and_then(|n| n.parse::<u64>().ok()) else {
        return Ok(Vec::new());
    };
    // (Listing is the same in either mode.)
    let store = DesignationStore::new(backend.clone(), DesignationMode::Cas);
    let listing = store.list_all().await?;
    let whole = listing
        .designations
        .iter()
        .filter(|d| d.designee == node)
        .map(|d| readable(d.path.as_bytes()));
    let damaged = listing
        .damaged
        .iter()
        .filter(|d| d.may_be_of(node))
        .map(|d| readable(d.to_string().as_bytes()));
    Ok(whole.chain(damaged).collect())
}

mod rerun;
#[cfg(test)]
mod tests;
