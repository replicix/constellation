//! The local directory backend: every write returns only once it is on
//! disk, as an object store's answer promises (ADR-93).
//!
//! `object_store` publishes a file by a rename or a link. With `fsync` on
//! it syncs the file first and its directory after, which keeps a published
//! name from ever holding partial content. That is not enough for a node
//! that lets go of its own copy on the answer: a directory another writer
//! has just made is not synced into its parent yet, "already exists" is
//! answered without any sync, and a delete syncs nothing. So before this
//! store says that an object is there (a write that returned, a "create"
//! that found it, a `HEAD`) it syncs the file and every directory from it
//! up to the bucket's root.
//!
//! A sync that failed is never asked again: the kernel reports a lost write
//! once, and a second `fsync` of the same file answers success. The store
//! then refuses every write and every "it is there" until the process is
//! started again.

use std::fs::File;
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::{Path as FsPath, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use futures::stream::BoxStream;
use futures::StreamExt;
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, UploadPart,
};

/// How a file or a directory gets to disk.
type SyncFn = dyn Fn(&FsPath) -> io::Result<()> + Send + Sync;

fn fsync(path: &FsPath) -> io::Result<()> {
    File::open(path)?.sync_all()
}

/// What the error of a failed `fsync` inside `object_store` says.
const UPSTREAM_SYNC_ERROR: &str = "Unable to sync data";

struct Disk {
    root: PathBuf,
    /// Where `object_store` keeps each object.
    files: LocalFileSystem,
    sync: Box<SyncFn>,
    failed: AtomicBool,
}

impl Disk {
    fn check(&self) -> object_store::Result<()> {
        if self.failed.load(Ordering::SeqCst) {
            return Err(error(
                "an earlier fsync of this local bucket failed, so what it holds may not be on \
                 disk; check the disk and start the daemon again",
            ));
        }
        Ok(())
    }

    fn fail(&self, path: &FsPath, source: &dyn std::fmt::Display) {
        self.failed.store(true, Ordering::SeqCst);
        tracing::error!(path = %path.display(), error = %source,
            "fsync failed on the local bucket; refusing further writes");
    }

    /// Note a failed sync inside `object_store`'s own write.
    fn note<T>(&self, r: object_store::Result<T>) -> object_store::Result<T> {
        if let Err(e) = &r {
            if e.to_string().contains(UPSTREAM_SYNC_ERROR) {
                self.fail(&self.root, e);
            }
        }
        r
    }

    /// Sync `path`: `false` when it is not there.
    fn sync_one(&self, path: &FsPath) -> object_store::Result<bool> {
        match (self.sync)(path) {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(e) => {
                self.fail(path, &e);
                Err(error(format!("syncing {}: {e}", path.display())))
            }
        }
    }

    /// Sync every directory from the one holding `location` up to the
    /// root: `false` when one of them is gone (it held nothing any more).
    fn sync_dirs(&self, location: &Path) -> object_store::Result<bool> {
        let path = self.files.path_to_filesystem(location)?;
        let mut all = true;
        for dir in path.ancestors().skip(1) {
            all &= self.sync_one(dir)?;
            if dir == self.root {
                break;
            }
        }
        // A failure another request met while these ran may have taken
        // the report of a lost write from them.
        self.check()?;
        Ok(all)
    }

    /// Make the object at `location` durable: `false` when there is none.
    fn persist(&self, location: &Path) -> object_store::Result<bool> {
        self.check()?;
        if !self.sync_one(&self.files.path_to_filesystem(location)?)? {
            return Ok(false);
        }
        self.sync_dirs(location)
    }
}

/// Whether a `GET` of `location` may be taken for "it is stored": a node
/// that reads its own log segment back retires the journal rows in it. The
/// content-addressed data is asked for with a `HEAD` or a create.
fn read_claims(location: &Path) -> bool {
    !location
        .parts()
        .next()
        .is_some_and(|p| matches!(p.as_ref(), "chunks" | "packs" | "blobs"))
}

fn error(message: impl Into<String>) -> object_store::Error {
    object_store::Error::Generic {
        store: "local directory",
        source: message.into().into(),
    }
}

async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> object_store::Result<T> + Send + 'static,
) -> object_store::Result<T> {
    match tokio::runtime::Handle::try_current() {
        Ok(rt) => rt.spawn_blocking(f).await?,
        Err(_) => f(),
    }
}

/// [`Disk::persist`] off the runtime's threads.
async fn persist(disk: &Arc<Disk>, location: &Path) -> object_store::Result<bool> {
    let (disk, location) = (disk.clone(), location.clone());
    blocking(move || disk.persist(&location)).await
}

/// The answer to a write that `object_store` carried out or refused. An
/// object found in the way of a create is persisted before it is reported:
/// the caller takes "already exists" to mean that it is stored.
async fn written<T>(
    disk: &Arc<Disk>,
    location: &Path,
    r: object_store::Result<T>,
) -> object_store::Result<T> {
    match disk.note(r) {
        // An object gone since is not stored, whoever removed it.
        Ok(done) => {
            if persist(disk, location).await? {
                Ok(done)
            } else {
                Err(error(format!("{location} was removed while being written")))
            }
        }
        Err(e @ object_store::Error::AlreadyExists { .. }) => {
            if persist(disk, location).await? {
                Err(e)
            } else {
                Err(error(format!("{location} was removed while being created")))
            }
        }
        Err(e) => Err(e),
    }
}

/// An absolute local directory as a bucket.
pub(crate) struct LocalDirStore {
    inner: LocalFileSystem,
    disk: Arc<Disk>,
}

impl LocalDirStore {
    /// Open the bucket at `path`, creating the directory if need be.
    pub(crate) fn open(path: &str) -> object_store::Result<Self> {
        Self::open_with(path, Box::new(fsync))
    }

    fn open_with(path: &str, sync: Box<SyncFn>) -> object_store::Result<Self> {
        let io = |e: io::Error| error(format!("opening {path:?}: {e}"));
        std::fs::create_dir_all(path).map_err(io)?;
        let root = std::fs::canonicalize(path).map_err(io)?;
        // The names that lead to the bucket, within its file system: what
        // lies across a mount point is not this store's to persist.
        let device = std::fs::metadata(&root).map_err(io)?.dev();
        for dir in root.ancestors().skip(1) {
            let same = std::fs::metadata(dir).map(|m| m.dev() == device);
            match same.and_then(|same| {
                if same {
                    sync(dir).map(|()| true)
                } else {
                    Ok(false)
                }
            }) {
                Ok(true) => {}
                Ok(false) => break,
                // A directory this user may pass through but not read
                // cannot be opened; it is not one this user made.
                Err(e) if e.kind() == io::ErrorKind::PermissionDenied => break,
                Err(e) => return Err(io(e)),
            }
        }
        let inner = LocalFileSystem::new_with_prefix(&root)?
            .with_automatic_cleanup(true)
            .with_fsync(true);
        Ok(Self {
            disk: Arc::new(Disk {
                files: inner.clone(),
                root,
                sync,
                failed: AtomicBool::new(false),
            }),
            inner,
        })
    }
}

impl std::fmt::Debug for LocalDirStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalDirStore")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Display for LocalDirStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.inner)
    }
}

#[derive(Debug)]
struct Upload {
    inner: Box<dyn MultipartUpload>,
    location: Path,
    disk: Arc<Disk>,
}

impl std::fmt::Debug for Disk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Disk")
            .field("root", &self.root)
            .field("failed", &self.failed)
            .finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
impl MultipartUpload for Upload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        self.inner.put_part(data)
    }
    async fn complete(&mut self) -> object_store::Result<PutResult> {
        self.disk.check()?;
        let r = self.inner.complete().await;
        written(&self.disk, &self.location, r).await
    }
    async fn abort(&mut self) -> object_store::Result<()> {
        self.inner.abort().await
    }
}

/// The file that holds up the log of the bucket at `root` while it exists.
#[cfg(test)]
pub(crate) fn log_hold_of(root: &std::path::Path) -> PathBuf {
    root.with_extension("log-held")
}

/// A log PUT of a bucket whose log a test holds up hangs, as one to an S3
/// that does not answer.
#[cfg(test)]
async fn log_held(root: &std::path::Path, location: &Path) {
    if location.as_ref().starts_with("log/") {
        while log_hold_of(root).exists() {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }
}

#[async_trait::async_trait]
impl ObjectStore for LocalDirStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        #[cfg(test)]
        log_held(&self.disk.root, location).await;
        self.disk.check()?;
        let r = self.inner.put_opts(location, payload, opts).await;
        written(&self.disk, location, r).await
    }
    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.disk.check()?;
        let r = self.inner.put_multipart_opts(location, opts).await;
        Ok(Box::new(Upload {
            inner: self.disk.note(r)?,
            location: location.clone(),
            disk: self.disk.clone(),
        }))
    }
    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        // A `HEAD` is how an upload learns that it may skip the bytes.
        let claims = options.head || read_claims(location);
        let found = self.inner.get_opts(location, options).await?;
        if claims && !persist(&self.disk, location).await? {
            return Err(object_store::Error::NotFound {
                path: location.to_string(),
                source: "removed while being looked at".into(),
            });
        }
        Ok(found)
    }
    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[std::ops::Range<u64>],
    ) -> object_store::Result<Vec<bytes::Bytes>> {
        self.inner.get_ranges(location, ranges).await
    }
    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let disk = self.disk.clone();
        let refuse = self.disk.clone();
        // Checked before the object is removed, too.
        let locations = locations
            .map(move |location| refuse.check().and(location))
            .boxed();
        self.inner
            .delete_stream(locations)
            .map(move |deleted| {
                let disk = disk.clone();
                async move {
                    let location = deleted?;
                    blocking(move || {
                        disk.sync_dirs(&location)?;
                        Ok(location)
                    })
                    .await
                }
            })
            // As many at once as `object_store` removes.
            .buffered(10)
            .boxed()
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }
    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.disk.check()?;
        let r = self.inner.copy_opts(from, to, options).await;
        written(&self.disk, to, r).await
    }
}

#[cfg(test)]
mod tests;
