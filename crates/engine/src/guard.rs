//! The last line behind [`crate::gc::deletes_enabled`] (ADR-95): the object
//! store every command and mount opens refuses, whoever calls it, to delete
//! or replace an object under a prefix whose loss loses data.
//!
//! Refused under `chunks/`, `blobs/`, `packs/`, `snaps/`, `log/` and
//! `commits/`: every DELETE of a class that may not be deleted, and every
//! `PUT` or copy that is not create-only. A writer of these objects
//! therefore only ever creates them.

use crate::gc::{deletes_enabled, ObjectClass};
use futures::stream::{BoxStream, StreamExt};
use object_store::path::Path;
use object_store::{
    CopyMode, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

static REFUSED: AtomicU64 = AtomicU64::new(0);

/// Requests this process's guard has refused.
pub fn refused_writes() -> u64 {
    REFUSED.load(Ordering::Relaxed)
}

/// The class of the objects under `location`'s first segment, when the
/// guard protects it.
fn protected(location: &Path) -> Option<ObjectClass> {
    match location.parts().next()?.as_ref() {
        "chunks" => Some(ObjectClass::Chunk),
        "blobs" => Some(ObjectClass::Blob),
        "packs" => Some(ObjectClass::Pack),
        "snaps" => Some(ObjectClass::SnapshotObject),
        "log" => Some(ObjectClass::LogSegment),
        "commits" => Some(ObjectClass::Commit),
        _ => None,
    }
}

fn refuse(what: &str, location: &Path) -> object_store::Error {
    REFUSED.fetch_add(1, Ordering::Relaxed);
    tracing::error!(%location, what, "refused: this object may never be deleted or replaced (ADR-95)");
    // Not `Generic`: nothing may take a refusal for a passing fault.
    object_store::Error::PermissionDenied {
        path: location.to_string(),
        source: format!(
            "{what} of {location} refused: it may never be deleted or replaced (ADR-95)"
        )
        .into(),
    }
}

/// `inner` behind the guard.
pub fn guarded(inner: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
    Arc::new(GuardedStore { inner })
}

#[derive(Debug)]
struct GuardedStore {
    inner: Arc<dyn ObjectStore>,
}

impl std::fmt::Display for GuardedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for GuardedStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        if protected(location).is_some() && !matches!(opts.mode, PutMode::Create) {
            return Err(refuse("a replacing PUT", location));
        }
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        // A multipart upload cannot be create-only.
        if protected(location).is_some() {
            return Err(refuse("a multipart upload", location));
        }
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(
            locations
                .map(|location| {
                    let location = location?;
                    match protected(&location) {
                        Some(class) if !deletes_enabled(class) => {
                            Err(refuse("a DELETE", &location))
                        }
                        _ => Ok(location),
                    }
                })
                .boxed(),
        )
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
        if protected(to).is_some() && !matches!(options.mode, CopyMode::Create) {
            return Err(refuse("a replacing copy", to));
        }
        self.inner.copy_opts(from, to, options).await
    }
}

/// `inner` for a command that may change nothing: every PUT, copy and DELETE is
/// refused, whatever the prefix.
pub fn read_only(inner: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
    Arc::new(ReadOnlyStore { inner })
}

#[derive(Debug)]
struct ReadOnlyStore {
    inner: Arc<dyn ObjectStore>,
}

impl std::fmt::Display for ReadOnlyStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} (read-only)", self.inner)
    }
}

fn changes_nothing(what: &str, location: &Path) -> object_store::Error {
    object_store::Error::PermissionDenied {
        path: location.to_string(),
        source: format!("{what} of {location} refused: this command only reads").into(),
    }
}

#[async_trait::async_trait]
impl ObjectStore for ReadOnlyStore {
    async fn put_opts(
        &self,
        location: &Path,
        _: PutPayload,
        _: PutOptions,
    ) -> object_store::Result<PutResult> {
        Err(changes_nothing("a PUT", location))
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        _: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Err(changes_nothing("a multipart upload", location))
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        locations
            .map(|location| Err(changes_nothing("a DELETE", &location?)))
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

    async fn copy_opts(&self, _: &Path, to: &Path, _: CopyOptions) -> object_store::Result<()> {
        Err(changes_nothing("a copy", to))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use object_store::ObjectStoreExt;

    #[tokio::test]
    async fn protected_objects_are_only_ever_created() {
        only_ever_creates(guarded(Arc::new(InMemory::new()))).await;
    }

    /// The store a `file://` bucket opens has the guard too, and what it
    /// refused left the files as they were.
    #[tokio::test]
    async fn a_local_bucket_only_ever_creates_protected_objects() {
        let dir = tempfile::tempdir().unwrap();
        let bucket = dir.path().join("bucket");
        let url = format!("file://{}", bucket.display());
        let store = crate::backend::open_backend(&url).await.unwrap();
        only_ever_creates(store).await;
        for prefix in ["chunks", "blobs", "packs", "snaps", "log", "commits"] {
            let body = std::fs::read(bucket.join(prefix).join("x")).unwrap();
            assert_eq!(body, b"first", "{prefix}");
        }
    }

    #[tokio::test]
    async fn a_read_only_store_changes_nothing() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let prefixes = ["chunks", "log", "commits", "inbox", "leases", "nodes", "x"];
        for prefix in prefixes {
            let key = Path::from(format!("{prefix}/there"));
            let body = PutPayload::from_static(b"first");
            inner.put(&key, body).await.unwrap();
        }
        let store = read_only(inner.clone());
        for prefix in prefixes {
            let there = Path::from(format!("{prefix}/there"));
            let new = Path::from(format!("{prefix}/new"));
            for key in [&there, &new] {
                for mode in [PutMode::Create, PutMode::Overwrite] {
                    let body = PutPayload::from_static(b"second");
                    let put = store.put_opts(key, body, PutOptions::from(mode)).await;
                    let refused = put.unwrap_err();
                    assert!(
                        matches!(refused, object_store::Error::PermissionDenied { .. }),
                        "{refused:?}"
                    );
                }
                store.put_multipart(key).await.unwrap_err();
                store.delete(key).await.unwrap_err();
            }
            store.copy(&there, &new).await.unwrap_err();
            store.copy_if_not_exists(&there, &new).await.unwrap_err();
            store.rename(&there, &new).await.unwrap_err();
            let body = store.get(&there).await.unwrap().bytes().await.unwrap();
            assert_eq!(body.as_ref(), b"first");
            inner.head(&new).await.unwrap_err();
        }
    }

    async fn only_ever_creates(store: Arc<dyn ObjectStore>) {
        let before = refused_writes();
        for prefix in ["chunks", "blobs", "packs", "snaps", "log", "commits"] {
            let key = Path::from(format!("{prefix}/x"));
            let create = PutOptions::from(PutMode::Create);
            store
                .put_opts(&key, PutPayload::from_static(b"first"), create)
                .await
                .unwrap();
            store
                .put(&key, PutPayload::from_static(b"second"))
                .await
                .unwrap_err();
            store.delete(&key).await.unwrap_err();
            store.put_multipart(&key).await.unwrap_err();
            let other = Path::from("elsewhere");
            store
                .put(&other, PutPayload::from_static(b"other"))
                .await
                .unwrap();
            store.copy(&other, &key).await.unwrap_err();
            store.rename(&key, &other).await.unwrap_err();
            let body = store.get(&key).await.unwrap().bytes().await.unwrap();
            assert_eq!(body.as_ref(), b"first", "{prefix}");
        }
        assert!(refused_writes() >= before + 6 * 5);
        let other = Path::from("gc/x");
        store
            .put(&other, PutPayload::from_static(b"a"))
            .await
            .unwrap();
        store.delete(&other).await.unwrap();
    }
}
