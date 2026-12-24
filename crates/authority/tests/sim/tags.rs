//! An in-memory store whose tags are a hash of the content, as S3's are: an
//! object that gets an earlier body back has its earlier tag back too, and a
//! conditional write that names it lands. (`InMemory` counts its tags up.)

use async_trait::async_trait;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, UpdateVersion,
};
use std::collections::HashMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Mutex;

#[derive(Debug, Default)]
pub struct ContentTags {
    inner: InMemory,
    /// The tag of every object written whole.
    tags: Mutex<HashMap<Path, String>>,
}

impl std::fmt::Display for ContentTags {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ContentTags")
    }
}

fn tag_of(payload: &PutPayload) -> String {
    let body: bytes::Bytes = payload.clone().into();
    let mut hasher = DefaultHasher::new();
    body.hash(&mut hasher);
    format!("\"{:016x}\"", hasher.finish())
}

#[async_trait]
impl ObjectStore for ContentTags {
    /// (`InMemory` never waits, so nothing comes between the check and the
    /// write.)
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        mut opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        if let PutMode::Update(named) = &opts.mode {
            let current = self.tags.lock().unwrap().get(location).cloned();
            if current != named.e_tag {
                return Err(object_store::Error::Precondition {
                    path: location.to_string(),
                    source: "the object has another tag".into(),
                });
            }
            let meta = self.inner.head(location).await?;
            opts.mode = PutMode::Update(UpdateVersion {
                e_tag: meta.e_tag,
                version: meta.version,
            });
        }
        let tag = tag_of(&payload);
        let mut put = self.inner.put_opts(location, payload, opts).await?;
        self.tags
            .lock()
            .unwrap()
            .insert(location.clone(), tag.clone());
        put.e_tag = Some(tag);
        Ok(put)
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        assert!(
            options.if_match.is_none() && options.if_none_match.is_none(),
            "no conditional read is simulated"
        );
        let mut got = self.inner.get_opts(location, options).await?;
        if let Some(tag) = self.tags.lock().unwrap().get(location) {
            got.meta.e_tag = Some(tag.clone());
        }
        Ok(got)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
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
        self.inner.copy_opts(from, to, options).await
    }
}
