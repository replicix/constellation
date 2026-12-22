use thiserror::Error;

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("object store: {0}")]
    ObjectStore(#[from] object_store::Error),

    #[error("corrupt chunk object: {0}")]
    CorruptObject(String),

    #[error("unknown codec id {0}; upgrade constellation to read this object")]
    UnknownCodec(u16),

    #[error("chunk hash mismatch for {key}: stored object does not match its address")]
    HashMismatch { key: String },

    #[error("filesystem already exists at this prefix")]
    AlreadyExists,

    #[error("conditional write refused: the object changed since it was read")]
    CasConflict,

    /// An inbox batch (plan 30 §M13) written by a binary whose batch
    /// format this one does not read. Plan 30 waives compatibility, so
    /// this is a refusal, never a migration.
    #[error("inbox batch format version {0} is not supported by this binary")]
    InboxVersion(u32),

    #[error("conflict: {0}")]
    Conflict(String),

    #[error("no filesystem found at this prefix (missing meta.json)")]
    NotFound,

    #[error("meta.json: {0}")]
    Meta(String),

    #[error("compression: {0}")]
    Compression(String),

    #[error("node registry: {0}")]
    Registry(String),

    /// A mount of `node` would pass the highest incarnation a node id may
    /// reach: nothing was written, and nothing may be minted under this id.
    #[error("node {node} has used up its incarnations; it must re-enroll under a new node id")]
    IncarnationExhausted { node: u64 },

    /// The ino space of `node` has no room for another reserved range.
    #[error("node {node} has used up its ino space; it must re-enroll under a new node id")]
    InoSpaceExhausted { node: u64 },

    /// Another process mounted `node` since this one did: it must not draw
    /// more inos.
    #[error("node {node} was mounted by another process since this mount")]
    MountSuperseded { node: u64 },

    /// The store does not enforce conditional updates (`If-Match`), so the
    /// registry's mount record cannot arbitrate between mounts of `node`.
    #[error(
        "the bucket's store does not enforce conditional updates (If-Match): node {node}'s \
         mount record cannot protect it; refusing to mount"
    )]
    NoConditionalUpdate { node: u64 },

    /// `node`'s state directory is older than the registry's record of it
    /// (restored from a copy, or another process mounted the node id since):
    /// refused before anything is written, whatever it holds (`work`), with
    /// the way out in the how-to.
    #[error(
        "node {node}'s state directory is older than the registry's record of the node: a newer \
         copy of this directory has mounted since (or the bucket's record was removed or \
         replaced). This directory holds {work}. Refusing to mount it; the bucket was not changed. The \
         newer directory may hold acknowledged writes that are nowhere else: mount node {node} \
         with that one. If it is gone for good, keep this directory aside, mount with a fresh \
         --state-dir (it gets a new node id), and retire the old id from there: `constellation \
         leave <target> --node-id {node}`. If that says node {node} holds a sticky grant, first \
         run `constellation repair abandon <target> --node {node} --force` on the node that holds \
         the lease: it gives up every write node {node} acknowledged to its own clients that never \
         reached the lease holder. See the how-to guide on restoring a state directory"
    )]
    RestoredWithWork { node: u64, work: String },

    /// The mount's state directory refused or failed a write the registry
    /// protocol needs from it.
    #[error("state directory: {0}")]
    LocalState(String),

    #[error("json: {0}")]
    Json(#[from] serde_json::Error),

    #[error("io: {0}")]
    Io(#[from] std::io::Error),

    #[error("AWS credentials: {0}")]
    AwsCredentials(String),

    #[error("metadata node: {0}")]
    Node(#[from] constellation_mtree::MtreeError),

    /// A worker pool could not be built, or a blocking task panicked.
    /// Distinct from [`StoreError::Io`] because nothing about the
    /// bucket is implicated and a retry is pointless.
    #[error("parallel execution: {0}")]
    Parallel(String),
}

impl From<replicix_chunkfmt::Error> for StoreError {
    fn from(e: replicix_chunkfmt::Error) -> Self {
        use replicix_chunkfmt::Error as E;
        match e {
            E::CorruptObject(s) => StoreError::CorruptObject(s),
            E::UnknownCodec(id) => StoreError::UnknownCodec(id),
            E::Compression(s) => StoreError::Compression(s),
            E::Keyring(s) => StoreError::Meta(s),
            E::Io(e) => StoreError::Io(e),
        }
    }
}

impl From<replicix_objcas::Error> for StoreError {
    fn from(e: replicix_objcas::Error) -> Self {
        use replicix_objcas::Error as E;
        match e {
            E::ObjectStore(e) => StoreError::ObjectStore(e),
            E::CasConflict => StoreError::CasConflict,
            E::Meta(s) => StoreError::Meta(s),
            E::Json(e) => StoreError::Json(e),
            E::Io(e) => StoreError::Io(e),
            E::AwsCredentials(s) => StoreError::AwsCredentials(s),
        }
    }
}
