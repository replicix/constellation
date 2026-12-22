//! Named snapshot records in `snaps/` (DESIGN.md §13).
//!
//! A snapshot is a name pointing at an immutable root. Since plan 28 the
//! root is a directory inside a published metadata tree — `(commit seq,
//! mtree root, dir ino)` — so taking one costs a forced publish and
//! nothing else: the tree is already on the bucket and a snapshot merely
//! keeps its root alive. This module only owns the small mutable
//! namespace of names.
//! Creation is conditional, so two creators of the same `path@name` cannot
//! silently replace one another.

use crate::{layout, StoreError};
use futures::StreamExt;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// Plan 32 §0.4 added everything after `tree`.
///
/// Every field here is immutable once written, which is why `held`/`held_by`
/// are *not* among them (plan 32 §0.4: "they live only in the row"). A hold
/// is taken and released through the metadata log, which no bucket object
/// participates in; a copy here would be a write-only field that still said
/// `held: true` long after the hold was released, and §0.3's orphan
/// reconciliation would read it as truth.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotRecord {
    pub v: u32,
    pub name: String,
    pub path: String,
    pub created_unix_ms: i64,
    pub creator: u64,
    /// The directory inside a published metadata tree.
    pub tree: SnapshotTreeRoot,
    /// 0 manual, 1 policy-created.
    pub origin: u8,
    /// The directory inode carrying the owning policy; 0 for none.
    pub policy_ino: u64,
    /// The subtree's logical size at creation (REFER), when it was
    /// available.
    pub refer_bytes: Option<u64>,
}

/// Where a snapshot lives: directory `ino` under the metadata
/// tree `root`, published as commit `seq`. The commit may be retired by
/// retention; `root` is what keeps the nodes alive (it is a GC root).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotTreeRoot {
    pub seq: u64,
    /// Hex node hash.
    pub root: String,
    pub ino: u64,
}

/// The record version this build writes and reads. Version 1 (an
/// `fs-core` directory `Tree` blob) predates plan 28 and is refused.
pub const SNAPSHOT_RECORD_VERSION: u32 = 2;

impl SnapshotRecord {
    /// A record for directory `tree.ino` of a published tree.
    pub fn new(
        path: impl Into<String>,
        name: impl Into<String>,
        creator: u64,
        tree: SnapshotTreeRoot,
    ) -> Self {
        Self {
            v: SNAPSHOT_RECORD_VERSION,
            path: path.into(),
            name: name.into(),
            created_unix_ms: now_unix_ms(),
            creator,
            tree,
            origin: 0,
            policy_ino: 0,
            refer_bytes: None,
        }
    }

    /// Plan 32 §0.4's trailing fields, for a creator that has them. The
    /// hold is deliberately absent — see the type's doc.
    pub fn with_extensions(
        mut self,
        origin: u8,
        policy_ino: u64,
        refer_bytes: Option<u64>,
    ) -> Self {
        self.origin = origin;
        self.policy_ino = policy_ino;
        self.refer_bytes = refer_bytes;
        self
    }

    pub fn id(&self) -> String {
        snapshot_id(&self.path, &self.name)
    }
}

fn now_unix_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub use constellation_mtree::keys::snapshot_id;

#[derive(Clone)]
pub struct SnapshotStore {
    store: Arc<dyn ObjectStore>,
}

impl SnapshotStore {
    pub fn new(store: Arc<dyn ObjectStore>) -> Self {
        Self { store }
    }

    /// Write `record`'s object under a key of its own,
    /// `snaps/<id>/<hash of the body>.json`, so that no earlier object of
    /// the same `path@name`, and no late `PUT` or `DELETE` of one, can
    /// touch it (ADR-95). Which names are taken is the replicated rows'
    /// business, not this store's.
    pub async fn create(&self, record: &SnapshotRecord) -> Result<(), StoreError> {
        let body = serde_json::to_vec_pretty(record)?;
        let key = self.key_of(record)?;
        // Plan 30 §M4 item 1: a 409 retries. The key names the body, so an
        // object already there is this one.
        replicix_objcas::cas::create_content_addressed(self.store.as_ref(), &key, body.into())
            .await?;
        Ok(())
    }

    /// Where [`Self::create`] puts `record`.
    pub fn key_of(&self, record: &SnapshotRecord) -> Result<Path, StoreError> {
        let body = serde_json::to_vec_pretty(record)?;
        Ok(layout::snapshot_object(
            &record.id(),
            blake3::hash(&body).to_hex().as_str(),
        ))
    }

    async fn read(&self, key: &Path) -> Result<SnapshotRecord, StoreError> {
        let bytes = self.store.get(key).await?.bytes().await?;
        let record: SnapshotRecord = serde_json::from_slice(&bytes)?;
        if record.v != SNAPSHOT_RECORD_VERSION {
            return Err(StoreError::Meta(format!(
                "snapshot {key} has unsupported version {}",
                record.v
            )));
        }
        Ok(record)
    }

    /// Every object under `snaps/`, those of deleted snapshots included.
    pub async fn list_stored(&self) -> Result<Vec<StoredSnapshot>, StoreError> {
        let mut stream = self.store.list(Some(&layout::snapshots_prefix()));
        let mut stored = Vec::new();
        while let Some(item) = stream.next().await {
            let meta = item?;
            let record = self.read(&meta.location).await?;
            stored.push(StoredSnapshot {
                key: meta.location,
                size: meta.size,
                record,
            });
        }
        stored.sort_by(|a, b| {
            (&a.record.path, &a.record.name, a.record.created_unix_ms).cmp(&(
                &b.record.path,
                &b.record.name,
                b.record.created_unix_ms,
            ))
        });
        Ok(stored)
    }

    /// The record of the newest creation of `id` that has an object.
    pub async fn get(&self, id: &str) -> Result<Option<SnapshotRecord>, StoreError> {
        let mut stream = self.store.list(Some(&layout::snapshot_objects_of(id)));
        let mut newest: Option<SnapshotRecord> = None;
        while let Some(item) = stream.next().await {
            let record = self.read(&item?.location).await?;
            if newest
                .as_ref()
                .is_none_or(|n| n.created_unix_ms <= record.created_unix_ms)
            {
                newest = Some(record);
            }
        }
        Ok(newest)
    }

    /// Lose every object of `path@name`, for tests.
    #[cfg(any(test, feature = "test-util"))]
    pub async fn delete(&self, path: &str, name: &str) -> Result<bool, StoreError> {
        let id = snapshot_id(path, name);
        let mut any = false;
        for stored in self.list_stored().await? {
            if stored.record.id() == id {
                any |= self.delete_object(&stored.key).await?;
            }
        }
        Ok(any)
    }

    pub async fn list(&self) -> Result<Vec<SnapshotRecord>, StoreError> {
        Ok(self
            .list_stored()
            .await?
            .into_iter()
            .map(|stored| stored.record)
            .collect())
    }

    /// Delete one object: GC's reconciliation alone, and only when
    /// snapshot objects may be deleted.
    pub async fn delete_object(&self, key: &Path) -> Result<bool, StoreError> {
        match self.store.delete(key).await {
            Ok(()) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }
}

/// One object under `snaps/`.
#[derive(Debug, Clone)]
pub struct StoredSnapshot {
    pub key: Path,
    pub size: u64,
    pub record: SnapshotRecord,
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    #[tokio::test]
    async fn every_record_has_an_object_of_its_own() {
        let backend = Arc::new(InMemory::new());
        let snapshots = SnapshotStore::new(backend);
        let record = SnapshotRecord::new(
            "/data",
            "daily",
            7,
            SnapshotTreeRoot {
                seq: 3,
                root: "ab".repeat(32),
                ino: 9,
            },
        );
        snapshots.create(&record).await.unwrap();
        snapshots.create(&record).await.unwrap();
        // The same path@name again, as after a delete: its own object.
        let mut second = record.clone();
        second.created_unix_ms += 1;
        second.creator = 8;
        assert_eq!(second.id(), record.id());
        snapshots.create(&second).await.unwrap();
        assert_eq!(
            snapshots.list().await.unwrap(),
            vec![record.clone(), second.clone()]
        );
        for stored in snapshots.list_stored().await.unwrap() {
            assert!(snapshots.delete_object(&stored.key).await.unwrap());
        }
        assert!(snapshots.list().await.unwrap().is_empty());
    }

    #[test]
    fn identity_is_stable_and_path_scoped() {
        assert_eq!(snapshot_id("/a", "daily"), snapshot_id("/a", "daily"));
        assert_ne!(snapshot_id("/a", "daily"), snapshot_id("/b", "daily"));
    }
}
