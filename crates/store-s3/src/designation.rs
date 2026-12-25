//! Offline designation (DESIGN.md §5.2): CAS-enforced, exactly one
//! designee per path, overlap-checked at creation.
//!
//! A designation is one small JSON object,
//! `designations/<hash-of-path>.json`, using the same CAS idioms as
//! [`replicix_objcas::lease`]: `If-None-Match` claims a fresh path, `If-Match`
//! releases or transfers it. Unlike a lease it has no TTL — the
//! designee's claim is non-stealable by design (DESIGN.md: "no
//! TTL-steal on the designee's claim"); it ends only by an explicit
//! `online <path>` (a CAS-delete/release by the designee itself, or by
//! anyone once `released` is already true).
//!
//! ### Overlap and the TOCTOU window
//!
//! Exactly one designation may cover a given subtree: creating
//! `/site/sub` while `/site` is designated (or vice versa) must be
//! refused. The check-then-create is not atomic against a second racing
//! creator, so after a successful CAS-create this store re-lists and
//! self-deletes if it now sees a strictly older overlapping designation
//! — the older timestamp wins, and the loser's create is undone. This
//! is a best-effort close of the window, not a proof of exclusion: it

use crate::error::StoreError;
use crate::layout;
use futures::TryStreamExt;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, UpdateVersion};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

pub const DESIGNATION_VERSION: u32 = 1;

/// Exactly-one-designee claim over a subtree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Designation {
    pub v: u32,
    /// Absolute path this designation covers, e.g. `/site`.
    pub path: String,
    /// Node id that owns the claim.
    pub designee: u64,
    pub created_unix_ms: i64,
    /// `--ro`: a read guarantee (via pinning) without write authority —
    /// non-designee writes are NOT restricted in this mode.
    pub read_only: bool,
    /// Set by `online <path>`: the designation is over. Kept (rather
    /// than deleted) so a concurrent creator's overlap check and the
    /// TOCTOU tie-break above have something to compare timestamps
    /// against; a released designation is simply skipped as "not a
    /// covering claim" everywhere else.
    pub released: bool,
}

impl Designation {
    pub fn new(path: &str, designee: u64, read_only: bool) -> Self {
        Self {
            v: DESIGNATION_VERSION,
            path: path.to_string(),
            designee,
            created_unix_ms: replicix_objcas::lease::now_unix_ms(),
            read_only,
            released: false,
        }
    }

    pub fn released(&self) -> Self {
        Self {
            released: true,
            ..self.clone()
        }
    }

    /// Does this designation's path cover (equal or ancestor of) `other`?
    pub fn covers(&self, other: &str) -> bool {
        path_covers(&self.path, other)
    }

    /// Do this and `other`'s paths overlap in either direction (one is
    /// an ancestor of, or equal to, the other)?
    pub fn overlaps(&self, other: &str) -> bool {
        path_covers(&self.path, other) || path_covers(other, &self.path)
    }
}

/// Is `ancestor` equal to, or a path-component-wise prefix of, `path`?
/// Deliberately component-aware: `/site` must not "cover" `/site2`.
pub fn path_covers(ancestor: &str, path: &str) -> bool {
    let a: Vec<&str> = ancestor.split('/').filter(|s| !s.is_empty()).collect();
    let p: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    a.len() <= p.len() && a.iter().zip(p.iter()).all(|(x, y)| x == y)
}

/// Hash a path into the object key suffix. Not security-sensitive (the
/// bucket's IAM is the trust boundary); this only needs to be short,
/// filesystem/URL-safe, and stable so repeated `offline <path>` calls
/// resolve to the same object.
pub fn path_hash(path: &str) -> String {
    let digest = blake3::hash(path.as_bytes());
    digest.to_hex()[..32].to_string()
}

fn is_path_hash(name: &str) -> bool {
    name.len() == 32 && name.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DesignationTag(UpdateVersion);

/// A designation object that is no whole designation: a claim may stand behind
/// it. It says nothing of any other one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Damaged {
    /// The object is `designations/<hash>.json`.
    pub hash: String,
    /// The path the hash is of, if a path that has it is known.
    pub path: Option<String>,
    /// Who made it, if what is left of the object tells.
    pub designee: Option<u64>,
    why: String,
}

impl Damaged {
    /// `known`: paths that may be this one's.
    fn new(hash: &str, body: &[u8], why: String, known: &BTreeSet<String>) -> Self {
        let left: serde_json::Value = serde_json::from_slice(body).unwrap_or_default();
        let own = left["path"].as_str().filter(|p| path_hash(p) == hash);
        let known = || known.iter().find(|p| path_hash(p) == hash).cloned();
        Self {
            hash: hash.to_string(),
            // (What it says of its designee counts only beside its own path.)
            designee: own.and_then(|_| left["designee"].as_u64()),
            path: own.map(str::to_string).or_else(known),
            why,
        }
    }

    pub fn may_be_of(&self, node: u64) -> bool {
        self.designee.is_none_or(|designee| designee == node)
    }

    fn may_overlap(&self, other: &str) -> bool {
        self.path
            .as_deref()
            .is_none_or(|path| path_covers(path, other) || path_covers(other, path))
    }
}

impl std::fmt::Display for Damaged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self { hash, why, .. } = self;
        write!(
            f,
            "the designation at designations/{hash}.json is damaged ({why}). "
        )?;
        match &self.path {
            Some(path) => write!(f, "It is the one of {path:?}, ")?,
            None => write!(f, "Its path cannot be told, ")?,
        }
        match self.designee {
            Some(node) => write!(f, "made by node {node}. ")?,
            None => write!(f, "nor which node made it. ")?,
        }
        write!(
            f,
            "Do not delete it. Restore the object from an earlier version or a backup. If there is none, \
             `constellation repair designation <target> {hash}` shows what is left of it and what \
             setting it aside means"
        )
    }
}

/// One object under `designations/` as read.
enum Found {
    Whole(Designation, DesignationTag),
    Damaged(Damaged, bytes::Bytes, DesignationTag),
}

/// Every object under `designations/`.
#[derive(Debug, Clone, Default)]
pub struct Listing {
    /// Released ones included.
    pub designations: Vec<Designation>,
    pub damaged: Vec<Damaged>,
}

/// Whether the backend can enforce the CAS (see `replicix_objcas::lease::LeaseMode`
/// for the identical trade-off and its rationale).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DesignationMode {
    Cas,
    SingleWriter,
}

pub struct DesignationStore {
    store: Arc<dyn ObjectStore>,
    mode: DesignationMode,
    /// Paths that are or were designated, to tell the path of a damaged object.
    paths: Mutex<BTreeSet<String>>,
}

impl DesignationStore {
    pub fn new(store: Arc<dyn ObjectStore>, mode: DesignationMode) -> Self {
        Self {
            store,
            mode,
            paths: Mutex::default(),
        }
    }

    pub async fn get(
        &self,
        path: &str,
    ) -> Result<Option<(Designation, DesignationTag)>, StoreError> {
        self.learn([path.to_string()]);
        match self.read(&path_hash(path)).await? {
            None => Ok(None),
            Some(Found::Whole(d, tag)) => Ok(Some((d, tag))),
            Some(Found::Damaged(damaged, ..)) => Err(StoreError::Registry(damaged.to_string())),
        }
    }

    /// `paths` are or were designated: the object of one may turn out damaged.
    pub fn learn(&self, paths: impl IntoIterator<Item = String>) {
        self.paths.lock().unwrap().extend(paths);
    }

    async fn read(&self, hash: &str) -> Result<Option<Found>, StoreError> {
        let path = layout::designation(hash);
        let tag = |meta: object_store::ObjectMeta| {
            DesignationTag(UpdateVersion {
                e_tag: meta.e_tag,
                version: meta.version,
            })
        };
        // Torn bodies are re-read (`replicix_objcas::control`): one that still
        // does not parse is damaged.
        let read = replicix_objcas::control::get_json(self.store.as_ref(), &path).await;
        match read {
            Ok(None) => return Ok(None),
            Ok(Some((d, meta))) => return Ok(Some(Found::Whole(d, tag(meta)))),
            Err(replicix_objcas::Error::Json(_)) => {}
            Err(e) => return Err(e.into()),
        }
        let object = self.store.get(&path).await?;
        let tag = tag(object.meta.clone());
        let body = object.bytes().await?;
        Ok(Some(match serde_json::from_slice(&body) {
            Ok(d) => Found::Whole(d, tag),
            Err(e) => {
                let damaged = Damaged::new(hash, &body, e.to_string(), &self.paths.lock().unwrap());
                Found::Damaged(damaged, body, tag)
            }
        }))
    }

    /// Every designation object, including released ones (callers filter
    /// as needed — the overlap check must see released claims too, so it
    /// can tell "truly free" from "was here, now released"), and the damaged
    /// ones apart. An error if any of them can't be read.
    pub async fn list_all(&self) -> Result<Listing, StoreError> {
        let metas = self
            .store
            .list(Some(&layout::designations_prefix()))
            .try_collect::<Vec<_>>()
            .await?;
        let mut out = Listing::default();
        for m in metas {
            let stem = m.location.filename().and_then(|f| f.strip_suffix(".json"));
            let Some(hash) = stem.filter(|h| is_path_hash(h)) else {
                tracing::warn!(key = %m.location, "ignoring an object that no path's designation has the key of");
                continue;
            };
            // One that can't be read may be a live claim: the answer is then
            // no list, never one without it.
            let unread = |why: String| {
                StoreError::Registry(format!("the designation at {} {why}", m.location))
            };
            let found = self
                .read(hash)
                .await
                .map_err(|e| unread(format!("cannot be read: {e}")))?
                .ok_or_else(|| unread("is listed, but not found".into()))?;
            let d = match found {
                Found::Whole(d, _) => d,
                Found::Damaged(damaged, ..) => {
                    out.damaged.push(damaged);
                    continue;
                }
            };
            // A claim is only reachable — and releasable — at the key
            // its path hashes to (`get`/`release`). One stored anywhere
            // else with a live `path` would count against every overlap
            // check forever with no way to `online` it: not a claim.
            if path_hash(&d.path) != hash {
                // (What is written over a damaged one is no mistake.)
                if !d.released {
                    tracing::warn!(
                        key = %m.location,
                        path = %d.path,
                        "ignoring a designation stored at a key that is not its path's"
                    );
                }
                continue;
            }
            out.designations.push(d);
        }
        self.learn(out.designations.iter().map(|d| d.path.clone()));
        Ok(out)
    }

    /// Currently-active designations whose path overlaps `path` (either
    /// direction), excluding a released claim at exactly `path` itself
    /// (that one is what `create` is about to supersede). An error if a damaged
    /// one may be another.
    pub async fn overlapping(&self, path: &str) -> Result<Vec<Designation>, StoreError> {
        let listing = self.list_all().await?;
        if let Some(damaged) = listing.damaged.iter().find(|d| d.may_overlap(path)) {
            return Err(StoreError::Registry(damaged.to_string()));
        }
        Ok(listing
            .designations
            .into_iter()
            .filter(|d| !d.released && d.overlaps(path))
            .collect())
    }

    /// Create a fresh designation, refusing on overlap with any live
    /// claim. Closes the TOCTOU window documented in the module doc: if
    /// an overlapping designation with an older timestamp is visible
    /// right after our own CAS-create landed, we lost the race and
    /// self-delete.
    ///
    /// If a released designation already sits at exactly this path (a
    /// previous `online <path>` kept the object rather than deleting
    /// it — see the module doc), this CAS-swaps over it instead of a
    /// bare create, since the object already exists.
    pub async fn create(&self, d: &Designation) -> Result<(), StoreError> {
        let overlap = self.overlapping(&d.path).await?;
        if !overlap.is_empty() {
            return Err(StoreError::Conflict(format!(
                "path {:?} overlaps existing designation(s): {}",
                d.path,
                overlap
                    .iter()
                    .map(|o| o.path.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            )));
        }
        let existing = self.get(&d.path).await?;
        let tag = match existing {
            Some((prev, prev_tag)) => {
                debug_assert!(prev.released, "overlapping() must have caught a live claim");
                self.swap(d, &prev_tag).await?
            }
            None => self.put(d, PutMode::Create).await?,
        };
        // Re-check: a concurrent creator may have landed an overlapping
        // designation between our list and our create.
        let after = match self.overlapping(&d.path).await {
            Ok(after) => after,
            // (Whether it overlaps is unknown: it is taken back.)
            Err(e) => {
                return Err(match self.delete_at(d, &tag).await {
                    Ok(()) => e,
                    Err(undo) => StoreError::Registry(format!(
                        "{:?} is designated, but it is not known whether it overlaps another \
                         designation ({e}), and it could not be taken back ({undo}): release it \
                         with `constellation online`",
                        d.path
                    )),
                })
            }
        };
        if let Some(older) = after
            .iter()
            .find(|o| o.path != d.path && o.created_unix_ms < d.created_unix_ms)
        {
            self.delete_at(d, &tag).await.ok();
            return Err(StoreError::Conflict(format!(
                "lost the race to an older overlapping designation at {:?}",
                older.path
            )));
        }
        Ok(())
    }

    /// Release (`online <path>`): mark the designation released via CAS.
    pub async fn release(&self, d: &Designation, tag: &DesignationTag) -> Result<(), StoreError> {
        self.swap(&d.released(), tag).await.map(|_| ())
    }

    async fn delete_at(&self, d: &Designation, tag: &DesignationTag) -> Result<(), StoreError> {
        self.swap(&d.released(), tag).await.map(|_| ())
    }

    async fn swap(
        &self,
        d: &Designation,
        tag: &DesignationTag,
    ) -> Result<DesignationTag, StoreError> {
        self.put(d, self.over(tag)).await
    }

    /// A write over exactly the version read.
    fn over(&self, tag: &DesignationTag) -> PutMode {
        match self.mode {
            DesignationMode::Cas => PutMode::Update(tag.0.clone()),
            DesignationMode::SingleWriter => PutMode::Overwrite,
        }
    }

    /// One conditional write under plan 30 §M4's error-code rules
    /// (`replicix_objcas::cas`, and `replicix_objcas::lease::LeaseStore::put` for the same
    /// reasoning): 409 retries the attempt; 412 or a 404 on `If-Match` is
    /// [`StoreError::CasConflict`] unless the object is this designation
    /// byte for byte (path, designee and a millisecond creation time make
    /// the body unique to this attempt).
    async fn put(&self, d: &Designation, mode: PutMode) -> Result<DesignationTag, StoreError> {
        self.put_at(&path_hash(&d.path), d, mode).await
    }

    /// What is left of the damaged designation at `hash`.
    pub async fn inspect(&self, hash: &str) -> Result<(Damaged, bytes::Bytes), StoreError> {
        self.damaged(hash).await.map(|(d, body, _)| (d, body))
    }

    /// Keep a copy of the damaged designation at `hash` under `quarantine/`, and
    /// write a released one of no path over exactly the version copied, so that
    /// one restored meanwhile stays. Returns what it was, and the copy's key.
    pub async fn set_aside(
        &self,
        hash: &str,
    ) -> Result<(Damaged, object_store::path::Path), StoreError> {
        let (damaged, body, tag) = self.damaged(hash).await?;
        // (Named after its bytes: no copy replaces another.)
        let digest = blake3::hash(&body).to_hex();
        let copy = object_store::path::Path::from(format!(
            "quarantine/{}.{}",
            layout::designation(hash),
            &digest[..16]
        ));
        let store = self.store.as_ref();
        replicix_objcas::cas::create_content_addressed(store, &copy, body.clone()).await?;
        // The damaged one is written over only once its copy is there for sure.
        if store.get(&copy).await?.bytes().await? != body {
            return Err(StoreError::Registry(format!(
                "the copy at {copy} is not what was written: designations/{hash}.json was not \
                 changed"
            )));
        }
        let none = Designation::new("", 0, false).released();
        let mode = self.over(&tag);
        self.put_at(hash, &none, mode).await?;
        Ok((damaged, copy))
    }

    async fn damaged(
        &self,
        hash: &str,
    ) -> Result<(Damaged, bytes::Bytes, DesignationTag), StoreError> {
        let not = |what: &str| {
            StoreError::Registry(format!(
                "the designation at designations/{hash}.json {what}"
            ))
        };
        if !is_path_hash(hash) {
            return Err(StoreError::Registry(format!(
                "{hash:?} is not the name of a designation: 32 hexadecimal digits, as in \
                 designations/<name>.json"
            )));
        }
        match self.read(hash).await? {
            None => Err(not("does not exist")),
            Some(Found::Whole(..)) => Err(not(
                "is not damaged: nothing was changed (`constellation online` ends a designation)",
            )),
            Some(Found::Damaged(damaged, body, tag)) => {
                // An answer cut short on its way is no damaged object.
                let size = self.store.head(&layout::designation(hash)).await?.size;
                if size != body.len() as u64 {
                    return Err(not(&format!(
                        "has {size} bytes, and {} were read: nothing was changed, try again",
                        body.len()
                    )));
                }
                Ok((damaged, body, tag))
            }
        }
    }

    async fn put_at(
        &self,
        hash: &str,
        d: &Designation,
        mode: PutMode,
    ) -> Result<DesignationTag, StoreError> {
        let body = serde_json::to_vec(d)?;
        match replicix_objcas::cas::put_conditional(
            self.store.as_ref(),
            &layout::designation(hash),
            body.into(),
            mode,
            replicix_objcas::cas::Verify::Body,
        )
        .await?
        {
            replicix_objcas::cas::CasPut::Won(version) => Ok(DesignationTag(version)),
            replicix_objcas::cas::CasPut::Lost | replicix_objcas::cas::CasPut::Missing => {
                Err(StoreError::CasConflict)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::faulty::{Calls, Fault, FaultyStore, OpKind};
    use object_store::memory::InMemory;

    fn ds() -> DesignationStore {
        DesignationStore::new(Arc::new(InMemory::new()), DesignationMode::Cas)
    }

    /// A designation object stored at a key other than its own path's
    /// hash is not a claim: it could never be released, so it must not
    /// block `offline` on that path for good.
    #[tokio::test]
    async fn a_designation_at_the_wrong_key_does_not_count() {
        use object_store::ObjectStoreExt as _;
        let s = ds();
        let body = Designation::new("/x", 1, false);
        let payload = object_store::PutPayload::from(serde_json::to_vec(&body).unwrap());
        // At its own key it is a live claim (proves the body parses).
        s.store
            .put(&layout::designation(&path_hash("/x")), payload.clone())
            .await
            .unwrap();
        assert_eq!(s.overlapping("/x").await.unwrap().len(), 1);
        // The same body at a foreign key is ignored.
        s.store
            .put(&layout::designation(&"0".repeat(32)), payload)
            .await
            .unwrap();
        assert_eq!(s.list_all().await.unwrap().designations.len(), 1);
    }

    #[test]
    fn path_covers_is_component_aware() {
        assert!(path_covers("/site", "/site"));
        assert!(path_covers("/site", "/site/sub"));
        assert!(path_covers("/", "/site/sub"));
        assert!(
            !path_covers("/site", "/site2"),
            "must not match by prefix string"
        );
        assert!(!path_covers("/site/sub", "/site"));
    }

    /// A torn designation GET (see `crate::control`) is re-read, in the
    /// direct read and in the listing the overlap check relies on (a
    /// skipped live claim there would let an overlapping one be created).
    #[tokio::test]
    async fn torn_designation_reads_are_re_read() {
        let faulty = FaultyStore::new();
        let s = DesignationStore::new(faulty.clone(), DesignationMode::Cas);
        s.create(&Designation::new("/site", 1, false))
            .await
            .unwrap();
        faulty.script(
            OpKind::Get,
            "designations",
            Calls::Nth(1),
            Fault::Truncated(25),
        );
        assert_eq!(s.get("/site").await.unwrap().unwrap().0.designee, 1);
        faulty.clear();
        faulty.script(
            OpKind::Get,
            "designations",
            Calls::Nth(1),
            Fault::Truncated(25),
        );
        assert!(
            s.create(&Designation::new("/site/sub", 2, false))
                .await
                .is_err(),
            "a torn read hid the live overlapping claim"
        );
    }

    /// A designation that can't be read is not taken for none: nothing is
    /// listed without it, and nothing is designated beside it. Fails before:
    /// it was left out, and a path under it was designated to another node.
    #[tokio::test]
    async fn an_unreadable_designation_hides_no_claim() {
        let faulty = FaultyStore::new();
        let s = DesignationStore::new(faulty.clone(), DesignationMode::Cas);
        s.create(&Designation::new("/site", 1, false))
            .await
            .unwrap();
        for fault in [Fault::Status(503), Fault::Status(404), Fault::Truncated(25)] {
            faulty.clear();
            faulty.script(OpKind::Get, "designations", Calls::Every, fault);
            match s.list_all().await {
                Ok(listing) => assert_eq!(listing.damaged.len(), 1, "{fault:?}"),
                Err(e) => {
                    let said = match fault {
                        Fault::Status(404) => "is listed, but not found",
                        _ => "cannot be read",
                    };
                    assert!(e.to_string().contains(said), "{e}");
                }
            }
            let sub = Designation::new("/site/sub", 2, false);
            assert!(s.create(&sub).await.is_err(), "{fault:?}");
        }
        faulty.clear();
        assert_eq!(s.list_all().await.unwrap().designations.len(), 1);
        s.create(&Designation::new("/else", 2, false))
            .await
            .unwrap();
    }

    /// The check after the create can't read the others: the new claim is taken
    /// back, or the error says that it stands.
    #[tokio::test]
    async fn a_claim_that_could_not_be_checked_is_taken_back() {
        for undone in [true, false] {
            let faulty = FaultyStore::new();
            let s = DesignationStore::new(faulty.clone(), DesignationMode::Cas);
            s.create(&Designation::new("/a", 1, false)).await.unwrap();
            // (Reads of /a: before the create, then after it.)
            let a = layout::designation(&path_hash("/a"));
            faulty.clear();
            faulty.script(OpKind::Get, a.as_ref(), Calls::From(2), Fault::Status(503));
            if !undone {
                faulty.script(OpKind::Put, "designations", Calls::Nth(2), Fault::Timeout);
            }
            let e = s.create(&Designation::new("/b", 2, false)).await;
            let e = e.unwrap_err().to_string();
            assert_eq!(e.contains("constellation online"), !undone, "{e}");
            faulty.clear();
            let (b, _) = s.get("/b").await.unwrap().unwrap();
            assert_eq!(b.released, undone);
        }
    }

    async fn put_body(s: &DesignationStore, path: &str, body: &str) -> String {
        let hash = path_hash(path);
        let key = layout::designation(&hash);
        s.store.put(&key, body.to_string().into()).await.unwrap();
        hash
    }

    /// A damaged object stands in the way of what it may concern, and of
    /// nothing else. Fails before: nothing could be designated anywhere.
    #[tokio::test]
    async fn a_damaged_designation_blocks_only_what_it_may_overlap() {
        let s = ds();
        // (`released` is gone from it: whole JSON, and no designation.)
        let hash = put_body(&s, "/a", r#"{"v":1,"path":"/a","designee":7}"#).await;
        let new = |path: &str| Designation::new(path, 2, false);
        s.create(&new("/b")).await.unwrap();
        for path in ["/a", "/a/sub", "/"] {
            let said = s.create(&new(path)).await.unwrap_err().to_string();
            let command = format!("repair designation <target> {hash}`");
            assert!(said.contains(&command), "{path}: {said}");
            assert!(
                said.contains(r#"the one of "/a", made by node 7"#),
                "{said}"
            );
        }
        assert!(s.get("/a").await.is_err());
        assert_eq!(s.get("/b").await.unwrap().unwrap().0.designee, 2);

        // Nothing left in it: its path is known if it was seen before.
        let whole = path_hash("/b");
        put_body(&s, "/b", r#"{"v":1,"pa"#).await;
        s.create(&new("/c")).await.unwrap();
        let fresh = DesignationStore::new(s.store.clone(), DesignationMode::Cas);
        let said = fresh.create(&new("/d")).await.unwrap_err().to_string();
        assert!(
            said.contains(&whole) && said.contains("cannot be told"),
            "{said}"
        );
        // A body with another path than its key's says nothing of its maker.
        put_body(&s, "/b", r#"{"v":1,"path":"/a","designee":7}"#).await;
        let listing = fresh.list_all().await.unwrap();
        let b = listing.damaged.iter().find(|d| d.hash == whole).unwrap();
        assert_eq!((&b.path, b.designee), (&None, None));
        assert!(b.may_be_of(7) && b.may_be_of(8));
    }

    /// Set aside: the bytes are kept, the path is free, and an object that is
    /// whole (restored meanwhile) is left alone.
    #[tokio::test]
    async fn a_damaged_designation_is_set_aside_with_a_copy() {
        let faulty = FaultyStore::new();
        let s = DesignationStore::new(faulty.clone(), DesignationMode::Cas);
        let torn = r#"{"v":1,"path":"/a","des"#;
        let hash = put_body(&s, "/a", torn).await;
        assert_eq!(s.inspect(&hash).await.unwrap().1, torn.as_bytes());
        assert_eq!(s.list_all().await.unwrap().damaged.len(), 1);

        // Restored between the copy and the write over it.
        let restored = Designation::new("/a", 7, false);
        let body = serde_json::to_vec(&restored).unwrap();
        faulty.clear();
        let key = layout::designation(&hash);
        faulty.land_before(OpKind::Put, key.clone(), body.into());
        assert!(s.set_aside(&hash).await.is_err());
        assert_eq!(s.get("/a").await.unwrap().unwrap().0, restored);
        let said = s.set_aside(&hash).await.unwrap_err().to_string();
        assert!(said.contains("not damaged"), "{said}");

        put_body(&s, "/a", torn).await;
        let (_, copy) = s.set_aside(&hash).await.unwrap();
        assert!(
            copy.as_ref().starts_with("quarantine/designations/"),
            "{copy}"
        );
        let kept = s.store.get(&copy).await.unwrap().bytes().await.unwrap();
        assert_eq!(kept, torn.as_bytes());
        let listing = s.list_all().await.unwrap();
        assert!(listing.damaged.is_empty() && listing.designations.is_empty());
        s.create(&Designation::new("/a", 2, false)).await.unwrap();
        assert_eq!(s.list_all().await.unwrap().designations.len(), 1);
        // No copy, one that reads back wrong, or a body cut short: the
        // object stays as it is.
        let whole = r#"{"v":1,"path":"/b","designee":7}"#;
        let hash = put_body(&s, "/b", whole).await;
        let key = layout::designation(&hash);
        for (op, at, fault) in [
            (OpKind::Put, "quarantine/", Fault::Status(409)),
            (OpKind::Get, "quarantine/", Fault::Truncated(5)),
            (OpKind::Get, "quarantine/", Fault::Timeout),
            (OpKind::Get, key.as_ref(), Fault::Truncated(5)),
        ] {
            faulty.script(op, at, Calls::Every, fault);
            let said = s.set_aside(&hash).await;
            faulty.clear();
            assert!(said.is_err(), "{at} {fault:?}: {said:?}");
            let left = s.store.get(&key).await.unwrap().bytes().await.unwrap();
            assert_eq!(left, whole.as_bytes(), "{at} {fault:?}");
        }
        s.set_aside(&hash).await.unwrap();
        for name in ["", "../meta", &"g".repeat(32)] {
            assert!(s.set_aside(name).await.is_err());
        }
    }

    #[tokio::test]
    async fn create_get_release_roundtrip() {
        let s = ds();
        assert!(s.get("/site").await.unwrap().is_none());
        let d = Designation::new("/site", 1, false);
        s.create(&d).await.unwrap();
        let (got, tag) = s.get("/site").await.unwrap().unwrap();
        assert_eq!((got.designee, got.released), (1, false));

        s.release(&got, &tag).await.unwrap();
        let (released, _) = s.get("/site").await.unwrap().unwrap();
        assert!(released.released);
        // A released designation no longer blocks a fresh one at the
        // same or an overlapping path.
        s.create(&Designation::new("/site", 2, false))
            .await
            .unwrap();
        assert_eq!(s.get("/site").await.unwrap().unwrap().0.designee, 2);
    }

    /// Overlap in either direction (parent-designated-then-child, and
    /// child-designated-then-parent) must be refused.
    #[tokio::test]
    async fn overlapping_designations_are_refused() {
        let s = ds();
        s.create(&Designation::new("/site", 1, false))
            .await
            .unwrap();
        assert!(matches!(
            s.create(&Designation::new("/site/sub", 2, false)).await,
            Err(StoreError::Conflict(_))
        ));
        assert!(matches!(
            s.create(&Designation::new("/", 2, false)).await,
            Err(StoreError::Conflict(_))
        ));
        // A sibling path is unaffected.
        s.create(&Designation::new("/other", 2, false))
            .await
            .unwrap();
    }

    /// Two nodes race to designate overlapping paths. Both list-checks
    /// pass (neither has landed yet) and both CAS-creates succeed
    /// (distinct object keys — different path hashes), so the TOCTOU
    /// re-list-and-self-delete step must leave exactly the older one
    /// standing.
    #[tokio::test]
    async fn concurrent_overlapping_creates_leave_only_the_older() {
        let store = Arc::new(InMemory::new());
        let s = DesignationStore::new(store, DesignationMode::Cas);
        let mut older = Designation::new("/site", 1, false);
        let mut younger = Designation::new("/site/sub", 2, false);
        older.created_unix_ms = 100;
        younger.created_unix_ms = 200;

        // Simulate both passing the pre-check by creating directly
        // (bypassing the higher-level overlap check) and then invoking
        // the same re-check logic `create` uses.
        s.put(&older, PutMode::Create).await.unwrap();
        let tag = s.put(&younger, PutMode::Create).await.unwrap();

        let after = s.overlapping(&younger.path).await.unwrap();
        assert!(after.iter().any(|o| o.path == "/site"));
        s.delete_at(&younger, &tag).await.unwrap();

        let (site, _) = s.get("/site").await.unwrap().unwrap();
        assert!(!site.released, "the older designation must survive");
        let (sub, _) = s.get("/site/sub").await.unwrap().unwrap();
        assert!(sub.released, "the younger loser must be released");
    }

    #[tokio::test]
    async fn read_only_designation_flag_persists() {
        let s = ds();
        s.create(&Designation::new("/site", 1, true)).await.unwrap();
        let (d, _) = s.get("/site").await.unwrap().unwrap();
        assert!(d.read_only);
    }

    // ---- plan 30 §M4 item 1: error codes at the designation CAS ----

    /// 409 on the create is retried as the same attempt; a create that
    /// landed behind a 412 is ours.
    #[tokio::test]
    async fn create_survives_a_409_and_a_landed_412() {
        let store = FaultyStore::new();
        store.script(
            OpKind::Put,
            "designations/",
            Calls::Nth(1),
            Fault::Status(409),
        );
        store.script(
            OpKind::Put,
            "designations/",
            Calls::Nth(2),
            Fault::AppliedThen(412),
        );
        let s = DesignationStore::new(store.clone(), DesignationMode::Cas);
        s.create(&Designation::new("/site", 1, false))
            .await
            .unwrap();
        let (d, _) = s.get("/site").await.unwrap().unwrap();
        assert_eq!((d.designee, d.released), (1, false));
    }

    /// A release whose tag went stale (412) or whose object vanished (404)
    /// is a conflict, never silently "done".
    #[tokio::test]
    async fn release_conflicts_on_412_and_404() {
        let store = FaultyStore::new();
        let s = DesignationStore::new(store.clone(), DesignationMode::Cas);
        let d = Designation::new("/site", 1, false);
        s.create(&d).await.unwrap();
        let (cur, tag) = s.get("/site").await.unwrap().unwrap();
        store.script(
            OpKind::Put,
            "designations/",
            Calls::Nth(1),
            Fault::Status(412),
        );
        assert!(matches!(
            s.release(&cur, &tag).await,
            Err(StoreError::CasConflict)
        ));
        store.clear();
        store.script(
            OpKind::Put,
            "designations/",
            Calls::Nth(1),
            Fault::Status(404),
        );
        assert!(matches!(
            s.release(&cur, &tag).await,
            Err(StoreError::CasConflict)
        ));
        // Neither attempt took effect.
        assert!(!s.get("/site").await.unwrap().unwrap().0.released);
        // A 500 is the store's error.
        store.clear();
        store.script(
            OpKind::Put,
            "designations/",
            Calls::Nth(1),
            Fault::Status(500),
        );
        assert!(matches!(
            s.release(&cur, &tag).await,
            Err(StoreError::ObjectStore(_))
        ));
    }
}
