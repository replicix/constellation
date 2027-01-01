//! Offline designation (DESIGN.md §5.2): the daemon-side manager tying
//! together the S3 `DesignationStore` and, since plan 30 §M11 phase 2b,
//! the delegation table.
//!
//! A designation *is* a delegation now (PROGRESS "Plan 30 M11 — phase
//! 1", "Designations as non-stealable delegations"): the root writes
//! `Delegate { dir, node: designee, gen, designated: true }` when it
//! sees the designation object (`SyncDesignations`, after every refresh
//! here), never recalls it by TTL or placement, refuses a cross-subtree
//! op touching it (`EXDEV`) and any write under it that reaches the root
//! (`EROFS`: only the designee sequences it), and writes the `DelegateNodeEnded`
//! when `online` releases the object. A non-designee writing under the
//! path forwards to the designee like any delegated write; the designee's
//! own writes run on its fast path under a grant that never expires
//! (DESIGN.md §5.2: the designee writes while isolated). The M3-era P2P
//! grant/renew/flush-ack machinery is gone.
//!
//! `--ro` designations stay a pinning/read guarantee and delegate
//! nothing.

use crate::backend::BackendInfo;
use anyhow::{bail, Context, Result};
use constellation_meta::Meta;
use constellation_net::Peers;
use constellation_store_s3::designation::{
    Damaged, Designation, DesignationMode, DesignationStore,
};
use constellation_store_s3::mount::Backend;
use object_store::ObjectStore;
use std::sync::{Arc, Mutex};

/// What the root's table is kept in step with: `(dir, designee)` of each write
/// designation, and the names (`path_hash`) of the damaged ones.
pub type DelegationEntries = (Vec<(u64, u64)>, Vec<String>);

/// Daemon-side manager tying together the S3 `DesignationStore` and the
/// delegation table.
pub struct DesignationManager {
    store: DesignationStore,
    meta: Arc<Meta>,
    node_id: u64,
    /// Refreshed on demand and by the periodic sync loop.
    view: Mutex<View>,
}

/// The designations as last read.
struct View {
    /// Every live (non-released) one; `None` before the first complete read.
    /// The one a damaged object was, as last read, included.
    live: Option<Vec<Designation>>,
    /// The objects that are no whole designation any more.
    damaged: Vec<Damaged>,
    /// Why the last read failed: `live` may be out of date.
    unread: Option<String>,
}

impl DesignationManager {
    pub fn new(store: DesignationStore, meta: Arc<Meta>, _peers: Peers, node_id: u64) -> Self {
        Self {
            store,
            meta,
            node_id,
            view: Mutex::new(View {
                live: None,
                damaged: Vec::new(),
                unread: Some("not read yet".into()),
            }),
        }
    }

    /// Re-read every live designation from S3 into the local cache. Cheap
    /// to call periodically (one LIST + N small GETs, all rare operator
    /// objects). A read that fails leaves the cached ones ([`Self::known`]).
    pub async fn refresh(&self) {
        // (What was delegated by one tells its path once it is damaged.)
        let table = self.meta.delegation_table();
        let designated = table.iter().filter(|d| d.designated());
        self.store
            .learn(designated.filter_map(|d| self.meta.path_of(d.dir).ok()));
        let read = self.store.list_all().await;
        let mut view = self.view.lock().unwrap();
        match read {
            Ok(all) => {
                let mut live = all.designations;
                live.retain(|d| !d.released);
                let known = view.live.take().unwrap_or_default();
                live.extend(known.into_iter().filter(|d| {
                    let path = Some(&d.path);
                    all.damaged.iter().any(|bad| bad.path.as_ref() == path)
                }));
                for bad in &all.damaged {
                    if !view.damaged.contains(bad) {
                        tracing::warn!("{bad}");
                    }
                }
                view.live = Some(live);
                view.damaged = all.damaged;
                view.unread = None;
            }
            Err(e) => {
                let why = e.to_string();
                if view.unread.as_ref() != Some(&why) {
                    tracing::warn!(error = %why, "cannot read the designations; keeping those known");
                }
                view.unread = Some(why);
            }
        }
    }

    /// Every active designation as last read, for the control API.
    pub fn snapshot(&self) -> Vec<Designation> {
        self.view.lock().unwrap().live.clone().unwrap_or_default()
    }

    /// What the last read says of each damaged designation.
    pub fn damaged(&self) -> Vec<String> {
        let view = self.view.lock().unwrap();
        view.damaged.iter().map(|d| d.to_string()).collect()
    }

    /// Every active designation of `node`, for whoever acts on there being none.
    /// An error if the last read failed, and if a damaged one may be `node`'s.
    pub fn held_by(&self, node: u64) -> Result<Vec<Designation>, String> {
        let view = self.view.lock().unwrap();
        let (None, Some(live)) = (&view.unread, &view.live) else {
            return Err(format!(
                "cannot read the designations ({}), and node {node} may hold one: run this again",
                view.unread.as_deref().unwrap_or("not read yet")
            ));
        };
        if let Some(bad) = view.damaged.iter().find(|bad| bad.may_be_of(node)) {
            return Err(format!("node {node} may hold a designation: {bad}"));
        }
        Ok(live
            .iter()
            .filter(|d| d.designee == node)
            .cloned()
            .collect())
    }

    /// Plan 30 §M11 phase 2b: the write designations as `(dir, designee)`
    /// for the root's table (`--ro` ones delegate nothing; a path that
    /// does not resolve yet is skipped until it does), and the names
    /// (`path_hash`) of the damaged ones as of the same read. `None` if they are
    /// not known: the root ends the delegation of one that is missing in both.
    pub fn delegation_entries(&self) -> Option<DelegationEntries> {
        let (live, damaged) = {
            let view = self.view.lock().unwrap();
            let damaged = view.damaged.iter().map(|d| d.hash.clone()).collect();
            (view.live.clone()?, damaged)
        };
        let mut entries = Vec::new();
        for d in live.iter().filter(|d| !d.read_only) {
            match self.meta.resolve_path(&d.path) {
                Ok(Some(ino)) => entries.push((ino, d.designee)),
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(path = %d.path, %error, "cannot look a designation's path up");
                    return None;
                }
            }
        }
        Some((entries, damaged))
    }

    /// Release every live designation of `node`, whichever node holds the
    /// claim (the operator's `leave --force` of a node that is gone: it never
    /// runs `online` itself). Returns how many were released.
    pub async fn release_of(&self, node: u64) -> Result<usize> {
        self.refresh().await;
        let live = self.held_by(node).map_err(|e| anyhow::anyhow!(e))?;
        let mut released = 0;
        for d in live {
            let Some((cur, tag)) = self
                .store
                .get(&d.path)
                .await
                .map_err(|e| anyhow::anyhow!("{e}"))?
            else {
                continue;
            };
            if cur.released || cur.designee != node {
                continue;
            }
            self.store
                .release(&cur, &tag)
                .await
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            released += 1;
        }
        self.refresh().await;
        Ok(released)
    }

    pub async fn offline(&self, path: &str, read_only: bool) -> Result<String> {
        let path = &canonical(path);
        self.meta
            .resolve_path(path)
            .with_context(|| format!("resolving {path}"))?
            .ok_or_else(|| anyhow::anyhow!("no such path: {path}"))?;
        let d = Designation::new(path, self.node_id, read_only);
        self.store
            .create(&d)
            .await
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        self.refresh().await;
        Ok(format!(
            "designated {path} (node {}{})",
            self.node_id,
            if read_only { ", read-only" } else { "" }
        ))
    }

    /// `constellation online <path>`: release a designation. Only the
    /// designee may release its own claim — DESIGN.md's "non-stealable"
    /// property extends to ending it, otherwise a network partition
    /// would let another node unilaterally strip the designee's
    /// authority out from under an in-flight write.
    pub async fn online(&self, path: &str) -> Result<String> {
        let path = &canonical(path);
        let (d, tag) = self
            .store
            .get(path)
            .await
            .map_err(|e| anyhow::anyhow!("{e}"))?
            .ok_or_else(|| anyhow::anyhow!("no designation at {path}"))?;
        if d.released {
            bail!("{path} is already online");
        }
        if d.designee != self.node_id {
            bail!(
                "{path} is designated to node {}, not this node ({}): \
                 only the designee can release it",
                d.designee,
                self.node_id
            );
        }
        self.store
            .release(&d, &tag)
            .await
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        self.refresh().await;
        let unread = self.view.lock().unwrap().unread.clone();
        Ok(match unread {
            None => format!("{path} back online"),
            Some(why) => format!(
                "released {path}. The designations cannot be read now ({why}): other nodes write \
                 there without this one only after the root has read them again"
            ),
        })
    }
}

/// The most of a damaged object that [`repair`] shows.
const SHOWN: usize = 4096;

/// `constellation repair designation`: what is left of the damaged designation
/// `designations/<name>.json`, and with `set_aside` the end of its claim. A node
/// that made it and is away keeps what it wrote: the root takes the path back
/// from it as after `online`.
pub async fn repair(
    store: Arc<dyn ObjectStore>,
    info: &BackendInfo,
    name: &str,
    set_aside: bool,
) -> Result<String> {
    let mode = match crate::mount_record::arbitration(info.kind) {
        Backend::Conditional => DesignationMode::Cas,
        Backend::LocalFile => DesignationMode::SingleWriter,
    };
    let designations = DesignationStore::new(store, mode);
    let of = |d: &Damaged| {
        let path = d.path.as_deref().unwrap_or("cannot be told");
        let node = d
            .designee
            .map_or("cannot be told".into(), |n| n.to_string());
        format!("path: {path}\nmade by node: {node}")
    };
    if set_aside {
        let (damaged, copy) = designations.set_aside(name).await?;
        return Ok(format!(
            "{}\nset aside; the copy is {copy}. The claim it held is over: {ENDS}",
            of(&damaged)
        ));
    }
    let (damaged, body) = designations.inspect(name).await?;
    let left = body[..body.len().min(SHOWN)].escape_ascii();
    Ok(format!(
        "{}\n{} bytes are left: {left}\nNothing was changed. Restore the object from an earlier \
         version or a backup if there is one. Otherwise run this again with --set-aside, which \
         keeps a copy and ends the claim it held: {ENDS}",
        of(&damaged),
        body.len()
    ))
}

/// What is lost with a claim that is set aside.
const ENDS: &str = "its node no longer has the path offline (nor, with --ro, the promise that it \
     stays readable there). The root takes the path back as after `constellation online`: until \
     that node has answered, other nodes cannot write there, and nothing it wrote is given up. If \
     it does not come back, change nothing, keep every node's data folder, don't restart \
     or unmount anything until you have saved the logs, and follow docs/how-to-guides/operations/stuck-changes.md. To have the path offline \
     again, run `constellation offline` on that node";

/// `path` as `Meta::path_of` gives it: the key of its designation is made of it.
fn canonical(path: &str) -> String {
    let names: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    format!("/{}", names.join("/"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::path::Path;
    use object_store::ObjectStoreExt;

    /// A designation can't be read. What is known stays for the root's table
    /// (one missing there ends the designee's delegation), a check for "none"
    /// is refused, and so is the release of a node's. Fails before: the view
    /// lost it without a word.
    #[tokio::test]
    async fn an_unreadable_designation_is_not_taken_for_a_released_one() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let meta = Arc::new(Meta::open_in_memory().unwrap());
        constellation_meta::MetaStore::mkdir(&*meta, 1, "site", 0o755, 0, 0).unwrap();
        let dir = meta.resolve_path("/site").unwrap().unwrap();
        let manager = || {
            let designations = DesignationStore::new(store.clone(), DesignationMode::Cas);
            DesignationManager::new(designations, meta.clone(), Peers::disabled(), 1)
        };
        let m = manager();
        assert!(m.held_by(1).is_err());
        assert_eq!(m.delegation_entries(), None);
        m.offline("/site/", false).await.unwrap();
        assert_eq!(m.delegation_entries(), Some((vec![(dir, 1)], vec![])));
        assert_eq!(m.held_by(1).unwrap().len(), 1);

        let hash = constellation_store_s3::designation::path_hash("/site");
        let key = Path::from(format!("designations/{hash}.json"));
        let body = store.get(&key).await.unwrap().bytes().await.unwrap();
        store.put(&key, body.slice(..20).into()).await.unwrap();
        m.refresh().await;
        assert_eq!(
            m.delegation_entries(),
            Some((vec![(dir, 1)], vec![hash.clone()]))
        );
        assert_eq!(m.snapshot().len(), 1);
        assert!(m.held_by(1).is_err());
        assert!(m.release_of(1).await.is_err());
        // A node that has just started knows which one it can't tell.
        let started = manager();
        started.refresh().await;
        assert_eq!(started.delegation_entries(), Some((vec![], vec![hash])));

        store.put(&key, body.into()).await.unwrap();
        m.refresh().await;
        assert_eq!(m.held_by(1).unwrap().len(), 1);
        assert_eq!(m.delegation_entries(), Some((vec![(dir, 1)], vec![])));
        // Its path can't be looked up: not one that is gone.
        constellation_meta::fail_reads_on_this_thread_for_tests("resolve_path", 0, 1);
        assert_eq!(m.delegation_entries(), None);
        assert_eq!(m.release_of(1).await.unwrap(), 1);
        assert_eq!(m.delegation_entries(), Some((vec![], vec![])));
    }

    /// One damaged object, with its path and maker still in it: another path
    /// goes online at once, and other nodes can be made to leave. Fails before:
    /// the other path stayed designated at the root, and no leave got through.
    #[tokio::test]
    async fn a_damaged_designation_concerns_no_other_path_or_node() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let meta = Arc::new(Meta::open_in_memory().unwrap());
        for name in ["a", "b"] {
            constellation_meta::MetaStore::mkdir(&*meta, 1, name, 0o755, 0, 0).unwrap();
        }
        let a = meta.resolve_path("/a").unwrap().unwrap();
        let designations = DesignationStore::new(store.clone(), DesignationMode::Cas);
        let m = DesignationManager::new(designations, meta, Peers::disabled(), 1);
        m.offline("/a", false).await.unwrap();
        m.offline("/b", false).await.unwrap();
        let hash = constellation_store_s3::designation::path_hash("/a");
        let key = Path::from(format!("designations/{hash}.json"));
        let body = r#"{"v":1,"path":"/a","designee":1}"#;
        store.put(&key, body.into()).await.unwrap();

        assert_eq!(m.online("/b").await.unwrap(), "/b back online");
        let damaged = m.damaged();
        assert_eq!(damaged.len(), 1);
        assert!(damaged[0].contains(&key.to_string()), "{damaged:?}");
        assert!(damaged[0].contains("\"/a\", made by node 1"), "{damaged:?}");
        assert_eq!(m.delegation_entries(), Some((vec![(a, 1)], vec![hash])));
        for force in [false, true] {
            crate::leave::prepare_admin_leave(&m, 2, force)
                .await
                .unwrap();
            let said = crate::leave::prepare_admin_leave(&m, 1, force).await;
            let said = said.unwrap_err().to_string();
            assert!(said.contains("repair designation <target>"), "{said}");
        }
        assert!(m.online("/a").await.is_err());
    }

    /// The command shows a damaged object without a change, then sets it aside,
    /// also in a local directory; the path is free after that.
    #[tokio::test]
    async fn the_repair_shows_and_then_sets_aside() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("file://{}", dir.path().display());
        let (local, local_info) = crate::backend::open_backend_described(&url).await.unwrap();
        let s3_like: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let s3_info = BackendInfo {
            kind: crate::backend::BackendKind::S3,
            ..local_info.clone()
        };
        for (store, info) in [(local, local_info), (s3_like, s3_info)] {
            let name = constellation_store_s3::designation::path_hash("/a");
            let key = Path::from(format!("designations/{name}.json"));
            let torn = r#"{"v":1,"path":"/a""#;
            store.put(&key, torn.into()).await.unwrap();
            let shown = repair(store.clone(), &info, &name, false).await.unwrap();
            assert!(shown.contains("Nothing was changed"), "{shown}");
            assert!(shown.contains(r#"\"path\":\"/a"#), "{shown}");
            let body = store.get(&key).await.unwrap().bytes().await.unwrap();
            assert_eq!(body, torn.as_bytes());
            let done = repair(store.clone(), &info, &name, true).await.unwrap();
            assert!(done.contains("quarantine/designations/"), "{done}");
            assert!(repair(store.clone(), &info, &name, true).await.is_err());
            let designations = DesignationStore::new(store, DesignationMode::SingleWriter);
            assert!(designations.overlapping("/a").await.unwrap().is_empty());
        }
    }

    /// The designations can't be read after a release: the root goes by the old
    /// ones for now, and the answer says so.
    #[tokio::test]
    async fn an_online_the_root_cannot_see_yet_says_so() {
        use constellation_store_s3::faulty::{Calls, Fault, FaultyStore, OpKind};
        let faulty = FaultyStore::new();
        let meta = Arc::new(Meta::open_in_memory().unwrap());
        constellation_meta::MetaStore::mkdir(&*meta, 1, "a", 0o755, 0, 0).unwrap();
        let designations = DesignationStore::new(faulty.clone(), DesignationMode::Cas);
        let m = DesignationManager::new(designations, meta, Peers::disabled(), 1);
        m.offline("/a", false).await.unwrap();
        faulty.clear();
        faulty.script(
            OpKind::Get,
            "designations",
            Calls::From(2),
            Fault::Status(503),
        );
        let said = m.online("/a").await.unwrap();
        assert!(!said.contains("back online"), "{said}");
    }
}
