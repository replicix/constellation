//! `export` in its two senses, and `import`.
//!
//! - [`Manager::export`] is the CLI's `constellation export NAME` (plan 21
//!   step 6), `zpool export`: the only way to un-register a name — leave
//!   the cluster, delete the state dir, drop the row. It is not a control
//!   method: the daemon that would answer it is the one being torn down.
//! - [`Manager::export_document`] / [`Manager::import`] are `fs.export` /
//!   `fs.import` (plan 31 §9.2): a name's registry row as a self-contained
//!   TOML document, and registering one from it on another host. Reading
//!   it changes nothing.

use super::{failed, Manager, Retext};
use crate::registry::{self, FsEntry, FsOverrides};
use constellation_control::proto::ControlError;
use constellation_meta::{inspect_store, InspectError, Meta};
use constellation_types::Code;
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// How [`Manager::export`] reaches the daemon serving a state dir: the
/// CLI's control client (`constellation_control::Client` over the socket
/// recorded in the state dir), a fake in tests.
pub trait Daemons: Send + Sync {
    /// Whether the daemon of `state_dir` is alive *and answering*
    /// (bounded: a wedged one that keeps its listener is not).
    fn answers<'a>(&'a self, state_dir: &'a Path) -> BoxFuture<'a, bool>;

    /// `node.leave{node_id: None, force}` on the daemon of `state_dir`:
    /// `Ok(Ok(detail))` it left, `Ok(Err(refusal))` it refused, `Err` it
    /// could not be reached.
    fn leave<'a>(
        &'a self,
        state_dir: &'a Path,
        force: bool,
    ) -> BoxFuture<'a, Result<Result<String, ControlError>, ControlError>>;

    /// Whether the daemon of `state_dir` still has its socket (it removes
    /// it only at the very end of a clean shutdown).
    fn socket_exists(&self, state_dir: &Path) -> bool;
}

/// What [`Manager::export`] did on the way, for its caller to report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExportNote {
    /// The daemon left the cluster (its answer).
    Left(String),
    /// The daemon refused to leave; `--force` continues.
    LeaveRefused(String),
    /// The daemon was unreachable; its node was retired from the store.
    Retired(u64),
    /// `--force` deletes this, which is not in the bucket.
    Discarded(String),
}

/// A self-contained registry document (`fs.export` → `fs.import`).
#[derive(Debug, Serialize, Deserialize)]
pub struct RegistryDocument {
    pub name: String,
    #[serde(flatten)]
    pub entry: FsEntry,
}

/// How long `export` waits for a daemon that left to close its socket.
const EXIT_WAIT: Duration = Duration::from_secs(30);

impl Manager {
    /// `constellation export NAME` (module docs). Under the registry's lock
    /// throughout, so nothing re-registers the name half way. The state dir
    /// is deleted only when its store was read and holds nothing that is not
    /// in the bucket ([`inspect_store`]), or there is no store; else nothing
    /// is removed and the export can be run again:
    ///
    /// 1. no `node_id` claimed, or the node left already: skip to 4;
    /// 2. the daemon answers: `node.leave` — drains the journal, releases
    ///    leases, tombstones the node, detaches every view — then wait for
    ///    it to close (a refusal is reported, and passed over by `force`);
    /// 3. the daemon is unreachable: refuse while `daemon.lock` is held (a
    ///    daemon starting up or wedged, not gone) or the store holds
    ///    unshipped changes (before the node is retired, so that it can
    ///    still ship them), else retire the node against the store;
    /// 4. delete the state dir — never one holding another name's state
    ///    or cache dir, the registry, or the host's data, config or runtime
    ///    dir (or when one of those cannot be located), refused before
    ///    step 2 — and the row.
    ///
    /// `force` passes over all of it but a store that is faulted or an older
    /// version's, which is never removed, and reports what it throws away.
    pub async fn export(
        &self,
        name: &str,
        force: bool,
        daemons: &dyn Daemons,
        notes: &mut (dyn FnMut(ExportNote) + Send),
    ) -> Result<(), ControlError> {
        let mut reg = self.registry_locked()?;
        let entry = reg.entry(name).cloned().ok_or_else(|| {
            ControlError::not_found(format!("{name:?} is not a registered filesystem"))
        })?;
        let dirs = &self.host.dirs;
        let host_dirs = [
            ("the data dir", dirs.data_dir()),
            ("the config dir", dirs.config_dir()),
            ("the runtime dir", dirs.runtime_dir()),
        ];
        reg.check_deletable(name, &host_dirs)
            .map_err(|e| ControlError::denied(format!("{e:#}")))?;
        let dir = entry.state_dir.clone();
        let db_path = dir.join("meta.db");
        // A running daemon holds `fjall`'s single-process lock on
        // `meta.db`, so ask it first: if it answers at all it has claimed a
        // node id, and opening the store here would fail `Locked` and skip
        // the leave below.
        let alive = daemons.answers(&dir).await;
        // What the store holds, read while no daemon has it: nothing is
        // removed, and no node retired, on a store that was not read.
        let before = (!alive).then(|| inspect_store(&db_path));
        let mut lost = None;
        let mut claimed = alive;
        match &before {
            None => {}
            Some(Ok(store)) => {
                let claimed_and_here = store
                    .as_ref()
                    .is_some_and(|s| s.node_id.is_some() && !s.left);
                claimed = claimed_and_here;
                lost = store.as_ref().and_then(|s| s.would_lose());
                if !claimed && !force {
                    if registry::daemon_lock_held(&dir) {
                        return Err(starting(name));
                    }
                    if let Some(lost) = &lost {
                        let left = store.as_ref().is_some_and(|s| s.left);
                        return Err(holds_unshipped(name, &dir, lost, left));
                    }
                }
            }
            Some(Err(e)) => {
                if e.keeps_directory() || !force {
                    if !e.keeps_directory() && registry::daemon_lock_held(&dir) {
                        return Err(starting(name));
                    }
                    return Err(unread(name, &dir, e));
                }
                lost = Some(format!(
                    "a store that could not be read ({e}); its node, if it claimed one, stays \
                     in the registry (`constellation leave --node-id`)"
                ));
            }
        }
        // Whether the daemon shipped everything and left.
        let mut left = false;
        if claimed {
            match daemons.leave(&dir, force).await {
                Ok(Ok(detail)) => {
                    left = true;
                    notes(ExportNote::Left(detail));
                }
                Ok(Err(refusal)) => {
                    if !force {
                        return Err(ControlError::failed(format!(
                            "leave failed: {}",
                            refusal.message
                        )));
                    }
                    notes(ExportNote::LeaveRefused(refusal.message));
                }
                Err(_) => {
                    if !force {
                        if registry::daemon_lock_held(&dir) {
                            return Err(starting(name));
                        }
                        // Before the node is retired: a retired node can no
                        // longer ship.
                        if let Some(lost) = &lost {
                            return Err(holds_unshipped(name, &dir, lost, false));
                        }
                    }
                    let node_id = self.retire(&entry, &db_path).await?;
                    notes(ExportNote::Retired(node_id));
                }
            }
        }
        if !force {
            // Once more, after the daemon: it may still be on its way out.
            let deadline = Instant::now() + EXIT_WAIT;
            while left
                && (daemons.socket_exists(&dir) || registry::daemon_lock_held(&dir))
                && Instant::now() < deadline
            {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            match inspect_store(&db_path) {
                Ok(store) => {
                    if let Some((lost, left)) = store.and_then(|s| Some((s.would_lose()?, s.left)))
                    {
                        return Err(holds_unshipped(name, &dir, &lost, left));
                    }
                }
                Err(e) => return Err(unread(name, &dir, &e)),
            }
        } else {
            // What --force throws away, as far as it can be told.
            if claimed && !left {
                match inspect_store(&db_path) {
                    Ok(store) => {
                        if let Some(now) = store.and_then(|s| s.would_lose()) {
                            lost = Some(now);
                        }
                    }
                    Err(e) => lost = Some(format!("a store that could not be read ({e})")),
                }
            }
            if let Some(lost) = lost.filter(|_| !left) {
                notes(ExportNote::Discarded(lost));
            }
        }
        match std::fs::remove_dir_all(&dir) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(failed(format!("removing {}: {e}", dir.display()))),
        }
        reg.remove(name).map_err(failed)
    }

    /// Retire the node a dead daemon claimed in `db_path`, with the admin
    /// path run directly against the store.
    async fn retire(&self, entry: &FsEntry, db_path: &Path) -> Result<u64, ControlError> {
        let meta = Arc::new(Meta::open(db_path).map_err(failed)?);
        let node_id: u64 = meta
            .kv_get("node_id")
            .map_err(failed)?
            .ok_or_else(|| ControlError::failed("no node_id on record"))?
            .parse()
            .map_err(failed)?;
        let (store, _) = self.open(&entry.s3, None).await?;
        let designations = crate::designation::DesignationManager::new(
            constellation_store_s3::designation::DesignationStore::new(
                store.inner().clone(),
                constellation_store_s3::designation::DesignationMode::Cas,
            ),
            meta.clone(),
            constellation_net::Peers::disabled(),
            node_id,
        );
        // `self_id` only guards "you can't admin-leave yourself via the
        // admin form"; nothing here is a mounted node, so `0` — never a
        // claimed node id — just needs to differ from `node_id`.
        crate::leave::admin_leave(store.inner().clone(), &designations, 0, node_id, true)
            .await
            .map_err(|e| failed(format!("admin-retiring the dead daemon's node: {e}")))?;
        Ok(node_id)
    }

    /// `fs.export`: `name`'s registry row as a TOML document.
    pub fn export_document(&self, name: &str) -> Result<String, ControlError> {
        let entry = self
            .entry(name)?
            .ok_or_else(|| ControlError::not_found(format!("{name:?} is not registered")))?;
        toml::to_string(&RegistryDocument {
            name: name.to_string(),
            entry,
        })
        .map_err(failed)
    }

    /// `fs.import`: register `document` (an [`Manager::export_document`])
    /// under `name` (else the document's). The state dir is this host's
    /// (the name's, or the default), never the document's. A name already
    /// registered at another URL is refused, in use or not: an import
    /// brings a name over, it does not repoint one.
    pub fn import(
        &self,
        document: &str,
        name: Option<String>,
    ) -> Result<(String, FsEntry), ControlError> {
        let doc: RegistryDocument = toml::from_str(document)
            .map_err(|e| ControlError::invalid(format!("the document: {e}")))?;
        let name = name.unwrap_or(doc.name);
        registry::validate_name(&name).map_err(|e| ControlError::invalid(format!("{e:#}")))?;
        let e = doc.entry;
        let mut registry = self.registry_locked()?;
        if let Some(existing) = registry.entry(&name) {
            if existing.s3 != e.s3 {
                return Err(ControlError::from(Code::Exists)
                    .with_details(serde_json::json!({ "name": name, "s3": existing.s3 })));
            }
        }
        let opt = |s: &str| (!s.is_empty()).then(|| s.to_string());
        let mut entry = registry
            .merge_and_save(
                &name,
                FsOverrides {
                    s3: Some(e.s3.clone()),
                    state_dir: None,
                    cache_size: opt(&e.cache_size),
                    cache_dir: opt(&e.cache_dir),
                    fsync_mode: opt(&e.fsync_mode),
                    write_mode: opt(&e.write_mode),
                    read_only_member: Some(e.read_only_member),
                    web_ui: Some(e.web_ui),
                    endpoint: opt(&e.endpoint),
                    mount: None,
                },
            )
            .map_err(failed)?;
        for m in e.mounts {
            entry = registry
                .merge_and_save(
                    &name,
                    FsOverrides {
                        mount: Some(m),
                        ..Default::default()
                    },
                )
                .map_err(failed)?;
        }
        Ok((name, entry))
    }
}

fn starting(name: &str) -> ControlError {
    ControlError::from(Code::Busy).retext(format!(
        "daemon.lock for {name:?} is held by a live process (starting up or wedged, not gone); \
         pass --force to retire it anyway"
    ))
}

fn holds_unshipped(name: &str, dir: &Path, what: &str, left: bool) -> ControlError {
    let way_out = if left {
        "That node can't be mounted again; --force deletes them for good".to_string()
    } else {
        format!(
            "Mount {name:?} so that they are shipped, then export again; --force deletes them \
             for good"
        )
    };
    ControlError::failed(format!(
        "nothing removed: {} holds changes that would be lost with it ({what}). {way_out}",
        dir.display()
    ))
}

fn unread(name: &str, dir: &Path, error: &InspectError) -> ControlError {
    let way_out = if error.keeps_directory() {
        "--force does not remove such a store either: do what the message says"
    } else {
        "Fix the cause (another process using it, permissions, the disk, a newer version's \
         store) and export again; --force deletes it unread, with whatever it holds"
    };
    ControlError::failed(format!(
        "nothing removed: cannot tell whether {} of {name:?} holds changes that are not in the \
         bucket: {error}. {way_out}",
        dir.display()
    ))
}
