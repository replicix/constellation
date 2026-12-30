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
use constellation_control::proto::types::UnshippedReport;
use constellation_control::proto::ControlError;
use constellation_meta::{inspect_store, name_losses, InspectError, Meta, StoreSummary};
use constellation_store_s3::ChunkStore;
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

    /// `node.unshipped` of the daemon of `state_dir`.
    fn unshipped<'a>(
        &'a self,
        state_dir: &'a Path,
    ) -> BoxFuture<'a, Result<UnshippedReport, ControlError>>;

    /// `node.leave{node_id: None, force}` on the daemon of `state_dir`:
    /// `Ok(Ok(detail))` it left, `Ok(Err(refusal))` it refused, `Err` it
    /// could not be reached.
    fn leave<'a>(
        &'a self,
        state_dir: &'a Path,
        force: bool,
    ) -> BoxFuture<'a, Result<Result<String, ControlError>, ControlError>>;

    /// `state_dir`'s `daemon.lock`, held until the guard drops; `None`: a process
    /// has it.
    fn lock(&self, state_dir: &Path) -> Result<Option<Box<dyn Send>>, ControlError>;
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
    /// `--force` is about to delete this: a line with the counts, then one for each
    /// change ([`name_losses`]). To be shown at once: the deletion follows.
    Discarded(String),
}

/// A self-contained registry document (`fs.export` → `fs.import`).
#[derive(Debug, Serialize, Deserialize)]
pub struct RegistryDocument {
    pub name: String,
    #[serde(flatten)]
    pub entry: FsEntry,
}

/// How long `export` waits for a node that is a little behind the log to read on. Other
/// commands that change the registry wait as long.
const CATCH_UP_WAIT: Duration = Duration::from_secs(10);

/// How long `export` waits for a daemon that left to exit.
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
    /// 3. the daemon is unreachable: refuse while the store holds
    ///    unshipped changes (before the node is retired, so that it can
    ///    still ship them), else retire the node against the store;
    /// 4. delete the state dir — never one holding another name's state
    ///    or cache dir, the registry, or the host's data, config or runtime
    ///    dir (or when one of those cannot be located), refused before
    ///    step 2 — and the row.
    ///
    /// From the moment no daemon answers, or the one that did has left, `daemon.lock` is
    /// held to the end: a daemon starts on the whole directory or on none of it. A
    /// process that has it (starting up, wedged) stops the export, forced or not.
    ///
    /// `force` passes over the rest and reports what it throws away, but a store
    /// that was not read, or that holds something and is not known to be this file
    /// system's ([`crate::mount_record::check`]), is never removed, nor its node retired.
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
        if !alive && !dir.try_exists().map_err(failed)? {
            return reg.remove(name).map_err(failed);
        }
        let free = || daemons.lock(&dir)?.ok_or_else(|| locked(name));
        let mut lock = if alive { None } else { Some(free()?) };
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
                    refuse_losses(name, &dir, store.as_ref())?;
                }
            }
            Some(Err(e)) => return Err(unread(name, &dir, e)),
        }
        // (`retire` checks the others.)
        if !claimed && lost.is_some() {
            self.own_store(&entry, &dir).await?;
        }
        // No leave ships a kept change or an operation set aside, and once the
        // node has left, no daemon shows or exports them: refused while one can.
        if alive && !force {
            let deadline = Instant::now() + CATCH_UP_WAIT;
            let held = loop {
                let held = daemons.unshipped(&dir).await.map_err(|e| {
                    ControlError::failed(format!(
                        "nothing removed, and the node was not asked to leave: its daemon does \
                         not say what it holds: {}",
                        e.message
                    ))
                })?;
                // (A backup gets such rows again and again while others write.)
                let only_behind = held.not_yet_judged > 0 && held.kept == 0 && held.set_aside == 0;
                if !only_behind || Instant::now() >= deadline {
                    break held;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            };
            if held.kept > 0 || held.set_aside > 0 || held.not_yet_judged > 0 {
                return Err(holds_for_nobody(name, &dir, &held));
            }
        }
        // Whether the daemon shipped everything and left.
        let mut left = false;
        if claimed {
            let answer = match alive {
                true => daemons.leave(&dir, force).await,
                false => Err(ControlError::unavailable("no daemon")),
            };
            match answer {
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
                    if lock.is_none() {
                        lock = Some(free()?);
                    }
                    // Before the node is retired: a retired node can no longer
                    // ship. A daemon that answered and was gone when asked to
                    // leave may have left anything, so it is read now.
                    let store = inspect_store(&db_path).map_err(|e| unread(name, &dir, &e))?;
                    let has_left = store.as_ref().is_some_and(|s| s.left);
                    if !force {
                        refuse_losses(name, &dir, store.as_ref()).map_err(|e| {
                            if alive && !has_left {
                                unfinished(e)
                            } else {
                                e
                            }
                        })?;
                    }
                    // (It left, and only its answer was lost.)
                    if !has_left {
                        let node_id = self.retire(name, &entry, &dir).await?;
                        notes(ExportNote::Retired(node_id));
                    }
                }
            }
        }
        // (A daemon that left may still be on its way out.)
        let deadline = Instant::now() + EXIT_WAIT;
        while lock.is_none() {
            lock = daemons.lock(&dir)?;
            if lock.is_none() {
                if !left || Instant::now() >= deadline {
                    return Err(locked(name));
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        if !force {
            // Once more, after the daemon.
            match inspect_store(&db_path) {
                Ok(store) => refuse_losses(name, &dir, store.as_ref())?,
                Err(e) => return Err(unread(name, &dir, &e)),
            }
        } else {
            // What --force throws away, as far as it can be told.
            if claimed {
                match inspect_store(&db_path) {
                    Ok(store) => {
                        if let Some(now) = store.and_then(|s| s.would_lose()) {
                            lost = Some(now);
                        }
                    }
                    Err(e) => return Err(unread(name, &dir, &e)),
                }
            }
            if let Some(lost) = lost {
                let names = name_losses(&db_path).join("\n");
                notes(ExportNote::Discarded(format!(
                    "these changes are being deleted now; as far as this node knows, they exist \
                     nowhere else ({lost}):\n{names}"
                )));
            }
        }
        remove_state_dir(&dir).map_err(|e| failed(format!("removing {}: {e}", dir.display())))?;
        reg.remove(name).map_err(failed)?;
        drop(lock);
        Ok(())
    }

    /// The store in `dir`, known to be `entry`'s, and its bucket.
    async fn own_store(
        &self,
        entry: &FsEntry,
        dir: &Path,
    ) -> Result<(Arc<Meta>, ChunkStore), ControlError> {
        let meta = Arc::new(Meta::open(dir.join("meta.db")).map_err(failed)?);
        let (store, _) = self.open(&entry.s3, None).await?;
        crate::mount_record::check(store.inner().clone(), &meta, dir)
            .await
            .map_err(|e| {
                failed(format!(
                    "nothing removed: {e:#}. To drop only the name, move {} away first, then \
                     export again",
                    dir.display()
                ))
            })?;
        Ok((meta, store))
    }

    /// Retire the node a dead daemon claimed in `dir`, with the admin
    /// path run directly against the store.
    async fn retire(&self, name: &str, entry: &FsEntry, dir: &Path) -> Result<u64, ControlError> {
        let (meta, store) = self.own_store(entry, dir).await?;
        let node_id: u64 = meta
            .kv_get("node_id")
            .map_err(failed)?
            .ok_or_else(|| ControlError::failed("no node_id on record"))?
            .parse()
            .map_err(failed)?;
        // (`constellation leave` leaves this to the root, forced or not.)
        let root = crate::leave::is_root(store.inner().clone(), node_id).await;
        if root.map_err(|e| failed(format!("nothing removed: {e}")))? {
            return Err(ControlError::failed(format!(
                "nothing removed: node {node_id} of {name:?} did not stop cleanly and still has \
                 the file system's root lease, so it can't be retired, with --force either. \
                 Mount {name:?}, make and remove a file there (that has the node take the \
                 lease again), and export it while it is mounted: the node then ships what it \
                 has, gives the lease back and leaves. To drop only the name, move {} away \
                 first",
                dir.display()
            )));
        }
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

/// Remove a state dir whose `daemon.lock` the caller holds. The lock's file goes last:
/// without it, a daemon could start on the rest while that is being deleted.
fn remove_state_dir(dir: &Path) -> std::io::Result<()> {
    if std::fs::symlink_metadata(dir)?.is_symlink() {
        return std::fs::remove_file(dir);
    }
    // The stores first, each whole: one in part is refused at open.
    for store in ["meta.db", "snapacct/db"] {
        constellation_meta::removal::remove_store(&dir.join(store))?;
    }
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_name() == "daemon.lock" {
            continue;
        }
        if entry.file_type()?.is_dir() {
            std::fs::remove_dir_all(entry.path())?;
        } else {
            std::fs::remove_file(entry.path())?;
        }
    }
    std::fs::remove_file(dir.join("daemon.lock"))?;
    std::fs::remove_dir(dir)
}

fn locked(name: &str) -> ControlError {
    ControlError::from(Code::Busy).retext(format!(
        "nothing removed: daemon.lock for {name:?} is held by a live process that doesn't \
         answer (starting up, wedged or exiting, not gone); --force does not pass over it. \
         Export again once it answers or has exited. If it never does, end it, mount {name:?} \
         (a mount takes over from a daemon that is dead but can't exit) and export then. To \
         drop only the name, move its state directory away first"
    ))
}

/// What only this node has and no leave ships.
fn holds_for_nobody(name: &str, dir: &Path, held: &UnshippedReport) -> ControlError {
    let dir = dir.display();
    let mut said = "nothing removed, and the node was not asked to leave.".to_string();
    if held.kept > 0 || held.set_aside > 0 {
        said += &format!(
            " {dir} holds what nobody ships: {} kept change(s) and {} operation(s) set aside, \
             which may not have run. {} `held.set_aside` in `constellation status {name}` lists \
             the operations: compare each with the file system and repeat by hand what is missing.",
            held.kept,
            held.set_aside,
            save_kept(name),
        );
    }
    said += &match held.not_yet_judged {
        0 => format!(
            " Then `constellation kept-aside {name} --settled ID... --to FILE` takes them off the \
             list, or `constellation export {name} --force` deletes them for good"
        ),
        // (No word of --force: on a healthy node they are gone in a moment.)
        n => format!(
            " {n} change(s) in {dir} are in the bucket, as another node says, and this node has \
             not read them there yet. It does by itself: {AGAIN_SHORTLY}"
        ),
    };
    ControlError::failed(said)
}

const AGAIN_SHORTLY: &str = "try again shortly";

fn save_kept(name: &str) -> String {
    format!(
        "`constellation kept-aside {name}` lists the kept changes while it is mounted, and \
         `constellation kept-aside {name} --export ID --to FILE` saves the content of a file \
         from one."
    )
}

/// The daemon answered, and was gone when it was asked to leave. Its node has not left.
fn unfinished(refusal: ControlError) -> ControlError {
    ControlError::failed(format!(
        "the daemon ended before its leave was finished: {}",
        refusal.message
    ))
}

/// Refuse if anything would be lost with `store`, in `dir`.
fn refuse_losses(name: &str, dir: &Path, store: Option<&StoreSummary>) -> Result<(), ControlError> {
    let Some((store, what)) = store.and_then(|s| Some((s, s.would_lose()?))) else {
        return Ok(());
    };
    let way_out: &str = match (store.left, store.unshipped.only_not_yet_judged()) {
        // (No word of --force: nothing here has looked for them in the log.)
        (true, true) => {
            "Another node says that they are in the shared log; this one left before it had read \
             that far, and can't any more. Keep the directory. When another node has read the log \
             to its head, look there whether each change named below is in the file system"
        }
        (true, false) => {
            "That node can't be mounted again. Keep the directory while they may be needed; \
             --force deletes them for good"
        }
        (false, true) => &format!(
            "Mount {name:?}: the node looks for them there, drops those it finds and keeps the \
             others. Then {AGAIN_SHORTLY}"
        ),
        (false, false) => &format!(
            "Mount {name:?}, which ships what can be shipped. {} Then export again; --force \
             deletes the rest for good",
            save_kept(name)
        ),
    };
    Err(ControlError::failed(format!(
        "nothing removed: {} holds changes that would be lost with it ({what}). {way_out}\n{}",
        dir.display(),
        name_losses(&dir.join("meta.db")).join("\n")
    )))
}

fn unread(name: &str, dir: &Path, error: &InspectError) -> ControlError {
    let way_out = if error.keeps_directory() {
        "--force does not remove such a store either: do what the message says"
    } else {
        "Fix the cause (another process using it, permissions, the disk, a newer version's \
         store) and export again. --force does not remove it either: it may even belong to \
         another file system. To give up the name all the same, move the directory away first"
    };
    ControlError::failed(format!(
        "nothing removed: cannot tell whether {} of {name:?} holds changes that are not in the \
         bucket: {error}. {way_out}",
        dir.display()
    ))
}
